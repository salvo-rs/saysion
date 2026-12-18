use saysion::{MemoryStore, Session, SessionStore};

#[test]
fn metadata_only_edits_require_persistence() {
    let mut session = Session::new();
    assert!(!session.data_changed());
    assert!(!session.needs_persist());

    session.regenerate();
    assert!(session.data_changed());
    assert!(session.needs_persist());
    session.reset_data_changed();
    assert!(!session.data_changed());

    let expiry = saysion::jiff::Timestamp::now() + saysion::jiff::SignedDuration::from_hours(1);
    session.set_expiry(expiry);
    assert!(session.data_changed());
    session.reset_data_changed();
    session.set_expiry(expiry);
    assert!(
        !session.data_changed(),
        "unchanged expiry is not a mutation"
    );

    session.expire_in(std::time::Duration::from_secs(60));
    assert!(session.needs_persist());
    session.reset_data_changed();
    session.set_cookie_value("replacement-cookie".to_string());
    assert!(session.needs_persist());
    session.reset_data_changed();
    session.set_cookie_value("replacement-cookie".to_string());
    assert!(!session.data_changed());

    session.destroy();
    assert!(
        session.needs_persist(),
        "destruction still requires handling"
    );
}

#[tokio::test]
async fn clones_share_regenerated_identity_expiry_and_outgoing_cookie() -> saysion::Result {
    let store = MemoryStore::new();
    let old_cookie = store.store_session(Session::new()).await?.unwrap();
    let parent = store.load_session(old_cookie.clone()).await?.unwrap();
    let old_id = parent.id();

    // Simulate passing a cloned Session handle into an auth helper that rotates
    // identity (Session Fixation defense) and sets an updated expiry.
    let mut auth_clone = parent.clone();
    let expiry = saysion::jiff::Timestamp::now() + saysion::jiff::SignedDuration::from_hours(1);
    auth_clone.regenerate();
    auth_clone.set_expiry(expiry);
    auth_clone.insert("user_id", 42_u64)?;
    let rotated_id = auth_clone.id();
    assert_ne!(rotated_id, old_id);
    drop(auth_clone);

    // Parent handle in middleware Depot observes the rotated ID, expiry, dirty
    // state, and outgoing Set-Cookie token.
    assert_eq!(parent.id(), rotated_id);
    assert_eq!(parent.expiry(), Some(expiry));
    assert!(parent.data_changed());
    let new_cookie = store.store_session(parent).await?.unwrap();
    assert_ne!(new_cookie, old_cookie);
    assert!(store.load_session(old_cookie).await?.is_none());
    let loaded = store.load_session(new_cookie).await?.unwrap();
    assert_eq!(loaded.id(), rotated_id);
    assert_eq!(loaded.expiry(), Some(expiry));
    assert_eq!(loaded.get::<u64>("user_id"), Some(42));
    Ok(())
}

#[tokio::test]
async fn metadata_only_expiry_changes_are_saved() -> saysion::Result {
    let store = MemoryStore::new();
    let cookie = store.store_session(Session::new()).await?.unwrap();
    let mut session = store.load_session(cookie.clone()).await?.unwrap();
    let expiry = saysion::jiff::Timestamp::now() + saysion::jiff::SignedDuration::from_hours(1);
    session.set_expiry(expiry);
    assert!(session.needs_persist());
    store.store_session(session).await?;
    let loaded = store.load_session(cookie).await?.unwrap();
    assert_eq!(loaded.expiry(), Some(expiry));
    assert!(!loaded.data_changed());
    Ok(())
}

#[tokio::test]
async fn save_completion_uses_captured_identity_and_preserves_later_clone_edits() -> saysion::Result
{
    // 1. A clone rotating during an in-flight save must not have its unpersisted
    // ID marked persisted or its unpersisted cookie emitted by the older write.
    let mut fresh = Session::new();
    fresh.insert("step", 1_u32)?;
    let first_id = fresh.id();
    let mut sibling = fresh.clone();

    let first_save = fresh.prepare_save()?;
    let first_guard = first_save.begin_write().await?;
    assert_eq!(first_save.session().id(), first_id);

    // Sibling rotates while first_save is awaiting backend I/O.
    sibling.regenerate();
    let second_id = sibling.id();
    assert_ne!(second_id, first_id);

    // Completing first_save must emit the cookie for first_id (not second_id),
    // record first_id as persisted, and keep the pending rotation dirty.
    let first_cookie = first_save
        .complete_with_guard(first_guard)?
        .expect("fresh first save emits cookie matching first_id");
    assert_eq!(Session::id_from_cookie_value(&first_cookie)?, first_id);
    assert!(sibling.data_changed());
    assert!(sibling.needs_persist());

    // A follow-up save on sibling still rotates from first_id -> second_id.
    let rotation_save = sibling.clone().prepare_save()?;
    assert_eq!(rotation_save.origin(), Some(first_id.as_str()));
    assert_eq!(rotation_save.session().id(), second_id);
    let rotation_guard = rotation_save.begin_write().await?;
    assert!(rotation_save.complete_with_guard(rotation_guard)?.is_none());

    // 2. A clone calling set_expiry() after a save snapshot is captured must
    // remain dirty after the earlier save completes.
    let store = MemoryStore::new();
    let cookie = store.store_session(Session::new()).await?.unwrap();
    let loaded = store.load_session(cookie).await?.unwrap();
    let mut expiry_editor = loaded.clone();

    let pending = loaded.prepare_save()?;
    let pending_guard = pending.begin_write().await?;
    expiry_editor
        .set_expiry(saysion::jiff::Timestamp::now() + saysion::jiff::SignedDuration::from_hours(1));
    assert!(pending.complete_with_guard(pending_guard)?.is_none());
    assert!(
        expiry_editor.data_changed(),
        "expiry edit made after snapshot capture must remain dirty"
    );
    assert!(expiry_editor.needs_persist());
    Ok(())
}

#[cfg(feature = "sqlx-sqlite")]
#[tokio::test]
async fn touch_session_preserves_pending_rotation_and_cookie_from_sibling() -> saysion::Result {
    use std::future::{Future, poll_fn};
    use std::task::Poll;

    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    let store = saysion::SqlxSqliteStore::new(pool.clone());
    store.migrate().await?;

    let mut initial = Session::new();
    initial.insert("user", "alice")?;
    let first_cookie = store.store_session(initial).await?.unwrap();
    let first_id = Session::id_from_cookie_value(&first_cookie)?;

    let mut loaded = store.load_session(first_cookie.clone()).await?.unwrap();
    loaded.expire_in(std::time::Duration::from_secs(300));
    let mut sibling = loaded.clone();

    // Hold the single SQLite pool connection so touch_session suspends mid-I/O.
    let blocker = pool.acquire().await?;
    let mut touch = Box::pin(store.touch_session(loaded));
    let pending = poll_fn(|cx| Poll::Ready(touch.as_mut().poll(cx))).await;
    assert!(pending.is_pending());

    // Sibling rotates while touch_session is suspended awaiting SQLite I/O.
    sibling.regenerate();
    let second_id = sibling.id();
    assert_ne!(second_id, first_id);

    drop(blocker);
    // Completing touch_session must NOT emit the unpersisted second cookie or
    // mark second_id persisted.
    assert!(touch.await?.is_none());
    assert!(sibling.data_changed());

    let rotation_save = sibling.clone().prepare_save()?;
    assert_eq!(rotation_save.origin(), Some(first_id.as_str()));
    assert_eq!(rotation_save.session().id(), second_id);
    Ok(())
}
