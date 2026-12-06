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

    let expiry = time::OffsetDateTime::now_utc() + time::Duration::HOUR;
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
    let old_id = parent.id().to_owned();

    // Simulate passing a cloned Session handle into an auth helper that rotates
    // identity (Session Fixation defense) and sets an updated expiry.
    let mut auth_clone = parent.clone();
    let expiry = time::OffsetDateTime::now_utc() + time::Duration::HOUR;
    auth_clone.regenerate();
    auth_clone.set_expiry(expiry);
    auth_clone.insert("user_id", 42_u64)?;
    let rotated_id = auth_clone.id().to_owned();
    assert_ne!(rotated_id, old_id);
    drop(auth_clone);

    // Parent handle in middleware Depot observes the rotated ID, expiry, dirty
    // state, and outgoing Set-Cookie token.
    assert_eq!(parent.id(), rotated_id);
    assert_eq!(parent.expiry(), Some(&expiry));
    assert!(parent.data_changed());
    let new_cookie = store.store_session(parent).await?.unwrap();
    assert_ne!(new_cookie, old_cookie);
    assert!(store.load_session(old_cookie).await?.is_none());
    let loaded = store.load_session(new_cookie).await?.unwrap();
    assert_eq!(loaded.id(), rotated_id);
    assert_eq!(loaded.expiry(), Some(&expiry));
    assert_eq!(loaded.get::<u64>("user_id"), Some(42));
    Ok(())
}

#[tokio::test]
async fn metadata_only_expiry_changes_are_saved() -> saysion::Result {
    let store = MemoryStore::new();
    let cookie = store.store_session(Session::new()).await?.unwrap();
    let mut session = store.load_session(cookie.clone()).await?.unwrap();
    let expiry = time::OffsetDateTime::now_utc() + time::Duration::HOUR;
    session.set_expiry(expiry);
    assert!(session.needs_persist());
    store.store_session(session).await?;
    let loaded = store.load_session(cookie).await?.unwrap();
    assert_eq!(loaded.expiry(), Some(&expiry));
    assert!(!loaded.data_changed());
    Ok(())
}
