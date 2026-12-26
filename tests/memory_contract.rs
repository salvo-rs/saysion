use saysion::{MemoryStore, Session, SessionStore};

#[tokio::test]
async fn loaded_changes_require_explicit_save() -> saysion::Result {
    let store = MemoryStore::new();
    let mut initial = Session::new();
    initial.insert("value", 1)?;
    let cookie = store.store_session(initial).await?.unwrap();
    let mut request = store.load_session(cookie.clone()).await?.unwrap();
    let other_request = store.load_session(cookie.clone()).await?.unwrap();
    request.insert("value", 2)?;
    assert_eq!(other_request.get::<i32>("value"), Some(1));
    assert_eq!(
        store
            .load_session(cookie.clone())
            .await?
            .unwrap()
            .get::<i32>("value"),
        Some(1)
    );
    store.store_session(request).await?;
    assert_eq!(
        store
            .load_session(cookie)
            .await?
            .unwrap()
            .get::<i32>("value"),
        Some(2)
    );
    Ok(())
}

#[tokio::test]
async fn saving_one_request_does_not_reset_another_requests_changes() -> saysion::Result {
    let store = MemoryStore::new();
    let cookie = store.store_session(Session::new()).await?.unwrap();
    let mut first = store.load_session(cookie.clone()).await?.unwrap();
    let mut second = store.load_session(cookie).await?.unwrap();
    first.insert("first", true)?;
    second.insert("second", true)?;
    store.store_session(first).await?;
    assert!(second.data_changed());
    Ok(())
}

#[tokio::test]
async fn touch_preserves_the_latest_data_and_principal_and_updates_expiry() -> saysion::Result {
    let store = MemoryStore::new();
    let mut initial = Session::new();
    initial.insert("value", 1)?;
    initial.set_principal("first");
    let cookie = store.touch_session(initial).await?.unwrap();
    let mut reader = store.load_session(cookie.clone()).await?.unwrap();
    let mut writer = store.load_session(cookie.clone()).await?.unwrap();
    writer.set_principal("second");
    writer.insert("value", 2)?;
    store.store_session(writer).await?;

    let expiry = saysion::jiff::Timestamp::now() + saysion::jiff::SignedDuration::from_secs(600);
    reader.set_expiry(expiry);
    reader.insert("draft", true)?;
    let observer = reader.clone();
    assert!(store.touch_session(reader).await?.is_none());
    assert!(observer.data_changed());
    let current = store.load_session(cookie.clone()).await?.unwrap();
    assert_eq!(current.expiry(), Some(expiry));
    assert_eq!(current.get::<i32>("value"), Some(2));
    assert_eq!(current.get::<bool>("draft"), None);
    assert_eq!(current.principal().as_deref(), Some("second"));
    assert_eq!(store.destroy_principal("first").await?, 0);
    assert_eq!(store.destroy_principal("second").await?, 1);
    let error = store.touch_session(current).await.unwrap_err();
    assert!(error.downcast_ref::<saysion::SessionConflict>().is_some());
    assert!(store.load_session(cookie).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn touch_rotates_and_updates_the_cleanup_index() -> saysion::Result {
    let store = MemoryStore::new();
    let cookie = store.store_session(Session::new()).await?.unwrap();
    let mut rotating = store.load_session(cookie.clone()).await?.unwrap();
    rotating.regenerate();
    let replacement = store.touch_session(rotating).await?.unwrap();
    assert!(store.load_session(cookie).await?.is_none());
    let mut current = store.load_session(replacement).await?.unwrap();
    current
        .set_expiry(saysion::jiff::Timestamp::now() - saysion::jiff::SignedDuration::from_secs(1));
    store.touch_session(current).await?;
    assert_eq!(store.cleanup_batch(1).await?, 1);
    assert_eq!(store.count().await, 0);
    Ok(())
}

#[tokio::test]
async fn request_local_clones_still_share_data() -> saysion::Result {
    let mut request = Session::new();
    let cloned = request.clone();
    request.insert("shared", true)?;
    assert_eq!(cloned.get::<bool>("shared"), Some(true));
    Ok(())
}
