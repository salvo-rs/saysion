use std::sync::Arc;

use saysion::{
    CookieStore, DynSessionStore, MemoryStore, Session, SessionStore, StoreCapabilities,
};

async fn roundtrip_store<S: SessionStore>(store: &S) -> saysion::Result {
    let mut session = Session::new();
    session.insert("user", "bob")?;
    let cookie = store
        .store_session(session)
        .await?
        .expect("store emits cookie");
    let loaded = store
        .load_session(cookie.clone())
        .await?
        .expect("store loads session");
    assert_eq!(loaded.get::<String>("user").as_deref(), Some("bob"));
    if store.capabilities().is_server_side() {
        store.destroy_session(loaded).await?;
        assert!(store.load_session(cookie).await?.is_none());
        store.clear_store().await?;
    } else {
        assert!(matches!(
            store.destroy_session(loaded).await,
            Err(saysion::SessionError::UnsupportedOperation(
                "destroy_session"
            ))
        ));
        assert!(matches!(
            store.clear_store().await,
            Err(saysion::SessionError::UnsupportedOperation("clear_store"))
        ));
        assert!(store.load_session(cookie).await?.is_some());
    }
    Ok(())
}

#[tokio::test]
async fn shared_dynamic_adapter_preserves_store_capabilities() -> saysion::Result {
    let server: Arc<dyn DynSessionStore> = Arc::new(MemoryStore::new());
    assert_eq!(
        SessionStore::capabilities(&server),
        StoreCapabilities::SERVER_SIDE
    );
    roundtrip_store(&server).await?;

    let shared: Arc<dyn DynSessionStore> = Arc::new(CookieStore::new());
    assert_eq!(
        SessionStore::capabilities(&shared),
        StoreCapabilities::CLIENT_SIDE
    );
    roundtrip_store(&shared).await?;
    Ok(())
}
