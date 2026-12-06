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
    store.destroy_session(loaded).await?;
    if store.capabilities().is_server_side() {
        assert!(store.load_session(cookie).await?.is_none());
    }
    store.clear_store().await?;
    Ok(())
}

#[tokio::test]
async fn dyn_session_store_works_via_box_and_arc() -> saysion::Result {
    let boxed: Box<dyn DynSessionStore> = Box::new(MemoryStore::new());
    assert_eq!(
        SessionStore::capabilities(&boxed),
        StoreCapabilities::SERVER_SIDE
    );
    roundtrip_store(&boxed).await?;

    let shared: Arc<dyn DynSessionStore> = Arc::new(CookieStore::new());
    assert_eq!(
        SessionStore::capabilities(&shared),
        StoreCapabilities::CLIENT_SIDE
    );
    roundtrip_store(&shared).await?;
    Ok(())
}
