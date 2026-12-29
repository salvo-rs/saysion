use saysion::{Session, SessionStore};

/// A syntactically valid but misbound blob must never grant another identity.
pub async fn assert_identity_binding<F, Fut>(store: &(impl SessionStore + Sync), misbind: F)
where
    F: FnOnce(String, String) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let first_cookie = store.store_session(Session::new()).await.unwrap().unwrap();
    let first_id = Session::id_from_cookie_value(&first_cookie).unwrap();
    let mut other = Session::new();
    other.insert("binding_owner", "other").unwrap();
    let other_cookie = store.store_session(other).await.unwrap().unwrap();
    let other = store
        .load_session(other_cookie.clone())
        .await
        .unwrap()
        .unwrap();
    let other_blob = serde_json::to_string(&other).unwrap();

    misbind(first_id, other_blob).await;

    assert!(store.load_session(first_cookie).await.is_err());
    let other = store.load_session(other_cookie).await.unwrap().unwrap();
    assert_eq!(
        other.get::<String>("binding_owner").as_deref(),
        Some("other")
    );
    assert!(!other.needs_persist());
}

/// Backend-independent persistence guarantees exercised against every database.
pub async fn assert_contract(
    store: &(impl saysion::PrincipalSessionStore + saysion::ActiveSessionStore),
) {
    assert!(store.load_session("invalid!cookie".into()).await.is_err());
    let missing = Session::new().into_cookie_value().unwrap();
    assert!(store.load_session(missing).await.unwrap().is_none());

    let mut session = Session::new();
    session.insert("contract_value", 1).unwrap();
    let cookie = store.store_session(session).await.unwrap().unwrap();
    let mut loaded = store.load_session(cookie.clone()).await.unwrap().unwrap();
    assert!(!loaded.data_changed());
    loaded.insert("contract_value", 2).unwrap();
    assert_eq!(
        store
            .load_session(cookie.clone())
            .await
            .unwrap()
            .unwrap()
            .get::<u32>("contract_value"),
        Some(1),
        "unsaved mutations must stay local to the loaded session",
    );
    assert!(store.store_session(loaded).await.unwrap().is_none());
    let loaded = store.load_session(cookie.clone()).await.unwrap().unwrap();
    assert_eq!(loaded.get::<u32>("contract_value"), Some(2));
    assert!(!loaded.data_changed());
    store.destroy_session(loaded).await.unwrap();
    assert!(store.load_session(cookie).await.unwrap().is_none());

    let baseline_active = store.count_active().await.unwrap();
    let mut bound = Session::new();
    bound.set_principal("contract-owner");
    let keep_id = bound.id();
    let cookie = store.store_session(bound).await.unwrap().unwrap();

    let mut sibling = Session::new();
    sibling.set_principal("contract-owner");
    sibling.expire_in(std::time::Duration::from_secs(120));
    let sibling_cookie = store.store_session(sibling).await.unwrap().unwrap();
    assert_eq!(store.count_active().await.unwrap(), baseline_active + 2);

    let mut loaded = store.load_session(cookie.clone()).await.unwrap().unwrap();
    loaded.expire_in(std::time::Duration::from_secs(300));
    store.touch_session(loaded).await.unwrap();
    let renewed = store.load_session(cookie.clone()).await.unwrap().unwrap();
    assert!(renewed.expiry().is_some());
    assert_eq!(renewed.principal().as_deref(), Some("contract-owner"));

    assert_eq!(
        store
            .destroy_principal_except("contract-owner", &keep_id)
            .await
            .unwrap(),
        1
    );
    assert!(store.load_session(sibling_cookie).await.unwrap().is_none());
    assert!(store.load_session(cookie.clone()).await.unwrap().is_some());
    assert_eq!(store.count_active().await.unwrap(), baseline_active + 1);

    assert_eq!(store.destroy_principal("contract-owner").await.unwrap(), 1);
    assert!(store.load_session(cookie).await.unwrap().is_none());
    assert_eq!(store.count_active().await.unwrap(), baseline_active);
}
