use saysion::{MemoryStore, PrincipalSessionStore, Session, SessionStore};

async fn assert_principal_revocation<S: PrincipalSessionStore>(store: &S) -> saysion::Result {
    let mut alice_web = Session::new();
    alice_web.set_principal("user:alice");
    alice_web.insert("device", "web")?;
    assert_eq!(alice_web.principal().as_deref(), Some("user:alice"));
    let web_cookie = store.store_session(alice_web).await?.unwrap();

    let mut alice_mobile = Session::new();
    alice_mobile.set_principal("user:alice");
    alice_mobile.insert("device", "mobile")?;
    let mobile_cookie = store.store_session(alice_mobile).await?.unwrap();

    let mut bob = Session::new();
    bob.set_principal("user:bob");
    bob.insert("device", "laptop")?;
    let bob_cookie = store.store_session(bob).await?.unwrap();

    // Loaded sessions retain their principal binding.
    let mut loaded_web = store.load_session(web_cookie.clone()).await?.unwrap();
    assert_eq!(loaded_web.principal().as_deref(), Some("user:alice"));

    // Rotating a session preserves its principal index.
    loaded_web.regenerate();
    let rotated_web_cookie = store.store_session(loaded_web).await?.unwrap();
    assert!(store.load_session(web_cookie).await?.is_none());
    assert!(
        store
            .load_session(rotated_web_cookie.clone())
            .await?
            .is_some()
    );

    // Revoking Alice removes both of her sessions and leaves Bob untouched.
    let removed = store.destroy_principal("user:alice").await?;
    assert_eq!(removed, 2);
    assert!(store.load_session(rotated_web_cookie).await?.is_none());
    assert!(store.load_session(mobile_cookie).await?.is_none());
    assert!(store.load_session(bob_cookie.clone()).await?.is_some());

    // Re-revoking Alice is a no-op returning 0.
    assert_eq!(store.destroy_principal("user:alice").await?, 0);

    // Clearing principal unbinds the session from future principal revocation.
    let mut loaded_bob = store.load_session(bob_cookie).await?.unwrap();
    loaded_bob.clear_principal();
    assert_eq!(loaded_bob.principal(), None);
    let _ = store.store_session(loaded_bob).await?;
    assert_eq!(store.destroy_principal("user:bob").await?, 0);

    Ok(())
}

#[tokio::test]
async fn memory_store_supports_principal_revocation() -> saysion::Result {
    let store = MemoryStore::new();
    assert_principal_revocation(&store).await
}

#[cfg(feature = "sqlx-sqlite")]
#[tokio::test]
async fn sqlite_store_supports_principal_revocation() -> saysion::Result {
    let pool = sqlx::SqlitePool::connect("sqlite::memory:").await?;
    let store = saysion::SqlxSqliteStore::new(pool);
    store.migrate().await?;
    assert_principal_revocation(&store).await
}

#[test]
fn cookie_stores_decode_legacy_three_field_postcard_and_roundtrip_principal() -> saysion::Result {
    use std::collections::HashMap;

    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
    use saysion::{ClientSessionCodec, CookieStore};

    #[derive(serde::Serialize)]
    struct LegacyThreeFieldCookie<'a> {
        id: &'a str,
        expiry: Option<saysion::jiff::Timestamp>,
        data: HashMap<&'a str, &'a str>,
    }

    let legacy = LegacyThreeFieldCookie {
        id: "legacy-cookie-id",
        expiry: None,
        data: HashMap::from([("user", "\"alice\"")]),
    };
    let legacy_bytes = postcard::to_stdvec(&legacy)?;
    let legacy_cookie = BASE64_STANDARD.encode(&legacy_bytes);

    let store = CookieStore::new();
    let loaded = store
        .decode_session(&legacy_cookie)?
        .expect("legacy 3-field cookie must decode");
    assert_eq!(loaded.id(), "legacy-cookie-id");
    assert_eq!(loaded.get::<String>("user").as_deref(), Some("alice"));
    assert_eq!(loaded.principal(), None);

    // Trailing invalid byte after a legacy 3-field payload must be rejected.
    let mut bad_trailing = legacy_bytes;
    bad_trailing.push(0x02);
    assert!(
        store
            .decode_session(&BASE64_STANDARD.encode(&bad_trailing))
            .is_err()
    );

    // Principal-bound sessions roundtrip through client cookie codecs, and
    // trailing bytes after a current 4-field cookie are rejected.
    let mut bound = Session::new();
    bound.set_principal("acct:42");
    bound.insert("role", "owner")?;
    let cookie = store.encode_session(bound)?.unwrap();
    let decoded = store.decode_session(&cookie)?.unwrap();
    assert_eq!(decoded.principal().as_deref(), Some("acct:42"));
    assert_eq!(decoded.get::<String>("role").as_deref(), Some("owner"));

    let mut current_with_trailing = BASE64_STANDARD.decode(&cookie)?;
    current_with_trailing.push(0x00);
    assert!(
        store
            .decode_session(&BASE64_STANDARD.encode(&current_with_trailing))
            .is_err()
    );
    Ok(())
}

#[test]
fn public_postcard_serde_preserves_principal_and_enclosing_values() -> saysion::Result {
    let mut bound = Session::new();
    bound.set_principal("user:alice");
    bound.insert("role", "admin")?;
    let encoded = postcard::to_stdvec(&bound)?;
    let decoded: Session = postcard::from_bytes(&encoded)?;
    assert_eq!(decoded.id(), bound.id());
    assert_eq!(decoded.principal().as_deref(), Some("user:alice"));
    assert_eq!(decoded.get::<String>("role").as_deref(), Some("admin"));

    let mut unbound = Session::new();
    unbound.insert("k", "v")?;
    let unbound_bytes = postcard::to_stdvec(&unbound)?;
    let decoded_unbound: Session = postcard::from_bytes(&unbound_bytes)?;
    assert_eq!(decoded_unbound.principal(), None);
    assert_eq!(decoded_unbound.get::<String>("k").as_deref(), Some("v"));

    // Embedded in enclosing postcard tuples and collections, both unbound and
    // bound sessions must have a self-contained wire boundary.
    let tuple_bytes = postcard::to_stdvec(&(unbound.clone(), 42_u8))?;
    let (decoded_in_tuple, marker): (Session, u8) = postcard::from_bytes(&tuple_bytes)?;
    assert_eq!(decoded_in_tuple.principal(), None);
    assert_eq!(decoded_in_tuple.get::<String>("k").as_deref(), Some("v"));
    assert_eq!(marker, 42);

    let list_bytes = postcard::to_stdvec(&vec![unbound, bound])?;
    let decoded_list: Vec<Session> = postcard::from_bytes(&list_bytes)?;
    assert_eq!(decoded_list.len(), 2);
    assert_eq!(decoded_list[0].principal(), None);
    assert_eq!(decoded_list[1].principal().as_deref(), Some("user:alice"));
    Ok(())
}

#[tokio::test]
async fn ordinary_non_rotating_saves_refresh_persisted_principal() -> saysion::Result {
    let store = MemoryStore::new();
    let mut session = Session::new();
    session.set_principal("user:alice");
    let cookie = store.store_session(session).await?.unwrap();

    // Load Alice-bound session, rebind to Bob without rotating, save a clone,
    // then clear principal and save again: Bob must not retain a stale binding.
    let mut loaded = store.load_session(cookie.clone()).await?.unwrap();
    loaded.set_principal("user:bob");
    assert!(store.store_session(loaded.clone()).await?.is_none());

    loaded.clear_principal();
    assert!(store.store_session(loaded).await?.is_none());

    assert_eq!(store.destroy_principal("user:alice").await?, 0);
    assert_eq!(store.destroy_principal("user:bob").await?, 0);
    assert!(store.load_session(cookie).await?.is_some());
    Ok(())
}
