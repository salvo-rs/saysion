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

    // Selective revocation (`destroy_principal_except`) revokes all other devices
    // (both timed and permanent) while keeping the caller's rotated session active.
    let mut current = Session::new();
    current.set_principal("user:carol");
    current.insert("device", "desktop")?;
    current.expire_in(std::time::Duration::from_secs(600));
    let initial_cookie = store.store_session(current).await?.unwrap();

    let mut tablet = Session::new();
    tablet.set_principal("user:carol");
    tablet.insert("device", "tablet")?;
    let tablet_cookie = store.store_session(tablet).await?.unwrap();

    let mut phone = Session::new();
    phone.set_principal("user:carol");
    phone.insert("device", "phone")?;
    phone.expire_in(std::time::Duration::from_secs(120));
    let phone_cookie = store.store_session(phone).await?.unwrap();

    let mut other_user = Session::new();
    other_user.set_principal("user:dave");
    let dave_cookie = store.store_session(other_user).await?.unwrap();

    // Simulate password change: rotate the current session, persist it, then
    // revoke every other session for Carol using the new rotated session ID.
    let mut rotated_current = store.load_session(initial_cookie.clone()).await?.unwrap();
    rotated_current.regenerate();
    let keep_id = rotated_current.id();
    let kept_cookie = store.store_session(rotated_current).await?.unwrap();
    assert!(store.load_session(initial_cookie).await?.is_none());

    assert_eq!(
        store
            .destroy_principal_except("user:carol", &keep_id)
            .await?,
        2
    );
    assert!(store.load_session(kept_cookie.clone()).await?.is_some());
    assert!(store.load_session(tablet_cookie).await?.is_none());
    assert!(store.load_session(phone_cookie).await?.is_none());
    assert!(store.load_session(dave_cookie.clone()).await?.is_some());

    // Calling again with the same `keep_id` removes nothing.
    assert_eq!(
        store
            .destroy_principal_except("user:carol", &keep_id)
            .await?,
        0
    );

    // Passing an ID belonging to another principal (or a non-existent ID) revokes
    // Carol's remaining session without touching Dave's session.
    let dave_id = Session::id_from_cookie_value(&dave_cookie)?;
    assert_eq!(
        store
            .destroy_principal_except("user:carol", &dave_id)
            .await?,
        1
    );
    assert!(store.load_session(kept_cookie).await?.is_none());
    assert!(store.load_session(dave_cookie).await?.is_some());
    assert_eq!(store.destroy_principal("user:dave").await?, 1);

    assert_principal_listing_and_targeted_revocation(store).await?;

    Ok(())
}

async fn assert_principal_listing_and_targeted_revocation<S: PrincipalSessionStore>(
    store: &S,
) -> saysion::Result {
    use saysion::jiff::{SignedDuration, Timestamp};

    assert!(store.list_principal("user:nobody").await?.is_empty());
    assert!(
        !store
            .destroy_principal_session("user:nobody", "missing-session-id")
            .await?
    );

    let mut desktop = Session::new();
    desktop.set_principal("user:erin");
    desktop.insert("device", "desktop")?;
    desktop.insert("login_count", 3_u32)?;
    let desktop_initial_id = desktop.id();
    let desktop_cookie = store.store_session(desktop).await?.unwrap();

    let mut mobile = Session::new();
    mobile.set_principal("user:erin");
    mobile.insert("device", "mobile")?;
    mobile.expire_in(std::time::Duration::from_secs(600));
    let mobile_id = mobile.id();
    let mobile_cookie = store.store_session(mobile).await?.unwrap();

    let mut tablet = Session::new();
    tablet.set_principal("user:erin");
    tablet.insert("device", "tablet")?;
    tablet.expire_in(std::time::Duration::from_secs(300));
    let tablet_id = tablet.id();
    let tablet_cookie = store.store_session(tablet).await?.unwrap();

    // Already-expired sessions (both multi-second past and sub-second past within
    // the current Unix second) must be excluded from `list_principal` and must
    // return `Ok(false)` from `destroy_principal_session`.
    let mut past_multi_sec = Session::new();
    past_multi_sec.set_principal("user:erin");
    past_multi_sec.insert("device", "expired-laptop")?;
    past_multi_sec.set_expiry(Timestamp::now() - SignedDuration::from_secs(10));
    let past_multi_sec_id = past_multi_sec.id();
    store.store_session(past_multi_sec).await?;

    // Wait briefly if right on a whole-second boundary so `now - 1ns` stays in
    // the same Unix second (exercising SQLite's 1-second `expires` column + exact
    // sub-second JSON validation).
    let mut now = Timestamp::now();
    if now.subsec_nanosecond() < 1_000_000 {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        now = Timestamp::now();
    }
    let same_second_past = Timestamp::from_second(now.as_second())?;
    let mut past_subsec = Session::new();
    past_subsec.set_principal("user:erin");
    past_subsec.insert("device", "expired-subsec")?;
    past_subsec.set_expiry(same_second_past);
    let past_subsec_id = past_subsec.id();
    store.store_session(past_subsec).await?;

    // Another principal's session and an unbound session must never appear in
    // Erin's listing and must be immune to IDOR revocation by Erin.
    let mut frank = Session::new();
    frank.set_principal("user:frank");
    frank.insert("device", "frank-workstation")?;
    let frank_id = frank.id();
    let frank_cookie = store.store_session(frank).await?.unwrap();

    let mut anonymous = Session::new();
    anonymous.insert("device", "guest-kiosk")?;
    let anonymous_id = anonymous.id();
    let anonymous_cookie = store.store_session(anonymous).await?.unwrap();

    // 1. Verify active listing, typed snapshot inspection, and deterministic ID order.
    let listed = store.list_principal("user:erin").await?;
    assert_eq!(listed.len(), 3);
    let mut expected_ids = [
        desktop_initial_id.clone(),
        mobile_id.clone(),
        tablet_id.clone(),
    ];
    expected_ids.sort();
    assert_eq!(
        listed.iter().map(|s| s.id()).collect::<Vec<_>>(),
        expected_ids.iter().map(String::as_str).collect::<Vec<_>>()
    );
    let desktop_snap = listed
        .iter()
        .find(|s| s.id() == desktop_initial_id)
        .expect("desktop snapshot listed");
    assert_eq!(desktop_snap.principal(), Some("user:erin"));
    assert_eq!(desktop_snap.expiry(), None);
    assert!(!desktop_snap.is_empty());
    assert_eq!(desktop_snap.len(), 2);
    assert!(desktop_snap.contains_key("device"));
    assert!(!desktop_snap.contains_key("missing"));
    assert_eq!(
        desktop_snap.get::<String>("device").as_deref(),
        Some("desktop")
    );
    assert_eq!(desktop_snap.try_get::<u32>("login_count")?, Some(3));
    assert_eq!(desktop_snap.try_get::<String>("missing")?, None);
    assert!(desktop_snap.try_get::<u64>("device").is_err());

    // 2. Rotating a session updates its listed ID while preserving metadata.
    let mut loaded_desktop = store.load_session(desktop_cookie.clone()).await?.unwrap();
    loaded_desktop.regenerate();
    let desktop_rotated_id = loaded_desktop.id();
    assert_ne!(desktop_rotated_id, desktop_initial_id);
    let desktop_rotated_cookie = store.store_session(loaded_desktop).await?.unwrap();

    let after_rotate = store.list_principal("user:erin").await?;
    assert_eq!(after_rotate.len(), 3);
    assert!(after_rotate.iter().all(|s| s.id() != desktop_initial_id));
    assert!(
        after_rotate.iter().any(|s| s.id() == desktop_rotated_id
            && s.get::<String>("device").as_deref() == Some("desktop"))
    );
    assert!(
        after_rotate
            .windows(2)
            .all(|pair| pair[0].id() < pair[1].id()),
        "list_principal must remain sorted by id ascending after rotation"
    );

    // 3. Touching a session updates the listed expiry without clobbering data.
    let mut loaded_mobile = store.load_session(mobile_cookie.clone()).await?.unwrap();
    let renewed_expiry = Timestamp::now() + SignedDuration::from_secs(1800);
    loaded_mobile.set_expiry(renewed_expiry);
    store.touch_session(loaded_mobile).await?;
    let after_touch = store.list_principal("user:erin").await?;
    let mobile_snap = after_touch
        .iter()
        .find(|s| s.id() == mobile_id)
        .expect("mobile snapshot listed");
    assert_eq!(mobile_snap.expiry(), Some(&renewed_expiry));
    assert_eq!(
        mobile_snap.get::<String>("device").as_deref(),
        Some("mobile")
    );

    // 4. IDOR & expired/nonexistent checks on `destroy_principal_session`.
    assert!(
        !store
            .destroy_principal_session("user:erin", &frank_id)
            .await?,
        "must reject cross-principal session revocation (IDOR)"
    );
    assert!(
        !store
            .destroy_principal_session("user:erin", &anonymous_id)
            .await?,
        "must reject revoking an unbound session"
    );
    assert!(
        !store
            .destroy_principal_session("user:erin", &past_multi_sec_id)
            .await?,
        "already-expired session must return Ok(false)"
    );
    assert!(
        !store
            .destroy_principal_session("user:erin", &past_subsec_id)
            .await?,
        "sub-second expired session must return Ok(false)"
    );
    assert!(
        !store
            .destroy_principal_session("user:erin", &desktop_initial_id)
            .await?,
        "rotated-out old session ID must return Ok(false)"
    );
    assert!(store.load_session(frank_cookie.clone()).await?.is_some());
    assert!(
        store
            .load_session(anonymous_cookie.clone())
            .await?
            .is_some()
    );

    // 5. Revoking Erin's own tablet session returns Ok(true), invalidates only the tablet cookie,
    //    and removes it from `list_principal`.
    assert!(
        store
            .destroy_principal_session("user:erin", &tablet_id)
            .await?
    );
    assert!(
        !store
            .destroy_principal_session("user:erin", &tablet_id)
            .await?,
        "second revocation of the same session ID must return Ok(false)"
    );
    assert!(store.load_session(tablet_cookie).await?.is_none());
    assert!(
        store
            .load_session(desktop_rotated_cookie.clone())
            .await?
            .is_some()
    );
    assert!(store.load_session(mobile_cookie.clone()).await?.is_some());
    let remaining = store.list_principal("user:erin").await?;
    assert_eq!(remaining.len(), 2);
    assert!(remaining.iter().all(|s| s.id() != tablet_id));

    // Clean up remaining test records (2 active + 2 unreaped expired = 4 physical records).
    assert_eq!(store.destroy_principal("user:erin").await?, 4);
    assert!(store.list_principal("user:erin").await?.is_empty());
    assert_eq!(store.destroy_principal("user:frank").await?, 1);
    let anon_loaded = store.load_session(anonymous_cookie).await?.unwrap();
    store.destroy_session(anon_loaded).await?;

    Ok(())
}

#[tokio::test]
async fn custom_principal_store_inherits_default_unsupported_methods() {
    struct MinimalPrincipalStore;

    impl SessionStore for MinimalPrincipalStore {
        fn capabilities(&self) -> saysion::StoreCapabilities {
            saysion::StoreCapabilities::SERVER_SIDE
        }

        async fn load_session(&self, _cookie_value: String) -> saysion::Result<Option<Session>> {
            Ok(None)
        }

        async fn store_session(&self, _session: Session) -> saysion::Result<Option<String>> {
            Ok(None)
        }
    }

    impl PrincipalSessionStore for MinimalPrincipalStore {
        async fn destroy_principal(&self, _principal: &str) -> saysion::Result<u64> {
            Ok(0)
        }
    }

    let store = MinimalPrincipalStore;
    assert_eq!(store.destroy_principal("alice").await.unwrap(), 0);
    let err = store
        .destroy_principal_except("alice", "keep-id")
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        saysion::SessionError::UnsupportedOperation("destroy_principal_except")
    ));
    let list_err = store.list_principal("alice").await.unwrap_err();
    assert!(matches!(
        list_err,
        saysion::SessionError::UnsupportedOperation("list_principal")
    ));
    let single_err = store
        .destroy_principal_session("alice", "sid-1")
        .await
        .unwrap_err();
    assert!(matches!(
        single_err,
        saysion::SessionError::UnsupportedOperation("destroy_principal_session")
    ));
}

#[tokio::test]
async fn memory_store_supports_principal_revocation() -> saysion::Result {
    let store = MemoryStore::new();
    assert_principal_revocation(&store).await
}

#[cfg(feature = "sqlx-sqlite")]
#[tokio::test]
async fn sqlite_store_supports_principal_revocation() -> saysion::Result {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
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
