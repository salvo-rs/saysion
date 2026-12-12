use saysion::{
    ClientSessionCodec, CookieStore, MemoryStore, Session, SessionConflict, SessionStore,
    StoreCapabilities,
};

#[test]
fn stores_report_server_or_client_capabilities() -> saysion::Result {
    let memory = MemoryStore::new();
    assert_eq!(memory.capabilities(), StoreCapabilities::SERVER_SIDE);
    assert!(memory.capabilities().is_server_side());
    assert!(!memory.capabilities().is_client_side());

    let cookie = CookieStore::new();
    assert_eq!(cookie.capabilities(), StoreCapabilities::CLIENT_SIDE);
    assert!(cookie.capabilities().is_client_side());
    assert!(!cookie.capabilities().is_server_side());

    #[cfg(feature = "signed-cookie")]
    {
        let signed = saysion::SignedCookieStore::new([42; 32])?;
        assert_eq!(signed.capabilities(), StoreCapabilities::CLIENT_SIDE);
        assert!(signed.capabilities().is_client_side());
    }

    #[cfg(feature = "encrypted-cookie")]
    {
        let encrypted = saysion::EncryptedCookieStore::new([77; 32])?;
        assert_eq!(encrypted.capabilities(), StoreCapabilities::CLIENT_SIDE);
        assert!(encrypted.capabilities().is_client_side());
    }

    Ok(())
}

fn roundtrip_codec<C: ClientSessionCodec>(codec: &C) -> saysion::Result {
    let mut session = Session::new();
    session.insert("user", "alice")?;
    let cookie = codec
        .encode_session(session.clone())?
        .expect("codec emits cookie");
    assert!(!session.data_changed());

    let loaded = codec
        .decode_session(&cookie)?
        .expect("codec decodes valid cookie");
    assert_eq!(loaded.get::<String>("user").as_deref(), Some("alice"));

    let mut destroyed = Session::new();
    destroyed.destroy();
    let error = codec
        .encode_session(destroyed)
        .expect_err("destroyed session must be rejected");
    assert!(error.is::<SessionConflict>());
    Ok(())
}

#[test]
fn synchronous_client_session_codecs_roundtrip_and_reject_destroyed() -> saysion::Result {
    roundtrip_codec(&CookieStore::new())?;
    #[cfg(feature = "signed-cookie")]
    roundtrip_codec(&saysion::SignedCookieStore::new([11; 32])?)?;
    #[cfg(feature = "encrypted-cookie")]
    roundtrip_codec(&saysion::EncryptedCookieStore::new([22; 32])?)?;
    Ok(())
}

#[tokio::test]
async fn client_codecs_cannot_confirm_server_side_deletion() -> saysion::Result {
    async fn check(store: impl SessionStore) {
        assert!(matches!(
            store.destroy_session(Session::new()).await,
            Err(saysion::SessionError::UnsupportedOperation(
                "destroy_session"
            ))
        ));
        assert!(matches!(
            store.clear_store().await,
            Err(saysion::SessionError::UnsupportedOperation("clear_store"))
        ));
    }
    check(CookieStore::new()).await;
    #[cfg(feature = "signed-cookie")]
    check(saysion::SignedCookieStore::new([42; 32])?).await;
    #[cfg(feature = "encrypted-cookie")]
    check(saysion::EncryptedCookieStore::new([77; 32])?).await;
    Ok(())
}
