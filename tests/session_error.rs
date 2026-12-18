use saysion::{CookieStore, MemoryStore, Session, SessionConflict, SessionError, SessionStore};

#[tokio::test]
async fn structured_session_error_variants_and_downcasting() -> saysion::Result {
    // Conflict
    let mut destroyed = Session::new();
    destroyed.destroy();
    let err = CookieStore::new()
        .store_session(destroyed)
        .await
        .unwrap_err();
    assert!(err.is_conflict());
    assert!(matches!(err, SessionError::Conflict(SessionConflict)));
    assert!(err.is::<SessionConflict>());

    // PayloadTooLarge across all cookie stores
    let mut huge = Session::new();
    huge.insert("big", "A".repeat(4_000))?;
    let err = CookieStore::new()
        .store_session(huge.clone())
        .await
        .unwrap_err();
    assert!(err.is_payload_too_large());
    assert!(matches!(
        err,
        SessionError::PayloadTooLarge {
            max_bytes: 3800,
            ..
        }
    ));

    #[cfg(feature = "signed-cookie")]
    {
        let signed = saysion::SignedCookieStore::new([42; 32])?;
        let err = signed.store_session(huge.clone()).await.unwrap_err();
        assert!(err.is_payload_too_large());
        assert!(matches!(
            err,
            SessionError::PayloadTooLarge {
                max_bytes: 3800,
                ..
            }
        ));
    }

    #[cfg(feature = "encrypted-cookie")]
    {
        let encrypted = saysion::EncryptedCookieStore::new([77; 32])?;
        let err = encrypted.store_session(huge).await.unwrap_err();
        assert!(err.is_payload_too_large());
        assert!(matches!(
            err,
            SessionError::PayloadTooLarge {
                max_bytes: 3800,
                ..
            }
        ));
    }

    // InvalidToken / Base64
    let err = MemoryStore::new()
        .load_session("not-a-valid-cookie".to_owned())
        .await
        .unwrap_err();
    assert!(err.is_invalid_token());
    assert!(matches!(err, SessionError::Base64(_)));

    // Malformed Postcard payload (empty or truncated valid Base64) in CookieStore
    for malformed in [String::new(), "AA==".to_owned()] {
        let err = CookieStore::new()
            .load_session(malformed)
            .await
            .unwrap_err();
        assert!(err.is_invalid_token());
        assert!(matches!(err, SessionError::InvalidToken(_)));
    }

    // InvalidInput
    let err = MemoryStore::new().cleanup_batch(0).await.unwrap_err();
    assert!(matches!(err, SessionError::InvalidInput(_)));
    let jiff_err: SessionError = saysion::jiff::Timestamp::from_nanosecond(i128::MAX)
        .unwrap_err()
        .into();
    assert!(matches!(jiff_err, SessionError::InvalidInput(_)));

    // Custom boxed backend error
    let io_err = std::io::Error::other("simulated backend outage");
    let wrapped = SessionError::backend(io_err);
    assert!(matches!(wrapped, SessionError::Backend(_)));
    assert!(wrapped.downcast_ref::<std::io::Error>().is_some());
    Ok(())
}
