#![cfg(feature = "sqlx-sqlite")]

use saysion::jiff::{SignedDuration, Timestamp};
use saysion::{Session, SessionStore, SqlxSqliteStore};

#[tokio::test]
async fn sqlite_preserves_subsecond_expiry_with_legacy_seconds_schema() {
    let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
    let store = SqlxSqliteStore::new(pool.clone());
    store.migrate().await.unwrap();

    // Start near the beginning of a second, leaving ample time for in-memory I/O.
    let now = Timestamp::now();
    if now.subsec_nanosecond() > 100_000_000 {
        tokio::time::sleep(std::time::Duration::from_nanos(
            1_100_000_000 - u64::try_from(now.subsec_nanosecond()).unwrap(),
        ))
        .await;
    }
    let now = Timestamp::now();
    let expiry = Timestamp::new(now.as_second(), 999_999_999).unwrap();
    let mut session = Session::new();
    session.set_expiry(expiry);
    let id = session.id();
    let cookie = store.store_session(session).await.unwrap().unwrap();

    let (stored_seconds,): (i64,) =
        sqlx::query_as("SELECT expires FROM saysion_sessions WHERE id = ?")
            .bind(&id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(stored_seconds, expiry.as_second());
    assert!(store.load_session(cookie.clone()).await.unwrap().is_some());

    // The coarse SQL predicate must not replace exact Session validation.
    let mut expired = Session::new();
    expired.set_expiry(Timestamp::now() - SignedDuration::from_nanos(1));
    let expired_cookie = store.store_session(expired).await.unwrap().unwrap();
    assert!(store.load_session(expired_cookie).await.unwrap().is_none());

    let remaining = expiry.duration_since(Timestamp::now());
    if let Ok(remaining) = std::time::Duration::try_from(remaining) {
        tokio::time::sleep(remaining + std::time::Duration::from_millis(5)).await;
    }
    assert!(store.load_session(cookie).await.unwrap().is_none());
}
