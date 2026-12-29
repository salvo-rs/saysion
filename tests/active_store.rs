use std::time::Duration;

use saysion::jiff::{SignedDuration, Timestamp};
use saysion::{ActiveSessionStore, ExpiredSessionStore, MemoryStore, Session, SessionStore};

async fn count_active_via_trait<S: ActiveSessionStore>(store: &S) -> saysion::Result<u64> {
    store.count_active().await
}

#[tokio::test]
async fn memory_store_count_active_excludes_expired_records_before_cleanup() -> saysion::Result {
    let store = MemoryStore::new();
    let now = Timestamp::now();

    for _ in 0..3 {
        let mut expired = Session::new();
        expired.set_expiry(now - SignedDuration::from_secs(5));
        store.store_session(expired).await?;
    }

    let mut live_timed = Session::new();
    live_timed.expire_in(Duration::from_secs(300));
    let live_cookie = store.store_session(live_timed).await?.unwrap();
    let permanent_cookie = store.store_session(Session::new()).await?.unwrap();

    // Inherent `MemoryStore::count_active` preserves its `usize` return type while
    // `ActiveSessionStore::count_active` exposes the unified `Result<u64>` contract.
    let inherent_active: usize = store.count_active().await;
    assert_eq!(store.count().await, 5);
    assert_eq!(inherent_active, 2);
    assert_eq!(count_active_via_trait(&store).await?, 2);

    ExpiredSessionStore::cleanup(&store).await?;
    assert_eq!(store.count().await, 2);
    assert_eq!(count_active_via_trait(&store).await?, 2);

    let loaded = store.load_session(live_cookie).await?.unwrap();
    store.destroy_session(loaded).await?;
    assert_eq!(store.count_active().await, 1);
    assert_eq!(count_active_via_trait(&store).await?, 1);
    assert!(store.load_session(permanent_cookie).await?.is_some());
    Ok(())
}

#[cfg(feature = "sqlx-sqlite")]
#[tokio::test]
async fn sqlite_store_count_active_excludes_expired_rows_before_cleanup() -> saysion::Result {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    let store = saysion::SqlxSqliteStore::new(pool);
    store.migrate().await?;

    let past = Timestamp::now() - SignedDuration::from_secs(5);
    for _ in 0..4 {
        let mut expired = Session::new();
        expired.set_expiry(past);
        store.store_session(expired).await?;
    }

    let mut live_timed = Session::new();
    live_timed.expire_in(Duration::from_secs(300));
    let live_cookie = store.store_session(live_timed).await?.unwrap();
    let permanent_cookie = store.store_session(Session::new()).await?.unwrap();

    let total: i64 = store.count().await?;
    let active: i64 = store.count_active().await?;
    assert_eq!(total, 6);
    assert_eq!(active, 2);
    assert_eq!(count_active_via_trait(&store).await?, 2);

    ExpiredSessionStore::cleanup(&store).await?;
    assert_eq!(store.count().await?, 2);
    assert_eq!(store.count_active().await?, 2);
    assert_eq!(count_active_via_trait(&store).await?, 2);

    let loaded = store.load_session(live_cookie).await?.unwrap();
    store.destroy_session(loaded).await?;
    assert_eq!(store.count_active().await?, 1);
    assert_eq!(count_active_via_trait(&store).await?, 1);
    assert!(store.load_session(permanent_cookie).await?.is_some());
    Ok(())
}
