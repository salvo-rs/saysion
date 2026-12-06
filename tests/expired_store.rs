use std::time::Duration;

use saysion::{ExpiredSessionStore, MemoryStore, Session, SessionStore};

async fn drain_expired<S: ExpiredSessionStore + Sync>(
    store: &S,
    batch_size: u32,
) -> saysion::Result<u64> {
    let mut total = 0;
    loop {
        let removed = store.cleanup_batch(batch_size).await?;
        total += removed;
        if removed == 0 {
            return Ok(total);
        }
    }
}

#[tokio::test]
async fn generic_expired_store_scheduler_drains_memory_store() -> saysion::Result {
    let store = MemoryStore::new();
    let past = saysion::time::OffsetDateTime::now_utc() - Duration::from_secs(5);
    for _ in 0..5 {
        let mut expired = Session::new();
        expired.set_expiry(past);
        store.store_session(expired).await?;
    }
    store.store_session(Session::new()).await?;

    assert_eq!(store.count().await, 6);
    assert_eq!(drain_expired(&store, 2).await?, 5);
    assert_eq!(store.count().await, 1);
    ExpiredSessionStore::cleanup(&store).await?;
    assert_eq!(store.count().await, 1);
    Ok(())
}

#[cfg(feature = "sqlx-sqlite")]
#[tokio::test]
async fn generic_expired_store_scheduler_drains_sqlite_store() -> saysion::Result {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    let store = saysion::SqlxSqliteStore::new(pool);
    store.migrate().await?;

    let past = saysion::time::OffsetDateTime::now_utc() - Duration::from_secs(5);
    for _ in 0..4 {
        let mut expired = Session::new();
        expired.set_expiry(past);
        store.store_session(expired).await?;
    }
    store.store_session(Session::new()).await?;

    assert_eq!(store.count().await?, 5);
    assert_eq!(drain_expired(&store, 2).await?, 4);
    assert_eq!(store.count().await?, 1);
    Ok(())
}
