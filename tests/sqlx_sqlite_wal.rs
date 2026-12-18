#![cfg(feature = "sqlx-sqlite")]

use std::time::Duration;

use saysion::{Session, SessionStore, SqlxSqliteStore};

#[tokio::test]
async fn connect_wal_enables_wal_mode_and_supports_concurrent_cleanup() -> saysion::Result {
    let db_path =
        std::env::temp_dir().join(format!("saysion_wal_{:016x}.sqlite", rand::random::<u64>()));
    let store = SqlxSqliteStore::connect_wal(&db_path).await?;
    let outcome: saysion::Result = async {
        store.migrate().await?;

        let raw_pool = sqlx::SqlitePool::connect_with(
            sqlx::sqlite::SqliteConnectOptions::new().filename(&db_path),
        )
        .await?;
        let (mode,): (String,) = sqlx::query_as("PRAGMA journal_mode")
            .fetch_one(&raw_pool)
            .await?;
        raw_pool.close().await;
        assert_eq!(mode.to_ascii_lowercase(), "wal");

        let past = saysion::jiff::Timestamp::now() - saysion::jiff::SignedDuration::from_secs(5);
        let mut expired = Session::new();
        expired.set_expiry(past);
        store.store_session(expired).await?;

        let mut active = Session::new();
        active.insert("user", "alice")?;
        active.expire_in(Duration::from_secs(120));
        let cookie = store.store_session(active).await?.unwrap();

        let (loaded, removed) = tokio::join!(store.load_session(cookie), store.cleanup_batch(10));
        assert_eq!(removed?, 1);
        assert_eq!(
            loaded?.unwrap().get::<String>("user").as_deref(),
            Some("alice")
        );
        assert_eq!(store.count().await?, 1);
        Ok(())
    }
    .await;

    drop(store);
    for suffix in ["", "-wal", "-shm"] {
        let mut p = db_path.as_os_str().to_os_string();
        p.push(suffix);
        let _ = std::fs::remove_file(p);
    }
    outcome
}
