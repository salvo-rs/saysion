#![cfg(feature = "sqlx-sqlite")]
//! Integration tests for `SqlxSqliteStore`.
//!
//! Uses an isolated in-memory database per test and runs without services:
//! `cargo test --features sqlx-sqlite --test sqlx_sqlite`.

mod common;

use std::time::Duration;

use saysion::{Session, SessionStore, SqlxSqliteStore};

async fn fresh_store() -> SqlxSqliteStore {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .expect("connect to sqlite");
    let store = SqlxSqliteStore::new(pool);
    store.migrate().await.expect("migrate");
    store
}

#[tokio::test]
async fn sqlite_rejects_a_valid_blob_bound_to_another_record() {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    let store = SqlxSqliteStore::new(pool.clone());
    store.migrate().await.unwrap();
    common::assert_identity_binding(&store, |id, blob| async move {
        sqlx::query("UPDATE saysion_sessions SET session = ? WHERE id = ?")
            .bind(blob)
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();
    })
    .await;
}

#[tokio::test]
async fn sqlite_corrupt_session_is_an_error() {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    let store = SqlxSqliteStore::new(pool.clone());
    store.migrate().await.unwrap();
    let cookie = store.store_session(Session::new()).await.unwrap().unwrap();
    let id = Session::id_from_cookie_value(&cookie).unwrap();
    sqlx::query("UPDATE saysion_sessions SET session = ? WHERE id = ?")
        .bind("invalid JSON")
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();

    let error = store.load_session(cookie).await.unwrap_err();
    assert!(error.downcast_ref::<serde_json::Error>().is_some());
    let missing = Session::new().into_cookie_value().unwrap();
    assert!(store.load_session(missing).await.unwrap().is_none());
}

#[tokio::test]
async fn sqlite_roundtrip() {
    let store = fresh_store().await;

    let mut session = Session::new();
    session.insert("hello", "world").unwrap();
    let cookie = store.store_session(session).await.unwrap().unwrap();

    let loaded = store.load_session(cookie).await.unwrap().unwrap();
    assert_eq!(loaded.get::<String>("hello").unwrap(), "world");
    common::assert_contract(&store).await;
}

#[tokio::test]
async fn sqlite_expiry_and_cleanup() {
    let store = fresh_store().await;

    let mut session = Session::new();
    session.expire_in(Duration::from_secs(1));
    let cookie = store.store_session(session).await.unwrap().unwrap();

    assert!(store.load_session(cookie.clone()).await.unwrap().is_some());
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(store.load_session(cookie).await.unwrap().is_none());

    store.cleanup().await.unwrap();
    assert_eq!(store.count().await.unwrap(), 0);
}

#[tokio::test]
async fn sqlite_destroy_and_clear() {
    let store = fresh_store().await;

    for _ in 0..3 {
        store.store_session(Session::new()).await.unwrap();
    }
    let cookie = store.store_session(Session::new()).await.unwrap().unwrap();
    assert_eq!(store.count().await.unwrap(), 4);

    let loaded = store.load_session(cookie.clone()).await.unwrap().unwrap();
    store.destroy_session(loaded).await.unwrap();
    assert!(store.load_session(cookie).await.unwrap().is_none());

    store.clear_store().await.unwrap();
    assert_eq!(store.count().await.unwrap(), 0);
}
#[tokio::test]
async fn sqlite_save_only_acknowledges_the_snapshot_written_before_io() -> saysion::Result {
    use std::future::{Future, poll_fn};
    use std::task::Poll;

    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    let store = SqlxSqliteStore::new(pool.clone());
    store.migrate().await?;

    let mut session = Session::new();
    session.insert("value", 1)?;
    let mut editor = session.clone();
    // Occupy the only connection, then poll the save until it waits for I/O.
    // No sleeps or scheduler timing assumptions are needed.
    let blocker = pool.acquire().await?;
    let mut save = std::pin::pin!(store.store_session(session));
    poll_fn(|cx| match save.as_mut().poll(cx) {
        Poll::Pending => Poll::Ready(()),
        Poll::Ready(result) => panic!("save completed while the pool was blocked: {result:?}"),
    })
    .await;
    editor.insert("value", 2)?;
    drop(blocker);
    let cookie = save.await?.unwrap();

    assert!(editor.data_changed(), "the later edit was not persisted");
    assert_eq!(
        store
            .load_session(cookie.clone())
            .await?
            .unwrap()
            .get::<u64>("value"),
        Some(1)
    );
    store.store_session(editor.clone()).await?;
    assert!(!editor.data_changed());
    assert_eq!(
        store
            .load_session(cookie)
            .await?
            .unwrap()
            .get::<u64>("value"),
        Some(2)
    );
    Ok(())
}

#[tokio::test]
async fn sqlite_failed_save_keeps_changes_pending() -> saysion::Result {
    let pool = sqlx::SqlitePool::connect("sqlite::memory:").await?;
    let store = SqlxSqliteStore::new(pool);
    let mut session = Session::new();
    session.insert("value", 1)?;
    let observer = session.clone();
    // No migration: the write must fail because the table does not exist.
    assert!(store.store_session(session).await.is_err());
    assert!(observer.data_changed());
    Ok(())
}

#[tokio::test]
async fn sqlite_reuses_not_null_shorthand_partial_index_and_serializes_alias_migrations()
-> saysion::Result {
    // 1. Existing partial index using SQLite's `WHERE expires NOT NULL` shorthand is reused.
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    sqlx::query(
        "CREATE TABLE saysion_sessions (id TEXT PRIMARY KEY NOT NULL, expires INTEGER, session TEXT NOT NULL)",
    )
    .execute(&pool)
    .await?;
    sqlx::query(
        "CREATE INDEX custom_expiry_idx ON saysion_sessions (expires, id) WHERE expires NOT NULL",
    )
    .execute(&pool)
    .await?;
    let store = SqlxSqliteStore::new(pool.clone());
    store.migrate().await?;
    let (index_count,): (i64,) = sqlx::query_as(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND tbl_name = 'saysion_sessions' AND sql IS NOT NULL",
    )
    .fetch_one(&pool)
    .await?;
    assert_eq!(index_count, 1);

    // 2. Concurrent migrations using qualified and unqualified aliases create one index.
    let db_path =
        std::env::temp_dir().join(format!("saysion_mig_{:016x}.sqlite", rand::random::<u64>()));
    let options = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&db_path)
        .create_if_missing(true)
        .busy_timeout(Duration::from_secs(5));
    let shared_pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(4)
        .connect_with(options)
        .await?;
    let unqualified = SqlxSqliteStore::new(shared_pool.clone()).with_table("sessions");
    let qualified = SqlxSqliteStore::new(shared_pool.clone()).with_table("main.sessions");
    let mig_outcome = tokio::join!(unqualified.migrate(), qualified.migrate());
    let index_row: Result<(i64,), _> = sqlx::query_as(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND tbl_name = 'sessions' AND sql IS NOT NULL",
    )
    .fetch_one(&shared_pool)
    .await;
    shared_pool.close().await;
    let _ = std::fs::remove_file(&db_path);
    mig_outcome.0?;
    mig_outcome.1?;
    assert_eq!(index_row?.0, 1);
    Ok(())
}
