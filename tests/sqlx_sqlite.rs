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
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND tbl_name = 'saysion_sessions' AND sql IS NOT NULL AND name NOT LIKE 'saysion_principal_%'",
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
    assert_eq!(index_row?.0, 2);
    Ok(())
}

#[tokio::test]
async fn sqlite_touch_session_renews_expiry_without_overwriting_concurrent_data() -> saysion::Result
{
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    let store = SqlxSqliteStore::new(pool.clone());
    store.migrate().await?;

    // Fresh session passed to touch_session falls back to store_session.
    let mut initial = Session::new();
    initial.insert("cart", vec!["keyboard"])?;
    initial.insert("tricky", "a,\"data\":{\"fake\":true}\0b")?;
    initial.expire_in(Duration::from_secs(30));
    let cookie = store.touch_session(initial).await?.unwrap();

    // Writer updates `cart` while stale reader only extends sliding expiry.
    let mut writer = store.load_session(cookie.clone()).await?.unwrap();
    let mut stale_reader = store.load_session(cookie.clone()).await?.unwrap();

    writer.insert("cart", vec!["keyboard", "mouse"])?;
    assert!(store.store_session(writer).await?.is_none());

    let new_expiry =
        saysion::jiff::Timestamp::now() + saysion::jiff::SignedDuration::from_secs(600);
    stale_reader.set_expiry(new_expiry);
    stale_reader.insert("unsaved_local", 123)?;
    let observer = stale_reader.clone();
    assert!(store.touch_session(stale_reader).await?.is_none());
    assert!(observer.data_changed());

    let loaded = store.load_session(cookie.clone()).await?.unwrap();
    assert_eq!(loaded.expiry(), Some(new_expiry));
    assert_eq!(
        loaded.get::<Vec<String>>("cart"),
        Some(vec!["keyboard".to_owned(), "mouse".to_owned()])
    );
    assert_eq!(
        loaded.get::<String>("tricky").as_deref(),
        Some("a,\"data\":{\"fake\":true}\0b")
    );
    assert_eq!(loaded.get::<i32>("unsaved_local"), None);

    // Fallback branch: reordered JSON keys written externally still update cleanly via json_set.
    let id = Session::id_from_cookie_value(&cookie)?;
    let reordered = serde_json::json!({
        "data": { "cart": "[\"keyboard\",\"mouse\",\"monitor\"]" },
        "expiry": null,
        "id": id,
    })
    .to_string();
    sqlx::query("UPDATE saysion_sessions SET session = ?, expires = NULL WHERE id = ?")
        .bind(&reordered)
        .bind(&id)
        .execute(&pool)
        .await?;
    let mut from_reordered = store.load_session(cookie.clone()).await?.unwrap();
    let fallback_expiry =
        saysion::jiff::Timestamp::now() + saysion::jiff::SignedDuration::from_secs(900);
    from_reordered.set_expiry(fallback_expiry);
    assert!(store.touch_session(from_reordered).await?.is_none());
    let after_fallback = store.load_session(cookie.clone()).await?.unwrap();
    assert_eq!(after_fallback.expiry(), Some(fallback_expiry));
    assert_eq!(
        after_fallback.get::<Vec<String>>("cart"),
        Some(vec![
            "keyboard".to_owned(),
            "mouse".to_owned(),
            "monitor".to_owned()
        ])
    );

    // Rotated session passed to touch_session falls back to atomic rotation.
    let mut rotating = after_fallback;
    rotating.regenerate();
    let rotated_cookie = store.touch_session(rotating).await?.unwrap();
    assert!(store.load_session(cookie).await?.is_none());

    // Revoked session returns SessionConflict on touch_session.
    let to_destroy = store.load_session(rotated_cookie.clone()).await?.unwrap();
    let mut revoked_reader = store.load_session(rotated_cookie).await?.unwrap();
    store.destroy_session(to_destroy).await?;
    revoked_reader.expire_in(Duration::from_secs(300));
    let err = store.touch_session(revoked_reader).await.unwrap_err();
    assert!(err.downcast_ref::<saysion::SessionConflict>().is_some());
    Ok(())
}

#[tokio::test]
async fn touch_cannot_revive_an_expired_record() -> saysion::Result {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    let store = SqlxSqliteStore::new(pool.clone());
    store.migrate().await?;
    let cookie = store.store_session(Session::new()).await?.unwrap();
    let mut session = store.load_session(cookie.clone()).await?.unwrap();
    sqlx::query("UPDATE saysion_sessions SET expires = 0")
        .execute(&pool)
        .await?;
    session.expire_in(Duration::from_secs(300));
    let error = store.touch_session(session).await.unwrap_err();
    assert!(error.downcast_ref::<saysion::SessionConflict>().is_some());
    assert!(store.load_session(cookie).await?.is_none());
    Ok(())
}
