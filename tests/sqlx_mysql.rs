#![cfg(feature = "sqlx-mysql")]
//! Integration tests for `SqlxMySqlStore`.
//!
//! Set `MYSQL_URL` (default
//! `mysql://root:root@127.0.0.1/saysion_test`).
//! Run with `cargo test --features sqlx-mysql -- --ignored`.

mod common;

use std::time::Duration;

use saysion::{Session, SessionStore, SqlxMySqlStore};
use sqlx::AssertSqlSafe;

fn url() -> String {
    std::env::var("MYSQL_URL")
        .unwrap_or_else(|_| "mysql://root:root@127.0.0.1/saysion_test".to_string())
}

struct TestStore {
    store: SqlxMySqlStore,
    pool: sqlx::MySqlPool,
    table: String,
}

impl std::ops::Deref for TestStore {
    type Target = SqlxMySqlStore;

    fn deref(&self) -> &Self::Target {
        &self.store
    }
}

impl TestStore {
    async fn finish(self) {
        sqlx::query(AssertSqlSafe(format!("DROP TABLE {}", self.table)))
            .execute(&self.pool)
            .await
            .expect("drop test table");
        self.pool.close().await;
    }
}

async fn fresh_store() -> TestStore {
    let pool = sqlx::MySqlPool::connect(&url())
        .await
        .expect("connect to mysql");
    let table = format!("saysion_test_{:016x}", rand::random::<u64>());
    let store = SqlxMySqlStore::new(pool.clone()).with_table(AssertSqlSafe(table.as_str()));
    store.migrate().await.expect("migrate");
    TestStore { store, pool, table }
}

#[tokio::test]
#[ignore]
async fn mysql_rejects_a_valid_blob_bound_to_another_record() {
    let store = fresh_store().await;
    let pool = store.pool.clone();
    let table = store.table.clone();
    common::assert_identity_binding(&*store, |id, blob| async move {
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE {table} SET session = ? WHERE id = ?"
        )))
        .bind(blob)
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    })
    .await;
    store.finish().await;
}

#[tokio::test]
#[ignore]
async fn mysql_roundtrip() {
    let store = fresh_store().await;

    let mut session = Session::new();
    session.insert("hello", "world").unwrap();
    let cookie = store.store_session(session).await.unwrap().unwrap();

    let loaded = store.load_session(cookie).await.unwrap().unwrap();
    assert_eq!(loaded.get::<String>("hello").unwrap(), "world");
    common::assert_contract(&*store).await;

    store.finish().await;
}

#[tokio::test]
#[ignore]
async fn mysql_expiry_and_cleanup() {
    let store = fresh_store().await;

    let mut session = Session::new();
    session.expire_in(Duration::from_secs(1));
    let cookie = store.store_session(session).await.unwrap().unwrap();

    assert!(store.load_session(cookie.clone()).await.unwrap().is_some());
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(store.load_session(cookie).await.unwrap().is_none());

    store.cleanup().await.unwrap();
    assert_eq!(store.count().await.unwrap(), 0);
    store.finish().await;
}

#[tokio::test]
#[ignore]
async fn mysql_destroy_and_clear() {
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
    store.finish().await;
}

#[tokio::test]
#[ignore]
async fn mysql_migration_is_idempotent_and_cleanup_is_bounded() {
    let pool = sqlx::MySqlPool::connect(&url()).await.unwrap();
    let table = format!(
        "saysion_cleanup_{}",
        saysion::jiff::Timestamp::now().as_nanosecond()
    );
    let store = SqlxMySqlStore::new(pool.clone()).with_table(AssertSqlSafe(table.as_str()));
    store.migrate().await.unwrap();
    store.migrate().await.unwrap();
    let (first, second) = tokio::join!(store.migrate(), store.migrate());
    first.unwrap();
    second.unwrap();
    for index in 0..7 {
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO {table} (id, expires, session) VALUES (?, ?, '{{}}')"
        )))
        .bind(format!("expired-{index}"))
        .bind(saysion::jiff::Timestamp::now().as_second() - 60)
        .execute(&pool)
        .await
        .unwrap();
    }
    assert_eq!(store.cleanup_batch(3).await.unwrap(), 3);
    assert_eq!(store.cleanup_batch(3).await.unwrap(), 3);
    assert_eq!(store.cleanup_batch(3).await.unwrap(), 1);
    assert_eq!(store.cleanup_batch(3).await.unwrap(), 0);
    sqlx::query(AssertSqlSafe(format!("DROP TABLE {table}")))
        .execute(&pool)
        .await
        .unwrap();
}

#[tokio::test]
async fn oversized_mysql_sessions_fail_locally_and_remain_retryable() {
    // A lazy pool has no service behind it: rejection must happen before SQL.
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .connect_lazy("mysql://unused:unused@127.0.0.1:9/unused")
        .unwrap();
    let store = SqlxMySqlStore::new(pool.clone());
    let mut session = Session::new();
    session.insert("payload", "x".repeat(65_535)).unwrap();
    let error = tokio::time::timeout(Duration::from_secs(1), store.store_session(session.clone()))
        .await
        .expect("the complete JSON byte limit is checked before backend I/O")
        .unwrap_err();
    assert!(error.to_string().contains("65535"), "{error}");
    assert!(session.data_changed());
    session.remove("payload");
    session.insert("small", true).unwrap();
    assert!(
        session.prepare_save().is_ok(),
        "a local validation failure must retain fresh insertion authority"
    );
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires MySQL; exercised by the backend CI job"]
async fn mysql_nonstrict_overflow_does_not_acknowledge_or_replace_data() {
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&url())
        .await
        .unwrap();
    sqlx::query("SET SESSION sql_mode = 'NO_ENGINE_SUBSTITUTION'")
        .execute(&pool)
        .await
        .unwrap();
    let table = format!("saysion_size_{:016x}", rand::random::<u64>());
    let store = SqlxMySqlStore::new(pool.clone()).with_table(AssertSqlSafe(table.as_str()));
    store.migrate().await.unwrap();
    let mut session = Session::new();
    session.insert("value", "original").unwrap();
    let cookie = store.store_session(session).await.unwrap().unwrap();
    let mut loaded = store.load_session(cookie.clone()).await.unwrap().unwrap();
    loaded.insert("value", "x".repeat(70_000)).unwrap();
    let saved = store.store_session(loaded.clone()).await;
    let acknowledged = !loaded.data_changed();
    let original = store
        .load_session(cookie)
        .await
        .unwrap()
        .unwrap()
        .get::<String>("value");
    sqlx::query(AssertSqlSafe(format!("DROP TABLE {table}")))
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    assert!(
        saved.is_err(),
        "TEXT overflow must fail even without strict mode"
    );
    assert!(!acknowledged, "rejected data must remain dirty");
    assert_eq!(original.as_deref(), Some("original"));
}

#[tokio::test]
#[ignore = "requires MySQL; exercised by the backend CI job"]
async fn mysql_unicode_roundtrips_under_strict_and_nonstrict_modes() {
    use sqlx::Row;

    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&url())
        .await
        .unwrap();
    let table = format!("saysion_unicode_{:016x}", rand::random::<u64>());
    let store = SqlxMySqlStore::new(pool.clone()).with_table(AssertSqlSafe(table.as_str()));
    store.migrate().await.unwrap();
    let column = sqlx::query(AssertSqlSafe(format!(
        "SHOW FULL COLUMNS FROM {table} LIKE 'session'"
    )))
    .fetch_one(&pool)
    .await
    .unwrap();
    let collation: String = column.try_get("Collation").unwrap();
    assert!(collation.starts_with("utf8mb4_"), "{collation}");
    for mode in [
        "STRICT_ALL_TABLES,NO_ENGINE_SUBSTITUTION",
        "NO_ENGINE_SUBSTITUTION",
    ] {
        sqlx::query("SET SESSION sql_mode = ?")
            .bind(mode)
            .execute(&pool)
            .await
            .unwrap();
        let mut session = Session::new();
        session.insert("name", "中文😀").unwrap();
        let cookie = store.store_session(session).await.unwrap().unwrap();
        assert_eq!(
            store
                .load_session(cookie)
                .await
                .unwrap()
                .unwrap()
                .get::<String>("name")
                .as_deref(),
            Some("中文😀"),
            "Unicode must roundtrip under sql_mode={mode}"
        );
    }
    sqlx::query(AssertSqlSafe(format!("DROP TABLE {table}")))
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires MySQL; exercised by the backend CI job"]
async fn mysql_migration_rejects_legacy_charsets_without_altering_data() {
    let pool = sqlx::MySqlPool::connect(&url()).await.unwrap();
    for charset in ["latin1", "utf8mb3"] {
        let table = format!("saysion_charset_{:016x}", rand::random::<u64>());
        sqlx::query(AssertSqlSafe(format!(
            "CREATE TABLE {table} (id VARCHAR(128) PRIMARY KEY NOT NULL, \
             expires BIGINT NULL, session TEXT CHARACTER SET {charset} NOT NULL)"
        )))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO {table} (id, session) VALUES ('original', 'preserve this value')"
        )))
        .execute(&pool)
        .await
        .unwrap();
        let store = SqlxMySqlStore::new(pool.clone()).with_table(AssertSqlSafe(table.as_str()));
        let result = store.migrate().await;
        let (value,): (String,) = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT session FROM {table} WHERE id = 'original'"
        )))
        .fetch_one(&pool)
        .await
        .unwrap();
        sqlx::query(AssertSqlSafe(format!("DROP TABLE {table}")))
            .execute(&pool)
            .await
            .unwrap();
        assert!(result.unwrap_err().to_string().contains("utf8mb4"));
        assert_eq!(value, "preserve this value");
    }
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires MySQL with MyISAM; exercised by the backend CI job"]
async fn mysql_migration_uses_innodb_despite_a_nontransactional_default() {
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&url())
        .await
        .unwrap();
    sqlx::query("SET SESSION default_storage_engine = 'MyISAM'")
        .execute(&pool)
        .await
        .unwrap();
    let table = format!("saysion_engine_{:016x}", rand::random::<u64>());
    let store = SqlxMySqlStore::new(pool.clone()).with_table(AssertSqlSafe(table.as_str()));
    store.migrate().await.unwrap();
    let old_cookie = store.store_session(Session::new()).await.unwrap().unwrap();
    let mut session = store
        .load_session(old_cookie.clone())
        .await
        .unwrap()
        .unwrap();
    session.regenerate();
    sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO {table} (id, session) VALUES (?, '{{}}')"
    )))
    .bind(session.id())
    .execute(&pool)
    .await
    .unwrap();
    let result = store.store_session(session).await;
    let old_still_loads = store.load_session(old_cookie).await.unwrap().is_some();
    sqlx::query(AssertSqlSafe(format!("DROP TABLE {table}")))
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    assert!(result.is_err(), "the collision must reject rotation");
    assert!(old_still_loads, "failed rotation must restore the source");
}

#[tokio::test]
#[ignore = "requires MySQL with MyISAM; exercised by the backend CI job"]
async fn mysql_migration_rejects_an_existing_nontransactional_table() {
    let pool = sqlx::MySqlPool::connect(&url()).await.unwrap();
    let (database,): (String,) = sqlx::query_as("SELECT DATABASE()")
        .fetch_one(&pool)
        .await
        .unwrap();
    let name = format!("saysion.engine_{:016x}", rand::random::<u64>());
    let table = format!("`{}`.`{name}`", database.replace('`', "``"));
    sqlx::query(AssertSqlSafe(format!(
        "CREATE TABLE {table} (id VARCHAR(128) PRIMARY KEY NOT NULL, \
         expires BIGINT NULL, session TEXT NOT NULL) ENGINE=MyISAM"
    )))
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO {table} (id, session) VALUES ('original', 'keep this value')"
    )))
    .execute(&pool)
    .await
    .unwrap();
    let store = SqlxMySqlStore::new(pool.clone()).with_table(AssertSqlSafe(table.as_str()));
    let result = store.migrate().await;
    let (value,): (String,) = sqlx::query_as(AssertSqlSafe(format!("SELECT session FROM {table}")))
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query(AssertSqlSafe(format!("DROP TABLE {table}")))
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    assert!(result.unwrap_err().to_string().contains("InnoDB"));
    assert_eq!(value, "keep this value");
}

#[tokio::test]
#[ignore = "requires MySQL; exercised by the backend CI job"]
async fn mysql_equivalent_table_names_reuse_both_indexes() {
    use sqlx::Row;

    let store = fresh_store().await;
    let (database,): (String,) = sqlx::query_as("SELECT DATABASE()")
        .fetch_one(&store.pool)
        .await
        .unwrap();
    let qualified = format!("`{}`.`{}`", database.replace('`', "``"), store.table);
    SqlxMySqlStore::new(store.pool.clone())
        .with_table(AssertSqlSafe(qualified.as_str()))
        .migrate()
        .await
        .unwrap();
    let rows = sqlx::query(AssertSqlSafe(format!("SHOW INDEX FROM {qualified}")))
        .fetch_all(&store.pool)
        .await
        .unwrap();
    for prefix in ["saysion_expiry_", "saysion_principal_"] {
        let names: std::collections::HashSet<String> = rows
            .iter()
            .map(|row| row.try_get("Key_name").unwrap())
            .filter(|name: &String| name.starts_with(prefix))
            .collect();
        assert_eq!(names.len(), 1, "{prefix}");
    }
    store.finish().await;
}

#[tokio::test]
#[ignore = "requires MySQL; exercised by the backend CI job"]
async fn mysql_prefix_index_does_not_replace_the_full_expiry_index() {
    use sqlx::Row;

    let pool = sqlx::MySqlPool::connect(&url()).await.unwrap();
    let table = format!("saysion_prefix_{:016x}", rand::random::<u64>());
    sqlx::query(AssertSqlSafe(format!(
        "CREATE TABLE {table} (id VARCHAR(128) PRIMARY KEY NOT NULL, expires BIGINT, session TEXT CHARACTER SET utf8mb4 NOT NULL) ENGINE=InnoDB"
    )))
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(AssertSqlSafe(format!(
        "CREATE INDEX user_{table} ON {table} (expires,id(4))"
    )))
    .execute(&pool)
    .await
    .unwrap();
    let store = SqlxMySqlStore::new(pool.clone()).with_table(AssertSqlSafe(table.as_str()));
    store.migrate().await.unwrap();
    let rows = sqlx::query(AssertSqlSafe(format!("SHOW INDEX FROM {table}")))
        .fetch_all(&pool)
        .await
        .unwrap();
    let names: std::collections::HashSet<String> = rows
        .iter()
        .map(|row| row.try_get("Key_name").unwrap())
        .filter(|name: &String| name != "PRIMARY" && !name.starts_with("saysion_principal_"))
        .collect();
    sqlx::query(AssertSqlSafe(format!("DROP TABLE {table}")))
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    assert_eq!(
        names.len(),
        2,
        "preserve prefix index and add full cleanup index"
    );
}

#[tokio::test]
#[ignore = "requires MySQL"]
async fn touch_refuses_to_truncate_a_full_text_column() {
    let store = fresh_store().await;
    let cookie = store.store_session(Session::new()).await.unwrap().unwrap();
    let mut loaded = store.load_session(cookie.clone()).await.unwrap().unwrap();
    // JSON permits trailing whitespace. The initial expiry is null and
    // replacing it with a timestamp must not silently discard any bytes.
    sqlx::query(AssertSqlSafe(format!(
        "UPDATE {} SET session = CONCAT(session, SPACE(65535 - OCTET_LENGTH(session)))",
        store.table
    )))
    .execute(&store.pool)
    .await
    .unwrap();
    loaded.expire_in(Duration::from_secs(300));
    let error = store.touch_session(loaded).await.unwrap_err();
    assert!(error.downcast_ref::<saysion::SessionConflict>().is_some());
    assert!(
        store
            .load_session(cookie)
            .await
            .unwrap()
            .unwrap()
            .expiry()
            .is_none()
    );
    store.finish().await;
}
