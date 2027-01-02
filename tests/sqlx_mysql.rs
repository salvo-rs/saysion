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

fn rotate_with_audit_cookie_ordered(
    loaded: Session,
    order_vs_old: Option<std::cmp::Ordering>,
) -> (Session, String, String) {
    let old_id = loaded.id();
    let mut saver = loaded.clone();
    loop {
        saver.regenerate();
        if order_vs_old.is_none_or(|ord| saver.id().cmp(&old_id) == ord) {
            break;
        }
    }
    let new_id = saver.id();
    let new_cookie = loaded
        .into_cookie_value()
        .expect("regenerated cookie captured on lineage");
    assert_eq!(Session::id_from_cookie_value(&new_cookie).unwrap(), new_id);
    saver.set_cookie_value(new_cookie.clone());
    (saver, new_id, new_cookie)
}

async fn wait_for_mysql_user_lock(pool: &sqlx::MySqlPool, conn_id: u64) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let waiting: Option<bool> = sqlx::query_scalar(
                "SELECT STATE = 'User lock' FROM performance_schema.processlist WHERE ID = ?",
            )
            .bind(conn_id)
            .fetch_optional(pool)
            .await
            .unwrap();
            if waiting == Some(true) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("MySQL connection must reach GET_LOCK trigger wait");
}

async fn wait_for_mysql_innodb_lock(pool: &sqlx::MySqlPool, conn_id: u64) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            // Query `performance_schema.data_lock_waits` rather than
            // `information_schema.innodb_trx`, whose internal `trx_i_s_cache`
            // throttles refreshes under concurrent polling.
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                     SELECT 1 \
                     FROM performance_schema.data_lock_waits AS w \
                     JOIN performance_schema.threads AS t \
                       ON t.THREAD_ID = w.REQUESTING_THREAD_ID \
                     WHERE t.PROCESSLIST_ID = ? \
                 )",
            )
            .bind(conn_id)
            .fetch_one(pool)
            .await
            .unwrap();
            if waiting {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("MySQL connection must reach InnoDB row lock wait");
}

#[tokio::test]
#[ignore]
async fn mysql_targeted_revocation_rechecks_expiry_after_lock_wait() {
    let store = fresh_store().await;
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&url())
        .await
        .unwrap();
    let cid: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
        .fetch_one(&pool)
        .await
        .unwrap();
    let revoker = SqlxMySqlStore::new(pool.clone()).with_table(AssertSqlSafe(store.table.as_str()));
    let mut alice = Session::new();
    alice.set_principal("alice");
    alice.expire_in(Duration::from_secs(2));
    let id = alice.id();
    store.store_session(alice).await.unwrap();

    let mut tx = store.pool.begin().await.unwrap();
    sqlx::query(AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE id = ? FOR UPDATE",
        store.table
    )))
    .bind(&id)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    let release = async {
        wait_for_mysql_innodb_lock(&store.pool, cid).await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        tx.commit().await.unwrap();
    };
    let (deleted, ()) = tokio::join!(revoker.destroy_principal_session("alice", &id), release);
    assert!(!deleted.unwrap());
    assert_eq!(store.count().await.unwrap(), 1);
    pool.close().await;
    store.finish().await;
}

async fn install_mysql_gate_trigger(
    pool: &sqlx::MySqlPool,
    table: &str,
    trigger_name: &str,
    timing_event: &str,
    lock_name: &str,
) {
    sqlx::raw_sql(AssertSqlSafe(format!(
        "CREATE TRIGGER {trigger_name} {timing_event} ON {table} \
         FOR EACH ROW \
         BEGIN \
             IF GET_LOCK('{lock_name}', 10) = 1 THEN \
                 DO RELEASE_LOCK('{lock_name}'); \
             END IF; \
         END"
    )))
    .execute(pool)
    .await
    .unwrap();
}

async fn assert_mysql_principal_revocation_races_rotation(
    rotation_first: bool,
    id_order: Option<std::cmp::Ordering>,
) {
    let store = fresh_store().await;
    let mut alice = Session::new();
    alice.set_principal("alice");
    let old_cookie = store.store_session(alice).await.unwrap().unwrap();
    let (rotating, _new_id, new_cookie) = rotate_with_audit_cookie_ordered(
        store
            .load_session(old_cookie.clone())
            .await
            .unwrap()
            .unwrap(),
        id_order,
    );

    let mut bob = Session::new();
    bob.set_principal("bob");
    bob.insert("v", 1_u32).unwrap();
    let bob_cookie = store.store_session(bob).await.unwrap().unwrap();

    let lock_name = format!("saysion_gate_{:016x}", rand::random::<u64>());
    let trigger_name = format!("{}_del_gate", store.table);
    install_mysql_gate_trigger(
        &store.pool,
        &store.table,
        &trigger_name,
        "AFTER DELETE",
        &lock_name,
    )
    .await;

    let mut gate_conn = store.pool.acquire().await.unwrap();
    let (acquired,): (Option<i64>,) = sqlx::query_as("SELECT GET_LOCK(?, 10)")
        .bind(&lock_name)
        .fetch_one(&mut *gate_conn)
        .await
        .unwrap();
    assert_eq!(acquired, Some(1));

    let rotation_pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&url())
        .await
        .unwrap();
    let revocation_pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&url())
        .await
        .unwrap();
    let rotation_cid: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
        .fetch_one(&rotation_pool)
        .await
        .unwrap();
    let revocation_cid: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
        .fetch_one(&revocation_pool)
        .await
        .unwrap();

    let rotation_store =
        SqlxMySqlStore::new(rotation_pool.clone()).with_table(AssertSqlSafe(store.table.as_str()));
    let revocation_store = SqlxMySqlStore::new(revocation_pool.clone())
        .with_table(AssertSqlSafe(format!("`{}`", store.table)));

    let rotate = async move { rotation_store.store_session(rotating).await };
    let revoke = async move { revocation_store.destroy_principal("alice").await };

    let (rotation_task, revocation_task) = if rotation_first {
        let rotation_task = tokio::spawn(rotate);
        wait_for_mysql_user_lock(&store.pool, rotation_cid).await;
        let revocation_task = tokio::spawn(revoke);
        wait_for_mysql_innodb_lock(&store.pool, revocation_cid).await;
        (rotation_task, revocation_task)
    } else {
        let revocation_task = tokio::spawn(revoke);
        wait_for_mysql_user_lock(&store.pool, revocation_cid).await;
        let rotation_task = tokio::spawn(rotate);
        wait_for_mysql_innodb_lock(&store.pool, rotation_cid).await;
        (rotation_task, revocation_task)
    };

    // Unrelated principal reads AND updates must not block while Alice's
    // revocation and rotation serialize on row locks.
    let mut bob_loaded = store
        .load_session(bob_cookie.clone())
        .await
        .unwrap()
        .unwrap();
    bob_loaded.insert("v", 2_u32).unwrap();
    store.store_session(bob_loaded).await.unwrap();

    let _: (Option<i64>,) = sqlx::query_as("SELECT RELEASE_LOCK(?)")
        .bind(&lock_name)
        .fetch_one(&mut *gate_conn)
        .await
        .unwrap();
    drop(gate_conn);

    let (rotation, revocation) = tokio::time::timeout(Duration::from_secs(10), async {
        (rotation_task.await.unwrap(), revocation_task.await.unwrap())
    })
    .await
    .expect("MySQL rotation and revocation must finish without deadlock");

    // Verify the pooled revocation connection reverted to its SESSION isolation level.
    let isolation: String = sqlx::query_scalar("SELECT @@transaction_isolation")
        .fetch_one(&revocation_pool)
        .await
        .unwrap();
    assert_eq!(isolation, "REPEATABLE-READ");

    let old_revoked = store.load_session(old_cookie).await.unwrap().is_none();
    let new_revoked = store.load_session(new_cookie).await.unwrap().is_none();
    let bob_survives = store
        .load_session(bob_cookie)
        .await
        .unwrap()
        .is_some_and(|s| s.get::<u32>("v") == Some(2));
    let alice_listed = store.list_principal("alice").await.unwrap();
    let active = store.count_active().await.unwrap();

    rotation_pool.close().await;
    revocation_pool.close().await;
    store.finish().await;

    assert_eq!(revocation.unwrap(), 1);
    if rotation_first {
        assert!(rotation.unwrap().is_some());
    } else {
        assert!(matches!(rotation, Err(saysion::SessionError::Conflict(_))));
    }
    assert!(old_revoked, "original cookie must be revoked");
    assert!(new_revoked, "rotated cookie must also be revoked");
    assert!(alice_listed.is_empty());
    assert!(bob_survives, "unrelated principals must remain intact");
    assert_eq!(active, 1);
}

#[tokio::test]
#[ignore = "requires MySQL; exercised by the backend CI job"]
async fn mysql_principal_revocation_waits_for_in_flight_rotation() {
    // Cover both `new_id < old_id` (replacement inserted behind B-tree scan cursor)
    // and `new_id > old_id` (replacement inserted ahead of B-tree scan cursor).
    assert_mysql_principal_revocation_races_rotation(true, Some(std::cmp::Ordering::Less)).await;
    assert_mysql_principal_revocation_races_rotation(true, Some(std::cmp::Ordering::Greater)).await;
}

#[tokio::test]
#[ignore = "requires MySQL; exercised by the backend CI job"]
async fn mysql_principal_revocation_blocks_later_rotation() {
    assert_mysql_principal_revocation_races_rotation(false, None).await;
}

#[tokio::test]
#[ignore = "requires MySQL; exercised by the backend CI job"]
async fn mysql_destroy_principal_except_interleaves_with_rotation_in_both_orders() {
    for keep_choice in ["sibling", "old_id", "new_id"] {
        for rotation_first in [true, false] {
            let store = fresh_store().await;
            let mut alice = Session::new();
            alice.set_principal("alice");
            let old_id = alice.id();
            let old_cookie = store.store_session(alice).await.unwrap().unwrap();

            let mut sibling = Session::new();
            sibling.set_principal("alice");
            let sibling_id = sibling.id();
            let sibling_cookie = store.store_session(sibling).await.unwrap().unwrap();

            let (rotating, new_id, new_cookie) = rotate_with_audit_cookie_ordered(
                store
                    .load_session(old_cookie.clone())
                    .await
                    .unwrap()
                    .unwrap(),
                Some(std::cmp::Ordering::Less),
            );
            let keep_id = match keep_choice {
                "sibling" => sibling_id.clone(),
                "old_id" => old_id.clone(),
                "new_id" => new_id.clone(),
                _ => unreachable!(),
            };

            let lock_name = format!("saysion_exc_{:016x}", rand::random::<u64>());
            let trigger_name = format!("{}_exc_gate", store.table);
            install_mysql_gate_trigger(
                &store.pool,
                &store.table,
                &trigger_name,
                "AFTER DELETE",
                &lock_name,
            )
            .await;

            let mut gate_conn = store.pool.acquire().await.unwrap();
            let (acquired,): (Option<i64>,) = sqlx::query_as("SELECT GET_LOCK(?, 10)")
                .bind(&lock_name)
                .fetch_one(&mut *gate_conn)
                .await
                .unwrap();
            assert_eq!(acquired, Some(1));

            let rot_pool = sqlx::mysql::MySqlPoolOptions::new()
                .max_connections(1)
                .connect(&url())
                .await
                .unwrap();
            let rev_pool = sqlx::mysql::MySqlPoolOptions::new()
                .max_connections(1)
                .connect(&url())
                .await
                .unwrap();
            let rot_cid: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
                .fetch_one(&rot_pool)
                .await
                .unwrap();
            let rev_cid: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
                .fetch_one(&rev_pool)
                .await
                .unwrap();

            let rot_store = SqlxMySqlStore::new(rot_pool.clone())
                .with_table(AssertSqlSafe(store.table.as_str()));
            let rev_store = SqlxMySqlStore::new(rev_pool.clone())
                .with_table(AssertSqlSafe(store.table.as_str()));

            let keep_for_task = keep_id.clone();
            let rotate = async move { rot_store.store_session(rotating).await };
            let revoke = async move {
                rev_store
                    .destroy_principal_except("alice", &keep_for_task)
                    .await
            };

            let (rot_task, rev_task) = if rotation_first {
                let rot_task = tokio::spawn(rotate);
                wait_for_mysql_user_lock(&store.pool, rot_cid).await;
                let rev_task = tokio::spawn(revoke);
                wait_for_mysql_innodb_lock(&store.pool, rev_cid).await;
                (rot_task, rev_task)
            } else {
                let rev_task = tokio::spawn(revoke);
                wait_for_mysql_user_lock(&store.pool, rev_cid).await;
                let rot_task = tokio::spawn(rotate);
                wait_for_mysql_innodb_lock(&store.pool, rot_cid).await;
                (rot_task, rev_task)
            };

            let _: (Option<i64>,) = sqlx::query_as("SELECT RELEASE_LOCK(?)")
                .bind(&lock_name)
                .fetch_one(&mut *gate_conn)
                .await
                .unwrap();
            drop(gate_conn);

            let (rot_res, rev_res) = tokio::time::timeout(Duration::from_secs(10), async {
                (rot_task.await.unwrap(), rev_task.await.unwrap())
            })
            .await
            .expect("selective revocation and rotation must not deadlock");
            let deleted = rev_res.unwrap();

            assert!(store.load_session(old_cookie).await.unwrap().is_none());
            match (keep_choice, rotation_first) {
                ("sibling", true) => {
                    assert!(rot_res.unwrap().is_some());
                    assert_eq!(deleted, 1);
                    assert!(store.load_session(new_cookie).await.unwrap().is_none());
                    assert!(store.load_session(sibling_cookie).await.unwrap().is_some());
                }
                ("sibling", false) => {
                    assert!(matches!(rot_res, Err(saysion::SessionError::Conflict(_))));
                    assert_eq!(deleted, 1);
                    assert!(store.load_session(new_cookie).await.unwrap().is_none());
                    assert!(store.load_session(sibling_cookie).await.unwrap().is_some());
                }
                ("old_id", true) => {
                    assert!(rot_res.unwrap().is_some());
                    assert_eq!(deleted, 2);
                    assert!(store.load_session(new_cookie).await.unwrap().is_none());
                    assert!(store.load_session(sibling_cookie).await.unwrap().is_none());
                    assert!(store.list_principal("alice").await.unwrap().is_empty());
                }
                ("old_id", false) => {
                    assert_eq!(deleted, 1);
                    assert!(rot_res.unwrap().is_some());
                    assert!(store.load_session(new_cookie).await.unwrap().is_some());
                    assert!(store.load_session(sibling_cookie).await.unwrap().is_none());
                    assert_eq!(store.list_principal("alice").await.unwrap()[0].id(), new_id);
                }
                ("new_id", true) => {
                    assert!(rot_res.unwrap().is_some());
                    assert_eq!(deleted, 1);
                    assert!(store.load_session(new_cookie).await.unwrap().is_some());
                    assert!(store.load_session(sibling_cookie).await.unwrap().is_none());
                    assert_eq!(store.list_principal("alice").await.unwrap()[0].id(), new_id);
                }
                ("new_id", false) => {
                    assert_eq!(deleted, 2);
                    assert!(matches!(rot_res, Err(saysion::SessionError::Conflict(_))));
                    assert!(store.load_session(new_cookie).await.unwrap().is_none());
                    assert!(store.load_session(sibling_cookie).await.unwrap().is_none());
                    assert!(store.list_principal("alice").await.unwrap().is_empty());
                }
                _ => unreachable!(),
            }

            rot_pool.close().await;
            rev_pool.close().await;
            store.finish().await;
        }
    }
}

#[tokio::test]
#[ignore = "requires MySQL; exercised by the backend CI job"]
async fn mysql_destroy_principal_session_interleaves_with_rotation_in_both_orders() {
    for target_choice in ["old_id", "new_id"] {
        for rotate_commits_first in [true, false] {
            let store = fresh_store().await;
            let mut alice = Session::new();
            alice.set_principal("alice");
            let old_id = alice.id();
            let old_cookie = store.store_session(alice).await.unwrap().unwrap();

            let (rotating, new_id, new_cookie) = rotate_with_audit_cookie_ordered(
                store
                    .load_session(old_cookie.clone())
                    .await
                    .unwrap()
                    .unwrap(),
                None,
            );
            let target_id = if target_choice == "old_id" {
                old_id.clone()
            } else {
                new_id.clone()
            };

            // For `new_id` with `rotate_commits_first = true`, pause rotation in
            // AFTER INSERT so `new_id` exists uncommitted on PRIMARY and blocks
            // `destroy_principal_session` until rotation commits.
            // For `new_id` with `rotate_commits_first = false`, pause rotation in
            // AFTER DELETE (before INSERT) so `destroy_principal_session(new_id)`
            // commits `Ok(false)` before rotation inserts and commits `new_id`.
            let timing_event = if target_choice == "new_id" && rotate_commits_first {
                "AFTER INSERT"
            } else {
                "AFTER DELETE"
            };
            let lock_name = format!("saysion_one_{:016x}", rand::random::<u64>());
            let trigger_name = format!("{}_one_gate", store.table);
            install_mysql_gate_trigger(
                &store.pool,
                &store.table,
                &trigger_name,
                timing_event,
                &lock_name,
            )
            .await;

            let mut gate_conn = store.pool.acquire().await.unwrap();
            let (acquired,): (Option<i64>,) = sqlx::query_as("SELECT GET_LOCK(?, 10)")
                .bind(&lock_name)
                .fetch_one(&mut *gate_conn)
                .await
                .unwrap();
            assert_eq!(acquired, Some(1));

            let rot_pool = sqlx::mysql::MySqlPoolOptions::new()
                .max_connections(1)
                .connect(&url())
                .await
                .unwrap();
            let rev_pool = sqlx::mysql::MySqlPoolOptions::new()
                .max_connections(1)
                .connect(&url())
                .await
                .unwrap();
            let rot_cid: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
                .fetch_one(&rot_pool)
                .await
                .unwrap();
            let rev_cid: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
                .fetch_one(&rev_pool)
                .await
                .unwrap();

            let rot_store = SqlxMySqlStore::new(rot_pool.clone())
                .with_table(AssertSqlSafe(store.table.as_str()));
            let rev_store = SqlxMySqlStore::new(rev_pool.clone())
                .with_table(AssertSqlSafe(store.table.as_str()));

            let target_for_task = target_id.clone();
            let (rot_res, revoked) = match (target_choice, rotate_commits_first) {
                ("old_id", true) | ("new_id", true) => {
                    let rot_task =
                        tokio::spawn(async move { rot_store.store_session(rotating).await });
                    wait_for_mysql_user_lock(&store.pool, rot_cid).await;
                    let rev_task = tokio::spawn(async move {
                        rev_store
                            .destroy_principal_session("alice", &target_for_task)
                            .await
                    });
                    wait_for_mysql_innodb_lock(&store.pool, rev_cid).await;
                    let _: (Option<i64>,) = sqlx::query_as("SELECT RELEASE_LOCK(?)")
                        .bind(&lock_name)
                        .fetch_one(&mut *gate_conn)
                        .await
                        .unwrap();
                    drop(gate_conn);
                    (rot_task.await.unwrap(), rev_task.await.unwrap().unwrap())
                }
                ("old_id", false) => {
                    let rev_task = tokio::spawn(async move {
                        rev_store
                            .destroy_principal_session("alice", &target_for_task)
                            .await
                    });
                    wait_for_mysql_user_lock(&store.pool, rev_cid).await;
                    let rot_task =
                        tokio::spawn(async move { rot_store.store_session(rotating).await });
                    wait_for_mysql_innodb_lock(&store.pool, rot_cid).await;
                    let _: (Option<i64>,) = sqlx::query_as("SELECT RELEASE_LOCK(?)")
                        .bind(&lock_name)
                        .fetch_one(&mut *gate_conn)
                        .await
                        .unwrap();
                    drop(gate_conn);
                    (rot_task.await.unwrap(), rev_task.await.unwrap().unwrap())
                }
                ("new_id", false) => {
                    let rot_task =
                        tokio::spawn(async move { rot_store.store_session(rotating).await });
                    wait_for_mysql_user_lock(&store.pool, rot_cid).await;
                    // `new_id` has not been inserted yet, so targeted revocation
                    // commits `Ok(false)` without blocking or gap-locking `new_id`.
                    let revoked = rev_store
                        .destroy_principal_session("alice", &target_for_task)
                        .await
                        .unwrap();
                    let _: (Option<i64>,) = sqlx::query_as("SELECT RELEASE_LOCK(?)")
                        .bind(&lock_name)
                        .fetch_one(&mut *gate_conn)
                        .await
                        .unwrap();
                    drop(gate_conn);
                    (rot_task.await.unwrap(), revoked)
                }
                _ => unreachable!(),
            };

            let isolation: String = sqlx::query_scalar("SELECT @@transaction_isolation")
                .fetch_one(&rev_pool)
                .await
                .unwrap();
            assert_eq!(isolation, "REPEATABLE-READ");

            assert!(store.load_session(old_cookie).await.unwrap().is_none());
            match (target_choice, rotate_commits_first) {
                ("old_id", true) => {
                    assert!(rot_res.unwrap().is_some());
                    assert!(!revoked);
                    assert!(store.load_session(new_cookie).await.unwrap().is_some());
                }
                ("old_id", false) => {
                    assert!(revoked);
                    assert!(matches!(rot_res, Err(saysion::SessionError::Conflict(_))));
                    assert!(store.load_session(new_cookie).await.unwrap().is_none());
                }
                ("new_id", true) => {
                    assert!(rot_res.unwrap().is_some());
                    assert!(revoked);
                    assert!(store.load_session(new_cookie).await.unwrap().is_none());
                }
                ("new_id", false) => {
                    assert!(!revoked);
                    assert!(rot_res.unwrap().is_some());
                    assert!(store.load_session(new_cookie).await.unwrap().is_some());
                }
                _ => unreachable!(),
            }

            rot_pool.close().await;
            rev_pool.close().await;
            store.finish().await;
        }
    }
}

struct MysqlCommitDropProxy {
    port: u16,
    armed: std::sync::Arc<std::sync::atomic::AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for MysqlCommitDropProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl MysqlCommitDropProxy {
    async fn start(upstream_host: String, upstream_port: u16) -> Self {
        use std::sync::atomic::{AtomicBool, Ordering};

        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let armed = std::sync::Arc::new(AtomicBool::new(false));
        let proxy_armed = std::sync::Arc::clone(&armed);
        let task = tokio::spawn(async move {
            let mut conns = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let Ok((client_sock, _)) = accepted else { break };
                        let upstream = format!("{upstream_host}:{upstream_port}");
                        let conn_armed = std::sync::Arc::clone(&proxy_armed);
                        conns.spawn(async move {
                            let Ok(server_sock) = tokio::net::TcpStream::connect(&upstream).await else {
                                return;
                            };
                            let (mut c_read, mut c_write) = client_sock.into_split();
                            let (mut s_read, mut s_write) = server_sock.into_split();
                            let (drop_tx, mut drop_rx) = tokio::sync::oneshot::channel::<()>();

                            let s_to_c = tokio::spawn(async move {
                                let mut buf = [0_u8; 4096];
                                loop {
                                    tokio::select! {
                                        biased;
                                        _ = &mut drop_rx => {
                                            // Wait for MySQL server's COMMIT OK packet, then drop without forwarding!
                                            let _ = s_read.read(&mut buf).await;
                                            break;
                                        }
                                        res = s_read.read(&mut buf) => {
                                            let Ok(n) = res else { break };
                                            if n == 0 || c_write.write_all(&buf[..n]).await.is_err() {
                                                break;
                                            }
                                        }
                                    }
                                }
                            });

                            let mut buf = [0_u8; 4096];
                            let mut drop_tx = Some(drop_tx);
                            while let Ok(n) = c_read.read(&mut buf).await {
                                if n == 0 {
                                    break;
                                }
                                let is_commit_packet = conn_armed.load(Ordering::SeqCst)
                                    && n == 11
                                    && buf[4] == 0x03
                                    && &buf[5..11] == b"COMMIT";
                                if is_commit_packet {
                                    conn_armed.store(false, Ordering::SeqCst);
                                    if let Some(tx) = drop_tx.take() {
                                        let _ = tx.send(());
                                    }
                                    let _ = s_write.write_all(&buf[..n]).await;
                                    break;
                                }
                                if s_write.write_all(&buf[..n]).await.is_err() {
                                    break;
                                }
                            }
                            let _ = s_to_c.await;
                        });
                    },
                    _ = conns.join_next(), if !conns.is_empty() => {}
                }
            }
        });
        Self { port, armed, task }
    }
}

#[tokio::test]
#[ignore = "requires MySQL; exercised by the backend CI job"]
async fn mysql_interrupted_rotation_after_delete_after_insert_and_unknown_commit() {
    use std::str::FromStr as _;

    // 1. Interrupt after DELETE and after INSERT (mid-transaction connection kill -> server
    //    rollback).
    for timing in ["AFTER DELETE", "AFTER INSERT"] {
        let store = fresh_store().await;
        let mut alice = Session::new();
        alice.set_principal("alice");
        alice.insert("stage", timing).unwrap();
        let old_id = alice.id();
        let old_cookie = store.store_session(alice).await.unwrap().unwrap();

        let (rotating, _new_id, new_cookie) = rotate_with_audit_cookie_ordered(
            store
                .load_session(old_cookie.clone())
                .await
                .unwrap()
                .unwrap(),
            None,
        );

        let lock_name = format!("saysion_int_{:016x}", rand::random::<u64>());
        let trigger_name = format!("{}_int_gate", store.table);
        install_mysql_gate_trigger(&store.pool, &store.table, &trigger_name, timing, &lock_name)
            .await;

        let mut gate_conn = store.pool.acquire().await.unwrap();
        let (acquired,): (Option<i64>,) = sqlx::query_as("SELECT GET_LOCK(?, 10)")
            .bind(&lock_name)
            .fetch_one(&mut *gate_conn)
            .await
            .unwrap();
        assert_eq!(acquired, Some(1));

        let rot_pool = sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(1)
            .connect(&url())
            .await
            .unwrap();
        let rot_cid: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&rot_pool)
            .await
            .unwrap();
        let rot_store =
            SqlxMySqlStore::new(rot_pool.clone()).with_table(AssertSqlSafe(store.table.as_str()));

        let rot_task = tokio::spawn(async move { rot_store.store_session(rotating).await });
        wait_for_mysql_user_lock(&store.pool, rot_cid).await;

        // While paused mid-rotation (even after INSERT!), new_cookie must NOT authenticate.
        assert!(
            store
                .load_session(old_cookie.clone())
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            store
                .load_session(new_cookie.clone())
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(store.list_principal("alice").await.unwrap().len(), 1);
        assert_eq!(store.count_active().await.unwrap(), 1);

        // Terminate the writer connection abruptly to simulate process crash / disconnect.
        sqlx::query(AssertSqlSafe(format!("KILL CONNECTION {rot_cid}")))
            .execute(&store.pool)
            .await
            .unwrap();
        assert!(rot_task.await.unwrap().is_err());

        let _: (Option<i64>,) = sqlx::query_as("SELECT RELEASE_LOCK(?)")
            .bind(&lock_name)
            .fetch_one(&mut *gate_conn)
            .await
            .unwrap();
        drop(gate_conn);

        let fresh_verifier = SqlxMySqlStore::from_url(&url())
            .await
            .unwrap()
            .with_table(AssertSqlSafe(store.table.as_str()));
        for verifier in [&*store, &fresh_verifier] {
            assert!(
                verifier
                    .load_session(old_cookie.clone())
                    .await
                    .unwrap()
                    .is_some()
            );
            assert!(
                verifier
                    .load_session(new_cookie.clone())
                    .await
                    .unwrap()
                    .is_none()
            );
            let listed = verifier.list_principal("alice").await.unwrap();
            assert_eq!(listed.len(), 1);
            assert_eq!(listed[0].id(), old_id);
            assert_eq!(verifier.count_active().await.unwrap(), 1);
        }

        rot_pool.close().await;
        store.finish().await;
    }

    // 2. Interrupt when COMMIT outcome is unknown (server committed, COMMIT reply dropped).
    {
        let store = fresh_store().await;
        let base_opts = sqlx::mysql::MySqlConnectOptions::from_str(&url()).unwrap();
        let proxy =
            MysqlCommitDropProxy::start(base_opts.get_host().to_owned(), base_opts.get_port())
                .await;
        let proxy_opts = base_opts
            .host("127.0.0.1")
            .port(proxy.port)
            .ssl_mode(sqlx::mysql::MySqlSslMode::Disabled);
        let proxy_pool = sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(1)
            .connect_with(proxy_opts)
            .await
            .unwrap();
        let proxy_store =
            SqlxMySqlStore::new(proxy_pool.clone()).with_table(AssertSqlSafe(store.table.as_str()));

        let mut alice = Session::new();
        alice.set_principal("alice");
        let old_cookie = store.store_session(alice).await.unwrap().unwrap();
        let (rotating, new_id, new_cookie) = rotate_with_audit_cookie_ordered(
            proxy_store
                .load_session(old_cookie.clone())
                .await
                .unwrap()
                .unwrap(),
            None,
        );

        proxy.armed.store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(proxy_store.store_session(rotating).await.is_err());

        let fresh_verifier = SqlxMySqlStore::from_url(&url())
            .await
            .unwrap()
            .with_table(AssertSqlSafe(store.table.as_str()));
        for verifier in [&*store, &fresh_verifier] {
            assert!(
                verifier
                    .load_session(old_cookie.clone())
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(
                verifier
                    .load_session(new_cookie.clone())
                    .await
                    .unwrap()
                    .is_some()
            );
            let listed = verifier.list_principal("alice").await.unwrap();
            assert_eq!(listed.len(), 1);
            assert_eq!(listed[0].id(), new_id);
            assert_eq!(verifier.count_active().await.unwrap(), 1);
        }

        proxy_pool.close().await;
        store.finish().await;
    }
}

#[tokio::test]
#[ignore = "requires MySQL; exercised by the backend CI job"]
async fn mysql_cancelled_read_committed_setup_detaches_connection_and_preserves_pool_isolation() {
    use std::str::FromStr as _;
    use std::sync::atomic::{AtomicBool, Ordering};

    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let store = fresh_store().await;
    let base_opts = sqlx::mysql::MySqlConnectOptions::from_str(&url()).unwrap();
    let upstream = format!("{}:{}", base_opts.get_host(), base_opts.get_port());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let pause_begin = std::sync::Arc::new(AtomicBool::new(false));
    let proxy_pause = std::sync::Arc::clone(&pause_begin);
    let (arrived_tx, arrived_rx) = tokio::sync::oneshot::channel::<()>();
    let (resume_tx, resume_rx) = tokio::sync::oneshot::channel::<()>();
    let sync_pair = std::sync::Arc::new(std::sync::Mutex::new(Some((arrived_tx, resume_rx))));

    let proxy_task = tokio::spawn(async move {
        let mut conns = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let Ok((client_sock, _)) = accepted else { break };
                    let upstream = upstream.clone();
                    let conn_pause = std::sync::Arc::clone(&proxy_pause);
                    let conn_sync = std::sync::Arc::clone(&sync_pair);
                    conns.spawn(async move {
                        let Ok(server_sock) = tokio::net::TcpStream::connect(&upstream).await else {
                            return;
                        };
                        let (mut c_read, mut c_write) = client_sock.into_split();
                        let (mut s_read, mut s_write) = server_sock.into_split();
                        let s_to_c = tokio::spawn(async move {
                            let mut buf = [0_u8; 4096];
                            while let Ok(n) = s_read.read(&mut buf).await {
                                if n == 0 || c_write.write_all(&buf[..n]).await.is_err() {
                                    break;
                                }
                            }
                        });
                        let mut buf = [0_u8; 4096];
                        while let Ok(n) = c_read.read(&mut buf).await {
                            if n == 0 {
                                break;
                            }
                            let is_begin = conn_pause.load(Ordering::SeqCst)
                                && n == 10
                                && buf[4] == 0x03
                                && &buf[5..10] == b"BEGIN";
                            if is_begin {
                                conn_pause.store(false, Ordering::SeqCst);
                                let taken = conn_sync.lock().unwrap().take();
                                if let Some((arrived, resume)) = taken {
                                    let _ = arrived.send(());
                                    let _ = resume.await;
                                }
                            }
                            if s_write.write_all(&buf[..n]).await.is_err() {
                                break;
                            }
                        }
                        let _ = s_to_c.await;
                    });
                },
                _ = conns.join_next(), if !conns.is_empty() => {}
            }
        }
    });

    let proxy_opts = base_opts
        .host("127.0.0.1")
        .port(port)
        .ssl_mode(sqlx::mysql::MySqlSslMode::Disabled);
    let single_pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect_with(proxy_opts)
        .await
        .unwrap();
    let initial_cid: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
        .fetch_one(&single_pool)
        .await
        .unwrap();

    let single_store =
        SqlxMySqlStore::new(single_pool.clone()).with_table(AssertSqlSafe(store.table.as_str()));

    // Pause right on `BEGIN` (after `SET TRANSACTION ISOLATION LEVEL READ COMMITTED`
    // has already succeeded on `initial_cid` while `MysqlReadCommittedConn` is armed).
    pause_begin.store(true, Ordering::SeqCst);
    let rev_task = tokio::spawn({
        let single_store = single_store.clone();
        async move { single_store.destroy_principal("alice").await }
    });
    tokio::time::timeout(Duration::from_secs(5), arrived_rx)
        .await
        .unwrap()
        .unwrap();

    // Abort the future while `MysqlReadCommittedConn` is still armed!
    rev_task.abort();
    let _ = rev_task.await;
    let _ = resume_tx.send(());

    // The next checkout from `single_pool` MUST have opened a fresh connection
    // (`next_cid != initial_cid`) and run transactions at REPEATABLE-READ.
    let mut tx = single_pool.begin().await.unwrap();
    let next_cid: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    let isolation: String = sqlx::query_scalar("SELECT @@transaction_isolation")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    assert_ne!(
        next_cid, initial_cid,
        "armed MysqlReadCommittedConn drop must detach the half-configured connection"
    );
    assert_eq!(isolation, "REPEATABLE-READ");

    single_pool.close().await;
    proxy_task.abort();
    store.finish().await;
}

#[tokio::test]
#[ignore = "requires MySQL; exercised by the backend CI job"]
async fn mysql_ungated_concurrent_multi_session_rotations_and_revocations_never_surface_deadlock() {
    use std::sync::Arc;

    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(16)
        .connect(&url())
        .await
        .unwrap();
    let table = format!("saysion_stress_{:016x}", rand::random::<u64>());
    let store = SqlxMySqlStore::new(pool.clone()).with_table(AssertSqlSafe(table.as_str()));
    store.migrate().await.unwrap();

    for round in 0..10_u32 {
        let mut cookies = Vec::with_capacity(10);
        let mut ids = Vec::with_capacity(10);
        for idx in 0..10_u32 {
            let mut s = Session::new();
            s.set_principal("stress-alice");
            s.insert("idx", idx).unwrap();
            s.expire_in(Duration::from_secs(300));
            ids.push(s.id());
            cookies.push(store.store_session(s).await.unwrap().unwrap());
        }

        let barrier = Arc::new(tokio::sync::Barrier::new(15));
        let mut tasks = tokio::task::JoinSet::new();

        // 6 concurrent rotations of distinct sessions for the same principal.
        for cookie in cookies.iter().take(6).cloned() {
            let store = store.clone();
            let barrier = Arc::clone(&barrier);
            tasks.spawn(async move {
                let mut loaded = store.load_session(cookie).await?.unwrap();
                loaded.regenerate();
                loaded.insert("rotated", true)?;
                barrier.wait().await;
                match store.store_session(loaded).await {
                    Ok(_) | Err(saysion::SessionError::Conflict(_)) => Ok(()),
                    Err(other) => Err(other),
                }
            });
        }

        // 2 concurrent updates (including principal rebinding) + 1 touch + 1 single destroy.
        {
            let store = store.clone();
            let cookie = cookies[6].clone();
            let barrier = Arc::clone(&barrier);
            tasks.spawn(async move {
                let mut loaded = store.load_session(cookie).await?.unwrap();
                loaded.set_principal("stress-rebound");
                barrier.wait().await;
                match store.store_session(loaded).await {
                    Ok(_) | Err(saysion::SessionError::Conflict(_)) => Ok(()),
                    Err(other) => Err(other),
                }
            });
        }
        {
            let store = store.clone();
            let cookie = cookies[7].clone();
            let barrier = Arc::clone(&barrier);
            tasks.spawn(async move {
                let mut loaded = store.load_session(cookie).await?.unwrap();
                loaded.expire_in(Duration::from_secs(600));
                barrier.wait().await;
                match store.touch_session(loaded).await {
                    Ok(_) | Err(saysion::SessionError::Conflict(_)) => Ok(()),
                    Err(other) => Err(other),
                }
            });
        }
        {
            let store = store.clone();
            let cookie = cookies[8].clone();
            let barrier = Arc::clone(&barrier);
            tasks.spawn(async move {
                let loaded = store.load_session(cookie).await?.unwrap();
                barrier.wait().await;
                store.destroy_session(loaded).await
            });
        }
        {
            let store = store.clone();
            let cookie = cookies[9].clone();
            let barrier = Arc::clone(&barrier);
            tasks.spawn(async move {
                let mut loaded = store.load_session(cookie).await?.unwrap();
                loaded.insert("round", round)?;
                barrier.wait().await;
                match store.store_session(loaded).await {
                    Ok(_) | Err(saysion::SessionError::Conflict(_)) => Ok(()),
                    Err(other) => Err(other),
                }
            });
        }

        // 2 targeted revocations, 2 selective revocations (one keeping a rotating ID!), 1 bulk
        // revocation.
        for target_id in [ids[0].clone(), ids[3].clone()] {
            let store = store.clone();
            let barrier = Arc::clone(&barrier);
            tasks.spawn(async move {
                barrier.wait().await;
                let _ = store
                    .destroy_principal_session("stress-alice", &target_id)
                    .await?;
                Ok(())
            });
        }
        for keep_id in [ids[1].clone(), ids[7].clone()] {
            let store = store.clone();
            let barrier = Arc::clone(&barrier);
            tasks.spawn(async move {
                barrier.wait().await;
                let _ = store
                    .destroy_principal_except("stress-alice", &keep_id)
                    .await?;
                Ok(())
            });
        }
        {
            let store = store.clone();
            let barrier = Arc::clone(&barrier);
            tasks.spawn(async move {
                barrier.wait().await;
                let _ = store.destroy_principal("stress-alice").await?;
                Ok(())
            });
        }

        while let Some(joined) = tasks.join_next().await {
            joined
                .expect("stress task panicked")
                .unwrap_or_else(|err| panic!("round {round} surfaced unexpected backend error (such as unhandled MySQL 1213 deadlock): {err:?}"));
        }

        // Clean up any rebound survivor before next round.
        let _ = store.destroy_principal("stress-alice").await.unwrap();
        let _ = store.destroy_principal("stress-rebound").await.unwrap();
        assert_eq!(store.count().await.unwrap(), 0);
    }

    sqlx::query(AssertSqlSafe(format!("DROP TABLE {table}")))
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
}
