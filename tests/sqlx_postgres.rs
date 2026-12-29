#![cfg(feature = "sqlx-postgres")]
//! Integration tests for `SqlxPostgresStore`.
//!
//! Set `POSTGRES_URL` (default
//! `postgres://postgres:postgres@127.0.0.1/saysion_test`).
//! Run with `cargo test --features sqlx-postgres -- --ignored`.

mod common;

use std::time::Duration;

use saysion::{Session, SessionStore, SqlxPostgresStore};
use sqlx::AssertSqlSafe;

fn url() -> String {
    std::env::var("POSTGRES_URL")
        .unwrap_or_else(|_| "postgres://postgres:postgres@127.0.0.1/saysion_test".to_string())
}

struct TestStore {
    store: SqlxPostgresStore,
    pool: sqlx::PgPool,
    table: String,
}

impl std::ops::Deref for TestStore {
    type Target = SqlxPostgresStore;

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
    let pool = sqlx::PgPool::connect(&url())
        .await
        .expect("connect to postgres");
    let table = format!("saysion_test_{:016x}", rand::random::<u64>());
    let store = SqlxPostgresStore::new(pool.clone()).with_table(AssertSqlSafe(table.as_str()));
    store.migrate().await.expect("migrate");
    TestStore { store, pool, table }
}

#[tokio::test]
#[ignore]
async fn pg_rejects_a_valid_blob_bound_to_another_record() {
    let store = fresh_store().await;
    let pool = store.pool.clone();
    let table = store.table.clone();
    common::assert_identity_binding(&*store, |id, blob| async move {
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE {table} SET session = $1 WHERE id = $2"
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
async fn pg_roundtrip() {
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
async fn pg_expiry_and_cleanup() {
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
async fn pg_destroy_and_clear() {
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

async fn wait_for_pg_lock(pool: &sqlx::PgPool, pid: i32) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT COALESCE(wait_event_type = 'Lock', false) FROM pg_stat_activity WHERE pid = $1",
            )
            .bind(pid)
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
    .expect("backend must reach the controlled lock wait");
}

async fn assert_pg_principal_revocation_races_rotation(rotation_first: bool) {
    let store = fresh_store().await;
    let mut alice = Session::new();
    alice.set_principal("alice");
    let old_cookie = store.store_session(alice).await.unwrap().unwrap();
    let mut rotating = store
        .load_session(old_cookie.clone())
        .await
        .unwrap()
        .unwrap();
    rotating.regenerate();
    let mut bob = Session::new();
    bob.set_principal("bob");
    let bob_cookie = store.store_session(bob).await.unwrap().unwrap();

    // An AFTER DELETE trigger holds the first operation after it has removed
    // Alice's source row, but before its transaction can commit. Observe actual
    // server lock waits instead of using sleeps to guess the interleaving.
    let lock_key = rand::random::<i64>();
    let function = format!("{}_gate", store.table);
    sqlx::query(AssertSqlSafe(format!(
        "CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN PERFORM pg_advisory_xact_lock({lock_key}); RETURN OLD; END $$"
    )))
    .execute(&store.pool)
    .await
    .unwrap();
    sqlx::query(AssertSqlSafe(format!(
        "CREATE TRIGGER revocation_gate AFTER DELETE ON {} \
         FOR EACH ROW EXECUTE FUNCTION {function}()",
        store.table
    )))
    .execute(&store.pool)
    .await
    .unwrap();
    let mut gate = store.pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(lock_key)
        .execute(&mut *gate)
        .await
        .unwrap();

    // Independent pools guarantee these are separate database sessions and
    // exercise coordination between stores, including differently quoted names
    // for the same table.
    let rotation_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&url())
        .await
        .unwrap();
    let revocation_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&url())
        .await
        .unwrap();
    let rotation_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&rotation_pool)
        .await
        .unwrap();
    let revocation_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&revocation_pool)
        .await
        .unwrap();
    let rotation_store = SqlxPostgresStore::new(rotation_pool.clone())
        .with_table(AssertSqlSafe(store.table.as_str()));
    let revocation_store = SqlxPostgresStore::new(revocation_pool.clone())
        .with_table(AssertSqlSafe(format!("\"{}\"", store.table)));
    let rotate = async move { rotation_store.store_session(rotating).await };
    let revoke = async move { revocation_store.destroy_principal("alice").await };
    let (rotation_task, revocation_task) = if rotation_first {
        let rotation_task = tokio::spawn(rotate);
        wait_for_pg_lock(&store.pool, rotation_pid).await;
        let revocation_task = tokio::spawn(revoke);
        wait_for_pg_lock(&store.pool, revocation_pid).await;
        (rotation_task, revocation_task)
    } else {
        let revocation_task = tokio::spawn(revoke);
        wait_for_pg_lock(&store.pool, revocation_pid).await;
        let rotation_task = tokio::spawn(rotate);
        wait_for_pg_lock(&store.pool, rotation_pid).await;
        (rotation_task, revocation_task)
    };
    // Ordinary reads remain available while revocation waits for a writer.
    assert!(
        store
            .load_session(bob_cookie.clone())
            .await
            .unwrap()
            .is_some()
    );
    gate.commit().await.unwrap();
    let (rotation, revocation) = tokio::time::timeout(Duration::from_secs(10), async {
        (rotation_task.await.unwrap(), revocation_task.await.unwrap())
    })
    .await
    .expect("rotation and revocation must finish without deadlock");
    let old_revoked = store.load_session(old_cookie).await.unwrap().is_none();
    let replacement_revoked = match &rotation {
        Ok(Some(cookie)) => store.load_session(cookie.clone()).await.unwrap().is_none(),
        _ => true,
    };
    let bob_survives = store.load_session(bob_cookie).await.unwrap().is_some();
    let remaining = store.count().await.unwrap();
    sqlx::query(AssertSqlSafe(format!("DROP FUNCTION {function}() CASCADE")))
        .execute(&store.pool)
        .await
        .unwrap();
    rotation_pool.close().await;
    revocation_pool.close().await;
    store.finish().await;

    assert_eq!(revocation.unwrap(), 1);
    if rotation_first {
        assert!(rotation.unwrap().is_some());
    } else {
        assert!(matches!(rotation, Err(saysion::SessionError::Conflict(_))));
    }
    assert!(old_revoked, "the original cookie must be revoked");
    assert!(
        replacement_revoked,
        "the rotated cookie must also be revoked"
    );
    assert!(
        bob_survives,
        "revocation must leave other principals intact"
    );
    assert_eq!(remaining, 1);
}

#[tokio::test]
#[ignore = "requires PostgreSQL; exercised by the backend CI job"]
async fn pg_principal_revocation_waits_for_in_flight_rotation() {
    assert_pg_principal_revocation_races_rotation(true).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL; exercised by the backend CI job"]
async fn pg_principal_revocation_blocks_later_rotation() {
    assert_pg_principal_revocation_races_rotation(false).await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL; exercised by the backend CI job"]
async fn pg_destroy_principal_except_preserves_kept_session_and_excludes_expired_from_count_active()
{
    let store = fresh_store().await;

    let mut kept = Session::new();
    kept.set_principal("alice");
    kept.expire_in(Duration::from_secs(300));
    let kept_id = kept.id();
    let kept_cookie = store.store_session(kept).await.unwrap().unwrap();

    let mut other_device = Session::new();
    other_device.set_principal("alice");
    let other_cookie = store.store_session(other_device).await.unwrap().unwrap();

    let mut expired = Session::new();
    expired
        .set_expiry(saysion::jiff::Timestamp::now() - saysion::jiff::SignedDuration::from_secs(5));
    store.store_session(expired).await.unwrap();

    assert_eq!(store.count().await.unwrap(), 3);
    assert_eq!(store.count_active().await.unwrap(), 2);
    assert_eq!(
        store
            .destroy_principal_except("alice", &kept_id)
            .await
            .unwrap(),
        1
    );
    assert!(store.load_session(kept_cookie).await.unwrap().is_some());
    assert!(store.load_session(other_cookie).await.unwrap().is_none());
    assert_eq!(store.count().await.unwrap(), 2);
    assert_eq!(store.count_active().await.unwrap(), 1);

    store.finish().await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL; exercised by the backend CI job"]
async fn pg_concurrent_first_migrations_create_one_usable_table() {
    use std::sync::Arc;

    // Exercise separate connections and actual migrate() calls, rather than
    // substituting an external CREATE that does not participate in coordination.
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(8)
        .connect(&url())
        .await
        .unwrap();
    let table = format!("saysion_migration_{:016x}", rand::random::<u64>());
    let barrier = Arc::new(tokio::sync::Barrier::new(8));
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let store = SqlxPostgresStore::new(pool.clone()).with_table(AssertSqlSafe(table.as_str()));
        let barrier = barrier.clone();
        tasks.spawn(async move {
            barrier.wait().await;
            store.migrate().await
        });
    }
    let outcome = tokio::time::timeout(Duration::from_secs(15), async {
        while let Some(result) = tasks.join_next().await {
            result.unwrap().unwrap();
        }
    })
    .await;
    let store = SqlxPostgresStore::new(pool.clone()).with_table(AssertSqlSafe(table.as_str()));
    if outcome.is_ok() {
        let cookie = store.store_session(Session::new()).await.unwrap().unwrap();
        assert!(store.load_session(cookie).await.unwrap().is_some());
    }
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    sqlx::query(AssertSqlSafe(format!("DROP TABLE IF EXISTS {table}")))
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    outcome.expect("concurrent migrations must complete without deadlock");
}

#[tokio::test]
#[ignore = "requires PostgreSQL; exercised by the backend CI job"]
async fn pg_failed_migration_rolls_back_and_releases_coordination() {
    let pool = sqlx::PgPool::connect(&url()).await.unwrap();
    let table = format!("saysion_failed_migration_{:016x}", rand::random::<u64>());
    // An existing incompatible relation makes CREATE INDEX fail after the lock
    // has been acquired. Dropping the transaction must not strand that lock.
    sqlx::query(AssertSqlSafe(format!(
        "CREATE TABLE {table} (id TEXT PRIMARY KEY)"
    )))
    .execute(&pool)
    .await
    .unwrap();
    let store = SqlxPostgresStore::new(pool.clone()).with_table(AssertSqlSafe(table.as_str()));
    assert!(store.migrate().await.is_err());
    sqlx::query(AssertSqlSafe(format!(
        "ALTER TABLE {table} ADD COLUMN expires BIGINT"
    )))
    .execute(&pool)
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), store.migrate())
        .await
        .expect("the failed migration must release its advisory lock")
        .unwrap();
    sqlx::query(AssertSqlSafe(format!("DROP TABLE {table}")))
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL; exercised by the backend CI job"]
async fn pg_equivalent_table_names_reuse_both_indexes() {
    let store = fresh_store().await;
    let (schema,): (String,) = sqlx::query_as("SELECT current_schema()")
        .fetch_one(&store.pool)
        .await
        .unwrap();
    let qualified = format!("\"{}\".\"{}\"", schema.replace('"', "\"\""), store.table);
    SqlxPostgresStore::new(store.pool.clone())
        .with_table(AssertSqlSafe(qualified.as_str()))
        .migrate()
        .await
        .unwrap();
    for prefix in ["saysion_expiry_%", "saysion_principal_%"] {
        let (indexes,): (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM pg_index AS i JOIN pg_class AS c ON c.oid = i.indexrelid \
             WHERE i.indrelid = to_regclass($1) AND c.relname LIKE $2",
        )
        .bind(&store.table)
        .bind(prefix)
        .fetch_one(&store.pool)
        .await
        .unwrap();
        assert_eq!(indexes, 1, "{prefix}");
    }
    store.finish().await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL; exercised by the backend CI job"]
async fn pg_reuses_indexes_with_compatible_cleanup_keys() {
    let pool = sqlx::PgPool::connect(&url()).await.unwrap();
    for (definition, expected) in [
        ("(expires, id)", 1),
        (
            "(expires, id) INCLUDE (session) WHERE expires IS NOT NULL",
            1,
        ),
        ("(expires DESC, id DESC)", 1),
        ("(expires, id) WHERE expires > 100", 2),
        ("(expires) INCLUDE (id)", 2),
        ("(expires, id DESC)", 2),
        (r#"(expires, id COLLATE "C")"#, 2),
        ("(expires, id text_pattern_ops)", 2),
    ] {
        let table = format!("saysion_keys_{:016x}", rand::random::<u64>());
        sqlx::query(AssertSqlSafe(format!(
            "CREATE TABLE {table} (id TEXT PRIMARY KEY NOT NULL, expires BIGINT, session TEXT NOT NULL)"
        )))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(AssertSqlSafe(format!(
            "CREATE INDEX user_{table} ON {table} {definition}"
        )))
        .execute(&pool)
        .await
        .unwrap();
        let store = SqlxPostgresStore::new(pool.clone()).with_table(AssertSqlSafe(table.as_str()));
        store.migrate().await.unwrap();
        let (indexes,): (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM pg_index AS i JOIN pg_class AS c ON c.oid = i.indexrelid \
             WHERE i.indrelid = to_regclass($1) AND NOT i.indisprimary \
             AND c.relname NOT LIKE 'saysion_principal_%'",
        )
        .bind(&table)
        .fetch_one(&pool)
        .await
        .unwrap();
        sqlx::query(AssertSqlSafe(format!("DROP TABLE {table}")))
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(
            indexes, expected,
            "cleanup index compatibility for {definition}"
        );
    }
    pool.close().await;
}
