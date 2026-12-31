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

fn rotate_with_audit_cookie(loaded: Session) -> (Session, String, String) {
    let mut saver = loaded.clone();
    saver.regenerate();
    let new_id = saver.id();
    let new_cookie = loaded
        .into_cookie_value()
        .expect("regenerated cookie captured on lineage");
    assert_eq!(Session::id_from_cookie_value(&new_cookie).unwrap(), new_id);
    saver.set_cookie_value(new_cookie.clone());
    (saver, new_id, new_cookie)
}

#[tokio::test]
#[ignore = "requires PostgreSQL; exercised by the backend CI job"]
async fn pg_destroy_principal_except_interleaves_with_rotation_in_both_orders() {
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

            let (rotating, new_id, new_cookie) = rotate_with_audit_cookie(
                store
                    .load_session(old_cookie.clone())
                    .await
                    .unwrap()
                    .unwrap(),
            );
            let keep_id = match keep_choice {
                "sibling" => sibling_id.clone(),
                "old_id" => old_id.clone(),
                "new_id" => new_id.clone(),
                _ => unreachable!(),
            };

            let lock_key = rand::random::<i64>();
            let function = format!("{}_exc_gate", store.table);
            sqlx::query(AssertSqlSafe(format!(
                "CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $$ \
                 BEGIN PERFORM pg_advisory_xact_lock({lock_key}); RETURN OLD; END $$"
            )))
            .execute(&store.pool)
            .await
            .unwrap();
            sqlx::query(AssertSqlSafe(format!(
                "CREATE TRIGGER exc_revocation_gate AFTER DELETE ON {} \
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

            let rot_pool = sqlx::postgres::PgPoolOptions::new()
                .max_connections(1)
                .connect(&url())
                .await
                .unwrap();
            let rev_pool = sqlx::postgres::PgPoolOptions::new()
                .max_connections(1)
                .connect(&url())
                .await
                .unwrap();
            let rot_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&rot_pool)
                .await
                .unwrap();
            let rev_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&rev_pool)
                .await
                .unwrap();

            let rot_store = SqlxPostgresStore::new(rot_pool.clone())
                .with_table(AssertSqlSafe(store.table.as_str()));
            let rev_store = SqlxPostgresStore::new(rev_pool.clone())
                .with_table(AssertSqlSafe(format!("\"{}\"", store.table)));

            let keep_for_task = keep_id.clone();
            let rotate = async move { rot_store.store_session(rotating).await };
            let revoke = async move {
                rev_store
                    .destroy_principal_except("alice", &keep_for_task)
                    .await
            };

            let (rot_task, rev_task) = if rotation_first {
                let rot_task = tokio::spawn(rotate);
                wait_for_pg_lock(&store.pool, rot_pid).await;
                let rev_task = tokio::spawn(revoke);
                wait_for_pg_lock(&store.pool, rev_pid).await;
                (rot_task, rev_task)
            } else {
                let rev_task = tokio::spawn(revoke);
                wait_for_pg_lock(&store.pool, rev_pid).await;
                let rot_task = tokio::spawn(rotate);
                wait_for_pg_lock(&store.pool, rot_pid).await;
                (rot_task, rev_task)
            };

            gate.commit().await.unwrap();
            let (rot_res, rev_res) = tokio::time::timeout(Duration::from_secs(10), async {
                (rot_task.await.unwrap(), rev_task.await.unwrap())
            })
            .await
            .expect("pg selective revocation and rotation must finish without deadlock");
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

            sqlx::query(AssertSqlSafe(format!("DROP FUNCTION {function}() CASCADE")))
                .execute(&store.pool)
                .await
                .unwrap();
            rot_pool.close().await;
            rev_pool.close().await;
            store.finish().await;
        }
    }
}

#[tokio::test]
#[ignore = "requires PostgreSQL; exercised by the backend CI job"]
async fn pg_destroy_principal_session_interleaves_with_rotation_in_both_orders() {
    // 1. target_id == old_id in both commit orders (tuple lock wait in PostgreSQL).
    for rotation_first in [true, false] {
        let store = fresh_store().await;
        let mut alice = Session::new();
        alice.set_principal("alice");
        let old_id = alice.id();
        let old_cookie = store.store_session(alice).await.unwrap().unwrap();

        let (rotating, new_id, new_cookie) = rotate_with_audit_cookie(
            store
                .load_session(old_cookie.clone())
                .await
                .unwrap()
                .unwrap(),
        );

        let lock_key = rand::random::<i64>();
        let function = format!("{}_one_gate", store.table);
        sqlx::query(AssertSqlSafe(format!(
            "CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN PERFORM pg_advisory_xact_lock({lock_key}); RETURN OLD; END $$"
        )))
        .execute(&store.pool)
        .await
        .unwrap();
        sqlx::query(AssertSqlSafe(format!(
            "CREATE TRIGGER one_revocation_gate AFTER DELETE ON {} \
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

        let rot_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&url())
            .await
            .unwrap();
        let rev_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&url())
            .await
            .unwrap();
        let rot_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&rot_pool)
            .await
            .unwrap();
        let rev_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&rev_pool)
            .await
            .unwrap();

        let rot_store = SqlxPostgresStore::new(rot_pool.clone())
            .with_table(AssertSqlSafe(store.table.as_str()));
        let rev_store = SqlxPostgresStore::new(rev_pool.clone())
            .with_table(AssertSqlSafe(store.table.as_str()));

        let target = old_id.clone();
        let rotate = async move { rot_store.store_session(rotating).await };
        let revoke = async move { rev_store.destroy_principal_session("alice", &target).await };

        let (rot_task, rev_task) = if rotation_first {
            let rot_task = tokio::spawn(rotate);
            wait_for_pg_lock(&store.pool, rot_pid).await;
            let rev_task = tokio::spawn(revoke);
            wait_for_pg_lock(&store.pool, rev_pid).await;
            (rot_task, rev_task)
        } else {
            let rev_task = tokio::spawn(revoke);
            wait_for_pg_lock(&store.pool, rev_pid).await;
            let rot_task = tokio::spawn(rotate);
            wait_for_pg_lock(&store.pool, rot_pid).await;
            (rot_task, rev_task)
        };

        gate.commit().await.unwrap();
        let (rot_res, rev_res) = tokio::time::timeout(Duration::from_secs(10), async {
            (rot_task.await.unwrap(), rev_task.await.unwrap())
        })
        .await
        .unwrap();
        let revoked = rev_res.unwrap();

        assert!(store.load_session(old_cookie).await.unwrap().is_none());
        if rotation_first {
            assert!(rot_res.unwrap().is_some());
            assert!(!revoked);
            assert!(store.load_session(new_cookie).await.unwrap().is_some());
            assert_eq!(store.list_principal("alice").await.unwrap()[0].id(), new_id);
        } else {
            assert!(revoked);
            assert!(matches!(rot_res, Err(saysion::SessionError::Conflict(_))));
            assert!(store.load_session(new_cookie).await.unwrap().is_none());
            assert!(store.list_principal("alice").await.unwrap().is_empty());
        }

        sqlx::query(AssertSqlSafe(format!("DROP FUNCTION {function}() CASCADE")))
            .execute(&store.pool)
            .await
            .unwrap();
        rot_pool.close().await;
        rev_pool.close().await;
        store.finish().await;
    }

    // 2. target_id == new_id in both commit orders (Revoke->Rotate while Rotate is uncommitted in
    //    AFTER INSERT, and Rotate->Revoke immediately after Rotate commits).
    for rotate_commits_first in [false, true] {
        let store = fresh_store().await;
        let mut alice = Session::new();
        alice.set_principal("alice");
        let old_cookie = store.store_session(alice).await.unwrap().unwrap();
        let (rotating, new_id, new_cookie) = rotate_with_audit_cookie(
            store
                .load_session(old_cookie.clone())
                .await
                .unwrap()
                .unwrap(),
        );

        let lock_key = rand::random::<i64>();
        let function = format!("{}_ins_gate", store.table);
        sqlx::query(AssertSqlSafe(format!(
            "CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN PERFORM pg_advisory_xact_lock({lock_key}); RETURN NEW; END $$"
        )))
        .execute(&store.pool)
        .await
        .unwrap();
        sqlx::query(AssertSqlSafe(format!(
            "CREATE TRIGGER ins_revocation_gate AFTER INSERT ON {} \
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

        let rot_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&url())
            .await
            .unwrap();
        let rot_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&rot_pool)
            .await
            .unwrap();
        let rot_store = SqlxPostgresStore::new(rot_pool.clone())
            .with_table(AssertSqlSafe(store.table.as_str()));

        let rot_task = tokio::spawn(async move { rot_store.store_session(rotating).await });
        wait_for_pg_lock(&store.pool, rot_pid).await;

        let (rot_res, revoked) = if rotate_commits_first {
            gate.commit().await.unwrap();
            let rot_res = rot_task.await.unwrap();
            let revoked = store
                .destroy_principal_session("alice", &new_id)
                .await
                .unwrap();
            (rot_res, revoked)
        } else {
            // While `new_id` is inserted-but-uncommitted, PostgreSQL MVCC commits
            // targeted revocation first (`Ok(false)`), then rotation commits `new_id`.
            let revoked = store
                .destroy_principal_session("alice", &new_id)
                .await
                .unwrap();
            gate.commit().await.unwrap();
            let rot_res = rot_task.await.unwrap();
            (rot_res, revoked)
        };

        assert!(rot_res.unwrap().is_some());
        assert!(store.load_session(old_cookie).await.unwrap().is_none());
        if rotate_commits_first {
            assert!(revoked);
            assert!(store.load_session(new_cookie).await.unwrap().is_none());
            assert!(store.list_principal("alice").await.unwrap().is_empty());
        } else {
            assert!(!revoked);
            assert!(store.load_session(new_cookie).await.unwrap().is_some());
            assert_eq!(store.list_principal("alice").await.unwrap()[0].id(), new_id);
        }

        sqlx::query(AssertSqlSafe(format!("DROP FUNCTION {function}() CASCADE")))
            .execute(&store.pool)
            .await
            .unwrap();
        rot_pool.close().await;
        store.finish().await;
    }
}

struct PgCommitDropProxy {
    port: u16,
    armed: std::sync::Arc<std::sync::atomic::AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for PgCommitDropProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl PgCommitDropProxy {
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
                                            // Drain server response until ReadyForQuery ('Z') confirms COMMIT finished.
                                            while let Ok(n) = s_read.read(&mut buf).await {
                                                if n == 0 || buf[..n].windows(5).any(|w| w == [b'Z', 0, 0, 0, 5]) {
                                                    break;
                                                }
                                            }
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
                                let is_commit = conn_armed.load(Ordering::SeqCst)
                                    && buf[..n].windows(7).any(|w| w == b"COMMIT\0");
                                if is_commit {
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
#[ignore = "requires PostgreSQL; exercised by the backend CI job"]
async fn pg_interrupted_rotation_after_delete_after_insert_and_unknown_commit() {
    use std::str::FromStr as _;

    // 1. Interrupt after DELETE and after INSERT (backend terminated before COMMIT -> rollback).
    for (timing, ret_expr) in [("AFTER DELETE", "OLD"), ("AFTER INSERT", "NEW")] {
        let store = fresh_store().await;
        let mut alice = Session::new();
        alice.set_principal("alice");
        alice.insert("stage", timing).unwrap();
        let old_id = alice.id();
        let old_cookie = store.store_session(alice).await.unwrap().unwrap();

        let (rotating, _new_id, new_cookie) = rotate_with_audit_cookie(
            store
                .load_session(old_cookie.clone())
                .await
                .unwrap()
                .unwrap(),
        );

        let lock_key = rand::random::<i64>();
        let function = format!("{}_int_fn", store.table);
        sqlx::query(AssertSqlSafe(format!(
            "CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN PERFORM pg_advisory_xact_lock({lock_key}); RETURN {ret_expr}; END $$"
        )))
        .execute(&store.pool)
        .await
        .unwrap();
        sqlx::query(AssertSqlSafe(format!(
            "CREATE TRIGGER int_gate {timing} ON {} \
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

        let rot_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&url())
            .await
            .unwrap();
        let rot_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&rot_pool)
            .await
            .unwrap();
        let rot_store = SqlxPostgresStore::new(rot_pool.clone())
            .with_table(AssertSqlSafe(store.table.as_str()));

        let rot_task = tokio::spawn(async move { rot_store.store_session(rotating).await });
        wait_for_pg_lock(&store.pool, rot_pid).await;

        // Uncommitted replacement must not be usable for authentication.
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

        let _: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
            .bind(rot_pid)
            .fetch_one(&store.pool)
            .await
            .unwrap();
        assert!(rot_task.await.unwrap().is_err());
        gate.rollback().await.unwrap();

        let fresh_verifier = SqlxPostgresStore::from_url(&url())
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

        sqlx::query(AssertSqlSafe(format!("DROP FUNCTION {function}() CASCADE")))
            .execute(&store.pool)
            .await
            .unwrap();
        rot_pool.close().await;
        store.finish().await;
    }

    // 2. Interrupt when COMMIT outcome is unknown (server committed, COMMIT reply dropped).
    {
        let store = fresh_store().await;
        let base_opts = sqlx::postgres::PgConnectOptions::from_str(&url()).unwrap();
        let proxy =
            PgCommitDropProxy::start(base_opts.get_host().to_owned(), base_opts.get_port()).await;
        let proxy_opts = base_opts
            .host("127.0.0.1")
            .port(proxy.port)
            .ssl_mode(sqlx::postgres::PgSslMode::Disable);
        let proxy_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect_with(proxy_opts)
            .await
            .unwrap();
        let proxy_store = SqlxPostgresStore::new(proxy_pool.clone())
            .with_table(AssertSqlSafe(store.table.as_str()));

        let mut alice = Session::new();
        alice.set_principal("alice");
        let old_cookie = store.store_session(alice).await.unwrap().unwrap();
        let (rotating, new_id, new_cookie) = rotate_with_audit_cookie(
            proxy_store
                .load_session(old_cookie.clone())
                .await
                .unwrap()
                .unwrap(),
        );

        proxy.armed.store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(proxy_store.store_session(rotating).await.is_err());

        let fresh_verifier = SqlxPostgresStore::from_url(&url())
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
