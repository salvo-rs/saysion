//! SQLx-backed session stores.
//!
//! Three concrete stores are exposed, each gated behind its own
//! cargo feature:
//!
//! - `SqlxPostgresStore` (`sqlx-postgres`)
//! - `SqlxSqliteStore`   (`sqlx-sqlite`)
//! - `SqlxMySqlStore`    (`sqlx-mysql`)
//!
//! All three use a `sqlx::Pool` internally, so connections are
//! pooled and reused across tasks. Expiry timestamps are stored as
//! signed unix-second integers (`NULL` means "no expiry"), keeping
//! the schema and queries portable across backends.
//!
//! Before first use call `migrate()` once to create the table.

use std::sync::Arc;

use jiff::Timestamp;
use sqlx::{AssertSqlSafe, SqlSafeStr};

use crate::Session;

const DEFAULT_CLEANUP_BATCH_SIZE: u32 = 1_000;
const MAX_CLEANUP_BATCH_SIZE: u32 = 10_000;

struct PrebuiltSql {
    table: String,
    load: String,
    insert: String,
    update: String,
    touch: String,
    delete_one: String,
    delete_by_principal: String,
    delete_by_principal_except: String,
    list_by_principal: String,
    select_principal_session_for_delete: String,
    delete_principal_session: String,
    clear: String,
    count: String,
    count_active: String,
    cleanup: String,
}

fn cleanup_limit(limit: u32) -> crate::Result<i64> {
    if !(1..=MAX_CLEANUP_BATCH_SIZE).contains(&limit) {
        return Err(crate::SessionError::invalid_input(format!(
            "cleanup batch size must be between 1 and {MAX_CLEANUP_BATCH_SIZE}"
        )));
    }
    Ok(i64::from(limit))
}

fn expiry_index_name(table: &str) -> String {
    // Fixed-length, SQL-safe names also fit MySQL's identifier length limit.
    let hash = blake3::hash(table.as_bytes()).to_hex();
    format!("saysion_expiry_{}", &hash.as_str()[..16])
}

fn principal_index_name(table: &str) -> String {
    let hash = blake3::hash(table.as_bytes()).to_hex();
    format!("saysion_principal_{}", &hash.as_str()[..16])
}

fn unix_seconds(ts: Timestamp) -> i64 {
    ts.as_second() - i64::from(ts.subsec_nanosecond() < 0)
}

fn now_unix() -> i64 {
    unix_seconds(Timestamp::now())
}

fn expiry_unix(expiry: Option<Timestamp>) -> Option<i64> {
    // Keep the existing seconds schema. Loads include this entire second and
    // validate the exact timestamp from the serialized session afterward.
    expiry.map(unix_seconds)
}

fn parse_session(json: &str, cookie_value: &str) -> crate::Result<Option<Session>> {
    serde_json::from_str::<Session>(json)?.validate_loaded(cookie_value)
}

fn collect_principal_snapshots(
    rows: Vec<(String, String)>,
    principal: &str,
    now: Timestamp,
) -> crate::Result<Vec<crate::SessionSnapshot>> {
    let mut snapshots = Vec::with_capacity(rows.len());
    for (row_id, json) in rows {
        let snapshot = crate::SessionSnapshot::from_json(&json)?;
        if snapshot.id() != row_id {
            return Err(crate::SessionError::invalid_token(
                "stored session ID does not match record key",
            ));
        }
        if snapshot.principal() == Some(principal)
            && snapshot.expiry().is_none_or(|&expiry| expiry >= now)
        {
            snapshots.push(snapshot);
        }
    }
    snapshots.sort_by(|a, b| a.id().cmp(b.id()));
    Ok(snapshots)
}

fn inspect_principal_session_for_delete(
    json: &str,
    expected_id: &str,
    expected_principal: &str,
) -> crate::Result<bool> {
    let snapshot = crate::SessionSnapshot::from_json(json)?;
    if snapshot.id() != expected_id {
        return Err(crate::SessionError::invalid_token(
            "stored session ID does not match record key",
        ));
    }
    // The SQL cutoff only narrows candidates. A lock wait can outlast the session.
    let now = Timestamp::now();
    Ok(snapshot.principal() == Some(expected_principal)
        && snapshot.expiry().is_none_or(|&expiry| expiry >= now))
}

/// Confirm a committed write while its lifecycle guard is held. Poll the
/// backend's delete only if destruction raced with the write.
async fn finish_save<T>(
    session: Session,
    revision: crate::session::SaveRevision,
    mut write: crate::SessionWriteGuard,
    delete_written: impl Future<Output = sqlx::Result<T>>,
) -> crate::Result<Option<String>> {
    if let Err(error) = write.finish() {
        write.require_cleanup();
        delete_written.await?;
        write.confirm_removed();
        return Err(error);
    }
    session.mark_persisted();
    session.acknowledge_revision(revision);
    Ok(session.into_cookie_value())
}

async fn finish_touch<T>(
    session: Session,
    mut write: crate::SessionWriteGuard,
    delete_written: impl Future<Output = sqlx::Result<T>>,
) -> crate::Result<Option<String>> {
    if let Err(error) = write.finish() {
        write.require_cleanup();
        delete_written.await?;
        write.confirm_removed();
        return Err(error);
    }
    session.mark_persisted();
    Ok(session.into_cookie_value())
}

fn touch_prefix_args(
    id: &str,
    expiry: Option<Timestamp>,
) -> crate::Result<(String, String, String)> {
    let id_json = serde_json::to_string(id)?;
    let expiry_json = serde_json::to_string(&expiry)?;
    let expected_prefix = format!("{{\"id\":{id_json},\"expiry\":");
    let new_prefix = format!("{expected_prefix}{expiry_json}");
    Ok((expected_prefix, new_prefix, expiry_json))
}

// A duplicate identity must never overwrite another session, including when a
// caller races a first insert or a rotated identity happens to collide.
fn map_insert_error(error: sqlx::Error) -> crate::Error {
    if error
        .as_database_error()
        .is_some_and(|error| error.is_unique_violation())
    {
        crate::SessionConflict.into()
    } else {
        error.into()
    }
}

macro_rules! impl_sqlx_session_store {
    (
        store_doc: $store_doc:literal,
        name: $Store:ident,
        pool: $Pool:ty,
        max_json_bytes: $max_json_bytes:expr,
        touch_mode: $touch_mode:ident,
        revocation_mode: $revocation_mode:ident
    ) => {
        #[doc = $store_doc]
        #[derive(Clone)]
        pub struct $Store {
            pool: $Pool,
            pub(super) sql: Arc<PrebuiltSql>,
        }

        impl std::fmt::Debug for $Store {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.debug_struct(stringify!($Store))
                    .field("pool", &self.pool)
                    .field("table", &self.sql.table)
                    .finish()
            }
        }

        impl $Store {
            /// Create a store from an existing connection pool.
            pub fn new(pool: $Pool) -> Self {
                Self {
                    pool,
                    sql: build_sql("saysion_sessions".to_string()),
                }
            }

            /// Connect using a database connection URL.
            pub async fn from_url(url: &str) -> crate::Result<Self> {
                Ok(Self::new(<$Pool>::connect(url).await?))
            }

            /// Set a trusted SQL table identifier, optionally schema-qualified.
            ///
            /// String literals work directly. For a name from trusted application
            /// configuration, use [`sqlx::AssertSqlSafe`] after validating it.
            pub fn with_table(mut self, table: impl SqlSafeStr) -> Self {
                self.sql = build_sql(table.into_sql_str().as_str().to_owned());
                self
            }

            /// Delete at most 1,000 expired rows in one bounded batch.
            ///
            /// Call periodically, or use [`Self::cleanup_batch`] for a different
            /// batch size and the number of removed rows. Rows in the current
            /// second are retained until their exact expiry is certainly past.
            pub async fn cleanup(&self) -> crate::Result {
                self.cleanup_batch(DEFAULT_CLEANUP_BATCH_SIZE).await?;
                Ok(())
            }

            /// Delete one batch of expired rows, returning the number removed.
            ///
            /// `limit` must be between 1 and 10,000. Each call performs a single
            /// delete statement; callers control scheduling of subsequent batches.
            pub async fn cleanup_batch(&self, limit: u32) -> crate::Result<u64> {
                let limit = cleanup_limit(limit)?;
                Ok(impl_sqlx_session_store!(
                    @exec_sql $revocation_mode,
                    sqlx::query(AssertSqlSafe(self.sql.cleanup.as_str()))
                        .bind(now_unix())
                        .bind(limit)
                        .execute(&self.pool)
                )?
                .rows_affected())
            }

            /// Returns the total number of stored session rows, including
            /// expired rows that have not yet been removed by cleanup.
            pub async fn count(&self) -> crate::Result<i64> {
                let (n,): (i64,) = sqlx::query_as(AssertSqlSafe(self.sql.count.as_str()))
                    .fetch_one(&self.pool)
                    .await?;
                Ok(n)
            }

            /// Returns the number of active (unexpired) session rows using the
            /// indexed Unix-second `expires` column (`expires IS NULL OR
            /// expires >= now`).
            ///
            /// Because `expires` is stored at 1-second granularity (floored to
            /// whole Unix seconds so sub-second sessions remain loadable
            /// throughout their final second), rows that expired earlier within
            /// the current Unix second remain included until the next second
            /// boundary without deserializing stored JSON payloads.
            pub async fn count_active(&self) -> crate::Result<i64> {
                let (n,): (i64,) = sqlx::query_as(AssertSqlSafe(self.sql.count_active.as_str()))
                    .bind(now_unix())
                    .fetch_one(&self.pool)
                    .await?;
                Ok(n)
            }

            /// Delete all sessions bound to `principal`, returning the number of
            /// rows removed.
            ///
            /// On PostgreSQL (`LOCK TABLE`) and MySQL/InnoDB (record-locked
            /// `READ COMMITTED` coordination), in-flight identity rotations
            /// cannot escape revocation while ordinary reads remain available.
            pub async fn destroy_principal(&self, principal: &str) -> crate::Result<u64> {
                impl_sqlx_session_store!(@revoke $revocation_mode, self, principal)
            }

            /// Delete all sessions bound to `principal` except the session row
            /// whose `id` equals `keep_id`, returning the number of rows
            /// removed.
            ///
            /// On PostgreSQL (`LOCK TABLE`) and MySQL/InnoDB (record-locked
            /// `READ COMMITTED` coordination), in-flight identity rotations of
            /// sibling sessions cannot escape revocation while ordinary reads
            /// remain available.
            pub async fn destroy_principal_except(
                &self,
                principal: &str,
                keep_id: &str,
            ) -> crate::Result<u64> {
                impl_sqlx_session_store!(
                    @revoke_except $revocation_mode,
                    self,
                    principal,
                    keep_id
                )
            }

            /// Return read-only [`crate::SessionSnapshot`]s of all active
            /// (unexpired) sessions bound to `principal`, sorted by
            /// [`crate::SessionSnapshot::id`] ascending.
            pub async fn list_principal(
                &self,
                principal: &str,
            ) -> crate::Result<Vec<crate::SessionSnapshot>> {
                let now = Timestamp::now();
                let rows: Vec<(String, String)> =
                    sqlx::query_as(AssertSqlSafe(self.sql.list_by_principal.as_str()))
                        .bind(principal)
                        .bind(unix_seconds(now))
                        .fetch_all(&self.pool)
                        .await?;
                collect_principal_snapshots(rows, principal, now)
            }

            /// Atomically delete `session_id` only if it currently exists, is
            /// not expired (at exact timestamp precision), and is bound to
            /// `principal`.
            pub async fn destroy_principal_session(
                &self,
                principal: &str,
                session_id: &str,
            ) -> crate::Result<bool> {
                impl_sqlx_session_store!(
                    @revoke_one $revocation_mode,
                    self,
                    principal,
                    session_id
                )
            }
        }

        impl crate::ActiveSessionStore for $Store {
            async fn count_active(&self) -> crate::Result<u64> {
                Ok(u64::try_from(<$Store>::count_active(self).await?)?)
            }
        }

        impl crate::PrincipalSessionStore for $Store {
            async fn destroy_principal(&self, principal: &str) -> crate::Result<u64> {
                <$Store>::destroy_principal(self, principal).await
            }

            async fn destroy_principal_except(
                &self,
                principal: &str,
                keep_id: &str,
            ) -> crate::Result<u64> {
                <$Store>::destroy_principal_except(self, principal, keep_id).await
            }

            async fn list_principal(
                &self,
                principal: &str,
            ) -> crate::Result<Vec<crate::SessionSnapshot>> {
                <$Store>::list_principal(self, principal).await
            }

            async fn destroy_principal_session(
                &self,
                principal: &str,
                session_id: &str,
            ) -> crate::Result<bool> {
                <$Store>::destroy_principal_session(self, principal, session_id).await
            }
        }

        impl crate::SessionStore for $Store {
            fn capabilities(&self) -> crate::StoreCapabilities {
                crate::StoreCapabilities::SERVER_SIDE
            }

            async fn load_session(&self, cookie_value: String) -> crate::Result<Option<Session>> {
                let id = Session::id_from_cookie_value(&cookie_value)?;
                let row: Option<(String,)> = sqlx::query_as(AssertSqlSafe(self.sql.load.as_str()))
                    .bind(&id)
                    .bind(now_unix())
                    .fetch_optional(&self.pool)
                    .await?;
                match row {
                    Some((session,)) => parse_session(&session, &cookie_value),
                    None => Ok(None),
                }
            }

            async fn store_session(&self, session: Session) -> crate::Result<Option<String>> {
                let (captured, origin, write) = session
                    .begin_store_write(true, |source| {
                        let captured = source.serialize_json()?;
                        if let Some(max_bytes) = $max_json_bytes
                            && captured.json.len() > max_bytes
                        {
                            return Err(crate::SessionError::payload_too_large(
                                max_bytes,
                                format!(
                                    "serialized MySQL session exceeds the TEXT limit of {max_bytes} bytes"
                                ),
                            ));
                        }
                        Ok(captured)
                    })
                    .await?;
                let id = captured.id;
                let json = captured.json;
                let principal = captured.principal;
                let revision = captured.revision;
                let expires = expiry_unix(captured.expiry);
                if let Some(origin) = origin.as_deref().filter(|origin| *origin != id.as_str()) {
                    let applied = impl_sqlx_session_store!(
                        @exec_sql $revocation_mode,
                        async {
                            let mut tx = self.pool.begin().await?;
                            let removed = sqlx::query(AssertSqlSafe(self.sql.delete_one.as_str()))
                                .bind(origin)
                                .execute(&mut *tx)
                                .await?;
                            if removed.rows_affected() != 1 {
                                tx.rollback().await?;
                                return Ok::<bool, sqlx::Error>(false);
                            }
                            sqlx::query(AssertSqlSafe(self.sql.insert.as_str()))
                                .bind(&id)
                                .bind(expires)
                                .bind(&json)
                                .bind(principal.as_deref())
                                .execute(&mut *tx)
                                .await?;
                            tx.commit().await?;
                            Ok(true)
                        }
                    )
                    .map_err(map_insert_error)?;
                    if !applied {
                        return Err(crate::SessionConflict.into());
                    }
                } else if origin.is_some() {
                    // A loaded/saved session may only update an existing record.
                    // Deletion (including clear_store) must win over a stale save.
                    let updated = impl_sqlx_session_store!(
                        @exec_sql $revocation_mode,
                        sqlx::query(AssertSqlSafe(self.sql.update.as_str()))
                            .bind(expires)
                            .bind(&json)
                            .bind(principal.as_deref())
                            .bind(&id)
                            .execute(&self.pool)
                    )?;
                    if updated.rows_affected() != 1 {
                        return Err(crate::SessionConflict.into());
                    }
                } else {
                    impl_sqlx_session_store!(
                        @exec_sql $revocation_mode,
                        sqlx::query(AssertSqlSafe(self.sql.insert.as_str()))
                            .bind(&id)
                            .bind(expires)
                            .bind(&json)
                            .bind(principal.as_deref())
                            .execute(&self.pool)
                    )
                    .map_err(map_insert_error)?;
                }
                let delete_sql = self.sql.delete_one.as_str();
                finish_save(session, revision, write, async {
                    impl_sqlx_session_store!(
                        @exec_sql $revocation_mode,
                        sqlx::query(AssertSqlSafe(delete_sql))
                            .bind(&id)
                            .execute(&self.pool)
                    )
                })
                .await
            }

            async fn touch_session(&self, session: Session) -> crate::Result<Option<String>> {
                let Some(touch) = session.prepare_touch()? else {
                    return self.store_session(session).await;
                };
                let id = touch.id;
                let origin = touch.origin;
                let expires = expiry_unix(touch.expiry);
                let (expected_prefix, new_prefix, expiry_json) =
                    touch_prefix_args(&id, touch.expiry)?;
                let write = session.begin_backend_write(&origin, true).await?;
                let updated = impl_sqlx_session_store!(
                    @exec_touch $touch_mode,
                    self,
                    expires,
                    expected_prefix,
                    new_prefix,
                    expiry_json,
                    id
                );
                if updated.rows_affected() != 1 {
                    return Err(crate::SessionConflict.into());
                }
                let delete_sql = self.sql.delete_one.as_str();
                finish_touch(session, write, async {
                    impl_sqlx_session_store!(
                        @exec_sql $revocation_mode,
                        sqlx::query(AssertSqlSafe(delete_sql))
                            .bind(&id)
                            .execute(&self.pool)
                    )
                })
                .await
            }

            async fn destroy_session(&self, mut session: Session) -> crate::Result {
                let deletion = session.begin_delete().await?;
                if !deletion.requires_backend_delete() {
                    return Ok(());
                }
                let target_id = deletion.id();
                impl_sqlx_session_store!(
                    @exec_sql $revocation_mode,
                    sqlx::query(AssertSqlSafe(self.sql.delete_one.as_str()))
                        .bind(target_id)
                        .execute(&self.pool)
                )?;
                Ok(())
            }

            async fn clear_store(&self) -> crate::Result {
                impl_sqlx_session_store!(
                    @exec_sql $revocation_mode,
                    sqlx::query(AssertSqlSafe(self.sql.clear.as_str()))
                        .execute(&self.pool)
                )?;
                Ok(())
            }
        }
    };
    (@revoke postgres, $self:ident, $principal:ident) => {{
        let mut tx = $self.pool.begin().await?;
        // A DELETE at READ COMMITTED can wait for a rotation's source row,
        // then miss its replacement because the statement snapshot predates
        // that transaction's commit. Wait for writers before taking DELETE's
        // snapshot and exclude new writers until it commits. This lock also
        // coordinates independent stores and aliases of the same relation.
        // SHARE ROW EXCLUSIVE is self-exclusive, avoiding lock-upgrade
        // deadlocks between simultaneous revocations. It permits normal reads.
        sqlx::query(AssertSqlSafe(format!(
            "LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE",
            $self.sql.table
        )))
        .execute(&mut *tx)
        .await?;
        let removed = sqlx::query(AssertSqlSafe($self.sql.delete_by_principal.as_str()))
            .bind($principal)
            .execute(&mut *tx)
            .await?
            .rows_affected();
        tx.commit().await?;
        Ok(removed)
    }};
    (@revoke_except postgres, $self:ident, $principal:ident, $keep_id:ident) => {{
        let mut tx = $self.pool.begin().await?;
        sqlx::query(AssertSqlSafe(format!(
            "LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE",
            $self.sql.table
        )))
        .execute(&mut *tx)
        .await?;
        let removed =
            sqlx::query(AssertSqlSafe($self.sql.delete_by_principal_except.as_str()))
                .bind($principal)
                .bind($keep_id)
                .execute(&mut *tx)
                .await?
                .rows_affected();
        tx.commit().await?;
        Ok(removed)
    }};
    (@revoke sqlite, $self:ident, $principal:ident) => {
        Ok(sqlx::query(AssertSqlSafe($self.sql.delete_by_principal.as_str()))
            .bind($principal)
            .execute(&$self.pool)
            .await?
            .rows_affected())
    };
    (@revoke_except sqlite, $self:ident, $principal:ident, $keep_id:ident) => {
        Ok(
            sqlx::query(AssertSqlSafe($self.sql.delete_by_principal_except.as_str()))
                .bind($principal)
                .bind($keep_id)
                .execute(&$self.pool)
                .await?
                .rows_affected(),
        )
    };
    (@revoke mysql, $self:ident, $principal:ident) => {
        revoke_principal_mysql(&$self.pool, &$self.sql, $principal).await
    };
    (@revoke_except mysql, $self:ident, $principal:ident, $keep_id:ident) => {
        revoke_principal_except_mysql(&$self.pool, &$self.sql, $principal, $keep_id).await
    };
    (@revoke_one postgres, $self:ident, $principal:ident, $session_id:ident) => {{
        let now = Timestamp::now();
        let mut tx = $self.pool.begin().await?;
        // Acquire `ROW EXCLUSIVE` up front before `SELECT ... FOR UPDATE` (`ROW SHARE`).
        // `destroy_principal` and `destroy_principal_except` take `SHARE ROW EXCLUSIVE`,
        // which does not conflict with `ROW SHARE` but conflicts with `ROW EXCLUSIVE`.
        // Taking `ROW EXCLUSIVE` first prevents a `ROW SHARE` -> `ROW EXCLUSIVE` upgrade
        // deadlock against concurrent bulk principal revocations while still allowing
        // concurrent row-level writes and targeted revocations to run in parallel.
        sqlx::query(AssertSqlSafe(format!(
            "LOCK TABLE {} IN ROW EXCLUSIVE MODE",
            $self.sql.table
        )))
        .execute(&mut *tx)
        .await?;
        let row: Option<(String,)> = sqlx::query_as(AssertSqlSafe(
            $self.sql.select_principal_session_for_delete.as_str(),
        ))
        .bind($session_id)
        .bind($principal)
        .bind(unix_seconds(now))
        .fetch_optional(&mut *tx)
        .await?;
        let Some((json,)) = row else {
            return Ok(false);
        };
        if !inspect_principal_session_for_delete(&json, $session_id, $principal)? {
            return Ok(false);
        }
        let deleted = sqlx::query(AssertSqlSafe($self.sql.delete_principal_session.as_str()))
            .bind($session_id)
            .bind($principal)
            .execute(&mut *tx)
            .await?
            .rows_affected()
            == 1;
        tx.commit().await?;
        Ok(deleted)
    }};
    (@revoke_one mysql, $self:ident, $principal:ident, $session_id:ident) => {
        revoke_principal_session_mysql(&$self.pool, &$self.sql, $principal, $session_id).await
    };
    (@revoke_one sqlite, $self:ident, $principal:ident, $session_id:ident) => {{
        let now = Timestamp::now();
        let mut conn = $self.pool.acquire().await?;
        let mut tx = sqlx::Connection::begin_with(&mut *conn, "BEGIN IMMEDIATE").await?;
        let row: Option<(String,)> = sqlx::query_as(AssertSqlSafe(
            $self.sql.select_principal_session_for_delete.as_str(),
        ))
        .bind($session_id)
        .bind($principal)
        .bind(unix_seconds(now))
        .fetch_optional(&mut *tx)
        .await?;
        let Some((json,)) = row else {
            return Ok(false);
        };
        if !inspect_principal_session_for_delete(&json, $session_id, $principal)? {
            return Ok(false);
        }
        let deleted = sqlx::query(AssertSqlSafe($self.sql.delete_principal_session.as_str()))
            .bind($session_id)
            .bind($principal)
            .execute(&mut *tx)
            .await?
            .rows_affected()
            == 1;
        tx.commit().await?;
        Ok(deleted)
    }};
    (
        @exec_touch indexed,
        $self:ident,
        $expires:ident,
        $expected_prefix:ident,
        $new_prefix:ident,
        $expiry_json:ident,
        $id:ident
    ) => {
        sqlx::query(AssertSqlSafe($self.sql.touch.as_str()))
            .bind($expires)
            .bind(&$expected_prefix)
            .bind(&$new_prefix)
            .bind(&$expiry_json)
            .bind(&$id)
            .bind(now_unix())
            .execute(&$self.pool)
            .await?
    };
    (@exec_sql postgres, $op:expr) => {
        $op.await
    };
    (@exec_sql sqlite, $op:expr) => {
        $op.await
    };
    (@exec_sql mysql, $op:expr) => {
        retry_mysql_deadlock(|| $op).await
    };
    (
        @exec_touch positional_mysql,
        $self:ident,
        $expires:ident,
        $expected_prefix:ident,
        $new_prefix:ident,
        $expiry_json:ident,
        $id:ident
    ) => {
        retry_mysql_deadlock(|| {
            sqlx::query(AssertSqlSafe($self.sql.touch.as_str()))
                .bind($expires)
                .bind(&$expected_prefix)
                .bind(&$expected_prefix)
                .bind(&$expected_prefix)
                .bind(&$new_prefix)
                .bind(&$expected_prefix)
                .bind(&$expiry_json)
                .bind(&$id)
                .bind(now_unix())
                .bind(&$expected_prefix)
                .bind(&$expected_prefix)
                .bind(&$expected_prefix)
                .bind(&$new_prefix)
                .bind(&$expected_prefix)
                .bind(&$expiry_json)
                .execute(&$self.pool)
        })
        .await?
    };
}

// ---------- Postgres ----------

#[cfg(feature = "sqlx-postgres")]
mod pg {
    use sqlx::PgPool;

    use super::*;
    use crate::Result;

    fn build_sql(table: String) -> Arc<PrebuiltSql> {
        let load = format!(
            "SELECT session FROM {table} WHERE id = $1 AND (expires IS NULL OR expires >= $2)"
        );
        let insert = format!(
            "INSERT INTO {table} (id, expires, session, principal) VALUES ($1, $2, $3, $4)"
        );
        let update =
            format!("UPDATE {table} SET expires = $1, session = $2, principal = $3 WHERE id = $4");
        let touch = format!(
            "UPDATE {table} SET expires = $1, session = CASE \
             WHEN starts_with(session, $2) AND strpos(substr(session, char_length($2) + 1), ',\"data\":') > 0 \
             THEN $3 || substr(session, char_length($2) + strpos(substr(session, char_length($2) + 1), ',\"data\":')) \
             ELSE jsonb_set(session::jsonb, '{{expiry}}', $4::jsonb, true)::text \
             END WHERE id = $5 AND (expires IS NULL OR expires >= $6)"
        );
        let delete_one = format!("DELETE FROM {table} WHERE id = $1");
        let delete_by_principal = format!("DELETE FROM {table} WHERE principal = $1");
        let delete_by_principal_except =
            format!("DELETE FROM {table} WHERE principal = $1 AND id <> $2");
        let list_by_principal = format!(
            "SELECT id, session FROM {table} WHERE principal = $1 AND (expires IS NULL OR expires >= $2)"
        );
        let select_principal_session_for_delete = format!(
            "SELECT session FROM {table} WHERE id = $1 AND principal = $2 AND (expires IS NULL OR expires >= $3) FOR UPDATE"
        );
        let delete_principal_session =
            format!("DELETE FROM {table} WHERE id = $1 AND principal = $2");
        let clear = format!("DELETE FROM {table}");
        let count = format!("SELECT COUNT(*) FROM {table}");
        let count_active =
            format!("SELECT COUNT(*) FROM {table} WHERE expires IS NULL OR expires >= $1");
        let cleanup = format!(
            "DELETE FROM {table} WHERE expires IS NOT NULL AND expires < $1 \
             AND id IN (SELECT id FROM {table} WHERE expires IS NOT NULL AND expires < $1 \
             ORDER BY expires, id LIMIT $2 FOR UPDATE SKIP LOCKED)"
        );
        Arc::new(PrebuiltSql {
            table,
            load,
            insert,
            update,
            touch,
            delete_one,
            delete_by_principal,
            delete_by_principal_except,
            list_by_principal,
            select_principal_session_for_delete,
            delete_principal_session,
            clear,
            count,
            count_active,
            cleanup,
        })
    }

    impl_sqlx_session_store!(
        store_doc: "PostgreSQL-backed session store.",
        name: SqlxPostgresStore,
        pool: PgPool,
        max_json_bytes: Option::<usize>::None,
        touch_mode: indexed,
        revocation_mode: postgres
    );

    impl SqlxPostgresStore {
        /// Create the sessions table if it does not yet exist.
        ///
        /// Concurrent migrations in the same database are serialized through a
        /// transaction-scoped advisory lock, including table and index creation.
        pub async fn migrate(&self) -> Result {
            let table = &self.sql.table;
            let mut transaction = self.pool.begin().await?;
            // Use one database-local lock for all saysion DDL. This also covers
            // differently quoted or schema-qualified names for the same table,
            // including a relation that does not exist yet. IF NOT EXISTS alone
            // does not serialize PostgreSQL's system-catalog inserts.
            sqlx::query("SELECT pg_advisory_xact_lock($1)")
                .bind(0x7361_7973_696f_6e01_i64)
                .execute(&mut *transaction)
                .await?;
            let sql = format!(
                "CREATE TABLE IF NOT EXISTS {table} (\
                    id TEXT PRIMARY KEY NOT NULL, \
                    expires BIGINT NULL, \
                    session TEXT NOT NULL, \
                    principal TEXT NULL\
                )"
            );
            sqlx::query(AssertSqlSafe(sql))
                .execute(&mut *transaction)
                .await?;
            let add_principal =
                format!("ALTER TABLE {table} ADD COLUMN IF NOT EXISTS principal TEXT NULL");
            sqlx::query(AssertSqlSafe(add_principal))
                .execute(&mut *transaction)
                .await?;
            // Look up the relation before deriving an index name from the
            // caller's spelling. Quoted and schema-qualified aliases can refer
            // to the very same table.
            let (has_principal,): (bool,) = sqlx::query_as(
                "SELECT EXISTS (SELECT 1 FROM pg_index AS i \
                 JOIN pg_class AS c ON c.oid = i.indexrelid \
                 JOIN pg_am AS a ON a.oid = c.relam \
                 JOIN pg_attribute AS p ON p.attrelid = i.indrelid AND p.attnum = i.indkey[0] \
                 JOIN pg_opclass AS ops ON ops.oid = i.indclass[0] \
                 WHERE i.indrelid = to_regclass($1) AND i.indisvalid AND i.indisready \
                 AND a.amname = 'btree' AND i.indnkeyatts = 1 AND p.attname = 'principal' \
                 AND i.indcollation[0] = p.attcollation AND ops.opcdefault \
                 AND (i.indpred IS NULL OR pg_get_expr(i.indpred, i.indrelid) = '(principal IS NOT NULL)'))",
            )
            .bind(table)
            .fetch_one(&mut *transaction)
            .await?;
            if !has_principal {
                let principal_idx = format!(
                    "CREATE INDEX IF NOT EXISTS {} ON {} (principal) WHERE principal IS NOT NULL",
                    principal_index_name(table),
                    table
                );
                sqlx::query(AssertSqlSafe(principal_idx))
                    .execute(&mut *transaction)
                    .await?;
            }
            // A B-tree can supply the cleanup order in either scan direction.
            // Its key options are 0 for ASC NULLS LAST and 3 for DESC NULLS FIRST.
            let (indexed,): (bool,) = sqlx::query_as(
                "SELECT EXISTS (SELECT 1 FROM pg_index AS i \
                 JOIN pg_class AS c ON c.oid = i.indexrelid \
                 JOIN pg_am AS a ON a.oid = c.relam \
                 JOIN pg_attribute AS expiry ON expiry.attrelid = i.indrelid AND expiry.attnum = i.indkey[0] \
                 JOIN pg_attribute AS id ON id.attrelid = i.indrelid AND id.attnum = i.indkey[1] \
                 JOIN pg_opclass AS expiry_ops ON expiry_ops.oid = i.indclass[0] \
                 JOIN pg_opclass AS id_ops ON id_ops.oid = i.indclass[1] \
                 WHERE i.indrelid = to_regclass($1) AND i.indisvalid AND i.indisready \
                 AND a.amname = 'btree' AND i.indnkeyatts = 2 \
                 AND expiry.attname = 'expires' AND id.attname = 'id' \
                 AND i.indcollation[0] = expiry.attcollation AND i.indcollation[1] = id.attcollation \
                 AND expiry_ops.opcdefault AND id_ops.opcdefault \
                 AND i.indoption[0] IN (0, 3) AND i.indoption[0] = i.indoption[1] \
                 AND (i.indpred IS NULL OR \
                      pg_get_expr(i.indpred, i.indrelid) = '(expires IS NOT NULL)'))",
            )
            .bind(table)
            .fetch_one(&mut *transaction)
            .await?;
            if !indexed {
                let sql = format!(
                    "CREATE INDEX IF NOT EXISTS {} ON {} (expires, id) WHERE expires IS NOT NULL",
                    expiry_index_name(table),
                    table
                );
                sqlx::query(AssertSqlSafe(sql))
                    .execute(&mut *transaction)
                    .await?;
            }
            transaction.commit().await?;
            Ok(())
        }
    }
}

#[cfg(feature = "sqlx-postgres")]
pub use pg::SqlxPostgresStore;

// ---------- SQLite ----------

#[cfg(feature = "sqlx-sqlite")]
#[allow(missing_docs)]
mod sqlite {
    use sqlx::SqlitePool;

    use super::*;
    use crate::Result;

    fn index_target(table: &str) -> (String, &str) {
        let index = expiry_index_name(table);
        let mut quote = None;
        let mut characters = table.char_indices().peekable();
        while let Some((position, character)) = characters.next() {
            if let Some(delimiter) = quote {
                if character == delimiter {
                    if delimiter != ']'
                        && characters
                            .peek()
                            .is_some_and(|(_, next)| *next == delimiter)
                    {
                        characters.next();
                    } else {
                        quote = None;
                    }
                }
            } else {
                match character {
                    '"' | '\'' | '`' => quote = Some(character),
                    '[' => quote = Some(']'),
                    '.' => {
                        // SQLite qualifies the index, not the table in ON.
                        // Preserve quoted identifiers, including embedded dots.
                        return (
                            format!("{}.{}", table[..position].trim(), index),
                            table[position + 1..].trim(),
                        );
                    }
                    _ => {}
                }
            }
        }
        (index, table)
    }

    fn unquote_identifier(identifier: &str) -> String {
        for quote in ['"', '\'', '`'] {
            if let Some(inner) = identifier
                .strip_prefix(quote)
                .and_then(|value| value.strip_suffix(quote))
            {
                return inner.replace(&format!("{quote}{quote}"), &quote.to_string());
            }
        }
        identifier
            .strip_prefix('[')
            .and_then(|value| value.strip_suffix(']'))
            .unwrap_or(identifier)
            .to_owned()
    }

    // sqlite_schema retains comments and quoted identifiers in CREATE INDEX.
    // Neither can introduce a WHERE clause, even if it contains that text.
    fn index_tokens(mut sql: &str) -> impl Iterator<Item = &str> {
        std::iter::from_fn(move || {
            loop {
                sql = sql.trim_ascii_start();
                if sql.starts_with("--") {
                    sql = sql.split_once('\n').map_or("", |(_, tail)| tail);
                    continue;
                }
                if let Some(comment) = sql.strip_prefix("/*") {
                    sql = comment.split_once("*/").map_or("", |(_, tail)| tail);
                    continue;
                }
                let mut chars = sql.char_indices().peekable();
                let (_, first) = chars.next()?;
                let word = |ch: char| {
                    ch.is_ascii_alphanumeric() || matches!(ch, '_' | '$') || !ch.is_ascii()
                };
                match first {
                    '"' | '\'' | '`' | '[' => {
                        let end = if first == '[' { ']' } else { first };
                        while let Some((_, ch)) = chars.next() {
                            if ch == end
                                && (end == ']' || chars.next_if(|&(_, next)| next == end).is_none())
                            {
                                break;
                            }
                        }
                    }
                    ch if word(ch) => while chars.next_if(|&(_, next)| word(next)).is_some() {},
                    _ => {}
                }
                let (token, rest) = sql.split_at(chars.peek().map_or(sql.len(), |&(i, _)| i));
                sql = rest;
                return Some(token);
            }
        })
    }

    fn has_expiry_predicate(definition: &str) -> bool {
        let mut tokens = index_tokens(definition).peekable();
        if !tokens.any(|token| token.eq_ignore_ascii_case("WHERE")) {
            return false;
        }
        let mut groups = 0;
        while tokens.next_if_eq(&"(").is_some() {
            groups += 1;
        }
        // Grouping may enclose the complete predicate, but expires IS (NOT NULL)
        // tests for NULL instead. Quoted column names are also valid.
        let expiry = tokens.next().is_some_and(|token| {
            ["expires", "\"expires\"", "`expires`", "[expires]"]
                .iter()
                .any(|spelling| token.eq_ignore_ascii_case(spelling))
        });
        // SQLite accepts both `IS NOT NULL` and the `NOT NULL` shorthand, while
        // `expires IS (NOT NULL)` tests for NULL instead and must be rejected.
        let _ = tokens.next_if(|token| token.eq_ignore_ascii_case("IS"));
        expiry
            && ["NOT", "NULL"].into_iter().all(|expected| {
                tokens
                    .next()
                    .is_some_and(|token| token.eq_ignore_ascii_case(expected))
            })
            && (0..groups).all(|_| tokens.next() == Some(")"))
            && tokens.next().is_none()
    }

    async fn resolve_table(
        connection: &mut sqlx::SqliteConnection,
        table: &str,
    ) -> Result<Option<(String, String)>> {
        let (index, table) = index_target(table);
        let requested_schema = index
            .rsplit_once('.')
            .map(|(schema, _)| unquote_identifier(schema));
        let requested_table = unquote_identifier(table.trim());
        let mut databases: Vec<(i64, String, String)> = sqlx::query_as("PRAGMA database_list")
            .fetch_all(&mut *connection)
            .await?;
        databases.sort_by_key(
            |(sequence, name, _)| {
                if name == "temp" { -1 } else { *sequence }
            },
        );
        for (_, schema, _) in databases {
            if requested_schema
                .as_deref()
                .is_some_and(|requested| !schema.eq_ignore_ascii_case(requested))
            {
                continue;
            }
            let schema_sql = format!("\"{}\"", schema.replace('"', "\"\""));
            let relation: Option<(String,)> = sqlx::query_as(AssertSqlSafe(format!(
                "SELECT name FROM {schema_sql}.sqlite_master \
                 WHERE type = 'table' AND name = ? COLLATE NOCASE"
            )))
            .bind(&requested_table)
            .fetch_optional(&mut *connection)
            .await?;
            if let Some((name,)) = relation {
                return Ok(Some((schema, name)));
            }
        }
        Ok(None)
    }

    async fn has_principal_column_and_index(
        connection: &mut sqlx::SqliteConnection,
        table: &str,
    ) -> Result<(bool, bool)> {
        let Some((schema, name)) = resolve_table(connection, table).await? else {
            return Ok((false, false));
        };
        let cols: Vec<(String,)> = sqlx::query_as("SELECT name FROM pragma_table_info(?, ?)")
            .bind(&name)
            .bind(&schema)
            .fetch_all(&mut *connection)
            .await?;
        let has_col = cols.iter().any(|(c,)| c.eq_ignore_ascii_case("principal"));
        let indexes: Vec<(String,)> = sqlx::query_as("SELECT name FROM pragma_index_list(?, ?)")
            .bind(&name)
            .bind(&schema)
            .fetch_all(&mut *connection)
            .await?;
        let mut has_idx = false;
        for (idx_name,) in indexes {
            let columns: Vec<(Option<String>,)> = sqlx::query_as(
                "SELECT name FROM pragma_index_xinfo(?, ?) WHERE key = 1 ORDER BY seqno",
            )
            .bind(&idx_name)
            .bind(&schema)
            .fetch_all(&mut *connection)
            .await?;
            if columns.len() == 1
                && columns[0]
                    .0
                    .as_deref()
                    .is_some_and(|c| c.eq_ignore_ascii_case("principal"))
            {
                has_idx = true;
                break;
            }
        }
        Ok((has_col, has_idx))
    }

    async fn has_expiry_index(
        connection: &mut sqlx::SqliteConnection,
        table: &str,
    ) -> Result<bool> {
        let (index, table) = index_target(table);
        let requested_schema = index
            .rsplit_once('.')
            .map(|(schema, _)| unquote_identifier(schema));
        let requested_table = unquote_identifier(table.trim());
        let mut databases: Vec<(i64, String, String)> = sqlx::query_as("PRAGMA database_list")
            .fetch_all(&mut *connection)
            .await?;
        // SQLite resolves an unqualified name in temp, main, then attachment
        // order. Read metadata from that actual schema, not a raw SQL spelling.
        databases.sort_by_key(
            |(sequence, name, _)| {
                if name == "temp" { -1 } else { *sequence }
            },
        );
        for (_, schema, _) in databases {
            if requested_schema
                .as_deref()
                .is_some_and(|requested| !schema.eq_ignore_ascii_case(requested))
            {
                continue;
            }
            let schema_sql = format!("\"{}\"", schema.replace('"', "\"\""));
            let relation: Option<(String,)> = sqlx::query_as(AssertSqlSafe(format!(
                "SELECT name FROM {schema_sql}.sqlite_master \
                 WHERE type = 'table' AND name = ? COLLATE NOCASE"
            )))
            .bind(&requested_table)
            .fetch_optional(&mut *connection)
            .await?;
            let Some((name,)) = relation else { continue };
            let indexes: Vec<(String, i64)> =
                sqlx::query_as("SELECT name, partial FROM pragma_index_list(?, ?)")
                    .bind(&name)
                    .bind(&schema)
                    .fetch_all(&mut *connection)
                    .await?;
            for (name, partial) in indexes {
                let columns: Vec<(Option<String>, i64, String)> = sqlx::query_as(
                    "SELECT name, \"desc\", coll FROM pragma_index_xinfo(?, ?) \
                     WHERE key = 1 ORDER BY seqno",
                )
                .bind(&name)
                .bind(&schema)
                .fetch_all(&mut *connection)
                .await?;
                if columns.len() != 2
                    || columns.iter().zip(["expires", "id"]).any(
                        |((name, descending, collation), expected)| {
                            !name
                                .as_deref()
                                .is_some_and(|name| name.eq_ignore_ascii_case(expected))
                                || *descending != 0
                                || !collation.eq_ignore_ascii_case("BINARY")
                        },
                    )
                {
                    continue;
                }
                if partial == 0 {
                    return Ok(true);
                }
                let (definition,): (String,) = sqlx::query_as(AssertSqlSafe(format!(
                    "SELECT sql FROM {schema_sql}.sqlite_master WHERE name = ? AND type = 'index'"
                )))
                .bind(&name)
                .fetch_one(&mut *connection)
                .await?;
                if has_expiry_predicate(&definition) {
                    return Ok(true);
                }
            }
            return Ok(false);
        }
        Ok(false)
    }

    fn build_sql(table: String) -> Arc<PrebuiltSql> {
        let load = format!(
            "SELECT session FROM {table} WHERE id = ? AND (expires IS NULL OR expires >= ?)"
        );
        let insert =
            format!("INSERT INTO {table} (id, expires, session, principal) VALUES (?, ?, ?, ?)");
        let update =
            format!("UPDATE {table} SET expires = ?, session = ?, principal = ? WHERE id = ?");
        let touch = format!(
            "UPDATE {table} SET expires = ?1, session = CASE \
             WHEN substr(session, 1, length(?2)) = ?2 AND instr(substr(session, length(?2) + 1), ',\"data\":') > 0 \
             THEN ?3 || substr(session, length(?2) + instr(substr(session, length(?2) + 1), ',\"data\":')) \
             ELSE json_set(session, '$.expiry', json(?4)) \
             END WHERE id = ?5 AND (expires IS NULL OR expires >= ?6)"
        );
        let delete_one = format!("DELETE FROM {table} WHERE id = ?");
        let delete_by_principal = format!("DELETE FROM {table} WHERE principal = ?");
        let delete_by_principal_except =
            format!("DELETE FROM {table} WHERE principal = ? AND id <> ?");
        let list_by_principal = format!(
            "SELECT id, session FROM {table} WHERE principal = ? AND (expires IS NULL OR expires >= ?)"
        );
        let select_principal_session_for_delete = format!(
            "SELECT session FROM {table} WHERE id = ? AND principal = ? AND (expires IS NULL OR expires >= ?)"
        );
        let delete_principal_session =
            format!("DELETE FROM {table} WHERE id = ? AND principal = ?");
        let clear = format!("DELETE FROM {table}");
        let count = format!("SELECT COUNT(*) FROM {table}");
        let count_active =
            format!("SELECT COUNT(*) FROM {table} WHERE expires IS NULL OR expires >= ?");
        let cleanup = format!(
            "DELETE FROM {table} WHERE expires IS NOT NULL AND expires < ?1 \
             AND id IN (SELECT id FROM {table} WHERE expires IS NOT NULL AND expires < ?1 \
             ORDER BY expires, id LIMIT ?2)"
        );
        Arc::new(PrebuiltSql {
            table,
            load,
            insert,
            update,
            touch,
            delete_one,
            delete_by_principal,
            delete_by_principal_except,
            list_by_principal,
            select_principal_session_for_delete,
            delete_principal_session,
            clear,
            count,
            count_active,
            cleanup,
        })
    }

    impl_sqlx_session_store!(
        store_doc: "SQLite-backed session store.",
        name: SqlxSqliteStore,
        pool: SqlitePool,
        max_json_bytes: Option::<usize>::None,
        touch_mode: indexed,
        revocation_mode: sqlite
    );

    impl SqlxSqliteStore {
        /// Open or create a file-backed SQLite database tuned for concurrent
        /// session workloads (`WAL` journal mode, `NORMAL` synchronous
        /// durability, and a 5-second `busy_timeout`).
        pub async fn connect_wal(path: impl AsRef<std::path::Path>) -> Result<Self> {
            let options = sqlx::sqlite::SqliteConnectOptions::new()
                .filename(path)
                .create_if_missing(true)
                .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
                .synchronous(sqlx::sqlite::SqliteSynchronous::Normal)
                .busy_timeout(std::time::Duration::from_secs(5));
            Ok(Self::new(SqlitePool::connect_with(options).await?))
        }

        pub async fn migrate(&self) -> Result {
            use sqlx::Connection as _;

            let table_name = &self.sql.table;
            let mut connection = self.pool.acquire().await?;
            // Acquire SQLite's write lock up front so concurrent migrations
            // using different aliases for the same table inspect and create the
            // cleanup index atomically, rolling back cleanly on cancellation.
            let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
            let sql = format!(
                "CREATE TABLE IF NOT EXISTS {table_name} (\
                    id TEXT PRIMARY KEY NOT NULL, \
                    expires INTEGER NULL, \
                    session TEXT NOT NULL, \
                    principal TEXT NULL\
                )"
            );
            sqlx::query(AssertSqlSafe(sql)).execute(&mut *tx).await?;
            let (has_principal_col, has_principal_idx) =
                has_principal_column_and_index(&mut tx, table_name).await?;
            if !has_principal_col {
                sqlx::query(AssertSqlSafe(format!(
                    "ALTER TABLE {table_name} ADD COLUMN principal TEXT NULL"
                )))
                .execute(&mut *tx)
                .await?;
            }
            if !has_principal_idx {
                let (expiry_idx, target_table) = index_target(table_name);
                let principal_idx = match expiry_idx.rsplit_once('.') {
                    Some((schema, _)) => format!("{schema}.{}", principal_index_name(table_name)),
                    None => principal_index_name(table_name),
                };
                sqlx::query(AssertSqlSafe(format!(
                    "CREATE INDEX IF NOT EXISTS {principal_idx} ON {target_table} (principal) WHERE principal IS NOT NULL"
                )))
                .execute(&mut *tx)
                .await?;
            }
            if !has_expiry_index(&mut tx, table_name).await? {
                let (index, table) = index_target(table_name);
                let sql = format!(
                    "CREATE INDEX IF NOT EXISTS {index} ON {table} (expires, id) WHERE expires IS NOT NULL"
                );
                sqlx::query(AssertSqlSafe(sql)).execute(&mut *tx).await?;
            }
            tx.commit().await?;
            Ok(())
        }
    }
}

#[cfg(feature = "sqlx-sqlite")]
pub use sqlite::SqlxSqliteStore;

// ---------- MySQL ----------

#[cfg(feature = "sqlx-mysql")]
#[allow(missing_docs)]
mod mysql {
    use sqlx::{MySqlPool, Row, ValueRef};

    use super::*;
    use crate::Result;

    const MYSQL_MIGRATE_LOCK: &str = "saysion_migrate_v1";
    const MYSQL_MIGRATE_LOCK_TIMEOUT_SECS: i32 = 30;

    /// Detaches a pooled MySQL connection if dropped before explicitly
    /// releasing its session-level `GET_LOCK`, preventing cancelled or failed
    /// migrations from returning a still-locked connection to the pool.
    struct MysqlMigrateLockGuard {
        conn: Option<sqlx::pool::PoolConnection<sqlx::MySql>>,
        released: bool,
    }

    impl MysqlMigrateLockGuard {
        fn new(conn: sqlx::pool::PoolConnection<sqlx::MySql>) -> Self {
            Self {
                conn: Some(conn),
                released: false,
            }
        }

        fn conn_mut(&mut self) -> &mut sqlx::MySqlConnection {
            self.conn.as_mut().expect("migration connection active")
        }

        async fn release(mut self) -> Result {
            let _: (Option<i64>,) = sqlx::query_as("SELECT RELEASE_LOCK(?)")
                .bind(MYSQL_MIGRATE_LOCK)
                .fetch_one(self.conn_mut())
                .await?;
            // Disarm detach-on-drop only after the server confirms RELEASE_LOCK,
            // so cancellation during the await still closes the connection.
            self.released = true;
            Ok(())
        }
    }

    impl Drop for MysqlMigrateLockGuard {
        fn drop(&mut self) {
            if !self.released
                && let Some(conn) = self.conn.take()
            {
                let _ = conn.detach();
            }
        }
    }

    fn metadata_flag(row: &sqlx::mysql::MySqlRow, name: &str, enabled: &[u8]) -> Result<bool> {
        match row.try_get::<&[u8], _>(name) {
            Ok(value) => Ok(value == enabled),
            Err(sqlx::Error::ColumnNotFound(_)) => Ok(true),
            Err(error) => Err(error.into()),
        }
    }

    async fn existing_indexes(
        connection: &mut sqlx::MySqlConnection,
        table: &str,
    ) -> Result<(bool, bool)> {
        let rows = sqlx::query(AssertSqlSafe(format!("SHOW INDEX FROM {table}")))
            .fetch_all(connection)
            .await?;
        let mut indexes =
            std::collections::HashMap::<&[u8], Vec<(u64, Option<&[u8]>, bool)>>::new();
        // SHOW INDEX can label text fields (notably Index_type) as VARBINARY
        // on MySQL 8. Compare their wire bytes for both text and binary collations.
        for row in &rows {
            let name: &[u8] = row.try_get("Key_name")?;
            let sequence: u64 = row.try_get("Seq_in_index")?;
            let column: Option<&[u8]> = row.try_get("Column_name")?;
            let full_column = row.try_get_raw("Sub_part")?.is_null();
            let order: Option<&[u8]> = row.try_get("Collation")?;
            let kind: &[u8] = row.try_get("Index_type")?;
            // MySQL calls this Visible; MariaDB calls its inverse Ignored.
            let visible =
                metadata_flag(row, "Visible", b"YES")? && metadata_flag(row, "Ignored", b"NO")?;
            let usable = visible && kind == b"BTREE" && full_column && order == Some(b"A");
            indexes
                .entry(name)
                .or_default()
                .push((sequence, column, usable));
        }
        let mut has_principal = false;
        let mut has_expiry = false;
        for columns in indexes.values_mut() {
            columns.sort_by_key(|(sequence, ..)| *sequence);
            let matches = |expected: &[&[u8]]| {
                columns.len() == expected.len()
                    && columns.iter().zip(expected).enumerate().all(
                        |(position, ((sequence, name, usable), expected))| {
                            *sequence == position as u64 + 1
                                && *usable
                                && name.is_some_and(|name| name.eq_ignore_ascii_case(expected))
                        },
                    )
            };
            has_principal |= matches(&[b"principal"]);
            has_expiry |= matches(&[b"expires", b"id"]);
        }
        Ok((has_principal, has_expiry))
    }

    // MySQL TEXT is byte-limited. Reject before dispatch even when the server's
    // SQL mode would otherwise truncate the value and return only a warning.
    const MAX_SESSION_JSON_BYTES: usize = 65_535;

    fn table_status_target(table: &str) -> (String, String) {
        let mut quoted = None;
        let mut characters = table.char_indices().peekable();
        let mut separator = None;
        while let Some((position, character)) = characters.next() {
            if let Some(delimiter) = quoted {
                if character == delimiter {
                    if characters
                        .peek()
                        .is_some_and(|(_, next)| *next == delimiter)
                    {
                        characters.next();
                    } else {
                        quoted = None;
                    }
                }
            } else if matches!(character, '`' | '"') {
                quoted = Some(character);
            } else if character == '.' {
                separator = Some(position);
                break;
            }
        }
        let (database, name) = match separator {
            Some(position) => (
                format!("FROM {}", table[..position].trim()),
                table[position + 1..].trim(),
            ),
            None => (String::new(), table.trim()),
        };
        let name = if let Some(value) = name.strip_prefix('`').and_then(|s| s.strip_suffix('`')) {
            value.replace("``", "`")
        } else if let Some(value) = name.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
            value.replace("\"\"", "\"")
        } else {
            name.to_owned()
        };
        (database, name)
    }

    #[cfg(test)]
    mod migration_tests {
        #[test]
        fn status_lookup_preserves_qualified_and_quoted_identifiers() {
            for (table, database, name) in [
                ("sessions", "", "sessions"),
                ("app.sessions", "FROM app", "sessions"),
                ("`app.db`.`session.table`", "FROM `app.db`", "session.table"),
                (
                    "`app``db`.`session``table`",
                    "FROM `app``db`",
                    "session`table",
                ),
                (
                    "\"app.db\".\"session.table\"",
                    "FROM \"app.db\"",
                    "session.table",
                ),
            ] {
                assert_eq!(
                    super::table_status_target(table),
                    (database.to_owned(), name.to_owned())
                );
            }
        }
    }

    fn build_sql(table: String) -> Arc<PrebuiltSql> {
        let load = format!(
            "SELECT session FROM {table} WHERE id = ? AND (expires IS NULL OR expires >= ?)"
        );
        let insert =
            format!("INSERT INTO {table} (id, expires, session, principal) VALUES (?, ?, ?, ?)");
        let update =
            format!("UPDATE {table} SET expires = ?, session = ?, principal = ? WHERE id = ?");
        // Check the actual post-touch JSON in the same statement, including
        // legacy layouts, before a permissive SQL mode can truncate TEXT.
        let updated_json = "CASE \
             WHEN LEFT(session, CHAR_LENGTH(?)) = ? AND LOCATE(',\"data\":', session, CHAR_LENGTH(?) + 1) > 0 \
             THEN CONCAT(?, SUBSTRING(session, LOCATE(',\"data\":', session, CHAR_LENGTH(?) + 1))) \
             ELSE JSON_SET(session, '$.expiry', CAST(? AS JSON)) \
             END";
        let touch = format!(
            "UPDATE {table} SET expires = ?, session = {updated_json} \
             WHERE id = ? AND (expires IS NULL OR expires >= ?) \
             AND OCTET_LENGTH({updated_json}) <= {MAX_SESSION_JSON_BYTES}"
        );
        let delete_one = format!("DELETE FROM {table} WHERE id = ?");
        let delete_by_principal = format!("DELETE FROM {table} WHERE principal = ?");
        let delete_by_principal_except =
            format!("DELETE FROM {table} WHERE principal = ? AND id <> ?");
        let list_by_principal = format!(
            "SELECT id, session FROM {table} WHERE principal = ? AND (expires IS NULL OR expires >= ?)"
        );
        let select_principal_session_for_delete = format!(
            "SELECT session FROM {table} WHERE id = ? AND principal = ? AND (expires IS NULL OR expires >= ?) FOR UPDATE"
        );
        let delete_principal_session =
            format!("DELETE FROM {table} WHERE id = ? AND principal = ?");
        let clear = format!("DELETE FROM {table}");
        let count = format!("SELECT COUNT(*) FROM {table}");
        let count_active =
            format!("SELECT COUNT(*) FROM {table} WHERE expires IS NULL OR expires >= ?");
        let cleanup = format!(
            "DELETE FROM {table} WHERE expires IS NOT NULL AND expires < ? \
             ORDER BY expires, id LIMIT ?"
        );
        Arc::new(PrebuiltSql {
            table,
            load,
            insert,
            update,
            touch,
            delete_one,
            delete_by_principal,
            delete_by_principal_except,
            list_by_principal,
            select_principal_session_for_delete,
            delete_principal_session,
            clear,
            count,
            count_active,
            cleanup,
        })
    }

    /// Detaches a pooled MySQL connection if dropped after issuing a one-shot
    /// `SET TRANSACTION ISOLATION LEVEL READ COMMITTED` before `BEGIN` has
    /// consumed that setting on the server, preventing cancellation or setup
    /// errors from returning a connection with a pending transaction-isolation
    /// override to the pool.
    struct MysqlReadCommittedConn {
        conn: Option<sqlx::pool::PoolConnection<sqlx::MySql>>,
        armed: bool,
    }

    impl MysqlReadCommittedConn {
        fn new(conn: sqlx::pool::PoolConnection<sqlx::MySql>) -> Self {
            Self {
                conn: Some(conn),
                armed: true,
            }
        }

        fn conn_mut(&mut self) -> &mut sqlx::MySqlConnection {
            self.conn.as_mut().expect("pooled MySQL connection active")
        }

        async fn begin(
            &mut self,
        ) -> std::result::Result<sqlx::Transaction<'_, sqlx::MySql>, sqlx::Error> {
            use sqlx::Acquire as _;

            let conn = self.conn.as_mut().expect("pooled MySQL connection active");
            let tx = conn.begin().await?;
            // Once BEGIN succeeds, MySQL binds the one-shot isolation override
            // to this transaction; COMMIT or ROLLBACK automatically restores
            // the connection's SESSION isolation level.
            self.armed = false;
            Ok(tx)
        }
    }

    impl Drop for MysqlReadCommittedConn {
        fn drop(&mut self) {
            if self.armed
                && let Some(conn) = self.conn.take()
            {
                let _ = conn.detach();
            }
        }
    }

    async fn begin_read_committed(
        pool: &MySqlPool,
    ) -> std::result::Result<MysqlReadCommittedConn, sqlx::Error> {
        let mut guard = MysqlReadCommittedConn::new(pool.acquire().await?);
        sqlx::raw_sql("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(guard.conn_mut())
            .await?;
        Ok(guard)
    }

    const MAX_MYSQL_DEADLOCK_RETRIES: u8 = 8;

    fn is_mysql_deadlock(error: &sqlx::Error) -> bool {
        error
            .as_database_error()
            .and_then(|db| db.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
            .is_some_and(|mysql| mysql.number() == 1213)
    }

    async fn retry_mysql_deadlock<T, F, Fut>(mut op: F) -> std::result::Result<T, sqlx::Error>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = std::result::Result<T, sqlx::Error>>,
    {
        let mut attempts = 0_u8;
        loop {
            match op().await {
                Ok(value) => return Ok(value),
                Err(error)
                    if is_mysql_deadlock(&error) && attempts < MAX_MYSQL_DEADLOCK_RETRIES =>
                {
                    attempts += 1;
                    tokio::task::yield_now().await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    async fn revoke_principal_mysql(
        pool: &MySqlPool,
        sql: &PrebuiltSql,
        principal: &str,
    ) -> Result<u64> {
        let lock_sql = format!(
            "SELECT id FROM {} WHERE principal = ? FOR UPDATE",
            sql.table
        );
        let check_sql = format!("SELECT 1 FROM {} WHERE principal = ? LIMIT 1", sql.table);
        Ok(retry_mysql_deadlock(|| async {
            let mut rc_conn = begin_read_committed(pool).await?;
            let mut tx = rc_conn.begin().await?;
            let mut total_removed = 0_u64;
            loop {
                let _: Vec<(String,)> = sqlx::query_as(AssertSqlSafe(lock_sql.as_str()))
                    .bind(principal)
                    .fetch_all(&mut *tx)
                    .await?;
                total_removed += sqlx::query(AssertSqlSafe(sql.delete_by_principal.as_str()))
                    .bind(principal)
                    .execute(&mut *tx)
                    .await?
                    .rows_affected();
                let remaining: Option<(i32,)> = sqlx::query_as(AssertSqlSafe(check_sql.as_str()))
                    .bind(principal)
                    .fetch_optional(&mut *tx)
                    .await?;
                if remaining.is_none() {
                    break;
                }
            }
            tx.commit().await?;
            Ok(total_removed)
        })
        .await?)
    }

    async fn revoke_principal_except_mysql(
        pool: &MySqlPool,
        sql: &PrebuiltSql,
        principal: &str,
        keep_id: &str,
    ) -> Result<u64> {
        let lock_sql = format!(
            "SELECT id FROM {} WHERE principal = ? FOR UPDATE",
            sql.table
        );
        let check_sql = format!(
            "SELECT 1 FROM {} WHERE principal = ? AND id <> ? LIMIT 1",
            sql.table
        );
        Ok(retry_mysql_deadlock(|| async {
            let mut rc_conn = begin_read_committed(pool).await?;
            let mut tx = rc_conn.begin().await?;
            let mut total_removed = 0_u64;
            loop {
                let _: Vec<(String,)> = sqlx::query_as(AssertSqlSafe(lock_sql.as_str()))
                    .bind(principal)
                    .fetch_all(&mut *tx)
                    .await?;
                total_removed +=
                    sqlx::query(AssertSqlSafe(sql.delete_by_principal_except.as_str()))
                        .bind(principal)
                        .bind(keep_id)
                        .execute(&mut *tx)
                        .await?
                        .rows_affected();
                let remaining: Option<(i32,)> = sqlx::query_as(AssertSqlSafe(check_sql.as_str()))
                    .bind(principal)
                    .bind(keep_id)
                    .fetch_optional(&mut *tx)
                    .await?;
                if remaining.is_none() {
                    break;
                }
            }
            tx.commit().await?;
            Ok(total_removed)
        })
        .await?)
    }

    async fn revoke_principal_session_mysql(
        pool: &MySqlPool,
        sql: &PrebuiltSql,
        principal: &str,
        session_id: &str,
    ) -> Result<bool> {
        retry_mysql_deadlock(|| async {
            let now = Timestamp::now();
            let mut rc_conn = begin_read_committed(pool).await?;
            let mut tx = rc_conn.begin().await?;
            let row: Option<(String,)> = sqlx::query_as(AssertSqlSafe(
                sql.select_principal_session_for_delete.as_str(),
            ))
            .bind(session_id)
            .bind(principal)
            .bind(unix_seconds(now))
            .fetch_optional(&mut *tx)
            .await?;
            let Some((json,)) = row else {
                tx.rollback().await?;
                return Ok(Ok(false));
            };
            match inspect_principal_session_for_delete(&json, session_id, principal) {
                Ok(true) => {}
                Ok(false) => {
                    tx.rollback().await?;
                    return Ok(Ok(false));
                }
                Err(invalid) => {
                    tx.rollback().await?;
                    return Ok(Err(invalid));
                }
            }
            let deleted = sqlx::query(AssertSqlSafe(sql.delete_principal_session.as_str()))
                .bind(session_id)
                .bind(principal)
                .execute(&mut *tx)
                .await?
                .rows_affected()
                == 1;
            tx.commit().await?;
            Ok(Ok(deleted))
        })
        .await?
    }

    impl_sqlx_session_store!(
        store_doc: "MySQL/MariaDB-backed session store.",
        name: SqlxMySqlStore,
        pool: MySqlPool,
        max_json_bytes: Some(MAX_SESSION_JSON_BYTES),
        touch_mode: positional_mysql,
        revocation_mode: mysql
    );

    impl SqlxMySqlStore {
        pub async fn migrate(&self) -> Result {
            let table = &self.sql.table;
            // Reuse this connection for DDL and metadata so a single-connection
            // pool never waits for itself while checking engine and charset,
            // and guard it before awaiting GET_LOCK so cancellation cannot
            // return a potentially locked connection to the pool.
            let mut guard = MysqlMigrateLockGuard::new(self.pool.acquire().await?);
            let (acquired,): (Option<i64>,) = sqlx::query_as("SELECT GET_LOCK(?, ?)")
                .bind(MYSQL_MIGRATE_LOCK)
                .bind(MYSQL_MIGRATE_LOCK_TIMEOUT_SECS)
                .fetch_one(guard.conn_mut())
                .await?;
            if acquired != Some(1) {
                return Err(crate::SessionError::invalid_input(
                    "timed out waiting for MySQL session migration lock",
                ));
            }
            let sql = format!(
                "CREATE TABLE IF NOT EXISTS {table} (\
                    id VARCHAR(128) PRIMARY KEY NOT NULL, \
                    expires BIGINT NULL, \
                    session TEXT CHARACTER SET utf8mb4 NOT NULL, \
                    principal VARBINARY(1020) NULL\
                ) ENGINE=InnoDB"
            );
            sqlx::query(AssertSqlSafe(sql))
                .execute(guard.conn_mut())
                .await?;
            let (database, name) = table_status_target(table);
            let statuses = sqlx::query(AssertSqlSafe(format!(
                "SHOW TABLE STATUS {database} WHERE Name = ?"
            )))
            .bind(&name)
            .fetch_all(guard.conn_mut())
            .await?;
            // Metadata collation can match more than one case-sensitive table.
            // Prefer the exact name; a sole folded match covers deployments
            // configured with lower_case_table_names.
            let status = statuses
                .iter()
                .find(|row| row.try_get::<&str, _>("Name").ok() == Some(name.as_str()))
                .or_else(|| (statuses.len() == 1).then(|| &statuses[0]))
                .ok_or_else(|| {
                    crate::SessionError::invalid_input("could not identify MySQL session table")
                })?;
            let engine: Option<String> = status.try_get("Engine")?;
            if !engine
                .as_deref()
                .is_some_and(|name| name.eq_ignore_ascii_case("InnoDB"))
            {
                return Err(crate::SessionError::invalid_input(
                    "MySQL session table must use InnoDB for atomic rotation; convert the existing table explicitly before using this store",
                ));
            }
            // Connection encoding does not change the storage charset of an
            // existing column. Reject incompatible legacy tables instead of
            // allowing strict-mode failures or non-strict character replacement.
            let column = sqlx::query(AssertSqlSafe(format!(
                "SHOW FULL COLUMNS FROM {table} LIKE 'session'"
            )))
            .fetch_one(guard.conn_mut())
            .await?;
            let collation: Option<String> = column.try_get("Collation")?;
            if !collation
                .as_deref()
                .is_some_and(|name| name.starts_with("utf8mb4_"))
            {
                return Err(crate::SessionError::invalid_input(
                    "MySQL session column must use utf8mb4; migrate the existing column explicitly before using this store",
                ));
            }
            let principal_col = sqlx::query(AssertSqlSafe(format!(
                "SHOW COLUMNS FROM {table} LIKE 'principal'"
            )))
            .fetch_optional(guard.conn_mut())
            .await?;
            if principal_col.is_none() {
                sqlx::query(AssertSqlSafe(format!(
                    "ALTER TABLE {table} ADD COLUMN principal VARBINARY(1020) NULL"
                )))
                .execute(guard.conn_mut())
                .await?;
            }
            let (has_principal, has_expiry) = existing_indexes(guard.conn_mut(), table).await?;
            if !has_principal {
                let principal_idx_sql = format!(
                    "CREATE INDEX {} ON {} (principal)",
                    principal_index_name(table),
                    table
                );
                if let Err(error) = sqlx::query(AssertSqlSafe(principal_idx_sql))
                    .execute(guard.conn_mut())
                    .await
                {
                    let duplicate = error
                        .as_database_error()
                        .and_then(|error| {
                            error.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                        })
                        .is_some_and(|error| error.number() == 1061);
                    if !duplicate {
                        return Err(error.into());
                    }
                }
            }
            if !has_expiry {
                let sql = format!(
                    "CREATE INDEX {} ON {} (expires, id)",
                    expiry_index_name(table),
                    table
                );
                if let Err(error) = sqlx::query(AssertSqlSafe(sql))
                    .execute(guard.conn_mut())
                    .await
                {
                    // MySQL has no CREATE INDEX IF NOT EXISTS. Only suppress the
                    // precise duplicate-index error, including concurrent startups.
                    let duplicate = error
                        .as_database_error()
                        .and_then(|error| {
                            error.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                        })
                        .is_some_and(|error| error.number() == 1061);
                    if !duplicate {
                        return Err(error.into());
                    }
                }
            }
            guard.release().await
        }
    }
}

#[cfg(feature = "sqlx-mysql")]
pub use mysql::SqlxMySqlStore;

#[cfg(test)]
mod sql_builder_tests {
    #[cfg(feature = "sqlx-postgres")]
    #[tokio::test]
    async fn postgres_prebuilt_sql_uses_expected_predicates() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://unused:unused@127.0.0.1:9/unused")
            .unwrap();
        let store = super::SqlxPostgresStore::new(pool).with_table("app.sessions");
        assert_eq!(
            store.sql.delete_by_principal_except,
            "DELETE FROM app.sessions WHERE principal = $1 AND id <> $2"
        );
        assert_eq!(
            store.sql.list_by_principal,
            "SELECT id, session FROM app.sessions WHERE principal = $1 AND (expires IS NULL OR expires >= $2)"
        );
        assert_eq!(
            store.sql.select_principal_session_for_delete,
            "SELECT session FROM app.sessions WHERE id = $1 AND principal = $2 AND (expires IS NULL OR expires >= $3) FOR UPDATE"
        );
        assert_eq!(
            store.sql.delete_principal_session,
            "DELETE FROM app.sessions WHERE id = $1 AND principal = $2"
        );
        assert_eq!(
            store.sql.count_active,
            "SELECT COUNT(*) FROM app.sessions WHERE expires IS NULL OR expires >= $1"
        );
    }

    #[cfg(feature = "sqlx-sqlite")]
    #[tokio::test]
    async fn sqlite_prebuilt_sql_uses_expected_predicates() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .connect_lazy("sqlite::memory:")
            .unwrap();
        let store = super::SqlxSqliteStore::new(pool).with_table("sessions");
        assert_eq!(
            store.sql.delete_by_principal_except,
            "DELETE FROM sessions WHERE principal = ? AND id <> ?"
        );
        assert_eq!(
            store.sql.list_by_principal,
            "SELECT id, session FROM sessions WHERE principal = ? AND (expires IS NULL OR expires >= ?)"
        );
        assert_eq!(
            store.sql.select_principal_session_for_delete,
            "SELECT session FROM sessions WHERE id = ? AND principal = ? AND (expires IS NULL OR expires >= ?)"
        );
        assert_eq!(
            store.sql.delete_principal_session,
            "DELETE FROM sessions WHERE id = ? AND principal = ?"
        );
        assert_eq!(
            store.sql.count_active,
            "SELECT COUNT(*) FROM sessions WHERE expires IS NULL OR expires >= ?"
        );
    }

    #[cfg(feature = "sqlx-mysql")]
    #[tokio::test]
    async fn mysql_prebuilt_sql_uses_expected_predicates() {
        let pool = sqlx::mysql::MySqlPoolOptions::new()
            .connect_lazy("mysql://unused:unused@127.0.0.1:9/unused")
            .unwrap();
        let store = super::SqlxMySqlStore::new(pool).with_table("`app`.`sessions`");
        assert_eq!(
            store.sql.delete_by_principal_except,
            "DELETE FROM `app`.`sessions` WHERE principal = ? AND id <> ?"
        );
        assert_eq!(
            store.sql.list_by_principal,
            "SELECT id, session FROM `app`.`sessions` WHERE principal = ? AND (expires IS NULL OR expires >= ?)"
        );
        assert_eq!(
            store.sql.select_principal_session_for_delete,
            "SELECT session FROM `app`.`sessions` WHERE id = ? AND principal = ? AND (expires IS NULL OR expires >= ?) FOR UPDATE"
        );
        assert_eq!(
            store.sql.delete_principal_session,
            "DELETE FROM `app`.`sessions` WHERE id = ? AND principal = ?"
        );
        assert_eq!(
            store.sql.count_active,
            "SELECT COUNT(*) FROM `app`.`sessions` WHERE expires IS NULL OR expires >= ?"
        );
    }
}
