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

use sqlx::{AssertSqlSafe, SqlSafeStr};
use time::OffsetDateTime;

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
    clear: String,
    count: String,
    cleanup: String,
}

fn cleanup_limit(limit: u32) -> crate::Result<i64> {
    anyhow::ensure!(
        (1..=MAX_CLEANUP_BATCH_SIZE).contains(&limit),
        "cleanup batch size must be between 1 and {MAX_CLEANUP_BATCH_SIZE}"
    );
    Ok(i64::from(limit))
}

fn expiry_index_name(table: &str) -> String {
    // Fixed-length, SQL-safe names also fit MySQL's identifier length limit.
    let hash = blake3::hash(table.as_bytes()).to_hex();
    format!("saysion_expiry_{}", &hash.as_str()[..16])
}

fn now_unix() -> i64 {
    OffsetDateTime::now_utc().unix_timestamp()
}

fn expiry_unix(session: &Session) -> Option<i64> {
    // Keep the existing seconds schema. Loads include this entire second and
    // validate the exact timestamp from the serialized session afterward.
    session.expiry().map(|e| e.unix_timestamp())
}

fn parse_session(json: &str, cookie_value: &str) -> crate::Result<Option<Session>> {
    serde_json::from_str::<Session>(json)?.validate_loaded(cookie_value)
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

fn touch_prefix_args(id: &str, session: &Session) -> crate::Result<(String, String, String)> {
    let id_json = serde_json::to_string(id)?;
    let expiry_json = serde_json::to_string(&session.expiry())?;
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

// ---------- Postgres ----------

#[cfg(feature = "sqlx-postgres")]
mod pg {
    use super::*;
    use sqlx::PgPool;

    use crate::{Result, Session, SessionStore, async_trait};

    fn build_sql(table: String) -> Arc<PrebuiltSql> {
        let load = format!(
            "SELECT session FROM {table} WHERE id = $1 AND (expires IS NULL OR expires >= $2)"
        );
        let insert = format!("INSERT INTO {table} (id, expires, session) VALUES ($1, $2, $3)");
        let update = format!("UPDATE {table} SET expires = $1, session = $2 WHERE id = $3");
        let touch = format!(
            "UPDATE {table} SET expires = $1, session = CASE \
             WHEN starts_with(session, $2) AND strpos(substr(session, char_length($2) + 1), ',\"data\":') > 0 \
             THEN $3 || substr(session, char_length($2) + strpos(substr(session, char_length($2) + 1), ',\"data\":')) \
             ELSE jsonb_set(session::jsonb, '{{expiry}}', $4::jsonb, true)::text \
             END WHERE id = $5"
        );
        let delete_one = format!("DELETE FROM {table} WHERE id = $1");
        let clear = format!("DELETE FROM {table}");
        let count = format!("SELECT COUNT(*) FROM {table}");
        let cleanup = format!(
            "DELETE FROM {table} WHERE expires IS NOT NULL AND expires < $1 \
             AND id IN (SELECT id FROM {table} WHERE expires IS NOT NULL AND expires < $1 \
             ORDER BY expires, id LIMIT $2)"
        );
        Arc::new(PrebuiltSql {
            table,
            load,
            insert,
            update,
            touch,
            delete_one,
            clear,
            count,
            cleanup,
        })
    }

    /// PostgreSQL-backed session store.
    #[derive(Clone)]
    pub struct SqlxPostgresStore {
        pool: PgPool,
        sql: Arc<PrebuiltSql>,
    }

    impl std::fmt::Debug for SqlxPostgresStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("SqlxPostgresStore")
                .field("pool", &self.pool)
                .field("table", &self.sql.table)
                .finish()
        }
    }

    impl SqlxPostgresStore {
        /// Create a store from an existing connection pool.
        pub fn new(pool: PgPool) -> Self {
            Self {
                pool,
                sql: build_sql("saysion_sessions".to_string()),
            }
        }

        /// Connect to Postgres using a connection URL.
        pub async fn from_url(url: &str) -> Result<Self> {
            Ok(Self::new(PgPool::connect(url).await?))
        }

        /// Set a trusted SQL table identifier, optionally schema-qualified.
        ///
        /// String literals work directly. For a name from trusted application
        /// configuration, use [`sqlx::AssertSqlSafe`] after validating it.
        pub fn with_table(mut self, table: impl SqlSafeStr) -> Self {
            self.sql = build_sql(table.into_sql_str().as_str().to_owned());
            self
        }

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
                    session TEXT NOT NULL\
                )"
            );
            sqlx::query(AssertSqlSafe(sql))
                .execute(&mut *transaction)
                .await?;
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

        /// Delete at most 1,000 expired rows in one bounded batch.
        ///
        /// Call periodically, or use [`Self::cleanup_batch`] for a different
        /// batch size and the number of removed rows. Rows in the current
        /// second are retained until their exact expiry is certainly past.
        pub async fn cleanup(&self) -> Result {
            self.cleanup_batch(DEFAULT_CLEANUP_BATCH_SIZE).await?;
            Ok(())
        }

        /// Delete one batch of expired rows, returning the number removed.
        ///
        /// `limit` must be between 1 and 10,000. Each call performs a single
        /// delete statement; callers control scheduling of subsequent batches.
        pub async fn cleanup_batch(&self, limit: u32) -> Result<u64> {
            let limit = cleanup_limit(limit)?;
            Ok(sqlx::query(AssertSqlSafe(self.sql.cleanup.as_str()))
                .bind(now_unix())
                .bind(limit)
                .execute(&self.pool)
                .await?
                .rows_affected())
        }

        /// Returns the number of stored sessions.
        pub async fn count(&self) -> Result<i64> {
            let (n,): (i64,) = sqlx::query_as(AssertSqlSafe(self.sql.count.as_str()))
                .fetch_one(&self.pool)
                .await?;
            Ok(n)
        }
    }

    #[async_trait]
    impl SessionStore for SqlxPostgresStore {
        async fn load_session(&self, cookie_value: String) -> Result<Option<Session>> {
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

        async fn store_session(&self, session: Session) -> Result<Option<String>> {
            let id = session.id().to_string();
            let attempt = session.persistence_attempt()?;
            let origin = attempt.origin.clone();
            let (json, revision) = session.serialize_json()?;
            let expires = expiry_unix(&session);
            let write = session.begin_backend_write(&origin, true).await?;
            if let Some(origin) = origin.as_deref().filter(|origin| *origin != id.as_str()) {
                let mut tx = self.pool.begin().await?;
                let removed = sqlx::query(AssertSqlSafe(self.sql.delete_one.as_str()))
                    .bind(origin)
                    .execute(&mut *tx)
                    .await?;
                if removed.rows_affected() != 1 {
                    return Err(crate::SessionConflict.into());
                }
                sqlx::query(AssertSqlSafe(self.sql.insert.as_str()))
                    .bind(&id)
                    .bind(expires)
                    .bind(&json)
                    .execute(&mut *tx)
                    .await
                    .map_err(map_insert_error)?;
                tx.commit().await?;
            } else if origin.is_some() {
                // A loaded/saved session may only update an existing record.
                // Deletion (including clear_store) must win over a stale save.
                let updated = sqlx::query(AssertSqlSafe(self.sql.update.as_str()))
                    .bind(expires)
                    .bind(&json)
                    .bind(&id)
                    .execute(&self.pool)
                    .await?;
                if updated.rows_affected() != 1 {
                    return Err(crate::SessionConflict.into());
                }
            } else {
                sqlx::query(AssertSqlSafe(self.sql.insert.as_str()))
                    .bind(&id)
                    .bind(expires)
                    .bind(&json)
                    .execute(&self.pool)
                    .await
                    .map_err(map_insert_error)?;
            }
            let delete_sql = self.sql.delete_one.as_str();
            finish_save(session, revision, write, async {
                sqlx::query(AssertSqlSafe(delete_sql))
                    .bind(&id)
                    .execute(&self.pool)
                    .await
            })
            .await
        }

        async fn touch_session(&self, session: Session) -> Result<Option<String>> {
            if session.persistence_origin()?.as_deref() != Some(session.id()) {
                return self.store_session(session).await;
            }
            let id = session.id().to_string();
            let attempt = session.persistence_attempt()?;
            let origin = attempt.origin;
            let expires = expiry_unix(&session);
            let (expected_prefix, new_prefix, expiry_json) = touch_prefix_args(&id, &session)?;
            let write = session.begin_backend_write(&origin, true).await?;
            let updated = sqlx::query(AssertSqlSafe(self.sql.touch.as_str()))
                .bind(expires)
                .bind(&expected_prefix)
                .bind(&new_prefix)
                .bind(&expiry_json)
                .bind(&id)
                .execute(&self.pool)
                .await?;
            if updated.rows_affected() != 1 {
                return Err(crate::SessionConflict.into());
            }
            let delete_sql = self.sql.delete_one.as_str();
            finish_touch(session, write, async {
                sqlx::query(AssertSqlSafe(delete_sql))
                    .bind(&id)
                    .execute(&self.pool)
                    .await
            })
            .await
        }

        async fn destroy_session(&self, mut session: Session) -> Result {
            let deletion = session.begin_delete().await?;
            sqlx::query(AssertSqlSafe(self.sql.delete_one.as_str()))
                .bind(deletion.id())
                .execute(&self.pool)
                .await?;
            Ok(())
        }

        async fn clear_store(&self) -> Result {
            sqlx::query(AssertSqlSafe(self.sql.clear.as_str()))
                .execute(&self.pool)
                .await?;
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
    use super::*;
    use sqlx::SqlitePool;

    use crate::{Result, Session, SessionStore, async_trait};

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
        let insert = format!("INSERT INTO {table} (id, expires, session) VALUES (?, ?, ?)");
        let update = format!("UPDATE {table} SET expires = ?, session = ? WHERE id = ?");
        let touch = format!(
            "UPDATE {table} SET expires = ?1, session = CASE \
             WHEN substr(session, 1, length(?2)) = ?2 AND instr(substr(session, length(?2) + 1), ',\"data\":') > 0 \
             THEN ?3 || substr(session, length(?2) + instr(substr(session, length(?2) + 1), ',\"data\":')) \
             ELSE json_set(session, '$.expiry', json(?4)) \
             END WHERE id = ?5"
        );
        let delete_one = format!("DELETE FROM {table} WHERE id = ?");
        let clear = format!("DELETE FROM {table}");
        let count = format!("SELECT COUNT(*) FROM {table}");
        let cleanup = format!(
            "DELETE FROM {table} WHERE expires IS NOT NULL AND expires < ? \
             AND id IN (SELECT id FROM {table} WHERE expires IS NOT NULL AND expires < ? \
             ORDER BY expires, id LIMIT ?)"
        );
        Arc::new(PrebuiltSql {
            table,
            load,
            insert,
            update,
            touch,
            delete_one,
            clear,
            count,
            cleanup,
        })
    }

    /// SQLite-backed session store.
    #[derive(Clone)]
    pub struct SqlxSqliteStore {
        pool: SqlitePool,
        sql: Arc<PrebuiltSql>,
    }

    impl std::fmt::Debug for SqlxSqliteStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("SqlxSqliteStore")
                .field("pool", &self.pool)
                .field("table", &self.sql.table)
                .finish()
        }
    }

    impl SqlxSqliteStore {
        pub fn new(pool: SqlitePool) -> Self {
            Self {
                pool,
                sql: build_sql("saysion_sessions".to_string()),
            }
        }

        pub async fn from_url(url: &str) -> Result<Self> {
            Ok(Self::new(SqlitePool::connect(url).await?))
        }

        /// Set a trusted SQL table identifier, optionally schema-qualified.
        ///
        /// String literals work directly. For a name from trusted application
        /// configuration, use [`sqlx::AssertSqlSafe`] after validating it.
        pub fn with_table(mut self, table: impl SqlSafeStr) -> Self {
            self.sql = build_sql(table.into_sql_str().as_str().to_owned());
            self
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
                    session TEXT NOT NULL\
                )"
            );
            sqlx::query(AssertSqlSafe(sql)).execute(&mut *tx).await?;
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

        /// Delete at most 1,000 expired rows in one bounded batch.
        pub async fn cleanup(&self) -> Result {
            self.cleanup_batch(DEFAULT_CLEANUP_BATCH_SIZE).await?;
            Ok(())
        }

        /// Delete 1..=10,000 expired rows at most and return the number removed.
        pub async fn cleanup_batch(&self, limit: u32) -> Result<u64> {
            let limit = cleanup_limit(limit)?;
            let now = now_unix();
            Ok(sqlx::query(AssertSqlSafe(self.sql.cleanup.as_str()))
                .bind(now)
                .bind(now)
                .bind(limit)
                .execute(&self.pool)
                .await?
                .rows_affected())
        }

        pub async fn count(&self) -> Result<i64> {
            let (n,): (i64,) = sqlx::query_as(AssertSqlSafe(self.sql.count.as_str()))
                .fetch_one(&self.pool)
                .await?;
            Ok(n)
        }
    }

    #[async_trait]
    impl SessionStore for SqlxSqliteStore {
        async fn load_session(&self, cookie_value: String) -> Result<Option<Session>> {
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

        async fn store_session(&self, session: Session) -> Result<Option<String>> {
            let id = session.id().to_string();
            let attempt = session.persistence_attempt()?;
            let origin = attempt.origin.clone();
            let (json, revision) = session.serialize_json()?;
            let expires = expiry_unix(&session);
            let write = session.begin_backend_write(&origin, true).await?;
            if let Some(origin) = origin.as_deref().filter(|origin| *origin != id.as_str()) {
                let mut tx = self.pool.begin().await?;
                let removed = sqlx::query(AssertSqlSafe(self.sql.delete_one.as_str()))
                    .bind(origin)
                    .execute(&mut *tx)
                    .await?;
                if removed.rows_affected() != 1 {
                    return Err(crate::SessionConflict.into());
                }
                sqlx::query(AssertSqlSafe(self.sql.insert.as_str()))
                    .bind(&id)
                    .bind(expires)
                    .bind(&json)
                    .execute(&mut *tx)
                    .await
                    .map_err(map_insert_error)?;
                tx.commit().await?;
            } else if origin.is_some() {
                // A loaded/saved session may only update an existing record.
                // Deletion (including clear_store) must win over a stale save.
                let updated = sqlx::query(AssertSqlSafe(self.sql.update.as_str()))
                    .bind(expires)
                    .bind(&json)
                    .bind(&id)
                    .execute(&self.pool)
                    .await?;
                if updated.rows_affected() != 1 {
                    return Err(crate::SessionConflict.into());
                }
            } else {
                sqlx::query(AssertSqlSafe(self.sql.insert.as_str()))
                    .bind(&id)
                    .bind(expires)
                    .bind(&json)
                    .execute(&self.pool)
                    .await
                    .map_err(map_insert_error)?;
            }
            let delete_sql = self.sql.delete_one.as_str();
            finish_save(session, revision, write, async {
                sqlx::query(AssertSqlSafe(delete_sql))
                    .bind(&id)
                    .execute(&self.pool)
                    .await
            })
            .await
        }

        async fn touch_session(&self, session: Session) -> Result<Option<String>> {
            if session.persistence_origin()?.as_deref() != Some(session.id()) {
                return self.store_session(session).await;
            }
            let id = session.id().to_string();
            let attempt = session.persistence_attempt()?;
            let origin = attempt.origin;
            let expires = expiry_unix(&session);
            let (expected_prefix, new_prefix, expiry_json) = touch_prefix_args(&id, &session)?;
            let write = session.begin_backend_write(&origin, true).await?;
            let updated = sqlx::query(AssertSqlSafe(self.sql.touch.as_str()))
                .bind(expires)
                .bind(&expected_prefix)
                .bind(&new_prefix)
                .bind(&expiry_json)
                .bind(&id)
                .execute(&self.pool)
                .await?;
            if updated.rows_affected() != 1 {
                return Err(crate::SessionConflict.into());
            }
            let delete_sql = self.sql.delete_one.as_str();
            finish_touch(session, write, async {
                sqlx::query(AssertSqlSafe(delete_sql))
                    .bind(&id)
                    .execute(&self.pool)
                    .await
            })
            .await
        }

        async fn destroy_session(&self, mut session: Session) -> Result {
            let deletion = session.begin_delete().await?;
            sqlx::query(AssertSqlSafe(self.sql.delete_one.as_str()))
                .bind(deletion.id())
                .execute(&self.pool)
                .await?;
            Ok(())
        }

        async fn clear_store(&self) -> Result {
            sqlx::query(AssertSqlSafe(self.sql.clear.as_str()))
                .execute(&self.pool)
                .await?;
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
    use super::*;
    use sqlx::{MySqlPool, Row, ValueRef};

    use crate::{Result, Session, SessionStore, async_trait};

    fn metadata_flag(row: &sqlx::mysql::MySqlRow, name: &str, enabled: &[u8]) -> Result<bool> {
        match row.try_get::<&[u8], _>(name) {
            Ok(value) => Ok(value == enabled),
            Err(sqlx::Error::ColumnNotFound(_)) => Ok(true),
            Err(error) => Err(error.into()),
        }
    }

    async fn has_expiry_index(connection: &mut sqlx::MySqlConnection, table: &str) -> Result<bool> {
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
        for columns in indexes.values_mut() {
            columns.sort_by_key(|(sequence, _, _)| *sequence);
            if columns.len() == 2
                && columns
                    .iter()
                    .zip([b"expires".as_slice(), b"id"])
                    .enumerate()
                    .all(|(position, ((sequence, name, usable), expected))| {
                        *sequence == position as u64 + 1
                            && *usable
                            && name.is_some_and(|name| name.eq_ignore_ascii_case(expected))
                    })
            {
                return Ok(true);
            }
        }
        Ok(false)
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
        let insert = format!("INSERT INTO {table} (id, expires, session) VALUES (?, ?, ?)");
        let update = format!("UPDATE {table} SET expires = ?, session = ? WHERE id = ?");
        let touch = format!(
            "UPDATE {table} SET expires = ?, session = CASE \
             WHEN LEFT(session, CHAR_LENGTH(?)) = ? AND LOCATE(',\"data\":', session, CHAR_LENGTH(?) + 1) > 0 \
             THEN CONCAT(?, SUBSTRING(session, LOCATE(',\"data\":', session, CHAR_LENGTH(?) + 1))) \
             ELSE JSON_SET(session, '$.expiry', CAST(? AS JSON)) \
             END WHERE id = ?"
        );
        let delete_one = format!("DELETE FROM {table} WHERE id = ?");
        let clear = format!("DELETE FROM {table}");
        let count = format!("SELECT COUNT(*) FROM {table}");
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
            clear,
            count,
            cleanup,
        })
    }

    /// MySQL/MariaDB-backed session store.
    #[derive(Clone)]
    pub struct SqlxMySqlStore {
        pool: MySqlPool,
        sql: Arc<PrebuiltSql>,
    }

    impl std::fmt::Debug for SqlxMySqlStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("SqlxMySqlStore")
                .field("pool", &self.pool)
                .field("table", &self.sql.table)
                .finish()
        }
    }

    impl SqlxMySqlStore {
        pub fn new(pool: MySqlPool) -> Self {
            Self {
                pool,
                sql: build_sql("saysion_sessions".to_string()),
            }
        }

        pub async fn from_url(url: &str) -> Result<Self> {
            Ok(Self::new(MySqlPool::connect(url).await?))
        }

        /// Set a trusted SQL table identifier, optionally schema-qualified.
        ///
        /// String literals work directly. For a name from trusted application
        /// configuration, use [`sqlx::AssertSqlSafe`] after validating it.
        pub fn with_table(mut self, table: impl SqlSafeStr) -> Self {
            self.sql = build_sql(table.into_sql_str().as_str().to_owned());
            self
        }

        pub async fn migrate(&self) -> Result {
            let table = &self.sql.table;
            // Reuse this connection for DDL and metadata so a single-connection
            // pool never waits for itself while checking engine and charset.
            let mut connection = self.pool.acquire().await?;
            let sql = format!(
                "CREATE TABLE IF NOT EXISTS {table} (\
                    id VARCHAR(128) PRIMARY KEY NOT NULL, \
                    expires BIGINT NULL, \
                    session TEXT CHARACTER SET utf8mb4 NOT NULL\
                ) ENGINE=InnoDB"
            );
            sqlx::query(AssertSqlSafe(sql))
                .execute(&mut *connection)
                .await?;
            let (database, name) = table_status_target(table);
            let statuses = sqlx::query(AssertSqlSafe(format!(
                "SHOW TABLE STATUS {database} WHERE Name = ?"
            )))
            .bind(&name)
            .fetch_all(&mut *connection)
            .await?;
            // Metadata collation can match more than one case-sensitive table.
            // Prefer the exact name; a sole folded match covers deployments
            // configured with lower_case_table_names.
            let status = statuses
                .iter()
                .find(|row| row.try_get::<&str, _>("Name").ok() == Some(name.as_str()))
                .or_else(|| (statuses.len() == 1).then(|| &statuses[0]))
                .ok_or_else(|| anyhow::anyhow!("could not identify MySQL session table"))?;
            let engine: Option<String> = status.try_get("Engine")?;
            anyhow::ensure!(
                engine
                    .as_deref()
                    .is_some_and(|name| name.eq_ignore_ascii_case("InnoDB")),
                "MySQL session table must use InnoDB for atomic rotation; convert the existing table explicitly before using this store"
            );
            // Connection encoding does not change the storage charset of an
            // existing column. Reject incompatible legacy tables instead of
            // allowing strict-mode failures or non-strict character replacement.
            let column = sqlx::query(AssertSqlSafe(format!(
                "SHOW FULL COLUMNS FROM {table} LIKE 'session'"
            )))
            .fetch_one(&mut *connection)
            .await?;
            let collation: Option<String> = column.try_get("Collation")?;
            anyhow::ensure!(
                collation
                    .as_deref()
                    .is_some_and(|name| name.starts_with("utf8mb4_")),
                "MySQL session column must use utf8mb4; migrate the existing column explicitly before using this store"
            );
            if has_expiry_index(&mut connection, table).await? {
                return Ok(());
            }
            let sql = format!(
                "CREATE INDEX {} ON {} (expires, id)",
                expiry_index_name(table),
                table
            );
            if let Err(error) = sqlx::query(AssertSqlSafe(sql))
                .execute(&mut *connection)
                .await
            {
                // MySQL has no CREATE INDEX IF NOT EXISTS. Only suppress the
                // precise duplicate-index error, including concurrent startups.
                let duplicate = error
                    .as_database_error()
                    .and_then(|error| error.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
                    .is_some_and(|error| error.number() == 1061);
                if !duplicate {
                    return Err(error.into());
                }
            }
            Ok(())
        }

        /// Delete at most 1,000 expired rows in one bounded batch.
        pub async fn cleanup(&self) -> Result {
            self.cleanup_batch(DEFAULT_CLEANUP_BATCH_SIZE).await?;
            Ok(())
        }

        /// Delete 1..=10,000 expired rows at most and return the number removed.
        pub async fn cleanup_batch(&self, limit: u32) -> Result<u64> {
            let limit = cleanup_limit(limit)?;
            Ok(sqlx::query(AssertSqlSafe(self.sql.cleanup.as_str()))
                .bind(now_unix())
                .bind(limit)
                .execute(&self.pool)
                .await?
                .rows_affected())
        }

        pub async fn count(&self) -> Result<i64> {
            let (n,): (i64,) = sqlx::query_as(AssertSqlSafe(self.sql.count.as_str()))
                .fetch_one(&self.pool)
                .await?;
            Ok(n)
        }
    }

    #[async_trait]
    impl SessionStore for SqlxMySqlStore {
        async fn load_session(&self, cookie_value: String) -> Result<Option<Session>> {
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

        async fn store_session(&self, session: Session) -> Result<Option<String>> {
            let id = session.id().to_string();
            let (json, revision) = session.serialize_json()?;
            anyhow::ensure!(
                json.len() <= MAX_SESSION_JSON_BYTES,
                "serialized MySQL session exceeds the TEXT limit of {MAX_SESSION_JSON_BYTES} bytes"
            );
            // An entirely local size rejection has not attempted a backend
            // write, so it must not consume a fresh session's insert authority.
            let attempt = session.persistence_attempt()?;
            let origin = attempt.origin.clone();
            let expires = expiry_unix(&session);
            let write = session.begin_backend_write(&origin, true).await?;
            if let Some(origin) = origin.as_deref().filter(|origin| *origin != id.as_str()) {
                let mut tx = self.pool.begin().await?;
                let removed = sqlx::query(AssertSqlSafe(self.sql.delete_one.as_str()))
                    .bind(origin)
                    .execute(&mut *tx)
                    .await?;
                if removed.rows_affected() != 1 {
                    return Err(crate::SessionConflict.into());
                }
                sqlx::query(AssertSqlSafe(self.sql.insert.as_str()))
                    .bind(&id)
                    .bind(expires)
                    .bind(&json)
                    .execute(&mut *tx)
                    .await
                    .map_err(map_insert_error)?;
                tx.commit().await?;
            } else if origin.is_some() {
                // A loaded/saved session may only update an existing record.
                // Deletion (including clear_store) must win over a stale save.
                let updated = sqlx::query(AssertSqlSafe(self.sql.update.as_str()))
                    .bind(expires)
                    .bind(&json)
                    .bind(&id)
                    .execute(&self.pool)
                    .await?;
                if updated.rows_affected() != 1 {
                    return Err(crate::SessionConflict.into());
                }
            } else {
                sqlx::query(AssertSqlSafe(self.sql.insert.as_str()))
                    .bind(&id)
                    .bind(expires)
                    .bind(&json)
                    .execute(&self.pool)
                    .await
                    .map_err(map_insert_error)?;
            }
            let delete_sql = self.sql.delete_one.as_str();
            finish_save(session, revision, write, async {
                sqlx::query(AssertSqlSafe(delete_sql))
                    .bind(&id)
                    .execute(&self.pool)
                    .await
            })
            .await
        }

        async fn touch_session(&self, session: Session) -> Result<Option<String>> {
            if session.persistence_origin()?.as_deref() != Some(session.id()) {
                return self.store_session(session).await;
            }
            let id = session.id().to_string();
            let attempt = session.persistence_attempt()?;
            let origin = attempt.origin;
            let expires = expiry_unix(&session);
            let (expected_prefix, new_prefix, expiry_json) = touch_prefix_args(&id, &session)?;
            let write = session.begin_backend_write(&origin, true).await?;
            let updated = sqlx::query(AssertSqlSafe(self.sql.touch.as_str()))
                .bind(expires)
                .bind(&expected_prefix)
                .bind(&expected_prefix)
                .bind(&expected_prefix)
                .bind(&new_prefix)
                .bind(&expected_prefix)
                .bind(&expiry_json)
                .bind(&id)
                .execute(&self.pool)
                .await?;
            if updated.rows_affected() != 1 {
                return Err(crate::SessionConflict.into());
            }
            let delete_sql = self.sql.delete_one.as_str();
            finish_touch(session, write, async {
                sqlx::query(AssertSqlSafe(delete_sql))
                    .bind(&id)
                    .execute(&self.pool)
                    .await
            })
            .await
        }

        async fn destroy_session(&self, mut session: Session) -> Result {
            let deletion = session.begin_delete().await?;
            sqlx::query(AssertSqlSafe(self.sql.delete_one.as_str()))
                .bind(deletion.id())
                .execute(&self.pool)
                .await?;
            Ok(())
        }

        async fn clear_store(&self) -> Result {
            sqlx::query(AssertSqlSafe(self.sql.clear.as_str()))
                .execute(&self.pool)
                .await?;
            Ok(())
        }
    }
}

#[cfg(feature = "sqlx-mysql")]
pub use mysql::SqlxMySqlStore;
