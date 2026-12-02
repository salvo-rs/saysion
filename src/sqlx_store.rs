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

use time::OffsetDateTime;

use crate::Session;

const DEFAULT_CLEANUP_BATCH_SIZE: u32 = 1_000;
const MAX_CLEANUP_BATCH_SIZE: u32 = 10_000;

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

    /// PostgreSQL-backed session store.
    #[derive(Clone, Debug)]
    pub struct SqlxPostgresStore {
        pool: PgPool,
        table: String,
    }

    impl SqlxPostgresStore {
        /// Create a store from an existing connection pool.
        pub fn new(pool: PgPool) -> Self {
            Self {
                pool,
                table: "saysion_sessions".to_string(),
            }
        }

        /// Connect to Postgres using a connection URL.
        pub async fn from_url(url: &str) -> Result<Self> {
            Ok(Self::new(PgPool::connect(url).await?))
        }

        /// Override the table name. Defaults to `saysion_sessions`.
        pub fn with_table(mut self, table: impl Into<String>) -> Self {
            self.table = table.into();
            self
        }

        /// Create the sessions table if it does not yet exist.
        ///
        /// Concurrent migrations in the same database are serialized through a
        /// transaction-scoped advisory lock, including table and index creation.
        pub async fn migrate(&self) -> Result {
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
                )",
                table = self.table
            );
            sqlx::query(&sql).execute(&mut *transaction).await?;
            let (indexed,): (bool,) = sqlx::query_as(
                "SELECT EXISTS (SELECT 1 FROM pg_index AS i \
                 JOIN pg_class AS c ON c.oid = i.indexrelid \
                 JOIN pg_am AS a ON a.oid = c.relam \
                 WHERE i.indrelid = to_regclass($1) AND i.indisvalid AND i.indisready \
                 AND a.amname = 'btree' AND i.indnatts = 2 \
                 AND pg_get_indexdef(i.indexrelid, 1, true) = 'expires' \
                 AND pg_get_indexdef(i.indexrelid, 2, true) = 'id' \
                 AND (i.indpred IS NULL OR \
                      pg_get_expr(i.indpred, i.indrelid) = '(expires IS NOT NULL)'))",
            )
            .bind(&self.table)
            .fetch_one(&mut *transaction)
            .await?;
            if !indexed {
                let sql = format!(
                    "CREATE INDEX IF NOT EXISTS {} ON {} (expires, id) WHERE expires IS NOT NULL",
                    expiry_index_name(&self.table),
                    self.table
                );
                sqlx::query(&sql).execute(&mut *transaction).await?;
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
            let sql = format!(
                "DELETE FROM {0} WHERE expires IS NOT NULL AND expires < $1 \
                 AND id IN (SELECT id FROM {0} WHERE expires IS NOT NULL AND expires < $1 \
                 ORDER BY expires, id LIMIT $2)",
                self.table
            );
            Ok(sqlx::query(&sql)
                .bind(now_unix())
                .bind(limit)
                .execute(&self.pool)
                .await?
                .rows_affected())
        }

        /// Returns the number of stored sessions.
        pub async fn count(&self) -> Result<i64> {
            let sql = format!("SELECT COUNT(*) FROM {}", self.table);
            let (n,): (i64,) = sqlx::query_as(&sql).fetch_one(&self.pool).await?;
            Ok(n)
        }
    }

    #[async_trait]
    impl SessionStore for SqlxPostgresStore {
        async fn load_session(&self, cookie_value: String) -> Result<Option<Session>> {
            let id = Session::id_from_cookie_value(&cookie_value)?;
            let sql = format!(
                "SELECT session FROM {} WHERE id = $1 AND (expires IS NULL OR expires >= $2)",
                self.table
            );
            let row: Option<(String,)> = sqlx::query_as(&sql)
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
            let mut write = session.begin_backend_write(&origin, true).await?;
            if let Some(origin) = origin.as_deref().filter(|origin| *origin != id.as_str()) {
                let mut tx = self.pool.begin().await?;
                let delete = format!("DELETE FROM {} WHERE id = $1", self.table);
                let removed = sqlx::query(&delete).bind(origin).execute(&mut *tx).await?;
                if removed.rows_affected() != 1 {
                    return Err(crate::SessionConflict.into());
                }
                let insert = format!(
                    "INSERT INTO {} (id, expires, session) VALUES ($1, $2, $3)",
                    self.table
                );
                sqlx::query(&insert)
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
                let update = format!(
                    "UPDATE {} SET expires = $1, session = $2 WHERE id = $3",
                    self.table
                );
                let updated = sqlx::query(&update)
                    .bind(expires)
                    .bind(&json)
                    .bind(&id)
                    .execute(&self.pool)
                    .await?;
                if updated.rows_affected() != 1 {
                    return Err(crate::SessionConflict.into());
                }
            } else {
                let insert = format!(
                    "INSERT INTO {} (id, expires, session) VALUES ($1, $2, $3)",
                    self.table
                );
                sqlx::query(&insert)
                    .bind(&id)
                    .bind(expires)
                    .bind(&json)
                    .execute(&self.pool)
                    .await
                    .map_err(map_insert_error)?;
            }
            if let Err(error) = write.finish() {
                write.require_cleanup();
                let delete = format!("DELETE FROM {} WHERE id = $1", self.table);
                sqlx::query(&delete).bind(&id).execute(&self.pool).await?;
                write.confirm_removed();
                return Err(error);
            }
            session.mark_persisted();
            session.acknowledge_revision(revision);
            Ok(session.into_cookie_value())
        }

        async fn destroy_session(&self, mut session: Session) -> Result {
            let deletion = session.begin_delete().await?;
            let sql = format!("DELETE FROM {} WHERE id = $1", self.table);
            sqlx::query(&sql)
                .bind(deletion.id())
                .execute(&self.pool)
                .await?;
            Ok(())
        }

        async fn clear_store(&self) -> Result {
            let sql = format!("DELETE FROM {}", self.table);
            sqlx::query(&sql).execute(&self.pool).await?;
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

    fn exact_expiry_predicate(predicate: &str) -> bool {
        let mut depth = 0_usize;
        let mut token_depth = None;
        for character in predicate.chars() {
            match character {
                '(' => depth += 1,
                ')' => {
                    let Some(parent) = depth.checked_sub(1) else {
                        return false;
                    };
                    depth = parent;
                }
                character if character.is_whitespace() => {}
                _ => {
                    if *token_depth.get_or_insert(depth) != depth {
                        // Accept grouping around the complete predicate, but
                        // not e.g. `expires IS (NOT NULL)`, which means IS NULL.
                        return false;
                    }
                }
            }
        }
        depth == 0
            && predicate
                .split(|character: char| {
                    character.is_whitespace() || matches!(character, '(' | ')')
                })
                .filter(|token| !token.is_empty())
                .eq(["EXPIRES", "IS", "NOT", "NULL"])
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
            let relation: Option<(String,)> = sqlx::query_as(&format!(
                "SELECT name FROM {schema_sql}.sqlite_master \
                 WHERE type = 'table' AND name = ? COLLATE NOCASE"
            ))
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
                let (definition,): (String,) = sqlx::query_as(&format!(
                    "SELECT sql FROM {schema_sql}.sqlite_master WHERE name = ? AND type = 'index'"
                ))
                .bind(&name)
                .fetch_one(&mut *connection)
                .await?;
                let upper = definition.to_ascii_uppercase();
                if let Some(position) = upper.rfind("WHERE")
                    && exact_expiry_predicate(&upper[position + 5..])
                {
                    return Ok(true);
                }
            }
            return Ok(false);
        }
        Ok(false)
    }

    /// SQLite-backed session store.
    #[derive(Clone, Debug)]
    pub struct SqlxSqliteStore {
        pool: SqlitePool,
        table: String,
    }

    impl SqlxSqliteStore {
        pub fn new(pool: SqlitePool) -> Self {
            Self {
                pool,
                table: "saysion_sessions".to_string(),
            }
        }

        pub async fn from_url(url: &str) -> Result<Self> {
            Ok(Self::new(SqlitePool::connect(url).await?))
        }

        pub fn with_table(mut self, table: impl Into<String>) -> Self {
            self.table = table.into();
            self
        }

        pub async fn migrate(&self) -> Result {
            let mut connection = self.pool.acquire().await?;
            let sql = format!(
                "CREATE TABLE IF NOT EXISTS {table} (\
                    id TEXT PRIMARY KEY NOT NULL, \
                    expires INTEGER NULL, \
                    session TEXT NOT NULL\
                )",
                table = self.table
            );
            sqlx::query(&sql).execute(&mut *connection).await?;
            if has_expiry_index(&mut connection, &self.table).await? {
                return Ok(());
            }
            let (index, table) = index_target(&self.table);
            let sql = format!(
                "CREATE INDEX IF NOT EXISTS {index} ON {table} (expires, id) WHERE expires IS NOT NULL"
            );
            sqlx::query(&sql).execute(&mut *connection).await?;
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
            let sql = format!(
                "DELETE FROM {0} WHERE expires IS NOT NULL AND expires < ? \
                 AND id IN (SELECT id FROM {0} WHERE expires IS NOT NULL AND expires < ? \
                 ORDER BY expires, id LIMIT ?)",
                self.table
            );
            Ok(sqlx::query(&sql)
                .bind(now)
                .bind(now)
                .bind(limit)
                .execute(&self.pool)
                .await?
                .rows_affected())
        }

        pub async fn count(&self) -> Result<i64> {
            let sql = format!("SELECT COUNT(*) FROM {}", self.table);
            let (n,): (i64,) = sqlx::query_as(&sql).fetch_one(&self.pool).await?;
            Ok(n)
        }
    }

    #[async_trait]
    impl SessionStore for SqlxSqliteStore {
        async fn load_session(&self, cookie_value: String) -> Result<Option<Session>> {
            let id = Session::id_from_cookie_value(&cookie_value)?;
            let sql = format!(
                "SELECT session FROM {} WHERE id = ? AND (expires IS NULL OR expires >= ?)",
                self.table
            );
            let row: Option<(String,)> = sqlx::query_as(&sql)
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
            let mut write = session.begin_backend_write(&origin, true).await?;
            if let Some(origin) = origin.as_deref().filter(|origin| *origin != id.as_str()) {
                let mut tx = self.pool.begin().await?;
                let delete = format!("DELETE FROM {} WHERE id = ?", self.table);
                let removed = sqlx::query(&delete).bind(origin).execute(&mut *tx).await?;
                if removed.rows_affected() != 1 {
                    return Err(crate::SessionConflict.into());
                }
                let insert = format!(
                    "INSERT INTO {} (id, expires, session) VALUES (?, ?, ?)",
                    self.table
                );
                sqlx::query(&insert)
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
                let update = format!(
                    "UPDATE {} SET expires = ?, session = ? WHERE id = ?",
                    self.table
                );
                let updated = sqlx::query(&update)
                    .bind(expires)
                    .bind(&json)
                    .bind(&id)
                    .execute(&self.pool)
                    .await?;
                if updated.rows_affected() != 1 {
                    return Err(crate::SessionConflict.into());
                }
            } else {
                let insert = format!(
                    "INSERT INTO {} (id, expires, session) VALUES (?, ?, ?)",
                    self.table
                );
                sqlx::query(&insert)
                    .bind(&id)
                    .bind(expires)
                    .bind(&json)
                    .execute(&self.pool)
                    .await
                    .map_err(map_insert_error)?;
            }
            if let Err(error) = write.finish() {
                write.require_cleanup();
                let delete = format!("DELETE FROM {} WHERE id = ?", self.table);
                sqlx::query(&delete).bind(&id).execute(&self.pool).await?;
                write.confirm_removed();
                return Err(error);
            }
            session.mark_persisted();
            session.acknowledge_revision(revision);
            Ok(session.into_cookie_value())
        }

        async fn destroy_session(&self, mut session: Session) -> Result {
            let deletion = session.begin_delete().await?;
            let sql = format!("DELETE FROM {} WHERE id = ?", self.table);
            sqlx::query(&sql)
                .bind(deletion.id())
                .execute(&self.pool)
                .await?;
            Ok(())
        }

        async fn clear_store(&self) -> Result {
            let sql = format!("DELETE FROM {}", self.table);
            sqlx::query(&sql).execute(&self.pool).await?;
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
        let rows = sqlx::query(&format!("SHOW INDEX FROM {table}"))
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

    /// MySQL/MariaDB-backed session store.
    #[derive(Clone, Debug)]
    pub struct SqlxMySqlStore {
        pool: MySqlPool,
        table: String,
    }

    impl SqlxMySqlStore {
        pub fn new(pool: MySqlPool) -> Self {
            Self {
                pool,
                table: "saysion_sessions".to_string(),
            }
        }

        pub async fn from_url(url: &str) -> Result<Self> {
            Ok(Self::new(MySqlPool::connect(url).await?))
        }

        pub fn with_table(mut self, table: impl Into<String>) -> Self {
            self.table = table.into();
            self
        }

        pub async fn migrate(&self) -> Result {
            // Reuse this connection for DDL and metadata so a single-connection
            // pool never waits for itself while checking engine and charset.
            let mut connection = self.pool.acquire().await?;
            let sql = format!(
                "CREATE TABLE IF NOT EXISTS {table} (\
                    id VARCHAR(128) PRIMARY KEY NOT NULL, \
                    expires BIGINT NULL, \
                    session TEXT CHARACTER SET utf8mb4 NOT NULL\
                ) ENGINE=InnoDB",
                table = self.table
            );
            sqlx::query(&sql).execute(&mut *connection).await?;
            let (database, name) = table_status_target(&self.table);
            let statuses = sqlx::query(&format!("SHOW TABLE STATUS {database} WHERE Name = ?"))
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
            let column = sqlx::query(&format!(
                "SHOW FULL COLUMNS FROM {} LIKE 'session'",
                self.table
            ))
            .fetch_one(&mut *connection)
            .await?;
            let collation: Option<String> = column.try_get("Collation")?;
            anyhow::ensure!(
                collation
                    .as_deref()
                    .is_some_and(|name| name.starts_with("utf8mb4_")),
                "MySQL session column must use utf8mb4; migrate the existing column explicitly before using this store"
            );
            if has_expiry_index(&mut connection, &self.table).await? {
                return Ok(());
            }
            let sql = format!(
                "CREATE INDEX {} ON {} (expires, id)",
                expiry_index_name(&self.table),
                self.table
            );
            if let Err(error) = sqlx::query(&sql).execute(&mut *connection).await {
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
            let sql = format!(
                "DELETE FROM {} WHERE expires IS NOT NULL AND expires < ? \
                 ORDER BY expires, id LIMIT ?",
                self.table
            );
            Ok(sqlx::query(&sql)
                .bind(now_unix())
                .bind(limit)
                .execute(&self.pool)
                .await?
                .rows_affected())
        }

        pub async fn count(&self) -> Result<i64> {
            let sql = format!("SELECT COUNT(*) FROM {}", self.table);
            let (n,): (i64,) = sqlx::query_as(&sql).fetch_one(&self.pool).await?;
            Ok(n)
        }
    }

    #[async_trait]
    impl SessionStore for SqlxMySqlStore {
        async fn load_session(&self, cookie_value: String) -> Result<Option<Session>> {
            let id = Session::id_from_cookie_value(&cookie_value)?;
            let sql = format!(
                "SELECT session FROM {} WHERE id = ? AND (expires IS NULL OR expires >= ?)",
                self.table
            );
            let row: Option<(String,)> = sqlx::query_as(&sql)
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
            let mut write = session.begin_backend_write(&origin, true).await?;
            if let Some(origin) = origin.as_deref().filter(|origin| *origin != id.as_str()) {
                let mut tx = self.pool.begin().await?;
                let delete = format!("DELETE FROM {} WHERE id = ?", self.table);
                let removed = sqlx::query(&delete).bind(origin).execute(&mut *tx).await?;
                if removed.rows_affected() != 1 {
                    return Err(crate::SessionConflict.into());
                }
                let insert = format!(
                    "INSERT INTO {} (id, expires, session) VALUES (?, ?, ?)",
                    self.table
                );
                sqlx::query(&insert)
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
                let update = format!(
                    "UPDATE {} SET expires = ?, session = ? WHERE id = ?",
                    self.table
                );
                let updated = sqlx::query(&update)
                    .bind(expires)
                    .bind(&json)
                    .bind(&id)
                    .execute(&self.pool)
                    .await?;
                if updated.rows_affected() != 1 {
                    return Err(crate::SessionConflict.into());
                }
            } else {
                let insert = format!(
                    "INSERT INTO {} (id, expires, session) VALUES (?, ?, ?)",
                    self.table
                );
                sqlx::query(&insert)
                    .bind(&id)
                    .bind(expires)
                    .bind(&json)
                    .execute(&self.pool)
                    .await
                    .map_err(map_insert_error)?;
            }
            if let Err(error) = write.finish() {
                write.require_cleanup();
                let delete = format!("DELETE FROM {} WHERE id = ?", self.table);
                sqlx::query(&delete).bind(&id).execute(&self.pool).await?;
                write.confirm_removed();
                return Err(error);
            }
            session.mark_persisted();
            session.acknowledge_revision(revision);
            Ok(session.into_cookie_value())
        }

        async fn destroy_session(&self, mut session: Session) -> Result {
            let deletion = session.begin_delete().await?;
            let sql = format!("DELETE FROM {} WHERE id = ?", self.table);
            sqlx::query(&sql)
                .bind(deletion.id())
                .execute(&self.pool)
                .await?;
            Ok(())
        }

        async fn clear_store(&self) -> Result {
            let sql = format!("DELETE FROM {}", self.table);
            sqlx::query(&sql).execute(&self.pool).await?;
            Ok(())
        }
    }
}

#[cfg(feature = "sqlx-mysql")]
pub use mysql::SqlxMySqlStore;
