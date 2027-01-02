# Saysion Session Stores

> This guide describes **saysion 0.8.0**, requiring **Rust 1.95 or newer**.
> Use the crates.io dependency below. See the [migration guide](../migration-0.8.md).

Saysion ships with several pluggable session stores. Most are gated
behind cargo features so you only pull in the dependencies you need.

Middleware and applications must use the same saysion version and source.
See the [0.8 migration guide](../migration-0.8.md) before upgrading custom stores.

| Store               | Feature flag     | Backend          |
|---------------------|------------------|------------------|
| `MemoryStore`       | *(always on)*    | In-process       |
| `CookieStore`       | *(always on)*    | Client cookie    |
| `SignedCookieStore` | `signed-cookie` (default)    | HMAC-authenticated client cookie |
| `EncryptedCookieStore` | `encrypted-cookie` | AEAD-encrypted client cookie |
| `RedisStore`        | `redis`          | Redis            |
| `MongoDbStore`      | `mongodb`        | MongoDB          |
| `SqlxPostgresStore` | `sqlx-postgres`  | PostgreSQL       |
| `SqlxSqliteStore`   | `sqlx-sqlite`    | SQLite           |
| `SqlxMySqlStore`    | `sqlx-mysql`     | MySQL / MariaDB  |

All stores implement the [`SessionStore`] trait, so they are
interchangeable subject to their security and revocation requirements.

Stateless cookie stores return `SessionError::UnsupportedOperation` for
`destroy_session` and `clear_store`. Expire the browser cookie on logout.
Copied cookies remain valid until expiry.

## In-memory expiry cleanup

`MemoryStore` rejects expired sessions on load, but applications must schedule
physical cleanup. `cleanup()` now removes at most 1,000 expired records per call;
code that previously relied on one call draining every expired record must
schedule additional batches.

```rust
use saysion::MemoryStore;

#[tokio::main]
async fn main() -> saysion::Result {
    let store = MemoryStore::new();
    let removed = store.cleanup_batch(500).await?;
    println!("removed {removed} expired sessions");
    Ok(())
}
```

`cleanup_batch(limit)` accepts 1..=10,000 and returns the number removed. An
ordered expiry index limits candidate inspection and temporary ID allocation to
that batch size, without scanning unrelated live or permanent records. Record
writes, expiry changes, rotation, destruction, and clearing update the index
under the same store lock. Deletion rechecks the current expiry so concurrent
renewals survive, and each write lock covers at most 256 candidates. Concurrent
renewals can reduce a batch's removal count, so a zero result is not a global
completion barrier while writers remain active.

The index adds one entry per record with an expiry and logarithmic maintenance
work when such records are saved or removed. Cleanup work depends on the chosen
batch and index operations, rather than a scan of all stored records.

This is a record-count budget rather than a wall-clock deadline: dropping large
payloads still takes time. No background cleanup task or store capacity limit
is created automatically; applications remain responsible for scheduling and
memory budgets.

## Client-side cookies

`CookieStore` is an **unsigned, unencrypted codec** for middleware that already
authenticates the complete cookie value, such as Salvo's session handler. Do not
accept its raw output from an untrusted client without that protection.

Use `SignedCookieStore::new(secret_key)?` when the middleware does not provide
authentication. Supply at least 32 bytes of random secret key material, persist
the key across restarts, and set a finite session expiry. To rotate keys, use
`SignedCookieStore::new(new_key)?.with_fallback_key(old_key)?`; old keys verify
existing values while new values use the current key. Unsigned `CookieStore`
values are never accepted as a migration fallback.

Signed values are limited to 3800 bytes; middleware must also account for cookie
names, attributes, and any outer signature. Neither store encrypts its contents
or supports server-side revocation. Removing the browser cookie does not revoke
copied values. Use a server-side store for confidential data or immediate logout
revocation, and set `Secure`, `HttpOnly`, and an appropriate `SameSite` policy in
the HTTP middleware.

## Redis

```toml
[dependencies]
saysion = { version = "0.8", features = ["redis"] }
```

```rust
use saysion::{RedisStore, Session, SessionStore};

#[tokio::main]
async fn main() -> saysion::Result {
    let store = RedisStore::from_url("redis://127.0.0.1:6379")
        .await?
        .with_prefix("myapp/");

    let mut session = Session::new();
    session.insert("user_id", 42)?;
    let cookie = store.store_session(session).await?.unwrap();

    let loaded = store.load_session(cookie).await?.unwrap();
    assert_eq!(loaded.get::<i32>("user_id"), Some(42));
    Ok(())
}
```

`RedisStore` uses [`redis::aio::ConnectionManager`] internally, which
provides multiplexed connection reuse and automatic reconnection. Clones share
one underlying connection rather than a pool of independent connections.
Sessions with an expiry are stored using `SET ... PX <milliseconds>`, rounding
positive fractional milliseconds upward. Redis evicts them automatically;
loading also validates the precise expiry recorded in the session.

Principal index entries expire at the first millisecond strictly after the
session deadline. `destroy_principal()` snapshots the eligible session IDs once,
then checks membership and deletes up to 256 sessions per atomic batch. Sessions
created after the snapshot and sessions moved to another principal before their
batch survive. Snapshot memory scales with the number of IDs for that principal.
Cancellation or a backend error can leave some batches unfinished.

`ConnectionManagerConfig` configures connection, response timeout, and retry
deadlines (pass `Some(duration)` to customize or `None` to disable a timeout),
or pass an existing configured manager with `RedisStore::from_connection_manager`.
An outer request deadline can additionally bound the full operation, including
reconnection and retries.

```rust
use std::time::Duration;
use redis::aio::ConnectionManagerConfig;

let config = ConnectionManagerConfig::new()
    .set_connection_timeout(Some(Duration::from_secs(2)))
    .set_response_timeout(Some(Duration::from_millis(250)));
let store = saysion::RedisStore::new_with_config(
    redis::Client::open("redis://127.0.0.1:6379")?,
    config,
).await?;
```

### Namespaced maintenance

`count()` and `clear_store()` use incremental `SCAN` calls. Redis applies the
literal prefix as a filter; it does not provide a prefix index, so a complete
iteration still visits the entire database keyspace. A selective prefix in a
large shared database can therefore require many calls that return no keys.
The `COUNT` hint controls typical work per call, not total work, memory, or an
overall deadline. Use a dedicated database or instance when unrelated keys
dominate, and set an outer deadline appropriate for maintenance operations.

Counting is an estimate during concurrent writes. Clearing is not atomic:
quiesce writers when a complete clear is required. Only keys matching the
configured literal prefix are removed; an empty prefix matches the entire
database. See the [Redis SCAN documentation](https://redis.io/docs/latest/commands/scan/).

## MongoDB

```toml
[dependencies]
saysion = { version = "0.8", features = ["mongodb"] }
```

```rust
use saysion::{MongoDbStore, Session, SessionStore};

#[tokio::main]
async fn main() -> saysion::Result {
    let store = MongoDbStore::from_uri("mongodb://127.0.0.1:27017", "myapp")
        .await?
        .with_collection("sessions");

    // Create the session_id, TTL, and principal indexes. Idempotent — safe to call on every startup.
    store.initialize().await?;

    let mut session = Session::new();
    session.insert("user_id", 42)?;
    let cookie = store.store_session(session).await?.unwrap();

    let loaded = store.load_session(cookie).await?.unwrap();
    assert_eq!(loaded.get::<i32>("user_id"), Some(42));
    Ok(())
}
```

The official `mongodb` driver maintains a connection pool internally,
so a single `MongoDbStore` can be cloned and shared. Each document stores an
immutable MongoDB `_id` (`ObjectId` for newly inserted documents) alongside a
uniquely indexed `session_id` field holding the hashed session token.

Stop all older instances before upgrading and run
`initialize()` before serving requests. Older writers can remove `session_id`
when replacing a document. Initialization backfills `session_id` on legacy
string-`_id` documents (including saysion 0.8.1), then creates the
unique `session_id` index, a TTL index
on `expires_at` so MongoDB purges expired sessions automatically, and a sparse
index on `principal`.

Session lookups always use the primary, overriding a shared client's read
preference to avoid reloading a revoked session from a lagging secondary. Other
client options remain in effect; read and write concerns still govern visibility
and failover durability, so choose them for your logout and failover requirements.

Rotation switches `session_id` in place on the existing document with a single
atomic `replace_one` write, avoiding multi-document transactions or two-document
windows even on standalone deployments. If rotation fails before commit, the
original cookie remains valid; if a network drop leaves commit acknowledgement
unknown, at most one identity is valid in storage. See the
[session lifecycle guide](../session-lifecycle.md) for recovery steps.

## SQLx (PostgreSQL / SQLite / MySQL)

Pick the feature(s) for the database(s) you actually use:

```toml
[dependencies]
saysion = { version = "0.8", features = ["sqlx-postgres"] }
# or "sqlx-sqlite", "sqlx-mysql" — multiple are allowed
```

All three SQLx stores share the same API and use a `sqlx::Pool` for
connection pooling.

When upgrading from saysion 0.4.0 or 0.4.1, update the application's SQLx dependency
to 0.9.1 or newer in the 0.9 series if you pass a pool to `new`. Applications
using `from_url` can keep the same call. The schema and stored sessions carry
over. Literal table names work with `with_table("app.sessions")`. For a
runtime-configured identifier, validate it against the application's allowed
tables before passing `sqlx::AssertSqlSafe(name)`.

```rust
use saysion::{Session, SessionStore, SqlxPostgresStore};

#[tokio::main]
async fn main() -> saysion::Result {
    let store = SqlxPostgresStore::from_url(
        "postgres://postgres:postgres@127.0.0.1/myapp",
    )
    .await?;

    // Create the table on first run.
    store.migrate().await?;

    let mut session = Session::new();
    session.insert("user_id", 42)?;
    let cookie = store.store_session(session).await?.unwrap();

    let loaded = store.load_session(cookie).await?.unwrap();
    assert_eq!(loaded.get::<i32>("user_id"), Some(42));

    // Periodically remove one bounded batch (at most 1,000 expired rows).
    store.cleanup().await?;
    // Or choose 1..=10,000 rows and inspect progress for scheduling.
    let removed = store.cleanup_batch(500).await?;
    println!("removed {removed} expired sessions");
    Ok(())
}
```

For SQLite and MySQL, swap the type and connection URL:

```rust
let store = saysion::SqlxSqliteStore::from_url("sqlite://sessions.db?mode=rwc").await?;
let store = saysion::SqlxMySqlStore::from_url("mysql://root:root@127.0.0.1/myapp").await?;
```

### Schema

All three SQLx stores use the same schema (table name configurable
via `with_table`, defaults to `saysion_sessions`):

| Column    | Type                          | Notes                          |
|-----------|-------------------------------|--------------------------------|
| `id`      | `TEXT` / `VARCHAR(128)` PK    | Hashed session id              |
| `expires` | `BIGINT` / `INTEGER` nullable | Unix seconds, `NULL` = forever |
| `session` | `TEXT`                        | JSON-serialized `Session`      |

Storing the expiry as a unix-second integer keeps queries portable
across all three databases without pulling in extra type-conversion
features.

MySQL session tables must use InnoDB for transactional rotation and principal
revocation coordination. Both PostgreSQL (`LOCK TABLE`) and MySQL/InnoDB
(record-locked `READ COMMITTED` transactions) coordinate `destroy_principal` and
`destroy_principal_except` with concurrent rotations while ordinary
reads remain available. Targeted revocation (`destroy_principal_session`)
only matches the requested ID. If rotation commits first, revoking the old
ID returns `false` and leaves the replacement intact. MySQL retries a deadlocked
write up to eight times before returning the error. `migrate()`
explicitly creates new InnoDB tables and rejects existing tables using another
engine. Run it after upgrading; arrange any required engine conversion explicitly
before use. The store never converts existing tables or data automatically.

MySQL creates the `session` column with `utf8mb4` explicitly, regardless of the
database's default charset. Run `migrate()` after upgrading: it rejects existing
non-`utf8mb4` session columns rather than silently replacing Unicode characters.
Choose and perform any required schema/data conversion explicitly before use;
the store never changes existing column encodings automatically.

MySQL's `TEXT` column limits the complete serialized session JSON to 65,535
bytes, including keys, escaping, and metadata. The store rejects larger values
before backend I/O, even if the server's SQL mode would permit truncation.
Rejected values remain dirty; a local size rejection does not consume a fresh
session's first-insert authority.

`migrate()` also adds an expiry index to existing tables and is safe to repeat.
It reuses a compatible index on the actual table, including when a later
configuration spells that table with a schema qualifier or different quoting.
Existing indexes are never removed or renamed. This does not add coordination
with arbitrary concurrent schema changes; run migrations under your deployment's
schema-change policy.
`cleanup()` deletes at most 1,000 rows per call. Use `cleanup_batch(limit)` with
a limit from 1 to 10,000 to control each delete statement and obtain its deleted
row count. Schedule further calls as needed; neither method loops until the
whole table is clean. The seconds column remains compatible with older data;
loads validate the precise expiry from the serialized session, and cleanup
leaves the current second alone to avoid deleting a still-valid session.

## Sharing a store between handlers

All stores are `Clone` and cheap to clone (they hold an internal pool
or connection manager), so wrapping them in an `Arc` is unnecessary —
just clone into your application state.

## Running integration tests

SQLite integration tests run automatically using isolated in-memory databases.
The service-backed tests are marked `#[ignore]` for local development; CI runs
all of them against real services. Each test has its own Redis prefix, MongoDB
collection, or SQL table, so tests can run in parallel:

```bash
# Redis
REDIS_URL=redis://127.0.0.1:6379 \
    cargo test --features redis -- --ignored

# MongoDB
MONGODB_URL=mongodb://127.0.0.1:27017 \
    cargo test --features mongodb -- --ignored

# PostgreSQL
POSTGRES_URL=postgres://postgres:postgres@127.0.0.1/saysion_test \
    cargo test --features sqlx-postgres -- --ignored

# SQLite (runs automatically; no service required)
cargo test --features sqlx-sqlite --test sqlx_sqlite

# MySQL
MYSQL_URL=mysql://root:root@127.0.0.1/saysion_test \
    cargo test --features sqlx-mysql -- --ignored
```

[`SessionStore`]: https://docs.rs/saysion/latest/saysion/trait.SessionStore.html
[`redis::aio::ConnectionManager`]: https://docs.rs/redis/latest/redis/aio/struct.ConnectionManager.html
