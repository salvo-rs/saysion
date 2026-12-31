# Changelog

## 0.8.1 — 2026-12-31

- Add active session counts, principal session listing and selective revocation. (#92, #93)
- Guard sliding expiry and cookie lifetimes, skip unnecessary deletes and reduce Redis decoding. (#91)

## 0.8.0 — 2026-12-27

### Breaking changes

- `Session::prepare_delete()` now returns `saysion::Result<String>` to reject
  invalid deletion attempts. See the [migration guide](docs/migration-0.8.md). (#90)

### Fixes

- Allow logout after a rejected rotation, preserve concurrent updates on touch
  and scope Redis principal revocation to a snapshot. (#87, #88)
- Keep session identifiers and payloads out of store traces. (#89)
- Check record expiry and size during store updates and preserve Redis
  principal expiration deadlines. (#90)

## 0.7.0 — 2026-12-18

### Breaking changes

- Replace `time` with `jiff` v1 (`default-features = false, features = ["std", "serde"]`).
  `saysion::jiff` replaces `saysion::time`, `Session::expiry()` and `Session::set_expiry()`
  use `jiff::Timestamp`, `SessionSnapshot::expiry()` returns `Option<&jiff::Timestamp>`,
  and `SessionError` implements `From<jiff::Error>`. (#86)
- Upgrade the optional `redis` backend dependency from `0.27` to `1`. (#86)

The minimum supported Rust version remains 1.95. See the
[0.7 migration guide](docs/migration-0.7.md).

Full changes: https://github.com/salvo-rs/saysion/compare/v0.6.1...v0.7.0

## 0.6.1 — 2026-12-14

### Dependencies

- Align `rand` (`0.10`), `base64` (`0.23`), `sha2` (`0.11`), `hmac` (`0.13`), and `chacha20poly1305` (`0.11`) with the `salvo` workspace to eliminate duplicate cryptography and randomness stacks. (#85)

## 0.6.0 — 2026-12-12

### Breaking changes

- Custom `SessionStore` implementations must declare `capabilities()` explicitly.
  Stateful stores must implement both deletion operations before reporting
  `StoreCapabilities::SERVER_SIDE`. (#82)
- Stateless cookie stores return `SessionError::UnsupportedOperation` from
  `destroy_session` and `clear_store`, replacing successful no-ops. Expire the
  browser cookie on logout; copied cookies remain valid until expiry. (#82)
- Removed the `SessionStore` implementation for `Box<dyn DynSessionStore>`.
  Use `Arc<dyn DynSessionStore>` for generic store APIs and convert existing
  boxes with `Arc::from(boxed)`. (#82)
- `Session::id()` now returns a `String`. Pass `&session.id()` when a
  function takes `&str`. For a longer-lived borrow, store the ID in a local. (#84)
- `Session::expiry()` now returns `Option<time::OffsetDateTime>`. Remove
  `.copied()` or dereferences of its result. Both accessors capture the
  current value. A sibling handle can update its session without changing
  a previously returned value. Immutable `SessionSnapshot` accessors and
  persisted formats are unchanged. (#84)

### Correctness and performance

- Capture server-side save identity, values, and revision and run local encoding
  checks before claiming first-insert authority. A rejected local preflight can
  be retried; a remote write with an uncertain outcome still consumes authority.
  Preserve the MySQL payload-size check before claiming an insert attempt. (#83)
- Replace append-only identity and expiry histories with current owned metadata.
  Repeated rotations and expiry changes no longer retain every previous value
  or walk the history. Capture metadata and values under one lock, and retain
  the outgoing cookie needed by each in-flight save. (#84)

The minimum supported Rust version remains 1.95. See the
[0.6 migration guide](docs/migration-0.6.md).

Full changes: https://github.com/salvo-rs/saysion/compare/v0.5.0...v0.6.0

## 0.5.0 — 2026-12-06

### Breaking changes

- `SessionStore` uses native `impl Future + Send` methods. Remove
  `#[async_trait]` from implementations; use `DynSessionStore` for boxed or
  shared trait objects.
- `SessionError` replaces `anyhow::Error`. Use `is_conflict()` and
  `is_invalid_token()` for lifecycle/token errors, and `SessionError::backend`
  to wrap custom backend errors. Depend directly on base64, hmac, and sha2;
  their deprecated re-exports have been removed.
- Request-local `Session` clones now share identity, expiry, principal, and
  change tracking. JSON writes use version 2 with raw embedded values while
  retaining reads of version 1. Public binary serialization adds an optional
  principal field; built-in cookie codecs still read legacy three-field cookies.
- `SignedCookieStore` is gated by the default `signed-cookie` feature.
  `CookieStore` now defaults to a 3,800-byte encoded-value limit.

### Added and corrected

- `touch_session` renews existing database/cache sessions without overwriting
  concurrently updated data. Fresh or rotated sessions fall back to full saves.
- Principal bindings and `PrincipalSessionStore` support account-wide session
  revocation across built-in server-side stores. SQL stores migrate principal
  indexes; PostgreSQL coordinates revocation with in-flight identity rotations.
- Add `EncryptedCookieStore`, store capability flags, synchronous
  `ClientSessionCodec`, `ExpiredSessionStore`, and `SqlxSqliteStore::connect_wal`.
- MemoryStore uses 64 shards and lazy session allocation. Raw JSON values and
  shared snapshot maps reduce copying and double escaping.
- Improve cookie validation, MongoDB expiry filtering, Redis expired-write
  handling, and SQL migration coordination.

See the [0.5 migration guide](docs/migration-0.5.md).

## 0.4.2 — 2026-12-02

- SQL stores use SQLx 0.9.1. Applications passing a pool to `new` must use
  a SQLx 0.9 pool. Literal names still work with `with_table`; pass validated
  dynamic identifiers using `sqlx::AssertSqlSafe`. The database schema and
  stored sessions are compatible. See the [store guide](docs/en/stores.md#sqlx-postgresql--sqlite--mysql).
- SQLite builds require patched `libsqlite3-sys >=0.39.0`. MySQL retains
  non-TLS RSA authentication with `rsa >=0.10.0`. Both floors apply to
  downstream users. The dependency audit now runs without advisory exceptions.
- SQL migrations reuse compatible cleanup indexes across different spellings
  of the same table name. PostgreSQL, SQLite, and MySQL preserve existing
  indexes and create a cleanup index when the available ones are unsuitable.
- All three SQL stores now share the same guarded save completion logic,
  including cleanup when session destruction races with a write.

See the [0.4.2 upgrade notes](docs/migration-0.4.md#updating-from-041-to-042).

## 0.4.1 — 2026-11-17

### Correctness and lifecycle

- MongoDB authentication lookups use the primary even when the shared client
  prefers secondaries. Read/write concerns still determine visibility and
  failover durability.
- Redis counting and clearing preserve binary key names, including non-UTF-8
  keys under an empty or literal prefix.
- PostgreSQL migrations serialize table and index creation in one transaction,
  avoiding concurrent first-start system-catalog conflicts.
- MySQL rejects complete session JSON larger than 65,535 bytes before writing
  or consuming a fresh session's creation authority, preventing silent `TEXT`
  truncation in non-strict SQL mode.
- MySQL new tables use InnoDB and a `utf8mb4` session column. Migration rejects
  incompatible legacy tables without converting data automatically; operators
  must explicitly convert those tables before startup.
- Both cookie stores reject locally destroyed sessions before issuing and
  acknowledging a new value. Existing copied cookies are still not revocable.
- `Session::try_expire_in` reports unrepresentable TTLs without changing the
  session. `expire_in` retains its existing API and documented panic behavior.

### Performance and tooling

- MemoryStore copies request data and releases displaced payloads outside the
  global store lock while preserving record and expiry-index consistency.
- Backend JSON and unsigned-cookie encoding avoid an intermediate full data-map
  clone; revision capture remains atomic with serialization.
- Signed cookies use bounded stack storage and one output allocation while
  preserving the `s1` format and 3,800-byte limit.
- MongoDB reuses collection handles and hints the `_id_` index for exact counts.
- SQLite-only builds no longer enable the network databases' TLS stack.
- Document last-write-wins field updates, backend renewal limits, Redis `PX`
  expiry and namespace scan costs. Fix the README contribution link.
- Build fixtures respect Cargo metadata and the caller's environment. CI avoids
  duplicate automatic lifecycle runs. Release jobs carry verified inputs,
  retain the dependency lock and toolchain, and compare package payloads.

### Known dependency issue

The optional SQLite backend still resolves an affected bundled SQLite through
SQLx 0.8.6. [RUSTSEC-2026-0459](https://rustsec.org/advisories/RUSTSEC-2026-0459.html)
requires opening a database/WAL pair writable by a less trusted party; ordinary
remote session values do not establish that precondition. Restrict access to
these files and assess the actual linked SQLite version. This release does not
resolve the advisory.

See the [0.4.1 upgrade notes](docs/migration-0.4.md#updating-from-040-to-041).

## 0.4.0 — 2026-10-30

This release includes the session persistence and security changes developed
since 0.2.0. The development version 0.3.0 was not published.

### Migration and compatibility

- Minimum supported Rust version: **1.95** (previously 1.92).
- Server-side creation and updates are distinct. A stale save cannot recreate
  a deleted or rotated ID; handle `SessionConflict` by discarding stale state.
- A fresh session's first persistence attempt consumes its creation authority,
  even if the outcome is uncertain or the future is cancelled. Confirm through
  the store or authenticate again instead of retrying it as a fresh insertion.
- Identity, expiry, and outgoing-cookie changes now count as `data_changed()`;
  `needs_persist()` also includes destruction. Review write-suppression policies.
- SQL and MemoryStore `cleanup()` remove one bounded batch. Repeat
  `cleanup_batch(limit)` with a work budget when draining a large backlog.

### Added and corrected

- `SignedCookieStore` authenticates cookies with HMAC-SHA256 and fallback keys;
  it does not encrypt contents or support server-side revocation.
- `SessionConflict` reports rejected stale or superseded writes.
- `SessionSave` and read-only `SessionSnapshot` expose the custom-backend
  prepare/complete protocol, validated loading, and source-aware deletion.
- Memory loads use independent snapshots; unsaved changes stay request-local.
- Revision snapshots preserve edits made while asynchronous saves are running.
- Server-side rotation revokes the original ID; logout rejects late saves.
- Subsecond expiry, literal Redis prefixes, bounded clearing, and SQL indexes
  avoid premature expiry and unbounded mutation batches.
- Debug output omits session secrets; SQL deserialization errors propagate.
- CI runs isolated real-backend contracts, feature combinations, and an external
  consumer. Dependency security floors are part of the published manifest.

See the [0.4 migration guide](docs/migration-0.4.md).
