# Migrating from 0.4 to 0.5

Saysion **0.5.0** requires **Rust 1.95 or newer**.

```toml
[dependencies]
saysion = { version = "0.5" }
```

Use the same saysion version and source in middleware and application code.
A middleware dependency on 0.4 does not accept 0.5 store types. Upgrade both
dependencies together; an application's direct dependency does not upgrade a
middleware's incompatible transitive requirement.

## Custom stores and errors

Remove `#[async_trait]` from `impl SessionStore` blocks. Implement methods with
native `async fn` or `fn ... -> impl Future<Output = ...> + Send`. For dynamic
dispatch, replace `dyn SessionStore` with `dyn DynSessionStore`, including
`Arc<dyn DynSessionStore>` and `Box<dyn DynSessionStore>`.

`saysion::Result<T>` now returns `SessionError`, also available as `Error`.
Replace `Error::msg(...)` with an appropriate structured error constructor;
wrap custom errors with `SessionError::backend(error)`. Use `is_conflict()` to
detect removed or rotated sessions and `is_invalid_token()` for malformed
credentials. Discard conflicted state instead of recreating its authentication
data. Backend/codec failures should retain the application's error policy.

Add direct dependencies when using base64, hmac, or sha2; saysion no longer
re-exports those crates. With default features disabled, explicitly enable
`signed-cookie` to use `SignedCookieStore`. `EncryptedCookieStore` requires
`encrypted-cookie`.

## Read-only renewal

After updating the expiry of an existing, otherwise unchanged session, call
`touch_session` to avoid overwriting concurrent data changes. PostgreSQL,
SQLite, MySQL, MongoDB, and Redis update expiry metadata in place. Other stores
can use the default fallback to `store_session`. Fresh sessions and identity
rotations also fall back to full saves.

Changes to session data or principal bindings require `store_session`.
Metadata-only touches do not save or acknowledge those changes.

## Principal-scoped revocation

Set the application identity with `session.set_principal("user:42")` before
saving, then use `PrincipalSessionStore::destroy_principal("user:42")` to
remove its persisted sessions. `clear_principal()` removes a binding on the
next full save. Cookie codecs have no server-side revocation state.

Run SQL stores' `migrate()` and MongoDB's `initialize()` to create the new
principal columns/indexes. PostgreSQL bulk revocation briefly blocks writes
to that session table to coordinate with identity rotation; ordinary reads
continue. Redis maintains expiry-aware sorted-set indexes atomically with
session writes and renewal.

## Cloning and stored formats

Request-local clones share identity, expiry, principal, and change tracking.
Only the cookie-bearing handle emits an outgoing cookie. MemoryStore loads
remain independent snapshots; saving is required to publish changes.

JSON writes use format version 2 and embed raw JSON values. Version 1 records
remain readable and upgrade when saved. Built-in cookie codecs read legacy
three-field postcard payloads as well as the new four-field format. Custom
binary stores must account for the new optional principal field; the public
Serde representation is structurally bounded for enclosing tuples/collections.
Older releases should not be expected to read newly written formats.

`CookieStore` defaults to a 3,800-byte encoded-value limit. Account for the
cookie name, attributes, and any additional middleware signature when choosing
a limit. See the [store guide](en/stores.md) and [changelog](../CHANGELOG.md).
