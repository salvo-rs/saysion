# Migrating from 0.5 to 0.6

Saysion **0.6.0** requires **Rust 1.95 or newer**.

```toml
[dependencies]
saysion = { version = "0.6" }
```

Upgrade middleware and application dependencies together. A middleware dependency
on saysion 0.5 does not accept 0.6 store types; a direct application dependency
does not upgrade an incompatible transitive requirement. For upgrades from 0.4
or earlier, also apply the [0.5 migration guide](migration-0.5.md).

## Owned identity and expiry values

`Session::id()` returns `String` instead of `&str`. Borrow it at call sites that
accept `&str`, or bind the returned string before keeping a reference to it:

```rust
let id = session.id();
let borrowed_id: &str = &id;
```

`Session::expiry()` returns `Option<time::OffsetDateTime>` instead of an option
containing a reference. Remove `.copied()` and dereferences of returned values.
Both accessors capture the current value; later edits through a sibling handle
do not change previously returned values. `SessionSnapshot` accessors retain
their existing signatures.

This removes append-only identity and expiry histories, so repeated rotations
and expiry changes no longer retain every old value or traverse the history.

## Custom stores and dynamic dispatch

Every `SessionStore` implementation must now implement
`fn capabilities(&self) -> StoreCapabilities`. Return `SERVER_SIDE` only when
the implementation provides both `destroy_session` and `clear_store` with
server-side revocation semantics. Stateless cookie codecs return `CLIENT_SIDE`.
The default deletion methods return `SessionError::UnsupportedOperation`.

`Box<dyn DynSessionStore>` no longer implements `SessionStore`. Use
`Arc<dyn DynSessionStore>` when passing a dynamic store to a generic
`SessionStore` API. Convert an existing box with
`let shared: Arc<dyn DynSessionStore> = Arc::from(boxed);`.

## Cookie deletion and logout

`CookieStore`, `SignedCookieStore`, and `EncryptedCookieStore` now return
`SessionError::UnsupportedOperation` from `destroy_session` and `clear_store`.
Check store capabilities before requesting server-side deletion. Expire the
browser cookie in the logout response; previously copied cookie values remain
valid until their expiry. Use `ClientSessionCodec` for direct synchronous
encoding and decoding, or a server-side store when immediate revocation is needed.

## Save preparation and stored data

Built-in server-side stores capture the target identity, values, and revision
and run local encoding checks before claiming first-insert authority. A local
preflight rejection leaves authority available for a retry. A remote write with
an uncertain outcome still consumes it; reload trusted state or authenticate
again rather than retrying an uncertain insertion as fresh.

Database schemas, persisted JSON and cookie formats remain compatible with 0.5.
The public `SessionSave` and deletion-guard protocols retain their contracts.
See the [changelog](../CHANGELOG.md) and [store guide](en/stores.md).
