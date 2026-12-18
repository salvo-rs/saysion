# Migrating from 0.6 to 0.7

Saysion **0.7.0** requires **Rust 1.95 or newer**.

```toml
[dependencies]
saysion = { version = "0.7" }
```

Upgrade middleware and application dependencies together. For upgrades from 0.5
or earlier, also apply the [0.6 migration guide](migration-0.6.md).

## `jiff` replaces `time`

Saysion now uses `jiff` v1 (`default-features = false, features = ["std", "serde"]`)
instead of `time`, and re-exports `saysion::jiff`:

- `Session::expiry(&self)` returns `Option<jiff::Timestamp>`.
- `Session::set_expiry(&mut self, expiry: jiff::Timestamp)` accepts a `jiff::Timestamp`.
- `SessionSnapshot::expiry(&self)` returns `Option<&jiff::Timestamp>`.
- `SessionError` implements `From<jiff::Error>` instead of `From<time::error::ConversionRange>`.

## `redis` 1.x backend

When enabling `features = ["redis"]`, `RedisStore` now uses `redis` `1.x`. Note
that `redis::aio::ConnectionManagerConfig::set_connection_timeout` and
`set_response_timeout` take `Option<std::time::Duration>` in `redis` `1.x`.
