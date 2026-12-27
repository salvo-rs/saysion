# Migrating from 0.7 to 0.8

Update the application and its middleware together. Rust 1.95 is still required.

```toml
[dependencies]
saysion = { version = "0.8" }
```

## Session deletion

`Session::prepare_delete()` now returns `saysion::Result<String>`. In a
synchronous store, use `let id = session.prepare_delete()?;` and delete only
the returned ID. Propagate errors for unverified records or conflicting
write identities. A pending rotation still targets the original persisted ID.
Asynchronous stores should use `Session::begin_delete()` to coordinate with
in-flight writes.

Redis principal revocation operates on a snapshot. Sessions added after the
snapshot are outside that revocation.

For older versions, first follow the [0.7 migration guide](migration-0.7.md).
