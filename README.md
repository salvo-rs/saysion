<h1 align="center">saysion</h1>
<div align="center">
  <strong>
    Session support with pluggable middleware
  </strong>
</div>

<br />

<div align="center">
  <h3>
    <a href="https://docs.rs/saysion">
      API Docs
    </a>
    <span> | </span>
    <a href="https://github.com/salvo-rs/saysion/releases">
      Releases
    </a>
    <span> | </span>
    <a href="https://github.com/salvo-rs/saysion/blob/main/.github/CONTRIBUTING.md">
      Contributing
    </a>
  </h3>
</div>


*Fork from: https://github.com/http-rs/async-session*

## Installation

Saysion **0.7.0** requires **Rust 1.95 or newer**. Version 0.2.0 does not contain
`SignedCookieStore`, `SessionConflict`, or the new persistence guarantees.

Middleware and application code must use compatible saysion dependencies.
Upgrade both to 0.7 together; see the [migration guide](docs/migration-0.7.md).

```toml
[dependencies]
saysion = { version = "0.7" }
```

Add the backend feature you need, such as `features = ["redis"]`.
See the [0.7 migration guide](docs/migration-0.7.md) and [changelog](CHANGELOG.md).

## Session stores

Backend setup and feature flags: [English](docs/en/stores.md) |
[中文](docs/zh/stores.md).

### Deletion and logout

Stateless cookie stores return `SessionError::UnsupportedOperation` from
`destroy_session` and `clear_store`. On logout, expire the cookie in the
response. A previously copied cookie remains valid until expiry. Use
`ClientSessionCodec` when only encoding and decoding is needed.

Custom stores must now declare `capabilities()`. Stateful stores must
implement both deletion operations before reporting `SERVER_SIDE`.
Use `Arc<dyn DynSessionStore>` to pass a dynamic store to a generic
`SessionStore` API. Convert an existing box with `Arc::from(boxed)`.

### Store diagnostics

The memory, Redis and MongoDB stores emit debug events for completed session
operations with `backend`, `operation` and `success` fields. A successful load
may return no session. Use an application tracing span with a request ID for
correlation. Avoid putting cookies, session IDs, principals or session data in
span fields. Database drivers may have their own logging settings.

## Safety
This crate uses ``#![deny(unsafe_code)]`` to ensure everything is implemented in
100% Safe Rust.

## Contributing
Want to join us? Check out our ["Contributing" guide][contributing] and take a
look at some of these issues:

[contributing]: .github/CONTRIBUTING.md

## Acknowledgements

This work is based on the work initiated by
[@chrisdickinson](https://github.com/chrisdickinson) in
[tide#266](https://github.com/http-rs/tide/pull/266).

## License

<sup>
Licensed under either of <a href="LICENSE-APACHE">Apache License, Version
2.0</a> or <a href="LICENSE-MIT">MIT license</a> at your option.
</sup>

<br/>

<sub>
Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in this crate by you, as defined in the Apache-2.0 license, shall
be dual licensed as above, without any additional terms or conditions.
</sub>
