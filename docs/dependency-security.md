# Dependency security policy

This library does not commit `Cargo.lock`. Updating an ignored local lockfile
alone does not protect its consumers, so the published manifest carries the
following minimum versions. Optional constraints are enabled only alongside the
backend that brings in the dependency; they disable their own default features.
The ordinary backend dependencies continue to choose the required TLS provider.

| Dependency | Minimum | Reason |
| --- | --- | --- |
| `time` | 0.3.47 | [RUSTSEC-2026-0009](https://rustsec.org/advisories/RUSTSEC-2026-0009.html) |
| `sqlx` | 0.9.1 | First SQLx SQLite driver that accepts the patched bindings |
| `libsqlite3-sys` | 0.39.0 | Patched bundled SQLite, enabled with `sqlx-sqlite`. [RUSTSEC-2026-0459](https://rustsec.org/advisories/RUSTSEC-2026-0459.html) |
| `rsa` | 0.10.0 | Patched RSA implementation for the MySQL driver's public-key authentication. [RUSTSEC-2023-0071](https://rustsec.org/advisories/RUSTSEC-2023-0071.html) |
| `event-listener` | 5.4.2 | [RUSTSEC-2026-0221](https://rustsec.org/advisories/RUSTSEC-2026-0221.html), through `async-lock` and SQLx |
| `tokio` | 1.53.3 | [RUSTSEC-2026-0386](https://rustsec.org/advisories/RUSTSEC-2026-0386.html), service-backed stores and tests |
| `ctutils` | 0.4.4 | [RUSTSEC-2026-0385](https://rustsec.org/advisories/RUSTSEC-2026-0385.html), MongoDB digest dependencies |
| `rustls` | 0.23.46 | [RUSTSEC-2026-0285](https://rustsec.org/advisories/RUSTSEC-2026-0285.html), [0346](https://rustsec.org/advisories/RUSTSEC-2026-0346.html), [0348](https://rustsec.org/advisories/RUSTSEC-2026-0348.html), [0349](https://rustsec.org/advisories/RUSTSEC-2026-0349.html), SQLx/MongoDB TLS |
| `rustls-webpki` | 0.103.16 | [RUSTSEC-2026-0382](https://rustsec.org/advisories/RUSTSEC-2026-0382.html), certificate verification |
| `webpki-roots` | 1.0.10 | [RUSTSEC-2026-0381](https://rustsec.org/advisories/RUSTSEC-2026-0381.html), root certificates; also constrains the 1.x dependency re-exported by 0.26.11 |

These constraints cover the compatible versions in saysion's graph. A downstream
application may also resolve other dependency versions and must audit its own
lockfile. Run `cargo update` before auditing an existing application lockfile.
CI generates a fresh full graph, runs `cargo audit --deny warnings` on pull
requests and weekly, and fails on new vulnerabilities, unsoundness notices,
unmaintained packages, or yanked versions. The audit has no advisory exceptions.
