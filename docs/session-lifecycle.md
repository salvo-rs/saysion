# Session identity and persistence

Server-side stores distinguish sessions created with `Session::new()` from
sessions returned by `load_session()`. Persistence bookkeeping is not part of
the serialized format. Deserializing a Session does not grant the authority to
create a server-side record; use the store's load API for an existing session.

After `regenerate()`, saving a loaded session replaces its original persisted
ID. Repeated regeneration before a save still revokes the original ID. The old
cookie cannot load the replacement, and request-local clones cannot save a
superseded identity as if it were current. Handle `SessionConflict` by
discarding the stale session, not by recreating its authentication data.

MemoryStore performs replacement under one write lock. SQL stores use a
transaction, preserving the original record if insertion of the replacement
fails; PostgreSQL (`LOCK TABLE`) and MySQL/InnoDB (`READ COMMITTED` record-lock
coordination) coordinate bulk principal revocations with concurrent rotations.
A targeted revocation only matches the requested ID. MySQL retries writes
up to eight times on deadlock. Redis uses a two-key Lua
script: deployments need EVAL permission, and both keys must occupy the same
hash slot if a cluster-aware client is added in the future. The current
ConnectionManager client targets standalone Redis.

MongoDB decouples the immutable physical `_id` from the uniquely
indexed `session_id` field, rotating a session's identity with a single atomic
`replace_one` write on `session_id`. This works on standalone servers as well as
replica sets without multi-document transactions, never exposes a two-document
window, and preserves the original record untouched if a collision or missing
source rejects the replacement.

Cancellation or an ambiguous network error can still leave a rotation's commit
outcome unknown to the caller, though at most one identity (either the original
before commit or the replacement after commit) is ever valid in storage. Do not
treat a failed rotation as confirmation of logout. Discard the failed session,
check or revoke backend state when logout is required, or require fresh
authentication and apply the application's account-level revocation policy.

These guarantees concern a particular persisted ID. Revoking every descendant
of an already completed rotation, or all sessions belonging to an account,
requires application-level account/session generations or a stable session
family. Client-side cookie stores have no server-side revocation state.

Loaded server-side sessions are updated only while their record still exists.
Saving an independent request after logout or clear returns `SessionConflict`
and cannot recreate that ID. Only a fresh `Session::new()` can create a record;
request-local clones share the knowledge that their first save has completed.
Concurrent first saves of the same fresh session are rejected. Creation authority
is consumed when the first save starts: a failed or cancelled network future
may already have written the record. If the outcome is uncertain, load through
the store using its cookie, or create a fresh session after authentication;
never retry the old object as a fresh insertion. A confirmed successful save
allows its clones to perform conditional updates.
Deleting a session after an unsaved regeneration targets its persisted source.

Same-lineage asynchronous writes and deletion now hold an asynchronous lifecycle
guard across backend work. Deletion marks destruction before waiting. A pending
first write therefore cannot issue a new usable cookie after coordinated
deletion has completed. Native stores remove a newly written target when
destruction wins during I/O. MemoryStore uses the same lock order as remote
stores: lifecycle guard first, store lock second.

When a queued rotation finds that a sibling already replaced its source,
the local check returns `SessionConflict` before issuing a write guard. This
rejection leaves coordinated deletion of the confirmed replacement available.

An interrupted creation or rotation may have reached the backend. The shared
lifecycle records this uncertain outcome, and later coordinated deletion of
that lineage returns an error rather than reporting a guarantee it cannot
provide. Reload confirmed backend state to resolve it. The public protocol uses
`SessionSave::begin_write` / `complete_with_guard` and `Session::begin_delete`;
synchronous ID selection alone does not provide this coordination. For a fresh
session that never loaded from a store and never initiated a save,
`SessionDeleteGuard::requires_backend_delete()` returns `false`, allowing
server-side stores to skip both random identity generation and redundant
backend deletion while still marking the lineage destroyed. No synchronous lock
is held across backend awaits.

## Concurrent data updates

Identity conflict checks do not provide optimistic concurrency for the contents
of a live session. Independent requests load independent maps and save complete
snapshots. If two requests both load an empty map, one adds `first` and the other
adds `second`, saving both can leave only `second`: the last backend write wins,
with no field merge or data-version comparison.

Request-local clones share data and save acknowledgment bookkeeping. Capturing
and acknowledging a revision ensures that later edits remain dirty; it does not
compare the record written by a different request or process. `SessionConflict`
therefore does not mean that all concurrent application changes are detected.
Use database atomic operations, an application version/CAS check, or account
generations for counters, one-time tokens, and other state that needs stronger
concurrency rules.

## Expiry and renewal by running requests

Loading validates the precise session expiry. This does not establish an
absolute deadline after which an already-running request can never renew it.
Such a request can extend its copied expiry and save if the physical backend
record still exists. Memory cleanup, SQL cleanup, and MongoDB's TTL monitor may
not have removed that record yet. Redis may already have expired its key, in
which case the conditional save returns `SessionConflict` instead.

Backend substitution can therefore change long-request renewal behavior. For a
fixed maximum login lifetime, retain a separate original authentication time or
maximum deadline and enforce it when authorizing and renewing, rather than
deriving it only from the sliding session expiry. Middleware implementing
sliding expiration can use `Session::expire_in_if_remaining_below` (or
`Session::try_expire_in_if_remaining_below`) to renew expiry and call
`touch_session` only when the remaining lifetime drops below a threshold.
Stateless `SignedCookieStore` and `EncryptedCookieStore` also accept an
optional `.with_max_lifetime(...)` cap to clamp newly encoded expiries and
reject unbounded or excessively far-future cookies without altering the wire
format. A destroyed or removed identity still cannot be recreated by an
ordinary stale server-side save.
