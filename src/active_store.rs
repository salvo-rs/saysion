//! Common trait for server-side session stores that can report the number of
//! currently live (unexpired) sessions.

use std::future::Future;

use crate::{Result, SessionStore};

/// A server-side [`SessionStore`] that can count currently active (unexpired)
/// sessions without requiring callers to sweep expired records first.
///
/// Granularity follows each backend's native expiry index so active counts do
/// not need to deserialize every stored session payload:
/// - [`crate::MemoryStore`] compares exact timestamps against `jiff::Timestamp::now()`.
/// - `RedisStore` scans live session keys under its configured prefix (excluding principal index
///   keys), relying on Redis millisecond `PX` TTL eviction.
/// - `SqlxPostgresStore`, `SqlxSqliteStore`, and `SqlxMySqlStore` filter on the indexed Unix-second
///   `expires` column (`expires IS NULL OR expires >= now`), which has 1-second granularity and may
///   include rows that expired earlier within the current second until the next second boundary.
/// - `MongoDbStore` filters on the indexed `expires_at` BSON `DateTime` field with millisecond
///   granularity, excluding expired documents even before MongoDB's background TTL monitor reaps
///   them.
pub trait ActiveSessionStore: SessionStore {
    /// Return the number of active (unexpired) sessions currently persisted in
    /// the store.
    fn count_active(&self) -> impl Future<Output = Result<u64>> + Send;
}
