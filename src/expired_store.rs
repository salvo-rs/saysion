//! Common trait for session backends that accumulate expired records and
//! require periodic bounded cleanup.

use crate::{MemoryStore, Result, SessionStore, async_trait};

/// A [`SessionStore`] whose expired records require explicit periodic reaping.
///
/// Backends with native automatic TTL eviction (such as Redis `PX` or MongoDB
/// TTL indexes) and stateless client-side cookie codecs do not need manual
/// sweeping. In-memory and SQL stores retain expired entries until a bounded
/// cleanup batch removes them; implementing `ExpiredSessionStore` allows
/// generic background tasks or middleware schedulers to drive cleanup across
/// any such backend uniformly.
#[async_trait]
pub trait ExpiredSessionStore: SessionStore {
    /// Remove up to `limit` expired session records (`1..=10_000`) and return
    /// the number of records removed.
    async fn cleanup_batch(&self, limit: u32) -> Result<u64>;

    /// Remove up to 1,000 expired session records in one bounded batch.
    async fn cleanup(&self) -> Result {
        self.cleanup_batch(1_000).await?;
        Ok(())
    }
}

#[async_trait]
impl ExpiredSessionStore for MemoryStore {
    async fn cleanup_batch(&self, limit: u32) -> Result<u64> {
        MemoryStore::cleanup_batch(self, limit).await
    }

    async fn cleanup(&self) -> Result {
        MemoryStore::cleanup(self).await
    }
}

#[cfg(feature = "sqlx-postgres")]
#[async_trait]
impl ExpiredSessionStore for crate::SqlxPostgresStore {
    async fn cleanup_batch(&self, limit: u32) -> Result<u64> {
        crate::SqlxPostgresStore::cleanup_batch(self, limit).await
    }

    async fn cleanup(&self) -> Result {
        crate::SqlxPostgresStore::cleanup(self).await
    }
}

#[cfg(feature = "sqlx-sqlite")]
#[async_trait]
impl ExpiredSessionStore for crate::SqlxSqliteStore {
    async fn cleanup_batch(&self, limit: u32) -> Result<u64> {
        crate::SqlxSqliteStore::cleanup_batch(self, limit).await
    }

    async fn cleanup(&self) -> Result {
        crate::SqlxSqliteStore::cleanup(self).await
    }
}

#[cfg(feature = "sqlx-mysql")]
#[async_trait]
impl ExpiredSessionStore for crate::SqlxMySqlStore {
    async fn cleanup_batch(&self, limit: u32) -> Result<u64> {
        crate::SqlxMySqlStore::cleanup_batch(self, limit).await
    }

    async fn cleanup(&self) -> Result {
        crate::SqlxMySqlStore::cleanup(self).await
    }
}
