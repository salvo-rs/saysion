use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use async_lock::RwLock;

use crate::session_store::record_result;
use crate::{
    ActiveSessionStore, PrincipalSessionStore, Result, Session, SessionSnapshot, SessionStore,
};

const SHARD_COUNT: usize = 64;
const CLEANUP_BATCH_SIZE: usize = 256;
const DEFAULT_CLEANUP_LIMIT: u32 = 1_000;
const MAX_CLEANUP_LIMIT: u32 = 10_000;

fn shard_index(id: &str) -> usize {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in id.as_bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    ((hash ^ (hash >> 32)) as usize) & (SHARD_COUNT - 1)
}

fn floor_unix_sec(ts: jiff::Timestamp) -> i64 {
    ts.as_second() - i64::from(ts.subsec_nanosecond() < 0)
}

#[derive(Default)]
struct MemoryShard {
    records: HashMap<Arc<str>, Session>,
    expiries: BTreeSet<(jiff::Timestamp, Arc<str>)>,
    principals: HashMap<Arc<str>, HashSet<Arc<str>>>,
}

impl MemoryShard {
    fn earliest_unix_sec(&self) -> i64 {
        self.expiries
            .first()
            .map_or(i64::MAX, |(expiry, _)| floor_unix_sec(*expiry))
    }

    fn insert(&mut self, id: &str, session: Session) -> Option<Session> {
        let previous = self.remove(id);
        let key: Arc<str> = Arc::from(id);
        if let Some(expiry) = session.expiry() {
            self.expiries.insert((expiry, key.clone()));
        }
        if let Some(principal) = session.principal() {
            self.principals
                .entry(Arc::from(principal))
                .or_default()
                .insert(key.clone());
        }
        self.records.insert(key, session);
        previous
    }

    fn remove(&mut self, id: &str) -> Option<Session> {
        let (key, previous) = self.records.remove_entry(id)?;
        if let Some(expiry) = previous.expiry() {
            self.expiries.remove(&(expiry, key.clone()));
        }
        if let Some(principal) = previous.principal()
            && let Some(ids) = self.principals.get_mut(principal.as_str())
        {
            ids.remove(&key);
            if ids.is_empty() {
                self.principals.remove(principal.as_str());
            }
        }
        Some(previous)
    }

    fn destroy_principal(&mut self, principal: &str) -> u64 {
        let Some(ids) = self.principals.remove(principal) else {
            return 0;
        };
        let mut removed = 0_u64;
        for id in ids {
            if let Some((key, previous)) = self.records.remove_entry(id.as_ref()) {
                if let Some(expiry) = previous.expiry() {
                    self.expiries.remove(&(expiry, key));
                }
                removed += 1;
            }
        }
        removed
    }

    fn destroy_principal_except(&mut self, principal: &str, keep_id: &str) -> u64 {
        let Some((principal_key, mut ids)) = self.principals.remove_entry(principal) else {
            return 0;
        };
        let kept = ids.take(keep_id);
        let mut removed = 0_u64;
        for id in ids {
            if let Some((key, previous)) = self.records.remove_entry(id.as_ref()) {
                if let Some(expiry) = previous.expiry() {
                    self.expiries.remove(&(expiry, key));
                }
                removed += 1;
            }
        }
        if let Some(kept_key) = kept
            && self
                .records
                .get(kept_key.as_ref())
                .is_some_and(|session| session.principal().as_deref() == Some(principal))
        {
            self.principals
                .insert(principal_key, HashSet::from([kept_key]));
        }
        removed
    }

    fn expired_candidates(
        &self,
        now: jiff::Timestamp,
        limit: usize,
        #[cfg(test)] examined: &std::sync::atomic::AtomicUsize,
    ) -> Vec<Arc<str>> {
        // Start at the oldest expiry. Permanent records are never indexed, and
        // the first live entry terminates the scan regardless of shard size.
        let mut expiries = self.expiries.iter();
        let mut ids = Vec::new();
        for _ in 0..limit {
            let Some((expiry, id)) = expiries.next() else {
                break;
            };
            #[cfg(test)]
            examined.fetch_add(1, Ordering::Relaxed);
            if *expiry >= now {
                break;
            }
            ids.push(id.clone());
        }
        ids
    }
}

struct ShardSlot {
    lock: RwLock<MemoryShard>,
    earliest_expiry_sec: AtomicI64,
}

impl Default for ShardSlot {
    fn default() -> Self {
        Self {
            lock: RwLock::new(MemoryShard::default()),
            earliest_expiry_sec: AtomicI64::new(i64::MAX),
        }
    }
}

impl ShardSlot {
    fn sync_earliest(&self, shard: &MemoryShard) {
        self.earliest_expiry_sec
            .store(shard.earliest_unix_sec(), Ordering::Release);
    }
}

struct ShardedState {
    shards: [ShardSlot; SHARD_COUNT],
    #[cfg(test)]
    cleanup_entries_examined: std::sync::atomic::AtomicUsize,
}

impl Default for ShardedState {
    fn default() -> Self {
        Self {
            shards: std::array::from_fn(|_| ShardSlot::default()),
            #[cfg(test)]
            cleanup_entries_examined: std::sync::atomic::AtomicUsize::new(0),
        }
    }
}

/// # in-memory session store
/// Because there is no external
/// persistence, this session store is ephemeral and will be cleared
/// on server restart.
///
/// Internally partitioned across 64 independent read-write shards with shared
/// `Arc<str>` keys and atomic per-shard earliest-expiry watermarks so unrelated
/// reads, writes, and bounded cleanups do not serialize on a single global lock.
///
/// # ***READ THIS BEFORE USING IN A PRODUCTION DEPLOYMENT***
///
/// Storing sessions only in memory brings the following problems:
///
/// 1. All sessions must fit in available memory (important for high load services)
/// 2. Expired records require periodic [MemoryStore::cleanup] or [MemoryStore::cleanup_batch]
///    calls; expiry only prevents loading them. If sessions are not cleaned up properly it might
///    result in OOM.
/// 3. All sessions will be lost on shutdown
/// 4. If the service is clustered particular session will be stored only on a single instance. This
///    might be solved by using load balancers with sticky sessions. Unfortunately, this solution
///    brings additional complexity especially if the connection is using secure transport since the
///    load balancer has to perform SSL termination to understand where should it forward packets to
///
/// Example crates providing alternative implementations:
/// - [async-sqlx-session](https://crates.io/crates/async-sqlx-session) postgres & sqlite
/// - [async-redis-session](https://crates.io/crates/async-redis-session)
/// - [async-mongodb-session](https://crates.io/crates/async-mongodb-session)
#[derive(Default, Clone)]
pub struct MemoryStore {
    inner: Arc<ShardedState>,
}

impl std::fmt::Debug for MemoryStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Do not traverse sessions or acquire shard locks for diagnostics.
        f.debug_struct("MemoryStore")
            .field("shards", &SHARD_COUNT)
            .finish_non_exhaustive()
    }
}

impl SessionStore for MemoryStore {
    fn capabilities(&self) -> crate::StoreCapabilities {
        crate::StoreCapabilities::SERVER_SIDE
    }

    async fn load_session(&self, cookie_value: String) -> Result<Option<Session>> {
        record_result("memory", "load", self.load_inner(cookie_value).await)
    }

    async fn store_session(&self, session: Session) -> Result<Option<String>> {
        record_result("memory", "store", self.store_inner(session).await)
    }

    async fn touch_session(&self, session: Session) -> Result<Option<String>> {
        record_result("memory", "touch", self.touch_inner(session).await)
    }

    async fn destroy_session(&self, session: Session) -> Result {
        record_result("memory", "destroy", self.destroy_inner(session).await)
    }

    async fn clear_store(&self) -> Result {
        record_result("memory", "clear", self.clear_inner().await)
    }
}

impl MemoryStore {
    async fn load_inner(&self, cookie_value: String) -> Result<Option<Session>> {
        let id = Session::id_from_cookie_value(&cookie_value)?;
        let slot = &self.inner.shards[shard_index(&id)];
        let record = {
            let state = slot.lock.read().await;
            state
                .records
                .get(id.as_str())
                .filter(|session| !session.is_expired())
                .cloned()
        };
        // Persisted records are immutable: replacement swaps the whole entry.
        // Retain ownership cheaply under the shard lock, then make the
        // request's independent data snapshot after releasing that lock.
        match record {
            Some(record) => record.snapshot().validate_loaded(&cookie_value),
            None => Ok(None),
        }
    }

    async fn store_inner(&self, session: Session) -> Result<Option<String>> {
        let ((snapshot, revision), origin, mut write) = session
            .begin_store_write(false, |source| Ok(source.persistence_snapshot()))
            .await?;
        let target_id = snapshot.id().to_owned();
        let target_idx = shard_index(&target_id);
        let cross_shard_origin = origin
            .as_deref()
            .filter(|old_id| *old_id != target_id.as_str())
            .map(|old_id| (old_id, shard_index(old_id)))
            .filter(|&(_, old_idx)| old_idx != target_idx);

        if let Some((old_id, source_idx)) = cross_shard_origin {
            // Acquire distinct shards in strictly ascending index order so
            // concurrent opposing rotations can never deadlock while keeping
            // cross-shard replacement atomic to external readers and writers.
            let (first_idx, second_idx) = if source_idx < target_idx {
                (source_idx, target_idx)
            } else {
                (target_idx, source_idx)
            };
            let first_slot = &self.inner.shards[first_idx];
            let second_slot = &self.inner.shards[second_idx];
            let mut first_guard = first_slot.lock.write().await;
            let mut second_guard = second_slot.lock.write().await;
            let (source_state, target_state) = if source_idx < target_idx {
                (&mut *first_guard, &mut *second_guard)
            } else {
                (&mut *second_guard, &mut *first_guard)
            };
            if session.is_destroyed()
                || !source_state.records.contains_key(old_id)
                || target_state.records.contains_key(target_id.as_str())
            {
                return Err(crate::SessionConflict.into());
            }
            let removed_origin = source_state.remove(old_id).ok_or(crate::SessionConflict)?;
            let previous = target_state.insert(&target_id, snapshot.mark_loaded());
            if let Err(error) = write.finish() {
                let removed_target = target_state.remove(&target_id);
                first_slot.sync_earliest(&first_guard);
                second_slot.sync_earliest(&second_guard);
                drop((second_guard, first_guard));
                drop((removed_origin, previous, removed_target));
                return Err(error);
            }
            first_slot.sync_earliest(&first_guard);
            second_slot.sync_earliest(&second_guard);
            drop((second_guard, first_guard));
            drop((removed_origin, previous));
        } else {
            let slot = &self.inner.shards[target_idx];
            let mut state = slot.lock.write().await;
            if session.is_destroyed() {
                return Err(crate::SessionConflict.into());
            }
            if let Some(source) = origin.as_deref()
                && !state.records.contains_key(source)
            {
                return Err(crate::SessionConflict.into());
            }
            if origin.as_deref() != Some(target_id.as_str())
                && state.records.contains_key(target_id.as_str())
            {
                return Err(crate::SessionConflict.into());
            }
            let removed_origin = if let Some(old_id) = origin
                .as_deref()
                .filter(|old_id| *old_id != target_id.as_str())
            {
                Some(state.remove(old_id).ok_or(crate::SessionConflict)?)
            } else {
                None
            };
            let previous = state.insert(&target_id, snapshot.mark_loaded());
            if let Err(error) = write.finish() {
                let removed_target = state.remove(&target_id);
                slot.sync_earliest(&state);
                drop(state);
                drop((removed_origin, previous, removed_target));
                return Err(error);
            }
            slot.sync_earliest(&state);
            drop(state);
            drop((removed_origin, previous));
        }

        session.mark_persisted();
        session.acknowledge_revision(revision);
        Ok(session.into_cookie_value())
    }

    async fn touch_inner(&self, session: Session) -> Result<Option<String>> {
        let Some(touch) = session.prepare_touch()? else {
            return self.store_inner(session).await;
        };
        let mut write = session.begin_backend_write(&touch.origin, false).await?;
        let slot = &self.inner.shards[shard_index(&touch.id)];
        let mut state = slot.lock.write().await;
        // A load may still hold a clone of the stored record. Replace it with
        // an independent snapshot of the latest data and principal, preserving
        // both across a stale reader's expiry-only update.
        let current = state
            .records
            .get(touch.id.as_str())
            .ok_or(crate::SessionConflict)?;
        let mut renewed = current.snapshot();
        renewed.set_expiry_for_load(touch.expiry);
        write.finish()?;
        let previous = state.insert(&touch.id, renewed.mark_loaded());
        slot.sync_earliest(&state);
        drop(state);
        drop(previous);
        session.mark_persisted();
        Ok(session.into_cookie_value())
    }

    async fn destroy_inner(&self, mut session: Session) -> Result {
        let deletion = session.begin_delete().await?;
        if !deletion.requires_backend_delete() {
            return Ok(());
        }
        let slot = &self.inner.shards[shard_index(deletion.id())];
        let removed = {
            let mut state = slot.lock.write().await;
            let removed = state.remove(deletion.id());
            slot.sync_earliest(&state);
            removed
        };
        drop(removed);
        Ok(())
    }

    async fn clear_inner(&self) -> Result {
        let removed = {
            let mut guards = Vec::with_capacity(SHARD_COUNT);
            for slot in &self.inner.shards {
                guards.push(slot.lock.write().await);
            }
            let mut displaced = Vec::with_capacity(SHARD_COUNT);
            for (slot, guard) in self.inner.shards.iter().zip(guards.iter_mut()) {
                displaced.push((
                    std::mem::take(&mut guard.records),
                    std::mem::take(&mut guard.expiries),
                    std::mem::take(&mut guard.principals),
                ));
                slot.earliest_expiry_sec.store(i64::MAX, Ordering::Release);
            }
            displaced
        };
        drop(removed);
        Ok(())
    }
}

impl MemoryStore {
    /// Create a new instance of MemoryStore
    pub fn new() -> Self {
        Self::default()
    }

    /// Remove at most 1,000 expired sessions in one cleanup batch.
    ///
    /// Schedule this periodically, or use [`Self::cleanup_batch`] to choose a
    /// limit and observe progress. Expired records beyond this batch remain
    /// inaccessible and will be removed by subsequent calls.
    pub async fn cleanup(&self) -> Result {
        self.cleanup_batch(DEFAULT_CLEANUP_LIMIT).await?;
        Ok(())
    }

    /// Remove up to `limit` expired sessions and return the number removed.
    ///
    /// `limit` must be between 1 and 10,000. Shards whose earliest expiry is in
    /// the future are skipped without acquiring their lock, and an ordered
    /// expiry index bounds candidate inspection and allocation by this limit
    /// without scanning live or permanent records. Concurrent renewals can
    /// reduce the removal count. Each shard write lock covers at most 256
    /// candidates; work also depends on the payload sizes of removed sessions,
    /// so this is not a wall-clock deadline.
    pub async fn cleanup_batch(&self, limit: u32) -> Result<u64> {
        if !(1..=MAX_CLEANUP_LIMIT).contains(&limit) {
            return Err(crate::SessionError::invalid_input(format!(
                "cleanup batch size must be between 1 and {MAX_CLEANUP_LIMIT}"
            )));
        }
        tracing::debug!("cleaning up memory store...");
        let now = jiff::Timestamp::now();
        let candidates = self.expired_candidates(now, limit as usize).await;
        tracing::debug!("found {} expired sessions", candidates.len());
        Ok(self.remove_expired_candidates(&candidates, now).await)
    }

    async fn expired_candidates(
        &self,
        now: jiff::Timestamp,
        limit: usize,
    ) -> Vec<(usize, Arc<str>)> {
        let now_sec = floor_unix_sec(now);
        let mut candidates = Vec::new();
        for (idx, slot) in self.inner.shards.iter().enumerate() {
            let remaining = limit - candidates.len();
            if remaining == 0 {
                break;
            }
            if slot.earliest_expiry_sec.load(Ordering::Acquire) > now_sec {
                continue;
            }
            let shard_ids = {
                let state = slot.lock.read().await;
                state.expired_candidates(
                    now,
                    remaining,
                    #[cfg(test)]
                    &self.inner.cleanup_entries_examined,
                )
            };
            candidates.extend(shard_ids.into_iter().map(|id| (idx, id)));
        }
        candidates
    }

    async fn remove_expired_candidates(
        &self,
        candidates: &[(usize, Arc<str>)],
        now: jiff::Timestamp,
    ) -> u64 {
        let mut count = 0;
        let mut cursor = 0;
        while cursor < candidates.len() {
            let shard_idx = candidates[cursor].0;
            let mut end = cursor + 1;
            while end < candidates.len()
                && end - cursor < CLEANUP_BATCH_SIZE
                && candidates[end].0 == shard_idx
            {
                end += 1;
            }
            let slot = &self.inner.shards[shard_idx];
            let mut state = slot.lock.write().await;
            let mut removed = Vec::new();
            for (_, id) in &candidates[cursor..end] {
                // A request may have renewed this ID after candidate selection.
                // Check the current entry while holding the same lock as remove.
                let expired = state
                    .records
                    .get(id.as_ref())
                    .is_some_and(|session| session.expiry().is_some_and(|expiry| expiry < now));
                if expired && let Some(session) = state.remove(id.as_ref()) {
                    removed.push(session);
                    count += 1;
                }
            }
            slot.sync_earliest(&state);
            // Destructing a large payload need not hold the shard lock.
            drop(state);
            drop(removed);
            cursor = end;
        }
        count
    }

    /// Returns the total number of physical records in the memory store,
    /// including expired records that have not yet been removed by cleanup.
    ///
    /// Use [`Self::count_active`] to count only unexpired sessions.
    ///
    /// # Example
    /// ```rust
    /// # use saysion::{MemoryStore, Session, SessionStore};
    /// # #[tokio::main]
    /// # async fn main() -> saysion::Result {
    /// let mut store = MemoryStore::new();
    /// assert_eq!(store.count().await, 0);
    /// store.store_session(Session::new()).await?;
    /// assert_eq!(store.count().await, 1);
    /// # Ok(()) }
    /// ```
    pub async fn count(&self) -> usize {
        let mut total = 0;
        for slot in &self.inner.shards {
            total += slot.lock.read().await.records.len();
        }
        total
    }

    /// Returns the number of live (unexpired) sessions across all shards.
    ///
    /// # Example
    /// ```rust
    /// # use saysion::{MemoryStore, Session, SessionStore};
    /// # use saysion::jiff::{SignedDuration, Timestamp};
    /// # #[tokio::main]
    /// # async fn main() -> saysion::Result {
    /// let store = MemoryStore::new();
    /// let mut expired = Session::new();
    /// expired.set_expiry(Timestamp::now() - SignedDuration::from_secs(1));
    /// store.store_session(expired).await?;
    /// store.store_session(Session::new()).await?;
    /// assert_eq!(store.count().await, 2);
    /// assert_eq!(store.count_active().await, 1);
    /// # Ok(()) }
    /// ```
    pub async fn count_active(&self) -> usize {
        let now = jiff::Timestamp::now();
        let mut active = 0;
        for slot in &self.inner.shards {
            let state = slot.lock.read().await;
            active += state
                .records
                .values()
                .filter(|session| session.expiry().is_none_or(|expiry| expiry >= now))
                .count();
        }
        active
    }

    /// Remove all sessions bound to `principal`, returning the number removed.
    pub async fn destroy_principal(&self, principal: &str) -> Result<u64> {
        // Lock all shards in ascending index order (matching cross-shard
        // rotations in `store_session`) so a concurrent rotation cannot move a
        // session from an unvisited shard into an already-visited shard.
        let mut guards = Vec::with_capacity(self.inner.shards.len());
        for slot in &self.inner.shards {
            guards.push(slot.lock.write().await);
        }
        let mut removed = 0_u64;
        for (slot, shard) in self.inner.shards.iter().zip(guards.iter_mut()) {
            let count = shard.destroy_principal(principal);
            if count > 0 {
                slot.sync_earliest(shard);
                removed += count;
            }
        }
        Ok(removed)
    }

    /// Remove all sessions bound to `principal` except the session whose ID
    /// equals `keep_id`, returning the number removed.
    pub async fn destroy_principal_except(&self, principal: &str, keep_id: &str) -> Result<u64> {
        // Lock all shards in ascending index order so a concurrent cross-shard
        // rotation cannot move a sibling session from an unvisited shard into
        // an already-visited shard and escape revocation.
        let mut guards = Vec::with_capacity(self.inner.shards.len());
        for slot in &self.inner.shards {
            guards.push(slot.lock.write().await);
        }
        let mut removed = 0_u64;
        for (slot, shard) in self.inner.shards.iter().zip(guards.iter_mut()) {
            let count = shard.destroy_principal_except(principal, keep_id);
            if count > 0 {
                slot.sync_earliest(shard);
                removed += count;
            }
        }
        Ok(removed)
    }

    /// Return read-only [`SessionSnapshot`]s of all active (unexpired)
    /// sessions bound to `principal`, sorted by [`SessionSnapshot::id`]
    /// ascending.
    pub async fn list_principal(&self, principal: &str) -> Result<Vec<SessionSnapshot>> {
        // Acquire shard read locks in ascending index order so concurrent
        // cross-shard rotations cannot cause a session to be omitted or listed
        // twice across shards.
        let mut guards = Vec::with_capacity(self.inner.shards.len());
        for slot in &self.inner.shards {
            guards.push(slot.lock.read().await);
        }
        let now = jiff::Timestamp::now();
        let mut snapshots = Vec::new();
        for shard in &guards {
            let Some(ids) = shard.principals.get(principal) else {
                continue;
            };
            for id in ids {
                let Some(record) = shard.records.get(id.as_ref()) else {
                    continue;
                };
                let snapshot = record.read_only_snapshot();
                if snapshot.id() != id.as_ref() {
                    return Err(crate::SessionError::invalid_token(
                        "stored session ID does not match record key",
                    ));
                }
                if snapshot.principal() == Some(principal)
                    && snapshot.expiry().is_none_or(|&expiry| expiry >= now)
                {
                    snapshots.push(snapshot);
                }
            }
        }
        drop(guards);
        snapshots.sort_by(|a, b| a.id().cmp(b.id()));
        Ok(snapshots)
    }

    /// Atomically remove `session_id` only if it currently exists, is not
    /// expired, and is bound to `principal`.
    pub async fn destroy_principal_session(
        &self,
        principal: &str,
        session_id: &str,
    ) -> Result<bool> {
        let now = jiff::Timestamp::now();
        let slot = &self.inner.shards[shard_index(session_id)];
        let mut state = slot.lock.write().await;
        let is_matching_active = state.records.get(session_id).is_some_and(|record| {
            record.principal().as_deref() == Some(principal)
                && record.expiry().is_none_or(|expiry| expiry >= now)
        });
        if !is_matching_active {
            return Ok(false);
        }
        let removed = state.remove(session_id);
        slot.sync_earliest(&state);
        drop(state);
        drop(removed);
        Ok(true)
    }
}

impl ActiveSessionStore for MemoryStore {
    async fn count_active(&self) -> Result<u64> {
        Ok(MemoryStore::count_active(self).await as u64)
    }
}

impl PrincipalSessionStore for MemoryStore {
    async fn destroy_principal(&self, principal: &str) -> Result<u64> {
        MemoryStore::destroy_principal(self, principal).await
    }

    async fn destroy_principal_except(&self, principal: &str, keep_id: &str) -> Result<u64> {
        MemoryStore::destroy_principal_except(self, principal, keep_id).await
    }

    async fn list_principal(&self, principal: &str) -> Result<Vec<SessionSnapshot>> {
        MemoryStore::list_principal(self, principal).await
    }

    async fn destroy_principal_session(&self, principal: &str, session_id: &str) -> Result<bool> {
        MemoryStore::destroy_principal_session(self, principal, session_id).await
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    async fn test_insert_raw_record(store: &MemoryStore, id: &str, session: Session) {
        let slot = &store.inner.shards[shard_index(id)];
        let mut state = slot.lock.write().await;
        state.insert(id, session);
        slot.sync_earliest(&state);
    }

    fn examined(store: &MemoryStore) -> usize {
        store.inner.cleanup_entries_examined.load(Ordering::Relaxed)
    }

    async fn assert_all_shards_consistent(store: &MemoryStore) {
        for slot in &store.inner.shards {
            let state = slot.lock.read().await;
            let expected: BTreeSet<_> = state
                .records
                .iter()
                .filter_map(|(id, session)| session.expiry().map(|expiry| (expiry, id.clone())))
                .collect();
            assert_eq!(state.expiries, expected);
            let mut expected_principals: HashMap<Arc<str>, HashSet<Arc<str>>> = HashMap::new();
            for (id, session) in &state.records {
                if let Some(principal) = session.principal() {
                    expected_principals
                        .entry(Arc::from(principal))
                        .or_default()
                        .insert(id.clone());
                }
            }
            assert_eq!(state.principals, expected_principals);
            assert_eq!(
                slot.earliest_expiry_sec.load(Ordering::Acquire),
                state.earliest_unix_sec()
            );
        }
    }

    #[tokio::test]
    async fn a_misbound_record_is_rejected_instead_of_loading_another_identity() -> Result {
        let store = MemoryStore::new();
        let first_cookie = store.store_session(Session::new()).await?.unwrap();
        let first_id = Session::id_from_cookie_value(&first_cookie)?;
        let mut other = Session::new();
        other.insert("owner", "other")?;
        let other_id = other.id();
        let other_cookie = store.store_session(other).await?.unwrap();
        {
            let other_slot = &store.inner.shards[shard_index(&other_id)];
            let wrong = other_slot
                .lock
                .read()
                .await
                .records
                .get(other_id.as_str())
                .unwrap()
                .snapshot();
            test_insert_raw_record(&store, &first_id, wrong).await;
        }
        assert!(store.load_session(first_cookie).await.is_err());
        assert_eq!(
            store
                .load_session(other_cookie)
                .await?
                .unwrap()
                .get::<String>("owner")
                .as_deref(),
            Some("other")
        );
        Ok(())
    }

    #[test]
    fn cleanup_cutoff_keeps_equal_timestamps_and_removes_past_ones() {
        let mut state = MemoryShard::default();
        let counter = std::sync::atomic::AtomicUsize::new(0);
        let now = jiff::Timestamp::now();
        let mut session = Session::new();
        session.set_expiry(now);
        let id = session.id();
        state.insert(&id, session);
        assert!(state.expired_candidates(now, 10, &counter).is_empty());
        assert_eq!(
            state.expired_candidates(now + jiff::SignedDuration::from_nanos(1), 10, &counter),
            vec![Arc::<str>::from(id.as_str())]
        );
    }

    #[tokio::test]
    async fn cleanup_default_and_explicit_limits_bound_inspection_and_removal() -> Result {
        let store = MemoryStore::new();
        let expiry = jiff::Timestamp::now() - jiff::SignedDuration::from_secs(1);
        for _ in 0..1_007 {
            let mut session = Session::new();
            session.set_expiry(expiry);
            test_insert_raw_record(&store, &session.id(), session.snapshot()).await;
        }
        assert!(store.cleanup_batch(0).await.is_err());
        assert!(store.cleanup_batch(10_001).await.is_err());
        assert_eq!(examined(&store), 0);
        store.cleanup().await?;
        assert_eq!(store.count().await, 7);
        assert_eq!(examined(&store), 1_000);
        assert_eq!(store.cleanup_batch(3).await?, 3);
        assert_eq!(store.count().await, 4);
        assert_eq!(examined(&store), 1_003);
        assert_eq!(store.cleanup_batch(10_000).await?, 4);
        assert_eq!(store.cleanup_batch(10_000).await?, 0);
        assert_eq!(store.count().await, 0);
        assert_all_shards_consistent(&store).await;
        Ok(())
    }

    #[tokio::test]
    async fn overlapping_cleanup_batches_do_not_delete_additional_records() -> Result {
        let store = MemoryStore::new();
        let now = jiff::Timestamp::now();
        for _ in 0..5 {
            let mut session = Session::new();
            session.set_expiry(now - jiff::SignedDuration::from_secs(1));
            test_insert_raw_record(&store, &session.id(), session.snapshot()).await;
        }
        // Model both callers selecting before either gets the removal lock.
        let first = store.expired_candidates(now, 3).await;
        let second = store.expired_candidates(now, 3).await;
        assert_eq!(first, second);
        assert_eq!(store.remove_expired_candidates(&first, now).await, 3);
        assert_eq!(store.remove_expired_candidates(&second, now).await, 0);
        assert_eq!(store.count().await, 2);
        assert_all_shards_consistent(&store).await;
        assert_eq!(store.cleanup_batch(3).await?, 2);
        assert_eq!(store.count().await, 0);
        Ok(())
    }

    #[tokio::test]
    async fn cleanup_does_not_scan_large_live_or_permanent_record_sets() -> Result {
        let store = MemoryStore::new();
        let now = jiff::Timestamp::now();
        for _ in 0..20_000 {
            let mut live = Session::new();
            live.set_expiry(now + jiff::SignedDuration::from_secs(3_600));
            test_insert_raw_record(&store, &live.id(), live.snapshot()).await;
            let permanent = Session::new();
            test_insert_raw_record(&store, &permanent.id(), permanent.snapshot()).await;
        }
        for _ in 0..3 {
            let mut expired = Session::new();
            expired.set_expiry(now - jiff::SignedDuration::from_secs(1));
            test_insert_raw_record(&store, &expired.id(), expired.snapshot()).await;
        }
        assert_eq!(store.count().await, 40_003);
        assert_eq!(store.count_active().await, 40_000);
        assert_eq!(store.cleanup_batch(2).await?, 2);
        let first_examined = examined(&store);
        assert!(
            (2..=4).contains(&first_examined),
            "first_examined={first_examined}"
        );
        assert_eq!(store.cleanup_batch(10).await?, 1);
        // At most the 3 expired entries plus 1 live terminator per visited shard;
        // shards containing only future expiries are skipped via earliest_expiry_sec.
        let after_drain = examined(&store);
        assert!((3..=7).contains(&after_drain), "examined={after_drain}");
        assert_eq!(store.cleanup_batch(10_000).await?, 0);
        assert_eq!(
            examined(&store),
            after_drain,
            "future-only shards must be skipped without BTreeSet inspection"
        );
        assert_eq!(store.count().await, 40_000);
        assert_all_shards_consistent(&store).await;
        Ok(())
    }

    #[tokio::test]
    async fn expiry_index_tracks_updates_rotations_destruction_and_clear() -> Result {
        let store = MemoryStore::new();
        let mut session = Session::new();
        session.expire_in(Duration::from_secs(3_600));
        let old_expiry = session.expiry().unwrap();
        let old_id = session.id();
        let old_cookie = store.store_session(session).await?.unwrap();
        let mut loaded = store.load_session(old_cookie.clone()).await?.unwrap();
        loaded.set_expiry(old_expiry + jiff::SignedDuration::from_secs(3_600));
        store.store_session(loaded).await?;
        {
            let slot = &store.inner.shards[shard_index(&old_id)];
            let state = slot.lock.read().await;
            assert!(
                !state
                    .expiries
                    .contains(&(old_expiry, Arc::from(old_id.as_str())))
            );
            assert_eq!(state.expiries.len(), 1);
        }
        assert_all_shards_consistent(&store).await;
        let mut rotating = store.load_session(old_cookie).await?.unwrap();
        // Force a cross-shard rotation to verify two-shard lock ordering & index sync.
        while shard_index(&rotating.id()) == shard_index(&old_id) {
            rotating.regenerate();
        }
        let cookie = store.store_session(rotating).await?.unwrap();
        assert_all_shards_consistent(&store).await;
        let loaded = store.load_session(cookie).await?.unwrap();
        store.destroy_session(loaded).await?;
        assert_eq!(store.count().await, 0);
        assert_all_shards_consistent(&store).await;

        let mut session = Session::new();
        session.expire_in(Duration::from_secs(3_600));
        store.store_session(session).await?;
        store.store_session(Session::new()).await?;
        store.clear_store().await?;
        assert_eq!(store.count().await, 0);
        assert_all_shards_consistent(&store).await;
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_opposing_cross_shard_rotations_never_deadlock() -> Result {
        let store = MemoryStore::new();
        let first_session = Session::new();
        let first_shard = shard_index(&first_session.id());
        let first_cookie = store.store_session(first_session).await?.unwrap();

        let mut second_session = Session::new();
        while shard_index(&second_session.id()) == first_shard {
            second_session = Session::new();
        }
        let second_shard = shard_index(&second_session.id());
        let second_cookie = store.store_session(second_session).await?.unwrap();

        let mut rot_a = store.load_session(first_cookie).await?.unwrap();
        while shard_index(&rot_a.id()) != second_shard {
            rot_a.regenerate();
        }
        let mut rot_b = store.load_session(second_cookie).await?.unwrap();
        while shard_index(&rot_b.id()) != first_shard {
            rot_b.regenerate();
        }

        let s1 = store.clone();
        let s2 = store.clone();
        let (res_a, res_b) = tokio::time::timeout(Duration::from_secs(5), async move {
            tokio::join!(
                tokio::spawn(async move { s1.store_session(rot_a).await }),
                tokio::spawn(async move { s2.store_session(rot_b).await }),
            )
        })
        .await
        .expect("concurrent rotations must not deadlock");
        let new_a = res_a.expect("task A panicked")?.unwrap();
        let new_b = res_b.expect("task B panicked")?.unwrap();
        assert!(store.load_session(new_a).await?.is_some());
        assert!(store.load_session(new_b).await?.is_some());
        assert_eq!(store.count().await, 2);
        assert_all_shards_consistent(&store).await;
        Ok(())
    }

    #[tokio::test]
    async fn loading_expired_records_never_copies_the_session_payload() -> Result {
        let store = MemoryStore::new();
        let mut session = Session::new();
        session.insert("large", "x".repeat(1 << 20))?;
        session.set_expiry(jiff::Timestamp::now() - jiff::SignedDuration::from_secs(1));
        let cookie = store.store_session(session).await?.unwrap();
        let before = crate::session::SNAPSHOT_CALLS.with(|calls| calls.get());
        for _ in 0..3 {
            assert!(store.load_session(cookie.clone()).await?.is_none());
        }
        let after = crate::session::SNAPSHOT_CALLS.with(|calls| calls.get());
        assert_eq!(after, before, "expired records must not enter snapshot()");

        // Instrumentation also observes the real load path for valid records.
        let cookie = store.store_session(Session::new()).await?.unwrap();
        assert!(store.load_session(cookie).await?.is_some());
        let after_valid = crate::session::SNAPSHOT_CALLS.with(|calls| calls.get());
        assert_eq!(after_valid, before + 1);
        Ok(())
    }

    #[tokio::test]
    async fn saving_a_snapshot_does_not_clear_a_later_clone_edit() -> Result {
        use std::future::{Future, poll_fn};
        use std::task::Poll;

        let store = MemoryStore::new();
        let mut session = Session::new();
        session.insert("value", 1)?;
        let mut editor = session.clone();
        let target_slot = &store.inner.shards[shard_index(&session.id())];
        let blocker = target_slot.lock.write().await;
        let mut save = std::pin::pin!(store.store_session(session));
        poll_fn(|cx| match save.as_mut().poll(cx) {
            Poll::Pending => Poll::Ready(()),
            Poll::Ready(result) => panic!("save completed while the shard was blocked: {result:?}"),
        })
        .await;
        editor.insert("value", 2)?;
        drop(blocker);
        let cookie = save.await?.unwrap();

        assert!(editor.data_changed());
        assert_eq!(
            store
                .load_session(cookie.clone())
                .await?
                .unwrap()
                .get::<u64>("value"),
            Some(1)
        );
        store.store_session(editor.clone()).await?;
        assert!(!editor.data_changed());
        assert_eq!(
            store
                .load_session(cookie)
                .await?
                .unwrap()
                .get::<u64>("value"),
            Some(2)
        );
        Ok(())
    }

    #[tokio::test]
    async fn cleanup_rechecks_renewed_candidates_before_removal() -> Result {
        let store = MemoryStore::new();
        let now = jiff::Timestamp::now();
        let mut session = Session::new();
        session.set_expiry(now + jiff::SignedDuration::from_secs(3_600));
        let mut renewed = session.clone();
        let cookie = store.store_session(session).await?.unwrap();
        // Model expiry while an already-loaded request is still running.
        {
            let slot = &store.inner.shards[shard_index(&renewed.id())];
            let mut state = slot.lock.write().await;
            let mut expired = state.remove(&renewed.id()).unwrap();
            expired.set_expiry(now - jiff::SignedDuration::from_secs(1));
            state.insert(&renewed.id(), expired);
            slot.sync_earliest(&state);
        }
        let candidates = store.expired_candidates(now, 10).await;
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].1.as_ref(), renewed.id());

        renewed.set_expiry(now + jiff::SignedDuration::from_secs(3_600));
        store.store_session(renewed).await?;
        assert_eq!(store.remove_expired_candidates(&candidates, now).await, 0);

        assert_eq!(store.count().await, 1);
        assert!(store.load_session(cookie).await?.is_some());
        assert_all_shards_consistent(&store).await;
        Ok(())
    }

    #[tokio::test]
    async fn cleanup_removes_expired_sessions_across_batches() -> Result {
        let store = MemoryStore::new();
        let now = jiff::Timestamp::now();
        for _ in 0..(CLEANUP_BATCH_SIZE + 1) {
            let mut session = Session::new();
            session.set_expiry(now - jiff::SignedDuration::from_secs(1));
            test_insert_raw_record(&store, &session.id(), session.snapshot()).await;
        }
        let mut live = Session::new();
        live.set_expiry(now + jiff::SignedDuration::from_secs(3_600));
        let live_cookie = store.store_session(live).await?.unwrap();
        let permanent_cookie = store.store_session(Session::new()).await?.unwrap();

        store.cleanup().await?;

        assert_eq!(store.count().await, 2);
        assert!(store.load_session(live_cookie).await?.is_some());
        assert!(store.load_session(permanent_cookie).await?.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn creating_a_new_session_with_no_expiry() -> Result {
        let store = MemoryStore::new();
        let mut session = Session::new();
        session.insert("key", "Hello")?;
        let cloned = session.clone();
        let cookie_value = store.store_session(session).await?.unwrap();
        let loaded_session = store.load_session(cookie_value).await?.unwrap();
        assert_eq!(cloned.id(), loaded_session.id());
        assert_eq!("Hello", &loaded_session.get::<String>("key").unwrap());
        assert!(!loaded_session.is_expired());
        assert!(loaded_session.validate().is_some());
        Ok(())
    }

    #[tokio::test]
    async fn updating_a_session() -> Result {
        let store = MemoryStore::new();
        let mut session = Session::new();

        session.insert("key", "value")?;
        let cookie_value = store.store_session(session).await?.unwrap();

        let mut session = store.load_session(cookie_value.clone()).await?.unwrap();
        session.insert("key", "other value")?;

        assert_eq!(store.store_session(session).await?, None);
        let session = store.load_session(cookie_value).await?.unwrap();
        assert_eq!(&session.get::<String>("key").unwrap(), "other value");

        Ok(())
    }

    #[tokio::test]
    async fn updating_a_session_extending_expiry() -> Result {
        let store = MemoryStore::new();
        let mut session = Session::new();
        session.expire_in(Duration::from_secs(1));
        let original_expires = session.expiry().unwrap();
        let cookie_value = store.store_session(session).await?.unwrap();

        let mut session = store.load_session(cookie_value.clone()).await?.unwrap();

        assert_eq!(session.expiry().unwrap(), original_expires);
        session.expire_in(Duration::from_secs(3));
        let new_expires = session.expiry().unwrap();
        assert_eq!(None, store.store_session(session).await?);

        let session = store.load_session(cookie_value.clone()).await?.unwrap();
        assert_eq!(session.expiry().unwrap(), new_expires);

        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(None, store.load_session(cookie_value).await?);

        Ok(())
    }

    #[tokio::test]
    async fn creating_a_new_session_with_expiry() -> Result {
        let store = MemoryStore::new();
        let mut session = Session::new();
        session.expire_in(Duration::from_secs(3));
        session.insert("key", "value")?;
        let cloned = session.clone();

        let cookie_value = store.store_session(session).await?.unwrap();

        let loaded_session = store.load_session(cookie_value.clone()).await?.unwrap();
        assert_eq!(cloned.id(), loaded_session.id());
        assert_eq!("value", &*loaded_session.get::<String>("key").unwrap());

        assert!(!loaded_session.is_expired());

        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(None, store.load_session(cookie_value).await?);

        Ok(())
    }

    #[tokio::test]
    async fn destroying_a_single_session() -> Result {
        let store = MemoryStore::new();
        for _ in 0..3i8 {
            store.store_session(Session::new()).await?;
        }

        let cookie = store.store_session(Session::new()).await?.unwrap();
        assert_eq!(4, store.count().await);
        let session = store.load_session(cookie.clone()).await?.unwrap();
        store.destroy_session(session.clone()).await?;
        assert_eq!(None, store.load_session(cookie).await?);
        assert_eq!(3, store.count().await);

        // attempting to destroy the session again is not an error
        assert!(store.destroy_session(session).await.is_ok());
        Ok(())
    }

    #[tokio::test]
    async fn clearing_the_whole_store() -> Result {
        let store = MemoryStore::new();
        for _ in 0..3i8 {
            store.store_session(Session::new()).await?;
        }

        assert_eq!(3, store.count().await);
        store.clear_store().await.unwrap();
        assert_eq!(0, store.count().await);

        Ok(())
    }

    #[tokio::test]
    async fn store_uses_captured_target_id_when_sibling_rotates_during_shard_lock_wait() -> Result {
        use std::future::{Future, poll_fn};
        use std::task::Poll;

        let store = MemoryStore::new();
        let mut session = Session::new();
        session.insert("step", 1_u32)?;
        let first_id = session.id();
        let mut sibling = session.clone();

        // Hold the target shard's write lock so store_session suspends after
        // capturing its snapshot but before inserting into the shard map.
        let shard_guard = store.inner.shards[shard_index(&first_id)]
            .lock
            .write()
            .await;
        let mut save = Box::pin(store.store_session(session));
        let first_poll = poll_fn(|cx| Poll::Ready(save.as_mut().poll(cx))).await;
        assert!(first_poll.is_pending());

        // Sibling rotates while store_session is waiting on the shard lock.
        sibling.regenerate();
        let second_id = sibling.id();
        assert_ne!(second_id, first_id);

        drop(shard_guard);
        let first_cookie = save.await?.expect("first save emits cookie for first_id");
        assert_eq!(Session::id_from_cookie_value(&first_cookie)?, first_id);
        let loaded = store
            .load_session(first_cookie)
            .await?
            .expect("captured snapshot must be stored under first_id");
        assert_eq!(loaded.id(), first_id);
        assert_eq!(loaded.get::<u32>("step"), Some(1));
        assert!(sibling.data_changed());
        assert_eq!(store.count().await, 1);
        Ok(())
    }

    #[tokio::test]
    async fn destroy_principal_except_keeps_target_across_shards_and_syncs_indexes() -> Result {
        let store = MemoryStore::new();

        let mut keep = Session::new();
        keep.set_principal("alice");
        keep.expire_in(Duration::from_secs(600));
        let keep_initial_shard = shard_index(&keep.id());
        let keep_cookie = store.store_session(keep).await?.unwrap();

        // Rotate `keep` into a distinct shard so cross-shard principal tracking is exercised.
        let mut rotated_keep = store.load_session(keep_cookie).await?.unwrap();
        while shard_index(&rotated_keep.id()) == keep_initial_shard {
            rotated_keep.regenerate();
        }
        let kept_id = rotated_keep.id();
        let kept_shard = shard_index(&kept_id);
        let kept_cookie = store.store_session(rotated_keep).await?.unwrap();

        // Add sibling sessions on both the same shard as `kept_id` and on a different shard,
        // including one shorter-TTL session (which becomes the shard's earliest expiry) and
        // one permanent session.
        let mut same_shard_sibling = Session::new();
        while shard_index(&same_shard_sibling.id()) != kept_shard {
            same_shard_sibling = Session::new();
        }
        same_shard_sibling.set_principal("alice");
        same_shard_sibling.expire_in(Duration::from_secs(30));
        let same_shard_cookie = store.store_session(same_shard_sibling).await?.unwrap();

        let mut other_shard_permanent = Session::new();
        while shard_index(&other_shard_permanent.id()) == kept_shard {
            other_shard_permanent = Session::new();
        }
        other_shard_permanent.set_principal("alice");
        let other_shard_cookie = store.store_session(other_shard_permanent).await?.unwrap();

        let mut bob = Session::new();
        bob.set_principal("bob");
        let bob_cookie = store.store_session(bob).await?.unwrap();

        assert_eq!(ActiveSessionStore::count_active(&store).await?, 4);
        assert_eq!(store.destroy_principal_except("alice", &kept_id).await?, 2);
        assert_all_shards_consistent(&store).await;

        assert!(store.load_session(kept_cookie.clone()).await?.is_some());
        assert!(store.load_session(same_shard_cookie).await?.is_none());
        assert!(store.load_session(other_shard_cookie).await?.is_none());
        assert!(store.load_session(bob_cookie.clone()).await?.is_some());
        assert_eq!(ActiveSessionStore::count_active(&store).await?, 2);

        // Repeating with the same kept_id is an idempotent no-op.
        assert_eq!(store.destroy_principal_except("alice", &kept_id).await?, 0);
        assert_all_shards_consistent(&store).await;

        // Passing a non-existent keep_id removes the remaining session and drops the principal set.
        assert_eq!(
            store
                .destroy_principal_except("alice", "nonexistent-session-id")
                .await?,
            1
        );
        assert!(store.load_session(kept_cookie).await?.is_none());
        assert!(store.load_session(bob_cookie).await?.is_some());
        assert_eq!(ActiveSessionStore::count_active(&store).await?, 1);
        assert_all_shards_consistent(&store).await;
        Ok(())
    }

    #[tokio::test]
    async fn list_principal_and_destroy_principal_session_keep_shard_indexes_consistent() -> Result
    {
        let store = MemoryStore::new();
        let now = jiff::Timestamp::now();

        let mut alice_a = Session::new();
        alice_a.set_principal("alice");
        alice_a.insert("device", "laptop")?;
        alice_a.set_expiry(now + jiff::SignedDuration::from_secs(300));
        let shard_a = shard_index(&alice_a.id());
        let id_a = alice_a.id();
        let cookie_a = store.store_session(alice_a).await?.unwrap();

        let mut alice_b = Session::new();
        while shard_index(&alice_b.id()) == shard_a {
            alice_b = Session::new();
        }
        alice_b.set_principal("alice");
        alice_b.insert("device", "phone")?;
        let id_b = alice_b.id();
        let cookie_b = store.store_session(alice_b).await?.unwrap();

        let mut alice_expired = Session::new();
        alice_expired.set_principal("alice");
        alice_expired.insert("device", "old-tablet")?;
        alice_expired.set_expiry(now - jiff::SignedDuration::from_millis(10));
        let id_expired = alice_expired.id();
        store.store_session(alice_expired).await?;

        let mut bob = Session::new();
        bob.set_principal("bob");
        bob.insert("device", "workstation")?;
        let bob_id = bob.id();
        let bob_cookie = store.store_session(bob).await?.unwrap();

        let listed = store.list_principal("alice").await?;
        assert_eq!(listed.len(), 2);
        let mut expected_ids = [id_a.clone(), id_b.clone()];
        expected_ids.sort();
        assert_eq!(
            listed.iter().map(SessionSnapshot::id).collect::<Vec<_>>(),
            expected_ids.iter().map(String::as_str).collect::<Vec<_>>()
        );

        // IDOR attempt on Bob's session returns Ok(false) without altering Bob's shard.
        assert!(!store.destroy_principal_session("alice", &bob_id).await?);
        assert!(store.load_session(bob_cookie.clone()).await?.is_some());
        assert_all_shards_consistent(&store).await;

        // Revoking an already-expired session bound to Alice returns false without mutating shards.
        assert!(
            !store
                .destroy_principal_session("alice", &id_expired)
                .await?
        );
        assert_all_shards_consistent(&store).await;

        // Revoking Alice's own active session returns true and updates shard indexes.
        assert!(store.destroy_principal_session("alice", &id_a).await?);
        assert!(!store.destroy_principal_session("alice", &id_a).await?);
        assert!(store.load_session(cookie_a).await?.is_none());
        assert!(store.load_session(cookie_b).await?.is_some());
        assert!(store.load_session(bob_cookie).await?.is_some());
        let remaining = store.list_principal("alice").await?;
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].id(), id_b);
        assert_eq!(
            remaining[0].get::<String>("device").as_deref(),
            Some("phone")
        );
        assert_all_shards_consistent(&store).await;
        Ok(())
    }
}
