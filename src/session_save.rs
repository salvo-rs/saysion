use std::collections::HashMap;
use std::sync::Arc;

use crate::session::RawJson;
use crate::{Result, Session, SessionConflict};

/// An immutable, read-only representation of a persisted or pending session.
///
/// Used both as the serialized payload captured by [`SessionSave`] for a
/// server-side write and as an active session summary returned by
/// [`crate::PrincipalSessionStore::list_principal`]. Its JSON and postcard
/// fields match [`Session`], but it exposes no cookie tokens, mutation APIs, or
/// lifecycle handles. Cloning it shares the immutable map via `Arc` without
/// copying keys or values, and cannot modify a pending save's contents.
#[derive(Clone)]
pub struct SessionSnapshot {
    id: String,
    expiry: Option<jiff::Timestamp>,
    principal: Option<String>,
    data: Arc<HashMap<String, RawJson>>,
}

impl serde::Serialize for SessionSnapshot {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        crate::session::serialize_wire_session(
            &self.id,
            self.expiry,
            &self.data,
            self.principal.as_deref(),
            serializer,
        )
    }
}

impl std::fmt::Debug for SessionSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionSnapshot")
            .field("expiry", &self.expiry)
            .finish_non_exhaustive()
    }
}

impl SessionSnapshot {
    pub(crate) fn new(
        id: String,
        expiry: Option<jiff::Timestamp>,
        principal: Option<String>,
        data: Arc<HashMap<String, RawJson>>,
    ) -> Self {
        Self {
            id,
            expiry,
            principal,
            data,
        }
    }

    #[cfg(any(
        test,
        feature = "redis",
        feature = "mongodb",
        feature = "sqlx-postgres",
        feature = "sqlx-sqlite",
        feature = "sqlx-mysql"
    ))]
    pub(crate) fn from_json(json: &str) -> std::result::Result<Self, serde_json::Error> {
        crate::session::snapshot_from_json_str(json)
    }

    #[cfg(any(test, feature = "mongodb"))]
    pub(crate) fn with_expiry(mut self, expiry: Option<jiff::Timestamp>) -> Self {
        self.expiry = expiry;
        self
    }

    /// The target ID to use for this snapshot's backend record.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The captured expiry to store alongside the serialized data.
    pub fn expiry(&self) -> Option<&jiff::Timestamp> {
        self.expiry.as_ref()
    }

    /// The captured principal identifier bound to this session, if any.
    pub fn principal(&self) -> Option<&str> {
        self.principal.as_deref()
    }

    /// Read a captured raw JSON value without acquiring a session lock.
    pub fn get_raw(&self, key: &str) -> Option<&str> {
        self.data.get(key).map(RawJson::as_str)
    }

    /// Deserialize a value of type `T` from this snapshot, distinguishing a
    /// missing key (`Ok(None)`) from a JSON deserialization failure (`Err`).
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # fn main() -> saysion::Result {
    /// let mut session = Session::new();
    /// session.insert("device", "desktop")?;
    /// let save = session.prepare_save()?;
    /// let snapshot = save.session();
    /// assert_eq!(
    ///     snapshot.try_get::<String>("device")?,
    ///     Some("desktop".to_owned())
    /// );
    /// assert_eq!(snapshot.try_get::<String>("missing")?, None);
    /// assert!(snapshot.try_get::<u64>("device").is_err());
    /// # Ok(())
    /// # }
    /// ```
    pub fn try_get<T: serde::de::DeserializeOwned>(
        &self,
        key: &str,
    ) -> std::result::Result<Option<T>, serde_json::Error> {
        match self.get_raw(key) {
            Some(raw) => serde_json::from_str(raw).map(Some),
            None => Ok(None),
        }
    }

    /// Deserialize a value of type `T` from this snapshot, returning `None`
    /// when the key is absent or cannot be deserialized as `T`.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # fn main() -> saysion::Result {
    /// let mut session = Session::new();
    /// session.insert("device", "mobile")?;
    /// let save = session.prepare_save()?;
    /// assert_eq!(
    ///     save.session().get::<String>("device").as_deref(),
    ///     Some("mobile")
    /// );
    /// # Ok(())
    /// # }
    /// ```
    pub fn get<T: serde::de::DeserializeOwned>(&self, key: &str) -> Option<T> {
        self.try_get(key).ok().flatten()
    }

    /// Returns `true` if this snapshot contains an entry for `key`.
    pub fn contains_key(&self, key: &str) -> bool {
        self.data.contains_key(key)
    }

    /// Returns the number of key-value entries in this snapshot.
    pub fn len(&self) -> usize {
        self.data.len()
    }

    /// Returns `true` if this snapshot contains zero key-value entries.
    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    /// Serialize this snapshot to JSON in the wire format expected by [`Session`].
    pub fn to_json(&self) -> std::result::Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }

    /// Serialize this snapshot to postcard bytes in the wire format expected by [`Session`].
    pub fn to_postcard(&self) -> std::result::Result<Vec<u8>, postcard::Error> {
        postcard::to_stdvec(self)
    }
}

/// An immutable server-side save snapshot and its opaque completion token.
///
/// Obtain this with [`Session::prepare_save`], serialize [`Self::session`] before
/// I/O, acquire [`Self::begin_write`] before asynchronous backend work, and call
/// [`Self::complete_with_guard`] only after the backend confirms success.
/// Completion acknowledges only the captured data, preserving later clone edits.
/// This type cannot be cloned, and its revision cannot be changed by a store.
///
/// If save handles from the same request-local clone family overlap, completion
/// order cannot establish the backend's last write. Their shared data remains
/// dirty until a subsequent standalone save succeeds. Failed or cancelled
/// handles also leave uncertainty rather than falsely acknowledging a write.
///
/// Dropping it never refunds first-insert authority: a cancelled or failed write
/// may already have reached storage. Load the actual record through its cookie
/// or authenticate again and create a new session when the outcome is uncertain.
#[must_use = "complete a confirmed save, or drop it without acknowledging changes"]
pub struct SessionSave {
    source: Session,
    snapshot: SessionSnapshot,
    revision: crate::session::SaveRevision,
    origin: Option<String>,
    write_receipt: Arc<()>,
    write_started: std::sync::atomic::AtomicBool,
}

impl std::fmt::Debug for SessionSave {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionSave")
            .field("session", &self.snapshot)
            .finish_non_exhaustive()
    }
}

impl SessionSave {
    pub(crate) fn new(source: Session) -> Result<Self> {
        let attempt = source.persistence_attempt()?;
        let (snapshot, revision) = source.immutable_snapshot();
        Ok(Self {
            source,
            snapshot,
            revision,
            origin: attempt.origin,
            write_receipt: Arc::new(()),
            write_started: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// The captured session to serialize, including its target ID and expiry.
    ///
    /// Unlike a request-local Session clone, this snapshot has no mutation API:
    ///
    /// ```compile_fail
    /// let save = saysion::Session::new().prepare_save().unwrap();
    /// let mut snapshot = save.session().clone();
    /// snapshot.insert_raw("key", "changed".to_owned());
    /// ```
    pub fn session(&self) -> &SessionSnapshot {
        &self.snapshot
    }

    /// The persisted source ID, or `None` for a fresh insertion.
    ///
    /// If this equals [`Self::session`]'s ID, update an existing record only;
    /// return [`SessionConflict`] when it no longer exists. A different source
    /// means rotation: remove that source and insert the target without
    /// overwriting a collision. Use one transaction or equivalent atomic
    /// operation when possible. With `None`, insert without overwriting any
    /// existing record. Never use an unconditional upsert for loaded sessions.
    pub fn origin(&self) -> Option<&str> {
        self.origin.as_deref()
    }

    /// Acquire same-lineage write coordination before starting backend I/O.
    ///
    /// Hold this owned asynchronous guard through the write, then pass it to
    /// [`Self::complete_with_guard`]. Deletion must symmetrically use
    /// [`Session::begin_delete`]. A save token permits only one guarded attempt.
    /// Dropping a creation/rotation guard without confirmation conservatively
    /// makes subsequent coordinated deletion fail, since a network write may
    /// still complete. No synchronous mutex is held across an await.
    pub async fn begin_write(&self) -> Result<crate::SessionWriteGuard> {
        self.write_started
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
            )
            .map_err(|_| SessionConflict)?;
        self.source
            .begin_guarded_write(&self.origin, Some(self.write_receipt.clone()), true)
            .await
    }

    /// Complete a successful guarded write, consuming its matching guard.
    ///
    /// Destruction requested during I/O prevents acknowledgment and cookie
    /// issuance. If [`crate::SessionWriteGuard::is_destroyed`] is true after the
    /// write, remove the written target and use [`Self::confirm_removed`]. If
    /// destruction races with this completion after an earlier false check,
    /// the unremoved creation/rotation remains uncertain and a waiting deletion
    /// cannot claim success. A pre-check alone is not a compensation receipt.
    pub fn complete_with_guard(
        self,
        mut guard: crate::SessionWriteGuard,
    ) -> Result<Option<String>> {
        if !guard.matches(&self.write_receipt) {
            return Err(SessionConflict.into());
        }
        if let Err(error) = guard.finish() {
            guard.require_cleanup();
            return Err(error);
        }
        self.source.mark_persisted();
        self.source.acknowledge_revision(self.revision);
        Ok(self.source.into_cookie_value())
    }

    /// Confirm that the backend removed this write's target before releasing it.
    ///
    /// Call only after compensating deletion has completed successfully, using
    /// the matching guard. This releases a waiting coordinated deletion without
    /// acknowledging saved data or issuing a cookie. On a removal error or
    /// cancellation, drop the guard instead, preserving the uncertainty fence.
    /// This does not refund creation authority or confirm a normal saved session.
    pub fn confirm_removed(self, mut guard: crate::SessionWriteGuard) -> Result {
        if !guard.matches(&self.write_receipt) {
            return Err(SessionConflict.into());
        }
        guard.confirm_removed();
        Ok(())
    }

    /// Recheck request-local destruction and rotation before writing.
    ///
    /// In a lock-based store, call this inside the lock used for the write.
    /// Backend existence and collision checks described by [`Self::origin`]
    /// must still be atomic: this check alone cannot detect independent requests
    /// deleting records in another process or a different loaded session.
    pub fn validate_current(&self) -> Result {
        if self.source.is_destroyed() {
            return Err(SessionConflict.into());
        }
        if self.origin.is_some() && self.source.persistence_origin()? != self.origin {
            return Err(SessionConflict.into());
        }
        Ok(())
    }

    /// Acknowledge a confirmed backend write and return the outgoing cookie.
    ///
    /// Call only after a successful insertion, conditional update, or committed
    /// rotation. This compatibility method is for stores that supply their own
    /// write/deletion coordination. Asynchronous stores should instead use
    /// [`Self::begin_write`] and [`Self::complete_with_guard`]. A destroyed
    /// session, or a token that began the guarded protocol, is not acknowledged
    /// and returns no cookie here. On an error or cancellation, drop the save instead. Later data
    /// edits through a clone remain dirty. Completing an older update cannot
    /// roll back a newer request-local identity marker.
    /// Overlapping saves conservatively remain dirty regardless of completion
    /// order; after all handles finish, a standalone successful save can clear
    /// that uncertainty.
    pub fn complete(self) -> Option<String> {
        if self.source.is_destroyed()
            || self
                .write_started
                .load(std::sync::atomic::Ordering::Acquire)
        {
            return None;
        }
        self.source.mark_persisted();
        self.source.acknowledge_revision(self.revision);
        self.source.into_cookie_value()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_decodes_v2_and_legacy_v1_json_and_supports_typed_inspection() -> Result {
        let mut session = Session::new();
        session.set_principal("user:42");
        session.insert("device", "macbook")?;
        session.insert("count", 7_u32)?;
        let expected_id = session.id();
        let v2_json = serde_json::to_string(&session)?;

        let decoded_v2 = SessionSnapshot::from_json(&v2_json)?;
        assert_eq!(decoded_v2.id(), expected_id);
        assert_eq!(decoded_v2.principal(), Some("user:42"));
        assert_eq!(decoded_v2.len(), 2);
        assert!(!decoded_v2.is_empty());
        assert!(decoded_v2.contains_key("device"));
        assert!(!decoded_v2.contains_key("other"));
        assert_eq!(
            decoded_v2.get::<String>("device").as_deref(),
            Some("macbook")
        );
        assert_eq!(decoded_v2.try_get::<u32>("count")?, Some(7));
        assert_eq!(decoded_v2.try_get::<u32>("other")?, None);
        assert!(decoded_v2.try_get::<u32>("device").is_err());

        let deadline = jiff::Timestamp::UNIX_EPOCH + jiff::SignedDuration::from_secs(90);
        let with_exp = decoded_v2.with_expiry(Some(deadline));
        assert_eq!(with_exp.expiry(), Some(&deadline));
        assert_eq!(with_exp.with_expiry(None).expiry(), None);

        let legacy_v1 = r#"{"id":"legacy-1","expiry":null,"data":{"device":"\"iphone\"","n":"9"}}"#;
        let decoded_v1 = SessionSnapshot::from_json(legacy_v1)?;
        assert_eq!(decoded_v1.id(), "legacy-1");
        assert_eq!(decoded_v1.principal(), None);
        assert_eq!(
            decoded_v1.get::<String>("device").as_deref(),
            Some("iphone")
        );
        assert_eq!(decoded_v1.try_get::<u32>("n")?, Some(9));
        Ok(())
    }
}
