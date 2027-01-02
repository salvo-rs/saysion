//! MongoDB-backed session store.
//!
//! Enabled by the `mongodb` cargo feature.

use mongodb::bson::{DateTime as BsonDateTime, doc};
use mongodb::options::{IndexOptions, ReadPreference};
use mongodb::{Client, Collection, IndexModel};
use serde::{Deserialize, Serialize};

use crate::session_store::record_result;
use crate::{
    ActiveSessionStore, PrincipalSessionStore, Result, Session, SessionSnapshot, SessionStore,
};

const DEFAULT_COLLECTION: &str = "saysion_sessions";

fn write_error(error: mongodb::error::Error) -> crate::SessionError {
    use mongodb::error::{ErrorKind, WriteFailure};
    match error.kind.as_ref() {
        ErrorKind::Write(WriteFailure::WriteError(write)) if write.code == 11000 => {
            crate::SessionConflict.into()
        }
        _ => error.into(),
    }
}

fn expiry_datetime(expiry: &jiff::Timestamp) -> BsonDateTime {
    // Round up so MongoDB's TTL monitor cannot delete a still-valid session.
    let nanos = expiry.as_nanosecond();
    let millis = nanos.div_euclid(1_000_000) + i128::from(nanos.rem_euclid(1_000_000) != 0);
    BsonDateTime::from_millis(i64::try_from(millis).expect("timestamp millis fit in i64"))
}

fn cutoff_datetime(now: &jiff::Timestamp) -> BsonDateTime {
    // Round down so sub-millisecond sessions within the current millisecond are
    // still fetched and checked precisely by Session::validate_loaded.
    let millis = now.as_nanosecond().div_euclid(1_000_000);
    BsonDateTime::from_millis(i64::try_from(millis).expect("timestamp millis fit in i64"))
}

fn active_filter(now: &jiff::Timestamp) -> mongodb::bson::Document {
    doc! {
        "$or": [
            { "expires_at": null },
            { "expires_at": { "$gte": cutoff_datetime(now) } },
        ],
    }
}

fn lookup_filter(id: &str, now: &jiff::Timestamp) -> mongodb::bson::Document {
    doc! {
        "session_id": id,
        "$or": [
            { "expires_at": null },
            { "expires_at": { "$gte": cutoff_datetime(now) } },
        ],
    }
}

fn principal_active_filter(principal: &str, now: &jiff::Timestamp) -> mongodb::bson::Document {
    doc! {
        "principal": principal,
        "$or": [
            { "expires_at": null },
            { "expires_at": { "$gte": cutoff_datetime(now) } },
        ],
    }
}

fn principal_session_filter(
    principal: &str,
    session_id: &str,
    now: &jiff::Timestamp,
) -> mongodb::bson::Document {
    doc! {
        "session_id": session_id,
        "principal": principal,
        "$or": [
            { "expires_at": null },
            { "expires_at": { "$gte": cutoff_datetime(now) } },
        ],
    }
}

/// A session store backed by MongoDB.
///
/// The official `mongodb` driver maintains its own connection pool
/// internally, so a single [`Client`] (and therefore a single
/// `MongoDbStore`) can be cloned cheaply and shared between tasks.
///
/// Call [`Self::initialize`] before serving requests. Each document uses an
/// immutable MongoDB `_id` (`ObjectId` for new documents) and a
/// uniquely indexed `session_id` field holding the hashed session token.
/// Identity rotation (`Session::regenerate`) therefore mutates `session_id` in
/// place with a single atomic document replacement (`replace_one`), avoiding
/// multi-document transactions, two-document windows, or orphaned replacement
/// records even on standalone deployments or interrupted network writes.
///
/// Session lookups always read from the primary, even when the client prefers
/// secondaries, avoiding authentication from a lagging secondary after revocation.
/// The client's read and write concerns still govern visibility and failover
/// durability.
#[derive(Clone)]
pub struct MongoDbStore {
    database: mongodb::Database,
    collection: Collection<SessionDoc>,
}

impl std::fmt::Debug for MongoDbStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Driver feature unification can enable options whose Debug includes
        // credentials (for example SOCKS5 proxy authentication). Never expand
        // the client, even if a particular driver's ordinary credentials redact.
        f.debug_struct("MongoDbStore")
            .field("db", &self.database.name())
            .field("coll_name", &self.collection.name())
            .finish_non_exhaustive()
    }
}

#[derive(Serialize, Deserialize)]
struct TouchedExpiry {
    expiry: Option<jiff::Timestamp>,
}

#[derive(Serialize, Deserialize)]
struct SessionDoc {
    session_id: String,
    expires_at: Option<BsonDateTime>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    principal: Option<String>,
    session: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    touched: Option<TouchedExpiry>,
}

fn decode_session_doc(doc: &SessionDoc, cookie_value: &str) -> Result<Option<Session>> {
    let mut parsed = serde_json::from_str::<Session>(&doc.session)?;
    if parsed.id() != doc.session_id {
        return Err(crate::SessionError::invalid_token(
            "stored session ID does not match record key",
        ));
    }
    if let Some(touched) = &doc.touched {
        parsed.set_expiry_for_load(touched.expiry);
    }
    parsed.validate_loaded(cookie_value)
}

fn decode_snapshot_doc(doc: &SessionDoc) -> Result<SessionSnapshot> {
    let mut snapshot = SessionSnapshot::from_json(&doc.session)?;
    if snapshot.id() != doc.session_id {
        return Err(crate::SessionError::invalid_token(
            "stored session ID does not match record key",
        ));
    }
    if let Some(touched) = &doc.touched {
        snapshot = snapshot.with_expiry(touched.expiry);
    }
    Ok(snapshot)
}

impl MongoDbStore {
    /// Create a store from an existing [`Client`].
    pub fn new(client: Client, db: impl Into<String>) -> Self {
        let database = client.database(&db.into());
        let collection = database.collection(DEFAULT_COLLECTION);
        Self {
            database,
            collection,
        }
    }

    /// Connect using a MongoDB URI such as `mongodb://localhost:27017`.
    pub async fn from_uri(uri: &str, db: impl Into<String>) -> Result<Self> {
        Ok(Self::new(Client::with_uri_str(uri).await?, db))
    }

    /// Use a custom collection name. Defaults to `saysion_sessions`.
    pub fn with_collection(mut self, coll: impl Into<String>) -> Self {
        self.collection = self.database.collection(&coll.into());
        self
    }

    fn coll(&self) -> &Collection<SessionDoc> {
        &self.collection
    }

    /// Stop legacy writers before upgrading. Backfill documents from saysion
    /// through 0.8.1 (`_id: "<session_id>"`
    /// without `session_id`), then create a unique index on `session_id`, a TTL
    /// index on `expires_at`, and a sparse index on `principal`. Idempotent —
    /// safe to call on every startup.
    pub async fn initialize(&self) -> Result {
        self.database
            .collection::<mongodb::bson::Document>(self.collection.name())
            .update_many(
                doc! { "session_id": { "$exists": false }, "_id": { "$type": "string" } },
                vec![doc! { "$set": { "session_id": "$_id" } }],
            )
            .await?;
        let session_id_model = IndexModel::builder()
            .keys(doc! { "session_id": 1 })
            .options(IndexOptions::builder().unique(true).build())
            .build();
        let ttl_model = IndexModel::builder()
            .keys(doc! { "expires_at": 1 })
            .options(
                IndexOptions::builder()
                    .expire_after(std::time::Duration::from_secs(0))
                    .build(),
            )
            .build();
        let principal_model = IndexModel::builder()
            .keys(doc! { "principal": 1 })
            .options(IndexOptions::builder().sparse(true).build())
            .build();
        self.coll()
            .create_indexes([session_id_model, ttl_model, principal_model])
            .await?;
        Ok(())
    }

    /// Destroy all stored sessions bound to `principal`, returning the number
    /// of deleted documents.
    pub async fn destroy_principal(&self, principal: &str) -> Result<u64> {
        Ok(self
            .coll()
            .delete_many(doc! { "principal": principal })
            .await?
            .deleted_count)
    }

    /// Destroy all stored sessions bound to `principal` except the document
    /// whose `session_id` equals `keep_id`, returning the number of deleted
    /// documents.
    pub async fn destroy_principal_except(&self, principal: &str, keep_id: &str) -> Result<u64> {
        Ok(self
            .coll()
            .delete_many(doc! { "principal": principal, "session_id": { "$ne": keep_id } })
            .await?
            .deleted_count)
    }

    /// Return read-only [`SessionSnapshot`]s of all active (unexpired) stored
    /// sessions bound to `principal`, reading from the primary and sorting by
    /// [`SessionSnapshot::id`] ascending.
    pub async fn list_principal(&self, principal: &str) -> Result<Vec<SessionSnapshot>> {
        let now = jiff::Timestamp::now();
        let mut cursor = self
            .coll()
            .find(principal_active_filter(principal, &now))
            .selection_criteria(ReadPreference::Primary.into())
            .await?;
        let mut snapshots = Vec::new();
        while cursor.advance().await? {
            let doc = cursor.deserialize_current()?;
            let snapshot = decode_snapshot_doc(&doc)?;
            if snapshot.principal() == Some(principal)
                && snapshot.expiry().is_none_or(|&expiry| expiry >= now)
            {
                snapshots.push(snapshot);
            }
        }
        snapshots.sort_by(|a, b| a.id().cmp(b.id()));
        Ok(snapshots)
    }

    /// Atomically delete the document with the requested `session_id` only
    /// if it currently exists, is not expired, and is bound to `principal`.
    pub async fn destroy_principal_session(
        &self,
        principal: &str,
        session_id: &str,
    ) -> Result<bool> {
        let now = jiff::Timestamp::now();
        let deleted = self
            .coll()
            .find_one_and_delete(principal_session_filter(principal, session_id, &now))
            .await?;
        let Some(doc) = deleted else {
            return Ok(false);
        };
        let snapshot = decode_snapshot_doc(&doc)?;
        Ok(snapshot.principal() == Some(principal)
            && snapshot.expiry().is_none_or(|&expiry| expiry >= now))
    }

    /// Returns the exact number of stored session documents using the `_id`
    /// index, including expired documents that MongoDB's background TTL monitor
    /// has not yet removed.
    pub async fn count(&self) -> Result<u64> {
        Ok(self
            .coll()
            .count_documents(doc! {})
            .hint(mongodb::options::Hint::Name("_id_".to_owned()))
            .await?)
    }

    /// Returns the exact number of active (unexpired) session documents at
    /// millisecond `expires_at` index granularity, excluding expired documents
    /// even before MongoDB's background TTL monitor reaps them.
    pub async fn count_active(&self) -> Result<u64> {
        Ok(self
            .coll()
            .count_documents(active_filter(&jiff::Timestamp::now()))
            .await?)
    }
}

impl SessionStore for MongoDbStore {
    fn capabilities(&self) -> crate::StoreCapabilities {
        crate::StoreCapabilities::SERVER_SIDE
    }

    async fn load_session(&self, cookie_value: String) -> Result<Option<Session>> {
        record_result("mongodb", "load", self.load_inner(cookie_value).await)
    }

    async fn store_session(&self, session: Session) -> Result<Option<String>> {
        record_result("mongodb", "store", self.store_inner(session).await)
    }

    async fn touch_session(&self, session: Session) -> Result<Option<String>> {
        record_result("mongodb", "touch", self.touch_inner(session).await)
    }

    async fn destroy_session(&self, session: Session) -> Result {
        record_result("mongodb", "destroy", self.destroy_inner(session).await)
    }

    async fn clear_store(&self) -> Result {
        record_result("mongodb", "clear", self.clear_inner().await)
    }
}

impl MongoDbStore {
    async fn load_inner(&self, cookie_value: String) -> Result<Option<Session>> {
        let id = Session::id_from_cookie_value(&cookie_value)?;
        let filter = lookup_filter(&id, &jiff::Timestamp::now());
        let found = self
            .coll()
            .find_one(filter)
            .selection_criteria(ReadPreference::Primary.into())
            .await?;
        match found {
            None => Ok(None),
            Some(d) => decode_session_doc(&d, &cookie_value),
        }
    }

    async fn store_inner(&self, session: Session) -> Result<Option<String>> {
        let (captured, origin, mut write) = session
            .begin_store_write(true, |source| Ok(source.serialize_json()?))
            .await?;
        let id = captured.id;
        let expires_at = captured.expiry.as_ref().map(expiry_datetime);
        let doc_value = SessionDoc {
            session_id: id.clone(),
            expires_at,
            principal: captured.principal,
            session: captured.json,
            touched: None,
        };
        let revision = captured.revision;
        if let Some(source_id) = origin.as_deref() {
            // Atomically update or rotate in place by mutating `session_id` on
            // the single physical document (`_id` remains immutable), so even
            // standalone MongoDB deployments never expose a two-document window
            // or leave an orphaned replacement if cancelled or interrupted.
            let result = self
                .coll()
                .replace_one(doc! { "session_id": source_id }, &doc_value)
                .await
                .map_err(write_error)?;
            if result.matched_count != 1 {
                return Err(crate::SessionConflict.into());
            }
        } else {
            self.coll()
                .insert_one(&doc_value)
                .await
                .map_err(write_error)?;
        }
        if let Err(error) = write.finish() {
            write.require_cleanup();
            self.coll().delete_one(doc! { "session_id": &id }).await?;
            write.confirm_removed();
            return Err(error);
        }
        session.mark_persisted();
        session.acknowledge_revision(revision);
        Ok(session.into_cookie_value())
    }

    async fn touch_inner(&self, session: Session) -> Result<Option<String>> {
        let Some(touch) = session.prepare_touch()? else {
            return self.store_inner(session).await;
        };
        let id = touch.id;
        let origin = touch.origin;
        let expires_at = touch.expiry.as_ref().map(expiry_datetime);
        let touched = mongodb::bson::to_bson(&TouchedExpiry {
            expiry: touch.expiry,
        })?;
        let mut write = session.begin_backend_write(&origin, true).await?;
        let result = self
            .coll()
            .update_one(
                lookup_filter(&id, &jiff::Timestamp::now()),
                doc! { "$set": { "expires_at": expires_at, "touched": touched } },
            )
            .await?;
        if result.matched_count != 1 {
            return Err(crate::SessionConflict.into());
        }
        if let Err(error) = write.finish() {
            write.require_cleanup();
            self.coll().delete_one(doc! { "session_id": &id }).await?;
            write.confirm_removed();
            return Err(error);
        }
        session.mark_persisted();
        Ok(session.into_cookie_value())
    }

    async fn destroy_inner(&self, mut session: Session) -> Result {
        let deletion = session.begin_delete().await?;
        if !deletion.requires_backend_delete() {
            return Ok(());
        }
        self.coll()
            .delete_one(doc! { "session_id": deletion.id() })
            .await?;
        Ok(())
    }

    async fn clear_inner(&self) -> Result {
        self.coll().delete_many(doc! {}).await?;
        Ok(())
    }
}

impl ActiveSessionStore for MongoDbStore {
    async fn count_active(&self) -> Result<u64> {
        MongoDbStore::count_active(self).await
    }
}

impl PrincipalSessionStore for MongoDbStore {
    async fn destroy_principal(&self, principal: &str) -> Result<u64> {
        MongoDbStore::destroy_principal(self, principal).await
    }

    async fn destroy_principal_except(&self, principal: &str, keep_id: &str) -> Result<u64> {
        MongoDbStore::destroy_principal_except(self, principal, keep_id).await
    }

    async fn list_principal(&self, principal: &str) -> Result<Vec<SessionSnapshot>> {
        MongoDbStore::list_principal(self, principal).await
    }

    async fn destroy_principal_session(&self, principal: &str, session_id: &str) -> Result<bool> {
        MongoDbStore::destroy_principal_session(self, principal, session_id).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ttl_timestamp_rounds_up_including_before_epoch() {
        for (nanos, millis) in [
            (0, 0),
            (1, 1),
            (1_000_000, 1),
            (1_000_001, 2),
            (999_999_999, 1000),
            (-1, 0),
            (-1_000_001, -1),
        ] {
            let expiry = jiff::Timestamp::from_nanosecond(nanos).unwrap();
            assert_eq!(expiry_datetime(&expiry).timestamp_millis(), millis);
        }
    }

    #[test]
    fn lookup_cutoff_never_excludes_unexpired_submillisecond_sessions() {
        for (now_nanos, floor_millis) in [
            (0, 0),
            (1, 0),
            (999_999, 0),
            (1_000_000, 1),
            (1_999_999, 1),
            (-1, -1),
            (-999_999, -1),
            (-1_000_000, -1),
            (-1_000_001, -2),
        ] {
            let now = jiff::Timestamp::from_nanosecond(now_nanos).unwrap();
            assert_eq!(cutoff_datetime(&now).timestamp_millis(), floor_millis);
            // Any expiry >= now must satisfy expiry_datetime >= cutoff_datetime.
            for delta_nanos in [0, 1, 500_000, 1_000_000] {
                let expiry = jiff::Timestamp::from_nanosecond(now_nanos + delta_nanos).unwrap();
                assert!(
                    expiry_datetime(&expiry).timestamp_millis()
                        >= cutoff_datetime(&now).timestamp_millis()
                );
            }
        }
        let filter = lookup_filter("session-id", &jiff::Timestamp::UNIX_EPOCH);
        assert_eq!(filter.get_str("session_id").unwrap(), "session-id");
        assert!(filter.get_array("$or").is_ok());

        let active = active_filter(&jiff::Timestamp::UNIX_EPOCH);
        assert_eq!(
            active,
            doc! {
                "$or": [
                    { "expires_at": null },
                    { "expires_at": { "$gte": BsonDateTime::from_millis(0) } },
                ],
            }
        );

        assert_eq!(
            principal_active_filter("user:alice", &jiff::Timestamp::UNIX_EPOCH),
            doc! {
                "principal": "user:alice",
                "$or": [
                    { "expires_at": null },
                    { "expires_at": { "$gte": BsonDateTime::from_millis(0) } },
                ],
            }
        );
        assert_eq!(
            principal_session_filter("user:alice", "sid-1", &jiff::Timestamp::UNIX_EPOCH),
            doc! {
                "session_id": "sid-1",
                "principal": "user:alice",
                "$or": [
                    { "expires_at": null },
                    { "expires_at": { "$gte": BsonDateTime::from_millis(0) } },
                ],
            }
        );
    }

    #[test]
    fn decode_session_doc_applies_touched_expiry_without_clobbering_data() -> Result {
        let mut original = Session::new();
        original.insert("cart", vec!["item-a", "item-b"])?;
        original.insert("big", u128::MAX)?;
        original.expire_in(std::time::Duration::from_secs(60));
        let json = serde_json::to_string(&original)?;
        let id = original.id();
        let cookie = original.into_cookie_value().unwrap();

        let extended = jiff::Timestamp::now() + jiff::SignedDuration::from_millis(300_123);
        let touched_some = SessionDoc {
            session_id: id.clone(),
            expires_at: Some(expiry_datetime(&extended)),
            principal: None,
            session: json.clone(),
            touched: Some(TouchedExpiry {
                expiry: Some(extended),
            }),
        };
        let loaded = decode_session_doc(&touched_some, &cookie)?.unwrap();
        assert_eq!(loaded.expiry(), Some(extended));
        assert_eq!(
            loaded.get::<Vec<String>>("cart"),
            Some(vec!["item-a".to_owned(), "item-b".to_owned()])
        );
        assert!(!loaded.data_changed());

        let touched_none = SessionDoc {
            session_id: id,
            expires_at: None,
            principal: None,
            session: json,
            touched: Some(TouchedExpiry { expiry: None }),
        };
        let loaded_permanent = decode_session_doc(&touched_none, &cookie)?.unwrap();
        assert_eq!(loaded_permanent.expiry(), None);
        assert_eq!(loaded_permanent.get::<u128>("big"), Some(u128::MAX));
        assert_eq!(
            loaded_permanent.get::<Vec<String>>("cart"),
            Some(vec!["item-a".to_owned(), "item-b".to_owned()])
        );
        assert!(!loaded_permanent.data_changed());

        let snap_some = decode_snapshot_doc(&touched_some)?;
        assert_eq!(snap_some.expiry(), Some(&extended));
        assert_eq!(
            snap_some.get::<Vec<String>>("cart"),
            Some(vec!["item-a".to_owned(), "item-b".to_owned()])
        );
        assert_eq!(snap_some.len(), 2);

        let snap_none = decode_snapshot_doc(&touched_none)?;
        assert_eq!(snap_none.expiry(), None);
        assert_eq!(snap_none.get::<u128>("big"), Some(u128::MAX));

        let misbound = SessionDoc {
            session_id: "different-doc-id".to_owned(),
            expires_at: None,
            principal: None,
            session: touched_none.session,
            touched: None,
        };
        assert!(decode_session_doc(&misbound, &cookie).is_err());
        assert!(decode_snapshot_doc(&misbound).is_err());
        Ok(())
    }
}
