#![cfg(feature = "mongodb")]
//! Integration tests for `MongoDbStore`.
//!
//! Requires a running MongoDB instance. Set `MONGODB_URL` to override
//! the default of `mongodb://127.0.0.1:27017`. All tests are
//! `#[ignore]` — run with `cargo test --features mongodb -- --ignored`.

mod common;

use std::time::Duration;

use saysion::{MongoDbStore, Session, SessionStore};

fn url() -> String {
    std::env::var("MONGODB_URL").unwrap_or_else(|_| "mongodb://127.0.0.1:27017".to_string())
}

struct TestStore {
    store: MongoDbStore,
    client: mongodb::Client,
    collection: String,
}

impl std::ops::Deref for TestStore {
    type Target = MongoDbStore;

    fn deref(&self) -> &Self::Target {
        &self.store
    }
}

impl TestStore {
    async fn finish(self) {
        self.client
            .database("saysion_test")
            .collection::<mongodb::bson::Document>(&self.collection)
            .drop()
            .await
            .expect("drop test collection");
    }
}

async fn fresh_store() -> TestStore {
    let client = mongodb::Client::with_uri_str(url())
        .await
        .expect("connect to mongodb");
    let collection = format!("sessions_test_{:016x}", rand::random::<u64>());
    let store = MongoDbStore::new(client.clone(), "saysion_test").with_collection(&collection);
    store.initialize().await.expect("initialize TTL index");
    TestStore {
        store,
        client,
        collection,
    }
}

#[tokio::test]
#[ignore]
async fn mongodb_rejects_a_valid_blob_bound_to_another_record() {
    use mongodb::bson::{Document, doc};

    let store = fresh_store().await;
    let collection = store
        .client
        .database("saysion_test")
        .collection::<Document>(&store.collection);
    common::assert_identity_binding(&*store, |id, blob| async move {
        collection
            .update_one(doc! { "_id": id }, doc! { "$set": { "session": blob } })
            .await
            .unwrap();
    })
    .await;
    store.finish().await;
}

#[tokio::test]
#[ignore]
async fn mongodb_roundtrip() {
    let store = fresh_store().await;

    let mut session = Session::new();
    session.insert("hello", "world").unwrap();
    let cookie = store.store_session(session).await.unwrap().unwrap();

    let loaded = store.load_session(cookie).await.unwrap().unwrap();
    assert_eq!(loaded.get::<String>("hello").unwrap(), "world");
    common::assert_contract(&*store).await;

    store.finish().await;
}

#[tokio::test]
#[ignore]
async fn mongodb_rejected_rotation_insert_preserves_the_source() {
    use mongodb::bson::{Document, doc};

    let store = fresh_store().await;
    let cookie = store.store_session(Session::new()).await.unwrap().unwrap();
    let mut rotating = store.load_session(cookie.clone()).await.unwrap().unwrap();
    rotating.regenerate();

    // A pre-existing target deterministically rejects the insert. Neither
    // the source nor the unrelated document may be deleted in this case.
    let collection = store
        .client
        .database("saysion_test")
        .collection::<Document>(&store.collection);
    let target = doc! { "_id": rotating.id(), "unrelated": true };
    collection.insert_one(&target).await.unwrap();
    assert!(store.store_session(rotating).await.is_err());
    assert!(store.load_session(cookie).await.unwrap().is_some());
    assert!(collection.find_one(target).await.unwrap().is_some());
    store.finish().await;
}

#[tokio::test]
#[ignore]
async fn mongodb_rotation_removes_the_replacement_if_the_source_was_revoked() {
    let store = fresh_store().await;
    let cookie = store.store_session(Session::new()).await.unwrap().unwrap();
    let mut rotating = store.load_session(cookie.clone()).await.unwrap().unwrap();
    let logout = store.load_session(cookie).await.unwrap().unwrap();
    rotating.regenerate();
    store.destroy_session(logout).await.unwrap();

    let error = store.store_session(rotating).await.unwrap_err();
    assert!(error.downcast_ref::<saysion::SessionConflict>().is_some());
    assert_eq!(store.count().await.unwrap(), 0);
    store.finish().await;
}

#[tokio::test]
#[ignore]
async fn mongodb_expiry() {
    let store = fresh_store().await;

    let mut session = Session::new();
    session.expire_in(Duration::from_secs(1));
    let cookie = store.store_session(session).await.unwrap().unwrap();

    assert!(store.load_session(cookie.clone()).await.unwrap().is_some());
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(store.load_session(cookie).await.unwrap().is_none());

    store.finish().await;
}

#[tokio::test]
#[ignore]
async fn mongodb_destroy_and_clear() {
    let store = fresh_store().await;

    for _ in 0..3 {
        store.store_session(Session::new()).await.unwrap();
    }
    let cookie = store.store_session(Session::new()).await.unwrap().unwrap();
    assert_eq!(store.count().await.unwrap(), 4);

    let loaded = store.load_session(cookie.clone()).await.unwrap().unwrap();
    store.destroy_session(loaded).await.unwrap();
    assert!(store.load_session(cookie).await.unwrap().is_none());
    assert_eq!(store.count().await.unwrap(), 3);

    store.clear_store().await.unwrap();
    assert_eq!(store.count().await.unwrap(), 0);
    store.finish().await;
}

#[tokio::test]
#[ignore]
async fn mongodb_lookup_filters_expired_documents_before_ttl_purge() {
    use mongodb::bson::{DateTime as BsonDateTime, Document, doc};

    let client = mongodb::Client::with_uri_str(url()).await.unwrap();
    let coll_name = format!("sessions_no_ttl_{:016x}", rand::random::<u64>());
    // Deliberately skip initialize() so MongoDB's TTL monitor never deletes the
    // expired document; the query filter itself must skip fetching it.
    let store = MongoDbStore::new(client.clone(), "saysion_test").with_collection(&coll_name);
    let raw_coll = client
        .database("saysion_test")
        .collection::<Document>(&coll_name);

    let expired_session = Session::new();
    let expired_id = expired_session.id();
    let expired_cookie = expired_session.into_cookie_value().unwrap();
    raw_coll
        .insert_one(doc! {
            "_id": expired_id,
            "expires_at": BsonDateTime::from_millis(
                (saysion::jiff::Timestamp::now() - saysion::jiff::SignedDuration::from_secs(5))
                    .as_second()
                    * 1000
            ),
            "session": "not-valid-json-if-fetched",
        })
        .await
        .unwrap();

    assert!(store.load_session(expired_cookie).await.unwrap().is_none());
    assert_eq!(store.count().await.unwrap(), 1);
    assert_eq!(store.count_active().await.unwrap(), 0);
    raw_coll.drop().await.unwrap();
}

#[tokio::test]
#[ignore = "requires MongoDB"]
async fn duplicate_session_id_reports_a_conflict() {
    use mongodb::bson::{Document, doc};

    let store = fresh_store().await;
    let session = Session::new();
    let id = session.id();
    let collection = store
        .client
        .database("saysion_test")
        .collection::<Document>(&store.collection);
    collection
        .insert_one(doc! { "_id": &id, "marker": true })
        .await
        .unwrap();
    let error = store.store_session(session).await.unwrap_err();
    assert!(error.downcast_ref::<saysion::SessionConflict>().is_some());
    assert!(
        collection
            .find_one(doc! { "_id": id, "marker": true })
            .await
            .unwrap()
            .is_some()
    );
    store.finish().await;
}
