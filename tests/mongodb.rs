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
            .update_one(
                doc! { "session_id": id },
                doc! { "$set": { "session": blob } },
            )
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

    // A pre-existing target deterministically rejects the replace_one via the
    // unique `session_id` index. Neither the source nor the unrelated document
    // may be deleted or modified in this case.
    let collection = store
        .client
        .database("saysion_test")
        .collection::<Document>(&store.collection);
    let target = doc! { "session_id": rotating.id(), "unrelated": true };
    collection.insert_one(&target).await.unwrap();
    let err = store.store_session(rotating).await.unwrap_err();
    assert!(err.downcast_ref::<saysion::SessionConflict>().is_some());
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
            "session_id": expired_id,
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
        .insert_one(doc! { "session_id": &id, "marker": true })
        .await
        .unwrap();
    let error = store.store_session(session).await.unwrap_err();
    assert!(error.downcast_ref::<saysion::SessionConflict>().is_some());
    assert!(
        collection
            .find_one(doc! { "session_id": id, "marker": true })
            .await
            .unwrap()
            .is_some()
    );
    store.finish().await;
}

fn rotate_with_audit_cookie(loaded: Session) -> (Session, String, String) {
    let mut saver = loaded.clone();
    saver.regenerate();
    let new_id = saver.id();
    let new_cookie = loaded
        .into_cookie_value()
        .expect("regenerated cookie captured on lineage");
    assert_eq!(Session::id_from_cookie_value(&new_cookie).unwrap(), new_id);
    saver.set_cookie_value(new_cookie.clone());
    (saver, new_id, new_cookie)
}

enum ProxyUpdateAction {
    DropBeforeForward,
    DropReplyAfterCommit,
    PauseBeforeForward {
        arrived: tokio::sync::oneshot::Sender<()>,
        resume: tokio::sync::oneshot::Receiver<()>,
    },
    PauseReplyAfterCommit {
        arrived: tokio::sync::oneshot::Sender<()>,
        resume: tokio::sync::oneshot::Receiver<()>,
    },
}

struct MongoFaultProxy {
    addr: std::net::SocketAddr,
    base_opts: mongodb::options::ClientOptions,
    hook: std::sync::Arc<std::sync::Mutex<Option<ProxyUpdateAction>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for MongoFaultProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn upstream_socket_target(opts: &mongodb::options::ClientOptions) -> String {
    match opts.hosts.first().expect("at least one MongoDB host") {
        mongodb::options::ServerAddress::Tcp { host, port } => {
            let port = port.unwrap_or(27017);
            if host.contains(':') && !host.starts_with('[') {
                format!("[{host}]:{port}")
            } else {
                format!("{host}:{port}")
            }
        }
        other => panic!("expected TCP MongoDB host, got {other:?}"),
    }
}

fn is_update_wire_frame(frame: &[u8]) -> bool {
    if frame.len() < 21 {
        return false;
    }
    let opcode = i32::from_le_bytes(frame[12..16].try_into().unwrap());
    if opcode != 2013 || frame[20] != 0 {
        return false;
    }
    let doc_len = usize::try_from(i32::from_le_bytes(frame[21..25].try_into().unwrap())).unwrap();
    if 21 + doc_len > frame.len() {
        return false;
    }
    mongodb::bson::Document::from_reader(&mut &frame[21..21 + doc_len])
        .ok()
        .is_some_and(|doc| {
            doc.keys()
                .next()
                .is_some_and(|k| k.eq_ignore_ascii_case("update"))
        })
}

async fn read_mongo_frame(stream: &mut tokio::net::TcpStream) -> std::io::Result<Vec<u8>> {
    use tokio::io::AsyncReadExt as _;
    let mut len_buf = [0_u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let total_len = usize::try_from(i32::from_le_bytes(len_buf)).unwrap();
    let mut frame = vec![0_u8; total_len];
    frame[..4].copy_from_slice(&len_buf);
    stream.read_exact(&mut frame[4..]).await?;
    Ok(frame)
}

impl MongoFaultProxy {
    async fn start(upstream_url: &str) -> Self {
        use tokio::io::AsyncWriteExt as _;

        let base_opts = mongodb::options::ClientOptions::parse(upstream_url)
            .await
            .expect("parse MONGODB_URL");
        let upstream_addr = upstream_socket_target(&base_opts);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hook: std::sync::Arc<std::sync::Mutex<Option<ProxyUpdateAction>>> =
            std::sync::Arc::new(std::sync::Mutex::new(None));
        let proxy_hook = std::sync::Arc::clone(&hook);
        let task = tokio::spawn(async move {
            let mut conns = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let Ok((mut client_sock, _)) = accepted else { break };
                        let upstream_addr = upstream_addr.clone();
                        let conn_hook = std::sync::Arc::clone(&proxy_hook);
                        conns.spawn(async move {
                            let Ok(mut server_sock) = tokio::net::TcpStream::connect(&upstream_addr).await else {
                                return;
                            };
                            while let Ok(req_frame) = read_mongo_frame(&mut client_sock).await {
                                let action = if is_update_wire_frame(&req_frame) {
                                    conn_hook.lock().unwrap().take()
                                } else {
                                    None
                                };
                                match action {
                                    Some(ProxyUpdateAction::DropBeforeForward) => break,
                                    Some(ProxyUpdateAction::DropReplyAfterCommit) => {
                                        if server_sock.write_all(&req_frame).await.is_err() {
                                            break;
                                        }
                                        let _ = read_mongo_frame(&mut server_sock).await;
                                        break;
                                    }
                                    Some(ProxyUpdateAction::PauseBeforeForward { arrived, resume }) => {
                                        let _ = arrived.send(());
                                        let _ = resume.await;
                                        if server_sock.write_all(&req_frame).await.is_err() {
                                            break;
                                        }
                                        let Ok(resp_frame) = read_mongo_frame(&mut server_sock).await else {
                                            break;
                                        };
                                        if client_sock.write_all(&resp_frame).await.is_err() {
                                            break;
                                        }
                                    }
                                    Some(ProxyUpdateAction::PauseReplyAfterCommit { arrived, resume }) => {
                                        if server_sock.write_all(&req_frame).await.is_err() {
                                            break;
                                        }
                                        let Ok(resp_frame) = read_mongo_frame(&mut server_sock).await else {
                                            break;
                                        };
                                        let _ = arrived.send(());
                                        let _ = resume.await;
                                        if client_sock.write_all(&resp_frame).await.is_err() {
                                            break;
                                        }
                                    }
                                    None => {
                                        if server_sock.write_all(&req_frame).await.is_err() {
                                            break;
                                        }
                                        let Ok(resp_frame) = read_mongo_frame(&mut server_sock).await else {
                                            break;
                                        };
                                        if client_sock.write_all(&resp_frame).await.is_err() {
                                            break;
                                        }
                                    }
                                }
                            }
                        });
                    },
                    _ = conns.join_next(), if !conns.is_empty() => {}
                }
            }
        });
        Self {
            addr,
            base_opts,
            hook,
            task,
        }
    }

    fn connect_store(&self, db: &str, collection: &str) -> MongoDbStore {
        let mut opts = self.base_opts.clone();
        opts.hosts = vec![mongodb::options::ServerAddress::Tcp {
            host: self.addr.ip().to_string(),
            port: Some(self.addr.port()),
        }];
        opts.direct_connection = Some(true);
        opts.retry_writes = Some(false);
        opts.server_selection_timeout = Some(Duration::from_secs(3));
        let client = mongodb::Client::with_options(opts).expect("build proxied MongoDB client");
        MongoDbStore::new(client, db).with_collection(collection)
    }

    fn set_hook(&self, action: ProxyUpdateAction) {
        *self.hook.lock().unwrap() = Some(action);
    }
}

#[tokio::test]
#[ignore = "requires MongoDB; exercised by the backend CI job"]
async fn mongodb_interrupted_rotation_preserves_single_identity_invariant() {
    use mongodb::bson::{Document, doc};

    let base_url = url();
    let proxy = MongoFaultProxy::start(&base_url).await;
    let store = fresh_store().await;
    let raw_coll = store
        .client
        .database("saysion_test")
        .collection::<Document>(&store.collection);
    let proxy_store = proxy.connect_store("saysion_test", &store.collection);

    // 1. Interruption before write reaches MongoDB.
    let mut alice = Session::new();
    alice.set_principal("alice");
    alice.insert("v", 1_u32).unwrap();
    let old_id = alice.id();
    let old_cookie = store.store_session(alice).await.unwrap().unwrap();
    let initial_oid = raw_coll
        .find_one(doc! { "session_id": &old_id })
        .await
        .unwrap()
        .unwrap()
        .get_object_id("_id")
        .unwrap();

    let (rot_before, _cand_id_1, cand_cookie_1) = rotate_with_audit_cookie(
        proxy_store
            .load_session(old_cookie.clone())
            .await
            .unwrap()
            .unwrap(),
    );
    proxy.set_hook(ProxyUpdateAction::DropBeforeForward);
    assert!(proxy_store.store_session(rot_before).await.is_err());

    let fresh_verifier = MongoDbStore::from_uri(&base_url, "saysion_test")
        .await
        .unwrap()
        .with_collection(&store.collection);
    for verifier in [&*store, &fresh_verifier] {
        assert!(
            verifier
                .load_session(old_cookie.clone())
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            verifier
                .load_session(cand_cookie_1.clone())
                .await
                .unwrap()
                .is_none()
        );
        let listed = verifier.list_principal("alice").await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].id(), old_id);
        assert_eq!(verifier.count_active().await.unwrap(), 1);
        assert_eq!(verifier.count().await.unwrap(), 1);
    }

    // 2. Interruption after MongoDB commits replace_one (reply dropped -> unknown commit outcome).
    let (rot_after, committed_new_id, committed_new_cookie) = rotate_with_audit_cookie(
        proxy_store
            .load_session(old_cookie.clone())
            .await
            .unwrap()
            .unwrap(),
    );
    proxy.set_hook(ProxyUpdateAction::DropReplyAfterCommit);
    assert!(proxy_store.store_session(rot_after).await.is_err());

    let post_oid = raw_coll
        .find_one(doc! { "session_id": &committed_new_id })
        .await
        .unwrap()
        .unwrap()
        .get_object_id("_id")
        .unwrap();
    assert_eq!(
        post_oid, initial_oid,
        "rotation must mutate session_id in place on the same physical _id document"
    );

    let restarted_verifier = MongoDbStore::from_uri(&base_url, "saysion_test")
        .await
        .unwrap()
        .with_collection(&store.collection);
    for verifier in [&*store, &restarted_verifier] {
        assert!(
            verifier
                .load_session(old_cookie.clone())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            verifier
                .load_session(committed_new_cookie.clone())
                .await
                .unwrap()
                .is_some()
        );
        let listed = verifier.list_principal("alice").await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].id(), committed_new_id);
        assert_eq!(verifier.count_active().await.unwrap(), 1);
        assert_eq!(verifier.count().await.unwrap(), 1);
    }

    store.finish().await;
}

#[tokio::test]
#[ignore = "requires MongoDB; exercised by the backend CI job"]
async fn mongodb_revocation_and_rotation_interleavings() {
    let base_url = url();
    let proxy = MongoFaultProxy::start(&base_url).await;

    // 1. destroy_principal vs rotation in both commit orders.
    for rotate_commits_first in [true, false] {
        let store = fresh_store().await;
        let proxy_store = proxy.connect_store("saysion_test", &store.collection);

        let mut alice = Session::new();
        alice.set_principal("alice");
        let old_cookie = store.store_session(alice).await.unwrap().unwrap();

        let mut bob = Session::new();
        bob.set_principal("bob");
        let bob_cookie = store.store_session(bob).await.unwrap().unwrap();

        let (rotating, _new_id, new_cookie) = rotate_with_audit_cookie(
            proxy_store
                .load_session(old_cookie.clone())
                .await
                .unwrap()
                .unwrap(),
        );
        let (arrived_tx, arrived_rx) = tokio::sync::oneshot::channel();
        let (resume_tx, resume_rx) = tokio::sync::oneshot::channel();
        if rotate_commits_first {
            proxy.set_hook(ProxyUpdateAction::PauseReplyAfterCommit {
                arrived: arrived_tx,
                resume: resume_rx,
            });
        } else {
            proxy.set_hook(ProxyUpdateAction::PauseBeforeForward {
                arrived: arrived_tx,
                resume: resume_rx,
            });
        }

        let rot_task = tokio::spawn(async move { proxy_store.store_session(rotating).await });
        arrived_rx.await.unwrap();
        assert_eq!(store.destroy_principal("alice").await.unwrap(), 1);
        let _ = resume_tx.send(());
        let rot_res = rot_task.await.unwrap();
        if rotate_commits_first {
            assert!(rot_res.unwrap().is_some());
        } else {
            assert!(matches!(rot_res, Err(saysion::SessionError::Conflict(_))));
        }
        assert!(store.load_session(old_cookie).await.unwrap().is_none());
        assert!(store.load_session(new_cookie).await.unwrap().is_none());
        assert!(store.load_session(bob_cookie).await.unwrap().is_some());
        assert!(store.list_principal("alice").await.unwrap().is_empty());
        assert_eq!(store.count_active().await.unwrap(), 1);
        store.finish().await;
    }

    // 2. destroy_principal_except across (sibling, old_id, new_id) x both commit orders.
    for keep_choice in ["sibling", "old_id", "new_id"] {
        for rotate_commits_first in [true, false] {
            let store = fresh_store().await;
            let proxy_store = proxy.connect_store("saysion_test", &store.collection);

            let mut alice = Session::new();
            alice.set_principal("alice");
            let old_id = alice.id();
            let old_cookie = store.store_session(alice).await.unwrap().unwrap();

            let mut sibling = Session::new();
            sibling.set_principal("alice");
            let sibling_id = sibling.id();
            let sibling_cookie = store.store_session(sibling).await.unwrap().unwrap();

            let (rotating, new_id, new_cookie) = rotate_with_audit_cookie(
                proxy_store
                    .load_session(old_cookie.clone())
                    .await
                    .unwrap()
                    .unwrap(),
            );
            let keep_id = match keep_choice {
                "sibling" => sibling_id.clone(),
                "old_id" => old_id.clone(),
                "new_id" => new_id.clone(),
                _ => unreachable!(),
            };

            let (arrived_tx, arrived_rx) = tokio::sync::oneshot::channel();
            let (resume_tx, resume_rx) = tokio::sync::oneshot::channel();
            if rotate_commits_first {
                proxy.set_hook(ProxyUpdateAction::PauseReplyAfterCommit {
                    arrived: arrived_tx,
                    resume: resume_rx,
                });
            } else {
                proxy.set_hook(ProxyUpdateAction::PauseBeforeForward {
                    arrived: arrived_tx,
                    resume: resume_rx,
                });
            }

            let rot_task = tokio::spawn(async move { proxy_store.store_session(rotating).await });
            arrived_rx.await.unwrap();
            let deleted = store
                .destroy_principal_except("alice", &keep_id)
                .await
                .unwrap();
            let _ = resume_tx.send(());
            let rot_res = rot_task.await.unwrap();

            assert!(store.load_session(old_cookie).await.unwrap().is_none());
            match (keep_choice, rotate_commits_first) {
                ("sibling", true) => {
                    assert!(rot_res.unwrap().is_some());
                    assert_eq!(deleted, 1);
                    assert!(store.load_session(new_cookie).await.unwrap().is_none());
                    assert!(store.load_session(sibling_cookie).await.unwrap().is_some());
                }
                ("sibling", false) => {
                    assert!(matches!(rot_res, Err(saysion::SessionError::Conflict(_))));
                    assert_eq!(deleted, 1);
                    assert!(store.load_session(new_cookie).await.unwrap().is_none());
                    assert!(store.load_session(sibling_cookie).await.unwrap().is_some());
                }
                ("old_id", true) => {
                    assert!(rot_res.unwrap().is_some());
                    assert_eq!(deleted, 2);
                    assert!(store.load_session(new_cookie).await.unwrap().is_none());
                    assert!(store.load_session(sibling_cookie).await.unwrap().is_none());
                    assert!(store.list_principal("alice").await.unwrap().is_empty());
                }
                ("old_id", false) => {
                    assert_eq!(deleted, 1);
                    assert!(rot_res.unwrap().is_some());
                    assert!(store.load_session(new_cookie).await.unwrap().is_some());
                    assert!(store.load_session(sibling_cookie).await.unwrap().is_none());
                }
                ("new_id", true) => {
                    assert!(rot_res.unwrap().is_some());
                    assert_eq!(deleted, 1);
                    assert!(store.load_session(new_cookie).await.unwrap().is_some());
                    assert!(store.load_session(sibling_cookie).await.unwrap().is_none());
                }
                ("new_id", false) => {
                    assert_eq!(deleted, 2);
                    assert!(matches!(rot_res, Err(saysion::SessionError::Conflict(_))));
                    assert!(store.load_session(new_cookie).await.unwrap().is_none());
                    assert!(store.load_session(sibling_cookie).await.unwrap().is_none());
                }
                _ => unreachable!(),
            }
            store.finish().await;
        }
    }

    // 3. destroy_principal_session across (old_id, new_id) x both commit orders.
    for target_choice in ["old_id", "new_id"] {
        for rotate_commits_first in [true, false] {
            let store = fresh_store().await;
            let proxy_store = proxy.connect_store("saysion_test", &store.collection);

            let mut alice = Session::new();
            alice.set_principal("alice");
            let old_id = alice.id();
            let old_cookie = store.store_session(alice).await.unwrap().unwrap();

            let (rotating, new_id, new_cookie) = rotate_with_audit_cookie(
                proxy_store
                    .load_session(old_cookie.clone())
                    .await
                    .unwrap()
                    .unwrap(),
            );
            let target_id = if target_choice == "old_id" {
                old_id.clone()
            } else {
                new_id.clone()
            };

            let (arrived_tx, arrived_rx) = tokio::sync::oneshot::channel();
            let (resume_tx, resume_rx) = tokio::sync::oneshot::channel();
            if rotate_commits_first {
                proxy.set_hook(ProxyUpdateAction::PauseReplyAfterCommit {
                    arrived: arrived_tx,
                    resume: resume_rx,
                });
            } else {
                proxy.set_hook(ProxyUpdateAction::PauseBeforeForward {
                    arrived: arrived_tx,
                    resume: resume_rx,
                });
            }

            let rot_task = tokio::spawn(async move { proxy_store.store_session(rotating).await });
            arrived_rx.await.unwrap();
            let revoked = store
                .destroy_principal_session("alice", &target_id)
                .await
                .unwrap();
            let _ = resume_tx.send(());
            let rot_res = rot_task.await.unwrap();

            assert!(store.load_session(old_cookie).await.unwrap().is_none());
            match (target_choice, rotate_commits_first) {
                ("old_id", true) => {
                    assert!(rot_res.unwrap().is_some());
                    assert!(!revoked);
                    assert!(store.load_session(new_cookie).await.unwrap().is_some());
                }
                ("old_id", false) => {
                    assert!(revoked);
                    assert!(matches!(rot_res, Err(saysion::SessionError::Conflict(_))));
                    assert!(store.load_session(new_cookie).await.unwrap().is_none());
                }
                ("new_id", true) => {
                    assert!(rot_res.unwrap().is_some());
                    assert!(revoked);
                    assert!(store.load_session(new_cookie).await.unwrap().is_none());
                }
                ("new_id", false) => {
                    assert!(!revoked);
                    assert!(rot_res.unwrap().is_some());
                    assert!(store.load_session(new_cookie).await.unwrap().is_some());
                }
                _ => unreachable!(),
            }
            store.finish().await;
        }
    }
}

#[tokio::test]
#[ignore = "requires MongoDB; exercised by the backend CI job"]
async fn mongodb_initialize_backfills_legacy_v0_8_0_documents_and_rotates_cleanly() {
    use mongodb::bson::{Bson, Document, doc};

    let client = mongodb::Client::with_uri_str(url()).await.unwrap();
    let coll_name = format!("sessions_legacy_upgrade_{:016x}", rand::random::<u64>());
    let raw_coll = client
        .database("saysion_test")
        .collection::<Document>(&coll_name);

    let mut legacy_1 = Session::new();
    legacy_1.set_principal("alice");
    legacy_1.insert("device", "desktop").unwrap();
    let id_1 = legacy_1.id();
    let json_1 = serde_json::to_string(&legacy_1).unwrap();
    let cookie_1 = legacy_1.into_cookie_value().unwrap();

    let mut legacy_2 = Session::new();
    legacy_2.set_principal("alice");
    legacy_2.insert("device", "tablet").unwrap();
    let id_2 = legacy_2.id();
    let json_2 = serde_json::to_string(&legacy_2).unwrap();
    let cookie_2 = legacy_2.into_cookie_value().unwrap();

    let mut legacy_3 = Session::new();
    legacy_3.set_principal("bob");
    let id_3 = legacy_3.id();
    let json_3 = serde_json::to_string(&legacy_3).unwrap();
    let cookie_3 = legacy_3.into_cookie_value().unwrap();

    // Seed three `saysion <= 0.8.0` documents (`_id: "<sid>"`, no `session_id`)
    // BEFORE calling `initialize()`. Without the backfill, building the unique
    // `{ session_id: 1 }` index would fail with E11000 on `{ session_id: null }`.
    raw_coll
        .insert_many([
            doc! { "_id": &id_1, "expires_at": Bson::Null, "principal": "alice", "session": &json_1 },
            doc! { "_id": &id_2, "expires_at": Bson::Null, "principal": "alice", "session": &json_2 },
            doc! { "_id": &id_3, "expires_at": Bson::Null, "principal": "bob", "session": &json_3 },
        ])
        .await
        .unwrap();

    let store = MongoDbStore::new(client.clone(), "saysion_test").with_collection(&coll_name);
    store.initialize().await.unwrap();
    store.initialize().await.unwrap();

    assert_eq!(store.list_principal("alice").await.unwrap().len(), 2);
    assert_eq!(
        store
            .load_session(cookie_1.clone())
            .await
            .unwrap()
            .unwrap()
            .get::<String>("device")
            .as_deref(),
        Some("desktop")
    );

    // Rotate legacy_1: preserves string `_id` while switching `session_id` atomically.
    let mut rotating = store.load_session(cookie_1.clone()).await.unwrap().unwrap();
    rotating.regenerate();
    let rotated_id = rotating.id();
    let rotated_cookie = store.store_session(rotating).await.unwrap().unwrap();
    assert!(store.load_session(cookie_1).await.unwrap().is_none());
    assert!(
        store
            .load_session(rotated_cookie.clone())
            .await
            .unwrap()
            .is_some()
    );
    let raw_rotated = raw_coll
        .find_one(doc! { "session_id": &rotated_id })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(raw_rotated.get_str("_id").unwrap(), id_1);

    // Selective revocation keeps `rotated_id` and revokes `id_2`, leaving Bob intact.
    assert_eq!(
        store
            .destroy_principal_except("alice", &rotated_id)
            .await
            .unwrap(),
        1
    );
    assert!(store.load_session(rotated_cookie).await.unwrap().is_some());
    assert!(store.load_session(cookie_2).await.unwrap().is_none());
    assert!(store.load_session(cookie_3).await.unwrap().is_some());

    raw_coll.drop().await.unwrap();
}
