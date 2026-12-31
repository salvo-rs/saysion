#![cfg(feature = "mongodb")]
//! Non-ignored wire-protocol tests for `MongoDbStore` single-document atomic
//! identity rotation, interruption fault injection, and principal revocation
//! interleavings.

use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mongodb::bson::oid::ObjectId;
use mongodb::bson::{self, Bson, DateTime as BsonDateTime, Document, doc};
use saysion::{ActiveSessionStore, MongoDbStore, PrincipalSessionStore, Session, SessionStore};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::{JoinHandle, JoinSet};

enum ReplaceHook {
    DropBefore,
    DropAfter,
    PauseBefore {
        arrived: oneshot::Sender<()>,
        resume: oneshot::Receiver<()>,
    },
    PauseAfter {
        arrived: oneshot::Sender<()>,
        resume: oneshot::Receiver<()>,
    },
}

#[derive(Default)]
struct MockState {
    docs: Vec<Document>,
    indexes: Vec<Document>,
    replace_commands: usize,
    insert_commands: usize,
    delete_commands: usize,
    replace_hook: Option<(String, ReplaceHook)>,
}

struct MockMongoServer {
    addr: std::net::SocketAddr,
    state: Arc<Mutex<MockState>>,
    task: JoinHandle<()>,
}

impl MockMongoServer {
    async fn start() -> io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let state = Arc::new(Mutex::new(MockState::default()));
        let server_state = Arc::clone(&state);
        let task = tokio::spawn(async move {
            let mut tasks = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let Ok((mut socket, _)) = accepted else { break };
                        let conn_state = Arc::clone(&server_state);
                        tasks.spawn(async move {
                            while let Ok((request_id, opcode, cmd)) = read_wire_command(&mut socket).await {
                                let Some(response) = handle_command(&conn_state, cmd).await else {
                                    // Simulated TCP drop / connection reset.
                                    break;
                                };
                                if write_wire_reply(&mut socket, request_id, opcode, response).await.is_err() {
                                    break;
                                }
                            }
                        });
                    },
                    _ = tasks.join_next(), if !tasks.is_empty() => {}
                }
            }
        });
        Ok(Self { addr, state, task })
    }

    fn uri(&self, retry_writes: bool) -> String {
        format!(
            "mongodb://{}/?directConnection=true&serverSelectionTimeoutMS=2000&retryWrites={retry_writes}",
            self.addr
        )
    }

    async fn connect_store(&self, collection: &str, retry_writes: bool) -> MongoDbStore {
        MongoDbStore::from_uri(&self.uri(retry_writes), "audit")
            .await
            .expect("connect mock MongoDbStore")
            .with_collection(collection)
    }

    fn set_replace_hook(&self, source_session_id: &str, hook: ReplaceHook) {
        self.state.lock().unwrap().replace_hook = Some((source_session_id.to_owned(), hook));
    }

    fn physical_ids(&self) -> Vec<ObjectId> {
        self.state
            .lock()
            .unwrap()
            .docs
            .iter()
            .filter_map(|d| d.get_object_id("_id").ok())
            .collect()
    }
}

impl Drop for MockMongoServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn read_wire_command(socket: &mut TcpStream) -> io::Result<(i32, i32, Document)> {
    let len = socket.read_i32_le().await?;
    let request_id = socket.read_i32_le().await?;
    let _response_to = socket.read_i32_le().await?;
    let opcode = socket.read_i32_le().await?;
    let mut bytes = vec![0; usize::try_from(len - 16).unwrap()];
    socket.read_exact(&mut bytes).await?;
    match opcode {
        2013 => {
            let flags = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
            let end = if flags & 1 != 0 {
                bytes.len() - 4
            } else {
                bytes.len()
            };
            let mut pos = 4;
            let mut body_doc = None;
            let mut sequences: Vec<(String, Vec<Bson>)> = Vec::new();
            while pos < end {
                let kind = bytes[pos];
                pos += 1;
                match kind {
                    0 => {
                        let doc_len = usize::try_from(i32::from_le_bytes(
                            bytes[pos..pos + 4].try_into().unwrap(),
                        ))
                        .unwrap();
                        let doc = Document::from_reader(&mut &bytes[pos..pos + doc_len]).unwrap();
                        pos += doc_len;
                        body_doc = Some(doc);
                    }
                    1 => {
                        let seq_len = usize::try_from(i32::from_le_bytes(
                            bytes[pos..pos + 4].try_into().unwrap(),
                        ))
                        .unwrap();
                        let seq_end = pos + seq_len;
                        let nul_rel = bytes[pos + 4..seq_end]
                            .iter()
                            .position(|&b| b == 0)
                            .unwrap();
                        let ident = std::str::from_utf8(&bytes[pos + 4..pos + 4 + nul_rel])
                            .unwrap()
                            .to_owned();
                        let mut dpos = pos + 4 + nul_rel + 1;
                        let mut items = Vec::new();
                        while dpos < seq_end {
                            let doc_len = usize::try_from(i32::from_le_bytes(
                                bytes[dpos..dpos + 4].try_into().unwrap(),
                            ))
                            .unwrap();
                            let item =
                                Document::from_reader(&mut &bytes[dpos..dpos + doc_len]).unwrap();
                            dpos += doc_len;
                            items.push(Bson::Document(item));
                        }
                        pos = seq_end;
                        sequences.push((ident, items));
                    }
                    3 => {
                        let doc_len = usize::try_from(i32::from_le_bytes(
                            bytes[pos..pos + 4].try_into().unwrap(),
                        ))
                        .unwrap();
                        pos += doc_len;
                    }
                    other => panic!("unsupported OP_MSG section {other}"),
                }
            }
            let mut doc = body_doc.expect("OP_MSG body document");
            for (ident, items) in sequences {
                doc.insert(ident, Bson::Array(items));
            }
            Ok((request_id, opcode, doc))
        }
        2004 => {
            let offset = 4 + bytes[4..].iter().position(|b| *b == 0).unwrap() + 1 + 8;
            let value = Document::from_reader(&mut &bytes[offset..]).unwrap();
            Ok((request_id, opcode, value))
        }
        other => panic!("unsupported MongoDB wire opcode {other}"),
    }
}

async fn write_wire_reply(
    socket: &mut TcpStream,
    request: i32,
    opcode: i32,
    value: Document,
) -> io::Result<()> {
    let bytes = bson::to_vec(&value).unwrap();
    let mut body = Vec::new();
    body.extend_from_slice(&0_i32.to_le_bytes());
    if opcode == 2004 {
        body.extend_from_slice(&0_i64.to_le_bytes());
        body.extend_from_slice(&0_i32.to_le_bytes());
        body.extend_from_slice(&1_i32.to_le_bytes());
    } else {
        body.push(0);
    }
    body.extend_from_slice(&bytes);
    socket
        .write_i32_le(i32::try_from(body.len() + 16).unwrap())
        .await?;
    socket.write_i32_le(request + 1000).await?;
    socket.write_i32_le(request).await?;
    socket
        .write_i32_le(if opcode == 2004 { 1 } else { 2013 })
        .await?;
    socket.write_all(&body).await?;
    socket.flush().await
}

fn matches_filter(doc: &Document, filter: &Document) -> bool {
    for (key, cond) in filter {
        if key == "$or" {
            let clauses = cond.as_array().expect("$or array");
            if !clauses
                .iter()
                .any(|c| matches_filter(doc, c.as_document().expect("$or clause")))
            {
                return false;
            }
            continue;
        }
        match cond {
            Bson::Null => {
                if !matches!(doc.get(key), None | Some(Bson::Null)) {
                    return false;
                }
            }
            Bson::Document(op_doc) => {
                if let Ok(exists) = op_doc.get_bool("$exists") {
                    if doc.contains_key(key) != exists {
                        return false;
                    }
                } else if let Ok(expected_type) = op_doc.get_str("$type") {
                    let matches_type = match expected_type {
                        "string" => matches!(doc.get(key), Some(Bson::String(_))),
                        other => panic!("unsupported $type in mock: {other}"),
                    };
                    if !matches_type {
                        return false;
                    }
                } else if let Ok(ne_val) = op_doc.get_str("$ne") {
                    if doc.get_str(key).ok() == Some(ne_val) {
                        return false;
                    }
                } else if let Ok(gte_dt) = op_doc.get_datetime("$gte") {
                    let Some(Bson::DateTime(doc_dt)) = doc.get(key) else {
                        return false;
                    };
                    if doc_dt.timestamp_millis() < gte_dt.timestamp_millis() {
                        return false;
                    }
                } else {
                    panic!("unsupported filter operator in mock: {op_doc:?}");
                }
            }
            other => {
                if doc.get(key) != Some(other) {
                    return false;
                }
            }
        }
    }
    true
}

fn apply_replace_or_update(state: &mut MockState, q: &Document, u: &Document) -> Document {
    let is_operator = u.keys().any(|k| k.starts_with('$'));
    let Some(idx) = state.docs.iter().position(|d| matches_filter(d, q)) else {
        return doc! { "ok": 1.0, "n": 0_i32, "nModified": 0_i32 };
    };
    if is_operator {
        let set_doc = u.get_document("$set").expect("$set document");
        for (k, v) in set_doc {
            state.docs[idx].insert(k.clone(), v.clone());
        }
        doc! { "ok": 1.0, "n": 1_i32, "nModified": 1_i32 }
    } else {
        state.replace_commands += 1;
        if let Ok(new_sid) = u.get_str("session_id")
            && state.docs.iter().enumerate().any(|(i, existing)| {
                i != idx && existing.get_str("session_id").ok() == Some(new_sid)
            })
        {
            return doc! {
                "ok": 1.0,
                "n": 0_i32,
                "nModified": 0_i32,
                "writeErrors": [
                    { "index": 0_i32, "code": 11000_i32, "errmsg": "E11000 duplicate key error collection: session_id" }
                ],
            };
        }
        let existing_id = state.docs[idx]
            .get("_id")
            .cloned()
            .unwrap_or_else(|| Bson::ObjectId(ObjectId::new()));
        let mut replacement = u.clone();
        replacement.insert("_id", existing_id);
        state.docs[idx] = replacement;
        doc! { "ok": 1.0, "n": 1_i32, "nModified": 1_i32 }
    }
}

fn apply_pipeline_update_many(state: &mut MockState, q: &Document, stages: &[Bson]) -> Document {
    let mut matched = 0_i32;
    let mut modified = 0_i32;
    for doc_item in &mut state.docs {
        if !matches_filter(doc_item, q) {
            continue;
        }
        matched += 1;
        for stage in stages {
            let set_doc = stage
                .as_document()
                .and_then(|d| d.get_document("$set").ok())
                .expect("pipeline $set stage");
            for (k, v) in set_doc {
                let resolved = match v {
                    Bson::String(expr) if expr.starts_with('$') => {
                        doc_item.get(&expr[1..]).cloned().unwrap_or(Bson::Null)
                    }
                    other => other.clone(),
                };
                if doc_item.get(k) != Some(&resolved) {
                    doc_item.insert(k.clone(), resolved);
                    modified += 1;
                }
            }
        }
    }
    doc! { "ok": 1.0, "n": matched, "nModified": modified }
}

async fn handle_command(state: &Arc<Mutex<MockState>>, command: Document) -> Option<Document> {
    let name = command.keys().next().unwrap().to_ascii_lowercase();
    match name.as_str() {
        "hello" | "ismaster" => Some(doc! {
            "ok": 1.0,
            "isWritablePrimary": true,
            "ismaster": true,
            "minWireVersion": 0_i32,
            "maxWireVersion": 17_i32,
            "maxBsonObjectSize": 16_777_216_i32,
            "maxMessageSizeBytes": 48_000_000_i32,
            "maxWriteBatchSize": 100_000_i32,
            "logicalSessionTimeoutMinutes": 30_i32,
        }),
        "endlsessions" | "endsessions" | "ping" => Some(doc! { "ok": 1.0 }),
        "createindexes" => {
            let indexes = command.get_array("indexes").unwrap();
            let mut guard = state.lock().unwrap();
            for item in indexes {
                let idx_doc = item.as_document().unwrap();
                if idx_doc.get_bool("unique").ok() == Some(true)
                    && idx_doc.get_document("key").ok() == Some(&doc! { "session_id": 1 })
                {
                    let mut seen = std::collections::HashSet::new();
                    for existing in &guard.docs {
                        let key_val = existing
                            .get("session_id")
                            .map(|b| b.to_string())
                            .unwrap_or_else(|| "null".to_owned());
                        if !seen.insert(key_val) {
                            return Some(doc! {
                                "ok": 0.0,
                                "code": 11000_i32,
                                "codeName": "DuplicateKey",
                                "errmsg": "E11000 duplicate key error collection: index: session_id_1 dup key: { session_id: null }",
                            });
                        }
                    }
                }
                guard.indexes.push(idx_doc.clone());
            }
            Some(doc! {
                "ok": 1.0,
                "createdCollectionAutomatically": true,
                "numIndexesBefore": 1_i32,
                "numIndexesAfter": i32::try_from(1 + guard.indexes.len()).unwrap(),
            })
        }
        "insert" => {
            let docs = command.get_array("documents").unwrap();
            let mut guard = state.lock().unwrap();
            guard.insert_commands += 1;
            let mut inserted = 0_i32;
            for item in docs {
                let mut new_doc = item.as_document().unwrap().clone();
                if !new_doc.contains_key("_id") {
                    new_doc.insert("_id", ObjectId::new());
                }
                if let Ok(sid) = new_doc.get_str("session_id")
                    && guard
                        .docs
                        .iter()
                        .any(|existing| existing.get_str("session_id").ok() == Some(sid))
                {
                    return Some(doc! {
                        "ok": 1.0,
                        "n": inserted,
                        "writeErrors": [
                            { "index": 0_i32, "code": 11000_i32, "errmsg": "E11000 duplicate key error collection: session_id" }
                        ],
                    });
                }
                guard.docs.push(new_doc);
                inserted += 1;
            }
            Some(doc! { "ok": 1.0, "n": inserted })
        }
        "update" => {
            let updates = command.get_array("updates").unwrap();
            assert_eq!(updates.len(), 1);
            let spec = updates[0].as_document().unwrap();
            let q = spec.get_document("q").unwrap().clone();
            if let Ok(pipeline) = spec.get_array("u") {
                let mut guard = state.lock().unwrap();
                return Some(apply_pipeline_update_many(&mut guard, &q, pipeline));
            }
            let u = spec.get_document("u").unwrap().clone();
            let is_replace = !u.keys().any(|k| k.starts_with('$'));

            let taken_hook = {
                let mut guard = state.lock().unwrap();
                let matches_hook = is_replace
                    && guard.replace_hook.as_ref().is_some_and(|(target_sid, _)| {
                        q.get_str("session_id").ok() == Some(target_sid.as_str())
                    });
                if matches_hook {
                    guard.replace_hook.take().map(|(_, hook)| hook)
                } else {
                    None
                }
            };

            match taken_hook {
                Some(ReplaceHook::DropBefore) => None,
                Some(ReplaceHook::DropAfter) => {
                    let mut guard = state.lock().unwrap();
                    let _ = apply_replace_or_update(&mut guard, &q, &u);
                    None
                }
                Some(ReplaceHook::PauseBefore { arrived, resume }) => {
                    let _ = arrived.send(());
                    let _ = resume.await;
                    let mut guard = state.lock().unwrap();
                    Some(apply_replace_or_update(&mut guard, &q, &u))
                }
                Some(ReplaceHook::PauseAfter { arrived, resume }) => {
                    let reply = {
                        let mut guard = state.lock().unwrap();
                        apply_replace_or_update(&mut guard, &q, &u)
                    };
                    let _ = arrived.send(());
                    let _ = resume.await;
                    Some(reply)
                }
                None => {
                    let mut guard = state.lock().unwrap();
                    Some(apply_replace_or_update(&mut guard, &q, &u))
                }
            }
        }
        "delete" => {
            let deletes = command.get_array("deletes").unwrap();
            let mut guard = state.lock().unwrap();
            guard.delete_commands += 1;
            let mut removed = 0_i32;
            for item in deletes {
                let spec = item.as_document().unwrap();
                let q = spec.get_document("q").unwrap();
                let limit = spec
                    .get_i32("limit")
                    .or_else(|_| spec.get_i64("limit").map(|v| i32::try_from(v).unwrap()))
                    .unwrap_or(0);
                if limit == 1 {
                    if let Some(idx) = guard.docs.iter().position(|d| matches_filter(d, q)) {
                        guard.docs.remove(idx);
                        removed += 1;
                    }
                } else {
                    let before = guard.docs.len();
                    guard.docs.retain(|d| !matches_filter(d, q));
                    removed += i32::try_from(before - guard.docs.len()).unwrap();
                }
            }
            Some(doc! { "ok": 1.0, "n": removed })
        }
        "find" => {
            let coll = command.get_str("find").unwrap();
            let filter = command.get_document("filter").cloned().unwrap_or_default();
            let limit = command
                .get_i64("limit")
                .or_else(|_| command.get_i32("limit").map(i64::from))
                .unwrap_or(0);
            let guard = state.lock().unwrap();
            let mut batch: Vec<Document> = guard
                .docs
                .iter()
                .filter(|d| matches_filter(d, &filter))
                .cloned()
                .collect();
            if limit > 0 {
                batch.truncate(usize::try_from(limit).unwrap());
            }
            Some(doc! {
                "ok": 1.0,
                "cursor": {
                    "id": 0_i64,
                    "ns": format!("audit.{coll}"),
                    "firstBatch": batch,
                }
            })
        }
        "findandmodify" => {
            let query = command.get_document("query").cloned().unwrap_or_default();
            let remove = command.get_bool("remove").unwrap_or(false);
            assert!(remove, "only findOneAndDelete is used by MongoDbStore");
            let mut guard = state.lock().unwrap();
            let value = guard
                .docs
                .iter()
                .position(|d| matches_filter(d, &query))
                .map(|idx| Bson::Document(guard.docs.remove(idx)))
                .unwrap_or(Bson::Null);
            Some(doc! {
                "ok": 1.0,
                "value": value,
            })
        }
        "aggregate" => {
            let coll = command.get_str("aggregate").unwrap();
            let pipeline = command.get_array("pipeline").unwrap();
            let match_filter = pipeline
                .first()
                .and_then(Bson::as_document)
                .and_then(|stage| stage.get_document("$match").ok())
                .cloned()
                .unwrap_or_default();
            let guard = state.lock().unwrap();
            let count = i64::try_from(
                guard
                    .docs
                    .iter()
                    .filter(|d| matches_filter(d, &match_filter))
                    .count(),
            )
            .unwrap();
            let first_batch: Vec<Document> = if count == 0 {
                vec![]
            } else {
                vec![doc! { "n": count }]
            };
            Some(doc! {
                "ok": 1.0,
                "cursor": {
                    "id": 0_i64,
                    "ns": format!("audit.{coll}"),
                    "firstBatch": first_batch,
                }
            })
        }
        other => panic!("unexpected MongoDB command in mock: {other}"),
    }
}

/// Regenerates `loaded` and extracts its pre-computed replacement cookie while
/// preserving full rotation lineage and outgoing-cookie ownership on the
/// returned `Session`, allowing tests to probe both `old_cookie` and
/// `new_cookie` even when `store_session` is interrupted or aborted.
fn rotate_with_audit_cookie(loaded: Session) -> (Session, String, String) {
    let mut saver = loaded.clone();
    saver.regenerate();
    let new_id = saver.id();
    let new_cookie = loaded
        .into_cookie_value()
        .expect("regenerated cookie captured on lineage");
    assert_eq!(
        Session::id_from_cookie_value(&new_cookie).unwrap(),
        new_id,
        "audit cookie must hash to the regenerated session_id"
    );
    saver.set_cookie_value(new_cookie.clone());
    (saver, new_id, new_cookie)
}

#[tokio::test]
async fn initialize_creates_unique_session_id_ttl_and_sparse_principal_indexes() -> saysion::Result
{
    let server = MockMongoServer::start().await?;
    let store = server.connect_store("idx_sessions", false).await;
    store.initialize().await?;

    let indexes = server.state.lock().unwrap().indexes.clone();
    assert_eq!(indexes.len(), 3);
    assert!(indexes.iter().any(|idx| {
        idx.get_document("key").ok() == Some(&doc! { "session_id": 1 })
            && idx.get_bool("unique").ok() == Some(true)
    }));
    assert!(indexes.iter().any(|idx| {
        idx.get_document("key").ok() == Some(&doc! { "expires_at": 1 })
            && (idx.get_i64("expireAfterSeconds").ok() == Some(0)
                || idx.get_i32("expireAfterSeconds").ok() == Some(0))
    }));
    assert!(indexes.iter().any(|idx| {
        idx.get_document("key").ok() == Some(&doc! { "principal": 1 })
            && idx.get_bool("sparse").ok() == Some(true)
    }));
    Ok(())
}

#[tokio::test]
async fn initialize_backfills_legacy_v0_8_0_string_id_documents_before_unique_index()
-> saysion::Result {
    let server = MockMongoServer::start().await?;
    let store = server.connect_store("legacy_sessions", false).await;

    let mut legacy_a = Session::new();
    legacy_a.set_principal("alice");
    legacy_a.insert("device", "laptop")?;
    let id_a = legacy_a.id();
    let json_a = serde_json::to_string(&legacy_a)?;
    let cookie_a = legacy_a.into_cookie_value().unwrap();

    let mut legacy_b = Session::new();
    legacy_b.set_principal("alice");
    legacy_b.insert("device", "phone")?;
    let id_b = legacy_b.id();
    let json_b = serde_json::to_string(&legacy_b)?;
    let cookie_b = legacy_b.into_cookie_value().unwrap();

    let mut legacy_c = Session::new();
    legacy_c.set_principal("bob");
    let id_c = legacy_c.id();
    let json_c = serde_json::to_string(&legacy_c)?;
    let cookie_c = legacy_c.into_cookie_value().unwrap();

    // Seed three `saysion <= 0.8.0` documents (`_id: "<sid>"`, no `session_id` field).
    {
        let mut guard = server.state.lock().unwrap();
        for (sid, principal, json) in [
            (&id_a, "alice", &json_a),
            (&id_b, "alice", &json_b),
            (&id_c, "bob", &json_c),
        ] {
            guard.docs.push(doc! {
                "_id": sid,
                "expires_at": Bson::Null,
                "principal": principal,
                "session": json,
            });
        }
    }

    // Calling initialize() twice must backfill `session_id` before building the
    // non-sparse unique `{ session_id: 1 }` index and remain idempotent.
    store.initialize().await?;
    store.initialize().await?;

    assert_eq!(
        store
            .load_session(cookie_a.clone())
            .await?
            .unwrap()
            .get::<String>("device")
            .as_deref(),
        Some("laptop")
    );
    assert_eq!(store.list_principal("alice").await?.len(), 2);

    // Rotating a backfilled legacy document preserves its string `_id` while
    // atomically updating `session_id`.
    let mut rotating_a = store.load_session(cookie_a.clone()).await?.unwrap();
    rotating_a.regenerate();
    let rotated_a_id = rotating_a.id();
    let rotated_a_cookie = store.store_session(rotating_a).await?.unwrap();
    assert!(store.load_session(cookie_a).await?.is_none());
    assert!(
        store
            .load_session(rotated_a_cookie.clone())
            .await?
            .is_some()
    );
    {
        let guard = server.state.lock().unwrap();
        let doc_a = guard
            .docs
            .iter()
            .find(|d| d.get_str("session_id").ok() == Some(rotated_a_id.as_str()))
            .expect("rotated legacy document");
        assert_eq!(doc_a.get_str("_id").unwrap(), id_a);
    }

    // Selective revocation keeps `rotated_a_id` and removes `id_b`, leaving Bob intact.
    assert_eq!(
        store
            .destroy_principal_except("alice", &rotated_a_id)
            .await?,
        1
    );
    assert!(store.load_session(rotated_a_cookie).await?.is_some());
    assert!(store.load_session(cookie_b).await?.is_none());
    assert!(store.load_session(cookie_c).await?.is_some());
    Ok(())
}

#[tokio::test]
async fn rotation_uses_single_replace_one_preserving_physical_object_id_and_rejecting_collisions()
-> saysion::Result {
    let server = MockMongoServer::start().await?;
    let store = server.connect_store("atomic_sessions", true).await;

    let mut session = Session::new();
    session.set_principal("alice");
    session.insert("role", "admin")?;
    let old_id = session.id();
    let old_cookie = store.store_session(session).await?.unwrap();
    let initial_oids = server.physical_ids();
    assert_eq!(initial_oids.len(), 1);
    assert_eq!(server.state.lock().unwrap().insert_commands, 1);
    assert_eq!(server.state.lock().unwrap().replace_commands, 0);
    assert_eq!(server.state.lock().unwrap().delete_commands, 0);

    // Rotate once: must issue 1 replaceOne (0 inserts, 0 deletes) and keep `_id`.
    let mut rotating = store.load_session(old_cookie.clone()).await?.unwrap();
    rotating.regenerate();
    let rotated_id = rotating.id();
    assert_ne!(rotated_id, old_id);
    let new_cookie = store.store_session(rotating).await?.unwrap();

    assert_eq!(server.physical_ids(), initial_oids);
    assert_eq!(server.state.lock().unwrap().insert_commands, 1);
    assert_eq!(server.state.lock().unwrap().replace_commands, 1);
    assert_eq!(server.state.lock().unwrap().delete_commands, 0);
    assert!(store.load_session(old_cookie).await?.is_none());
    let loaded = store.load_session(new_cookie.clone()).await?.unwrap();
    assert_eq!(loaded.get::<String>("role").as_deref(), Some("admin"));
    assert_eq!(store.count().await?, 1);
    assert_eq!(store.count_active().await?, 1);

    // Collision on replace_one (duplicate key 11000) maps to SessionConflict
    // and preserves both the rotating source and the pre-existing record.
    let (colliding_rot, colliding_id, colliding_cookie) =
        rotate_with_audit_cookie(store.load_session(new_cookie.clone()).await?.unwrap());
    server.state.lock().unwrap().docs.push(doc! {
        "_id": ObjectId::new(),
        "session_id": &colliding_id,
        "expires_at": Bson::Null,
        "principal": "bystander",
        "session": "{}",
    });
    let err = store.store_session(colliding_rot).await.unwrap_err();
    assert!(err.downcast_ref::<saysion::SessionConflict>().is_some());
    assert!(store.load_session(new_cookie).await?.is_some());
    assert!(store.load_session(colliding_cookie).await.is_err());
    assert_eq!(store.count().await?, 2);
    Ok(())
}

#[tokio::test]
async fn interrupted_rotation_before_commit_after_commit_and_on_abort_leaves_at_most_one_valid_cookie()
-> saysion::Result {
    // 1. Interrupted BEFORE server commits `replace_one`.
    {
        let server = MockMongoServer::start().await?;
        let writer = server.connect_store("fault_before", false).await;
        let verifier = server.connect_store("fault_before", false).await;

        let mut alice = Session::new();
        alice.set_principal("alice");
        alice.insert("step", 1_u32)?;
        let old_id = alice.id();
        let old_cookie = writer.store_session(alice).await?.unwrap();

        let loaded = writer.load_session(old_cookie.clone()).await?.unwrap();
        let (rotating, _new_id, new_cookie) = rotate_with_audit_cookie(loaded);
        server.set_replace_hook(&old_id, ReplaceHook::DropBefore);

        assert!(writer.store_session(rotating).await.is_err());

        let restarted = server.connect_store("fault_before", true).await;
        for client in [&verifier, &restarted] {
            let old_loaded = client.load_session(old_cookie.clone()).await?;
            let new_loaded = client.load_session(new_cookie.clone()).await?;
            assert!(old_loaded.is_some(), "source cookie must remain valid");
            assert!(new_loaded.is_none(), "uncommitted new cookie must fail");
            let listed = client.list_principal("alice").await?;
            assert_eq!(listed.len(), 1);
            assert_eq!(listed[0].id(), old_id);
            assert_eq!(client.count_active().await?, 1);
            assert_eq!(client.count().await?, 1);
        }
    }

    // 2. Interrupted AFTER server commits `replace_one` (reply dropped -> unknown commit outcome).
    {
        let server = MockMongoServer::start().await?;
        let writer = server.connect_store("fault_after", false).await;
        let verifier = server.connect_store("fault_after", false).await;

        let mut alice = Session::new();
        alice.set_principal("alice");
        alice.insert("step", 2_u32)?;
        let old_id = alice.id();
        let old_cookie = writer.store_session(alice).await?.unwrap();

        let loaded = writer.load_session(old_cookie.clone()).await?.unwrap();
        let (rotating, new_id, new_cookie) = rotate_with_audit_cookie(loaded);
        server.set_replace_hook(&old_id, ReplaceHook::DropAfter);

        assert!(
            writer.store_session(rotating).await.is_err(),
            "dropped reply must surface transport failure to caller"
        );

        let restarted = server.connect_store("fault_after", true).await;
        for client in [&verifier, &restarted] {
            let old_loaded = client.load_session(old_cookie.clone()).await?;
            let new_loaded = client.load_session(new_cookie.clone()).await?;
            assert!(
                old_loaded.is_none(),
                "old identity must be atomically revoked once server commits"
            );
            assert!(
                new_loaded.is_some(),
                "committed replacement must be the sole valid identity"
            );
            let listed = client.list_principal("alice").await?;
            assert_eq!(listed.len(), 1);
            assert_eq!(listed[0].id(), new_id);
            assert_eq!(client.count_active().await?, 1);
            assert_eq!(client.count().await?, 1);
        }
    }

    // 3. Task cancellation (abort) both before and after server commit.
    for abort_after_commit in [false, true] {
        let server = MockMongoServer::start().await?;
        let writer = server.connect_store("fault_abort", false).await;
        let verifier = server.connect_store("fault_abort", false).await;

        let mut alice = Session::new();
        alice.set_principal("alice");
        let old_id = alice.id();
        let old_cookie = writer.store_session(alice).await?.unwrap();

        let loaded = writer.load_session(old_cookie.clone()).await?.unwrap();
        let (rotating, new_id, new_cookie) = rotate_with_audit_cookie(loaded);
        let (arrived_tx, arrived_rx) = oneshot::channel();
        let (resume_tx, resume_rx) = oneshot::channel();
        if abort_after_commit {
            server.set_replace_hook(
                &old_id,
                ReplaceHook::PauseAfter {
                    arrived: arrived_tx,
                    resume: resume_rx,
                },
            );
        } else {
            server.set_replace_hook(
                &old_id,
                ReplaceHook::PauseBefore {
                    arrived: arrived_tx,
                    resume: resume_rx,
                },
            );
        }

        let task = tokio::spawn(async move { writer.store_session(rotating).await });
        tokio::time::timeout(Duration::from_secs(5), arrived_rx)
            .await
            .unwrap()
            .unwrap();

        // While paused mid-flight, an independent client must still see
        // strictly one active identity.
        let mid_old = verifier.load_session(old_cookie.clone()).await?.is_some();
        let mid_new = verifier.load_session(new_cookie.clone()).await?.is_some();
        assert_eq!(usize::from(mid_old) + usize::from(mid_new), 1);
        assert_eq!(verifier.list_principal("alice").await?.len(), 1);
        assert_eq!(verifier.count_active().await?, 1);

        task.abort();
        let _ = task.await;
        let _ = resume_tx.send(());
        // Allow server handler to finish if it was unblocked after task abort.
        tokio::task::yield_now().await;

        let restarted = server.connect_store("fault_abort", true).await;
        for client in [&verifier, &restarted] {
            let old_ok = client.load_session(old_cookie.clone()).await?.is_some();
            let new_ok = client.load_session(new_cookie.clone()).await?.is_some();
            assert_eq!(
                usize::from(old_ok) + usize::from(new_ok),
                1,
                "at most and exactly one identity may remain valid after task abort"
            );
            if abort_after_commit {
                assert!(!old_ok && new_ok);
                assert_eq!(client.list_principal("alice").await?[0].id(), new_id);
            }
            assert_eq!(client.list_principal("alice").await?.len(), 1);
            assert_eq!(client.count_active().await?, 1);
            assert_eq!(client.count().await?, 1);
        }
    }

    // Also verify expired unreaped documents remain excluded from count_active & list_principal.
    {
        let server = MockMongoServer::start().await?;
        let store = server.connect_store("expired_check", false).await;
        server.state.lock().unwrap().docs.push(doc! {
            "_id": ObjectId::new(),
            "session_id": "expired-sid",
            "expires_at": BsonDateTime::from_millis(0),
            "principal": "alice",
            "session": "{}",
        });
        assert_eq!(store.count().await?, 1);
        assert_eq!(ActiveSessionStore::count_active(&store).await?, 0);
        assert!(
            PrincipalSessionStore::list_principal(&store, "alice")
                .await?
                .is_empty()
        );
    }

    Ok(())
}

#[derive(Clone, Copy, Debug)]
enum KeepTarget {
    Sibling,
    OldId,
    NewId,
}

#[derive(Clone, Copy, Debug)]
enum SingleTarget {
    OldId,
    NewId,
}

#[tokio::test]
async fn principal_revocation_selective_revocation_and_targeted_revocation_interleave_cleanly_with_rotation()
-> saysion::Result {
    // 1. destroy_principal vs rotation in both commit orders.
    for rotate_commits_first in [true, false] {
        let server = MockMongoServer::start().await?;
        let rot_store = server.connect_store("interleave_all", false).await;
        let rev_store = server.connect_store("interleave_all", false).await;
        let check_store = server.connect_store("interleave_all", false).await;

        let mut alice = Session::new();
        alice.set_principal("alice");
        let old_id = alice.id();
        let old_cookie = rot_store.store_session(alice).await?.unwrap();

        let mut bob = Session::new();
        bob.set_principal("bob");
        let bob_cookie = check_store.store_session(bob).await?.unwrap();

        let loaded = rot_store.load_session(old_cookie.clone()).await?.unwrap();
        let (rotating, _new_id, new_cookie) = rotate_with_audit_cookie(loaded);

        let (arrived_tx, arrived_rx) = oneshot::channel();
        let (resume_tx, resume_rx) = oneshot::channel();
        if rotate_commits_first {
            server.set_replace_hook(
                &old_id,
                ReplaceHook::PauseAfter {
                    arrived: arrived_tx,
                    resume: resume_rx,
                },
            );
        } else {
            server.set_replace_hook(
                &old_id,
                ReplaceHook::PauseBefore {
                    arrived: arrived_tx,
                    resume: resume_rx,
                },
            );
        }

        let rot_task = tokio::spawn(async move { rot_store.store_session(rotating).await });
        arrived_rx.await.unwrap();
        let deleted = rev_store.destroy_principal("alice").await?;
        assert_eq!(deleted, 1);
        resume_tx.send(()).unwrap();
        let rot_res = rot_task.await.unwrap();

        if rotate_commits_first {
            assert_eq!(rot_res?.as_deref(), Some(new_cookie.as_str()));
        } else {
            assert!(matches!(rot_res, Err(saysion::SessionError::Conflict(_))));
        }
        assert!(check_store.load_session(old_cookie).await?.is_none());
        assert!(check_store.load_session(new_cookie).await?.is_none());
        assert!(check_store.load_session(bob_cookie).await?.is_some());
        assert!(check_store.list_principal("alice").await?.is_empty());
        assert_eq!(check_store.count_active().await?, 1);
    }

    // 2. destroy_principal_except vs rotation across (Sibling, OldId, NewId) x (Rotate->Revoke,
    //    Revoke->Rotate).
    for keep_target in [KeepTarget::Sibling, KeepTarget::OldId, KeepTarget::NewId] {
        for rotate_commits_first in [true, false] {
            let server = MockMongoServer::start().await?;
            let rot_store = server.connect_store("interleave_except", false).await;
            let rev_store = server.connect_store("interleave_except", false).await;
            let check_store = server.connect_store("interleave_except", false).await;

            let mut alice = Session::new();
            alice.set_principal("alice");
            let old_id = alice.id();
            let old_cookie = rot_store.store_session(alice).await?.unwrap();

            let mut sibling = Session::new();
            sibling.set_principal("alice");
            let sibling_id = sibling.id();
            let sibling_cookie = check_store.store_session(sibling).await?.unwrap();

            let loaded = rot_store.load_session(old_cookie.clone()).await?.unwrap();
            let (rotating, new_id, new_cookie) = rotate_with_audit_cookie(loaded);

            let keep_id = match keep_target {
                KeepTarget::Sibling => sibling_id.clone(),
                KeepTarget::OldId => old_id.clone(),
                KeepTarget::NewId => new_id.clone(),
            };

            let (arrived_tx, arrived_rx) = oneshot::channel();
            let (resume_tx, resume_rx) = oneshot::channel();
            if rotate_commits_first {
                server.set_replace_hook(
                    &old_id,
                    ReplaceHook::PauseAfter {
                        arrived: arrived_tx,
                        resume: resume_rx,
                    },
                );
            } else {
                server.set_replace_hook(
                    &old_id,
                    ReplaceHook::PauseBefore {
                        arrived: arrived_tx,
                        resume: resume_rx,
                    },
                );
            }

            let rot_task = tokio::spawn(async move { rot_store.store_session(rotating).await });
            arrived_rx.await.unwrap();
            let deleted = rev_store
                .destroy_principal_except("alice", &keep_id)
                .await?;
            resume_tx.send(()).unwrap();
            let rot_res = rot_task.await.unwrap();

            // Old cookie is ALWAYS invalidated once rotation succeeds or revocation removes it.
            assert!(check_store.load_session(old_cookie).await?.is_none());
            match (keep_target, rotate_commits_first) {
                (KeepTarget::Sibling, true) => {
                    assert!(rot_res?.is_some());
                    assert_eq!(deleted, 1);
                    assert!(check_store.load_session(new_cookie).await?.is_none());
                    assert!(check_store.load_session(sibling_cookie).await?.is_some());
                    assert_eq!(
                        check_store.list_principal("alice").await?[0].id(),
                        sibling_id
                    );
                }
                (KeepTarget::Sibling, false) => {
                    assert!(matches!(rot_res, Err(saysion::SessionError::Conflict(_))));
                    assert_eq!(deleted, 1);
                    assert!(check_store.load_session(new_cookie).await?.is_none());
                    assert!(check_store.load_session(sibling_cookie).await?.is_some());
                    assert_eq!(
                        check_store.list_principal("alice").await?[0].id(),
                        sibling_id
                    );
                }
                (KeepTarget::OldId, true) => {
                    // Rotate committed new_id first; revoking except old_id removes both sibling
                    // and new_id!
                    assert!(rot_res?.is_some());
                    assert_eq!(deleted, 2);
                    assert!(check_store.load_session(new_cookie).await?.is_none());
                    assert!(check_store.load_session(sibling_cookie).await?.is_none());
                    assert!(check_store.list_principal("alice").await?.is_empty());
                }
                (KeepTarget::OldId, false) => {
                    // Revoke except old_id preserved old_id and deleted sibling; then Rotate
                    // rotated old_id -> new_id!
                    assert_eq!(deleted, 1);
                    assert!(rot_res?.is_some());
                    assert!(check_store.load_session(new_cookie).await?.is_some());
                    assert!(check_store.load_session(sibling_cookie).await?.is_none());
                    assert_eq!(check_store.list_principal("alice").await?[0].id(), new_id);
                }
                (KeepTarget::NewId, true) => {
                    // Rotate committed new_id first; revoking except new_id kept new_id and deleted
                    // sibling!
                    assert!(rot_res?.is_some());
                    assert_eq!(deleted, 1);
                    assert!(check_store.load_session(new_cookie).await?.is_some());
                    assert!(check_store.load_session(sibling_cookie).await?.is_none());
                    assert_eq!(check_store.list_principal("alice").await?[0].id(), new_id);
                }
                (KeepTarget::NewId, false) => {
                    // Revoke except new_id ran before Rotate committed, deleting both old_id and
                    // sibling; Rotate then conflicted!
                    assert_eq!(deleted, 2);
                    assert!(matches!(rot_res, Err(saysion::SessionError::Conflict(_))));
                    assert!(check_store.load_session(new_cookie).await?.is_none());
                    assert!(check_store.load_session(sibling_cookie).await?.is_none());
                    assert!(check_store.list_principal("alice").await?.is_empty());
                }
            }
        }
    }

    // 3. destroy_principal_session vs rotation across (OldId, NewId) x (Rotate->Revoke,
    //    Revoke->Rotate).
    for target in [SingleTarget::OldId, SingleTarget::NewId] {
        for rotate_commits_first in [true, false] {
            let server = MockMongoServer::start().await?;
            let rot_store = server.connect_store("interleave_single", false).await;
            let rev_store = server.connect_store("interleave_single", false).await;
            let check_store = server.connect_store("interleave_single", false).await;

            let mut alice = Session::new();
            alice.set_principal("alice");
            let old_id = alice.id();
            let old_cookie = rot_store.store_session(alice).await?.unwrap();

            let loaded = rot_store.load_session(old_cookie.clone()).await?.unwrap();
            let (rotating, new_id, new_cookie) = rotate_with_audit_cookie(loaded);

            let target_id = match target {
                SingleTarget::OldId => old_id.clone(),
                SingleTarget::NewId => new_id.clone(),
            };

            let (arrived_tx, arrived_rx) = oneshot::channel();
            let (resume_tx, resume_rx) = oneshot::channel();
            if rotate_commits_first {
                server.set_replace_hook(
                    &old_id,
                    ReplaceHook::PauseAfter {
                        arrived: arrived_tx,
                        resume: resume_rx,
                    },
                );
            } else {
                server.set_replace_hook(
                    &old_id,
                    ReplaceHook::PauseBefore {
                        arrived: arrived_tx,
                        resume: resume_rx,
                    },
                );
            }

            let rot_task = tokio::spawn(async move { rot_store.store_session(rotating).await });
            arrived_rx.await.unwrap();
            let revoked = rev_store
                .destroy_principal_session("alice", &target_id)
                .await?;
            resume_tx.send(()).unwrap();
            let rot_res = rot_task.await.unwrap();

            assert!(check_store.load_session(old_cookie).await?.is_none());
            match (target, rotate_commits_first) {
                (SingleTarget::OldId, true) => {
                    // Rotate -> Revoke(old_id): old_id already replaced by new_id, so revoke
                    // returns false and new_id lives.
                    assert!(rot_res?.is_some());
                    assert!(!revoked);
                    assert!(check_store.load_session(new_cookie).await?.is_some());
                    assert_eq!(check_store.list_principal("alice").await?[0].id(), new_id);
                }
                (SingleTarget::OldId, false) => {
                    // Revoke(old_id) -> Rotate: old_id revoked (true), Rotate returns
                    // SessionConflict.
                    assert!(revoked);
                    assert!(matches!(rot_res, Err(saysion::SessionError::Conflict(_))));
                    assert!(check_store.load_session(new_cookie).await?.is_none());
                    assert!(check_store.list_principal("alice").await?.is_empty());
                }
                (SingleTarget::NewId, true) => {
                    // Rotate -> Revoke(new_id): new_id committed, then revoked (true).
                    assert!(rot_res?.is_some());
                    assert!(revoked);
                    assert!(check_store.load_session(new_cookie).await?.is_none());
                    assert!(check_store.list_principal("alice").await?.is_empty());
                }
                (SingleTarget::NewId, false) => {
                    // Revoke(new_id) -> Rotate: new_id didn't exist yet (false), then Rotate
                    // commits new_id.
                    assert!(!revoked);
                    assert!(rot_res?.is_some());
                    assert!(check_store.load_session(new_cookie).await?.is_some());
                    assert_eq!(check_store.list_principal("alice").await?[0].id(), new_id);
                }
            }
        }
    }

    Ok(())
}
