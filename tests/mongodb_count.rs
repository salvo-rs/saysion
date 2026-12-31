#![cfg(feature = "mongodb")]
//! Verify the exact indexed-count command through the actual MongoDB driver.

use std::io;
use std::time::Duration;

use mongodb::bson::{self, Document, doc};
use saysion::{ActiveSessionStore, MongoDbStore, PrincipalSessionStore};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::{JoinHandle, JoinSet};

struct Peer {
    url: String,
    commands: mpsc::UnboundedReceiver<Document>,
    task: JoinHandle<()>,
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn command(socket: &mut TcpStream) -> io::Result<(i32, i32, Document)> {
    let len = socket.read_i32_le().await?;
    let request_id = socket.read_i32_le().await?;
    socket.read_i32_le().await?;
    let opcode = socket.read_i32_le().await?;
    let mut bytes = vec![0; usize::try_from(len - 16).unwrap()];
    socket.read_exact(&mut bytes).await?;
    let offset = match opcode {
        2013 => 5,
        2004 => 4 + bytes[4..].iter().position(|b| *b == 0).unwrap() + 1 + 8,
        other => panic!("unsupported opcode {other}"),
    };
    let value = Document::from_reader(&mut &bytes[offset..]).unwrap();
    Ok((request_id, opcode, value))
}

async fn reply(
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
    socket.write_all(&body).await
}

async fn peer() -> io::Result<Peer> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!(
        "mongodb://{}/?directConnection=true&serverSelectionTimeoutMS=2000",
        listener.local_addr()?
    );
    let (sender, commands) = mpsc::unbounded_channel();
    let task = tokio::spawn(async move {
        let mut tasks = JoinSet::new();
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let Ok((mut socket, _)) = accepted else { break };
                    let sender = sender.clone();
                    tasks.spawn(async move {
                        while let Ok((request, opcode, command)) = command(&mut socket).await {
                            let name = command.keys().next().unwrap().to_ascii_lowercase();
                            let response = match name.as_str() {
                                "hello" | "ismaster" => doc! {
                                    "ok": 1.0, "isWritablePrimary": true, "ismaster": true,
                                    "minWireVersion": 0, "maxWireVersion": 17,
                                    "maxBsonObjectSize": 16_777_216,
                                    "maxMessageSizeBytes": 48_000_000,
                                    "maxWriteBatchSize": 100_000,
                                },
                                "aggregate" => {
                                    let collection = command.get_str("aggregate").unwrap().to_owned();
                                    sender.send(command).unwrap();
                                    doc! { "ok": 1.0, "cursor": {
                                        "id": 0_i64, "ns": format!("audit.{collection}"),
                                        "firstBatch": [{ "n": 7_i64 }],
                                    }}
                                },
                                "delete" => {
                                    sender.send(command).unwrap();
                                    doc! { "ok": 1.0, "n": 3_i32 }
                                },
                                _ => doc! { "ok": 1.0 },
                            };
                            if reply(&mut socket, request, opcode, response).await.is_err() {
                                break;
                            }
                        }
                    });
                },
                _ = tasks.join_next(), if !tasks.is_empty() => {}
            }
        }
    });
    Ok(Peer {
        url,
        commands,
        task,
    })
}

#[tokio::test]
async fn exact_counts_use_id_index_and_keep_cloned_collection_names() -> saysion::Result {
    let mut peer = peer().await?;
    let original = MongoDbStore::from_uri(&peer.url, "audit").await?;
    let renamed = original.clone().with_collection("custom_sessions");
    for (store, expected_name) in [
        (&renamed, "custom_sessions"),
        (&original, "saysion_sessions"),
    ] {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), store.count())
                .await
                .expect("count timed out")?,
            7
        );
        let command = tokio::time::timeout(Duration::from_secs(2), peer.commands.recv())
            .await
            .expect("command receive timed out")
            .unwrap();
        assert_eq!(command.get_str("aggregate").unwrap(), expected_name);
        assert_eq!(command.get_str("$db").unwrap(), "audit");
        assert_eq!(command.get_str("hint").unwrap(), "_id_");
        assert!(
            command.get_array("pipeline").unwrap().iter().any(|stage| {
                stage
                    .as_document()
                    .is_some_and(|doc| doc.contains_key("$group"))
            }),
            "count must remain an exact aggregation rather than metadata estimate"
        );
    }
    Ok(())
}

#[tokio::test]
async fn count_active_and_destroy_principal_except_emit_expected_mongodb_commands()
-> saysion::Result {
    let mut peer = peer().await?;
    let store = MongoDbStore::from_uri(&peer.url, "audit")
        .await?
        .with_collection("active_sessions");

    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(5),
            ActiveSessionStore::count_active(&store)
        )
        .await
        .expect("count_active timed out")?,
        7
    );
    let count_cmd = tokio::time::timeout(Duration::from_secs(2), peer.commands.recv())
        .await
        .expect("count_active command receive timed out")
        .unwrap();
    assert_eq!(count_cmd.get_str("aggregate").unwrap(), "active_sessions");
    assert!(
        !count_cmd.contains_key("hint"),
        "count_active must not force the _id_ hint over the expires_at TTL index"
    );
    let first_stage = count_cmd
        .get_array("pipeline")
        .unwrap()
        .first()
        .and_then(bson::Bson::as_document)
        .expect("$match stage");
    let or_clauses = first_stage
        .get_document("$match")
        .unwrap()
        .get_array("$or")
        .unwrap();
    assert_eq!(or_clauses.len(), 2);
    assert_eq!(
        or_clauses[0].as_document().unwrap(),
        &doc! { "expires_at": null }
    );
    assert!(
        or_clauses[1]
            .as_document()
            .unwrap()
            .get_document("expires_at")
            .unwrap()
            .get_datetime("$gte")
            .is_ok()
    );

    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(5),
            PrincipalSessionStore::destroy_principal_except(
                &store,
                "user:alice",
                "keep-session-id"
            )
        )
        .await
        .expect("destroy_principal_except timed out")?,
        3
    );
    let delete_cmd = tokio::time::timeout(Duration::from_secs(2), peer.commands.recv())
        .await
        .expect("delete command receive timed out")
        .unwrap();
    assert_eq!(delete_cmd.get_str("delete").unwrap(), "active_sessions");
    let spec = delete_cmd
        .get_array("deletes")
        .unwrap()
        .first()
        .and_then(bson::Bson::as_document)
        .expect("delete specification");
    assert_eq!(
        spec.get_document("q").unwrap(),
        &doc! { "principal": "user:alice", "session_id": { "$ne": "keep-session-id" } }
    );
    assert_eq!(
        spec.get_i32("limit")
            .or_else(|_| spec.get_i64("limit").map(|v| v as i32))
            .unwrap(),
        0
    );
    Ok(())
}
