use std::sync::{Arc, Mutex};

use saysion::{Session, SessionStore};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<String>>>);

impl Subscriber for Capture {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.is_event() && metadata.target().starts_with("saysion::")
    }

    fn event(&self, event: &Event<'_>) {
        let mut fields = String::new();
        event.record(
            &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                use std::fmt::Write;
                write!(&mut fields, "{}={value:?} ", field.name()).unwrap();
            },
        );
        self.0.lock().unwrap().push(fields);
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        unreachable!("only events are enabled")
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

/// Run on a current-thread runtime so the scoped subscriber follows every poll.
async fn assert_redacted(store: &impl SessionStore, backend: &str) -> saysion::Result {
    let capture = Capture::default();
    let _guard = tracing::subscriber::set_default(capture.clone());
    let mut session = Session::new();
    session.set_principal("private-account");
    session.insert("private-session-key", "confidential-profile-value")?;
    let id = session.id();
    let cookie = store.store_session(session).await?.unwrap();
    let mut loaded = store.load_session(cookie.clone()).await?.unwrap();
    loaded.expire_in(std::time::Duration::from_secs(600));
    store.touch_session(loaded).await?;
    let stale = store.load_session(cookie.clone()).await?.unwrap();
    let current = store.load_session(cookie.clone()).await?.unwrap();
    store.destroy_session(current).await?;
    assert!(store.store_session(stale).await.is_err());
    assert!(
        store
            .load_session("malformed-private-cookie".into())
            .await
            .is_err()
    );
    store.clear_store().await?;

    let events = capture.0.lock().unwrap();
    assert!(!events.is_empty());
    for event in events.iter() {
        for secret in [
            &id,
            &cookie,
            "private-account",
            "private-session-key",
            "confidential-profile-value",
            "malformed-private-cookie",
            "private-namespace",
        ] {
            assert!(!event.contains(secret), "sensitive data in a store event");
        }
    }
    for (operation, success) in [
        ("store", true),
        ("load", true),
        ("touch", true),
        ("destroy", true),
        ("store", false),
        ("load", false),
        ("clear", true),
    ] {
        assert!(
            events.iter().any(|event| {
                event.contains(&format!("backend={backend:?}"))
                    && event.contains(&format!("operation={operation:?}"))
                    && event.contains(&format!("success={success}"))
            }),
            "missing {backend} {operation} event with success={success}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn memory_events_redact_sessions_on_success_and_failure() -> saysion::Result {
    assert_redacted(&saysion::MemoryStore::new(), "memory").await
}

#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires Redis"]
async fn redis_events_redact_sessions_on_success_and_failure() -> saysion::Result {
    let url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".into());
    let store = saysion::RedisStore::from_url(&url)
        .await?
        .with_prefix(format!("private-namespace/{:016x}/", rand::random::<u64>()));
    assert_redacted(&store, "redis").await
}

#[cfg(feature = "mongodb")]
#[tokio::test]
#[ignore = "requires MongoDB"]
async fn mongodb_events_redact_sessions_on_success_and_failure() -> saysion::Result {
    let url = std::env::var("MONGODB_URL").unwrap_or_else(|_| "mongodb://127.0.0.1:27017".into());
    let client = mongodb::Client::with_uri_str(url).await?;
    let collection = format!("private-namespace-{:016x}", rand::random::<u64>());
    let store =
        saysion::MongoDbStore::new(client.clone(), "saysion_test").with_collection(&collection);
    store.initialize().await?;
    let result = assert_redacted(&store, "mongodb").await;
    client
        .database("saysion_test")
        .collection::<mongodb::bson::Document>(&collection)
        .drop()
        .await?;
    result
}
