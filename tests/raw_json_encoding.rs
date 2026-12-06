use saysion::Session;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Profile {
    name: String,
    roles: Vec<String>,
}

#[test]
fn json_encoding_embeds_nested_values_without_double_escaping() -> saysion::Result {
    let mut session = Session::new();
    let profile = Profile {
        name: "alice".to_owned(),
        roles: vec!["admin".to_owned(), "editor".to_owned()],
    };
    session.insert("profile", &profile)?;
    session.insert("count", 42_u64)?;

    let json = serde_json::to_string(&session)?;
    assert!(
        json.contains(r#""profile":{"name":"alice","roles":["admin","editor"]}"#),
        "nested JSON should be embedded verbatim without escaped quotes: {json}"
    );
    assert!(
        !json.contains(r#"\"name\""#),
        "inner JSON quotes must not be double-escaped: {json}"
    );

    let decoded: Session = serde_json::from_str(&json)?;
    assert_eq!(decoded.get::<Profile>("profile"), Some(profile));
    assert_eq!(decoded.get::<u64>("count"), Some(42));
    assert_eq!(
        decoded.get_raw("profile").as_deref(),
        Some(r#"{"name":"alice","roles":["admin","editor"]}"#)
    );

    // Postcard binary serialization must also roundtrip cleanly.
    let bytes = postcard::to_stdvec(&session)?;
    let from_postcard: Session = postcard::from_bytes(&bytes)?;
    assert_eq!(
        from_postcard.get::<Profile>("profile"),
        session.get::<Profile>("profile")
    );
    assert_eq!(from_postcard.get::<u64>("count"), Some(42));
    Ok(())
}

#[test]
fn snapshot_json_and_postcard_match_session_wire_format() -> saysion::Result {
    let mut session = Session::new();
    session.insert(
        "nested",
        serde_json::json!({ "ok": true, "items": [1, 2, 3] }),
    )?;
    let expected_json = serde_json::to_string(&session)?;
    let expected_postcard = postcard::to_stdvec(&session)?;

    let save = session.prepare_save()?;
    assert_eq!(save.session().to_json()?, expected_json);
    assert_eq!(save.session().to_postcard()?, expected_postcard);
    let raw_nested = save.session().get_raw("nested").unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(raw_nested)?,
        serde_json::json!({ "ok": true, "items": [1, 2, 3] })
    );
    Ok(())
}

#[test]
fn legacy_v1_json_sessions_migrate_transparently_and_upgrade_on_resave() -> saysion::Result {
    let legacy = serde_json::json!({
        "id": "legacy-session-id",
        "expiry": null,
        "data": {
            "count": "42",
            "name": "\"alice\"",
            "profile": "{\"name\":\"alice\",\"roles\":[\"admin\",\"editor\"]}"
        }
    })
    .to_string();

    let loaded: Session = serde_json::from_str(&legacy)?;
    assert_eq!(loaded.id(), "legacy-session-id");
    assert_eq!(loaded.get::<u64>("count"), Some(42));
    assert_eq!(loaded.get::<String>("name").as_deref(), Some("alice"));
    assert_eq!(
        loaded.get::<Profile>("profile"),
        Some(Profile {
            name: "alice".to_owned(),
            roles: vec!["admin".to_owned(), "editor".to_owned()],
        })
    );

    // Re-serializing upgrades the record to v2 without double-escaping.
    let upgraded = serde_json::to_string(&loaded)?;
    assert!(upgraded.contains(r#""v":2"#));
    assert!(upgraded.contains(r#""count":42"#));
    assert!(upgraded.contains(r#""name":"alice""#));
    assert!(!upgraded.contains(r#"\"roles\""#));

    // Unknown future versions must be rejected instead of silently misread.
    let future = serde_json::json!({
        "id": "future-session-id",
        "expiry": null,
        "data": { "count": 42 },
        "v": 99
    })
    .to_string();
    assert!(serde_json::from_str::<Session>(&future).is_err());
    Ok(())
}
