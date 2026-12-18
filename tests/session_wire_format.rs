use std::collections::HashMap;

use saysion::Session;
use saysion::jiff::Timestamp;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct JsonWireSession {
    id: String,
    expiry: Option<Timestamp>,
    data: HashMap<String, serde_json::Value>,
    v: u8,
}

#[derive(Serialize, Deserialize)]
struct PostcardWireSession {
    id: String,
    expiry: Option<Timestamp>,
    data: HashMap<String, String>,
    principal: Option<String>,
}

#[test]
fn revision_bookkeeping_preserves_json_and_postcard_wire_formats() -> saysion::Result {
    for expected_expiry in [
        None,
        Some(Timestamp::from_nanosecond(1_700_000_000_123_456_789)?),
    ] {
        let mut session = Session::new();
        if let Some(ts) = expected_expiry {
            session.set_expiry(ts);
        }
        session.insert("value", 42_u64)?;
        assert!(session.data_changed());

        let json = serde_json::to_string(&session)?;
        let wire_json: JsonWireSession = serde_json::from_str(&json)?;
        assert_eq!(wire_json.v, 2);
        assert_eq!(wire_json.expiry, expected_expiry);
        assert_eq!(wire_json.data.get("value"), Some(&serde_json::json!(42)));
        let loaded: Session = serde_json::from_str(&serde_json::to_string(&wire_json)?)?;
        assert!(!loaded.data_changed());
        assert_eq!(loaded.expiry(), expected_expiry);
        assert_eq!(loaded.get::<u64>("value"), Some(42));

        let bytes = postcard::to_stdvec(&session)?;
        let wire_postcard: PostcardWireSession = postcard::from_bytes(&bytes)?;
        assert_eq!(wire_postcard.expiry, expected_expiry);
        assert_eq!(
            wire_postcard.data.get("value").map(String::as_str),
            Some("42")
        );
        let loaded: Session = postcard::from_bytes(&postcard::to_stdvec(&wire_postcard)?)?;
        assert_eq!(loaded.id(), session.id());
        assert_eq!(loaded.expiry(), expected_expiry);
        assert_eq!(loaded.get::<u64>("value"), Some(42));
        assert!(!loaded.data_changed());
    }
    Ok(())
}
