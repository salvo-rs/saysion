use std::collections::HashMap;
use std::convert::TryFrom;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, RwLock};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use jiff::Timestamp;
use rand::Rng;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

const SERVER_COOKIE_BYTES: usize = 64;
const SERVER_COOKIE_ENCODED_LEN: usize = SERVER_COOKIE_BYTES.div_ceil(3) * 4;

#[cfg(test)]
thread_local! {
    pub(crate) static SNAPSHOT_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static IDENTITY_GENERATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// A validated JSON value stored without double-escaping.
///
/// In human-readable formats (such as JSON for Redis, MongoDB, and SQLx
/// backends), this serializes directly via `serde_json::value::RawValue` so
/// nested objects/arrays are embedded verbatim without escaping inner quotes.
/// In non-human-readable formats (such as `postcard` for client cookies), it
/// serializes as a raw JSON string slice.
#[derive(Debug, Clone)]
pub(crate) struct RawJson(Arc<serde_json::value::RawValue>);

impl PartialEq for RawJson {
    fn eq(&self, other: &Self) -> bool {
        self.0.get() == other.0.get()
    }
}

impl Eq for RawJson {}

impl RawJson {
    pub(crate) fn from_string(value: String) -> Result<Self, serde_json::Error> {
        serde_json::value::RawValue::from_string(value).map(|raw| Self(raw.into()))
    }

    pub(crate) fn as_str(&self) -> &str {
        self.0.get()
    }
}

impl Serialize for RawJson {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            self.0.serialize(serializer)
        } else {
            serializer.serialize_str(self.0.get())
        }
    }
}

impl<'de> Deserialize<'de> for RawJson {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        if deserializer.is_human_readable() {
            let raw = Box::<serde_json::value::RawValue>::deserialize(deserializer)?;
            Ok(Self(raw.into()))
        } else {
            let s = String::deserialize(deserializer)?;
            let raw =
                serde_json::value::RawValue::from_string(s).map_err(serde::de::Error::custom)?;
            Ok(Self(raw.into()))
        }
    }
}

// Identity, expiry, values and outgoing cookies belong to the same revision.
// Readers borrow under the data lock or take an owned snapshot.
#[derive(Default, Debug)]
struct SessionData {
    id: Option<String>,
    expiry: Option<Timestamp>,
    // Lazily generated for a fresh session. Rotation replaces it in place.
    initial_identity: OnceLock<(String, String)>,
    values: Arc<HashMap<String, RawJson>>,
    principal: Option<String>,
    cookie: OutgoingCookie,
    cookie_generation: u64,
    rotation_from: Option<String>,
    revision: u64,
    persisted_revision: u64,
    active_saves: usize,
    overlapping_saves: bool,
    uncertain_save: bool,
}

#[derive(Debug, Clone)]
struct CapturedWrite {
    target_id: String,
    rotation_from: Option<String>,
    cookie_generation: u64,
    cookie: OutgoingCookie,
}

/// Consolidated shared state for a session and its request-local clones.
///
/// Keeping all shared synchronization in one `Arc` avoids separate heap
/// allocations per active session, while `OnceLock` on [`Session`] avoids all
/// heap allocations and CSPRNG work on untouched anonymous sessions.
#[derive(Default)]
pub(crate) struct SessionShared {
    data: RwLock<SessionData>,
    persisted_id: RwLock<Option<String>>,
    creation_claimed: AtomicBool,
    pub(crate) destroy: AtomicBool,
    lifecycle: crate::session_lifecycle::Lifecycle,
}

impl SessionShared {
    pub(crate) fn current_id_owned(&self) -> String {
        self.data
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .current_id()
            .to_owned()
    }
}

impl SessionData {
    fn initial_pair(&self) -> &(String, String) {
        self.initial_identity.get_or_init(generate_server_identity)
    }

    fn current_id(&self) -> &str {
        self.id.as_deref().unwrap_or_else(|| &self.initial_pair().1)
    }

    fn capture_write(&self, target_id: &str) -> CapturedWrite {
        CapturedWrite {
            target_id: target_id.to_owned(),
            rotation_from: self.rotation_from.clone(),
            cookie_generation: self.cookie_generation,
            // A sibling can rotate before the store acknowledges this write.
            // Keep the matching cookie on the save, never in a history list.
            cookie: match &self.cookie {
                OutgoingCookie::InitialPending => {
                    OutgoingCookie::Explicit(self.initial_pair().0.clone())
                }
                other => other.clone(),
            },
        }
    }
}

#[derive(Default, Debug, Clone)]
enum OutgoingCookie {
    #[default]
    None,
    InitialPending,
    Explicit(String),
}

const JSON_FORMAT_VERSION: u8 = 2;

// Borrow exactly the persisted fields while their data revision is locked.
// JSON embeds a trailing `"v": 2` discriminator (after `"data"` so SQLx/Redis
// prefix-based `touch_session` fast paths remain intact) to distinguish native
// JSON values from legacy v1 string-encoded values; binary formats such as
// postcard keep the 3-field `(id, expiry, data)` wire layout.
struct WireSession<'a> {
    id: &'a str,
    expiry: Option<Timestamp>,
    data: &'a HashMap<String, RawJson>,
    principal: Option<&'a str>,
}

pub(crate) fn serialize_wire_session<S: Serializer>(
    id: &str,
    expiry: Option<Timestamp>,
    data: &HashMap<String, RawJson>,
    principal: Option<&str>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    WireSession {
        id,
        expiry,
        data,
        principal,
    }
    .serialize(serializer)
}

impl Serialize for WireSession<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        if serializer.is_human_readable() {
            let len = if self.principal.is_some() { 5 } else { 4 };
            let mut state = serializer.serialize_struct("Session", len)?;
            state.serialize_field("id", self.id)?;
            state.serialize_field("expiry", &self.expiry)?;
            state.serialize_field("data", self.data)?;
            state.serialize_field("v", &JSON_FORMAT_VERSION)?;
            if let Some(principal) = self.principal {
                state.serialize_field("principal", principal)?;
            }
            state.end()
        } else {
            let mut state = serializer.serialize_struct("Session", 4)?;
            state.serialize_field("id", self.id)?;
            state.serialize_field("expiry", &self.expiry)?;
            state.serialize_field("data", self.data)?;
            state.serialize_field("principal", &self.principal)?;
            state.end()
        }
    }
}

#[derive(Deserialize)]
struct OwnedJsonWireSession {
    id: String,
    expiry: Option<Timestamp>,
    data: HashMap<String, RawJson>,
    #[serde(default)]
    v: Option<u8>,
    #[serde(default)]
    principal: Option<String>,
}

#[derive(Deserialize)]
struct OwnedBinaryWireSession {
    id: String,
    expiry: Option<Timestamp>,
    data: HashMap<String, RawJson>,
    principal: Option<String>,
}

#[derive(Deserialize)]
struct LegacyBinaryWireSession {
    id: String,
    expiry: Option<Timestamp>,
    data: HashMap<String, RawJson>,
}

struct DecodedWireParts {
    id: String,
    expiry: Option<Timestamp>,
    data: HashMap<String, RawJson>,
    principal: Option<String>,
}

fn decode_owned_json_wire<E: serde::de::Error>(
    wire: OwnedJsonWireSession,
) -> Result<DecodedWireParts, E> {
    let data = match wire.v {
        Some(JSON_FORMAT_VERSION) => wire.data,
        None => {
            // Legacy v1 JSON stored every value as a JSON-encoded string
            // (e.g. `"42"`, `"\"alice\""`). Decode one string layer so
            // existing Redis/MongoDB/SQLx sessions migrate transparently.
            let mut migrated = HashMap::with_capacity(wire.data.len());
            for (key, raw) in wire.data {
                let inner: String = serde_json::from_str(raw.as_str()).map_err(E::custom)?;
                let value = RawJson::from_string(inner).map_err(E::custom)?;
                migrated.insert(key, value);
            }
            migrated
        }
        Some(version) => {
            return Err(E::custom(format!(
                "unsupported session JSON format version {version}"
            )));
        }
    };
    Ok(DecodedWireParts {
        id: wire.id,
        expiry: wire.expiry,
        data,
        principal: wire.principal,
    })
}

#[cfg(any(
    test,
    feature = "redis",
    feature = "mongodb",
    feature = "sqlx-postgres",
    feature = "sqlx-sqlite",
    feature = "sqlx-mysql"
))]
pub(crate) fn snapshot_from_json_str(
    json: &str,
) -> Result<crate::SessionSnapshot, serde_json::Error> {
    let wire: OwnedJsonWireSession = serde_json::from_str(json)?;
    let parts = decode_owned_json_wire(wire)?;
    Ok(crate::SessionSnapshot::new(
        parts.id,
        parts.expiry,
        parts.principal,
        Arc::new(parts.data),
    ))
}

/// One captured save's acknowledgement and cancellation bookkeeping.
///
/// Data and this state share a lock. Once saves overlap, callback order cannot
/// identify the last backend write, so the entire cohort stays dirty. A later
/// standalone confirmed save can acknowledge its snapshot normally.
pub(crate) struct SaveRevision {
    shared: Option<Arc<SessionShared>>,
    revision: u64,
}

impl std::fmt::Debug for SaveRevision {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SaveRevision").finish_non_exhaustive()
    }
}

impl SaveRevision {
    fn capture(shared: &Arc<SessionShared>, data: &mut SessionData) -> Self {
        if data.active_saves == 0 {
            data.overlapping_saves = false;
        } else {
            data.overlapping_saves = true;
            data.uncertain_save = true;
        }
        data.active_saves += 1;
        Self {
            shared: Some(shared.clone()),
            revision: data.revision,
        }
    }

    fn acknowledge(mut self) {
        let shared = self.shared.take().expect("save revision already completed");
        let mut data = shared
            .data
            .write()
            .unwrap_or_else(|error| error.into_inner());
        if data.overlapping_saves {
            data.uncertain_save = true;
        } else {
            data.persisted_revision = self.revision;
            data.uncertain_save = false;
        }
        data.active_saves -= 1;
    }
}

impl Drop for SaveRevision {
    fn drop(&mut self) {
        if let Some(shared) = self.shared.take() {
            // A failed/cancelled save may have reached the backend. Do not
            // acknowledge it, and never strand the cohort's active count.
            let mut data = shared
                .data
                .write()
                .unwrap_or_else(|error| error.into_inner());
            data.uncertain_save = true;
            data.active_saves -= 1;
        }
    }
}

#[derive(Debug)]
pub(crate) struct PersistenceAttempt {
    pub(crate) origin: Option<String>,
}

/// # The main session type.
///
/// ## Lazy Initialization and Cloning
///
/// Constructing a fresh `Session::new()` (or `Session::default()`) performs
/// zero heap allocations and zero random-number generation until an ID,
/// outgoing cookie, clone, or mutation is actually needed. Untouched anonymous
/// requests therefore pay no heap or cryptographic cost.
///
/// The `cookie_value` field is not cloned or serialized, and it can
/// only be read through `into_cookie_value`. The intent of this field
/// is that it is set either by initialization or by a session store,
/// and read exactly once in order to set the cookie value.
///
/// ## Change tracking
///
/// Built-in stores acknowledge only the data snapshot they successfully saved.
/// Changes made through a request-local clone while a save awaits I/O remain
/// dirty. [`Session::reset_data_changed`] explicitly acknowledges the current
/// data and must not be used to acknowledge an older asynchronous save.
/// Overlapping or unconfirmed saves conservatively keep their shared data
/// dirty until a later standalone save succeeds (or the caller explicitly
/// resets change tracking).
///
/// ### Change tracking example
/// ```rust
/// # use saysion::Session;
/// # #[tokio::main]
/// # async fn main() -> saysion::Result {
/// let mut session = Session::new();
/// assert!(!session.data_changed());
///
/// session.insert("key", 1)?;
/// assert!(session.data_changed());
///
/// session.reset_data_changed();
/// assert_eq!(session.get::<usize>("key").unwrap(), 1);
/// assert!(!session.data_changed());
///
/// session.insert("key", 2)?;
/// assert!(session.data_changed());
/// assert_eq!(session.get::<usize>("key").unwrap(), 2);
///
/// session.insert("key", 1)?;
/// assert!(
///     session.data_changed(),
///     "reverting the data still counts as a change"
/// );
///
/// session.reset_data_changed();
/// assert!(!session.data_changed());
/// session.remove("nonexistent key");
/// assert!(!session.data_changed());
/// session.remove("key");
/// assert!(session.data_changed());
/// # Ok(()) }
/// ```
pub struct Session {
    unshared_id: Option<String>,
    unshared_expiry: Option<Timestamp>,
    unshared_principal: Option<String>,
    unshared_cookie: OutgoingCookie,
    unshared_metadata_changed: AtomicBool,
    shared: OnceLock<Arc<SessionShared>>,
    captured_write: std::sync::Mutex<Option<CapturedWrite>>,
    owns_cookie: bool,
    fresh: bool,
}

impl Serialize for Session {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if self.shared.get().is_none()
            && let Some(id) = &self.unshared_id
        {
            return WireSession {
                id,
                expiry: self.unshared_expiry,
                data: &HashMap::new(),
                principal: self.unshared_principal.as_deref(),
            }
            .serialize(serializer);
        }
        let data = self
            .shared()
            .data
            .read()
            .unwrap_or_else(|error| error.into_inner());
        WireSession {
            id: data.current_id(),
            expiry: data.expiry,
            data: &data.values,
            principal: data.principal.as_deref(),
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Session {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let parts = if deserializer.is_human_readable() {
            let wire = OwnedJsonWireSession::deserialize(deserializer)?;
            decode_owned_json_wire(wire)?
        } else {
            let wire = OwnedBinaryWireSession::deserialize(deserializer)?;
            DecodedWireParts {
                id: wire.id,
                expiry: wire.expiry,
                data: wire.data,
                principal: wire.principal,
            }
        };
        Ok(Self::from_wire_parts(
            parts.id,
            parts.expiry,
            parts.data,
            parts.principal,
        ))
    }
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Formatting must not block if the caller already holds a data lock.
        let expiry = match self.shared.get() {
            Some(shared) => shared.data.try_read().ok().and_then(|data| data.expiry),
            None => self.unshared_expiry,
        };
        f.debug_struct("Session")
            .field("expiry", &expiry)
            .field("destroyed", &self.is_destroyed())
            .finish_non_exhaustive()
    }
}

impl Clone for Session {
    fn clone(&self) -> Self {
        let shared_arc = Arc::clone(self.shared());
        let shared = OnceLock::new();
        let _ = shared.set(shared_arc);
        Self {
            unshared_id: None,
            unshared_expiry: None,
            unshared_principal: None,
            unshared_cookie: OutgoingCookie::None,
            unshared_metadata_changed: AtomicBool::new(false),
            shared,
            captured_write: std::sync::Mutex::new(None),
            owns_cookie: false,
            fresh: self.fresh,
        }
    }
}

impl Default for Session {
    fn default() -> Self {
        Self::new()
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
pub(crate) struct SerializedJson {
    pub(crate) id: String,
    pub(crate) expiry: Option<Timestamp>,
    pub(crate) principal: Option<String>,
    pub(crate) json: String,
    pub(crate) revision: SaveRevision,
}

#[cfg(feature = "redis")]
impl SerializedJson {
    pub(crate) fn expires_in(&self) -> Option<std::time::Duration> {
        expires_in_from(self.expiry)
    }
}

pub(crate) struct PreparedTouch {
    pub(crate) id: String,
    pub(crate) expiry: Option<Timestamp>,
    pub(crate) origin: Option<String>,
}

#[cfg(feature = "redis")]
impl PreparedTouch {
    pub(crate) fn expires_in(&self) -> Option<std::time::Duration> {
        expires_in_from(self.expiry)
    }
}

fn expires_in_from(expiry: Option<Timestamp>) -> Option<std::time::Duration> {
    let dur = expiry?.duration_since(Timestamp::now());
    if dur.is_negative() {
        None
    } else {
        std::time::Duration::try_from(dur).ok()
    }
}

/// Generates a 64-byte server cookie value and its BLAKE3 session ID using a
/// stack buffer, avoiding heap buffer allocation and Base64 re-decoding.
fn generate_server_identity() -> (String, String) {
    #[cfg(test)]
    IDENTITY_GENERATIONS.with(|count| count.set(count.get() + 1));
    let mut raw_bytes = [0u8; SERVER_COOKIE_BYTES];
    let raw = crate::cookie_store::ZeroizeSlice(&mut raw_bytes);
    rand::rng().fill_bytes(raw.0);
    let cookie_value = BASE64_STANDARD.encode(&*raw.0);
    let hash = blake3::hash(raw.0);
    drop(raw);
    let id = BASE64_STANDARD.encode(hash.as_bytes());
    (cookie_value, id)
}

impl Session {
    fn from_wire_parts(
        id: String,
        expiry: Option<Timestamp>,
        data: HashMap<String, RawJson>,
        principal: Option<String>,
    ) -> Self {
        let shared = OnceLock::new();
        if !data.is_empty() || principal.is_some() {
            let _ = shared.set(Arc::new(SessionShared {
                data: RwLock::new(SessionData {
                    id: Some(id.clone()),
                    expiry,
                    values: Arc::new(data),
                    principal: principal.clone(),
                    ..SessionData::default()
                }),
                ..SessionShared::default()
            }));
        }
        Self {
            unshared_id: Some(id),
            unshared_expiry: expiry,
            unshared_principal: principal,
            unshared_cookie: OutgoingCookie::None,
            unshared_metadata_changed: AtomicBool::new(false),
            shared,
            captured_write: std::sync::Mutex::new(None),
            owns_cookie: true,
            fresh: false,
        }
    }

    /// Decode a postcard-encoded cookie session, accepting both the current
    /// 4-field `(id, expiry, data, Option<principal>)` layout and the legacy
    /// 3-field `(id, expiry, data)` layout while rejecting trailing bytes.
    pub(crate) fn decode_postcard_slice(bytes: &[u8]) -> Result<Self, postcard::Error> {
        match postcard::take_from_bytes::<OwnedBinaryWireSession>(bytes) {
            Ok((wire, [])) => Ok(Self::from_wire_parts(
                wire.id,
                wire.expiry,
                wire.data,
                wire.principal,
            )),
            Ok(_) => Err(postcard::Error::DeserializeBadEncoding),
            Err(postcard::Error::DeserializeUnexpectedEnd) => {
                let (wire, rest) = postcard::take_from_bytes::<LegacyBinaryWireSession>(bytes)?;
                if !rest.is_empty() {
                    return Err(postcard::Error::DeserializeBadEncoding);
                }
                Ok(Self::from_wire_parts(wire.id, wire.expiry, wire.data, None))
            }
            Err(error) => Err(error),
        }
    }

    fn shared(&self) -> &Arc<SessionShared> {
        self.shared.get_or_init(|| {
            let initial_revision =
                u64::from(self.unshared_metadata_changed.load(Ordering::Acquire));
            Arc::new(SessionShared {
                data: RwLock::new(SessionData {
                    id: self.unshared_id.clone(),
                    expiry: self.unshared_expiry,
                    principal: self.unshared_principal.clone(),
                    cookie: self.unshared_cookie.clone(),
                    revision: initial_revision,
                    ..SessionData::default()
                }),
                ..SessionShared::default()
            })
        })
    }

    fn record_captured_write(&self, target_id: &str, data: &SessionData) {
        *self
            .captured_write
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some(data.capture_write(target_id));
    }

    fn record_captured_write_if_absent(&self) {
        // Match the data -> captured_write lock order of record_captured_write.
        let data = self
            .shared()
            .data
            .read()
            .unwrap_or_else(|error| error.into_inner());
        self.captured_write
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get_or_insert_with(|| data.capture_write(data.current_id()));
    }

    /// An independent persistence snapshot; request-local clones remain shared.
    pub(crate) fn snapshot(&self) -> Self {
        #[cfg(test)]
        SNAPSHOT_CALLS.with(|calls| calls.set(calls.get() + 1));
        let (id, expiry, principal, values) = {
            let data = self
                .shared()
                .data
                .read()
                .unwrap_or_else(|error| error.into_inner());
            (
                data.current_id().to_owned(),
                data.expiry,
                data.principal.clone(),
                Arc::clone(&data.values),
            )
        };
        self.snapshot_values_with(id, expiry, principal, values)
    }

    fn snapshot_values_with(
        &self,
        id: String,
        expiry: Option<Timestamp>,
        principal: Option<String>,
        values: Arc<HashMap<String, RawJson>>,
    ) -> Self {
        let destroyed = self.is_destroyed();
        let shared = OnceLock::new();
        if !values.is_empty() || principal.is_some() || destroyed {
            let _ = shared.set(Arc::new(SessionShared {
                data: RwLock::new(SessionData {
                    id: Some(id.clone()),
                    expiry,
                    values,
                    principal: principal.clone(),
                    ..SessionData::default()
                }),
                destroy: AtomicBool::new(destroyed),
                ..SessionShared::default()
            }));
        }
        Self {
            unshared_id: Some(id),
            unshared_expiry: expiry,
            unshared_principal: principal,
            unshared_cookie: OutgoingCookie::None,
            unshared_metadata_changed: AtomicBool::new(false),
            shared,
            captured_write: std::sync::Mutex::new(None),
            owns_cookie: true,
            fresh: false,
        }
    }

    /// Capture data and a tracked revision before starting I/O.
    pub(crate) fn persistence_snapshot(&self) -> (Self, SaveRevision) {
        let shared = self.shared();
        let mut data = shared
            .data
            .write()
            .unwrap_or_else(|error| error.into_inner());
        let id = data.current_id().to_owned();
        let expiry = data.expiry;
        let principal = data.principal.clone();
        let values = Arc::clone(&data.values);
        let revision = SaveRevision::capture(shared, &mut data);
        self.record_captured_write(&id, &data);
        drop(data);
        (
            self.snapshot_values_with(id, expiry, principal, values),
            revision,
        )
    }

    fn serialize_with<T, E>(
        &self,
        encode: impl FnOnce(&WireSession<'_>) -> Result<T, E>,
    ) -> Result<(T, SaveRevision), E> {
        let shared = self.shared();
        let mut data = shared
            .data
            .write()
            .unwrap_or_else(|error| error.into_inner());
        let id = data.current_id();
        let expiry = data.expiry;
        let wire = WireSession {
            id,
            expiry,
            data: &data.values,
            principal: data.principal.as_deref(),
        };
        let payload = encode(&wire)?;
        let revision = SaveRevision::capture(shared, &mut data);
        self.record_captured_write(data.current_id(), &data);
        Ok((payload, revision))
    }

    #[cfg(any(
        test,
        feature = "redis",
        feature = "mongodb",
        feature = "sqlx-postgres",
        feature = "sqlx-sqlite",
        feature = "sqlx-mysql"
    ))]
    pub(crate) fn serialize_json(&self) -> Result<SerializedJson, serde_json::Error> {
        let ((id, expiry, principal, json), revision) = self.serialize_with(|wire| {
            let json = serde_json::to_string(wire)?;
            Ok((
                wire.id.to_owned(),
                wire.expiry,
                wire.principal.map(str::to_owned),
                json,
            ))
        })?;
        Ok(SerializedJson {
            id,
            expiry,
            principal,
            json,
            revision,
        })
    }

    pub(crate) fn serialize_postcard(&self) -> Result<(Vec<u8>, SaveRevision), postcard::Error> {
        self.serialize_with(|wire| postcard::to_stdvec(wire))
    }

    /// Encode one bounded data snapshot together with its revision. Borrowing
    /// the values under their lock avoids cloning an oversized map before the
    /// serializer can reject it. The wire fields match Session's representation.
    pub(crate) fn serialize_bounded<'buffer>(
        &self,
        buffer: &'buffer mut [u8],
    ) -> Result<(&'buffer mut [u8], SaveRevision), postcard::Error> {
        self.serialize_bounded_clamped(buffer, None)
    }

    /// Encode one bounded snapshot, clamping its expiry to `max_expiry` when set.
    ///
    /// If serialization fails (for example `SerializeBufferFull`), the session's
    /// live expiry and revision remain unchanged.
    pub(crate) fn serialize_bounded_clamped<'buffer>(
        &self,
        buffer: &'buffer mut [u8],
        max_expiry: Option<Timestamp>,
    ) -> Result<(&'buffer mut [u8], SaveRevision), postcard::Error> {
        let shared = self.shared();
        let mut data = shared
            .data
            .write()
            .unwrap_or_else(|error| error.into_inner());
        let effective_expiry = match (data.expiry, max_expiry) {
            (Some(current), Some(limit)) => Some(current.min(limit)),
            (None, Some(limit)) => Some(limit),
            (current, None) => current,
        };
        let target_id = data.current_id().to_owned();
        let payload = {
            let wire = WireSession {
                id: &target_id,
                expiry: effective_expiry,
                data: &data.values,
                principal: data.principal.as_deref(),
            };
            postcard::to_slice(&wire, buffer)?
        };
        if data.expiry != effective_expiry {
            data.expiry = effective_expiry;
            data.revision = data.revision.wrapping_add(1);
        }
        let revision = SaveRevision::capture(shared, &mut data);
        self.record_captured_write(&target_id, &data);
        Ok((payload, revision))
    }

    /// Acknowledge only the data represented by a successfully saved snapshot.
    pub(crate) fn acknowledge_revision(&self, revision: SaveRevision) {
        revision.acknowledge();
        self.unshared_metadata_changed
            .store(false, Ordering::Release);
    }

    pub(crate) fn persistence_origin(&self) -> crate::Result<Option<String>> {
        self.checked_origin(false)
    }

    fn checked_origin(&self, deleting: bool) -> crate::Result<Option<String>> {
        let shared = self.shared();
        let origin = shared
            .persisted_id
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        if origin.is_none()
            && (!self.fresh || (!deleting && shared.creation_claimed.load(Ordering::SeqCst)))
        {
            return Err(crate::SessionConflict.into());
        }
        if let Some(id) = origin.as_deref() {
            let captured = self
                .captured_write
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .clone();
            let current_id = match &captured {
                Some(c) => c.target_id.clone(),
                None => self.id(),
            };
            if id != current_id {
                let rotation_from = match captured {
                    Some(c) => c.rotation_from,
                    None => shared
                        .data
                        .read()
                        .unwrap_or_else(|error| error.into_inner())
                        .rotation_from
                        .clone(),
                };
                if rotation_from.as_deref() != Some(id) {
                    return Err(crate::SessionConflict.into());
                }
            }
        }
        Ok(origin)
    }

    pub(crate) fn prepare_touch(&self) -> crate::Result<Option<PreparedTouch>> {
        if self.is_destroyed() {
            return Err(crate::SessionConflict.into());
        }
        let shared = self.shared();
        let data = shared
            .data
            .read()
            .unwrap_or_else(|error| error.into_inner());
        let origin = shared
            .persisted_id
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        let current_id = data.current_id().to_owned();
        if origin.is_none() && (!self.fresh || shared.creation_claimed.load(Ordering::Acquire)) {
            return Err(crate::SessionConflict.into());
        }
        if origin.as_deref() != Some(current_id.as_str()) {
            if let Some(id) = origin.as_deref()
                && data.rotation_from.as_deref() != Some(id)
            {
                return Err(crate::SessionConflict.into());
            }
            return Ok(None);
        }
        let expiry = data.expiry;
        self.record_captured_write(&current_id, &data);
        Ok(Some(PreparedTouch {
            id: current_id,
            expiry,
            origin,
        }))
    }

    pub(crate) fn mark_persisted(&self) {
        let shared = self.shared();
        let captured = self
            .captured_write
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        let mut data = shared
            .data
            .write()
            .unwrap_or_else(|error| error.into_inner());
        let (target_id, captured_rotation_from) = match captured {
            Some(c) => (c.target_id, c.rotation_from),
            None => (data.current_id().to_owned(), data.rotation_from.clone()),
        };
        let mut origin = shared
            .persisted_id
            .write()
            .unwrap_or_else(|error| error.into_inner());
        // Never let a late update completion roll back a rotated identity.
        if origin.is_none() || captured_rotation_from.as_deref() == origin.as_deref() {
            *origin = Some(target_id.clone());
        }
        // If a sibling clone rotated while this write was in flight, record
        // this confirmed target as the pending rotation's persisted origin.
        if data.current_id() != target_id && origin.as_deref() == Some(target_id.as_str()) {
            data.rotation_from = Some(target_id);
        }
    }

    pub(crate) fn persistence_attempt(&self) -> crate::Result<PersistenceAttempt> {
        if self.is_destroyed() {
            return Err(crate::SessionConflict.into());
        }
        let attempt = PersistenceAttempt {
            origin: self.persistence_origin()?,
        };
        if attempt.origin.is_none() {
            self.shared()
                .creation_claimed
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .map_err(|_| crate::SessionConflict)?;
            // Pair SeqCst with begin_delete(): if destruction raced with
            // claiming creation, either begin_delete observes creation_claimed
            // or we abort before issuing a write attempt.
            if self.is_destroyed() {
                return Err(crate::SessionConflict.into());
            }
            // Never return creation authority after starting a write: a failed
            // or cancelled network future may already have created the record.
            // Only a confirmed successful save publishes a persisted identity.
        }
        self.record_captured_write_if_absent();
        Ok(attempt)
    }

    pub(crate) fn mark_loaded(self) -> Self {
        self.mark_persisted();
        self
    }

    // Capture the target and revision together, including any local payload
    // checks, before consuming a fresh lineage's only insert attempt. Remote
    // writes may outlive their future and require conservative cancellation.
    pub(crate) async fn begin_store_write<T>(
        &self,
        can_outlive_future: bool,
        capture: impl FnOnce(&Self) -> crate::Result<T>,
    ) -> crate::Result<(T, Option<String>, crate::SessionWriteGuard)> {
        if self.is_destroyed() {
            return Err(crate::SessionConflict.into());
        }
        let captured = capture(self)?;
        let origin = self.persistence_attempt()?.origin;
        let write = self
            .begin_backend_write(&origin, can_outlive_future)
            .await?;
        Ok((captured, origin, write))
    }

    pub(crate) async fn begin_backend_write(
        &self,
        origin: &Option<String>,
        can_outlive_future: bool,
    ) -> crate::Result<crate::SessionWriteGuard> {
        self.begin_guarded_write(origin, None, can_outlive_future)
            .await
    }

    pub(crate) async fn begin_guarded_write(
        &self,
        origin: &Option<String>,
        receipt: Option<Arc<()>>,
        can_outlive_future: bool,
    ) -> crate::Result<crate::SessionWriteGuard> {
        let captured_id = self
            .captured_write
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .as_ref()
            .map(|c| c.target_id.clone());
        let target_id = captured_id.unwrap_or_else(|| self.id());
        let can_create = origin.as_deref() != Some(target_id.as_str());
        let shared = Arc::clone(self.shared());
        shared
            .lifecycle
            .write(
                Arc::clone(&shared),
                receipt,
                can_create && can_outlive_future,
                || {
                    if origin.is_some() && self.persistence_origin()? != *origin {
                        return Err(crate::SessionConflict.into());
                    }
                    Ok(())
                },
            )
            .await
    }

    /// Prepare an immutable snapshot for a server-side store write.
    ///
    /// The returned [`crate::SessionSave`] owns this session and captures its
    /// data before I/O. A fresh session's creation authority is consumed here:
    /// dropping the save after a failed or cancelled write does not restore it,
    /// since the backend may already have committed the record.
    ///
    /// Loaded sessions require a conditional update. Rotations require removing
    /// the source and inserting the replacement atomically when supported by
    /// the backend. See [`crate::SessionSave::origin`].
    pub fn prepare_save(self) -> crate::Result<crate::SessionSave> {
        crate::SessionSave::new(self)
    }

    pub(crate) fn immutable_snapshot(&self) -> (crate::SessionSnapshot, SaveRevision) {
        let shared = self.shared();
        let mut data = shared
            .data
            .write()
            .unwrap_or_else(|error| error.into_inner());
        let id = data.current_id().to_owned();
        let expiry = data.expiry;
        let principal = data.principal.clone();
        let snapshot =
            crate::SessionSnapshot::new(id.clone(), expiry, principal, Arc::clone(&data.values));
        let revision = SaveRevision::capture(shared, &mut data);
        self.record_captured_write(&id, &data);
        (snapshot, revision)
    }

    /// Capture a read-only [`crate::SessionSnapshot`] without advancing save
    /// revisions or acquiring write locks.
    pub(crate) fn read_only_snapshot(&self) -> crate::SessionSnapshot {
        static EMPTY_VALUES: OnceLock<Arc<HashMap<String, RawJson>>> = OnceLock::new();
        if let Some(shared) = self.shared.get() {
            let data = shared
                .data
                .read()
                .unwrap_or_else(|error| error.into_inner());
            return crate::SessionSnapshot::new(
                data.current_id().to_owned(),
                data.expiry,
                data.principal.clone(),
                Arc::clone(&data.values),
            );
        }
        if let Some(id) = &self.unshared_id {
            let empty = Arc::clone(EMPTY_VALUES.get_or_init(|| Arc::new(HashMap::new())));
            return crate::SessionSnapshot::new(
                id.clone(),
                self.unshared_expiry,
                self.unshared_principal.clone(),
                empty,
            );
        }
        let data = self
            .shared()
            .data
            .read()
            .unwrap_or_else(|error| error.into_inner());
        crate::SessionSnapshot::new(
            data.current_id().to_owned(),
            data.expiry,
            data.principal.clone(),
            Arc::clone(&data.values),
        )
    }

    /// Mark this session for destruction and return its persisted deletion ID.
    ///
    /// A pending, unsaved rotation still deletes its original persisted source.
    /// Unverified records and conflicting write identities return an error.
    /// This synchronous helper does not wait for an in-flight write.
    /// Asynchronous stores must use [`Self::begin_delete`] instead.
    /// Clones share a live identity, including successful rotations.
    pub fn prepare_delete(&mut self) -> crate::Result<String> {
        let target = self.persistence_origin()?.unwrap_or_else(|| self.id());
        self.destroy();
        Ok(target)
    }

    /// Mark destruction, wait for same-lineage writes, and guard backend deletion.
    ///
    /// Keep the returned guard alive through the backend delete. A save that is
    /// already in flight cannot finish after this deletion reports success and
    /// produce a newly valid record. Earlier creation/rotation with an uncertain
    /// outcome returns an error; a cancelled network operation is not assumed
    /// to have been rolled back. Reload confirmed backend state before retrying.
    /// Independent requests and completed rotation families still require the
    /// backend existence checks and application-level policies documented by
    /// [`crate::SessionSave::origin`].
    pub async fn begin_delete(&mut self) -> crate::Result<crate::SessionDeleteGuard> {
        self.destroy();
        let shared = Arc::clone(self.shared());
        let mut guard = shared.lifecycle.delete(Arc::clone(&shared)).await?;
        // After the lifecycle barrier a claimed first write may already have
        // compensated for destruction (or written through an unguarded custom
        // store). Never-persisted fresh sessions that never claimed creation
        // leave `requires_backend_delete()` false without invoking CSPRNG.
        if let Some(origin) = self.checked_origin(true)? {
            guard.set_backend_target(origin);
        } else if shared.creation_claimed.load(Ordering::SeqCst) {
            guard.set_backend_target(self.id());
        }
        Ok(guard)
    }

    /// Validate a record obtained by a trusted server-side store.
    ///
    /// Call after deserializing a record fetched using `cookie_value`. This
    /// verifies that the record's ID matches the lookup cookie, rejects expired
    /// records, and initializes isolated persistence bookkeeping. It does not
    /// authenticate arbitrary client-supplied serialized data. Client-side
    /// cookie stores must authenticate their own complete cookie format.
    ///
    /// A malformed cookie or mismatched record returns an error. Expired records
    /// return `Ok(None)`. Loading never shares mutable data or lifecycle state
    /// with another request-local clone of the input.
    pub fn validate_loaded(mut self, cookie_value: &str) -> crate::Result<Option<Self>> {
        let expected = Self::id_from_cookie_value(cookie_value)?;
        let (values, current_expiry, current_principal) = {
            let data = self
                .shared()
                .data
                .read()
                .unwrap_or_else(|error| error.into_inner());
            if data.current_id() != expected {
                return Err(crate::SessionError::invalid_token(
                    "stored session ID does not match cookie",
                ));
            }
            if data.expiry.is_some_and(|expiry| expiry < Timestamp::now()) {
                return Ok(None);
            }
            if self.is_destroyed() {
                return Err(crate::SessionConflict.into());
            }
            (
                Arc::clone(&data.values),
                data.expiry,
                data.principal.clone(),
            )
        };
        // Use only the validated revision, even if a sibling rotates or
        // changes the values before we finish isolating this loaded handle.
        let isolated = SessionShared {
            data: RwLock::new(SessionData {
                id: Some(expected.clone()),
                expiry: current_expiry,
                values,
                principal: current_principal.clone(),
                ..SessionData::default()
            }),
            persisted_id: RwLock::new(Some(expected.clone())),
            ..SessionShared::default()
        };
        let mut shared = self.shared.take().expect("initialized above");
        if let Some(unique) = Arc::get_mut(&mut shared) {
            *unique = isolated;
        } else {
            shared = Arc::new(isolated);
        }
        self.unshared_id = Some(expected);
        self.unshared_expiry = current_expiry;
        self.unshared_principal = current_principal;
        self.unshared_cookie = OutgoingCookie::None;
        self.unshared_metadata_changed = AtomicBool::new(false);
        self.shared = OnceLock::from(shared);
        self.captured_write = std::sync::Mutex::new(None);
        self.owns_cookie = true;
        self.fresh = false;
        Ok(Some(self))
    }

    /// Create a new session with lazy identity and storage allocation.
    ///
    /// No heap allocation or random-number generation occurs until the session
    /// is mutated, cloned, serialized, or has its ID/cookie inspected.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # #[tokio::main]
    /// # async fn main() -> saysion::Result {
    /// let session = Session::new();
    /// assert_eq!(None, session.expiry());
    /// assert!(session.into_cookie_value().is_some());
    /// # Ok(())
    /// # }
    /// ```
    pub fn new() -> Self {
        Self {
            unshared_id: None,
            unshared_expiry: None,
            unshared_principal: None,
            unshared_cookie: OutgoingCookie::InitialPending,
            unshared_metadata_changed: AtomicBool::new(false),
            shared: OnceLock::new(),
            captured_write: std::sync::Mutex::new(None),
            owns_cookie: true,
            fresh: true,
        }
    }

    /// applies a cryptographic hash function on a cookie value
    /// returned by [`Session::into_cookie_value`] to obtain the
    /// session id for that cookie. Returns an error if the cookie
    /// format is not recognized. Standard server-side cookies must encode
    /// exactly 64 bytes as 88 characters of canonical padded Base64. Other
    /// lengths are rejected before decoding, using a fixed-size stack buffer.
    /// Client-side [`crate::CookieStore`] and `SignedCookieStore` use
    /// separate, variable-length formats and do not use this parser.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # #[tokio::main]
    /// # async fn main() -> saysion::Result {
    /// let session = Session::new();
    /// let id = session.id();
    /// let cookie_value = session.into_cookie_value().unwrap();
    /// assert_eq!(id, Session::id_from_cookie_value(&cookie_value)?);
    /// # Ok(())
    /// # }
    /// ```
    pub fn id_from_cookie_value(string: &str) -> Result<String, base64::DecodeError> {
        if string.len() != SERVER_COOKIE_ENCODED_LEN {
            return Err(base64::DecodeError::InvalidLength(string.len()));
        }
        let mut decoded_bytes = [0; SERVER_COOKIE_BYTES];
        let decoded = crate::cookie_store::ZeroizeSlice(&mut decoded_bytes);
        let decoded_len = BASE64_STANDARD
            .decode_slice(string, decoded.0)
            .map_err(|error| match error {
                base64::DecodeSliceError::DecodeError(error) => error,
                base64::DecodeSliceError::OutputSliceTooSmall => {
                    base64::DecodeError::InvalidLength(string.len())
                }
            })?;
        if decoded_len != SERVER_COOKIE_BYTES {
            return Err(base64::DecodeError::InvalidLength(string.len()));
        }
        let hash = blake3::hash(decoded.0);
        drop(decoded);
        Ok(BASE64_STANDARD.encode(hash.as_bytes()))
    }

    /// mark this session for destruction. the actual session record
    /// is not destroyed until the end of this response cycle.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # #[tokio::main]
    /// # async fn main() -> saysion::Result {
    /// let mut session = Session::new();
    /// assert!(!session.is_destroyed());
    /// session.destroy();
    /// assert!(session.is_destroyed());
    /// # Ok(()) }
    /// ```
    pub fn destroy(&mut self) {
        self.shared().destroy.store(true, Ordering::SeqCst);
    }

    /// returns true if this session is marked for destruction
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # #[tokio::main]
    /// # async fn main() -> saysion::Result {
    /// let mut session = Session::new();
    /// assert!(!session.is_destroyed());
    /// session.destroy();
    /// assert!(session.is_destroyed());
    /// # Ok(()) }
    /// ```
    pub fn is_destroyed(&self) -> bool {
        self.shared
            .get()
            .is_some_and(|shared| shared.destroy.load(Ordering::SeqCst))
    }

    /// Returns an owned snapshot of the current session ID. A sibling clone can
    /// rotate the ID without invalidating the returned value.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # #[tokio::main]
    /// # async fn main() -> saysion::Result {
    /// let session = Session::new();
    /// let id = session.id();
    /// let cookie_value = session.into_cookie_value().unwrap();
    /// assert_eq!(id, Session::id_from_cookie_value(&cookie_value)?);
    /// # Ok(()) }
    /// ```
    pub fn id(&self) -> String {
        if self.shared.get().is_none()
            && let Some(id) = &self.unshared_id
        {
            return id.clone();
        }
        self.shared()
            .data
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .current_id()
            .to_owned()
    }

    /// inserts a serializable value into the session hashmap. returns
    /// an error if the serialization was unsuccessful.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use serde::{Serialize, Deserialize};
    /// # use saysion::Session;
    /// #[derive(Serialize, Deserialize)]
    /// struct User {
    ///     name: String,
    ///     legs: u8,
    /// }
    /// # fn main() {
    /// let mut session = Session::new();
    /// session
    ///     .insert(
    ///         "user",
    ///         User {
    ///             name: "chashu".into(),
    ///             legs: 4,
    ///         },
    ///     )
    ///     .expect("serializable");
    /// assert_eq!(
    ///     r#"{"name":"chashu","legs":4}"#,
    ///     session.get_raw("user").unwrap()
    /// );
    /// # }
    /// ```
    pub fn insert(&mut self, key: &str, value: impl Serialize) -> Result<(), serde_json::Error> {
        self.insert_value(
            key,
            RawJson(serde_json::value::to_raw_value(&value)?.into()),
        );
        Ok(())
    }

    /// Inserts a pre-serialized JSON value into the session hashmap.
    ///
    /// Returns an error if `value` is not valid JSON. Validating JSON at
    /// insertion time allows server-side JSON stores to embed session values
    /// verbatim without double-escaping inner quotes.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # fn main() -> saysion::Result {
    /// let mut session = Session::new();
    /// session.insert_raw("ten", "10".to_string())?;
    /// let ten: usize = session.get("ten").unwrap();
    /// assert_eq!(ten, 10);
    /// # Ok(())
    /// # }
    /// ```
    pub fn insert_raw(&mut self, key: &str, value: String) -> Result<(), serde_json::Error> {
        self.insert_value(key, RawJson::from_string(value)?);
        Ok(())
    }

    fn insert_value(&mut self, key: &str, raw: RawJson) {
        let mut data = self
            .shared()
            .data
            .write()
            .unwrap_or_else(|error| error.into_inner());
        if data.values.get(key) != Some(&raw) {
            Arc::make_mut(&mut data.values).insert(key.to_string(), raw);
            data.revision = data.revision.wrapping_add(1);
        }
    }

    /// Deserializes a value of type `T` from the session, distinguishing a
    /// missing key (`Ok(None)`) from a JSON deserialization failure (`Err`).
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # fn main() -> saysion::Result {
    /// let mut session = Session::new();
    /// session.insert("key", vec![1_usize, 2, 3])?;
    /// assert_eq!(session.try_get::<Vec<usize>>("key")?, Some(vec![1, 2, 3]));
    /// assert_eq!(session.try_get::<Vec<usize>>("missing")?, None);
    /// assert!(session.try_get::<bool>("key").is_err());
    /// # Ok(())
    /// # }
    /// ```
    pub fn try_get<T: serde::de::DeserializeOwned>(
        &self,
        key: &str,
    ) -> Result<Option<T>, serde_json::Error> {
        let Some(shared) = self.shared.get() else {
            return Ok(None);
        };
        // User-defined Deserialize implementations may reenter this session.
        // Keep only the string copy inside the critical section.
        let Some(raw) = ({
            let data = shared
                .data
                .read()
                .unwrap_or_else(|error| error.into_inner());
            data.values.get(key).cloned()
        }) else {
            return Ok(None);
        };
        serde_json::from_str(raw.as_str()).map(Some)
    }

    /// deserializes a type T out of the session hashmap
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # fn main() -> saysion::Result {
    /// let mut session = Session::new();
    /// session.insert("key", vec![1, 2, 3])?;
    /// let numbers: Vec<usize> = session.get("key").unwrap();
    /// assert_eq!(vec![1, 2, 3], numbers);
    /// # Ok(())
    /// # }
    /// ```
    pub fn get<T: serde::de::DeserializeOwned>(&self, key: &str) -> Option<T> {
        self.try_get(key).ok().flatten()
    }

    /// returns the String value contained in the session hashmap
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # fn main() -> saysion::Result {
    /// let mut session = Session::new();
    /// session.insert("key", vec![1, 2, 3])?;
    /// assert_eq!("[1,2,3]", session.get_raw("key").unwrap());
    /// # Ok(())
    /// # }
    /// ```
    pub fn get_raw(&self, key: &str) -> Option<String> {
        let shared = self.shared.get()?;
        let data = shared
            .data
            .read()
            .unwrap_or_else(|error| error.into_inner());
        data.values.get(key).map(|raw| raw.as_str().to_owned())
    }

    /// removes an entry from the session hashmap
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # fn main() -> saysion::Result {
    /// let mut session = Session::new();
    /// session.insert("key", "value")?;
    /// session.remove("key");
    /// assert!(session.get_raw("key").is_none());
    /// assert_eq!(session.len(), 0);
    /// # Ok(())
    /// # }
    /// ```
    pub fn remove(&mut self, key: &str) {
        let Some(shared) = self.shared.get() else {
            return;
        };
        let mut data = shared
            .data
            .write()
            .unwrap_or_else(|error| error.into_inner());
        if data.values.contains_key(key) {
            Arc::make_mut(&mut data.values).remove(key);
            data.revision = data.revision.wrapping_add(1);
        }
    }

    /// returns the number of elements in the session hashmap
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # fn main() -> saysion::Result {
    /// let mut session = Session::new();
    /// assert_eq!(session.len(), 0);
    /// session.insert("key", 0)?;
    /// assert_eq!(session.len(), 1);
    /// # Ok(())
    /// # }
    /// ```
    pub fn len(&self) -> usize {
        self.shared.get().map_or(0, |shared| {
            shared
                .data
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .values
                .len()
        })
    }

    /// returns a boolean indicating whether there are zero elements in the session hashmap
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # fn main() -> saysion::Result {
    /// let mut session = Session::new();
    /// assert!(session.is_empty());
    /// session.insert("key", 0)?;
    /// assert!(!session.is_empty());
    /// # Ok(())
    /// # }
    /// ```
    pub fn is_empty(&self) -> bool {
        self.shared.get().is_none_or(|shared| {
            shared
                .data
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .values
                .is_empty()
        })
    }

    /// Generates a new id and cookie for this session
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # #[tokio::main]
    /// # async fn main() -> saysion::Result {
    /// let mut session = Session::new();
    /// let old_id = session.id();
    /// session.regenerate();
    /// assert!(session.id() != old_id);
    /// let new_id = session.id();
    /// let cookie_value = session.into_cookie_value().unwrap();
    /// assert_eq!(new_id, Session::id_from_cookie_value(&cookie_value)?);
    /// # Ok(())
    /// # }
    /// ```
    pub fn regenerate(&mut self) {
        let (cookie_value, id) = generate_server_identity();
        let shared = self.shared();
        let mut data = shared
            .data
            .write()
            .unwrap_or_else(|error| error.into_inner());
        let origin = shared
            .persisted_id
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        if let Some(origin_id) = origin.as_deref() {
            let current_id = data.current_id();
            if origin_id == current_id || data.rotation_from.as_deref() == Some(origin_id) {
                data.rotation_from = origin;
            }
        }
        data.id = Some(id);
        data.initial_identity.take();
        data.cookie = OutgoingCookie::Explicit(cookie_value);
        data.cookie_generation = data.cookie_generation.wrapping_add(1);
        data.revision = data.revision.wrapping_add(1);
    }

    /// sets the cookie value that this session will use to serialize
    /// itself. this should only be called by cookie stores. any other
    /// uses of this method will result in the cookie not getting
    /// correctly deserialized on subsequent requests.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # #[tokio::main]
    /// # async fn main() -> saysion::Result {
    /// let mut session = Session::new();
    /// session.set_cookie_value("hello".to_owned());
    /// let cookie_value = session.into_cookie_value().unwrap();
    /// assert_eq!(cookie_value, "hello".to_owned());
    /// # Ok(()) }
    /// ```
    pub fn set_cookie_value(&mut self, cookie_value: String) {
        self.owns_cookie = true;
        let shared = self.shared();
        let mut data = shared
            .data
            .write()
            .unwrap_or_else(|error| error.into_inner());
        let _ = data.current_id();
        let unchanged = match &data.cookie {
            OutgoingCookie::Explicit(existing) => existing == &cookie_value,
            OutgoingCookie::InitialPending => data
                .initial_identity
                .get()
                .is_some_and(|(initial_cookie, _)| initial_cookie == &cookie_value),
            OutgoingCookie::None => false,
        };
        if !unchanged {
            data.cookie = OutgoingCookie::Explicit(cookie_value);
            data.cookie_generation = data.cookie_generation.wrapping_add(1);
            data.revision = data.revision.wrapping_add(1);
        }
    }

    /// Returns the optional application principal (such as a user or account
    /// ID) bound to this session for principal-scoped revocation.
    pub fn principal(&self) -> Option<String> {
        match self.shared.get() {
            Some(shared) => shared
                .data
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .principal
                .clone(),
            None => self.unshared_principal.clone(),
        }
    }

    /// Binds this session to an application principal (such as a user or
    /// account ID) so [`crate::PrincipalSessionStore::destroy_principal`] can
    /// revoke all sessions belonging to that principal.
    pub fn set_principal(&mut self, principal: impl Into<String>) {
        let principal = Some(principal.into());
        if let Some(shared) = self.shared.get() {
            let mut data = shared
                .data
                .write()
                .unwrap_or_else(|error| error.into_inner());
            if data.principal != principal {
                data.principal = principal;
                data.revision = data.revision.wrapping_add(1);
            }
        } else if self.unshared_principal != principal {
            self.unshared_principal = principal;
            self.unshared_metadata_changed
                .store(true, Ordering::Release);
        }
    }

    /// Removes any principal binding from this session.
    pub fn clear_principal(&mut self) {
        if let Some(shared) = self.shared.get() {
            let mut data = shared
                .data
                .write()
                .unwrap_or_else(|error| error.into_inner());
            if data.principal.take().is_some() {
                data.revision = data.revision.wrapping_add(1);
            }
        } else if self.unshared_principal.take().is_some() {
            self.unshared_metadata_changed
                .store(true, Ordering::Release);
        }
    }

    /// Returns the current expiry timestamp by value, if there is one.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # #[tokio::main]
    /// # async fn main() -> saysion::Result {
    /// let mut session = Session::new();
    /// assert_eq!(None, session.expiry());
    /// session.expire_in(std::time::Duration::from_secs(1));
    /// assert!(session.expiry().is_some());
    /// # Ok(()) }
    /// ```
    pub fn expiry(&self) -> Option<Timestamp> {
        match self.shared.get() {
            Some(shared) => {
                shared
                    .data
                    .read()
                    .unwrap_or_else(|error| error.into_inner())
                    .expiry
            }
            None => self.unshared_expiry,
        }
    }

    pub(crate) fn set_expiry_for_load(&mut self, expiry: Option<Timestamp>) {
        if let Some(shared) = self.shared.get() {
            let mut data = shared
                .data
                .write()
                .unwrap_or_else(|error| error.into_inner());
            if data.expiry != expiry {
                data.expiry = expiry;
                data.revision = data.revision.wrapping_add(1);
            }
        } else {
            self.unshared_expiry = expiry;
        }
    }

    /// assigns an expiry timestamp to this session
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # #[tokio::main]
    /// # async fn main() -> saysion::Result {
    /// let mut session = Session::new();
    /// assert_eq!(None, session.expiry());
    /// session.set_expiry(saysion::jiff::Timestamp::now());
    /// assert!(session.expiry().is_some());
    /// # Ok(()) }
    /// ```
    pub fn set_expiry(&mut self, expiry: Timestamp) {
        if let Some(shared) = self.shared.get() {
            let mut data = shared
                .data
                .write()
                .unwrap_or_else(|error| error.into_inner());
            if data.expiry != Some(expiry) {
                data.expiry = Some(expiry);
                data.revision = data.revision.wrapping_add(1);
            }
        } else if self.unshared_expiry != Some(expiry) {
            self.unshared_expiry = Some(expiry);
            self.unshared_metadata_changed
                .store(true, Ordering::Release);
        }
    }

    /// Assign the expiry timestamp to a duration from the current time.
    ///
    /// # Panics
    ///
    /// Panics if `ttl` cannot be represented as a supported expiry timestamp.
    /// Use [`Self::try_expire_in`] for durations from configuration or user input.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # #[tokio::main]
    /// # async fn main() -> saysion::Result {
    /// let mut session = Session::new();
    /// assert_eq!(None, session.expiry());
    /// session.expire_in(std::time::Duration::from_secs(1));
    /// assert!(session.expiry().is_some());
    /// # Ok(()) }
    /// ```
    pub fn expire_in(&mut self, ttl: std::time::Duration) {
        self.try_expire_in(ttl)
            .expect("session expiry exceeds the supported date range");
    }

    /// Assign an expiry relative to now without panicking on an excessive TTL.
    ///
    /// # Errors
    ///
    /// Returns an error if the duration or resulting timestamp is outside the
    /// supported range. The existing expiry and change tracking are preserved
    /// on error; an excessive TTL never turns the session into a permanent one.
    pub fn try_expire_in(&mut self, ttl: std::time::Duration) -> crate::Result {
        let ttl = jiff::SignedDuration::try_from(ttl)?;
        let expiry = Timestamp::now().checked_add(ttl).map_err(|_| {
            crate::SessionError::invalid_input("session expiry exceeds the supported date range")
        })?;
        self.set_expiry(expiry);
        Ok(())
    }

    /// Assign an expiry `ttl` from now only when no expiry is set or the
    /// remaining lifetime is strictly below `threshold`.
    ///
    /// Returns `true` if the expiry was set or updated, and `false` if the
    /// session already has at least `threshold` remaining (leaving change
    /// tracking untouched so read-only requests can skip backend `touch_session`
    /// writes and redundant `Set-Cookie` headers).
    ///
    /// # Panics
    ///
    /// Panics if `ttl` cannot be represented as a supported expiry timestamp.
    /// Use [`Self::try_expire_in_if_remaining_below`] for durations from
    /// configuration or user input.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use std::time::Duration;
    /// # use saysion::Session;
    /// let mut session = Session::new();
    /// assert!(
    ///     session.expire_in_if_remaining_below(Duration::from_secs(1800), Duration::from_secs(600),)
    /// );
    /// session.reset_data_changed();
    ///
    /// // Plenty of lifetime remains (~1800s >= 600s), so renewal is skipped.
    /// assert!(
    ///     !session.expire_in_if_remaining_below(Duration::from_secs(1800), Duration::from_secs(600),)
    /// );
    /// assert!(!session.data_changed());
    /// ```
    pub fn expire_in_if_remaining_below(
        &mut self,
        ttl: std::time::Duration,
        threshold: std::time::Duration,
    ) -> bool {
        self.try_expire_in_if_remaining_below(ttl, threshold)
            .expect("session expiry exceeds the supported date range")
    }

    /// Assign an expiry `ttl` from now when no expiry is set or the remaining
    /// lifetime is strictly below `threshold`, without panicking on an
    /// excessive `ttl`.
    ///
    /// Returns `Ok(true)` when the expiry was set or updated, and `Ok(false)`
    /// when an existing expiry already has at least `threshold` remaining (or
    /// already equals the new deadline), preserving existing change tracking.
    ///
    /// # Errors
    ///
    /// Returns an error if `ttl` or the resulting timestamp is outside the
    /// supported range. Existing expiry and change tracking are preserved on
    /// error.
    pub fn try_expire_in_if_remaining_below(
        &mut self,
        ttl: std::time::Duration,
        threshold: std::time::Duration,
    ) -> crate::Result<bool> {
        let now = Timestamp::now();
        let ttl_signed = jiff::SignedDuration::try_from(ttl)?;
        let new_expiry = now.checked_add(ttl_signed).map_err(|_| {
            crate::SessionError::invalid_input("session expiry exceeds the supported date range")
        })?;
        if let Some(current_expiry) = self.expiry() {
            let remaining = current_expiry.duration_since(now);
            let should_renew = match jiff::SignedDuration::try_from(threshold) {
                Ok(threshold_signed) => remaining < threshold_signed,
                Err(_) => true,
            };
            if !should_renew || current_expiry == new_expiry {
                return Ok(false);
            }
        }
        self.set_expiry(new_expiry);
        Ok(true)
    }

    /// Returns true when the expiry timestamp is in the past, and false
    /// when no expiry is set.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # use std::time::Duration;
    /// # #[tokio::main]
    /// # async fn main() -> saysion::Result {
    /// let mut session = Session::new();
    /// assert_eq!(None, session.expiry());
    /// assert!(!session.is_expired());
    /// session.expire_in(Duration::from_secs(1));
    /// assert!(!session.is_expired());
    /// tokio::time::sleep(Duration::from_secs(2)).await;
    /// assert!(session.is_expired());
    /// # Ok(())
    /// # }
    /// ```
    pub fn is_expired(&self) -> bool {
        match self.expiry() {
            Some(expiry) => expiry < Timestamp::now(),
            None => false,
        }
    }

    /// Ensures that this session is not expired. Returns None if it is expired
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # use std::time::Duration;
    /// # #[tokio::main]
    /// # async fn main() -> saysion::Result {
    /// let session = Session::new();
    /// let mut session = session.validate().unwrap();
    /// session.expire_in(Duration::from_secs(1));
    /// let session = session.validate().unwrap();
    /// tokio::time::sleep(Duration::from_secs(2)).await;
    /// assert_eq!(None, session.validate());
    /// # Ok(())
    /// # }
    /// ```
    pub fn validate(self) -> Option<Self> {
        if self.is_expired() { None } else { Some(self) }
    }

    /// Checks whether data, identity, expiry, or the outgoing cookie changed.
    ///
    /// Request-local clones share data, identity, expiry, and change tracking,
    /// so regenerating or extending expiry on a cloned handle is observed when
    /// persisting the parent session. A newly created, untouched session remains
    /// unchanged.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # fn main() -> saysion::Result {
    /// let mut session = Session::new();
    /// assert!(!session.data_changed(), "new session is not changed");
    /// session.insert("key", 1)?;
    /// assert!(session.data_changed());
    ///
    /// session.reset_data_changed();
    /// assert!(!session.data_changed());
    /// session.remove("key");
    /// assert!(session.data_changed());
    /// # Ok(())
    /// # }
    /// ```
    pub fn data_changed(&self) -> bool {
        let Some(shared) = self.shared.get() else {
            return self.unshared_metadata_changed.load(Ordering::Acquire);
        };
        let data = shared
            .data
            .read()
            .unwrap_or_else(|error| error.into_inner());
        data.uncertain_save || data.revision != data.persisted_revision
    }

    /// Whether this session has changes to save or is marked for destruction.
    ///
    /// Middleware must perform deletion when [`Self::is_destroyed`] is true;
    /// otherwise it can save changed sessions. Untouched new sessions return
    /// false, preserving middleware that creates sessions only after use.
    pub fn needs_persist(&self) -> bool {
        self.data_changed() || self.is_destroyed()
    }

    /// Marks the current data and this clone's metadata as unchanged.
    /// Built-in stores instead acknowledge
    /// the exact snapshot they persisted, so edits made during I/O stay dirty.
    /// Custom stores must not call this after asynchronous I/O when clones may
    /// have modified the session in the meantime.
    ///
    /// This explicit override also clears current persistence uncertainty.
    /// Completing or dropping an overlapping save afterward can mark the data
    /// dirty again; use a standalone confirmed save for normal recovery.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # fn main() -> saysion::Result {
    /// let mut session = Session::new();
    /// assert!(!session.data_changed(), "new session is not changed");
    /// session.insert("key", 1)?;
    /// assert!(session.data_changed());
    ///
    /// session.reset_data_changed();
    /// assert!(!session.data_changed());
    /// session.remove("key");
    /// assert!(session.data_changed());
    /// # Ok(())
    /// # }
    /// ```
    pub fn reset_data_changed(&self) {
        if let Some(shared) = self.shared.get() {
            let mut data = shared
                .data
                .write()
                .unwrap_or_else(|error| error.into_inner());
            data.persisted_revision = data.revision;
            data.uncertain_save = false;
        }
        self.unshared_metadata_changed
            .store(false, Ordering::Release);
    }

    /// Duration from now to the expiry time of this session
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # use std::time::Duration;
    /// # #[tokio::main]
    /// # async fn main() -> saysion::Result {
    /// let mut session = Session::new();
    /// session.expire_in(Duration::from_secs(123));
    /// let expires_in = session.expires_in().unwrap();
    /// assert!(123 - expires_in.as_secs() < 2);
    /// # Ok(())
    /// # }
    /// ```
    pub fn expires_in(&self) -> Option<std::time::Duration> {
        expires_in_from(self.expiry())
    }

    /// takes the cookie value and consume this session.
    /// this is generally only performed by the session store
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # #[tokio::main]
    /// # async fn main() -> saysion::Result {
    /// let mut session = Session::new();
    /// session.set_cookie_value("hello".to_owned());
    /// let cookie_value = session.into_cookie_value().unwrap();
    /// assert_eq!(cookie_value, "hello".to_owned());
    /// # Ok(()) }
    /// ```
    pub fn into_cookie_value(mut self) -> Option<String> {
        if !self.owns_cookie {
            return None;
        }
        let captured = self
            .captured_write
            .get_mut()
            .unwrap_or_else(|error| error.into_inner())
            .take();
        match self.shared.take() {
            None => match std::mem::take(&mut self.unshared_cookie) {
                OutgoingCookie::None => None,
                OutgoingCookie::Explicit(cookie) => Some(cookie),
                OutgoingCookie::InitialPending => Some(generate_server_identity().0),
            },
            Some(shared) => {
                let mut data = shared
                    .data
                    .write()
                    .unwrap_or_else(|error| error.into_inner());
                let cookie_state = match captured {
                    Some(c) if data.cookie_generation != c.cookie_generation => {
                        // Preserve a newer regenerate()/set_cookie_value() cookie
                        // as pending; only emit the cookie matching this confirmed write.
                        c.cookie
                    }
                    _ => std::mem::take(&mut data.cookie),
                };
                match cookie_state {
                    OutgoingCookie::None => None,
                    OutgoingCookie::Explicit(cookie) => Some(cookie),
                    OutgoingCookie::InitialPending => Some(data.initial_pair().0.clone()),
                }
            }
        }
    }
}

impl PartialEq for Session {
    fn eq(&self, other: &Self) -> bool {
        other.id() == self.id()
    }
}

#[cfg(test)]
mod read_tests {
    use std::cell::RefCell;

    use serde::de::Error as _;

    use super::*;

    thread_local! {
        static REENTRANT_SESSION: RefCell<Option<Session>> = const { RefCell::new(None) };
    }

    struct ReentrantValue(u64);

    impl<'de> Deserialize<'de> for ReentrantValue {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            let value = u64::deserialize(deserializer)?;
            REENTRANT_SESSION.with(|slot| {
                let mut slot = slot.borrow_mut();
                let session = slot
                    .as_mut()
                    .ok_or_else(|| D::Error::custom("missing reentrant session"))?;
                // Fail immediately if get retained the read lock. Calling
                // insert directly in the old implementation would hang, so
                // this probe makes the regression deterministic and bounded.
                let probe = session
                    .shared()
                    .data
                    .try_write()
                    .map_err(|_| D::Error::custom("get retained its data lock"))?;
                drop(probe);
                session
                    .insert("written_during_deserialization", true)
                    .map_err(D::Error::custom)
            })?;
            Ok(Self(value))
        }
    }

    #[test]
    fn untouched_anonymous_lifecycle_skips_shared_allocation_and_csprng() {
        let before = IDENTITY_GENERATIONS.with(|c| c.get());
        let mut session = Session::new();
        // Simulate standard middleware prologue and read-only anonymous request.
        session.expire_in(std::time::Duration::from_secs(3600));
        session.reset_data_changed();
        assert_eq!(session.get::<u64>("user_id"), None);
        assert_eq!(session.try_get::<u64>("user_id").unwrap(), None);
        assert_eq!(session.get_raw("user_id"), None);
        session.remove("nonexistent");
        assert_eq!(session.len(), 0);
        assert!(session.is_empty());
        assert!(!session.is_destroyed());
        assert!(!session.data_changed());
        assert!(!session.needs_persist());
        assert!(
            session.shared.get().is_none(),
            "untouched anonymous session must not allocate SessionShared"
        );
        drop(session);
        let after = IDENTITY_GENERATIONS.with(|c| c.get());
        assert_eq!(
            after, before,
            "untouched anonymous session must not invoke CSPRNG or BLAKE3"
        );
    }

    #[test]
    fn deserialize_can_reenter_the_same_session_for_a_write() -> crate::Result {
        let mut session = Session::new();
        session.insert("value", 42_u64)?;
        session.reset_data_changed();
        REENTRANT_SESSION.with(|slot| *slot.borrow_mut() = Some(session.clone()));
        let loaded = session.get::<ReentrantValue>("value");
        REENTRANT_SESSION.with(|slot| *slot.borrow_mut() = None);

        assert_eq!(loaded.map(|value| value.0), Some(42));
        assert_eq!(
            session.get::<bool>("written_during_deserialization"),
            Some(true)
        );
        assert!(session.data_changed());
        Ok(())
    }

    #[test]
    fn ordinary_and_failed_reads_preserve_values_and_change_tracking() -> crate::Result {
        let mut session = Session::new();
        session.insert("numbers", vec![1_u64, 2, 3])?;
        assert!(session.insert_raw("malformed", "{".to_string()).is_err());
        session.reset_data_changed();

        assert_eq!(session.get::<Vec<u64>>("numbers"), Some(vec![1, 2, 3]));
        assert_eq!(session.try_get::<Vec<u64>>("numbers")?, Some(vec![1, 2, 3]));
        assert_eq!(session.get::<u64>("numbers"), None);
        assert!(session.try_get::<u64>("numbers").is_err());
        assert_eq!(session.get::<u64>("missing"), None);
        assert_eq!(session.try_get::<u64>("missing")?, None);
        assert_eq!(session.get_raw("numbers").as_deref(), Some("[1,2,3]"));
        assert_eq!(session.get_raw("malformed"), None);
        assert!(!session.data_changed());
        Ok(())
    }

    #[test]
    fn poisoned_locks_recover_without_cascading_panics() -> crate::Result {
        let mut session = Session::new();
        session.insert("key", 7_u32)?;
        let clone = session.clone();
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = clone.shared().data.write().unwrap();
            panic!("simulate caller thread panic while holding session lock");
        }));
        assert_eq!(session.try_get::<u32>("key")?, Some(7));
        session.insert("key", 8_u32)?;
        assert_eq!(session.get::<u32>("key"), Some(8));
        assert!(session.data_changed());
        Ok(())
    }
}

#[cfg(test)]
mod persistence_tests {
    use super::*;

    #[test]
    fn owned_encodings_preserve_wire_format_and_later_clone_edits() -> crate::Result {
        let mut session = Session::new();
        session.expire_in(std::time::Duration::from_secs(60));
        session.insert("value", 1_u64)?;
        let expected_json = serde_json::to_string(&session)?;
        let captured = session.serialize_json()?;
        assert_eq!(captured.id, session.id());
        assert_eq!(captured.expiry, session.expiry());
        assert_eq!(captured.principal, session.principal());
        assert_eq!(captured.json, expected_json);
        session.insert("value", 2_u64)?;
        session.acknowledge_revision(captured.revision);
        assert!(session.data_changed());
        let saved: Session = serde_json::from_str(&captured.json)?;
        assert_eq!(saved.id(), session.id());
        assert_eq!(saved.expiry(), session.expiry());
        assert_eq!(saved.get::<u64>("value"), Some(1));

        let expected_postcard = postcard::to_stdvec(&session)?;
        let (bytes, revision) = session.serialize_postcard()?;
        assert_eq!(bytes, expected_postcard);
        let mut editor = session.clone();
        editor.insert("value", 3_u64)?;
        session.acknowledge_revision(revision);
        assert!(editor.data_changed());
        let saved: Session = postcard::from_bytes(&bytes)?;
        assert_eq!(saved.id(), session.id());
        assert_eq!(saved.expiry(), session.expiry());
        assert_eq!(saved.get::<u64>("value"), Some(2));
        Ok(())
    }

    #[test]
    fn native_and_bounded_capture_paths_share_overlap_tracking() {
        let mut session = Session::new();
        session.insert("value", 1_u32).unwrap();
        session.reset_data_changed();
        let (_, native) = session.persistence_snapshot();
        let mut buffer = [0; 1_024];
        let (_, bounded) = session.serialize_bounded(&mut buffer).unwrap();
        session.acknowledge_revision(native);
        session.acknowledge_revision(bounded);
        assert!(session.data_changed());
        let passive = session.snapshot();
        assert!(!passive.data_changed());
        let (_, repair) = session.persistence_snapshot();
        session.acknowledge_revision(repair);
        assert!(!session.data_changed());
        drop(passive);
        assert!(!session.data_changed());
    }

    #[test]
    fn bounded_failure_before_capture_does_not_create_a_pending_save() {
        let mut session = Session::new();
        session.insert("value", 1_u32).unwrap();
        session.reset_data_changed();
        assert!(session.serialize_bounded(&mut [0; 1]).is_err());
        assert!(!session.data_changed());
        let (_, repair) = session.persistence_snapshot();
        session.acknowledge_revision(repair);
        assert!(!session.data_changed());
    }

    #[test]
    fn bounded_serialization_captures_the_wire_data_and_revision_together() {
        let mut session = Session::new();
        session.insert("value", 1_u64).unwrap();
        let expected = postcard::to_stdvec(&session).unwrap();
        let mut buffer = [0; 4096];
        let (payload, revision) = session.serialize_bounded(&mut buffer).unwrap();
        assert_eq!(payload, expected);
        let saved: Session = postcard::from_bytes(payload).unwrap();

        let mut editor = session.clone();
        editor.insert("value", 2_u64).unwrap();
        session.acknowledge_revision(revision);
        assert!(editor.data_changed());
        assert_eq!(saved.get::<u64>("value"), Some(1));
        assert_eq!(editor.get::<u64>("value"), Some(2));
    }

    #[tokio::test]
    async fn local_rejection_keeps_insert_authority_until_a_write_starts() -> crate::Result {
        let session = Session::new();
        let retry = session.clone();
        let rejected = session
            .begin_store_write(true, |source| {
                let _captured = source.serialize_json()?;
                Err::<(), _>(crate::SessionError::payload_too_large(
                    1,
                    "too large".to_owned(),
                ))
            })
            .await;
        assert!(rejected.is_err());
        let (snapshot, origin, _guard) = retry
            .begin_store_write(true, |source| Ok(source.serialize_json()?))
            .await?;
        assert!(origin.is_none());
        assert_eq!(snapshot.id, retry.id());
        assert!(session.persistence_attempt().is_err());
        Ok(())
    }

    #[test]
    fn creation_authority_is_consumed_even_after_failure_or_cancellation() {
        let session = Session::new();
        let clone = session.clone();
        let _attempt = session.persistence_attempt().unwrap();
        assert!(clone.persistence_attempt().is_err());
        assert!(session.persistence_origin().is_err());
        assert!(clone.persistence_origin().is_err());
    }

    #[test]
    fn shared_metadata_replaces_old_versions_and_preserves_external_snapshots() {
        let mut session = Session::new();
        let initial = Timestamp::now();
        session.set_expiry(initial);
        let mut sibling = session.clone();
        let first_id = session.id();
        let first_expiry = session.expiry();
        let snapshot = session.snapshot();

        for index in 1..=10_000 {
            sibling.regenerate();
            sibling.set_expiry(initial + jiff::SignedDuration::from_secs(index));
        }
        assert_eq!(session.id(), sibling.id());
        assert_ne!(session.id(), first_id);
        assert_eq!(
            session.expiry(),
            Some(initial + jiff::SignedDuration::from_secs(10_000))
        );
        assert_eq!(first_expiry, Some(initial));
        assert_eq!(snapshot.id(), first_id);
        assert_eq!(snapshot.expiry(), first_expiry);
        let data = session.shared().data.read().unwrap();
        assert!(data.initial_identity.get().is_none());
        assert!(data.rotation_from.is_none());
        assert!(data.id.is_some());
    }

    #[test]
    fn clones_share_rotated_persistence_origin_and_snapshots_lack_authority() {
        let session = Session::new().mark_loaded();
        let pre_rotation_snapshot = session.snapshot();
        assert!(pre_rotation_snapshot.persistence_origin().is_err());

        let mut clone = session.clone();
        clone.regenerate();
        assert_eq!(session.id(), clone.id());
        session.mark_persisted();
        assert_eq!(
            session.persistence_origin().unwrap().as_deref(),
            Some(session.id().as_str())
        );
        assert_eq!(
            clone.persistence_origin().unwrap().as_deref(),
            Some(session.id().as_str())
        );
    }

    #[test]
    fn serialize_json_and_prepare_touch_capture_identity_before_sibling_rotation() -> crate::Result
    {
        let session = Session::new();
        let initial_id = session.id();
        let mut sibling = session.clone();
        sibling.expire_in(std::time::Duration::from_secs(60));

        let captured = session.serialize_json()?;
        let initial_expiry = captured.expiry;
        assert_eq!(captured.id, initial_id);
        let parsed: Session = serde_json::from_str(&captured.json)?;
        assert_eq!(parsed.id(), captured.id);
        assert_eq!(parsed.expiry(), initial_expiry);

        // A sibling rotating after serialization must not alter the captured
        // target identity or cookie for the in-flight write.
        sibling.regenerate();
        sibling.expire_in(std::time::Duration::from_secs(300));
        assert_ne!(sibling.id(), captured.id);
        assert_eq!(session.persistence_origin()?, None);
        session.mark_persisted();
        assert_eq!(
            sibling.persistence_origin()?.as_deref(),
            Some(initial_id.as_str())
        );
        let cookie = session.into_cookie_value().unwrap();
        assert_eq!(Session::id_from_cookie_value(&cookie)?, initial_id);

        // prepare_touch returns None when a rotation is pending and Some when
        // persisted_id matches the current ID.
        assert!(sibling.prepare_touch()?.is_none());
        let loaded = parsed
            .validate_loaded(&cookie)?
            .expect("valid loaded session");
        let loaded_id = loaded.id();
        let mut loaded_sibling = loaded.clone();
        let touch = loaded.prepare_touch()?.expect("loaded session can touch");
        assert_eq!(touch.id, loaded_id);
        assert_eq!(touch.expiry, initial_expiry);
        assert_eq!(touch.origin.as_deref(), Some(loaded_id.as_str()));
        loaded_sibling.regenerate();
        loaded.mark_persisted();
        assert_eq!(
            loaded_sibling.persistence_origin()?.as_deref(),
            Some(loaded_id.as_str())
        );
        assert!(loaded.into_cookie_value().is_none());
        Ok(())
    }

    #[tokio::test]
    async fn destroying_never_saved_session_skips_csprng_and_backend_delete() -> crate::Result {
        use crate::SessionStore as _;

        let before = IDENTITY_GENERATIONS.with(|c| c.get());

        // 1. Brand-new untouched session: zero CSPRNG, requires_backend_delete() == false.
        let mut untouched = Session::new();
        let guard = untouched.begin_delete().await?;
        assert!(!guard.requires_backend_delete());
        assert!(untouched.is_destroyed());
        drop(guard);
        assert_eq!(
            IDENTITY_GENERATIONS.with(|c| c.get()),
            before,
            "begin_delete on never-saved session must not invoke CSPRNG"
        );

        // 2. Locally mutated session that never started a save: still zero CSPRNG.
        let mut mutated = Session::new();
        mutated.insert("draft", 123_u32)?;
        mutated.expire_in(std::time::Duration::from_secs(60));
        let observer = mutated.clone();
        let store = crate::MemoryStore::new();
        store.destroy_session(mutated).await?;
        assert!(observer.is_destroyed());
        assert_eq!(
            IDENTITY_GENERATIONS.with(|c| c.get()),
            before,
            "MemoryStore::destroy_session on never-saved session must not invoke CSPRNG"
        );

        // 3. Legacy/external callers invoking guard.id() lazily initialize and share the ID.
        let mut legacy_caller = Session::new();
        let guard = legacy_caller.begin_delete().await?;
        assert!(!guard.requires_backend_delete());
        assert_eq!(IDENTITY_GENERATIONS.with(|c| c.get()), before);
        let lazy_id = guard.id().to_owned();
        assert!(!lazy_id.is_empty());
        assert_eq!(IDENTITY_GENERATIONS.with(|c| c.get()), before + 1);
        drop(guard);
        assert_eq!(legacy_caller.id(), lazy_id);
        assert_eq!(IDENTITY_GENERATIONS.with(|c| c.get()), before + 1);

        // 4. Once prepare_save() claims creation, begin_delete requires backend deletion.
        let claimed = Session::new();
        let mut claimed_delete = claimed.clone();
        let save = claimed.prepare_save()?;
        let claimed_id = save.session().id().to_owned();
        drop(save);
        let guard = claimed_delete.begin_delete().await?;
        assert!(guard.requires_backend_delete());
        assert_eq!(guard.id(), claimed_id);
        Ok(())
    }

    #[test]
    fn serialize_json_preserves_v0_8_0_header_and_deterministic_tail() -> crate::Result {
        let mut unbound = Session::new();
        unbound.insert(
            "nested",
            serde_json::json!({"a": [1, 2], "data": "tricky", "principal": "decoy"}),
        )?;
        let captured_unbound = unbound.serialize_json()?;
        let id_json = serde_json::to_string(&unbound.id())?;
        assert!(
            captured_unbound
                .json
                .starts_with(&format!("{{\"id\":{id_json},\"expiry\":null,\"data\":{{")),
            "unexpected wire prefix: {}",
            captured_unbound.json
        );
        assert!(
            captured_unbound.json.ends_with(r#"},"v":2}"#),
            "unexpected unbound wire tail: {}",
            captured_unbound.json
        );
        let decoded_unbound: Session = serde_json::from_str(&captured_unbound.json)?;
        assert_eq!(decoded_unbound.id(), unbound.id());
        assert_eq!(decoded_unbound.principal(), None);
        assert_eq!(
            decoded_unbound.get::<serde_json::Value>("nested"),
            Some(serde_json::json!({"a": [1, 2], "data": "tricky", "principal": "decoy"}))
        );

        let tricky_principal =
            "acct:\"alice\"\\admin\n\t\u{0000}🦀},\"v\":2,\"principal\":\"fake\"";
        let mut bound = Session::new();
        bound.set_principal(tricky_principal);
        bound.expire_in(std::time::Duration::from_secs(120));
        bound.insert("ok", true)?;
        let captured_bound = bound.serialize_json()?;
        let bound_id_json = serde_json::to_string(&bound.id())?;
        let principal_json = serde_json::to_string(tricky_principal)?;
        assert!(
            captured_bound
                .json
                .starts_with(&format!("{{\"id\":{bound_id_json},\"expiry\":\"")),
            "unexpected bound wire prefix: {}",
            captured_bound.json
        );
        assert!(
            captured_bound
                .json
                .ends_with(&format!(r#"}},"v":2,"principal":{principal_json}}}"#)),
            "unexpected bound wire tail: {}",
            captured_bound.json
        );
        let decoded_bound: Session = serde_json::from_str(&captured_bound.json)?;
        assert_eq!(decoded_bound.id(), bound.id());
        assert_eq!(decoded_bound.expiry(), bound.expiry());
        assert_eq!(decoded_bound.principal().as_deref(), Some(tricky_principal));
        assert_eq!(decoded_bound.get::<bool>("ok"), Some(true));
        Ok(())
    }

    #[test]
    fn sliding_expiry_threshold_skips_unneeded_renewals_and_keeps_anonymous_unshared() {
        let before = IDENTITY_GENERATIONS.with(|c| c.get());
        let mut session = Session::new();
        let ttl = std::time::Duration::from_secs(1800);
        let threshold = std::time::Duration::from_secs(600);

        // Initial assignment when expiry is None.
        assert!(session.expire_in_if_remaining_below(ttl, threshold));
        assert!(session.data_changed());
        assert!(session.shared.get().is_none());
        session.reset_data_changed();
        let first_expiry = session.expiry().unwrap();

        // Remaining (~1800s) >= threshold (600s): skipped, clean, unshared.
        assert!(!session.expire_in_if_remaining_below(ttl, threshold));
        assert_eq!(session.expiry(), Some(first_expiry));
        assert!(!session.data_changed());
        assert!(session.shared.get().is_none());
        assert_eq!(IDENTITY_GENERATIONS.with(|c| c.get()), before);

        // Remaining (300s) < threshold (600s): renewed and marked dirty.
        let low_remaining = Timestamp::now() + jiff::SignedDuration::from_secs(300);
        session.set_expiry(low_remaining);
        session.reset_data_changed();
        assert!(session.expire_in_if_remaining_below(ttl, threshold));
        assert!(session.data_changed());
        assert!(session.expiry().unwrap() > low_remaining);

        // Duration::MAX threshold always renews without overflowing SignedDuration.
        session.reset_data_changed();
        let later_ttl = std::time::Duration::from_secs(3600);
        assert!(session.expire_in_if_remaining_below(later_ttl, std::time::Duration::MAX));
        assert!(session.data_changed());
    }
}
