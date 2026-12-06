use std::collections::HashMap;
use std::convert::TryFrom;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, RwLock};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use rand::RngCore;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use time::OffsetDateTime as DateTime;

const SERVER_COOKIE_BYTES: usize = 64;
const SERVER_COOKIE_ENCODED_LEN: usize = SERVER_COOKIE_BYTES.div_ceil(3) * 4;

#[cfg(test)]
thread_local! {
    pub(crate) static SNAPSHOT_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static IDENTITY_GENERATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

struct ChainNode<T> {
    value: T,
    next: OnceLock<Box<ChainNode<T>>>,
}

/// Lock-free append-only chain allowing `&Session` methods (`id`, `expiry`)
/// to return borrowed references tied to `&self` across shared clones in 100%
/// safe Rust. Appends are serialized under `SessionShared::data`'s write lock.
struct AppendChain<T> {
    head: OnceLock<Box<ChainNode<T>>>,
}

impl<T> Default for AppendChain<T> {
    fn default() -> Self {
        Self {
            head: OnceLock::new(),
        }
    }
}

impl<T> AppendChain<T> {
    fn latest(&self) -> Option<&T> {
        let mut cur = self.head.get()?;
        while let Some(next) = cur.next.get() {
            cur = next;
        }
        Some(&cur.value)
    }

    fn push(&self, value: T) {
        let mut slot = &self.head;
        while let Some(existing) = slot.get() {
            slot = &existing.next;
        }
        let _ = slot.set(Box::new(ChainNode {
            value,
            next: OnceLock::new(),
        }));
    }

    fn clear(&mut self) {
        self.head = OnceLock::new();
    }
}

// Revisions and outgoing-cookie state share the map's lock so snapshots and
/// A validated JSON value stored without double-escaping.
///
/// In human-readable formats (such as JSON for Redis, MongoDB, and SQLx
/// backends), this serializes directly via `serde_json::value::RawValue` so
/// nested objects/arrays are embedded verbatim without escaping inner quotes.
/// In non-human-readable formats (such as `postcard` for client cookies), it
/// serializes as a raw JSON string slice.
#[derive(Debug, Clone)]
pub(crate) struct RawJson(Box<serde_json::value::RawValue>);

impl PartialEq for RawJson {
    fn eq(&self, other: &Self) -> bool {
        self.0.get() == other.0.get()
    }
}

impl Eq for RawJson {}

impl RawJson {
    pub(crate) fn from_string(value: String) -> Result<Self, serde_json::Error> {
        serde_json::value::RawValue::from_string(value).map(Self)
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
            Ok(Self(raw))
        } else {
            let s = String::deserialize(deserializer)?;
            let raw =
                serde_json::value::RawValue::from_string(s).map_err(serde::de::Error::custom)?;
            Ok(Self(raw))
        }
    }
}

// request-local clones observe one consistent lineage.
#[derive(Default, Debug)]
struct SessionData {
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
    target_principal: Option<String>,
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
    persisted_principal: RwLock<Option<String>>,
    // `(cookie_value, id)` generated lazily at most once for a fresh lineage.
    initial_identity: OnceLock<(String, String)>,
    id_chain: AppendChain<String>,
    expiry_chain: AppendChain<Option<DateTime>>,
    creation_claimed: AtomicBool,
    pub(crate) destroy: AtomicBool,
    lifecycle: crate::session_lifecycle::Lifecycle,
}

impl SessionShared {
    fn initial_pair(&self) -> &(String, String) {
        self.initial_identity.get_or_init(generate_server_identity)
    }

    fn current_id(&self) -> &str {
        match self.id_chain.latest() {
            Some(id) => id.as_str(),
            None => &self.initial_pair().1,
        }
    }

    fn current_expiry(&self) -> Option<DateTime> {
        self.expiry_chain.latest().copied().flatten()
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
    expiry: Option<DateTime>,
    data: &'a HashMap<String, RawJson>,
    principal: Option<&'a str>,
}

pub(crate) fn serialize_wire_session<S: Serializer>(
    id: &str,
    expiry: Option<DateTime>,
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

const POSTCARD_PRINCIPAL_TAG: u8 = 1;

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
        } else if let Some(principal) = self.principal {
            let mut state = serializer.serialize_struct("Session", 5)?;
            state.serialize_field("id", self.id)?;
            state.serialize_field("expiry", &self.expiry)?;
            state.serialize_field("data", self.data)?;
            state.serialize_field("principal_tag", &POSTCARD_PRINCIPAL_TAG)?;
            state.serialize_field("principal", principal)?;
            state.end()
        } else {
            let mut state = serializer.serialize_struct("Session", 3)?;
            state.serialize_field("id", self.id)?;
            state.serialize_field("expiry", &self.expiry)?;
            state.serialize_field("data", self.data)?;
            state.end()
        }
    }
}

#[derive(Deserialize)]
struct OwnedJsonWireSession {
    id: String,
    expiry: Option<DateTime>,
    data: HashMap<String, RawJson>,
    #[serde(default)]
    v: Option<u8>,
    #[serde(default)]
    principal: Option<String>,
}

#[derive(Deserialize)]
struct OwnedBinaryWireSession {
    id: String,
    expiry: Option<DateTime>,
    data: HashMap<String, RawJson>,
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
    unshared_expiry: Option<DateTime>,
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
        let id = self.id();
        let expiry = self.expiry().copied();
        match self.shared.get() {
            Some(shared) => {
                let data = shared
                    .data
                    .read()
                    .unwrap_or_else(|error| error.into_inner());
                WireSession {
                    id,
                    expiry,
                    data: &data.values,
                    principal: data.principal.as_deref(),
                }
                .serialize(serializer)
            }
            None => {
                let empty = HashMap::new();
                WireSession {
                    id,
                    expiry,
                    data: &empty,
                    principal: self.unshared_principal.as_deref(),
                }
                .serialize(serializer)
            }
        }
    }
}

impl<'de> Deserialize<'de> for Session {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let (id, expiry, data, principal) = if deserializer.is_human_readable() {
            let wire = OwnedJsonWireSession::deserialize(deserializer)?;
            let data = match wire.v {
                Some(JSON_FORMAT_VERSION) => wire.data,
                None => {
                    // Legacy v1 JSON stored every value as a JSON-encoded string
                    // (e.g. `"42"`, `"\"alice\""`). Decode one string layer so
                    // existing Redis/MongoDB/SQLx sessions migrate transparently.
                    let mut migrated = HashMap::with_capacity(wire.data.len());
                    for (key, raw) in wire.data {
                        let inner: String =
                            serde_json::from_str(raw.as_str()).map_err(serde::de::Error::custom)?;
                        let value =
                            RawJson::from_string(inner).map_err(serde::de::Error::custom)?;
                        migrated.insert(key, value);
                    }
                    migrated
                }
                Some(version) => {
                    return Err(serde::de::Error::custom(format!(
                        "unsupported session JSON format version {version}"
                    )));
                }
            };
            (wire.id, wire.expiry, data, wire.principal)
        } else {
            struct BinarySessionVisitor;

            impl<'de> serde::de::Visitor<'de> for BinarySessionVisitor {
                type Value = (
                    String,
                    Option<DateTime>,
                    HashMap<String, RawJson>,
                    Option<String>,
                );

                fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("a binary session tuple")
                }

                fn visit_seq<A: serde::de::SeqAccess<'de>>(
                    self,
                    mut seq: A,
                ) -> Result<Self::Value, A::Error> {
                    let id = seq
                        .next_element()?
                        .ok_or_else(|| serde::de::Error::invalid_length(0, &self))?;
                    let expiry = seq
                        .next_element()?
                        .ok_or_else(|| serde::de::Error::invalid_length(1, &self))?;
                    let data = seq
                        .next_element()?
                        .ok_or_else(|| serde::de::Error::invalid_length(2, &self))?;
                    let principal = match seq.next_element::<u8>() {
                        Ok(Some(POSTCARD_PRINCIPAL_TAG)) => Some(
                            seq.next_element::<String>()?
                                .ok_or_else(|| serde::de::Error::invalid_length(4, &self))?,
                        ),
                        Ok(Some(_)) => {
                            return Err(serde::de::Error::custom("invalid session principal tag"));
                        }
                        Ok(None) | Err(_) => None,
                    };
                    Ok((id, expiry, data, principal))
                }
            }

            deserializer.deserialize_tuple(5, BinarySessionVisitor)?
        };
        Ok(Self::from_wire_parts(id, expiry, data, principal))
    }
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Avoid both secrets and data locks: formatting can happen while an
        // application holds a session lock or handles a poisoned lock.
        f.debug_struct("Session")
            .field("expiry", &self.expiry())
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
    pub(crate) expiry: Option<DateTime>,
    pub(crate) principal: Option<String>,
    #[cfg(feature = "redis")]
    pub(crate) previous_principal: Option<String>,
    pub(crate) json: String,
    pub(crate) revision: SaveRevision,
}

#[cfg(feature = "redis")]
impl SerializedJson {
    pub(crate) fn expires_in(&self) -> Option<std::time::Duration> {
        expires_in_from(self.expiry)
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
pub(crate) struct PreparedTouch {
    pub(crate) id: String,
    pub(crate) expiry: Option<DateTime>,
    pub(crate) origin: Option<String>,
}

#[cfg(feature = "redis")]
impl PreparedTouch {
    pub(crate) fn expires_in(&self) -> Option<std::time::Duration> {
        expires_in_from(self.expiry)
    }
}

fn expires_in_from(expiry: Option<DateTime>) -> Option<std::time::Duration> {
    let dur = expiry? - DateTime::now_utc();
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
    let mut raw = [0u8; SERVER_COOKIE_BYTES];
    rand::rng().fill_bytes(&mut raw);
    let cookie_value = BASE64_STANDARD.encode(raw);
    let hash = blake3::hash(&raw);
    let id = BASE64_STANDARD.encode(hash.as_bytes());
    (cookie_value, id)
}

impl Session {
    fn from_wire_parts(
        id: String,
        expiry: Option<DateTime>,
        data: HashMap<String, RawJson>,
        principal: Option<String>,
    ) -> Self {
        let shared = OnceLock::new();
        if !data.is_empty() || principal.is_some() {
            let id_chain = AppendChain::default();
            id_chain.push(id.clone());
            let expiry_chain = AppendChain::default();
            if expiry.is_some() {
                expiry_chain.push(expiry);
            }
            let _ = shared.set(Arc::new(SessionShared {
                data: RwLock::new(SessionData {
                    values: Arc::new(data),
                    principal: principal.clone(),
                    ..SessionData::default()
                }),
                id_chain,
                expiry_chain,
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

    /// Decode a postcard-encoded session, accepting both the legacy 3-field
    /// `(id, expiry, data)` layout and the tagged 4-field layout carrying an
    /// optional principal while rejecting any other trailing bytes.
    pub(crate) fn decode_postcard_slice(bytes: &[u8]) -> Result<Self, postcard::Error> {
        let (wire, rest) = postcard::take_from_bytes::<OwnedBinaryWireSession>(bytes)?;
        let principal = if rest.is_empty() {
            None
        } else {
            let (&tag, after_tag) = rest
                .split_first()
                .ok_or(postcard::Error::DeserializeUnexpectedEnd)?;
            if tag != POSTCARD_PRINCIPAL_TAG {
                return Err(postcard::Error::DeserializeBadEncoding);
            }
            let (principal, trailing) = postcard::take_from_bytes::<String>(after_tag)?;
            if !trailing.is_empty() {
                return Err(postcard::Error::DeserializeBadEncoding);
            }
            Some(principal)
        };
        Ok(Self::from_wire_parts(
            wire.id,
            wire.expiry,
            wire.data,
            principal,
        ))
    }

    fn shared(&self) -> &Arc<SessionShared> {
        self.shared.get_or_init(|| {
            let id_chain = AppendChain::default();
            if let Some(id) = &self.unshared_id {
                id_chain.push(id.clone());
            }
            let expiry_chain = AppendChain::default();
            if self.unshared_expiry.is_some() {
                expiry_chain.push(self.unshared_expiry);
            }
            let initial_revision =
                u64::from(self.unshared_metadata_changed.load(Ordering::Acquire));
            Arc::new(SessionShared {
                data: RwLock::new(SessionData {
                    principal: self.unshared_principal.clone(),
                    cookie: self.unshared_cookie.clone(),
                    revision: initial_revision,
                    ..SessionData::default()
                }),
                id_chain,
                expiry_chain,
                ..SessionShared::default()
            })
        })
    }

    fn record_captured_write(&self, target_id: &str, data: &SessionData) {
        *self
            .captured_write
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some(CapturedWrite {
            target_id: target_id.to_owned(),
            target_principal: data.principal.clone(),
            rotation_from: data.rotation_from.clone(),
            cookie_generation: data.cookie_generation,
            cookie: data.cookie.clone(),
        });
    }

    fn record_captured_write_if_absent(&self) {
        let mut slot = self
            .captured_write
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if slot.is_some() {
            return;
        }
        let shared = self.shared();
        let data = shared
            .data
            .read()
            .unwrap_or_else(|error| error.into_inner());
        *slot = Some(CapturedWrite {
            target_id: shared.current_id().to_owned(),
            target_principal: data.principal.clone(),
            rotation_from: data.rotation_from.clone(),
            cookie_generation: data.cookie_generation,
            cookie: data.cookie.clone(),
        });
    }

    /// An independent persistence snapshot; request-local clones remain shared.
    pub(crate) fn snapshot(&self) -> Self {
        #[cfg(test)]
        SNAPSHOT_CALLS.with(|calls| calls.set(calls.get() + 1));
        let (values, principal) = match self.shared.get() {
            Some(shared) => {
                let data = shared
                    .data
                    .read()
                    .unwrap_or_else(|error| error.into_inner());
                (Arc::clone(&data.values), data.principal.clone())
            }
            None => (Arc::default(), self.unshared_principal.clone()),
        };
        let id = self.id().to_owned();
        let expiry = self.expiry().copied();
        self.snapshot_values_with(id, expiry, principal, values)
    }

    fn snapshot_values_with(
        &self,
        id: String,
        expiry: Option<DateTime>,
        principal: Option<String>,
        values: Arc<HashMap<String, RawJson>>,
    ) -> Self {
        let destroyed = self.is_destroyed();
        let shared = OnceLock::new();
        if !values.is_empty() || principal.is_some() || destroyed {
            let id_chain = AppendChain::default();
            id_chain.push(id.clone());
            let expiry_chain = AppendChain::default();
            if expiry.is_some() {
                expiry_chain.push(expiry);
            }
            let _ = shared.set(Arc::new(SessionShared {
                data: RwLock::new(SessionData {
                    values,
                    principal: principal.clone(),
                    ..SessionData::default()
                }),
                id_chain,
                expiry_chain,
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
        let id = shared.current_id().to_owned();
        let expiry = shared.current_expiry();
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
        let id = shared.current_id();
        let expiry = shared.current_expiry();
        let wire = WireSession {
            id,
            expiry,
            data: &data.values,
            principal: data.principal.as_deref(),
        };
        let payload = encode(&wire)?;
        let revision = SaveRevision::capture(shared, &mut data);
        self.record_captured_write(id, &data);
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
        #[cfg(feature = "redis")]
        let previous_principal = self
            .shared()
            .persisted_principal
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        Ok(SerializedJson {
            id,
            expiry,
            principal,
            #[cfg(feature = "redis")]
            previous_principal,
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
        self.serialize_with(|wire| postcard::to_slice(wire, buffer))
    }

    /// Acknowledge only the data represented by a successfully saved snapshot.
    pub(crate) fn acknowledge_revision(&self, revision: SaveRevision) {
        revision.acknowledge();
        self.unshared_metadata_changed
            .store(false, Ordering::Release);
    }

    pub(crate) fn persistence_origin(&self) -> crate::Result<Option<String>> {
        let captured = self
            .captured_write
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        let current_id = captured
            .as_ref()
            .map(|c| c.target_id.clone())
            .unwrap_or_else(|| self.id().to_owned());
        let shared = self.shared();
        let origin = shared
            .persisted_id
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        if origin.is_none() && (!self.fresh || shared.creation_claimed.load(Ordering::Acquire)) {
            return Err(crate::SessionConflict.into());
        }
        if let Some(id) = origin.as_deref()
            && id != current_id
        {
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
        Ok(origin)
    }

    #[cfg(any(
        test,
        feature = "redis",
        feature = "mongodb",
        feature = "sqlx-postgres",
        feature = "sqlx-sqlite",
        feature = "sqlx-mysql"
    ))]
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
        let current_id = shared.current_id().to_owned();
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
        let expiry = shared.current_expiry();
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
        let (target_id, target_principal, captured_rotation_from) = match captured {
            Some(c) => (c.target_id, c.target_principal, c.rotation_from),
            None => (
                shared.current_id().to_owned(),
                data.principal.clone(),
                data.rotation_from.clone(),
            ),
        };
        let mut origin = shared
            .persisted_id
            .write()
            .unwrap_or_else(|error| error.into_inner());
        // Never let a late update completion roll back a rotated identity.
        if origin.is_none() || captured_rotation_from.as_deref() == origin.as_deref() {
            *origin = Some(target_id.clone());
            *shared
                .persisted_principal
                .write()
                .unwrap_or_else(|error| error.into_inner()) = target_principal;
        }
        // If a sibling clone rotated while this write was in flight, record
        // this confirmed target as the pending rotation's persisted origin.
        if shared.current_id() != target_id && origin.as_deref() == Some(target_id.as_str()) {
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
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .map_err(|_| crate::SessionConflict)?;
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
        let target_id = self
            .captured_write
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .as_ref()
            .map(|c| c.target_id.clone())
            .unwrap_or_else(|| self.id().to_owned());
        let can_create = origin.as_deref() != Some(target_id.as_str());
        let shared = Arc::clone(self.shared());
        let guard = shared
            .lifecycle
            .write(
                Arc::clone(&shared),
                receipt,
                can_create && can_outlive_future,
            )
            .await?;
        if origin.is_some() && self.persistence_origin()? != *origin {
            return Err(crate::SessionConflict.into());
        }
        Ok(guard)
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
        let id = shared.current_id().to_owned();
        let expiry = shared.current_expiry();
        let principal = data.principal.clone();
        let snapshot =
            crate::SessionSnapshot::new(id.clone(), expiry, principal, Arc::clone(&data.values));
        let revision = SaveRevision::capture(shared, &mut data);
        self.record_captured_write(&id, &data);
        (snapshot, revision)
    }

    /// Mark this session for destruction and return its persisted deletion ID.
    ///
    /// A pending, unsaved rotation still deletes its original persisted source.
    /// A superseded clone targets only its own old ID, never a newer clone's
    /// replacement. Callers must delete this ID in the backend and remove the
    /// browser cookie. This synchronous helper only selects an ID; it does not
    /// wait for an in-flight write. Asynchronous stores must use
    /// [`Self::begin_delete`] symmetrically with guarded saving instead.
    /// This method does not perform storage I/O or revoke every descendant of
    /// an already completed rotation.
    pub fn prepare_delete(&mut self) -> String {
        let target = self
            .persistence_origin()
            .ok()
            .flatten()
            .unwrap_or_else(|| self.id().to_owned());
        self.destroy();
        target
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
        let mut guard = self.shared().lifecycle.delete().await?;
        guard.id = self
            .persistence_origin()
            .ok()
            .flatten()
            .unwrap_or_else(|| self.id().to_owned());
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
        if self.id() != expected {
            return Err(crate::SessionError::invalid_token(
                "stored session ID does not match cookie",
            ));
        }
        if self.is_expired() {
            return Ok(None);
        }
        if self.is_destroyed() {
            return Err(crate::SessionConflict.into());
        }
        let current_expiry = self.expiry().copied();
        let current_principal = self.principal();
        let isolated = match self.shared.take() {
            Some(mut arc) => {
                if let Some(unique) = Arc::get_mut(&mut arc) {
                    let data = unique
                        .data
                        .get_mut()
                        .unwrap_or_else(|error| error.into_inner());
                    data.cookie = OutgoingCookie::None;
                    data.rotation_from = None;
                    data.persisted_revision = data.revision;
                    data.uncertain_save = false;
                    data.overlapping_saves = false;
                    let persisted_principal = data.principal.clone();
                    unique.id_chain.clear();
                    unique.id_chain.push(expected.clone());
                    unique.expiry_chain.clear();
                    if current_expiry.is_some() {
                        unique.expiry_chain.push(current_expiry);
                    }
                    *unique
                        .persisted_id
                        .get_mut()
                        .unwrap_or_else(|error| error.into_inner()) = Some(expected.clone());
                    *unique
                        .persisted_principal
                        .get_mut()
                        .unwrap_or_else(|error| error.into_inner()) = persisted_principal;
                    *unique.creation_claimed.get_mut() = false;
                    *unique.destroy.get_mut() = false;
                    unique.lifecycle = crate::session_lifecycle::Lifecycle::default();
                    arc
                } else {
                    let (values, principal) = {
                        let data = arc.data.read().unwrap_or_else(|error| error.into_inner());
                        (Arc::clone(&data.values), data.principal.clone())
                    };
                    let id_chain = AppendChain::default();
                    id_chain.push(expected.clone());
                    let expiry_chain = AppendChain::default();
                    if current_expiry.is_some() {
                        expiry_chain.push(current_expiry);
                    }
                    Arc::new(SessionShared {
                        data: RwLock::new(SessionData {
                            values,
                            principal: principal.clone(),
                            ..SessionData::default()
                        }),
                        id_chain,
                        expiry_chain,
                        persisted_id: RwLock::new(Some(expected.clone())),
                        persisted_principal: RwLock::new(principal),
                        ..SessionShared::default()
                    })
                }
            }
            None => {
                let id_chain = AppendChain::default();
                id_chain.push(expected.clone());
                let expiry_chain = AppendChain::default();
                if current_expiry.is_some() {
                    expiry_chain.push(current_expiry);
                }
                Arc::new(SessionShared {
                    data: RwLock::new(SessionData {
                        principal: current_principal.clone(),
                        ..SessionData::default()
                    }),
                    id_chain,
                    expiry_chain,
                    persisted_id: RwLock::new(Some(expected.clone())),
                    persisted_principal: RwLock::new(current_principal.clone()),
                    ..SessionShared::default()
                })
            }
        };
        let shared = OnceLock::new();
        let _ = shared.set(isolated);
        self.unshared_id = Some(expected);
        self.unshared_expiry = current_expiry;
        self.unshared_principal = current_principal;
        self.unshared_cookie = OutgoingCookie::None;
        self.unshared_metadata_changed = AtomicBool::new(false);
        self.shared = shared;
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
    /// let id = session.id().to_string();
    /// let cookie_value = session.into_cookie_value().unwrap();
    /// assert_eq!(id, Session::id_from_cookie_value(&cookie_value)?);
    /// # Ok(())
    /// # }
    /// ```
    pub fn id_from_cookie_value(string: &str) -> Result<String, base64::DecodeError> {
        if string.len() != SERVER_COOKIE_ENCODED_LEN {
            return Err(base64::DecodeError::InvalidLength(string.len()));
        }
        let mut decoded = [0; SERVER_COOKIE_BYTES];
        let decoded_len = BASE64_STANDARD
            .decode_slice(string, &mut decoded)
            .map_err(|error| match error {
                base64::DecodeSliceError::DecodeError(error) => error,
                base64::DecodeSliceError::OutputSliceTooSmall => {
                    base64::DecodeError::InvalidLength(string.len())
                }
            })?;
        if decoded_len != SERVER_COOKIE_BYTES {
            return Err(base64::DecodeError::InvalidLength(string.len()));
        }
        let hash = blake3::hash(&decoded);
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

    /// Gets the session id
    ///
    /// # Example
    ///
    /// ```rust
    /// # use saysion::Session;
    /// # #[tokio::main]
    /// # async fn main() -> saysion::Result {
    /// let session = Session::new();
    /// let id = session.id().to_owned();
    /// let cookie_value = session.into_cookie_value().unwrap();
    /// assert_eq!(id, Session::id_from_cookie_value(&cookie_value)?);
    /// # Ok(()) }
    /// ```
    pub fn id(&self) -> &str {
        match self.shared.get() {
            Some(shared) => match shared.id_chain.latest() {
                Some(id) => id.as_str(),
                None => &shared.initial_pair().1,
            },
            None => match &self.unshared_id {
                Some(id) => id.as_str(),
                None => &self.shared().initial_pair().1,
            },
        }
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
        self.insert_raw(key, serde_json::to_string(&value)?)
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
        let raw = RawJson::from_string(value)?;
        let mut data = self
            .shared()
            .data
            .write()
            .unwrap_or_else(|error| error.into_inner());
        if data.values.get(key) != Some(&raw) {
            Arc::make_mut(&mut data.values).insert(key.to_string(), raw);
            data.revision = data.revision.wrapping_add(1);
        }
        Ok(())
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
    /// let old_id = session.id().to_string();
    /// session.regenerate();
    /// assert!(session.id() != &old_id);
    /// let new_id = session.id().to_string();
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
            let current_id = shared
                .id_chain
                .latest()
                .map_or_else(|| shared.initial_pair().1.as_str(), String::as_str);
            if origin_id == current_id || data.rotation_from.as_deref() == Some(origin_id) {
                data.rotation_from = origin;
            }
        }
        shared.id_chain.push(id);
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
        // Ensure an unmaterialized fresh session fixes its session ID before
        // replacing the outgoing cookie value.
        let _ = self.id();
        self.owns_cookie = true;
        let shared = self.shared();
        let mut data = shared
            .data
            .write()
            .unwrap_or_else(|error| error.into_inner());
        let unchanged = match &data.cookie {
            OutgoingCookie::Explicit(existing) => existing == &cookie_value,
            OutgoingCookie::InitialPending => shared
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

    #[cfg(feature = "redis")]
    pub(crate) fn persisted_principal(&self) -> Option<String> {
        self.shared.get().and_then(|shared| {
            shared
                .persisted_principal
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .clone()
        })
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

    /// returns the expiry timestamp of this session, if there is one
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
    pub fn expiry(&self) -> Option<&DateTime> {
        match self.shared.get() {
            Some(shared) => shared.expiry_chain.latest().and_then(|opt| opt.as_ref()),
            None => self.unshared_expiry.as_ref(),
        }
    }

    #[cfg(feature = "mongodb")]
    pub(crate) fn set_expiry_for_load(&mut self, expiry: Option<DateTime>) {
        if let Some(shared) = self.shared.get() {
            let mut data = shared
                .data
                .write()
                .unwrap_or_else(|error| error.into_inner());
            let current = shared.expiry_chain.latest().copied().flatten();
            if current != expiry {
                shared.expiry_chain.push(expiry);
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
    /// session.set_expiry(time::OffsetDateTime::now_utc());
    /// assert!(session.expiry().is_some());
    /// # Ok(()) }
    /// ```
    pub fn set_expiry(&mut self, expiry: DateTime) {
        if let Some(shared) = self.shared.get() {
            let mut data = shared
                .data
                .write()
                .unwrap_or_else(|error| error.into_inner());
            let current = shared.expiry_chain.latest().copied().flatten();
            if current != Some(expiry) {
                shared.expiry_chain.push(Some(expiry));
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
        let ttl = time::Duration::try_from(ttl)?;
        let expiry = DateTime::now_utc().checked_add(ttl).ok_or_else(|| {
            crate::SessionError::invalid_input("session expiry exceeds the supported date range")
        })?;
        self.set_expiry(expiry);
        Ok(())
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
            Some(expiry) => *expiry < DateTime::now_utc(),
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
        expires_in_from(self.expiry().copied())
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
                let cookie_state = {
                    let mut data = shared
                        .data
                        .write()
                        .unwrap_or_else(|error| error.into_inner());
                    match captured {
                        Some(c) if data.cookie_generation != c.cookie_generation => {
                            // Preserve a newer regenerate()/set_cookie_value() cookie
                            // as pending; only emit the cookie matching this confirmed write.
                            c.cookie
                        }
                        _ => std::mem::take(&mut data.cookie),
                    }
                };
                match cookie_state {
                    OutgoingCookie::None => None,
                    OutgoingCookie::Explicit(cookie) => Some(cookie),
                    OutgoingCookie::InitialPending => match Arc::try_unwrap(shared) {
                        Ok(mut unique) => Some(
                            unique
                                .initial_identity
                                .take()
                                .unwrap_or_else(generate_server_identity)
                                .0,
                        ),
                        Err(shared) => Some(shared.initial_pair().0.clone()),
                    },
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
        assert_eq!(captured.expiry, session.expiry().copied());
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
            Some(session.id())
        );
        assert_eq!(
            clone.persistence_origin().unwrap().as_deref(),
            Some(session.id())
        );
    }

    #[test]
    fn serialize_json_and_prepare_touch_capture_identity_before_sibling_rotation() -> crate::Result
    {
        let session = Session::new();
        let initial_id = session.id().to_owned();
        let mut sibling = session.clone();
        sibling.expire_in(std::time::Duration::from_secs(60));

        let captured = session.serialize_json()?;
        let initial_expiry = captured.expiry;
        assert_eq!(captured.id, initial_id);
        let parsed: Session = serde_json::from_str(&captured.json)?;
        assert_eq!(parsed.id(), captured.id);
        assert_eq!(parsed.expiry().copied(), initial_expiry);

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
        let loaded_id = loaded.id().to_owned();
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
}
