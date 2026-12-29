use std::fmt;
use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

use crate::{ClientSessionCodec, Result, Session, SessionStore, StoreCapabilities};

const PREFIX: &str = "s1.";
const DOMAIN: &[u8] = b"saysion:signed-cookie:v1:";
const CONTEXT_DOMAIN: &[u8] = b"saysion:signed-cookie-ctx:v1:";
const TAG_LEN: usize = 32;
const MAX_VALUE_LEN: usize = 3800;
const MAX_BINARY_LEN: usize = (MAX_VALUE_LEN - PREFIX.len()) / 4 * 3;

/// A client-side session store authenticated with HMAC-SHA256.
///
/// The signing key must contain at least 32 bytes of cryptographically random
/// secret material. Keep it separate from keys used by other protocols.
/// [`Self::with_context`] binds signatures to a specific cookie name or purpose
/// so values signed with a shared key cannot be substituted across cookies.
/// [`Self::with_fallback_key`] permits existing cookies to survive key rotation;
/// only the current key signs new values. Remove fallback keys after the maximum
/// lifetime of cookies signed by them.
///
/// This store verifies the MAC before deserializing and limits encoded values
/// to 3800 bytes. Middleware must still budget for the cookie name, attributes,
/// and any outer signature when enforcing browser/header limits.
///
/// # Security
///
/// Signing provides integrity, **not encryption**. Session contents are readable
/// by clients. Use a server-side store for confidential data or immediate
/// revocation: `destroy_session` and `clear_store` return
/// [`crate::SessionError::UnsupportedOperation`]. Removing a
/// browser cookie does not revoke copies. Set a finite expiry for sessions.
/// Saving a locally destroyed session returns [`crate::SessionConflict`]
/// instead of signing another value; this does not revoke older values.
///
/// This format is distinct from [`crate::CookieStore`]. Unsigned legacy values
/// are never accepted, including during key rotation. Invalid, forged, or
/// expired cookies load as `None`.
///
/// ```
/// use saysion::{Session, SessionStore, SignedCookieStore};
/// # #[tokio::main]
/// # async fn main() -> saysion::Result {
/// // Load a persistent, random secret from your application's secret manager.
/// # let secret_key = [42_u8; 32];
/// let store = SignedCookieStore::new(secret_key)?;
/// let mut session = Session::new();
/// session.expire_in(std::time::Duration::from_secs(1800));
/// session.insert("user_id", 42)?;
/// let cookie = store.store_session(session).await?.unwrap();
/// assert_eq!(
///     store
///         .load_session(cookie)
///         .await?
///         .unwrap()
///         .get::<u64>("user_id"),
///     Some(42)
/// );
/// # Ok(()) }
/// ```
#[derive(Clone)]
pub struct SignedCookieStore {
    signing_key: Hmac<Sha256>,
    fallback_keys: Vec<Hmac<Sha256>>,
    context: Option<Arc<[u8]>>,
    max_lifetime: Option<std::time::Duration>,
}

impl fmt::Debug for SignedCookieStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SignedCookieStore")
            .field("fallback_key_count", &self.fallback_keys.len())
            .field("has_context", &self.context.is_some())
            .field("max_lifetime", &self.max_lifetime)
            .finish_non_exhaustive()
    }
}

impl SignedCookieStore {
    /// Create a store using at least 32 bytes of random secret signing material.
    pub fn new(key: impl AsRef<[u8]>) -> Result<Self> {
        Ok(Self {
            signing_key: Self::key(key.as_ref())?,
            fallback_keys: Vec::new(),
            context: None,
            max_lifetime: None,
        })
    }

    /// Bind authentication tags to a cookie name or application context.
    ///
    /// Cookies signed with a different context (or with no context) will not
    /// verify even when stores share the same signing key.
    pub fn with_context(mut self, context: impl AsRef<[u8]>) -> Self {
        self.context = Some(Arc::from(context.as_ref()));
        self
    }

    /// Enforce an upper bound on cookie session lifetime without altering the
    /// `s1.` wire format.
    ///
    /// When configured:
    /// - Encoding assigns or clamps the session's authenticated expiry to at most `now +
    ///   max_lifetime` so permanent cookies are never issued.
    /// - Decoding rejects cookies that lack an expiry timestamp or whose expiry exceeds `now +
    ///   max_lifetime`, loading them as `None`.
    pub fn with_max_lifetime(mut self, max_lifetime: std::time::Duration) -> Self {
        self.max_lifetime = Some(max_lifetime);
        self
    }

    /// Accept cookies signed by an old key without using it for new cookies.
    ///
    /// Each fallback key must contain at least 32 bytes of secret material.
    pub fn with_fallback_key(mut self, key: impl AsRef<[u8]>) -> Result<Self> {
        self.fallback_keys.push(Self::key(key.as_ref())?);
        Ok(self)
    }

    fn key(bytes: &[u8]) -> Result<Hmac<Sha256>> {
        if bytes.len() < 32 {
            return Err(crate::SessionError::invalid_input(
                "cookie signing keys require at least 32 bytes",
            ));
        }
        Ok(Hmac::<Sha256>::new_from_slice(bytes)?)
    }

    fn mac(key: &Hmac<Sha256>, context: Option<&[u8]>, payload: &[u8]) -> Hmac<Sha256> {
        let mut mac = key.clone();
        match context {
            Some(ctx) => {
                mac.update(CONTEXT_DOMAIN);
                mac.update(&(ctx.len() as u64).to_le_bytes());
                mac.update(ctx);
            }
            None => mac.update(DOMAIN),
        }
        mac.update(payload);
        mac
    }
}

impl ClientSessionCodec for SignedCookieStore {
    fn decode_session(&self, cookie_value: &str) -> Result<Option<Session>> {
        if cookie_value.len() > MAX_VALUE_LEN {
            return Ok(None);
        }
        let Some(encoded) = cookie_value.strip_prefix(PREFIX) else {
            return Ok(None);
        };
        let Ok(decoded) = BASE64_STANDARD.decode(encoded) else {
            return Ok(None);
        };
        let bytes = crate::cookie_store::ZeroizeVec(decoded);
        let Some((tag, payload)) = bytes.split_at_checked(TAG_LEN) else {
            return Ok(None);
        };
        let context = self.context.as_deref();
        let authenticated = std::iter::once(&self.signing_key)
            .chain(&self.fallback_keys)
            .any(|key| Self::mac(key, context, payload).verify_slice(tag).is_ok());
        if !authenticated {
            return Ok(None);
        }
        let Ok(session) = Session::decode_postcard_slice(payload) else {
            return Ok(None);
        };
        drop(bytes);
        Ok(crate::cookie_store::validate_stateless_session(
            session,
            self.max_lifetime,
        ))
    }

    fn encode_session(&self, session: Session) -> Result<Option<String>> {
        if session.is_destroyed() {
            return Err(crate::SessionConflict.into());
        }
        let max_deadline = crate::cookie_store::max_deadline_from(self.max_lifetime)?;
        // Bound serialization before allocating output. Tag and payload share
        // one stack buffer, and Base64 appends directly to the final String.
        let mut raw_buffer = [0; MAX_BINARY_LEN];
        let buffer = crate::cookie_store::ZeroizeSlice(&mut raw_buffer);
        let (payload_len, revision) = {
            let (tag_buffer, payload_buffer) = buffer.0.split_at_mut(TAG_LEN);
            let (payload, revision) = session
                .serialize_bounded_clamped(payload_buffer, max_deadline)
                .map_err(|error| {
                    if matches!(error, postcard::Error::SerializeBufferFull) {
                        crate::SessionError::payload_too_large(
                            MAX_VALUE_LEN,
                            format!("encoded cookie session exceeds {MAX_VALUE_LEN} bytes"),
                        )
                    } else {
                        crate::SessionError::from(error)
                    }
                })?;
            let tag = Self::mac(&self.signing_key, self.context.as_deref(), payload)
                .finalize()
                .into_bytes();
            tag_buffer.copy_from_slice(&tag);
            (payload.len(), revision)
        };
        let binary_len = TAG_LEN + payload_len;
        let mut cookie = String::with_capacity(PREFIX.len() + binary_len.div_ceil(3) * 4);
        cookie.push_str(PREFIX);
        BASE64_STANDARD.encode_string(&buffer.0[..binary_len], &mut cookie);
        drop(buffer);
        if session.is_destroyed() {
            return Err(crate::SessionConflict.into());
        }
        session.acknowledge_revision(revision);
        Ok(Some(cookie))
    }
}

impl SessionStore for SignedCookieStore {
    fn capabilities(&self) -> StoreCapabilities {
        StoreCapabilities::CLIENT_SIDE
    }

    async fn load_session(&self, cookie_value: String) -> Result<Option<Session>> {
        self.decode_session(&cookie_value)
    }

    async fn store_session(&self, session: Session) -> Result<Option<String>> {
        self.encode_session(session)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: [u8; 32] = [42; 32];

    #[tokio::test]
    async fn largest_payload_keeps_the_existing_wire_format_and_size_limit() -> Result {
        let store = SignedCookieStore::new(KEY)?;
        let mut session = Session::new();
        let mut largest = 0;
        for len in MAX_BINARY_LEN - 128..MAX_BINARY_LEN {
            session.insert("large", "A".repeat(len))?;
            if postcard::to_stdvec(&session)?.len() <= MAX_BINARY_LEN - TAG_LEN {
                largest = len;
            }
        }
        assert!(largest > 0);
        session.insert("large", "A".repeat(largest))?;
        let payload = postcard::to_stdvec(&session)?;
        let tag = SignedCookieStore::mac(&store.signing_key, None, &payload)
            .finalize()
            .into_bytes();
        let mut expected = tag.to_vec();
        expected.extend_from_slice(&payload);
        let cookie = store.store_session(session.clone()).await?.unwrap();
        assert_eq!(
            cookie,
            format!("{PREFIX}{}", BASE64_STANDARD.encode(expected))
        );
        assert!(cookie.len() <= MAX_VALUE_LEN);
        assert!(store.load_session(cookie).await?.is_some());
        assert!(!session.data_changed());

        session.insert("large", "A".repeat(largest + 1))?;
        assert!(store.store_session(session.clone()).await.is_err());
        assert!(session.data_changed());
        Ok(())
    }

    #[tokio::test]
    async fn authenticated_roundtrip_and_expiry() -> Result {
        let store = SignedCookieStore::new(KEY)?;
        let mut session = Session::new();
        session.insert("user_id", 42_u64)?;
        session.expire_in(std::time::Duration::from_secs(1800));
        let expiry = session.expiry().unwrap();
        let cookie = store.store_session(session).await?.unwrap();
        assert!(cookie.len() <= MAX_VALUE_LEN);
        let loaded = store.load_session(cookie).await?.unwrap();
        assert_eq!(loaded.get::<u64>("user_id"), Some(42));
        assert_eq!(loaded.expiry(), Some(expiry));
        assert!(!loaded.data_changed());

        let mut expired = Session::new();
        expired.set_expiry(jiff::Timestamp::now() - jiff::SignedDuration::from_secs(1));
        let cookie = store.store_session(expired).await?.unwrap();
        assert!(store.load_session(cookie).await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn rejects_forgery_tampering_and_wrong_keys() -> Result {
        let store = SignedCookieStore::new(KEY)?;
        let mut forged = Session::new();
        forged.insert("role", "admin")?;
        let unsigned = crate::CookieStore::new()
            .store_session(forged)
            .await?
            .unwrap();
        assert!(store.load_session(unsigned.clone()).await?.is_none());
        assert!(
            store
                .load_session(format!("{PREFIX}{unsigned}"))
                .await?
                .is_none()
        );

        let cookie = store.store_session(Session::new()).await?.unwrap();
        let wrong_key = SignedCookieStore::new([99; 32])?;
        assert!(wrong_key.load_session(cookie.clone()).await?.is_none());
        let original = BASE64_STANDARD.decode(cookie.strip_prefix(PREFIX).unwrap())?;
        for position in [0, TAG_LEN, original.len() - 1] {
            let mut bytes = original.clone();
            bytes[position] ^= 1;
            let tampered = format!("{PREFIX}{}", BASE64_STANDARD.encode(bytes));
            assert!(store.load_session(tampered).await?.is_none());
        }
        Ok(())
    }

    #[tokio::test]
    async fn fallback_keys_verify_but_never_sign() -> Result {
        let old = SignedCookieStore::new(KEY)?;
        let current = SignedCookieStore::new([99; 32])?;
        let rotating = current.clone().with_fallback_key(KEY)?;
        let old_cookie = old.store_session(Session::new()).await?.unwrap();
        assert!(rotating.load_session(old_cookie.clone()).await?.is_some());
        assert!(current.load_session(old_cookie).await?.is_none());
        let new_cookie = rotating.store_session(Session::new()).await?.unwrap();
        assert!(current.load_session(new_cookie.clone()).await?.is_some());
        assert!(old.load_session(new_cookie).await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn rejects_malformed_versions_and_oversized_cookies() -> Result {
        let store = SignedCookieStore::new(KEY)?;
        for value in ["", "s2.AAAA", "s1.!", "s1.AAAA"] {
            assert!(store.load_session(value.to_string()).await?.is_none());
        }
        assert!(
            store
                .load_session("A".repeat(MAX_VALUE_LEN + 1))
                .await?
                .is_none()
        );
        let mut large = Session::new();
        large.insert("large", "A".repeat(MAX_VALUE_LEN))?;
        assert!(store.store_session(large).await.is_err());

        for payload in [&b"invalid postcard"[..], &b""[..]] {
            let tag = SignedCookieStore::mac(&store.signing_key, None, payload)
                .finalize()
                .into_bytes();
            let mut bytes = tag.to_vec();
            bytes.extend_from_slice(payload);
            assert!(
                store
                    .load_session(format!("{PREFIX}{}", BASE64_STANDARD.encode(bytes)))
                    .await?
                    .is_none()
            );
        }

        // Even authenticated payloads must contain exactly one session.
        let mut trailing = postcard::to_stdvec(&Session::new())?;
        trailing.push(0);
        let tag = SignedCookieStore::mac(&store.signing_key, None, &trailing)
            .finalize()
            .into_bytes();
        let mut bytes = tag.to_vec();
        bytes.extend_from_slice(&trailing);
        assert!(
            store
                .load_session(format!("{PREFIX}{}", BASE64_STANDARD.encode(bytes)))
                .await?
                .is_none()
        );
        Ok(())
    }

    #[test]
    fn requires_strong_keys_and_redacts_debug() -> Result {
        assert!(SignedCookieStore::new([]).is_err());
        assert!(SignedCookieStore::new([0; 31]).is_err());
        assert!(
            SignedCookieStore::new(KEY)?
                .with_fallback_key([0; 31])
                .is_err()
        );
        let store = SignedCookieStore::new(b"a-secret-key-that-must-never-be-logged")?;
        assert!(!format!("{store:?}").contains("secret"));
        Ok(())
    }

    #[tokio::test]
    async fn context_binding_prevents_cross_cookie_substitution() -> Result {
        let uncontextualized = SignedCookieStore::new(KEY)?;
        let user_store = SignedCookieStore::new(KEY)?.with_context("user_session");
        let admin_store = SignedCookieStore::new(KEY)?.with_context("admin_session");
        let empty_ctx_store = SignedCookieStore::new(KEY)?.with_context("");

        let mut user_session = Session::new();
        user_session.insert("role", "member")?;
        let user_cookie = user_store.store_session(user_session).await?.unwrap();

        assert_eq!(
            user_store
                .load_session(user_cookie.clone())
                .await?
                .unwrap()
                .get::<String>("role")
                .as_deref(),
            Some("member")
        );
        assert!(
            admin_store
                .load_session(user_cookie.clone())
                .await?
                .is_none()
        );
        assert!(uncontextualized.load_session(user_cookie).await?.is_none());

        let unctx_cookie = uncontextualized
            .store_session(Session::new())
            .await?
            .unwrap();
        assert!(
            user_store
                .load_session(unctx_cookie.clone())
                .await?
                .is_none()
        );
        assert!(empty_ctx_store.load_session(unctx_cookie).await?.is_none());

        // Fallback key rotation still works within the matching context only.
        let rotated_user = SignedCookieStore::new([99; 32])?
            .with_context("user_session")
            .with_fallback_key(KEY)?;
        let rotated_admin = SignedCookieStore::new([99; 32])?
            .with_context("admin_session")
            .with_fallback_key(KEY)?;
        let legacy_user_cookie = user_store.store_session(Session::new()).await?.unwrap();
        assert!(
            rotated_user
                .load_session(legacy_user_cookie.clone())
                .await?
                .is_some()
        );
        assert!(
            rotated_admin
                .load_session(legacy_user_cookie)
                .await?
                .is_none()
        );
        Ok(())
    }

    #[tokio::test]
    async fn max_lifetime_clamps_unbounded_sessions_and_preserves_s1_wire_compatibility() -> Result
    {
        use std::time::Duration;

        let unrestricted = SignedCookieStore::new(KEY)?.with_context("app");
        let bounded = SignedCookieStore::new(KEY)?
            .with_context("app")
            .with_max_lifetime(Duration::from_secs(1800));

        // 1. Existing permanent and overly long cookies from an unrestricted store
        // are rejected on load when max_lifetime is configured, while compliant
        // existing s1. cookies load seamlessly.
        let permanent_cookie = unrestricted.store_session(Session::new()).await?.unwrap();
        assert!(bounded.load_session(permanent_cookie).await?.is_none());

        let mut too_long = Session::new();
        too_long.expire_in(Duration::from_secs(7200));
        let too_long_cookie = unrestricted.store_session(too_long).await?.unwrap();
        assert!(bounded.load_session(too_long_cookie).await?.is_none());

        let mut short = Session::new();
        short.insert("uid", 7_u64)?;
        short.expire_in(Duration::from_secs(300));
        let short_expiry = short.expiry();
        let short_cookie = unrestricted.store_session(short).await?.unwrap();
        let loaded_short = bounded.load_session(short_cookie).await?.unwrap();
        assert_eq!(loaded_short.get::<u64>("uid"), Some(7));
        assert_eq!(loaded_short.expiry(), short_expiry);

        // 2. Encoding a session without expiry (or with expiry > max_lifetime)
        // clamps its authenticated expiry and preserves standard s1. wire format.
        let mut unbounded_session = Session::new();
        unbounded_session.insert("uid", 99_u64)?;
        let observer = unbounded_session.clone();
        let clamped_cookie = bounded.store_session(unbounded_session).await?.unwrap();
        assert!(clamped_cookie.starts_with(PREFIX));
        assert!(!observer.data_changed());
        assert!(
            observer
                .expires_in()
                .is_some_and(|ttl| ttl <= Duration::from_secs(1800))
        );
        // Forward-compatible with unrestricted SignedCookieStore as well.
        let loaded_by_unrestricted = unrestricted
            .load_session(clamped_cookie.clone())
            .await?
            .unwrap();
        assert_eq!(loaded_by_unrestricted.expiry(), observer.expiry());
        assert_eq!(
            bounded
                .load_session(clamped_cookie)
                .await?
                .unwrap()
                .get::<u64>("uid"),
            Some(99)
        );

        // 3. Oversized failed encode leaves live session expiry untouched.
        let mut oversized = Session::new();
        oversized.insert("huge", "X".repeat(MAX_VALUE_LEN))?;
        let oversized_observer = oversized.clone();
        assert!(bounded.store_session(oversized).await.is_err());
        assert_eq!(oversized_observer.expiry(), None);
        assert!(oversized_observer.data_changed());

        // 4. Out-of-range max_lifetime fails cleanly without panicking.
        let invalid_max = SignedCookieStore::new(KEY)?.with_max_lifetime(Duration::MAX);
        assert!(invalid_max.store_session(Session::new()).await.is_err());
        Ok(())
    }
}
