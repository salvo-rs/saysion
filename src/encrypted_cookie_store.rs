use std::fmt;
use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use chacha20poly1305::aead::{AeadInOut, Tag};
use chacha20poly1305::{KeyInit, XChaCha20Poly1305, XNonce};
use rand::Rng;

use crate::{ClientSessionCodec, Result, Session, SessionStore, StoreCapabilities};

const PREFIX: &str = "e1.";
const DOMAIN: &[u8] = b"saysion:encrypted-cookie:v1:";
const CONTEXT_DOMAIN: &[u8] = b"saysion:encrypted-cookie-ctx:v1:";
const KDF_CONTEXT: &str = "saysion encrypted-cookie v1 aead key";
const NONCE_LEN: usize = 24;
const TAG_LEN: usize = 16;
const HEADER_LEN: usize = NONCE_LEN + TAG_LEN;
const MAX_VALUE_LEN: usize = 3800;
const MAX_BINARY_LEN: usize = (MAX_VALUE_LEN - PREFIX.len()) / 4 * 3;

/// A client-side session store providing authenticated encryption (AEAD) via
/// `XChaCha20-Poly1305`.
///
/// Enabled by the `encrypted-cookie` Cargo feature.
///
/// Unlike [`crate::CookieStore`] and `SignedCookieStore`, session
/// identifiers, expiry timestamps, and data values are encrypted before leaving
/// the server and cannot be read or forged by clients. Each `store_session` call
/// generates a fresh 192-bit random nonce and derives a dedicated 256-bit AEAD
/// key via `BLAKE3` key derivation from at least 32 bytes of secret material.
///
/// Use [`Self::with_context`] to bind ciphertexts to a specific cookie name or
/// application domain (via AEAD additional authenticated data) so cookies cannot
/// be substituted across distinct endpoints sharing a master secret. Use
/// [`Self::with_fallback_key`] to decrypt existing cookies during key rotation
/// while encrypting all newly issued cookies under the current key.
///
/// # Security
///
/// Client-side stores have no server-side revocation state: `destroy_session`
/// and `clear_store` return
/// [`crate::SessionError::UnsupportedOperation`]. Removing a browser cookie does not revoke
/// previously copied ciphertexts before their authenticated expiry. Always set
/// a finite session expiry, and use a server-side store when immediate logout
/// or account-wide revocation is required. Saving a locally destroyed session
/// returns [`crate::SessionConflict`] without issuing a new cookie.
///
/// ```
/// use saysion::{EncryptedCookieStore, Session, SessionStore};
/// # #[tokio::main]
/// # async fn main() -> saysion::Result {
/// # let secret_key = [42_u8; 32];
/// let store = EncryptedCookieStore::new(secret_key)?.with_context("app_session");
/// let mut session = Session::new();
/// session.expire_in(std::time::Duration::from_secs(1800));
/// session.insert("secret_token", "confidential")?;
/// let cookie = store.store_session(session).await?.unwrap();
/// assert!(!cookie.contains("confidential"));
/// let loaded = store.load_session(cookie).await?.unwrap();
/// assert_eq!(
///     loaded.get::<String>("secret_token").as_deref(),
///     Some("confidential")
/// );
/// # Ok(()) }
/// ```
#[derive(Clone)]
pub struct EncryptedCookieStore {
    cipher: XChaCha20Poly1305,
    fallback_ciphers: Vec<XChaCha20Poly1305>,
    context_aad: Option<Arc<[u8]>>,
    max_lifetime: Option<std::time::Duration>,
}

impl fmt::Debug for EncryptedCookieStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncryptedCookieStore")
            .field("fallback_key_count", &self.fallback_ciphers.len())
            .field("has_context", &self.context_aad.is_some())
            .field("max_lifetime", &self.max_lifetime)
            .finish_non_exhaustive()
    }
}

impl EncryptedCookieStore {
    /// Create an encrypted cookie store from at least 32 bytes of secret key material.
    pub fn new(key: impl AsRef<[u8]>) -> Result<Self> {
        Ok(Self {
            cipher: Self::derive_cipher(key.as_ref())?,
            fallback_ciphers: Vec::new(),
            context_aad: None,
            max_lifetime: None,
        })
    }

    /// Bind ciphertexts to a cookie name or application context via AEAD AAD.
    ///
    /// Ciphertexts encrypted under a different context (or with no context)
    /// fail authentication and load as `None`.
    pub fn with_context(mut self, context: impl AsRef<[u8]>) -> Self {
        let ctx = context.as_ref();
        let mut aad = Vec::with_capacity(CONTEXT_DOMAIN.len() + 8 + ctx.len());
        aad.extend_from_slice(CONTEXT_DOMAIN);
        aad.extend_from_slice(&(ctx.len() as u64).to_le_bytes());
        aad.extend_from_slice(ctx);
        self.context_aad = Some(aad.into());
        self
    }

    /// Enforce an upper bound on cookie session lifetime without altering the
    /// `e1.` wire format.
    ///
    /// When configured:
    /// - Encoding assigns or clamps the session's authenticated expiry to at most `now +
    ///   max_lifetime` so permanent ciphertexts are never issued.
    /// - Decoding rejects ciphertexts that lack an expiry timestamp or whose expiry exceeds `now +
    ///   max_lifetime`, loading them as `None`.
    pub fn with_max_lifetime(mut self, max_lifetime: std::time::Duration) -> Self {
        self.max_lifetime = Some(max_lifetime);
        self
    }

    /// Accept cookies encrypted under an old key during key rotation without
    /// using it to encrypt newly stored cookies.
    pub fn with_fallback_key(mut self, key: impl AsRef<[u8]>) -> Result<Self> {
        self.fallback_ciphers
            .push(Self::derive_cipher(key.as_ref())?);
        Ok(self)
    }

    fn derive_cipher(bytes: &[u8]) -> Result<XChaCha20Poly1305> {
        if bytes.len() < 32 {
            return Err(crate::SessionError::invalid_input(
                "cookie encryption keys require at least 32 bytes",
            ));
        }
        let mut derived_bytes = blake3::derive_key(KDF_CONTEXT, bytes);
        let derived = crate::cookie_store::ZeroizeSlice(&mut derived_bytes);
        let key: &[u8; 32] = (&*derived.0)
            .try_into()
            .expect("BLAKE3 derive_key outputs 32 bytes");
        Ok(XChaCha20Poly1305::new(key.into()))
    }

    fn aad(&self) -> &[u8] {
        self.context_aad.as_deref().unwrap_or(DOMAIN)
    }
}

impl ClientSessionCodec for EncryptedCookieStore {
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
        let mut bytes = crate::cookie_store::ZeroizeVec(decoded);
        if bytes.len() < HEADER_LEN {
            return Ok(None);
        }
        let (header, ciphertext) = bytes.split_at_mut(HEADER_LEN);
        let (nonce_bytes, tag_bytes) = header.split_at(NONCE_LEN);
        let Ok(nonce) = XNonce::try_from(nonce_bytes) else {
            return Ok(None);
        };
        let Ok(tag) = Tag::<XChaCha20Poly1305>::try_from(tag_bytes) else {
            return Ok(None);
        };
        let aad = self.aad();

        let plaintext = if self.fallback_ciphers.is_empty() {
            if self
                .cipher
                .decrypt_inout_detached(&nonce, aad, ciphertext.into(), &tag)
                .is_err()
            {
                return Ok(None);
            }
            &*ciphertext
        } else {
            let mut candidate = crate::cookie_store::ZeroizeVec(Vec::new());
            let mut decrypted = false;
            for cipher in std::iter::once(&self.cipher).chain(&self.fallback_ciphers) {
                candidate.0.clear();
                candidate.0.extend_from_slice(ciphertext);
                if cipher
                    .decrypt_inout_detached(&nonce, aad, candidate.0.as_mut_slice().into(), &tag)
                    .is_ok()
                {
                    ciphertext.copy_from_slice(&candidate);
                    decrypted = true;
                    break;
                }
            }
            if !decrypted {
                return Ok(None);
            }
            &*ciphertext
        };

        let Ok(session) = Session::decode_postcard_slice(plaintext) else {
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
        let mut raw_buffer = [0u8; MAX_BINARY_LEN];
        let buffer = crate::cookie_store::ZeroizeSlice(&mut raw_buffer);
        let (payload_len, revision) = {
            let (header_buf, payload_buf) = buffer.0.split_at_mut(HEADER_LEN);
            let (payload, revision) = session
                .serialize_bounded_clamped(payload_buf, max_deadline)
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
            let len = payload.len();
            let (nonce_buf, tag_buf) = header_buf.split_at_mut(NONCE_LEN);
            rand::rng().fill_bytes(nonce_buf);
            let nonce = XNonce::try_from(&*nonce_buf)
                .map_err(|_| crate::SessionError::codec("invalid session AEAD nonce length"))?;
            let aad = self.aad();
            let tag = self
                .cipher
                .encrypt_inout_detached(&nonce, aad, (&mut payload_buf[..len]).into())
                .map_err(|_| crate::SessionError::codec("session AEAD encryption failed"))?;
            tag_buf.copy_from_slice(tag.as_slice());
            (len, revision)
        };
        let binary_len = HEADER_LEN + payload_len;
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

impl SessionStore for EncryptedCookieStore {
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
    use std::time::Duration;

    use super::*;

    const KEY: [u8; 32] = [77; 32];

    #[tokio::test]
    async fn confidential_roundtrip_fresh_nonces_and_expiry() -> Result {
        let store = EncryptedCookieStore::new(KEY)?;
        let mut session = Session::new();
        session.insert("secret", "super-confidential-token-value")?;
        session.expire_in(Duration::from_secs(1800));
        let expiry = session.expiry().unwrap();

        let first_cookie = store.store_session(session.clone()).await?.unwrap();
        let second_cookie = store.store_session(session.clone()).await?.unwrap();
        assert_ne!(
            first_cookie, second_cookie,
            "fresh 192-bit nonces must produce distinct ciphertexts"
        );
        assert!(first_cookie.len() <= MAX_VALUE_LEN);
        let raw_decoded = BASE64_STANDARD.decode(first_cookie.strip_prefix(PREFIX).unwrap())?;
        assert!(
            !raw_decoded
                .windows(b"confidential".len())
                .any(|w| w == b"confidential"),
            "plaintext must not appear in decoded cookie bytes"
        );

        let loaded = store.load_session(first_cookie).await?.unwrap();
        assert_eq!(
            loaded.get::<String>("secret").as_deref(),
            Some("super-confidential-token-value")
        );
        assert_eq!(loaded.expiry(), Some(expiry));
        assert!(!loaded.data_changed());

        let mut expired = Session::new();
        expired.set_expiry(jiff::Timestamp::now() - jiff::SignedDuration::from_secs(1));
        let expired_cookie = store.store_session(expired).await?.unwrap();
        assert!(store.load_session(expired_cookie).await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn rejects_tampering_cross_format_context_mismatch_and_destroyed_saves() -> Result {
        let store = EncryptedCookieStore::new(KEY)?;
        #[cfg(feature = "signed-cookie")]
        {
            let signed = crate::SignedCookieStore::new(KEY)?
                .store_session(Session::new())
                .await?
                .unwrap();
            assert!(store.load_session(signed).await?.is_none());
        }

        let cookie = store.store_session(Session::new()).await?.unwrap();
        let wrong_key = EncryptedCookieStore::new([11; 32])?;
        assert!(wrong_key.load_session(cookie.clone()).await?.is_none());

        let original = BASE64_STANDARD.decode(cookie.strip_prefix(PREFIX).unwrap())?;
        for pos in [0, NONCE_LEN, HEADER_LEN, original.len() - 1] {
            let mut tampered = original.clone();
            tampered[pos] ^= 1;
            let encoded = format!("{PREFIX}{}", BASE64_STANDARD.encode(tampered));
            assert!(store.load_session(encoded).await?.is_none());
        }

        // Context AAD binding rejects cross-cookie substitution.
        let user_store = EncryptedCookieStore::new(KEY)?.with_context("user");
        let admin_store = EncryptedCookieStore::new(KEY)?.with_context("admin");
        let user_cookie = user_store.store_session(Session::new()).await?.unwrap();
        assert!(
            user_store
                .load_session(user_cookie.clone())
                .await?
                .is_some()
        );
        assert!(
            admin_store
                .load_session(user_cookie.clone())
                .await?
                .is_none()
        );
        assert!(store.load_session(user_cookie).await?.is_none());

        // Key rotation via fallback key.
        let rotated = EncryptedCookieStore::new([88; 32])?
            .with_context("user")
            .with_fallback_key(KEY)?;
        let old_cookie = user_store.store_session(Session::new()).await?.unwrap();
        assert!(rotated.load_session(old_cookie).await?.is_some());
        let new_cookie = rotated.store_session(Session::new()).await?.unwrap();
        assert!(user_store.load_session(new_cookie).await?.is_none());

        // Destroyed session must not encrypt a new cookie.
        let mut destroyed = Session::new();
        destroyed.destroy();
        let err = store.store_session(destroyed).await.unwrap_err();
        assert!(err.downcast_ref::<crate::SessionConflict>().is_some());

        // Oversized payload rejected before allocation.
        let mut huge = Session::new();
        huge.insert("big", "X".repeat(MAX_VALUE_LEN))?;
        assert!(store.store_session(huge).await.is_err());

        // Key strength and Debug redaction.
        assert!(EncryptedCookieStore::new([0; 31]).is_err());
        let secret_store = EncryptedCookieStore::new(b"top-secret-encryption-key-material-32b")?;
        assert!(!format!("{secret_store:?}").contains("secret"));
        Ok(())
    }

    #[tokio::test]
    async fn max_lifetime_clamps_unbounded_sessions_and_preserves_e1_wire_compatibility() -> Result
    {
        let unrestricted = EncryptedCookieStore::new(KEY)?.with_context("app");
        let bounded = EncryptedCookieStore::new(KEY)?
            .with_context("app")
            .with_max_lifetime(Duration::from_secs(1800));

        let permanent_cookie = unrestricted.store_session(Session::new()).await?.unwrap();
        assert!(bounded.load_session(permanent_cookie).await?.is_none());

        let mut too_long = Session::new();
        too_long.expire_in(Duration::from_secs(7200));
        let too_long_cookie = unrestricted.store_session(too_long).await?.unwrap();
        assert!(bounded.load_session(too_long_cookie).await?.is_none());

        let mut short = Session::new();
        short.insert("secret", "within-window")?;
        short.expire_in(Duration::from_secs(300));
        let short_expiry = short.expiry();
        let short_cookie = unrestricted.store_session(short).await?.unwrap();
        let loaded_short = bounded.load_session(short_cookie).await?.unwrap();
        assert_eq!(
            loaded_short.get::<String>("secret").as_deref(),
            Some("within-window")
        );
        assert_eq!(loaded_short.expiry(), short_expiry);

        let mut unbounded_session = Session::new();
        unbounded_session.insert("secret", "auto-clamped")?;
        let observer = unbounded_session.clone();
        let clamped_cookie = bounded.store_session(unbounded_session).await?.unwrap();
        assert!(clamped_cookie.starts_with(PREFIX));
        assert!(!observer.data_changed());
        assert!(
            observer
                .expires_in()
                .is_some_and(|ttl| ttl <= Duration::from_secs(1800))
        );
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
                .get::<String>("secret")
                .as_deref(),
            Some("auto-clamped")
        );

        let mut oversized = Session::new();
        oversized.insert("huge", "X".repeat(MAX_VALUE_LEN))?;
        let oversized_observer = oversized.clone();
        assert!(bounded.store_session(oversized).await.is_err());
        assert_eq!(oversized_observer.expiry(), None);
        assert!(oversized_observer.data_changed());

        let invalid_max = EncryptedCookieStore::new(KEY)?.with_max_lifetime(Duration::MAX);
        assert!(invalid_max.store_session(Session::new()).await.is_err());
        Ok(())
    }
}
