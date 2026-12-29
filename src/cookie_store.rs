use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;

use crate::{ClientSessionCodec, Result, Session, SessionError, SessionStore, StoreCapabilities};

const MAX_VALUE_LEN: usize = 3800;
const MAX_BINARY_LEN: usize = MAX_VALUE_LEN / 4 * 3;

pub(crate) struct ZeroizeSlice<'a>(pub(crate) &'a mut [u8]);

impl Drop for ZeroizeSlice<'_> {
    fn drop(&mut self) {
        self.0.fill(0);
        std::hint::black_box(&mut *self.0);
    }
}

pub(crate) struct ZeroizeVec(pub(crate) Vec<u8>);

impl std::ops::Deref for ZeroizeVec {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for ZeroizeVec {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl Drop for ZeroizeVec {
    fn drop(&mut self) {
        self.0.fill(0);
        std::hint::black_box(self.0.as_mut_slice());
    }
}

#[cfg(any(feature = "signed-cookie", feature = "encrypted-cookie"))]
pub(crate) fn max_deadline_from(
    max_lifetime: Option<std::time::Duration>,
) -> Result<Option<jiff::Timestamp>> {
    let Some(max_lifetime) = max_lifetime else {
        return Ok(None);
    };
    let signed = jiff::SignedDuration::try_from(max_lifetime)?;
    let deadline = jiff::Timestamp::now().checked_add(signed).map_err(|_| {
        SessionError::invalid_input("cookie max_lifetime exceeds the supported date range")
    })?;
    Ok(Some(deadline))
}

#[cfg(any(feature = "signed-cookie", feature = "encrypted-cookie"))]
pub(crate) fn validate_stateless_session(
    session: Session,
    max_lifetime: Option<std::time::Duration>,
) -> Option<Session> {
    let now = jiff::Timestamp::now();
    let Some(max_lifetime) = max_lifetime else {
        return if session.expiry().is_some_and(|expiry| expiry < now) {
            None
        } else {
            Some(session)
        };
    };
    let expiry = session.expiry()?;
    if expiry < now {
        return None;
    }
    if let Ok(max_signed) = jiff::SignedDuration::try_from(max_lifetime)
        && let Ok(max_deadline) = now.checked_add(max_signed)
        && expiry > max_deadline
    {
        return None;
    }
    Some(session)
}

/// An unauthenticated codec that serializes the entire session into a cookie.
///
/// # Security
///
/// This type does **not** sign, authenticate, or encrypt its output. Clients
/// can forge every field, including identity, privileges, and expiry, unless
/// the middleware authenticates the entire value before calling `load_session`.
/// Use `SignedCookieStore` or `EncryptedCookieStore` when the
/// middleware does not provide this protection. Keeping this codec separate
/// supports middleware such as Salvo's session handler, which signs cookie
/// values itself.
///
/// Data is serialized with [`postcard`] and Base64 into at most 3,800 encoded
/// bytes (matching `SignedCookieStore`), rejecting oversized sessions
/// explicitly instead of allowing browsers to silently drop >4 KB cookies.
/// Contents remain readable by the client; do not store secrets or confidential
/// personal data. Middleware must still budget for cookie names, attributes,
/// and any outer signature.
///
/// `destroy_session` and `clear_store` return
/// [`crate::SessionError::UnsupportedOperation`]. Removing a browser cookie
/// does not revoke a copied value: it can be replayed until its authenticated
/// expiry. Use a server-side store when immediate revocation is required.
/// Saving a locally destroyed session returns [`crate::SessionConflict`]
/// instead of producing another cookie; this does not revoke older values.

#[derive(Default, Debug, Clone, Copy)]
pub struct CookieStore;

impl CookieStore {
    /// constructs a new CookieStore
    pub fn new() -> Self {
        Self
    }

    /// Decode a cookie payload enforcing an explicit Base64 byte limit.
    ///
    /// Limits up to 3,800 bytes decode into a fixed stack buffer without heap
    /// allocation.
    pub fn load_with_max_len(
        cookie_value: &str,
        max_encoded_len: usize,
    ) -> Result<Option<Session>> {
        if cookie_value.len() > max_encoded_len {
            return Err(SessionError::payload_too_large(
                max_encoded_len,
                format!("encoded cookie session exceeds {max_encoded_len} bytes"),
            ));
        }
        if max_encoded_len <= MAX_VALUE_LEN {
            let mut decoded_bytes = [0_u8; MAX_BINARY_LEN];
            let decoded = ZeroizeSlice(&mut decoded_bytes);
            let len = BASE64_STANDARD
                .decode_slice(cookie_value, decoded.0)
                .map_err(|error| match error {
                    base64::DecodeSliceError::DecodeError(error) => SessionError::from(error),
                    base64::DecodeSliceError::OutputSliceTooSmall => {
                        SessionError::payload_too_large(
                            MAX_BINARY_LEN,
                            format!("decoded cookie session exceeds {MAX_BINARY_LEN} bytes"),
                        )
                    }
                })?;
            let session = Session::decode_postcard_slice(&decoded.0[..len]).map_err(|error| {
                SessionError::invalid_token(format!("malformed cookie session payload: {error}"))
            })?;
            Ok(session.validate())
        } else {
            let serialized = ZeroizeVec(BASE64_STANDARD.decode(cookie_value)?);
            let session = Session::decode_postcard_slice(&serialized).map_err(|error| {
                SessionError::invalid_token(format!("malformed cookie session payload: {error}"))
            })?;
            Ok(session.validate())
        }
    }

    /// Encode a session enforcing an explicit Base64 byte limit.
    ///
    /// Limits up to 3,800 bytes serialize into a fixed stack buffer; larger
    /// explicit budgets (for non-browser transports) use heap serialization
    /// and verify the encoded size before acknowledging changes.
    pub fn store_with_max_len(session: Session, max_encoded_len: usize) -> Result<Option<String>> {
        if session.is_destroyed() {
            return Err(crate::SessionConflict.into());
        }
        let max_binary_len = max_encoded_len / 4 * 3;
        let (cookie, revision) = if max_binary_len <= MAX_BINARY_LEN {
            let mut raw_buffer = [0_u8; MAX_BINARY_LEN];
            let buffer = ZeroizeSlice(&mut raw_buffer);
            let (serialized, revision) = session
                .serialize_bounded(&mut buffer.0[..max_binary_len])
                .map_err(|error| {
                    if matches!(error, postcard::Error::SerializeBufferFull) {
                        SessionError::payload_too_large(
                            max_encoded_len,
                            format!("encoded cookie session exceeds {max_encoded_len} bytes"),
                        )
                    } else {
                        SessionError::from(error)
                    }
                })?;
            (BASE64_STANDARD.encode(&*serialized), revision)
        } else {
            let (serialized_vec, revision) = session.serialize_postcard()?;
            let serialized = ZeroizeVec(serialized_vec);
            let encoded = BASE64_STANDARD.encode(&*serialized);
            if encoded.len() > max_encoded_len {
                return Err(SessionError::payload_too_large(
                    max_encoded_len,
                    format!("encoded cookie session exceeds {max_encoded_len} bytes"),
                ));
            }
            (encoded, revision)
        };
        if session.is_destroyed() {
            return Err(crate::SessionConflict.into());
        }
        session.acknowledge_revision(revision);
        Ok(Some(cookie))
    }
}

impl ClientSessionCodec for CookieStore {
    fn decode_session(&self, cookie_value: &str) -> Result<Option<Session>> {
        Self::load_with_max_len(cookie_value, MAX_VALUE_LEN)
    }

    fn encode_session(&self, session: Session) -> Result<Option<String>> {
        Self::store_with_max_len(session, MAX_VALUE_LEN)
    }
}

impl SessionStore for CookieStore {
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

    #[tokio::test]
    async fn creating_a_new_session_with_no_expiry() -> Result {
        let store = CookieStore::new();
        let mut session = Session::new();
        session.insert("key", "Hello")?;
        let cloned = session.clone();
        let cookie_value = store.store_session(session).await?.unwrap();
        let loaded_session = store.load_session(cookie_value).await?.unwrap();
        assert_eq!(cloned.id(), loaded_session.id());
        assert_eq!("Hello", &loaded_session.get::<String>("key").unwrap());
        assert!(!loaded_session.is_expired());
        assert!(loaded_session.validate().is_some());
        Ok(())
    }

    #[tokio::test]
    async fn updating_a_session() -> Result {
        let store = CookieStore::new();
        let mut session = Session::new();

        session.insert("key", "value")?;
        let cookie_value = store.store_session(session).await?.unwrap();

        let mut session = store.load_session(cookie_value.clone()).await?.unwrap();
        session.insert("key", "other value")?;

        let new_cookie_value = store.store_session(session).await?.unwrap();
        let session = store.load_session(new_cookie_value).await?.unwrap();
        assert_eq!(&session.get::<String>("key").unwrap(), "other value");

        Ok(())
    }

    #[tokio::test]
    async fn updating_a_session_extending_expiry() -> Result {
        let store = CookieStore::new();
        let mut session = Session::new();
        session.expire_in(Duration::from_secs(1));
        let original_expires = session.expiry().unwrap();
        let cookie_value = store.store_session(session).await?.unwrap();

        let mut session = store.load_session(cookie_value.clone()).await?.unwrap();

        assert_eq!(session.expiry().unwrap(), original_expires);
        session.expire_in(Duration::from_secs(3));
        let new_expires = session.expiry().unwrap();
        let cookie_value = store.store_session(session).await?.unwrap();

        let session = store.load_session(cookie_value.clone()).await?.unwrap();
        assert_eq!(session.expiry().unwrap(), new_expires);

        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(None, store.load_session(cookie_value).await?);

        Ok(())
    }

    #[tokio::test]
    async fn creating_a_new_session_with_expiry() -> Result {
        let store = CookieStore::new();
        let mut session = Session::new();
        session.expire_in(Duration::from_secs(3));
        session.insert("key", "value")?;
        let cloned = session.clone();

        let cookie_value = store.store_session(session).await?.unwrap();

        let loaded_session = store.load_session(cookie_value.clone()).await?.unwrap();
        assert_eq!(cloned.id(), loaded_session.id());
        assert_eq!("value", &*loaded_session.get::<String>("key").unwrap());

        assert!(!loaded_session.is_expired());

        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(None, store.load_session(cookie_value).await?);

        Ok(())
    }

    #[tokio::test]
    async fn rejects_trailing_bytes_after_session_payload() -> Result {
        let store = CookieStore::new();
        let mut session = Session::new();
        session.insert("key", "value")?;
        let cookie_value = store.store_session(session).await?.unwrap();
        let mut bytes = BASE64_STANDARD.decode(cookie_value)?;
        bytes.push(0);
        let with_trailing = BASE64_STANDARD.encode(bytes);
        assert!(store.load_session(with_trailing).await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn rejects_oversized_sessions_on_store_and_load_without_acknowledging() -> Result {
        let store = CookieStore::new();
        let mut oversized = Session::new();
        oversized.insert("blob", "x".repeat(MAX_BINARY_LEN))?;
        let observer = oversized.clone();
        assert!(store.store_session(oversized).await.is_err());
        assert!(
            observer.data_changed(),
            "rejected oversized save must keep session marked dirty"
        );

        let oversized_cookie = "A".repeat(MAX_VALUE_LEN + 4);
        assert!(store.load_session(oversized_cookie).await.is_err());

        // Custom larger transport limits still work explicitly via *_with_max_len.
        let encoded_large = CookieStore::store_with_max_len(observer, 8_192)?.unwrap();
        let loaded_large = CookieStore::load_with_max_len(&encoded_large, 8_192)?.unwrap();
        assert_eq!(
            loaded_large.get::<String>("blob").unwrap().len(),
            MAX_BINARY_LEN
        );
        Ok(())
    }

    #[test]
    fn zeroize_guards_clear_stack_and_heap_buffers_on_drop() {
        let mut stack = [0xAA_u8; 32];
        {
            let guard = ZeroizeSlice(&mut stack);
            assert_eq!(guard.0[0], 0xAA);
        }
        assert_eq!(stack, [0_u8; 32]);

        let ptr_check = {
            let mut vec_guard = ZeroizeVec(vec![0x55_u8; 16]);
            vec_guard[0] = 0xFF;
            assert_eq!(vec_guard.len(), 16);
            vec_guard.0.fill(0);
            vec_guard.0.iter().all(|&b| b == 0)
        };
        assert!(ptr_check);
    }
}
