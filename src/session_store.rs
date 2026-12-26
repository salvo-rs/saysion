use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::{Result, Session};

/// Emit only fixed operation labels and a boolean. Both successful values and
/// backend errors can contain credentials or application data. The caller's
/// tracing span supplies request correlation without a stable session label.
pub(crate) fn record_result<T>(
    backend: &'static str,
    operation: &'static str,
    result: Result<T>,
) -> Result<T> {
    tracing::debug!(
        backend,
        operation,
        success = result.is_ok(),
        "session store operation"
    );
    result
}

/// A persisted session was removed, replaced, or concurrently rotated.
///
/// Discard the stale session rather than retrying it as a newly created one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionConflict;

impl std::fmt::Display for SessionConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("session was removed or concurrently replaced")
    }
}

impl std::error::Error for SessionConflict {}

/// Capability flags describing a [`SessionStore`]'s operational semantics.
///
/// Middleware and application code can inspect [`SessionStore::capabilities`]
/// to distinguish stateful server-side stores (where `destroy_session` and
/// `clear_store` revoke sessions server-side) from stateless client-side cookie
/// codecs (where those operations are unsupported).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct StoreCapabilities {
    /// Whether `destroy_session` revokes the session server-side so copied
    /// cookies can no longer be replayed.
    pub server_side_revocation: bool,
    /// Whether `clear_store` invalidates all active sessions in the backend.
    pub supports_clear_store: bool,
}

impl StoreCapabilities {
    /// Capabilities for a stateful server-side store.
    pub const SERVER_SIDE: Self = Self {
        server_side_revocation: true,
        supports_clear_store: true,
    };

    /// Capabilities for a stateless client-side cookie codec where
    /// `destroy_session` and `clear_store` return [`crate::SessionError::UnsupportedOperation`].
    pub const CLIENT_SIDE: Self = Self {
        server_side_revocation: false,
        supports_clear_store: false,
    };

    /// Returns `true` when this store enforces server-side revocation.
    pub const fn is_server_side(&self) -> bool {
        self.server_side_revocation
    }

    /// Returns `true` when this store is a stateless client-side cookie codec.
    pub const fn is_client_side(&self) -> bool {
        !self.server_side_revocation && !self.supports_clear_store
    }
}

/// A synchronous, stateless codec that serializes sessions directly into cookie
/// values without server-side storage or revocation state.
///
/// Implemented by [`crate::CookieStore`], (with the default `signed-cookie`
/// feature) `SignedCookieStore`, and (with the `encrypted-cookie` feature)
/// `EncryptedCookieStore`. Callers using
/// a client-side codec directly can avoid async dispatch and the unsupported
/// `destroy_session`/`clear_store` methods on [`SessionStore`].
pub trait ClientSessionCodec {
    /// Decode and validate a session from a cookie value.
    fn decode_session(&self, cookie_value: &str) -> Result<Option<Session>>;

    /// Encode a session into a cookie value.
    ///
    /// Returns [`SessionConflict`] if the session has been locally destroyed.
    fn encode_session(&self, session: Session) -> Result<Option<String>>;
}

/// An async session backend.
///
/// External server-side stores can use [`Session::validate_loaded`] after a
/// trusted lookup and [`Session::prepare_save`] to capture data and persistence
/// state. [`crate::SessionSave`] supplies the source ID and acknowledges only a
/// confirmed saved snapshot. Use [`crate::SessionSave::begin_write`] and
/// [`Session::begin_delete`] symmetrically around asynchronous backend I/O.
/// Deletion identifies the source to revoke, including an unsaved rotation.
/// Backend existence and collision
/// checks must remain atomic; see [`crate::SessionSave::origin`].
///
/// Built-in stores save complete snapshots: independent requests updating the
/// same live identity do not merge fields or compare data revisions. The last
/// backend write wins. [`SessionConflict`] detects identity/lifecycle conflicts,
/// not every concurrent data update; application-level atomic state needs a
/// separate version check or atomic backend operation.
///
/// Expiry is checked on load. An already-running request may extend an expiry
/// and save while the physical record remains; a backend that has removed it
/// rejects the update. This is not a backend-independent absolute-lifetime
/// guarantee. Applications needing one must track a separate maximum lifetime.
pub trait SessionStore {
    /// Returns the operational capabilities of this store.
    ///
    /// Choose [`StoreCapabilities::SERVER_SIDE`] only when implementing both
    /// deletion operations. Cookie codecs use [`StoreCapabilities::CLIENT_SIDE`].
    fn capabilities(&self) -> StoreCapabilities;

    /// Get a session from the storage backend.
    ///
    /// The input is expected to be the value of an identifying
    /// cookie. This will then be parsed by the session middleware
    /// into a session if possible
    fn load_session(
        &self,
        cookie_value: String,
    ) -> impl Future<Output = Result<Option<Session>>> + Send;

    /// Store a session on the storage backend.
    ///
    /// The return value is the value of the cookie to store for the
    /// user that represents this session
    ///
    /// Built-in server-side stores create records only for fresh sessions and
    /// update existing records for loaded sessions. A removed or superseded
    /// record returns [`SessionConflict`]; discard it instead of recreating its
    /// authentication data. Client-side stores have no revocation state.
    fn store_session(
        &self,
        session: Session,
    ) -> impl Future<Output = Result<Option<String>>> + Send;

    /// Renews the persisted expiry metadata of an existing session without
    /// overwriting its stored `data` map when supported by the backend.
    ///
    /// Sliding-expiration middleware that extends a session's lifetime on read-only
    /// requests should call `touch_session` instead of [`Self::store_session`] when
    /// only expiry metadata changed. All built-in server-side stores, including
    /// [`crate::MemoryStore`], preserve the latest persisted data and principal
    /// when touching an existing record. Custom stores that use the default
    /// implementation save a complete snapshot instead.
    ///
    /// Fresh or rotated sessions automatically fall back to [`Self::store_session`].
    /// A removed or superseded record returns [`SessionConflict`]. Unsaved `data`
    /// mutations are neither written nor acknowledged by metadata-only touches.
    fn touch_session(
        &self,
        session: Session,
    ) -> impl Future<Output = Result<Option<String>>> + Send {
        self.store_session(session)
    }

    /// Remove a session from the session store
    ///
    /// Stateless cookie stores return [`crate::SessionError::UnsupportedOperation`].
    /// On logout, expire the browser cookie. Its copies remain valid until expiry.
    fn destroy_session(&self, _session: Session) -> impl Future<Output = Result> + Send {
        std::future::ready(Err(crate::SessionError::UnsupportedOperation(
            "destroy_session",
        )))
    }

    /// Empties the entire store, destroying all sessions
    ///
    /// Check [`StoreCapabilities::supports_clear_store`] before clearing.
    /// Stateless cookie stores return [`crate::SessionError::UnsupportedOperation`].
    fn clear_store(&self) -> impl Future<Output = Result> + Send {
        std::future::ready(Err(crate::SessionError::UnsupportedOperation(
            "clear_store",
        )))
    }
}

/// Object-safe dynamic-dispatch adapter for [`SessionStore`].
///
/// [`SessionStore`] uses native `impl Future + Send` methods to avoid per-call
/// heap allocations in generic callers. When type erasure is required (such as
/// `Arc<dyn DynSessionStore>`), use this trait;
/// every `T: SessionStore + Send + Sync` implements it automatically.
/// The shared adapter `Arc<dyn DynSessionStore>` implements
/// [`SessionStore`].
pub trait DynSessionStore: Send + Sync {
    /// Returns the operational capabilities of this store.
    fn capabilities(&self) -> StoreCapabilities;

    /// Get a session from the storage backend.
    fn load_session(
        &self,
        cookie_value: String,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Session>>> + Send + '_>>;

    /// Store a session on the storage backend.
    fn store_session(
        &self,
        session: Session,
    ) -> Pin<Box<dyn Future<Output = Result<Option<String>>> + Send + '_>>;

    /// Renews the persisted expiry metadata of an existing session.
    fn touch_session(
        &self,
        session: Session,
    ) -> Pin<Box<dyn Future<Output = Result<Option<String>>> + Send + '_>>;

    /// Remove a session from the session store.
    fn destroy_session(
        &self,
        session: Session,
    ) -> Pin<Box<dyn Future<Output = Result> + Send + '_>>;

    /// Empties the entire store, destroying all sessions.
    fn clear_store(&self) -> Pin<Box<dyn Future<Output = Result> + Send + '_>>;
}

impl<T: SessionStore + Send + Sync> DynSessionStore for T {
    fn capabilities(&self) -> StoreCapabilities {
        SessionStore::capabilities(self)
    }

    fn load_session(
        &self,
        cookie_value: String,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Session>>> + Send + '_>> {
        Box::pin(SessionStore::load_session(self, cookie_value))
    }

    fn store_session(
        &self,
        session: Session,
    ) -> Pin<Box<dyn Future<Output = Result<Option<String>>> + Send + '_>> {
        Box::pin(SessionStore::store_session(self, session))
    }

    fn touch_session(
        &self,
        session: Session,
    ) -> Pin<Box<dyn Future<Output = Result<Option<String>>> + Send + '_>> {
        Box::pin(SessionStore::touch_session(self, session))
    }

    fn destroy_session(
        &self,
        session: Session,
    ) -> Pin<Box<dyn Future<Output = Result> + Send + '_>> {
        Box::pin(SessionStore::destroy_session(self, session))
    }

    fn clear_store(&self) -> Pin<Box<dyn Future<Output = Result> + Send + '_>> {
        Box::pin(SessionStore::clear_store(self))
    }
}

impl SessionStore for Arc<dyn DynSessionStore> {
    fn capabilities(&self) -> StoreCapabilities {
        (**self).capabilities()
    }

    async fn load_session(&self, cookie_value: String) -> Result<Option<Session>> {
        (**self).load_session(cookie_value).await
    }

    async fn store_session(&self, session: Session) -> Result<Option<String>> {
        (**self).store_session(session).await
    }

    async fn touch_session(&self, session: Session) -> Result<Option<String>> {
        (**self).touch_session(session).await
    }

    async fn destroy_session(&self, session: Session) -> Result {
        (**self).destroy_session(session).await
    }

    async fn clear_store(&self) -> Result {
        (**self).clear_store().await
    }
}
