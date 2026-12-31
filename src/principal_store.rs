//! Common trait for server-side session stores that index sessions by an
//! optional application principal (such as a user or account ID) to support
//! active session listing and principal-scoped revocation across devices.

use std::future::Future;

use crate::{Result, SessionSnapshot, SessionStore};

/// A server-side [`SessionStore`] supporting principal-scoped session listing
/// and revocation.
///
/// Bind a session to a principal with [`crate::Session::set_principal`] before
/// saving:
/// - [`Self::list_principal`] inspects all active (unexpired) sessions for a principal as read-only
///   [`SessionSnapshot`]s sorted by session ID.
/// - [`Self::destroy_principal_session`] revokes one specific session ID only if it currently
///   belongs to that principal (preventing cross-principal IDOR revocation).
/// - [`Self::destroy_principal`] removes every persisted session currently associated with that
///   principal.
/// - [`Self::destroy_principal_except`] revokes every other session for that principal while
///   preserving one designated session ID (for example, the caller's newly rotated session after a
///   password change).
pub trait PrincipalSessionStore: SessionStore + Sync {
    /// Destroy all persisted sessions bound to `principal`, returning the
    /// number of removed sessions.
    fn destroy_principal(&self, principal: &str) -> impl Future<Output = Result<u64>> + Send;

    /// Destroy all persisted sessions bound to `principal` except the session
    /// whose backend session ID equals `keep_id`, returning the number of
    /// removed sessions.
    ///
    /// Pass `session.id()` (after rotating with [`crate::Session::regenerate`]
    /// and persisting, if desired) as `keep_id` to sign out all other devices
    /// while keeping the current session live. If `keep_id` does not exist or
    /// is not bound to `principal`, all sessions for `principal` are removed.
    ///
    /// Custom stores that do not override this method return
    /// [`crate::SessionError::UnsupportedOperation`]
    /// (`"destroy_principal_except"`).
    fn destroy_principal_except(
        &self,
        principal: &str,
        keep_id: &str,
    ) -> impl Future<Output = Result<u64>> + Send {
        let _ = (principal, keep_id);
        std::future::ready(Err(crate::SessionError::UnsupportedOperation(
            "destroy_principal_except",
        )))
    }

    /// Return read-only [`SessionSnapshot`]s of all active (unexpired)
    /// persisted sessions currently bound to `principal`, sorted
    /// deterministically by [`SessionSnapshot::id`] ascending.
    ///
    /// Returned snapshots allow inspecting device or login metadata stored in
    /// the session (via [`SessionSnapshot::get`] or
    /// [`SessionSnapshot::try_get`]) alongside [`SessionSnapshot::id`] and
    /// [`SessionSnapshot::expiry`] without exposing raw cookie tokens or
    /// mutable session handles.
    ///
    /// Custom stores that do not override this method return
    /// [`crate::SessionError::UnsupportedOperation`] (`"list_principal"`).
    fn list_principal(
        &self,
        principal: &str,
    ) -> impl Future<Output = Result<Vec<SessionSnapshot>>> + Send {
        let _ = principal;
        std::future::ready(Err(crate::SessionError::UnsupportedOperation(
            "list_principal",
        )))
    }

    /// Atomically destroy `session_id` **only if** it currently exists, is not
    /// expired, and is bound to `principal`.
    ///
    /// Returns `Ok(true)` if an active session bound to `principal` was
    /// revoked, or `Ok(false)` if `session_id` did not exist, was already
    /// expired, or belonged to a different principal (preventing cross-user
    /// IDOR revocation when `session_id` is supplied by a user).
    ///
    /// Custom stores that do not override this method return
    /// [`crate::SessionError::UnsupportedOperation`]
    /// (`"destroy_principal_session"`).
    fn destroy_principal_session(
        &self,
        principal: &str,
        session_id: &str,
    ) -> impl Future<Output = Result<bool>> + Send {
        let _ = (principal, session_id);
        std::future::ready(Err(crate::SessionError::UnsupportedOperation(
            "destroy_principal_session",
        )))
    }
}
