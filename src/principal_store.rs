//! Common trait for server-side session stores that index sessions by an
//! optional application principal (such as a user or account ID) to support
//! account-wide revocation across all active devices.

use std::future::Future;

use crate::{Result, SessionStore};

/// A server-side [`SessionStore`] supporting principal-scoped bulk revocation.
///
/// Bind a session to a principal with [`crate::Session::set_principal`] before
/// saving. Calling [`Self::destroy_principal`] removes every persisted session
/// currently associated with that principal and returns the number of removed
/// sessions. Calling [`Self::destroy_principal_except`] revokes every other
/// session for that principal while preserving one designated session ID (for
/// example, the caller's newly rotated session after a password change).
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
}
