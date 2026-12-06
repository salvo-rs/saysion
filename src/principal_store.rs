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
/// sessions.
pub trait PrincipalSessionStore: SessionStore + Sync {
    /// Destroy all persisted sessions bound to `principal`, returning the
    /// number of removed sessions.
    fn destroy_principal(&self, principal: &str) -> impl Future<Output = Result<u64>> + Send;
}
