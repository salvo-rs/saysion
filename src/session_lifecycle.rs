use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};

use async_lock::{Mutex, MutexGuardArc};

use crate::session::SessionShared;
use crate::{Result, SessionConflict};

#[derive(Default)]
struct WriteState {
    uncertain: bool,
}

#[derive(Default)]
pub(crate) struct Lifecycle {
    state: OnceLock<Arc<Mutex<WriteState>>>,
}

impl Lifecycle {
    fn lock_target(&self) -> &Arc<Mutex<WriteState>> {
        self.state
            .get_or_init(|| Arc::new(Mutex::new(WriteState::default())))
    }

    pub(crate) async fn write(
        &self,
        shared: Arc<SessionShared>,
        receipt: Option<Arc<()>>,
        uncertain_on_drop: bool,
        validate_origin: impl FnOnce() -> Result,
    ) -> Result<SessionWriteGuard> {
        let state = self.lock_target().lock_arc().await;
        if state.uncertain {
            return Err(uncertain_write());
        }
        if shared.destroy.load(Ordering::Acquire) {
            return Err(SessionConflict.into());
        }
        // The origin may have changed while waiting. A local rejection cannot
        // leave a write in flight, so validate before arming the drop guard.
        validate_origin()?;
        Ok(SessionWriteGuard {
            state,
            shared,
            receipt,
            uncertain_on_drop,
            settled: false,
        })
    }

    pub(crate) async fn delete(&self, shared: Arc<SessionShared>) -> Result<SessionDeleteGuard> {
        let state = self.lock_target().lock_arc().await;
        if state.uncertain {
            return Err(uncertain_write());
        }
        Ok(SessionDeleteGuard {
            _state: state,
            shared,
            target_id: OnceLock::new(),
            requires_backend_delete: false,
        })
    }
}

fn uncertain_write() -> crate::Error {
    crate::Error::Conflict(SessionConflict)
}

/// An asynchronous same-lineage write guard, held across backend I/O.
///
/// Obtain this with [`crate::SessionSave::begin_write`] and pass it to
/// [`crate::SessionSave::complete_with_guard`] after confirmed success. Keep it
/// alive through every backend operation, including compensating deletion.
/// This guard holds no synchronous lock across an await.
///
/// Dropping an unconfirmed creation or rotation conservatively records an
/// uncertain outcome, even if no I/O was actually dispatched. A later coordinated
/// deletion of this lineage returns an error rather than claiming to have
/// revoked a write that may still finish. Reload actual backend state or start
/// a new session after authentication. Creation authority is never refunded.
#[must_use = "hold the write guard through backend I/O and confirmed completion"]
pub struct SessionWriteGuard {
    state: MutexGuardArc<WriteState>,
    shared: Arc<SessionShared>,
    receipt: Option<Arc<()>>,
    uncertain_on_drop: bool,
    settled: bool,
}

impl SessionWriteGuard {
    /// Whether a same-lineage handle requested destruction during this write.
    ///
    /// After a successful write, stores should remove the written target when
    /// this is true, before completing the guarded save. Do not issue a cookie
    /// for that target. Coordinated deletion waits until this guard is released.
    pub fn is_destroyed(&self) -> bool {
        self.shared.destroy.load(Ordering::Acquire)
    }

    pub(crate) fn matches(&self, receipt: &Arc<()>) -> bool {
        self.receipt
            .as_ref()
            .is_some_and(|own| Arc::ptr_eq(own, receipt))
    }

    pub(crate) fn finish(&mut self) -> Result {
        // The backend has confirmed its outcome. Even if destruction won,
        // deletion can now proceed without racing an unconfirmed insert.
        self.settled = true;
        if self.is_destroyed() {
            Err(SessionConflict.into())
        } else {
            Ok(())
        }
    }

    pub(crate) fn require_cleanup(&mut self) {
        self.settled = false;
    }

    pub(crate) fn confirm_removed(&mut self) {
        self.settled = true;
    }
}

impl Drop for SessionWriteGuard {
    fn drop(&mut self) {
        if !self.settled && self.uncertain_on_drop {
            self.state.uncertain = true;
        }
    }
}

impl std::fmt::Debug for SessionWriteGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionWriteGuard").finish_non_exhaustive()
    }
}

/// A same-lineage deletion guard held until backend deletion has completed.
///
/// Obtain this with [`crate::Session::begin_delete`]. Check
/// [`Self::requires_backend_delete`] to skip redundant backend round-trips and
/// random ID generation for fresh sessions that never initiated a save; when
/// true, delete [`Self::id`] in the backend, then drop this guard. Awaiting
/// `begin_delete` waits for earlier guarded writes. Cancellation of a deletion
/// does not permit future saves: destruction has already been marked. An
/// uncertain earlier creation or rotation returns an error from `begin_delete`
/// instead of returning this guard.
#[must_use = "keep the deletion guard alive until backend deletion completes"]
pub struct SessionDeleteGuard {
    _state: MutexGuardArc<WriteState>,
    pub(crate) shared: Arc<SessionShared>,
    target_id: OnceLock<String>,
    requires_backend_delete: bool,
}

impl SessionDeleteGuard {
    pub(crate) fn set_backend_target(&mut self, id: String) {
        self.requires_backend_delete = true;
        self.target_id = OnceLock::from(id);
    }

    /// Whether a persisted or in-flight backend record may exist for this session.
    ///
    /// Returns `false` only for a locally created session that was never loaded
    /// from a store and never started a save, allowing server-side stores to
    /// skip both random identity generation and a redundant backend delete.
    /// Returns `true` for loaded sessions, saved sessions, and sessions whose
    /// first save was already claimed.
    pub fn requires_backend_delete(&self) -> bool {
        self.requires_backend_delete
    }

    /// The persisted record to delete, including an unsaved rotation's source.
    ///
    /// Prefer checking [`Self::requires_backend_delete`] before calling `id()`
    /// so never-persisted sessions avoid generating a random session ID.
    pub fn id(&self) -> &str {
        self.target_id
            .get_or_init(|| self.shared.current_id_owned())
    }
}

impl std::fmt::Debug for SessionDeleteGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionDeleteGuard").finish_non_exhaustive()
    }
}
