use saysion::{
    ActiveSessionStore, MemoryStore, PrincipalSessionStore, Session, SessionConflict,
    SessionDeleteGuard, SessionSave, SessionSnapshot, SessionStore, SessionWriteGuard,
    SignedCookieStore,
};

async fn typecheck_principal_and_active_traits<S>(store: &S) -> saysion::Result<u64>
where
    S: PrincipalSessionStore + ActiveSessionStore,
{
    let _snapshots: Vec<SessionSnapshot> = store.list_principal("user:1").await?;
    let _revoked_one: bool = store.destroy_principal_session("user:1", "sid-1").await?;
    let _removed = store.destroy_principal_except("user:1", "keep-id").await?;
    store.count_active().await
}

// Type-check the asynchronous coordination API without driving any future or
// pretending to perform a backend write/deletion in this consumer fixture.
async fn typecheck_guarded_write(save: SessionSave) -> saysion::Result {
    let write: SessionWriteGuard = save.begin_write().await?;
    let _destroyed = write.is_destroyed();
    let _complete: fn(SessionSave, SessionWriteGuard) -> saysion::Result<Option<String>> =
        SessionSave::complete_with_guard;
    let _removed: fn(SessionSave, SessionWriteGuard) -> saysion::Result =
        SessionSave::confirm_removed;
    drop(write);
    drop(save);
    Ok(())
}

async fn typecheck_guarded_delete(mut session: Session) -> saysion::Result {
    let deletion: SessionDeleteGuard = session.begin_delete().await?;
    let _needs_backend: bool = deletion.requires_backend_delete();
    let _target: &str = deletion.id();
    Ok(())
}

fn main() -> saysion::Result {
    let store =
        SignedCookieStore::new([42; 32])?.with_max_lifetime(std::time::Duration::from_secs(3600));
    let mut session = Session::new();
    let _renewed: bool = session.expire_in_if_remaining_below(
        std::time::Duration::from_secs(1800),
        std::time::Duration::from_secs(600),
    );
    let _try_renewed: bool = session.try_expire_in_if_remaining_below(
        std::time::Duration::from_secs(1800),
        std::time::Duration::from_secs(600),
    )?;
    session.insert("user_id", 42_u64)?;
    assert!(session.needs_persist());
    let _save = store.store_session(session);
    let _conflict = SessionConflict;

    let pending: SessionSave = Session::new().prepare_save()?;
    pending.validate_current()?;
    let snapshot: &SessionSnapshot = pending.session();
    let cloned_snapshot: SessionSnapshot = snapshot.clone();
    assert_eq!(cloned_snapshot.id(), snapshot.id());
    let _captured_value: Option<&str> = cloned_snapshot.get_raw("user_id");
    let _typed_value: Option<u64> = cloned_snapshot.get("user_id");
    let _try_typed_value: Option<u64> = cloned_snapshot.try_get("user_id")?;
    let _has_key: bool = cloned_snapshot.contains_key("user_id");
    let _len: usize = cloned_snapshot.len();
    let _empty: bool = cloned_snapshot.is_empty();
    let _principal: Option<&str> = cloned_snapshot.principal();
    let _captured_expiry: Option<&saysion::jiff::Timestamp> = cloned_snapshot.expiry();
    assert!(pending.origin().is_none());
    // No backend write is performed here, so do not complete this token.
    // Type-check completion, trusted loading, and source-aware deletion too.
    let _complete: fn(SessionSave) -> Option<String> = SessionSave::complete;
    let _load: fn(Session, &str) -> saysion::Result<Option<Session>> = Session::validate_loaded;
    let _delete: fn(&mut Session) -> saysion::Result<String> = Session::prepare_delete;
    let _guarded_protocol = (
        typecheck_guarded_write,
        typecheck_guarded_delete,
        typecheck_principal_and_active_traits::<MemoryStore>,
    );
    Ok(())
}
