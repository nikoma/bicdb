use std::collections::BTreeMap;
use std::fmt::Debug;
use std::net::SocketAddr;

use bicdb_core::CancellationToken;

use crate::{Result, SqlErrorField, SqlNotice, SqlValue};

pub(crate) const LISTENING_CHANNELS: &str = "pg_listening_channels";

pub(crate) fn is_listening_channels_function(name: &str) -> bool {
    matches!(
        name,
        LISTENING_CHANNELS | "pg_catalog.pg_listening_channels"
    )
}

/// Diagnostic for a completed session unlock that released no owned lock.
#[doc(hidden)]
pub fn postgres_advisory_unlock_warning(
    name: &str,
    outcome: &SqlValue,
    client_min_messages: Option<&str>,
) -> Option<SqlNotice> {
    if !matches!(outcome, SqlValue::Bool(false)) {
        return None;
    }
    let mode = match name {
        "pg_advisory_unlock" => "ExclusiveLock",
        "pg_advisory_unlock_shared" => "ShareLock",
        _ => return None,
    };
    if client_min_messages.is_some_and(|level| {
        ["error", "fatal", "panic"]
            .iter()
            .any(|threshold| level.eq_ignore_ascii_case(threshold))
    }) {
        return None;
    }
    Some(SqlNotice {
        sqlstate: "01000".into(),
        message: format!("you don't own a lock of type {mode}"),
        fields: vec![SqlErrorField::Severity("WARNING".into())],
    })
}

/// One authenticated server session observable through PostgreSQL statistics.
#[derive(Clone, Debug)]
pub struct SqlBackendActivity {
    pub pid: i32,
    pub database: String,
    pub authenticated_role: String,
    pub application_name: String,
    /// The host marks sessions whose SQL login can represent other subjects.
    pub delegation_protected: bool,
    pub peer: Option<SocketAddr>,
    pub backend_start: String,
    pub state: &'static str,
    pub active_query: Option<(String, String)>,
}

/// Connection-local PostgreSQL behavior supplied by a wire-protocol runtime.
///
/// The standalone SQL engine intentionally has no process/session registry.
/// Servers that do have one provide it through this interface so built-ins
/// such as `pg_backend_pid()` and advisory locks retain PostgreSQL semantics
/// even when invoked from inside stored routines.
pub trait SqlSessionRuntime: Debug + Send + Sync {
    fn backend_pid(&self) -> i32;

    /// Committed LISTEN registrations for this session, in registration order.
    fn listening_channels(&self) -> Vec<String> {
        Vec::new()
    }

    fn execute_advisory_lock(
        &self,
        name: &str,
        args: &[SqlValue],
        cancellation: &CancellationToken,
    ) -> Result<Option<SqlValue>>;

    /// Terminate an authenticated backend through its host transport.
    /// The callback receives the target's authenticated role and cross-database status.
    fn terminate_backend(
        &self,
        _pid: i32,
        _authorize: &mut dyn FnMut(&str, bool) -> Result<()>,
    ) -> Result<bool> {
        Ok(false)
    }

    fn advisory_lock_rows(&self, database_oid: i64) -> Vec<BTreeMap<String, SqlValue>>;

    /// A bounded snapshot of live authenticated client sessions.
    fn backend_activity(&self) -> Vec<SqlBackendActivity> {
        Vec::new()
    }

    /// The host's current authenticated delegation state, independent of SQL roles.
    fn activity_caller_is_delegated(&self) -> bool {
        false
    }
}
