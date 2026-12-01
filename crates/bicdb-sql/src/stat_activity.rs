use std::collections::{BTreeMap, HashMap};

use crate::{BicDb, Result, SqlSessionRuntime, SqlValue};

// PostgreSQL 18 identities for catalog lookup of this virtual view.
pub(crate) const NAME: &str = "pg_stat_activity";
pub(crate) const QUALIFIED_NAME: &str = "pg_catalog.pg_stat_activity";
pub(crate) const ARRAY_TYPE_NAME: &str = "_pg_stat_activity";
pub(crate) const RELATION_OID: i64 = 12226;
pub(crate) const ARRAY_TYPE_OID: i64 = 12227;
pub(crate) const ROW_TYPE_OID: i64 = 12228;

pub(crate) const COLUMNS: &[(&str, &str)] = &[
    ("datid", "oid"),
    ("datname", "name"),
    ("pid", "int4"),
    ("leader_pid", "int4"),
    ("usesysid", "oid"),
    ("usename", "name"),
    ("application_name", "text"),
    ("client_addr", "inet"),
    ("client_hostname", "text"),
    ("client_port", "int4"),
    ("backend_start", "timestamptz"),
    ("xact_start", "timestamptz"),
    ("query_start", "timestamptz"),
    ("state_change", "timestamptz"),
    ("wait_event_type", "text"),
    ("wait_event", "text"),
    ("state", "text"),
    ("backend_xid", "xid"),
    ("backend_xmin", "xid"),
    ("query_id", "int8"),
    ("query", "text"),
    ("backend_type", "text"),
];

// Older BicDB databases could store objects in pg_catalog. Keep those objects'
// identities and reserve this set of fixed rows for the actual virtual view.
pub(crate) fn catalog_identity_available(db: &BicDb) -> Result<bool> {
    Ok(
        crate::resolve_relation_name_memoized(db, QUALIFIED_NAME).is_none()
            && crate::load_user_type(db, "pg_catalog", NAME)?.is_none()
            && crate::load_user_type(db, "pg_catalog", ARRAY_TYPE_NAME)?.is_none(),
    )
}

pub(crate) fn rows(
    db: &BicDb,
    gucs: &HashMap<String, String>,
    runtime: &dyn SqlSessionRuntime,
) -> Result<Vec<BTreeMap<String, SqlValue>>> {
    use crate::schema_meta::{
        current_user_from_gucs, normalize_role_name, role_oid, role_privilege_closure,
        session_role_is_superuser,
    };

    let activity = runtime.backend_activity();
    if activity.is_empty() {
        return Ok(Vec::new());
    }
    let caller_pid = runtime.backend_pid();
    let caller_delegated = runtime.activity_caller_is_delegated();
    let roles = role_privilege_closure(db, &current_user_from_gucs(gucs))?;
    let see_all = session_role_is_superuser(db, gucs) || roles.contains("pg_read_all_stats");
    // Use the same OID mapping as the caller's pg_database. Statistics stay
    // independent of connection authorization and other databases' locks.
    let databases: BTreeMap<_, _> = crate::catalog_rows::pg_database_rows(db)?
        .into_iter()
        .filter_map(|mut row| match (row.remove("datname"), row.remove("oid")) {
            (Some(SqlValue::String(name)), Some(oid)) => Some((name, oid)),
            _ => None,
        })
        .collect();
    let mut rows = Vec::with_capacity(activity.len());
    for backend in activity {
        let mut row: BTreeMap<_, _> = COLUMNS
            .iter()
            .map(|(name, _)| (name.to_string(), SqlValue::Null))
            .collect();
        let delegation_restricted =
            backend.pid != caller_pid && (caller_delegated || backend.delegation_protected);
        let can_read = !delegation_restricted
            && (see_all || roles.contains(&normalize_role_name(&backend.authenticated_role)));
        if let Some(oid) = databases.get(&backend.database) {
            row.insert("datid".into(), oid.clone());
        }
        row.insert("datname".into(), SqlValue::String(backend.database));
        row.insert("pid".into(), SqlValue::Int(i64::from(backend.pid)));
        row.insert(
            "usesysid".into(),
            SqlValue::Int(role_oid(&backend.authenticated_role)),
        );
        row.insert(
            "usename".into(),
            SqlValue::String(backend.authenticated_role),
        );
        if !delegation_restricted {
            row.insert(
                "application_name".into(),
                SqlValue::String(backend.application_name),
            );
        }

        // Redact before the row enters ordinary SQL projection, predicate,
        // join, or ordering evaluation, including nested routine calls.
        if can_read {
            row.insert(
                "backend_start".into(),
                SqlValue::String(backend.backend_start),
            );
            row.insert(
                "backend_type".into(),
                SqlValue::String("client backend".into()),
            );
            row.insert("state".into(), SqlValue::String(backend.state.into()));
            if let Some(peer) = backend.peer {
                row.insert(
                    "client_addr".into(),
                    SqlValue::String(peer.ip().to_string()),
                );
                row.insert("client_port".into(), SqlValue::Int(i64::from(peer.port())));
            }
            if let Some((query, start)) = backend.active_query {
                row.insert("query".into(), SqlValue::String(query));
                row.insert("query_start".into(), SqlValue::String(start));
            }
        } else {
            row.insert(
                "query".into(),
                SqlValue::String("<insufficient privilege>".into()),
            );
        }
        rows.push(row);
    }
    Ok(rows)
}
