use super::*;
use crate::postgres_fdw_transport::ScanError;
use bicdb_sql::postgres_fdw;

pub(super) fn try_execute(
    server: &PgWireServer,
    state: &ConnectionState,
    sql: &str,
    normalized: &str,
    standalone_simple_query: bool,
    cancellation: &CancellationToken,
) -> Result<Option<SqlResult>> {
    let Some(endpoint) = server.postgres_fdw.get() else {
        return Ok(None);
    };
    if !standalone_simple_query || !normalized.starts_with("select ") {
        return Ok(None);
    }
    let Some((schema, table)) = postgres_fdw::standalone_select_name(sql)? else {
        return Ok(None);
    };
    let prepared = {
        let db = server.read_db_for_transaction_progress()?;
        if !postgres_fdw::has_foreign_claim(&db, &schema, &table)? {
            return Ok(None);
        }
        if state.in_transaction
            || state.tx.is_some()
            || state.tx_fixed_snapshot
            || state.delegated_identity.is_some()
            || db.ha_role() == HaRole::Standby
            || state
                .session_state
                .default_transaction_isolation(&server.config.sql_profile)?
                != "read committed"
        {
            return Err(SqlError::Unsupported(
                "postgres_fdw requires a direct autocommit READ COMMITTED session".into(),
            )
            .into());
        }
        let security = state
            .security_context
            .as_ref()
            .ok_or_else(|| SqlError::DataException {
                sqlstate: "42501",
                message: "permission denied for foreign table scan".into(),
                data_type: None,
            })?;
        cancellation.check()?;
        let prepared = postgres_fdw::prepare_foreign_scan(
            &db,
            state.last_commit_seq,
            state.session_state.session_gucs(),
            security,
            &schema,
            &table,
        )?
        .ok_or_else(|| {
            BicDbError::TransactionConflict("foreign scan catalog binding changed".into())
        })?;
        endpoint
            .check_bound_endpoint(&prepared)
            .map_err(scan_error)?;
        prepared.check_owner(&db)?;
        prepared
    };

    let runtime = tokio::runtime::Handle::try_current().map_err(|_| {
        PgWireError::Server("postgres_fdw requires the PostgreSQL listener runtime".into())
    })?;
    let scanned = cancellation
        .blocking_wait(|| {
            runtime.block_on(endpoint.scan_bound(
                prepared,
                server.config.max_result_rows,
                cancellation,
            ))
        })?
        .map_err(scan_error)?;
    let db = server.read_db_for_transaction_progress()?;
    cancellation.check()?;
    Ok(Some(scanned.into_sql_result(&db)?))
}

fn scan_error(error: ScanError) -> PgWireError {
    match error {
        ScanError::Local(error) => error.into(),
        ScanError::Timeout => PgWireError::QueryTimedOut,
        error => PgWireError::Server(error.to_string()),
    }
}
