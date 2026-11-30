//! An extended-query execution unit owns a single native transaction until
//! Sync. Flush and suspended portal fetches leave that transaction open.
use super::*;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Phase {
    Preparing,
    Executing,
}

pub(super) fn start_preparation(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
) -> Result<()> {
    if !state.in_transaction && !bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile) {
        begin_extended_transaction(server, state)?;
    }
    Ok(())
}

pub(super) fn start_execution(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    sql: &str,
) -> Result<()> {
    if bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile) {
        return Ok(());
    }
    match state.implicit_extended_transaction {
        Some(Phase::Executing) => return Ok(()),
        None if state.in_transaction => return Ok(()),
        _ => {}
    }

    if runs_outside_block(sql) {
        return finish_preparation(server, state);
    }
    start_preparation(server, state)?;
    state.implicit_extended_transaction = Some(Phase::Executing);
    Ok(())
}

/// Close the metadata-only Parse/Bind transaction without dropping its portal.
/// A real executing unit or explicit transaction remains open.
pub(super) fn finish_preparation(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
) -> Result<()> {
    if state.implicit_extended_transaction == Some(Phase::Preparing) {
        rollback_open_transaction(server, state, None)?;
    }
    Ok(())
}

fn runs_outside_block(sql: &str) -> bool {
    let normalized = normalize_executable_sql(sql);
    normalized.is_empty()
        || is_server_status_query_normalized(&normalized)
        || concurrent_index::is_concurrent_index_command(sql)
        || live_queries::parse_subscribe(sql).is_some()
        || matches!(
            normalized.split_ascii_whitespace().next(),
            Some("abort" | "commit" | "end" | "rollback" | "vacuum")
        )
        || (normalized.starts_with("reindex ")
            && normalized
                .split(|c: char| c.is_ascii_whitespace() || matches!(c, '(' | ')' | ','))
                .any(|token| token == "concurrently"))
        || [
            "alter system ",
            "create database ",
            "create tablespace ",
            "discard all",
            "drop database ",
            "drop tablespace ",
            "prepare transaction ",
            "reindex database ",
            "reindex schema ",
            "reindex system ",
        ]
        .iter()
        .any(|prefix| normalized.starts_with(prefix))
}

/// Close a failed unit immediately so pending writes, locks and exported
/// snapshots disappear even if the client delays or omits Sync.
pub(super) fn abort(server: &Arc<PgWireServer>, state: &mut ConnectionState) -> Result<()> {
    if state.implicit_extended_transaction.is_none() {
        return Ok(());
    }
    state.copy_in = None;
    let result = rollback_open_transaction(server, state, None);
    cleanup_portals(server, state);
    result
}

pub(super) fn finish(
    stream: &mut ClientStream,
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
) -> Result<()> {
    if state.implicit_extended_transaction.is_none() {
        return Ok(());
    }
    if state.failed_transaction || state.discard_until_sync {
        return abort(server, state);
    }

    let Some(tx) = state.tx.as_ref() else {
        abort(server, state)?;
        return Err(PgWireError::Server(
            "extended transaction ended without its live transaction".into(),
        ));
    };

    // The ordinary autocommit path releases an effect-free read snapshot
    // without write admission. SSI readers need their real commit decision.
    let temp_schema =
        bicdb_sql::temp_schema_for_backend(i32::try_from(state.connection_id).unwrap_or(i32::MAX));
    let read_only = tx.write_len() == 0
        && tx.broker_publish_len() == 0
        && !tx.has_deferred_hooks()
        && !tx.is_postgres_serializable()
        && state.tx_ddl_undo.is_empty()
        && state.tx_shared_role_ddl.is_empty()
        && !bicdb_sql::temp_on_commit_delete_pending(&temp_schema)
        && !bicdb_sql::temp_on_commit_drop_pending(&temp_schema);
    if read_only {
        // Commit the SQL session changes and notifications after releasing
        // the snapshot, while the empty native transaction needs no WAL.
        if let Err(error) = state
            .tx
            .take()
            .expect("checked read transaction")
            .rollback()
        {
            abort(server, state)?;
            return Err(error.into());
        }
        state.session_state.commit_transaction();
        publish_committed_notifications(server, state);
        clear_open_transaction_state(server, state);
        server
            .advisory_locks
            .release_transaction(state.connection_id);
        cleanup_portals(server, state);
        return Ok(());
    }

    let result =
        execute_server_sql_with_options_normalized(server, state, "COMMIT", "commit", false);
    if result.is_err() && state.implicit_extended_transaction.is_some() {
        abort(server, state)?;
    }
    cleanup_portals(server, state);
    for notice in &result?.notices {
        if notice.sqlstate != "25P01" || notice.message != "there is no transaction in progress" {
            notice_response(stream, notice)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extended_preparation_pins_a_view_and_releases_portals_at_sync() {
        let dir = tempfile::tempdir().unwrap();
        let server = PgWireServer::open(dir.path(), PgWireConfig::default()).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let _peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let mut stream = ClientStream::plain(listener.accept().unwrap().0);
        let mut reader = ConnectionState::new(1, "bicdb".into(), None);
        let mut writer = ConnectionState::new(2, "bicdb".into(), None);

        execute_server_sql(
            &server,
            &mut writer,
            "CREATE TABLE extended_preparation_rows(id int PRIMARY KEY)",
        )
        .unwrap();
        execute_server_sql(
            &server,
            &mut reader,
            "SET default_transaction_isolation TO 'repeatable read'",
        )
        .unwrap();

        let parse = b"p\0SELECT count(*) FROM extended_preparation_rows\0\0\0".to_vec();
        let bind = b"q\0p\0\0\0\0\0\0\0".to_vec();
        let execute = b"q\0\0\0\0\0";

        assert!(handle_frontend_message(&mut stream, &server, &mut reader, b'P', parse).unwrap());
        assert_eq!(reader.implicit_extended_transaction, Some(Phase::Preparing));
        assert!(reader.tx.as_ref().unwrap().statement_snapshot_acquired());

        execute_server_sql(
            &server,
            &mut writer,
            "INSERT INTO extended_preparation_rows VALUES (1)",
        )
        .unwrap();
        assert!(
            handle_frontend_message(&mut stream, &server, &mut reader, b'B', bind.clone()).unwrap()
        );
        let result = execute_message(execute, &server, &mut reader).unwrap();
        assert_eq!(result.result.rows, vec![vec![SqlValue::Int(0)]]);
        assert!(handle_frontend_message(&mut stream, &server, &mut reader, b'S', vec![]).unwrap());
        assert!(reader.tx.is_none());
        assert!(reader.portals.is_empty());

        assert!(handle_frontend_message(&mut stream, &server, &mut reader, b'B', bind).unwrap());
        assert!(reader.portals.contains_key("q"));
        assert!(handle_frontend_message(&mut stream, &server, &mut reader, b'S', vec![]).unwrap());
        let error = execute_message(execute, &server, &mut reader)
            .err()
            .unwrap();
        assert!(matches!(error, PgWireError::Sql(error) if error.sqlstate() == "34000"));
    }
}
