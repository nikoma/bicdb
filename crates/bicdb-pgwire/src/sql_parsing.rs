//! Split out of the parent module to keep files digestible; behavior
//! unchanged. Items are re-exported from the parent via `pub(crate) use`.
use super::*;
#[allow(unused_imports)]
use crate::*;

pub(crate) fn parse_advisory_lock_call(sql: &str) -> Result<Option<AdvisoryLockCall>> {
    parse_advisory_lock_call_with(sql, advisory_integer_expr)
}

pub(crate) fn parse_advisory_lock_call_with(
    sql: &str,
    mut evaluate: impl FnMut(&Expr) -> Result<Option<i64>>,
) -> Result<Option<AdvisoryLockCall>> {
    if !contains_advisory_lock_function(sql) {
        return Ok(None);
    }
    // Only SELECT can be a direct lock call. Dollar-quoted routine bodies and
    // catalog string literals may mention a lock function without invoking it.
    // Do not feed DO or other extension statements to the generic SQL parser.
    let tokens = sqlparser::tokenizer::Tokenizer::new(&PostgreSqlDialect {}, sql)
        .tokenize()
        .map_err(|error| PgWireError::Sql(SqlError::InvalidSql(error.to_string())))?;
    if !matches!(tokens.iter().find(|token| !matches!(token, sqlparser::tokenizer::Token::Whitespace(_))),
        Some(sqlparser::tokenizer::Token::Word(word)) if word.keyword == sqlparser::keywords::Keyword::SELECT)
    {
        return Ok(None);
    }
    // This fast path implements a direct SELECT of one advisory-lock function.
    // A function definition can legitimately mention pg_advisory_unlock inside
    // a dollar-quoted body, and a simple-query migration can contain that
    // definition alongside statements sqlparser does not understand. Parsing
    // the entire batch here made the body text change whether earlier, valid
    // statements were accepted.
    if split_sql_statements(sql).len() != 1 {
        return Ok(None);
    }
    let mut statements = Parser::parse_sql(&PostgreSqlDialect {}, sql)
        .map_err(|error| PgWireError::Sql(SqlError::InvalidSql(error.to_string())))?;
    let [Statement::Query(query)] = statements.as_mut_slice() else {
        return Ok(None);
    };
    let SetExpr::Select(select) = query.body.as_mut() else {
        return Ok(None);
    };
    if !select.from.is_empty() || select.projection.len() != 1 {
        return Ok(None);
    }
    let SelectItem::UnnamedExpr(Expr::Function(function)) = &select.projection[0] else {
        return Ok(None);
    };
    let name = function
        .name
        .to_string()
        .trim_matches('"')
        .to_ascii_lowercase();
    let name = name.strip_prefix("pg_catalog.").unwrap_or(&name);
    let operation = match name {
        "pg_advisory_lock" => AdvisoryLockOperation::Acquire {
            mode: AdvisoryLockMode::Exclusive,
            scope: AdvisoryLockScope::Session,
            try_only: false,
        },
        "pg_advisory_lock_shared" => AdvisoryLockOperation::Acquire {
            mode: AdvisoryLockMode::Shared,
            scope: AdvisoryLockScope::Session,
            try_only: false,
        },
        "pg_try_advisory_lock" => AdvisoryLockOperation::Acquire {
            mode: AdvisoryLockMode::Exclusive,
            scope: AdvisoryLockScope::Session,
            try_only: true,
        },
        "pg_try_advisory_lock_shared" => AdvisoryLockOperation::Acquire {
            mode: AdvisoryLockMode::Shared,
            scope: AdvisoryLockScope::Session,
            try_only: true,
        },
        "pg_advisory_xact_lock" => AdvisoryLockOperation::Acquire {
            mode: AdvisoryLockMode::Exclusive,
            scope: AdvisoryLockScope::Transaction,
            try_only: false,
        },
        "pg_advisory_xact_lock_shared" => AdvisoryLockOperation::Acquire {
            mode: AdvisoryLockMode::Shared,
            scope: AdvisoryLockScope::Transaction,
            try_only: false,
        },
        "pg_try_advisory_xact_lock" => AdvisoryLockOperation::Acquire {
            mode: AdvisoryLockMode::Exclusive,
            scope: AdvisoryLockScope::Transaction,
            try_only: true,
        },
        "pg_try_advisory_xact_lock_shared" => AdvisoryLockOperation::Acquire {
            mode: AdvisoryLockMode::Shared,
            scope: AdvisoryLockScope::Transaction,
            try_only: true,
        },
        "pg_advisory_unlock" => AdvisoryLockOperation::Unlock {
            mode: AdvisoryLockMode::Exclusive,
        },
        "pg_advisory_unlock_shared" => AdvisoryLockOperation::Unlock {
            mode: AdvisoryLockMode::Shared,
        },
        "pg_advisory_unlock_all" => AdvisoryLockOperation::UnlockAll,
        _ => return Ok(None),
    };
    let args = match &function.args {
        FunctionArguments::List(list) => list
            .args
            .iter()
            .map(|arg| match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Ok(expr),
                _ => Err(PgWireError::Sql(SqlError::InvalidSql(format!(
                    "{name} expects positional integer arguments"
                )))),
            })
            .collect::<Result<Vec<_>>>()?,
        _ => Vec::new(),
    };
    let key = if matches!(operation, AdvisoryLockOperation::UnlockAll) {
        if !args.is_empty() {
            return Err(SqlError::InvalidSql(format!("{name} expects no arguments")).into());
        }
        None
    } else {
        match args.as_slice() {
            [value] => evaluate(value)?.map(AdvisoryLockKey::BigInt),
            [left, right] => match (evaluate(left)?, evaluate(right)?) {
                (Some(left), Some(right)) => Some(AdvisoryLockKey::IntPair(
                    i32::try_from(left).map_err(|_| {
                        PgWireError::Sql(SqlError::InvalidSql(format!(
                            "{name} integer key is out of range"
                        )))
                    })?,
                    i32::try_from(right).map_err(|_| {
                        PgWireError::Sql(SqlError::InvalidSql(format!(
                            "{name} integer key is out of range"
                        )))
                    })?,
                )),
                _ => None,
            },
            _ => {
                return Err(SqlError::InvalidSql(format!(
                    "{name} expects one bigint or two integer arguments"
                ))
                .into());
            }
        }
    };
    Ok(Some(AdvisoryLockCall {
        operation,
        key,
        result_name: match name {
            "pg_advisory_lock" => "pg_advisory_lock",
            "pg_advisory_lock_shared" => "pg_advisory_lock_shared",
            "pg_try_advisory_lock" => "pg_try_advisory_lock",
            "pg_try_advisory_lock_shared" => "pg_try_advisory_lock_shared",
            "pg_advisory_xact_lock" => "pg_advisory_xact_lock",
            "pg_advisory_xact_lock_shared" => "pg_advisory_xact_lock_shared",
            "pg_try_advisory_xact_lock" => "pg_try_advisory_xact_lock",
            "pg_try_advisory_xact_lock_shared" => "pg_try_advisory_xact_lock_shared",
            "pg_advisory_unlock" => "pg_advisory_unlock",
            "pg_advisory_unlock_shared" => "pg_advisory_unlock_shared",
            "pg_advisory_unlock_all" => "pg_advisory_unlock_all",
            _ => unreachable!(),
        },
    }))
}

/// Whether the text holds no statement at all (only whitespace, `;` and
/// comments) — what `split_sql_statements(sql).is_empty()` answers, without
/// building the statement list. Quoted or dollar-quoted text counts as a
/// statement, so anything that is not a comment or separator is one.
pub(crate) fn sql_is_blank(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut idx = 0usize;
    while idx < bytes.len() {
        match bytes[idx] {
            b';' => idx += 1,
            byte if byte.is_ascii_whitespace() => idx += 1,
            b'-' if bytes.get(idx + 1) == Some(&b'-') => {
                idx += 2;
                while idx < bytes.len() && bytes[idx] != b'\n' {
                    idx += 1;
                }
            }
            b'/' if bytes.get(idx + 1) == Some(&b'*') => {
                idx += 2;
                while idx + 1 < bytes.len() && !(bytes[idx] == b'*' && bytes[idx + 1] == b'/') {
                    idx += 1;
                }
                idx = (idx + 2).min(bytes.len());
            }
            _ => return false,
        }
    }
    true
}

pub(crate) fn contains_advisory_lock_function(sql: &str) -> bool {
    // Both names contain "advisory"; scan for it case-insensitively before
    // paying for a lowercase copy of the whole text.
    if !contains_ascii_case_insensitive(sql, "advisory") {
        return false;
    }
    let lower = sql.to_ascii_lowercase();
    lower.contains("pg_advisory") || lower.contains("pg_try_advisory")
}

/// `haystack.to_ascii_lowercase().contains(needle)` without the copy
/// (`needle` must already be lowercase ASCII).
pub(crate) fn contains_ascii_case_insensitive(haystack: &str, needle: &str) -> bool {
    let needle = needle.as_bytes();
    if needle.is_empty() {
        return true;
    }
    haystack
        .as_bytes()
        .windows(needle.len())
        .any(|window| window.eq_ignore_ascii_case(needle))
}

pub(crate) fn advisory_integer_expr(expr: &Expr) -> Result<Option<i64>> {
    match expr {
        Expr::Value(value) => match &value.value {
            Value::Number(value, _) => value
                .parse::<i64>()
                .map(Some)
                .map_err(|_| SqlError::InvalidSql("invalid advisory lock key".to_string()).into()),
            Value::Null => Ok(None),
            _ => {
                Err(SqlError::InvalidSql("advisory lock key must be an integer".to_string()).into())
            }
        },
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => match advisory_integer_expr(expr)? {
            Some(value) => value.checked_neg().map(Some).ok_or_else(|| {
                SqlError::InvalidSql("advisory lock key is out of range".to_string()).into()
            }),
            None => Ok(None),
        },
        Expr::Nested(expr) | Expr::Cast { expr, .. } => advisory_integer_expr(expr),
        Expr::Function(function) if function.name.to_string().eq_ignore_ascii_case("hashtext") => {
            let FunctionArguments::List(list) = &function.args else {
                return Err(
                    SqlError::InvalidSql("hashtext expects one argument".to_string()).into(),
                );
            };
            let [FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(value)))] =
                list.args.as_slice()
            else {
                return Err(
                    SqlError::InvalidSql("hashtext expects one text argument".to_string()).into(),
                );
            };
            let Value::SingleQuotedString(value) = &value.value else {
                return Err(
                    SqlError::InvalidSql("hashtext expects one text argument".to_string()).into(),
                );
            };
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            value.hash(&mut hasher);
            Ok(Some(i64::from(hasher.finish() as i32)))
        }
        _ => Err(SqlError::InvalidSql("advisory lock key must be an integer".to_string()).into()),
    }
}

/// The transaction modes of a normalized `BEGIN` / `START TRANSACTION`
/// (`read only`, `isolation level ...`), or `None` when it names none.
pub(crate) fn nested_begin_modes(normalized: &str) -> Option<&str> {
    let statement = normalized.trim().trim_end_matches(';').trim_end();
    let modes = if let Some(rest) = statement.strip_prefix("start transaction") {
        rest
    } else {
        let rest = statement.strip_prefix("begin")?;
        let rest = rest.trim_start();
        rest.strip_prefix("transaction")
            .or_else(|| rest.strip_prefix("work"))
            .unwrap_or(rest)
    };
    let modes = modes.trim();
    (!modes.is_empty()).then_some(modes)
}

/// A PostgreSQL timeout GUC as a duration. Unset or zero disables it.
pub(crate) fn session_timeout_duration(
    gucs: &std::collections::HashMap<String, String>,
    name: &str,
) -> Option<Duration> {
    let millis = bicdb_sql::postgres_timeout_milliseconds(gucs.get(name)?)?;
    (millis != 0).then(|| Duration::from_millis(u64::from(millis)))
}

pub(crate) fn parse_pg_sleep(sql: &str) -> Option<Duration> {
    parse_pg_sleep_normalized(&normalize_executable_sql(sql))
}

pub(crate) fn parse_pg_sleep_normalized(normalized: &str) -> Option<Duration> {
    let argument = normalized
        .strip_prefix("select pg_sleep(")?
        .strip_suffix(')')?
        .trim();
    let seconds = argument.parse::<f64>().ok()?;
    if !seconds.is_finite() || seconds < 0.0 {
        return None;
    }
    Some(Duration::from_secs_f64(seconds))
}

/// Fire the deferred constraint triggers riding a buffered transaction, in a
/// short-lived shared session bound to it. The server commits buffered
/// transactions itself (never through `SqlSession::commit`), so without this
/// drain a DEFERRABLE INITIALLY DEFERRED trigger — the shape a ledger's
/// commit-time balance check takes — would be queued and then silently thrown
/// away at exactly the moment it was supposed to run.
pub(crate) fn drain_deferred_trigger_hooks(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    cancellation: &CancellationToken,
    tx: Transaction,
    notifications: &mut Vec<(String, String)>,
) -> Result<Transaction> {
    if !tx.has_deferred_hooks() {
        return Ok(tx);
    }
    let catalog_cache = std::mem::take(&mut state.catalog_cache);
    let (result, pending, catalog_cache, emitted) = {
        let db = server.read_db_for_transaction_progress()?;
        let mut session =
            with_connection_guc_state(sql_session_shared_for_server(server, &db), server, state)
                .with_catalog_cache(catalog_cache)
                .with_cancellation(cancellation.clone())
                .with_pending_transaction(tx);
        let result = session.fire_deferred_row_triggers_reporting();
        let pending = session.take_pending_transaction();
        let emitted = session.take_pending_notifications();
        let catalog_cache = session.into_catalog_cache();
        (result, pending, catalog_cache, emitted)
    };
    state.catalog_cache = catalog_cache;
    match (result, pending) {
        (Ok(mut notices), Some(tx)) => {
            state.pending_notices.append(&mut notices);
            notifications.extend(emitted);
            Ok(tx)
        }
        (Ok(_), None) => Err(PgWireError::Server(
            "deferred trigger drain lost the open transaction".to_string(),
        )),
        (Err(error), pending) => {
            if let Some(tx) = pending {
                let _ = tx.rollback();
            }
            Err(PgWireError::from(error))
        }
    }
}

/// ON COMMIT DROP temporary tables go once their transaction commits.
pub(crate) fn drop_committed_temp_tables(
    server: &Arc<PgWireServer>,
    state: &ConnectionState,
) -> Result<()> {
    let pid = i32::try_from(state.connection_id).unwrap_or(i32::MAX);
    if !bicdb_sql::temp_on_commit_drop_pending(&bicdb_sql::temp_schema_for_backend(pid)) {
        return Ok(());
    }
    let admission = server.try_admit_write()?;
    let mut db = server.write_db_with_admission(&admission)?;
    bicdb_sql::drop_temp_on_commit_tables(&mut db, pid).map_err(PgWireError::from)
}

/// The ON COMMIT actions of the connection's temporary tables, inside the
/// committing transaction (an exclusive session: dropping a table is DDL).
pub(crate) fn apply_temp_on_commit_hooks(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    cancellation: &CancellationToken,
    tx: Transaction,
    notifications: &mut Vec<(String, String)>,
) -> Result<Transaction> {
    let temp =
        bicdb_sql::temp_schema_for_backend(i32::try_from(state.connection_id).unwrap_or(i32::MAX));
    if !bicdb_sql::temp_on_commit_delete_pending(&temp) {
        return Ok(tx);
    }
    let catalog_cache = std::mem::take(&mut state.catalog_cache);
    let ddl_undo = std::mem::take(&mut state.tx_ddl_undo);
    let (result, pending, ddl_undo, catalog_cache, emitted) = {
        let admission = server.try_admit_write()?;
        let mut db = server.write_db_with_admission(&admission)?;
        let mut session =
            with_connection_guc_state(sql_session_for_server(server, &mut db), server, state)
                .with_catalog_cache(catalog_cache)
                .with_ddl_undo_log(ddl_undo)
                .with_cancellation(cancellation.clone())
                .with_pending_transaction(tx)
                .with_deferred_commit();
        let result = session.run_temp_on_commit_actions();
        let pending = session.take_pending_transaction();
        let ddl_undo = session.take_ddl_undo_log();
        let emitted = session.take_pending_notifications();
        let catalog_cache = session.into_catalog_cache();
        (result, pending, ddl_undo, catalog_cache, emitted)
    };
    state.catalog_cache = catalog_cache;
    state.tx_ddl_undo = ddl_undo;
    match (result, pending) {
        (Ok(()), Some(tx)) => {
            notifications.extend(emitted);
            Ok(tx)
        }
        (Ok(()), None) => Err(PgWireError::Server(
            "temporary table commit actions lost the open transaction".to_string(),
        )),
        (Err(error), pending) => {
            if let Some(tx) = pending {
                let _ = tx.rollback();
            }
            Err(PgWireError::from(error))
        }
    }
}

pub(crate) fn commit_buffered_transaction(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    cancellation: &CancellationToken,
) -> Result<SqlResult> {
    ensure_server_writable(server)?;
    if let Err(error) = cancellation.check() {
        if let Some(tx) = state.tx.take() {
            let _ = tx.rollback();
        }
        let _ = rollback_transaction_ddl_to_len(server, state, 0, Some(cancellation));
        state.session_state.rollback_transaction();
        state.tx_shared_role_ddl.clear();
        clear_open_transaction_state(server, state);
        server
            .advisory_locks
            .release_transaction(state.connection_id);
        return Err(error.into());
    }
    if let Some(tx) = state.tx.take() {
        let started = Instant::now();
        // Deferred constraint triggers fire first, with the transaction still
        // open; a failure here fails the COMMIT and ends the transaction
        // block, exactly as a failed statement-time check would.
        let mut commit_notifications = Vec::new();
        let mut tx = match drain_deferred_trigger_hooks(
            server,
            state,
            cancellation,
            tx,
            &mut commit_notifications,
        )
        .and_then(|tx| {
            apply_temp_on_commit_hooks(server, state, cancellation, tx, &mut commit_notifications)
        }) {
            Ok(tx) => tx,
            Err(error) => {
                let _ = rollback_transaction_ddl_to_len(server, state, 0, Some(cancellation));
                state.session_state.rollback_transaction();
                state.tx_shared_role_ddl.clear();
                clear_open_transaction_state(server, state);
                server
                    .advisory_locks
                    .release_transaction(state.connection_id);
                return Err(error);
            }
        };
        tx.prepare_wal_payloads();
        let admission = server.try_admit_write()?;
        let rdb = server.read_db_for_transaction_progress()?;
        match rdb.commit_buffered_transaction(&mut tx) {
            Ok(commit_seq) => {
                drop(rdb);
                drop(admission);
                state.session_state.commit_transaction();
                let durability = server.tx_log.write_durable(commit_seq);
                let admission_finalization = durability
                    .as_ref()
                    .map(|_| ())
                    .map_err(|error| BicDbError::Cluster(error.to_string()))
                    .and_then(|_| tx.finalize_commit_admission());
                // Messages published with broker_publish_on_commit become
                // visible once the commit is durable, never before.
                if durability.is_ok() {
                    tx.finalize_committed_broker_outbox();
                }
                let finalization = tx.finalize_committed_memory_jobs();
                state.last_commit_seq = state.last_commit_seq.max(commit_seq);
                server.record_write_execution(duration_nanos_u64(started.elapsed()));
                state.committed_shared_role_ddl = std::mem::take(&mut state.tx_shared_role_ddl);
                if durability.is_ok() {
                    state.tx_notifications.extend(commit_notifications);
                    publish_committed_notifications(server, state);
                }
                let committed_ddl = !state.tx_ddl_undo.is_empty();
                let committed_catalog_scopes = std::mem::take(&mut state.tx_ddl_undo);
                clear_open_transaction_state(server, state);
                server
                    .advisory_locks
                    .release_transaction(state.connection_id);
                durability?;
                admission_finalization?;
                finalization?;
                server.sync_quorum.wait_for(commit_seq)?;
                if committed_ddl {
                    // Native COMMIT bypasses SqlSession::commit. Release its
                    // retained locks before taking the exclusive catalog lease,
                    // then reclaim only markers covered by a durable decision.
                    // State is already committed: cleanup errors must never
                    // invoke the transaction's former DDL undo log.
                    drop(tx);
                    // COMMIT is already durable. A woken row waiter may
                    // hold a shared database guard while it resumes execution.
                    cancellation.release_execution_admission();
                    let admission = server.try_admit_write()?;
                    let mut db = server.write_db_with_admission(&admission)?;
                    committed_catalog_scopes.finish_committed_catalog_scopes(&db)?;
                    bicdb_sql::finish_committed_recycle_bin_purges(&mut db)?;
                }
                drop_committed_temp_tables(server, state)?;
                return Ok(SqlResult::command("COMMIT"));
            }
            Err(error) => {
                // PostgreSQL ends the transaction block on COMMIT whether it
                // succeeds or fails. Keeping it open left `in_transaction`
                // true, so a driver that (correctly) sent BEGIN next was told
                // `nested transactions are not supported` — the error seen
                // right after recovery, when conflict-heavy retries make
                // commits fail.
                let _ = tx.rollback();
                let _ = rollback_transaction_ddl_to_len(server, state, 0, Some(cancellation));
                state.session_state.rollback_transaction();
                state.tx_shared_role_ddl.clear();
                clear_open_transaction_state(server, state);
                server
                    .advisory_locks
                    .release_transaction(state.connection_id);
                return Err(PgWireError::from(error));
            }
        }
    }
    let admission = server.try_admit_write()?;
    let mut db = server.write_db_with_admission(&admission)?;
    validate_buffered_transaction_generations(&db, state)?;
    let catalog_cache = std::mem::take(&mut state.catalog_cache);
    let mut session =
        with_connection_guc_state(sql_session_for_server(server, &mut db), server, state)
            .with_catalog_cache(catalog_cache)
            .with_cancellation(cancellation.clone());
    let started = Instant::now();
    session.execute("BEGIN")?;
    for operation in &state.tx_statements {
        if let Err(error) = cancellation.check() {
            let _ = session.execute("ROLLBACK");
            capture_connection_guc_state(state, &session);
            state.catalog_cache = session.into_catalog_cache();
            server.record_write_execution(duration_nanos_u64(started.elapsed()));
            state.tx_shared_role_ddl.clear();
            clear_open_transaction_state(server, state);
            server
                .advisory_locks
                .release_transaction(state.connection_id);
            return Err(error.into());
        }
        let result = match operation {
            TxBufferedOperation::Sql(statement) => session.execute(statement),
            TxBufferedOperation::CopyRows {
                relation,
                columns,
                rows,
            } => session
                .copy_insert_rows_reporting(relation, columns, rows.clone())
                .map(|(count, mut notices)| {
                    state.pending_notices.append(&mut notices);
                    SqlResult::command(format!("COPY {count}"))
                }),
        };
        if let Err(error) = result {
            let _ = session.execute("ROLLBACK");
            capture_connection_guc_state(state, &session);
            state.catalog_cache = session.into_catalog_cache();
            server.record_write_execution(duration_nanos_u64(started.elapsed()));
            state.tx_shared_role_ddl.clear();
            clear_open_transaction_state(server, state);
            server
                .advisory_locks
                .release_transaction(state.connection_id);
            return Err(error.into());
        }
    }
    let result = session.execute("COMMIT");
    if result.is_ok() {
        state
            .tx_notifications
            .extend(session.take_pending_notifications());
        publish_committed_notifications(server, state);
    }
    capture_connection_guc_state(state, &session);
    state.catalog_cache = session.into_catalog_cache();
    server.record_write_execution(duration_nanos_u64(started.elapsed()));
    if result.is_ok() {
        state.committed_shared_role_ddl = std::mem::take(&mut state.tx_shared_role_ddl);
    } else {
        state.tx_shared_role_ddl.clear();
    }
    clear_open_transaction_state(server, state);
    server
        .advisory_locks
        .release_transaction(state.connection_id);
    result.map_err(PgWireError::from)
}

pub(crate) fn rollback_open_transaction(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    cancellation: Option<&CancellationToken>,
) -> Result<()> {
    state.tx_statements.clear();
    let transaction_rollback = state
        .tx
        .take()
        .map(Transaction::rollback)
        .unwrap_or(Ok(()))
        .map_err(PgWireError::from);
    let ddl_rollback = rollback_transaction_ddl_to_len(server, state, 0, cancellation);
    state.session_state.rollback_transaction();
    state.tx_shared_role_ddl.clear();
    state.committed_shared_role_ddl.clear();
    clear_open_transaction_state(server, state);
    server
        .advisory_locks
        .release_transaction(state.connection_id);
    transaction_rollback?;
    ddl_rollback?;
    Ok(())
}

pub(crate) fn clear_open_transaction_state(server: &PgWireServer, state: &mut ConnectionState) {
    state.catalog_cache.close_transaction_large_objects();
    delegation::clear_delegation(server, state);
    state.in_transaction = false;
    state.implicit_simple_transaction = false;
    state.implicit_extended_transaction = None;
    state.failed_transaction = false;
    state.tx_statements.clear();
    state.tx = None;
    state.tx_ddl_undo = SqlSessionDdlUndoLog::default();
    state.tx_collection_generations.clear();
    state.tx_write_tables.clear();
    state.tx_notifications = Vec::new();
    state.tx_subscription_changes = Vec::new();
    state.savepoints.clear();
}

pub(crate) fn rollback_transaction_ddl_to_len(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    len: usize,
    cancellation: Option<&CancellationToken>,
) -> Result<()> {
    if state.tx_ddl_undo.len() <= len {
        return Ok(());
    }
    // Releasing row locks can wake a statement that needs to reacquire its
    // execution permit while holding a shared database guard.
    if let Some(cancellation) = cancellation {
        cancellation.release_execution_admission();
    }
    ensure_server_writable(server)?;
    let admission = server.try_admit_write()?;
    let mut db = server.write_db_with_admission(&admission)?;
    let catalog_cache = std::mem::take(&mut state.catalog_cache);
    let ddl_undo_log = std::mem::take(&mut state.tx_ddl_undo);
    let mut session =
        with_connection_guc_state(sql_session_for_server(server, &mut db), server, state)
            .with_catalog_cache(catalog_cache)
            .with_ddl_undo_log(ddl_undo_log);
    // SAVEPOINT undo keeps the native business transaction alive. Passing its
    // actual owner lets journal repair validate that owner's retained scope;
    // full rollback has already consumed it and uses abandoned-owner recovery.
    if let Some(tx) = state.tx.take() {
        session = session.with_pending_transaction(tx);
    }
    let result = session.rollback_ddl_undo_to_len(len);
    capture_connection_guc_state(state, &session);
    state.tx = session.take_pending_transaction();
    state.tx_ddl_undo = session.take_ddl_undo_log();
    state.catalog_cache = session.into_catalog_cache();
    result.map_err(PgWireError::from)
}

pub(crate) fn validate_buffered_transaction_generations(
    db: &BicDb,
    state: &ConnectionState,
) -> Result<()> {
    for table in &state.tx_write_tables {
        let snapshot_generation = state
            .tx_collection_generations
            .get(table)
            .copied()
            .unwrap_or_default();
        if db.collection_generation(table) != snapshot_generation {
            return Err(PgWireError::BicDb(BicDbError::TransactionConflict(
                format!("{table} changed since transaction snapshot; no lock wait occurred"),
            )));
        }
    }
    Ok(())
}

pub(crate) fn ensure_server_writable(server: &Arc<PgWireServer>) -> Result<()> {
    if !server.config.standby_read_only {
        return Ok(());
    }
    let db = server.read_db_for_transaction_progress()?;
    if db.ha_role() == HaRole::Standby {
        return Err(PgWireError::BicDb(bicdb_core::BicDbError::ReadOnlyStandby(
            "writes are refused; promote before accepting writes".to_string(),
        )));
    }
    Ok(())
}

/// Apply the connection-view visibility rule to one snapshot.
///
/// Your own session, or any session when you administer the server, is
/// returned intact; every other session keeps its identity row but loses
/// the columns that carry data — peer address and in-flight SQL.
pub(crate) fn redact_connection_for_caller(
    connection: ServerConnectionSnapshot,
    caller: Option<VirtualQueryCaller<'_>>,
    privileged: bool,
) -> ServerConnectionSnapshot {
    let own = caller.is_some_and(|caller| caller.connection_id == connection.connection_id);
    if privileged || own {
        return connection;
    }
    ServerConnectionSnapshot {
        peer_addr: None,
        active_query: None,
        ..connection
    }
}

/// Who is asking, for views that expose other sessions.
///
/// `None` means the caller could not be identified (the describe path,
/// which never returns rows) and is treated as least-privileged.
#[derive(Clone, Copy)]
pub(crate) struct VirtualQueryCaller<'a> {
    pub(crate) connection_id: u64,
    pub(crate) user: &'a str,
}

pub(crate) fn execute_server_virtual_query(
    server: &Arc<PgWireServer>,
    sql: &str,
) -> Result<Option<SqlResult>> {
    execute_server_virtual_query_for(server, sql, None)
}

pub(crate) fn execute_server_virtual_query_for(
    server: &Arc<PgWireServer>,
    sql: &str,
    caller: Option<VirtualQueryCaller<'_>>,
) -> Result<Option<SqlResult>> {
    execute_server_virtual_query_for_normalized(server, sql, &normalize_executable_sql(sql), caller)
}

pub(crate) fn execute_server_virtual_query_for_normalized(
    server: &Arc<PgWireServer>,
    sql: &str,
    normalized: &str,
    caller: Option<VirtualQueryCaller<'_>>,
) -> Result<Option<SqlResult>> {
    if let Some(call) = parse_advisory_lock_call_with(sql, |_| Ok(None))? {
        return Ok(Some(
            SqlResult::new(
                vec![call.result_name.to_string()],
                vec![vec![SqlValue::Null]],
            )
            .with_column_types(vec![Some(call.result_type().to_string())]),
        ));
    }
    match normalized {
        "select * from bicdb_server_configuration" => {
            let rows = if let Some(caller) = caller {
                if !server.user_is_admin(caller.user) {
                    return Err(PgWireError::BicDb(BicDbError::Authorization(
                        "server configuration requires a superuser".into(),
                    )));
                }
                let snapshot = server
                    .config
                    .startup_configuration
                    .as_ref()
                    .ok_or_else(|| {
                        PgWireError::Sql(bicdb_sql::SqlError::Unsupported(
                            "this host does not publish a startup configuration snapshot".into(),
                        ))
                    })?;
                vec![vec![SqlValue::String(snapshot.to_string())]]
            } else {
                Vec::new()
            };
            Ok(Some(
                SqlResult::new(vec!["configuration".into()], rows)
                    .with_column_types(vec![Some("text".into())]),
            ))
        }
        "select sum(xact_commit + xact_rollback) from pg_stat_database"
        | "select sum(xact_commit + xact_rollback) from pg_catalog.pg_stat_database" => {
            let stats = server.stats_snapshot();
            Ok(Some(SqlResult::new(
                vec!["sum".to_string()],
                vec![vec![SqlValue::Int(
                    stats.queries_executed.saturating_add(stats.failed_queries) as i64,
                )]],
            )))
        }
        "select * from bicdb_server_connections" | "select * from bicdb_activity" => {
            // Other sessions' peer addresses and in-flight SQL are not
            // public. Query text routinely embeds literals — patient
            // identifiers, tokens, another tenant's keys — so an
            // unprivileged session reading this view was a cross-session
            // disclosure channel. PostgreSQL redacts `pg_stat_activity.query`
            // for non-superusers without pg_read_all_stats; this is the
            // same rule: your own row in full, everyone else's without the
            // sensitive columns, unless you administer the server.
            let privileged = caller.is_some_and(|caller| server.user_is_admin(caller.user));
            let rows = server
                .connection_snapshots()
                .into_iter()
                .map(|connection| {
                    let connection = redact_connection_for_caller(connection, caller, privileged);
                    vec![
                        SqlValue::Int(connection.connection_id as i64),
                        SqlValue::String(connection.user),
                        connection
                            .peer_addr
                            .map(SqlValue::String)
                            .unwrap_or(SqlValue::Null),
                        SqlValue::Int(connection.connected_at),
                        connection
                            .last_query_at
                            .map(SqlValue::Int)
                            .unwrap_or(SqlValue::Null),
                        SqlValue::Int(connection.queries_executed as i64),
                        SqlValue::Int(connection.failed_queries as i64),
                        SqlValue::Bool(connection.in_transaction),
                        connection
                            .active_query
                            .map(SqlValue::String)
                            .unwrap_or(SqlValue::Null),
                    ]
                })
                .collect();
            Ok(Some(SqlResult::new(
                vec![
                    "connection_id".to_string(),
                    "user".to_string(),
                    "peer_addr".to_string(),
                    "connected_at".to_string(),
                    "last_query_at".to_string(),
                    "queries_executed".to_string(),
                    "failed_queries".to_string(),
                    "in_transaction".to_string(),
                    "active_query".to_string(),
                ],
                rows,
            )))
        }
        "select * from bicdb_region" => {
            let db = server.read_db_for_transaction_progress()?;
            let age = server
                .replica_read_watermark
                .lock()
                .unwrap()
                .map(|sample| sample.elapsed().as_millis().min(i64::MAX as u128) as i64);
            Ok(Some(SqlResult::new(
                ["region", "node_id", "role", "draining", "proven_lag_ms"]
                    .map(str::to_string)
                    .to_vec(),
                vec![vec![
                    SqlValue::String(server.config.region.clone()),
                    SqlValue::String(db.replication_config().node_id.clone()),
                    SqlValue::String(format!("{:?}", db.replication_role()).to_lowercase()),
                    SqlValue::Bool(db.planned_switchover().is_some()),
                    age.map_or(SqlValue::Null, SqlValue::Int),
                ]],
            )))
        }
        "select * from bicdb_workload" => {
            let privileged = caller.is_some_and(|caller| server.user_is_admin(caller.user));
            let own = caller.map(|caller| format!("role:{}", caller.user));
            let rows = server
                .workload
                .usage
                .lock()
                .unwrap()
                .iter()
                .filter(|(identity, _)| privileged || Some(identity.as_str()) == own.as_deref())
                .map(|(identity, usage)| {
                    vec![
                        SqlValue::String(identity.clone()),
                        SqlValue::Int(usage.active as i64),
                        SqlValue::Int(
                            usage.reserved_bytes.saturating_add(usage.cached_bytes) as i64
                        ),
                        SqlValue::Int(usage.queries as i64),
                        SqlValue::Int(usage.rejected as i64),
                        SqlValue::Int(usage.peak_query_bytes as i64),
                    ]
                })
                .collect();
            Ok(Some(SqlResult::new(
                [
                    "identity",
                    "active_queries",
                    "reserved_memory_bytes",
                    "queries",
                    "rejected",
                    "peak_query_bytes",
                ]
                .map(str::to_string)
                .to_vec(),
                rows,
            )))
        }
        "select * from bicdb_verify" => {
            let privileged = caller.is_some_and(|caller| server.user_is_admin(caller.user));
            let rows = server
                .verification_runs
                .lock()
                .unwrap()
                .iter()
                .map(|run| {
                    vec![
                        SqlValue::Int(run.completed_at),
                        SqlValue::Int(run.duration_ms as i64),
                        SqlValue::Int(run.commit_seq as i64),
                        SqlValue::Bool(run.success),
                        SqlValue::Bool(run.restore_and_failover),
                        SqlValue::Int(run.tables as i64),
                        SqlValue::Int(run.indexes as i64),
                        if privileged {
                            run.error.clone().map_or(SqlValue::Null, SqlValue::String)
                        } else {
                            SqlValue::Null
                        },
                        SqlValue::String(run.check.into()),
                    ]
                })
                .collect();
            Ok(Some(SqlResult::new(
                [
                    "completed_at",
                    "duration_ms",
                    "commit_seq",
                    "success",
                    "restore_and_failover",
                    "tables",
                    "indexes",
                    "error",
                    "check",
                ]
                .map(str::to_string)
                .to_vec(),
                rows,
            )))
        }
        "select * from bicdb_log_archive" => {
            // The commit log archiver: whether it runs, how far it has
            // confirmed, and the failure that stopped it (if any).
            let privileged = caller.is_some_and(|caller| server.user_is_admin(caller.user));
            let status = server.log_archive_status.lock().unwrap().clone();
            let failure = status.failure.as_ref().or(status.last_failure.as_ref());
            let row = vec![
                SqlValue::Bool(status.enabled),
                SqlValue::Bool(status.enabled && status.failure.is_none()),
                SqlValue::Int(status.archived_commit_seq as i64),
                failure.map_or(SqlValue::Null, |failure| {
                    SqlValue::String(failure.site.clone())
                }),
                match failure {
                    Some(failure) if privileged => SqlValue::String(failure.error.clone()),
                    _ => SqlValue::Null,
                },
                failure.map_or(SqlValue::Null, |failure| {
                    SqlValue::Int((failure.at_unix_millis / 1000) as i64)
                }),
                SqlValue::Int(status.failures_total as i64),
                SqlValue::Int(status.recoveries_total as i64),
                SqlValue::Int(status.rewritten_commits_total as i64),
            ];
            Ok(Some(SqlResult::new(
                [
                    "enabled",
                    "healthy",
                    "archived_commit_seq",
                    "failure_site",
                    "failure_error",
                    "failed_at",
                    "failures_total",
                    "recoveries_total",
                    "rewritten_commits_total",
                ]
                .map(str::to_string)
                .to_vec(),
                vec![row],
            )))
        }
        "select * from bicdb_archive_guard" => {
            // Disk capacity, retention, alert level and write backpressure.
            let status = server.log_archive_status.lock().unwrap().clone();
            let guard = status.guard.unwrap_or_default();
            let volume_row =
                |name: &str, volume: &bicdb_core::archive_guard::VolumeStatus| -> Vec<SqlValue> {
                    vec![
                        SqlValue::String(name.into()),
                        SqlValue::String(guard.level.as_str().into()),
                        SqlValue::String(guard.backpressure.as_str().into()),
                        SqlValue::Int(guard.retained_bytes as i64),
                        SqlValue::Int(volume.free_bytes as i64),
                        SqlValue::Int(volume.total_bytes as i64),
                        volume
                            .seconds_to_full
                            .map_or(SqlValue::Null, |seconds| SqlValue::Int(seconds as i64)),
                        SqlValue::Int(guard.failure_seconds as i64),
                        SqlValue::Bool(guard.verification_failed),
                        SqlValue::String(guard.reasons.join("; ")),
                    ]
                };
            let mut rows = Vec::new();
            if let Some(volume) = &guard.data_volume {
                rows.push(volume_row("data", volume));
            }
            for volume in &guard.archive_volumes {
                rows.push(volume_row(&volume.name, volume));
            }
            Ok(Some(SqlResult::new(
                [
                    "volume",
                    "alert_level",
                    "backpressure",
                    "retained_bytes",
                    "free_bytes",
                    "total_bytes",
                    "seconds_to_full",
                    "failure_seconds",
                    "verification_failed",
                    "reasons",
                ]
                .map(str::to_string)
                .to_vec(),
                rows,
            )))
        }
        "select * from bicdb_archive_verify" => {
            // On-demand confirmed-prefix verification of both archives.
            if !caller.is_some_and(|caller| server.user_is_admin(caller.user)) {
                return Err(PgWireError::Server(
                    "bicdb_archive_verify requires an administrator".into(),
                ));
            }
            let dir = server.log_archive_status.lock().unwrap().dir.clone();
            let db = server.read_db()?;
            let mut results = Vec::new();
            if let Some(dir) = dir {
                let verification = db.verify_log_archive(&dir)?;
                server.log_archive_status.lock().unwrap().verification = Some(verification.clone());
                results.push(verification);
            }
            if let Some(verification) = db.verify_wal_archive()? {
                results.push(verification);
            }
            let rows = results
                .into_iter()
                .map(|verification| {
                    vec![
                        SqlValue::String(verification.archive),
                        SqlValue::Bool(verification.ok),
                        SqlValue::Int(verification.through as i64),
                        SqlValue::Int((verification.at_unix_millis / 1000) as i64),
                        SqlValue::String(verification.detail),
                    ]
                })
                .collect();
            Ok(Some(SqlResult::new(
                ["archive", "ok", "through", "verified_at", "detail"]
                    .map(str::to_string)
                    .to_vec(),
                rows,
            )))
        }
        "select * from bicdb_connectors" => {
            let rows = connectors::statuses(server)
                .into_iter()
                .map(|status| {
                    vec![
                        SqlValue::String(status.name),
                        SqlValue::String(status.kind),
                        SqlValue::String(status.system),
                        SqlValue::String(status.state),
                        SqlValue::Int(status.messages as i64),
                        SqlValue::Int(status.failures as i64),
                        status.last_error.map_or(SqlValue::Null, SqlValue::String),
                        status.last_message_at.map_or(SqlValue::Null, SqlValue::Int),
                    ]
                })
                .collect();
            Ok(Some(SqlResult::new(
                [
                    "name",
                    "kind",
                    "system",
                    "state",
                    "messages",
                    "failures",
                    "last_error",
                    "last_message_at_ms",
                ]
                .map(str::to_string)
                .to_vec(),
                rows,
            )))
        }
        "select * from bicdb_server_stats" => {
            let stats = server.stats_snapshot();
            Ok(Some(SqlResult::new(
                vec![
                    "max_connections".to_string(),
                    "active_connections".to_string(),
                    "peak_active_connections".to_string(),
                    "total_connections".to_string(),
                    "rejected_connections".to_string(),
                    "max_active_queries".to_string(),
                    "active_queries".to_string(),
                    "peak_active_queries".to_string(),
                    "rejected_queries".to_string(),
                    "queries_executed".to_string(),
                    "failed_queries".to_string(),
                    "canceled_queries".to_string(),
                    "timed_out_queries".to_string(),
                    "last_cancel_at".to_string(),
                    "last_cancel_connection_id".to_string(),
                    "last_cancel_reason".to_string(),
                    "last_cancel_sqlstate".to_string(),
                    "uptime_seconds".to_string(),
                    "db_size_bytes".to_string(),
                    "memory_estimate_bytes".to_string(),
                    "last_checkpoint".to_string(),
                    "writes_executed".to_string(),
                    "proc_neword".to_string(),
                    "proc_payment".to_string(),
                    "proc_delivery".to_string(),
                    "proc_orderstatus".to_string(),
                    "proc_stocklevel".to_string(),
                    "routine_serialization_failure".to_string(),
                    "routine_deadlock_detected".to_string(),
                    "routine_no_data_found".to_string(),
                    "routine_other".to_string(),
                    "wal_written_seq".to_string(),
                    "wal_write_calls".to_string(),
                    "wal_sync_calls".to_string(),
                    "wal_bytes_written".to_string(),
                    "wal_commits_written".to_string(),
                    "wal_max_batch_commits".to_string(),
                    "max_queued_writes".to_string(),
                    "write_queue_depth".to_string(),
                    "write_queue_depth_max".to_string(),
                    "write_wait_total_ns".to_string(),
                    "write_wait_max_ns".to_string(),
                    "write_execution_total_ns".to_string(),
                    "write_execution_max_ns".to_string(),
                    "write_rejected_count".to_string(),
                    "write_timed_out_count".to_string(),
                    "db_lock_acquisitions".to_string(),
                    "db_lock_wait_total_ns".to_string(),
                    "db_lock_wait_max_ns".to_string(),
                    "db_lock_hold_total_ns".to_string(),
                    "db_lock_hold_max_ns".to_string(),
                    "db_read_lock_acquisitions".to_string(),
                    "db_read_lock_wait_total_ns".to_string(),
                    "db_read_lock_wait_max_ns".to_string(),
                    "db_read_lock_hold_total_ns".to_string(),
                    "db_read_lock_hold_max_ns".to_string(),
                    "db_write_lock_acquisitions".to_string(),
                    "db_write_lock_wait_total_ns".to_string(),
                    "db_write_lock_wait_max_ns".to_string(),
                    "db_write_lock_hold_total_ns".to_string(),
                    "db_write_lock_hold_max_ns".to_string(),
                    "max_pending_accepts".to_string(),
                    "max_queued_queries".to_string(),
                    "queued_queries".to_string(),
                    "queued_queries_max".to_string(),
                    "max_active_reads".to_string(),
                    "active_reads".to_string(),
                    "peak_active_reads".to_string(),
                    "max_queued_reads".to_string(),
                    "queued_reads".to_string(),
                    "queued_reads_max".to_string(),
                    "max_active_writes".to_string(),
                    "active_writes".to_string(),
                    "peak_active_writes".to_string(),
                    "queued_writes".to_string(),
                    "queued_writes_max".to_string(),
                    "query_queue_wait_p50_ns".to_string(),
                    "query_queue_wait_p95_ns".to_string(),
                    "query_queue_wait_p99_ns".to_string(),
                    "rows_streamed".to_string(),
                    "bytes_streamed".to_string(),
                    "cursor_count".to_string(),
                    "cursor_memory_bytes".to_string(),
                    "spilled_to_disk_bytes".to_string(),
                ],
                vec![vec![
                    SqlValue::Int(stats.max_connections as i64),
                    SqlValue::Int(stats.active_connections as i64),
                    SqlValue::Int(stats.peak_active_connections as i64),
                    SqlValue::Int(stats.total_connections as i64),
                    SqlValue::Int(stats.rejected_connections as i64),
                    SqlValue::Int(stats.max_active_queries as i64),
                    SqlValue::Int(stats.active_queries as i64),
                    SqlValue::Int(stats.peak_active_queries as i64),
                    SqlValue::Int(stats.rejected_queries as i64),
                    SqlValue::Int(stats.queries_executed as i64),
                    SqlValue::Int(stats.failed_queries as i64),
                    SqlValue::Int(stats.canceled_queries as i64),
                    SqlValue::Int(stats.timed_out_queries as i64),
                    stats
                        .last_cancel_at
                        .map(SqlValue::Int)
                        .unwrap_or(SqlValue::Null),
                    stats
                        .last_cancel_connection_id
                        .map(|id| SqlValue::Int(id as i64))
                        .unwrap_or(SqlValue::Null),
                    stats
                        .last_cancel_reason
                        .map(SqlValue::String)
                        .unwrap_or(SqlValue::Null),
                    stats
                        .last_cancel_sqlstate
                        .map(SqlValue::String)
                        .unwrap_or(SqlValue::Null),
                    SqlValue::Int(stats.uptime_seconds),
                    SqlValue::Int(stats.db_size_bytes as i64),
                    SqlValue::Int(stats.memory_estimate_bytes as i64),
                    stats
                        .last_checkpoint
                        .map(SqlValue::Int)
                        .unwrap_or(SqlValue::Null),
                    SqlValue::Int(stats.writes_executed as i64),
                    SqlValue::Int(stats.proc_neword as i64),
                    SqlValue::Int(stats.proc_payment as i64),
                    SqlValue::Int(stats.proc_delivery as i64),
                    SqlValue::Int(stats.proc_orderstatus as i64),
                    SqlValue::Int(stats.proc_stocklevel as i64),
                    SqlValue::Int(stats.routine_serialization_failure as i64),
                    SqlValue::Int(stats.routine_deadlock_detected as i64),
                    SqlValue::Int(stats.routine_no_data_found as i64),
                    SqlValue::Int(stats.routine_other as i64),
                    SqlValue::Int(stats.wal_written_seq as i64),
                    SqlValue::Int(stats.wal_write_calls as i64),
                    SqlValue::Int(stats.wal_sync_calls as i64),
                    SqlValue::Int(stats.wal_bytes_written as i64),
                    SqlValue::Int(stats.wal_commits_written as i64),
                    SqlValue::Int(stats.wal_max_batch_commits as i64),
                    SqlValue::Int(stats.max_queued_writes as i64),
                    SqlValue::Int(stats.write_queue_depth as i64),
                    SqlValue::Int(stats.write_queue_depth_max as i64),
                    SqlValue::Int(stats.write_wait_total_ns as i64),
                    SqlValue::Int(stats.write_wait_max_ns as i64),
                    SqlValue::Int(stats.write_execution_total_ns as i64),
                    SqlValue::Int(stats.write_execution_max_ns as i64),
                    SqlValue::Int(stats.write_rejected_count as i64),
                    SqlValue::Int(stats.write_timed_out_count as i64),
                    SqlValue::Int(stats.db_lock_acquisitions as i64),
                    SqlValue::Int(stats.db_lock_wait_total_ns as i64),
                    SqlValue::Int(stats.db_lock_wait_max_ns as i64),
                    SqlValue::Int(stats.db_lock_hold_total_ns as i64),
                    SqlValue::Int(stats.db_lock_hold_max_ns as i64),
                    SqlValue::Int(stats.db_read_lock_acquisitions as i64),
                    SqlValue::Int(stats.db_read_lock_wait_total_ns as i64),
                    SqlValue::Int(stats.db_read_lock_wait_max_ns as i64),
                    SqlValue::Int(stats.db_read_lock_hold_total_ns as i64),
                    SqlValue::Int(stats.db_read_lock_hold_max_ns as i64),
                    SqlValue::Int(stats.db_write_lock_acquisitions as i64),
                    SqlValue::Int(stats.db_write_lock_wait_total_ns as i64),
                    SqlValue::Int(stats.db_write_lock_wait_max_ns as i64),
                    SqlValue::Int(stats.db_write_lock_hold_total_ns as i64),
                    SqlValue::Int(stats.db_write_lock_hold_max_ns as i64),
                    SqlValue::Int(stats.max_pending_accepts as i64),
                    SqlValue::Int(stats.max_queued_queries as i64),
                    SqlValue::Int(stats.queued_queries as i64),
                    SqlValue::Int(stats.queued_queries_max as i64),
                    SqlValue::Int(stats.max_active_reads as i64),
                    SqlValue::Int(stats.active_reads as i64),
                    SqlValue::Int(stats.peak_active_reads as i64),
                    SqlValue::Int(stats.max_queued_reads as i64),
                    SqlValue::Int(stats.queued_reads as i64),
                    SqlValue::Int(stats.queued_reads_max as i64),
                    SqlValue::Int(stats.max_active_writes as i64),
                    SqlValue::Int(stats.active_writes as i64),
                    SqlValue::Int(stats.peak_active_writes as i64),
                    SqlValue::Int(stats.queued_writes as i64),
                    SqlValue::Int(stats.queued_writes_max as i64),
                    SqlValue::Int(stats.query_queue_wait_p50_ns as i64),
                    SqlValue::Int(stats.query_queue_wait_p95_ns as i64),
                    SqlValue::Int(stats.query_queue_wait_p99_ns as i64),
                    SqlValue::Int(stats.rows_streamed as i64),
                    SqlValue::Int(stats.bytes_streamed as i64),
                    SqlValue::Int(stats.cursor_count as i64),
                    SqlValue::Int(stats.cursor_memory_bytes as i64),
                    SqlValue::Int(stats.spilled_to_disk_bytes as i64),
                ]],
            )))
        }
        "select * from bicdb_ha_status" => {
            let db = server.read_db_for_transaction_progress()?;
            let status = db.ha_status()?;
            Ok(Some(SqlResult::new(
                vec![
                    "role".to_string(),
                    "read_only".to_string(),
                    "ready".to_string(),
                    "source_path".to_string(),
                    "source_checkpoint_bytes".to_string(),
                    "applied_checkpoint_bytes".to_string(),
                    "lag_bytes".to_string(),
                    "last_apply_at".to_string(),
                    "last_apply_error".to_string(),
                    "promoted_at".to_string(),
                    "last_durable_checkpoint_bytes".to_string(),
                ],
                vec![vec![
                    SqlValue::String(format!("{:?}", status.role).to_lowercase()),
                    SqlValue::Bool(status.read_only),
                    SqlValue::Bool(status.ready),
                    status
                        .source_path
                        .map(|path| SqlValue::String(path.display().to_string()))
                        .unwrap_or(SqlValue::Null),
                    SqlValue::Int(status.source_checkpoint_bytes as i64),
                    SqlValue::Int(status.applied_checkpoint_bytes as i64),
                    SqlValue::Int(status.lag_bytes as i64),
                    status
                        .last_apply_at
                        .map(SqlValue::Int)
                        .unwrap_or(SqlValue::Null),
                    status
                        .last_apply_error
                        .map(SqlValue::String)
                        .unwrap_or(SqlValue::Null),
                    status
                        .promoted_at
                        .map(SqlValue::Int)
                        .unwrap_or(SqlValue::Null),
                    SqlValue::Int(status.last_durable_checkpoint_bytes as i64),
                ]],
            )))
        }
        _ => Ok(None),
    }
}

fn is_reindex_sql(normalized: &str) -> bool {
    normalized.starts_with("reindex ") || normalized.starts_with("reindex(")
}

pub(crate) fn should_buffer_in_transaction(normalized: &str) -> bool {
    normalized.starts_with("insert ")
        || normalized.starts_with("update ")
        || normalized.starts_with("delete ")
        || normalized.starts_with("create ")
        || normalized.starts_with("drop ")
        || normalized.starts_with("alter ")
        || is_reindex_sql(normalized)
}

pub(crate) fn buffer_transaction_sql(
    state: &mut ConnectionState,
    sql: &str,
) -> Option<&'static str> {
    let statements = split_sql_statements(sql);
    if statements.is_empty() {
        return None;
    }

    let mut buffered = Vec::with_capacity(statements.len());
    let mut write_tables = Vec::new();
    let mut command_tag = "OK";
    for statement in statements {
        let executable = strip_sql_comments(&statement);
        let normalized = normalize_sql(&executable);
        if !should_buffer_in_transaction(&normalized) {
            return None;
        }
        if let Some(table) = write_table_for_buffered_sql(&normalized) {
            write_tables.push(table);
        }
        command_tag = command_tag_for_buffered_sql(&normalized);
        buffered.push(TxBufferedOperation::Sql(
            executable.trim().trim_end_matches(';').to_string(),
        ));
    }

    state.tx_write_tables.extend(write_tables);
    state.tx_statements.extend(buffered);
    Some(command_tag)
}

pub(crate) fn is_transaction_control_candidate(normalized: &str) -> bool {
    normalized == "begin"
        || normalized.starts_with("begin ")
        || normalized == "start transaction"
        || normalized.starts_with("start transaction ")
        || normalized == "set transaction"
        || normalized.starts_with("set transaction ")
        || normalized.starts_with("set session characteristics as transaction")
}

pub(crate) fn begin_buffered_transaction(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
) -> Result<SqlResult> {
    begin_client_transaction(server, state, false)
}

pub(crate) fn begin_extended_transaction(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
) -> Result<()> {
    begin_client_transaction(server, state, true).map(|_| ())
}

fn begin_client_transaction(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    extended: bool,
) -> Result<SqlResult> {
    if state.in_transaction {
        Err(PgWireError::Server(
            "nested transactions are not supported".to_string(),
        ))
    } else {
        let isolation = state
            .session_state
            .default_transaction_isolation(&server.config.sql_profile)?;
        let (mut tx, watermark, generations) = {
            let db = server.read_db()?;
            let watermark = *server.replica_read_watermark.lock().unwrap();
            // Extended protocol execution requires the live native
            // transaction and never replays a catalog-generations buffer.
            let generations = if extended {
                HashMap::new()
            } else {
                db.collection_generations()
            };
            (
                db.begin_transaction_after(state.last_commit_seq)?,
                watermark,
                generations,
            )
        };
        let fixed = matches!(isolation, "repeatable read" | "serializable");
        if fixed {
            tx.set_snapshot_isolation(true, state.last_commit_seq)?;
            tx.set_statement_write_conflict_check(true)?;
        }
        tx.defer_statement_snapshot()?;
        let read_only = state.session_state.transaction_read_only();
        state.session_state.begin_transaction();
        state
            .session_state
            .set_transaction_read_only_label(read_only)?;
        state
            .session_state
            .set_transaction_isolation_label(isolation)?;
        state.tx_fixed_snapshot = fixed;
        state.replica_tx_watermark = watermark;
        state.in_transaction = true;
        state.implicit_extended_transaction =
            extended.then_some(extended_transaction::Phase::Preparing);
        state.failed_transaction = false;
        state.tx_statements.clear();
        state.tx = Some(tx);
        state.tx_ddl_undo = SqlSessionDdlUndoLog::default();
        state.tx_collection_generations = generations;
        state.tx_write_tables.clear();
        state.tx_shared_role_ddl.clear();
        state.committed_shared_role_ddl.clear();
        state.savepoints.clear();
        Ok(SqlResult::command("BEGIN"))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum SavepointCommand {
    Create(String),
    RollbackTo(String),
    Release(String),
}

pub(crate) fn parse_savepoint_command(sql: &str, normalized: &str) -> Option<SavepointCommand> {
    if !(normalized.starts_with("savepoint ")
        || normalized.starts_with("rollback ")
        || normalized.starts_with("release "))
    {
        return None;
    }
    let statements = Parser::parse_sql(&PostgreSqlDialect {}, sql).ok()?;
    let command = match statements.as_slice() {
        [sqlparser::ast::Statement::Savepoint { name }] => (0, name),
        [sqlparser::ast::Statement::Rollback {
            savepoint: Some(name),
            ..
        }] => (1, name),
        [sqlparser::ast::Statement::ReleaseSavepoint { name }] => (2, name),
        _ => return None,
    };
    // Oracle source names have already been folded/quoted by profile lowering.
    // Transport identifiers must retain quoted case, spaces and escaped quotes.
    let name = if command.1.quote_style.is_some() {
        command.1.value.clone()
    } else {
        command.1.value.to_lowercase()
    };
    Some(match command.0 {
        0 => SavepointCommand::Create(name),
        1 => SavepointCommand::RollbackTo(name),
        _ => SavepointCommand::Release(name),
    })
}

fn missing_transport_savepoint(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    name: String,
) -> PgWireError {
    if server.config.sql_profile == bicdb_sql::oracle::ORACLE_PREVIEW_PROFILE {
        // Lookup failed before any write, lock or savepoint state was changed.
        // Preserve Oracle statement recovery without clearing an existing
        // unrecovered transaction failure. PostgreSQL keeps its abort behavior.
        state.oracle_error_recovered = true;
        bicdb_sql::oracle::invalid_savepoint_error(&name).into()
    } else {
        SqlError::InvalidSavepoint { name }.into()
    }
}

pub(crate) fn execute_savepoint_command(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    command: SavepointCommand,
    cancellation: &CancellationToken,
) -> Result<SqlResult> {
    match command {
        SavepointCommand::Create(name) => {
            if state.failed_transaction {
                return Err(PgWireError::InFailedTransaction);
            }
            if !state.in_transaction
                || state.implicit_simple_transaction
                || state.implicit_extended_transaction.is_some()
            {
                if server.config.sql_profile == bicdb_sql::oracle::ORACLE_PREVIEW_PROFILE {
                    // Oracle SAVEPOINT can establish an otherwise idle
                    // transaction; PostgreSQL retains its explicit-block rule.
                    begin_buffered_transaction(server, state)?;
                } else {
                    return Err(SqlError::InvalidTransactionState {
                        message: "SAVEPOINT can only be used in transaction blocks".to_string(),
                    }
                    .into());
                }
            }
            let transaction = state
                .tx
                .as_ref()
                .ok_or_else(|| PgWireError::Protocol("active transaction is missing".to_string()))?
                .rollback_mark();
            state.savepoints.push(SavepointMark {
                name,
                statement_len: state.tx_statements.len(),
                transaction,
                ddl_undo_len: state.tx_ddl_undo.len(),
                fresh_relations_len: state.tx_ddl_undo.fresh_relation_count(),
                shared_role_ddl_len: state.tx_shared_role_ddl.len(),
                notifications_len: state.tx_notifications.len(),
                subscription_changes_len: state.tx_subscription_changes.len(),
                large_objects: state.catalog_cache.large_object_savepoint()?,
                session_state: state.session_state.clone(),
            });
            if let Err(error) = enforce_connection_memory(state, &server.config) {
                state.savepoints.pop();
                return Err(error);
            }
            Ok(SqlResult::command("SAVEPOINT"))
        }
        SavepointCommand::RollbackTo(name) => {
            if !state.in_transaction
                || state.implicit_simple_transaction
                || state.implicit_extended_transaction.is_some()
            {
                if server.config.sql_profile == bicdb_sql::oracle::ORACLE_PREVIEW_PROFILE {
                    return Err(missing_transport_savepoint(server, state, name));
                }
                return Err(SqlError::InvalidTransactionState {
                    message: "ROLLBACK TO SAVEPOINT can only be used in transaction blocks"
                        .to_string(),
                }
                .into());
            }
            let Some(position) = state
                .savepoints
                .iter()
                .rposition(|savepoint| savepoint.name == name)
            else {
                return Err(missing_transport_savepoint(server, state, name));
            };
            let statement_len = state.savepoints[position].statement_len;
            let ddl_undo_len = state.savepoints[position].ddl_undo_len;
            let fresh_relations_len = state.savepoints[position].fresh_relations_len;
            let shared_role_ddl_len = state.savepoints[position].shared_role_ddl_len;
            let session_state = state.savepoints[position].session_state.clone();
            let tx = state.tx.as_mut().ok_or_else(|| {
                PgWireError::Protocol("active transaction is missing".to_string())
            })?;
            state
                .catalog_cache
                .rollback_large_objects_to(state.savepoints[position].large_objects)?;
            state.tx_statements.truncate(statement_len);
            tx.rollback_to_mark(state.savepoints[position].transaction)?;
            rollback_transaction_ddl_to_len(server, state, ddl_undo_len, Some(cancellation))?;
            // What was created or truncated after the savepoint is undone.
            state
                .tx_ddl_undo
                .truncate_fresh_relations(fresh_relations_len);
            state.tx_shared_role_ddl.truncate(shared_role_ddl_len);
            state
                .tx_notifications
                .truncate(state.savepoints[position].notifications_len);
            state
                .tx_subscription_changes
                .truncate(state.savepoints[position].subscription_changes_len);
            state.session_state.restore_savepoint(&session_state);
            state.tx_write_tables = write_tables_for_buffered_statements(&state.tx_statements);
            state.savepoints.truncate(position + 1);
            state.failed_transaction = false;
            Ok(SqlResult::command("ROLLBACK"))
        }
        SavepointCommand::Release(name) => {
            if state.failed_transaction {
                return Err(PgWireError::InFailedTransaction);
            }
            if !state.in_transaction
                || state.implicit_simple_transaction
                || state.implicit_extended_transaction.is_some()
            {
                if server.config.sql_profile == bicdb_sql::oracle::ORACLE_PREVIEW_PROFILE {
                    return Err(missing_transport_savepoint(server, state, name));
                }
                return Err(SqlError::InvalidTransactionState {
                    message: "RELEASE SAVEPOINT can only be used in transaction blocks".to_string(),
                }
                .into());
            }
            let Some(position) = state
                .savepoints
                .iter()
                .rposition(|savepoint| savepoint.name == name)
            else {
                return Err(missing_transport_savepoint(server, state, name));
            };
            state.savepoints.truncate(position);
            Ok(SqlResult::command("RELEASE"))
        }
    }
}

pub(crate) fn command_tag_for_buffered_sql(normalized: &str) -> &'static str {
    if normalized.starts_with("insert ") {
        "INSERT 0 1"
    } else if normalized.starts_with("update ") {
        "UPDATE 0"
    } else if normalized.starts_with("delete ") {
        "DELETE 0"
    } else if normalized.starts_with("create ") {
        "CREATE"
    } else if normalized.starts_with("drop ") {
        "DROP"
    } else if normalized.starts_with("alter ") {
        "ALTER"
    } else {
        "OK"
    }
}

pub(crate) fn write_tables_for_buffered_statements(
    statements: &[TxBufferedOperation],
) -> FxHashSet<String> {
    statements
        .iter()
        .filter_map(TxBufferedOperation::write_table)
        .collect()
}

pub(crate) fn write_table_for_buffered_sql(normalized: &str) -> Option<String> {
    let table = if let Some(rest) = normalized.strip_prefix("insert into ") {
        rest.split_whitespace().next()
    } else if let Some(rest) = normalized.strip_prefix("update ") {
        rest.split_whitespace().next()
    } else if let Some(rest) = normalized.strip_prefix("delete from ") {
        rest.split_whitespace().next()
    } else {
        None
    }?;
    Some(table.trim_matches('"').trim_end_matches(';').to_string())
}

pub(crate) fn is_write_sql(normalized: &str) -> bool {
    normalized.starts_with("merge ")
        || normalized.starts_with("insert ")
        || normalized.starts_with("update ")
        || normalized.starts_with("delete ")
        || is_mutating_with_sql(normalized)
        || normalized.starts_with("create ")
        || normalized.starts_with("drop ")
        || normalized.starts_with("alter ")
        || normalized.starts_with("copy ")
        || is_reindex_sql(normalized)
        || normalized == "commit"
}

pub(crate) fn query_kind_for_sql(sql: &str) -> QueryKind {
    query_kind_for_normalized_sql(&normalize_executable_sql(sql))
}

pub(crate) fn query_kind_for_normalized_sql(normalized: &str) -> QueryKind {
    if is_write_sql(normalized) {
        QueryKind::Write
    } else {
        QueryKind::Read
    }
}

pub(crate) fn is_server_status_query(sql: &str) -> bool {
    is_server_status_query_normalized(&normalize_executable_sql(sql))
}

pub(crate) fn is_server_status_query_normalized(normalized: &str) -> bool {
    matches!(
        normalized,
        "select sum(xact_commit + xact_rollback) from pg_stat_database"
            | "select sum(xact_commit + xact_rollback) from pg_catalog.pg_stat_database"
            | "select * from bicdb_server_connections"
            | "select * from bicdb_server_stats"
            | "select * from bicdb_server_configuration"
            | "select * from bicdb_ha_status"
            | "select * from bicdb_connectors"
            | "select * from bicdb_region"
            | "select * from bicdb_workload"
            | "select * from bicdb_verify"
            | "select * from bicdb_log_archive"
            | "select * from bicdb_archive_guard"
            | "select * from bicdb_archive_verify"
            | "select * from bicdb_activity"
    )
}

/// Literal session assignments cannot execute database callbacks. Keep casts,
/// functions, transaction commands and statement batches on their usual paths.
pub(crate) fn is_literal_session_setting_sql(sql: &str) -> bool {
    use sqlparser::ast::Set as SetCommand;
    fn literal(expression: &Expr) -> bool {
        match expression {
            Expr::Value(_) | Expr::Identifier(_) => true,
            Expr::Nested(inner) => literal(inner),
            Expr::UnaryOp {
                op: sqlparser::ast::UnaryOperator::Plus | sqlparser::ast::UnaryOperator::Minus,
                expr,
            } => {
                matches!(expr.as_ref(), Expr::Value(value) if matches!(value.value, Value::Number(..)))
            }
            _ => false,
        }
    }
    let Ok(statements) = Parser::parse_sql(&PostgreSqlDialect {}, sql) else {
        return false;
    };
    let [Statement::Set(setting)] = statements.as_slice() else {
        return false;
    };
    match setting {
        SetCommand::SingleAssignment { values, .. } => {
            !values.is_empty() && values.iter().all(literal)
        }
        SetCommand::MultipleAssignments { assignments } => {
            !assignments.is_empty()
                && assignments
                    .iter()
                    .all(|assignment| literal(&assignment.value))
        }
        SetCommand::SetTimeZone { value, .. } => literal(value),
        _ => false,
    }
}

pub(crate) fn is_read_only_sql_for_shared_execution(sql: &str) -> bool {
    is_read_only_sql_for_shared_execution_normalized(&normalize_executable_sql(sql))
}

pub(crate) fn is_read_only_sql_for_shared_execution_normalized(normalized: &str) -> bool {
    if normalized.contains("nextval")
        || normalized.contains("currval")
        || normalized.contains("setval")
        || normalized.contains("set_config")
    {
        return false;
    }
    normalized == "select 1"
        || normalized.starts_with("select ")
        || (normalized.starts_with("with ") && !is_mutating_with_sql(normalized))
        || normalized.starts_with("show ")
        || normalized.starts_with("explain select ")
}

pub(crate) fn is_mutating_with_sql(normalized: &str) -> bool {
    normalized.starts_with("with ")
        && [
            ") insert ",
            ") update ",
            ") delete ",
            ") merge ",
            " insert into ",
            " update ",
            " delete from ",
            " merge into ",
            // A data-modifying CTE written without a space: `ins AS (INSERT INTO ...)`.
            // Missing it described the statement by running it outside the
            // session's transaction, where the transaction's own writes are invisible.
            "(insert into ",
            "(update ",
            "(delete from ",
            "(merge into ",
        ]
        .iter()
        .any(|needle| normalized.contains(needle))
}

pub(crate) fn parse_copy_statement(sql: &str) -> Result<Option<CopyStatement>> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    if !trimmed
        .get(..4)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("copy"))
        || !trimmed
            .get(4..5)
            .is_some_and(|next| next.chars().all(char::is_whitespace))
    {
        return Ok(None);
    }

    let body = trimmed[4..].trim();
    let (full_target, direction, after_direction) = split_copy_direction(body)?;
    // The pre-9.0 form `COPY BINARY table ...`: BINARY followed by a name
    // (a table that is itself named `binary` is followed by `(` or nothing).
    let target = match full_target.get(6..) {
        Some(rest)
            if word_at(full_target, 0, "binary")
                && rest.starts_with(char::is_whitespace)
                && rest
                    .trim_start()
                    .starts_with(|ch: char| ch == '"' || is_identifier_char(ch)) =>
        {
            rest.trim_start()
        }
        _ => full_target,
    };
    // The options follow the endpoint; a file name or command is a string
    // literal whose words (`/tmp/binary.csv`) must not be read as options.
    let (endpoint, options) = parse_copy_endpoint(after_direction)?;
    let (options, where_clause) = split_copy_where(options);
    if where_clause.is_some() && direction == CopyDirection::ToStdout {
        return Err(PgWireError::Sql(bicdb_sql::SqlError::RaisedException {
            sqlstate: "42601".to_string(),
            message: "WHERE clause not allowed with COPY TO".to_string(),
            detail: None,
        }));
    }
    // PostgreSQL's option list: the legacy `COPY BINARY t` keyword comes
    // first, then the options after the endpoint. Each is implemented or
    // refused here, before COPY mode; none is ignored.
    let mut defs = Vec::new();
    if target.len() != full_target.len() {
        defs.push(CopyDefElem {
            name: "format".into(),
            arg: Some(CopyArg::Str("binary".into())),
        });
    }
    defs.extend(parse_copy_option_list(options)?);
    let copy_options = process_copy_options(&defs, direction == CopyDirection::FromStdin)?;
    if copy_options.encoding == CopyEncoding::EucJp && endpoint != CopyEndpoint::Client {
        return Err(PgWireError::Sql(SqlError::Unsupported(
            "COPY ENCODING EUC_JP requires STDIN or STDOUT".into(),
        )));
    }
    let binary = copy_options.binary;
    let format = if copy_options.csv {
        CopyFormat::Csv
    } else {
        CopyFormat::Text
    };
    let header = copy_options.header;
    let header_match = copy_options.header_match;

    let query =
        if direction == CopyDirection::ToStdout && target.starts_with('(') && target.ends_with(')')
        {
            Some(target[1..target.len() - 1].trim().to_string())
        } else {
            None
        };
    let (relation, columns, relation_sql) = if query.is_some() {
        (None, Vec::new(), None)
    } else {
        let (relation, columns, relation_sql) = parse_copy_table_target(target)?;
        (Some(relation), columns, Some(relation_sql))
    };
    Ok(Some(CopyStatement {
        relation,
        relation_sql,
        columns,
        direction,
        endpoint,
        format,
        query,
        header,
        header_match,
        header_expected: Vec::new(),
        binary,
        binary_column_oids: Vec::new(),
        where_clause,
        options: copy_options,
    }))
}

/// COPY options and a trailing `WHERE <condition>` (outside parentheses and
/// string literals), which the options must not be read from.
pub(crate) fn split_copy_where(options: &str) -> (&str, Option<String>) {
    let mut depth = 0_i32;
    let mut quoted = false;
    for (idx, ch) in options.char_indices() {
        match ch {
            '\'' => quoted = !quoted,
            '(' if !quoted => depth += 1,
            ')' if !quoted => depth -= 1,
            _ if !quoted && depth == 0 && word_at(options, idx, "where") => {
                return (
                    &options[..idx],
                    Some(options[idx + "where".len()..].trim().to_string()),
                );
            }
            _ => {}
        }
    }
    (options, None)
}

/// The endpoint after `FROM`/`TO` and the option text that follows it.
/// PostgreSQL's grammar (`copy_file_name`) takes `STDIN` or `STDOUT` for
/// either direction, a string constant naming a server file, or `PROGRAM`
/// followed by a string constant.
pub(crate) fn parse_copy_endpoint(after_direction: &str) -> Result<(CopyEndpoint, &str)> {
    let text = after_direction.trim_start();
    for word in ["stdin", "stdout"] {
        if word_at(text, 0, word) {
            return Ok((CopyEndpoint::Client, &text[word.len()..]));
        }
    }
    if word_at(text, 0, "program") {
        let rest = text["program".len()..].trim_start();
        return match parse_copy_string_literal(rest) {
            Some((command, options)) => Ok((CopyEndpoint::Program(command), options)),
            None => Err(copy_syntax_error(rest)),
        };
    }
    match parse_copy_string_literal(text) {
        Some((path, options)) => Ok((CopyEndpoint::File(path), options)),
        None => Err(copy_syntax_error(text)),
    }
}

fn copy_syntax_error(at: &str) -> PgWireError {
    let token = at
        .split(|ch: char| ch.is_whitespace() || ch == '(' || ch == ';')
        .find(|token| !token.is_empty());
    PgWireError::Sql(bicdb_sql::SqlError::RaisedException {
        sqlstate: "42601".to_string(),
        message: match token {
            Some(token) => format!("syntax error at or near \"{token}\""),
            None => "syntax error at end of input".to_string(),
        },
        detail: None,
    })
}

/// A leading SQL string constant (`'...'` with `''` doubling, `E'...'` with
/// backslash escapes, or a dollar-quoted string) and the text after it.
pub(crate) fn parse_copy_string_literal(text: &str) -> Option<(String, &str)> {
    let bytes = text.as_bytes();
    if bytes.first() == Some(&b'$') {
        let close = text[1..].find('$')? + 1;
        let tag = &text[..=close];
        if !tag[1..tag.len() - 1]
            .chars()
            .all(|ch| ch.is_alphanumeric() || ch == '_')
        {
            return None;
        }
        let body_start = close + 1;
        let end = text[body_start..].find(tag)? + body_start;
        return Some((text[body_start..end].to_string(), &text[end + tag.len()..]));
    }
    let (escapes, start) = match bytes {
        [b'e' | b'E', b'\'', ..] => (true, 2),
        [b'\'', ..] => (false, 1),
        _ => return None,
    };
    let mut value = String::new();
    let mut chars = text[start..].char_indices();
    while let Some((idx, ch)) = chars.next() {
        match ch {
            '\'' => {
                if text[start + idx + 1..].starts_with('\'') {
                    chars.next();
                    value.push('\'');
                } else {
                    return Some((value, &text[start + idx + 1..]));
                }
            }
            '\\' if escapes => {
                let (_, escaped) = chars.next()?;
                value.push(match escaped {
                    'n' => '\n',
                    't' => '\t',
                    'r' => '\r',
                    'b' => '\u{8}',
                    'f' => '\u{c}',
                    other => other,
                });
            }
            other => value.push(other),
        }
    }
    None
}

pub(crate) fn split_copy_direction(body: &str) -> Result<(&str, CopyDirection, &str)> {
    let mut depth = 0_i32;
    for (idx, ch) in body.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => depth -= 1,
            _ => {}
        }
        if depth == 0 {
            if word_at(body, idx, "from") {
                return Ok((
                    body[..idx].trim(),
                    CopyDirection::FromStdin,
                    body[idx + 4..].trim(),
                ));
            }
            if word_at(body, idx, "to") {
                return Ok((
                    body[..idx].trim(),
                    CopyDirection::ToStdout,
                    body[idx + 2..].trim(),
                ));
            }
        }
    }
    Err(PgWireError::Server("COPY requires FROM or TO".to_string()))
}

pub(crate) fn parse_copy_table_target(target: &str) -> Result<(String, Vec<String>, String)> {
    let target = target.trim();
    if target.is_empty() || target.starts_with('(') {
        return Err(PgWireError::Server(
            "COPY FROM STDIN requires a table name".to_string(),
        ));
    }
    if let Some(open) = target.find('(') {
        let close = target
            .rfind(')')
            .ok_or_else(|| PgWireError::Server("COPY column list is missing ')'".to_string()))?;
        let relation = normalize_qualified_relation_identifier(target[..open].trim());
        let columns = target[open + 1..close]
            .split(',')
            .map(|column| normalize_copy_identifier(column.trim()))
            .filter(|column| !column.is_empty())
            .collect::<Vec<_>>();
        if columns.is_empty() {
            return Err(PgWireError::Server(
                "COPY column list must not be empty".to_string(),
            ));
        }
        Ok((relation, columns, target[..open].trim().to_string()))
    } else {
        Ok((
            normalize_qualified_relation_identifier(target),
            Vec::new(),
            target.to_string(),
        ))
    }
}

pub(crate) fn execute_copy_query(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    copy: &mut CopyStatement,
) -> Result<SqlResult> {
    let sql = if let Some(query) = &copy.query {
        query.clone()
    } else {
        let relation = copy
            .relation_sql
            .as_ref()
            .ok_or_else(|| PgWireError::Server("COPY TO missing relation".to_string()))?;
        // PostgreSQL leaves generated columns (stored and virtual) out of
        // the default list and refuses them when named.
        let columns = match copy_target_columns(server, state, copy, &copy.columns)? {
            Some((targets, _)) => targets,
            None => copy.columns.clone(),
        };
        if columns.is_empty() {
            format!("SELECT * FROM {relation}")
        } else {
            format!(
                "SELECT {} FROM {relation}",
                columns
                    .iter()
                    .map(|column| quote_sql_identifier(column))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        }
    };
    let result = execute_server_sql_with_options(server, state, &sql, false)?;
    // FORCE_QUOTE names columns of what is written.
    let all = match copy_target_columns(server, state, copy, &[])? {
        Some((defaults, _)) => defaults,
        None => result.columns.clone(),
    };
    copy.options
        .resolve_columns(&result.columns, &all, copy.relation.as_deref())?;
    Ok(result)
}

pub(crate) fn copy_in_data(state: &mut ConnectionState, payload: &[u8]) -> Result<()> {
    let copy = state
        .copy_in
        .as_mut()
        .ok_or_else(|| PgWireError::Protocol("COPY FROM STDIN is not active".to_string()))?;
    if copy.text_trailer_seen {
        return Ok(());
    }
    if copy.spec.binary {
        copy.pending_bytes.extend_from_slice(payload);
        return copy_in_binary_rows(copy);
    }
    if copy.spec.options.encoding == CopyEncoding::EucJp {
        return copy_in_euc_jp(copy, payload, false);
    }
    if copy.spec.options.encoding == CopyEncoding::Latin1 {
        // ENCODING 'LATIN1': every byte is the code point of its value.
        copy.pending
            .extend(payload.iter().map(|&byte| char::from(byte)));
        payload_records(copy)?;
        return Ok(());
    }
    // Decode everything up to a character split by the message boundary;
    // keep its leading bytes for the next CopyData.
    copy.pending_bytes.extend_from_slice(payload);
    let valid = match std::str::from_utf8(&copy.pending_bytes) {
        Ok(text) => text.len(),
        Err(error) if error.error_len().is_none() => error.valid_up_to(),
        Err(error) => {
            let start = error.valid_up_to();
            // A complete text end marker makes the remaining bytes irrelevant,
            // even if the marker and those bytes were in the same CopyData.
            if copy.spec.format == CopyFormat::Text {
                let prefix =
                    std::str::from_utf8(&copy.pending_bytes[..start]).expect("valid UTF-8 prefix");
                copy.pending.push_str(prefix);
                payload_records(copy)?;
                if copy.text_trailer_seen {
                    copy.pending_bytes.clear();
                    return Ok(());
                }
            }
            let end = (start + error.error_len().unwrap_or(1) + 1).min(copy.pending_bytes.len());
            let shown = copy.pending_bytes[start..end]
                .iter()
                .map(|byte| format!("0x{byte:02x}"))
                .collect::<Vec<_>>()
                .join(" ");
            return Err(PgWireError::Sql(SqlError::coded_public(
                "22021",
                format!("invalid byte sequence for encoding \"UTF8\": {shown}"),
                None,
                None,
            )));
        }
    };
    let rest = copy.pending_bytes.split_off(valid);
    let decoded = std::mem::replace(&mut copy.pending_bytes, rest);
    // Valid by construction: `valid` is a UTF-8 boundary.
    copy.pending.push_str(
        std::str::from_utf8(&decoded).map_err(|error| PgWireError::Protocol(error.to_string()))?,
    );
    payload_records(copy)?;
    if copy.text_trailer_seen {
        copy.pending_bytes.clear();
    }
    Ok(())
}

fn copy_in_euc_jp(copy: &mut CopyInState, payload: &[u8], eof: bool) -> Result<()> {
    if copy.deferred_error.is_some() {
        return Ok(());
    }
    let mut bytes = std::mem::take(&mut copy.pending_bytes);
    bytes.extend_from_slice(payload);
    let (consumed, error) = crate::copy_euc_jp::decode_prefix(&bytes, &mut copy.pending, eof);
    payload_records(copy)?;
    if let Some(error) = error {
        if !copy.text_trailer_seen && copy.deferred_error.is_none() {
            // The record was never successfully read, so its context has a
            // line number but no quoted record. Replay earlier complete rows
            // before raising the encoding error.
            let prefix = std::mem::take(&mut copy.pending);
            note_csv_embedded_lines(copy, &prefix, false);
            copy.line_number += 1 + std::mem::take(&mut copy.csv_embedded_lines);
            copy.deferred_error = Some(with_copy_line_context(error, copy, None));
        }
    }
    if copy.text_trailer_seen || copy.deferred_error.is_some() {
        copy.pending.clear();
    } else {
        copy.pending_bytes.extend_from_slice(&bytes[consumed..]);
    }
    Ok(())
}

/// Hand every complete record in `pending` to `copy_in_line`.
fn payload_records(copy: &mut CopyInState) -> Result<()> {
    while let Some(newline) = next_copy_record_end(copy) {
        let mut line = copy.pending[..newline].to_string();
        note_csv_embedded_lines(copy, &line, true);
        if line.ends_with('\r') {
            line.pop();
        }
        copy.pending.drain(..=newline);
        copy.csv_scanned = 0;
        copy_in_line(copy, &line, true)?;
        if copy.text_trailer_seen {
            copy.pending.clear();
            break;
        }
        spill_copy_rows_if_needed(copy)?;
    }
    Ok(())
}

/// PostgreSQL's line count for a CSV record: a line end inside a quoted
/// field counts as a line, where "line end" is the input's end-of-line
/// character once the first record has shown it (`\n`, or `\r` for CRLF
/// input) and `\r` before that. `terminated`: the record ended at a newline
/// (which then fixes the end-of-line style).
pub(crate) fn note_csv_embedded_lines(copy: &mut CopyInState, record: &str, terminated: bool) {
    if copy.spec.format != CopyFormat::Csv {
        return;
    }
    let body = if terminated {
        record.strip_suffix('\r').unwrap_or(record)
    } else {
        record
    };
    let target = match copy.csv_eol_crlf {
        Some(false) => '\n',
        Some(true) | None => '\r',
    };
    let quote = copy.spec.options.quote as char;
    let escape = Some(copy.spec.options.escape as char).filter(|&escape| escape != quote);
    let mut quoted = false;
    let mut last_was_escape = false;
    let mut count = 0_u64;
    for ch in body.chars() {
        if quoted && Some(ch) == escape {
            last_was_escape = !last_was_escape;
        }
        if ch == quote && !last_was_escape {
            quoted = !quoted;
        } else if quoted && ch == target {
            count += 1;
        }
        if Some(ch) != escape {
            last_was_escape = false;
        }
    }
    copy.csv_embedded_lines = count;
    if terminated && copy.csv_eol_crlf.is_none() {
        copy.csv_eol_crlf = Some(record.ends_with('\r'));
    }
}

/// The newline ending the next record in `pending`. In CSV a newline inside
/// a quoted field belongs to the field, as PostgreSQL reads it: every quote
/// character toggles the quoted state (a doubled quote toggles twice). The
/// scan resumes where the previous call stopped.
fn next_copy_record_end(copy: &mut CopyInState) -> Option<usize> {
    if copy.spec.format != CopyFormat::Csv {
        return copy.pending.find('\n');
    }
    let quote = copy.spec.options.quote;
    // An escape equal to the quote is just the toggle (PostgreSQL ignores it).
    let escape = Some(copy.spec.options.escape).filter(|&escape| escape != quote);
    let bytes = copy.pending.as_bytes();
    let mut idx = copy.csv_scanned;
    while idx < bytes.len() {
        let c = bytes[idx];
        // PostgreSQL's CopyReadLineText: an escaped quote inside quotes
        // does not end them.
        if copy.csv_in_quote && Some(c) == escape {
            copy.csv_last_was_escape = !copy.csv_last_was_escape;
        }
        if c == quote && !copy.csv_last_was_escape {
            copy.csv_in_quote = !copy.csv_in_quote;
        }
        if Some(c) != escape {
            copy.csv_last_was_escape = false;
        }
        if c == b'\n' && !copy.csv_in_quote {
            copy.csv_scanned = idx;
            return Some(idx);
        }
        idx += 1;
    }
    copy.csv_scanned = bytes.len();
    None
}

pub(crate) fn finish_copy_in(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
) -> Result<usize> {
    let started_guc_transaction = state
        .copy_in
        .as_ref()
        .is_some_and(|copy| copy.started_guc_transaction);
    let owns_serializable_transaction = state
        .copy_in
        .as_ref()
        .is_some_and(|copy| copy.owns_serializable_transaction);
    let result = delegation::validate_delegation(server, state)
        .and_then(|_| finish_copy_in_inner(server, state));
    let result = if owns_serializable_transaction {
        let result = result.and_then(|count| {
            let deadline = (!server.config.query_timeout.is_zero())
                .then(|| Instant::now() + server.config.query_timeout);
            let cancellation = CancellationToken::new(state.cancel_token.clone(), deadline);
            commit_buffered_transaction(server, state, &cancellation)?;
            Ok(count)
        });
        if result.is_err() && state.in_transaction {
            rollback_open_transaction(server, state, None)?;
        }
        result
    } else {
        result
    };
    if result.is_err() {
        state.copy_in = None;
    }
    if started_guc_transaction {
        if result.is_ok() {
            state.session_state.commit_transaction();
        } else {
            state.session_state.rollback_transaction();
        }
    }
    if let Err(memory_error) = enforce_persistent_connection_memory(state, &server.config) {
        state.session_state.rollback_transaction();
        let memory_error =
            classify_memory_error_after_transaction_cleanup(state, &server.config, memory_error);
        if result.is_ok() || memory_error.closes_connection() {
            return Err(memory_error);
        }
    }
    result
}

pub(crate) fn abort_copy_in(server: &Arc<PgWireServer>, state: &mut ConnectionState) -> Result<()> {
    if let Some(copy) = state.copy_in.take() {
        if state.implicit_extended_transaction.is_some() {
            extended_transaction::abort(server, state)?;
        } else if copy.owns_serializable_transaction || state.implicit_simple_transaction {
            rollback_open_transaction(server, state, None)?;
        } else if copy.started_guc_transaction {
            state.session_state.rollback_transaction();
        }
    }
    Ok(())
}

pub(crate) fn finish_copy_in_inner(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
) -> Result<usize> {
    ensure_server_writable(server)?;
    // Metadata discovery and BEGIN/COMMIT acquire their own query permits.
    // Admit each insertion batch below rather than holding a permit while
    // waiting for another one: a single-slot server must make progress too.
    let deadline = (!server.config.query_timeout.is_zero())
        .then(|| Instant::now() + server.config.query_timeout);
    let cancellation = CancellationToken::new(state.cancel_token.clone(), deadline);
    cancellation
        .check()
        .map_err(|error| classify_bicdb_interrupt(server, state, error))?;
    let mut copy = state
        .copy_in
        .take()
        .ok_or_else(|| PgWireError::Protocol("COPY FROM STDIN is not active".to_string()))?;
    if copy.spec.options.encoding == CopyEncoding::EucJp && !copy.pending_bytes.is_empty() {
        copy_in_euc_jp(&mut copy, &[], true)?;
    }
    if !copy.pending_bytes.is_empty() {
        return Err(PgWireError::Protocol(
            "COPY data ends with an incomplete UTF-8 character".to_string(),
        ));
    }
    if !copy.pending.is_empty() {
        let line = std::mem::take(&mut copy.pending);
        note_csv_embedded_lines(&mut copy, &line, false);
        let terminated = line.ends_with('\r');
        let record = line.trim_end_matches('\r');
        copy_in_line(&mut copy, record, terminated)?;
        spill_copy_rows_if_needed(&mut copy)?;
    }
    if let Some(spill) = copy.spill.as_mut() {
        spill.writer.flush()?;
    }
    let relation = copy
        .spec
        .relation
        .clone()
        .ok_or_else(|| PgWireError::Server("COPY FROM STDIN missing relation".to_string()))?;
    let columns = if !copy.target_columns.is_empty() {
        // Resolved when COPY began: the named columns, or every column
        // that is not generated.
        copy.target_columns.clone()
    } else if copy.spec.columns.is_empty() {
        let relation_sql = copy.spec.relation_sql.as_ref().ok_or_else(|| {
            PgWireError::Server("COPY FROM STDIN missing SQL relation".to_string())
        })?;
        // Resolve the relation as the session does (search_path, role).
        let result = execute_server_sql_for_describe_with_session(
            server,
            &format!("SELECT * FROM {relation_sql}"),
            &state.session_state,
            state.security_context.as_ref(),
            &mut state.catalog_cache,
        )?;
        result.columns
    } else {
        copy.spec.columns.clone()
    };
    if columns.is_empty() {
        return Err(PgWireError::Server(
            "COPY FROM STDIN requires known target columns".to_string(),
        ));
    }

    let mut copied_rows = copy.inserted_rows;
    if state.in_transaction {
        copied_rows += finish_transactional_copy_in(
            server,
            state,
            &mut copy,
            &relation,
            &columns,
            &cancellation,
        )?;
    } else {
        copied_rows +=
            finish_direct_copy_in(server, state, &mut copy, &relation, &columns, &cancellation)?;
    }
    let skipped = copy.skipped_rows;
    if copy.spec.options.on_error_ignore && skipped > 0 && !copy.spec.options.log_silent {
        state.pending_notices.push(bicdb_sql::SqlNotice {
            sqlstate: "00000".to_string(),
            message: if skipped == 1 {
                "1 row was skipped due to data type incompatibility".to_string()
            } else {
                format!("{skipped} rows were skipped due to data type incompatibility")
            },
            fields: Vec::new(),
        });
    }

    state.queries_executed += 1;
    server.queries_executed.fetch_add(1, Ordering::SeqCst);
    server.writes_executed.fetch_add(1, Ordering::SeqCst);
    server
        .connections
        .lock()
        .unwrap()
        .insert(state.connection_id, state.snapshot());
    Ok(copied_rows)
}

pub(crate) fn spill_copy_rows_if_needed(copy: &mut CopyInState) -> Result<()> {
    if copy.rows.len() < COPY_IN_FLUSH_ROWS {
        return Ok(());
    }
    spill_copy_rows(copy)
}

pub(crate) fn spill_copy_rows(copy: &mut CopyInState) -> Result<()> {
    if copy.rows.is_empty() {
        return Ok(());
    }
    if copy.spill.is_none() {
        copy.spill = Some(CopySpillState::new()?);
    }
    let spill = copy
        .spill
        .as_mut()
        .ok_or_else(|| PgWireError::Server("COPY spill was not initialized".to_string()))?;
    let lines = std::mem::take(&mut copy.row_lines);
    let mut marks = std::mem::take(&mut copy.row_marks);
    for (idx, row) in copy.rows.drain(..).enumerate() {
        // Each row keeps its input line number for the error CONTEXT and its
        // DEFAULT markers.
        let line = lines.get(idx).copied().unwrap_or_default();
        let row_marks = marks.get_mut(idx).map(std::mem::take).unwrap_or_default();
        serde_json::to_writer(&mut spill.writer, &(line, row, row_marks))
            .map_err(|error| PgWireError::Server(error.to_string()))?;
        spill.writer.write_all(b"\n")?;
        spill.rows += 1;
    }
    Ok(())
}

pub(crate) fn finish_direct_copy_in(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    copy: &mut CopyInState,
    relation: &str,
    columns: &[String],
    cancellation: &CancellationToken,
) -> Result<usize> {
    // COPY is one statement even when its input was spilled/replayed in
    // batches. A later trigger or constraint failure must undo earlier batches.
    execute_server_sql(server, state, "BEGIN")?;
    let result = finish_transactional_copy_in(server, state, copy, relation, columns, cancellation)
        .and_then(|count| {
            // The COMMIT would take the notices COPY's rows raised (ON_ERROR
            // VERBOSE, triggers) for its own result; they belong to COPY.
            let mut notices = std::mem::take(&mut state.pending_notices);
            let commit = execute_server_sql(server, state, "COMMIT");
            notices.append(&mut state.pending_notices);
            state.pending_notices = notices;
            if let Ok(result) = &commit {
                state.pending_notices.extend(result.notices.iter().cloned());
            }
            commit?;
            Ok(count)
        });
    if result.is_err() {
        rollback_open_transaction(server, state, None)?;
    }
    result
}

pub(crate) fn finish_transactional_copy_in(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    copy: &mut CopyInState,
    relation: &str,
    columns: &[String],
    cancellation: &CancellationToken,
) -> Result<usize> {
    let options = &copy.spec.options;
    let rules = bicdb_sql::CopyFromRules {
        on_error_ignore: options.on_error_ignore,
        verbose: options.log_verbose,
        reject_limit: options.reject_limit,
        skipped_before: 0,
        where_clause: copy.spec.where_clause.clone(),
    };
    let skipped = std::cell::Cell::new(copy.skipped_rows);
    // Keep earlier replay batches private until the whole COPY succeeds.
    let mut notifications = Vec::new();
    let mut notification_memory = 0_usize;
    let mut insert_batch = |rows, lines: Vec<u64>, marks: Vec<Vec<usize>>| {
        let (count, emitted) = append_copy_insert_statements(
            server,
            state,
            relation,
            columns,
            rows,
            Some(CopyRowsContext {
                lines,
                marks,
                rules: &rules,
                skipped: &skipped,
            }),
            cancellation,
        )?;
        if !emitted.is_empty() {
            notification_memory =
                notification_memory.saturating_add(notification_memory_estimate(&emitted));
            // COPY may replay many spilled batches. Count each event once
            // and abort this COPY before an unbounded journal can accumulate.
            enforce_connection_memory_estimate(
                state
                    .memory_estimate()
                    .saturating_sub(state.active_request_bytes)
                    .saturating_add(notification_memory),
                &server.config,
            )?;
            notifications.extend(emitted);
        }
        Ok(count)
    };
    let mut copied_rows = replay_spilled_copy_rows(
        copy,
        COPY_IN_TRANSACTION_BATCH_ROWS,
        &mut insert_batch,
        cancellation,
    )?;
    if !copy.rows.is_empty() {
        copied_rows += insert_batch(
            std::mem::take(&mut copy.rows),
            std::mem::take(&mut copy.row_lines),
            std::mem::take(&mut copy.row_marks),
        )?;
    }
    copy.skipped_rows = skipped.get();
    if let Some(error) = copy.deferred_error.take() {
        return Err(error);
    }
    state.tx_notifications.extend(notifications);
    Ok(copied_rows)
}

/// What COPY FROM knows about a batch of rows beyond their values: input
/// lines, DEFAULT markers, the statement's rules and the rows skipped so far.
pub(crate) struct CopyRowsContext<'a> {
    pub(crate) lines: Vec<u64>,
    pub(crate) marks: Vec<Vec<usize>>,
    pub(crate) rules: &'a bicdb_sql::CopyFromRules,
    pub(crate) skipped: &'a std::cell::Cell<u64>,
}

pub(crate) fn replay_spilled_copy_rows<F>(
    copy: &mut CopyInState,
    batch_rows: usize,
    mut consume_batch: F,
    cancellation: &CancellationToken,
) -> Result<usize>
where
    F: FnMut(Vec<Vec<Option<String>>>, Vec<u64>, Vec<Vec<usize>>) -> Result<usize>,
{
    let Some(spill) = copy.spill.as_mut() else {
        return Ok(0);
    };
    spill.writer.flush()?;
    let file = File::open(&spill.path)?;
    let reader = BufReader::new(file);
    let mut batch = Vec::with_capacity(batch_rows);
    let mut batch_lines = Vec::with_capacity(batch_rows);
    let mut batch_marks = Vec::with_capacity(batch_rows);
    let mut copied_rows = 0;
    for line in reader.lines() {
        cancellation.check().map_err(PgWireError::from)?;
        let line = line?;
        let (input_line, row, marks) =
            serde_json::from_str::<(u64, Vec<Option<String>>, Vec<usize>)>(&line)
                .map_err(|error| PgWireError::Server(error.to_string()))?;
        batch.push(row);
        batch_lines.push(input_line);
        batch_marks.push(marks);
        if batch.len() >= batch_rows {
            copied_rows += consume_batch(
                std::mem::take(&mut batch),
                std::mem::take(&mut batch_lines),
                std::mem::take(&mut batch_marks),
            )?;
        }
    }
    if !batch.is_empty() {
        copied_rows += consume_batch(batch, batch_lines, batch_marks)?;
    }
    Ok(copied_rows)
}

pub(crate) fn append_copy_insert_statements(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    relation: &str,
    columns: &[String],
    rows: Vec<Vec<Option<String>>>,
    context: Option<CopyRowsContext<'_>>,
    cancellation: &CancellationToken,
) -> Result<(usize, Vec<(String, String)>)> {
    for (idx, row) in rows.iter().enumerate() {
        if idx % 1024 == 0 {
            cancellation
                .check()
                .map_err(|error| classify_bicdb_interrupt(server, state, error))?;
        }
        if row.len() != columns.len() {
            return Err(PgWireError::Server(format!(
                "COPY expected {} columns, got {}",
                columns.len(),
                row.len()
            )));
        }
    }
    let mut count = rows.len();
    state.tx_write_tables.insert(relation.to_string());
    // Defaults and trigger bodies can allocate sequences or change catalogs.
    // Keep COPY's existing exclusive batch execution, but retain one transaction
    // across batches. Query admission is per batch, before taking connection
    // state, and is released before subsequent transaction-control SQL.
    ensure_server_writable(server)?;
    let _permit = server.acquire_query(QueryKind::Write)?;
    let admission = server.try_admit_write()?;
    let mut db = server.write_db_with_admission(&admission)?;
    let Some(tx) = state.tx.take() else {
        return Err(PgWireError::Server(
            "transaction is open but no transaction state is available".to_string(),
        ));
    };
    let catalog_cache = std::mem::take(&mut state.catalog_cache);
    let ddl_undo_log = std::mem::take(&mut state.tx_ddl_undo);
    let mut session =
        with_connection_guc_state(sql_session_for_server(server, &mut db), server, state)
            .with_catalog_cache(catalog_cache)
            .with_ddl_undo_log(ddl_undo_log)
            .with_cancellation(cancellation.clone())
            .with_pending_transaction(tx);
    let started = Instant::now();
    let result = match &context {
        Some(context) if context.lines.len() == rows.len() => {
            let mut rules = context.rules.clone();
            rules.skipped_before = context.skipped.get();
            session
                .copy_insert_rows_with_rules(
                    relation,
                    columns,
                    rows,
                    &context.lines,
                    &context.marks,
                    &rules,
                )
                .map(|(outcome, notices)| {
                    // Rows ON_ERROR or WHERE left out are not copied.
                    count = outcome.inserted;
                    context.skipped.set(context.skipped.get() + outcome.skipped);
                    notices
                })
        }
        _ => session
            .copy_insert_rows_reporting(relation, columns, rows)
            .map(|(_, notices)| notices),
    };
    capture_connection_guc_state(state, &session);
    state.tx = session.take_pending_transaction();
    state.tx_ddl_undo = session.take_ddl_undo_log();
    let emitted = session.take_pending_notifications();
    state.catalog_cache = session.into_catalog_cache();
    server.record_write_execution(duration_nanos_u64(started.elapsed()));
    state
        .pending_notices
        .append(&mut result.map_err(PgWireError::from)?);
    Ok((count, emitted))
}

fn copy_in_line(copy: &mut CopyInState, line: &str, terminated: bool) -> Result<()> {
    if copy.deferred_error.is_some() {
        // The input already failed at an earlier line; the rest is read and
        // dropped, as PostgreSQL drops it after its error.
        return Ok(());
    }
    match copy_in_line_inner(copy, line, terminated) {
        // A row that cannot be read fails COPY where PostgreSQL reaches it:
        // after the rows before it were converted, so an earlier row's bad
        // value is the error reported (see `finish_transactional_copy_in`).
        Err(error) if !copy.spec.header || copy.header_seen => {
            copy.deferred_error = Some(error);
            Ok(())
        }
        other => other,
    }
}

fn copy_in_line_inner(copy: &mut CopyInState, line: &str, terminated: bool) -> Result<()> {
    // A blank record is one field: empty text, or CSV NULL. It is also a
    // real header record when HEADER is set. No input is handled by the
    // pending-buffer boundary, not by discarding a parsed record here.
    if copy.spec.format == CopyFormat::Text && line == "\\." && terminated {
        copy.text_trailer_seen = true;
        return Ok(());
    }
    // PostgreSQL counts line ends inside a quoted CSV field as lines.
    copy.line_number += 1 + std::mem::take(&mut copy.csv_embedded_lines);
    if copy.spec.format == CopyFormat::Text {
        let mut bytes = line.bytes();
        while let Some(byte) = bytes.next() {
            if byte == b'\\' && bytes.next() == Some(b'.') {
                return Err(with_copy_line_context(
                    bad_copy_data("end-of-copy marker is not alone on its line"),
                    copy,
                    None,
                ));
            }
        }
    }
    let mut marks = Vec::new();
    let mut parse = |copy: &CopyInState| {
        marks.clear();
        match copy.spec.format {
            CopyFormat::Text => parse_text_fields_marked(line, &copy.spec.options, &mut marks),
            CopyFormat::Csv => parse_csv_fields_marked(line, &copy.spec.options, &mut marks),
        }
        .map_err(|error| with_copy_line_context(error, copy, Some(line)))
    };
    if copy.spec.header && !copy.header_seen {
        copy.header_seen = true;
        if copy.spec.header_match {
            let fields = parse(copy)?;
            check_copy_header(&fields, &copy.spec.header_expected, &copy.spec.options.null)
                .map_err(|error| with_copy_line_context(error, copy, Some(line)))?;
        }
        return Ok(());
    }
    let row = parse(copy)?;
    let expected = copy.target_columns.len();
    // The DEFAULT marker stands for a column default, which the column must
    // have; past the last column it is just extra data.
    marks.retain(|&index| expected == 0 || index < expected);
    if let Some(&index) = marks.iter().find(|&&index| {
        !copy
            .spec
            .options
            .default_flags
            .get(index)
            .copied()
            .unwrap_or(true)
    }) {
        let column = copy.target_columns.get(index).cloned().unwrap_or_default();
        return Err(with_copy_line_context(
            PgWireError::Sql(SqlError::coded_public(
                "22P04",
                "unexpected default marker in COPY data",
                Some(format!("Column \"{column}\" has no default value.")),
                None,
            )),
            copy,
            Some(line),
        ));
    }
    if expected > 0 && row.len() != expected {
        let message = match copy.target_columns.get(row.len()) {
            Some(column) if row.len() < expected => {
                format!("missing data for column \"{column}\"")
            }
            _ => "extra data after last expected column".to_string(),
        };
        return Err(with_copy_line_context(
            bad_copy_data(&message),
            copy,
            Some(line),
        ));
    }
    copy.rows.push(row);
    copy.row_lines.push(copy.line_number);
    copy.row_marks.push(marks);
    Ok(())
}

/// PostgreSQL's COPY FROM context includes the record when it was read fully.
fn with_copy_line_context(
    error: PgWireError,
    copy: &CopyInState,
    line: Option<&str>,
) -> PgWireError {
    let mut context = format!("COPY {}, line {}", copy.display_relation, copy.line_number);
    if let Some(line) = line {
        context.push_str(&format!(": \"{}\"", bicdb_sql::copy_context_printout(line)));
    }
    match error {
        PgWireError::Sql(error) => PgWireError::Sql(bicdb_sql::SqlError::with_detail_fields(
            error,
            None,
            None,
            Some(context),
        )),
        other => other,
    }
}

pub(crate) const PGCOPY_SIGNATURE: &[u8; 11] = b"PGCOPY\n\xff\r\n\0";

fn bad_copy_data(message: &str) -> PgWireError {
    PgWireError::Sql(bicdb_sql::SqlError::RaisedException {
        sqlstate: "22P04".to_string(),
        message: message.to_string(),
        detail: None,
    })
}

/// Decodes complete binary COPY tuples from the pending bytes into text rows
/// (the form every COPY row takes before insertion); a partial tuple waits
/// for the next CopyData.
pub(crate) fn copy_in_binary_rows(copy: &mut CopyInState) -> Result<()> {
    let mut offset = 0usize;
    let bytes = std::mem::take(&mut copy.pending_bytes);
    let read_i16 = |at: usize| -> Option<i16> {
        bytes
            .get(at..at + 2)
            .map(|b| i16::from_be_bytes([b[0], b[1]]))
    };
    let read_i32 = |at: usize| -> Option<i32> {
        bytes
            .get(at..at + 4)
            .map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    };
    if !copy.header_seen {
        if bytes.len() < 19 {
            copy.pending_bytes = bytes;
            return Ok(());
        }
        if &bytes[..11] != PGCOPY_SIGNATURE {
            return Err(bad_copy_data("COPY file signature not recognized"));
        }
        let flags = read_i32(11).unwrap_or(0);
        if flags & 0x0001_0000 != 0 {
            return Err(bad_copy_data("invalid COPY file header (WITH OIDS)"));
        }
        let extension = read_i32(15).unwrap_or(0);
        if extension < 0 {
            return Err(bad_copy_data("invalid COPY file header (missing length)"));
        }
        let start = 19 + extension as usize;
        if bytes.len() < start {
            copy.pending_bytes = bytes;
            return Ok(());
        }
        copy.header_seen = true;
        offset = start;
    }
    loop {
        if copy.binary_trailer_seen {
            return Ok(());
        }
        let Some(count) = read_i16(offset) else {
            break;
        };
        if count == -1 {
            copy.binary_trailer_seen = true;
            return Ok(());
        }
        let expected = copy.spec.binary_column_oids.len();
        if count < 0 || count as usize != expected {
            return Err(bad_copy_data(&format!(
                "row field count is {count}, expected {expected}"
            )));
        }
        let mut cursor = offset + 2;
        let mut fields = Vec::with_capacity(expected);
        let mut complete = true;
        for index in 0..expected {
            let Some(length) = read_i32(cursor) else {
                complete = false;
                break;
            };
            cursor += 4;
            if length == -1 {
                fields.push(None);
                continue;
            }
            if length < 0 {
                return Err(bad_copy_data("invalid field size"));
            }
            let Some(field) = bytes.get(cursor..cursor + length as usize) else {
                complete = false;
                break;
            };
            cursor += length as usize;
            let oid = copy.spec.binary_column_oids[index];
            fields.push(Some(decode_binary_nested_value_text(field, oid, None)?));
        }
        if !complete {
            break;
        }
        copy.line_number += 1;
        copy.rows.push(fields);
        copy.row_lines.push(copy.line_number);
        copy.row_marks.push(Vec::new());
        offset = cursor;
        spill_copy_rows_if_needed(copy)?;
    }
    copy.pending_bytes = bytes[offset..].to_vec();
    Ok(())
}

/// One binary COPY tuple: field count, then each field's length and bytes.
pub(crate) fn render_copy_binary_row(
    db: &BicDb,
    row: &[SqlValue],
    column_types: &[i32],
) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    output.extend_from_slice(&(row.len() as i16).to_be_bytes());
    for (index, value) in row.iter().enumerate() {
        if matches!(value, SqlValue::Null) {
            output.extend_from_slice(&(-1i32).to_be_bytes());
            continue;
        }
        let oid = column_types.get(index).copied().unwrap_or(25);
        let encoded = encode_result_value_with_db(db, value, oid, 1)?;
        output.extend_from_slice(&(encoded.len() as i32).to_be_bytes());
        output.extend_from_slice(&encoded);
    }
    Ok(output)
}

/// The binary COPY file header: signature, flags and an empty extension.
pub(crate) fn copy_binary_header() -> Vec<u8> {
    let mut output = PGCOPY_SIGNATURE.to_vec();
    output.extend_from_slice(&0i32.to_be_bytes());
    output.extend_from_slice(&0i32.to_be_bytes());
    output
}

/// PostgreSQL's `HEADER MATCH` check of a COPY FROM header line.
fn check_copy_header(fields: &[Option<String>], expected: &[String], null: &str) -> Result<()> {
    let bad = |message: String| {
        PgWireError::Sql(bicdb_sql::SqlError::RaisedException {
            sqlstate: "22P04".to_string(),
            message,
            detail: None,
        })
    };
    if fields.len() != expected.len() {
        return Err(bad(format!(
            "wrong number of fields in header line: got {}, expected {}",
            fields.len(),
            expected.len()
        )));
    }
    for (index, (field, name)) in fields.iter().zip(expected).enumerate() {
        let Some(field) = field else {
            return Err(bad(format!(
                "column name mismatch in header line field {}: got null value (\"{null}\"), expected \"{name}\"",
                index + 1
            )));
        };
        if field != name {
            return Err(bad(format!(
                "column name mismatch in header line field {}: got \"{field}\", expected \"{name}\"",
                index + 1
            )));
        }
    }
    Ok(())
}

/// The header line of `COPY ... TO (HEADER)`: the column names, written as
/// values (PostgreSQL's CopyAttributeOutText / CopyAttributeOutCSV).
pub(crate) fn render_copy_header(columns: &[String], opts: &CopyOptions) -> Result<Vec<u8>> {
    let mut output = String::new();
    for (idx, name) in columns.iter().enumerate() {
        if idx > 0 {
            output.push(opts.delimiter as char);
        }
        if opts.csv {
            render_csv_value(Some(name), false, columns.len() == 1, opts, &mut output);
        } else {
            render_text_value(Some(name), opts, &mut output);
        }
    }
    output.push('\n');
    encode_copy_line(output, opts)
}

pub(crate) fn render_copy_row(
    db: &BicDb,
    row: &[SqlValue],
    column_types: &[i32],
    opts: &CopyOptions,
) -> Result<Vec<u8>> {
    let mut output = String::new();
    for (idx, value) in row.iter().enumerate() {
        if idx > 0 {
            output.push(opts.delimiter as char);
        }
        let rendered = if matches!(value, SqlValue::Null) {
            None
        } else {
            let oid = column_types.get(idx).copied().unwrap_or(25);
            Some(
                String::from_utf8(encode_result_value_with_db(db, value, oid, 0)?)
                    .map_err(|error| PgWireError::Protocol(error.to_string()))?,
            )
        };
        if opts.csv {
            let force = opts.force_quote_flags.get(idx).copied().unwrap_or(false);
            render_csv_value(
                rendered.as_deref(),
                force,
                row.len() == 1,
                opts,
                &mut output,
            );
        } else {
            render_text_value(rendered.as_deref(), opts, &mut output);
        }
    }
    output.push('\n');
    encode_copy_line(output, opts)
}

pub(crate) fn copy_in_response(
    stream: &mut ClientStream,
    copy: &CopyStatement,
    column_count: usize,
) -> Result<()> {
    let format = i16::from(copy.binary);
    let mut payload = Vec::new();
    payload.push(format as u8);
    put_i16(&mut payload, column_count as i16);
    for _ in 0..column_count {
        put_i16(&mut payload, format);
    }
    write_message(stream, b'G', &payload)
}

pub(crate) fn copy_out_response(stream: &mut ClientStream, result: &SqlResult) -> Result<()> {
    copy_out_response_with_format(stream, result, false)
}

pub(crate) fn copy_out_response_with_format(
    stream: &mut ClientStream,
    result: &SqlResult,
    binary: bool,
) -> Result<()> {
    let format = i16::from(binary);
    let mut payload = Vec::new();
    payload.push(format as u8);
    put_i16(&mut payload, result.columns.len() as i16);
    for _ in &result.columns {
        put_i16(&mut payload, format);
    }
    write_message(stream, b'H', &payload)
}

pub(crate) fn copy_data(stream: &mut ClientStream, payload: &[u8]) -> Result<()> {
    write_message(stream, b'd', payload)
}

pub(crate) fn contains_word(input: &str, word: &str) -> bool {
    input
        .char_indices()
        .any(|(idx, _)| word_at(input, idx, word))
}

pub(crate) fn word_at(input: &str, idx: usize, word: &str) -> bool {
    let end = idx + word.len();
    if end > input.len() {
        return false;
    }
    input
        .get(idx..end)
        .is_some_and(|candidate| candidate.eq_ignore_ascii_case(word))
        && input[..idx]
            .chars()
            .next_back()
            .is_none_or(|ch| !is_identifier_char(ch))
        && input[end..]
            .chars()
            .next()
            .is_none_or(|ch| !is_identifier_char(ch))
}

pub(crate) fn is_identifier_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || ch == '_'
}

pub(crate) fn normalize_identifier(value: &str) -> String {
    let value = value.trim();
    if value.starts_with('"') && value.ends_with('"') && value.len() >= 2 {
        value[1..value.len() - 1].replace("\"\"", "\"")
    } else {
        value.to_string()
    }
}

fn normalize_copy_identifier(value: &str) -> String {
    let value = value.trim();
    if value.starts_with('"') {
        normalize_identifier(value)
    } else {
        value.to_ascii_lowercase()
    }
}

/// Normalize each component of a possibly schema-qualified relation while
/// KEEPING the qualifier: `Carrier_Private."Ctx" -> carrier_private.Ctx`.
/// COPY must not collapse `schema.table` to `table` — that silently
/// retargeted `COPY carrier_private.context_nonces` at `public`.
pub(crate) fn normalize_qualified_relation_identifier(value: &str) -> String {
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut quoted = false;
    let mut chars = value.char_indices().peekable();
    while let Some((idx, ch)) = chars.next() {
        if ch == '"' {
            if quoted && chars.peek().is_some_and(|(_, next)| *next == '"') {
                chars.next();
            } else {
                quoted = !quoted;
            }
        } else if ch == '.' && !quoted {
            parts.push(normalize_copy_identifier(value[start..idx].trim()));
            start = idx + 1;
        }
    }
    parts.push(normalize_copy_identifier(value[start..].trim()));
    parts.retain(|part| !part.is_empty());
    parts.join(".")
}

#[allow(dead_code)]
pub(crate) fn normalize_relation_identifier(value: &str) -> String {
    let mut quoted = false;
    let mut last_separator = None;
    let mut chars = value.char_indices().peekable();
    while let Some((idx, ch)) = chars.next() {
        if ch == '"' {
            if quoted && chars.peek().is_some_and(|(_, next)| *next == '"') {
                chars.next();
            } else {
                quoted = !quoted;
            }
        } else if ch == '.' && !quoted {
            last_separator = Some(idx);
        }
    }
    normalize_identifier(last_separator.map_or(value, |idx| &value[idx + 1..]))
}

/// Metadata outside SqlSession still belongs to the connection's actual live
/// owner. The returned guard owns its handles; no database read lock is held
/// while a caller subsequently executes SQL or acquires another server lock.
pub(crate) fn connection_catalog_read_access(
    server: &Arc<PgWireServer>,
    state: &ConnectionState,
) -> Result<Option<bicdb_core::CatalogReadAccess>> {
    let db = server.read_db_for_transaction_progress()?;
    Ok(db.enter_catalog_read_access(state.tx.as_ref())?)
}

fn typed_null_parameters(parameter_oids: &[i32]) -> Vec<String> {
    parameter_oids
        .iter()
        .map(|oid| {
            bicdb_sql::pg_type_name_by_oid(*oid)
                .map_or_else(|| "NULL".to_string(), |name| format!("NULL::{name}"))
        })
        .collect()
}

pub(crate) fn prepared_catalog_result_oids(
    db: &BicDb,
    sql: &str,
    parameter_oids: &[i32],
    session_state: &SqlSessionGucState,
    temp_schema: Option<&str>,
) -> Option<Vec<i32>> {
    let null_params = typed_null_parameters(parameter_oids);
    let sql = substitute_parameters(sql, &null_params).ok()?;
    let projection = mutating_with_describe_sql(&sql).or_else(|| {
        find_top_level_keyword(&sql, "returning")?;
        let statements = Parser::parse_sql(&PostgreSqlDialect {}, &sql).ok()?;
        let [statement] = statements.as_slice() else {
            return None;
        };
        describe_dml_as_select(statement)
    });
    let columns = infer_query_result_columns_for_describe_with_session(
        db,
        projection.as_deref().unwrap_or(&sql),
        session_state.session_gucs(),
        temp_schema,
    )
    .ok()??;
    Some(
        columns
            .iter()
            .map(|(_, pg_type)| {
                pg_type
                    .as_deref()
                    .and_then(|pg_type| oid_for_type_name_with_db(db, pg_type).ok().flatten())
                    .unwrap_or(25)
            })
            .collect(),
    )
}

pub(crate) fn parse_message(
    payload: &[u8],
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
) -> Result<ParsedStatementMessage> {
    extended_transaction::start_preparation(server, state)?;
    acquire_postgres_statement_snapshot(server, state, None, || {
        parse_payload_sql(payload).is_some_and(bicdb_sql::postgres_parse_requires_snapshot)
    })?;
    let db = server.read_db_for_transaction_progress()?;
    let _catalog_owner = db.enter_catalog_read_access(state.tx.as_ref())?;
    state.catalog_cache.with_schema_cache(&db, || {
        parse_message_inner(
            payload,
            server,
            &db,
            &state.session_state,
            &state.user,
            &bicdb_sql::temp_schema_for_backend(
                i32::try_from(state.connection_id).unwrap_or(i32::MAX),
            ),
        )
    })
}

fn parse_message_inner(
    payload: &[u8],
    server: &Arc<PgWireServer>,
    db: &BicDb,
    session_state: &SqlSessionGucState,
    user: &str,
    temp_schema: &str,
) -> Result<ParsedStatementMessage> {
    let mut idx = 0;
    let name = read_cstr(payload, &mut idx)?;
    let sql = read_cstr(payload, &mut idx)?;
    let source_sql = sql.clone();
    let mut sql = if bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile)
        && !is_server_status_query(&sql)
    {
        bicdb_sql::oracle::lower_session_sql(
            db,
            &sql,
            &server.config.sql_profile,
            session_state
                .session_gucs()
                .get("search_path")
                .map(String::as_str),
            user,
        )?
    } else if is_server_status_query(&sql) {
        sql
    } else {
        // String constants take PostgreSQL's decoding first, as for a
        // simple query.
        let sql =
            match bicdb_sql::normalize_client_string_constants(&sql, session_state.session_gucs())?
            {
                std::borrow::Cow::Borrowed(_) => sql,
                std::borrow::Cow::Owned(normalized) => normalized,
            };
        if concurrent_index::is_concurrent_index_command(&sql) {
            // The command has no result shape. Keep its logical names for
            // authorization and binding under the actual Execute guard.
            sql
        } else {
            // Bind unqualified relations through the session's search_path
            // before the statement is described, as execution will.
            bicdb_sql::search_path::bind_session_sql_with_temp(
                db,
                &sql,
                session_state.session_gucs(),
                Some(temp_schema),
            )?
            .unwrap_or(sql)
        }
    };
    // Parse describes one prepared statement. Apply this after profile lowering
    // so Oracle routine/block bodies have their protected dollar-quoted form;
    // semicolons inside those bodies are not protocol statement boundaries.
    if split_sql_statements(&sql).len() > 1 {
        return Err(PgWireError::Sql(SqlError::InvalidSql(
            "cannot insert multiple commands into a prepared statement".into(),
        )));
    }
    let param_count = read_nonnegative_i16_count(payload, &mut idx, "parameter type")?;
    let mut param_type_oids = Vec::with_capacity(param_count);
    for _ in 0..param_count {
        param_type_oids.push(read_i32(payload, &mut idx)?);
    }
    sql = bicdb_sql::oracle::lower_typed_native_sql(
        db,
        &sql,
        &server.config.sql_profile,
        &param_type_oids,
    )?;
    // Parameters of a SUBSCRIBE belong to the query it wraps.
    let typed_sql = live_queries::parse_subscribe(&sql)
        .map(|subscribe| subscribe.query)
        .unwrap_or(&sql);
    let oracle_host_block = bicdb_sql::oracle::host_binds::prepare(
        db,
        &source_sql,
        &sql,
        &server.config.sql_profile,
        session_state
            .session_gucs()
            .get("search_path")
            .map(String::as_str),
        user,
    )?
    .map(Arc::new);
    let inferred = if let Some(block) = &oracle_host_block {
        block.parameter_types().to_vec()
    } else if let Some(copy) = parse_copy_statement(typed_sql)? {
        if let Some(query) = copy.query {
            bicdb_sql::infer_parameter_types_with_oids(db, &query, &param_type_oids)?
        } else {
            Vec::new()
        }
    } else {
        bicdb_sql::infer_parameter_types_with_oids(db, typed_sql, &param_type_oids)?
    };
    param_type_oids = resolve_parameter_type_oids(db, param_type_oids, inferred)?;
    let catalog_entry = (!name.is_empty()
        && !bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile))
    .then(|| {
        PreparedStatementCatalogEntry::new(
            source_sql,
            param_type_oids.clone(),
            prepared_catalog_result_oids(
                db,
                &sql,
                &param_type_oids,
                session_state,
                Some(temp_schema),
            ),
            false,
        )
    });
    Ok(ParsedStatementMessage {
        name,
        catalog_entry,
        statement: PreparedStatement {
            sql,
            param_type_oids,
            oracle_host_block,
        },
    })
}

pub(crate) fn bind_message(
    payload: &[u8],
    prepared: &FxHashMap<String, PreparedStatement>,
    server: &Arc<PgWireServer>,
    xml_document: bool,
) -> Result<(String, Portal, bool)> {
    let mut idx = 0;
    let portal_name = read_cstr(payload, &mut idx)?;
    let statement_name = read_cstr(payload, &mut idx)?;
    let statement = prepared.get(&statement_name).ok_or_else(|| {
        PgWireError::Protocol(format!("prepared statement {statement_name:?} not found"))
    })?;

    let format_count = read_nonnegative_i16_count(payload, &mut idx, "parameter format")?;
    let mut param_formats = Vec::with_capacity(format_count);
    for _ in 0..format_count {
        param_formats.push(read_i16(payload, &mut idx)?);
    }
    validate_format_codes(&param_formats, "parameter")?;

    let param_count = read_nonnegative_i16_count(payload, &mut idx, "Bind parameter")?;
    if param_count != statement.param_type_oids.len() {
        return Err(PgWireError::Protocol(format!(
            "Bind supplies {param_count} parameters, but prepared statement requires {}",
            statement.param_type_oids.len()
        )));
    }
    validate_format_arity(&param_formats, param_count, "parameter")?;
    let db = server.read_db_for_transaction_progress()?;
    let oracle = bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile);
    let mut params = Vec::with_capacity(param_count);
    for param_idx in 0..param_count {
        let len = read_i32(payload, &mut idx)?;
        let format = if param_formats.len() == 1 {
            param_formats[0]
        } else {
            param_formats.get(param_idx).copied().unwrap_or(0)
        };
        let oid = statement
            .param_type_oids
            .get(param_idx)
            .copied()
            .unwrap_or_default();
        let postgres_xml = oid == 142 && !oracle;
        if len < 0 {
            params.push(if postgres_xml {
                "CAST(NULL AS xml)".into()
            } else {
                typed_parameter_literal(oid, "NULL".to_string())
            });
            continue;
        }
        let len = len as usize;
        if idx + len > payload.len() {
            return Err(PgWireError::Protocol(
                "Bind parameter length exceeds payload".to_string(),
            ));
        }
        if oracle && len == 0 && matches!(oid, 0 | 25 | 1042 | 1043) {
            params.push("NULL".to_string());
            continue;
        }
        let bytes = &payload[idx..idx + len];
        params.push(if postgres_xml {
            let xml = bicdb_sql::decode_postgres_xml_parameter(bytes, format == 1, xml_document)?;
            // Bind already validated the value in the correct mode. CONTENT
            // carries its XML type even if XMLOPTION changes before Execute.
            format!("XMLPARSE(CONTENT {})", quote_sql_string(&xml))
        } else {
            decode_parameter_with_db(&db, bytes, format, oid)?
        });
        idx += len;
    }

    let result_format_count = read_nonnegative_i16_count(payload, &mut idx, "result format")?;
    let mut result_formats = Vec::with_capacity(result_format_count);
    for _ in 0..result_format_count {
        result_formats.push(read_i16(payload, &mut idx)?);
    }
    validate_format_codes(&result_formats, "result")?;

    Ok((
        portal_name,
        Portal {
            replica_watermark: None,
            sql: match &statement.oracle_host_block {
                Some(block) => block.bind(&db, &params)?,
                None => substitute_parameters(&statement.sql, &params)?,
            },
            source_sql: statement.sql.clone(),
            result_formats,
            stream: None,
            registered_stream_memory: 0,
            predescribed: None,
        },
        param_count != 0,
    ))
}

pub(crate) fn bind_message_for_connection(
    payload: &[u8],
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
) -> Result<(String, Portal, bool, String)> {
    extended_transaction::start_preparation(server, state)?;
    let mut offset = 0;
    read_cstr(payload, &mut offset)?;
    let statement_name = read_cstr(payload, &mut offset)?;
    let requires_snapshot = state
        .prepared
        .get(&statement_name)
        .is_some_and(|statement| {
            !statement.param_type_oids.is_empty()
                || bicdb_sql::postgres_parse_requires_snapshot(&statement.sql)
        });
    acquire_postgres_statement_snapshot(server, state, None, || requires_snapshot)?;
    let _catalog_owner = connection_catalog_read_access(server, state)?;
    let xml_document = state
        .session_state
        .session_gucs()
        .get("xmloption")
        .is_some_and(|mode| mode == "document");
    let (portal_name, portal, has_parameters) =
        bind_message(payload, &state.prepared, server, xml_document)?;
    Ok((portal_name, portal, has_parameters, statement_name))
}

pub(crate) fn describe_message(
    stream: &mut ClientStream,
    payload: &[u8],
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
) -> Result<()> {
    extended_transaction::start_preparation(server, state)?;
    let _prepared_catalog = PreparedStatementCatalogScope::enter(&state.prepared_catalog);
    let mut catalog_owner = connection_catalog_read_access(server, state)?;
    let temp_schema =
        bicdb_sql::temp_schema_for_backend(i32::try_from(state.connection_id).unwrap_or(i32::MAX));
    let describe_utility = |sql: &str, state: &ConnectionState| -> Result<Option<SqlResult>> {
        if bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile) {
            return Ok(None);
        }
        if bicdb_sql::leading_sql_keyword(sql).is_some_and(|word| word.eq_ignore_ascii_case("call"))
        {
            let db = server.read_db_for_transaction_progress()?;
            let session = with_connection_guc_state(
                sql_session_shared_for_server(server, &db),
                server,
                state,
            );
            return session
                .describe_postgres_call(sql, Some(&temp_schema))
                .map_err(Into::into);
        }
        bicdb_sql::describe_postgres_explain(sql).map_err(Into::into)
    };
    let mut idx = 0;
    let target = *payload
        .get(idx)
        .ok_or_else(|| PgWireError::Protocol("Describe message missing target".to_string()))?;
    idx += 1;
    let name = read_cstr(payload, &mut idx)?;
    match target {
        b'S' => {
            let statement = state.prepared.get(&name).ok_or_else(|| {
                PgWireError::Protocol(format!("prepared statement {name:?} not found"))
            })?;
            parameter_description(stream, &statement.param_type_oids)?;
            if let Some(query) =
                live_queries::parse_subscribe(&statement.sql).map(|subscribe| subscribe.query)
            {
                // Unbound parameters describe as NULL, as for a plain SELECT.
                let null_params = vec!["NULL".to_string(); statement.param_type_oids.len()];
                let describe_sql = substitute_parameters(query, &null_params)?;
                let result = live_queries::describe_subscription(
                    server,
                    &describe_sql,
                    &state.session_state,
                    state.security_context.as_ref(),
                )?;
                describe_result(
                    stream,
                    server,
                    &result,
                    &[],
                    None,
                    Some(&mut state.catalog_cache),
                )?;
            } else if let Some(result) = describe_utility(&statement.sql, state)? {
                describe_result(
                    stream,
                    server,
                    &result,
                    &[],
                    Some(&statement.sql),
                    Some(&mut state.catalog_cache),
                )?;
            } else if let Some(result) = returning_describe_result(
                server,
                &statement.sql,
                &state.session_state,
                state.security_context.as_ref(),
                &mut state.catalog_cache,
                &temp_schema,
            )? {
                describe_result(
                    stream,
                    server,
                    &result,
                    &[],
                    Some(&statement.sql),
                    Some(&mut state.catalog_cache),
                )?;
            } else if is_describable_query(&statement.sql) && !statement.sql.contains('$') {
                let result = execute_server_sql_for_describe_with_temp(
                    server,
                    &statement.sql,
                    &state.session_state,
                    state.security_context.as_ref(),
                    &mut state.catalog_cache,
                    Some(&temp_schema),
                )?;
                describe_result(
                    stream,
                    server,
                    &result,
                    &[],
                    Some(&statement.sql),
                    Some(&mut state.catalog_cache),
                )?;
            } else if let Some(result) =
                placeholder_cast_describe_result(&statement.sql, &server.config.sql_profile)
            {
                describe_result(
                    stream,
                    server,
                    &result,
                    &[],
                    Some(&statement.sql),
                    Some(&mut state.catalog_cache),
                )?;
            } else if let Some(describe_sql) = mutating_with_describe_sql(&statement.sql) {
                // `WITH x AS (INSERT/UPDATE/DELETE ... RETURNING ...) SELECT ...`:
                // describe the read-only equivalent; the DML never runs here.
                let null_params = vec!["NULL".to_string(); statement.param_type_oids.len()];
                let describe_sql = substitute_parameters(&describe_sql, &null_params)?;
                let result = execute_server_sql_for_describe_with_temp(
                    server,
                    &describe_sql,
                    &state.session_state,
                    state.security_context.as_ref(),
                    &mut state.catalog_cache,
                    Some(&temp_schema),
                )?;
                describe_result(
                    stream,
                    server,
                    &result,
                    &[],
                    Some(&statement.sql),
                    Some(&mut state.catalog_cache),
                )?;
            } else if is_describable_query(&statement.sql) {
                let null_params = typed_null_parameters(&statement.param_type_oids);
                let describe_sql = substitute_parameters(&statement.sql, &null_params)?;
                let result = execute_server_sql_for_describe_with_temp(
                    server,
                    &describe_sql,
                    &state.session_state,
                    state.security_context.as_ref(),
                    &mut state.catalog_cache,
                    Some(&temp_schema),
                )?;
                describe_result(
                    stream,
                    server,
                    &result,
                    &[],
                    Some(&describe_sql),
                    Some(&mut state.catalog_cache),
                )?;
            } else {
                no_data(stream)?;
            }
        }
        b'P' => {
            let (portal_sql, portal_result_formats) = {
                let portal = state
                    .portals
                    .get(&name)
                    .ok_or_else(|| undefined_portal(&name))?;
                (portal.sql.clone(), portal.result_formats.clone())
            };
            let normalized = normalize_executable_sql(&portal_sql);
            if let Some(query) =
                live_queries::parse_subscribe(&portal_sql).map(|subscribe| subscribe.query)
            {
                let result = live_queries::describe_subscription(
                    server,
                    query,
                    &state.session_state,
                    state.security_context.as_ref(),
                )?;
                describe_result(
                    stream,
                    server,
                    &result,
                    &portal_result_formats,
                    None,
                    Some(&mut state.catalog_cache),
                )?;
            } else if parse_copy_statement(&portal_sql)?.is_some() {
                // COPY's stream description is sent by Execute, never by
                // running the mutation during Describe.
                no_data(stream)?;
            } else if concurrent_index::is_concurrent_index_command(&portal_sql)
                || is_reindex_sql(&normalized)
                || (!bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile)
                    && postgres_portal_command_has_no_rows(&normalized))
                || bicdb_sql::is_constraint_timing_command(&portal_sql)?
                || bicdb_sql::is_postgres_rule_command(&portal_sql)?
                || bicdb_sql::is_postgres_text_search_ddl(&portal_sql)
                || is_mutation_without_returning(&portal_sql)
            {
                no_data(stream)?;
            } else if let Some(result) = describe_utility(&portal_sql, state)? {
                describe_result(
                    stream,
                    server,
                    &result,
                    &portal_result_formats,
                    Some(&portal_sql),
                    Some(&mut state.catalog_cache),
                )?;
            } else if let Some(result) = returning_describe_result(
                server,
                &portal_sql,
                &state.session_state,
                state.security_context.as_ref(),
                &mut state.catalog_cache,
                &temp_schema,
            )? {
                describe_result(
                    stream,
                    server,
                    &result,
                    &portal_result_formats,
                    Some(&portal_sql),
                    Some(&mut state.catalog_cache),
                )?;
            } else if let Some(describe_sql) = mutating_with_describe_sql(&portal_sql) {
                let result = execute_server_sql_for_describe_with_temp(
                    server,
                    &describe_sql,
                    &state.session_state,
                    state.security_context.as_ref(),
                    &mut state.catalog_cache,
                    Some(&temp_schema),
                )?;
                describe_result(
                    stream,
                    server,
                    &result,
                    &portal_result_formats,
                    Some(&portal_sql),
                    Some(&mut state.catalog_cache),
                )?;
            } else if is_describable_query(&portal_sql) {
                let result = execute_server_sql_for_describe_with_temp(
                    server,
                    &portal_sql,
                    &state.session_state,
                    state.security_context.as_ref(),
                    &mut state.catalog_cache,
                    Some(&temp_schema),
                )?;
                describe_result(
                    stream,
                    server,
                    &result,
                    &portal_result_formats,
                    Some(&portal_sql),
                    Some(&mut state.catalog_cache),
                )?;
            } else {
                let materialization_watermark = region_reads::snapshot_watermark(server, state);
                extended_transaction::start_execution(server, state, &portal_sql)?;
                let result = execute_server_sql_with_options(server, state, &portal_sql, true)?;
                // This fallback can execute transaction control. Replace the
                // old metadata identity before describing its result, including
                // explicitly masking an owner that COMMIT/ROLLBACK consumed.
                drop(catalog_owner);
                catalog_owner = connection_catalog_read_access(server, state)?;
                describe_result(
                    stream,
                    server,
                    &result,
                    &portal_result_formats,
                    Some(&portal_sql),
                    Some(&mut state.catalog_cache),
                )?;
                if let Some(portal) = state.portals.get_mut(&name) {
                    portal.replica_watermark = materialization_watermark;
                    portal.predescribed = Some(result);
                }
            }
        }
        other => {
            return Err(PgWireError::Protocol(format!(
                "unknown Describe target {}",
                other as char
            )));
        }
    }
    drop(catalog_owner);
    Ok(())
}

pub(crate) struct PortalExecuteResult {
    pub(crate) result: SqlResult,
    pub(crate) result_formats: Vec<i16>,
    pub(crate) source_sql: String,
    pub(crate) suspended: bool,
}

pub(crate) fn portal_source_sql_from_execute_payload(
    payload: &[u8],
    state: &ConnectionState,
) -> Option<String> {
    let mut idx = 0;
    let portal_name = read_cstr(payload, &mut idx).ok()?;
    state
        .portals
        .get(&portal_name)
        .map(|portal| portal.source_sql.clone())
}

fn undefined_portal(name: &str) -> PgWireError {
    SqlError::DataException {
        sqlstate: "34000",
        message: format!("portal \"{name}\" does not exist"),
        data_type: None,
    }
    .into()
}

/// The bound SQL and result formats of the portal an Execute names.
pub(crate) fn portal_sql_and_formats_from_execute_payload(
    payload: &[u8],
    state: &ConnectionState,
) -> Option<(String, Vec<i16>)> {
    let mut idx = 0;
    let portal_name = read_cstr(payload, &mut idx).ok()?;
    let portal = state.portals.get(&portal_name)?;
    Some((portal.sql.clone(), portal.result_formats.clone()))
}

pub(crate) fn execute_message(
    payload: &[u8],
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
) -> Result<PortalExecuteResult> {
    let _prepared_catalog = PreparedStatementCatalogScope::enter(&state.prepared_catalog);
    let source = portal_source_sql_from_execute_payload(payload, state).unwrap_or_default();
    let normalized = normalize_executable_sql(&source);
    let ending = delegation::transaction_end(&source, &normalized)?;
    if !matches!(ending, Some(delegation::TransactionEnd::Rollback { .. }))
        && !(ending.is_some() && state.failed_transaction)
    {
        delegation::validate_delegation(server, state)?;
    }
    let mut idx = 0;
    let portal_name = read_cstr(payload, &mut idx)?;
    let max_rows = read_i32(payload, &mut idx)?;
    if max_rows < 0 {
        return Err(PgWireError::Protocol(
            "Execute max_rows must not be negative".to_string(),
        ));
    }
    let max_rows = max_rows as usize;
    let streaming_fetch = max_rows > 0;

    if let Some(portal) = state.portals.get(&portal_name) {
        if portal.predescribed.is_some() || portal.stream.is_some() {
            region_reads::check(server, &state.session_state, Some(portal.replica_watermark))?;
        }
    }
    if let Some(portal) = state.portals.get_mut(&portal_name) {
        if let Some(result) = portal.predescribed.take() {
            let result_formats = portal.result_formats.clone();
            let source_sql = portal.sql.clone();
            return Ok(PortalExecuteResult {
                result,
                result_formats,
                source_sql,
                suspended: false,
            });
        }
    }

    {
        let portal = state
            .portals
            .get(&portal_name)
            .ok_or_else(|| undefined_portal(&portal_name))?;
        if portal.stream.is_some() {
            return execute_portal_stream_batch(server, state, &portal_name, max_rows);
        }
    }

    let (sql, result_formats) = {
        let portal = state
            .portals
            .get(&portal_name)
            .ok_or_else(|| undefined_portal(&portal_name))?;
        (portal.sql.clone(), portal.result_formats.clone())
    };

    // A registered subscription or an UNSUBSCRIBE is an ordinary statement
    // with a result; the streaming form is handled before Execute.
    let registration = match live_queries::parse_subscribe(&sql) {
        Some(subscribe) => match subscribe.name {
            Some(name) => {
                extended_transaction::finish_preparation(server, state)?;
                Some(live_queries::register_subscription(
                    server,
                    state,
                    &name,
                    subscribe.query,
                )?)
            }
            None => None,
        },
        None => live_queries::parse_unsubscribe(&sql)
            .map(|name| live_queries::unsubscribe(server, state, name.as_deref()))
            .transpose()?,
    };
    let materialization_watermark = region_reads::snapshot_watermark(server, state);
    let result = match registration {
        Some(result) => result,
        None => {
            extended_transaction::start_execution(server, state, &sql)?;
            execute_server_sql_with_options(server, state, &sql, !streaming_fetch)?
        }
    };
    // A rewritten mutation without RETURNING is a multi-query portal, not
    // a fetchable SELECT. Native PostgreSQL completes all its rule actions
    // and rows even when the client requests a one-row Execute limit.
    if !streaming_fetch || result.columns.is_empty() || is_mutation_without_returning(&sql) {
        return Ok(PortalExecuteResult {
            result,
            result_formats,
            source_sql: sql,
            suspended: false,
        });
    }

    let mut stream = result.into_stream();
    let columns = stream.columns().to_vec();
    let column_types = stream.column_types().to_vec();
    let column_metadata = stream.column_metadata().to_vec();
    let notices = stream.take_notices();
    let batch = stream.next_batch(max_rows);
    let suspended = !stream.is_done();
    let command_tag = stream.command_complete_tag();
    if suspended {
        let registered_memory = stream.memory_estimate();
        server.register_cursor_memory(registered_memory);
        {
            let portal = state
                .portals
                .get_mut(&portal_name)
                .ok_or_else(|| undefined_portal(&portal_name))?;
            portal.replica_watermark = materialization_watermark;
            portal.stream = Some(stream);
            portal.registered_stream_memory = registered_memory;
        }
        if let Err(error) = enforce_connection_memory(state, &server.config) {
            if let Some(portal) = state.portals.get_mut(&portal_name) {
                portal.stream = None;
                portal.registered_stream_memory = 0;
            }
            server.unregister_cursor_memory(registered_memory);
            return Err(error);
        }
    }

    Ok(PortalExecuteResult {
        result: SqlResult {
            columns,
            rows: batch,
            command_tag: Some(command_tag),
            column_types,
            column_metadata,
            notices,
        },
        result_formats,
        source_sql: sql,
        suspended,
    })
}

pub(crate) fn execute_portal_stream_batch(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    portal_name: &str,
    max_rows: usize,
) -> Result<PortalExecuteResult> {
    let portal = state
        .portals
        .get_mut(portal_name)
        .ok_or_else(|| undefined_portal(&portal_name))?;
    let stream = portal
        .stream
        .as_mut()
        .ok_or_else(|| PgWireError::Protocol(format!("portal {portal_name:?} has no stream")))?;
    let columns = stream.columns().to_vec();
    let column_types = stream.column_types().to_vec();
    let column_metadata = stream.column_metadata().to_vec();
    let notices = stream.take_notices();
    let batch = stream.next_batch(max_rows);
    let suspended = !stream.is_done();
    let command_tag = stream.command_complete_tag();
    let result_formats = portal.result_formats.clone();
    let source_sql = portal.sql.clone();
    let previous_memory = portal.registered_stream_memory;
    let current_memory = if suspended {
        stream.memory_estimate()
    } else {
        0
    };
    server.adjust_cursor_memory(previous_memory, current_memory);
    portal.registered_stream_memory = current_memory;
    if !suspended {
        portal.stream = None;
        server.active_cursors.fetch_sub(1, Ordering::SeqCst);
    }

    Ok(PortalExecuteResult {
        result: SqlResult {
            columns,
            rows: batch,
            command_tag: Some(command_tag),
            column_types,
            column_metadata,
            notices,
        },
        result_formats,
        source_sql,
        suspended,
    })
}

pub(crate) fn close_message_with_server(
    payload: &[u8],
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
) -> Result<()> {
    let mut idx = 0;
    let target = *payload
        .get(idx)
        .ok_or_else(|| PgWireError::Protocol("Close message missing target".to_string()))?;
    idx += 1;
    let name = read_cstr(payload, &mut idx)?;
    match target {
        b'S' => {
            state.prepared.remove(&name);
            state.prepared_catalog.remove(&name);
        }
        b'P' => {
            if let Some(portal) = state.portals.remove(&name) {
                if portal.stream.is_some() {
                    server.unregister_cursor_memory(portal.registered_stream_memory);
                }
            }
        }
        other => {
            return Err(PgWireError::Protocol(format!(
                "unknown Close target {}",
                other as char
            )));
        }
    }
    Ok(())
}

/// The result shape of these PostgreSQL utility commands is known without
/// executing them. Commands that can produce rows (CALL, EXECUTE, EXPLAIN,
/// FETCH) require their own metadata path.
fn postgres_portal_command_has_no_rows(normalized: &str) -> bool {
    matches!(
        normalized.split_ascii_whitespace().next(),
        None | Some(
            "abort"
                | "alter"
                | "analyze"
                | "begin"
                | "checkpoint"
                | "cluster"
                | "comment"
                | "commit"
                | "create"
                | "deallocate"
                | "discard"
                | "do"
                | "drop"
                | "end"
                | "grant"
                | "listen"
                | "lock"
                | "move"
                | "notify"
                | "prepare"
                | "refresh"
                | "release"
                | "reset"
                | "revoke"
                | "rollback"
                | "savepoint"
                | "security"
                | "set"
                | "start"
                | "truncate"
                | "unlisten"
                | "vacuum"
        )
    )
}

pub(crate) fn is_describable_query(sql: &str) -> bool {
    let normalized = normalize_executable_sql(sql);
    // Parentheses around SELECTs and set-operation operands preserve their
    // result columns. Inspect the query's leading keyword without changing
    // the SQL passed to inference/execution, including its ordering and limits.
    let mut normalized = normalized.as_str();
    while let Some(inner) = normalized.strip_prefix('(') {
        normalized = inner.trim_start();
    }
    normalized.starts_with("select ")
        || normalized == "select"
        || normalized.starts_with("show ")
        || normalized == "show"
        || (normalized.starts_with("with ") && !is_mutating_with_sql(normalized))
        // A bare VALUES list and `TABLE name` return rows like a SELECT.
        || normalized.starts_with("values ")
        || normalized.starts_with("values(")
        || normalized.starts_with("table ")
}

// The read-only stand-in for one DML statement, or None if it cannot be
// expressed (for example a DML CTE without RETURNING that is referenced).
fn describe_dml_as_select(statement: &Statement) -> Option<String> {
    use sqlparser::ast::{FromTable, TableObject, UpdateTableFromKind};
    fn join_tables(tables: &[sqlparser::ast::TableWithJoins]) -> String {
        tables
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ")
    }
    fn select_items(items: &Option<Vec<sqlparser::ast::SelectItem>>) -> Option<String> {
        let items = items.as_ref()?;
        if items.is_empty() {
            return None;
        }
        Some(
            items
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", "),
        )
    }

    match statement {
        Statement::Insert(insert) => {
            let TableObject::TableName(table) = &insert.table else {
                return None;
            };
            let alias = insert
                .table_alias
                .as_ref()
                .map(|alias| format!(" AS {}", alias.alias))
                .unwrap_or_default();
            let items = select_items(&insert.returning).unwrap_or_else(|| "NULL".to_string());
            Some(format!("SELECT {items} FROM {table}{alias} LIMIT 0"))
        }
        Statement::Update(update) => {
            let mut tables = vec![update.table.clone()];
            match &update.from {
                Some(UpdateTableFromKind::BeforeSet(from))
                | Some(UpdateTableFromKind::AfterSet(from)) => tables.extend(from.iter().cloned()),
                None => {}
            }
            let items = select_items(&update.returning).unwrap_or_else(|| "NULL".to_string());
            Some(format!(
                "SELECT {items} FROM {} LIMIT 0",
                join_tables(&tables)
            ))
        }
        Statement::Delete(delete) => {
            let mut tables = match &delete.from {
                FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables) => {
                    tables.clone()
                }
            };
            if let Some(using) = &delete.using {
                tables.extend(using.iter().cloned());
            }
            let items = select_items(&delete.returning).unwrap_or_else(|| "NULL".to_string());
            Some(format!(
                "SELECT {items} FROM {} LIMIT 0",
                join_tables(&tables)
            ))
        }
        _ => None,
    }
}

pub(crate) fn returning_describe_result(
    server: &Arc<PgWireServer>,
    sql: &str,
    session_state: &SqlSessionGucState,
    security_context: Option<&SecurityContext>,
    catalog_cache: &mut SqlSessionCatalogCache,
    temp_schema: &str,
) -> Result<Option<SqlResult>> {
    let normalized = sql.trim_start().to_ascii_lowercase();
    if !(normalized.starts_with("insert")
        || normalized.starts_with("update")
        || normalized.starts_with("delete"))
    {
        return Ok(None);
    }
    let Some(returning_idx) = find_top_level_keyword(sql, "returning") else {
        return Ok(None);
    };
    if normalized.starts_with("update") || normalized.starts_with("delete") {
        if let Ok(statements) = Parser::parse_sql(&PostgreSqlDialect {}, sql) {
            if !bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile) {
                if let [Statement::Update(update)] = statements.as_slice() {
                    if let Some(describe_sql) =
                        bicdb_sql::postgres_update_row_images_describe_sql(update)?
                    {
                        return execute_server_sql_for_describe_with_temp(
                            server,
                            &describe_sql,
                            session_state,
                            security_context,
                            catalog_cache,
                            Some(temp_schema),
                        )
                        .map(Some);
                    }
                }
            }
            let joined_statement = match statements.as_slice() {
                [statement @ Statement::Update(update)] if update.from.is_some() => Some(statement),
                [statement @ Statement::Delete(delete)] if delete.using.is_some() => {
                    Some(statement)
                }
                _ => None,
            };
            if let Some(describe_sql) = joined_statement.and_then(describe_dml_as_select) {
                return execute_server_sql_for_describe_with_session(
                    server,
                    &describe_sql,
                    session_state,
                    security_context,
                    catalog_cache,
                )
                .map(Some);
            }
        }
    }
    let returning_sql = strip_sql_comments(&sql[returning_idx + "returning".len()..]);
    let returning = returning_sql.trim().trim_end_matches(';').trim();
    let expressions = split_top_level_commas(returning);
    if expressions
        .iter()
        .any(|expression| *expression == "*" || expression.trim_end().ends_with(".*"))
    {
        let Some(table) = dml_target_relation(sql) else {
            return Ok(Some(SqlResult::empty(vec!["?column?".to_string()])));
        };
        let select_list = if expressions.len() == 1 {
            "*".to_string()
        } else {
            expressions.join(", ")
        };
        return execute_server_sql_for_describe(
            server,
            &format!("SELECT {select_list} FROM {table} LIMIT 0"),
        )
        .map(Some);
    }
    let columns = expressions
        .iter()
        .copied()
        .map(returning_column_name)
        .collect::<Vec<_>>();
    if columns.is_empty() {
        Ok(None)
    } else if let Some(table) = dml_target_relation(sql) {
        let select_list = expressions.join(", ");
        match execute_server_sql_for_describe(
            server,
            &format!("SELECT {select_list} FROM {table} LIMIT 0"),
        ) {
            Ok(mut result) if result.columns.len() == columns.len() => {
                result.columns = columns;
                Ok(Some(result))
            }
            _ => {
                let column_types = expressions
                    .iter()
                    .map(|expression| {
                        execute_server_sql_for_describe(
                            server,
                            &format!("SELECT {expression} FROM {table} LIMIT 0"),
                        )
                        .ok()
                        .and_then(|result| result.column_types.into_iter().next().flatten())
                    })
                    .collect::<Vec<_>>();
                Ok(Some(
                    SqlResult::empty(columns).with_column_types(column_types),
                ))
            }
        }
    } else {
        Ok(Some(SqlResult::empty(columns)))
    }
}

fn parse_dml_metadata(sql: &str) -> Option<Vec<Statement>> {
    Parser::parse_sql(&PostgreSqlDialect {}, sql)
        .ok()
        .or_else(|| {
            bicdb_sql::parse_postgres_conflict_inference(sql)
                .ok()
                .flatten()
        })
}

/// The original mutation has no result descriptor even if rewrite actions
/// produce rows. Portal Describe must not execute it to discover that shape.
fn is_mutation_without_returning(sql: &str) -> bool {
    fn statement(statement: &Statement) -> bool {
        match statement {
            Statement::Insert(insert) => insert.returning.as_ref().is_none_or(Vec::is_empty),
            Statement::Update(update) => update.returning.as_ref().is_none_or(Vec::is_empty),
            Statement::Delete(delete) => delete.returning.as_ref().is_none_or(Vec::is_empty),
            Statement::Query(query) => body(&query.body),
            _ => false,
        }
    }
    fn body(expr: &sqlparser::ast::SetExpr) -> bool {
        use sqlparser::ast::SetExpr;
        match expr {
            SetExpr::Insert(value) | SetExpr::Update(value) | SetExpr::Delete(value) => {
                statement(value)
            }
            SetExpr::Query(query) => body(&query.body),
            _ => false,
        }
    }
    parse_dml_metadata(sql)
        .is_some_and(|statements| matches!(statements.as_slice(), [value] if statement(value)))
}

pub(crate) fn has_dml_returning(sql: &str) -> bool {
    let normalized = sql.trim_start().to_ascii_lowercase();
    (normalized.starts_with("insert")
        || normalized.starts_with("update")
        || normalized.starts_with("delete"))
        && find_top_level_keyword(sql, "returning").is_some()
}

pub(crate) fn dml_target_relation(sql: &str) -> Option<String> {
    dml_target_relation_from_ast(sql).or_else(|| dml_target_relation_fallback(sql))
}

pub(crate) fn dml_target_relation_from_ast(sql: &str) -> Option<String> {
    let mut statements = parse_dml_metadata(sql)?;
    if statements.len() != 1 {
        return None;
    }
    match statements.pop()? {
        Statement::Insert(insert) => {
            let TableObject::TableName(name) = insert.table else {
                return None;
            };
            let mut relation = name.to_string();
            if let Some(alias) = insert.table_alias {
                relation.push_str(" AS ");
                relation.push_str(&alias.alias.to_string());
            }
            Some(relation)
        }
        Statement::Update(update) => dml_table_factor_relation(&update.table.relation),
        Statement::Delete(delete) => {
            let tables = match delete.from {
                FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables) => tables,
            };
            dml_table_factor_relation(&tables.first()?.relation)
        }
        _ => None,
    }
}

pub(crate) fn dml_table_factor_relation(factor: &TableFactor) -> Option<String> {
    let TableFactor::Table {
        name,
        alias,
        args: None,
        ..
    } = factor
    else {
        return None;
    };
    let mut relation = name.to_string();
    if let Some(alias) = alias {
        relation.push_str(" AS ");
        relation.push_str(&alias.name.to_string());
    }
    Some(relation)
}

pub(crate) fn dml_target_relation_fallback(sql: &str) -> Option<String> {
    let trimmed = sql.trim_start();
    let lower = trimmed.to_ascii_lowercase();
    let input = if lower.starts_with("insert into ") {
        &trimmed["insert into ".len()..]
    } else if lower.starts_with("update ") {
        &trimmed["update ".len()..]
    } else if lower.starts_with("delete from ") {
        &trimmed["delete from ".len()..]
    } else {
        return None;
    };
    let name = input
        .trim_start()
        .chars()
        .take_while(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '$' | '.' | '"'))
        .collect::<String>();
    (!name.is_empty()).then(|| name.trim_matches('"').to_string())
}

pub(crate) fn returning_column_name(expression: &str) -> String {
    let expression = expression.trim();
    if expression.is_empty() {
        return "?column?".to_string();
    }
    if let Some(as_idx) = find_top_level_keyword(expression, "as") {
        return clean_identifier(&expression[as_idx + 2..]);
    }
    if expression
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '$' | '.' | '"'))
    {
        return expression
            .rsplit('.')
            .next()
            .map(clean_identifier)
            .unwrap_or_else(|| "?column?".to_string());
    }
    "?column?".to_string()
}

pub(crate) fn clean_identifier(identifier: &str) -> String {
    identifier
        .split_whitespace()
        .next()
        .unwrap_or("?column?")
        .trim_matches('"')
        .to_string()
}

/// The text without `--` / `/* */` comments (quoted text kept verbatim).
/// Borrowed when the text cannot contain a comment at all — the case for
/// every benchmark-shaped statement — so the callers that normalize each
/// query pay one scan and no copy.
pub(crate) fn strip_sql_comments(sql: &str) -> std::borrow::Cow<'_, str> {
    let bytes = sql.as_bytes();
    if !bytes.iter().any(|byte| *byte == b'-' || *byte == b'/') {
        return std::borrow::Cow::Borrowed(sql);
    }
    std::borrow::Cow::Owned(strip_sql_comments_owned(sql))
}

fn strip_sql_comments_owned(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let mut stripped = String::with_capacity(sql.len());
    // Copy runs of kept bytes as slices: comment delimiters are ASCII, so
    // every cut lands on a char boundary and non-ASCII text survives intact.
    let mut idx = 0usize;
    let mut run_start = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    while idx < bytes.len() {
        let byte = bytes[idx];
        if in_single {
            if byte == b'\'' {
                if bytes.get(idx + 1) == Some(&b'\'') {
                    idx += 1;
                } else {
                    in_single = false;
                }
            }
            idx += 1;
            continue;
        }
        if in_double {
            if byte == b'"' {
                in_double = false;
            }
            idx += 1;
            continue;
        }
        match byte {
            b'\'' => {
                in_single = true;
                idx += 1;
            }
            b'"' => {
                in_double = true;
                idx += 1;
            }
            b'-' if bytes.get(idx + 1) == Some(&b'-') => {
                stripped.push_str(&sql[run_start..idx]);
                idx += 2;
                while idx < bytes.len() && bytes[idx] != b'\n' {
                    idx += 1;
                }
                run_start = idx;
            }
            b'/' if bytes.get(idx + 1) == Some(&b'*') => {
                stripped.push_str(&sql[run_start..idx]);
                idx += 2;
                while idx + 1 < bytes.len() && !(bytes[idx] == b'*' && bytes[idx + 1] == b'/') {
                    idx += 1;
                }
                idx = (idx + 2).min(bytes.len());
                run_start = idx;
            }
            _ => idx += 1,
        }
    }
    stripped.push_str(&sql[run_start..]);
    stripped
}

pub(crate) fn find_top_level_keyword(sql: &str, keyword: &str) -> Option<usize> {
    let bytes = sql.as_bytes();
    let keyword = keyword.as_bytes();
    let mut idx = 0usize;
    let mut paren_depth = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    while idx < bytes.len() {
        let byte = bytes[idx];
        if in_single {
            if byte == b'\'' {
                if bytes.get(idx + 1) == Some(&b'\'') {
                    idx += 2;
                    continue;
                }
                in_single = false;
            }
            idx += 1;
            continue;
        }
        if in_double {
            if byte == b'"' {
                in_double = false;
            }
            idx += 1;
            continue;
        }
        match byte {
            b'\'' => {
                in_single = true;
                idx += 1;
                continue;
            }
            b'"' => {
                in_double = true;
                idx += 1;
                continue;
            }
            b'(' => {
                paren_depth += 1;
                idx += 1;
                continue;
            }
            b')' => {
                paren_depth = paren_depth.saturating_sub(1);
                idx += 1;
                continue;
            }
            _ => {}
        }
        if paren_depth == 0 && keyword_matches_at(bytes, keyword, idx) {
            return Some(idx);
        }
        idx += 1;
    }
    None
}

pub(crate) fn keyword_matches_at(bytes: &[u8], keyword: &[u8], idx: usize) -> bool {
    let end = idx.saturating_add(keyword.len());
    if end > bytes.len() {
        return false;
    }
    let before_ok = idx == 0 || !is_identifier_byte(bytes[idx - 1]);
    let after_ok = end == bytes.len() || !is_identifier_byte(bytes[end]);
    before_ok
        && after_ok
        && bytes[idx..end]
            .iter()
            .zip(keyword.iter())
            .all(|(left, right)| left.eq_ignore_ascii_case(right))
}

pub(crate) fn is_identifier_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'$')
}

pub(crate) fn placeholder_cast_describe_result(sql: &str, profile: &str) -> Option<SqlResult> {
    if !is_describable_query(sql) || !sql.contains('$') {
        return None;
    }
    let column_count = infer_select_cast_oids(sql, usize::MAX)?.len();
    if column_count == 0 {
        return None;
    }
    // Clients bind result columns by name (sqlx reads the Describe reply), so
    // the select list's aliases matter, not only the column count.
    let names = bicdb_sql::query_output_column_names_for_profile(sql, profile)
        .filter(|names| names.len() == column_count)
        .unwrap_or_else(|| vec!["?column?".to_string(); column_count]);
    Some(SqlResult::empty(names))
}

pub(crate) fn resolve_parameter_type_oids(
    db: &BicDb,
    supplied: Vec<i32>,
    inferred: Vec<Option<String>>,
) -> Result<Vec<i32>> {
    let max_len = supplied.len().max(inferred.len());
    let mut resolved = Vec::with_capacity(max_len);
    for idx in 0..max_len {
        let supplied_oid = supplied.get(idx).copied().filter(|oid| *oid != 0);
        let inferred_oid = match inferred.get(idx).and_then(Option::as_deref) {
            Some(type_name) => oid_for_type_name_with_db(db, type_name)?,
            None => None,
        };
        resolved.push(supplied_oid.or(inferred_oid).unwrap_or(25));
    }
    Ok(resolved)
}

pub(crate) fn decode_parameter_with_db(
    db: &BicDb,
    bytes: &[u8],
    format: i16,
    oid: i32,
) -> Result<String> {
    let literal = match format {
        0 => {
            let value = std::str::from_utf8(bytes)
                .map_err(|error| PgWireError::Protocol(error.to_string()))?;
            sql_literal_for_text_parameter_with_db(db, value, oid)
        }
        1 => decode_binary_parameter_with_db(db, bytes, oid),
        other => Err(PgWireError::Protocol(format!(
            "unsupported parameter format code {other}"
        ))),
    }?;
    Ok(typed_parameter_literal(oid, literal))
}

/// Preserve the resolved SQL type of decoded parameters whose literals
/// would otherwise select a different overload. Cast only the complete
/// parameter, including NULL, outside nested array/range/composite text.
fn typed_parameter_literal(oid: i32, literal: String) -> String {
    let scalar = array_element_oid(oid).unwrap_or(oid);
    if matches!(oid, 17 | 19 | 601 | 602 | 3614)
        || matches!(scalar, 114 | 3802 | 1082 | 1083 | 1114 | 1184 | 1186 | 1266)
    {
        if let Some(name) = bicdb_sql::pg_type_name_by_oid(oid) {
            return format!("CAST({literal} AS {name})");
        }
    }
    literal
}

pub(crate) fn decode_binary_parameter_with_db(
    db: &BicDb,
    bytes: &[u8],
    oid: i32,
) -> Result<String> {
    if matches!(oid, 22 | 30) {
        return decode_binary_catalog_vector_parameter(bytes, oid, Some(db));
    }
    if let Some(element_oid) = array_element_oid_with_db(db, oid)? {
        return decode_binary_array_parameter_inner(bytes, element_oid, Some(db));
    }
    if let Some(info) = bicdb_sql::pg_user_range_type_info(db, oid)? {
        return if info.multirange {
            decode_binary_multirange_parameter_inner(
                bytes,
                info.multirange_oid,
                info.range_oid,
                info.subtype_oid,
                Some(db),
            )
            .map(|value| quote_sql_string(&value))
        } else {
            decode_binary_range_parameter_inner(bytes, info.range_oid, info.subtype_oid, Some(db))
                .map(|value| quote_sql_string(&value))
        };
    }
    if let Some(base_oid) = bicdb_sql::pg_user_type_binary_base_oid(db, oid)? {
        return decode_binary_parameter_with_db(db, bytes, base_oid);
    }
    if oid == 2249 || bicdb_sql::pg_is_table_row_type_oid(db, oid)? {
        return decode_binary_composite_parameter(db, bytes, oid);
    }
    if bicdb_sql::pg_is_user_type_oid(db, oid)? {
        return std::str::from_utf8(bytes)
            .map(quote_sql_string)
            .map_err(|error| PgWireError::Protocol(error.to_string()));
    }
    decode_binary_parameter(bytes, oid)
}

pub(crate) fn decode_binary_parameter(bytes: &[u8], oid: i32) -> Result<String> {
    if oid == 1033 {
        return Err(aclitem_binary_error("input"));
    }
    if matches!(oid, 22 | 30) {
        return decode_binary_catalog_vector_parameter(bytes, oid, None);
    }
    if let Some(element_oid) = array_element_oid(oid) {
        return decode_binary_array_parameter(bytes, element_oid);
    }
    if bicdb_sql::pg_type_spec_by_oid(oid).and_then(|spec| spec.binary_codec())
        == Some(PgBinaryCodec::TextPayload)
    {
        return decode_binary_text_parameter(bytes);
    }

    match oid {
        16 => {
            expect_binary_len(bytes, oid, 1)?;
            Ok((bytes[0] != 0).to_string())
        }
        17 => Ok(quote_sql_string(&format!("\\x{}", hex::encode(bytes)))),
        18 => {
            expect_binary_len(bytes, oid, 1)?;
            let value = i8::from_ne_bytes([bytes[0]]);
            Ok(if value < 0 {
                format!("({value})")
            } else {
                value.to_string()
            })
        }
        20 => {
            expect_binary_len(bytes, oid, 8)?;
            Ok(i64::from_be_bytes(bytes.try_into().unwrap()).to_string())
        }
        21 => {
            expect_binary_len(bytes, oid, 2)?;
            Ok(i16::from_be_bytes(bytes.try_into().unwrap()).to_string())
        }
        23 => {
            expect_binary_len(bytes, oid, 4)?;
            Ok(i32::from_be_bytes(bytes.try_into().unwrap()).to_string())
        }
        27 => {
            expect_binary_len(bytes, oid, 6)?;
            Ok(quote_sql_string(
                &bicdb_sql::PgTupleId {
                    block: u32::from_be_bytes(bytes[0..4].try_into().unwrap()),
                    offset: u16::from_be_bytes(bytes[4..6].try_into().unwrap()),
                }
                .to_postgres_text(),
            ))
        }
        28 | 29 => {
            expect_binary_len(bytes, oid, 4)?;
            Ok(quote_sql_string(
                &u32::from_be_bytes(bytes.try_into().unwrap()).to_string(),
            ))
        }
        5069 => {
            expect_binary_len(bytes, oid, 8)?;
            Ok(quote_sql_string(
                &u64::from_be_bytes(bytes.try_into().unwrap()).to_string(),
            ))
        }
        790 => {
            expect_binary_len(bytes, oid, 8)?;
            Ok(quote_sql_string(&bicdb_sql::pg_money_text_from_cents(
                i64::from_be_bytes(bytes.try_into().unwrap()),
            )))
        }
        1700 => decode_binary_numeric_parameter(bytes)
            .map(|value| format!("CAST({} AS numeric)", quote_sql_string(&value))),
        114 => decode_binary_text_parameter(bytes),
        600 | 601 | 602 | 603 | 604 | 628 | 718 => decode_binary_geometric_parameter(bytes, oid),
        650 | 869 => decode_binary_network_parameter(bytes, oid),
        774 | 829 => decode_binary_mac_parameter(bytes, oid),
        700 | 701 => Ok(sql_float_parameter_literal(
            &decode_binary_float_parameter_text(bytes, oid)?,
            oid,
        )),
        1082 => {
            expect_binary_len(bytes, oid, 4)?;
            let days = i32::from_be_bytes(bytes.try_into().unwrap());
            let date = match days {
                i32::MAX => PgDate::PositiveInfinity,
                i32::MIN => PgDate::NegativeInfinity,
                days => PgDate::from_epoch_days(i64::from(days))
                    .map_err(|error| temporal_binary_error(oid, error))?,
            };
            Ok(quote_sql_string(&date.to_iso_text()))
        }
        1083 => {
            expect_binary_len(bytes, oid, 8)?;
            let time =
                PgTime::from_micros_since_midnight(i64::from_be_bytes(bytes.try_into().unwrap()))
                    .map_err(|error| temporal_binary_error(oid, error))?;
            Ok(quote_sql_string(&time.to_iso_text()))
        }
        1114 | 1184 => {
            expect_binary_len(bytes, oid, 8)?;
            let micros = i64::from_be_bytes(bytes.try_into().unwrap());
            let timestamp = match micros {
                i64::MAX => PgTimestamp::PositiveInfinity,
                i64::MIN => PgTimestamp::NegativeInfinity,
                micros => PgTimestamp::Finite(micros),
            };
            Ok(quote_sql_string(&timestamp.to_iso_text(oid == 1184)))
        }
        1186 => {
            expect_binary_len(bytes, oid, 16)?;
            let interval = PgInterval {
                micros: i64::from_be_bytes(bytes[0..8].try_into().unwrap()),
                days: i32::from_be_bytes(bytes[8..12].try_into().unwrap()),
                months: i32::from_be_bytes(bytes[12..16].try_into().unwrap()),
            };
            Ok(quote_sql_string(&interval.to_postgres_text()))
        }
        1266 => {
            expect_binary_len(bytes, oid, 12)?;
            let time = PgTime::from_micros_since_midnight(i64::from_be_bytes(
                bytes[0..8].try_into().unwrap(),
            ))
            .map_err(|error| temporal_binary_error(oid, error))?;
            let seconds_west = i32::from_be_bytes(bytes[8..12].try_into().unwrap());
            let offset = seconds_west
                .checked_neg()
                .ok_or_else(|| PgWireError::Protocol("timetz zone is out of range".to_string()))?;
            let timetz =
                PgTimeTz::new(time, offset).map_err(|error| temporal_binary_error(oid, error))?;
            Ok(quote_sql_string(&timetz.to_iso_text()))
        }
        1560 | 1562 => decode_binary_bit_parameter(bytes, oid),
        2950 => {
            expect_binary_len(bytes, oid, 16)?;
            Ok(quote_sql_string(
                &Uuid::from_bytes(bytes.try_into().unwrap()).to_string(),
            ))
        }
        3802 => {
            let (version, json) = bytes.split_first().ok_or_else(|| {
                PgWireError::Protocol("jsonb binary parameter is missing version byte".to_string())
            })?;
            if *version != 1 {
                return Err(PgWireError::Protocol(format!(
                    "unsupported jsonb binary version {version}"
                )));
            }
            let value = std::str::from_utf8(json)
                .map_err(|error| PgWireError::Protocol(error.to_string()))?;
            Ok(quote_sql_string(value))
        }
        4072 => decode_versioned_text_parameter(bytes, oid, "jsonpath"),
        3220 => {
            expect_binary_len(bytes, oid, 8)?;
            Ok(quote_sql_string(&format_pg_lsn(u64::from_be_bytes(
                bytes.try_into().unwrap(),
            ))))
        }
        3904 | 3906 | 3908 | 3910 | 3912 | 3926 => {
            decode_binary_range_parameter(bytes, oid).map(|value| quote_sql_string(&value))
        }
        4451 | 4532 | 4533 | 4534 | 4535 | 4536 => {
            decode_binary_multirange_parameter(bytes, oid).map(|value| quote_sql_string(&value))
        }
        2970 | 5038 => decode_binary_snapshot_parameter(bytes, oid),
        3614 => PgTsVector::from_postgres_binary(bytes)
            .map(|value| quote_sql_string(&value.to_postgres_text()))
            .map_err(|error| PgWireError::Protocol(error.to_string())),
        3615 => PgTsQuery::from_postgres_binary(bytes)
            .map(|value| quote_sql_string(&value.to_postgres_text()))
            .map_err(|error| PgWireError::Protocol(error.to_string())),
        380_200 => decode_binary_vector_parameter(bytes),
        oid if is_oid_alias_oid(oid) => {
            expect_binary_len(bytes, oid, 4)?;
            Ok(u32::from_be_bytes(bytes.try_into().unwrap()).to_string())
        }
        _ => Err(PgWireError::Protocol(format!(
            "unsupported binary parameter oid {oid}"
        ))),
    }
}

#[cfg(test)]
mod advisory_lock_parse_tests {
    use super::*;

    #[test]
    fn advisory_names_in_anonymous_blocks_are_not_top_level_lock_calls() {
        for sql in [
            "DO $q$ BEGIN PERFORM pg_advisory_xact_lock(1); END $q$;",
            "/* provisioning */ DO $q$ DECLARE r RECORD; BEGIN FOR r IN SELECT 'pg_advisory_xact_lock' AS name LOOP NULL; END LOOP; END $q$;",
            "CREATE FUNCTION sample() RETURNS void AS $$ BEGIN PERFORM pg_advisory_unlock(1); END $$ LANGUAGE plpgsql",
        ] {
            assert!(parse_advisory_lock_call(sql).unwrap().is_none(), "{sql}");
        }
    }

    #[test]
    fn dollar_quoted_advisory_unlock_does_not_parse_the_migration_batch_as_a_lock_call() {
        let sql = r#"
            CREATE EXTENSION IF NOT EXISTS pgcrypto;
            ALTER DEFAULT PRIVILEGES IN SCHEMA public
              REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
            CREATE OR REPLACE FUNCTION carrier_private.clear_context()
            RETURNS VOID
            LANGUAGE plpgsql
            AS $carrier_clear$
            BEGIN
              PERFORM pg_advisory_unlock(1, 2);
            END
            $carrier_clear$;
        "#;

        assert!(parse_advisory_lock_call(sql).unwrap().is_none());
    }
}

#[cfg(test)]
mod query_text_fast_path_tests {
    use super::*;

    /// The previous comment stripper (byte-at-a-time), kept as the oracle.
    fn strip_sql_comments_reference(sql: &str) -> String {
        let bytes = sql.as_bytes();
        let mut stripped = Vec::with_capacity(sql.len());
        let mut idx = 0usize;
        let (mut in_single, mut in_double) = (false, false);
        while idx < bytes.len() {
            let byte = bytes[idx];
            if in_single {
                stripped.push(byte);
                if byte == b'\'' {
                    if bytes.get(idx + 1) == Some(&b'\'') {
                        idx += 1;
                        stripped.push(bytes[idx]);
                    } else {
                        in_single = false;
                    }
                }
                idx += 1;
                continue;
            }
            if in_double {
                stripped.push(byte);
                if byte == b'"' {
                    in_double = false;
                }
                idx += 1;
                continue;
            }
            match byte {
                b'\'' => {
                    in_single = true;
                    stripped.push(byte);
                    idx += 1;
                }
                b'"' => {
                    in_double = true;
                    stripped.push(byte);
                    idx += 1;
                }
                b'-' if bytes.get(idx + 1) == Some(&b'-') => {
                    idx += 2;
                    while idx < bytes.len() && bytes[idx] != b'\n' {
                        idx += 1;
                    }
                }
                b'/' if bytes.get(idx + 1) == Some(&b'*') => {
                    idx += 2;
                    while idx + 1 < bytes.len() && !(bytes[idx] == b'*' && bytes[idx + 1] == b'/') {
                        idx += 1;
                    }
                    idx = (idx + 2).min(bytes.len());
                }
                _ => {
                    stripped.push(byte);
                    idx += 1;
                }
            }
        }
        String::from_utf8(stripped).unwrap()
    }

    fn normalize_sql_reference(sql: &str) -> String {
        sql.trim()
            .trim_end_matches(';')
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_ascii_lowercase()
    }

    const SAMPLES: &[&str] = &[
        "call neword(6,16,7,89,6,0.0,'','',0.0,0.0,0,TO_TIMESTAMP('20260903180000','YYYYMMDDHH24MISS')::timestamp without time zone)",
        "SELECT 1",
        "  SELECT  a,\tb\nFROM t ;;  ",
        "select 'it''s -- not a comment' -- but this is\nfrom t",
        "select /* block */ 1 /* unterminated",
        "select \"Quoted -- Name\" from t /**/",
        "select 'ünïcödé' -- ok\n, 'naïve /* x */'",
        "-- only a comment",
        "/* only */ ;",
        "",
        "   ;  \n ",
        "select -1, 2/3",
        "insert into t values ('a--b', 'c/*d*/e')",
    ];

    #[test]
    fn comment_stripping_matches_the_reference_and_borrows_when_it_can() {
        for sql in SAMPLES {
            let stripped = strip_sql_comments(sql);
            assert_eq!(&*stripped, strip_sql_comments_reference(sql), "{sql:?}");
            let can_borrow = !sql.contains('-') && !sql.contains('/');
            assert_eq!(
                matches!(stripped, std::borrow::Cow::Borrowed(_)),
                can_borrow,
                "{sql:?}"
            );
        }
    }

    #[test]
    fn normalization_matches_the_reference() {
        for sql in SAMPLES {
            assert_eq!(normalize_sql(sql), normalize_sql_reference(sql), "{sql:?}");
            assert_eq!(
                normalize_executable_sql(sql),
                normalize_sql_reference(&strip_sql_comments_reference(sql)),
                "{sql:?}"
            );
        }
    }

    #[test]
    fn blank_text_detection_matches_statement_splitting() {
        for sql in SAMPLES {
            assert_eq!(
                sql_is_blank(sql),
                split_sql_statements(sql).is_empty(),
                "{sql:?}"
            );
        }
    }

    #[test]
    fn savepoint_and_advisory_probes_keep_their_answers() {
        assert!(matches!(
            parse_savepoint_command("savepoint sp1", "savepoint sp1"),
            Some(SavepointCommand::Create(name)) if name == "sp1"
        ));
        assert!(matches!(
            parse_savepoint_command("rollback to savepoint sp1", "rollback to savepoint sp1"),
            Some(SavepointCommand::RollbackTo(name)) if name == "sp1"
        ));
        assert!(matches!(
            parse_savepoint_command("release savepoint sp1", "release savepoint sp1"),
            Some(SavepointCommand::Release(name)) if name == "sp1"
        ));
        for sql in [
            "ROLLBACK WORK TO SAVEPOINT \"Mixed Point\"",
            "ROLLBACK TRANSACTION TO \"Mixed Point\"",
        ] {
            assert!(matches!(
                parse_savepoint_command(sql, &normalize_sql(sql)),
                Some(SavepointCommand::RollbackTo(name)) if name == "Mixed Point"
            ));
        }
        assert!(parse_savepoint_command("rollback", "rollback").is_none());
        assert!(parse_savepoint_command("select 1", "select 1").is_none());
        assert!(contains_advisory_lock_function(
            "SELECT PG_ADVISORY_LOCK(1)"
        ));
        assert!(contains_advisory_lock_function(
            "select pg_try_Advisory_xact_lock(1)"
        ));
        assert!(!contains_advisory_lock_function(
            "select advisory_board from t"
        ));
        assert!(!contains_advisory_lock_function("call neword(1,2,3)"));
    }
}

/// The columns of a statement whose `WITH` clause modifies data: every
/// data-modifying CTE becomes an empty `SELECT <its RETURNING list> FROM
/// <its target and FROM tables> LIMIT 0`, keeping its name and column names,
/// so the final query can be described without running any DML. Returns
/// `None` when the statement is not such a query or uses a shape this does
/// not cover (the caller then reports no row description, as before).
pub(crate) fn mutating_with_describe_sql(sql: &str) -> Option<String> {
    use sqlparser::ast::{SetExpr, Statement};
    use sqlparser::dialect::PostgreSqlDialect;
    use sqlparser::parser::Parser;

    let normalized = normalize_executable_sql(sql);
    if !normalized.starts_with("with ") || !is_mutating_with_sql(&normalized) {
        return None;
    }
    let mut statements = parse_dml_metadata(sql)?;
    if statements.len() != 1 {
        return None;
    }
    let Statement::Query(query) = statements.remove(0) else {
        return None;
    };
    let mut query = *query;

    fn dml_of(body: &SetExpr) -> Option<&Statement> {
        match body {
            SetExpr::Insert(statement)
            | SetExpr::Update(statement)
            | SetExpr::Delete(statement) => Some(statement),
            _ => None,
        }
    }
    // An outer mutation without RETURNING has no result columns. The NULL
    // stand-in below exists only to describe internal CTEs; exposing it as the
    // statement's result makes JDBC executeUpdate reject an otherwise valid
    // WITH ... UPDATE/INSERT/DELETE after prepared-statement Describe.
    if dml_of(&query.body).is_some_and(|statement| match statement {
        Statement::Insert(insert) => insert.returning.as_ref().is_none_or(Vec::is_empty),
        Statement::Update(update) => update.returning.as_ref().is_none_or(Vec::is_empty),
        Statement::Delete(delete) => delete.returning.as_ref().is_none_or(Vec::is_empty),
        _ => false,
    }) {
        return None;
    }
    let parse_query = |sql: &str| -> Option<sqlparser::ast::Query> {
        match Parser::parse_sql(&PostgreSqlDialect {}, sql)
            .ok()?
            .into_iter()
            .next()?
        {
            Statement::Query(query) => Some(*query),
            _ => None,
        }
    };
    if let Some(with) = query.with.as_mut() {
        for cte in &mut with.cte_tables {
            if let Some(statement) = dml_of(&cte.query.body) {
                let replacement = parse_query(&describe_dml_as_select(statement)?)?;
                *cte.query = replacement;
            }
        }
    }
    if let Some(statement) = dml_of(&query.body) {
        let replacement = parse_query(&describe_dml_as_select(statement)?)?;
        query.body = replacement.body;
        query.limit_clause = replacement.limit_clause;
    }
    Some(bicdb_sql::sql_text::sql_text(&query))
}

#[cfg(test)]
mod mutating_with_describe_tests {
    use super::{is_describable_query, mutating_with_describe_sql};

    #[test]
    fn parenthesized_read_queries_preserve_mutating_cte_classification() {
        assert!(is_describable_query(
            "/* outer */ ( ( /* inner */ WITH rows AS (SELECT 1 AS id) SELECT * FROM rows))"
        ));
        for sql in [
            "(UPDATE rows SET id=2 RETURNING id)",
            "((WITH removed AS (DELETE FROM rows RETURNING id) SELECT * FROM removed))",
            "(WITH input AS (SELECT 1 AS id) INSERT INTO rows SELECT id FROM input RETURNING id)",
        ] {
            assert!(!is_describable_query(sql), "{sql}");
        }
    }

    #[test]
    fn data_modifying_ctes_describe_through_empty_selects() {
        let described = mutating_with_describe_sql(
            "WITH inserted AS (INSERT INTO act (id, org_id) VALUES ($1, $2) RETURNING id, org_id) \
             SELECT inserted.id, u.name FROM inserted LEFT JOIN users u ON u.id = inserted.id",
        )
        .expect("insert CTE is described");
        assert!(
            described.contains("SELECT id, org_id FROM act LIMIT 0"),
            "{described}"
        );
        assert!(
            !described.to_ascii_uppercase().contains("INSERT INTO"),
            "{described}"
        );

        let described = mutating_with_describe_sql(
            "WITH due AS (SELECT id FROM q LIMIT 1) \
             UPDATE q AS control SET attempts = control.attempts + 1 FROM due \
             WHERE control.id = due.id RETURNING control.id, control.attempts",
        )
        .expect("trailing UPDATE is described");
        assert!(
            described
                .contains("SELECT control.id, control.attempts FROM q AS control, due LIMIT 0"),
            "{described}"
        );

        let described = mutating_with_describe_sql(
            "WITH gone AS (DELETE FROM sessions WHERE expires_at < now() RETURNING id) SELECT count(*) FROM gone",
        )
        .expect("delete CTE is described");
        assert!(
            described.contains("SELECT id FROM sessions LIMIT 0"),
            "{described}"
        );

        // Read-only WITH queries keep their existing describe path.
        assert!(mutating_with_describe_sql("WITH x AS (SELECT 1 AS a) SELECT a FROM x").is_none());
    }

    #[test]
    fn trailing_cte_mutations_without_returning_have_no_row_description() {
        for sql in [
            "WITH input AS (SELECT $1::int AS id) UPDATE q SET attempts=attempts+1 WHERE id=(SELECT id FROM input)",
            "WITH input AS (SELECT $1::int AS id) INSERT INTO q(id) SELECT id FROM input",
            "WITH input AS (SELECT $1::int AS id) DELETE FROM q WHERE id=(SELECT id FROM input)",
        ] {
            assert!(mutating_with_describe_sql(sql).is_none(), "{sql}");
        }
    }
}

#[cfg(test)]
mod placeholder_describe_name_tests {
    use super::placeholder_cast_describe_result;

    #[test]
    fn parameterized_scalar_subquery_columns_keep_their_aliases() {
        let result = placeholder_cast_describe_result(
            "SELECT COALESCE((SELECT MAX(w.created_at) FROM (SELECT created_at FROM changes \
             WHERE org_id = $1 ORDER BY created_at LIMIT $2) w), $3::timestamptz) AS Next_Cursor",
            bicdb_sql::oracle::POSTGRES_PROFILE,
        )
        .expect("describable");
        assert_eq!(result.columns, vec!["next_cursor".to_string()]);
        let result = placeholder_cast_describe_result(
            "WITH RECURSIVE d AS (SELECT id FROM docs WHERE parent_id = $1 UNION ALL \
             SELECT c.id FROM docs c JOIN d ON c.parent_id = d.id) \
             SELECT (SELECT COUNT(*) FROM d)::bigint AS N, (SELECT 1)::bigint AS \"M\"",
            bicdb_sql::oracle::POSTGRES_PROFILE,
        )
        .expect("describable");
        assert_eq!(result.columns, vec!["n".to_string(), "M".to_string()]);
    }

    #[test]
    fn oracle_placeholder_description_keeps_the_lowered_alias() {
        let result = placeholder_cast_describe_result(
            "SELECT $1::int AS RESULT",
            bicdb_sql::oracle::ORACLE_PREVIEW_PROFILE,
        )
        .expect("describable");
        assert_eq!(result.columns, ["RESULT"]);
    }
}

#[cfg(test)]
mod merge_admission_tests {
    use super::*;

    #[test]
    fn matched_merge_uses_write_admission_even_with_leading_comments() {
        let sql = "/* mutation */ MERGE INTO target t USING source s ON(t.id=s.id) WHEN MATCHED THEN UPDATE SET n=s.n";
        assert!(matches!(query_kind_for_sql(sql), QueryKind::Write));
        assert!(!is_read_only_sql_for_shared_execution(sql));
        assert!(!is_describable_query(sql));
        assert!(matches!(
            query_kind_for_sql("SELECT 'MERGE INTO target'"),
            QueryKind::Read
        ));
    }
}
