//! Host-side execution for authorized concurrent index reservations.
//! SQL dispatch must supply the exact owner under its catalog authorization.
use super::*;
use bicdb_core::{
    PagedBTreeBuildLimits, PagedConcurrentIndexBaseline, PagedConcurrentIndexDrop,
    PagedConcurrentIndexReservation,
};
use sqlparser::keywords::Keyword;

enum ConcurrentCommand {
    Create,
    Drop,
}

fn concurrent_command(sql: &str) -> Option<ConcurrentCommand> {
    if !sql
        .as_bytes()
        .windows(b"concurrently".len())
        .any(|part| part.eq_ignore_ascii_case(b"concurrently"))
    {
        return None;
    }
    let mut tokenizer = Tokenizer::new(&PostgreSqlDialect {}, sql);
    let tokens = tokenizer.tokenize().ok()?;
    let mut words = tokens
        .into_iter()
        .filter(|token| !matches!(token, Token::Whitespace(_)))
        .skip_while(|token| matches!(token, Token::SemiColon))
        .map(|token| match token {
            Token::Word(word) if word.quote_style.is_none() => word.keyword,
            _ => Keyword::NoKeyword,
        });
    let command = words.next()?;
    let mut next = words.next()?;
    if command == Keyword::CREATE && next == Keyword::UNIQUE {
        next = words.next()?;
    }
    if next != Keyword::INDEX || words.next()? != Keyword::CONCURRENTLY {
        return None;
    }
    match command {
        Keyword::CREATE => Some(ConcurrentCommand::Create),
        Keyword::DROP => Some(ConcurrentCommand::Drop),
        _ => None,
    }
}

pub(crate) fn is_concurrent_index_command(sql: &str) -> bool {
    concurrent_command(sql).is_some()
}

pub(crate) fn try_execute(
    server: &Arc<PgWireServer>,
    state: &ConnectionState,
    sql: &str,
    cancellation: &CancellationToken,
) -> Result<Option<SqlResult>> {
    if server.config.sql_profile != bicdb_sql::oracle::POSTGRES_PROFILE {
        return Ok(None);
    }
    let Some(command) = concurrent_command(sql) else {
        return Ok(None);
    };
    {
        let db = server.read_db_for_transaction_progress()?;
        if !db.is_server_paged() || !db.local_namespace_identity_feature_active() {
            return Ok(None);
        }
    }
    match command {
        ConcurrentCommand::Create => {
            let parsed = Parser::parse_sql(&PostgreSqlDialect {}, sql)
                .map_err(|error| SqlError::InvalidSql(error.to_string()))?;
            let [Statement::CreateIndex(index)] = parsed.as_slice() else {
                return Err(SqlError::InvalidSql(
                    "expected one CREATE INDEX CONCURRENTLY statement".into(),
                )
                .into());
            };
            if state.in_transaction {
                return Err(SqlError::DataException {
                    sqlstate: "25001",
                    message: "CREATE INDEX CONCURRENTLY cannot run inside a transaction block"
                        .into(),
                    data_type: None,
                }
                .into());
            }
            let limits = PagedBTreeBuildLimits::default();
            let build = {
                let admission = server.try_admit_write()?;
                let mut db = server.write_db_with_admission(&admission)?;
                let reservation = with_connection_guc_state(
                    sql_session_for_server(server, &mut db),
                    server,
                    state,
                )
                .with_cancellation(cancellation.clone())
                .prepare_managed_concurrent_create_index(index)?;
                if let Some(reservation) = reservation {
                    let baseline = db.begin_paged_concurrent_index_baseline(
                        &reservation,
                        limits,
                        cancellation,
                    )?;
                    Some((reservation, baseline))
                } else {
                    None
                }
            };
            let mut result = SqlResult::command("CREATE INDEX");
            if let Some((reservation, baseline)) = build {
                finish_build(server, &reservation, baseline, limits, cancellation)?;
            } else if let Some(name) = index
                .name
                .as_ref()
                .and_then(|name| name.0.last())
                .and_then(|part| part.as_ident())
            {
                let displayed = if name.quote_style.is_some() {
                    name.value.clone()
                } else {
                    name.value.to_ascii_lowercase()
                };
                result.notices.push(bicdb_sql::SqlNotice {
                    sqlstate: "42P07".into(),
                    message: format!("relation \"{displayed}\" already exists, skipping"),
                    fields: Vec::new(),
                });
            }
            Ok(Some(result))
        }
        ConcurrentCommand::Drop => {
            if state.in_transaction {
                let db = server.read_db_for_transaction_progress()?;
                let session = with_connection_guc_state(
                    sql_session_shared_for_server(server, &db),
                    server,
                    state,
                )
                .with_cancellation(cancellation.clone());
                // The SQL preparer parses before the transaction-block check.
                session.prepare_paged_concurrent_index_drop(sql, true)?;
                return Ok(None);
            }
            let mut original: Option<PagedConcurrentIndexReservation> = None;
            let (reservation, ticket) = loop {
                cancellation.check()?;
                let wait = {
                    let admission = server.try_admit_write()?;
                    let mut db = server.write_db_with_admission(&admission)?;
                    cancellation.check()?;
                    let prepared = with_connection_guc_state(
                        sql_session_for_server(server, &mut db),
                        server,
                        state,
                    )
                    .with_cancellation(cancellation.clone())
                    .prepare_paged_concurrent_index_drop(sql, false)?;
                    match prepared {
                        Some(bicdb_sql::PreparedConcurrentIndexDrop::Execute(reservation)) => {
                            if original
                                .as_ref()
                                .is_some_and(|owner| !owner.same_run(&reservation))
                            {
                                return Err(concurrent_drop_target_changed());
                            }
                            if let Some(wait) =
                                db.wait_for_paged_concurrent_sql_index_build(&reservation)?
                            {
                                original.get_or_insert(reservation);
                                wait
                            } else {
                                let ticket = db.prepare_paged_concurrent_sql_index_drop(
                                    &reservation,
                                    cancellation,
                                )?;
                                break (reservation, ticket);
                            }
                        }
                        _ if original.is_some() => return Err(concurrent_drop_target_changed()),
                        Some(bicdb_sql::PreparedConcurrentIndexDrop::Adopt(ordinary)) => {
                            let (reservation, ticket) = ordinary.begin(&mut db, cancellation)?;
                            break (reservation, Some(ticket));
                        }
                        Some(bicdb_sql::PreparedConcurrentIndexDrop::Skipped(result)) => {
                            return Ok(Some(result));
                        }
                        None => return Ok(None),
                    }
                };
                // The lease ticket has no database guard. Stay out of the
                // query lane until CREATE finishes or this DROP is canceled.
                cancellation.blocking_wait(|| wait.wait(cancellation))??;
            };
            finish_drop(server, &reservation, ticket, cancellation)?;
            Ok(Some(SqlResult::command("DROP INDEX")))
        }
    }
}

fn concurrent_drop_target_changed() -> PgWireError {
    BicDbError::TransactionConflict(
        "DROP INDEX CONCURRENTLY target changed while waiting for its builder".into(),
    )
    .into()
}

/// Follow Core's exact phases after the caller has reserved and bound the
/// build under exclusive catalog access. Errors leave the current durable
/// phase available for recovery. The driver neither retries the index under
/// a different generation nor substitutes an ordinary index build.
fn finish_build(
    server: &Arc<PgWireServer>,
    reservation: &PagedConcurrentIndexReservation,
    mut baseline: PagedConcurrentIndexBaseline,
    limits: PagedBTreeBuildLimits,
    cancellation: &CancellationToken,
) -> Result<()> {
    loop {
        let batch = baseline.scan(cancellation)?;
        let db = server.read_db_for_transaction_progress()?;
        if baseline.apply(&db, batch, cancellation)?.is_none() {
            break;
        }
    }
    let mut validation = {
        let admission = server.try_admit_write()?;
        let mut db = server.write_db_with_admission(&admission)?;
        db.enroll_paged_concurrent_index_writer(&baseline, cancellation)?;
        db.begin_paged_concurrent_index_validation(reservation, limits, cancellation)?
    };
    loop {
        let batch = validation.scan(cancellation)?;
        let db = server.read_db_for_transaction_progress()?;
        if validation.apply(&db, batch, cancellation)? {
            break;
        }
    }
    let publication = {
        let admission = server.try_admit_write()?;
        let mut db = server.write_db_with_admission(&admission)?;
        db.record_paged_concurrent_index_validation(&validation, cancellation)?;
        db.begin_paged_concurrent_index_publication(reservation, cancellation)?
    };
    loop {
        if publication.snapshots_drained(cancellation)? {
            let admission = server.try_admit_write()?;
            let mut db = server.write_db_with_admission(&admission)?;
            if db.try_publish_paged_concurrent_index(&publication, cancellation)? {
                return Ok(());
            }
        }
        wait_for_index_readers(cancellation)?;
    }
}

/// Complete DROP after the caller has authorized and started the exact
/// transition under one catalog guard.
fn finish_drop(
    server: &Arc<PgWireServer>,
    reservation: &PagedConcurrentIndexReservation,
    ticket: Option<PagedConcurrentIndexDrop>,
    cancellation: &CancellationToken,
) -> Result<()> {
    if let Some(ticket) = ticket {
        loop {
            if ticket.snapshots_drained(cancellation)? {
                let admission = server.try_admit_write()?;
                let mut db = server.write_db_with_admission(&admission)?;
                if db.try_mark_paged_concurrent_sql_index_drop_dead(&ticket, cancellation)? {
                    break;
                }
            }
            wait_for_index_readers(cancellation)?;
        }
    }
    loop {
        cancellation.check()?;
        let admission = server.try_admit_write()?;
        let mut db = server.write_db_with_admission(&admission)?;
        let finished = if reservation.ordinary_sql_drop_identity().is_some() {
            SqlSession::reclaim_paged_ordinary_index_drop(&mut db, reservation, cancellation)?
        } else {
            db.reclaim_paged_concurrent_sql_index_drop_step(reservation, cancellation)?
        };
        if finished {
            return Ok(());
        }
    }
}

fn wait_for_index_readers(cancellation: &CancellationToken) -> Result<()> {
    // Detached tickets hold no database guard or old snapshot. Release the
    // statement's execution slot so existing readers can finish.
    cancellation.blocking_wait(|| thread::sleep(Duration::from_millis(10)))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bicdb_core::{
        BlockingWaitAdmission, IndexDefinition, IndexField, IndexKind, IndexValue,
        PagedConcurrentSqlIndexIdentity, Record,
    };
    use std::sync::mpsc::{sync_channel, Receiver, SyncSender};

    fn start_and_finish_drop(
        server: &Arc<PgWireServer>,
        reservation: &PagedConcurrentIndexReservation,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        let ticket = {
            let admission = server.try_admit_write()?;
            let mut db = server.write_db_with_admission(&admission)?;
            db.prepare_paged_concurrent_sql_index_drop(reservation, cancellation)?
        };
        finish_drop(server, reservation, ticket, cancellation)
    }

    #[derive(Debug)]
    struct PauseSnapshotDrain {
        entered: SyncSender<()>,
        release: std::sync::Mutex<Receiver<()>>,
        delegate: Option<Arc<dyn BlockingWaitAdmission>>,
    }

    impl bicdb_core::BlockingWaitAdmission for PauseSnapshotDrain {
        fn suspend(&self) -> bool {
            let released = self
                .delegate
                .as_ref()
                .is_none_or(|delegate| delegate.suspend());
            self.entered.send(()).unwrap();
            self.release.lock().unwrap().recv().unwrap();
            released
        }

        fn resume(&self, cancellation: &CancellationToken) -> bicdb_core::Result<()> {
            match &self.delegate {
                Some(delegate) => delegate.resume(cancellation),
                None => cancellation.check(),
            }
        }
    }

    fn open_paged_server(root: &Path, config: PgWireConfig) -> Arc<PgWireServer> {
        let initial_db = BicDb::open_with_config(
            root,
            DbConfig::default()
                .with_storage_mode(StorageMode::ServerPaged)
                .with_fsync(true),
        )
        .unwrap();
        drop(initial_db);
        PgWireServer::open(root, config).unwrap()
    }

    #[test]
    fn host_snapshot_drain_releases_writer_access_until_publication() {
        let root = tempfile::tempdir().unwrap();
        let server = open_paged_server(root.path(), PgWireConfig::default());
        let limits = PagedBTreeBuildLimits::default();
        let token = CancellationToken::uncancelable();
        let (reservation, baseline) = {
            let admission = server.try_admit_write().unwrap();
            let mut db = server.write_db_with_admission(&admission).unwrap();
            db.activate_local_namespace_identity_v1().unwrap();
            db.create_collection("items").unwrap();
            db.insert(
                "items",
                Record::new("r").with_metadata(serde_json::json!({ "k": 1 })),
            )
            .unwrap();
            let reservation = db
                .reserve_paged_concurrent_index(IndexDefinition {
                    name: "pending".into(),
                    collection: "items".into(),
                    fields: vec![IndexField::MetadataPath(vec!["k".into()])],
                    unique: false,
                    kind: IndexKind::BTree,
                    predicate: None,
                    exclusion: None,
                    nulls_not_distinct: false,
                })
                .unwrap();
            let baseline = db
                .begin_paged_concurrent_index_baseline(&reservation, limits, &token)
                .unwrap();
            let state = db
                .paged_concurrent_index_catalog_state("pending")
                .unwrap()
                .unwrap();
            assert!(!state.ready && !state.valid && state.live);
            (reservation, baseline)
        };
        let reader = server.read_db().unwrap().begin_transaction().unwrap();
        let (entered, paused) = sync_channel(0);
        let (release, resume) = sync_channel(0);
        let token = token.with_wait_admission(Arc::new(PauseSnapshotDrain {
            entered,
            release: std::sync::Mutex::new(resume),
            delegate: None,
        }));
        let worker_server = Arc::clone(&server);
        let worker = thread::spawn(move || {
            finish_build(&worker_server, &reservation, baseline, limits, &token).unwrap()
        });

        paused.recv_timeout(Duration::from_secs(5)).unwrap();
        {
            let mut db = server
                .db
                .try_write()
                .expect("no catalog guard during drain");
            let state = db
                .paged_concurrent_index_catalog_state("pending")
                .unwrap()
                .unwrap();
            assert!(state.ready && !state.valid && state.live);
            assert!(db.lookup_index("pending", &[IndexValue::from(1)]).is_err());
            db.insert(
                "items",
                Record::new("r").with_metadata(serde_json::json!({ "k": 2 })),
            )
            .unwrap();
        }
        reader.rollback().unwrap();
        release.send(()).unwrap();
        worker.join().unwrap();
        let db = server.read_db().unwrap();
        assert!(db
            .paged_concurrent_index_catalog_state("pending")
            .unwrap()
            .is_none());
        assert!(db
            .lookup_index("pending", &[IndexValue::from(1)])
            .unwrap()
            .is_empty());
        assert_eq!(
            db.lookup_index("pending", &[IndexValue::from(2)]).unwrap(),
            vec!["r".to_string()]
        );
    }
    fn publish_sql_index(server: &Arc<PgWireServer>) -> PagedConcurrentIndexReservation {
        let limits = PagedBTreeBuildLimits::default();
        let token = CancellationToken::uncancelable();
        let (reservation, baseline) = {
            let admission = server.try_admit_write().unwrap();
            let mut db = server.write_db_with_admission(&admission).unwrap();
            let reservation = db
                .reserve_paged_concurrent_sql_index(
                    IndexDefinition {
                        name: "owned".into(),
                        collection: "items".into(),
                        fields: vec![IndexField::MetadataPath(vec!["k".into()])],
                        unique: false,
                        kind: IndexKind::BTree,
                        predicate: None,
                        exclusion: None,
                        nulls_not_distinct: false,
                    },
                    PagedConcurrentSqlIndexIdentity {
                        schema_name: "public".into(),
                        index_name: "owned".into(),
                        index_oid: 1_000_020,
                        table_oid: 40_020,
                    },
                )
                .unwrap();
            let baseline = db
                .begin_paged_concurrent_index_baseline(&reservation, limits, &token)
                .unwrap();
            (reservation, baseline)
        };
        finish_build(server, &reservation, baseline, limits, &token).unwrap();
        reservation
    }

    #[derive(Clone, Copy)]
    enum QueuedDropCase {
        Published,
        Failed,
        Replaced,
        Canceled,
    }

    fn wait_for_builder_case(case: QueuedDropCase) {
        let root = tempfile::tempdir().unwrap();
        let server = open_paged_server(
            root.path(),
            PgWireConfig {
                max_active_queries: 1,
                max_active_writes: 1,
                max_active_reads: 1,
                overload_timeout: Duration::from_secs(2),
                ..PgWireConfig::default()
            },
        );
        let builder = ConnectionState::new(1, "bicdb".into(), None);
        let token = CancellationToken::uncancelable();
        let limits = PagedBTreeBuildLimits::default();
        let (owner, baseline) = {
            let admission = server.try_admit_write().unwrap();
            let mut db = server.write_db_with_admission(&admission).unwrap();
            db.activate_local_namespace_identity_v1().unwrap();
            let mut session = with_connection_guc_state(
                sql_session_for_server(&server, &mut db),
                &server,
                &builder,
            );
            session.execute("CREATE TABLE items (k integer)").unwrap();
            session
                .execute("CREATE TABLE unrelated (k integer)")
                .unwrap();
            session.execute("INSERT INTO items VALUES (1)").unwrap();
            let statements = Parser::parse_sql(
                &PostgreSqlDialect {},
                "CREATE INDEX CONCURRENTLY owned ON items (k)",
            )
            .unwrap();
            let [Statement::CreateIndex(index)] = statements.as_slice() else {
                panic!("CREATE fixture");
            };
            let owner = session
                .prepare_managed_concurrent_create_index(index)
                .unwrap()
                .unwrap();
            drop(session);
            let baseline = db
                .begin_paged_concurrent_index_baseline(&owner, limits, &token)
                .unwrap();
            (owner, baseline)
        };

        let (entered, paused) = sync_channel(0);
        let (release, resume) = sync_channel(0);
        let canceled = Arc::new(AtomicBool::new(false));
        let worker_canceled = Arc::clone(&canceled);
        let worker_server = Arc::clone(&server);
        let worker = thread::spawn(move || {
            let dropper = ConnectionState::new(2, "bicdb".into(), None);
            let permit =
                PausableQueryPermit::new(worker_server.acquire_query(QueryKind::Write).unwrap());
            let cancellation = CancellationToken::new(worker_canceled, None).with_wait_admission(
                Arc::new(PauseSnapshotDrain {
                    entered,
                    release: std::sync::Mutex::new(resume),
                    delegate: Some(permit.observer()),
                }),
            );
            try_execute(
                &worker_server,
                &dropper,
                "DROP INDEX CONCURRENTLY owned",
                &cancellation,
            )
        });

        paused.recv_timeout(Duration::from_secs(5)).unwrap();
        {
            let _writer = server
                .acquire_query(QueryKind::Write)
                .expect("DROP released query admission");
            let mut db = server
                .db
                .try_write()
                .expect("DROP released the database guard");
            let state = db
                .paged_concurrent_index_catalog_state("owned")
                .unwrap()
                .unwrap();
            assert!(!state.valid && state.live);
            let mut session = with_connection_guc_state(
                sql_session_for_server(&server, &mut db),
                &server,
                &builder,
            );
            session.execute("UPDATE items SET k = 2").unwrap();
            session.execute("INSERT INTO unrelated VALUES (7)").unwrap();
        }

        match case {
            QueuedDropCase::Published => {
                finish_build(&server, &owner, baseline, limits, &token).unwrap();
            }
            QueuedDropCase::Failed | QueuedDropCase::Replaced => {
                let fail = CancellationToken::new(Arc::new(AtomicBool::new(true)), None);
                assert!(matches!(
                    finish_build(&server, &owner, baseline, limits, &fail),
                    Err(PgWireError::BicDb(BicDbError::QueryCanceled))
                ));
                if matches!(case, QueuedDropCase::Replaced) {
                    start_and_finish_drop(&server, &owner, &token).unwrap();
                    assert!(try_execute(
                        &server,
                        &builder,
                        "CREATE INDEX CONCURRENTLY owned ON items (k)",
                        &token
                    )
                    .unwrap()
                    .is_some());
                }
            }
            QueuedDropCase::Canceled => {
                canceled.store(true, Ordering::SeqCst);
                release.send(()).unwrap();
                assert!(matches!(
                    worker.join().unwrap(),
                    Err(PgWireError::BicDb(BicDbError::QueryCanceled))
                ));
                finish_build(&server, &owner, baseline, limits, &token).unwrap();
                assert!(
                    server
                        .read_db()
                        .unwrap()
                        .paged_concurrent_index_catalog_state("owned")
                        .unwrap()
                        .unwrap()
                        .valid
                );
                return;
            }
        }
        release.send(()).unwrap();
        let result = worker.join().unwrap();
        let db = server.read_db().unwrap();
        let state = db.paged_concurrent_index_catalog_state("owned").unwrap();
        if matches!(case, QueuedDropCase::Replaced) {
            assert!(matches!(
                result,
                Err(PgWireError::BicDb(BicDbError::TransactionConflict(_)))
            ));
            assert!(state.unwrap().valid);
        } else {
            assert!(result.unwrap().is_some());
            assert!(state.is_none());
        }
        assert_eq!(db.scan_collection("unrelated").unwrap().len(), 1);
    }

    #[test]
    fn queued_drop_waits_for_successful_and_failed_create() {
        wait_for_builder_case(QueuedDropCase::Published);
        wait_for_builder_case(QueuedDropCase::Failed);
    }

    #[test]
    fn queued_drop_cancels_and_rejects_replacement() {
        wait_for_builder_case(QueuedDropCase::Canceled);
        wait_for_builder_case(QueuedDropCase::Replaced);
    }

    #[test]
    fn host_drop_yields_execution_and_database_access_and_resumes_exact_owner() {
        let root = tempfile::tempdir().unwrap();
        let server = open_paged_server(
            root.path(),
            PgWireConfig {
                max_active_queries: 1,
                max_active_writes: 1,
                max_active_reads: 1,
                overload_timeout: Duration::from_secs(2),
                ..PgWireConfig::default()
            },
        );
        {
            let admission = server.try_admit_write().unwrap();
            let mut db = server.write_db_with_admission(&admission).unwrap();
            db.activate_local_namespace_identity_v1().unwrap();
            db.create_collection("items").unwrap();
            db.insert("items", Record::new("r").with_metadata(json!({"k": 1})))
                .unwrap();
        }
        let owner = publish_sql_index(&server);
        let reader = server.read_db().unwrap().begin_transaction().unwrap();
        let (entered, paused) = sync_channel(0);
        let (release, resume) = sync_channel(0);
        let canceled = Arc::new(AtomicBool::new(false));
        let worker_canceled = Arc::clone(&canceled);
        let worker_server = Arc::clone(&server);
        let worker_owner = owner.clone();
        let worker = thread::spawn(move || {
            let permit =
                PausableQueryPermit::new(worker_server.acquire_query(QueryKind::Write).unwrap());
            let cancellation = CancellationToken::new(worker_canceled, None).with_wait_admission(
                Arc::new(PauseSnapshotDrain {
                    entered,
                    release: std::sync::Mutex::new(resume),
                    delegate: Some(permit.observer()),
                }),
            );
            start_and_finish_drop(&worker_server, &worker_owner, &cancellation)
        });

        paused.recv_timeout(Duration::from_secs(5)).unwrap();
        {
            let _writer_slot = server
                .acquire_query(QueryKind::Write)
                .expect("DROP yielded its statement execution slot");
            let mut db = server
                .db
                .try_write()
                .expect("DROP released its database writer guard");
            let state = db
                .paged_concurrent_index_catalog_state("owned")
                .unwrap()
                .unwrap();
            assert!(state.ready && !state.valid && state.live);
            assert!(db.lookup_index("owned", &[IndexValue::from(1)]).is_err());
            db.insert("items", Record::new("r").with_metadata(json!({"k": 2})))
                .unwrap();
        }
        canceled.store(true, Ordering::SeqCst);
        reader.rollback().unwrap();
        release.send(()).unwrap();
        assert!(matches!(
            worker.join().unwrap(),
            Err(PgWireError::BicDb(BicDbError::QueryCanceled))
        ));

        drop(server);
        let server = PgWireServer::open(root.path(), PgWireConfig::default()).unwrap();
        let token = CancellationToken::uncancelable();
        start_and_finish_drop(&server, &owner, &token).unwrap();
        let replacement = publish_sql_index(&server);
        // A previously authorized reservation cannot drop a new run with
        // the same SQL name, table and OID.
        assert!(matches!(
            start_and_finish_drop(&server, &owner, &token),
            Err(PgWireError::BicDb(BicDbError::Index(_)))
        ));
        {
            let admission = server.try_admit_write().unwrap();
            let mut db = server.write_db_with_admission(&admission).unwrap();
            assert_eq!(
                db.lookup_index("owned", &[IndexValue::from(2)]).unwrap(),
                vec!["r".to_owned()]
            );
            let ticket = db
                .prepare_paged_concurrent_sql_index_drop(&replacement, &token)
                .unwrap()
                .unwrap();
            assert!(db
                .try_mark_paged_concurrent_sql_index_drop_dead(&ticket, &token)
                .unwrap());
            assert!(!db
                .reclaim_paged_concurrent_sql_index_drop_step(&replacement, &token)
                .unwrap());
        }
        let canceled = CancellationToken::new(Arc::new(AtomicBool::new(true)), None);
        assert!(matches!(
            start_and_finish_drop(&server, &replacement, &canceled),
            Err(PgWireError::BicDb(BicDbError::QueryCanceled))
        ));
        {
            let db = server.read_db().unwrap();
            let state = db
                .paged_concurrent_index_catalog_state("owned")
                .unwrap()
                .unwrap();
            assert!(!state.ready && !state.valid && !state.live);
        }
        drop(server);
        let server = PgWireServer::open(root.path(), PgWireConfig::default()).unwrap();
        start_and_finish_drop(&server, &replacement, &token).unwrap();
        let db = server.read_db().unwrap();
        assert!(db
            .paged_concurrent_index_catalog_state("owned")
            .unwrap()
            .is_none());
    }
}
