//! Concurrent retirement of a previously published SQL-owned generation.
//! Catalog invalidation, writer retirement and physical reclamation are
//! separately restartable. The SQL dispatcher remains outside this module.
use super::*;
use crate::paged_collection::PagedRecords;

/// Detached reader-drain ticket for one invalidated DROP. It pins neither a
/// database guard nor an old page snapshot.
pub struct ConcurrentDrop {
    reservation: Reservation,
    db_open_id: u64,
    active_snapshots: Arc<ActiveSnapshots>,
    paged: Arc<PagedRecords>,
    after_commit_seq: u64,
    page_snapshot_xmax: bicdb_page::Xid,
}

impl ConcurrentDrop {
    pub fn snapshots_drained(&self, cancellation: &CancellationToken) -> Result<bool> {
        cancellation.check()?;
        Ok(snapshots_drained(
            &self.active_snapshots,
            &self.paged,
            self.after_commit_seq,
            self.page_snapshot_xmax,
        ))
    }
}

pub(super) fn snapshots_drained(
    logical: &ActiveSnapshots,
    paged: &PagedRecords,
    commit_seq: u64,
    page_snapshot_xmax: bicdb_page::Xid,
) -> bool {
    // A reader at the same logical sequence may still hold a page snapshot
    // acquired before the barrier.
    !logical
        .min_key()
        .is_some_and(|snapshot| snapshot < commit_seq)
        && !paged.store().has_snapshot_before(page_snapshot_xmax)
}

impl BicDb {
    /// Observe a live lease for the exact authorized DROP target. The host
    /// can wait on it after dropping catalog guards and query admission.
    #[doc(hidden)]
    pub fn wait_for_paged_concurrent_sql_index_build(
        &self,
        reservation: &Reservation,
    ) -> Result<Option<PagedConcurrentIndexBuildWait>> {
        self.require_current_paged_concurrent_index(reservation)?;
        let owners = &self.live_paged_concurrent_sql_builds;
        Ok(owners.runs.lock().contains(&reservation.run_id).then(|| {
            PagedConcurrentIndexBuildWait {
                owners: Arc::clone(owners),
                run_id: reservation.run_id,
            }
        }))
    }

    /// Reacquire a managed DROP owner after the SQL caller authorizes a
    /// fresh descriptor. A previous observation cannot select a reused name.
    #[doc(hidden)]
    pub fn verify_paged_concurrent_sql_index_drop_owner(
        &self,
        observed: &PagedConcurrentSqlIndex,
    ) -> Result<Reservation> {
        let current = self
            .resolve_paged_concurrent_sql_index(
                &observed.identity.schema_name,
                &observed.identity.index_name,
            )?
            .filter(|current| current == observed)
            .ok_or_else(|| BicDbError::Index("SQL concurrent index drop owner changed".into()))?;
        let owner = self
            .paged_concurrent_index_reservations
            .get(&current.definition.name)
            .filter(|owner| owner.run_id == current.run_id)
            .ok_or_else(|| BicDbError::Index("SQL concurrent index drop lost its owner".into()))?;
        Ok(owner.clone())
    }

    /// Publish invalidation, transferring writer and replay maintenance
    /// from the serving map to the exact private V2 generation. A caller
    /// reopening an interrupted invalidation can get a fresh drain ticket.
    /// None means this exact owner can be reclaimed with no reader wait.
    #[doc(hidden)]
    pub fn prepare_paged_concurrent_sql_index_drop(
        &mut self,
        reservation: &Reservation,
        cancellation: &CancellationToken,
    ) -> Result<Option<ConcurrentDrop>> {
        cancellation.check()?;
        self.ensure_writable("invalidate SQL concurrent index for drop")?;
        self.require_current_paged_concurrent_index(reservation)?;
        self.require_standalone_concurrent_drop()?;
        let owned = self.owned_reservation(reservation)?.clone();
        if owned.sql_identity.is_none() {
            return Err(BicDbError::Unsupported(
                "DROP INDEX CONCURRENTLY requires an exact managed SQL owner".into(),
            ));
        }
        let paged = self
            .paged_records
            .as_ref()
            .expect("validated page store")
            .clone();
        let (after_commit_seq, page_snapshot_xmax) = match owned.phase {
            Phase::Published { .. } => {
                if self.has_concurrent_index_baseline(Some(&owned.definition.collection)) {
                    return Err(BicDbError::Index(
                        "collection already has a private concurrent index generation".into(),
                    ));
                }
                let owner = ManagedReindexOwner {
                    sql_identity: owned
                        .sql_identity
                        .clone()
                        .expect("validated SQL reservation"),
                    creation_run_id: owned.run_id,
                    backing_id: owned.backing_id,
                };
                self.cleanup_managed_paged_btree_reindex(&owned.definition.name, &owner)?;
                self.invalidate_published_sql_index_for_drop(&owned, &paged, cancellation)?
            }
            Phase::DropInvalid {
                after_commit_seq,
                page_snapshot_xmax,
            } => {
                self.require_private_baseline_namespace(&owned)?;
                (after_commit_seq, page_snapshot_xmax)
            }
            Phase::DropDead { .. } | Phase::Retiring => {
                self.require_private_baseline_namespace(&owned)?;
                return Ok(None);
            }
            Phase::Reserved
            | Phase::Baseline
            | Phase::ReadyInvalid { .. }
            | Phase::ValidatedInvalid { .. } => {
                self.retire_unpublished_sql_index_for_drop(owned, cancellation)?;
                return Ok(None);
            }
        };
        Ok(Some(ConcurrentDrop {
            reservation: owned,
            db_open_id: self.instance_id(),
            active_snapshots: self.active_snapshots.clone(),
            paged,
            after_commit_seq,
            page_snapshot_xmax,
        }))
    }

    fn retire_unpublished_sql_index_for_drop(
        &mut self,
        owned: Reservation,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        if self
            .live_paged_concurrent_sql_builds
            .runs
            .lock()
            .contains(&owned.run_id)
        {
            return Err(BicDbError::TransactionConflict(
                "SQL concurrent index build is still active".into(),
            ));
        }
        self.require_private_baseline_namespace(&owned)?;
        if owned.phase.is_reserved() {
            if self.has_concurrent_index_baseline(Some(&owned.definition.collection)) {
                return Err(BicDbError::TransactionConflict(
                    "collection already has a private concurrent index generation".into(),
                ));
            }
            // A reservation with no baseline still needs the existing
            // reader fence before it can persist the Retiring phase.
            format::enable_paged_concurrent_index_baseline(&self.path, &self.durability)?;
        }
        cancellation.check()?;
        // No planner could have used this generation. Baseline and
        // validation apply check their exact phase under a shared database
        // guard through page commit. This exclusive transition stops any
        // later detached batch before reclaiming even the first page key.
        self.persist_reservation_transition(owned, Some(Phase::Retiring))
    }

    fn invalidate_published_sql_index_for_drop(
        &mut self,
        owned: &Reservation,
        paged: &PagedRecords,
        cancellation: &CancellationToken,
    ) -> Result<(u64, bicdb_page::Xid)> {
        let name = &owned.definition.name;
        let physical = owned.effective_physical_index();
        if !self.indexes.get(name).is_some_and(|index| {
            let index = index.read();
            index.definition == owned.definition && index.paged_read_through
        }) || self.btree_bindings.lock().get(name).map(String::as_str) != Some(physical.as_ref())
            || self
                .fts_generations
                .lock()
                .indexes
                .get(name)
                .map(String::as_str)
                != Some(physical.as_ref())
            || paged.resolve_index_name(name) != physical.as_ref()
            || paged.resolve_index_name(&physical) != physical.as_ref()
            || paged.entry_format_cached(&physical)? != owned.entry_format
            || paged.raw_row_capability_issued()
        {
            return Err(BicDbError::Index(
                "SQL concurrent index drop lost its exact serving binding".into(),
            ));
        }

        let _cut = self.serializable_commit_admission.write();
        let after_commit_seq = self.close_concurrent_drop_commit_prefix()?;
        let page_snapshot_xmax = self
            .in_paged_transaction(|_, _| cancellation.check())?
            .and_then(|xid| xid.checked_add(1))
            .ok_or_else(|| {
                BicDbError::Index("SQL concurrent index drop page cut is unavailable".into())
            })?;
        format::enable_paged_concurrent_sql_index_drop(&self.path, &self.durability)?;

        // Other FTS maintenance persists its entire legacy alias map, which
        // can contain a copy of this binding. Remove the disk copy before
        // invalidating indexes.json. Its existing authoritative binding
        // still owns service if we crash before the latter replacement.
        self.scrub_managed_index_legacy_alias(
            name,
            &physical,
            "concurrent_index_drop.legacy_alias",
        )?;
        cancellation.check()?;

        let serving = self.indexes.remove(name).expect("validated serving index");
        self.btree_bindings.lock().remove(name);
        let mut invalid = owned.clone();
        invalid.phase = Phase::DropInvalid {
            after_commit_seq,
            page_snapshot_xmax,
        };
        self.paged_concurrent_index_reservations
            .insert(name.clone(), invalid);
        if let Err(error) = self.persist_index_catalog() {
            self.paged_concurrent_index_reservations
                .insert(name.clone(), owned.clone());
            self.indexes.insert(name.clone(), serving);
            self.btree_bindings
                .lock()
                .insert(name.clone(), physical.into_owned());
            return Err(error);
        }
        self.fts_generations.lock().indexes.remove(name);
        paged.remove_index_alias(name);
        self.index_generation.fetch_add(1, AtomicOrdering::Relaxed);
        self.schema_compatibility.invalidate();
        Ok((after_commit_seq, page_snapshot_xmax))
    }

    pub(in crate::db) fn scrub_managed_index_legacy_alias(
        &self,
        name: &str,
        physical: &str,
        operation: &'static str,
    ) -> Result<()> {
        let path = self.path.join(DEFAULT_FTS_GENERATION_CATALOG);
        let mut aliases = load_fts_generation_catalog(&path)?;
        let Some(previous) = aliases.indexes.remove(name) else {
            return Ok(());
        };
        if previous != physical {
            return Err(BicDbError::FormatCompatibility(
                "legacy concurrent index alias has a conflicting binding".into(),
            ));
        }
        let bytes = serde_json::to_vec_pretty(&aliases)?;
        storage::replace_durably(
            &path,
            storage::ReplaceContents::Plain(&bytes),
            true,
            operation,
            storage::FailClosed::Always(&self.durability),
        )
    }

    fn require_standalone_concurrent_drop(&self) -> Result<()> {
        if !standalone_ready_config(&self.config) || self.commit_admission.read().is_some() {
            return Err(BicDbError::Unsupported(
                "concurrent index drop requires durable standalone ServerPaged storage".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn close_concurrent_drop_commit_prefix(&self) -> Result<u64> {
        let through = self.last_commit_seq();
        if self.last_committed_tx.load(AtomicOrdering::SeqCst) != through {
            return Err(BicDbError::Index(
                "concurrent index drop requires an applied commit prefix".into(),
            ));
        }
        self.tx_log.flush_pending()?;
        self.deferred_materialize_barrier()?;
        persist_commit_seq_floor(&self.path, through, 0, 0, true)?;
        Ok(through)
    }

    /// Returns false while an older reader might still use the generation.
    /// Normal writers resolve the private binding while holding commit
    /// admission. Its exclusive gate also drains already admitted writers
    /// before removing their authority.
    #[doc(hidden)]
    pub fn try_mark_paged_concurrent_sql_index_drop_dead(
        &mut self,
        ticket: &ConcurrentDrop,
        cancellation: &CancellationToken,
    ) -> Result<bool> {
        cancellation.check()?;
        self.ensure_writable("mark SQL concurrent index dead")?;
        self.require_standalone_concurrent_drop()?;
        let owned = self.owned_reservation(&ticket.reservation)?.clone();
        self.require_current_paged_concurrent_index(&owned)?;
        self.require_private_baseline_namespace(&owned)?;
        if self.instance_id() != ticket.db_open_id
            || !Arc::ptr_eq(&self.active_snapshots, &ticket.active_snapshots)
            || self
                .paged_records
                .as_ref()
                .is_none_or(|paged| !Arc::ptr_eq(paged, &ticket.paged))
            || owned.phase
                != (Phase::DropInvalid {
                    after_commit_seq: ticket.after_commit_seq,
                    page_snapshot_xmax: ticket.page_snapshot_xmax,
                })
        {
            return Err(BicDbError::Index(
                "concurrent index drop lost its invalidated owner".into(),
            ));
        }
        if !ticket.snapshots_drained(cancellation)? {
            return Ok(false);
        }
        let _cut = self.serializable_commit_admission.write();
        if !ticket.snapshots_drained(cancellation)? {
            return Ok(false);
        }
        let through_commit_seq = self.close_concurrent_drop_commit_prefix()?;
        cancellation.check()?;
        let name = owned.definition.name.clone();
        let mut dead = owned.clone();
        dead.phase = Phase::DropDead { through_commit_seq };
        self.paged_concurrent_index_reservations
            .insert(name.clone(), dead);
        if let Err(error) = self.persist_index_catalog() {
            self.paged_concurrent_index_reservations.insert(name, owned);
            return Err(error);
        }
        Ok(true)
    }

    /// Delete one bounded set of the retired generation's V2 keys. An
    /// empty pass releases the retained SQL name and OID.
    #[doc(hidden)]
    pub fn reclaim_paged_concurrent_sql_index_drop_step(
        &mut self,
        reservation: &Reservation,
        cancellation: &CancellationToken,
    ) -> Result<bool> {
        cancellation.check()?;
        self.ensure_writable("reclaim dead SQL concurrent index")?;
        self.require_standalone_concurrent_drop()?;
        self.require_current_paged_concurrent_index(reservation)?;
        let dead = self.owned_reservation(reservation)?.clone();
        if dead.sql_identity.is_none()
            || !matches!(dead.phase, Phase::DropDead { .. } | Phase::Retiring)
        {
            return Err(BicDbError::Index(
                "concurrent index reclamation requires a durable retirement phase".into(),
            ));
        }
        if self.remove_private_index_generation_batch(&dead, cancellation)? {
            self.persist_reservation_transition(dead, None)?;
            return Ok(true);
        }
        Ok(false)
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::tests::{
        config, definition, private_entry, row, seed_ready_with_sql_identity, stage_ready_mutations,
    };
    use super::*;

    fn sql_identity() -> PagedConcurrentSqlIndexIdentity {
        PagedConcurrentSqlIndexIdentity {
            schema_name: "public".into(),
            index_name: "pending".into(),
            index_oid: 1_000_009,
            table_oid: 33_009,
        }
    }

    pub(in crate::db) fn seed_published(root: &Path) -> Reservation {
        let owned = seed_ready_with_sql_identity(root, Some(sql_identity()));
        let mut db = BicDb::open_with_config(root, config()).unwrap();
        let token = CancellationToken::uncancelable();
        let mut work = db
            .begin_paged_concurrent_index_validation(
                &owned,
                PagedBTreeBuildLimits::default(),
                &token,
            )
            .unwrap();
        loop {
            let batch = work.scan(&token).unwrap();
            if work.apply(&db, batch, &token).unwrap() {
                break;
            }
        }
        db.record_paged_concurrent_index_validation(&work, &token)
            .unwrap();
        let publication = db
            .begin_paged_concurrent_index_publication(&owned, &token)
            .unwrap();
        assert!(db
            .try_publish_paged_concurrent_index(&publication, &token)
            .unwrap());
        // An unrelated alias publication serializes the whole legacy map.
        db.publish_full_text_generation("unrelated", "unrelated_generation")
            .unwrap();
        let legacy =
            load_fts_generation_catalog(&root.join(DEFAULT_FTS_GENERATION_CATALOG)).unwrap();
        assert_eq!(legacy.indexes.get("pending"), Some(&owned.physical_index));
        owned
    }

    #[test]
    fn incomplete_drop_declines_live_managed_build_then_retires_it() {
        let root = tempfile::tempdir().unwrap();
        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        db.activate_local_namespace_identity_v1().unwrap();
        db.create_collection("items").unwrap();
        db.insert("items", row("built", 5)).unwrap();
        let owned = db
            .reserve_paged_concurrent_sql_index(definition("pending"), sql_identity())
            .unwrap();
        let token = CancellationToken::uncancelable();
        let mut baseline = db
            .begin_paged_concurrent_index_baseline(&owned, PagedBTreeBuildLimits::default(), &token)
            .unwrap();
        let batch = baseline.scan(&token).unwrap();
        baseline.apply(&db, batch, &token).unwrap();
        assert!(private_entry(&db, &owned, "built", 5));
        assert!(matches!(
            db.prepare_paged_concurrent_sql_index_drop(&owned, &token),
            Err(BicDbError::TransactionConflict(_))
        ));
        let batch = baseline.scan(&token).unwrap();
        assert!(baseline.apply(&db, batch, &token).unwrap().is_none());
        db.enroll_paged_concurrent_index_writer(&baseline, &token)
            .unwrap();
        assert!(matches!(
            db.prepare_paged_concurrent_sql_index_drop(&owned, &token),
            Err(BicDbError::TransactionConflict(_))
        ));
        drop(baseline);

        let observed = db
            .resolve_paged_concurrent_sql_index("public", "pending")
            .unwrap()
            .unwrap();
        let owned = db
            .verify_paged_concurrent_sql_index_drop_owner(&observed)
            .unwrap();
        assert!(db
            .prepare_paged_concurrent_sql_index_drop(&owned, &token)
            .unwrap()
            .is_none());
        assert!(!db
            .reclaim_paged_concurrent_sql_index_drop_step(&owned, &token)
            .unwrap());
        assert!(db
            .reclaim_paged_concurrent_sql_index_drop_step(&owned, &token)
            .unwrap());
        assert!(!private_entry(&db, &owned, "built", 5));
    }

    #[test]
    fn unstarted_reservation_can_reopen_in_retirement_without_building() {
        let root = tempfile::tempdir().unwrap();
        let token = CancellationToken::uncancelable();
        let owned = {
            let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
            db.activate_local_namespace_identity_v1().unwrap();
            db.create_collection("items").unwrap();
            let owned = db
                .reserve_paged_concurrent_sql_index(definition("pending"), sql_identity())
                .unwrap();
            assert!(db
                .prepare_paged_concurrent_sql_index_drop(&owned, &token)
                .unwrap()
                .is_none());
            owned
        };
        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        let observed = db
            .resolve_paged_concurrent_sql_index("public", "pending")
            .unwrap()
            .unwrap();
        assert!(!observed.state.ready && !observed.state.valid && !observed.state.live);
        assert_eq!(observed.run_id, owned.run_id);
        assert!(db
            .reclaim_paged_concurrent_sql_index_drop_step(&owned, &token)
            .unwrap());
    }

    #[test]
    fn retiring_incomplete_index_refuses_stale_validation_and_wal_replay() {
        let root = tempfile::tempdir().unwrap();
        let owned = seed_ready_with_sql_identity(root.path(), Some(sql_identity()));
        let token = CancellationToken::uncancelable();
        {
            let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
            let mut validation = db
                .begin_paged_concurrent_index_validation(
                    &owned,
                    PagedBTreeBuildLimits::default(),
                    &token,
                )
                .unwrap();
            let batch = validation.scan(&token).unwrap();
            db.insert("items", row("before_cut", 5)).unwrap();
            assert!(private_entry(&db, &owned, "before_cut", 5));
            let canceled = CancellationToken::new(Arc::new(AtomicBool::new(true)), None);
            assert!(matches!(
                db.prepare_paged_concurrent_sql_index_drop(&owned, &canceled),
                Err(BicDbError::QueryCanceled)
            ));
            assert!(db
                .prepare_paged_concurrent_sql_index_drop(&owned, &token)
                .unwrap()
                .is_none());
            assert!(validation.apply(&db, batch, &token).is_err());
            assert!(db
                .begin_paged_concurrent_index_publication(&owned, &token)
                .is_err());
        }

        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "db::paged_concurrent_index::tests::ready_invalid_child_commit",
                "--nocapture",
            ])
            .current_dir(root.path())
            .env("BICDB_TEST_PRIVATE_READY_ROOT", root.path())
            .env("BICDB_TEST_CRASH_AT", "commit.after_txlog_durable")
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("entering the real commit path"), "{stderr}");
        assert!(
            !stderr.contains("missed the post-WAL pre-page crash cut"),
            "{stderr}"
        );
        assert!(!output.status.success(), "{stderr}");
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(output.status.signal(), Some(libc::SIGABRT), "{stderr}");
        }

        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        assert_eq!(
            db.get("items", "updated").unwrap().unwrap().metadata["value"],
            3
        );
        assert!(private_entry(&db, &owned, "updated", 2));
        assert!(!private_entry(&db, &owned, "updated", 3));
        assert!(!private_entry(&db, &owned, "inserted", 4));
        assert!(db
            .prepare_paged_concurrent_sql_index_drop(&owned, &token)
            .unwrap()
            .is_none());
        assert!(!db
            .reclaim_paged_concurrent_sql_index_drop_step(&owned, &token)
            .unwrap());
        drop(db);

        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        assert!(db
            .reclaim_paged_concurrent_sql_index_drop_step(&owned, &token)
            .unwrap());
        let fresh = db
            .reserve_paged_concurrent_sql_index(definition("pending"), sql_identity())
            .unwrap();
        assert_ne!(fresh.run_id, owned.run_id);
    }

    #[test]
    fn concurrent_drop_reopens_each_cut_and_releases_only_after_reclamation() {
        let root = tempfile::tempdir().unwrap();
        let owned = seed_published(root.path());
        let token = CancellationToken::uncancelable();
        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        let old_page = db
            .paged_records
            .as_ref()
            .unwrap()
            .pin_transaction_snapshot();
        let ticket = db
            .prepare_paged_concurrent_sql_index_drop(&owned, &token)
            .unwrap()
            .unwrap();
        assert!(!ticket.snapshots_drained(&token).unwrap());
        assert!(!db
            .try_mark_paged_concurrent_sql_index_drop_dead(&ticket, &token)
            .unwrap());
        assert!(db.lookup_index("pending", &[IndexValue::from(2)]).is_err());
        assert!(db
            .reclaim_paged_concurrent_sql_index_drop_step(&owned, &token)
            .is_err());
        let state = db
            .paged_concurrent_index_catalog_state("pending")
            .unwrap()
            .unwrap();
        assert!(state.ready && !state.valid && state.live);
        db.insert("items", row("before_crash", 7)).unwrap();
        assert!(private_entry(&db, &owned, "before_crash", 7));
        let legacy =
            load_fts_generation_catalog(&root.path().join(DEFAULT_FTS_GENERATION_CATALOG)).unwrap();
        assert!(!legacy.indexes.contains_key("pending"));
        assert_eq!(
            legacy.indexes.get("unrelated").map(String::as_str),
            Some("unrelated_generation")
        );
        // Interrupted clients release their detached snapshots and ticket.
        drop(old_page);
        drop(ticket);
        drop(db);

        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "db::paged_concurrent_index::drop::tests::drop_invalid_child_commit",
                "--nocapture",
            ])
            .current_dir(root.path())
            .env("BICDB_TEST_PRIVATE_DROP_ROOT", root.path())
            .env("BICDB_TEST_CRASH_AT", "commit.after_txlog_durable")
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("entering drop-invalid commit"), "{stderr}");
        assert!(
            !stderr.contains("missed drop-invalid commit crash cut"),
            "{stderr}"
        );
        assert!(!output.status.success(), "{stderr}");
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(output.status.signal(), Some(libc::SIGABRT), "{stderr}");
        }

        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        assert!(private_entry(&db, &owned, "before_crash", 7));
        assert!(!private_entry(&db, &owned, "deleted", 1));
        assert!(!private_entry(&db, &owned, "updated", 2));
        assert!(private_entry(&db, &owned, "updated", 3));
        assert!(private_entry(&db, &owned, "inserted", 4));
        let cause = db
            .resolve_paged_concurrent_sql_index("public", "pending")
            .unwrap()
            .unwrap();
        assert_eq!(cause.run_id, owned.run_id);
        assert!(cause.state.ready && !cause.state.valid && cause.state.live);
        let ticket = db
            .prepare_paged_concurrent_sql_index_drop(&owned, &token)
            .unwrap()
            .unwrap();
        assert!(ticket.snapshots_drained(&token).unwrap());
        assert!(db
            .try_mark_paged_concurrent_sql_index_drop_dead(&ticket, &token)
            .unwrap());
        drop(ticket);
        drop(db);

        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        let dead = db
            .resolve_paged_concurrent_sql_index("public", "pending")
            .unwrap()
            .unwrap();
        assert_eq!(dead.run_id, owned.run_id);
        assert!(!dead.state.ready && !dead.state.valid && !dead.state.live);
        assert!(db.create_index(definition("pending")).is_err());
        assert_eq!(
            db.paged_concurrent_sql_index_oids().unwrap(),
            vec![dead.identity.index_oid]
        );
        db.insert("items", row("updated", 8)).unwrap();
        assert!(!private_entry(&db, &owned, "updated", 8));
        assert!(private_entry(&db, &owned, "updated", 3));
        assert!(!db
            .reclaim_paged_concurrent_sql_index_drop_step(&owned, &token)
            .unwrap());
        drop(db);

        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        assert!(db
            .reclaim_paged_concurrent_sql_index_drop_step(&owned, &token)
            .unwrap());
        assert!(!private_entry(&db, &owned, "updated", 3));
        assert!(db
            .resolve_paged_concurrent_sql_index("public", "pending")
            .unwrap()
            .is_none());
        assert!(db.paged_concurrent_sql_index_oids().unwrap().is_empty());
        let next = db
            .reserve_paged_concurrent_sql_index(definition("pending"), dead.identity)
            .unwrap();
        assert_ne!(next.run_id, owned.run_id);
        assert_ne!(next.physical_index, owned.physical_index);
        assert!(db
            .reclaim_paged_concurrent_sql_index_drop_step(&owned, &token)
            .is_err());
    }

    #[test]
    #[ignore = "subprocess crash fixture"]
    fn drop_invalid_child_commit() {
        let root = std::env::var_os("BICDB_TEST_PRIVATE_DROP_ROOT").unwrap();
        let db = BicDb::open_with_config(Path::new(&root), config()).unwrap();
        let mut tx = db.begin_transaction().unwrap();
        stage_ready_mutations(&mut tx);
        eprintln!("entering drop-invalid commit");
        let _ = db.commit_buffered_transaction(&mut tx);
        panic!("missed drop-invalid commit crash cut");
    }

    #[test]
    fn failed_invalidation_reopens_serving_after_legacy_scrub() {
        let root = tempfile::tempdir().unwrap();
        let owned = seed_published(root.path());
        let token = CancellationToken::uncancelable();
        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        let fault =
            bicdb_page::test_faults::arm_io_failure("index_catalog.rename", root.path(), 1, false);
        assert!(matches!(
            db.prepare_paged_concurrent_sql_index_drop(&owned, &token),
            Err(BicDbError::WriteFailed { site, .. }) if site == "index_catalog.rename"
        ));
        assert!(db.indexes.contains_key("pending"));
        assert_eq!(
            db.btree_bindings.lock().get("pending"),
            Some(&owned.physical_index)
        );
        assert!(db.owned_reservation(&owned).unwrap().phase.is_published());
        drop(fault);
        drop(db);
        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        assert_eq!(
            db.lookup_index("pending", &[IndexValue::from(2)]).unwrap(),
            vec!["updated".to_string()]
        );
        let state = db
            .paged_concurrent_index_catalog_state("pending")
            .unwrap()
            .unwrap();
        assert!(state.ready && state.valid && state.live);
        let ticket = db
            .prepare_paged_concurrent_sql_index_drop(&owned, &token)
            .unwrap()
            .unwrap();
        assert!(db
            .try_mark_paged_concurrent_sql_index_drop_dead(&ticket, &token)
            .unwrap());
    }
}
