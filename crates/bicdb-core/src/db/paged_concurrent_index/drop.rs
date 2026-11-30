//! Concurrent retirement of a previously published SQL-owned generation.
//! Catalog invalidation, writer retirement and physical reclamation are
//! separately restartable. The SQL dispatcher remains outside this module.
use super::super::fts_build::read_paged_btree_state_file;
use super::*;
use crate::paged_collection::PagedRecords;
use sha2::{Digest, Sha256};

const SQL_SCHEMA_COLLECTION: &str = "__bicdb_pg_schema";

struct OrdinaryDropGeneration {
    physical: String,
    promote_binding: bool,
    legacy_alias: Option<String>,
    completed_build: Option<PathBuf>,
}

fn ordinary_drop_catalog_index(
    record: &Record,
    definition: &IndexDefinition,
    identity: &PagedConcurrentSqlIndexIdentity,
) -> Result<Option<[u8; 32]>> {
    let invalid = || {
        BicDbError::Index("ordinary concurrent index drop lost its exact SQL table catalog".into())
    };
    let metadata = record.metadata.as_object().ok_or_else(invalid)?;
    let namespace = match metadata.get("schema_name") {
        None => "public",
        Some(value) => match value.as_str().ok_or_else(invalid)? {
            "" => "public",
            namespace => namespace,
        },
    };
    if record.id != definition.collection
        || metadata.get("name").and_then(serde_json::Value::as_str)
            != Some(definition.collection.as_str())
        || namespace != identity.schema_name
    {
        return Err(invalid());
    }
    // Older SQL schemas derived this OID from the namespace/name at load time.
    // The durable heap identity is checked independently by the caller.
    if let Some(row_oid) = metadata
        .get("row_type_oid")
        .filter(|value| !value.is_null())
    {
        let row_oid = row_oid
            .as_u64()
            .and_then(|oid| u32::try_from(oid).ok())
            .ok_or_else(invalid)?;
        if row_oid ^ 0x4000_0000 != identity.table_oid {
            return Err(invalid());
        }
    }
    let indexes = metadata
        .get("indexes")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(invalid)?;
    let mut found = None;
    for index in indexes {
        let name = index
            .get("name")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(invalid)?;
        if name == identity.index_name {
            if found.is_some() {
                return Err(invalid());
            }
            found = Some(Sha256::digest(serde_json::to_vec(index)?).into());
        }
    }
    Ok(found)
}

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

    /// Transfer an existing direct or published V2 SQL index to the DROP lifecycle.
    /// SQL must bind the exact ordinary catalog row, verify its eligibility
    /// and authorize the operation under exclusive catalog admission before
    /// passing its digest. This operation does not delete that SQL row.
    #[doc(hidden)]
    pub fn adopt_paged_ordinary_sql_index_for_concurrent_drop(
        &mut self,
        definition: &IndexDefinition,
        identity: PagedConcurrentSqlIndexIdentity,
        catalog_digest: [u8; 32],
        cancellation: &CancellationToken,
    ) -> Result<(Reservation, ConcurrentDrop)> {
        cancellation.check()?;
        self.ensure_writable("adopt ordinary SQL index for concurrent drop")?;
        self.require_standalone_concurrent_drop()?;
        if !self.config.load_secondary_indexes {
            return Err(BicDbError::Unsupported(
                "ordinary concurrent index drop requires the executable index catalog".into(),
            ));
        }
        validate_ordinary_drop_definition(definition)?;
        identity.validate()?;
        if catalog_digest == [0; 32] {
            return Err(BicDbError::Index(
                "ordinary concurrent index drop requires its exact SQL catalog digest".into(),
            ));
        }

        let name = &definition.name;
        self.require_unreserved_paged_index_name(name)?;
        self.validate_secure_index_definition(definition)?;
        if self.has_concurrent_index_baseline(Some(&definition.collection))
            || self
                .paged_concurrent_index_reservations
                .values()
                .any(|owner| {
                    owner.sql_identity.as_ref().is_some_and(|existing| {
                        existing.index_oid == identity.index_oid
                            || (existing.schema_name == identity.schema_name
                                && existing.index_name == identity.index_name)
                    })
                })
        {
            return Err(BicDbError::Index(
                "ordinary concurrent index drop conflicts with an existing owner".into(),
            ));
        }
        let paged = self
            .paged_records
            .as_ref()
            .ok_or_else(|| {
                BicDbError::Unsupported(
                    "ordinary concurrent index drop requires ServerPaged storage".into(),
                )
            })?
            .clone();
        let collection = &definition.collection;
        let backing_id = self.local_namespace_identity(collection)?.ok_or_else(|| {
            BicDbError::Unsupported(
                "ordinary concurrent index drop requires a durable heap backing identity".into(),
            )
        })?;
        let physical_collection = paged.physical_collection(collection).into_owned();
        {
            let state = self.collection_state(collection)?;
            let meta = &state.meta;
            if meta.renamed_from.is_some() || meta.storage() != physical_collection.as_str() {
                return Err(BicDbError::Index(
                    "ordinary concurrent index drop heap backing changed".into(),
                ));
            }
        }

        let _cut = self.serializable_commit_admission.write();
        let after_commit_seq = self.close_concurrent_drop_commit_prefix()?;
        if self.committed_ordinary_drop_catalog_index(definition, &identity)?
            != Some(catalog_digest)
        {
            return Err(BicDbError::Index(
                "ordinary concurrent index drop could not verify its exact SQL catalog row".into(),
            ));
        }
        let generation = self.ordinary_drop_generation(&paged, definition, cancellation)?;
        format::enable_paged_ordinary_index_concurrent_drop(&self.path, &self.durability)?;
        self.prepare_ordinary_drop_generation(name, &generation)?;
        let page_snapshot_xmax = self.concurrent_drop_page_cut(cancellation)?;
        let reservation = Reservation {
            version: VERSION,
            run_id: Uuid::now_v7(),
            definition: definition.clone(),
            backing_id,
            physical_collection,
            physical_index: generation.physical,
            entry_format: IndexEntryFormat::V2,
            reindex_run_id: None,
            ordinary_drop: Some(OrdinaryIndexDropOrigin { catalog_digest }),
            sql_identity: Some(identity),
            phase: Phase::DropInvalid {
                after_commit_seq,
                page_snapshot_xmax,
            },
        };
        reservation.validate()?;
        cancellation.check()?;

        // The catalog cut ends ordinary planner access and enrolls the
        // same physical namespace for future writers and replay together.
        let serving = self.indexes.remove(name).expect("validated ordinary index");
        let previous_binding = self.btree_bindings.lock().remove(name);
        self.paged_concurrent_index_reservations
            .insert(name.clone(), reservation.clone());
        if let Err(error) = self.persist_index_catalog() {
            self.paged_concurrent_index_reservations.remove(name);
            self.indexes.insert(name.clone(), serving);
            if let Some(binding) = previous_binding {
                self.btree_bindings.lock().insert(name.clone(), binding);
            }
            return Err(error);
        }
        if reservation.physical_index != *name {
            self.fts_generations.lock().indexes.remove(name);
            paged.remove_index_alias(name);
        }
        self.index_generation.fetch_add(1, AtomicOrdering::Relaxed);
        self.schema_compatibility.invalidate();
        let ticket = ConcurrentDrop {
            reservation: reservation.clone(),
            db_open_id: self.instance_id(),
            active_snapshots: self.active_snapshots.clone(),
            paged,
            after_commit_seq,
            page_snapshot_xmax,
        };
        Ok((reservation, ticket))
    }

    fn ordinary_drop_generation(
        &self,
        paged: &PagedRecords,
        definition: &IndexDefinition,
        cancellation: &CancellationToken,
    ) -> Result<OrdinaryDropGeneration> {
        let unavailable = || {
            BicDbError::Unsupported(
                "ordinary concurrent index drop requires an exact published V2 B-tree without pending maintenance"
                    .into(),
            )
        };
        let name = &definition.name;
        let physical = paged.resolve_index_name(name);
        let aliased = physical != *name;
        if aliased {
            self.require_unreserved_paged_index_name(&physical)?;
        }
        let build_path = self.paged_btree_build_path(name);
        let completed = if build_path.try_exists()? {
            let bytes =
                read_paged_btree_state_file(&build_path, MAX_PAGED_BTREE_BUILD_STATE_BYTES)?;
            let build: PagedBTreeBuildState = serde_json::from_slice(&bytes)?;
            build.validate()?;
            if !aliased
                || build.format_version != PAGED_BTREE_BUILD_FORMAT_VERSION
                || build.phase != PagedBTreeBuildPhase::Complete
                || build.definition != *definition
                || build.expected_entries != build.verified_entries
                || build.expected_entries != build.physical_entries
            {
                return Err(unavailable());
            }
            Some(build.physical_name)
        } else {
            None
        };
        let retired = completed.as_deref().filter(|old| *old != physical.as_str());
        let claims = |candidate: &str| {
            candidate.eq_ignore_ascii_case(name)
                || candidate.eq_ignore_ascii_case(&physical)
                || retired.is_some_and(|old| candidate.eq_ignore_ascii_case(old))
        };
        let conflicting_alias = |(logical, target): (&String, &String)| {
            (claims(logical) || claims(target))
                && !(aliased && logical == name && target == &physical)
        };
        let durable_legacy =
            load_fts_generation_catalog(&self.path.join(DEFAULT_FTS_GENERATION_CATALOG))?;
        let legacy_alias = durable_legacy.indexes.get(name);
        let bindings = self.btree_bindings.lock();
        let authoritative = bindings.get(name) == Some(&physical);
        let live_aliases = self.fts_generations.lock();
        if !ordinary_drop_physical_name(name, &physical)
            || !self.indexes.get(name).is_some_and(|index| {
                let index = index.read();
                index.definition == *definition
                    && !index.full_text_build_incomplete
                    && (!aliased || index.paged_read_through)
            })
            || self.indexes.keys().any(|other| {
                other != name && (claims(other) || claims(&paged.resolve_index_name(other)))
            })
            || paged.raw_row_capability_issued()
            || paged.resolve_index_name(&physical) != physical
            || paged.entry_format_cached(&physical)? != IndexEntryFormat::V2
            || bindings.iter().any(conflicting_alias)
            || live_aliases.indexes.iter().any(conflicting_alias)
            || durable_legacy.indexes.iter().any(|(logical, target)| {
                conflicting_alias((logical, target))
                    && !(logical == name && retired == Some(target.as_str()))
            })
            || (aliased && live_aliases.indexes.get(name) != Some(&physical))
            || (aliased && !authoritative && durable_legacy.indexes.get(name) != Some(&physical))
            || (aliased && !authoritative && completed.as_deref() != Some(physical.as_str()))
        {
            return Err(unavailable());
        }
        drop(live_aliases);
        drop(bindings);

        for candidate in std::iter::once(name.as_str())
            .chain(aliased.then_some(physical.as_str()))
            .chain(retired)
        {
            if self.paged_btree_reindex_path(candidate).try_exists()?
                || (candidate != name.as_str()
                    && self.paged_btree_build_path(candidate).try_exists()?)
                || crate::fts_build::FtsBuildWorkspace::inspect_existing(
                    &self.path.join(DEFAULT_FTS_BUILD_DIR),
                    candidate,
                )?
                .is_some()
            {
                return Err(unavailable());
            }
        }
        if let Some(retired) = retired {
            self.require_unreserved_paged_index_name(retired)?;
            let snapshot = paged.latest_snapshot();
            // The old completed receipt names the same definition. Only an
            // authoritative successor can make it obsolete. The REINDEX
            // journal and other dependents were excluded above, and all
            // retired bytes must be absent in the latest committed view.
            if !authoritative
                || paged.resolve_index_name(retired) != retired
                || paged.fts_segments_root().join(retired).try_exists()?
                || paged.has_physical_index_entry_format(&snapshot, retired)?
                || paged.has_visible_physical_index_keys(&snapshot, retired, cancellation)?
            {
                return Err(unavailable());
            }
        }
        Ok(OrdinaryDropGeneration {
            physical,
            promote_binding: aliased && !authoritative,
            legacy_alias: legacy_alias.cloned(),
            completed_build: completed.is_some().then_some(build_path),
        })
    }

    fn prepare_ordinary_drop_generation(
        &self,
        name: &str,
        generation: &OrdinaryDropGeneration,
    ) -> Result<()> {
        if generation.physical == name {
            return Ok(());
        }
        if generation.promote_binding {
            // Reopen must retain the live generation even after its legacy
            // alias is gone. Persist the unchanged binding before scrubbing.
            self.btree_bindings
                .lock()
                .insert(name.to_owned(), generation.physical.clone());
            if let Err(error) = self.persist_index_catalog() {
                self.btree_bindings.lock().remove(name);
                return Err(error);
            }
        }
        if let Some(legacy) = &generation.legacy_alias {
            // When REINDEX left a stale alias, keep its checkpoint proof
            // until that obsolete mapping is durably gone.
            self.scrub_managed_index_legacy_alias(
                name,
                legacy,
                "ordinary_concurrent_index_drop.legacy_alias",
            )?;
        }
        if let Some(path) = &generation.completed_build {
            // This is the matching completed receipt only. Its page keys
            // either belong to the authoritative live generation or have
            // already been retired by its verified REINDEX successor.
            fs::remove_file(path)?;
            storage::sync_parent_directory(path)?;
        }
        Ok(())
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
        let page_snapshot_xmax = self.concurrent_drop_page_cut(cancellation)?;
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

    fn concurrent_drop_page_cut(
        &self,
        cancellation: &CancellationToken,
    ) -> Result<bicdb_page::Xid> {
        self.in_paged_transaction(|_, _| cancellation.check())?
            .and_then(|xid| xid.checked_add(1))
            .ok_or_else(|| {
                BicDbError::Index("SQL concurrent index drop page cut is unavailable".into())
            })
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
        if dead.ordinary_drop.is_some() {
            return Err(BicDbError::Unsupported(
                "adopted ordinary index must retain its SQL catalog tombstone".into(),
            ));
        }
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
    /// Reclaim one bounded batch of an adopted ordinary index's keys. An
    /// empty result retains the durable tombstone until SQL has removed its
    /// original IndexSchema row. This is only physical reclamation.
    #[doc(hidden)]
    pub fn reclaim_paged_ordinary_sql_index_drop_step(
        &mut self,
        reservation: &Reservation,
        cancellation: &CancellationToken,
    ) -> Result<bool> {
        cancellation.check()?;
        self.ensure_writable("reclaim adopted ordinary SQL index keys")?;
        self.require_standalone_concurrent_drop()?;
        self.require_current_paged_concurrent_index(reservation)?;
        let dead = self.owned_reservation(reservation)?;
        if dead.ordinary_drop.is_none() || !matches!(dead.phase, Phase::DropDead { .. }) {
            return Err(BicDbError::Index(
                "ordinary concurrent index reclamation requires its durable dead origin".into(),
            ));
        }
        if !self.remove_private_index_generation_batch(dead, cancellation)? {
            return Ok(false);
        }
        cancellation.check()?;
        let paged = self.paged_records.as_ref().expect("validated page store");
        let physical = dead.effective_physical_index();
        self.remove_raw_prefix(paged, &crate::paged_collection::entry_format_key(&physical))?;
        paged.forget_physical_index_entry_format(&physical);
        Ok(true)
    }

    fn committed_ordinary_drop_catalog_index(
        &self,
        definition: &IndexDefinition,
        identity: &PagedConcurrentSqlIndexIdentity,
    ) -> Result<Option<[u8; 32]>> {
        let record = self
            .get(SQL_SCHEMA_COLLECTION, &definition.collection)?
            .ok_or_else(|| {
                BicDbError::Index(
                    "ordinary concurrent index drop cannot read its SQL table catalog".into(),
                )
            })?;
        ordinary_drop_catalog_index(&record, definition, identity)
    }

    /// Release an adopted index's exact name and OID after its physical
    /// namespace is empty and its original SQL catalog name is durably gone.
    /// A failure leaves the same tombstone available for a fresh retry.
    #[doc(hidden)]
    pub fn finish_paged_ordinary_sql_index_drop(
        &mut self,
        reservation: &Reservation,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        cancellation.check()?;
        self.ensure_writable("release adopted ordinary SQL index tombstone")?;
        self.require_standalone_concurrent_drop()?;
        self.require_current_paged_concurrent_index(reservation)?;
        let dead = self.owned_reservation(reservation)?.clone();
        let identity = dead
            .ordinary_sql_drop_identity()
            .filter(|_| matches!(dead.phase, Phase::DropDead { .. }))
            .ok_or_else(|| {
                BicDbError::Index(
                    "ordinary concurrent index release requires its durable dead origin".into(),
                )
            })?;

        // Recheck committed page state and the SQL row under the same write
        // fence as durable release. SQL's cache is never consulted here.
        let _cut = self.serializable_commit_admission.write();
        self.close_concurrent_drop_commit_prefix()?;
        self.require_private_baseline_namespace(&dead)?;
        let paged = self.paged_records.as_ref().expect("validated page store");
        let snapshot = paged.latest_snapshot();
        let physical = dead.effective_physical_index();
        let max_bytes = paged.page_only_batch_bytes();
        if !paged
            .scan_physical_index_batch_after_raw(&snapshot, &physical, None, 1, max_bytes)?
            .is_empty()
            || paged.has_physical_index_entry_format(&snapshot, &physical)?
        {
            return Err(BicDbError::Index(
                "ordinary concurrent index release requires complete physical reclamation".into(),
            ));
        }
        if self
            .committed_ordinary_drop_catalog_index(&dead.definition, identity)?
            .is_some()
        {
            return Err(BicDbError::Index(
                "ordinary concurrent index release requires its SQL catalog name to be removed"
                    .into(),
            ));
        }
        cancellation.check()?;
        let name = dead.definition.name.clone();
        self.paged_concurrent_index_reservations.remove(&name);
        if let Err(error) = self.persist_index_catalog() {
            self.paged_concurrent_index_reservations.insert(name, dead);
            return Err(error);
        }
        self.index_generation.fetch_add(1, AtomicOrdering::Relaxed);
        self.schema_compatibility.invalidate();
        Ok(())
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

    fn ordinary_catalog_index() -> serde_json::Value {
        serde_json::json!({
            "name": "ordinary",
            "expression": "value",
            "source_expressions": ["value"],
            "access_method": "btree",
        })
    }

    fn save_ordinary_catalog(db: &mut BicDb, indexes: Vec<serde_json::Value>) {
        let record = Record::new("items").with_metadata(serde_json::json!({
            "name": "items",
            "schema_name": "public",
            "row_type_oid": 33_009_u32 ^ 0x4000_0000,
            "indexes": indexes,
        }));
        let mut tx = db.begin_transaction().unwrap();
        tx.batch_insert(SQL_SCHEMA_COLLECTION, [record]).unwrap();
        tx.commit().unwrap();
    }

    type OrdinaryFixture = (
        BicDb,
        IndexDefinition,
        PagedConcurrentSqlIndexIdentity,
        [u8; 32],
    );

    fn ordinary_heap_fixture(root: &Path) -> OrdinaryFixture {
        let mut db = BicDb::open_with_config(root, config()).unwrap();
        db.activate_local_namespace_identity_v1().unwrap();
        db.create_collection("items").unwrap();
        db.create_collection(SQL_SCHEMA_COLLECTION).unwrap();
        let catalog_index = ordinary_catalog_index();
        let digest = Sha256::digest(serde_json::to_vec(&catalog_index).unwrap()).into();
        save_ordinary_catalog(&mut db, vec![catalog_index]);
        let identity = PagedConcurrentSqlIndexIdentity {
            schema_name: "public".into(),
            index_name: "ordinary".into(),
            index_oid: 1_000_012,
            table_oid: 33_009,
        };
        (db, definition("ordinary"), identity, digest)
    }

    fn ordinary_fixture(root: &Path) -> OrdinaryFixture {
        let (mut db, definition, identity, digest) = ordinary_heap_fixture(root);
        db.create_empty_btree_index(definition.clone()).unwrap();
        // Keep the fixture direct V2 even when the test environment opted
        // into V3 creation. There are no index keys to re-encode yet.
        db.in_paged_transaction(|paged, xid| {
            paged.set_index_entry_format(xid, "ordinary", "items", IndexEntryFormat::V2)
        })
        .unwrap();
        db.insert("items", row("updated", 2)).unwrap();
        assert_eq!(
            db.lookup_index("ordinary", &[IndexValue::from(2)]).unwrap(),
            vec!["updated"],
        );
        assert!(!db.btree_bindings.lock().contains_key("ordinary"));
        (db, definition, identity, digest)
    }

    fn ordinary_online_fixture(root: &Path) -> (OrdinaryFixture, String) {
        let (mut db, definition, identity, digest) = ordinary_heap_fixture(root);
        db.insert("items", row("updated", 2)).unwrap();
        // Select V2 before the first scan, then use the ordinary online CREATE
        // driver even in a V3-opted-in test environment.
        let limits = db.paged_btree_build_limits();
        let build = db
            .begin_paged_btree_build(definition.clone(), limits, 0)
            .unwrap();
        db.in_paged_transaction(|paged, xid| {
            paged.set_index_entry_format(xid, &build.physical_name, "items", IndexEntryFormat::V2)
        })
        .unwrap();
        db.create_index(definition.clone()).unwrap();
        let paged = db.paged_records.as_ref().unwrap();
        assert_eq!(paged.resolve_index_name("ordinary"), build.physical_name);
        assert!(!db.btree_bindings.lock().contains_key("ordinary"));
        assert_eq!(
            db.load_paged_btree_build("ordinary", limits).unwrap().phase,
            PagedBTreeBuildPhase::Complete
        );
        ((db, definition, identity, digest), build.physical_name)
    }

    #[test]
    fn ordinary_online_drop_retires_the_published_physical_generation() {
        let root = tempfile::tempdir().unwrap();
        let ((mut db, definition, identity, digest), physical) =
            ordinary_online_fixture(root.path());
        let paged = db.paged_records.as_ref().unwrap().clone();
        let token = CancellationToken::uncancelable();
        let limits = db.paged_btree_build_limits();
        let complete = db.load_paged_btree_build("ordinary", limits).unwrap();
        let mut incomplete = complete.clone();
        incomplete.phase = PagedBTreeBuildPhase::VerifyingRows;
        incomplete.refresh_checksum().unwrap();
        db.save_paged_btree_build(&incomplete).unwrap();
        assert!(db
            .adopt_paged_ordinary_sql_index_for_concurrent_drop(
                &definition,
                identity.clone(),
                digest,
                &token,
            )
            .is_err());
        db.save_paged_btree_build(&complete).unwrap();

        let (old_snapshot, old_generation, _) = paged.pin_index_read("ordinary", "items");
        assert_eq!(old_generation, physical);
        let (owner, ticket) = db
            .adopt_paged_ordinary_sql_index_for_concurrent_drop(
                &definition,
                identity,
                digest,
                &token,
            )
            .unwrap();
        assert_eq!(owner.physical_index, physical);
        assert_eq!(paged.resolve_index_name("ordinary"), "ordinary");
        assert!(!db.paged_btree_build_path("ordinary").exists());
        assert!(db.index_definitions().is_empty());
        assert!(!ticket.snapshots_drained(&token).unwrap());
        assert!(!db
            .try_mark_paged_concurrent_sql_index_drop_dead(&ticket, &token)
            .unwrap());
        db.insert("items", row("updated", 3)).unwrap();
        assert!(!private_entry(&db, &owner, "updated", 2));
        assert!(private_entry(&db, &owner, "updated", 3));
        assert!(paged
            .get_index_entry(
                old_snapshot.snapshot(),
                &old_generation,
                &encode_index_key(&[IndexValue::from(2)]),
                "updated",
            )
            .unwrap()
            .is_some());
        drop(old_snapshot);
        drop(ticket);
        drop(paged);
        drop(db);

        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        let observed = db
            .resolve_paged_concurrent_sql_index("public", "ordinary")
            .unwrap()
            .unwrap();
        let reopened = db
            .verify_paged_concurrent_sql_index_drop_owner(&observed)
            .unwrap();
        assert!(reopened.same_run(&owner));
        assert!(private_entry(&db, &reopened, "updated", 3));
        let ticket = db
            .prepare_paged_concurrent_sql_index_drop(&reopened, &token)
            .unwrap()
            .unwrap();
        assert!(db
            .try_mark_paged_concurrent_sql_index_drop_dead(&ticket, &token)
            .unwrap());
        while !db
            .reclaim_paged_ordinary_sql_index_drop_step(&reopened, &token)
            .unwrap()
        {}
        assert!(!private_entry(&db, &reopened, "updated", 3));
        save_ordinary_catalog(&mut db, Vec::new());
        db.finish_paged_ordinary_sql_index_drop(&reopened, &token)
            .unwrap();
        db.create_index(definition).unwrap();
        assert_eq!(
            db.lookup_index("ordinary", &[IndexValue::from(3)]).unwrap(),
            vec!["updated"],
        );
        assert_ne!(
            db.paged_records
                .as_ref()
                .unwrap()
                .resolve_index_name("ordinary"),
            physical,
        );
    }

    #[test]
    fn ordinary_online_drop_keeps_one_exact_binding_through_each_catalog_cut() {
        let root = tempfile::tempdir().unwrap();
        let ((db, definition, identity, _), physical) = ordinary_online_fixture(root.path());
        drop(db);

        for (cut, legacy_present, invalidated) in [
            ("index_catalog.after_dir_sync", true, false),
            (
                "ordinary_concurrent_index_drop.legacy_alias.after_dir_sync",
                false,
                false,
            ),
            ("index_catalog.after_dir_sync", false, true),
        ] {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--ignored",
                    "--exact",
                    "db::paged_concurrent_index::drop::tests::ordinary_online_drop_child",
                    "--nocapture",
                ])
                .current_dir(root.path())
                .env("BICDB_TEST_PRIVATE_DROP_ROOT", root.path())
                .env("BICDB_TEST_CRASH_AT", cut)
                .output()
                .unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(stderr.contains("entering ordinary online drop"), "{stderr}");
            assert!(
                !stderr.contains("missed ordinary online drop crash cut"),
                "{stderr}"
            );
            assert!(!output.status.success(), "{stderr}");
            #[cfg(unix)]
            {
                use std::os::unix::process::ExitStatusExt;
                assert_eq!(output.status.signal(), Some(libc::SIGABRT), "{stderr}");
            }

            let db = BicDb::open_with_config(root.path(), config()).unwrap();
            let legacy =
                load_fts_generation_catalog(&root.path().join(DEFAULT_FTS_GENERATION_CATALOG))
                    .unwrap();
            assert_eq!(
                legacy.indexes.get("ordinary"),
                legacy_present.then_some(&physical),
            );
            let observed = db
                .resolve_paged_concurrent_sql_index("public", "ordinary")
                .unwrap();
            if invalidated {
                let observed = observed.unwrap();
                assert_eq!(observed.identity, identity);
                assert!(observed.state.ready && !observed.state.valid && observed.state.live);
                let current = db
                    .verify_paged_concurrent_sql_index_drop_owner(&observed)
                    .unwrap();
                assert_eq!(current.physical_index, physical);
                assert!(private_entry(&db, &current, "updated", 2));
                assert!(db.index_definitions().is_empty());
                assert!(!db.btree_bindings.lock().contains_key("ordinary"));
            } else {
                assert!(observed.is_none());
                assert_eq!(db.index_definitions(), vec![definition.clone()]);
                assert_eq!(db.btree_bindings.lock().get("ordinary"), Some(&physical));
                assert_eq!(
                    db.lookup_index("ordinary", &[IndexValue::from(2)]).unwrap(),
                    vec!["updated"],
                );
            }
        }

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

        let db = BicDb::open_with_config(root.path(), config()).unwrap();
        let observed = db
            .resolve_paged_concurrent_sql_index("public", "ordinary")
            .unwrap()
            .unwrap();
        let current = db
            .verify_paged_concurrent_sql_index_drop_owner(&observed)
            .unwrap();
        assert_eq!(current.physical_index, physical);
        assert!(!private_entry(&db, &current, "updated", 2));
        assert!(private_entry(&db, &current, "updated", 3));
        assert!(private_entry(&db, &current, "inserted", 4));
    }

    #[test]
    #[ignore = "subprocess crash fixture"]
    fn ordinary_online_drop_child() {
        let root = std::env::var_os("BICDB_TEST_PRIVATE_DROP_ROOT").unwrap();
        let mut db = BicDb::open_with_config(Path::new(&root), config()).unwrap();
        let (definition, identity, digest) = ordinary_drop_test_target(&db);
        eprintln!("entering ordinary online drop");
        let _ = db.adopt_paged_ordinary_sql_index_for_concurrent_drop(
            &definition,
            identity,
            digest,
            &CancellationToken::uncancelable(),
        );
        panic!("missed ordinary online drop crash cut");
    }

    fn ordinary_drop_test_target(
        db: &BicDb,
    ) -> (IndexDefinition, PagedConcurrentSqlIndexIdentity, [u8; 32]) {
        let definition = definition("ordinary");
        let identity = PagedConcurrentSqlIndexIdentity {
            schema_name: "public".into(),
            index_name: "ordinary".into(),
            index_oid: 1_000_012,
            table_oid: 33_009,
        };
        let digest = db
            .committed_ordinary_drop_catalog_index(&definition, &identity)
            .unwrap()
            .unwrap();
        (definition, identity, digest)
    }

    #[test]
    fn ordinary_online_drop_after_reindex_proves_and_scrubs_only_the_old_generation() {
        let root = tempfile::tempdir().unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "db::paged_concurrent_index::drop::tests::ordinary_reindex_seed_child",
                "--nocapture",
            ])
            .current_dir(root.path())
            .env("BICDB_TEST_PRIVATE_DROP_ROOT", root.path())
            .env("BICDB_PAGED_V3_ENTRIES", "0")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );

        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        let (definition, identity, digest) = ordinary_drop_test_target(&db);
        let token = CancellationToken::uncancelable();
        let retired = db
            .load_paged_btree_build("ordinary", db.paged_btree_build_limits())
            .unwrap()
            .physical_name;
        let replacement = db.btree_bindings.lock()["ordinary"].clone();
        assert_ne!(retired, replacement);
        let legacy_path = root.path().join(DEFAULT_FTS_GENERATION_CATALOG);
        let legacy = load_fts_generation_catalog(&legacy_path).unwrap();
        assert_eq!(legacy.indexes.get("ordinary"), Some(&retired));
        assert!(!db.paged_btree_reindex_path("ordinary").exists());
        let mut conflicting = legacy.clone();
        conflicting.indexes.insert("other".into(), retired.clone());
        storage::write_atomic(
            &legacy_path,
            &serde_json::to_vec(&conflicting).unwrap(),
            true,
        )
        .unwrap();
        assert!(db
            .adopt_paged_ordinary_sql_index_for_concurrent_drop(
                &definition,
                identity.clone(),
                digest,
                &token,
            )
            .is_err());
        storage::write_atomic(&legacy_path, &serde_json::to_vec(&legacy).unwrap(), true).unwrap();
        db.in_paged_transaction(|paged, xid| {
            paged.set_index_entry_format(xid, &retired, "items", IndexEntryFormat::V2)
        })
        .unwrap();
        assert!(db
            .adopt_paged_ordinary_sql_index_for_concurrent_drop(
                &definition,
                identity.clone(),
                digest,
                &token,
            )
            .is_err());
        let stale_key = encode_index_key(&[IndexValue::from(9)]);
        db.in_paged_transaction(|paged, xid| {
            assert!(paged.delete_raw(xid, &crate::paged_collection::entry_format_key(&retired))?);
            // A visible key in another index-key family is still a conflict.
            paged.put_index_entry_v2(xid, &retired, &stale_key, 1, "stale", b"")
        })
        .unwrap();
        assert!(db
            .adopt_paged_ordinary_sql_index_for_concurrent_drop(
                &definition,
                identity.clone(),
                digest,
                &token,
            )
            .is_err());
        db.in_paged_transaction(|paged, xid| {
            assert!(paged.delete_index_entry_v2(xid, &retired, &stale_key, 1, "stale")?);
            Ok(())
        })
        .unwrap();
        assert!(db.paged_btree_build_path("ordinary").exists());
        drop(db);

        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "db::paged_concurrent_index::drop::tests::ordinary_online_drop_child",
                "--nocapture",
            ])
            .current_dir(root.path())
            .env("BICDB_TEST_PRIVATE_DROP_ROOT", root.path())
            .env(
                "BICDB_TEST_CRASH_AT",
                "ordinary_concurrent_index_drop.legacy_alias.after_dir_sync",
            )
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("entering ordinary online drop"), "{stderr}");
        assert!(
            !stderr.contains("missed ordinary online drop crash cut"),
            "{stderr}"
        );
        assert!(!output.status.success(), "{stderr}");
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(output.status.signal(), Some(libc::SIGABRT), "{stderr}");
        }

        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        assert!(db.paged_btree_build_path("ordinary").exists());
        assert!(!load_fts_generation_catalog(&legacy_path)
            .unwrap()
            .indexes
            .contains_key("ordinary"));
        assert_eq!(
            db.lookup_index("ordinary", &[IndexValue::from(2)]).unwrap(),
            vec!["updated"],
        );
        let (owner, ticket) = db
            .adopt_paged_ordinary_sql_index_for_concurrent_drop(
                &definition,
                identity,
                digest,
                &token,
            )
            .unwrap();
        assert_eq!(owner.physical_index, replacement);
        assert!(!db.paged_btree_build_path("ordinary").exists());
        db.insert("items", row("updated", 3)).unwrap();
        assert!(private_entry(&db, &owner, "updated", 3));
        assert!(db
            .try_mark_paged_concurrent_sql_index_drop_dead(&ticket, &token)
            .unwrap());
        while !db
            .reclaim_paged_ordinary_sql_index_drop_step(&owner, &token)
            .unwrap()
        {}
        save_ordinary_catalog(&mut db, Vec::new());
        db.finish_paged_ordinary_sql_index_drop(&owner, &token)
            .unwrap();
        assert!(db.paged_concurrent_sql_index_oids().unwrap().is_empty());
    }

    #[test]
    #[ignore = "subprocess V2 fixture"]
    fn ordinary_reindex_seed_child() {
        let root = std::env::var_os("BICDB_TEST_PRIVATE_DROP_ROOT").unwrap();
        let ((mut db, _, _, _), original) = ordinary_online_fixture(Path::new(&root));
        let report = db.rebuild_paged_btree_index("ordinary", None).unwrap();
        assert!(report.verification.valid);
        let paged = db.paged_records.as_ref().unwrap();
        let replacement = paged.resolve_index_name("ordinary");
        assert_ne!(replacement, original);
        assert_eq!(
            paged.entry_format_cached(&replacement).unwrap(),
            IndexEntryFormat::V2
        );
    }

    #[test]
    fn adopted_ordinary_v2_drop_preserves_readers_and_reopens_the_same_writer_namespace() {
        let root = tempfile::tempdir().unwrap();
        let (mut db, definition, identity, digest) = ordinary_fixture(root.path());
        let paged = db.paged_records.as_ref().unwrap().clone();
        let old_page = paged.pin_transaction_snapshot();
        let old_key = encode_index_key(&[IndexValue::from(2)]);
        let token = CancellationToken::uncancelable();
        let (owner, frozen) = db
            .adopt_paged_ordinary_sql_index_for_concurrent_drop(
                &definition,
                identity.clone(),
                digest,
                &token,
            )
            .unwrap();
        assert_eq!(owner.physical_index, "ordinary");
        assert!(db.index_definitions().is_empty());
        assert!(db.lookup_index("ordinary", &[IndexValue::from(2)]).is_err());
        assert!(!frozen.snapshots_drained(&token).unwrap());
        assert!(!db
            .try_mark_paged_concurrent_sql_index_drop_dead(&frozen, &token)
            .unwrap());
        assert!(db
            .finish_paged_ordinary_sql_index_drop(&owner, &token)
            .is_err());
        db.insert("items", row("updated", 3)).unwrap();
        assert!(paged
            .get_index_entry(old_page.snapshot(), "ordinary", &old_key, "updated")
            .unwrap()
            .is_some());
        assert!(!private_entry(&db, &owner, "updated", 2));
        assert!(private_entry(&db, &owner, "updated", 3));
        drop(frozen);
        drop(old_page);
        drop(paged);
        drop(db);

        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        let descriptor = db
            .resolve_paged_concurrent_sql_index("public", "ordinary")
            .unwrap()
            .unwrap();
        assert_eq!(descriptor.identity, identity);
        assert_eq!(descriptor.definition, definition);
        assert_eq!(descriptor.ordinary_catalog_digest(), Some(digest));
        assert!(descriptor.state.ready && !descriptor.state.valid && descriptor.state.live);
        let current = db
            .verify_paged_concurrent_sql_index_drop_owner(&descriptor)
            .unwrap();
        assert!(current.same_run(&owner));
        db.insert("items", row("updated", 4)).unwrap();
        assert!(!private_entry(&db, &owner, "updated", 3));
        assert!(private_entry(&db, &owner, "updated", 4));
        let ticket = db
            .prepare_paged_concurrent_sql_index_drop(&current, &token)
            .unwrap()
            .unwrap();
        assert!(db
            .try_mark_paged_concurrent_sql_index_drop_dead(&ticket, &token)
            .unwrap());
        // Even a correctly committed SQL deletion is insufficient while
        // physical entries still occupy the exact old namespace.
        save_ordinary_catalog(&mut db, Vec::new());
        assert!(matches!(
            db.finish_paged_ordinary_sql_index_drop(&current, &token),
            Err(BicDbError::Index(message)) if message.contains("physical reclamation")
        ));
        save_ordinary_catalog(&mut db, vec![ordinary_catalog_index()]);
        assert!(db
            .reclaim_paged_concurrent_sql_index_drop_step(&current, &token)
            .is_err());
        assert!(!db
            .reclaim_paged_ordinary_sql_index_drop_step(&current, &token)
            .unwrap());
        // All entries are gone, but the dedicated entry-format key
        // has not yet been reclaimed by the strictly empty pass.
        assert!(matches!(
            db.finish_paged_ordinary_sql_index_drop(&current, &token),
            Err(BicDbError::Index(message)) if message.contains("physical reclamation")
        ));
        while !db
            .reclaim_paged_ordinary_sql_index_drop_step(&current, &token)
            .unwrap()
        {}
        assert!(!private_entry(&db, &owner, "updated", 4));
        assert!(db.create_empty_btree_index(definition.clone()).is_err());
        drop(ticket);
        drop(db);

        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        let descriptor = db
            .resolve_paged_concurrent_sql_index("public", "ordinary")
            .unwrap()
            .unwrap();
        assert_eq!(descriptor.identity, identity);
        assert_eq!(descriptor.ordinary_catalog_digest(), Some(digest));
        assert!(!descriptor.state.ready && !descriptor.state.valid && !descriptor.state.live);
        assert_eq!(
            db.paged_concurrent_sql_index_oids().unwrap(),
            vec![identity.index_oid]
        );
        assert!(db
            .reclaim_paged_ordinary_sql_index_drop_step(&current, &token)
            .unwrap());
        assert!(db.create_index(definition.clone()).is_err());
        let mut changed = ordinary_catalog_index();
        changed["expression"] = "different".into();
        save_ordinary_catalog(&mut db, vec![changed]);
        assert!(matches!(
            db.finish_paged_ordinary_sql_index_drop(&current, &token),
            Err(BicDbError::Index(message)) if message.contains("catalog name")
        ));
        let unrelated = serde_json::json!({"name": "unrelated"});
        save_ordinary_catalog(&mut db, vec![unrelated.clone()]);
        assert_eq!(current.ordinary_sql_drop_identity(), Some(&identity));
        db.finish_paged_ordinary_sql_index_drop(&current, &token)
            .unwrap();
        assert_eq!(
            db.get(SQL_SCHEMA_COLLECTION, "items")
                .unwrap()
                .unwrap()
                .metadata["indexes"],
            serde_json::json!([unrelated])
        );
        drop(db);

        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        assert!(db.paged_concurrent_sql_index_oids().unwrap().is_empty());
        db.create_index(definition).unwrap();
        assert!(db
            .finish_paged_ordinary_sql_index_drop(&current, &token)
            .is_err());
        assert_eq!(
            db.lookup_index("ordinary", &[IndexValue::from(4)]).unwrap(),
            vec!["updated"],
        );
    }

    #[test]
    fn failed_ordinary_drop_adoption_reopens_the_old_index_without_a_second_owner() {
        let root = tempfile::tempdir().unwrap();
        let (mut db, definition, identity, digest) = ordinary_fixture(root.path());
        let token = CancellationToken::uncancelable();
        assert!(db
            .adopt_paged_ordinary_sql_index_for_concurrent_drop(
                &definition,
                identity.clone(),
                [7; 32],
                &token,
            )
            .is_err());
        let mut mismatched = definition.clone();
        mismatched.fields = vec![IndexField::MetadataPath(vec!["elsewhere".into()])];
        assert!(db
            .adopt_paged_ordinary_sql_index_for_concurrent_drop(
                &mismatched,
                identity.clone(),
                digest,
                &token,
            )
            .is_err());
        let fault =
            bicdb_page::test_faults::arm_io_failure("index_catalog.rename", root.path(), 1, false);
        assert!(matches!(
            db.adopt_paged_ordinary_sql_index_for_concurrent_drop(
                &definition, identity.clone(), digest, &token,
            ),
            Err(BicDbError::WriteFailed { site, .. }) if site == "index_catalog.rename"
        ));
        assert!(db.indexes.contains_key("ordinary"));
        assert!(!db
            .paged_concurrent_index_reservations
            .contains_key("ordinary"));
        drop(fault);
        drop(db);

        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        assert!(db
            .resolve_paged_concurrent_sql_index("public", "ordinary")
            .unwrap()
            .is_none());
        assert_eq!(db.index_definitions(), vec![definition.clone()]);
        assert_eq!(
            db.lookup_index("ordinary", &[IndexValue::from(2)]).unwrap(),
            vec!["updated"],
        );
        let (owner, _) = db
            .adopt_paged_ordinary_sql_index_for_concurrent_drop(
                &definition,
                identity,
                digest,
                &token,
            )
            .unwrap();
        assert!(private_entry(&db, &owner, "updated", 2));
    }

    #[test]
    fn ordinary_drop_finish_recovers_the_correct_owner_across_catalog_crash_cuts() {
        let root = tempfile::tempdir().unwrap();
        let (mut db, definition, identity, digest) = ordinary_fixture(root.path());
        let token = CancellationToken::uncancelable();
        let (owner, ticket) = db
            .adopt_paged_ordinary_sql_index_for_concurrent_drop(
                &definition,
                identity,
                digest,
                &token,
            )
            .unwrap();
        assert!(db
            .try_mark_paged_concurrent_sql_index_drop_dead(&ticket, &token)
            .unwrap());
        while !db
            .reclaim_paged_ordinary_sql_index_drop_step(&owner, &token)
            .unwrap()
        {}
        save_ordinary_catalog(&mut db, Vec::new());
        drop(ticket);
        drop(db);

        for (cut, released) in [
            ("index_catalog.after_sync", false),
            ("index_catalog.after_dir_sync", true),
        ] {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--ignored",
                    "--exact",
                    "db::paged_concurrent_index::drop::tests::ordinary_drop_finish_child",
                    "--nocapture",
                ])
                .current_dir(root.path())
                .env("BICDB_TEST_PRIVATE_DROP_ROOT", root.path())
                .env("BICDB_TEST_CRASH_AT", cut)
                .output()
                .unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                stderr.contains("entering ordinary drop release"),
                "{stderr}"
            );
            assert!(
                !stderr.contains("missed ordinary drop release crash cut"),
                "{stderr}"
            );
            assert!(!output.status.success(), "{stderr}");
            #[cfg(unix)]
            {
                use std::os::unix::process::ExitStatusExt;
                assert_eq!(output.status.signal(), Some(libc::SIGABRT), "{stderr}");
            }

            let db = BicDb::open_with_config(root.path(), config()).unwrap();
            assert_eq!(
                db.get(SQL_SCHEMA_COLLECTION, "items")
                    .unwrap()
                    .unwrap()
                    .metadata["indexes"],
                serde_json::json!([])
            );
            let observed = db
                .resolve_paged_concurrent_sql_index("public", "ordinary")
                .unwrap();
            if released {
                assert!(observed.is_none());
            } else {
                let observed = observed.unwrap();
                assert!(!observed.state.ready && !observed.state.valid && !observed.state.live);
                assert!(db
                    .verify_paged_concurrent_sql_index_drop_owner(&observed)
                    .unwrap()
                    .same_run(&owner));
            }
        }
    }

    #[test]
    #[ignore = "subprocess crash fixture"]
    fn ordinary_drop_finish_child() {
        let root = std::env::var_os("BICDB_TEST_PRIVATE_DROP_ROOT").unwrap();
        let mut db = BicDb::open_with_config(Path::new(&root), config()).unwrap();
        let observed = db
            .resolve_paged_concurrent_sql_index("public", "ordinary")
            .unwrap()
            .unwrap();
        let owner = db
            .verify_paged_concurrent_sql_index_drop_owner(&observed)
            .unwrap();
        eprintln!("entering ordinary drop release");
        let _ = db.finish_paged_ordinary_sql_index_drop(&owner, &CancellationToken::uncancelable());
        panic!("missed ordinary drop release crash cut");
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
