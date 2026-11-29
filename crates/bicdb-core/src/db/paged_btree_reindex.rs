//! Same-name physical replacement for an ordinary paged B-tree rebuild.
use super::fts_build::{new_paged_btree_build_state, read_paged_btree_state_file};
use super::*;
use crate::paged_collection::{IndexEntryFormat, PagedRecords};

/// A retained retirement obligation. The authoritative index catalog decides
/// which side of the swap is live. A retry always verifies a fresh rebuild,
/// and never resumes a partial scan against a different heap snapshot.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PagedBTreeReindexJournal {
    definition: IndexDefinition,
    physical_collection: String,
    previous: String,
    replacement_id: Uuid,
    checksum_sha256: String,
}

impl PagedBTreeReindexJournal {
    fn replacement(&self) -> String {
        format!("{}.__btree.{}", self.definition.name, self.replacement_id)
    }

    fn checksum(&self) -> Result<String> {
        let mut value = self.clone();
        value.checksum_sha256.clear();
        Ok(hex::encode(sha2::Sha256::digest(serde_json::to_vec(
            &value,
        )?)))
    }

    fn validate(&self, name: &str) -> Result<()> {
        if self.definition.name != name
            || self.definition.kind != IndexKind::BTree
            || self.definition.exclusion.is_some()
            || self.previous.is_empty()
            || self.physical_collection.is_empty()
            || self.replacement_id.is_nil()
            || self.previous == self.replacement()
            || self.checksum_sha256 != self.checksum()?
        {
            return Err(BicDbError::Index(
                "paged B-tree REINDEX journal identity or checksum changed".into(),
            ));
        }
        Ok(())
    }
}

impl BicDb {
    /// Rebuild a locally owned, ordinary ServerPaged B-tree in a bounded
    /// private generation. The caller must hold exclusive catalog access.
    /// The optional SQL owner may pin a snapshot but must hold no row locks.
    pub fn rebuild_paged_btree_index(
        &mut self,
        name: &str,
        owner: Option<TransactionId>,
    ) -> Result<IndexMaintenanceReport> {
        self.ensure_writable("reindex paged B-tree")?;
        self.ensure_no_other_pending_transactions(owner)?;
        let paged = self.paged_records.as_ref().cloned().ok_or_else(|| {
            BicDbError::Unsupported("paged B-tree REINDEX requires server_paged storage".into())
        })?;
        if paged.raw_row_capability_issued() {
            return Err(BicDbError::Unsupported(
                "paged B-tree REINDEX requires exclusive ownership of heap writes".into(),
            ));
        }
        let definition = self.paged_btree_reindex_definition(name)?;
        self.validate_secure_index_definition(&definition)?;
        self.ensure_paged_btree_build_directory()?;
        let interrupted_previous = self.cleanup_paged_btree_reindex(name)?;
        let limits = self.paged_btree_build_limits();
        limits.validate()?;
        crate::query_budget::check()?;
        let started = Instant::now();
        let (journal, state) =
            self.build_paged_btree_replacement(&paged, definition, limits, owner)?;
        self.publish_paged_btree_reindex(&paged, &journal, &state)?;
        self.cleanup_paged_btree_reindex(name)?;
        let mut report = Self::paged_btree_build_report(
            &journal.definition,
            &state,
            started,
            interrupted_previous,
        );
        report.operation = "reindexed".into();
        report.restartable = false; // Retry starts a fresh heap scan.
        Ok(report)
    }

    /// Replace every executable ordinary B-tree for one collection. The SQL
    /// caller reconciles its catalog with these definitions before invoking
    /// the rebuild. No live index changes until all candidates verify.
    pub fn rebuild_collection_btree_indexes(
        &mut self,
        collection: &str,
        expected: &[IndexDefinition],
    ) -> Result<()> {
        self.ensure_writable("reindex table")?;
        self.ensure_no_pending_transactions()?;
        if !self.has_collection(collection) {
            return Err(BicDbError::CollectionNotFound(collection.into()));
        }
        let definitions: Vec<_> = self
            .index_definitions()
            .into_iter()
            .filter(|definition| definition.collection == collection)
            .collect();
        if definitions.as_slice() != expected {
            return Err(BicDbError::Index(
                "table REINDEX executable index inventory changed".into(),
            ));
        }
        if self.has_vector_index(collection) {
            return Err(BicDbError::Unsupported(
                "table REINDEX requires only directly backed B-trees".into(),
            ));
        }
        for definition in &definitions {
            self.paged_btree_reindex_definition(&definition.name)?;
            self.validate_secure_index_definition(definition)?;
        }
        if definitions.is_empty() {
            return Ok(());
        }

        let Some(paged) = self.paged_records.as_ref().cloned() else {
            let mut candidates = Vec::with_capacity(definitions.len());
            for definition in definitions {
                crate::query_budget::check()?;
                let state = self.index_state_for_build(definition)?;
                if !verify_index_state(&state, &state, &self.collections)?.valid {
                    return Err(BicDbError::Index(format!(
                        "index {} did not verify after rebuild",
                        state.definition.name
                    )));
                }
                candidates.push(state);
            }
            crate::query_budget::check()?;
            for state in candidates {
                self.indexes
                    .insert(state.definition.name.clone(), RwLock::new(state));
            }
            self.index_generation.fetch_add(1, AtomicOrdering::Relaxed);
            self.schema_compatibility.invalidate();
            return Ok(());
        };

        if paged.raw_row_capability_issued() {
            return Err(BicDbError::Unsupported(
                "paged B-tree REINDEX requires exclusive ownership of heap writes".into(),
            ));
        }
        let limits = self.paged_btree_build_limits();
        limits.validate()?;
        let mut sources = BTreeSet::new();
        for definition in &definitions {
            crate::query_budget::check()?;
            if !sources.insert(self.paged_btree_reindex_source(&paged, &definition.name)?) {
                return Err(BicDbError::Index(
                    "table REINDEX indexes share a physical source generation".into(),
                ));
            }
            self.inactive_paged_btree_generation(&paged, &definition.name)?;
        }
        self.ensure_paged_btree_build_directory()?;
        for definition in &definitions {
            self.cleanup_paged_btree_reindex(&definition.name)?;
        }
        let mut candidates = Vec::with_capacity(definitions.len());
        for definition in definitions {
            crate::query_budget::check()?;
            candidates.push(self.build_paged_btree_replacement(&paged, definition, limits, None)?);
        }
        crate::query_budget::check()?;
        self.ensure_no_pending_transactions()?;
        let verified: Vec<_> = candidates
            .iter()
            .map(|(journal, state)| (journal, state))
            .collect();
        self.publish_paged_btree_reindexes(&paged, &verified)?;
        for (journal, _) in candidates {
            self.cleanup_paged_btree_reindex(&journal.definition.name)?;
        }
        Ok(())
    }

    fn build_paged_btree_replacement(
        &self,
        paged: &Arc<PagedRecords>,
        definition: IndexDefinition,
        limits: PagedBTreeBuildLimits,
        owner: Option<TransactionId>,
    ) -> Result<(PagedBTreeReindexJournal, PagedBTreeBuildState)> {
        let mut now = unix_timestamp_millis().max(0) as u64;
        let (journal, mut state) =
            self.stage_paged_btree_reindex(paged, definition, limits, now)?;
        let governor = ResourceGovernor::new(crate::ResourceGovernorConfig::default(), now)?;
        let demand = ResourceDemand {
            memory_bytes: limits.max_batch_bytes as u64,
            io_bytes: limits.max_batch_bytes as u64,
            cpu_slots: 1,
            io_charge_bytes: limits.max_batch_bytes as u64,
        };
        while state.phase != PagedBTreeBuildPhase::Publishing {
            crate::query_budget::check()?;
            self.ensure_no_other_pending_transactions(owner)?;
            self.require_paged_btree_reindex_cut(paged, &journal, &state)?;
            let _permit = governor.try_admit(ResourceLane::IndexBuild, demand, now)?;
            self.advance_paged_btree_data_phase(paged, &mut state)?;
            now = now.saturating_add(1_000);
        }
        crate::query_budget::check()?;
        self.ensure_no_other_pending_transactions(owner)?;
        self.require_paged_btree_reindex_cut(paged, &journal, &state)?;
        Ok((journal, state))
    }

    fn stage_paged_btree_reindex(
        &self,
        paged: &PagedRecords,
        definition: IndexDefinition,
        limits: PagedBTreeBuildLimits,
        now: u64,
    ) -> Result<(PagedBTreeReindexJournal, PagedBTreeBuildState)> {
        format::enable_paged_btree_reindex(&self.path)?;
        let run_id = Uuid::now_v7();
        let state = new_paged_btree_build_state(
            definition.clone(),
            limits,
            now,
            self.last_commit_seq(),
            run_id,
        )?;
        let physical_collection = paged
            .physical_collection(&definition.collection)
            .into_owned();
        let mut journal = PagedBTreeReindexJournal {
            previous: self.paged_btree_reindex_source(paged, &definition.name)?,
            definition,
            physical_collection,
            replacement_id: run_id,
            checksum_sha256: String::new(),
        };
        journal.checksum_sha256 = journal.checksum()?;
        journal.validate(&journal.definition.name)?;
        if paged.resolve_index_name(&state.physical_name) != state.physical_name {
            return Err(BicDbError::Index(
                "paged B-tree REINDEX replacement namespace is already aliased".into(),
            ));
        }
        self.require_unbound_index_generation(paged, &state.physical_name)?;
        self.save_paged_btree_reindex_journal(&journal)?;
        if paged_v3_entries_enabled() {
            self.in_paged_transaction(|paged, xid| {
                paged.set_index_entry_format(
                    xid,
                    &state.physical_name,
                    &state.definition.collection,
                    IndexEntryFormat::V3,
                )
            })?;
        }
        Ok((journal, state))
    }

    fn paged_btree_reindex_definition(&self, name: &str) -> Result<IndexDefinition> {
        let state = self
            .indexes
            .get(name)
            .ok_or_else(|| BicDbError::Index(format!("index `{name}` not found")))?
            .read();
        if state.definition.kind != IndexKind::BTree
            || state.definition.exclusion.is_some()
            || state.full_text_build_incomplete
        {
            return Err(BicDbError::Unsupported(
                "paged REINDEX requires a directly backed B-tree without exclusion semantics"
                    .into(),
            ));
        }
        Ok(state.definition.clone())
    }

    fn paged_btree_reindex_source(&self, paged: &PagedRecords, name: &str) -> Result<String> {
        let physical = paged.resolve_index_name(name);
        if self
            .btree_bindings
            .lock()
            .get(name)
            .is_some_and(|expected| expected != &physical)
        {
            return Err(BicDbError::Index(
                "paged B-tree REINDEX source differs from its authoritative binding".into(),
            ));
        }
        Ok(physical)
    }

    fn require_paged_btree_reindex_cut(
        &self,
        paged: &PagedRecords,
        journal: &PagedBTreeReindexJournal,
        state: &PagedBTreeBuildState,
    ) -> Result<()> {
        let name = &journal.definition.name;
        if self.last_commit_seq() != state.starting_commit_seq
            || self.paged_btree_reindex_definition(name)? != journal.definition
            || state.definition != journal.definition
            || state.physical_name != journal.replacement()
            || paged.resolve_index_name(&state.physical_name) != state.physical_name
            || self.paged_btree_reindex_source(paged, name)? != journal.previous
            || paged
                .physical_collection(&journal.definition.collection)
                .as_ref()
                != journal.physical_collection.as_str()
        {
            return Err(BicDbError::Index(
                "paged B-tree REINDEX source changed during the rebuild".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn require_unbound_index_generation(
        &self,
        paged: &PagedRecords,
        physical: &str,
    ) -> Result<()> {
        if self
            .indexes
            .keys()
            .any(|name| paged.resolve_index_name(name) == physical)
            || self
                .btree_bindings
                .lock()
                .values()
                .any(|name| name == physical)
            || self
                .fts_generations
                .lock()
                .indexes
                .values()
                .any(|name| name == physical)
        {
            return Err(BicDbError::Index(
                "paged B-tree maintenance would retire or overwrite a bound index generation"
                    .into(),
            ));
        }
        Ok(())
    }

    fn publish_paged_btree_reindex(
        &mut self,
        paged: &PagedRecords,
        journal: &PagedBTreeReindexJournal,
        state: &PagedBTreeBuildState,
    ) -> Result<()> {
        self.publish_paged_btree_reindexes(paged, &[(journal, state)])
    }

    fn publish_paged_btree_reindexes(
        &mut self,
        paged: &PagedRecords,
        replacements: &[(&PagedBTreeReindexJournal, &PagedBTreeBuildState)],
    ) -> Result<()> {
        let mut changes = BTreeMap::new();
        let mut physical_names = BTreeSet::new();
        for (journal, state) in replacements {
            self.require_paged_btree_reindex_cut(paged, journal, state)?;
            if state.phase != PagedBTreeBuildPhase::Publishing
                || state.expected_entries != state.verified_entries
                || state.expected_entries != state.physical_entries
            {
                return Err(BicDbError::Index(
                    "paged B-tree REINDEX cannot publish an unverified generation".into(),
                ));
            }
            self.require_unbound_index_generation(paged, &state.physical_name)?;
            if !physical_names.insert(&state.physical_name)
                || changes
                    .insert(journal.definition.name.clone(), state.physical_name.clone())
                    .is_some()
            {
                return Err(BicDbError::Index(
                    "paged B-tree REINDEX repeated a logical or physical index".into(),
                ));
            }
        }
        crate::query_budget::check()?;
        let previous = {
            let mut bindings = self.btree_bindings.lock();
            let previous = bindings.clone();
            bindings.extend(changes.clone());
            previous
        };
        if let Err(error) = self.persist_index_catalog() {
            // Keep every retirement journal. If the rename happened before
            // an fsync failure, the fenced handle cannot retire either side.
            *self.btree_bindings.lock() = previous;
            return Err(error);
        }
        // The index catalog is the sole durable switch. Reopen overlays its
        // exact binding on the derived alias file before loading any index.
        for name in changes.keys() {
            let index = self
                .indexes
                .get_mut(name)
                .expect("validated REINDEX source")
                .get_mut();
            index.paged_read_through = true;
            index.store = new_index_store();
        }
        self.fts_generations.lock().indexes.extend(changes.clone());
        paged.extend_index_aliases(changes);
        self.index_generation.fetch_add(1, AtomicOrdering::Relaxed);
        self.schema_compatibility.invalidate();
        self.check_recovery_state()
    }

    fn paged_btree_reindex_path(&self, name: &str) -> PathBuf {
        self.paged_btree_build_path(name)
            .with_extension("reindex.json")
    }

    fn save_paged_btree_reindex_journal(&self, journal: &PagedBTreeReindexJournal) -> Result<()> {
        let bytes = serde_json::to_vec(journal)?;
        if bytes.len() as u64 > self.paged_btree_build_limits().max_state_bytes {
            return Err(BicDbError::Index(
                "paged B-tree REINDEX journal is too large".into(),
            ));
        }
        let path = self.paged_btree_reindex_path(&journal.definition.name);
        if self.config.fsync {
            // A freshly created workspace directory must survive before page
            // writes can reserve its replacement namespace.
            let directory = path.parent().expect("REINDEX workspace directory");
            storage::sync_parent_directory(directory)?;
        }
        storage::write_atomic(&path, &bytes, self.config.fsync)
    }

    pub(super) fn cleanup_collection_paged_btree_reindexes(&self, collection: &str) -> Result<()> {
        if self.paged_records.is_some() {
            for (name, index) in &self.indexes {
                let belongs_to_collection = index.read().definition.collection == collection;
                if belongs_to_collection {
                    self.cleanup_paged_btree_reindex(name)?;
                }
            }
        }
        Ok(())
    }

    /// Retire only whichever side the authoritative catalog did not select.
    /// Bounded page deletions are versioned, so old detached readers retain
    /// the bytes visible to their original pinned snapshots.
    pub(super) fn cleanup_paged_btree_reindex(&self, name: &str) -> Result<bool> {
        let Some(paged) = &self.paged_records else {
            return Ok(false);
        };
        let Some(inactive) = self.inactive_paged_btree_generation(paged, name)? else {
            return Ok(false);
        };
        self.remove_physical_index_entries(paged, &inactive)?;
        self.remove_raw_prefix(paged, &crate::paged_collection::entry_format_key(&inactive))?;
        paged.forget_physical_index_entry_format(&inactive);
        let path = self.paged_btree_reindex_path(name);
        fs::remove_file(&path)?;
        if self.config.fsync {
            storage::sync_parent_directory(&path)?;
        }
        Ok(true)
    }

    fn inactive_paged_btree_generation(
        &self,
        paged: &PagedRecords,
        name: &str,
    ) -> Result<Option<String>> {
        let path = self.paged_btree_reindex_path(name);
        let bytes = match read_paged_btree_state_file(
            &path,
            self.paged_btree_build_limits().max_state_bytes,
        ) {
            Ok(bytes) => bytes,
            Err(BicDbError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        let journal: PagedBTreeReindexJournal = serde_json::from_slice(&bytes)?;
        journal.validate(name)?;
        if self.paged_btree_reindex_definition(name)? != journal.definition
            || paged
                .physical_collection(&journal.definition.collection)
                .as_ref()
                != journal.physical_collection.as_str()
        {
            return Err(BicDbError::Index(
                "paged B-tree REINDEX journal no longer names the original collection and index"
                    .into(),
            ));
        }
        let current = self.paged_btree_reindex_source(paged, name)?;
        let replacement = journal.replacement();
        let inactive = if current == replacement
            && self.btree_bindings.lock().get(name) == Some(&replacement)
        {
            journal.previous
        } else if current == journal.previous {
            replacement
        } else {
            return Err(BicDbError::Index(
                "paged B-tree REINDEX journal found an unrelated live generation".into(),
            ));
        };
        self.require_unbound_index_generation(paged, &inactive)?;
        Ok(Some(inactive))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NAME: &str = "item_bucket_and_rank";

    fn fixture() -> (tempfile::TempDir, DbConfig, BicDb, IndexDefinition) {
        let root = tempfile::tempdir().unwrap();
        let config = DbConfig::default()
            .with_fsync(false)
            .with_storage_mode(StorageMode::ServerPaged)
            .with_btree_build_batch_limits(1, 64 * 1024);
        let mut db = BicDb::open_with_config(root.path(), config.clone()).unwrap();
        db.create_collection("items").unwrap();
        for (id, rank) in [("first", 1), ("second", 2)] {
            db.insert(
                "items",
                Record::new(id).with_metadata(serde_json::json!({"bucket": 1, "rank": rank})),
            )
            .unwrap();
        }
        let definition = IndexDefinition {
            name: NAME.into(),
            collection: "items".into(),
            fields: vec![
                IndexField::MetadataPath(vec!["bucket".into()]),
                IndexField::MetadataPath(vec!["rank".into()]),
            ],
            unique: true,
            nulls_not_distinct: false,
            kind: IndexKind::BTree,
            predicate: None,
            exclusion: None,
        };
        db.create_index(definition.clone()).unwrap();
        (root, config, db, definition)
    }

    #[test]
    fn reindex_repairs_the_keys_and_retires_a_pinned_generation() {
        let (_root, _config, mut db, definition) = fixture();
        let paged = db.paged_records.as_ref().unwrap().clone();
        let previous = paged.resolve_index_name(NAME);
        let prefix = [IndexValue::from(1)];
        let mut detached = db
            .unique_index_range_cursor(NAME, &prefix, (IndexValue::from(1), true), None)
            .unwrap();
        assert_eq!(detached.next_batch(1).unwrap(), vec!["first"]);

        let key = [IndexValue::from(1), IndexValue::from(2)];
        let encoded = encode_index_key(&key);
        let (raw, _, _) = paged
            .scan_index_batch_after_raw(&paged.latest_snapshot(), &previous, None, 2, 64 * 1024)
            .unwrap()
            .into_iter()
            .find(|(_, candidate, _)| candidate == &encoded)
            .unwrap();
        db.in_paged_transaction(|paged, xid| {
            paged.delete_raw(xid, &raw)?;
            Ok(())
        })
        .unwrap();
        assert!(db.lookup_index(NAME, &key).unwrap().is_empty());

        let owner = db.begin_transaction().unwrap();
        assert!(db.rebuild_paged_btree_index(NAME, None).is_err());
        assert!(
            db.rebuild_paged_btree_index(NAME, Some(owner.id()))
                .unwrap()
                .verification
                .valid
        );
        drop(owner);
        assert_eq!(db.index_definitions(), vec![definition]);
        assert_eq!(db.lookup_index(NAME, &key).unwrap(), vec!["second"]);
        assert_ne!(paged.resolve_index_name(NAME), previous);
        assert!(paged
            .scan_index_batch_after_raw(&paged.latest_snapshot(), &previous, None, 2, 64 * 1024)
            .unwrap()
            .is_empty());
        paged.store().vacuum(10_000).unwrap();
        assert_eq!(detached.next_batch(2).unwrap(), vec!["second"]);
        db.insert(
            "items",
            Record::new("second").with_metadata(serde_json::json!({"bucket": 1, "rank": 3})),
        )
        .unwrap();
        assert!(db.lookup_index(NAME, &key).unwrap().is_empty());
        assert_eq!(
            db.lookup_index(NAME, &[IndexValue::from(1), IndexValue::from(3)])
                .unwrap(),
            vec!["second"],
        );
        assert!(!db.paged_btree_reindex_path(NAME).exists());
    }

    #[test]
    fn reindex_retry_retires_only_the_unbound_side_after_reopen() {
        for switched in [false, true] {
            let (root, config, mut db, definition) = fixture();
            let paged = db.paged_records.as_ref().unwrap().clone();
            let previous = paged.resolve_index_name(NAME);
            let limits = db.paged_btree_build_limits();
            let (journal, mut state) = db
                .stage_paged_btree_reindex(&paged, definition.clone(), limits, 101)
                .unwrap();
            let replacement = state.physical_name.clone();
            // Stop after actual generation pages, either before catalog
            // publication or after publication and before retirement.
            db.advance_paged_btree_data_phase(&paged, &mut state)
                .unwrap();
            if switched {
                while state.phase != PagedBTreeBuildPhase::Publishing {
                    db.advance_paged_btree_data_phase(&paged, &mut state)
                        .unwrap();
                }
                db.require_paged_btree_reindex_cut(&paged, &journal, &state)
                    .unwrap();
                db.publish_paged_btree_reindex(&paged, &journal, &state)
                    .unwrap();
            }
            drop(paged);
            drop(db);

            let mut db = BicDb::open_with_config(root.path(), config).unwrap();
            let paged = db.paged_records.as_ref().unwrap().clone();
            assert_eq!(
                paged.resolve_index_name(NAME),
                if switched {
                    replacement.clone()
                } else {
                    previous.clone()
                }
            );
            assert_eq!(db.index_definitions(), vec![definition]);
            assert_eq!(
                db.lookup_index(NAME, &[IndexValue::from(1)]).unwrap(),
                vec!["first", "second"]
            );
            let report = db.rebuild_paged_btree_index(NAME, None).unwrap();
            assert!(report.verification.valid && report.interrupted_previous);
            for retired in [&previous, &replacement] {
                assert!(paged
                    .scan_index_batch_after_raw(
                        &paged.latest_snapshot(),
                        retired,
                        None,
                        2,
                        64 * 1024
                    )
                    .unwrap()
                    .is_empty());
            }
            assert!(!db.paged_btree_reindex_path(NAME).exists());
        }
    }

    #[test]
    fn reindex_collection_publishes_all_verified_generations_after_an_interrupted_attempt() {
        let (root, config, mut db, first) = fixture();
        let mut second = first.clone();
        second.name = "item_bucket".into();
        second.fields.truncate(1);
        second.unique = false;
        db.create_index(second.clone()).unwrap();
        let definitions = db.index_definitions();
        let paged = db.paged_records.as_ref().unwrap().clone();
        let old_first = paged.resolve_index_name(&first.name);
        let old_second = paged.resolve_index_name(&second.name);
        db.ensure_paged_btree_build_directory().unwrap();
        let limits = db.paged_btree_build_limits();
        let (first_journal, verified) = db
            .build_paged_btree_replacement(&paged, first.clone(), limits, None)
            .unwrap();
        let (second_journal, mut incomplete) = db
            .stage_paged_btree_reindex(&paged, second.clone(), limits, 101)
            .unwrap();
        db.advance_paged_btree_data_phase(&paged, &mut incomplete)
            .unwrap();
        assert!(db
            .publish_paged_btree_reindexes(
                &paged,
                &[(&first_journal, &verified), (&second_journal, &incomplete)],
            )
            .is_err());
        assert_eq!(paged.resolve_index_name(&first.name), old_first);
        assert_eq!(paged.resolve_index_name(&second.name), old_second);
        drop(paged);
        drop(db);

        let mut db = BicDb::open_with_config(root.path(), config.clone()).unwrap();
        let paged = db.paged_records.as_ref().unwrap().clone();
        assert_eq!(paged.resolve_index_name(&first.name), old_first);
        assert_eq!(paged.resolve_index_name(&second.name), old_second);
        db.rebuild_collection_btree_indexes("items", &definitions)
            .unwrap();
        let new_first = paged.resolve_index_name(&first.name);
        let new_second = paged.resolve_index_name(&second.name);
        assert_ne!(new_first, old_first);
        assert_ne!(new_second, old_second);
        assert_eq!(db.index_definitions(), definitions);
        for retired in [
            &old_first,
            &old_second,
            &first_journal.replacement(),
            &second_journal.replacement(),
        ] {
            assert!(paged
                .scan_index_batch_after_raw(&paged.latest_snapshot(), retired, None, 2, 64 * 1024)
                .unwrap()
                .is_empty());
        }
        assert!(!db.paged_btree_reindex_path(&first.name).exists());
        assert!(!db.paged_btree_reindex_path(&second.name).exists());
        drop(paged);
        drop(db);

        let db = BicDb::open_with_config(root.path(), config).unwrap();
        let paged = db.paged_records.as_ref().unwrap();
        assert_eq!(paged.resolve_index_name(&first.name), new_first);
        assert_eq!(paged.resolve_index_name(&second.name), new_second);
        assert_eq!(
            db.lookup_index(&first.name, &[IndexValue::from(1), IndexValue::from(2)])
                .unwrap(),
            vec!["second"]
        );
        assert_eq!(
            db.lookup_index(&second.name, &[IndexValue::from(1)])
                .unwrap(),
            vec!["first", "second"]
        );
    }

    #[test]
    fn dropping_the_collection_retires_an_interrupted_reindex() {
        let (_root, _config, mut db, definition) = fixture();
        let paged = db.paged_records.as_ref().unwrap().clone();
        let limits = db.paged_btree_build_limits();
        let (_, mut state) = db
            .stage_paged_btree_reindex(&paged, definition.clone(), limits, 101)
            .unwrap();
        db.advance_paged_btree_data_phase(&paged, &mut state)
            .unwrap();
        assert!(db.paged_btree_reindex_path(NAME).exists());

        assert!(db.drop_collection("items").unwrap());
        assert!(!db.paged_btree_reindex_path(NAME).exists());
        assert!(paged
            .scan_index_batch_after_raw(
                &paged.latest_snapshot(),
                &state.physical_name,
                None,
                2,
                64 * 1024,
            )
            .unwrap()
            .is_empty());
        db.create_collection("items").unwrap();
        db.create_index(definition).unwrap();
        assert!(
            db.rebuild_paged_btree_index(NAME, None)
                .unwrap()
                .verification
                .valid
        );
    }
}
