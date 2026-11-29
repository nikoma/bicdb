use super::*;
use crate::fts_build::{FtsBuildPhase, FtsBuildWorkspace, RunOrder, TermStreamEvent};
use crate::paged_collection::{
    decode_doc_term_statistics, decode_numeric_posting_block, PagedRecords,
};

/// Private work is deliberately outside the native FTS build registry. In
/// particular, reconciliation cannot publish a pre-crash heap snapshot.
const SQL_FTS_REINDEX_DIR: &str = "sql-fts-reindex";
// The native run merge retains one path per run, and the per-term impact
// merge retains one file cursor per spill. Bound both in this entry point.
const MAX_REINDEX_RUNS: u64 = 16_384;
const MAX_REINDEX_IMPACT_SPILLS: usize = 32;

impl BicDb {
    /// Replace a SQL-owned ServerPaged full-text generation from its heap.
    /// The projector returns an exact document and whether its terms must be
    /// retained beside the posting list for the next update or delete.
    pub fn rebuild_paged_full_text_index<E: From<BicDbError>>(
        &mut self,
        definition: &IndexDefinition,
        source_column: &str,
        cancellation: &CancellationToken,
        mut project: impl FnMut(&Record) -> std::result::Result<(Vec<u8>, bool), E>,
    ) -> std::result::Result<(), E> {
        self.ensure_writable("reindex paged full-text index")?;
        self.ensure_no_other_pending_transactions(None)?;
        let paged = self.paged_records.clone().ok_or_else(|| {
            BicDbError::Unsupported("full-text REINDEX requires ServerPaged storage".into())
        })?;
        if paged.raw_row_capability_issued() {
            return Err(BicDbError::Unsupported(
                "full-text REINDEX requires exclusive ownership of heap writes".into(),
            )
            .into());
        }
        let name = &definition.name;
        if definition.kind != IndexKind::FullText
            || definition.unique
            || definition.predicate.is_some()
            || definition.exclusion.is_some()
            || !self
                .indexes
                .get(name)
                .is_some_and(|state| state.read().definition == *definition)
        {
            return Err(BicDbError::Index("full-text REINDEX definition changed".into()).into());
        }
        let _build = self.lock_full_text_build(name);
        let root = self.path.join(SQL_FTS_REINDEX_DIR);
        let collection = paged
            .physical_collection(&definition.collection)
            .into_owned();
        let source = serde_json::to_string(&(definition, &collection, source_column))
            .map_err(BicDbError::from)?;
        if let Some(workspace) = FtsBuildWorkspace::inspect_existing(&root, name)? {
            if workspace.source_signature() != source {
                return Err(BicDbError::Index(
                    "interrupted full-text REINDEX source changed".into(),
                )
                .into());
            }
        }
        if self.cleanup_paged_full_text_reindex(name)? {
            return Ok(());
        }
        if FtsBuildWorkspace::inspect_existing(&self.path.join(DEFAULT_FTS_BUILD_DIR), name)?
            .is_some()
        {
            return Err(
                BicDbError::Index("index has an unfinished native full-text build".into()).into(),
            );
        }
        let previous = self.full_text_reindex_source(&paged, name)?;
        let starting_commit = self.last_commit_seq();
        let source_pin = paged.store().pin_latest_snapshot();
        let snapshot = source_pin.snapshot();
        let stored_text_prefix = crate::paged_collection::index_stored_text_prefix(&previous);
        if !paged
            .raw_keys_with_prefix_batch_after(snapshot, &stored_text_prefix, None, 1, 64 * 1024)?
            .is_empty()
        {
            return Err(BicDbError::Unsupported(
                "full-text REINDEX does not replace native stored retrieval text".into(),
            )
            .into());
        }

        cancellation.check()?;
        let mut workspace = FtsBuildWorkspace::create_sql_reindex(
            &root,
            name,
            &definition.collection,
            &source,
            previous.clone(),
            self.config.fsync,
        )?;
        let physical = workspace.physical_index().to_owned();
        self.require_unbound_index_generation(&paged, &physical)?;
        let batch_bytes = (self.config.fts_build_memory_bytes / 16).max(64 * 1024);
        let impact_budget = (self.config.fts_build_memory_bytes / 4).max(4 * 1024 * 1024);
        let max_documents = (impact_budget / std::mem::size_of::<ImpactTriple>())
            .max(4096)
            .saturating_mul(MAX_REINDEX_IMPACT_SPILLS) as u64;
        let mut after = None;
        loop {
            cancellation.check()?;
            let records = paged.scan_batch_after(
                snapshot,
                &definition.collection,
                after.as_deref(),
                256,
                batch_bytes,
            )?;
            if records.is_empty() {
                break;
            }
            let first_document_id = workspace.checkpoint().document_count;
            if first_document_id.saturating_add(records.len() as u64) > max_documents {
                return Err(BicDbError::Unsupported(
                    "full-text REINDEX exceeds the bounded impact merge limit".into(),
                )
                .into());
            }
            let mut blobs = Vec::with_capacity(records.len());
            let mut sidecars = Vec::new();
            for record in records {
                cancellation.check()?;
                let (blob, retain) = project(&record)?;
                if retain {
                    sidecars.push((record.id.clone(), blob.clone()));
                }
                blobs.push((record.id, blob));
            }
            self.put_fts_doc_terms_batch(&physical, &sidecars)?;
            self.put_fts_document_id_batch(&physical, first_document_id, &blobs)?;
            workspace.append_document_batch(
                &blobs,
                batch_bytes,
                self.effective_full_text_build_workers(),
            )?;
            if workspace.checkpoint().next_run > MAX_REINDEX_RUNS {
                return Err(BicDbError::Unsupported(
                    "full-text REINDEX exceeds the bounded posting run limit".into(),
                )
                .into());
            }
            after = blobs.last().map(|(id, _)| id.clone());
        }
        workspace.finish_tokenizing()?;
        self.merge_external_posting_blocks_with_storage(
            &workspace,
            &physical,
            RunOrder::Pk,
            false,
            cancellation,
        )?;
        let candidate_pin = paged.store().pin_latest_snapshot();
        let candidate = candidate_pin.snapshot();
        self.verify_full_text_reindex_postings(&paged, candidate, &workspace, cancellation)?;

        let mut expected_sidecars = 0u64;
        let mut document_id = 0u64;
        after = None;
        loop {
            cancellation.check()?;
            let records = paged.scan_batch_after(
                snapshot,
                &definition.collection,
                after.as_deref(),
                256,
                batch_bytes,
            )?;
            if records.is_empty() {
                break;
            }
            for record in records {
                cancellation.check()?;
                let (blob, retain) = project(&record)?;
                if paged
                    .full_text_pk_for_document_id(candidate, &physical, document_id)?
                    .as_deref()
                    != Some(record.id.as_str())
                    || paged.full_text_document_id_for_pk(candidate, &physical, &record.id)?
                        != Some(document_id)
                    || paged.full_text_document_statistics(candidate, &physical, document_id)?
                        != Some(decode_doc_term_statistics(&blob)?)
                    || paged
                        .get_doc_terms(candidate, &physical, &record.id)?
                        .as_deref()
                        != retain.then_some(blob.as_slice())
                {
                    return Err(BicDbError::Index(
                        "full-text REINDEX document verification failed".into(),
                    )
                    .into());
                }
                expected_sidecars += u64::from(retain);
                document_id += 1;
                after = Some(record.id);
            }
        }
        let mut actual_sidecars = 0;
        for entry in paged.scan_doc_terms(candidate, &physical)? {
            cancellation.check()?;
            entry?;
            actual_sidecars += 1;
        }
        if document_id != workspace.checkpoint().document_count
            || expected_sidecars != actual_sidecars
            || paged
                .full_text_pk_for_document_id(candidate, &physical, document_id)?
                .is_some()
        {
            return Err(
                BicDbError::Index("full-text REINDEX document coverage changed".into()).into(),
            );
        }
        cancellation.check()?;
        self.ensure_no_other_pending_transactions(None)?;
        if self.last_commit_seq() != starting_commit
            || self.full_text_reindex_source(&paged, name)? != previous
            || paged.physical_collection(&definition.collection).as_ref() != collection.as_str()
            || !self
                .indexes
                .get(name)
                .is_some_and(|state| state.read().definition == *definition)
        {
            return Err(BicDbError::Index(
                "full-text REINDEX source changed during the rebuild".into(),
            )
            .into());
        }
        workspace.set_phase(FtsBuildPhase::Publishing)?;
        self.in_paged_transaction(|paged, xid| paged.put_index_v2_sentinel(xid, &physical))?;
        if test_fts_build_abort_matches(name, "reindex_before_alias_swap") {
            return Err(BicDbError::Index(
                "injected full-text REINDEX abort before alias swap".into(),
            )
            .into());
        }
        cancellation.check()?;
        self.publish_full_text_generation_if_current(name, &physical, &previous)?;
        if let Some(state) = self.indexes.get(name) {
            let mut state = state.write();
            state.paged_read_through = true;
            state.full_text_build_incomplete = false;
        }
        self.index_generation.fetch_add(1, AtomicOrdering::Relaxed);
        self.schema_compatibility.invalidate();
        if test_fts_build_abort_matches(name, "reindex_after_alias_swap") {
            return Err(BicDbError::Index(
                "injected full-text REINDEX abort after alias swap".into(),
            )
            .into());
        }
        self.reclaim_unbound_full_text_generation(&paged, &previous)?;
        workspace.remove()?;
        Ok(())
    }

    fn full_text_reindex_source(&self, paged: &PagedRecords, name: &str) -> Result<String> {
        let previous = self
            .fts_generations
            .lock()
            .indexes
            .get(name)
            .cloned()
            .ok_or_else(|| {
                BicDbError::Unsupported(
                    "full-text REINDEX requires a serving generation alias".into(),
                )
            })?;
        if previous != paged.resolve_index_name(name) {
            return Err(BicDbError::Index(
                "full-text generation alias changed".into(),
            ));
        }
        Ok(previous)
    }

    /// Retain the old serving alias before swap, or finish retiring exactly
    /// its replaced generation after swap. A retry never resumes ingestion.
    pub(super) fn cleanup_paged_full_text_reindex(&self, name: &str) -> Result<bool> {
        let root = self.path.join(SQL_FTS_REINDEX_DIR);
        let Some(workspace) = FtsBuildWorkspace::open_existing(&root, name, self.config.fsync)?
        else {
            return Ok(false);
        };
        let paged = self.paged_records.as_ref().ok_or_else(|| {
            BicDbError::Index("full-text REINDEX workspace has no page store".into())
        })?;
        let current = self.full_text_reindex_source(paged, name)?;
        let previous = workspace
            .checkpoint()
            .previous_published_generation
            .as_deref()
            .ok_or_else(|| {
                BicDbError::Index("full-text REINDEX workspace lacks its source alias".into())
            })?;
        let physical = workspace.physical_index();
        if !physical.starts_with("$fr") || physical == previous {
            return Err(BicDbError::Index(
                "invalid private full-text REINDEX generation".into(),
            ));
        }
        let published = if current == previous {
            false
        } else if current == physical && workspace.phase() == FtsBuildPhase::Publishing {
            true
        } else {
            return Err(BicDbError::Index(
                "interrupted full-text REINDEX found an unrelated serving generation".into(),
            ));
        };
        self.reclaim_unbound_full_text_generation(
            paged,
            if published { previous } else { physical },
        )?;
        workspace.remove()?;
        Ok(published)
    }

    pub(super) fn cleanup_collection_paged_full_text_reindexes(
        &self,
        collection: &str,
    ) -> Result<()> {
        if self.paged_records.is_some() {
            for (name, index) in &self.indexes {
                let matches = {
                    let state = index.read();
                    state.definition.kind == IndexKind::FullText
                        && state.definition.collection == collection
                };
                if matches {
                    self.cleanup_paged_full_text_reindex(name)?;
                }
            }
        }
        Ok(())
    }

    fn verify_full_text_reindex_postings(
        &self,
        paged: &PagedRecords,
        snapshot: &bicdb_page::Snapshot,
        workspace: &FtsBuildWorkspace,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        let physical = workspace.physical_index();
        let mut actual = paged.scan_all_numeric_posting_blocks(snapshot, physical)?;
        let mut block = Vec::new().into_iter();
        let mut actual_term = Vec::new();
        let mut expected_term = Vec::new();
        let mut term_count = 0;
        let mut term_stats = crate::fts_format::FullTextTermStatistics::default();
        let mut impacts = TermImpactAccumulator::new(
            workspace.scratch_path("reindex-impact-check.tmp"),
            (self.config.fts_build_memory_bytes / 4).max(4 * 1024 * 1024),
        );
        let verify_term = |term: &[u8],
                           impacts: &mut TermImpactAccumulator,
                           stats: &mut crate::fts_format::FullTextTermStatistics|
         -> Result<()> {
            let mut actual = paged.scan_numeric_impact_blocks(snapshot, physical, term)?;
            impacts.finish(
                FTS_BLOCK_DOC_CAP,
                FTS_BLOCK_BYTE_TARGET,
                |ids, max_impact, max_rank| {
                    cancellation.check()?;
                    let encoded = crate::paged_collection::encode_compact_impact_block_from_ids(
                        ids, max_impact, max_rank,
                    );
                    if actual.next().transpose()?
                        != Some((stats.impact_block_count, encoded.clone()))
                    {
                        return Err(BicDbError::Index(
                            "full-text REINDEX impact verification failed".into(),
                        ));
                    }
                    stats.impact_block_count += 1;
                    stats.impact_bytes += encoded.len() as u64;
                    Ok(())
                },
            )?;
            if actual.next().transpose()?.is_some()
                || paged
                    .full_text_term_statistics(snapshot, physical, term)?
                    .as_ref()
                    != Some(&*stats)
            {
                return Err(BicDbError::Index(
                    "full-text REINDEX term statistics verification failed".into(),
                ));
            }
            Ok(())
        };
        workspace.stream_merged_terms(
            self.effective_full_text_build_workers(),
            self.config.fts_build_memory_bytes,
            |event| {
                cancellation.check()?;
                match event {
                    TermStreamEvent::Term(term) => {
                        if term_count != 0 {
                            verify_term(&expected_term, &mut impacts, &mut term_stats)?;
                        }
                        term_stats = crate::fts_format::FullTextTermStatistics::default();
                        expected_term.clear();
                        expected_term.extend_from_slice(term);
                        term_count += 1;
                    }
                    TermStreamEvent::Posting {
                        posting,
                        impact_bucket,
                        impact_rank,
                    } => {
                        impacts.push(ImpactTriple {
                            bucket: impact_bucket,
                            rank: impact_rank,
                            document_id: posting.document_id,
                            estimated_bytes: 8 + 12,
                        })?;
                        term_stats.document_frequency += 1;
                        term_stats.collection_frequency += posting.packed_positions.len() as u64;
                        term_stats.first_doc_id.get_or_insert(posting.document_id);
                        term_stats.last_doc_id = Some(posting.document_id);
                        term_stats.maximum_contribution =
                            term_stats.maximum_contribution.max(impact_rank);
                        let mut next = block.next();
                        if next.is_none() {
                            let Some((term, last, encoded)) = actual.next().transpose()? else {
                                return Err(BicDbError::Index(
                                    "missing full-text REINDEX posting".into(),
                                ));
                            };
                            let postings = decode_numeric_posting_block(&encoded)?;
                            if postings.last().map(|posting| posting.document_id) != Some(last) {
                                return Err(BicDbError::Index(
                                    "full-text REINDEX block boundary mismatch".into(),
                                ));
                            }
                            term_stats.posting_block_count += 1;
                            term_stats.posting_bytes += encoded.len() as u64;
                            actual_term = term;
                            block = postings.into_iter();
                            next = block.next();
                        }
                        if actual_term != expected_term || next.as_ref() != Some(&posting) {
                            return Err(BicDbError::Index(
                                "full-text REINDEX posting verification failed".into(),
                            ));
                        }
                    }
                }
                Ok(())
            },
        )?;
        if term_count != 0 {
            verify_term(&expected_term, &mut impacts, &mut term_stats)?;
        }
        if block.next().is_some() || actual.next().transpose()?.is_some() {
            return Err(BicDbError::Index(
                "unexpected full-text REINDEX posting".into(),
            ));
        }
        let expected = workspace.checkpoint();
        if !paged
            .full_text_collection_statistics(snapshot, physical)?
            .is_some_and(|stats| {
                stats.document_count == expected.document_count
                    && stats.next_document_id == expected.document_count
                    && stats.total_document_length == expected.total_document_length
                    && stats.field_total_lengths == expected.field_total_lengths
                    && stats.term_count == term_count
            })
        {
            return Err(BicDbError::Index(
                "full-text REINDEX collection statistics verification failed".into(),
            ));
        }
        Ok(())
    }
}
