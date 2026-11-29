//! Validate a writer-enrolled generation without taking the catalog lock
//! during either scan. Repairs recheck the current heap under page admission.
use super::*;
use crate::paged_collection::{IndexEntryRef, PagedRecords};

#[derive(Clone, PartialEq, Eq)]
enum Cursor {
    Heap(Option<String>),
    Entries(Option<Vec<u8>>),
    Complete,
}

/// A validation attempt has one exact, post-enrollment heap and index snapshot.
/// Interrupted attempts restart both scans. Already committed repairs are safe
/// to encounter again because every repair confirms the current row state.
#[allow(dead_code)]
pub struct Validation {
    reservation: Reservation,
    db_open_id: u64,
    attempt: Uuid,
    after_commit_seq: u64,
    source: Option<PagedBTreeBackfillSource>,
    cursor: Cursor,
    limits: PagedBTreeBuildLimits,
}

enum Candidates {
    Heap(PagedBTreeBackfillBatch),
    Entries(Vec<(Vec<u8>, Vec<u8>, IndexEntryRef)>),
}

#[allow(dead_code)]
pub struct Batch {
    attempt: Uuid,
    cursor: Cursor,
    candidates: Candidates,
}

#[allow(dead_code)]
impl Validation {
    pub fn scan(&self, cancellation: &CancellationToken) -> Result<Batch> {
        cancellation.check()?;
        let source = self.source.as_ref().ok_or_else(|| {
            BicDbError::Index("private index validation scans are complete".into())
        })?;
        let candidates = match &self.cursor {
            Cursor::Heap(after) => Candidates::Heap(source.scan(after.as_deref(), self.limits)?),
            Cursor::Entries(after) => Candidates::Entries(source.scan_index(
                &self.reservation.physical_index,
                after.as_deref(),
                self.limits,
            )?),
            Cursor::Complete => unreachable!("completed validation has no pinned source"),
        };
        cancellation.check()?;
        Ok(Batch {
            attempt: self.attempt,
            cursor: self.cursor.clone(),
            candidates,
        })
    }

    /// Returns true once both scans have reached end-of-input. A failed or
    /// canceled batch preserves the cursor. Changes from normal writers can
    /// happen between scan and apply and between either pair of batches.
    pub fn apply(
        &mut self,
        db: &BicDb,
        batch: Batch,
        cancellation: &CancellationToken,
    ) -> Result<bool> {
        cancellation.check()?;
        let paged = self.require_owner(db)?;
        if batch.attempt != self.attempt
            || batch.cursor != self.cursor
            || self
                .source
                .as_ref()
                .is_none_or(|source| !source.belongs_to_page_store(paged))
        {
            return Err(BicDbError::Index(
                "private index validation batch lost its attempt or cursor".into(),
            ));
        }
        self.cursor = match batch.candidates {
            Candidates::Heap(batch) => match batch.last_id().map(str::to_owned) {
                Some(last_id) => {
                    let reservation = &self.reservation;
                    batch.apply_cancellable(
                        db,
                        &reservation.definition,
                        &reservation.durable_definition(),
                        Some(cancellation),
                        true,
                    )?;
                    Cursor::Heap(Some(last_id))
                }
                None => Cursor::Entries(None),
            },
            Candidates::Entries(entries) => match entries.last() {
                Some((last, _, _)) => {
                    let next = Cursor::Entries(Some(last.clone()));
                    self.remove_stale_entries(db, paged, entries, cancellation)?;
                    next
                }
                None => {
                    self.source = None;
                    Cursor::Complete
                }
            },
        };
        Ok(self.cursor == Cursor::Complete)
    }

    // The shared catalog borrow holds this phase and binding stable until
    // the batch releases the page writer gate.
    fn require_owner<'db>(&self, db: &'db BicDb) -> Result<&'db Arc<PagedRecords>> {
        let reservation = &self.reservation;
        db.ensure_writable("validate private concurrent index")?;
        db.require_current_paged_concurrent_index(reservation)?;
        db.require_private_baseline_namespace(reservation)?;
        if db.instance_id() != self.db_open_id
            || db.owned_reservation(reservation)?.phase
                != (Phase::ReadyInvalid {
                    after_commit_seq: self.after_commit_seq,
                })
        {
            return Err(BicDbError::Index(
                "private index validation no longer owns this open's ready generation".into(),
            ));
        }
        Ok(db.paged_records.as_ref().expect("validated page store"))
    }

    fn remove_stale_entries(
        &self,
        db: &BicDb,
        paged: &Arc<PagedRecords>,
        entries: Vec<(Vec<u8>, Vec<u8>, IndexEntryRef)>,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        let reservation = &self.reservation;
        let applied = db.in_paged_transaction(|current, xid| {
            if !std::ptr::eq(current, paged.as_ref())
                || current
                    .physical_collection(&reservation.definition.collection)
                    .as_ref()
                    != reservation.physical_collection.as_str()
            {
                return Err(BicDbError::Index(
                    "private index validation collection changed".into(),
                ));
            }
            let snapshot = current.latest_snapshot();
            for (raw, encoded, reference) in entries {
                cancellation.check()?;
                let IndexEntryRef::Pk(id) = reference else {
                    return Err(BicDbError::Corruption {
                        path: db.path.join(DEFAULT_INDEX_CATALOG),
                        message: "private V2 index contains an interned entry".into(),
                    });
                };
                let latest = current.get_physical_record_with_limit(
                    &snapshot,
                    &reservation.physical_collection,
                    &id,
                    Some(self.limits.max_batch_bytes),
                )?;
                if latest.is_none_or(|row| {
                    encode_index_key(&record_index_key(&row, &reservation.definition.fields))
                        != encoded
                }) {
                    current.delete_raw(xid, &raw)?;
                }
            }
            cancellation.check()
        })?;
        if applied.is_none() {
            return Err(BicDbError::Index(
                "private index validation lost its page store".into(),
            ));
        }
        Ok(())
    }
}

#[allow(dead_code)]
impl BicDb {
    pub fn begin_paged_concurrent_index_validation(
        &self,
        reservation: &Reservation,
        limits: PagedBTreeBuildLimits,
        cancellation: &CancellationToken,
    ) -> Result<Validation> {
        cancellation.check()?;
        limits.validate()?;
        let Phase::ReadyInvalid { after_commit_seq } = self.owned_reservation(reservation)?.phase
        else {
            return Err(BicDbError::Index(
                "private concurrent index validation requires writer enrollment".into(),
            ));
        };
        let mut validation = Validation {
            reservation: reservation.clone(),
            db_open_id: self.instance_id(),
            attempt: Uuid::new_v4(),
            after_commit_seq,
            source: None,
            cursor: Cursor::Heap(None),
            limits,
        };
        let paged = validation.require_owner(self)?;
        validation.source = Some(PagedBTreeBackfillSource::pin(
            paged.clone(),
            &reservation.definition.collection,
        ));
        Ok(validation)
    }

    pub fn record_paged_concurrent_index_validation(
        &mut self,
        validation: &Validation,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        cancellation.check()?;
        if validation.cursor != Cursor::Complete {
            return Err(BicDbError::Index(
                "private concurrent index validation requires two completed scans".into(),
            ));
        }
        validation.require_owner(self)?;
        if !standalone_ready_config(&self.config) || self.commit_admission.read().is_some() {
            return Err(BicDbError::Unsupported(
                "private concurrent index validation requires durable standalone ServerPaged storage"
                    .into(),
            ));
        }
        let previous = self.owned_reservation(&validation.reservation)?.clone();
        let _validation_cut = self.serializable_commit_admission.write();
        let through_commit_seq = self.last_commit_seq();
        if self.last_committed_tx.load(AtomicOrdering::SeqCst) != through_commit_seq {
            return Err(BicDbError::Index(
                "private concurrent index validation requires an applied commit prefix".into(),
            ));
        }
        self.tx_log.flush_pending()?;
        self.deferred_materialize_barrier()?;
        // Even an empty page transaction records a durable WAL commit and
        // advances the recoverable page snapshot beyond all validation repairs.
        let page_snapshot_xmax = self
            .in_paged_transaction(|_, _| cancellation.check())?
            .and_then(|xid| xid.checked_add(1))
            .ok_or_else(|| BicDbError::Index("private index page cut is unavailable".into()))?;
        persist_commit_seq_floor(&self.path, through_commit_seq, 0, 0, true)?;
        format::enable_paged_concurrent_index_validation(&self.path, &self.durability)?;
        cancellation.check()?;
        let name = previous.definition.name.clone();
        let mut validated = previous.clone();
        validated.phase = Phase::ValidatedInvalid {
            after_commit_seq: validation.after_commit_seq,
            through_commit_seq,
            page_snapshot_xmax,
        };
        self.paged_concurrent_index_reservations
            .insert(name.clone(), validated);
        if let Err(error) = self.persist_index_catalog() {
            self.paged_concurrent_index_reservations
                .insert(name, previous);
            return Err(error);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::paged_concurrent_index::tests::{
        config, definition, private_entry, row, seed_ready, stage_ready_mutations,
    };

    fn scan_to_entries(db: &BicDb, validation: &mut Validation, token: &CancellationToken) {
        while matches!(validation.cursor, Cursor::Heap(_)) {
            let batch = validation.scan(token).unwrap();
            assert!(!validation.apply(db, batch, token).unwrap());
        }
    }

    fn scan_to_end(db: &BicDb, validation: &mut Validation, token: &CancellationToken) {
        loop {
            let batch = validation.scan(token).unwrap();
            if validation.apply(db, batch, token).unwrap() {
                break;
            }
        }
    }

    #[test]
    fn validation_repairs_both_directions_while_ready_writes_continue() {
        let root = tempfile::tempdir().unwrap();
        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        db.activate_local_namespace_identity_v1().unwrap();
        db.create_collection("items").unwrap();
        for (id, key) in [("changed", 1), ("gone", 2), ("revived", 3)] {
            db.insert("items", row(id, key)).unwrap();
        }
        let reservation = db
            .reserve_paged_concurrent_index(definition("pending"))
            .unwrap();
        let token = CancellationToken::uncancelable();
        let limits = PagedBTreeBuildLimits {
            max_batch_rows: 1,
            ..PagedBTreeBuildLimits::default()
        };
        let mut baseline = db
            .begin_paged_concurrent_index_baseline(&reservation, limits, &token)
            .unwrap();
        loop {
            let batch = baseline.scan(&token).unwrap();
            if baseline.apply(&db, batch, &token).unwrap().is_none() {
                break;
            }
        }

        // These writes happened after the baseline snapshot and before
        // enrollment. They left stale keys and omitted current ones.
        db.insert("items", row("changed", 8)).unwrap();
        db.delete("items", "gone").unwrap();
        db.delete("items", "revived").unwrap();
        db.insert("items", row("missing", 4)).unwrap();
        db.enroll_paged_concurrent_index_writer(&baseline, &token)
            .unwrap();
        assert!(private_entry(&db, &reservation, "gone", 2));
        assert!(!private_entry(&db, &reservation, "missing", 4));

        let mut validation = db
            .begin_paged_concurrent_index_validation(&reservation, limits, &token)
            .unwrap();
        let batch = validation.scan(&token).unwrap();
        // A real ready writer moves this row after the heap candidate was read.
        db.insert("items", row("changed", 9)).unwrap();
        assert!(!validation.apply(&db, batch, &token).unwrap());
        assert!(!private_entry(&db, &reservation, "changed", 8));
        scan_to_entries(&db, &mut validation, &token);
        assert!(private_entry(&db, &reservation, "missing", 4));
        assert!(private_entry(&db, &reservation, "changed", 1));
        assert!(db
            .record_paged_concurrent_index_validation(&validation, &token)
            .is_err());

        while !matches!(validation.cursor, Cursor::Complete) {
            let batch = validation.scan(&token).unwrap();
            if let Candidates::Entries(entries) = &batch.candidates {
                if entries.iter().any(
                    |(_, _, reference)| matches!(reference, IndexEntryRef::Pk(id) if id == "revived"),
                )
                {
                    // The snapshot shows a dangling entry. A ready writer
                    // recreates its exact PK and key before removal.
                    db.insert("items", row("revived", 3)).unwrap();
                }
            }
            validation.apply(&db, batch, &token).unwrap();
        }
        assert!(!private_entry(&db, &reservation, "gone", 2));
        assert!(!private_entry(&db, &reservation, "changed", 1));
        assert!(private_entry(&db, &reservation, "changed", 9));
        assert!(private_entry(&db, &reservation, "revived", 3));
        assert!(db.index_definitions().is_empty());

        let through = db.last_commit_seq();
        let before_page_cut = db.paged_records.as_ref().unwrap().latest_snapshot().xmax;
        db.record_paged_concurrent_index_validation(&validation, &token)
            .unwrap();
        drop(db);
        let mut reopened = BicDb::open_with_config(root.path(), config()).unwrap();
        assert!(matches!(
            reopened.owned_reservation(&reservation).unwrap().phase,
            Phase::ValidatedInvalid { through_commit_seq, page_snapshot_xmax, .. }
                if through_commit_seq == through && page_snapshot_xmax > before_page_cut
        ));
        assert!(reopened.index_definitions().is_empty());
        assert!(reopened
            .lookup_index("pending", &[IndexValue::from(5)])
            .is_err());
        assert!(private_entry(&reopened, &reservation, "revived", 3));
        assert!(!private_entry(&reopened, &reservation, "gone", 2));
        reopened.delete("items", "revived").unwrap();
        reopened.insert("items", row("missing", 5)).unwrap();
        assert!(!private_entry(&reopened, &reservation, "revived", 3));
        assert!(!private_entry(&reopened, &reservation, "missing", 4));
        assert!(private_entry(&reopened, &reservation, "missing", 5));
    }

    #[test]
    fn interrupted_validation_restarts_both_scans_after_reopen() {
        let root = tempfile::tempdir().unwrap();
        let reservation = seed_ready(root.path());
        let db = BicDb::open_with_config(root.path(), config()).unwrap();
        let batch_limits = PagedBTreeBuildLimits::default();
        let flag = Arc::new(AtomicBool::new(false));
        let canceled = CancellationToken::new(flag.clone(), None);
        let mut partial = db
            .begin_paged_concurrent_index_validation(&reservation, batch_limits, &canceled)
            .unwrap();
        scan_to_entries(&db, &mut partial, &canceled);
        let batch = partial.scan(&canceled).unwrap();
        flag.store(true, AtomicOrdering::SeqCst);
        assert!(partial.apply(&db, batch, &canceled).is_err());
        drop(partial);
        drop(db);

        let mut reopened = BicDb::open_with_config(root.path(), config()).unwrap();
        assert!(matches!(
            reopened.owned_reservation(&reservation).unwrap().phase,
            Phase::ReadyInvalid { .. }
        ));
        let mut tx = reopened.begin_transaction().unwrap();
        stage_ready_mutations(&mut tx);
        reopened.commit_transaction(&mut tx).unwrap();

        let token = CancellationToken::uncancelable();
        let mut validation = reopened
            .begin_paged_concurrent_index_validation(&reservation, batch_limits, &token)
            .unwrap();
        assert!(matches!(validation.cursor, Cursor::Heap(None)));
        scan_to_end(&reopened, &mut validation, &token);
        reopened
            .record_paged_concurrent_index_validation(&validation, &token)
            .unwrap();
        assert!(!private_entry(&reopened, &reservation, "deleted", 1));
        assert!(private_entry(&reopened, &reservation, "updated", 3));
    }
}
