//! Drain readers of pre-validation versions before making the exact private
//! generation query-visible with the normal index catalog binding.
use super::*;
use crate::paged_collection::PagedRecords;

/// A detached reader-drain ticket for one validated generation. Holding it
/// keeps the registries alive, without pinning a snapshot or the catalog.
#[allow(dead_code)]
pub struct Publication {
    reservation: Reservation,
    db_open_id: u64,
    active_snapshots: Arc<ActiveSnapshots>,
    paged: Arc<PagedRecords>,
    through_commit_seq: u64,
    page_snapshot_xmax: bicdb_page::Xid,
}

#[allow(dead_code)]
impl Publication {
    /// A caller can retry outside the database lock while ordinary writers
    /// continue maintaining the invalid generation. Readers opened at the
    /// cut or later do not impede this drain.
    pub fn snapshots_drained(&self, cancellation: &CancellationToken) -> Result<bool> {
        cancellation.check()?;
        Ok(super::drop::snapshots_drained(
            &self.active_snapshots,
            &self.paged,
            self.through_commit_seq,
            self.page_snapshot_xmax,
        ))
    }
}

#[allow(dead_code)]
impl BicDb {
    pub fn begin_paged_concurrent_index_publication(
        &self,
        reservation: &Reservation,
        cancellation: &CancellationToken,
    ) -> Result<Publication> {
        cancellation.check()?;
        self.ensure_writable("prepare private concurrent index publication")?;
        self.require_current_paged_concurrent_index(reservation)?;
        self.require_private_baseline_namespace(reservation)?;
        let owned = self.owned_reservation(reservation)?;
        let Phase::ValidatedInvalid {
            through_commit_seq,
            page_snapshot_xmax,
            ..
        } = owned.phase
        else {
            return Err(BicDbError::Index(
                "concurrent index publication requires a durable validation cut".into(),
            ));
        };
        Ok(Publication {
            reservation: owned.clone(),
            db_open_id: self.instance_id(),
            active_snapshots: self.active_snapshots.clone(),
            paged: self
                .paged_records
                .as_ref()
                .expect("validated page store")
                .clone(),
            through_commit_seq,
            page_snapshot_xmax,
        })
    }

    /// Returns false if an old snapshot still needs the heap. No catalog
    /// mutation or wait occurs on that path. A successful switch transfers
    /// writer maintenance and query authority in one durable catalog write.
    pub fn try_publish_paged_concurrent_index(
        &mut self,
        publication: &Publication,
        cancellation: &CancellationToken,
    ) -> Result<bool> {
        cancellation.check()?;
        self.ensure_writable("publish private concurrent index")?;
        if !standalone_ready_config(&self.config) || self.commit_admission.read().is_some() {
            return Err(BicDbError::Unsupported(
                "private concurrent index publication requires durable standalone ServerPaged storage"
                    .into(),
            ));
        }
        let reservation = &publication.reservation;
        self.require_current_paged_concurrent_index(reservation)?;
        self.require_private_baseline_namespace(reservation)?;
        if self.instance_id() != publication.db_open_id
            || self.owned_reservation(reservation)?.phase != reservation.phase
            || !Arc::ptr_eq(&self.active_snapshots, &publication.active_snapshots)
            || self
                .paged_records
                .as_ref()
                .is_none_or(|paged| !Arc::ptr_eq(paged, &publication.paged))
        {
            return Err(BicDbError::Index(
                "concurrent index publication lost its validated generation or open database"
                    .into(),
            ));
        }
        if !publication.snapshots_drained(cancellation)? {
            return Ok(false);
        }

        let _publication_cut = self.serializable_commit_admission.write();
        if !publication.snapshots_drained(cancellation)? {
            return Ok(false);
        }
        let through = self.last_commit_seq();
        if through < publication.through_commit_seq
            || self.last_committed_tx.load(AtomicOrdering::SeqCst) != through
        {
            return Err(BicDbError::Index(
                "concurrent index publication requires an applied commit prefix".into(),
            ));
        }
        // Seal decisions and materialized markers before swapping replay from
        // the private enrollment cutoff to the ordinary published definition.
        self.tx_log.flush_pending()?;
        self.deferred_materialize_barrier()?;
        cancellation.check()?;

        let name = &reservation.definition.name;
        let physical = &reservation.physical_index;
        let paged = &publication.paged;
        if paged.resolve_index_name(name) != name.as_str()
            || self
                .indexes
                .keys()
                .any(|index| reservation.owns_name(index))
            || self.btree_bindings.lock().iter().any(|(logical, bound)| {
                reservation.owns_name(logical) || reservation.owns_name(bound)
            })
            || self
                .fts_generations
                .lock()
                .indexes
                .iter()
                .any(|(logical, bound)| {
                    reservation.owns_name(logical) || reservation.owns_name(bound)
                })
        {
            return Err(BicDbError::Index(
                "concurrent index publication found an existing logical or physical binding".into(),
            ));
        }

        let publish_sql_identity = reservation.sql_identity.is_some();
        if publish_sql_identity {
            format::enable_paged_concurrent_sql_index_published(&self.path, &self.durability)?;
            cancellation.check()?;
        }
        let owned = self
            .paged_concurrent_index_reservations
            .remove(name)
            .expect("validated private reservation");
        if publish_sql_identity {
            let (after_commit_seq, through_commit_seq, page_snapshot_xmax) = owned
                .phase
                .validation_cut()
                .expect("validated publication ticket");
            let mut published = owned.clone();
            published.phase = Phase::Published {
                after_commit_seq,
                through_commit_seq,
                page_snapshot_xmax,
            };
            self.paged_concurrent_index_reservations
                .insert(name.clone(), published);
        }
        self.btree_bindings
            .lock()
            .insert(name.clone(), physical.clone());
        self.indexes.insert(
            name.clone(),
            RwLock::new(IndexState {
                definition: reservation.definition.clone(),
                store: new_index_store(),
                spatial: None,
                packed_spatial: None,
                spatial_tombstones: FxHashSet::default(),
                spatial_delta_durable: false,
                paged_read_through: true,
                full_text_build_incomplete: false,
            }),
        );
        // indexes.json atomically ends the private phase and installs the
        // ordinary definition, binding and, for SQL, the retained descriptor.
        // Reopen restores the exact alias before WAL replay.
        if let Err(error) = self.persist_index_catalog() {
            self.indexes.remove(name);
            self.btree_bindings.lock().remove(name);
            self.paged_concurrent_index_reservations
                .insert(name.clone(), owned);
            return Err(error);
        }
        self.fts_generations
            .lock()
            .indexes
            .insert(name.clone(), physical.clone());
        paged.set_index_alias(name, physical);
        self.index_generation.fetch_add(1, AtomicOrdering::Relaxed);
        self.schema_compatibility.invalidate();
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{
        config, private_entry, row, seed_ready, seed_ready_with_sql_identity, stage_ready_mutations,
    };
    use super::*;

    fn validate(db: &mut BicDb, reservation: &Reservation, token: &CancellationToken) {
        let mut work = db
            .begin_paged_concurrent_index_validation(
                reservation,
                PagedBTreeBuildLimits::default(),
                token,
            )
            .unwrap();
        loop {
            let batch = work.scan(token).unwrap();
            if work.apply(db, batch, token).unwrap() {
                break;
            }
        }
        db.record_paged_concurrent_index_validation(&work, token)
            .unwrap();
    }

    fn assert_lookup(db: &BicDb, key: i64, pks: &[&str]) {
        assert_eq!(
            db.lookup_index("pending", &[IndexValue::from(key)])
                .unwrap(),
            pks.iter().map(|pk| (*pk).to_owned()).collect::<Vec<_>>()
        );
    }

    #[test]
    fn publication_drains_old_logical_and_page_snapshots_and_allows_new_ones() {
        let root = tempfile::tempdir().unwrap();
        let reservation = seed_ready(root.path());
        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        let token = CancellationToken::uncancelable();
        let old = db.begin_transaction().unwrap();
        assert!(old.get("items", "deleted").unwrap().is_some());
        let mut writer = db.begin_transaction().unwrap();
        stage_ready_mutations(&mut writer);
        db.commit_transaction(&mut writer).unwrap();
        drop(writer);

        // This reference has the same logical sequence as the validation
        // cut, but its page snapshot predates the repairs and final barrier.
        let physical_only = db
            .paged_records
            .as_ref()
            .unwrap()
            .pin_transaction_snapshot();
        validate(&mut db, &reservation, &token);
        let publication = db
            .begin_paged_concurrent_index_publication(&reservation, &token)
            .unwrap();
        assert!(!publication.snapshots_drained(&token).unwrap());
        assert!(!db
            .try_publish_paged_concurrent_index(&publication, &token)
            .unwrap());
        assert!(db.index_definitions().is_empty());

        db.insert("items", row("updated", 5)).unwrap();
        assert!(!private_entry(&db, &reservation, "updated", 3));
        assert!(private_entry(&db, &reservation, "updated", 5));
        assert!(old.get("items", "deleted").unwrap().is_some());
        drop(old);
        assert!(!publication.snapshots_drained(&token).unwrap());
        drop(physical_only);

        let fresh = db.begin_transaction().unwrap();
        assert!(fresh.get("items", "deleted").unwrap().is_none());
        assert!(publication.snapshots_drained(&token).unwrap());
        let canceled = CancellationToken::new(Arc::new(AtomicBool::new(true)), None);
        assert!(db
            .try_publish_paged_concurrent_index(&publication, &canceled)
            .is_err());
        assert!(db.owned_reservation(&reservation).is_ok());
        assert!(db
            .try_publish_paged_concurrent_index(&publication, &token)
            .unwrap());
        assert_lookup(&db, 1, &[]);
        assert_lookup(&db, 3, &[]);
        assert_lookup(&db, 5, &["updated"]);
        assert!(db.owned_reservation(&reservation).is_err());
        drop(fresh);
        drop(publication);
        drop(db);

        let mut reopened = BicDb::open_with_config(root.path(), config()).unwrap();
        assert_eq!(
            reopened.btree_bindings.lock().get("pending"),
            Some(&reservation.physical_index)
        );
        assert_lookup(&reopened, 5, &["updated"]);
        reopened.insert("items", row("updated", 6)).unwrap();
        assert_lookup(&reopened, 5, &[]);
        assert_lookup(&reopened, 6, &["updated"]);
        assert!(reopened.drop_index("pending").unwrap());
        assert!(!private_entry(&reopened, &reservation, "updated", 6));
    }

    #[test]
    fn publication_failure_restores_private_in_memory_ownership() {
        let root = tempfile::tempdir().unwrap();
        let reservation = seed_ready(root.path());
        let token = CancellationToken::uncancelable();
        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        validate(&mut db, &reservation, &token);
        let publication = db
            .begin_paged_concurrent_index_publication(&reservation, &token)
            .unwrap();
        let fault =
            bicdb_page::test_faults::arm_io_failure("index_catalog.rename", root.path(), 1, false);
        assert!(matches!(
            db.try_publish_paged_concurrent_index(&publication, &token),
            Err(BicDbError::WriteFailed { site, .. }) if site == "index_catalog.rename"
        ));
        assert!(db.indexes.is_empty());
        assert!(db.btree_bindings.lock().is_empty());
        assert_eq!(
            db.owned_reservation(&reservation).unwrap().phase,
            publication.reservation.phase
        );
        assert_eq!(publication.paged.resolve_index_name("pending"), "pending");
        drop(fault);
        drop(publication);
        drop(db);

        let mut reopened = BicDb::open_with_config(root.path(), config()).unwrap();
        assert!(reopened
            .lookup_index("pending", &[IndexValue::from(2)])
            .is_err());
        let publication = reopened
            .begin_paged_concurrent_index_publication(&reservation, &token)
            .unwrap();
        assert!(reopened
            .try_publish_paged_concurrent_index(&publication, &token)
            .unwrap());
        assert_lookup(&reopened, 2, &["updated"]);
    }

    #[test]
    #[ignore = "subprocess crash fixture"]
    fn publication_crash_child() {
        let root = std::env::var_os("BICDB_TEST_PRIVATE_PUBLICATION_ROOT").unwrap();
        let mut db = BicDb::open_with_config(Path::new(&root), config()).unwrap();
        let reservation = db.paged_concurrent_index_reservations["pending"].clone();
        let token = CancellationToken::uncancelable();
        let publication = db
            .begin_paged_concurrent_index_publication(&reservation, &token)
            .unwrap();
        eprintln!("entering the private publication switch");
        let _ = db.try_publish_paged_concurrent_index(&publication, &token);
        panic!("child missed the publication crash cut");
    }

    #[test]
    fn publication_catalog_switch_reopens_as_private_or_bound() {
        for (cut, published, sql_owned) in [
            ("index_catalog.after_sync", false, false),
            ("index_catalog.after_dir_sync", true, false),
            ("index_catalog.after_sync", false, true),
            ("index_catalog.after_dir_sync", true, true),
        ] {
            let root = tempfile::tempdir().unwrap();
            let identity = sql_owned.then(|| PagedConcurrentSqlIndexIdentity {
                schema_name: "public".into(),
                index_name: "pending".into(),
                index_oid: 1_000_008,
                table_oid: 33_008,
            });
            let reservation = seed_ready_with_sql_identity(root.path(), identity.clone());
            let token = CancellationToken::uncancelable();
            {
                let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
                validate(&mut db, &reservation, &token);
            }
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--ignored",
                    "--exact",
                    "db::paged_concurrent_index::publication::tests::publication_crash_child",
                    "--nocapture",
                ])
                .current_dir(root.path())
                .env("BICDB_TEST_PRIVATE_PUBLICATION_ROOT", root.path())
                .env("BICDB_TEST_CRASH_AT", cut)
                .output()
                .unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                stderr.contains("entering the private publication switch"),
                "{stderr}"
            );
            assert!(
                !stderr.contains("child missed the publication crash cut"),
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
                db.owned_reservation(&reservation).is_err(),
                published && !sql_owned
            );
            if let Some(identity) = identity {
                let observed = db
                    .resolve_paged_concurrent_sql_index("public", "pending")
                    .unwrap()
                    .unwrap();
                assert_eq!(observed.identity, identity);
                assert_eq!(observed.run_id, reservation.run_id);
                assert!(observed.state.ready && observed.state.live);
                assert_eq!(observed.state.valid, published);
            }
            assert_eq!(
                db.lookup_index("pending", &[IndexValue::from(2)]).is_ok(),
                published
            );
            db.insert("items", row("updated", 7)).unwrap();
            if !published {
                let publication = db
                    .begin_paged_concurrent_index_publication(&reservation, &token)
                    .unwrap();
                assert!(db
                    .try_publish_paged_concurrent_index(&publication, &token)
                    .unwrap());
            }
            assert_lookup(&db, 2, &[]);
            assert_lookup(&db, 7, &["updated"]);
        }
    }
}
