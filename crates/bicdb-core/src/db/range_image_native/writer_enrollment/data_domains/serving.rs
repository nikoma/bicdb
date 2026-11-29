//! SAME-State necessary Serving DATA policy, after real all-released proofs.
//! This publishes no coordinator Ready, APP ingress or Strong-read result.
use super::*;
use crate::distribution_range_handoff::NativeJointServingPolicyAdmission;

pub(crate) struct NativeWriterServingDomainPublication {
    closed: Arc<NativeClosedWriterDomain>,
    publication: Publication,
}
enum Publication {
    Unwritten,
    Prepared(ServingDomainRecord),
    Uncertain(ServingDomainRecord),
    NativeVerified(Arc<VerifiedServingDomain>),
    Published(Arc<VerifiedServingDomain>),
}
impl NativeClosedWriterDomain {
    pub(crate) fn begin_serving_publication(
        self: &Arc<Self>,
    ) -> Result<NativeWriterServingDomainPublication> {
        self.require_lifetime()?;
        Ok(NativeWriterServingDomainPublication {
            closed: self.clone(),
            publication: Publication::Unwritten,
        })
    }
}
impl NativeWriterServingDomainPublication {
    pub(crate) fn publication_unresolved(&self) -> bool {
        matches!(&self.publication, Publication::Uncertain(_))
    }
    pub(crate) fn verified(&self) -> bool {
        matches!(&self.publication, Publication::Published(_))
    }
    /// Only an unwritten attempt creates its durable policy from this admission's
    /// first-window audit. A reconciled attempt can still own an earlier audit.
    #[cfg(feature = "tls-replication")]
    pub(crate) fn advance_with_first_window(
        &mut self,
        admission: &NativeJointServingPolicyAdmission,
        policy: &NativeWriterDataDomainPolicy,
    ) -> Result<Option<String>> {
        let unwritten = matches!(&self.publication, Publication::Unwritten);
        self.advance(admission, policy)?;
        match &self.publication {
            Publication::Published(actual) if unwritten => {
                Ok(Some(actual.record.checksum_sha256.clone()))
            }
            _ => Ok(None),
        }
    }

    /// A fresh second window has already checked the actual local release and
    /// all peers. Reread this attempt's exact publication under its own local
    /// admission before reporting completion of a retained window.
    #[cfg(feature = "tls-replication")]
    pub(crate) fn require_retained_publication_current(
        &self,
        checksum_sha256: &str,
        generation: Uuid,
        activation: &crate::distribution_range_consensus::NativeJointCatalogueActivationFact,
        token: &crate::CancellationToken,
    ) -> Result<()> {
        token.check()?;
        self.closed.require_lifetime()?;
        let Publication::Published(actual) = &self.publication else {
            return Err(invalid(
                "Serving writer has no retained verified publication",
            ));
        };
        let writer = &self.closed.writer;
        let record = &actual.record;
        if record.checksum_sha256 != checksum_sha256
            || record.released_generation != generation
            || record.catalogue_activation_sha256 != activation.activation_sha256()?
            || record.native_bridge_sha256 != activation.native().checksum_sha256()
        {
            return Err(invalid(
                "Serving writer retained policy or armed generation changed",
            ));
        }
        let service = self
            .closed
            .service
            .upgrade()
            .ok_or_else(|| invalid("Serving original service ended before confirmation"))?;
        let service = service
            .try_lock()
            .ok_or_else(|| invalid("Serving original service busy before confirmation"))?;
        let database = service.database();
        let db = database
            .try_read()
            .ok_or_else(|| invalid("Serving original DB busy before confirmation"))?;
        let _admission = db
            .serializable_commit_admission
            .try_write()
            .ok_or_else(|| invalid("Serving confirmation admission busy"))?;
        let hook = db
            .commit_admission
            .try_read()
            .ok_or_else(|| invalid("Serving original hook busy before confirmation"))?;
        writer.require_borrowed_original_hook(&db, &hook)?;
        service.with_writer_data_domain_store(&db, |store| {
            if store.native_writer_store_open_id() != record.original.store_open_id
                || !Arc::ptr_eq(writer, &store.native_writer_host_state()?)
            {
                return Err(invalid(
                    "Serving writer confirmation changed actual Store/State",
                ));
            }
            let _journal = db.try_native_image_journal()?;
            require_serving_record_current(&db, writer, record)?;
            let domains = writer
                .data_domains
                .try_read()
                .ok_or_else(|| invalid("Serving actual range policy slots busy"))?;
            if domains.pending.contains(&record.range.id)
                || !domains
                    .serving
                    .get(&record.range.id)
                    .is_some_and(|current| Arc::ptr_eq(current, actual))
            {
                return Err(invalid("Serving writer verified publication changed"));
            }
            store.require_native_joint_open_continuity(activation, &actual.continuity)?;
            if actual.continuity.released_generation()? != generation {
                return Err(invalid("Serving writer actual armed generation changed"));
            }
            self.closed.require_lifetime()?;
            token.check()
        })
    }

    pub(crate) fn advance(
        &mut self,
        admission: &NativeJointServingPolicyAdmission,
        policy: &NativeWriterDataDomainPolicy,
    ) -> Result<()> {
        self.closed.require_lifetime()?;
        policy.require_owned_metadata_current()?;
        let started = std::time::Instant::now();
        // No engine or metadata-store guard spans this complete external sweep.
        admission.require_external_current()?;
        let actual = self
            .closed
            .service
            .upgrade()
            .ok_or_else(|| invalid("Serving writer actual service ended"))?;
        let result = {
            let service = actual
                .try_lock()
                .ok_or_else(|| invalid("Serving writer service busy"))?;
            let database = service.database();
            let db = database
                .try_read()
                .ok_or_else(|| invalid("Serving writer DB busy"))?;
            self.advance_local(&db, &actual, &service, admission, policy)
        };
        crate::distribution_native_host::range_move_trace(started, || {
            format!(
                "writer policy: local native publication/readback ok={}",
                result.is_ok()
            )
        });
        let started = std::time::Instant::now();
        let post = policy.require_owned_metadata_current();
        result?;
        post?;
        crate::distribution_native_host::range_move_trace(started, || {
            "writer policy: outside-store metadata postcheck".into()
        });
        self.closed.require_lifetime()?;
        policy.require_live()?;
        admission.require_live()?;
        let actual = match &self.publication {
            Publication::NativeVerified(actual) | Publication::Published(actual) => actual.clone(),
            _ => {
                return Err(invalid(
                    "Serving writer publication has no actual verified native receipt",
                ))
            }
        };
        if actual.continuity.released_generation()? != actual.record.released_generation {
            return Err(invalid(
                "Serving writer open generation changed after owned MStore postcheck",
            ));
        }
        self.closed.writer.require_lifetime()?;
        // Reborrow the actual SAME DB/service/Store/hook/journal and native
        // released cut after the outside-engine MStore postcheck. This proof
        // cannot be replaced by a cached boolean/receipt or another State.
        let service = self
            .closed
            .service
            .upgrade()
            .ok_or_else(|| invalid("Serving original service ended before publish"))?;
        let service_guard = service
            .try_lock()
            .ok_or_else(|| invalid("Serving original service busy before publish"))?;
        let database = service_guard.database();
        let db = database
            .try_read()
            .ok_or_else(|| invalid("Serving original DB busy before publish"))?;
        let _admission = db
            .serializable_commit_admission
            .try_write()
            .ok_or_else(|| invalid("Serving publication admission busy"))?;
        let hook = db
            .commit_admission
            .try_read()
            .ok_or_else(|| invalid("Serving original hook busy before publish"))?;
        self.closed
            .writer
            .require_borrowed_original_hook(&db, &hook)?;
        policy.require_local(&db, &service, self.closed.slot.id())?;
        let physical = admission.native().historical_cut_scope(&db)?;
        service_guard.with_writer_data_domain_store(&db, |store| {
            admission.require_local_with_store_scope(store, &physical)?;
            if admission.is_protected_remote_policy() {
                require_serving_record_current_in_release_scope(
                    &physical,
                    &self.closed.writer,
                    &actual.record,
                )?;
            } else {
                require_serving_record_current(&db, &self.closed.writer, &actual.record)?;
            }
            let mut domains = self
                .closed
                .writer
                .data_domains
                .try_write()
                .ok_or_else(|| invalid("Serving actual range policy slots busy"))?;
            let retired;
            {
                let _policy_version = policy.publication_version_guard()?;
                let _phase_version = admission.native_publication_guard()?;
                let old_domain = domains
                    .serving
                    .insert(self.closed.range().id, actual.clone());
                let old_recovered = domains.recovered.remove(&self.closed.range().id);
                domains.pending.remove(&self.closed.range().id);
                let old_attempt = std::mem::replace(
                    &mut self.publication,
                    Publication::Published(actual.clone()),
                );
                retired = (old_domain, old_recovered, old_attempt);
            }
            drop(retired);
            Ok(())
        })
    }
    fn advance_local(
        &mut self,
        db: &BicDb,
        actual_service: &Arc<parking_lot::Mutex<crate::ClusterDataNodeService>>,
        service: &crate::ClusterDataNodeService,
        admission: &NativeJointServingPolicyAdmission,
        policy: &NativeWriterDataDomainPolicy,
    ) -> Result<()> {
        service.with_writer_data_domain_store(db, |store| {
            self.advance_with_store(db, actual_service, service, admission, policy, store)
        })
    }
    fn advance_with_store(
        &mut self,
        db: &BicDb,
        actual_service: &Arc<parking_lot::Mutex<crate::ClusterDataNodeService>>,
        service: &crate::ClusterDataNodeService,
        admission: &NativeJointServingPolicyAdmission,
        policy: &NativeWriterDataDomainPolicy,
        store: &crate::distribution_range_consensus::RangeWriteStore,
    ) -> Result<()> {
        let writer = self.closed.writer.clone();
        let protected_remote = admission.is_protected_remote_policy();
        if protected_remote {
            self.closed.require_lifetime()?;
        } else {
            self.closed
                .require_current_for_store(db, store, self.closed.range())?;
        }
        policy.require_local(db, actual_service, self.closed.slot.id())?;
        if !Weak::ptr_eq(&policy.metadata_owner(), &self.closed.metadata)
            || policy.metadata_store_id() != self.closed.record.metadata_store_id
            || admission.data() != self.closed.data()
            || admission.local_node_id() != &writer.record.facts.local_node_id
        {
            return Err(invalid(
                "Serving writer publication changed original MStore/decision/local member",
            ));
        }
        policy.facts().require_range(self.closed.range())?;
        if protected_remote {
            admission.require_local_writer_identity(actual_service, service, &writer)?;
        } else {
            admission.require_local_current(actual_service, service, db, &writer)?;
        }
        let continuity = admission.observe_local_continuity(store)?;
        let generation = continuity.released_generation()?;
        let quorum = admission.open_quorum_audit()?;
        let post_metadata = policy.joint_domain_audit(self.closed.data())?;
        let counterpoint = admission.post_metadata_audit()?;
        let old: HostMetadataReadAcquireResponse = serde_json::from_value(counterpoint)?;
        if policy.metadata_term() < old.evidence.term
            || policy.metadata_read_index() < old.evidence.read_index
            || policy.metadata_context_id() == old.evidence.context_id
        {
            return Err(invalid(
                "Serving writer OWN/MStore acquisition must follow actual all-released post-MQ",
            ));
        }
        if let Publication::NativeVerified(actual) | Publication::Published(actual) =
            &self.publication
        {
            // Protected retries do no native write here. The exact audit is
            // reread again under the final scope after the MStore postcheck,
            // before the caller can publish or report anything.
            if !protected_remote {
                require_serving_record_current(db, &writer, &actual.record)?;
            }
            actual.continuity.released_generation()?;
            if matches!(&self.publication, Publication::Published(_)) {
                let cached = writer
                    .data_domains
                    .read()
                    .serving
                    .get(&self.closed.range().id)
                    .cloned()
                    .ok_or_else(|| invalid("Serving writer verified cache disappeared"))?;
                if !Arc::ptr_eq(&cached, actual) {
                    return Err(invalid("Serving writer verified cache changed"));
                }
            }
            return Ok(());
        }
        let _admission = db
            .serializable_commit_admission
            .try_write()
            .ok_or_else(|| invalid("Serving writer admission busy"))?;
        if !protected_remote {
            self.closed
                .require_current_for_store(db, store, self.closed.range())?;
            admission.require_local_current(actual_service, service, db, &writer)?;
        }
        let record = {
            let journal = db.try_native_image_journal()?;
            let physical = if protected_remote {
                let scope = admission
                    .native()
                    .historical_cut_scope_under_journal(db, &journal)?;
                self.closed.require_current_for_store_with_scope(
                    db,
                    store,
                    self.closed.range(),
                    Some(ClosedWriterReadScope::Release(&scope)),
                )?;
                admission.require_local_with_store_scope(store, &scope)?;
                Some(scope)
            } else {
                None
            };
            if matches!(&self.publication, Publication::Unwritten) {
                let existing: Option<ServingDomainRecord> = db.read_native_range_image_record(
                    &serving_current(writer.record.generation, self.closed.range().id),
                )?;
                if existing.as_ref().is_some_and(|record| {
                    Some(&record.checksum_sha256)
                        != self.closed.record.previous_serving_sha256.as_ref()
                }) {
                    return Err(invalid(
                        "Serving writer cannot adopt a foreign or unretained native publication",
                    ));
                }
                self.publication = Publication::Prepared(ServingDomainRecord {
                    version: 1,
                    sequence: next_sequence(db, &writer.record)?,
                    original: OriginalWriterBinding::from_actual(&writer.record),
                    closed_sha256: self.closed.record.checksum_sha256.clone(),
                    decision_sha256: self.closed.data().checksum_sha256().into(),
                    range: self.closed.range().clone(),
                    local: self.closed.record.local.clone(),
                    native_bridge_sha256: admission.native().checksum_sha256().into(),
                    catalogue_activation_sha256: admission.activation().activation_sha256()?,
                    released_generation: generation,
                    open_quorum_audit: quorum,
                    post_metadata_audit: post_metadata,
                    native_page_xid: 0,
                    checksum_sha256: String::new(),
                });
            }
            let record = match &self.publication {
                Publication::Prepared(r) | Publication::Uncertain(r) => r.clone(),
                _ => return Err(invalid("Serving writer lost retained publication")),
            };
            if record.released_generation != generation
                || record.native_bridge_sha256 != admission.native().checksum_sha256()
                || record.catalogue_activation_sha256
                    != admission.activation().activation_sha256()?
            {
                return Err(invalid(
                    "Serving writer fresh reconciliation replaced original open/native activation",
                ));
            }
            writer
                .data_domains
                .write()
                .pending
                .insert(self.closed.range().id);
            if matches!(&self.publication, Publication::Prepared(_)) {
                let mut record = record;
                record.sequence = next_sequence(db, &writer.record)?;
                let hook = db
                    .commit_admission
                    .try_read()
                    .ok_or_else(|| invalid("Serving writer hook busy"))?;
                writer.require_borrowed_original_hook(db, &hook)?;
                db.in_paged_transaction(|paged, xid| {
                    policy.require_local(db, actual_service, self.closed.slot.id())?;
                    self.closed.require_lifetime()?;
                    admission.require_live()?;
                    writer.require_borrowed_original_hook(db, &hook)?;
                    record.native_page_xid = xid;
                    record.checksum_sha256 = record.checksum()?;
                    record.validate(&writer.record)?;
                    let mut counter = AuditCounter {
                        version: 1,
                        original: record.original.clone(),
                        sequence: record.sequence,
                        checksum_sha256: String::new(),
                    };
                    counter.checksum_sha256 = counter.checksum()?;
                    for (key, bytes) in [
                        (
                            counter_key(writer.record.generation),
                            bounded_json(&counter, 16 * 1024)?,
                        ),
                        (
                            archive(writer.record.generation, record.sequence),
                            bounded_json(&record, MAX_AUDIT_BYTES)?,
                        ),
                        (
                            serving_current(writer.record.generation, self.closed.range().id),
                            bounded_json(&record, MAX_AUDIT_BYTES)?,
                        ),
                    ] {
                        paged
                            .store()
                            .put(xid, &native_key(&key), &bytes)
                            .map_err(|e| BicDbError::PagedStorage(e.to_string()))?;
                    }
                    policy.require_local(db, actual_service, self.closed.slot.id())?;
                    self.closed.require_lifetime()?;
                    admission.require_live()?;
                    // Uncertain only from here: an error returned above aborts
                    // this transaction, so nothing of it is durable and the
                    // attempt stays Prepared (the next one takes a fresh
                    // sequence). Marked uncertain earlier, an attempt refused by
                    // a postcheck kept a record whose sequence the durable
                    // accounting never reached, and every later attempt refused
                    // with "accounting regressed". From here only the commit can
                    // fail, and its outcome is unknown.
                    self.publication = Publication::Uncertain(record.clone());
                    Ok(())
                })?
                .ok_or_else(|| invalid("Serving writer lost actual native page store"))?;
                drop(hook);
            }
            let record = match &self.publication {
                Publication::Uncertain(r) => r.clone(),
                _ => return Err(invalid("Serving writer attempted audit unavailable")),
            };
            if let Some(scope) = physical {
                // This page transaction writes only the writer audit records. The
                // same journal and Store still protect the native historical cut
                // and both observations. Read back the exact WAL result and
                // re-prove both local observations against that still-held cut.
                require_serving_record_current_in_release_scope(&scope, &writer, &record)?;
                admission.require_local_with_store_scope(store, &scope)?;
            } else {
                require_serving_record_current(db, &writer, &record)?;
            }
            record
        };
        if !protected_remote {
            // This path acquires its own journal after the audit guard ends.
            admission.require_local_current(actual_service, service, db, &writer)?;
        }
        policy.require_local(db, actual_service, self.closed.slot.id())?;
        let continuity = admission.observe_local_continuity(store)?;
        if continuity.released_generation()? != record.released_generation {
            return Err(invalid(
                "Serving writer released generation changed before cache publication",
            ));
        }
        let verified = Arc::new(VerifiedServingDomain { record, continuity });
        // Keep the selected-range refusal until the OUTSIDE-engine protected
        // MStore postcheck succeeds. A native receipt alone is not the cache.
        self.publication = Publication::NativeVerified(verified);
        Ok(())
    }
}
