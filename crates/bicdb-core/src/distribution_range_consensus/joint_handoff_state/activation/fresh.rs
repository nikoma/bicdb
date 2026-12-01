//! One complete fresh open execution boundary. Every external check precedes
//! the local native journal scope; all local checks then share that REAL lock.
use super::*;

#[cfg(test)]
mod test_cuts;

impl NativeJointCatalogueActivationReceipt {
    fn require_current_with_scope(
        &self,
        scope: &crate::db::NativeJointBridgeReadScope<'_>,
        store: &RangeWriteStore,
        reuse_protected_closed_lineage: bool,
    ) -> Result<()> {
        #[cfg(not(feature = "tls-replication"))]
        let _ = reuse_protected_closed_lineage;
        let require_writer = || {
            #[cfg(feature = "tls-replication")]
            if reuse_protected_closed_lineage
                && matches!(
                    &self.writer_domain,
                    crate::db::NativeJointWriterDomain::Closed(_)
                )
            {
                return self.require_original_writer_current_with(|domain| {
                    domain.require_current_in_open_scope(scope, store, &self.activated.range)
                });
            }
            self.require_original_writer_current(scope.database(), store)
        };
        require_writer()?;
        let fact = NativeJointCatalogueActivationFact {
            store_open_id: self.store_open_id,
            activated: self.activated.clone(),
            native: self.native.clone(),
        };
        fact.require_current_with_scope(scope, store)?;
        require_writer()
    }
}
impl RangeWriteStore {
    pub(super) fn recover_fresh_native_joint_activation(
        &self,
        database: &crate::BicDb,
        admission: &NativeJointOpenAdmission,
    ) -> Result<Option<NativeJointCatalogueActivationReceipt>> {
        let part = std::cell::Cell::new(std::time::Instant::now());
        let traced = |what: &str| {
            crate::distribution_native_host::range_move_trace(
                part.replace(std::time::Instant::now()),
                || format!("native open recovery part: {what}"),
            )
        };
        admission.require_live()?;
        let native = admission.native_receipt();
        let range = native.data().old_range().id;
        let missing_activation = self
            .catalog
            .native_joint_handoffs
            .as_ref()
            .and_then(|m| m.get(&range))
            .and_then(|s| s.serving_activation.as_ref())
            .is_none();
        // The new-publication path will prove its own current MStore point
        // at the final boundary. Absence grants no recovery permission.
        if !missing_activation || !admission.has_protected_remote_open_window() {
            admission
                .committed()
                .require_native_publication_metadata(database, self)?;
        }
        if missing_activation {
            return Ok(None);
        }
        traced("existing activation and metadata");
        let recovery_only =
            admission.is_protected_remote_open() && !admission.has_protected_remote_open_window();
        let (writer, writer_root, writer_domain) = if recovery_only {
            admission.original_phase_owner_and_domain_for_activation(database, self)?
        } else {
            let (writer, writer_root) =
                admission.original_phase_owner_for_activation(database, self)?;
            let writer_domain = admission.original_writer_domain_for_activation(database, self)?;
            (writer, writer_root, writer_domain)
        };
        admission.require_external_publications_current()?;
        traced("writer and final foreign boundary");
        #[cfg(test)]
        let mut scope_trace = crate::distribution_range_handoff::NativeJointPhaseTrace::new(
            "open-final-native-scope-and-local-proof",
            &self.catalog.node_id,
            admission.cancellation(),
        );
        let scope = native.current_read_scope(database)?;
        traced("native journal scope");
        admission.require_local_native_scope(&scope, self)?;
        #[cfg(test)]
        {
            scope_trace.complete();
            drop(scope_trace);
        }
        admission
            .committed()
            .require_current_with_native_read_scope(&scope)?;
        traced("local preparation and post-quorum decision");
        let fact = self
            .observe_native_joint_activation_fact_with_scope(&scope, native.clone())?
            .ok_or_else(|| {
                range_write_error("exact native activation disappeared during local recovery")
            })?;
        self.require_joint_open_phase_not_released(&fact)?;
        traced("durable activation fact");
        writer.require_store(&writer_root, self.open_id)?;
        let receipt = NativeJointCatalogueActivationReceipt {
            store_open_id: fact.store_open_id,
            activated: fact.activated,
            native: fact.native,
            writer,
            writer_domain,
            writer_root,
            cancellation: admission.cancellation().clone(),
        };
        if recovery_only {
            // The fact was just read and checked against this immutable
            // Store and the same still-held native journal. The receipt only
            // transfers that checked fact; re-prove its original writer
            // while the scope is still held.
            receipt.require_original_writer_current(database, self)?;
        } else {
            receipt.require_current_with_scope(&scope, self, false)?;
        }
        traced("original writer rechecked");
        admission.require_live()?;
        admission
            .committed()
            .require_native_publication_metadata(database, self)?;
        // The decision to recover the earlier attempt's exact activation.
        admission.pass_recovery_point()?;
        let _version = admission.committed().native_publication_guard()?;
        traced("final metadata and recovery point");
        Ok(Some(receipt))
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn persist_fresh_native_joint_activation(
        &mut self,
        database: &crate::BicDb,
        admission: &NativeJointOpenAdmission,
        original: &crate::distribution_range_handoff::CommittedNativeJointDecisionObservation,
        catalogue: &NativeJointBridgeCatalogue,
        image: Option<&dyn NativeJointImageMaterialization>,
        frozen: &FrozenRangeMutationPermit,
        parent: &CancellationToken,
    ) -> Result<NativeJointCatalogueActivationReceipt> {
        parent.check()?;
        let part = std::cell::Cell::new(std::time::Instant::now());
        let traced = |what: &str| {
            crate::distribution_native_host::range_move_trace(
                part.replace(std::time::Instant::now()),
                || format!("native open activation part: {what}"),
            )
        };
        let (writer, writer_root, writer_domain) = if admission.has_protected_remote_open_window() {
            admission.original_phase_owner_and_domain_for_activation(database, self)?
        } else {
            let (writer, writer_root) =
                admission.original_phase_owner_for_activation(database, self)?;
            let writer_domain = admission.original_writer_domain_for_activation(database, self)?;
            (writer, writer_root, writer_domain)
        };

        // Nonwaiting cross-service checks happen BEFORE this local journal.
        #[cfg(test)]
        let mut external_trace = crate::distribution_range_handoff::NativeJointPhaseTrace::new(
            "open-final-external-before-journal",
            &self.catalog.node_id,
            admission.cancellation(),
        );
        admission.require_external_publications_current()?;
        #[cfg(test)]
        {
            external_trace.complete();
            drop(external_trace);
        }
        #[cfg(test)]
        test_cuts::after_external()?;
        traced("writer and final foreign boundary");
        let native = admission.native_receipt();
        let data = admission.data();
        let range = data.old_range().id;
        #[cfg(test)]
        let mut scope_trace = crate::distribution_range_handoff::NativeJointPhaseTrace::new(
            "open-final-native-scope-and-local-proof",
            &self.catalog.node_id,
            admission.cancellation(),
        );
        let scope = native.current_read_scope(database)?;
        admission.require_local_native_scope(&scope, self)?;
        #[cfg(test)]
        {
            scope_trace.complete();
            drop(scope_trace);
        }
        admission
            .committed()
            .require_current_with_native_read_scope(&scope)?;
        scope.require_prepared_frozen(admission.local_preparation(), frozen)?;
        traced("native scope and local proofs");
        self.require_native_catalog_durability(database.data_path())?;
        self.require_native_joint_host_base(database, data.old_range().id)?;
        if native.local_node_id() != &self.catalog.node_id || data != original.data() {
            return Err(range_write_error(
                "fresh native activation changed exact local member/decision",
            ));
        }
        // Full opaque catalogue digest was just revalidated by the local
        // preparation check. Verify EVERY captured resolved decision directly
        // against the same locked immutable native spine; never export/rescan
        // the entire source lineage once per retained command.
        scope.require_prepared_catalogue_history(catalogue, admission, parent)?;
        traced("catalogue history");
        let candidate = NativeJointCatalogueActivation::from_actual(&native)?;
        let existing = self
            .catalog
            .native_joint_handoffs
            .as_ref()
            .and_then(|m| m.get(&range))
            .and_then(|s| s.serving_activation.as_ref())
            .cloned();
        if let Some(existing) = &existing {
            if existing != &candidate || self.catalog.image_install_intents.contains_key(&range) {
                return Err(range_write_error(
                    "fresh activation changed existing protected point/intent",
                ));
            }
        }
        let gate = database.range_mutation_gate();
        gate.validate_quiescent_frozen(range, frozen)?;
        let controlled = gate.try_controlled_mutation(frozen)?;
        gate.validate(range, &RangeMutationAuthority::Controlled(&controlled))?;
        writer_domain.require_current_in_open_scope(&scope, self, data.activation_range())?;
        admission
            .committed()
            .require_native_publication_metadata(database, self)?;
        let state = self
            .catalog
            .native_joint_handoffs
            .as_mut()
            .and_then(|m| m.get_mut(&range))
            .ok_or_else(|| range_write_error("fresh activation lost durable joint decision"))?;
        if state.global_decision_sha256.as_deref() != Some(data.checksum_sha256())
            || state.session_id != data.promise().session_id
            || state.nonce != data.promise().nonce
        {
            return Err(range_write_error(
                "fresh activation changed permanent plan/session/nonce",
            ));
        }
        // Commit point: every other member's frame is live immediately
        // before the activation is written, and gates nothing after it.
        traced("writer domain and gate");
        admission.pass_commit_point()?;
        self.recovery_persistence_uncertain = true;
        state.serving_activation = Some(candidate.clone());
        // Missing raw log is possible only at an actually verified genesis
        // cut; the local scope/opaque catalogue checks above reject a nonzero
        // native prefix with such missing raw history.
        self.catalog
            .ranges
            .entry(range)
            .or_insert_with(|| RangeWriteLog {
                current_epoch: data.activation_range().epoch,
                last_index: 0,
                resolved_through: 0,
                compacted_through: 0,
                entries: BTreeMap::new(),
            })
            .current_epoch = data.activation_range().epoch;
        if existing.is_none() && image.is_some() {
            self.catalog.image_install_intents.remove(&range);
        }
        let persisted = self.persist_native_joint(database, range);
        #[cfg(test)]
        eprintln!("ACTUAL_JOINT_OPEN_CATALOGUE_PERSIST node={} success={} uncertain={} range={} scoped=true",self.catalog.node_id,persisted.is_ok(),self.recovery_persistence_uncertain,range);
        persisted?;
        traced("catalogue persisted");
        self.recovery_persistence_uncertain = false;
        drop(controlled);
        #[cfg(test)]
        test_cuts::after_persist()?;
        writer.require_store(&writer_root, self.open_id)?;
        let receipt = NativeJointCatalogueActivationReceipt {
            store_open_id: self.open_id,
            activated: candidate,
            native: native.clone(),
            writer,
            writer_domain,
            writer_root,
            cancellation: admission.cancellation().clone(),
        };
        // The journal and Store still bind the lineage used by the pre-write
        // CLOSED check. Keep both writer checks around the durable fact.
        receipt.require_current_with_scope(
            &scope,
            self,
            admission.has_protected_remote_open_window(),
        )?;
        admission.require_live()?;
        admission
            .committed()
            .require_native_publication_metadata(database, self)?;
        parent.check()?;
        let _version = admission.committed().native_publication_guard()?;
        traced("post-write proofs");
        Ok(receipt)
    }
}
