//! Durable same-voter activation. No decoder, caller list or stage alone arms
//! an open: Runtime must still consume the actual owned pin/freeze LAST.
use super::*;
use crate::distribution_range_recovery::{NativeCompletionQuorum, RecoveryRoleAdmission};
use native_ready_completion::NativeCompletedPoint;
use recovery_state::RecoveryFencePhase;
pub(super) const NATIVE_ACTIVATED_FORMAT: u32 = 9;
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct NativeActivatedPoint {
    pub(super) completed: NativeCompletedPoint,
    pub(super) completed_catalog_sha256: String,
    pub(super) completion_quorum_sha256: String,
    pub(super) native_activation_sha256: String,
}
impl NativeActivatedPoint {
    pub(super) fn validate(&self) -> Result<()> {
        self.completed.validate()?;
        if [
            &self.completed_catalog_sha256,
            &self.completion_quorum_sha256,
            &self.native_activation_sha256,
        ]
        .iter()
        .any(|s| s.len() != 64 || !s.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            return Err(range_write_error("damaged native activation commitment"));
        }
        Ok(())
    }
    pub(super) fn checksum(&self) -> Result<String> {
        self.validate()?;
        Ok(hex::encode(Sha256::digest(serde_json::to_vec(self)?)))
    }
}
#[derive(Debug)]
pub(crate) struct NativeActivationReceipt {
    store_open_id: Uuid,
    scope: RecoveryFenceScope,
    activated: NativeActivatedPoint,
    native: crate::db::NativeRecoveredServingReceipt,
    native_decision: crate::db::NativeActivationDecisionReceipt,
    quorum: NativeCompletionQuorum,
}
impl NativeActivationReceipt {
    pub(crate) fn scope(&self) -> &RecoveryFenceScope {
        &self.scope
    }
    pub(crate) fn store_open_id(&self) -> Uuid {
        self.store_open_id
    }
    pub(crate) fn activation_sha256(&self) -> Result<String> {
        self.activated.checksum()
    }
    pub(crate) fn native_serving_sha256(&self) -> &str {
        &self.activated.completed.native_serving_sha256
    }
    pub(crate) fn require_current(
        &self,
        db: &crate::BicDb,
        store: &RangeWriteStore,
        prepared: &PreparedNativeRecoveryReady,
        fresh: &RecoveryRoleAdmission,
    ) -> Result<()> {
        self.quorum
            .require_prepared_identity_point(prepared, fresh)?;
        self.scope.require_role(fresh)?;
        self.native.require_current(db)?;
        self.native_decision.require_current(db)?;
        if self.native_decision.checksum_sha256() != self.activated.native_activation_sha256
            || self.native_decision.completion_quorum_sha256()
                != self.activated.completion_quorum_sha256
            || self.native_decision.native_serving_sha256() != self.native.checksum_sha256()
            || !self.native_decision.scope().same_session(&self.scope)
        {
            return Err(range_write_error(
                "activation receipt differs from its protected native-WAL decision",
            ));
        }
        prepared.require_activated_materialization(db, store, fresh)?;
        let joint = if matches!(
            fresh.purpose(),
            crate::distribution_consensus::MetadataRecoveryRolePurpose::CurrentJointRecovery { .. }
        ) {
            Some(store.require_fenced_current_joint_recovery_domain(
                db,
                fresh,
                prepared.physical_for_completion_scope().actual_frozen(),
            )?)
        } else {
            None
        };
        store.require_native_activation_control(self.scope.range_id, joint.as_ref())?;
        if self.store_open_id != store.open_id
            || !self.scope.same_session(prepared.scope())
            || !matches!(&store.catalog.recovery_fences[&self.scope.range_id].phase,RecoveryFencePhase::NativeActivated(a) if a==&self.activated)
        {
            return Err(range_write_error(
                "activation receipt has stale actual native/store/session identity",
            ));
        }
        Ok(())
    }
    pub(crate) fn quorum_for_activation_scope(&self) -> &NativeCompletionQuorum {
        &self.quorum
    }
    pub(crate) fn require_current_in_activation_scope(
        &self,
        scope: &crate::db::NativeActivationReadScope<'_>,
    ) -> Result<()> {
        scope.require_identity(
            scope.database(),
            scope.prepared(),
            scope.store(),
            scope.role(),
        )?;
        if !std::ptr::eq(scope.quorum(), &self.quorum) {
            return Err(range_write_error(
                "activation scope substituted actual receipt quorum",
            ));
        }
        self.scope.require_role(scope.role())?;
        scope.require_serving_receipt(&self.native)?;
        self.native_decision
            .require_current_in_activation_scope(scope)?;
        if self.native_decision.checksum_sha256() != self.activated.native_activation_sha256
            || self.native_decision.completion_quorum_sha256()
                != self.activated.completion_quorum_sha256
            || self.native_decision.native_serving_sha256() != self.native.checksum_sha256()
            || !self.native_decision.scope().same_session(&self.scope)
        {
            return Err(range_write_error(
                "activation receipt differs from its protected native-WAL decision",
            ));
        }
        scope
            .prepared()
            .require_current_in_activation_scope(scope)?;
        let store = scope.store();
        let joint = if matches!(
            scope.role().purpose(),
            crate::distribution_consensus::MetadataRecoveryRolePurpose::CurrentJointRecovery { .. }
        ) {
            Some(scope.joint()?)
        } else {
            None
        };
        store.require_native_activation_control(self.scope.range_id, joint)?;
        if self.store_open_id != store.open_id
            || !self.scope.same_session(scope.prepared().scope())
            || !matches!(&store.catalog.recovery_fences[&self.scope.range_id].phase, RecoveryFencePhase::NativeActivated(a) if a == &self.activated)
        {
            return Err(range_write_error(
                "activation receipt has stale actual native/store/session identity",
            ));
        }
        scope.parent().check()?;
        scope.role().require_live_request()
    }
}
enum NativeActivationValidation<'a> {
    Standalone,
    Owned {
        slot: &'a crate::distribution_data::RangeWriteServiceSlotGuard,
        parent: &'a CancellationToken,
    },
}
impl RangeWriteStore {
    fn require_native_activation_control(
        &self,
        range: RangeId,
        fenced_joint: Option<&crate::db::NativeCurrentJointRecoveryDomain>,
    ) -> Result<()> {
        self.require_durable_recovery_catalog()?;
        let current_joint = self.selected_current_joint_scope(range)?;
        if let Some(fact) = fenced_joint {
            if fact.binding().range.id != range
                || current_joint.is_none_or(|scope| scope.purpose != fact.purpose())
            {
                return Err(range_write_error(
                    "activation does not own the current protected joint domain",
                ));
            }
            self.require_no_catalogue_image_install(range)?;
        } else {
            self.require_no_image_install(range)?;
        }
        if (self.catalog.handoff_promises.contains_key(&range) && current_joint.is_none())
            || self.catalog.backup_fences.contains_key(&range)
        {
            return Err(range_write_error(
                "same-voter activation cannot clear handoff or backup refusal",
            ));
        }
        Ok(())
    }
    pub(crate) fn activate_native_recovery(
        &mut self,
        db: &crate::BicDb,
        prepared: &PreparedNativeRecoveryReady,
        quorum: NativeCompletionQuorum,
        fresh: &RecoveryRoleAdmission,
    ) -> Result<NativeActivationReceipt> {
        self.activate_native_recovery_with(
            db,
            prepared,
            quorum,
            fresh,
            crate::storage::write_atomic,
            NativeActivationValidation::Standalone,
        )
    }
    #[cfg(test)]
    pub(crate) fn test_activate_native_recovery_with(
        &mut self,
        db: &crate::BicDb,
        prepared: &PreparedNativeRecoveryReady,
        quorum: NativeCompletionQuorum,
        fresh: &RecoveryRoleAdmission,
        write: impl FnOnce(&Path, &[u8], bool) -> Result<()>,
    ) -> Result<NativeActivationReceipt> {
        self.activate_native_recovery_with(
            db,
            prepared,
            quorum,
            fresh,
            write,
            NativeActivationValidation::Standalone,
        )
    }
    pub(crate) fn activate_native_recovery_owned(
        &mut self,
        db: &crate::BicDb,
        prepared: &PreparedNativeRecoveryReady,
        quorum: NativeCompletionQuorum,
        fresh: &RecoveryRoleAdmission,
        slot: &crate::distribution_data::RangeWriteServiceSlotGuard,
        parent: &CancellationToken,
    ) -> Result<NativeActivationReceipt> {
        self.activate_native_recovery_with(
            db,
            prepared,
            quorum,
            fresh,
            crate::storage::write_atomic,
            NativeActivationValidation::Owned { slot, parent },
        )
    }
    fn activate_native_recovery_with(
        &mut self,
        db: &crate::BicDb,
        prepared: &PreparedNativeRecoveryReady,
        quorum: NativeCompletionQuorum,
        fresh: &RecoveryRoleAdmission,
        write: impl FnOnce(&Path, &[u8], bool) -> Result<()>,
        validation: NativeActivationValidation<'_>,
    ) -> Result<NativeActivationReceipt> {
        #[cfg(test)]
        let mut total_trace =
            crate::distribution_range_handoff::NativeJointPhaseTrace::from_deadline(
                "recovery-activate-store-total",
                fresh.local_node_id(),
                fresh.deadline(),
            );
        #[cfg(test)]
        let mut preflight_trace =
            crate::distribution_range_handoff::NativeJointPhaseTrace::from_deadline(
                "recovery-activate-store-preflight",
                fresh.local_node_id(),
                fresh.deadline(),
            );
        quorum.require_prepared_identity_point(prepared, fresh)?;
        let joint = if matches!(
            fresh.purpose(),
            crate::distribution_consensus::MetadataRecoveryRolePurpose::CurrentJointRecovery { .. }
        ) {
            Some(self.require_fenced_current_joint_recovery_domain(
                db,
                fresh,
                prepared.physical_for_completion_scope().actual_frozen(),
            )?)
        } else {
            None
        };
        let range = prepared.scope().range_id;
        if self.recovery_persistence_uncertain
            && matches!(
                self.catalog.recovery_fences.get(&range).map(|r| &r.phase),
                Some(RecoveryFencePhase::NativeActivated(_))
            )
        {
            prepared.validate_activated_refsync(db, self, fresh)?;
            self.persist_recovery_catalog()?;
        }
        self.require_native_activation_control(range, joint.as_ref())?;
        #[cfg(test)]
        {
            preflight_trace.complete();
            drop(preflight_trace);
        }
        let (activated, native, native_decision) = match &self
            .catalog
            .recovery_fences
            .get(&range)
            .ok_or_else(|| range_write_error("activation has no local completed record"))?
            .phase
        {
            RecoveryFencePhase::NativeCompleted(completed) => {
                #[cfg(test)]
                let mut materialization_trace =
                    crate::distribution_range_handoff::NativeJointPhaseTrace::from_deadline(
                        "recovery-activate-owned-completed-materialization",
                        fresh.local_node_id(),
                        fresh.deadline(),
                    );
                let native = match &validation {
                    NativeActivationValidation::Standalone => {
                        Some(prepared.require_completed_for_activation(db, self, fresh)?)
                    }
                    NativeActivationValidation::Owned { .. } => None,
                };
                #[cfg(test)]
                {
                    materialization_trace.complete();
                    drop(materialization_trace);
                }
                #[cfg(test)]
                let mut decision_trace =
                    crate::distribution_range_handoff::NativeJointPhaseTrace::from_deadline(
                        "recovery-activate-native-decision-producer",
                        fresh.local_node_id(),
                        fresh.deadline(),
                    );
                let (native, native_decision) = match &validation {
                    NativeActivationValidation::Standalone => (
                        native.expect("standalone physical producer"),
                        db.persist_native_activation_decision(prepared, self, &quorum, fresh)?,
                    ),
                    NativeActivationValidation::Owned { slot, parent } => db
                        .with_native_activation_read_scope(
                            prepared,
                            self,
                            &quorum,
                            fresh,
                            slot,
                            parent,
                            |scope| {
                                let sha = prepared.completed_serving_sha_for_activation(self)?;
                                let native = scope.observe_serving(&sha)?;
                                let decision =
                                    db.persist_native_activation_decision_in_scope(scope)?;
                                Ok((native, decision))
                            },
                        )?,
                };
                #[cfg(test)]
                {
                    decision_trace.complete();
                    drop(decision_trace);
                }
                let activated = NativeActivatedPoint {
                    completed: completed.clone(),
                    completed_catalog_sha256: self.recovery_range_catalog_sha256(range)?,
                    completion_quorum_sha256: native_decision.completion_quorum_sha256().to_owned(),
                    native_activation_sha256: native_decision.checksum_sha256().to_owned(),
                };
                (activated, native, native_decision)
            }
            RecoveryFencePhase::NativeActivated(activated) => {
                // Exact idempotent re-fsync before any new open admission. The
                // same immutable completion is not replaced by another list.
                let activated = activated.clone();
                if self.recovery_persistence_uncertain {
                    self.persist_recovery_catalog()?;
                }
                let (native, native_decision) = match &validation {
                    NativeActivationValidation::Standalone => {
                        let native = prepared.require_activated_materialization(db, self, fresh)?;
                        let p = &activated.completed.point;
                        let decision = db.observe_native_activation_decision_for_role(
                            fresh,
                            prepared.scope(),
                            &activated.native_activation_sha256,
                            &activated.completed.native_serving_sha256,
                            p.range_index(),
                            p.logical_genesis_sha256(),
                            p.logical_history_sha256(),
                        )?;
                        (native, decision)
                    }
                    NativeActivationValidation::Owned { slot, parent } => db
                        .with_native_activation_read_scope(
                            prepared,
                            self,
                            &quorum,
                            fresh,
                            slot,
                            parent,
                            |scope| {
                                let native = scope
                                    .observe_serving(&activated.completed.native_serving_sha256)?;
                                let decision = db.observe_native_activation_decision_in_scope(
                                    scope,
                                    &activated.native_activation_sha256,
                                )?;
                                Ok((native, decision))
                            },
                        )?,
                };
                if native_decision.completion_quorum_sha256() != activated.completion_quorum_sha256
                {
                    return Err(range_write_error(
                        "actual native/cataloque activation quorum commitments disagree",
                    ));
                }
                (activated, native, native_decision)
            }
            _ => {
                return Err(range_write_error(
                    "activation requires actual owned CompletedFrozen state",
                ))
            }
        };
        activated.validate()?;
        quorum.require_prepared_identity_point(prepared, fresh)?;
        self.native_activated_opens.remove(&range);
        self.recovery_persistence_uncertain = true;
        self.catalog.recovery_fences.get_mut(&range).unwrap().phase =
            RecoveryFencePhase::NativeActivated(activated.clone());
        self.catalog.format_version = self.catalog.format_version.max(NATIVE_ACTIVATED_FORMAT);
        native_ready_prepare::validate_native_prepared_catalog(&self.catalog)?;
        #[cfg(test)]
        let mut catalog_trace =
            crate::distribution_range_handoff::NativeJointPhaseTrace::from_deadline(
                "recovery-activate-catalogue-fsync",
                fresh.local_node_id(),
                fresh.deadline(),
            );
        self.persist_recovery_catalog_with(write)?;
        #[cfg(test)]
        {
            catalog_trace.complete();
            drop(catalog_trace);
            eprintln!("ACTUAL_RECOVERY_ACTIVATE_CATALOGUE_PERSISTED node={} nonce={} R={} activation_sha={} remaining_ms={}", fresh.local_node_id(), prepared.scope().recovery_nonce, prepared.range_index(), activated.native_activation_sha256, fresh.deadline().saturating_duration_since(std::time::Instant::now()).as_millis());
        }
        let receipt = NativeActivationReceipt {
            store_open_id: self.open_id,
            scope: prepared.scope().clone(),
            activated,
            native,
            native_decision,
            quorum,
        };
        #[cfg(test)]
        let mut readback_trace =
            crate::distribution_range_handoff::NativeJointPhaseTrace::from_deadline(
                "recovery-activate-catalogue-receipt-current",
                fresh.local_node_id(),
                fresh.deadline(),
            );
        match &validation {
            NativeActivationValidation::Standalone => {
                receipt.require_current(db, self, prepared, fresh)?
            }
            NativeActivationValidation::Owned { slot, parent } => {
                // A DISTINCT journal acquisition after actual catalogue fsync.
                // No preCAT currentness or native journal crosses that IO.
                db.with_native_activation_read_scope(
                    prepared,
                    self,
                    &receipt.quorum,
                    fresh,
                    slot,
                    parent,
                    |scope| {
                        #[cfg(test)]
                        scope.test_after_catalogue_entry()?;
                        receipt.require_current_in_activation_scope(scope)
                    },
                )?;
            }
        }
        #[cfg(test)]
        {
            readback_trace.complete();
            total_trace.complete();
        }
        Ok(receipt)
    }
    pub(crate) fn arm_native_activation_open(
        &mut self,
        db: &crate::BicDb,
        prepared: &PreparedNativeRecoveryReady,
        receipt: &NativeActivationReceipt,
        fresh: &RecoveryRoleAdmission,
        frozen: &crate::distribution_range_mutation::FrozenRangeMutationPermit,
    ) -> Result<()> {
        receipt.require_current(db, self, prepared, fresh)?;
        let guard = db.native_activated_open_guard(self, prepared, receipt, fresh, frozen)?;
        self.retain_native_activation_open(db, receipt, frozen, guard)
    }
    pub(crate) fn arm_native_activation_open_owned(
        &mut self,
        db: &crate::BicDb,
        prepared: &PreparedNativeRecoveryReady,
        receipt: &NativeActivationReceipt,
        fresh: &RecoveryRoleAdmission,
        frozen: &crate::distribution_range_mutation::FrozenRangeMutationPermit,
        slot: &crate::distribution_data::RangeWriteServiceSlotGuard,
        parent: &CancellationToken,
    ) -> Result<()> {
        let guard = db.with_native_activation_read_scope(
            prepared,
            self,
            receipt.quorum_for_activation_scope(),
            fresh,
            slot,
            parent,
            |scope| db.native_activated_open_guard_in_scope(scope, receipt, frozen),
        )?;
        // Guard cannot be installed before successful full scope exit. It is
        // the existing actual-open generation binding, never a scope token.
        self.retain_native_activation_open(db, receipt, frozen, guard)
    }

    fn retain_native_activation_open(
        &mut self,
        db: &crate::BicDb,
        receipt: &NativeActivationReceipt,
        frozen: &crate::distribution_range_mutation::FrozenRangeMutationPermit,
        guard: crate::db::NativeActivatedOpenGuard,
    ) -> Result<()> {
        let range = receipt.scope.range_id;
        let guard = Arc::new(guard);
        #[cfg(feature = "tls-replication")]
        if matches!(
            receipt.scope.purpose,
            crate::distribution_consensus::MetadataRecoveryRolePurpose::CurrentJointRecovery { .. }
        ) {
            if self
                .selected_current_joint_scope(range)?
                .is_none_or(|scope| !scope.same_session(&receipt.scope))
                || frozen.owner() != receipt.scope.freeze_owner()?
            {
                return Err(range_write_error(
                    "recovered writer publication changed actual activation session or freeze",
                ));
            }
            let state = &self.catalog.current_joint_recoveries.as_ref().unwrap()[&range];
            self.native_writer_host_state()?
                .bind_recovered_joint_writer_open(
                    db,
                    &state.binding,
                    frozen,
                    self.open_id,
                    &guard,
                )?;
        }
        #[cfg(not(feature = "tls-replication"))]
        let _ = (db, frozen);
        self.native_activated_opens.insert(range, guard);
        Ok(())
    }
    pub(super) fn native_activated_open_allowed(&self, range: RangeId) -> Result<()> {
        self.require_native_activation_control(range, None)?;
        self.require_native_phase_format(range)?;
        let saved = self
            .catalog
            .recovery_fences
            .get(&range)
            .ok_or_else(|| range_write_error("no native activation record"))?;
        let RecoveryFencePhase::NativeActivated(activated) = &saved.phase else {
            return Err(range_write_error("range is not natively activated"));
        };
        let guard = self.native_activated_opens.get(&range).ok_or_else(|| {
            range_write_error("native activation requires actual current-open release proof")
        })?;
        guard.require_current(self.open_id, &saved.scope, &activated.checksum()?)
    }
    pub(crate) fn require_current_native_activation_decision(
        &self,
        quorum: &NativeCompletionQuorum,
        fresh: &RecoveryRoleAdmission,
    ) -> Result<()> {
        quorum.require_recipient_role(fresh)?;
        self.native_activated_open_allowed(quorum.scope().range_id)?;
        let saved = &self.catalog.recovery_fences[&quorum.scope().range_id];
        let RecoveryFencePhase::NativeActivated(a) = &saved.phase else {
            unreachable!("checked activation")
        };
        if !saved.scope.same_session(quorum.scope())
            || a.completed.point.range_index() != quorum.range_index()
            || a.completed.point.logical_genesis_sha256() != quorum.logical_genesis_sha256()
            || a.completed.point.logical_history_sha256() != quorum.logical_history_sha256()
        {
            return Err(range_write_error(
                "durable local activation contradicts the actual completion quorum",
            ));
        }
        Ok(())
    }
    pub(crate) fn require_actual_native_activated_open(&self, range: RangeId) -> Result<()> {
        self.native_activated_open_allowed(range)
    }
    /// Scheduling DATA only, never a permission: this Store holds a durable
    /// normal-recovery activation of `range` and THIS open armed nothing for
    /// it. That is the state of a member whose earlier process took part in
    /// the session and ended. The durable record alone never arms an open
    /// (see `native_activated_open_allowed`); the range stays refused here
    /// until a fresh recovery session fences, prepares, completes and
    /// activates it in this open. Any handoff, backup, image or joint state
    /// is left to its own owner.
    pub(crate) fn native_activation_dormant(&self, range: RangeId) -> bool {
        self.catalog
            .recovery_fences
            .get(&range)
            .is_some_and(|saved| {
                matches!(saved.phase, RecoveryFencePhase::NativeActivated(_))
                    && matches!(
                        saved.scope.purpose,
                        crate::distribution_consensus::MetadataRecoveryRolePurpose::NormalRecovery
                    )
            })
            && !self.native_activated_opens.contains_key(&range)
            && !self.catalog.handoff_promises.contains_key(&range)
            && !self.catalog.backup_fences.contains_key(&range)
            && !self.catalog.image_install_intents.contains_key(&range)
            && self
                .catalog
                .native_joint_handoffs
                .as_ref()
                .is_none_or(|states| !states.contains_key(&range))
            && self
                .selected_current_joint_scope(range)
                .is_ok_and(|scope| scope.is_none())
    }
    pub(crate) fn invalidate_native_activation_open(&mut self, range: RangeId) {
        self.native_activated_opens.remove(&range);
    }
}

// Actual retained Store/open diagnostics only, never a role/read/write grant.
#[cfg(test)]
impl RangeWriteStore {
    pub(crate) fn test_require_catalogue_loadable(&self) -> Result<()> {
        let bytes = fs::read(self.root.join(DEFAULT_RANGE_WRITE_LOG))?;
        let stored = serde_json::from_slice::<RangeWriteEnvelope>(&bytes)?.verify()?;
        if stored != self.catalog {
            return Err(range_write_error(
                "durable range catalogue differs from the open store",
            ));
        }
        Ok(())
    }
    pub(crate) fn test_native_replica_open_state(
        &self,
        range: RangeId,
    ) -> Result<serde_json::Value> {
        self.require_durable_recovery_catalog()?;
        let Some(saved) = self.catalog.recovery_fences.get(&range) else {
            return Ok(
                serde_json::json!({"phase":"NoRecoveryRecord","actual_store_open":self.open_id,
                "actual_current_open_valid":false,"scope":"actual absence of recovery record; not a native floor or permission"}),
            );
        };
        let phase = self.recovery_observation_phase(&saved.scope)?;
        let open = self.require_actual_native_activated_open(range);
        Ok(
            serde_json::json!({"phase":phase,"actual_store_open":self.open_id,
            "actual_scope":saved.scope,"actual_current_open_valid":open.is_ok(),
            "actual_current_open_error":open.as_ref().err().map(ToString::to_string),
            "scope":"actual Store/open snapshot DATA only; not permission"}),
        )
    }
}
