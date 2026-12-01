//! Same-open activated state is a necessary fact, not current authority. Only
//! the fresh enrolled readQQ + distinct final MQ producer may use this fact.
use super::*;
use crate::distribution_consensus::{MetadataReadObservation, MetadataRecoveryRolePurpose};
use crate::distribution_range_recovery::RecoveryRoleAdmission;
use recovery_state::RecoveryFencePhase;

pub(crate) struct NativeHotRecoveredOpen {
    store_open: Uuid,
    store_slot: crate::distribution_data::RangeWriteServiceSlotGuard,
    database_open: String,
    scope: RecoveryFenceScope,
    range: RangeDescriptor,
    command: RangeWriteCommand,
    decision: crate::db::NativeActivationDecisionReceipt,
    point: (u64, String, String),
    min_metadata: (u64, u64),
    cancellation: CancellationToken,
}
impl NativeHotRecoveredOpen {
    pub(crate) fn require_metadata(
        &self,
        metadata: &MetadataReadObservation,
        business: Uuid,
    ) -> Result<()> {
        metadata.require_live_request(business)?;
        if metadata.term() < self.min_metadata.0 || metadata.read_index() < self.min_metadata.1 {
            return Err(range_write_error(
                "hot recovery final metadata precedes actual activation check",
            ));
        }
        Ok(())
    }
    pub(crate) fn matches_point(&self, point: (u64, &str, &str)) -> bool {
        point.0 == self.point.0 && point.1 == self.point.1 && point.2 == self.point.2
    }
    pub(crate) fn require_current(
        &self,
        db: &crate::BicDb,
        store: &RangeWriteStore,
        range: &RangeDescriptor,
    ) -> Result<()> {
        let lineage = self.require_current_activation_anchor(db, store, range)?;
        if lineage.range_index() != self.point.0
            || lineage.logical_genesis_sha256() != self.point.1
            || lineage.logical_history_sha256() != self.point.2
        {
            return Err(range_write_error(
                "hot recovered-open current native history changed",
            ));
        }
        self.store_slot.require_live()?;
        self.cancellation.check()
    }

    fn require_current_activation_anchor(
        &self,
        db: &crate::BicDb,
        store: &RangeWriteStore,
        range: &RangeDescriptor,
    ) -> Result<crate::db::SourceRangeImageLineage> {
        self.cancellation.check()?;
        self.store_slot.require_live()?;
        if self.store_slot.id() != self.store_open
            || self.database_open != db.incarnation_id()
            || self.store_open != store.open_id
            || crate::distribution_native_read::canonical_range(range) != self.range
        {
            return Err(range_write_error(
                "hot recovered-open fact changed actual DB/Store/range",
            ));
        }
        store.require_hot_open_for_scope(db, &self.scope)?;
        let saved = store
            .catalog
            .recovery_fences
            .get(&range.id)
            .ok_or_else(|| range_write_error("hot recovered-open actual refusal disappeared"))?;
        let RecoveryFencePhase::NativeActivated(a) = &saved.phase else {
            return Err(range_write_error(
                "hot recovery has no actual local activated state",
            ));
        };
        if !saved.scope.same_session(&self.scope)
            || a.native_activation_sha256 != self.decision.checksum_sha256()
            || a.completed.point.range_index() != self.point.0
            || a.completed.point.logical_genesis_sha256() != self.point.1
            || a.completed.point.logical_history_sha256() != self.point.2
        {
            return Err(range_write_error(
                "hot recovered-open exact activation changed",
            ));
        }
        self.decision.require_current(db)?;
        let lineage = db.current_native_range_source_lineage(range.id)?;
        db.require_native_command_materialized(&lineage, &self.command)?;
        store.require_actual_abort_controls_covered(db, range.id, lineage.range_index())?;
        Ok(lineage)
    }
}
impl RangeWriteStore {
    pub(super) fn require_hot_open_for_scope(
        &self,
        db: &crate::BicDb,
        scope: &RecoveryFenceScope,
    ) -> Result<()> {
        if matches!(
            scope.purpose,
            MetadataRecoveryRolePurpose::CurrentJointRecovery { .. }
        ) {
            if self
                .selected_current_joint_scope(scope.range_id)?
                .is_none_or(|saved| !saved.same_session(scope))
            {
                return Err(range_write_error(
                    "hot recovered-open changed selected joint operation",
                ));
            }
            // The activation generation is created while still Frozen. An
            // actual new read stamp proves the owner really released it.
            let released = db
                .range_mutation_gate()
                .observe_native_read_stamp(scope.range_id)?;
            self.require_actual_native_activated_open(scope.range_id)?;
            return released.require_current();
        }
        self.require_actual_native_activated_open(scope.range_id)
    }
    pub(crate) fn observe_hot_recovered_open(
        &self,
        db: &crate::BicDb,
        fresh: &RecoveryRoleAdmission,
        scope: &RecoveryFenceScope,
        command: &RangeWriteCommand,
        store_slot: crate::distribution_data::RangeWriteServiceSlotGuard,
        parent: &CancellationToken,
    ) -> Result<NativeHotRecoveredOpen> {
        let fact =
            self.observe_hot_activation_anchor(db, fresh, scope, command, store_slot, parent)?;
        fact.require_current(db, self, fresh.current_range())?;
        fresh.require_live_request()?;
        Ok(fact)
    }

    /// Check whether the independently admitted range has advanced past this
    /// exact activation. Returns scheduling data only. The old activation
    /// anchor is verified against the current immutable history by the
    /// activation decision receipt. Publication still requires equal tips.
    pub(crate) fn hot_tracking_anchor_has_advanced(
        &self,
        db: &crate::BicDb,
        fresh: &RecoveryRoleAdmission,
        scope: &RecoveryFenceScope,
        command: &RangeWriteCommand,
        store_slot: crate::distribution_data::RangeWriteServiceSlotGuard,
        parent: &CancellationToken,
    ) -> Result<bool> {
        self.require_durable_recovery_catalog()?;
        let fact =
            self.observe_hot_activation_anchor(db, fresh, scope, command, store_slot, parent)?;
        let lineage = fact.require_current_activation_anchor(db, self, fresh.current_range())?;
        fact.store_slot.require_live()?;
        fact.cancellation.check()?;
        fresh.require_live_request()?;
        Ok(lineage.range_index() > fact.point.0)
    }

    fn observe_hot_activation_anchor(
        &self,
        db: &crate::BicDb,
        fresh: &RecoveryRoleAdmission,
        scope: &RecoveryFenceScope,
        command: &RangeWriteCommand,
        store_slot: crate::distribution_data::RangeWriteServiceSlotGuard,
        parent: &CancellationToken,
    ) -> Result<NativeHotRecoveredOpen> {
        parent.check()?;
        store_slot.require_live()?;
        if store_slot.id() != self.open_id {
            return Err(range_write_error(
                "hot recovered-open requires actual current service Store slot",
            ));
        }
        fresh.require_live_request()?;
        scope.require_role(fresh)?;
        if !matches!(
            fresh.purpose(),
            MetadataRecoveryRolePurpose::NormalRecovery
                | MetadataRecoveryRolePurpose::CurrentJointRecovery { .. }
        ) || command.range_id != scope.range_id
            || command.range_epoch != scope.range_epoch
            || command.leader_node_id != *fresh.local_node_id()
            || (matches!(
                fresh.purpose(),
                MetadataRecoveryRolePurpose::CurrentJointRecovery { .. }
            ) && fresh.current_range().leader != command.leader_node_id)
        {
            return Err(range_write_error(
                "hot repair requires the actual original same-epoch recovery leader",
            ));
        }
        self.require_hot_open_for_scope(db, scope)?;
        let native = db.native_recovery_admission(
            fresh.cluster_id(),
            fresh.bootstrap_id(),
            fresh.local_node_id(),
            fresh.local_member_incarnation(),
        )?;
        self.require_native_recovery_identity(fresh, &native)?;
        let saved = self
            .catalog
            .recovery_fences
            .get(&scope.range_id)
            .ok_or_else(|| range_write_error("hot repair actual activation absent"))?;
        let RecoveryFencePhase::NativeActivated(a) = &saved.phase else {
            return Err(range_write_error("hot repair is not activated"));
        };
        if !saved.scope.same_session(scope) {
            return Err(range_write_error(
                "hot repair actual activation belongs to another session",
            ));
        }
        let p = &a.completed.point;
        let decision = db.observe_native_activation_decision_for_role(
            fresh,
            scope,
            &a.native_activation_sha256,
            &a.completed.native_serving_sha256,
            p.range_index(),
            p.logical_genesis_sha256(),
            p.logical_history_sha256(),
        )?;
        let fact = NativeHotRecoveredOpen {
            store_open: self.open_id,
            store_slot,
            database_open: db.incarnation_id().to_owned(),
            scope: scope.clone(),
            range: crate::distribution_native_read::canonical_range(fresh.current_range()),
            command: command.clone(),
            decision,
            point: (
                p.range_index(),
                p.logical_genesis_sha256().to_owned(),
                p.logical_history_sha256().to_owned(),
            ),
            min_metadata: (fresh.metadata_term(), fresh.metadata_read_index()),
            cancellation: parent.child_with_deadline(fresh.deadline()),
        };
        if fact.point.0 != command.index {
            return Err(range_write_error(
                "hot recovered-open point differs from selected committed command",
            ));
        }
        Ok(fact)
    }
}
