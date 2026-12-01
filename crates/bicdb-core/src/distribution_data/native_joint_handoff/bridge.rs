//! Same-service NEW bridge preparation. Metadata acquisition and drain happen
//! outside the latches. Neither this evidence nor its lease grants serving.
use super::*;
use crate::distribution_range_consensus::NativeJointBridgeCatalogue;
use crate::distribution_range_handoff::CommittedNativeJointDecisionObservation;
use crate::distribution_range_image_install::{
    NativeImageCatalogueFinalization, NativeImageInstallFreeze, NativeJointImageMaterialization,
};

mod image_release;
pub(super) mod preparation_origin;
mod release;
pub(crate) use image_release::NativeJointImageReleaseOwner;
use preparation_origin::{CompletedPreparationOrigin, PreparedHistory, PreparingOrigin};
pub(crate) use release::{ActualServiceNativeJointReleaseEvidence, NativeJointReleaseOwnerView};

/// Keep the actual owner alive, including an installer's nonextractable
/// recovery lease. No raw Frozen is created from a metadata plan or number.
#[derive(Clone)]
pub(crate) enum NativeJointServingLease {
    Survivor(Arc<FrozenRangeMutationPermit>),
    #[cfg(feature = "tls-replication")]
    Registered {
        owner: Arc<crate::distribution_native_host::NativeRegisteredRemoteJointOwner>,
        frozen: Arc<NativeImageInstallFreeze>,
    },
    #[cfg(feature = "tls-replication")]
    Joined {
        owner: Arc<crate::distribution_native_host::NativeJoinedRemoteJointOwner>,
        frozen: Arc<NativeImageInstallFreeze>,
    },
    Image {
        image: Arc<NativeImageCatalogueFinalization>,
        frozen: Arc<NativeImageInstallFreeze>,
    },
}
impl NativeJointServingLease {
    pub(crate) fn frozen(&self) -> &FrozenRangeMutationPermit {
        match self {
            Self::Survivor(frozen) => frozen,
            Self::Image { frozen, .. } => frozen.as_frozen(),
            #[cfg(feature = "tls-replication")]
            Self::Registered { frozen, .. } => frozen.as_frozen(),
            #[cfg(feature = "tls-replication")]
            Self::Joined { frozen, .. } => frozen.as_frozen(),
        }
    }
    pub(crate) fn try_frozen(&self) -> Result<&FrozenRangeMutationPermit> {
        match self {
            Self::Survivor(f) => Ok(f),
            Self::Image { frozen, .. } => frozen.try_as_frozen(),
            #[cfg(feature = "tls-replication")]
            Self::Registered { frozen, .. } => frozen.try_as_frozen(),
            #[cfg(feature = "tls-replication")]
            Self::Joined { frozen, .. } => frozen.try_as_frozen(),
        }
    }
    pub(crate) fn image(&self) -> Option<&dyn NativeJointImageMaterialization> {
        match self {
            Self::Survivor(_) => None,
            Self::Image { image, .. } => Some(image.as_ref()),
            #[cfg(feature = "tls-replication")]
            Self::Registered { owner, .. } => Some(owner.target()),
            #[cfg(feature = "tls-replication")]
            Self::Joined { owner, .. } => Some(owner.target()),
        }
    }
}
pub(crate) struct ActualServiceNativeJointPreparedEvidence {
    pub(super) origin: CompletedPreparationOrigin,
    pub(super) committed: CommittedNativeJointDecisionObservation,
    pub(super) prepared: crate::db::NativeJointServingPreparation,
    pub(super) catalogue: NativeJointBridgeCatalogue,
    // Captured BEFORE the native preparation producer. A later fresh MQ may
    // revalidate this object, never replace its original writer registration.
    pub(super) writer: crate::db::NativeJointPhaseOwner,
    pub(super) writer_domain: crate::db::NativeJointWriterDomain,
    pub(super) lease: NativeJointServingLease,
    pub(super) pin: parking_lot::Mutex<Option<SourceCaptureReadPin>>,
}
impl ActualServiceNativeJointPreparedEvidence {
    pub(crate) fn require_original_preparation_session(&self) -> Result<()> {
        self.origin.require_session()
    }
    pub(crate) fn bound_preparation_request(
        &self,
        parent: &CancellationToken,
    ) -> CancellationToken {
        self.origin.bound_request(parent)
    }
    pub(crate) fn preparation_memory_lifetime(&self) -> crate::cancellation::CancellationLifetime {
        self.origin.memory_lifetime()
    }
    pub(crate) fn require_original_writer_lifetime(&self) -> Result<()> {
        self.writer_domain.require_lifetime(
            self.catalogue.database_root(),
            self.catalogue.store_open_id(),
            self.committed.data().activation_range(),
        )
    }
    /// Strict legacy getter: a Registered identity cannot become a writer.
    pub(crate) fn require_original_writer(
        &self,
        database: &BicDb,
        store: &crate::distribution_range_consensus::RangeWriteStore,
    ) -> Result<Arc<crate::db::NativeWriterHostState>> {
        Ok(self
            .require_original_phase_owner(database, store)?
            .actual_writer()?
            .clone())
    }
    pub(crate) fn require_original_phase_owner(
        &self,
        database: &BicDb,
        store: &crate::distribution_range_consensus::RangeWriteStore,
    ) -> Result<crate::db::NativeJointPhaseOwner> {
        self.require_original_phase_owner_with(|domain| {
            domain.require_current(database, store, self.committed.data().activation_range())
        })
    }

    fn require_original_phase_owner_with(
        &self,
        proof: impl FnOnce(&crate::db::NativeJointWriterDomain) -> Result<()>,
    ) -> Result<crate::db::NativeJointPhaseOwner> {
        self.require_original_writer_lifetime()?;
        proof(&self.writer_domain)?;
        if !self.writer.same_actual(&self.writer_domain.phase_owner()) {
            return Err(data_error(
                "joint preparation changed original actual phase owner",
            ));
        }
        self.require_original_writer_lifetime()?;
        Ok(self.writer.clone())
    }
    pub(crate) fn original_phase_owner_for_continuation(
        &self,
    ) -> Result<(crate::db::NativeJointPhaseOwner, std::path::PathBuf)> {
        self.require_original_writer_lifetime()?;
        Ok((
            self.writer.clone(),
            self.catalogue.database_root().to_path_buf(),
        ))
    }
    pub(crate) fn committed(&self) -> &CommittedNativeJointDecisionObservation {
        &self.committed
    }
    pub(crate) fn prepared(&self) -> &crate::db::NativeJointServingPreparation {
        &self.prepared
    }
    /// Identity DATA of the exact registration object captured before the
    /// native preparation: what a fresh phase compares by pointer.
    pub(crate) fn original_writer_identity_sha256(&self) -> Result<String> {
        self.writer.identity_sha256()
    }
    /// Identity DATA of the actual Store slot open this preparation used.
    pub(crate) fn store_open_id(&self) -> Uuid {
        self.catalogue.store_open_id()
    }
    pub(crate) fn require_current(&self, service: &ClusterDataNodeService) -> Result<()> {
        #[cfg(test)]
        let mut trace = crate::distribution_range_handoff::NativeJointPhaseTrace::from_deadline(
            "prepared-service-current",
            self.prepared.local_node_id(),
            self.committed.deadline(),
        );
        let database = checked_database_read(&service.db, &service.storage_policy)?;
        service.require_native_catalog_database(&database)?;
        self.writer_domain.require_current(
            &database,
            &service.range_writes,
            self.committed.data().activation_range(),
        )?;
        if self.prepared.local_node_id() != &service.node_id {
            return Err(data_error(
                "joint bridge preparation belongs to another service",
            ));
        }
        self.require_original_phase_owner(&database, &service.range_writes)?;
        self.prepared.require_current(
            &database,
            &service.range_writes,
            &self.committed,
            &self.catalogue,
            self.lease.image(),
            self.lease.frozen(),
        )?;
        let pin = self
            .pin
            .try_lock()
            .ok_or_else(|| data_error("joint bridge pin transition busy"))?;
        let gate = database.range_mutation_gate();
        if let Some(pin) = pin.as_ref() {
            gate.validate_source_capture_read_pin(self.committed.data().old_range().id, pin)?;
        } else {
            gate.validate_quiescent_frozen(
                self.committed.data().old_range().id,
                self.lease.frozen(),
            )?;
        }
        self.require_original_phase_owner(&database, &service.range_writes)?;
        #[cfg(test)]
        trace.complete();
        Ok(())
    }
    /// Revalidation of the SAME actual preparation under a DIFFERENT live
    /// recipient-bound MQ. The old committed observation is only a durable
    /// fact here; it is not modified or made live by this method.
    pub(crate) fn require_current_under_fresh_phase(
        &self,
        service: &ClusterDataNodeService,
        fresh: &CommittedNativeJointDecisionObservation,
    ) -> Result<crate::db::NativeJointPhaseOwner> {
        self.require_current_under_phase_history(service, fresh, PreparedHistory::OriginalRequest)
    }
    pub(crate) fn require_current_under_preparation_custody(
        &self,
        service: &ClusterDataNodeService,
        fresh: &CommittedNativeJointDecisionObservation,
        custody: &crate::distribution_range_handoff::NativeJointPreparationCustody,
    ) -> Result<crate::db::NativeJointPhaseOwner> {
        self.require_current_under_phase_history(service, fresh, PreparedHistory::Custody(custody))
    }
    fn require_current_under_phase_history(
        &self,
        service: &ClusterDataNodeService,
        fresh: &CommittedNativeJointDecisionObservation,
        history: PreparedHistory<'_>,
    ) -> Result<crate::db::NativeJointPhaseOwner> {
        let database = checked_database_read(&service.db, &service.storage_policy)?;
        service.require_native_catalog_database(&database)?;
        // Check the fresh range's in-memory binding. The fresh/original
        // decision equality below ties the ranges together.
        self.writer_domain.require_lifetime(
            self.catalogue.database_root(),
            self.catalogue.store_open_id(),
            fresh.data().activation_range(),
        )?;
        let protected_custody = matches!(&history, PreparedHistory::Custody(_))
            && fresh
                .native_receipt()
                .native_metadata_initialization_version()
                == 1;
        if protected_custody {
            // The intervening preparation and pin checks only read the same
            // DB and Store. Bind the retained writer at entry and prove its
            // current durable state once the entire observation is ready.
            self.require_phase_writer_lifetime(&self.writer_domain.phase_owner())?;
        } else {
            self.require_original_phase_owner(&database, &service.range_writes)?;
        }
        history.require_current(self, &database)?;
        if protected_custody {
            // The protected preparation readback below re-reads this exact
            // fresh decision pointer/archive. Keep the live MQ check here.
            fresh.require_current_metadata_only()?;
        } else {
            fresh.require_current(&database)?;
        }
        self.require_fresh_preparation_binding(service, fresh)?;
        self.prepared.require_current(
            &database,
            &service.range_writes,
            fresh,
            &self.catalogue,
            self.lease.image(),
            self.lease.frozen(),
        )?;
        let pin = self
            .pin
            .try_lock()
            .ok_or_else(|| data_error("fresh joint phase pin transition busy"))?;
        let gate = database.range_mutation_gate();
        if let Some(pin) = pin.as_ref() {
            gate.validate_source_capture_read_pin(fresh.data().old_range().id, pin)?;
        } else {
            gate.validate_quiescent_frozen(fresh.data().old_range().id, self.lease.frozen())?;
        }
        self.require_original_phase_owner(&database, &service.range_writes)
    }
    fn require_fresh_preparation_binding(
        &self,
        service: &ClusterDataNodeService,
        fresh: &CommittedNativeJointDecisionObservation,
    ) -> Result<()> {
        let old = self.committed.metadata_anchor();
        let current = fresh.metadata_anchor();
        let preparation = self.prepared.metadata_anchor();
        if fresh.data() != self.committed.data()
            || fresh.native_receipt().checksum_sha256()
                != self.committed.native_receipt().checksum_sha256()
            || fresh.native_receipt().native_database_incarnation()
                != self.prepared.native_database_incarnation()
            || self.prepared.local_node_id() != &service.node_id
            || current.0 < old.0
            || current.1 < old.1
            || current.2 == old.2
            || current.0 < preparation.0
            || current.1 < preparation.1
            || current.2 == preparation.2
        {
            return Err(data_error(
                "fresh joint phase changed original decision/open or reused old metadata",
            ));
        }
        Ok(())
    }
    pub(crate) fn require_current_under_open_phase(
        &self,
        service: &ClusterDataNodeService,
        fresh: &CommittedNativeJointDecisionObservation,
        bridge: Arc<crate::db::NativeJointServingBridgeReceipt>,
    ) -> Result<crate::db::NativeJointPhaseOwner> {
        self.require_current_under_open_history(
            service,
            fresh,
            bridge,
            PreparedHistory::OriginalRequest,
        )
    }
    pub(crate) fn require_current_under_open_preparation_custody(
        &self,
        service: &ClusterDataNodeService,
        fresh: &CommittedNativeJointDecisionObservation,
        bridge: Arc<crate::db::NativeJointServingBridgeReceipt>,
        custody: &crate::distribution_range_handoff::NativeJointPreparationCustody,
    ) -> Result<crate::db::NativeJointPhaseOwner> {
        self.require_current_under_open_history(
            service,
            fresh,
            bridge,
            PreparedHistory::Custody(custody),
        )
    }
    #[cfg(feature = "tls-replication")]
    pub(crate) fn observe_current_open_preparation_custody(
        &self,
        service: &ClusterDataNodeService,
        metadata: crate::distribution_consensus::HostMetadataReadObservation,
        business: Uuid,
        point: Option<Arc<crate::distribution_data::ActualNativeJointMetadataPoint>>,
        bridge: &Arc<crate::db::NativeJointServingBridgeReceipt>,
        custody: &crate::distribution_range_handoff::NativeJointPreparationCustody,
    ) -> Result<(
        CommittedNativeJointDecisionObservation,
        crate::db::NativeJointPhaseOwner,
    )> {
        let range = self.committed.data().old_range().id;
        let closed = match &self.writer_domain {
            crate::db::NativeJointWriterDomain::Closed(closed)
                if self
                    .committed
                    .native_receipt()
                    .native_metadata_initialization_version()
                    == 1 =>
            {
                closed
            }
            _ => {
                let committed = self.observe_fresh_committed_with_point(
                    service, metadata, business, range, point,
                )?;
                let writer = self.require_current_under_open_preparation_custody(
                    service,
                    &committed,
                    bridge.clone(),
                    custody,
                )?;
                return Ok((committed, writer));
            }
        };
        self.require_original_writer_lifetime()?;
        metadata.require_live_request(business)?;
        if range != closed.range().id {
            return Err(data_error("CLOSED joint observer selected another range"));
        }
        let local = metadata
            .committed_topology(business)?
            .nodes
            .get(&service.node_id)
            .ok_or_else(|| data_error("CLOSED joint actual local member missing"))?;
        let database = checked_database_read(&service.db, &service.storage_policy)?;
        service.require_native_catalog_database(&database)?;
        let (scope, decision) = bridge.current_read_scope_and_decision(&database)?;
        if decision.local_node_id() != &service.node_id
            || decision.native_admission().local_member_incarnation() != local.incarnation
            || decision.data() != closed.data()
        {
            return Err(data_error(
                "CLOSED Open scope changed actual local decision or member/incarnation",
            ));
        }
        let committed = CommittedNativeJointDecisionObservation::from_actual_service(
            super::ActualServiceNativeJointCommittedEvidence {
                database_incarnation: database.incarnation_id().into(),
                native: decision,
                metadata,
                business,
                metadata_point: point,
                closed_writer_domain: Some(self.writer_domain.clone()),
            },
        )?;
        // Keep the complete original owner, Frozen, retained preparation
        // and activation checks under the journal that read the decision.
        let writer = self.require_local_open_scope_with_preparation_custody(
            &scope,
            &service.range_writes,
            &committed,
            bridge.clone(),
            custody,
        )?;
        Ok((committed, writer))
    }
    fn require_current_under_open_history(
        &self,
        service: &ClusterDataNodeService,
        fresh: &CommittedNativeJointDecisionObservation,
        bridge: Arc<crate::db::NativeJointServingBridgeReceipt>,
        history: PreparedHistory<'_>,
    ) -> Result<crate::db::NativeJointPhaseOwner> {
        #[cfg(test)]
        let mut trace = crate::distribution_range_handoff::NativeJointPhaseTrace::from_deadline(
            "open-actual-service-current",
            &service.node_id,
            fresh.deadline(),
        );
        #[cfg(test)]
        let _detail = crate::distribution_range_handoff::NativeRefreshTraceContext::enter(
            &service.node_id,
            fresh.deadline(),
        );
        let database = checked_database_read(&service.db, &service.storage_policy)?;
        service.require_native_catalog_database(&database)?;
        // In-memory binding of the FRESH range only. The full writer-domain
        // and original phase-owner re-reads that used to run here, before the
        // read scope, are proved by `require_local_open_scope_history` at its
        // entry and again at its exit, under this same database read guard
        // and the scope's native journal; its fresh/original decision
        // equality ties the two ranges together.
        self.writer_domain.require_lifetime(
            self.catalogue.database_root(),
            self.catalogue.store_open_id(),
            fresh.data().activation_range(),
        )?;
        #[cfg(test)]
        let mut native_trace =
            crate::distribution_range_handoff::NativeJointPhaseTrace::from_deadline(
                "open-native-locked-read-scope",
                &service.node_id,
                fresh.deadline(),
            );
        let scope = bridge.current_read_scope(&database)?;
        #[cfg(test)]
        {
            native_trace.complete();
            drop(native_trace);
        }
        let writer = self.require_local_open_scope_history(
            &scope,
            &service.range_writes,
            fresh,
            bridge.clone(),
            history,
        )?;
        #[cfg(test)]
        trace.complete();
        Ok(writer)
    }
    /// Reuse the SAME locked actual local proof inside the final catalogue
    /// boundary; no extra DB/service lock or network operation is acquired.
    pub(crate) fn require_local_open_scope(
        &self,
        scope: &crate::db::NativeJointBridgeReadScope<'_>,
        store: &crate::distribution_range_consensus::RangeWriteStore,
        fresh: &CommittedNativeJointDecisionObservation,
        bridge: Arc<crate::db::NativeJointServingBridgeReceipt>,
    ) -> Result<crate::db::NativeJointPhaseOwner> {
        self.require_local_open_scope_history(
            scope,
            store,
            fresh,
            bridge,
            PreparedHistory::OriginalRequest,
        )
    }
    pub(crate) fn require_local_open_scope_with_preparation_custody(
        &self,
        scope: &crate::db::NativeJointBridgeReadScope<'_>,
        store: &crate::distribution_range_consensus::RangeWriteStore,
        fresh: &CommittedNativeJointDecisionObservation,
        bridge: Arc<crate::db::NativeJointServingBridgeReceipt>,
        custody: &crate::distribution_range_handoff::NativeJointPreparationCustody,
    ) -> Result<crate::db::NativeJointPhaseOwner> {
        self.require_local_open_scope_history(
            scope,
            store,
            fresh,
            bridge,
            PreparedHistory::Custody(custody),
        )
    }
    fn require_local_open_scope_history(
        &self,
        scope: &crate::db::NativeJointBridgeReadScope<'_>,
        store: &crate::distribution_range_consensus::RangeWriteStore,
        fresh: &CommittedNativeJointDecisionObservation,
        bridge: Arc<crate::db::NativeJointServingBridgeReceipt>,
        history: PreparedHistory<'_>,
    ) -> Result<crate::db::NativeJointPhaseOwner> {
        let require_owner = || {
            self.require_original_phase_owner_with(|domain| {
                domain.require_current_in_open_scope(
                    scope,
                    store,
                    self.committed.data().activation_range(),
                )
            })
        };
        if matches!(&history, PreparedHistory::Custody(_))
            && fresh
                .native_receipt()
                .native_metadata_initialization_version()
                == 1
        {
            // The same read scope holds the actual journal and Store through
            // validation. Check the retained owner now and its durable state
            // after checking the preparation, activation and freeze.
            self.require_phase_writer_lifetime(&self.writer_domain.phase_owner())?;
        } else {
            require_owner()?;
        }
        history.require_open_scope(self, scope)?;
        fresh.require_current_with_native_read_scope(scope)?;
        let old = self.committed.metadata_anchor();
        let current = fresh.metadata_anchor();
        let preparation = self.prepared.metadata_anchor();
        if fresh.data() != self.committed.data()
            || scope.native().data() != fresh.data()
            || scope.native().native_preparation_sha256() != self.prepared.checksum_sha256()
            || scope.native().native_database_incarnation()
                != self.prepared.native_database_incarnation()
            || fresh.native_receipt().checksum_sha256()
                != self.committed.native_receipt().checksum_sha256()
            || self.prepared.local_node_id() != scope.native().local_node_id()
            || current.0 < old.0
            || current.1 < old.1
            || current.2 == old.2
            || current.0 < preparation.0
            || current.1 < preparation.1
            || current.2 == preparation.2
        {
            return Err(data_error("fresh joint open phase changed original protected preparation/bridge/open/metadata"));
        }
        let activation =
            store.observe_native_joint_activation_fact_with_scope(scope, bridge.clone())?;
        if let Some(fact) = &activation {
            // Necessary rejection BEFORE touching a potentially consumed image lease.
            store.require_joint_open_phase_not_released(fact)?;
            self.catalogue.require_after_exact_activation(
                store,
                scope,
                fresh,
                fact,
                self.lease.try_frozen()?,
            )?;
        } else {
            self.catalogue.require_current_in_open_scope(
                store,
                scope,
                fresh,
                self.lease.image(),
                self.lease.try_frozen()?,
            )?;
        }
        scope.require_prepared_frozen(&self.prepared, self.lease.try_frozen()?)?;
        let pin = self
            .pin
            .try_lock()
            .ok_or_else(|| data_error("joint open phase pin busy"))?;
        if let Some(pin) = pin.as_ref() {
            scope
                .database()
                .range_mutation_gate()
                .validate_source_capture_read_pin(fresh.data().old_range().id, pin)?;
        } else {
            scope
                .database()
                .range_mutation_gate()
                .validate_quiescent_frozen(fresh.data().old_range().id, self.lease.try_frozen()?)?;
        }
        require_owner()
    }
    pub(crate) fn require_local_publication_scope(
        &self,
        scope: &crate::db::NativeJointPreparedPublicationScope<'_>,
        store: &crate::distribution_range_consensus::RangeWriteStore,
        fresh: &CommittedNativeJointDecisionObservation,
    ) -> Result<crate::db::NativeJointPhaseOwner> {
        self.require_local_publication_scope_history(
            scope,
            store,
            fresh,
            PreparedHistory::OriginalRequest,
        )
    }
    pub(crate) fn require_local_publication_scope_with_preparation_custody(
        &self,
        scope: &crate::db::NativeJointPreparedPublicationScope<'_>,
        store: &crate::distribution_range_consensus::RangeWriteStore,
        fresh: &CommittedNativeJointDecisionObservation,
        custody: &crate::distribution_range_handoff::NativeJointPreparationCustody,
    ) -> Result<crate::db::NativeJointPhaseOwner> {
        self.require_local_publication_scope_history(
            scope,
            store,
            fresh,
            PreparedHistory::Custody(custody),
        )
    }
    fn require_local_publication_scope_history(
        &self,
        scope: &crate::db::NativeJointPreparedPublicationScope<'_>,
        store: &crate::distribution_range_consensus::RangeWriteStore,
        fresh: &CommittedNativeJointDecisionObservation,
        history: PreparedHistory<'_>,
    ) -> Result<crate::db::NativeJointPhaseOwner> {
        if matches!(&history, PreparedHistory::Custody(_))
            && fresh
                .native_receipt()
                .native_metadata_initialization_version()
                == 1
        {
            // These checks only inspect the held journal scope, the retained
            // preparation and its pin. Prove the full owner once, at the end,
            // against that same database and Store. Keep lifetime and exact
            // registration identity checked before the read-only validation.
            self.require_phase_writer_lifetime(&self.writer_domain.phase_owner())?;
        } else {
            self.require_original_phase_owner(scope.database(), store)?;
        }
        history.require_publication_scope(self, scope)?;
        fresh.require_current_with_publication_scope(scope)?;
        scope.require_owned_preparation(
            &self.prepared,
            &self.catalogue,
            self.lease.image(),
            self.lease.try_frozen()?,
            store,
        )?;
        if self
            .pin
            .try_lock()
            .ok_or_else(|| data_error("publication pin transition busy"))?
            .is_some()
        {
            return Err(data_error(
                "publication requires original actual read pins released",
            ));
        }
        self.require_original_phase_owner(scope.database(), store)
    }
    pub(crate) fn require_phase_writer_lifetime(
        &self,
        writer: &crate::db::NativeJointPhaseOwner,
    ) -> Result<()> {
        if !writer.same_actual(&self.writer) {
            return Err(data_error(
                "joint phase substituted the original actual writer registration",
            ));
        }
        // No DB Arc lock or native journal reacquisition in this cheap check.
        self.require_original_writer_lifetime()
    }
    pub(crate) fn release_read_pin_under_fresh_phase(
        &self,
        service: &ClusterDataNodeService,
        fresh: &CommittedNativeJointDecisionObservation,
    ) -> Result<()> {
        self.require_current_under_fresh_phase(service, fresh)?;
        self.pin
            .try_lock()
            .ok_or_else(|| data_error("fresh joint phase pin busy"))?
            .take();
        self.require_current_under_fresh_phase(service, fresh)?;
        Ok(())
    }
    pub(crate) fn release_read_pin_under_preparation_custody(
        &self,
        service: &ClusterDataNodeService,
        fresh: &CommittedNativeJointDecisionObservation,
        custody: &crate::distribution_range_handoff::NativeJointPreparationCustody,
    ) -> Result<()> {
        if fresh
            .native_receipt()
            .native_metadata_initialization_version()
            == 1
        {
            let database = checked_database_read(&service.db, &service.storage_policy)?;
            let store = &service.range_writes;
            service.require_native_catalog_database(&database)?;
            let frozen = self.lease.try_frozen()?;
            self.require_phase_writer_lifetime(&self.writer_domain.phase_owner())?;
            self.require_fresh_preparation_binding(service, fresh)?;
            let scope = self.prepared.publication_read_scope(
                &database,
                store,
                fresh,
                &self.catalogue,
                self.lease.image(),
                frozen,
            )?;
            let history = PreparedHistory::Custody(custody);
            history.require_publication_scope(self, &scope)?;
            fresh.require_current_with_publication_scope(&scope)?;
            self.require_original_phase_owner(&database, store)?;
            let mut pin = self
                .pin
                .try_lock()
                .ok_or_else(|| data_error("custody phase pin busy"))?;
            let release = frozen.observe_source_pin_release(
                pin.as_ref()
                    .ok_or_else(|| data_error("custody phase lost original source pin"))?,
            )?;
            // The same service, database and journal still own the native
            // proof. Refuse if a Controlled admission entered after Drop,
            // even if it drained before the final freeze check.
            drop(pin.take());
            drop(pin);
            history.require_publication_scope(self, &scope)?;
            fresh.require_current_with_publication_scope(&scope)?;
            self.require_original_phase_owner(&database, store)?;
            fresh.require_native_publication_metadata(&database, store)?;
            database.check_recovery_state()?;
            release.require_quiescent_after_release()?;
            return Ok(());
        }
        self.require_current_under_preparation_custody(service, fresh, custody)?;
        let dropped = self
            .pin
            .try_lock()
            .ok_or_else(|| data_error("custody phase pin busy"))?
            .take();
        drop(dropped);
        self.require_current_under_preparation_custody(service, fresh, custody)?;
        Ok(())
    }
    /// This Option is monotone: construction installs Some exactly once;
    /// release only takes it. No API can reacquire a pin into THIS evidence.
    pub(crate) fn read_pin_already_released(&self) -> Result<bool> {
        Ok(self
            .pin
            .try_lock()
            .ok_or_else(|| data_error("joint pin transition busy"))?
            .is_none())
    }
    /// Release only the owned read pin. The underlying real freeze and all
    /// permanent promises/install refusals remain retained by this evidence.
    pub(crate) fn release_read_pin(&self, service: &ClusterDataNodeService) -> Result<()> {
        self.require_current(service)?;
        self.pin
            .try_lock()
            .ok_or_else(|| data_error("joint bridge pin busy"))?
            .take();
        self.require_current(service)
    }
}
impl ClusterDataNodeService {
    /// Necessary same-service read-only storage borrow. The scope cannot
    /// escape as a Store reference and supplies no role or DATA permission.
    pub(crate) fn with_writer_data_domain_store<R>(
        &self,
        database: &BicDb,
        operation: impl for<'scope> FnOnce(
            &'scope crate::distribution_range_consensus::RangeWriteStore,
        ) -> Result<R>,
    ) -> Result<R> {
        self.require_native_catalog_database(database)?;
        let result = operation(&self.range_writes);
        let post = self.require_native_catalog_database(database);
        match result {
            Ok(value) => {
                post?;
                Ok(value)
            }
            Err(primary) => {
                let _ = post;
                Err(primary)
            }
        }
    }
    pub(crate) fn reconcile_native_joint_open_phase(
        &mut self,
        host: &crate::distribution_consensus::HostMetadataReadObservation,
        business: Uuid,
        native: &crate::db::NativeJointServingBridgeReceipt,
        actual: &ActualServiceNativeJointPreparedEvidence,
        parent: &CancellationToken,
    ) -> Result<()> {
        self.reconcile_native_joint_open_phase_with_point(
            host, business, native, actual, parent, None, false,
        )
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn reconcile_native_joint_open_phase_with_point(
        &mut self,
        host: &crate::distribution_consensus::HostMetadataReadObservation,
        business: Uuid,
        native: &crate::db::NativeJointServingBridgeReceipt,
        actual: &ActualServiceNativeJointPreparedEvidence,
        parent: &CancellationToken,
        point: Option<&crate::distribution_data::ActualNativeJointMetadataPoint>,
        followed_by_remote_open_proof: bool,
    ) -> Result<()> {
        parent.check()?;
        host.require_live_request(business)?;
        let database = checked_database_read(&self.db, &self.storage_policy)?;
        // Reconciliation cannot write on a certain Store. The remote caller
        // will perform the full owner check in the mandatory local Open
        // proof under the same service guard.
        let skip_refsync = followed_by_remote_open_proof
            && point.is_some()
            && !self.range_writes.needs_native_joint_activation_refsync();
        if skip_refsync {
            actual.require_phase_writer_lifetime(&actual.writer_domain.phase_owner())?;
        } else {
            actual.require_original_phase_owner(&database, &self.range_writes)?;
        }
        match point {
            Some(point) => {
                point.require_request(host, business)?;
                point.require_native_store_point(&database, &self.range_writes)?;
            }
            None if actual
                .committed()
                .native_receipt()
                .native_metadata_initialization_version()
                == 0 => {}
            None => {
                return Err(data_error(
                    "protected native Open refsync requires current-MStore point",
                ))
            }
        }
        if skip_refsync {
            return Ok(());
        }
        self.range_writes
            .current_mut()
            .refsync_joint_activation_from_actual_host(
                &database,
                host,
                business,
                native,
                &actual.writer_domain,
                actual.lease.try_frozen()?,
                parent,
            )
    }
    pub(crate) fn persist_local_native_joint_activation(
        &mut self,
        admission: &crate::distribution_range_handoff::NativeJointOpenAdmission,
        actual: &ActualServiceNativeJointPreparedEvidence,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_consensus::NativeJointCatalogueActivationReceipt> {
        #[cfg(test)]
        let mut trace = crate::distribution_range_handoff::NativeJointPhaseTrace::new(
            "open-service-activate-or-recover-total",
            &self.node_id,
            admission.cancellation(),
        );
        parent.check()?;
        let part = std::cell::Cell::new(std::time::Instant::now());
        let traced = |what: &str| {
            crate::distribution_native_host::range_move_trace(
                part.replace(std::time::Instant::now()),
                || format!("service open activation part: {what}"),
            )
        };
        if !admission.has_fresh_open_phase() {
            admission.require_external_publications_current()?;
            admission.require_local_open_preparation(self)?;
        }
        let database = checked_database_read(&self.db, &self.storage_policy)?;
        // A certain protected remote Open does no work before its own
        // kernel owner proof that needs the full lineage. Recovery-only
        // attempts still re-prove that original owner and its actual durable
        // activation under the native journal before installation.
        // Keep the early full owner proof when refsync could write and on
        // all other Open paths.
        let skip_refsync = admission.is_protected_remote_open()
            && !self.range_writes.needs_native_joint_activation_refsync();
        if skip_refsync {
            actual.require_phase_writer_lifetime(&actual.writer_domain.phase_owner())?;
        } else {
            actual.require_original_phase_owner(&database, &self.range_writes)?;
        }
        if !skip_refsync {
            self.storage_policy.require_database(&database)?;
            self.range_writes
                .current_mut()
                .refsync_native_joint_catalogue_activation(&database, admission)?;
        }
        self.require_native_catalog_database(&database)?;
        if !skip_refsync {
            actual.writer_domain.require_current(
                &database,
                &self.range_writes,
                admission.data().activation_range(),
            )?;
        }
        traced("phase owner, refsync and writer domain");
        if actual.prepared.local_node_id() != &self.node_id {
            return Err(data_error(
                "joint catalogue activation targets another actual service",
            ));
        }
        if let Some(recovered) = self
            .range_writes
            .recover_native_joint_catalogue_activation(&database, admission)?
        {
            traced("existing activation recovery proofs");
            let installed = self
                .range_writes
                .current_mut()
                .install_native_joint_activated_open(
                    &database,
                    &recovered,
                    actual.lease.try_frozen()?,
                    skip_refsync && !admission.has_protected_remote_open_window(),
                );
            traced(if installed.is_ok() {
                "existing activation installed"
            } else {
                "existing activation installation refused"
            });
            installed?;
            parent.check()?;
            admission.require_live()?;
            traced("existing activation final liveness");
            #[cfg(test)]
            {
                eprintln!("ACTUAL_JOINT_OPEN_RECOVERED exact-protected-activation=true node={} no-catalogue-rewrite=true",self.node_id);
                trace.complete();
            }
            return Ok(recovered);
        }
        let receipt = self
            .range_writes
            .current_mut()
            .persist_native_joint_catalogue_activation(
                &database,
                admission,
                admission.committed(),
                &actual.catalogue,
                actual.lease.image(),
                actual.lease.try_frozen()?,
                parent,
            )?;
        traced("recovery check and activation write");
        // The certain protected remote write completed its own post-write
        // proofs under this service and database guard. The installer still
        // reacquires the native journal and can reuse that fresh scope's
        // lineage for its terminal CLOSED writer proof.
        let reuse_protected_closed_lineage = skip_refsync
            && admission.has_protected_remote_open_window()
            && admission.passed_commit_point();
        let installed = self
            .range_writes
            .current_mut()
            .install_native_joint_activated_open(
                &database,
                &receipt,
                actual.lease.try_frozen()?,
                reuse_protected_closed_lineage,
            );
        traced(if installed.is_ok() {
            "activated open installed"
        } else {
            "activated open installation refused"
        });
        installed?;
        #[cfg(test)]
        trace.complete();
        Ok(receipt)
    }
    pub(crate) fn require_local_native_joint_activation(
        &self,
        receipt: &crate::distribution_range_consensus::NativeJointCatalogueActivationReceipt,
    ) -> Result<()> {
        let database = checked_database_read(&self.db, &self.storage_policy)?;
        self.require_native_catalog_database(&database)?;
        receipt.require_original_writer_current(&database, &self.range_writes)?;
        receipt.require_current(&database, &self.range_writes)
    }
    pub(crate) fn arm_local_native_joint_open(
        &self,
        receipt: &crate::distribution_range_consensus::NativeJointCatalogueActivationReceipt,
    ) -> Result<()> {
        let database = checked_database_read(&self.db, &self.storage_policy)?;
        self.require_native_catalog_database(&database)?;
        receipt.require_original_writer_current(&database, &self.range_writes)?;
        self.range_writes
            .arm_native_joint_activated_open(&database, receipt)
    }
    /// The checksum of this service's actual protected catalogue activation
    /// over `bridge`, read from the store; `None` when none exists. A durable
    /// fact with no request lifetime; it grants nothing.
    pub(crate) fn durable_native_joint_activation_sha256(
        &self,
        bridge: Arc<crate::db::NativeJointServingBridgeReceipt>,
    ) -> Result<Option<String>> {
        let database = checked_database_read(&self.db, &self.storage_policy)?;
        self.require_native_catalog_database(&database)?;
        if bridge.local_node_id() != &self.node_id {
            return Err(data_error(
                "protected joint activation belongs to another actual service",
            ));
        }
        self.range_writes
            .observe_native_joint_activation_fact(&database, bridge)?
            .map(|fact| fact.activation_sha256())
            .transpose()
    }
    pub(crate) fn require_actual_native_joint_bridge(
        &self,
        receipt: &crate::db::NativeJointServingBridgeReceipt,
    ) -> Result<()> {
        let database = checked_database_read(&self.db, &self.storage_policy)?;
        self.require_native_catalog_database(&database)?;
        self.range_writes
            .require_native_joint_host_base(&database, receipt.data().old_range().id)?;
        if receipt.local_node_id() != &self.node_id {
            return Err(data_error(
                "protected joint bridge belongs to another actual service",
            ));
        }
        receipt.require_current(&database)
    }
    pub(crate) fn publish_local_native_joint_bridge(
        &self,
        admission: &crate::distribution_range_handoff::NativeJointActivationAdmission,
        actual: &ActualServiceNativeJointPreparedEvidence,
        parent: &CancellationToken,
    ) -> Result<crate::db::NativeJointServingBridgeReceipt> {
        #[cfg(test)]
        let mut trace = crate::distribution_range_handoff::NativeJointPhaseTrace::new(
            "bridge-publish-service-total",
            &self.node_id,
            admission.test_phase_cancellation(),
        );
        parent.check()?;
        admission.require_publication_service_entry(self)?;
        let database = checked_database_read(&self.db, &self.storage_policy)?;
        // The protected remote publisher makes no mutation before the exact
        // original owner is proved under its native journal. On recovery it
        // also requires that proof before returning the existing bridge.
        // Both run under this same service and database guard.
        let protected_remote = admission.is_protected_remote_publication();
        if protected_remote {
            actual.require_phase_writer_lifetime(&actual.writer_domain.phase_owner())?;
        } else {
            actual.require_original_phase_owner(&database, &self.range_writes)?;
        }
        self.require_native_catalog_database(&database)?;
        if !protected_remote {
            actual.writer_domain.require_current(
                &database,
                &self.range_writes,
                admission.data().activation_range(),
            )?;
        }
        if actual.prepared.local_node_id() != &self.node_id {
            return Err(data_error(
                "joint native bridge publishes on another actual service",
            ));
        }
        let result = database.publish_native_joint_serving_bridge(
            admission,
            admission.committed(),
            &actual.prepared,
            &self.range_writes,
            &actual.catalogue,
            actual.lease.image(),
            actual.lease.frozen(),
            parent,
        )?;
        #[cfg(test)]
        trace.complete();
        Ok(result)
    }
    pub(crate) fn recover_local_native_joint_bridge(
        &self,
        admission: &crate::distribution_range_handoff::NativeJointActivationAdmission,
        actual: &ActualServiceNativeJointPreparedEvidence,
        parent: &CancellationToken,
    ) -> Result<Option<crate::db::NativeJointServingBridgeReceipt>> {
        parent.check()?;
        if admission.has_fresh_publication_phase() {
            // Final foreign sweep and all local proof checks are inside the
            // scoped native reader. It never recreates an absent receipt.
            let database = checked_database_read(&self.db, &self.storage_policy)?;
            self.require_native_catalog_database(&database)?;
            actual.require_original_phase_owner(&database, &self.range_writes)?;
            actual.writer_domain.require_current(
                &database,
                &self.range_writes,
                admission.data().activation_range(),
            )?;
            return database.recover_scoped_native_joint_bridge(
                admission,
                &actual.prepared,
                &self.range_writes,
                &actual.catalogue,
                actual.lease.image(),
                actual.lease.try_frozen()?,
                parent,
            );
        }
        admission.require_external_preparations_current()?;
        admission.require_local_preparation_current(self)?;
        if actual.prepared.checksum_sha256() != admission.local_preparation().checksum_sha256()
            || actual.prepared.native_database_incarnation()
                != admission.local_preparation().native_database_incarnation()
            || actual.prepared.local_node_id() != &self.node_id
        {
            return Err(data_error(
                "joint publication recovery substituted its actual local preparation/open",
            ));
        }
        let database = checked_database_read(&self.db, &self.storage_policy)?;
        self.require_native_catalog_database(&database)?;
        actual.require_original_phase_owner(&database, &self.range_writes)?;
        actual.writer_domain.require_current(
            &database,
            &self.range_writes,
            admission.data().activation_range(),
        )?;
        let result = database
            .read_existing_native_joint_serving_bridge(admission.committed(), &actual.prepared)?;
        parent.check()?;
        admission.require_live()?;
        Ok(result)
    }
    pub(crate) fn prepare_local_native_joint_serving(
        &self,
        committed: CommittedNativeJointDecisionObservation,
        lease: NativeJointServingLease,
        parent: &CancellationToken,
    ) -> Result<ActualServiceNativeJointPreparedEvidence> {
        let preparation_origin = PreparingOrigin::begin(parent);
        parent.check()?;
        let database = checked_database_read(&self.db, &self.storage_policy)?;
        self.require_native_catalog_database(&database)?;
        committed.require_current(&database)?;
        if matches!(&lease, NativeJointServingLease::Survivor(_))
            && lease.frozen().owner() != committed.data().promise().session_id
        {
            return Err(data_error(
                "joint survivor preparation does not own the exact permanent session",
            ));
        }

        self.require_native_writer_host_for_range(&database, committed.data().activation_range())?;
        if committed.native_receipt().local_node_id() != &self.node_id {
            return Err(data_error(
                "joint preparation uses another service's actual committed evidence",
            ));
        }
        let writer = self.range_writes.native_writer_host_state()?;
        writer.require_database(&database, committed.data().activation_range())?;
        let catalogue = self.range_writes.observe_native_joint_bridge_catalogue(
            &database,
            &committed,
            lease.image(),
            lease.frozen(),
        )?;
        if !Arc::ptr_eq(&writer, &self.range_writes.native_writer_host_state()?) {
            return Err(data_error(
                "joint writer registration changed before native preparation",
            ));
        }
        writer.require_database(&database, committed.data().activation_range())?;
        let prepared = database.prepare_native_joint_serving(
            &committed,
            &self.range_writes,
            &catalogue,
            lease.image(),
            lease.frozen(),
            parent,
        )?;
        let pin = database
            .range_mutation_gate()
            .try_source_capture_read_pin(committed.data().old_range().id, lease.frozen())?;
        drop(database);
        let origin = preparation_origin.seal(&prepared, &committed);
        let evidence = ActualServiceNativeJointPreparedEvidence {
            origin,
            committed,
            prepared,
            catalogue,
            writer_domain: crate::db::NativeJointWriterDomain::Installed(writer.clone()),
            writer: crate::db::NativeJointPhaseOwner::Writer(writer),
            lease,
            pin: parking_lot::Mutex::new(Some(pin)),
        };
        evidence.require_current(self)?;
        parent.check()?;
        Ok(evidence)
    }
}

impl ActualServiceNativeJointPreparedEvidence {
    pub(crate) fn writer_domain(&self) -> &crate::db::NativeJointWriterDomain {
        &self.writer_domain
    }
    pub(crate) fn observe_fresh_committed(
        &self,
        service: &ClusterDataNodeService,
        metadata: crate::distribution_consensus::HostMetadataReadObservation,
        business: Uuid,
        range: RangeId,
    ) -> Result<CommittedNativeJointDecisionObservation> {
        service.observe_joint_decision_with_writer_domain(
            &self.writer_domain,
            metadata,
            business,
            range,
        )
    }
    pub(crate) fn observe_fresh_committed_with_point(
        &self,
        service: &ClusterDataNodeService,
        metadata: crate::distribution_consensus::HostMetadataReadObservation,
        business: Uuid,
        range: RangeId,
        point: Option<Arc<crate::distribution_data::ActualNativeJointMetadataPoint>>,
    ) -> Result<CommittedNativeJointDecisionObservation> {
        self.require_original_writer_lifetime()?;
        service.observe_joint_decision_with_writer_domain_and_point(
            &self.writer_domain,
            metadata,
            business,
            range,
            point,
        )
    }
}
impl ClusterDataNodeService {
    pub(crate) fn observe_joint_decision_with_writer_domain(
        &self,
        domain: &crate::db::NativeJointWriterDomain,
        metadata: crate::distribution_consensus::HostMetadataReadObservation,
        business: Uuid,
        range: RangeId,
    ) -> Result<CommittedNativeJointDecisionObservation> {
        self.observe_joint_decision_with_writer_domain_and_point(
            domain, metadata, business, range, None,
        )
    }
    pub(crate) fn observe_joint_decision_with_writer_domain_and_point(
        &self,
        domain: &crate::db::NativeJointWriterDomain,
        metadata: crate::distribution_consensus::HostMetadataReadObservation,
        business: Uuid,
        range: RangeId,
        metadata_point: Option<Arc<crate::distribution_data::ActualNativeJointMetadataPoint>>,
    ) -> Result<CommittedNativeJointDecisionObservation> {
        if let Some(point) = &metadata_point {
            point.require_request(&metadata, business)?;
        }

        match domain {
            #[cfg(feature = "tls-replication")]
            crate::db::NativeJointWriterDomain::Registered(owner) => {
                let owner = owner.upgrade().ok_or_else(|| {
                    data_error("Registered decision original retained owner ended")
                })?;
                self.observe_registered_committed_joint_decision(
                    domain,
                    &owner,
                    metadata,
                    business,
                    range,
                    metadata_point,
                )
            }
            crate::db::NativeJointWriterDomain::Installed(_) => self
                .observe_committed_native_joint_decision_with_point(
                    metadata,
                    business,
                    range,
                    metadata_point,
                ),
            #[cfg(feature = "tls-replication")]
            crate::db::NativeJointWriterDomain::Closed(closed) => {
                metadata.require_live_request(business)?;
                if range != closed.range().id {
                    return Err(data_error("CLOSED joint observer selected another range"));
                }
                let database = checked_database_read(&self.db, &self.storage_policy)?;
                self.require_native_catalog_database(&database)?;
                domain.require_current(&database, &self.range_writes, closed.range())?;
                let local = metadata
                    .committed_topology(business)?
                    .nodes
                    .get(&self.node_id)
                    .ok_or_else(|| data_error("CLOSED joint actual local member missing"))?;
                let native = database.native_recovery_admission(
                    closed.data().cluster_id(),
                    closed.data().bootstrap_id(),
                    &self.node_id,
                    local.incarnation,
                )?;
                let actual = database.read_native_joint_decision(
                    &native,
                    range,
                    closed.data().checksum_sha256(),
                )?;
                if actual.data() != closed.data() {
                    return Err(data_error(
                        "CLOSED joint observer replaced actual protected decision",
                    ));
                }
                let evidence = super::ActualServiceNativeJointCommittedEvidence {
                    database_incarnation: native.database_incarnation().into(),
                    native: actual,
                    metadata,
                    business,
                    metadata_point,
                    closed_writer_domain: Some(domain.clone()),
                };
                let result =
                    CommittedNativeJointDecisionObservation::from_actual_service(evidence)?;
                result.require_current(&database)?;
                domain.require_current(&database, &self.range_writes, closed.range())?;
                Ok(result)
            }
        }
    }
    #[cfg(feature = "tls-replication")]
    pub(crate) fn prepare_local_joint_serving_with_closed_writer(
        &self,
        closed: Arc<crate::db::NativeClosedWriterDomain>,
        committed: CommittedNativeJointDecisionObservation,
        lease: NativeJointServingLease,
        parent: &CancellationToken,
    ) -> Result<ActualServiceNativeJointPreparedEvidence> {
        let preparation_origin = PreparingOrigin::begin(parent);
        parent.check()?;
        let database = checked_database_read(&self.db, &self.storage_policy)?;
        self.require_native_catalog_database(&database)?;
        let domain = crate::db::NativeJointWriterDomain::Closed(closed);
        domain.require_current(
            &database,
            &self.range_writes,
            committed.data().activation_range(),
        )?;
        committed.require_current(&database)?;
        if matches!(&lease, NativeJointServingLease::Survivor(_))
            && lease.try_frozen()?.owner() != committed.data().promise().session_id
        {
            return Err(data_error(
                "CLOSED writer joint preparation changed actual permanent OLD owner",
            ));
        }
        let writer = domain.actual_writer()?.clone();
        if committed.native_receipt().local_node_id() != &self.node_id {
            return Err(data_error(
                "CLOSED writer joint preparation changed actual node",
            ));
        }
        let catalogue = self.range_writes.observe_native_joint_bridge_catalogue(
            &database,
            &committed,
            lease.image(),
            lease.try_frozen()?,
        )?;
        domain.require_current(
            &database,
            &self.range_writes,
            committed.data().activation_range(),
        )?;
        let prepared = database.prepare_native_joint_serving(
            &committed,
            &self.range_writes,
            &catalogue,
            lease.image(),
            lease.try_frozen()?,
            parent,
        )?;
        let pin = database
            .range_mutation_gate()
            .try_source_capture_read_pin(committed.data().old_range().id, lease.try_frozen()?)?;
        drop(database);
        let origin = preparation_origin.seal(&prepared, &committed);
        let evidence = ActualServiceNativeJointPreparedEvidence {
            origin,
            committed,
            prepared,
            catalogue,
            writer: crate::db::NativeJointPhaseOwner::Writer(writer),
            writer_domain: domain,
            lease,
            pin: parking_lot::Mutex::new(Some(pin)),
        };
        evidence.require_current(self)?;
        parent.check()?;
        Ok(evidence)
    }
    pub(crate) fn require_joint_bridge_with_writer_domain(
        &self,
        receipt: &crate::db::NativeJointServingBridgeReceipt,
        domain: &crate::db::NativeJointWriterDomain,
    ) -> Result<()> {
        let database = checked_database_read(&self.db, &self.storage_policy)?;
        self.require_native_catalog_database(&database)?;
        domain.require_current(
            &database,
            &self.range_writes,
            receipt.data().activation_range(),
        )?;
        if receipt.local_node_id() != &self.node_id {
            return Err(data_error(
                "joint bridge writer domain changed actual local node",
            ));
        }
        receipt.require_current(&database)
    }
}
