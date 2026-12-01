//! Actual SAME-service activation continuation facts, never a Ready/head vote.
//! Released members may legally advance; no application stamp spans a phase.
use super::*;
use crate::distribution_consensus::HostMetadataReadObservation;
use crate::distribution_range_consensus::{
    NativeJointCatalogueActivationFact, NativeJointReleaseObservedObligations,
};

#[derive(Clone, Copy)]
pub(crate) enum NativeJointReleaseOwnerView<'a> {
    Frozen(&'a FrozenRangeMutationPermit),
    Dropped(&'a crate::distribution_range_consensus::NativeJointCatalogueActivationReceipt),
}
pub(crate) struct ActualServiceNativeJointReleaseEvidence {
    committed: CommittedNativeJointDecisionObservation,
    native: Arc<crate::db::NativeJointServingBridgeReceipt>,
    activation: NativeJointCatalogueActivationFact,
    writer: crate::db::NativeJointPhaseOwner,
    writer_domain: crate::db::NativeJointWriterDomain,
    root: std::path::PathBuf,
    frozen_owner: Option<Uuid>,
    continuity: crate::db::NativeJointOpenContinuity,
    obligations: NativeJointReleaseObservedObligations,
    #[cfg(feature = "tls-replication")]
    strict_release_point_verified: bool,
}
fn require_original_dropped_binding(
    original: &crate::distribution_range_consensus::NativeJointCatalogueActivationReceipt,
    fact: &NativeJointCatalogueActivationFact,
    native: &crate::db::NativeJointServingBridgeReceipt,
) -> Result<()> {
    // Original receipt is historical binding ONLY; no expired lease is used.
    if original.store_open_id() != fact.store_open_id()
        || original.activation_sha256()? != fact.activation_sha256()?
        || original.native_bridge_sha256() != native.checksum_sha256()
        || original.native().native_database_incarnation() != native.native_database_incarnation()
    {
        return Err(data_error(
            "joint released owner changed actual original activation/store/open",
        ));
    }
    Ok(())
}
impl ActualServiceNativeJointReleaseEvidence {
    /// Necessary same-open historical released generation only. Expired
    /// metadata is never revived; a distinct fresh OWN/version and actual
    /// native/store/hook scope must authorize any later publication.
    pub(crate) fn historical_released_publication_point(
        &self,
    ) -> Result<(Arc<crate::db::NativeJointActivatedOpenGuard>, Uuid, String)> {
        if self.frozen_owner.is_some() {
            return Err(data_error("historical publication still owns Frozen"));
        }
        self.continuity.actual_released_publication_point()
    }
    /// Actual post-drop AND armed same-open generation. A Frozen or merely
    /// dropped/unarmed member cannot count toward a Serving-policy quorum.
    pub(crate) fn require_released_open(&self) -> Result<Uuid> {
        self.require_live()?;
        if self.frozen_owner.is_some() {
            return Err(data_error(
                "Serving writer policy still has an actual Frozen owner",
            ));
        }
        self.continuity.released_generation()
    }
    pub(crate) fn writer_domain_audit(&self) -> Result<serde_json::Value> {
        let generation = self.require_released_open()?;
        Ok(serde_json::json!({
            "metadata": self.committed.writer_domain_metadata_audit()?,
            "native_bridge_sha256": self.native.checksum_sha256(),
            "catalogue_activation_sha256": self.activation.activation_sha256()?,
            "released_generation": generation,
            "local_node_id": self.native.local_node_id(),
        }))
    }
    pub(crate) fn actual_released_publication_point(
        &self,
    ) -> Result<(Arc<crate::db::NativeJointActivatedOpenGuard>, Uuid, String)> {
        self.require_released_open()?;
        self.continuity.actual_released_publication_point()
    }
    pub(crate) fn observe_released_continuity(
        &self,
        store: &crate::distribution_range_consensus::RangeWriteStore,
    ) -> Result<crate::db::NativeJointOpenContinuity> {
        let expected = self.require_released_open()?;
        let actual = store.observe_native_joint_open_continuity(&self.activation)?;
        if actual.released_generation()? != expected {
            return Err(data_error(
                "Serving writer policy replaced actual released generation",
            ));
        }
        Ok(actual)
    }
    pub(crate) fn require_original_writer_identity(
        &self,
        original: &crate::db::NativeJointPhaseOwner,
    ) -> Result<()> {
        self.require_live()?;
        if !original.same_actual(&self.writer) {
            return Err(data_error(
                "joint release cannot replace preparation's original actual writer",
            ));
        }
        Ok(())
    }
    #[cfg(feature = "tls-replication")]
    pub(crate) fn strict_release_point_verified(&self) -> bool {
        self.strict_release_point_verified
    }
    pub(crate) fn committed(&self) -> &CommittedNativeJointDecisionObservation {
        &self.committed
    }
    pub(crate) fn activation(&self) -> &NativeJointCatalogueActivationFact {
        &self.activation
    }
    pub(crate) fn native(&self) -> &Arc<crate::db::NativeJointServingBridgeReceipt> {
        &self.native
    }
    pub(crate) fn require_live(&self) -> Result<()> {
        self.committed.require_current_metadata_only()?;
        self.continuity.require_observed_lifetime()?;
        self.writer
            .require_store(&self.root, self.activation.store_open_id())?;
        self.writer_domain.require_lifetime(
            &self.root,
            self.activation.store_open_id(),
            self.native.data().activation_range(),
        )
    }
    pub(crate) fn require_current(
        &self,
        service: &ClusterDataNodeService,
        owner: NativeJointReleaseOwnerView<'_>,
    ) -> Result<()> {
        self.require_live()?;
        let database = checked_database_read(&service.db, &service.storage_policy)?;
        service.require_native_catalog_database(&database)?;
        self.writer_domain.require_current(
            &database,
            &service.range_writes,
            self.native.data().activation_range(),
        )?;
        let scope = self.native.historical_cut_scope(&database)?;
        self.require_current_with_scope(service, &scope, owner)
    }
    pub(crate) fn require_current_with_scope(
        &self,
        service: &ClusterDataNodeService,
        scope: &crate::db::NativeJointHistoricalCutScope<'_>,
        owner: NativeJointReleaseOwnerView<'_>,
    ) -> Result<()> {
        if self.native.local_node_id() != &service.node_id {
            return Err(data_error(
                "joint release scope belongs to another actual service member",
            ));
        }
        self.require_current_with_store_scope(&service.range_writes, scope, owner)
    }
    pub(crate) fn require_current_with_store_scope(
        &self,
        store: &crate::distribution_range_consensus::RangeWriteStore,
        scope: &crate::db::NativeJointHistoricalCutScope<'_>,
        owner: NativeJointReleaseOwnerView<'_>,
    ) -> Result<()> {
        self.require_live()?;
        scope.require_native(&self.native)?;
        self.committed
            .require_current_with_historical_cut_scope(scope)?;
        self.activation
            .require_current_with_historical_cut_scope(scope, store)?;
        let writer = self.writer_domain.phase_owner();
        let range = self.native.data().activation_range();
        #[cfg(feature = "tls-replication")]
        if self
            .committed
            .native_receipt()
            .native_metadata_initialization_version()
            == 1
        {
            self.writer_domain
                .require_current_in_release_scope(scope, store, range)?;
        } else {
            self.writer_domain
                .require_current(scope.database(), store, range)?;
        }
        #[cfg(not(feature = "tls-replication"))]
        self.writer_domain
            .require_current(scope.database(), store, range)?;
        if !writer.same_actual(&self.writer) {
            return Err(data_error(
                "joint release current writer registration/open/member changed",
            ));
        }
        match owner {
            NativeJointReleaseOwnerView::Frozen(frozen) => {
                if self.frozen_owner != Some(frozen.owner()) {
                    return Err(data_error(
                        "joint release cannot refreeze/reassign an ended owner",
                    ));
                }
                store.require_frozen_joint_release_complete(scope, frozen)?;
                store.observe_owned_frozen_joint_generation(&self.activation)?;
            }
            NativeJointReleaseOwnerView::Dropped(original) => {
                require_original_dropped_binding(original, &self.activation, &self.native)?;
                // Actual armed guard OR actual dropped/unarmed drain, never a
                // numeric absence or resurrection of the old Frozen.
                store.observe_native_joint_open_continuity(&self.activation)?;
            }
        }
        store.require_native_joint_open_continuity(&self.activation, &self.continuity)?;
        self.obligations.require_preserved_current(store, scope)?;
        self.committed
            .require_current_with_historical_cut_scope(scope)?;
        self.require_live()
    }
}
impl ClusterDataNodeService {
    #[cfg(feature = "tls-replication")]
    pub(crate) fn reserve_released_joint_observation(
        &self,
        original: &crate::distribution_range_consensus::NativeJointCatalogueActivationReceipt,
        token: &crate::CancellationToken,
    ) -> Result<Option<crate::distribution_range_mutation::NativeReleaseObservationTurn>> {
        self.range_writes
            .reserve_joint_release_observation(original, token)
    }

    pub(crate) fn observe_actual_joint_release_member(
        &self,
        host: HostMetadataReadObservation,
        business: Uuid,
        native: Arc<crate::db::NativeJointServingBridgeReceipt>,
        owner: NativeJointReleaseOwnerView<'_>,
    ) -> Result<ActualServiceNativeJointReleaseEvidence> {
        let writer = self.range_writes.native_writer_host_state()?;
        self.observe_joint_release_member_with_domain(
            &crate::db::NativeJointWriterDomain::Installed(writer),
            host,
            business,
            native,
            owner,
        )
    }
    pub(crate) fn observe_joint_release_member_with_domain(
        &self,
        writer_domain: &crate::db::NativeJointWriterDomain,
        host: HostMetadataReadObservation,
        business: Uuid,
        native: Arc<crate::db::NativeJointServingBridgeReceipt>,
        owner: NativeJointReleaseOwnerView<'_>,
    ) -> Result<ActualServiceNativeJointReleaseEvidence> {
        self.observe_joint_release_member_with_domain_and_point(
            writer_domain,
            host,
            business,
            native,
            owner,
            None,
            false,
        )
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn observe_joint_release_member_with_domain_and_point(
        &self,
        writer_domain: &crate::db::NativeJointWriterDomain,
        host: HostMetadataReadObservation,
        business: Uuid,
        native: Arc<crate::db::NativeJointServingBridgeReceipt>,
        owner: NativeJointReleaseOwnerView<'_>,
        point: Option<Arc<crate::distribution_data::ActualNativeJointMetadataPoint>>,
        require_strict_release_point: bool,
    ) -> Result<ActualServiceNativeJointReleaseEvidence> {
        #[cfg(feature = "tls-replication")]
        let closed = matches!(writer_domain, crate::db::NativeJointWriterDomain::Closed(_));
        #[cfg(not(feature = "tls-replication"))]
        let closed = false;
        // The CLOSED path uses the protected decision already read under the
        // historical-cut journal below. Other owners keep their own evidence
        // constructors and lock ordering.
        let input = (host, point);
        let (committed, closed_input) = if closed {
            (None, Some(input))
        } else {
            let (host, point) = input;
            (
                Some(self.observe_joint_decision_with_writer_domain_and_point(
                    writer_domain,
                    host,
                    business,
                    native.data().old_range().id,
                    point,
                )?),
                None,
            )
        };
        let database = checked_database_read(&self.db, &self.storage_policy)?;
        self.require_native_catalog_database(&database)?;
        if !closed {
            writer_domain.require_current(
                &database,
                &self.range_writes,
                native.data().activation_range(),
            )?;
        }
        let (scope, observation) = if require_strict_release_point
            && native.uses_protected_release_observation()
            && matches!(owner, NativeJointReleaseOwnerView::Dropped(_))
        {
            let (scope, stamp) = native.released_observation_cut_scope(&database)?;
            (scope, Some(stamp))
        } else {
            (native.historical_cut_scope(&database)?, None)
        };
        #[cfg(feature = "tls-replication")]
        let mut scope = scope;
        let committed = match (committed, closed_input) {
            (Some(committed), None) => committed,
            #[cfg(feature = "tls-replication")]
            (None, Some((metadata, metadata_point))) => {
                metadata.require_live_request(business)?;
                let local = metadata
                    .committed_topology(business)?
                    .nodes
                    .get(&self.node_id)
                    .ok_or_else(|| data_error("CLOSED joint actual local member missing"))?;
                let decision = scope.take_closed_writer_decision()?;
                if decision.local_node_id() != &self.node_id
                    || decision.native_admission().local_member_incarnation() != local.incarnation
                {
                    return Err(data_error(
                        "CLOSED release scope changed actual local member/incarnation",
                    ));
                }
                let evidence = super::ActualServiceNativeJointCommittedEvidence {
                    database_incarnation: decision.native_database_incarnation().into(),
                    native: decision,
                    metadata,
                    business,
                    metadata_point,
                    closed_writer_domain: Some(writer_domain.clone()),
                };
                let committed =
                    CommittedNativeJointDecisionObservation::from_actual_service(evidence)?;
                writer_domain.require_current_in_release_scope(
                    &scope,
                    &self.range_writes,
                    native.data().activation_range(),
                )?;
                committed
            }
            _ => {
                return Err(data_error(
                    "release observation lost its local writer proof",
                ))
            }
        };
        committed.require_current_with_historical_cut_scope(&scope)?;
        let activation = self
            .range_writes
            .observe_native_joint_activation_fact_at_historical_cut(&scope, native.clone())?;
        let writer = writer_domain.phase_owner();
        if !closed {
            writer_domain.require_current(
                &database,
                &self.range_writes,
                native.data().activation_range(),
            )?;
        }
        let (frozen_owner, continuity) = match owner {
            NativeJointReleaseOwnerView::Frozen(frozen) => {
                self.range_writes
                    .require_frozen_joint_release_complete(&scope, frozen)?;
                (
                    Some(frozen.owner()),
                    self.range_writes
                        .observe_owned_frozen_joint_generation(&activation)?,
                )
            }
            NativeJointReleaseOwnerView::Dropped(original) => {
                require_original_dropped_binding(original, &activation, &native)?;
                (
                    None,
                    self.range_writes
                        .observe_native_joint_open_continuity(&activation)?,
                )
            }
        };
        let obligations = self
            .range_writes
            .observe_joint_release_obligations(&scope)?;
        self.range_writes
            .require_native_joint_open_continuity(&activation, &continuity)?;
        let strict_release_point_verified = require_strict_release_point
            && committed
                .native_receipt()
                .native_metadata_initialization_version()
                == 1;
        if strict_release_point_verified {
            if native.local_node_id() != &self.node_id {
                return Err(data_error(
                    "protected joint activation belongs to another actual service",
                ));
            }
            scope.require_current_release_frame_point()?;
        }
        committed.require_current_with_historical_cut_scope(&scope)?;
        let root = database.data_path().canonicalize()?;
        if let Some(stamp) = observation {
            stamp.require_current().map_err(|error| {
                data_error(format!("released joint observation is busy: {error}"))
            })?;
        }
        drop(scope);
        drop(database);
        Ok(ActualServiceNativeJointReleaseEvidence {
            committed,
            native,
            activation,
            writer,
            writer_domain: writer_domain.clone(),
            root,
            frozen_owner,
            continuity,
            obligations,
            #[cfg(feature = "tls-replication")]
            strict_release_point_verified,
        })
    }
}

impl ClusterDataNodeService {
    pub(crate) fn require_joint_release_metadata_point(
        &self,
        committed: &CommittedNativeJointDecisionObservation,
        db: &BicDb,
    ) -> Result<()> {
        committed.require_native_publication_metadata(db, &self.range_writes)
    }
    pub(crate) fn checked_native_joint_release_database(
        &self,
    ) -> Result<parking_lot::RwLockReadGuard<'_, BicDb>> {
        let database = checked_database_read(&self.db, &self.storage_policy)?;
        self.require_native_catalog_database(&database)?;
        Ok(database)
    }
    pub(crate) fn require_fresh_native_joint_release(
        &self,
        admission: &crate::distribution_range_handoff::NativeJointReleaseAdmission,
        owner: NativeJointReleaseOwnerView<'_>,
    ) -> Result<()> {
        let database = checked_database_read(&self.db, &self.storage_policy)?;
        self.require_native_catalog_database(&database)?;
        admission.writer_domain().require_current(
            &database,
            &self.range_writes,
            admission.native().data().activation_range(),
        )?;
        let scope = admission.native().historical_cut_scope(&database)?;
        admission.require_local_with_scope(self, &scope, owner)
    }
    pub(crate) fn arm_fresh_native_joint_release(
        &self,
        admission: &crate::distribution_range_handoff::NativeJointReleaseAdmission,
        original: &crate::distribution_range_consensus::NativeJointCatalogueActivationReceipt,
    ) -> Result<()> {
        let database = self.checked_native_joint_release_database()?;
        if !admission.is_protected_remote_release() {
            admission.writer_domain().require_current(
                &database,
                &self.range_writes,
                admission.native().data().activation_range(),
            )?;
        }
        // The kernel revalidates the exact pre/post writer and Dropped
        // continuity under this scope before acquiring the arm publication.
        let scope = admission.native().historical_cut_scope(&database)?;
        self.range_writes
            .arm_native_joint_from_fresh_release(&scope, admission, original)
    }
}
