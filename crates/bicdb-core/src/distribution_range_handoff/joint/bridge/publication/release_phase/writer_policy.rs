//! Necessary DATA-policy publication after a real ALL-released Open quorum.
//! It is not an ordinary enrolled read quorum, Ready or APP permission.
use super::*;

pub(crate) struct NativeJointServingPolicyAdmission {
    pub(super) backing: PolicyBacking,
    pub(super) local: ClusterNodeId,
    pub(super) post: ActualServiceNativeJointReleaseEvidence,
    pub(super) cancellation: crate::CancellationToken,
}
/// What stands behind a writer policy admission for every NEW member other
/// than the local one. The local member is always its own original
/// continuation entry and its own fresh release observations under its
/// service lock.
pub(super) enum PolicyBacking {
    /// Every member's actual service and owner is reachable in this process.
    Local(Arc<NativeJointReleasePhaseQuorum>),
    /// Every other member is a transport-minted authenticated WRITER AUDIT
    /// observation this member collected itself inside one bounded window.
    /// Private construction: only this member's own remote writer policy.
    #[cfg(feature = "tls-replication")]
    Remote(super::remote_release::RemotePolicyBacking),
}
impl NativeJointReleasePhaseQuorum {
    #[cfg(feature = "tls-replication")]
    pub(crate) fn acquire_local_writer_policy(
        self: &Arc<Self>,
        client: &crate::distribution_transport::TcpClusterRelocationTransport,
        leader: &ClusterNodeId,
    ) -> Result<NativeJointServingPolicyAdmission> {
        self.require_live()?;
        for member in self.members.values() {
            member.require_released_open()?;
        }
        if self.claimed.swap(true, std::sync::atomic::Ordering::AcqRel) {
            return Err(invalid(
                "joint all-released policy phase already selected an attempt",
            ));
        }
        let actor = client.local_metadata_read_participant();
        let local = actor.node_id().clone();
        let member = self
            .continuation
            .members
            .get(&local)
            .ok_or_else(|| invalid("joint writer policy recipient omitted"))?;
        if self.continuation.data.new_members()[&local].incarnation != actor.member_incarnation() {
            return Err(invalid("joint writer policy recipient incarnation changed"));
        }
        let business = Uuid::now_v7();
        let own = client.acquire_host_metadata_observation(
            leader,
            business,
            remaining(&self.cancellation)?,
            &self.cancellation,
        )?;
        let metadata_point = ClusterDataNodeService::capture_actual_joint_metadata_point(
            &member.service,
            &own,
            business,
            &self.cancellation,
        )?;
        let post = self.continuation.with_owner(&local, |service, owner| {
            let actual = service
                .try_lock()
                .ok_or_else(|| invalid("joint writer policy post-QQ service busy"))?;
            let evidence = actual.observe_joint_release_member_with_domain_and_point(
                &member.writer_domain,
                own,
                business,
                member.native.clone(),
                owner,
                metadata_point,
                false,
            )?;
            evidence.require_original_writer_identity(&member.writer)?;
            evidence.require_released_open()?;
            Ok(evidence)
        })?;
        let (term, index, context) = post.committed().metadata_anchor();
        for observed in self.members.values() {
            let old = observed.committed().metadata_anchor();
            if term < old.0 || index < old.1 || context == old.2 {
                return Err(invalid(
                    "writer policy needs independently post-all-released MQ",
                ));
            }
        }
        let result = NativeJointServingPolicyAdmission {
            cancellation: self
                .cancellation
                .child_with_deadline(post.committed().deadline()),
            backing: PolicyBacking::Local(self.clone()),
            local,
            post,
        };
        result.require_external_current()?;
        Ok(result)
    }
}
impl NativeJointServingPolicyAdmission {
    pub(crate) fn is_protected_remote_policy(&self) -> bool {
        match &self.backing {
            PolicyBacking::Local(_) => false,
            #[cfg(feature = "tls-replication")]
            PolicyBacking::Remote(_) => {
                self.post
                    .committed()
                    .native_receipt()
                    .native_metadata_initialization_version()
                    == 1
            }
        }
    }

    pub(crate) fn historical_native_bridge(
        &self,
    ) -> Arc<crate::db::NativeJointServingBridgeReceipt> {
        self.post.native().clone()
    }
    pub(crate) fn historical_released_publication_point(
        &self,
    ) -> Result<(Arc<crate::db::NativeJointActivatedOpenGuard>, Uuid, String)> {
        self.post.historical_released_publication_point()
    }
    fn continuation(&self) -> &NativeJointReleaseContinuation {
        match &self.backing {
            PolicyBacking::Local(phase) => &phase.continuation,
            #[cfg(feature = "tls-replication")]
            PolicyBacking::Remote(remote) => remote.continuation(),
        }
    }
    /// The local member's original continuation entry.
    fn member(&self) -> &ReleaseMember {
        &self.continuation().members[&self.local]
    }
    /// The local member's own pre-quorum release observation of this phase.
    fn local_phase(&self) -> &ActualServiceNativeJointReleaseEvidence {
        match &self.backing {
            PolicyBacking::Local(phase) => &phase.members[&self.local],
            #[cfg(feature = "tls-replication")]
            PolicyBacking::Remote(remote) => remote.local_phase(),
        }
    }
    pub(crate) fn data(&self) -> &NativeJointDecisionData {
        &self.continuation().data
    }
    pub(crate) fn native(&self) -> &crate::db::NativeJointServingBridgeReceipt {
        self.post.native()
    }
    pub(crate) fn activation(
        &self,
    ) -> &crate::distribution_range_consensus::NativeJointCatalogueActivationFact {
        self.post.activation()
    }
    pub(crate) fn local_node_id(&self) -> &ClusterNodeId {
        &self.local
    }
    pub(crate) fn require_live(&self) -> Result<()> {
        self.cancellation.check()?;
        match &self.backing {
            PolicyBacking::Local(phase) => {
                phase.require_live()?;
                for member in phase.members.values() {
                    member.require_released_open()?;
                }
            }
            // Liveness of every counted observation, every member released
            // and armed, and the in-process rule that the post observation
            // independently follows EVERY member's.
            #[cfg(feature = "tls-replication")]
            PolicyBacking::Remote(remote) => remote.require_live(&self.local, &self.post)?,
        }
        self.post.require_released_open()?;
        self.cancellation.check()
    }
    /// Before taking any local service/DB/journal guard.
    pub(crate) fn require_external_current(&self) -> Result<()> {
        self.require_live()?;
        match &self.backing {
            PolicyBacking::Local(phase) => {
                for node in phase.members.keys() {
                    phase.require_member_current(node)?;
                }
            }
            // No other member's lock is reachable from this process. The
            // local member is re-read under its own lock; every other NEW
            // member must still be inside the bounded window in which it
            // re-proved, under ITS lock, the state counted here.
            #[cfg(feature = "tls-replication")]
            PolicyBacking::Remote(remote) => {
                remote.require_external_current(&self.local, !self.is_protected_remote_policy())?
            }
        }
        self.require_live()
    }
    pub(crate) fn require_local_writer_identity(
        &self,
        service: &Arc<Mutex<ClusterDataNodeService>>,
        actual: &ClusterDataNodeService,
        original: &Arc<crate::db::NativeWriterHostState>,
    ) -> Result<()> {
        self.require_live()?;
        let member = self.member();
        if !Arc::ptr_eq(service, &member.service)
            || actual.node_id() != self.native().local_node_id()
            || !Arc::ptr_eq(original, member.writer.actual_writer()?)
        {
            return Err(invalid(
                "writer policy changed actual original service/State",
            ));
        }
        Ok(())
    }
    /// Complete local checks borrow the actual same protected native scope;
    /// no network or metadata-store lock is acquired at this boundary.
    pub(crate) fn require_local_current(
        &self,
        service: &Arc<Mutex<ClusterDataNodeService>>,
        actual: &ClusterDataNodeService,
        db: &crate::BicDb,
        original: &Arc<crate::db::NativeWriterHostState>,
    ) -> Result<()> {
        self.require_local_writer_identity(service, actual, original)?;
        let member = self.member();
        let scope = self.native().historical_cut_scope(db)?;
        let owner = NativeJointReleaseOwnerView::Dropped(&member.activation);
        self.local_phase()
            .require_current_with_scope(actual, &scope, owner)?;
        self.post
            .require_current_with_scope(actual, &scope, owner)?;
        self.require_live()
    }
    #[cfg(feature = "tls-replication")]
    pub(crate) fn require_local_registered_current(
        &self,
        service: &Arc<Mutex<ClusterDataNodeService>>,
        actual: &ClusterDataNodeService,
        db: &crate::BicDb,
        original: &Arc<crate::distribution_native_host::NativeRegisteredRemoteJointOwner>,
    ) -> Result<()> {
        self.require_live()?;
        let member = self.member();
        let crate::db::NativeJointPhaseOwner::Registered(owner) = &member.writer else {
            return Err(invalid(
                "Registered first policy cannot use an existing writer's admission",
            ));
        };
        if !Arc::ptr_eq(service, &member.service)
            || !std::sync::Weak::ptr_eq(owner, &Arc::downgrade(original))
        {
            return Err(invalid(
                "Registered first policy changed original service/receiver owner",
            ));
        }
        let scope = self.native().historical_cut_scope(db)?;
        let dropped = NativeJointReleaseOwnerView::Dropped(&member.activation);
        self.local_phase()
            .require_current_with_scope(actual, &scope, dropped)?;
        self.post
            .require_current_with_scope(actual, &scope, dropped)?;
        self.require_live()
    }
    #[cfg(feature = "tls-replication")]
    pub(crate) fn require_post_policy_metadata(
        &self,
        metadata: &crate::distribution_consensus::HostMetadataReadObservation,
        business: Uuid,
    ) -> Result<()> {
        self.require_live()?;
        metadata.require_live_request(business)?;
        self.data().require_metadata_domain(
            metadata.committed_topology(business)?,
            metadata.restore_activation(business)?,
        )?;
        let anchor = self.post.committed().metadata_anchor();
        if metadata.requester_node_id() != &self.local
            || metadata.context_id() == anchor.2
            || metadata.term() < anchor.0
            || metadata.read_index() < anchor.1
        {
            return Err(invalid("Registered first policy requires independently post-all-released actual OWN metadata"));
        }
        self.require_live()
    }
    pub(crate) fn actual_released_publication_point(
        &self,
    ) -> Result<(Arc<crate::db::NativeJointActivatedOpenGuard>, Uuid, String)> {
        self.post.actual_released_publication_point()
    }
    pub(crate) fn require_publication_request_memory(&self) -> Result<()> {
        self.cancellation.check()?;
        let continuation = self.continuation();
        continuation.caller.check()?;
        if continuation.original_cancel.is_cancel_requested() {
            return Err(crate::BicDbError::QueryCanceled);
        }
        self.post.committed().require_publication_request_memory()?;
        match &self.backing {
            PolicyBacking::Local(phase) => {
                phase.cancellation.check()?;
                for member in phase.members.values() {
                    member.committed().require_publication_request_memory()?;
                }
            }
            #[cfg(feature = "tls-replication")]
            PolicyBacking::Remote(remote) => remote.require_publication_request_memory()?,
        }
        Ok(())
    }
    pub(crate) fn native_publication_guard(
        &self,
    ) -> Result<Option<crate::distribution_data::ActualNativeJointMetadataPublicationGuard<'_>>>
    {
        self.post.committed().native_publication_guard()
    }
    pub(crate) fn require_local_with_store_scope(
        &self,
        store: &crate::distribution_range_consensus::RangeWriteStore,
        scope: &crate::db::NativeJointHistoricalCutScope<'_>,
    ) -> Result<()> {
        self.require_live()?;
        self.post
            .committed()
            .require_native_publication_metadata(scope.database(), store)?;
        let owner = NativeJointReleaseOwnerView::Dropped(&self.member().activation);
        self.local_phase()
            .require_current_with_store_scope(store, scope, owner)?;
        self.post
            .require_current_with_store_scope(store, scope, owner)?;
        self.require_live()
    }
    pub(crate) fn observe_local_continuity(
        &self,
        store: &crate::distribution_range_consensus::RangeWriteStore,
    ) -> Result<crate::db::NativeJointOpenContinuity> {
        self.require_live()?;
        self.post.observe_released_continuity(store)
    }
    pub(crate) fn open_quorum_audit(&self) -> Result<serde_json::Value> {
        self.require_live()?;
        let members = match &self.backing {
            PolicyBacking::Local(phase) => phase
                .members
                .iter()
                .map(|(node, member)| Ok((node.clone(), member.writer_domain_audit()?)))
                .collect::<Result<BTreeMap<_, _>>>()?,
            // The local entry is produced exactly as in-process; every other
            // entry is the DATA its member supplied, validated when counted.
            #[cfg(feature = "tls-replication")]
            PolicyBacking::Remote(remote) => remote.open_quorum_audit(&self.local)?,
        };
        Ok(
            serde_json::json!({"version":1,"decision_sha256":self.data().checksum_sha256(),"members":members}),
        )
    }
    pub(crate) fn post_metadata_audit(&self) -> Result<serde_json::Value> {
        self.require_live()?;
        self.post.committed().writer_domain_metadata_audit()
    }
}
