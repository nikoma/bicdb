//! NEW-data preparation quorum after the actual OLD+NEW decision was durably
//! published and committed in metadata. These are real service/native-WAL
//! facts, not generic Ready replies or decoded membership/voter lists.
use super::*;
use crate::distribution_data::{ActualServiceNativeJointPreparedEvidence, ClusterDataNodeService};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::Arc;

mod phase;
mod preparation_custody;
mod publication;
#[cfg(feature = "tls-replication")]
mod remote_publication;
pub(crate) use phase::{NativeJointPreparationPhaseQuorum, NativeJointPreparationPhaseRound};
pub(crate) use preparation_custody::{
    NativeJointPreparationCustody, NativeJointPreparationPhaseFacts,
    NativeJointPreparationRetainedFacts,
};
pub(crate) use publication::NativeJointActivationProof;
pub(crate) use publication::{
    NativeJointActivatedQuorum, NativeJointOpenAdmission, NativeJointOpenPhaseQuorum,
    NativeJointOpenPhaseRound, NativeJointPublishedServingQuorum, NativeJointReleaseAdmission,
    NativeJointReleaseContinuation, NativeJointReleasePhaseQuorum, NativeJointReleasePhaseRound,
    NativeJointServingPolicyAdmission, NativeJointServingPublicationRound,
};
#[cfg(feature = "tls-replication")]
pub(crate) use publication::{
    NativeJointMemberRelease, NativeJointMemberReleaseOwner, NativeJointReleasePhaseFacts,
    NativeJointRemoteOldRetirementProof, NativeRemoteBridgeReleased,
    NativeRemoteJointActivationCertificate,
};
#[cfg(feature = "tls-replication")]
pub(crate) use publication::{NativeOpenFirstWindow, OPEN_RECOVERY_FOUND_NO_ACTIVATION};
#[cfg(all(test, feature = "tls-replication"))]
pub(crate) use remote_publication::{
    test_arm_bridge_second_window_fault, test_take_second_window_fault,
    NativeBridgeSecondWindowFault,
};
#[cfg(feature = "tls-replication")]
pub(crate) use remote_publication::{NativeBridgeFirstWindow, RECOVERY_ONLY_FOUND_NO_BRIDGE};

/// An uncounted bundle of genuine actual evidence and an untrusted service
/// association. Construction performs no validation and grants nothing.
/// Only a round's complete original record validation may count it.
pub(crate) struct NativeJointPreparedServingCandidate {
    actual: Arc<ActualServiceNativeJointPreparedEvidence>,
    service: Arc<Mutex<ClusterDataNodeService>>,
    fresh: Option<CommittedNativeJointDecisionObservation>,
    custody: Option<Arc<NativeJointPreparationCustody>>,
}
impl NativeJointPreparedServingCandidate {
    pub(crate) fn from_actual_service(
        actual: ActualServiceNativeJointPreparedEvidence,
        service: Arc<Mutex<ClusterDataNodeService>>,
    ) -> Self {
        Self {
            actual: Arc::new(actual),
            service,
            fresh: None,
            custody: None,
        }
    }
    #[cfg(test)]
    pub(crate) fn test_replace_service_association(
        mut self,
        service: Arc<Mutex<ClusterDataNodeService>>,
    ) -> Self {
        self.service = service;
        self
    }
    #[cfg(test)]
    pub(crate) fn test_request_memory(&self) -> serde_json::Value {
        self.fresh
            .as_ref()
            .unwrap_or_else(|| self.actual.committed())
            .test_request_memory()
    }
    #[cfg(test)]
    pub(crate) fn test_request_memory_probe(&self) -> Box<dyn Fn() -> serde_json::Value> {
        self.fresh
            .as_ref()
            .unwrap_or_else(|| self.actual.committed())
            .test_request_memory_probe()
    }
}

pub(crate) struct NativeJointPreparedServingObservation {
    actual: Arc<ActualServiceNativeJointPreparedEvidence>,
    service: Arc<Mutex<ClusterDataNodeService>>,
    fresh: Option<CommittedNativeJointDecisionObservation>,
    custody: Option<Arc<NativeJointPreparationCustody>>,
}
impl NativeJointPreparedServingObservation {
    pub(crate) fn from_actual_service(
        actual: ActualServiceNativeJointPreparedEvidence,
        service: Arc<Mutex<ClusterDataNodeService>>,
    ) -> Result<Self> {
        let result = Self {
            actual: Arc::new(actual),
            service,
            fresh: None,
            custody: None,
        };
        result.require_current()?;
        Ok(result)
    }
    fn require_current(&self) -> Result<()> {
        let service = self
            .service
            .try_lock()
            .ok_or_else(|| invalid("joint bridge service busy"))?;
        self.require_current_with_service(&service)
    }
    fn require_current_with_service(&self, service: &ClusterDataNodeService) -> Result<()> {
        if let Some(custody) = &self.custody {
            custody.require_actual(&self.actual)?;
            custody.require_service(&self.service)?;
            custody.require_original_caller()?;
        }
        match &self.fresh {
            Some(fresh) => {
                self.require_fresh_phase_current(service, fresh)?;
            }
            None => self.actual.require_current(service)?,
        }
        if let Some(custody) = &self.custody {
            custody.require_original_caller()?;
        }
        Ok(())
    }
    fn committed(&self) -> &CommittedNativeJointDecisionObservation {
        self.fresh
            .as_ref()
            .unwrap_or_else(|| self.actual.committed())
    }
    fn require_fresh_phase_current(
        &self,
        service: &ClusterDataNodeService,
        fresh: &CommittedNativeJointDecisionObservation,
    ) -> Result<crate::db::NativeJointPhaseOwner> {
        match &self.custody {
            Some(custody) => self
                .actual
                .require_current_under_preparation_custody(service, fresh, custody),
            None => self
                .actual
                .require_current_under_fresh_phase(service, fresh),
        }
    }
    fn release_fresh_pin(
        &self,
        service: &ClusterDataNodeService,
        fresh: &CommittedNativeJointDecisionObservation,
    ) -> Result<()> {
        match &self.custody {
            Some(custody) => self
                .actual
                .release_read_pin_under_preparation_custody(service, fresh, custody),
            None => self
                .actual
                .release_read_pin_under_fresh_phase(service, fresh),
        }
    }
    fn require_open_phase_current(
        &self,
        service: &ClusterDataNodeService,
        fresh: &CommittedNativeJointDecisionObservation,
        native: Arc<crate::db::NativeJointServingBridgeReceipt>,
    ) -> Result<crate::db::NativeJointPhaseOwner> {
        match &self.custody {
            Some(custody) => self
                .actual
                .require_current_under_open_preparation_custody(service, fresh, native, custody),
            None => self
                .actual
                .require_current_under_open_phase(service, fresh, native),
        }
    }
    fn require_local_open_scope(
        &self,
        scope: &crate::db::NativeJointBridgeReadScope<'_>,
        store: &crate::distribution_range_consensus::RangeWriteStore,
        fresh: &CommittedNativeJointDecisionObservation,
        native: Arc<crate::db::NativeJointServingBridgeReceipt>,
    ) -> Result<crate::db::NativeJointPhaseOwner> {
        match &self.custody {
            Some(custody) => self
                .actual
                .require_local_open_scope_with_preparation_custody(
                    scope, store, fresh, native, custody,
                ),
            None => self
                .actual
                .require_local_open_scope(scope, store, fresh, native),
        }
    }
    fn require_local_publication_scope(
        &self,
        scope: &crate::db::NativeJointPreparedPublicationScope<'_>,
        store: &crate::distribution_range_consensus::RangeWriteStore,
        fresh: &CommittedNativeJointDecisionObservation,
    ) -> Result<crate::db::NativeJointPhaseOwner> {
        match &self.custody {
            Some(custody) => self
                .actual
                .require_local_publication_scope_with_preparation_custody(
                    scope, store, fresh, custody,
                ),
            None => self
                .actual
                .require_local_publication_scope(scope, store, fresh),
        }
    }
    fn data(&self) -> &NativeJointDecisionData {
        self.actual.committed().data()
    }
    fn local_node_id(&self) -> &ClusterNodeId {
        self.actual.prepared().local_node_id()
    }
    fn release_read_pin(&self) -> Result<()> {
        let service = self
            .service
            .try_lock()
            .ok_or_else(|| invalid("joint bridge pin service busy"))?;
        if let Some(custody) = &self.custody {
            custody.require_actual(&self.actual)?;
        }
        match &self.fresh {
            Some(fresh) => self.release_fresh_pin(&service, fresh)?,
            None => self.actual.release_read_pin(&service)?,
        }
        if let Some(custody) = &self.custody {
            custody.require_original_caller()?;
        }
        Ok(())
    }
}

pub(crate) struct NativeJointPreparedServingRound {
    caller: crate::CancellationToken,
    data: NativeJointDecisionData,
    observations: BTreeMap<ClusterNodeId, Arc<NativeJointPreparedServingObservation>>,
    cancellation: crate::CancellationToken,
    poisoned: bool,
}
impl NativeJointPreparedServingRound {
    /// The initial scope comes only from a real prepared local service fact.
    /// There is no constructor accepting an intended range or decoded body.
    pub(crate) fn begin(
        first: NativeJointPreparedServingObservation,
        parent: &crate::CancellationToken,
    ) -> Result<Self> {
        Self::begin_candidate(
            NativeJointPreparedServingCandidate {
                actual: first.actual,
                service: first.service,
                fresh: first.fresh,
                custody: first.custody,
            },
            parent,
        )
    }
    /// The candidate remains uncounted until record performs the unchanged
    /// complete actual service/native/MStore and original deadline checks.
    pub(crate) fn begin_candidate(
        first: NativeJointPreparedServingCandidate,
        parent: &crate::CancellationToken,
    ) -> Result<Self> {
        let committed = first
            .fresh
            .as_ref()
            .unwrap_or_else(|| first.actual.committed());
        let cancellation = parent.child_with_deadline(committed.deadline());
        cancellation.check()?;
        let mut round = Self {
            caller: parent.child(),
            data: committed.data().clone(),
            observations: BTreeMap::new(),
            cancellation,
            poisoned: false,
        };
        // record performs the complete current service/native check before
        // counting this actual observation, under its original deadline and
        // publication guard. There is no admission between construction and
        // that check; repeating it here spends the same bounded authority twice.
        round.record_candidate(first)?;
        Ok(round)
    }
    #[cfg(test)]
    pub(crate) fn test_collection_deadline(&self) -> Option<std::time::Instant> {
        self.cancellation.deadline()
    }
    #[cfg(test)]
    pub(crate) fn test_collection_memory(&self) -> serde_json::Value {
        let now = std::time::Instant::now();
        serde_json::json!({"caller_cancel_requested":self.caller.is_cancel_requested(),
            "collection_cancel_requested":self.cancellation.is_cancel_requested(),
            "collection_remaining_us":self.cancellation.deadline().map(|d|d.saturating_duration_since(now).as_micros()),
            "collection_past_deadline_us":self.cancellation.deadline().map(|d|now.saturating_duration_since(d).as_micros()),
            "observations":self.observations.iter().map(|(id,o)|serde_json::json!({
                "node":id,"request":o.committed().test_request_memory(),
                "native_preparation_sha256":o.actual.prepared().checksum_sha256()})).collect::<Vec<_>>(),
            "poisoned":self.poisoned,"memory_observation_not_authority":true})
    }
    /// No checked observation escapes: the private container is passed
    /// directly to the original full record boundary before insertion.
    pub(crate) fn record_candidate(
        &mut self,
        candidate: NativeJointPreparedServingCandidate,
    ) -> Result<()> {
        self.record(NativeJointPreparedServingObservation {
            actual: candidate.actual,
            service: candidate.service,
            fresh: candidate.fresh,
            custody: candidate.custody,
        })
    }
    pub(crate) fn record(
        &mut self,
        observation: NativeJointPreparedServingObservation,
    ) -> Result<()> {
        if self.poisoned {
            return Err(invalid("joint bridge preparation round is poisoned"));
        }
        let result = self.record_inner(observation);
        if result.is_err() {
            self.poisoned = true;
        }
        result
    }
    fn record_inner(&mut self, observation: NativeJointPreparedServingObservation) -> Result<()> {
        self.cancellation.check()?;
        observation.require_current()?;
        let prepared = observation.actual.prepared();
        if observation.data() != &self.data
            || !self
                .data
                .new_members()
                .contains_key(observation.local_node_id())
            || prepared.decision_sha256() != self.data.checksum_sha256()
            || prepared.range_index() != self.data.range_index()
            || prepared.logical_genesis_sha256() != self.data.logical_genesis_sha256()
            || prepared.logical_history_sha256() != self.data.logical_history_sha256()
            || self.observations.contains_key(observation.local_node_id())
        {
            return Err(invalid(
                "joint bridge NEW prepared member/point conflicts or duplicates",
            ));
        }
        // Each local B is native evidence from THAT database. It is neither
        // compared with another replica's B nor substituted for range R.
        self.cancellation = self
            .cancellation
            .child_with_deadline(observation.committed().deadline());
        let observation = Arc::new(observation);
        let local = observation.local_node_id().clone();
        let retired = {
            let _version = observation.committed().native_publication_guard()?;
            self.cancellation.check()?;
            if let Some(custody) = &observation.custody {
                custody.require_original_caller()?;
            }
            self.observations.insert(local, observation.clone())
        };
        drop(retired);
        Ok(())
    }
    pub(crate) fn finish(self) -> Result<NativeJointPreparedServingQuorum> {
        self.cancellation.check()?;
        if self.poisoned
            || self.observations.len() < self.data.new_members().len() / 2 + 1
            || !self
                .observations
                .contains_key(&self.data.activation_range().leader)
        {
            return Err(invalid(
                "joint bridge needs an actual distinct NEW prepared majority and leader",
            ));
        }
        let quorum = NativeJointPreparedServingQuorum {
            caller: self.caller,
            data: self.data,
            observations: self.observations,
            cancellation: self.cancellation,
        };
        // Each record already validated its actual service/native state.
        // This quorum is still materialization audit, never a publication or
        // serving grant. Every mutation keeps its final complete foreign sweep
        // and exact local scope; do not spend the same original MQ window on
        // another identical full sweep merely to aggregate those observations.
        quorum.require_live()?;
        Ok(quorum)
    }
}

/// Actual NEW materialized/prepared quorum, still not a serving grant. The
/// original deadlines and owned physical freezes/pins remain retained.
pub(crate) struct NativeJointPreparedServingQuorum {
    caller: crate::CancellationToken,
    data: NativeJointDecisionData,
    observations: BTreeMap<ClusterNodeId, Arc<NativeJointPreparedServingObservation>>,
    cancellation: crate::CancellationToken,
}
impl NativeJointPreparedServingQuorum {
    fn require_original_caller(&self) -> Result<()> {
        self.caller.check()?;
        if self.cancellation.is_cancel_requested() {
            return Err(crate::BicDbError::QueryCanceled);
        }
        for observation in self.observations.values() {
            if let Some(custody) = &observation.custody {
                custody.require_original_caller()?;
            }
        }
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn test_cancel_original_quorum(&self) {
        self.cancellation.cancel();
    }
    #[cfg(test)]
    pub(crate) fn test_original_budget_remaining_ms(
        &self,
    ) -> (Option<u128>, BTreeMap<ClusterNodeId, u128>) {
        let now = std::time::Instant::now();
        (
            self.cancellation
                .deadline()
                .map(|deadline| deadline.saturating_duration_since(now).as_millis()),
            self.observations
                .iter()
                .map(|(node, observation)| {
                    (
                        node.clone(),
                        observation
                            .committed()
                            .deadline()
                            .saturating_duration_since(now)
                            .as_millis(),
                    )
                })
                .collect(),
        )
    }
    pub(crate) fn data(&self) -> &NativeJointDecisionData {
        &self.data
    }
    fn require_live(&self) -> Result<()> {
        self.cancellation.check()?;
        self.require_original_caller()?;
        for observation in self.observations.values() {
            observation.committed().require_metadata_current()?;
            if let Some(custody) = &observation.custody {
                custody.require_original_caller()?;
            }
            observation.actual.require_original_writer_lifetime()?;
        }
        self.cancellation.check()
    }
    pub(crate) fn require_current(&self) -> Result<()> {
        self.require_live()?;
        for observation in self.observations.values() {
            observation.require_current()?;
        }
        Ok(())
    }
    /// Counted activation writers can follow only after these read pins drain.
    /// This does NOT release a freeze, clear a promise or activate a catalogue.
    pub(super) fn release_read_pins_for_activation(&self) -> Result<()> {
        self.require_current()?;
        let mut released = true;
        for observation in self.observations.values() {
            released &= observation.actual.read_pin_already_released()?;
        }
        if released {
            // Idempotent path: still revalidate the ENTIRE actual set before
            // and after. None cannot become Some on these same observations.
            return self.require_current();
        }
        for observation in self.observations.values() {
            observation.release_read_pin()?;
        }
        self.require_current()
    }
}

/// Audit projection only. Its decoder cannot construct the quorum or the
/// publication admission below. Local visibility remains local to each vote.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct NativeJointPreparedServingVoteData {
    pub(crate) preparation_sha256: String,
    pub(crate) native_database_incarnation: String,
    pub(crate) actual_local_visibility_sequence: u64,
    pub(crate) metadata_context_id: Uuid,
    pub(crate) metadata_term: u64,
    pub(crate) metadata_read_index: u64,
}

/// The only native bridge publisher. Construction performs a real fresh Host
/// MQ AFTER collection and retains the actual quorum and original deadlines.
pub(crate) struct NativeJointActivationAdmission {
    backing: ActivationBacking,
    publication_claimed: std::sync::atomic::AtomicBool,
    local: Arc<NativeJointPreparedServingObservation>,
    fresh: CommittedNativeJointDecisionObservation,
    cancellation: crate::CancellationToken,
}
/// What stands behind the admission for every NEW member other than the
/// local one. The local member is always its actual retained preparation.
enum ActivationBacking {
    /// Every member's actual service is reachable in this process.
    Local {
        quorum: Arc<NativeJointPreparedServingQuorum>,
        phase: Option<Arc<NativeJointPreparationPhaseQuorum>>,
    },
    /// Every other member is a transport-minted authenticated PREPARATION
    /// observation this member collected itself inside one bounded window.
    /// Private construction: only this member's own remote publication.
    #[cfg(feature = "tls-replication")]
    Remote(remote_publication::RemoteActivationBacking),
}
impl NativeJointActivationAdmission {
    fn phase(&self) -> Option<&Arc<NativeJointPreparationPhaseQuorum>> {
        match &self.backing {
            ActivationBacking::Local { phase, .. } => phase.as_ref(),
            #[cfg(feature = "tls-replication")]
            ActivationBacking::Remote(_) => None,
        }
    }
    /// The in-process quorum and phase; a remote-backed admission has none
    /// and is published only by its own member's remote publication.
    fn local_backing(
        &self,
    ) -> Result<(
        &Arc<NativeJointPreparedServingQuorum>,
        Option<&Arc<NativeJointPreparationPhaseQuorum>>,
    )> {
        match &self.backing {
            ActivationBacking::Local { quorum, phase } => Ok((quorum, phase.as_ref())),
            #[cfg(feature = "tls-replication")]
            ActivationBacking::Remote(_) => Err(invalid(
                "remote-backed joint admission has no in-process prepared quorum",
            )),
        }
    }
}
impl NativeJointPreparedServingQuorum {
    #[cfg(feature = "tls-replication")]
    pub(crate) fn acquire_local_activation(
        self: &Arc<Self>,
        client: &crate::distribution_transport::TcpClusterRelocationTransport,
        metadata_leader: &ClusterNodeId,
        parent: &crate::CancellationToken,
    ) -> Result<NativeJointActivationAdmission> {
        #[cfg(test)]
        let mut phase_trace = NativeJointPhaseTrace::new(
            "activation-acquire-total",
            client.local_metadata_read_participant().node_id(),
            &self.cancellation,
        );
        self.require_current()?;
        let actor = client.local_metadata_read_participant();
        let local = self
            .observations
            .get(actor.node_id())
            .ok_or_else(|| invalid("joint activation requester has no actual NEW preparation"))?
            .clone();
        let expected = &self.data.new_members()[actor.node_id()];
        if actor.member_incarnation() != expected.incarnation {
            return Err(invalid(
                "joint activation actual transport incarnation changed",
            ));
        }
        let cancellation = parent.child_with_deadline(
            self.cancellation
                .deadline()
                .ok_or_else(|| invalid("joint NEW quorum has no original deadline"))?,
        );
        cancellation.check()?;
        let remaining = cancellation
            .deadline()
            .and_then(|deadline| deadline.checked_duration_since(std::time::Instant::now()))
            .ok_or_else(|| invalid("joint activation original budget expired"))?
            .min(std::time::Duration::from_secs(5));
        let business = Uuid::now_v7();
        // No database/service guard is held during the actual metadata I/O.
        let metadata = {
            #[cfg(test)]
            let mut trace =
                NativeJointPhaseTrace::new("activation-host-mq", actor.node_id(), &cancellation);
            let result = client.acquire_host_metadata_observation(
                metadata_leader,
                business,
                remaining,
                &cancellation,
            )?;
            #[cfg(test)]
            trace.complete();
            result
        };
        let metadata_point = ClusterDataNodeService::capture_actual_joint_metadata_point(
            &local.service,
            &metadata,
            business,
            &cancellation,
        )?;
        let fresh = {
            let service = local
                .service
                .try_lock()
                .ok_or_else(|| invalid("joint activation metadata binding service busy"))?;
            #[cfg(test)]
            let mut trace = NativeJointPhaseTrace::new(
                "activation-committed-local-binding",
                actor.node_id(),
                &cancellation,
            );
            let result = local.actual.observe_fresh_committed_with_point(
                &service,
                metadata,
                business,
                self.data.old_range().id,
                metadata_point,
            )?;
            #[cfg(test)]
            trace.complete();
            Ok::<_, BicDbError>(result)
        }?;
        let cancellation = cancellation.child_with_deadline(fresh.deadline());
        let result = NativeJointActivationAdmission {
            backing: ActivationBacking::Local {
                quorum: self.clone(),
                phase: None,
            },
            publication_claimed: std::sync::atomic::AtomicBool::new(false),
            local,
            fresh,
            cancellation,
        };
        result.require_live()?;
        // Keep real freeze ownership. Only the physical read pins are released
        // to admit the counted native metadata writer which follows.
        #[cfg(test)]
        let mut pins_trace = NativeJointPhaseTrace::new(
            "activation-release-revalidate-all-pins",
            actor.node_id(),
            &result.cancellation,
        );
        self.release_read_pins_for_activation()?;
        result.require_live()?;
        #[cfg(test)]
        {
            pins_trace.complete();
            phase_trace.complete();
        }
        Ok(result)
    }
}
impl NativeJointActivationAdmission {
    pub(super) fn claim_publication_attempt(&self) -> Result<()> {
        self.require_live()?;
        if self.has_fresh_publication_phase()
            && self
                .publication_claimed
                .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            return Err(invalid("fresh joint admission already attempted publication/recovery; collect a DISTINCT phase"));
        }
        Ok(())
    }
    pub(super) fn recover_local_native_bridge(
        &self,
        parent: &crate::CancellationToken,
    ) -> Result<Option<crate::db::NativeJointServingBridgeReceipt>> {
        parent.check()?;
        self.require_live()?;
        let service = self
            .local
            .service
            .try_lock()
            .ok_or_else(|| invalid("joint publication recovery local service busy"))?;
        service.recover_local_native_joint_bridge(self, &self.local.actual, parent)
    }
    /// The fresh publisher's mandatory COMPLETE external+local physical
    /// validation occurs in the native pre-WAL boundary under the real local
    /// service/DB guard. Do not repeat that same sweep in each wrapper.
    pub(crate) fn has_fresh_publication_phase(&self) -> bool {
        match &self.backing {
            ActivationBacking::Local { phase, .. } => phase.is_some(),
            // A remote window IS a distinct fresh full phase: every other
            // member reattested inside it and the local one under its lock.
            #[cfg(feature = "tls-replication")]
            ActivationBacking::Remote(_) => true,
        }
    }
    pub(crate) fn is_protected_remote_publication(&self) -> bool {
        match &self.backing {
            #[cfg(feature = "tls-replication")]
            ActivationBacking::Remote(_) => {
                self.fresh
                    .native_receipt()
                    .native_metadata_initialization_version()
                    == 1
            }
            ActivationBacking::Local { .. } => false,
        }
    }
    pub(crate) fn has_protected_remote_publication_window(&self) -> bool {
        match &self.backing {
            #[cfg(feature = "tls-replication")]
            ActivationBacking::Remote(remote) => {
                remote.has_first_window() && self.is_protected_remote_publication()
            }
            ActivationBacking::Local { .. } => false,
        }
    }
    pub(crate) fn require_publication_service_entry(
        &self,
        service: &ClusterDataNodeService,
    ) -> Result<()> {
        self.require_live()?;
        if !self.has_fresh_publication_phase() {
            self.require_external_preparations_current()?;
            self.require_local_preparation_current(service)?;
        }
        Ok(())
    }
    pub(crate) fn require_local_preparation_current(
        &self,
        service: &ClusterDataNodeService,
    ) -> Result<()> {
        self.require_live()?;
        match &self.backing {
            ActivationBacking::Local {
                phase: Some(phase), ..
            } => phase.require_member_with_service(self.local.local_node_id(), service),
            ActivationBacking::Local { phase: None, .. } => {
                self.local.require_current_with_service(service)
            }
            #[cfg(feature = "tls-replication")]
            ActivationBacking::Remote(remote) => {
                remote.require_local_with_service(&self.local, service)?;
                self.require_live()
            }
        }
    }
    pub(crate) fn require_local_publication_scope(
        &self,
        scope: &crate::db::NativeJointPreparedPublicationScope<'_>,
        store: &crate::distribution_range_consensus::RangeWriteStore,
    ) -> Result<()> {
        self.require_live()?;
        if self.has_protected_remote_publication_window() {
            // The live admission already validated this sealed decision
            // against the same topology. Check the request, MStore point and
            // actual journal identity before the local preparation proof.
            self.fresh.require_metadata_request_and_point()?;
            scope.require_committed_identity(&self.fresh)?;
        } else {
            self.fresh.require_current_with_publication_scope(scope)?;
        }
        let writer = self
            .local
            .require_local_publication_scope(scope, store, &self.fresh)?;
        match &self.backing {
            ActivationBacking::Local {
                phase: Some(phase), ..
            } => phase.require_local_publication_writer(self.local.local_node_id(), &writer)?,
            ActivationBacking::Local { phase: None, .. } => {}
            #[cfg(feature = "tls-replication")]
            ActivationBacking::Remote(remote) => {
                remote.require_local_publication_writer(&writer)?
            }
        }
        self.require_live()
    }
    #[cfg(test)]
    pub(crate) fn test_phase_cancellation(&self) -> &crate::CancellationToken {
        &self.cancellation
    }
    pub(crate) fn data(&self) -> &NativeJointDecisionData {
        match &self.backing {
            ActivationBacking::Local { quorum, .. } => &quorum.data,
            // The decision this member's own retained preparation protects.
            #[cfg(feature = "tls-replication")]
            ActivationBacking::Remote(_) => self.local.data(),
        }
    }
    pub(crate) fn committed(&self) -> &CommittedNativeJointDecisionObservation {
        &self.fresh
    }
    pub(crate) fn local_preparation(&self) -> &crate::db::NativeJointServingPreparation {
        self.local.actual.prepared()
    }
    pub(crate) fn require_live(&self) -> Result<()> {
        self.cancellation.check()?;
        self.fresh.require_metadata_current()?;
        if let Some(phase) = self.phase() {
            phase.require_live()?;
        }
        #[cfg(feature = "tls-replication")]
        if let ActivationBacking::Remote(remote) = &self.backing {
            remote.require_live(&self.local)?;
        }
        if self.fresh.data() != self.data()
            || self.fresh.native_receipt().local_node_id() != self.local.local_node_id()
        {
            return Err(invalid(
                "joint activation changed actual local prepared/committed decision",
            ));
        }
        let (term, index, context) = self.fresh.metadata_anchor();
        let post_quorum = |(vote_term, vote_index, vote_context): (u64, u64, Uuid)| {
            if context == vote_context || term < vote_term || index < vote_index {
                return Err(invalid(
                    "joint activation metadata is not independently post-NEW-quorum",
                ));
            }
            Ok(())
        };
        match &self.backing {
            ActivationBacking::Local { quorum, phase } => {
                for observation in quorum.observations.values() {
                    post_quorum(if let Some(phase) = phase {
                        phase
                            .committed(observation.local_node_id())?
                            .metadata_anchor()
                    } else {
                        observation.committed().metadata_anchor()
                    })?;
                }
            }
            #[cfg(feature = "tls-replication")]
            ActivationBacking::Remote(remote) => {
                for anchor in remote.anchors(self.data(), self.local.local_node_id())? {
                    post_quorum(anchor)?;
                }
            }
        }
        Ok(())
    }
    /// The journal commit point of this member's own bridge; see
    /// `RemoteActivationBacking::pass_commit_point`. In-process phases keep
    /// every check unchanged.
    pub(crate) fn pass_commit_point(&self) -> Result<()> {
        #[cfg(feature = "tls-replication")]
        if let ActivationBacking::Remote(remote) = &self.backing {
            return remote.pass_commit_point();
        }
        Ok(())
    }
    /// The decision to recover this member's existing exact bridge; see
    /// `RemoteActivationBacking::pass_recovery_point`.
    pub(crate) fn pass_recovery_point(&self) -> Result<()> {
        #[cfg(feature = "tls-replication")]
        if let ActivationBacking::Remote(remote) = &self.backing {
            return remote.pass_recovery_point();
        }
        Ok(())
    }
    /// Refuses a write by a recovery-only admission; see
    /// `RemoteActivationBacking::require_may_write`.
    pub(crate) fn require_may_write(&self) -> Result<()> {
        #[cfg(feature = "tls-replication")]
        if let ActivationBacking::Remote(remote) = &self.backing {
            return remote.require_may_write();
        }
        Ok(())
    }
    /// Whether this admission's first window passed its commit point.
    #[cfg(feature = "tls-replication")]
    pub(crate) fn passed_commit_point(&self) -> bool {
        match &self.backing {
            ActivationBacking::Remote(remote) => remote.passed_commit_point(),
            _ => false,
        }
    }
    /// The caller already owns THIS service latch. Every other local-service
    /// check is nonwaiting; never recursively acquire the current latch.
    pub(crate) fn require_external_preparations_current(&self) -> Result<()> {
        self.require_live()?;
        match &self.backing {
            ActivationBacking::Local { quorum, phase } => {
                for (node, observation) in &quorum.observations {
                    if node != self.local.local_node_id() {
                        if let Some(phase) = phase {
                            phase.require_member_current(node)?;
                        } else {
                            observation.require_current()?;
                        }
                    }
                }
            }
            // No other member's lock is reachable from this process. Every
            // other NEW member must still be inside the bounded window in
            // which it re-proved, under ITS lock, the identity counted here.
            #[cfg(feature = "tls-replication")]
            ActivationBacking::Remote(remote) => {
                remote.require_external_current(self.data(), self.local.local_node_id())?
            }
        }
        Ok(())
    }
    pub(crate) fn votes(&self) -> BTreeMap<ClusterNodeId, NativeJointPreparedServingVoteData> {
        let (quorum, phase) = match &self.backing {
            ActivationBacking::Local { quorum, phase } => (quorum, phase),
            #[cfg(feature = "tls-replication")]
            ActivationBacking::Remote(remote) => return remote.votes(&self.local),
        };
        quorum
            .observations
            .iter()
            .map(|(node, observation)| {
                let actual = observation.actual.prepared();
                let (term, index, context) = phase.as_ref().map_or_else(
                    || observation.committed().metadata_anchor(),
                    |phase| phase.observations[node].committed.metadata_anchor(),
                );
                (
                    node.clone(),
                    NativeJointPreparedServingVoteData {
                        preparation_sha256: actual.checksum_sha256().into(),
                        native_database_incarnation: actual.native_database_incarnation().into(),
                        actual_local_visibility_sequence: actual.actual_local_visibility_sequence(),
                        metadata_context_id: context,
                        metadata_term: term,
                        metadata_read_index: index,
                    },
                )
            })
            .collect()
    }
    fn publish_local_native_bridge(
        &self,
        parent: &crate::CancellationToken,
    ) -> Result<crate::db::NativeJointServingBridgeReceipt> {
        #[cfg(test)]
        let mut trace = NativeJointPhaseTrace::new(
            "activation-publish-total",
            self.local.local_node_id(),
            &self.cancellation,
        );
        parent.check()?;
        self.require_live()?;
        if !self.has_fresh_publication_phase() {
            self.require_external_preparations_current()?;
        }
        let service = self
            .local
            .service
            .try_lock()
            .ok_or_else(|| invalid("joint activation local service busy"))?;
        let result = service.publish_local_native_joint_bridge(self, &self.local.actual, parent)?;
        #[cfg(test)]
        trace.complete();
        Ok(result)
    }
}
