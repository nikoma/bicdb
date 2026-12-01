//! Member-local bridge steps after the joint decision is durable and the
//! membership is final. The authenticated peer supplies identity DATA only.
//! THIS member acquires its own fresh host metadata, compares the request
//! with the decision IT observes committed, and performs or re-proves only
//! its own local state. A reply is historical checksummed DATA: never a
//! quorum, phase, lease, publication or serving grant.
use super::*;
use crate::distribution_consensus::MetadataReadParticipant;
use crate::distribution_data::NativeJointServingLease;
use crate::distribution_metadata_read_provider::MetadataReadProvider;
use crate::distribution_range_consensus::NativeJointCatalogueActivationFact;
use crate::distribution_range_handoff::{
    NativeJointBridgePhaseKindV1, NativeJointHandoffRuntime, NativeJointHandoffStepOutcomeV1,
    NativeJointHandoffStepReplyV1, NativeJointHandoffStepRequestV1,
    NativeJointHandoffStepStageV1 as Stage, NativeJointMemberRelease,
    NativeJointMemberReleaseOwner, NativeJointPreparationCustody, NativeJointPreparationPhaseFacts,
    NativeJointPreparationRetainedFacts, NativeJointRemoteOldRetirementProof,
    NativeRemoteBridgeReleased,
};
use std::time::Duration;

/// A further sub-step starts only with this much of the request left. The
/// first sub-step of a call always runs so every call can make progress.
///
/// The receiver's deadline is the smaller of the request's own budget and
/// the listener's I/O timeout, which the operator hosts set to 2 s. The
/// first sub-step of a publication, Open, release or writer policy (own
/// metadata, one observation of every other member, the durable write) was
/// measured at 0.5 to 0.65 s between five processes and its confirmation
/// window at about 0.25 s. With the former 1.5 s the confirmation window
/// started only when the first sub-step had finished within 0.5 s: a member
/// that needed 0.52 s answered "not complete" on every repetition (23 in a
/// row, 18 s, in one measured move). 750 ms leaves the first sub-step 1.25 s
/// of a 2 s deadline and the confirmation window three times its measured
/// time. A window that still runs out fails closed as before: the durable
/// state exists, nothing is reported, and the same step is repeated.
pub(super) const MIN_BRIDGE_SUBSTEP_BUDGET: Duration = Duration::from_millis(750);

/// One member's retained bridge custody for one range. Created by the first
/// authorised `BridgePrepare` and kept by the member's own host: the later
/// publish/open/release steps of the same process continue from here.
pub(super) struct NativeBridgeMemberStep {
    binding_sha256: String,
    decision_sha256: String,
    /// The relocation this entry belongs to. Only this member's own fresh
    /// committed metadata decides whether that handoff is finished.
    relocation_id: crate::distribution::RelocationId,
    /// Set when a finished entry is released: the table keeps the session
    /// until the member host ends, so `Drop` does not cancel it.
    session_kept: bool,
    /// Member-owned preparation session. It outlives every finite request and
    /// ends with this retained entry; no request can renew or replace it.
    session: CancellationToken,
    /// A survivor's real lease after it left the CLOSED writer transition,
    /// retained here BEFORE the fallible native preparation can consume it.
    pub(super) lease: Option<NativeJointServingLease>,
    custody: Option<Arc<NativeJointPreparationCustody>>,
    /// Set BEFORE this member's first native publication attempt and cleared
    /// only when a second observation window confirmed it. While set, the
    /// durable effect of an earlier attempt is unknown or unconfirmed.
    publication_pending: bool,
    /// One publication attempt of this member at a time.
    publishing: Arc<AtomicBool>,
    /// This member's own durable bridge receipt, retained as soon as the
    /// native publisher returned it and before any later check.
    bridge: Option<Arc<crate::db::NativeJointServingBridgeReceipt>>,
    bridge_confirmed: bool,
    /// The first window of the attempt that passed this member's commit
    /// point. A later attempt recovers the bridge it decided instead of
    /// asking every other member again, and its second window compares
    /// against it. DATA; cleared when no such bridge exists.
    publication_first: Option<crate::distribution_range_handoff::NativeBridgeFirstWindow>,
    /// Same marker for this member's own catalogue activation.
    activation_pending: bool,
    /// This member's own catalogue activation receipt, retained as soon as
    /// the local activation returned it; historical once its phase ended.
    activation:
        Option<Arc<crate::distribution_range_consensus::NativeJointCatalogueActivationReceipt>>,
    activation_sha256: Option<String>,
    activation_confirmed: bool,
    /// The first window of the Open attempt that passed this member's
    /// commit point; same use as `publication_first`.
    activation_first: Option<crate::distribution_range_handoff::NativeOpenFirstWindow>,
    /// The original Registered receiver's release owner, retained under the
    /// same live admission that activated, until it moves into `release`.
    /// Always `None` on a surviving original member.
    release_owner: Option<crate::distribution_native_host::NativeRegisteredRemoteJointReleaseOwner>,
    /// This member's own release continuation entry, built from its retained
    /// preparation, confirmed bridge and confirmed activation together with
    /// the real freeze owner. Set together with `activation_confirmed`.
    release: Option<Arc<NativeJointMemberRelease>>,
    /// This member proved every NEW member durably open and holds no OLD
    /// custody of this decision any more.
    old_custody_retired: bool,
    /// Same uncertain marker for this member's own release: set before the
    /// first attempt, cleared only when a second window confirmed it.
    release_pending: bool,
    release_confirmed: bool,
    released_generation: Option<Uuid>,
    /// Historical member identities from a completed local drop and arm.
    /// A retry must freshly prove the actual released owner and other members.
    release_first: Option<Arc<NativeRemoteBridgeReleased>>,
}
impl Drop for NativeBridgeMemberStep {
    fn drop(&mut self) {
        // Custody cannot outlive the member host that retained it. The
        // session of a released finished entry is ended by the table.
        if !self.session_kept {
            self.session.cancel();
        }
    }
}
impl NativeBridgeMemberStep {
    /// Nothing of this member is held yet: no lease, custody, receipt,
    /// release continuation, uncertain marker or running attempt. Only such
    /// an entry may be bound again by a later authorised preparation.
    fn holds_nothing(&self) -> bool {
        self.lease.is_none()
            && self.custody.is_none()
            && self.bridge.is_none()
            && self.activation.is_none()
            && self.activation_sha256.is_none()
            && self.release_owner.is_none()
            && self.release.is_none()
            && self.released_generation.is_none()
            && !(self.publication_pending
                || self.bridge_confirmed
                || self.activation_pending
                || self.activation_confirmed
                || self.old_custody_retired
                || self.release_pending
                || self.release_confirmed
                || self.publishing.load(Ordering::Acquire))
    }
    pub(super) fn session(&self) -> &CancellationToken {
        &self.session
    }
    pub(super) fn custody(&self) -> Option<&Arc<NativeJointPreparationCustody>> {
        self.custody.as_ref()
    }
    /// Memory and durable evidence of this member's own publication; DATA.
    #[cfg(test)]
    pub(super) fn test_publication_evidence(&self) -> Result<serde_json::Value> {
        let custody = self.custody.as_ref();
        Ok(serde_json::json!({
            "publication_pending":self.publication_pending,
            "bridge_confirmed":self.bridge_confirmed,
            "retained_bridge_sha256":self.bridge.as_ref().map(|receipt|receipt.checksum_sha256().to_owned()),
            "read_pin_released":custody.map(|c|c.test_read_pin_released()).transpose()?,
            "durable_bridge":custody.map(|c|c.test_durable_bridge_record()).transpose()?.flatten(),
            "activation_pending":self.activation_pending,
            "activation_confirmed":self.activation_confirmed,
            "retained_activation_sha256":self.activation_sha256,
            "retained_activation_bridge_sha256":self.activation.as_ref().map(|a|a.native_bridge_sha256().to_owned()),
            "release_owner_retained":self.release_owner.is_some()
                || self.release.as_ref().is_some_and(|r|!r.data().old_members().contains_key(r.local_node_id())),
            "preparation_custody_retained":custody.is_some(),
            "release_continuation_retained":self.release.is_some(),
            "old_custody_retired":self.old_custody_retired,
            "release_pending":self.release_pending,
            "release_confirmed":self.release_confirmed,
            "released_generation":self.released_generation,
            "durable_activation_sha256":match (custody,&self.bridge) {
                (Some(custody),Some(bridge)) => custody.durable_activation_sha256(bridge)?,
                _ => None,
            },
        }))
    }
    /// Infallible custody transfer immediately after the genuine producer.
    pub(super) fn retain_custody(&mut self, custody: Arc<NativeJointPreparationCustody>) {
        self.custody = Some(custody);
        // The native preparation now owns the same real lease.
        self.lease = None;
    }
    pub(super) fn prepare_outcome(&self, stage: Stage) -> Result<NativeJointHandoffStepOutcomeV1> {
        Ok(match &self.custody {
            Some(custody) => {
                prepared_outcome(self.binding_sha256.clone(), custody.retained_facts()?, None)
            }
            None => NativeJointHandoffStepOutcomeV1::bridge_progress(
                self.binding_sha256.clone(),
                stage,
                self.decision_sha256.clone(),
            ),
        })
    }
}
/// This member's own writer DATA policy progress for one range. Kept beside
/// the member step it continues; never a policy, quorum or serving grant.
struct NativeBridgeWriterPolicyState {
    decision_sha256: String,
    relocation_id: crate::distribution::RelocationId,
    /// Set BEFORE this member's first policy attempt and cleared only when a
    /// second observation window confirmed it.
    pending: bool,
    confirmed: bool,
    publication: Option<Arc<NativeBridgeWriterPolicyPublication>>,
}

/// Historical DATA from the same attempt that published this exact policy.
/// It carries no live metadata evidence and never permits a native write.
struct NativeBridgeWriterPolicyPublication {
    first: Arc<NativeRemoteBridgeReleased>,
    checksum_sha256: String,
}
#[derive(Default)]
pub(super) struct NativeBridgeMemberSteps {
    steps: Mutex<BTreeMap<crate::RangeId, NativeBridgeMemberStep>>,
    /// A short latch: every holder performs a few memory operations and
    /// never keeps it across network, store or engine work.
    writer_policies: Mutex<BTreeMap<crate::RangeId, NativeBridgeWriterPolicyState>>,
    /// The member-owned sessions of released finished entries. The CLOSED
    /// writer domain a survivor's host keeps for its Serving policy checks
    /// this session as its lifetime, so a finished handoff does not end it:
    /// it ends, as before, with this table and the member host.
    finished_sessions: Mutex<Vec<CancellationToken>>,
}
impl Drop for NativeBridgeMemberSteps {
    fn drop(&mut self) {
        for session in self.finished_sessions.get_mut().drain(..) {
            session.cancel();
        }
    }
}
/// The most handoffs one member retains that are NOT finished in its own
/// committed metadata. Finished entries are released and never count.
const MAX_UNFINISHED_BRIDGE_STEPS: usize = 8;
/// Whether the handoff of `relocation` is finished in `topology`, which must
/// be this member's OWN fresh committed metadata: the relocation is terminal
/// with its handoff record cleaned, or it no longer exists.
pub(super) fn handoff_finished(
    topology: &crate::distribution::ClusterTopology,
    relocation: crate::distribution::RelocationId,
) -> bool {
    topology
        .relocations
        .get(&relocation)
        .is_none_or(|plan| !plan.is_active())
}
impl NativeBridgeMemberSteps {
    /// Release every retained entry whose handoff is finished in this
    /// member's own fresh committed metadata: its receipts, its release
    /// continuation and its writer policy progress end here and it no longer
    /// counts against the capacity. An entry of an unfinished handoff, or
    /// one with a running attempt, is never touched.
    pub(super) fn release_finished(
        &self,
        own_topology: &crate::distribution::ClusterTopology,
    ) -> Result<()> {
        self.release_finished_where(&|relocation| handoff_finished(own_topology, relocation))
    }
    fn release_finished_where(
        &self,
        finished: &dyn Fn(crate::distribution::RelocationId) -> bool,
    ) -> Result<()> {
        let ended = {
            let mut held = self.hold()?;
            let ranges = held
                .iter()
                .filter(|(_, step)| {
                    finished(step.relocation_id) && !step.publishing.load(Ordering::Acquire)
                })
                .map(|(range, _)| *range)
                .collect::<Vec<_>>();
            let mut ended = Vec::new();
            for range in ranges {
                if let Some(mut step) = held.remove(&range) {
                    step.session_kept = true;
                    self.finished_sessions.lock().push(step.session.clone());
                    ended.push(step);
                }
            }
            self.writer_policies
                .lock()
                .retain(|range, state| !finished(state.relocation_id) || held.contains_key(range));
            ended
        };
        // The real drops happen outside the table latch.
        drop(ended);
        Ok(())
    }
    /// How many entries this member retains; memory evidence.
    #[cfg(test)]
    pub(super) fn test_retained_ranges(&self) -> Result<Vec<crate::RangeId>> {
        Ok(self.hold()?.keys().copied().collect())
    }
    /// Memory evidence of this member's own writer policy step; DATA.
    #[cfg(test)]
    pub(super) fn test_writer_policy_evidence(&self, range: crate::RangeId) -> serde_json::Value {
        match self.writer_policies.lock().get(&range) {
            Some(state) => serde_json::json!({"decision_sha256":state.decision_sha256,
                "policy_pending":state.pending,"policy_confirmed":state.confirmed,
                "policy_publication_retained":state.publication.is_some()}),
            None => serde_json::Value::Null,
        }
    }
    pub(super) fn hold(
        &self,
    ) -> Result<parking_lot::MutexGuard<'_, BTreeMap<crate::RangeId, NativeBridgeMemberStep>>> {
        self.steps
            .try_lock()
            .ok_or_else(|| invalid("joint bridge step member custody busy"))
    }
    /// This member's own continuation entry once its release is confirmed.
    /// Memory custody only; every use re-observes under the service lock.
    pub(super) fn released_member(
        &self,
        range: crate::RangeId,
    ) -> Result<Arc<NativeJointMemberRelease>> {
        self.hold()?
            .get(&range)
            .filter(|step| step.release_confirmed && !step.release_pending)
            .and_then(|step| step.release.clone())
            .ok_or_else(|| invalid("joint bridge member holds no confirmed release"))
    }
    /// This member's confirmed release for `range` with its armed generation.
    pub(super) fn released_member_generation(
        &self,
        range: crate::RangeId,
    ) -> Result<(Arc<NativeJointMemberRelease>, Uuid)> {
        let missing = || invalid("joint bridge member holds no confirmed release");
        let held = self.hold()?;
        let step = held
            .get(&range)
            .filter(|step| step.release_confirmed && !step.release_pending)
            .ok_or_else(missing)?;
        Ok((
            step.release.clone().ok_or_else(missing)?,
            step.released_generation.ok_or_else(missing)?,
        ))
    }
    /// BLOCKING: retention of a produced outcome may not be skipped, so the
    /// caller waits for the table. It can wait behind any bounded request of
    /// this member that holds the table, including a preparation of another
    /// range, which holds it across its own metadata and engine work for up
    /// to its request budget. Used only where an outcome already exists.
    fn hold_for_retention(
        &self,
    ) -> parking_lot::MutexGuard<'_, BTreeMap<crate::RangeId, NativeBridgeMemberStep>> {
        self.steps.lock()
    }
    /// Bounded: used BEFORE this member gives anything up. A table held by
    /// another request (a preparation of another range can hold it for
    /// seconds) refuses instead of consuming the caller's live window.
    fn hold_before_custody_ends(
        &self,
    ) -> Result<parking_lot::MutexGuard<'_, BTreeMap<crate::RangeId, NativeBridgeMemberStep>>> {
        self.steps
            .try_lock_for(Duration::from_millis(250))
            .ok_or_else(|| {
                invalid(
                    "joint bridge step member custody busy; nothing was dropped or released, retry the step",
                )
            })
    }
}

/// The retained entry for a `BridgePrepare`, created only after the request
/// was authorised against this member's own committed metadata, including
/// the certified scope when the committed record carries it.
///
/// An entry that holds nothing yet (an earlier preparation was refused or
/// failed before it retained a lease or custody) is bound to this request
/// instead of refusing it: the same rule as a superseded install step,
/// replace only while nothing is held. The member-owned session stays. An
/// entry that holds anything keeps its exact identity and refuses another.
/// `finished`: this member's own fresh metadata shows this handoff finished;
/// nothing new is retained for it.
pub(super) fn retained_prepare_step<'a>(
    steps: &'a mut BTreeMap<crate::RangeId, NativeBridgeMemberStep>,
    request: &NativeJointHandoffStepRequestV1,
    finished: bool,
) -> Result<&'a mut NativeBridgeMemberStep> {
    let finished_refusal = || {
        invalid("joint bridge step refused: this handoff is finished in own metadata; nothing is prepared again")
    };
    let binding_sha256 = request.binding()?;
    let decision_sha256 = request
        .operation
        .bridge_decision_sha256()
        .ok_or_else(|| invalid("joint bridge step needs a committed decision identity"))?
        .to_owned();
    if let Some(retained) = steps.get_mut(&request.range_id) {
        if retained.binding_sha256 != binding_sha256 || retained.decision_sha256 != decision_sha256
        {
            if !retained.holds_nothing() {
                return Err(invalid(
                    "joint bridge step retains another exact decision preparation",
                ));
            }
            if finished {
                return Err(finished_refusal());
            }
            retained.binding_sha256 = binding_sha256;
            retained.decision_sha256 = decision_sha256;
            retained.relocation_id = request.relocation_id;
        }
    } else {
        if finished {
            return Err(finished_refusal());
        }
        if steps.len() >= MAX_UNFINISHED_BRIDGE_STEPS {
            return Err(invalid(
                "joint bridge step member custody capacity; no unfinished handoff is evicted",
            ));
        }
        steps.insert(
            request.range_id,
            NativeBridgeMemberStep {
                binding_sha256,
                decision_sha256,
                relocation_id: request.relocation_id,
                session_kept: false,
                session: CancellationToken::new(Arc::new(AtomicBool::new(false)), None),
                lease: None,
                custody: None,
                publication_pending: false,
                publishing: Arc::new(AtomicBool::new(false)),
                bridge: None,
                bridge_confirmed: false,
                publication_first: None,
                activation_pending: false,
                activation: None,
                activation_sha256: None,
                activation_confirmed: false,
                activation_first: None,
                release_owner: None,
                release: None,
                old_custody_retired: false,
                release_pending: false,
                release_confirmed: false,
                released_generation: None,
                release_first: None,
            },
        );
    }
    Ok(steps.get_mut(&request.range_id).unwrap())
}

fn prepared_outcome(
    binding_sha256: String,
    facts: NativeJointPreparationRetainedFacts,
    phase: Option<(NativeJointBridgePhaseKindV1, u64)>,
) -> NativeJointHandoffStepOutcomeV1 {
    let mut outcome = NativeJointHandoffStepOutcomeV1::bridge_progress(
        binding_sha256,
        Stage::Complete,
        facts.decision_sha256,
    );
    outcome.preparation_sha256 = Some(facts.preparation_sha256);
    outcome.native_database_incarnation = Some(facts.native_database_incarnation);
    outcome.local_visibility_sequence = Some(facts.local_visibility_sequence);
    outcome.decision_receipt_sha256 = Some(facts.decision_receipt_sha256);
    outcome.store_open_id = Some(facts.store_open_id);
    outcome.writer_identity_sha256 = Some(facts.writer_identity_sha256);
    if let Some((kind, remaining_ms)) = phase {
        outcome.phase_kind = Some(kind);
        outcome.window_remaining_ms = Some(remaining_ms);
    }
    outcome
}

pub(super) fn bridge_remaining(token: &CancellationToken) -> Result<Duration> {
    token.check()?;
    token
        .deadline()
        .and_then(|deadline| deadline.checked_duration_since(Instant::now()))
        .filter(|left| !left.is_zero())
        .ok_or(BicDbError::QueryTimedOut)
}

/// This member's own fresh committed metadata for one bounded sub-step.
/// Never retained across sub-steps and never derived from request DATA.
pub(super) struct BridgeStepOwn {
    pub(super) own: HostMetadataReadObservation,
    pub(super) business: Uuid,
    pub(super) anchor: (u64, u64, Uuid),
    pub(super) birth: crate::distribution::NativeStoreBirthV1,
    /// The authenticated peer is the range leader or the metadata leader.
    pub(super) coordinator: bool,
}

/// Authenticate the peer and bind the request to the decision committed in
/// THIS member's own fresh metadata (`require_committed_bridge_decision`,
/// which covers the certified scope), before any retained state is created,
/// read or disclosed.
///
/// A mutation is accepted only from the coordinator: the same initiator
/// predicate every other handoff mutation uses (the range leader or the
/// metadata leader), evaluated against this member's own observation. A
/// read-only observation is also accepted from another data voter of the
/// final membership; the caller re-checks that peer against the NEW member
/// set of the committed decision it observes natively.
pub(super) fn acquire_bridge_step_own(
    provider: &MetadataReadProvider,
    transport: &TcpClusterRelocationTransport,
    peer: &MetadataReadParticipant,
    request: &NativeJointHandoffStepRequestV1,
    token: &CancellationToken,
) -> Result<BridgeStepOwn> {
    token.check()?;
    request.require_shape()?;
    if request.operation.bridge_decision_sha256().is_none() {
        return Err(invalid(
            "joint bridge step needs a committed decision identity",
        ));
    }
    let local = transport.local_metadata_read_participant();
    let leader = provider
        .current_metadata_leader_hint(token)?
        .ok_or_else(|| invalid("joint bridge step current metadata leader unavailable"))?;
    let business = Uuid::now_v7();
    // Asked for the remainder plus the leader's reply margin, so that this
    // member's observation lasts until its own step ends; see
    // `observation_budget`.
    let own = transport.acquire_host_metadata_observation(
        &leader,
        business,
        (bridge_remaining(token)? + crate::distribution_transport::SERVED_REPLY_MARGIN)
            .min(Duration::from_secs(5)),
        token,
    )?;
    let topology = own.committed_topology(business)?;
    let actor = topology
        .nodes
        .get(peer.node_id())
        .ok_or_else(|| invalid("joint bridge step authenticated actor absent"))?;
    if peer.plaintext_loopback()
        || peer.node_id() == local.node_id()
        || actor.lifecycle != ClusterNodeLifecycle::Active
        || actor.incarnation != peer.member_incarnation()
        || peer
            .certificate_sha256()
            .is_none_or(|pin| !actor.accepts_tls_certificate_sha256(pin))
        || own.requester_node_id() != local.node_id()
        || own.requester_incarnation() != local.member_incarnation()
    {
        return Err(invalid(
            "joint bridge step actual peer/credential differs from committed member",
        ));
    }
    let range = require_committed_bridge_decision(topology, local.node_id(), request)?;
    let voter = |node: &ClusterNodeId| {
        range.replicas.iter().any(|replica| {
            &replica.node_id == node && replica.role == crate::distribution::RangeReplicaRole::Voter
        })
    };
    let coordinator = peer.node_id() == &leader || &range.leader == peer.node_id();
    if !(coordinator || (request.operation.read_only() && voter(peer.node_id()))) {
        return Err(invalid(
            "joint bridge step authenticated peer is not an admitted initiator",
        ));
    }
    let birth = topology
        .nodes
        .get(local.node_id())
        .and_then(|node| node.native_store_birth_v1.clone())
        .ok_or_else(|| invalid("joint bridge step local native birth absent"))?;
    let anchor = (own.term(), own.read_index(), own.context_id());
    token.check()?;
    Ok(BridgeStepOwn {
        own,
        business,
        anchor,
        birth,
        coordinator,
    })
}

/// Bind `request` to the decision committed in `topology`, which must be
/// THIS member's own fresh committed metadata: the relocation, its session,
/// the decision digest and stage of its handoff record, the certified scope
/// of that record when it carries one, and this member's place in the
/// committed membership. Nothing is retained, read or disclosed for a
/// request that fails here. Returns the committed range.
pub(super) fn require_committed_bridge_decision<'a>(
    topology: &'a crate::distribution::ClusterTopology,
    local: &ClusterNodeId,
    request: &NativeJointHandoffStepRequestV1,
) -> Result<&'a crate::distribution::RangeDescriptor> {
    request.require_shape()?;
    let decision = request
        .operation
        .bridge_decision_sha256()
        .ok_or_else(|| invalid("joint bridge step needs a committed decision identity"))?;
    let retiring = matches!(
        &request.operation,
        crate::distribution_range_handoff::NativeJointHandoffStepOperationV1::SourceRetire { .. }
    );
    let relocation = topology
        .relocations
        .get(&request.relocation_id)
        .ok_or_else(|| invalid("joint bridge step relocation absent from own metadata"))?;
    let record = relocation
        .native_joint_handoff_v1
        .as_ref()
        .ok_or_else(|| invalid("joint bridge step decision is not committed in own metadata"))?;
    let range = topology
        .range_by_id(request.range_id)
        .ok_or_else(|| invalid("joint bridge step range absent from own metadata"))?;
    let voter = |node: &ClusterNodeId| {
        range.replicas.iter().any(|replica| {
            &replica.node_id == node && replica.role == crate::distribution::RangeReplicaRole::Voter
        })
    };
    if relocation.range_id != request.range_id
        || relocation.plan_id != request.plan_id
        || relocation.learner_epoch != request.range_epoch
        || relocation.handoff_session.as_ref().is_none_or(|session| {
            session.session_id != request.session_id || session.nonce != request.nonce
        })
        || record.stage() < crate::distribution::NativeJointHandoffStageV1::AwaitingActivation
        || record.decision_sha256() != decision
        || record.session_id() != request.session_id
        || record.nonce() != request.nonce
        || if retiring {
            // The retired source: named by the committed relocation, absent
            // from the committed final membership, after the recorded
            // activation of every member of the new set.
            relocation.source.as_ref() != Some(local)
                || range
                    .replicas
                    .iter()
                    .any(|replica| &replica.node_id == local)
                || record.stage() < crate::distribution::NativeJointHandoffStageV1::AwaitingCleanup
        } else {
            !voter(local)
        }
    {
        return Err(invalid(
            "joint bridge step differs from the decision committed in own metadata",
        ));
    }
    // The scope the certification committed with this record. A record that
    // was certified without it leaves the scope to the member's own native
    // decision, compared before anything is prepared.
    if let Some(committed) =
        crate::distribution_range_handoff::NativeJointCommittedDecision::from_committed(relocation)?
    {
        if request.require_decision(&committed).is_err() {
            return Err(invalid(
                "joint bridge step scope differs from the certified decision committed in own metadata",
            ));
        }
    }
    Ok(range)
}

/// Scheduling only. The observer must still prove a fresh release from the
/// target's actual open generation after the existing APP has drained.
fn may_take_release_observation_turn(
    fresh: &BridgeStepOwn,
    peer: &MetadataReadParticipant,
    request: &NativeJointHandoffStepRequestV1,
    release: &NativeJointMemberRelease,
) -> Result<bool> {
    use crate::distribution::NativeJointHandoffStageV1::AwaitingActivation;
    use crate::distribution_native_read::canonical_range;

    let data = release.data();
    let target = release.local_node_id();
    if !fresh.coordinator
        || fresh.own.metadata_leader_id() != peer.node_id()
        || data.new_members().contains_key(peer.node_id())
        || !release.bridge().uses_protected_release_observation()
        || target != &data.activation_range().leader
        || data.old_members().contains_key(target)
    {
        return Ok(false);
    }
    let topology = fresh.own.committed_topology(fresh.business)?;
    let awaiting = topology
        .relocations
        .get(&request.relocation_id)
        .is_some_and(|relocation| {
            &relocation.target == target
                && relocation
                    .native_joint_handoff_v1
                    .as_ref()
                    .is_some_and(|record| record.stage() == AwaitingActivation)
        });
    Ok(awaiting
        && topology.range_by_id(request.range_id).is_some_and(|range| {
            canonical_range(range) == canonical_range(data.activation_range())
        }))
}

/// Read-only PREPARATION phase observation of this member's retained custody.
/// A member that retained nothing has nothing to attest and refuses.
pub(super) fn observe_bridge_phase(
    steps: &NativeBridgeMemberSteps,
    peer: &MetadataReadParticipant,
    request: &NativeJointHandoffStepRequestV1,
    kind: NativeJointBridgePhaseKindV1,
    fresh: BridgeStepOwn,
    writer_audit: &mut Option<serde_json::Value>,
    served_from: Instant,
    token: &CancellationToken,
) -> Result<(NativeJointHandoffStepOutcomeV1, (u64, u64, Uuid))> {
    enum Retained {
        Preparation(
            Arc<NativeJointPreparationCustody>,
            Option<Arc<crate::db::NativeJointServingBridgeReceipt>>,
        ),
        /// The entry and whether this member's own second window confirmed
        /// its release.
        Release(Arc<NativeJointMemberRelease>, bool),
    }
    let nothing =
        || invalid("joint bridge phase observation of this kind has no retained member state yet");
    let retained = {
        let held = steps.hold()?;
        let step = held.get(&request.range_id);
        match kind {
            NativeJointBridgePhaseKindV1::Preparation | NativeJointBridgePhaseKindV1::Open => {
                let custody = step
                    .and_then(|step| step.custody().cloned())
                    .ok_or_else(|| invalid("joint bridge phase member retains no preparation"))?;
                let bridge = match kind {
                    // Only a bridge this member itself published AND
                    // confirmed is attested; an unconfirmed or absent one
                    // has nothing to report.
                    NativeJointBridgePhaseKindV1::Open => Some(
                        step.filter(|step| step.bridge_confirmed && !step.publication_pending)
                            .and_then(|step| step.bridge.clone())
                            .ok_or_else(nothing)?,
                    ),
                    _ => None,
                };
                Retained::Preparation(custody, bridge)
            }
            // Only a catalogue activation this member itself persisted AND
            // confirmed has a release continuation entry to attest.
            NativeJointBridgePhaseKindV1::Release | NativeJointBridgePhaseKindV1::WriterAudit => {
                let step =
                    step.filter(|step| step.activation_confirmed && !step.activation_pending);
                Retained::Release(
                    step.and_then(|step| step.release.clone())
                        .ok_or_else(nothing)?,
                    step.is_some_and(|step| step.release_confirmed && !step.release_pending),
                )
            }
        }
    };
    // The NEW member set comes from the decision this member itself holds
    // natively, never from the request or from the peer.
    let data = match &retained {
        Retained::Preparation(custody, _) => custody.data(),
        Retained::Release(release, _) => release.data(),
    };
    request.require_decision(data)?;
    if data
        .new_members()
        .get(peer.node_id())
        .is_none_or(|member| member.incarnation != peer.member_incarnation())
        && !fresh.coordinator
    {
        return Err(invalid(
            "joint bridge phase observer is outside the committed NEW member set",
        ));
    }
    let needs_origin_turn = match &retained {
        Retained::Release(release, true) if kind == NativeJointBridgePhaseKindV1::Release => {
            may_take_release_observation_turn(&fresh, peer, request, release)?
        }
        _ => false,
    };
    let BridgeStepOwn { own, business, .. } = fresh;
    // The reported window counts from `served_from`, the instant this
    // member began serving the request. The observer adds it to the instant
    // the request LEFT, which is not later than `served_from`, so the frame
    // still closes no later than this member's own observation. Counted from
    // the reply instead, every frame lost the whole time this member spent
    // observing (about a second on a slow host) on top of the observer's
    // round trip, and a window of two or three members never held.
    let window = |deadline: Instant| -> Result<u64> {
        deadline
            .checked_duration_since(Instant::now())
            .filter(|left| !left.is_zero())
            .ok_or(BicDbError::QueryTimedOut)?;
        Ok(deadline
            .saturating_duration_since(served_from)
            .as_millis()
            .clamp(1, 5000) as u64)
    };
    let (custody, bridge) = match retained {
        Retained::Preparation(custody, bridge) => (custody, bridge),
        Retained::Release(release, release_confirmed) => {
            // A release is attested to a peer only after this member's own
            // second window confirmed it, exactly as its bridge and its
            // activation are. Until then the member reports what it durably
            // holds (bridge and activation) and reports itself NOT released,
            // with no writer audit: its freeze may already be dropped and
            // armed, but no window of its own confirmed that yet.
            let mut facts = if kind == NativeJointBridgePhaseKindV1::WriterAudit
                && release_confirmed
            {
                // This member's own audit is DATA that the observing member
                // validates independently.
                release.observe_fresh_writer_audit_phase(own, business, token)?
            } else if needs_origin_turn {
                release.observe_fresh_release_with_origin_handoff(own, business, token, false)?
            } else {
                release.observe_fresh_release_phase(own, business, token, true)?
            };
            if !release_confirmed {
                facts.released_generation = None;
                facts.writer_audit = None;
            }
            *writer_audit = facts.writer_audit;
            #[cfg(test)]
            if let Some(substitute) = writer_audit.as_ref().and_then(|_| {
                test_take_writer_audit_substitute(release.local_node_id(), &facts.activation_sha256)
            }) {
                *writer_audit = Some(substitute);
            }
            let mut outcome = prepared_outcome(
                request.binding()?,
                facts.retained,
                Some((kind, window(facts.deadline)?)),
            );
            outcome.bridge_receipt_sha256 = Some(facts.bridge.0);
            outcome.bridge_anchor = Some(facts.bridge.1);
            outcome.activation_sha256 = Some(facts.activation_sha256);
            outcome.released = Some(facts.released_generation.is_some());
            outcome.released_generation = facts.released_generation;
            return Ok((outcome, facts.metadata_anchor));
        }
    };
    let facts: NativeJointPreparationPhaseFacts = match &bridge {
        None => custody.observe_fresh_preparation_phase(own, business, token)?,
        Some(bridge) => custody.observe_fresh_open_phase(bridge, own, business, token)?,
    };
    let anchor = (
        facts.metadata_term,
        facts.metadata_read_index,
        facts.metadata_context_id,
    );
    let mut outcome = prepared_outcome(
        request.binding()?,
        facts.retained,
        Some((kind, window(facts.deadline)?)),
    );
    if let Some((bridge_sha256, bridge_anchor)) = facts.bridge {
        outcome.bridge_receipt_sha256 = Some(bridge_sha256);
        outcome.bridge_anchor = Some(bridge_anchor);
    }
    Ok((outcome, anchor))
}

/// Clears the single-attempt claim when one publication attempt ends.
struct PublishingClaim(Arc<AtomicBool>);
impl Drop for PublishingClaim {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// This member publishes its OWN native serving bridge.
///
/// The member itself observes every other NEW member over its own pinned
/// transport before the durable write and again after it. The reply reports
/// the durable receipt checksum only after that second window confirmed an
/// unchanged member set; otherwise the uncertain marker stays and the same
/// request identity resumes under a distinct fresh phase, where the native
/// publisher reconciles the exact existing bridge instead of rewriting it.
pub(super) fn publish_member_bridge(
    steps: &NativeBridgeMemberSteps,
    provider: &MetadataReadProvider,
    transport: &TcpClusterRelocationTransport,
    request: &NativeJointHandoffStepRequestV1,
    fresh: BridgeStepOwn,
    token: &CancellationToken,
) -> Result<(NativeJointHandoffStepOutcomeV1, (u64, u64, Uuid))> {
    let binding = request.binding()?;
    let decision = request
        .operation
        .bridge_decision_sha256()
        .ok_or_else(|| invalid("joint bridge step needs a committed decision identity"))?
        .to_owned();
    let published_outcome = |custody: &NativeJointPreparationCustody,
                             receipt: &crate::db::NativeJointServingBridgeReceipt|
     -> Result<NativeJointHandoffStepOutcomeV1> {
        let mut outcome = prepared_outcome(binding.clone(), custody.retained_facts()?, None);
        outcome.bridge_receipt_sha256 = Some(receipt.checksum_sha256().into());
        Ok(outcome)
    };
    let anchor = fresh.anchor;
    let (custody, confirmed, claim, first, proven) = {
        let mut held = steps.hold()?;
        let step = held
            .get_mut(&request.range_id)
            .filter(|step| step.decision_sha256 == decision)
            .ok_or_else(|| invalid("joint bridge publish member retains no preparation"))?;
        let custody = step
            .custody()
            .cloned()
            .ok_or_else(|| invalid("joint bridge publish member retains no preparation"))?;
        // The decision this member itself protected, never request DATA.
        request.require_decision(custody.data())?;
        if step.bridge_confirmed && !step.publication_pending {
            (custody, step.bridge.clone(), None, None, None)
        } else {
            if step.publishing.swap(true, Ordering::AcqRel) {
                return Err(invalid(
                    "joint bridge publish member attempt already running",
                ));
            }
            // Uncertain from here until a second window confirms.
            step.publication_pending = true;
            (
                custody,
                None,
                Some(PublishingClaim(step.publishing.clone())),
                step.publication_first.clone(),
                // Retained only after a write or recovery and its post-write
                // proofs completed.
                step.bridge.clone(),
            )
        }
    };
    if let Some(receipt) = confirmed {
        // An identical retry: the SAME retained receipt, re-read as this
        // member's actual protected bridge under its own lock.
        custody.require_published_bridge_current(&receipt)?;
        token.check()?;
        return Ok((published_outcome(&custody, &receipt)?, anchor));
    }
    let _claim = claim;
    let leader = provider
        .current_metadata_leader_hint(token)?
        .ok_or_else(|| invalid("joint bridge step current metadata leader unavailable"))?;
    let BridgeStepOwn { own, business, .. } = fresh;
    let published = match first {
        // An earlier attempt already recovered or wrote this member's bridge
        // and completed its post-write proofs: only the second window is
        // left, and it re-reads the bridge under this member's lock.
        Some(first) if proven.is_some() => first.published(proven.expect("checked")),
        // An earlier attempt's first window passed this member's commit
        // point: recover the bridge it decided, with a whole phase for the
        // recovery and its post-write proofs, instead of taking the first
        // window, the read scope and the proofs again on every attempt and
        // running out of phase in the proofs each time.
        Some(first) => match custody.recover_remote_bridge(transport, &leader, &first, token) {
            Ok(published) => published,
            Err(error) => {
                if error
                    .to_string()
                    .contains(crate::distribution_range_handoff::RECOVERY_ONLY_FOUND_NO_BRIDGE)
                {
                    // Nothing was written: the next attempt starts over.
                    if let Some(step) = steps
                        .hold_for_retention()
                        .get_mut(&request.range_id)
                        .filter(|step| step.decision_sha256 == decision)
                    {
                        step.publication_first = None;
                    }
                }
                return Err(error);
            }
        },
        None => {
            let mut retain_first =
                |first: crate::distribution_range_handoff::NativeBridgeFirstWindow| {
                    if let Some(step) = steps
                        .hold_for_retention()
                        .get_mut(&request.range_id)
                        .filter(|step| step.decision_sha256 == decision)
                    {
                        step.publication_first = Some(first);
                    }
                };
            custody.publish_remote_bridge(
                transport,
                &leader,
                &own,
                business,
                &mut retain_first,
                token,
            )?
        }
    };
    let receipt = published.receipt().clone();
    // Retained BEFORE the second window or any later check can fail.
    {
        let mut held = steps.hold_for_retention();
        let step = held
            .get_mut(&request.range_id)
            .filter(|step| step.decision_sha256 == decision)
            .ok_or_else(|| invalid("joint bridge publish member custody ended"))?;
        if step
            .bridge
            .as_ref()
            .is_some_and(|old| old.checksum_sha256() != receipt.checksum_sha256())
        {
            return Err(invalid(
                "joint bridge publish changed this member's retained native bridge",
            ));
        }
        step.bridge = Some(receipt.clone());
    }
    let incomplete = || {
        NativeJointHandoffStepOutcomeV1::bridge_progress(
            binding.clone(),
            Stage::BridgePublication,
            decision.clone(),
        )
    };
    if bridge_remaining(token).map_or(true, |left| left < MIN_BRIDGE_SUBSTEP_BUDGET) {
        return Ok((incomplete(), anchor));
    }
    if let Err(_error) =
        custody.confirm_remote_bridge_second_window(&published, transport, &leader, token)
    {
        // Fail closed: the durable bridge exists but is not reported. The
        // marker stays; the next call re-proves everything under a new phase.
        #[cfg(test)]
        eprintln!(
            "NATIVE_BRIDGE_PUBLISH_UNCONFIRMED node={} error={_error}",
            custody.local_node_id()
        );
        crate::distribution_native_host::range_move_trace(Instant::now(), || {
            format!("member step PUBLISH second window unconfirmed: {_error}")
        });
        return Ok((incomplete(), anchor));
    }
    {
        let mut held = steps.hold_for_retention();
        let step = held
            .get_mut(&request.range_id)
            .filter(|step| step.decision_sha256 == decision)
            .ok_or_else(|| invalid("joint bridge publish member custody ended"))?;
        step.bridge_confirmed = true;
        step.publication_pending = false;
        step.publication_first = None;
    }
    token.check()?;
    Ok((published_outcome(&custody, &receipt)?, anchor))
}

/// This member persists its OWN catalogue activation over its own confirmed
/// durable bridge. Same shape as `publish_member_bridge`: first window,
/// post-quorum observation, the unchanged local activation (which recovers an
/// exact existing one), receipt and release owner retained, then a second
/// window that must report every other member unchanged before the reply
/// reports anything.
pub(super) fn open_member_bridge(
    steps: &NativeBridgeMemberSteps,
    provider: &MetadataReadProvider,
    transport: &TcpClusterRelocationTransport,
    request: &NativeJointHandoffStepRequestV1,
    fresh: BridgeStepOwn,
    survivor_runtime: Option<&dyn Fn() -> Result<Arc<NativeJointHandoffRuntime>>>,
    token: &CancellationToken,
) -> Result<(NativeJointHandoffStepOutcomeV1, (u64, u64, Uuid))> {
    let registered = survivor_runtime.is_none();
    let binding = request.binding()?;
    let decision = request
        .operation
        .bridge_decision_sha256()
        .ok_or_else(|| invalid("joint bridge step needs a committed decision identity"))?
        .to_owned();
    let opened_outcome = |custody: &NativeJointPreparationCustody,
                          bridge: &crate::db::NativeJointServingBridgeReceipt,
                          activation_sha256: &str|
     -> Result<NativeJointHandoffStepOutcomeV1> {
        let mut outcome = prepared_outcome(binding.clone(), custody.retained_facts()?, None);
        outcome.bridge_receipt_sha256 = Some(bridge.checksum_sha256().into());
        outcome.activation_sha256 = Some(activation_sha256.to_owned());
        Ok(outcome)
    };
    let anchor = fresh.anchor;
    let (custody, bridge, confirmed, claim, first, proven) = {
        let mut held = steps.hold()?;
        let step = held
            .get_mut(&request.range_id)
            .filter(|step| step.decision_sha256 == decision)
            .ok_or_else(|| invalid("joint bridge open member retains no preparation"))?;
        let custody = step
            .custody()
            .cloned()
            .ok_or_else(|| invalid("joint bridge open member retains no preparation"))?;
        // The decision this member itself protected, never request DATA.
        request.require_decision(custody.data())?;
        let bridge = step
            .bridge
            .clone()
            .filter(|_| step.bridge_confirmed && !step.publication_pending)
            .ok_or_else(|| {
                invalid("joint bridge open member holds no confirmed bridge publication")
            })?;
        if step.activation_confirmed && !step.activation_pending {
            (
                custody,
                bridge,
                step.activation_sha256.clone(),
                None,
                None,
                None,
            )
        } else {
            if step.publishing.swap(true, Ordering::AcqRel) {
                return Err(invalid("joint bridge open member attempt already running"));
            }
            // Uncertain from here until a second window confirms.
            step.activation_pending = true;
            // A Registered member resumes only with its release owner
            // retained; otherwise the whole attempt is taken again.
            let first = step
                .activation_first
                .clone()
                .filter(|_| !registered || step.release_owner.is_some());
            // Retained only after a write or recovery and its post-write
            // proofs completed (and the release owner, if Registered).
            let proven = step
                .activation
                .clone()
                .zip(step.activation_sha256.clone())
                .filter(|_| first.is_some());
            (
                custody,
                bridge,
                None,
                Some(PublishingClaim(step.publishing.clone())),
                first,
                proven,
            )
        }
    };
    if let Some(activation_sha256) = confirmed {
        // An identical retry: the SAME retained activation, re-read as this
        // member's actual protected catalogue fact under its own lock.
        if custody.durable_activation_sha256(&bridge)?.as_deref()
            != Some(activation_sha256.as_str())
        {
            return Err(invalid(
                "joint bridge open retained activation is absent or changed in the store",
            ));
        }
        token.check()?;
        return Ok((
            opened_outcome(&custody, &bridge, &activation_sha256)?,
            anchor,
        ));
    }
    let _claim = claim;
    let leader = provider
        .current_metadata_leader_hint(token)?
        .ok_or_else(|| invalid("joint bridge step current metadata leader unavailable"))?;
    let BridgeStepOwn { own, business, .. } = fresh;
    // Retained BEFORE the release owner, the second window or any later
    // check can fail.
    let mut retain = |activation: &Arc<
        crate::distribution_range_consensus::NativeJointCatalogueActivationReceipt,
    >| {
        if let Some(step) = steps
            .hold_for_retention()
            .get_mut(&request.range_id)
            .filter(|step| step.decision_sha256 == decision)
        {
            step.activation = Some(activation.clone());
        }
    };
    let open_started = Instant::now();
    let (opened, release_owner) = match first {
        // An earlier attempt already recovered or wrote this member's
        // activation and completed its post-write proofs: only the second
        // window is left, and it re-reads the activation from the store.
        Some(first) if proven.is_some() => {
            let (activation, activation_sha256) = proven.expect("checked");
            (first.opened(activation, activation_sha256), None)
        }
        // An earlier attempt's first window passed this member's commit
        // point: recover the activation it decided, under a whole phase,
        // without asking every other member again.
        Some(first) => match custody.recover_remote_activation(
            &bridge,
            transport,
            &leader,
            &first,
            registered,
            token,
            &mut retain,
        ) {
            Ok(opened) => opened,
            Err(error) => {
                if error
                    .to_string()
                    .contains(crate::distribution_range_handoff::OPEN_RECOVERY_FOUND_NO_ACTIVATION)
                {
                    // Nothing was written: the next attempt starts over.
                    if let Some(step) = steps
                        .hold_for_retention()
                        .get_mut(&request.range_id)
                        .filter(|step| step.decision_sha256 == decision)
                    {
                        step.activation_first = None;
                    }
                }
                return Err(error);
            }
        },
        None => {
            let mut retain_first =
                |first: crate::distribution_range_handoff::NativeOpenFirstWindow| {
                    if let Some(step) = steps
                        .hold_for_retention()
                        .get_mut(&request.range_id)
                        .filter(|step| step.decision_sha256 == decision)
                    {
                        step.activation_first = Some(first);
                    }
                };
            custody.open_remote_activation(
                &bridge,
                transport,
                &leader,
                &own,
                business,
                registered,
                token,
                &mut retain,
                &mut retain_first,
            )?
        }
    };
    crate::distribution_native_host::range_move_trace(open_started, || {
        "member step OPEN first window and activation".into()
    });
    {
        let mut held = steps.hold_for_retention();
        let step = held
            .get_mut(&request.range_id)
            .filter(|step| step.decision_sha256 == decision)
            .ok_or_else(|| invalid("joint bridge open member custody ended"))?;
        if step
            .activation_sha256
            .as_deref()
            .is_some_and(|old| old != opened.activation_sha256())
        {
            return Err(invalid(
                "joint bridge open changed this member's retained catalogue activation",
            ));
        }
        step.activation = Some(opened.activation().clone());
        step.activation_sha256 = Some(opened.activation_sha256().to_owned());
        if let Some(owner) = release_owner {
            step.release_owner = Some(owner);
        }
    }
    let incomplete = || {
        NativeJointHandoffStepOutcomeV1::bridge_progress(
            binding.clone(),
            Stage::BridgeActivation,
            decision.clone(),
        )
    };
    if bridge_remaining(token).map_or(true, |left| left < MIN_BRIDGE_SUBSTEP_BUDGET) {
        return Ok((incomplete(), anchor));
    }
    let second_started = Instant::now();
    let second =
        custody.confirm_remote_open_second_window(&opened, &bridge, transport, &leader, token);
    crate::distribution_native_host::range_move_trace(second_started, || {
        "member step OPEN second window".into()
    });
    if let Err(_error) = second {
        // Fail closed: the durable activation exists but is not reported.
        #[cfg(test)]
        eprintln!(
            "NATIVE_BRIDGE_OPEN_UNCONFIRMED node={} error={_error}",
            custody.local_node_id()
        );
        crate::distribution_native_host::range_move_trace(Instant::now(), || {
            format!("member step OPEN second window unconfirmed: {_error}")
        });
        return Ok((incomplete(), anchor));
    }
    // This member's own release continuation entry, from the real freeze
    // owner it retained. Built outside the table latch; an error leaves the
    // activation unconfirmed and the same request identity resumes it.
    let (owner, session) = {
        let mut held = steps.hold_for_retention();
        let step = held
            .get_mut(&request.range_id)
            .filter(|step| step.decision_sha256 == decision)
            .ok_or_else(|| invalid("joint bridge open member custody ended"))?;
        let owner = match survivor_runtime {
            Some(runtime) => NativeJointMemberReleaseOwner::Survivor(runtime()?),
            None => {
                NativeJointMemberReleaseOwner::Registered(step.release_owner.take().ok_or_else(
                    || invalid("joint bridge open retained no original release owner"),
                )?)
            }
        };
        (owner, step.session().clone())
    };
    let release = custody.retain_member_release(&bridge, opened.activation(), owner, &session)?;
    {
        let mut held = steps.hold_for_retention();
        let step = held
            .get_mut(&request.range_id)
            .filter(|step| step.decision_sha256 == decision)
            .ok_or_else(|| invalid("joint bridge open member custody ended"))?;
        step.release = Some(release);
        step.activation_confirmed = true;
        step.activation_pending = false;
        step.activation_first = None;
    }
    token.check()?;
    Ok((
        opened_outcome(&custody, &bridge, opened.activation_sha256())?,
        anchor,
    ))
}

fn released_outcome(
    binding: String,
    release: &NativeJointMemberRelease,
) -> NativeJointHandoffStepOutcomeV1 {
    let mut outcome = prepared_outcome(binding, release.retained_facts().clone(), None);
    outcome.bridge_receipt_sha256 = Some(release.bridge().checksum_sha256().into());
    outcome.activation_sha256 = Some(release.activation_sha256().into());
    outcome
}

/// This member's confirmed release continuation entry for `request`.
fn confirmed_release(
    steps: &NativeBridgeMemberSteps,
    request: &NativeJointHandoffStepRequestV1,
    decision: &str,
) -> Result<Arc<NativeJointMemberRelease>> {
    let held = steps.hold()?;
    let release = held
        .get(&request.range_id)
        .filter(|step| {
            step.decision_sha256 == decision
                && step.activation_confirmed
                && !step.activation_pending
        })
        .and_then(|step| step.release.clone())
        .ok_or_else(|| {
            invalid("joint bridge step member holds no confirmed catalogue activation")
        })?;
    // The decision this member itself protected, never request DATA.
    request.require_decision(release.data())?;
    Ok(release)
}

/// This member retires the obsolete OLD memory custody it still holds.
///
/// The member itself proves that EVERY NEW member is durably open: its own
/// fresh release observation under its service lock plus one authenticated
/// RELEASE observation from every other NEW member in one bounded window.
/// `retire` revalidates each OLD owner for the post-open point with that
/// proof and removes it; absent custody is success. No freeze is released,
/// nothing is armed and no source data is cleaned.
pub(super) fn retire_member_old_custody(
    steps: &NativeBridgeMemberSteps,
    provider: &MetadataReadProvider,
    transport: &TcpClusterRelocationTransport,
    request: &NativeJointHandoffStepRequestV1,
    fresh: BridgeStepOwn,
    retire: &dyn Fn(&NativeJointRemoteOldRetirementProof) -> Result<()>,
    token: &CancellationToken,
) -> Result<(NativeJointHandoffStepOutcomeV1, (u64, u64, Uuid))> {
    let binding = request.binding()?;
    let decision = request
        .operation
        .bridge_decision_sha256()
        .ok_or_else(|| invalid("joint bridge step needs a committed decision identity"))?
        .to_owned();
    let anchor = fresh.anchor;
    let release = confirmed_release(steps, request, &decision)?;
    let leader = provider
        .current_metadata_leader_hint(token)?
        .ok_or_else(|| invalid("joint bridge step current metadata leader unavailable"))?;
    let BridgeStepOwn { own, business, .. } = fresh;
    // Every call re-proves: a retained flag is never the proof.
    let proof =
        release.observe_all_open_for_old_retirement(transport, &leader, &own, business, token)?;
    retire(&proof)?;
    {
        let mut held = steps.hold_for_retention();
        let step = held
            .get_mut(&request.range_id)
            .filter(|step| step.decision_sha256 == decision)
            .ok_or_else(|| invalid("joint bridge retire member custody ended"))?;
        step.old_custody_retired = true;
    }
    token.check()?;
    let mut outcome = released_outcome(binding, &release);
    outcome.old_custody_retired = Some(true);
    Ok((outcome, anchor))
}

/// This member releases its OWN retained freeze and arms its own same-open
/// generation.
///
/// Same shape as `publish_member_bridge`: own pre-quorum release observation,
/// first window over every other NEW member (each attesting its own durable
/// activation), only then this member's obsolete preparation custody ends so
/// its real freeze is uniquely owned, a distinct post-quorum observation, the
/// unchanged owner release, and a second window that must report every other
/// member unchanged and this member released before the reply reports it.
/// `old_custody_absent` refuses while this member still holds OLD custody.
pub(super) fn release_member_bridge(
    steps: &NativeBridgeMemberSteps,
    provider: &MetadataReadProvider,
    transport: &TcpClusterRelocationTransport,
    request: &NativeJointHandoffStepRequestV1,
    fresh: BridgeStepOwn,
    old_custody_absent: &dyn Fn() -> Result<()>,
    token: &CancellationToken,
) -> Result<(NativeJointHandoffStepOutcomeV1, (u64, u64, Uuid))> {
    let binding = request.binding()?;
    let decision = request
        .operation
        .bridge_decision_sha256()
        .ok_or_else(|| invalid("joint bridge step needs a committed decision identity"))?
        .to_owned();
    let anchor = fresh.anchor;
    let release = confirmed_release(steps, request, &decision)?;
    let complete = |generation: Uuid| {
        let mut outcome = released_outcome(binding.clone(), &release);
        outcome.released = Some(true);
        outcome.released_generation = Some(generation);
        outcome
    };
    let (confirmed, claim, first) = {
        let mut held = steps.hold()?;
        let step = held
            .get_mut(&request.range_id)
            .filter(|step| step.decision_sha256 == decision)
            .ok_or_else(|| invalid("joint bridge release member custody ended"))?;
        if step.release_confirmed && !step.release_pending {
            (step.released_generation, None, None)
        } else {
            // A precondition this member can check locally: its own OLD
            // custody must be retired before its freeze can be released.
            old_custody_absent()?;
            if step.publishing.swap(true, Ordering::AcqRel) {
                return Err(invalid(
                    "joint bridge release member attempt already running",
                ));
            }
            // Uncertain from here until a second window confirms.
            step.release_pending = true;
            (
                None,
                Some(PublishingClaim(step.publishing.clone())),
                step.release_first.take(),
            )
        }
    };
    let BridgeStepOwn { own, business, .. } = fresh;
    if let Some(generation) = confirmed {
        // An identical retry: this member's actual armed generation, re-read
        // under its own lock by a fresh release observation.
        let facts = release.observe_fresh_release_phase(own, business, token, false)?;
        if facts.released_generation != Some(generation) {
            return Err(invalid(
                "joint bridge release retained generation is absent or changed in the store",
            ));
        }
        token.check()?;
        return Ok((complete(generation), anchor));
    }
    let _claim = claim;
    let leader = provider
        .current_metadata_leader_hint(token)?
        .ok_or_else(|| invalid("joint bridge step current metadata leader unavailable"))?;
    // Only AFTER every other NEW member attested its durable activation does
    // this member end its own preparation custody; no other member's open
    // window can need this member's preparation observation any more.
    let mut end_preparation = || -> Result<()> {
        let ended = {
            // Bounded: a busy table refuses BEFORE anything is dropped, so
            // the first window is not consumed waiting for another request.
            let mut held = steps.hold_before_custody_ends()?;
            let step = held
                .get_mut(&request.range_id)
                .filter(|step| step.decision_sha256 == decision)
                .ok_or_else(|| invalid("joint bridge release member custody ended"))?;
            (step.custody.take(), step.lease.take())
        };
        // The real drop happens outside the table latch.
        drop(ended);
        Ok(())
    };
    let released = match first {
        // Consume the suggested second-window retry once. If the fresh
        // observations cannot confirm it, the next attempt re-establishes
        // both windows through the same existing release continuation.
        Some(first) => first,
        None => {
            let released = Arc::new(release.release_remote(
                transport,
                &leader,
                &own,
                business,
                token,
                &mut end_preparation,
            )?);
            let mut held = steps.hold_for_retention();
            let step = held
                .get_mut(&request.range_id)
                .filter(|step| step.decision_sha256 == decision)
                .ok_or_else(|| invalid("joint bridge release member custody ended"))?;
            step.release_first = Some(released.clone());
            released
        }
    };
    let incomplete = || {
        NativeJointHandoffStepOutcomeV1::bridge_progress(
            binding.clone(),
            Stage::BridgeRelease,
            decision.clone(),
        )
    };
    if bridge_remaining(token).map_or(true, |left| left < MIN_BRIDGE_SUBSTEP_BUDGET) {
        return Ok((incomplete(), anchor));
    }
    let generation =
        match release.confirm_remote_release_second_window(&released, transport, &leader, token) {
            Ok(generation) => generation,
            Err(_error) => {
                // Fail closed: the release happened but is not reported.
                #[cfg(test)]
                eprintln!(
                    "NATIVE_BRIDGE_RELEASE_UNCONFIRMED node={} error={_error}",
                    release.local_node_id()
                );
                crate::distribution_native_host::range_move_trace(Instant::now(), || {
                    format!("member step RELEASE second window unconfirmed: {_error}")
                });
                return Ok((incomplete(), anchor));
            }
        };
    {
        let mut held = steps.hold_for_retention();
        let step = held
            .get_mut(&request.range_id)
            .filter(|step| step.decision_sha256 == decision)
            .ok_or_else(|| invalid("joint bridge release member custody ended"))?;
        if step
            .released_generation
            .is_some_and(|old| old != generation)
        {
            return Err(invalid(
                "joint bridge release changed this member's armed generation",
            ));
        }
        step.released_generation = Some(generation);
        step.release_confirmed = true;
        step.release_pending = false;
        step.release_first = None;
    }
    token.check()?;
    Ok((complete(generation), anchor))
}

/// The retired source records its OWN retirement from the range on its own
/// fresh committed metadata read, through the unchanged service function
/// (which confirms an existing record instead of rewriting it). The reply
/// reports that durable record; no row is deleted and no fence is released.
pub(super) fn retire_joint_source(
    service: &Arc<Mutex<ClusterDataNodeService>>,
    local: &ClusterNodeId,
    request: &NativeJointHandoffStepRequestV1,
    fresh: BridgeStepOwn,
    token: &CancellationToken,
) -> Result<(NativeJointHandoffStepOutcomeV1, (u64, u64, Uuid))> {
    let decision = request
        .operation
        .bridge_decision_sha256()
        .ok_or_else(|| invalid("joint bridge step needs a committed decision identity"))?
        .to_owned();
    let BridgeStepOwn {
        own,
        business,
        anchor,
        ..
    } = fresh;
    let retired = ClusterDataNodeService::retire_confirmed_native_joint_source(
        service,
        &own,
        business,
        request.relocation_id,
        request.range_id,
        token,
    )?;
    if retired.node_id() != local
        || retired.relocation_id() != request.relocation_id
        || retired.range_id() != request.range_id
        || retired.session_id() != request.session_id
        || retired.nonce() != request.nonce
        || retired.decision_sha256() != decision
    {
        return Err(invalid(
            "joint source retirement record differs from the requested committed decision",
        ));
    }
    let data = crate::distribution_range_handoff::NativeJointSourceRetirementDataV1 {
        cluster_id: retired.cluster_id().clone(),
        node_id: retired.node_id().clone(),
        node_incarnation: retired.node_incarnation(),
        relocation_id: retired.relocation_id(),
        range_id: retired.range_id(),
        session_id: retired.session_id(),
        nonce: retired.nonce(),
        activation_epoch: retired.activation_epoch(),
        decision_sha256: retired.decision_sha256().to_owned(),
        activated_quorum_sha256: retired.activated_quorum_sha256().to_owned(),
        checksum_sha256: retired.checksum_sha256().to_owned(),
    };
    retired.require_current()?;
    token.check()?;
    Ok((
        NativeJointHandoffStepOutcomeV1::source_retired(request.binding()?, decision, data),
        anchor,
    ))
}

pub(super) fn bridge_reply(
    request: &NativeJointHandoffStepRequestV1,
    node_id: ClusterNodeId,
    birth: crate::distribution::NativeStoreBirthV1,
    outcome: NativeJointHandoffStepOutcomeV1,
    anchor: (u64, u64, Uuid),
    writer_audit: Option<serde_json::Value>,
    token: &CancellationToken,
) -> Result<NativeJointHandoffStepReplyV1> {
    let mut reply = NativeJointHandoffStepReplyV1 {
        request: request.clone(),
        node_id,
        birth,
        outcome,
        metadata_term: anchor.0,
        metadata_read_index: anchor.1,
        metadata_context_id: anchor.2,
        source_manifest: None,
        writer_audit,
        checksum_sha256: String::new(),
    };
    reply.checksum_sha256 = reply.checksum()?;
    reply.require_request(request)?;
    token.check()?;
    Ok(reply)
}

#[cfg(test)]
static TEST_WRITER_AUDIT_SUBSTITUTES: Mutex<Vec<(ClusterNodeId, String, serde_json::Value)>> =
    Mutex::new(Vec::new());
/// One-shot fault: the next WRITER AUDIT observation of `member` (released,
/// holding `activation_sha256`) replies with `audit` instead of its own.
#[cfg(test)]
pub(crate) fn test_arm_writer_audit_substitute(
    member: &ClusterNodeId,
    activation_sha256: &str,
    audit: serde_json::Value,
) {
    TEST_WRITER_AUDIT_SUBSTITUTES.lock().push((
        member.clone(),
        activation_sha256.to_owned(),
        audit,
    ));
}
#[cfg(test)]
fn test_take_writer_audit_substitute(
    member: &ClusterNodeId,
    activation_sha256: &str,
) -> Option<serde_json::Value> {
    let mut faults = TEST_WRITER_AUDIT_SUBSTITUTES.lock();
    let at = faults
        .iter()
        .position(|(node, activation, _)| node == member && activation == activation_sha256)?;
    Some(faults.remove(at).2)
}

/// This member's confirmed release for `request`: its continuation entry and
/// its armed generation. Memory custody; every use re-observes.
pub(super) fn released_member_of(
    steps: &NativeBridgeMemberSteps,
    request: &NativeJointHandoffStepRequestV1,
) -> Result<(Arc<NativeJointMemberRelease>, Uuid)> {
    let decision = request
        .operation
        .bridge_decision_sha256()
        .ok_or_else(|| invalid("joint bridge step needs a committed decision identity"))?;
    let held = steps.hold()?;
    let missing = || invalid("joint bridge member holds no confirmed release");
    let step = held
        .get(&request.range_id)
        .filter(|step| {
            step.decision_sha256 == decision && step.release_confirmed && !step.release_pending
        })
        .ok_or_else(missing)?;
    let release = step.release.clone().ok_or_else(missing)?;
    let generation = step.released_generation.ok_or_else(missing)?;
    // The decision this member itself protected, never request DATA.
    request.require_decision(release.data())?;
    Ok((release, generation))
}

/// The complete outcome of a writer policy or target serve step.
pub(super) fn policy_outcome(
    binding: String,
    release: &NativeJointMemberRelease,
    generation: Uuid,
    recovered: Option<u64>,
) -> NativeJointHandoffStepOutcomeV1 {
    let mut outcome = released_outcome(binding, release);
    outcome.released = Some(true);
    outcome.released_generation = Some(generation);
    outcome.writer_policy_installed = Some(true);
    outcome.target_recovered_ranges = recovered;
    outcome
}

/// A surviving released member publishes its OWN writer DATA policy for the
/// final membership.
///
/// Same shape as `release_member_bridge`: own pre-quorum release observation
/// (released and armed), a first window of authenticated WRITER AUDIT
/// observations of every other NEW member (each released, each audit
/// validated as DATA), a distinct post-quorum observation, `publish` (the
/// unchanged local policy publication, which reconciles an existing exact
/// record instead of rewriting it), and a second window that must report
/// every other member unchanged and this member still released before the
/// reply reports anything. A retry after verified publication retains the
/// exact first-window DATA while obtaining a fresh second window and checking
/// the actual durable policy in that window.
#[allow(clippy::too_many_arguments)]
pub(super) fn publish_member_writer_policy(
    steps: &NativeBridgeMemberSteps,
    provider: &MetadataReadProvider,
    transport: &TcpClusterRelocationTransport,
    request: &NativeJointHandoffStepRequestV1,
    fresh: BridgeStepOwn,
    publish: &dyn Fn(
        &crate::distribution_range_handoff::NativeJointServingPolicyAdmission,
    ) -> Result<Option<String>>,
    published: &dyn Fn(
        Option<(
            &str,
            Uuid,
            &NativeJointCatalogueActivationFact,
            &CancellationToken,
        )>,
    ) -> Result<bool>,
    token: &CancellationToken,
) -> Result<(NativeJointHandoffStepOutcomeV1, (u64, u64, Uuid))> {
    let binding = request.binding()?;
    let anchor = fresh.anchor;
    let (release, generation) = released_member_of(steps, request)?;
    let decision = release.data().checksum_sha256().to_owned();
    let (confirmed, claim, retained) = {
        let held = steps.hold()?;
        let step = held
            .get(&request.range_id)
            .filter(|step| step.decision_sha256 == decision)
            .ok_or_else(|| invalid("joint bridge writer policy member custody ended"))?;
        let mut policies = steps.writer_policies.lock();
        let state =
            policies
                .entry(request.range_id)
                .or_insert_with(|| NativeBridgeWriterPolicyState {
                    decision_sha256: decision.clone(),
                    relocation_id: request.relocation_id,
                    pending: false,
                    confirmed: false,
                    publication: None,
                });
        if state.decision_sha256 != decision || state.relocation_id != request.relocation_id {
            return Err(invalid(
                "joint bridge writer policy retains another exact decision",
            ));
        }
        if state.confirmed && !state.pending {
            (true, None, None)
        } else {
            if step.publishing.swap(true, Ordering::AcqRel) {
                return Err(invalid(
                    "joint bridge writer policy member attempt already running",
                ));
            }
            // Uncertain from here until a second window confirms.
            state.pending = true;
            (
                false,
                Some(PublishingClaim(step.publishing.clone())),
                state.publication.clone(),
            )
        }
    };
    let BridgeStepOwn { own, business, .. } = fresh;
    if confirmed {
        // An identical retry: this member's actual armed generation and its
        // retained verified publication, re-read under its own locks.
        let facts = release.observe_fresh_release_phase(own, business, token, false)?;
        if facts.released_generation != Some(generation) || !published(None)? {
            return Err(invalid(
                "joint bridge writer policy retained publication is absent or changed",
            ));
        }
        token.check()?;
        return Ok((policy_outcome(binding, &release, generation, None), anchor));
    }
    let _claim = claim;
    let leader = provider
        .current_metadata_leader_hint(token)?
        .ok_or_else(|| invalid("joint bridge step current metadata leader unavailable"))?;
    let observed = if let Some(retained) = &retained {
        crate::distribution_native_host::range_move_trace(Instant::now(), || {
            "member step WRITER_POLICY resuming retained publication confirmation".into()
        });
        retained.first.clone()
    } else {
        let (admission, observed) =
            release.acquire_remote_writer_policy(transport, &leader, &own, business, token)?;
        let publication = publish(&admission);
        crate::distribution_native_host::range_move_trace(Instant::now(), || match &publication {
            Ok(receipt) => format!(
                "member step WRITER_POLICY publication verified before confirmation: retained={}",
                receipt.is_some()
            ),
            Err(_) => "member step WRITER_POLICY publication did not verify".into(),
        });
        let checksum_sha256 = publication?;
        drop(admission);
        let first = Arc::new(observed);
        if let Some(checksum_sha256) = checksum_sha256 {
            let mut policies = steps.writer_policies.lock();
            let state = policies
                .get_mut(&request.range_id)
                .filter(|state| state.decision_sha256 == decision)
                .ok_or_else(|| invalid("joint bridge writer policy member custody ended"))?;
            state.publication = Some(Arc::new(NativeBridgeWriterPolicyPublication {
                first: first.clone(),
                checksum_sha256,
            }));
        }
        first
    };
    let incomplete = || {
        NativeJointHandoffStepOutcomeV1::bridge_progress(
            binding.clone(),
            Stage::BridgeWriterPolicy,
            decision.clone(),
        )
    };
    if bridge_remaining(token).map_or(true, |left| left < MIN_BRIDGE_SUBSTEP_BUDGET) {
        return Ok((incomplete(), anchor));
    }
    // The second window compares every other member's identity, durable
    // activation and armed generation with the first window and re-observes
    // this member's own armed generation under its own lock.
    let second_window = if let Some(retained) = &retained {
        release.confirm_remote_release_second_window_with_local_check(
            &observed,
            transport,
            &leader,
            token,
            Some(&|after, activation, phase| {
                if after != generation
                    || !published(Some((
                        &retained.checksum_sha256,
                        generation,
                        activation,
                        phase,
                    )))?
                {
                    return Err(invalid(
                        "joint bridge writer policy retained publication changed",
                    ));
                }
                Ok(())
            }),
        )
    } else {
        release.confirm_remote_release_second_window(&observed, transport, &leader, token)
    };
    match second_window {
        Ok(after) if after == generation && (retained.is_some() || published(None)?) => {}
        _result => {
            // Fail closed: the durable policy exists but is not reported.
            crate::distribution_native_host::range_move_trace(Instant::now(), || {
                format!(
                    "member step WRITER_POLICY second window unconfirmed: {:?}",
                    _result.as_ref().map_err(|error| error.to_string())
                )
            });
            #[cfg(test)]
            eprintln!(
                "NATIVE_BRIDGE_WRITER_POLICY_UNCONFIRMED node={} result={:?}",
                release.local_node_id(),
                _result.map_err(|error| error.to_string())
            );
            return Ok((incomplete(), anchor));
        }
    }
    {
        let mut policies = steps.writer_policies.lock();
        let state = policies
            .get_mut(&request.range_id)
            .filter(|state| state.decision_sha256 == decision)
            .ok_or_else(|| invalid("joint bridge writer policy member custody ended"))?;
        state.confirmed = true;
        state.pending = false;
        state.publication = None;
    }
    token.check()?;
    Ok((policy_outcome(binding, &release, generation, None), anchor))
}

/// One command the member's HOST thread performs: identity DATA only.
#[derive(Clone)]
pub(super) struct NativeBridgeHostCommand {
    pub(super) request: NativeJointHandoffStepRequestV1,
    pub(super) binding_sha256: String,
    pub(super) decision_sha256: String,
}
impl NativeBridgeHostCommand {
    pub(super) fn serves(&self) -> bool {
        self.request.operation.target_serve()
    }
}
#[derive(Default)]
struct NativeBridgeHostCommandSlot {
    /// At most one command; it stays here while the host thread runs it.
    pending: Option<NativeBridgeHostCommand>,
    /// The retained failure text of the last attempt of one binding.
    failed: Option<(String, String)>,
    /// Retained successful outcomes. An outcome of a handoff that is
    /// finished in this member's own committed metadata is released when a
    /// command of another handoff arrives; an unfinished one never is.
    done: Vec<(NativeBridgeHostCommand, Option<u64>)>,
}
/// What the step receiver reports about a host command.
pub(super) enum NativeBridgeHostCommandState {
    /// The host thread retained this successful outcome.
    Done(Option<u64>),
    /// Recorded for the host thread; carries the previous attempt's failure.
    Pending(Option<String>),
}
/// The command slot the step receiver shares with its owning host. The
/// receiver only records identity DATA; the host thread performs the
/// transition and retains its outcome here.
#[derive(Default)]
pub(super) struct NativeBridgeHostCommands {
    slot: Mutex<NativeBridgeHostCommandSlot>,
}
impl NativeBridgeHostCommands {
    /// Called by the step receiver only AFTER it authorised `request`.
    pub(super) fn accept(
        &self,
        request: &NativeJointHandoffStepRequestV1,
    ) -> Result<NativeBridgeHostCommandState> {
        let binding_sha256 = request.binding()?;
        let decision_sha256 = request
            .operation
            .bridge_decision_sha256()
            .ok_or_else(|| invalid("joint bridge step needs a committed decision identity"))?
            .to_owned();
        let mut slot = self.slot.lock();
        // One command at a time: while one is pending or running, any other
        // command is refused, including a replay of a completed one.
        if let Some(pending) = &slot.pending {
            if pending.binding_sha256 != binding_sha256 {
                return Err(invalid(
                    "joint bridge host command refused: another command of this member is pending on its host thread",
                ));
            }
            return Ok(NativeBridgeHostCommandState::Pending(None));
        }
        if let Some((_, recovered)) = slot
            .done
            .iter()
            .find(|(command, _)| command.binding_sha256 == binding_sha256)
        {
            return Ok(NativeBridgeHostCommandState::Done(*recovered));
        }
        if slot.done.len() >= 2 * MAX_UNFINISHED_BRIDGE_STEPS {
            return Err(invalid(
                "joint bridge host command capacity; no outcome of an unfinished handoff is evicted",
            ));
        }
        // A repeated step after a failed attempt arms the same command again
        // and reports what that attempt retained.
        let failure = slot
            .failed
            .take()
            .filter(|(binding, _)| *binding == binding_sha256)
            .map(|(_, text)| text);
        slot.pending = Some(NativeBridgeHostCommand {
            request: request.clone(),
            binding_sha256,
            decision_sha256,
        });
        Ok(NativeBridgeHostCommandState::Pending(failure))
    }
    /// Release the retained outcomes of every OTHER handoff than `keep` that
    /// is finished in `own_topology`, this member's own fresh committed
    /// metadata. The outcomes of `keep` and of every unfinished handoff stay.
    pub(super) fn release_finished(
        &self,
        own_topology: &crate::distribution::ClusterTopology,
        keep: crate::distribution::RelocationId,
    ) {
        self.release_finished_where(
            &|relocation| handoff_finished(own_topology, relocation),
            keep,
        );
    }
    fn release_finished_where(
        &self,
        finished: &dyn Fn(crate::distribution::RelocationId) -> bool,
        keep: crate::distribution::RelocationId,
    ) {
        self.slot.lock().done.retain(|(command, _)| {
            command.request.relocation_id == keep || !finished(command.request.relocation_id)
        });
    }
    /// Whether the host retained a successful writer policy of `decision`.
    pub(super) fn writer_policy_done(&self, range: crate::RangeId, decision: &str) -> bool {
        self.slot.lock().done.iter().any(|(command, _)| {
            !command.serves()
                && command.request.range_id == range
                && command.decision_sha256 == decision
        })
    }
    /// Host thread only: the pending command, which stays in the slot.
    pub(super) fn pending(&self) -> Option<NativeBridgeHostCommand> {
        self.slot.lock().pending.clone()
    }
    /// Host thread only: retain the outcome of the command it just ran.
    pub(super) fn finish(
        &self,
        command: &NativeBridgeHostCommand,
        result: std::result::Result<Option<u64>, String>,
    ) {
        let mut slot = self.slot.lock();
        if slot
            .pending
            .as_ref()
            .is_none_or(|pending| pending.binding_sha256 != command.binding_sha256)
        {
            return;
        }
        slot.pending = None;
        match result {
            Ok(recovered) => slot.done.push((command.clone(), recovered)),
            Err(text) => {
                let bound = crate::distribution_range_handoff::MAX_STEP_HOST_COMMAND_ERROR_BYTES;
                let text = text.chars().take(bound / 4).collect::<String>();
                slot.failed = Some((command.binding_sha256.clone(), text));
            }
        }
    }
    #[cfg(test)]
    pub(super) fn test_evidence(&self) -> serde_json::Value {
        let slot = self.slot.lock();
        serde_json::json!({
            "pending":slot.pending.as_ref().map(|command|&command.request.operation),
            "failed":slot.failed.as_ref().map(|(_,text)|text),
            "done":slot.done.iter().map(|(command,recovered)|serde_json::json!({
                "operation":command.request.operation,"recovered":recovered})).collect::<Vec<_>>(),
        })
    }
}

/// The added member's step receiver for a host command: `request` is already
/// authorised against this member's own fresh committed metadata. The
/// receiver proves the member's own confirmed release, records the command
/// for the host thread and reports the retained outcome or `pending`.
pub(super) fn accept_member_host_command(
    steps: &NativeBridgeMemberSteps,
    commands: &NativeBridgeHostCommands,
    peer: &MetadataReadParticipant,
    request: &NativeJointHandoffStepRequestV1,
    fresh: BridgeStepOwn,
    token: &CancellationToken,
) -> Result<(NativeJointHandoffStepOutcomeV1, (u64, u64, Uuid))> {
    let binding = request.binding()?;
    let anchor = fresh.anchor;
    // Outcomes of other handoffs that this member's own fresh metadata shows
    // finished no longer count against the capacity.
    commands.release_finished(
        fresh.own.committed_topology(fresh.business)?,
        request.relocation_id,
    );
    let (release, generation) = released_member_of(steps, request)?;
    let decision = release.data().checksum_sha256().to_owned();
    if request.operation.target_serve() && !commands.writer_policy_done(request.range_id, &decision)
    {
        return Err(invalid(
            "joint target serve refused: this member holds no confirmed writer policy",
        ));
    }
    let outcome = match commands.accept(request)? {
        NativeBridgeHostCommandState::Done(recovered) => {
            if recovered.is_some() != request.operation.target_serve() {
                return Err(invalid(
                    "joint bridge host command retained another operation's outcome",
                ));
            }
            // DATA can accept APPs before the coordinator receives this
            // retained result. Give the exact held release one turn after
            // an already admitted APP, then perform the same fresh proof.
            let needs_origin_turn = request.operation.target_serve()
                && may_take_release_observation_turn(&fresh, peer, request, &release)?;
            let BridgeStepOwn { own, business, .. } = fresh;
            let facts = if needs_origin_turn {
                release.observe_fresh_release_with_origin_handoff(own, business, token, true)?
            } else {
                release.observe_fresh_release_phase(own, business, token, false)?
            };
            if facts.released_generation != Some(generation) {
                return Err(invalid(
                    "joint bridge host command retained generation is absent or changed",
                ));
            }
            policy_outcome(binding, &release, generation, recovered)
        }
        NativeBridgeHostCommandState::Pending(failure) => {
            let mut outcome = NativeJointHandoffStepOutcomeV1::bridge_progress(
                binding,
                Stage::BridgeHostCommand,
                decision,
            );
            outcome.host_command_error = failure;
            outcome
        }
    };
    token.check()?;
    Ok((outcome, anchor))
}

#[cfg(test)]
mod step_table_tests {
    use super::*;
    use crate::distribution::RelocationId;
    use crate::distribution_range_handoff::NativeJointHandoffStepOperationV1 as StepOperation;

    fn prepare(range: u64, scope: char) -> NativeJointHandoffStepRequestV1 {
        NativeJointHandoffStepRequestV1 {
            version: 1,
            range_id: crate::RangeId::new(range).unwrap(),
            range_epoch: 7,
            relocation_id: RelocationId::new(range).unwrap(),
            plan_id: format!("plan-{range}"),
            session_id: Uuid::from_u128(u128::from(range) << 8 | 1),
            nonce: Uuid::from_u128(u128::from(range) << 8 | 2),
            scope_sha256: scope.to_string().repeat(64),
            operation: StepOperation::BridgePrepare {
                decision_sha256: "d".repeat(64),
            },
            business: Uuid::now_v7(),
            challenge: Uuid::now_v7(),
            budget_ms: 5000,
        }
    }

    /// A preparation that retained nothing (it was refused or failed after
    /// its entry was created) does not block a correctly bound one; an entry
    /// that holds anything keeps its exact identity.
    #[test]
    fn native_bridge_step_unheld_preparation_is_superseded_and_a_held_one_refuses_another() {
        let table = NativeBridgeMemberSteps::default();
        let wrong = prepare(3, 'a');
        let right = prepare(3, 'b');
        assert_ne!(wrong.binding().unwrap(), right.binding().unwrap());
        let mut held = table.hold().unwrap();
        // The first preparation created its entry and then failed.
        let session = retained_prepare_step(&mut held, &wrong, false)
            .unwrap()
            .session()
            .clone();
        assert!(held[&right.range_id].holds_nothing());
        // The correctly bound retry takes the entry over; the member-owned
        // session is the same and is not ended.
        let step = retained_prepare_step(&mut held, &right, false).unwrap();
        assert_eq!(step.binding_sha256, right.binding().unwrap());
        assert_eq!(step.relocation_id, right.relocation_id);
        assert!(session.check().is_ok() && step.session().check().is_ok());
        assert_eq!(held.len(), 1);
        // An identical retry returns the same entry.
        retained_prepare_step(&mut held, &right, false).unwrap();
        // Once the entry holds anything of this member, another identity is
        // refused exactly as before.
        held.get_mut(&right.range_id).unwrap().release_pending = true;
        let error = retained_prepare_step(&mut held, &wrong, false)
            .err()
            .unwrap()
            .to_string();
        assert!(
            error.contains("retains another exact decision preparation"),
            "{error}"
        );
        assert_eq!(
            held[&right.range_id].binding_sha256,
            right.binding().unwrap()
        );
        retained_prepare_step(&mut held, &right, false).unwrap();
    }

    /// The capacity counts handoffs that are NOT finished in the member's
    /// own metadata: unfinished entries at capacity refuse as before, and
    /// finished ones are released and admit a new preparation.
    #[test]
    fn native_bridge_step_capacity_counts_unfinished_handoffs_and_releases_finished_ones() {
        let table = NativeBridgeMemberSteps::default();
        let mut sessions = Vec::new();
        {
            let mut held = table.hold().unwrap();
            for range in 1..=MAX_UNFINISHED_BRIDGE_STEPS as u64 {
                let step = retained_prepare_step(&mut held, &prepare(range, 'a'), false).unwrap();
                sessions.push(step.session().clone());
            }
            let error = retained_prepare_step(&mut held, &prepare(100, 'a'), false)
                .err()
                .unwrap()
                .to_string();
            assert!(
                error.contains("no unfinished handoff is evicted"),
                "{error}"
            );
            assert!(!held.contains_key(&crate::RangeId::new(100).unwrap()));
        }
        table.writer_policies.lock().insert(
            crate::RangeId::new(2).unwrap(),
            NativeBridgeWriterPolicyState {
                decision_sha256: "d".repeat(64),
                relocation_id: RelocationId::new(2).unwrap(),
                pending: false,
                confirmed: true,
                publication: None,
            },
        );
        // Nothing is finished in own metadata: nothing is released.
        table.release_finished_where(&|_| false).unwrap();
        assert_eq!(
            table.test_retained_ranges().unwrap().len(),
            MAX_UNFINISHED_BRIDGE_STEPS
        );
        // An entry with a running attempt is never released.
        table
            .hold()
            .unwrap()
            .get(&crate::RangeId::new(1).unwrap())
            .unwrap()
            .publishing
            .store(true, Ordering::Release);
        // Relocations 1, 2 and 3 are finished; the others are not.
        table
            .release_finished_where(&|relocation| relocation.get() <= 3)
            .unwrap();
        let left = table.test_retained_ranges().unwrap();
        assert_eq!(left.len(), MAX_UNFINISHED_BRIDGE_STEPS - 2);
        assert!(left.contains(&crate::RangeId::new(1).unwrap()));
        assert!(table.writer_policies.lock().is_empty());
        // A released entry's member-owned session is kept by the table, not
        // ended; an unfinished entry is untouched.
        assert!(sessions.iter().all(|session| session.check().is_ok()));
        {
            let mut held = table.hold().unwrap();
            retained_prepare_step(&mut held, &prepare(100, 'a'), false).unwrap();
            retained_prepare_step(&mut held, &prepare(101, 'a'), false).unwrap();
            assert!(retained_prepare_step(&mut held, &prepare(102, 'a'), false).is_err());
            // Nothing new is retained for a handoff that is finished.
            let error = retained_prepare_step(&mut held, &prepare(2, 'a'), true)
                .err()
                .unwrap()
                .to_string();
            assert!(error.contains("finished in own metadata"), "{error}");
        }
        // The table ends every session it kept, with the member host.
        drop(table);
        assert!(sessions.iter().all(|session| session.check().is_err()));
    }

    /// The host command outcomes of another finished handoff are released;
    /// those of the named handoff and of unfinished ones stay.
    #[test]
    fn native_bridge_step_host_command_outcomes_of_finished_handoffs_are_released() {
        let commands = NativeBridgeHostCommands::default();
        let command = |range: u64| {
            let mut request = prepare(range, 'a');
            request.operation = StepOperation::BridgeWriterPolicy {
                decision_sha256: "d".repeat(64),
            };
            request
        };
        for range in 1..=3 {
            let request = command(range);
            assert!(matches!(
                commands.accept(&request).unwrap(),
                NativeBridgeHostCommandState::Pending(None)
            ));
            commands.finish(&commands.pending().unwrap(), Ok(None));
        }
        // Relocation 3 is unfinished, 1 and 2 are finished, 2 is the handoff
        // of the arriving command.
        commands.release_finished_where(
            &|relocation| relocation.get() <= 2,
            RelocationId::new(2).unwrap(),
        );
        let slot = commands.slot.lock();
        let left = slot
            .done
            .iter()
            .map(|(command, _)| command.request.relocation_id.get())
            .collect::<Vec<_>>();
        assert_eq!(left, [2, 3]);
    }
}
