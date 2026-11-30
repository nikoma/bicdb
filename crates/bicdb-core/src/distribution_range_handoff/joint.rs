//! Native joint-data handoff. Old/new sets are independent data quorums;
//! metadata correlation and decoded audit projections confer no capability.
use super::*;
use sha2::Digest;
fn invalid(detail: impl Into<String>) -> BicDbError {
    BicDbError::Cluster(format!("native joint data handoff: {}", detail.into()))
}
mod scope;
use scope::{canonical_range, NativeJointScopeData};
mod certified_scope;
pub(crate) use certified_scope::{
    NativeJointBridgeDecision, NativeJointCertifiedScope, NativeJointCommittedDecision,
};
mod plan;
pub(crate) use plan::NativeJointHandoffPlan;
#[cfg(feature = "tls-replication")]
pub(crate) use plan::NativeJointReadOnlyPlanIdentity;

mod closed;
pub(crate) use closed::NativeJointOldObservation;

mod old_quorum;
#[cfg(feature = "tls-replication")]
mod remote_old;
#[cfg(feature = "tls-replication")]
pub(crate) use remote_old::{
    NativeRemoteOldOperationV1, NativeRemoteOldReplyV1, NativeRemoteOldRequestV1,
};
#[cfg(feature = "tls-replication")]
mod remote_step;
#[cfg(feature = "tls-replication")]
pub(crate) use remote_step::{
    NativeJointBridgePhaseKindV1, NativeJointHandoffStepOperationV1,
    NativeJointHandoffStepOutcomeV1, NativeJointHandoffStepReplyV1,
    NativeJointHandoffStepRequestV1, NativeJointHandoffStepStageV1,
    NativeJointSourceRetirementDataV1, MAX_STEP_HOST_COMMAND_ERROR_BYTES,
    MAX_STEP_WRITER_AUDIT_BYTES,
};
#[cfg(feature = "tls-replication")]
mod remote_bridge_certificate;
#[cfg(all(test, feature = "tls-replication"))]
pub(crate) use bridge::{
    test_arm_bridge_second_window_fault, test_take_second_window_fault,
    NativeBridgeSecondWindowFault,
};
#[cfg(feature = "tls-replication")]
pub(crate) use bridge::{
    NativeBridgeFirstWindow, NativeOpenFirstWindow, OPEN_RECOVERY_FOUND_NO_ACTIVATION,
    RECOVERY_ONLY_FOUND_NO_BRIDGE,
};
#[cfg(feature = "tls-replication")]
pub(crate) use remote_bridge_certificate::{
    NativeRemoteBridgePublicationCertificate, NativeRemoteBridgePublicationCertificateRound,
};
#[cfg(feature = "tls-replication")]
mod remote_old_collect;
pub(crate) use old_quorum::{
    NativeJointOldClosedQuorum, NativeJointOldImageProof, NativeJointOldRound,
};
#[cfg(feature = "tls-replication")]
pub(crate) use remote_old_collect::{
    NativeRemoteOldCutCertificate, NativeRemoteOldImageProof, NativeRemoteOldRound,
};

mod decision_owners;
use decision_owners::NativeJointOldDecisionOwners;
mod materialized;
pub(crate) use materialized::{
    NativeJointMaterializedFacts, NativeJointMaterializedQuorums, NativeJointNewObservation,
    NativeJointNewRound,
};
#[cfg(feature = "tls-replication")]
mod remote_new;
#[cfg(feature = "tls-replication")]
pub(crate) use remote_new::{
    NativeRemoteDecisionAdmission, NativeRemoteDecisionBindingV1, NativeRemoteDecisionReceiptV1,
    NativeRemoteDecisionSourceData, NativeRemoteDecisionSourceRequestV1,
    NativeRemoteJointDecisionCertificate, NativeRemoteJointDecisionCertificateRound,
    NativeRemoteNewFactSetV1, NativeRemoteNewHandoffV1, NativeRemoteNewMaterializedQuorum,
    NativeRemoteNewOperationV1, NativeRemoteNewParticipant, NativeRemoteNewPinHandoffPermit,
    NativeRemoteNewReplyV1, NativeRemoteNewRequestV1, NativeRemoteNewRound,
    NativeRemoteNewSnapshotV1, NativeRemoteNewTargetPinIssuance,
};

#[cfg(feature = "tls-replication")]
pub(crate) use decision::NativeRegisteredDecisionCatalogueRetry;
mod decision;
pub(crate) use decision::{
    NativeJointDecisionData, NativeJointDecisionProof, NativeJointDecisionPublicationAdmission,
    NativeJointDecisionPublicationRound, NativeJointDurableDecision, NativeJointPreparedDecision,
};

mod runtime;
pub(crate) use runtime::NativeJointHandoffRuntime;

mod committed;
pub(crate) use committed::CommittedNativeJointDecisionObservation;

mod bridge;
pub(crate) use bridge::NativeJointActivationProof;
pub(crate) use bridge::{
    NativeJointActivatedQuorum, NativeJointActivationAdmission, NativeJointOpenAdmission,
    NativeJointOpenPhaseQuorum, NativeJointOpenPhaseRound, NativeJointPreparationCustody,
    NativeJointPreparationPhaseFacts, NativeJointPreparationPhaseQuorum,
    NativeJointPreparationPhaseRound, NativeJointPreparationRetainedFacts,
    NativeJointPreparedServingCandidate, NativeJointPreparedServingObservation,
    NativeJointPreparedServingQuorum, NativeJointPreparedServingRound,
    NativeJointPreparedServingVoteData, NativeJointPublishedServingQuorum,
    NativeJointReleaseAdmission, NativeJointReleaseContinuation, NativeJointReleasePhaseQuorum,
    NativeJointReleasePhaseRound, NativeJointServingPolicyAdmission,
    NativeJointServingPublicationRound,
};
#[cfg(feature = "tls-replication")]
pub(crate) use bridge::{
    NativeJointMemberRelease, NativeJointMemberReleaseOwner, NativeJointReleasePhaseFacts,
    NativeJointRemoteOldRetirementProof, NativeRemoteBridgeReleased,
    NativeRemoteJointActivationCertificate,
};

#[cfg(test)]
mod trace;
#[cfg(test)]
pub(crate) use trace::{NativeJointPhaseTrace, NativeRefreshTraceContext};
