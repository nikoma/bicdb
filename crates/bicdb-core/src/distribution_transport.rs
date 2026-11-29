//! Authenticated, bounded RPC transport for physical range relocation.

#[cfg(test)]
mod native_obligation_frame_tests;

mod native_registration;
pub(crate) use native_registration::NativeMetadataRegistrationIngress;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};
use rustls::{ClientConnection, StreamOwned};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::distribution::{
    ClusterBootstrapSnapshot, ClusterId, ClusterNetworkTransportConfig, ClusterNode, ClusterNodeId,
    ClusterNodeLifecycle, ClusterTopology, DistributionStore, MetadataMemberRole, RangeDescriptor,
    RangeId, RangeRelocation, RangeSnapshotOptions, CLUSTER_DATA_PROTOCOL_VERSION,
    SCHEMA_BOOTSTRAP_NODE_LABEL, SCHEMA_COMPATIBILITY_NODE_LABEL,
    SCHEMA_COMPATIBILITY_TARGET_NODE_LABEL,
};
use crate::distribution_anti_entropy::{
    RangeDigestBucketScanStep, RangeDigestLimits, RangeDigestState, RangeDigestTransport,
};
use crate::distribution_anti_entropy_repair::{
    RangeDigestRepairBatch, RangeDigestRepairLimits, RangeDigestRepairState,
    RangeDigestRepairTransport,
};
use crate::distribution_consensus::{
    HostMetadataReadAcquireRequest, HostMetadataReadAcquireResponse, HostMetadataReadObservation,
    MetadataAppendRequest, MetadataAppendResponse, MetadataConsensusStore, MetadataReadAck,
    MetadataReadAcquireRequest, MetadataReadAcquireResponse, MetadataReadObservation,
    MetadataReadParticipant, MetadataReadProbeRequest, MetadataReadProbeResponse,
    MetadataRecoveryRoleObservation, MetadataRecoveryRoleRequest, MetadataRecoveryRoleResponse,
    MetadataVoteRequest, MetadataVoteResponse, METADATA_READ_ACQUISITION_PROTOCOL_VERSION,
};
use crate::distribution_data::{
    CatchUpSourceBatch, ClusterDataNodeService, ClusterSchemaActivationReceipt,
    ClusterSchemaFinalizationReceipt, ClusterSchemaStageReceipt, ClusterServiceOpenGuard,
    SnapshotSourceStep,
};
use crate::distribution_io::DeadlineTcpStream;
use crate::distribution_metadata_read_provider::{
    MetadataReadProbeTransport, MetadataReadProvider,
};
mod evidence;
pub use evidence::{ClusterRpcEvidence, ClusterRpcEvidenceLimits, ClusterRpcEvidenceObserver};
mod hot_recovery_peer;
mod native_recertify;
pub(crate) use hot_recovery_peer::{
    HotRecoveryPeerFailure, HotRecoveryPeerOpen, HotRecoveryPhaseRequest,
};
pub(crate) use native_recertify::AuthenticatedNativeRecertifyReply;
mod assigned_data_listener;
mod host_metadata;
mod initial_birth;
mod initial_data_listener;
pub(crate) use assigned_data_listener::start_cluster_assigned_closed_data_server;
pub(crate) use initial_data_listener::start_cluster_initial_native_data_server;
mod registered_replica_listener;
pub(crate) use registered_replica_listener::start_cluster_registered_replica_server;
#[derive(Clone)]
enum NativeDataListenerMode {
    Initial(Arc<crate::distribution_native_host::NativeInitialDataAdmission>),
    RegisteredReplica(Arc<crate::distribution_native_host::NativeRegisteredReplicaAdmission>),
    AssignedClosed(Arc<crate::distribution_native_host::NativeAssignedDataAdmission>),
}
impl NativeDataListenerMode {
    fn require_listener(
        &self,
        service: &Arc<Mutex<ClusterDataNodeService>>,
        runtime: &Arc<crate::distribution_range_recovery::RangeRecoveryRuntime>,
    ) -> Result<()> {
        match self {
            Self::Initial(admission) => admission.require_listener(service, runtime),
            Self::RegisteredReplica(admission) => admission.require_listener(service, runtime),
            Self::AssignedClosed(admission) => admission.require_listener(service, runtime),
        }
    }
}
mod initial_preparation;
mod learner_birth;
pub(crate) mod metadata_append;
mod metadata_leadership_transfer;
mod native_abort;
mod native_activation;
mod native_image_source;
mod native_source_discovery;
mod native_source_export;
pub(crate) use native_source_discovery::AuthenticatedNativeSourceDiscovery;
pub(crate) use native_source_export::AuthenticatedRegisteredExportNew;
mod native_handoff_step;
mod native_new;
mod native_range_move_probe;
pub(crate) use native_range_move_probe::{NativeRangeMoveProbeReplyV1, NativeRangeMoveProbeRoleV1};
mod native_old;
use crate::distribution_native_host::{
    NativeInitialBirthOfferRequest, NativeInitialBirthOfferResponse,
    NativeInitialPreparationRequest, NativeInitialPreparationResponse, NativeLearnerBirthRequest,
    NativeLearnerBirthResponse,
};
use crate::distribution_range_consensus::{
    RangeWriteAck, RangeWriteCommand, RangeWriteProbe, RangeWriteProgress, RangeWriteRepairBatch,
    RangeWriteRepairLimits, RangeWriteState, RangeWriteTransport,
};
use crate::distribution_schema_rollout::{
    ClusterSchemaActivationTransport, ClusterSchemaFinalizationTransport,
    ClusterSchemaStageTransport,
};
use crate::distribution_supervisor::{
    CatchUpProgress, CleanupProgress, ClusterRelocationTransport, SnapshotCopyProgress,
};
use crate::error::{BicDbError, Result};
use crate::replication_transport::{
    build_client_tls, build_server_tls, certificate_der_sha256, client_tls_stream,
    replication_certificate_sha256, server_tls_stream, ReplicationClientTls,
};
use crate::{CancellationToken, ClusterSchemaBundle, SignedClusterSchemaBundle};
pub(crate) use host_metadata::AuthenticatedHostMetadataReadReply;
pub(crate) use initial_birth::AuthenticatedNativeInitialBirthReply;
pub(crate) use initial_preparation::{
    AuthenticatedNativeInitialConfigurationDataReply, AuthenticatedNativeInitialPreparationReply,
};
pub(crate) use learner_birth::AuthenticatedNativeLearnerBirthReply;
pub(crate) use native_abort::{
    AuthenticatedNativeAbortCandidateReply, AuthenticatedNativeAbortPromiseReply,
};
pub(crate) use native_image_source::AuthenticatedNativeRemoteImageSourceFrame;
#[cfg(test)]
pub(crate) mod native_image_response_stall;
pub(crate) use native_handoff_step::{
    AuthenticatedNativeJointBridgeStepFrame, AuthenticatedNativeJointHandoffStep,
};
pub(crate) use native_new::{
    AuthenticatedNativeRemoteDecisionSource, AuthenticatedNativeRemoteNewFactSet,
    AuthenticatedNativeRemoteNewFrame, AuthenticatedNativeSourceExportTerminal,
};
pub(crate) use native_old::AuthenticatedNativeRemoteOldFrame;

const FRAME_HEADER_BYTES: usize = 4;

/// Sealed transport result: only the authenticated client exchange below can
/// construct it. A deserialized response DTO alone is insufficient.
#[derive(Debug)]
pub(crate) struct AuthenticatedNativeReadyReply {
    reply: crate::distribution_range_recovery::NativeReadyReply,
    peer: crate::distribution_consensus::MetadataReadParticipant,
}
impl AuthenticatedNativeReadyReply {
    pub(crate) fn into_parts(
        self,
    ) -> (
        crate::distribution_range_recovery::NativeReadyReply,
        crate::distribution_consensus::MetadataReadParticipant,
    ) {
        (self.reply, self.peer)
    }
}

/// Sealed authenticated request-bound completion response. A decoded DTO alone
/// cannot mint an observation or any activation authority.
#[derive(Debug)]
pub(crate) struct AuthenticatedNativeCompletionReply {
    reply: crate::distribution_range_recovery::NativeCompletionReply,
    peer: MetadataReadParticipant,
}
impl AuthenticatedNativeCompletionReply {
    pub(crate) fn into_parts(
        self,
    ) -> (
        crate::distribution_range_recovery::NativeCompletionReply,
        MetadataReadParticipant,
    ) {
        (self.reply, self.peer)
    }
}

/// Only the authenticated transport can construct this request-bound reply.
#[derive(Debug)]
pub(crate) struct AuthenticatedNativeRangeReadReply {
    reply: crate::distribution_native_read::NativeRangeReadProbeReply,
    peer: MetadataReadParticipant,
}
impl AuthenticatedNativeRangeReadReply {
    pub(crate) fn into_parts(
        self,
    ) -> (
        crate::distribution_native_read::NativeRangeReadProbeReply,
        MetadataReadParticipant,
    ) {
        (self.reply, self.peer)
    }
}

#[derive(Debug)]
pub(crate) struct AuthenticatedRecoveryFenceReply {
    reply: crate::distribution_range_recovery::RecoveryEpochFenceReply,
    peer: MetadataReadParticipant,
}
impl AuthenticatedRecoveryFenceReply {
    pub(crate) fn into_parts(
        self,
    ) -> (
        crate::distribution_range_recovery::RecoveryEpochFenceReply,
        MetadataReadParticipant,
    ) {
        (self.reply, self.peer)
    }
}
#[derive(Debug)]
pub(crate) struct AuthenticatedRecoveryProbeReply {
    reply: crate::distribution_range_recovery::RecoveryFencedProbeReply,
    peer: MetadataReadParticipant,
}
impl AuthenticatedRecoveryProbeReply {
    pub(crate) fn into_parts(
        self,
    ) -> (
        crate::distribution_range_recovery::RecoveryFencedProbeReply,
        MetadataReadParticipant,
    ) {
        (self.reply, self.peer)
    }
}

#[derive(Debug)]
pub(crate) struct AuthenticatedNativeReplicaReply {
    reply: crate::distribution_native_apply::NativeReplicaProgressReply,
}
impl AuthenticatedNativeReplicaReply {
    pub(crate) fn into_reply(self) -> crate::distribution_native_apply::NativeReplicaProgressReply {
        self.reply
    }
}

fn transport_error(message: impl Into<String>) -> BicDbError {
    BicDbError::Cluster(message.into())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ClusterDataRequestEnvelope<Request = ClusterDataRequest> {
    protocol_version: u32,
    cluster_id: ClusterId,
    caller_node_id: ClusterNodeId,
    destination_node_id: ClusterNodeId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    expected_native_destination: Option<crate::distribution::NativeStoreBirthV1>,
    request_id: u64,
    request: Request,
}

// Same private envelope and variant names as the actual sender, borrowing the
// bounded command for a validation-only pass before any durable admission.
#[derive(Serialize)]
struct NativeOriginApplyRequestRef<'a> {
    protocol_version: u32,
    command: &'a RangeWriteCommand,
    bootstrap_id: Uuid,
    restore_activation: Option<&'a crate::distribution_consensus::MetadataRestoreActivation>,
    origin_scope_sha256: &'a str,
    challenge: Uuid,
    budget_ms: u64,
}

#[derive(Serialize)]
enum NativeCommandRequestRef<'a> {
    ApplyNativeOrigin {
        request: NativeOriginApplyRequestRef<'a>,
    },
    PrepareRangeWrite {
        command: &'a RangeWriteCommand,
    },
    CommitRangeWrite {
        command: &'a RangeWriteCommand,
    },
    CertifyRangeWrite {
        command: &'a RangeWriteCommand,
    },
    ApplyRangeWrite {
        command: &'a RangeWriteCommand,
    },
    AbortRangeWrite {
        command: &'a RangeWriteCommand,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
enum ClusterDataRequest {
    Ping,
    NativeRemoteImageSourceFrame {
        request: crate::distribution_range_image::NativeRemoteImageSourceRequestV1,
    },
    NativeSourceDiscovery {
        request: crate::distribution_range_image::NativeSourceDiscoveryRequestV1,
    },
    NativeDecisionSourceProvenance {
        request: crate::distribution_range_handoff::NativeRemoteDecisionSourceRequestV1,
    },
    NativeRemoteOld {
        request: crate::distribution_range_handoff::NativeRemoteOldRequestV1,
    },
    NativeRemoteNew {
        request: crate::distribution_range_handoff::NativeRemoteNewRequestV1,
    },
    NativeJointHandoffStep {
        request: crate::distribution_range_handoff::NativeJointHandoffStepRequestV1,
    },
    NativeObserveRegisteredExportNew {
        request: crate::distribution_range_image::NativeObserveRegisteredNewRequestV1,
    },
    NativeSourceExportRetirement {
        request: crate::distribution_range_image::NativeSourceExportRequestV1,
    },
    ApplicationEvent(crate::ClusterEventRequest),
    NativeEventGet(crate::distribution_native_read::NativeEventGetRequest),
    ExportSchemaBundle {
        range_id: RangeId,
        range_epoch: u64,
    },
    InstallSchemaBundle {
        relocation: RangeRelocation,
        range: RangeDescriptor,
        bundle: ClusterSchemaBundle,
    },
    StageSignedSchemaBundle {
        signed_bundle: SignedClusterSchemaBundle,
    },
    AdvanceSignedSchemaActivation {
        rollout_id: Uuid,
        stage_id: Uuid,
        base_fingerprint_sha256: String,
        target_fingerprint_sha256: String,
    },
    FinalizeSignedSchemaActivation {
        activation: ClusterSchemaActivationReceipt,
    },
    PrepareLearner {
        relocation: RangeRelocation,
    },
    ExportSnapshot {
        relocation: RangeRelocation,
        range: RangeDescriptor,
        options: RangeSnapshotOptions,
    },
    ApplySnapshot {
        relocation: RangeRelocation,
        range: RangeDescriptor,
        step: SnapshotSourceStep,
    },
    LearnerWatermark {
        relocation: RangeRelocation,
    },
    ExportCatchUp {
        #[serde(default)]
        relocation: Option<RangeRelocation>,
        range: RangeDescriptor,
        durable_commit_sequence: u64,
        max_commit_frames: usize,
    },
    ApplyCatchUp {
        relocation: RangeRelocation,
        range: RangeDescriptor,
        batch: CatchUpSourceBatch,
    },
    CleanupSource {
        relocation: RangeRelocation,
        range: RangeDescriptor,
        resume_after_key: Option<String>,
        max_records: usize,
    },
    CompleteRelocation {
        relocation: RangeRelocation,
    },
    Heartbeat {
        node_id: ClusterNodeId,
        incarnation: u64,
        used_bytes: u64,
        capacity_bytes: u64,
        labels: BTreeMap<String, String>,
        tls_certificate_sha256: Option<String>,
        now_ms: u64,
    },
    StageTlsCertificateRotation {
        node_id: ClusterNodeId,
        next_tls_certificate_sha256: String,
        now_ms: u64,
    },
    AbortTlsCertificateRotation {
        node_id: ClusterNodeId,
        now_ms: u64,
    },
    RegisterMetadataLearner {
        node: ClusterNode,
        now_ms: u64,
    },
    PromoteMetadataLearner {
        node_id: ClusterNodeId,
        installed_commit_index: u64,
        installed_topology_generation: u64,
        now_ms: u64,
    },
    FetchBootstrapSnapshot,
    FetchTopology,
    MetadataVote {
        request: MetadataVoteRequest,
    },
    /// The metadata leader asks one caught-up voter to campaign now.
    MetadataLeadershipTransfer {
        request: crate::distribution_consensus::MetadataLeadershipTransferRequest,
    },
    MetadataAppend {
        request: MetadataAppendRequest,
    },
    MetadataReadProbe {
        request: MetadataReadProbeRequest,
    },
    MetadataReadAcquire {
        request: MetadataReadAcquireRequest,
    },
    HostMetadataReadAcquire {
        request: HostMetadataReadAcquireRequest,
    },
    NativeInitialBirthOffer {
        request: NativeInitialBirthOfferRequest,
    },
    NativeInitialPreparation {
        request: NativeInitialPreparationRequest,
    },
    NativeLearnerBirth {
        request: NativeLearnerBirthRequest,
    },
    AcquireMetadataRecoveryRole {
        request: MetadataRecoveryRoleRequest,
    },
    RecoveryEpochFence {
        request: crate::distribution_range_recovery::RecoveryEpochFenceRequest,
    },
    RecoveryFencedProbe {
        request: crate::distribution_range_recovery::RecoveryFencedProbeRequest,
    },
    PrepareNativeReady {
        request: crate::distribution_range_recovery::NativeReadyRequest,
    },
    ObserveNativeReady {
        request: crate::distribution_range_recovery::NativeReadyRequest,
    },
    ObserveNativeAbortCandidate {
        request: crate::distribution_range_recovery::NativeAbortRequest,
    },
    PromiseNativeAbort {
        request: crate::distribution_range_recovery::NativeAbortRequest,
    },
    ObserveNativeAbortPromise {
        request: crate::distribution_range_recovery::NativeAbortRequest,
    },
    ResolveNativeAbort {
        request: crate::distribution_range_recovery::NativeAbortRequest,
    },
    CompleteNativeRecovery {
        request: crate::distribution_range_recovery::NativeCompletionRequest,
    },
    ActivateNativeRecovery {
        request: crate::distribution_range_recovery::NativeCompletionRequest,
    },
    ObserveNativeCompletion {
        request: crate::distribution_range_recovery::NativeCompletionRequest,
    },
    ObserveCurrentNativeRange {
        request: crate::distribution_native_read::NativeRangeReadProbeRequest,
    },
    RecoveryCertifyHistorical {
        request: crate::distribution_range_recovery::RecoveryHistoricalCommandRequest,
    },
    RecoveryApplyHistorical {
        request: crate::distribution_range_recovery::RecoveryHistoricalCommandRequest,
    },
    RecoveryCertifySparseHistorical {
        request: crate::distribution_range_recovery::RecoveryHistoricalCommandRequest,
    },
    PrepareRangeWrite {
        command: RangeWriteCommand,
    },
    CommitRangeWrite {
        command: RangeWriteCommand,
    },
    CertifyRangeWrite {
        command: RangeWriteCommand,
    },
    ApplyRangeWrite {
        command: RangeWriteCommand,
    },
    ApplyNativeOrigin {
        request: crate::distribution_native_apply::NativeOriginApplyRequest,
    },
    ObserveNativeOrigin {
        request: crate::distribution_native_apply::NativeOriginStatusRequest,
    },
    MaterializeNativeCompleted {
        request: crate::distribution_range_recovery::NativeCompletedMaterializeRequest,
    },
    RecertifyNativeOrigin {
        request: crate::distribution_native_apply::NativeRecertifyRequest,
    },
    AbortRangeWrite {
        command: RangeWriteCommand,
    },
    InstallRangeBackupFence {
        plan_id: Uuid,
        range_id: RangeId,
        range_epoch: u64,
        installed_at_ms: u64,
        expires_at_ms: u64,
    },
    ReleaseRangeBackupFence {
        plan_id: Uuid,
        range_id: RangeId,
        range_epoch: u64,
    },
    RangeWriteProgress {
        range_id: crate::distribution::RangeId,
        range_epoch: u64,
    },
    /// Read-only: what this member is for the range, answered to the range
    /// leader of this member's own committed configuration only.
    NativeRangeMoveProbe {
        range_id: crate::distribution::RangeId,
        range_epoch: u64,
    },
    ApplyRangeWriteRepair {
        batch: RangeWriteRepairBatch,
        limits: RangeWriteRepairLimits,
    },
    FetchRangeWriteRepair {
        range_id: crate::distribution::RangeId,
        range_epoch: u64,
        previous_resolved_index: u64,
        limits: RangeWriteRepairLimits,
    },
    ProbeRangeWrite {
        range_id: crate::distribution::RangeId,
        range_epoch: u64,
        index: u64,
    },
    AdvanceRangeDigest {
        range_id: RangeId,
        range_epoch: u64,
        session_id: Uuid,
        expected_checksum_sha256: Option<String>,
        limits: RangeDigestLimits,
    },
    ExportRangeDigestBucket {
        range_id: RangeId,
        range_epoch: u64,
        session_id: Uuid,
        bucket: u32,
        resume_after_key: Option<String>,
        limits: RangeDigestLimits,
    },
    ApplyRangeDigestRepair {
        range_id: RangeId,
        range_epoch: u64,
        batch: RangeDigestRepairBatch,
        limits: RangeDigestRepairLimits,
    },
}

impl ClusterDataRequest {
    fn range_id_for_schema_fence(&self) -> Option<RangeId> {
        match self {
            Self::ApplicationEvent(request) => Some(request.range_id),
            Self::NativeEventGet(_)
            | Self::NativeRemoteImageSourceFrame { .. }
            | Self::NativeRemoteOld { .. }
            | Self::NativeRemoteNew { .. }
            | Self::NativeJointHandoffStep { .. }
            | Self::NativeRangeMoveProbe { .. }
            | Self::NativeObserveRegisteredExportNew { .. }
            | Self::NativeSourceExportRetirement { .. }
            | Self::NativeSourceDiscovery { .. }
            | Self::NativeDecisionSourceProvenance { .. } => None,
            Self::ExportSchemaBundle { range_id, .. } => Some(*range_id),
            Self::InstallSchemaBundle { .. }
            | Self::StageSignedSchemaBundle { .. }
            | Self::AdvanceSignedSchemaActivation { .. }
            | Self::FinalizeSignedSchemaActivation { .. } => None,
            Self::PrepareLearner { relocation }
            | Self::LearnerWatermark { relocation }
            | Self::CompleteRelocation { relocation } => Some(relocation.range_id),
            Self::ExportSnapshot { range, .. }
            | Self::ApplySnapshot { range, .. }
            | Self::ExportCatchUp { range, .. }
            | Self::ApplyCatchUp { range, .. }
            | Self::CleanupSource { range, .. } => Some(range.id),
            Self::PrepareRangeWrite { command }
            | Self::CommitRangeWrite { command }
            | Self::CertifyRangeWrite { command }
            | Self::ApplyRangeWrite { command }
            | Self::AbortRangeWrite { command } => Some(command.range_id),
            Self::RangeWriteProgress { range_id, .. }
            | Self::InstallRangeBackupFence { range_id, .. }
            | Self::ReleaseRangeBackupFence { range_id, .. }
            | Self::FetchRangeWriteRepair { range_id, .. }
            | Self::ProbeRangeWrite { range_id, .. }
            | Self::AdvanceRangeDigest { range_id, .. }
            | Self::ExportRangeDigestBucket { range_id, .. }
            | Self::ApplyRangeDigestRepair { range_id, .. } => Some(*range_id),
            Self::ApplyRangeWriteRepair { batch, .. } => Some(batch.range_id),
            Self::MaterializeNativeCompleted { request } => Some(request.historical.scope.range_id),
            Self::RecertifyNativeOrigin { request } => Some(request.instruction.command.range_id),
            Self::ApplyNativeOrigin { request } => Some(request.command.range_id),
            Self::ObserveNativeOrigin { request } => Some(request.range_id),
            Self::ObserveCurrentNativeRange { request } => Some(request.scope.range.id),
            Self::RecoveryEpochFence { request } => Some(request.scope.range_id),
            Self::RecoveryFencedProbe { request } => Some(request.scope.range_id),
            Self::PrepareNativeReady { request } | Self::ObserveNativeReady { request } => {
                Some(request.scope.range_id)
            }
            Self::ObserveNativeAbortCandidate { request }
            | Self::PromiseNativeAbort { request }
            | Self::ObserveNativeAbortPromise { request }
            | Self::ResolveNativeAbort { request } => Some(request.scope.range_id),
            Self::CompleteNativeRecovery { request }
            | Self::ActivateNativeRecovery { request }
            | Self::ObserveNativeCompletion { request } => Some(request.scope.range_id),
            Self::RecoveryCertifyHistorical { request }
            | Self::RecoveryCertifySparseHistorical { request }
            | Self::RecoveryApplyHistorical { request } => Some(request.scope.range_id),
            Self::Ping
            | Self::Heartbeat { .. }
            | Self::StageTlsCertificateRotation { .. }
            | Self::AbortTlsCertificateRotation { .. }
            | Self::RegisterMetadataLearner { .. }
            | Self::PromoteMetadataLearner { .. } => None,
            Self::FetchBootstrapSnapshot
            | Self::FetchTopology
            | Self::MetadataVote { .. }
            | Self::MetadataLeadershipTransfer { .. }
            | Self::MetadataAppend { .. }
            | Self::MetadataReadProbe { .. }
            | Self::MetadataReadAcquire { .. }
            | Self::HostMetadataReadAcquire { .. }
            | Self::NativeInitialBirthOffer { .. }
            | Self::NativeInitialPreparation { .. }
            | Self::NativeLearnerBirth { .. }
            | Self::AcquireMetadataRecoveryRole { .. } => None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ClusterDataResponseEnvelope {
    protocol_version: u32,
    cluster_id: ClusterId,
    source_node_id: ClusterNodeId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    actual_native_source: Option<crate::distribution::NativeStoreBirthV1>,
    request_id: u64,
    response: std::result::Result<ClusterDataResponse, ClusterDataRemoteError>,
}

impl ClusterDataRequest {
    fn requires_native_metadata_destination(&self) -> bool {
        matches!(
            self,
            Self::MetadataVote { .. }
                | Self::MetadataLeadershipTransfer { .. }
                | Self::MetadataAppend { .. }
                | Self::MetadataReadProbe { .. }
                | Self::MetadataReadAcquire { .. }
                | Self::HostMetadataReadAcquire { .. }
                | Self::AcquireMetadataRecoveryRole { .. }
                | Self::RecertifyNativeOrigin { .. }
                | Self::MaterializeNativeCompleted { .. }
                | Self::NativeRemoteImageSourceFrame { .. }
                | Self::NativeRemoteOld { .. }
                | Self::NativeRemoteNew { .. }
                | Self::NativeJointHandoffStep { .. }
                | Self::NativeObserveRegisteredExportNew { .. }
                | Self::NativeSourceExportRetirement { .. }
                | Self::NativeSourceDiscovery { .. }
                | Self::NativeDecisionSourceProvenance { .. }
        )
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
enum ClusterDataResponse {
    Pong,
    NativeRemoteImageSourceFrame(crate::distribution_range_image::NativeRemoteImageSourceReplyV1),
    NativeRemoteOld(crate::distribution_range_handoff::NativeRemoteOldReplyV1),
    NativeRemoteNew(crate::distribution_range_handoff::NativeRemoteNewReplyV1),
    NativeJointHandoffStep(crate::distribution_range_handoff::NativeJointHandoffStepReplyV1),
    NativeRangeMoveProbe(NativeRangeMoveProbeReplyV1),
    NativeSourceDiscovery(crate::distribution_range_image::NativeSourceDiscoveryReplyV1),
    NativeDecisionSourceProvenance(crate::distribution_range_image::NativeSourceDiscoveryReplyV1),
    NativeObserveRegisteredExportNew(
        crate::distribution_range_image::NativeRegisteredNewExportReplyV1,
    ),
    NativeSourceExportRetirement(crate::distribution_range_image::NativeSourceExportReplyV1),
    ApplicationEvent(crate::ClusterEventResponse),
    NativeEventGet(crate::distribution_native_read::NativeEventGetReply),
    Ack,
    SchemaBundle(ClusterSchemaBundle),
    SchemaStage(ClusterSchemaStageReceipt),
    SchemaActivation(ClusterSchemaActivationReceipt),
    SchemaFinalization(ClusterSchemaFinalizationReceipt),
    SnapshotStep(SnapshotSourceStep),
    SnapshotProgress(SnapshotCopyProgress),
    LearnerWatermark(u64),
    CatchUpBatch(CatchUpSourceBatch),
    CatchUpProgress(CatchUpProgress),
    CleanupProgress(CleanupProgress),
    BootstrapSnapshot(ClusterBootstrapSnapshot),
    Topology(ClusterTopology),
    MetadataVote(MetadataVoteResponse),
    MetadataLeadershipTransfer(crate::distribution_consensus::MetadataLeadershipTransferResponse),
    MetadataAppend(MetadataAppendResponse),
    MetadataReadProbe(MetadataReadProbeResponse),
    MetadataReadAcquire(MetadataReadAcquireResponse),
    HostMetadataReadAcquire(HostMetadataReadAcquireResponse),
    NativeInitialBirthOffer(NativeInitialBirthOfferResponse),
    NativeInitialPreparation(NativeInitialPreparationResponse),
    NativeLearnerBirth(NativeLearnerBirthResponse),
    NativeInitialConfigurationData(
        crate::distribution_native_host::NativeInitialConfigurationDataResponse,
    ),
    MetadataRecoveryRole(MetadataRecoveryRoleResponse),
    RecoveryEpochFence(crate::distribution_range_recovery::RecoveryEpochFenceReply),
    RecoveryFencedProbe(crate::distribution_range_recovery::RecoveryFencedProbeReply),
    NativeReady(crate::distribution_range_recovery::NativeReadyReply),
    NativeCompletion(crate::distribution_range_recovery::NativeCompletionReply),
    NativeRecertify(crate::distribution_native_apply::NativeRecertifyReply),
    NativeAbortCandidate(
        crate::distribution_range_recovery::native_abort::NativeAbortCandidateReply,
    ),
    NativeAbortPromise(crate::distribution_range_recovery::native_abort::NativeAbortPromiseReply),
    NativeAbortResolved {
        request: crate::distribution_range_recovery::NativeAbortRequest,
        range_index: u64,
        decision_sha256: String,
        local_data_visibility: u64,
    },
    NativeRangeRead(crate::distribution_native_read::NativeRangeReadProbeReply),
    NativeReplica(crate::distribution_native_apply::NativeReplicaProgressReply),
    RangeWrite(RangeWriteAck),
    RangeWriteProgress(RangeWriteProgress),
    RangeWriteRepair(RangeWriteRepairBatch),
    RangeWriteProbe(RangeWriteProbe),
    RangeBackupFenceReleased(bool),
    RangeDigestState(RangeDigestState),
    RangeDigestBucket(RangeDigestBucketScanStep),
    RangeDigestRepairState(RangeDigestRepairState),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ClusterDataRemoteError {
    code: String,
    message: String,
}

fn send_json_frame<T: Serialize>(
    writer: &mut impl Write,
    value: &T,
    max_frame_bytes: usize,
) -> Result<()> {
    let bytes = serde_json::to_vec(value)?;
    if bytes.is_empty() || bytes.len() > max_frame_bytes || bytes.len() > u32::MAX as usize {
        return Err(transport_error(format!(
            "cluster RPC frame size {} exceeds configured bound {}",
            bytes.len(),
            max_frame_bytes
        )));
    }
    writer.write_all(&(bytes.len() as u32).to_be_bytes())?;
    writer.write_all(&bytes)?;
    writer.flush()?;
    Ok(())
}

fn recv_json_frame<T: DeserializeOwned>(
    reader: &mut impl Read,
    max_frame_bytes: usize,
) -> Result<T> {
    let mut header = [0_u8; FRAME_HEADER_BYTES];
    reader.read_exact(&mut header)?;
    let len = u32::from_be_bytes(header) as usize;
    if len == 0 || len > max_frame_bytes {
        return Err(transport_error(format!(
            "cluster RPC frame size {len} exceeds configured bound {max_frame_bytes}"
        )));
    }
    let mut bytes = vec![0_u8; len];
    reader.read_exact(&mut bytes)?;
    Ok(serde_json::from_slice(&bytes)?)
}

pub struct ClusterDataServerHandle {
    metadata_ingress: Option<Arc<crate::distribution_data::NativeMetadataIngressRegistration>>,
    local_addr: SocketAddr,
    shutdown: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
    active: Arc<AtomicUsize>,
    service_identity: usize,
    service_store_open_id: Uuid,
}

impl std::fmt::Debug for ClusterDataServerHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ClusterDataServerHandle")
            .field("local_addr", &self.local_addr)
            .finish_non_exhaustive()
    }
}

pub(crate) struct DrainedClusterDataListener {
    service_identity: usize,
    service_store_open_id: Uuid,
}
impl DrainedClusterDataListener {
    pub(crate) fn require_store(&self, actual: Uuid) -> Result<()> {
        if self.service_store_open_id != actual {
            return Err(transport_error(
                "drained listener actual RangeWriteStore open changed",
            ));
        }
        Ok(())
    }
    pub(crate) fn require_service(
        &self,
        service: &Arc<Mutex<ClusterDataNodeService>>,
    ) -> Result<()> {
        if self.service_identity != Arc::as_ptr(service) as usize {
            return Err(transport_error(
                "drained listener belongs to another actual service/store",
            ));
        }
        Ok(())
    }
}
impl ClusterDataServerHandle {
    pub(crate) fn stop_and_drain(
        &mut self,
        parent: &CancellationToken,
    ) -> Result<DrainedClusterDataListener> {
        parent.check()?;
        self.request_shutdown();
        if let Some(handle) = self.thread.take() {
            handle
                .join()
                .map_err(|_| transport_error("cluster accept thread panicked"))?;
        }
        while self.active.load(Ordering::SeqCst) != 0 {
            parent.check()?;
            thread::sleep(Duration::from_millis(2));
        }
        parent.check()?;
        Ok(DrainedClusterDataListener {
            service_identity: self.service_identity,
            service_store_open_id: self.service_store_open_id,
        })
    }
    /// Revocation/owner cleanup only. Never mints a new-listener admission.
    /// Poll without waiting; join only an accept thread already known ended.
    pub(crate) fn poll_shutdown_drained_for_cleanup(&mut self) -> bool {
        self.request_shutdown();
        if self
            .thread
            .as_ref()
            .is_some_and(|thread| !thread.is_finished())
        {
            return false;
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join(); // Already finished; a panic grants nothing.
        }
        self.active.load(Ordering::SeqCst) == 0
    }
    #[cfg(test)]
    pub(crate) fn active_connections(&self) -> usize {
        self.active.load(Ordering::SeqCst)
    }
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn request_shutdown(&self) {
        if let Some(ingress) = &self.metadata_ingress {
            ingress.revoke();
        }
        self.shutdown.store(true, Ordering::SeqCst);
    }

    pub fn join(mut self) -> Result<()> {
        self.request_shutdown();
        if let Some(handle) = self.thread.take() {
            handle
                .join()
                .map_err(|_| transport_error("cluster data RPC server thread panicked"))?;
        }
        Ok(())
    }
}

impl Drop for ClusterDataServerHandle {
    fn drop(&mut self) {
        self.request_shutdown();
    }
}

pub fn start_cluster_data_server(
    address: impl ToSocketAddrs,
    config: ClusterNetworkTransportConfig,
    topology: Arc<RwLock<ClusterTopology>>,
    service: Arc<Mutex<ClusterDataNodeService>>,
    control_store: Option<Arc<Mutex<DistributionStore>>>,
    metadata_consensus: Option<Arc<Mutex<MetadataConsensusStore>>>,
    metadata_distribution_store: Option<Arc<Mutex<DistributionStore>>>,
) -> Result<ClusterDataServerHandle> {
    start_cluster_data_server_with_metadata_read_provider(
        address,
        config,
        topology,
        service,
        control_store,
        metadata_consensus,
        metadata_distribution_store,
        None,
    )
}

/// Opt-in runtime wiring for fresh metadata acquisition. The legacy listener
/// signature and its refusal of unwired acquisition requests remain intact.
pub fn start_cluster_data_server_with_metadata_read_provider(
    address: impl ToSocketAddrs,
    config: ClusterNetworkTransportConfig,
    topology: Arc<RwLock<ClusterTopology>>,
    service: Arc<Mutex<ClusterDataNodeService>>,
    control_store: Option<Arc<Mutex<DistributionStore>>>,
    metadata_consensus: Option<Arc<Mutex<MetadataConsensusStore>>>,
    metadata_distribution_store: Option<Arc<Mutex<DistributionStore>>>,
    metadata_read_provider: Option<Arc<MetadataReadProvider>>,
) -> Result<ClusterDataServerHandle> {
    let recovery = metadata_read_provider.as_ref().map(|provider| {
        Arc::new(
            crate::distribution_range_recovery::RangeRecoveryRuntime::new(
                Arc::clone(&service),
                Arc::clone(provider),
            ),
        )
    });
    start_cluster_data_server_with_recovery_runtime(
        address,
        config,
        topology,
        service,
        control_store,
        metadata_consensus,
        metadata_distribution_store,
        metadata_read_provider,
        recovery,
    )
}

/// Start the same metadata/data RPC receiver on an already bound socket.
/// Ownership of the real listener moves into the common startup path, so a
/// reserved endpoint need not be closed and raced before the receiver binds.
/// The socket supplies no caller, role, native or metadata authority.
#[allow(clippy::too_many_arguments)]
pub fn start_cluster_data_server_on_listener_with_metadata_read_provider(
    listener: TcpListener,
    config: ClusterNetworkTransportConfig,
    topology: Arc<RwLock<ClusterTopology>>,
    service: Arc<Mutex<ClusterDataNodeService>>,
    control_store: Option<Arc<Mutex<DistributionStore>>>,
    metadata_consensus: Option<Arc<Mutex<MetadataConsensusStore>>>,
    metadata_distribution_store: Option<Arc<Mutex<DistributionStore>>>,
    metadata_read_provider: Option<Arc<MetadataReadProvider>>,
) -> Result<ClusterDataServerHandle> {
    let recovery = metadata_read_provider.as_ref().map(|provider| {
        Arc::new(
            crate::distribution_range_recovery::RangeRecoveryRuntime::new(
                Arc::clone(&service),
                Arc::clone(provider),
            ),
        )
    });
    start_cluster_data_server_on_bound_listener(
        listener,
        config,
        topology,
        service,
        control_store,
        metadata_consensus,
        metadata_distribution_store,
        metadata_read_provider,
        recovery,
        None,
    )
}

/// The host shares the same receiver session owner with its local coordinator.
/// Legacy callers retain the preceding public signatures and refusal behavior.
#[allow(clippy::too_many_arguments)]
pub(crate) fn start_cluster_data_server_with_recovery_runtime(
    address: impl ToSocketAddrs,
    config: ClusterNetworkTransportConfig,
    topology: Arc<RwLock<ClusterTopology>>,
    service: Arc<Mutex<ClusterDataNodeService>>,
    control_store: Option<Arc<Mutex<DistributionStore>>>,
    metadata_consensus: Option<Arc<Mutex<MetadataConsensusStore>>>,
    metadata_distribution_store: Option<Arc<Mutex<DistributionStore>>>,
    metadata_read_provider: Option<Arc<MetadataReadProvider>>,
    recovery_runtime: Option<Arc<crate::distribution_range_recovery::RangeRecoveryRuntime>>,
) -> Result<ClusterDataServerHandle> {
    start_cluster_data_server_with_native_mode(
        address,
        config,
        topology,
        service,
        control_store,
        metadata_consensus,
        metadata_distribution_store,
        metadata_read_provider,
        recovery_runtime,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn start_cluster_data_server_with_native_mode(
    address: impl ToSocketAddrs,
    config: ClusterNetworkTransportConfig,
    topology: Arc<RwLock<ClusterTopology>>,
    service: Arc<Mutex<ClusterDataNodeService>>,
    control_store: Option<Arc<Mutex<DistributionStore>>>,
    metadata_consensus: Option<Arc<Mutex<MetadataConsensusStore>>>,
    metadata_distribution_store: Option<Arc<Mutex<DistributionStore>>>,
    metadata_read_provider: Option<Arc<MetadataReadProvider>>,
    recovery_runtime: Option<Arc<crate::distribution_range_recovery::RangeRecoveryRuntime>>,
    native_mode: Option<NativeDataListenerMode>,
) -> Result<ClusterDataServerHandle> {
    if let Some(native_mode) = &native_mode {
        native_mode.require_listener(
            &service,
            recovery_runtime
                .as_ref()
                .ok_or_else(|| transport_error("native listener has no actual runtime"))?,
        )?;
    }
    config.validate()?;
    let listener = TcpListener::bind(address)?;
    start_cluster_data_server_on_bound_listener(
        listener,
        config,
        topology,
        service,
        control_store,
        metadata_consensus,
        metadata_distribution_store,
        metadata_read_provider,
        recovery_runtime,
        native_mode,
    )
}

// Address binding and socket handoff share ALL initialization, identity,
// attachment, TLS, ingress, worker accounting and shutdown behavior below.
#[allow(clippy::too_many_arguments)]
fn start_cluster_data_server_on_bound_listener(
    listener: TcpListener,
    config: ClusterNetworkTransportConfig,
    topology: Arc<RwLock<ClusterTopology>>,
    service: Arc<Mutex<ClusterDataNodeService>>,
    control_store: Option<Arc<Mutex<DistributionStore>>>,
    metadata_consensus: Option<Arc<Mutex<MetadataConsensusStore>>>,
    metadata_distribution_store: Option<Arc<Mutex<DistributionStore>>>,
    metadata_read_provider: Option<Arc<MetadataReadProvider>>,
    recovery_runtime: Option<Arc<crate::distribution_range_recovery::RangeRecoveryRuntime>>,
    native_mode: Option<NativeDataListenerMode>,
) -> Result<ClusterDataServerHandle> {
    config.validate()?;
    let local_addr = listener.local_addr()?;
    if config.dev_localhost_plaintext && !local_addr.ip().is_loopback() {
        return Err(transport_error(
            "plaintext cluster data RPC may bind only to loopback",
        ));
    }
    listener.set_nonblocking(true)?;
    let server_tls = if config.dev_localhost_plaintext {
        None
    } else {
        Some(build_server_tls(
            config
                .tls
                .as_ref()
                .expect("validated cluster TLS configuration"),
        )?)
    };
    let shutdown = Arc::new(AtomicBool::new(false));
    let thread_shutdown = Arc::clone(&shutdown);
    let active = Arc::new(AtomicUsize::new(0));
    let handle_active = Arc::clone(&active);
    let service_identity = Arc::as_ptr(&service) as usize;
    // These identities are immutable for the listener's lifetime. Metadata
    // heartbeats must not wait behind data-service row/snapshot I/O merely to
    // validate the request envelope.
    let (
        local_identity,
        initial_birth_provider,
        initial_preparation_provider,
        learner_birth_provider,
        initial_consensus_only,
        native_metadata_control,
        service_store_open_id,
        service_store_slot,
    ) = {
        let service = if native_mode.is_some() {
            service.try_lock().ok_or_else(|| {
                transport_error("native receiver service busy during finite listener startup")
            })?
        } else {
            service.lock()
        };
        (
            (
                service.cluster_id().clone(),
                service.node_id().clone(),
                service.native_writer_enforcement_version()?,
                service.listener_open_guard(),
            ),
            service.initial_birth_provider(),
            service.initial_preparation_provider(),
            service.learner_birth_provider(),
            service.initial_consensus_only(),
            service.native_metadata_control(),
            service.native_initial_listener_store_open_id(),
            service.native_replica_listener_store_open_guard(),
        )
    };
    // Capture from the real DB, never a published-topology declaration. This
    // work completes before exposing the listener; operations later check the
    // immutable identity/open without taking service or database latches.
    local_identity.3.require_metadata_destination(
        &local_identity.0,
        &local_identity.1,
        local_identity.3.native_destination_birth(),
        false,
    )?;
    if let Some(consensus) = &metadata_consensus {
        consensus
            .try_lock()
            .ok_or_else(|| transport_error("metadata store busy before listener attachment"))?
            .require_listener_database(&local_identity.3)?;
    }
    if let Some(provider) = &metadata_read_provider {
        let consensus = metadata_consensus.as_ref().ok_or_else(|| {
            transport_error("metadata provider has no attached actual consensus store")
        })?;
        provider.bind_listener_database(consensus, &local_identity.3)?;
    }
    let metadata_ingress = metadata_consensus
        .as_ref()
        .map(|metadata| {
            local_identity
                .3
                .register_metadata_ingress(metadata, service_store_slot)
        })
        .transpose()?;
    let accept_ingress = metadata_ingress.clone();
    let thread = thread::spawn(move || {
        // The loop owns revocation even if it panics while the outer handle
        // is retained. Stop/Drop revoke immediately without waiting for join.
        struct AcceptIngress(
            Option<Arc<crate::distribution_data::NativeMetadataIngressRegistration>>,
        );
        impl Drop for AcceptIngress {
            fn drop(&mut self) {
                if let Some(actual) = &self.0 {
                    actual.revoke();
                }
            }
        }
        let _ingress = AcceptIngress(accept_ingress);
        if let Some(actual) = &_ingress.0 {
            actual.accept_loop_started();
        }
        while !thread_shutdown.load(Ordering::SeqCst) {
            match listener.accept() {
                Ok((stream, peer)) => {
                    if config.dev_localhost_plaintext && !peer.ip().is_loopback() {
                        continue;
                    }
                    if active
                        .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |value| {
                            (value < config.max_inbound_connections)
                                .then_some(value.saturating_add(1))
                        })
                        .is_err()
                    {
                        continue;
                    }
                    let active = Arc::clone(&active);
                    let topology = Arc::clone(&topology);
                    let service = Arc::clone(&service);
                    let control_store = control_store.as_ref().map(Arc::clone);
                    let metadata_consensus = metadata_consensus.as_ref().map(Arc::clone);
                    let metadata_distribution_store =
                        metadata_distribution_store.as_ref().map(Arc::clone);
                    let metadata_read_provider = metadata_read_provider.as_ref().map(Arc::clone);
                    let recovery_runtime = recovery_runtime.as_ref().map(Arc::clone);
                    let native_mode = native_mode.clone();
                    let request_deadline =
                        Instant::now() + Duration::from_millis(config.io_timeout_ms);
                    let tls = server_tls.as_ref().map(|tls| Arc::clone(&tls.config));
                    let config = config.clone();
                    let local_identity = local_identity.clone();
                    let initial_birth_provider = initial_birth_provider.clone();
                    let initial_preparation_provider = initial_preparation_provider.clone();
                    let learner_birth_provider = learner_birth_provider.clone();
                    let native_metadata_control = native_metadata_control.clone();
                    // Own the slot BEFORE spawning: if OS thread creation
                    // fails, dropping the closure must not leak drain custody.
                    let active_connection = ActiveConnection(active);
                    thread::spawn(move || {
                        let _active = active_connection;
                        let _ = configure_stream(&stream, &config);
                        let result = if let Some(tls) = tls {
                            server_tls_stream(tls, stream).and_then(|mut stream| {
                                while stream.conn.is_handshaking() {
                                    stream.conn.complete_io(&mut stream.sock)?;
                                }
                                let peer_certificate_sha256 = stream
                                    .conn
                                    .peer_certificates()
                                    .and_then(|certificates| certificates.first())
                                    .map(|certificate| certificate_der_sha256(certificate.as_ref()))
                                    .ok_or_else(|| {
                                        transport_error(
                                            "cluster mTLS peer supplied no leaf certificate",
                                        )
                                    })?;
                                handle_cluster_data_connection(
                                    &mut stream,
                                    &config,
                                    &topology,
                                    &service,
                                    &local_identity,
                                    control_store.as_ref(),
                                    metadata_consensus.as_ref(),
                                    metadata_distribution_store.as_ref(),
                                    Some(&peer_certificate_sha256),
                                    metadata_read_provider.as_ref(),
                                    recovery_runtime.as_ref(),
                                    initial_birth_provider.as_ref(),
                                    initial_preparation_provider.as_ref(),
                                    learner_birth_provider.as_ref(),
                                    initial_consensus_only,
                                    native_mode.as_ref(),
                                    native_metadata_control.as_ref(),
                                    request_deadline,
                                )
                            })
                        } else {
                            let mut stream = stream;
                            handle_cluster_data_connection(
                                &mut stream,
                                &config,
                                &topology,
                                &service,
                                &local_identity,
                                control_store.as_ref(),
                                metadata_consensus.as_ref(),
                                metadata_distribution_store.as_ref(),
                                None,
                                metadata_read_provider.as_ref(),
                                recovery_runtime.as_ref(),
                                initial_birth_provider.as_ref(),
                                initial_preparation_provider.as_ref(),
                                learner_birth_provider.as_ref(),
                                initial_consensus_only,
                                native_mode.as_ref(),
                                native_metadata_control.as_ref(),
                                request_deadline,
                            )
                        };
                        if let Err(error) = result {
                            eprintln!("bicdb cluster data RPC error: {error}");
                        }
                    });
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(error) => {
                    eprintln!("bicdb cluster data RPC accept error: {error}");
                    thread::sleep(Duration::from_millis(50));
                }
            }
        }
    });
    Ok(ClusterDataServerHandle {
        metadata_ingress,
        local_addr,
        shutdown,
        thread: Some(thread),
        active: handle_active,
        service_identity,
        service_store_open_id,
    })
}

struct ActiveConnection(Arc<AtomicUsize>);

impl Drop for ActiveConnection {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

fn configure_stream(stream: &TcpStream, config: &ClusterNetworkTransportConfig) -> Result<()> {
    let timeout = Some(Duration::from_millis(config.io_timeout_ms));
    stream.set_read_timeout(timeout)?;
    stream.set_write_timeout(timeout)?;
    stream.set_nodelay(true)?;
    Ok(())
}

fn complete_client_tls_handshake<S: Read + Write>(
    stream: &mut StreamOwned<ClientConnection, S>,
) -> Result<String> {
    while stream.conn.is_handshaking() {
        stream.conn.complete_io(&mut stream.sock)?;
    }
    stream
        .conn
        .peer_certificates()
        .and_then(|certificates| certificates.first())
        .map(|certificate| certificate_der_sha256(certificate.as_ref()))
        .ok_or_else(|| transport_error("cluster mTLS server supplied no leaf certificate"))
}

fn verify_destination_certificate(
    destination_node_id: &ClusterNodeId,
    active_sha256: Option<&str>,
    pending_sha256: Option<&str>,
    presented_sha256: Option<&str>,
) -> Result<()> {
    if let Some(active) = active_sha256 {
        if presented_sha256 != Some(active) && presented_sha256 != pending_sha256 {
            return Err(transport_error(format!(
                "cluster destination {destination_node_id} TLS certificate fingerprint does not match membership"
            )));
        }
    }
    Ok(())
}

thread_local! {
    static REQUEST_WRITE_STARTED: std::cell::Cell<Option<Instant>> =
        const { std::cell::Cell::new(None) };
}
/// Records, for this thread's current exchange, the instant its request
/// began to be written: after the connection and its TLS handshake, and
/// not later than the instant the receiver can have begun serving it.
fn note_request_write_started() {
    REQUEST_WRITE_STARTED.with(|started| started.set(Some(Instant::now())));
}
/// Clears the instant recorded by this thread's last exchange. Call before
/// an exchange whose instant `take_request_write_started` then reads.
pub(crate) fn clear_request_write_started() {
    REQUEST_WRITE_STARTED.with(|started| started.set(None));
}
/// The instant this thread's last exchange began writing its request, if
/// one did since `clear_request_write_started`. Diagnostic of an exchange
/// on THIS thread only; it bounds nothing by itself.
pub(crate) fn take_request_write_started() -> Option<Instant> {
    REQUEST_WRITE_STARTED.with(|started| started.take())
}

/// The longest own budget a receiver serves a request for.
const MAX_SERVED_BUDGET: Duration = Duration::from_millis(5000);
/// What a caller waits beyond a served budget for the reply itself.
pub(crate) const SERVED_REPLY_MARGIN: Duration = Duration::from_millis(500);

/// The own budget of a request that a receiver serves for that budget
/// instead of the network deadline. A joint decision, a joint handoff step,
/// a host metadata acquisition, or an enforced native Strong read can perform several
/// bounded parts inside one such request (its own metadata reading, its
/// callbacks to the other members, its local work); on a slow host they need
/// longer than the network deadline, and a member cut off by it repeats the
/// same parts on every repetition without ever finishing. The budget is
/// request DATA that only bounds work: it grants nothing, and it is capped
/// here.
///
/// A host metadata acquisition is listed because the member's work runs
/// under the observation it returns: the leader bounds the observation's
/// context by its own request deadline, so with the network deadline alone a
/// member's observation lived at most that long (2 s on a native host)
/// whatever budget the member asked for and whatever budget its step had.
/// Every phase bounded by that observation (a preparation's native part, a
/// publication or Open window) then ran out on a slow host on every
/// repetition. The protocol already admits an observation of up to five
/// seconds (the acquisition refuses a larger budget), and a transport with
/// the default 30 s network deadline always granted that. This makes the
/// requested budget, not the connection's I/O timeout, the bound; nothing a
/// receiver checks changes.
fn served_budget(
    request: &ClusterDataRequest,
    enforced_metadata_destination: bool,
) -> Option<Duration> {
    let budget_ms = match request {
        ClusterDataRequest::NativeRemoteNew { request } => request.budget_ms,
        ClusterDataRequest::NativeJointHandoffStep { request } => request.budget_ms,
        ClusterDataRequest::HostMetadataReadAcquire { request } => request.budget_ms,
        ClusterDataRequest::MetadataReadAcquire { request } if enforced_metadata_destination => {
            request.budget_ms
        }
        ClusterDataRequest::NativeEventGet(request)
            if request.mode == crate::distribution_native_read::NativeEventReadMode::Strong =>
        {
            request.budget_ms
        }
        _ => return None,
    };
    Some(Duration::from_millis(budget_ms).min(MAX_SERVED_BUDGET))
}

/// The receiver's deadline of a request with an own budget: the network
/// deadline of the connection, extended to the (capped) budget from now
/// less `SERVED_REPLY_MARGIN`. The caller's budget began when it sent the
/// request, so the receiver ends its work while the caller still waits and
/// its reply, a completed outcome or its own refusal, is heard.
fn served_deadline(network: Instant, budget_ms: u64, now: Instant) -> Instant {
    let budget = Duration::from_millis(budget_ms).min(MAX_SERVED_BUDGET);
    network.max(now + budget.saturating_sub(SERVED_REPLY_MARGIN))
}

fn handle_cluster_data_connection(
    stream: &mut (impl Read + Write),
    config: &ClusterNetworkTransportConfig,
    topology: &RwLock<ClusterTopology>,
    service: &Mutex<ClusterDataNodeService>,
    local_identity: &(ClusterId, ClusterNodeId, u32, ClusterServiceOpenGuard),
    control_store: Option<&Arc<Mutex<DistributionStore>>>,
    metadata_consensus: Option<&Arc<Mutex<MetadataConsensusStore>>>,
    metadata_distribution_store: Option<&Arc<Mutex<DistributionStore>>>,
    peer_certificate_sha256: Option<&str>,
    metadata_read_provider: Option<&Arc<MetadataReadProvider>>,
    recovery_runtime: Option<&Arc<crate::distribution_range_recovery::RangeRecoveryRuntime>>,
    initial_birth_provider: Option<
        &std::sync::Weak<crate::distribution_native_host::NativeProvisionalNode>,
    >,
    initial_preparation_provider: Option<
        &std::sync::Weak<crate::distribution_native_host::NativeProvisionalNode>,
    >,
    learner_birth_provider: Option<
        &std::sync::Weak<crate::distribution_native_host::NativeLearnerBirthProvider>,
    >,
    initial_consensus_only: bool,
    native_mode: Option<&NativeDataListenerMode>,
    native_metadata_control: Option<
        &std::sync::Weak<crate::distribution_native_host::NativeMetadataRegistrationController>,
    >,
    request_deadline: Instant,
) -> Result<()> {
    let request = recv_json_frame::<ClusterDataRequestEnvelope>(stream, config.max_frame_bytes)?;
    let request_id = request.request_id;
    let caller_node_id = request.caller_node_id.clone();
    let (local_cluster_id, local_node_id, local_writer_enforcement_version, local_open) =
        local_identity.clone();
    let initial_data = match native_mode {
        Some(NativeDataListenerMode::Initial(admission)) => Some(admission),
        _ => None,
    };
    let registered_replica = match native_mode {
        Some(NativeDataListenerMode::RegisteredReplica(admission)) => Some(admission),
        _ => None,
    };
    #[cfg(test)]
    let suppress_actual_completion_reply = std::cell::Cell::new(false);
    let assigned_closed = match native_mode {
        Some(NativeDataListenerMode::AssignedClosed(admission)) => Some(admission),
        _ => None,
    };
    let response = (|| {
        if request.protocol_version != CLUSTER_DATA_PROTOCOL_VERSION {
            return Err(transport_error(format!(
                "unsupported cluster data protocol {}; expected {}",
                request.protocol_version, CLUSTER_DATA_PROTOCOL_VERSION
            )));
        }
        if request.cluster_id != local_cluster_id {
            return Err(transport_error(format!(
                "cluster data request for {} reached {}",
                request.cluster_id, local_cluster_id
            )));
        }
        if request.destination_node_id != local_node_id {
            return Err(transport_error(format!(
                "cluster data request for node {} reached {}",
                request.destination_node_id, local_node_id
            )));
        }
        local_open.require_metadata_destination(
            &local_cluster_id,
            &local_node_id,
            request.expected_native_destination.as_ref(),
            request.request.requires_native_metadata_destination(),
        )?;
        if let ClusterDataRequest::NativeLearnerBirth {
            request: learner_request,
        } = &request.request
        {
            if learner_request.requester != caller_node_id {
                return Err(transport_error(
                    "learner birth request cannot relabel authenticated envelope caller",
                ));
            }
            let provider = learner_birth_provider
                .and_then(std::sync::Weak::upgrade)
                .ok_or_else(|| {
                    transport_error("actual provisional learner factory is not active")
                })?;
            let peer = provider.authenticated_peer(
                &caller_node_id,
                peer_certificate_sha256,
                config.dev_localhost_plaintext,
            )?;
            let token =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline));
            return provider
                .observe(&peer, learner_request.clone(), &token)
                .map(ClusterDataResponse::NativeLearnerBirth);
        }
        let topology_guard = topology.read_recursive();
        let caller = topology_guard.nodes.get(&request.caller_node_id);
        authorize_cluster_data_caller(
            &request.caller_node_id,
            caller,
            &request.request,
            peer_certificate_sha256,
            config.dev_localhost_plaintext,
        )?;
        let authenticated_caller = caller.map(|node| {
            MetadataReadParticipant::from_transport(
                caller_node_id.clone(),
                node.incarnation,
                peer_certificate_sha256.map(str::to_string),
                config.dev_localhost_plaintext,
            )
        });
        // A committed birth declaration is a necessary refusal fence, never
        // authority to upgrade the actual local store or admit an operation.
        let expected_enforced_store = topology_guard
            .nodes
            .get(&local_node_id)
            .and_then(|node| node.native_store_birth_v1.as_ref())
            .is_some_and(|birth| birth.writer_enforcement_version() == 1);
        drop(topology_guard);
        // Refuse an expired actual DB before acquiring service/DB latches.
        // Retaining an outer Arc or a directory lock cannot revive this open.
        local_open.require_live()?;
        // Presence is immutable for this listener's entire life. A dead Weak
        // can never expose metadata votes, generic import or ordinary data.
        if learner_birth_provider.is_some() {
            match &request.request {
                ClusterDataRequest::Ping => return Ok(ClusterDataResponse::Pong),
                ClusterDataRequest::NativeLearnerBirth { .. } => {}
                _ => return Err(transport_error(
                    "provisional learner listener permits only actual birth observation and ping",
                )),
            }
        }
        // Attaching an initial factory makes this listener provisional for its
        // ENTIRE lifetime. A Weak expiry must not expose ordinary scans,
        // digests, mutations or consensus endpoints by falling through.
        // Registration starts a separately wired listener after this one
        // stops; a factory observation grants no data/read/voting authority.
        if initial_birth_provider.is_some() {
            match &request.request {
                ClusterDataRequest::Ping => return Ok(ClusterDataResponse::Pong),
                ClusterDataRequest::NativeInitialBirthOffer { .. }
                | ClusterDataRequest::NativeInitialPreparation { .. } => {}
                _ => return Err(transport_error(
                    "provisional factory listener permits only initial birth observations and ping",
                )),
            }
        }
        if let Some(initial_data) = initial_data {
            initial_data.require_live()?;
            initial_data_listener::require_request(initial_data, &request.request)?;
        }
        if let Some(replica) = registered_replica {
            replica.require_live()?;
            registered_replica_listener::require_request(&request.request)?;
        }
        if let Some(assigned) = assigned_closed {
            assigned_data_listener::require_request(assigned, &request.request)?;
        }
        if initial_consensus_only
            && native_mode.is_none()
            && native_metadata_control.is_none()
            && !matches!(
                &request.request,
                ClusterDataRequest::Ping
                    | ClusterDataRequest::NativeInitialPreparation { .. }
                    | ClusterDataRequest::MetadataVote { .. }
                    | ClusterDataRequest::MetadataLeadershipTransfer { .. }
                    | ClusterDataRequest::MetadataAppend { .. }
                    | ClusterDataRequest::MetadataReadProbe { .. }
                    | ClusterDataRequest::MetadataReadAcquire { .. }
                    | ClusterDataRequest::HostMetadataReadAcquire { .. }
            )
        {
            return Err(transport_error(
                "initial consensus listener grants metadata endpoints only",
            ));
        }
        if let Some(provider) = native_metadata_control {
            // Captured immutable mode: expiration NEVER falls through to data.
            if native_mode.is_none()
                && !matches!(
                    &request.request,
                    ClusterDataRequest::Ping
                        | ClusterDataRequest::RegisterMetadataLearner { .. }
                        | ClusterDataRequest::FetchBootstrapSnapshot
                        | ClusterDataRequest::ExportSchemaBundle { .. }
                        | ClusterDataRequest::MetadataVote { .. }
                        | ClusterDataRequest::MetadataLeadershipTransfer { .. }
                        | ClusterDataRequest::MetadataAppend { .. }
                        | ClusterDataRequest::MetadataReadProbe { .. }
                        | ClusterDataRequest::MetadataReadAcquire { .. }
                        | ClusterDataRequest::HostMetadataReadAcquire { .. }
                )
            {
                return Err(transport_error(
                    "native metadata control listener grants CONFIG/metadata endpoints only",
                ));
            }
            let provider = provider
                .upgrade()
                .ok_or_else(|| transport_error("actual native metadata controller owner ended"))?;
            let token =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline))
                    .child_with_deadline(Instant::now() + Duration::from_secs(5));
            match &request.request {
                ClusterDataRequest::RegisterMetadataLearner { node, now_ms } => {
                    if config.dev_localhost_plaintext {
                        return Err(transport_error(
                            "native registration requires pinned mutual TLS",
                        ));
                    }
                    crate::distribution_range_consensus::validate_native_json_size(
                        node,
                        32 * 1024,
                    )?;
                    let ingress = NativeMetadataRegistrationIngress::from_authenticated_envelope(
                        caller_node_id.clone(),
                        authenticated_caller
                            .as_ref()
                            .map(|p| p.member_incarnation()),
                        peer_certificate_sha256.ok_or_else(|| {
                            transport_error("native registration TLS leaf absent")
                        })?,
                        node.clone(),
                        *now_ms,
                        token,
                    )?;
                    return provider
                        .register(ingress)
                        .map(ClusterDataResponse::Topology);
                }
                ClusterDataRequest::ExportSchemaBundle {
                    range_id,
                    range_epoch,
                } => {
                    let peer = authenticated_caller.as_ref().ok_or_else(|| {
                        transport_error(
                            "native schema export requires registered authenticated caller",
                        )
                    })?;
                    return provider
                        .export_learner_schema(peer, *range_id, *range_epoch, &token)
                        .map(ClusterDataResponse::SchemaBundle);
                }
                ClusterDataRequest::FetchBootstrapSnapshot => {
                    // Only the actual immutable INITIAL DATA mode has this
                    // pre-service-latch routing producer. Existing CONFIG and
                    // registered receiver bootstrap keep their original path.
                    let snapshot = match initial_data {
                        Some(admission) => provider.bootstrap_initial_data(admission, &token),
                        None => match assigned_closed {
                            Some(admission)=>provider.bootstrap_data_owner(
                                &crate::distribution_native_host::NativeDataOwnerAdmission::Assigned(admission.clone()),&token),
                            None=>provider.bootstrap(&token),
                        },
                    };
                    return snapshot.map(ClusterDataResponse::BootstrapSnapshot);
                }
                _ => {}
            }
        }
        if let ClusterDataRequest::NativeInitialPreparation { request } = request.request {
            let provider = initial_preparation_provider
                .or(initial_birth_provider)
                .and_then(std::sync::Weak::upgrade)
                .ok_or_else(|| {
                    transport_error("actual initial preparation provider is not active")
                })?;
            let caller = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("initial preparation requires actual pinned TLS caller")
            })?;
            provider.require_initial_observer_identity(&topology.read_recursive())?;
            let cancellation =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline));
            return provider.initial_preparation_exchange(caller,request,&cancellation).map(|reply|match reply {
                crate::distribution_native_host::NativeInitialPreparationExchange::Accepted(value)=>ClusterDataResponse::NativeInitialPreparation(value),
                crate::distribution_native_host::NativeInitialPreparationExchange::ConfigurationData(value)=>ClusterDataResponse::NativeInitialConfigurationData(value),
            });
        }
        if let ClusterDataRequest::NativeInitialBirthOffer { request } = request.request {
            let provider = initial_birth_provider
                .and_then(std::sync::Weak::upgrade)
                .ok_or_else(|| {
                    transport_error("actual provisional factory provider is not active")
                })?;
            let caller = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("initial birth requires authenticated planned membership")
            })?;
            let cancellation =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline));
            return provider
                .observe_initial_birth(caller, request, &cancellation)
                .map(ClusterDataResponse::NativeInitialBirthOffer);
        }
        let native_store_mismatch =
            expected_enforced_store && local_writer_enforcement_version != 1;
        if native_store_mismatch
            && !matches!(
                &request.request,
                ClusterDataRequest::Ping
                    | ClusterDataRequest::NativeEventGet(_)
                    | ClusterDataRequest::ApplicationEvent(crate::ClusterEventRequest {
                        operation: crate::ClusterEventOperation::Get { .. },
                        ..
                    })
            )
        {
            return Err(transport_error(
                "registered enforced native member has another actual local store",
            ));
        }
        if let ClusterDataRequest::NativeRemoteImageSourceFrame { request } = request.request {
            let source = initial_data.ok_or_else(|| {
                transport_error(
                    "source image session requires its actual immutable INITIAL DATA owner",
                )
            })?;
            let target = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("source image frame requires actual authenticated target")
            })?;
            let parent =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline));
            let actual = source
                .observe_remote_image_source_frame(target, &request, &parent)
                .map(|actual| actual.into_reply())?;
            // Test-only hold of an ACTUAL authenticated Rows reply, after the
            // original handler released its session/engine guards. No reply,
            // authority or progress is invented by the transport fault.
            #[cfg(test)]
            native_image_response_stall::hold_actual_rows_reply(&actual, &parent)?;
            return Ok(ClusterDataResponse::NativeRemoteImageSourceFrame(actual));
        }
        if let ClusterDataRequest::NativeObserveRegisteredExportNew { request } = request.request {
            let target = registered_replica.ok_or_else(|| {
                transport_error("readonly export NEW requires actual immutable Registered target")
            })?;
            let peer = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("readonly export NEW requires authenticated donor")
            })?;
            let parent =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline));
            return target
                .observe_registered_export_new(peer, &request, &parent)
                .map(ClusterDataResponse::NativeObserveRegisteredExportNew);
        }
        if let ClusterDataRequest::NativeSourceExportRetirement { request } = request.request {
            let donor = initial_data.ok_or_else(|| {
                transport_error("export retirement requires original INITIAL donor")
            })?;
            let peer = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("export retirement requires authenticated original target")
            })?;
            let parent =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline));
            let reply = donor.retire_remote_source_export(peer, &request, &parent)?;
            #[cfg(test)]
            if donor.test_take_source_export_reply_loss() {
                suppress_actual_completion_reply.set(true);
            }
            return Ok(ClusterDataResponse::NativeSourceExportRetirement(reply));
        }
        if let ClusterDataRequest::NativeDecisionSourceProvenance { request } = request.request {
            let donor = initial_data.ok_or_else(|| {
                transport_error("decision provenance needs actual INITIAL original donor")
            })?;
            let peer = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("decision provenance needs authenticated participant")
            })?;
            let parent =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline));
            let actual = donor.observe_participant_decision_provenance(peer, &request, &parent)?;
            return Ok(ClusterDataResponse::NativeDecisionSourceProvenance(
                actual.into_reply(),
            ));
        }
        if let ClusterDataRequest::NativeSourceDiscovery { request } = request.request {
            let donor = initial_data.ok_or_else(|| {
                transport_error("source discovery requires actual INITIAL donor owner")
            })?;
            let peer = authenticated_caller
                .as_ref()
                .ok_or_else(|| transport_error("source discovery requires authenticated target"))?;
            let parent =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline));
            let actual = donor.discover_remote_image_source(peer, &request, &parent)?;
            #[cfg(test)]
            if donor.test_take_source_discovery_reply_loss() {
                suppress_actual_completion_reply.set(true);
            }
            return Ok(ClusterDataResponse::NativeSourceDiscovery(
                actual.into_reply(),
            ));
        }
        if let ClusterDataRequest::NativeRemoteOld { request } = request.request {
            let source = initial_data
                .ok_or_else(|| transport_error("remote OLD requires actual INITIAL DATA owner"))?;
            let peer = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("remote OLD requires actual authenticated caller")
            })?;
            let parent =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline));
            return source
                .observe_remote_old(peer, &request, &parent)
                .map(|actual| ClusterDataResponse::NativeRemoteOld(actual.into_reply()));
        }
        if let ClusterDataRequest::NativeRemoteNew { request } = request.request {
            let peer = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("remote NEW requires actual authenticated caller")
            })?;
            let parent = CancellationToken::new(
                Arc::new(AtomicBool::new(false)),
                Some(served_deadline(
                    request_deadline,
                    request.budget_ms,
                    Instant::now(),
                )),
            );
            let reply = if let Some(source) = initial_data {
                source.observe_remote_new(peer, &request, &parent)?
            } else if let Some(target) = registered_replica {
                target.observe_remote_new(peer, &request, &parent)?
            } else {
                return Err(transport_error(
                    "remote NEW requires original immutable INITIAL or Registered owner",
                ));
            };
            return Ok(ClusterDataResponse::NativeRemoteNew(reply));
        }
        if let ClusterDataRequest::NativeJointHandoffStep { request } = request.request {
            let peer = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("joint handoff step requires actual authenticated caller")
            })?;
            let parent = CancellationToken::new(
                Arc::new(AtomicBool::new(false)),
                Some(served_deadline(
                    request_deadline,
                    request.budget_ms,
                    Instant::now(),
                )),
            );
            // An original Registered receiver whose host became a DATA owner
            // and rebound this socket keeps serving its own bridge
            // observations and host commands, and nothing else.
            let continued = match (initial_data, assigned_closed) {
                (Some(joined), _) => joined.registered_bridge_receiver(),
                (None, Some(assigned)) => assigned.registered_bridge_receiver(),
                (None, None) => None,
            };
            if let Some(original) = continued {
                let reply =
                    native_handoff_step::repeat_busy_phase_observation(&request, &parent, || {
                        original.advance_joint_bridge_step_as_data_owner(peer, &request, &parent)
                    })?;
                return Ok(ClusterDataResponse::NativeJointHandoffStep(reply));
            }
            if let Some(survivor) = initial_data {
                // A surviving original member serves only the bridge steps of
                // a committed decision; it refuses the install operation.
                let reply =
                    native_handoff_step::repeat_busy_phase_observation(&request, &parent, || {
                        survivor.advance_joint_bridge_step(peer, &request, &parent)
                    })?;
                return Ok(ClusterDataResponse::NativeJointHandoffStep(reply));
            }
            let target = registered_replica.ok_or_else(|| {
                transport_error(
                    "joint handoff step requires its original immutable INITIAL or Registered owner",
                )
            })?;
            let reply =
                native_handoff_step::repeat_busy_phase_observation(&request, &parent, || {
                    target.advance_joint_handoff_step(peer, &request, &parent)
                })?;
            #[cfg(test)]
            if target.test_take_joint_handoff_step_reply_loss() {
                suppress_actual_completion_reply.set(true);
            }
            return Ok(ClusterDataResponse::NativeJointHandoffStep(reply));
        }
        if let ClusterDataRequest::NativeRangeMoveProbe {
            range_id,
            range_epoch,
        } = request.request
        {
            let peer = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("range move probe requires actual authenticated caller")
            })?;
            // Both admissions were proved live above; the probe is read-only.
            return native_range_move_probe::answer(
                peer,
                &local_node_id,
                topology,
                service,
                initial_data.is_some(),
                registered_replica.is_some(),
                range_id,
                range_epoch,
            )
            .map(ClusterDataResponse::NativeRangeMoveProbe);
        }
        if let ClusterDataRequest::HostMetadataReadAcquire { request } = request.request {
            let provider = metadata_read_provider
                .ok_or_else(|| transport_error("fresh host metadata provider is not active"))?;
            let caller = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("host metadata acquisition requires authenticated membership")
            })?;
            // Served for the caller's own (capped) budget: see `served_budget`.
            let cancellation = CancellationToken::new(
                Arc::new(AtomicBool::new(false)),
                Some(served_deadline(
                    request_deadline,
                    request.budget_ms,
                    Instant::now(),
                )),
            );
            return provider
                .acquire_host_metadata(caller, request, &cancellation)
                .map(ClusterDataResponse::HostMetadataReadAcquire);
        }
        // Correlated native Get and born-v2 legacy-syntax Get are intercepted
        // BEFORE schema/service/DB latches. HostMQ startup remains independent.
        let native_get = match &request.request {
            ClusterDataRequest::NativeEventGet(get) => Some(get.clone()),
            ClusterDataRequest::ApplicationEvent(event)
                if local_writer_enforcement_version == 1 || expected_enforced_store =>
            {
                if let crate::ClusterEventOperation::Get { namespace, key } = &event.operation {
                    Some(crate::distribution_native_read::NativeEventGetRequest {
                        version: 1,
                        mode:
                            crate::distribution_native_read::NativeEventReadMode::DeploymentDefault,
                        business_request_id: Uuid::now_v7(),
                        challenge: Uuid::now_v7(),
                        range_id: event.range_id,
                        range_epoch: event.range_epoch,
                        namespace: namespace.clone(),
                        key: key.clone(),
                        budget_ms: u64::try_from(
                            request_deadline
                                .saturating_duration_since(Instant::now())
                                .as_millis(),
                        )
                        .unwrap_or(5000)
                        .clamp(1, 5000),
                    })
                } else {
                    None
                }
            }
            _ => None,
        };
        if let Some(get) = native_get {
            use crate::distribution_native_read::{
                NativeEventGetReply, NativeEventGetResult, NativeEventGetUnavailableCode,
            };
            get.validate()?;
            if registered_replica.is_some() {
                return Ok(ClusterDataResponse::NativeEventGet(NativeEventGetReply::unavailable(
                    &get, NativeEventGetUnavailableCode::MissingDispatcher, None,
                    "registered replica-only receiver has no materialized DATA/Strong serving admission")));
            }
            if initial_data.is_some_and(|data| !data.application_published().unwrap_or(false)) {
                return Ok(ClusterDataResponse::NativeEventGet(
                    NativeEventGetReply::unavailable(
                        &get,
                        NativeEventGetUnavailableCode::MissingDispatcher,
                        None,
                        "initial DATA owner has not published actual leader readiness",
                    ),
                ));
            }
            if native_store_mismatch {
                return Ok(ClusterDataResponse::NativeEventGet(
                    NativeEventGetReply::unavailable(
                        &get,
                        NativeEventGetUnavailableCode::InvalidRequest,
                        None,
                        "registered enforced native member has another actual local store",
                    ),
                ));
            }
            if local_writer_enforcement_version == 0 {
                if get.mode == crate::distribution_native_read::NativeEventReadMode::Strong {
                    return Ok(ClusterDataResponse::NativeEventGet(
                        NativeEventGetReply::unavailable(
                            &get,
                            NativeEventGetUnavailableCode::LegacyUnsupported,
                            None,
                            "explicit Strong Get is unavailable on an unenforced legacy store",
                        ),
                    ));
                }
                if !topology
                    .read()
                    .nodes
                    .get(&caller_node_id)
                    .is_some_and(|node| {
                        node.lifecycle == ClusterNodeLifecycle::Active
                            && node.metadata_role == MetadataMemberRole::Voter
                    })
                {
                    return Err(transport_error(
                        "legacy application event callers must be active voting members",
                    ));
                }
                // Explicit ACTUAL born-v1 behavior, not a downgrade following
                // an unsupported protocol, failed Strong proof or missing slot.
                let legacy = dispatch_cluster_data_request(
                    service,
                    control_store,
                    metadata_consensus,
                    metadata_distribution_store,
                    topology,
                    &caller_node_id,
                    ClusterDataRequest::ApplicationEvent(get.legacy_request()),
                    Some(&local_open),
                )?;
                let ClusterDataResponse::ApplicationEvent(crate::ClusterEventResponse::Value {
                    value,
                }) = legacy
                else {
                    return Err(transport_error("legacy Get returned another operation"));
                };
                return Ok(ClusterDataResponse::NativeEventGet(
                    NativeEventGetReply::new(
                        &get,
                        NativeEventGetResult::LegacyValue {
                            value: value.into(),
                        },
                    ),
                ));
            }
            // Legacy application-event syntax is synthesized with DeploymentDefault
            // and keeps the connection deadline. Strong is served only after
            // the actual enforced-store and listener checks above.
            let now = Instant::now();
            let deadline = if now < request_deadline
                && get.mode == crate::distribution_native_read::NativeEventReadMode::Strong
            {
                served_deadline(request_deadline, get.budget_ms, now)
            } else {
                request_deadline
            };
            let token = CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(deadline));
            let reply=match recovery_runtime.and_then(|runtime|runtime.native_event_dispatcher()) {
                Some(dispatcher)=>dispatcher.dispatch(get.clone(),&token),
                None=>NativeEventGetReply::unavailable(&get,NativeEventGetUnavailableCode::MissingDispatcher,None,
                    "strong_point_read_unavailable: actual enforced host dispatcher is not installed"),
            };
            return Ok(ClusterDataResponse::NativeEventGet(reply));
        }
        if let ClusterDataRequest::MetadataReadAcquire { request } = request.request {
            let provider = metadata_read_provider.ok_or_else(|| {
                transport_error("fresh metadata read acquisition provider is not active")
            })?;
            let caller = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("metadata acquisition requires an authenticated member")
            })?;
            // Strong's first and final range metadata proofs each have a
            // finite request budget. Only the actual enforced metadata owner
            // can serve that budget beyond the generic listener deadline.
            let now = Instant::now();
            let deadline = if now < request_deadline
                && local_open
                    .native_destination_birth()
                    .is_some_and(|birth| birth.writer_enforcement_version() == 1)
            {
                served_deadline(request_deadline, request.budget_ms, now)
            } else {
                request_deadline
            };
            let cancellation =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(deadline));
            return provider
                .acquire(caller, request, &cancellation)
                .map(ClusterDataResponse::MetadataReadAcquire);
        }
        if let ClusterDataRequest::AcquireMetadataRecoveryRole { request } = request.request {
            let provider = metadata_read_provider.ok_or_else(|| {
                transport_error("fresh metadata recovery-role provider is not active")
            })?;
            let caller = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("recovery-role witness requires an authenticated recipient member")
            })?;
            let cancellation =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline));
            return provider
                .acquire_recovery_role(caller, request, &cancellation)
                .map(ClusterDataResponse::MetadataRecoveryRole);
        }
        if let ClusterDataRequest::MaterializeNativeCompleted { request } = request.request {
            let runtime = recovery_runtime.ok_or_else(|| {
                transport_error("completed native materialization receiver is not wired")
            })?;
            let original = initial_data.ok_or_else(|| {
                transport_error(
                    "completed native materialization requires actual retained INITIAL data owner",
                )
            })?;
            let caller = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("completed materialization requires authenticated current leader")
            })?;
            let token =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline));
            let actual =
                runtime.materialize_completed_native_command(original, caller, &request, &token)?;
            return Ok(ClusterDataResponse::NativeReady(actual.into_reply()));
        }
        if let ClusterDataRequest::RecertifyNativeOrigin { request } = request.request {
            let runtime = recovery_runtime.ok_or_else(|| {
                transport_error("bounded native recertification receiver is not wired")
            })?;
            let caller = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error(
                    "bounded native recertification requires authenticated current leader",
                )
            })?;
            let token =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline));
            return runtime
                .recertify_native_ordinary(caller, request, &token)
                .map(|actual| ClusterDataResponse::NativeRecertify(actual.into_reply()));
        }
        if let ClusterDataRequest::ApplyNativeOrigin { request } = request.request {
            let runtime = recovery_runtime
                .ok_or_else(|| transport_error("ordinary native receiver is not wired"))?;
            let caller = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("ordinary native Apply requires an authenticated member")
            })?;
            let token =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline));
            return runtime
                .apply_native_ordinary(caller, request, &token)
                .map(|actual| ClusterDataResponse::NativeReplica(actual.into_reply()));
        }
        if let ClusterDataRequest::ObserveNativeOrigin { request } = request.request {
            let runtime = recovery_runtime
                .ok_or_else(|| transport_error("ordinary native status receiver is not wired"))?;
            let caller = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("ordinary native status requires an authenticated member")
            })?;
            let token =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline));
            return runtime
                .observe_native_ordinary(caller, &request, &token)
                .map(|actual| ClusterDataResponse::NativeReplica(actual.into_reply()));
        }
        if let ClusterDataRequest::RecoveryEpochFence { request } = request.request {
            let runtime = recovery_runtime
                .ok_or_else(|| transport_error("native recovery runtime is not active"))?;
            let caller = authenticated_caller
                .as_ref()
                .ok_or_else(|| transport_error("recovery requires an authenticated member"))?;
            let token =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline));
            let observation = match registered_replica {
                Some(admission) => {
                    runtime.fence_registered_replica(admission, caller, &request, &token)
                }
                None => runtime.fence_epoch(caller, &request, &token),
            }?;
            #[cfg(test)]
            if runtime
                .test_suppress_actual_hot_fence_reply(observation.test_actual_reply_for_loss())
            {
                suppress_actual_completion_reply.set(true);
            }
            return Ok(ClusterDataResponse::RecoveryEpochFence(
                observation.into_reply(),
            ));
        }
        if let ClusterDataRequest::RecoveryFencedProbe { request } = request.request {
            let runtime = recovery_runtime
                .ok_or_else(|| transport_error("native recovery runtime is not active"))?;
            let caller = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("recovery observation requires authenticated voter")
            })?;
            let token =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline));
            return runtime
                .observe_history(caller, &request, &token)
                .map(|observation| {
                    ClusterDataResponse::RecoveryFencedProbe(observation.into_reply())
                });
        }
        if let ClusterDataRequest::RecoveryCertifyHistorical { request } = request.request {
            let runtime = recovery_runtime
                .ok_or_else(|| transport_error("native recovery runtime is not active"))?;
            let caller = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("historical certification requires an authenticated member")
            })?;
            let token =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline));
            return runtime
                .certify_historical(caller, &request, &token)
                .map(|observation| {
                    ClusterDataResponse::RecoveryFencedProbe(observation.into_reply())
                });
        }
        if let ClusterDataRequest::RecoveryCertifySparseHistorical { request } = request.request {
            let runtime = recovery_runtime
                .ok_or_else(|| transport_error("native recovery runtime is not active"))?;
            let caller = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("sparse certification requires an authenticated member")
            })?;
            let token =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline));
            return runtime
                .certify_sparse_historical(caller, &request, &token)
                .map(|observation| {
                    ClusterDataResponse::RecoveryFencedProbe(observation.into_reply())
                });
        }
        if let ClusterDataRequest::RecoveryApplyHistorical { request } = request.request {
            let runtime = recovery_runtime
                .ok_or_else(|| transport_error("native recovery runtime is not active"))?;
            let caller = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("historical Apply requires an authenticated member")
            })?;
            let token =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline));
            return runtime
                .apply_historical(caller, &request, &token)
                .map(|observation| {
                    ClusterDataResponse::RecoveryFencedProbe(observation.into_reply())
                });
        }
        if let ClusterDataRequest::PrepareNativeReady { request } = request.request {
            let runtime = recovery_runtime
                .ok_or_else(|| transport_error("native recovery runtime is not active"))?;
            let caller = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("native prepare requires an authenticated leader")
            })?;
            let token =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline));
            let observation = runtime.prepare_native_ready(caller, &request, &token)?;
            #[cfg(test)]
            if runtime.test_suppress_actual_hot_prepare_reply(observation.reply()) {
                suppress_actual_completion_reply.set(true);
            }
            return Ok(ClusterDataResponse::NativeReady(observation.into_reply()));
        }
        if let ClusterDataRequest::ObserveNativeReady { request } = request.request {
            let runtime = recovery_runtime
                .ok_or_else(|| transport_error("native recovery runtime is not active"))?;
            let caller = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("native-ready status requires an authenticated voter")
            })?;
            let token =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline));
            return runtime
                .observe_native_ready(caller, &request, &token)
                .map(|o| ClusterDataResponse::NativeReady(o.into_reply()));
        }
        if matches!(
            &request.request,
            ClusterDataRequest::ObserveNativeAbortCandidate { .. }
                | ClusterDataRequest::PromiseNativeAbort { .. }
                | ClusterDataRequest::ObserveNativeAbortPromise { .. }
                | ClusterDataRequest::ResolveNativeAbort { .. }
        ) {
            return native_abort::dispatch(
                request.request,
                recovery_runtime,
                authenticated_caller.as_ref(),
                request_deadline,
            );
        }
        if let ClusterDataRequest::CompleteNativeRecovery { request } = request.request {
            let runtime = recovery_runtime
                .ok_or_else(|| transport_error("native recovery runtime is not active"))?;
            let caller = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("native Complete requires an authenticated current leader")
            })?;
            let token =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline));
            let observation = runtime.complete_native_recovery(caller, &request, &token)?;
            #[cfg(test)]
            {
                runtime.test_wait_completion_reply(&token)?;
                observation.require_live()?;
                if runtime.test_suppress_actual_hot_completion_reply(observation.reply()) {
                    suppress_actual_completion_reply.set(true);
                }
            }
            return Ok(ClusterDataResponse::NativeCompletion(
                observation.into_reply(),
            ));
        }
        if let ClusterDataRequest::ActivateNativeRecovery { request } = request.request {
            let runtime = recovery_runtime
                .ok_or_else(|| transport_error("native activation runtime is not active"))?;
            let caller = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("native Activate requires an authenticated current leader")
            })?;
            let token =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline));
            return runtime
                .activate_native_recovery(caller, &request, &token)
                .map(|observation| {
                    ClusterDataResponse::NativeCompletion(observation.into_reply())
                });
        }
        if let ClusterDataRequest::ObserveCurrentNativeRange { request } = request.request {
            let dispatched = Instant::now();
            let result = (|| {
                let runtime = recovery_runtime.ok_or_else(|| {
                    transport_error("native read observation runtime is not active")
                })?;
                let caller = authenticated_caller.as_ref().ok_or_else(|| {
                    transport_error("native read observation requires authenticated peer")
                })?;
                let token = CancellationToken::new(
                    Arc::new(AtomicBool::new(false)),
                    Some(request_deadline),
                );
                runtime
                    .observe_current_native_range(caller, &request, &token)
                    .and_then(|o| o.into_reply())
                    .map(ClusterDataResponse::NativeRangeRead)
            })();
            if result.is_err() || dispatched.elapsed() >= Duration::from_millis(100) {
                crate::distribution_native_host::range_move_trace(dispatched, || {
                    format!(
                        "native read inbound dispatch node={} caller={} range={} epoch={} challenge={} budget_ms={} ok={} error={}",
                        local_node_id, caller_node_id, request.scope.range.id,
                        request.scope.range.epoch, request.challenge, request.budget_ms,
                        result.is_ok(), result.as_ref().err().map_or_else(String::new, |error| {
                            error.to_string().lines().next().unwrap_or_default().chars().take(140).collect()
                        }),
                    )
                });
            }
            return result;
        }
        if let ClusterDataRequest::ObserveNativeCompletion { request } = request.request {
            let runtime = recovery_runtime
                .ok_or_else(|| transport_error("native recovery runtime is not active"))?;
            let caller = authenticated_caller.as_ref().ok_or_else(|| {
                transport_error("native completion status requires an authenticated voter")
            })?;
            let token =
                CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(request_deadline));
            return runtime
                .observe_native_completion(caller, &request, &token)
                .map(|o| ClusterDataResponse::NativeCompletion(o.into_reply()));
        }
        let native_append_route = match &request.request {
            ClusterDataRequest::ApplicationEvent(event)
                if local_writer_enforcement_version == 1
                    && matches!(
                        &event.operation,
                        crate::ClusterEventOperation::Append { .. }
                    ) =>
            {
                Some((event.range_id, event.range_epoch))
            }
            _ => None,
        };
        let dispatch = || {
            dispatch_cluster_data_request(
                service,
                control_store,
                metadata_consensus,
                metadata_distribution_store,
                topology,
                &caller_node_id,
                request.request,
                Some(&local_open),
            )
        };
        if let Some((range, epoch)) = native_append_route {
            crate::distribution_events::append_trace::observe(
                &caller_node_id,
                request_id,
                range,
                epoch,
                dispatch,
            )
        } else {
            dispatch()
        }
    })();
    #[cfg(test)]
    if suppress_actual_completion_reply.get() {
        // Actual producer succeeded; close this actual connection without any
        // response frame. This is reply loss, not a fabricated remote error.
        return Ok(());
    }
    let response = ClusterDataResponseEnvelope {
        actual_native_source: local_open.native_destination_birth().cloned(),
        protocol_version: CLUSTER_DATA_PROTOCOL_VERSION,
        cluster_id: local_cluster_id,
        source_node_id: local_node_id,
        request_id,
        response: response.map_err(|error| ClusterDataRemoteError {
            code: "cluster_data_operation_failed".to_string(),
            message: error.to_string(),
        }),
    };
    send_json_frame(stream, &response, config.max_frame_bytes)
}

fn authorize_cluster_data_caller(
    caller_node_id: &ClusterNodeId,
    caller: Option<&ClusterNode>,
    request: &ClusterDataRequest,
    peer_certificate_sha256: Option<&str>,
    dev_localhost_plaintext: bool,
) -> Result<()> {
    let self_registration = matches!(
        request,
        ClusterDataRequest::RegisterMetadataLearner { node, .. }
            if node.id == *caller_node_id
    );
    let bootstrap_fetch = matches!(request, ClusterDataRequest::FetchBootstrapSnapshot);
    if caller.is_none() && !self_registration && !bootstrap_fetch {
        return Err(transport_error("cluster data caller is not a member"));
    }
    if matches!(request, ClusterDataRequest::NativeEventGet(_))
        && !caller.is_some_and(|node| node.lifecycle == ClusterNodeLifecycle::Active)
    {
        return Err(transport_error(
            "typed read caller must be an active registered member",
        ));
    }
    if matches!(request, ClusterDataRequest::ApplicationEvent(_))
        && !caller.is_some_and(|node| {
            node.lifecycle == ClusterNodeLifecycle::Active
                && node.metadata_role == MetadataMemberRole::Voter
        })
    {
        return Err(transport_error(
            "application event callers must be active voting members",
        ));
    }
    if caller.is_some_and(|caller| caller.lifecycle == ClusterNodeLifecycle::Decommissioned) {
        return Err(transport_error(
            "decommissioned cluster data caller is fenced",
        ));
    }

    if let Some(caller) = caller.filter(|caller| caller.tls_certificate_sha256.is_some()) {
        let presented = peer_certificate_sha256.ok_or_else(|| {
            transport_error(format!(
                "cluster data caller {caller_node_id} supplied no TLS certificate"
            ))
        })?;
        if !caller.accepts_tls_certificate_sha256(presented) {
            return Err(transport_error(format!(
                "cluster data caller {caller_node_id} TLS certificate fingerprint does not match membership"
            )));
        }
        match request {
            ClusterDataRequest::Heartbeat {
                tls_certificate_sha256,
                ..
            } if tls_certificate_sha256.as_deref() != Some(presented) => {
                return Err(transport_error(
                    "heartbeat TLS fingerprint does not match the presented certificate",
                ));
            }
            ClusterDataRequest::StageTlsCertificateRotation { node_id, .. }
                if node_id != caller_node_id
                    || caller.tls_certificate_sha256.as_deref() != Some(presented) =>
            {
                return Err(transport_error(
                    "TLS certificate rotation must be staged by the node's active certificate",
                ));
            }
            ClusterDataRequest::AbortTlsCertificateRotation { node_id, .. }
                if node_id != caller_node_id =>
            {
                return Err(transport_error(
                    "TLS certificate rotation abort identity does not match the caller",
                ));
            }
            _ => {}
        }
        return Ok(());
    }
    if dev_localhost_plaintext {
        return Ok(());
    }

    if caller.is_none() && self_registration {
        let declared = match request {
            ClusterDataRequest::RegisterMetadataLearner { node, .. } => {
                if node.pending_tls_certificate_sha256.is_some() {
                    return Err(transport_error(
                        "bootstrap learner cannot pre-stage a TLS certificate rotation",
                    ));
                }
                node.tls_certificate_sha256.as_deref()
            }
            _ => None,
        };
        if declared.is_none() || declared != peer_certificate_sha256 {
            return Err(transport_error(
                "bootstrap learner identity is not bound to the presented TLS certificate",
            ));
        }
        return Ok(());
    }
    if caller.is_none() && bootstrap_fetch {
        // Any cluster-CA-authenticated peer may obtain the bounded bootstrap
        // view. It cannot mutate metadata until self-registration binds its
        // exact leaf certificate to its requested node ID.
        return Ok(());
    }

    let declared = match request {
        ClusterDataRequest::Heartbeat {
            tls_certificate_sha256,
            ..
        } => tls_certificate_sha256.as_deref(),
        _ => None,
    };
    if declared.is_some() && declared == peer_certificate_sha256 {
        // Backward-compatible migration for a member written before
        // certificate fingerprints existed. The heartbeat is the only RPC it
        // may issue until the binding is quorum committed and published.
        return Ok(());
    }
    Err(transport_error(format!(
        "cluster data caller {caller_node_id} must bind its presented TLS certificate by heartbeat before issuing cluster RPCs"
    )))
}

fn require_local_schema_compatibility(
    service: &Mutex<ClusterDataNodeService>,
    published_topology: &RwLock<ClusterTopology>,
    range_id: RangeId,
) -> Result<()> {
    let (required, pending_target, advertised, advertised_pending, bootstrap_claim, node_id) = {
        let topology = published_topology.read_recursive();
        let range = topology
            .range_by_id(range_id)
            .ok_or_else(|| transport_error(format!("unknown range {range_id}")))?;
        let Some(required) = range.required_schema_sha256(&topology.nodes) else {
            // A topology produced by an older binary has no schema label. It
            // remains readable during a rolling upgrade, but the application
            // host does not open strict write admission until it advertises a
            // local fingerprint.
            return Ok(());
        };
        let node_id = service.lock().node_id().clone();
        crate::distribution_events::append_trace::checkpoint("schema_identity_latch");
        let pending_target = topology
            .nodes
            .get(&range.leader)
            .and_then(|node| node.labels.get(SCHEMA_COMPATIBILITY_TARGET_NODE_LABEL))
            .cloned();
        let advertised = topology
            .nodes
            .get(&node_id)
            .and_then(|node| node.labels.get(SCHEMA_COMPATIBILITY_NODE_LABEL))
            .cloned();
        let advertised_pending = topology
            .nodes
            .get(&node_id)
            .and_then(|node| node.labels.get(SCHEMA_COMPATIBILITY_TARGET_NODE_LABEL))
            .cloned();
        let bootstrap_claim = topology.nodes.get(&node_id).is_some_and(|node| {
            node.labels
                .get(SCHEMA_BOOTSTRAP_NODE_LABEL)
                .is_some_and(|value| value == "true")
        });
        (
            required.to_string(),
            pending_target,
            advertised,
            advertised_pending,
            bootstrap_claim,
            node_id,
        )
    };
    if advertised.as_deref() != Some(required.as_str()) && !bootstrap_claim {
        return Err(transport_error(format!(
            "range {range_id} schema fence rejected node {node_id}: required {required}, advertised {}",
            advertised.as_deref().unwrap_or("missing")
        )));
    }
    if advertised_pending != pending_target {
        return Err(transport_error(format!(
            "range {range_id} schema fence rejected node {node_id}: pending target advertisement differs from the leader"
        )));
    }
    let service = service.lock();
    crate::distribution_events::append_trace::checkpoint("schema_policy_latch");
    if !service.schema_compatibility_allows(&required, pending_target.as_deref()) {
        return Err(transport_error(format!(
            "range {range_id} schema fence rejected node {node_id}: required active {required}, pending {}, local verified {}",
            pending_target.as_deref().unwrap_or("none"),
            service
                .verified_schema_compatibility_sha256()
                .as_deref()
                .unwrap_or("stale or missing")
        )));
    }
    Ok(())
}

fn require_schema_activation_authority(
    topology: &ClusterTopology,
    voters: &BTreeSet<ClusterNodeId>,
    base_fingerprint_sha256: &str,
    target_fingerprint_sha256: &str,
) -> Result<()> {
    let strict_target = voters.iter().all(|voter| {
        topology.nodes.get(voter).is_some_and(|node| {
            node.lifecycle == ClusterNodeLifecycle::Active
                && node.metadata_role == MetadataMemberRole::Voter
                && node
                    .labels
                    .get(SCHEMA_COMPATIBILITY_NODE_LABEL)
                    .map(String::as_str)
                    == Some(target_fingerprint_sha256)
                && !node
                    .labels
                    .contains_key(SCHEMA_COMPATIBILITY_TARGET_NODE_LABEL)
        })
    });
    let additive_window = base_fingerprint_sha256 != target_fingerprint_sha256
        && voters.iter().all(|voter| {
            topology.nodes.get(voter).is_some_and(|node| {
                node.lifecycle == ClusterNodeLifecycle::Active
                    && node.metadata_role == MetadataMemberRole::Voter
                    && node
                        .labels
                        .get(SCHEMA_COMPATIBILITY_NODE_LABEL)
                        .map(String::as_str)
                        == Some(base_fingerprint_sha256)
                    && node
                        .labels
                        .get(SCHEMA_COMPATIBILITY_TARGET_NODE_LABEL)
                        .map(String::as_str)
                        == Some(target_fingerprint_sha256)
            })
        });
    if strict_target || additive_window {
        return Ok(());
    }
    Err(transport_error(
        "cluster schema activation voters do not share the exact committed strict fence or additive compatibility window",
    ))
}

/// Fence a relocation data-plane RPC on the authenticated caller.
///
/// Every range-write RPC is leader-fenced through `validate_range_write`, but
/// the relocation data plane — PrepareLearner, ExportSnapshot, ApplySnapshot,
/// LearnerWatermark, ExportCatchUp, ApplyCatchUp, CleanupSource,
/// CompleteRelocation — reached the service with no caller at all. The
/// service's own `ensure_target` / `ensure_snapshot_source` checks validate the
/// LOCAL node's role in the relocation, never the SENDER's, and every field of
/// a `RangeRelocation` is gossiped topology that any member can replay. So any
/// authenticated member holding a valid certificate could drive forged
/// snapshot and catch-up batches into a live relocation's target, where they
/// are persisted through `bypass_commit_admission` + `write_upserts_unchecked`.
///
/// Relocation is driven from the SOURCE SIDE: `TransportClusterRelocationDriver`
/// runs as the coordinating actor and issues every arm — including the ones
/// handled on the target — so the authenticated caller is always the range
/// leader (which `snapshot_source` resolves to) or the relocation's recorded
/// source. The target is therefore never a legitimate caller, and admitting it
/// would leave a compromised learner able to pull the source's range out
/// through ExportSnapshot / ExportCatchUp, or destroy data on it through
/// CleanupSource.
fn validate_relocation_source_caller(
    caller_node_id: &ClusterNodeId,
    relocation: &RangeRelocation,
    range: Option<&RangeDescriptor>,
) -> Result<()> {
    if relocation.source.as_ref() == Some(caller_node_id)
        || range.is_some_and(|range| range.leader == *caller_node_id)
    {
        return Ok(());
    }
    Err(transport_error(format!(
        "relocation caller {caller_node_id} is not the source of relocation {}",
        relocation.id
    )))
}

/// Authorize the node driving a committed relocation.
///
/// The ordinary controller is the relocation source/range leader. Metadata
/// leadership is independent from range leadership, however, and the
/// quorum-elected metadata leader owns the cluster supervisor. Refusing that
/// leader wedges every relocation whenever those two legitimate authorities
/// live on different nodes. Conversely, accepting any authenticated member
/// would restore the learner-forgery vulnerability this fence was introduced
/// to close.
///
/// A non-source caller is therefore accepted only when it is the current
/// quorum leader and the request is an exact member of the topology generation
/// committed by that consensus state. A stale leader, an uncommitted staged
/// relocation, or a forged range descriptor remains fail-closed.
fn validate_relocation_controller_caller(
    caller_node_id: &ClusterNodeId,
    relocation: &RangeRelocation,
    range: Option<&RangeDescriptor>,
    metadata_consensus: Option<&Arc<Mutex<MetadataConsensusStore>>>,
    published_topology: &RwLock<ClusterTopology>,
) -> Result<()> {
    if validate_relocation_source_caller(caller_node_id, relocation, range).is_ok() {
        return Ok(());
    }

    let consensus = metadata_consensus.ok_or_else(|| {
        transport_error(format!(
            "relocation caller {caller_node_id} is neither its source nor an authenticated metadata controller"
        ))
    })?;
    let status = consensus.lock().status();
    if status.leader_id.as_ref() != Some(caller_node_id) || !status.voters.contains(caller_node_id)
    {
        return Err(transport_error(format!(
            "relocation caller {caller_node_id} is not the current metadata leader {:?}",
            status.leader_id
        )));
    }

    let topology = published_topology.read_recursive();
    if status.topology_generation != topology.generation {
        return Err(transport_error(format!(
            "metadata leader {caller_node_id} has consensus topology generation {}, but the data plane has published generation {}",
            status.topology_generation, topology.generation
        )));
    }
    let controller = topology.nodes.get(caller_node_id).ok_or_else(|| {
        transport_error(format!(
            "metadata leader {caller_node_id} is absent from the committed topology"
        ))
    })?;
    if controller.lifecycle != ClusterNodeLifecycle::Active
        || controller.metadata_role != MetadataMemberRole::Voter
    {
        return Err(transport_error(format!(
            "metadata leader {caller_node_id} is not an active metadata voter"
        )));
    }
    let committed_relocation = topology.relocations.get(&relocation.id);
    let exact_committed_request = committed_relocation == Some(relocation);
    let exact_committed_retry = committed_relocation.is_some_and(|committed| {
        let Some(resume_phase) = committed
            .resume_phase
            .filter(|_| committed.phase == crate::distribution::RelocationPhase::Failed)
        else {
            return false;
        };
        let mut authorized_retry = committed.clone();
        authorized_retry.phase = resume_phase;
        authorized_retry.resume_phase = None;
        authorized_retry.last_error = None;
        // Retrying is staged with the current controller timestamp. It is the
        // only field not derived byte-for-byte from the committed failure.
        authorized_retry.updated_at_ms = relocation.updated_at_ms;
        authorized_retry == *relocation
    });
    if !exact_committed_request && !exact_committed_retry {
        return Err(transport_error(format!(
            "metadata leader {caller_node_id} requested relocation {} outside the exact committed topology",
            relocation.id
        )));
    }
    if let Some(range) = range {
        if topology.range_by_id(range.id) != Some(range) {
            return Err(transport_error(format!(
                "metadata leader {caller_node_id} requested a forged or stale descriptor for range {}",
                range.id
            )));
        }
    }
    Ok(())
}

fn dispatch_cluster_data_request(
    service: &Mutex<ClusterDataNodeService>,
    control_store: Option<&Arc<Mutex<DistributionStore>>>,
    metadata_consensus: Option<&Arc<Mutex<MetadataConsensusStore>>>,
    metadata_distribution_store: Option<&Arc<Mutex<DistributionStore>>>,
    published_topology: &RwLock<ClusterTopology>,
    caller_node_id: &ClusterNodeId,
    request: ClusterDataRequest,
    listener_database: Option<&ClusterServiceOpenGuard>,
) -> Result<ClusterDataResponse> {
    if let Some(range_id) = request.range_id_for_schema_fence() {
        require_local_schema_compatibility(service, published_topology, range_id)?;
        crate::distribution_events::append_trace::checkpoint("schema_fence");
    }
    match request {
        ClusterDataRequest::Ping => Ok(ClusterDataResponse::Pong),
        ClusterDataRequest::NativeRemoteImageSourceFrame { .. } => Err(transport_error(
            "source image frames require their actual before-latch owner",
        )),
        ClusterDataRequest::NativeObserveRegisteredExportNew { .. }
        | ClusterDataRequest::NativeSourceExportRetirement { .. } => Err(transport_error(
            "export retirement requires its actual before-latch owner",
        )),
        ClusterDataRequest::NativeDecisionSourceProvenance { .. } => Err(transport_error(
            "decision provenance requires original before-latch source owner",
        )),
        ClusterDataRequest::NativeSourceDiscovery { .. } => Err(transport_error(
            "source discovery requires actual before-latch donor owner",
        )),
        ClusterDataRequest::NativeRemoteOld { .. } => Err(transport_error(
            "native OLD requires its actual before-latch owner",
        )),
        ClusterDataRequest::NativeRemoteNew { .. } => Err(transport_error(
            "native NEW requires its actual before-latch owner",
        )),
        ClusterDataRequest::NativeJointHandoffStep { .. } => Err(transport_error(
            "joint handoff step requires its actual before-latch owner",
        )),
        ClusterDataRequest::NativeRangeMoveProbe { .. } => Err(transport_error(
            "range move probe requires its actual before-latch owner",
        )),
        ClusterDataRequest::NativeEventGet(_) => Err(transport_error(
            "typed Get requires the before-latch dispatcher",
        )),
        ClusterDataRequest::ApplicationEvent(request) => {
            request.operation.validate()?;
            let (local_node, db, actual_open) = {
                let service = service.lock();
                (
                    service.node_id().clone(),
                    service.database(),
                    service.listener_open_guard(),
                )
            };
            crate::distribution_events::append_trace::checkpoint("service_latch");
            let range = {
                let topology = published_topology.read_recursive();
                topology
                    .range_by_id(request.range_id)
                    .filter(|range| {
                        range.epoch == request.range_epoch && range.leader == local_node
                    })
                    .cloned()
                    .ok_or_else(|| {
                        transport_error("event route is stale or this node is not its leader")
                    })?
            };
            crate::distribution_events::append_trace::checkpoint("route");
            // Test span owns no DB/service guard and is declared BEFORE the
            // actual DB borrow so its Drop observes normal APP cleanup exit.
            #[cfg(test)]
            let native_fault_span = db
                .read()
                .test_begin_native_origin_app_span(range.id, &request.operation);
            let database = db.read();
            crate::distribution_events::append_trace::checkpoint("db_latch");
            actual_open.require_database(&database)?;
            let result = crate::distribution_events::execute_cluster_event(
                &database,
                &range,
                request.operation,
            );
            crate::distribution_events::append_trace::checkpoint("transaction");
            #[cfg(test)]
            if let Some(span) = &native_fault_span {
                span.note_result(&result);
            }
            Ok(ClusterDataResponse::ApplicationEvent(result?))
        }
        ClusterDataRequest::ExportSchemaBundle {
            range_id,
            range_epoch,
        } => {
            let topology = published_topology.read_recursive();
            let range = topology
                .range_by_id(range_id)
                .filter(|range| range.epoch == range_epoch)
                .ok_or_else(|| {
                    transport_error(format!(
                        "unknown or stale range {range_id} epoch {range_epoch}"
                    ))
                })?;
            let local_node = service.lock().node_id().clone();
            if range.leader != local_node {
                return Err(transport_error(format!(
                    "node {local_node} is not schema authority for {range_id} epoch {range_epoch}"
                )));
            }
            drop(topology);
            let (db, actual_open) = {
                let service = service.lock();
                (service.database(), service.listener_open_guard())
            };
            let database = db.read();
            actual_open.require_database(&database)?;
            let bundle = database.cluster_schema_bundle()?;
            Ok(ClusterDataResponse::SchemaBundle(bundle))
        }
        ClusterDataRequest::InstallSchemaBundle {
            relocation,
            range,
            bundle,
        } => {
            {
                let topology = published_topology.read_recursive();
                let current = topology
                    .range_by_id(range.id)
                    .filter(|current| current.epoch == range.epoch)
                    .ok_or_else(|| {
                        transport_error(format!(
                            "schema bootstrap range {} epoch {} is stale",
                            range.id, range.epoch
                        ))
                    })?;
                let allocated_target = current.replicas.iter().any(|replica| {
                    replica.id == relocation.target_replica_id
                        && replica.node_id == relocation.target
                        && replica.role == crate::distribution::RangeReplicaRole::Learner
                });
                if relocation.range_id != current.id
                    || relocation.learner_epoch != current.epoch
                    || !allocated_target
                {
                    return Err(transport_error(format!(
                        "schema bootstrap relocation {} has no authoritative learner allocation",
                        relocation.id
                    )));
                }
                let required =
                    current
                        .required_schema_sha256(&topology.nodes)
                        .ok_or_else(|| {
                            transport_error(format!(
                                "schema bootstrap range {} has no leader fingerprint",
                                range.id
                            ))
                        })?;
                if bundle.fingerprint.sha256 != required {
                    return Err(transport_error(format!(
                        "schema bootstrap bundle {} does not match range {} leader fingerprint {required}",
                        bundle.fingerprint.sha256, range.id
                    )));
                }
            }
            service
                .lock()
                .install_schema_bundle(&relocation, &range, &bundle)?;
            Ok(ClusterDataResponse::Ack)
        }
        ClusterDataRequest::StageSignedSchemaBundle { signed_bundle } => {
            let consensus = metadata_consensus.ok_or_else(|| {
                transport_error(
                    "signed cluster schema staging requires local metadata consensus authority",
                )
            })?;
            let status = consensus.lock().status();
            if status.leader_id.as_ref() != Some(caller_node_id) {
                return Err(transport_error(format!(
                    "signed cluster schema staging caller {caller_node_id} is not metadata leader {:?}",
                    status.leader_id
                )));
            }
            let local_node_id = service.lock().node_id().clone();
            let topology = published_topology.read_recursive();
            let local_node = topology.nodes.get(&local_node_id).ok_or_else(|| {
                transport_error("cluster schema staging destination is not a member")
            })?;
            if local_node.lifecycle != ClusterNodeLifecycle::Active
                || local_node.metadata_role != MetadataMemberRole::Voter
            {
                return Err(transport_error(format!(
                    "cluster schema staging destination {local_node_id} is not an active voter"
                )));
            }
            drop(topology);
            let receipt = service.lock().stage_signed_schema_bundle(
                signed_bundle.clone(),
                crate::distribution::unix_time_ms(),
            )?;
            receipt.validate_for(&signed_bundle)?;
            Ok(ClusterDataResponse::SchemaStage(receipt))
        }
        ClusterDataRequest::AdvanceSignedSchemaActivation {
            rollout_id,
            stage_id,
            base_fingerprint_sha256,
            target_fingerprint_sha256,
        } => {
            let consensus = metadata_consensus.ok_or_else(|| {
                transport_error(
                    "signed cluster schema activation requires local metadata consensus authority",
                )
            })?;
            let status = consensus.lock().status();
            if status.leader_id.as_ref() != Some(caller_node_id) {
                return Err(transport_error(format!(
                    "signed cluster schema activation caller {caller_node_id} is not metadata leader {:?}",
                    status.leader_id
                )));
            }
            let local_node_id = service.lock().node_id().clone();
            let topology = published_topology.read_recursive();
            let consensus_voters = status.voters.iter().cloned().collect::<BTreeSet<_>>();
            if status.topology_generation != topology.generation
                || consensus_voters != topology.metadata_voters()
            {
                return Err(transport_error(
                    "signed cluster schema activation requires the exact committed voter topology",
                ));
            }
            require_schema_activation_authority(
                &topology,
                &consensus_voters,
                &base_fingerprint_sha256,
                &target_fingerprint_sha256,
            )?;
            if !consensus_voters.contains(&local_node_id) {
                return Err(transport_error(format!(
                    "cluster schema activation destination {local_node_id} is not a voter"
                )));
            }
            drop(topology);
            let receipt = service.lock().advance_signed_schema_activation(
                rollout_id,
                stage_id,
                &target_fingerprint_sha256,
                crate::distribution::unix_time_ms(),
            )?;
            Ok(ClusterDataResponse::SchemaActivation(receipt))
        }
        ClusterDataRequest::FinalizeSignedSchemaActivation { activation } => {
            let consensus = metadata_consensus.ok_or_else(|| {
                transport_error(
                    "signed cluster schema finalization requires local metadata consensus authority",
                )
            })?;
            let status = consensus.lock().status();
            if status.leader_id.as_ref() != Some(caller_node_id) {
                return Err(transport_error(format!(
                    "signed cluster schema finalization caller {caller_node_id} is not metadata leader {:?}",
                    status.leader_id
                )));
            }
            let local_node_id = service.lock().node_id().clone();
            let topology = published_topology.read_recursive();
            let consensus_voters = status.voters.iter().cloned().collect::<BTreeSet<_>>();
            if status.topology_generation != topology.generation
                || consensus_voters != topology.metadata_voters()
            {
                return Err(transport_error(
                    "signed cluster schema finalization requires the exact committed voter topology",
                ));
            }
            for voter in &consensus_voters {
                let node = topology.nodes.get(voter).ok_or_else(|| {
                    transport_error(format!(
                        "cluster schema finalization voter {voter} is absent"
                    ))
                })?;
                if node.lifecycle != ClusterNodeLifecycle::Active
                    || node.metadata_role != MetadataMemberRole::Voter
                    || node.labels.get(SCHEMA_COMPATIBILITY_NODE_LABEL)
                        != Some(&activation.target_fingerprint_sha256)
                    || node
                        .labels
                        .contains_key(SCHEMA_COMPATIBILITY_TARGET_NODE_LABEL)
                {
                    return Err(transport_error(format!(
                        "cluster schema finalization voter {voter} is not fenced at the completed target"
                    )));
                }
            }
            if !consensus_voters.contains(&local_node_id) {
                return Err(transport_error(format!(
                    "cluster schema finalization destination {local_node_id} is not a voter"
                )));
            }
            drop(topology);
            let receipt = service.lock().finalize_signed_schema_activation(
                activation,
                crate::distribution::unix_time_ms(),
            )?;
            Ok(ClusterDataResponse::SchemaFinalization(receipt))
        }
        ClusterDataRequest::PrepareLearner { relocation } => {
            validate_relocation_controller_caller(
                caller_node_id,
                &relocation,
                None,
                metadata_consensus,
                published_topology,
            )?;
            service.lock().prepare_learner(&relocation)?;
            Ok(ClusterDataResponse::Ack)
        }
        ClusterDataRequest::ExportSnapshot {
            relocation,
            range,
            options,
        } => Ok(ClusterDataResponse::SnapshotStep({
            validate_relocation_controller_caller(
                caller_node_id,
                &relocation,
                Some(&range),
                metadata_consensus,
                published_topology,
            )?;
            service
                .lock()
                .export_snapshot_step(&relocation, &range, &options)?
        })),
        ClusterDataRequest::ApplySnapshot {
            relocation,
            range,
            step,
        } => Ok(ClusterDataResponse::SnapshotProgress({
            validate_relocation_controller_caller(
                caller_node_id,
                &relocation,
                Some(&range),
                metadata_consensus,
                published_topology,
            )?;
            service
                .lock()
                .apply_snapshot_step(&relocation, &range, &step)?
        })),
        ClusterDataRequest::LearnerWatermark { relocation } => {
            validate_relocation_controller_caller(
                caller_node_id,
                &relocation,
                None,
                metadata_consensus,
                published_topology,
            )?;
            Ok(ClusterDataResponse::LearnerWatermark(
                service
                    .lock()
                    .learner_durable_commit_sequence(&relocation)?,
            ))
        }
        ClusterDataRequest::ExportCatchUp {
            relocation,
            range,
            durable_commit_sequence,
            max_commit_frames,
        } => Ok(ClusterDataResponse::CatchUpBatch({
            if published_topology.read_recursive().range_by_id(range.id) != Some(&range) {
                return Err(transport_error(
                    "catch-up export descriptor is stale or forged",
                ));
            }
            // Metadata leadership and data ownership can live on different
            // nodes. A non-replica controller must carry the exact committed
            // relocation proof, just like snapshot/apply/cleanup requests.
            if let Some(relocation) = relocation {
                validate_relocation_controller_caller(
                    caller_node_id,
                    &relocation,
                    Some(&range),
                    metadata_consensus,
                    published_topology,
                )?;
            } else if !range
                .replicas
                .iter()
                .any(|replica| replica.node_id == *caller_node_id)
                && range.leader != *caller_node_id
            {
                return Err(transport_error(format!(
                    "catch-up export caller {caller_node_id} is not a replica of {}",
                    range.id
                )));
            }
            service
                .lock()
                .export_catch_up(&range, durable_commit_sequence, max_commit_frames)?
        })),
        ClusterDataRequest::ApplyCatchUp {
            relocation,
            range,
            batch,
        } => Ok(ClusterDataResponse::CatchUpProgress({
            validate_relocation_controller_caller(
                caller_node_id,
                &relocation,
                Some(&range),
                metadata_consensus,
                published_topology,
            )?;
            service.lock().apply_catch_up(&relocation, &range, &batch)?
        })),
        ClusterDataRequest::CleanupSource {
            relocation,
            range,
            resume_after_key,
            max_records,
        } => Ok(ClusterDataResponse::CleanupProgress({
            validate_relocation_controller_caller(
                caller_node_id,
                &relocation,
                Some(&range),
                metadata_consensus,
                published_topology,
            )?;
            service.lock().cleanup_source_step(
                &relocation,
                &range,
                resume_after_key.as_deref(),
                max_records,
            )?
        })),
        ClusterDataRequest::CompleteRelocation { relocation } => {
            validate_relocation_controller_caller(
                caller_node_id,
                &relocation,
                None,
                metadata_consensus,
                published_topology,
            )?;
            service.lock().complete_relocation(&relocation)?;
            Ok(ClusterDataResponse::Ack)
        }
        ClusterDataRequest::PrepareRangeWrite { command } => {
            let range = published_topology
                .read()
                .range_by_id(command.range_id)
                .cloned()
                .ok_or_else(|| transport_error(format!("unknown range {}", command.range_id)))?;
            Ok(ClusterDataResponse::RangeWrite(
                service
                    .lock()
                    .prepare_range_write(&range, caller_node_id, command)?,
            ))
        }
        ClusterDataRequest::CommitRangeWrite { command } => {
            let range = published_topology
                .read()
                .range_by_id(command.range_id)
                .cloned()
                .ok_or_else(|| transport_error(format!("unknown range {}", command.range_id)))?;
            Ok(ClusterDataResponse::RangeWrite(
                service
                    .lock()
                    .commit_range_write(&range, caller_node_id, &command)?,
            ))
        }
        ClusterDataRequest::CertifyRangeWrite { command } => {
            let range = published_topology
                .read()
                .range_by_id(command.range_id)
                .cloned()
                .ok_or_else(|| transport_error(format!("unknown range {}", command.range_id)))?;
            Ok(ClusterDataResponse::RangeWrite(
                service
                    .lock()
                    .certify_range_write(&range, caller_node_id, &command)?,
            ))
        }
        ClusterDataRequest::ApplyNativeOrigin { .. }
        | ClusterDataRequest::RecertifyNativeOrigin { .. }
        | ClusterDataRequest::MaterializeNativeCompleted { .. }
        | ClusterDataRequest::ObserveNativeOrigin { .. } => Err(transport_error(
            "ordinary native requests require the fresh-role receiver",
        )),
        ClusterDataRequest::ApplyRangeWrite { command } => {
            let range = published_topology
                .read()
                .range_by_id(command.range_id)
                .cloned()
                .ok_or_else(|| transport_error(format!("unknown range {}", command.range_id)))?;
            Ok(ClusterDataResponse::RangeWrite(
                service
                    .lock()
                    .apply_certified_range_write(&range, caller_node_id, &command)?,
            ))
        }
        ClusterDataRequest::AbortRangeWrite { command } => {
            let range = published_topology
                .read()
                .range_by_id(command.range_id)
                .cloned()
                .ok_or_else(|| transport_error(format!("unknown range {}", command.range_id)))?;
            Ok(ClusterDataResponse::RangeWrite(
                service
                    .lock()
                    .abort_range_write(&range, caller_node_id, &command)?,
            ))
        }
        ClusterDataRequest::InstallRangeBackupFence {
            plan_id,
            range_id,
            range_epoch,
            installed_at_ms,
            expires_at_ms,
        } => {
            let range = published_topology
                .read()
                .range_by_id(range_id)
                .filter(|range| range.epoch == range_epoch)
                .cloned()
                .ok_or_else(|| {
                    transport_error(format!(
                        "unknown or stale range {range_id} epoch {range_epoch}"
                    ))
                })?;
            Ok(ClusterDataResponse::RangeWriteProgress(
                service.lock().install_range_backup_fence(
                    &range,
                    caller_node_id,
                    plan_id,
                    installed_at_ms,
                    expires_at_ms,
                )?,
            ))
        }
        ClusterDataRequest::ReleaseRangeBackupFence {
            plan_id,
            range_id,
            range_epoch,
        } => {
            let range = published_topology
                .read()
                .range_by_id(range_id)
                .filter(|range| range.epoch == range_epoch)
                .cloned()
                .ok_or_else(|| {
                    transport_error(format!(
                        "unknown or stale range {range_id} epoch {range_epoch}"
                    ))
                })?;
            Ok(ClusterDataResponse::RangeBackupFenceReleased(
                service
                    .lock()
                    .release_range_backup_fence(&range, caller_node_id, plan_id)?,
            ))
        }
        ClusterDataRequest::RangeWriteProgress {
            range_id,
            range_epoch,
        } => {
            let range = published_topology
                .read()
                .range_by_id(range_id)
                .filter(|range| range.epoch == range_epoch)
                .cloned()
                .ok_or_else(|| {
                    transport_error(format!(
                        "unknown or stale range {range_id} epoch {range_epoch}"
                    ))
                })?;
            Ok(ClusterDataResponse::RangeWriteProgress(
                service
                    .lock()
                    .range_write_progress_for_peer(&range, caller_node_id)?,
            ))
        }
        ClusterDataRequest::ApplyRangeWriteRepair { batch, limits } => {
            let range = published_topology
                .read()
                .range_by_id(batch.range_id)
                .filter(|range| range.epoch == batch.range_epoch)
                .cloned()
                .ok_or_else(|| {
                    transport_error(format!(
                        "unknown or stale range {} epoch {}",
                        batch.range_id, batch.range_epoch
                    ))
                })?;
            Ok(ClusterDataResponse::RangeWriteProgress(
                service
                    .lock()
                    .apply_range_write_repair(&range, caller_node_id, &batch, &limits)?,
            ))
        }
        ClusterDataRequest::FetchRangeWriteRepair {
            range_id,
            range_epoch,
            previous_resolved_index,
            limits,
        } => {
            let range = published_topology
                .read()
                .range_by_id(range_id)
                .filter(|range| range.epoch == range_epoch)
                .cloned()
                .ok_or_else(|| {
                    transport_error(format!(
                        "unknown or stale range {range_id} epoch {range_epoch}"
                    ))
                })?;
            Ok(ClusterDataResponse::RangeWriteRepair(
                service.lock().export_range_write_repair(
                    &range,
                    caller_node_id,
                    previous_resolved_index,
                    &limits,
                )?,
            ))
        }
        ClusterDataRequest::ProbeRangeWrite {
            range_id,
            range_epoch,
            index,
        } => {
            let range = published_topology
                .read()
                .range_by_id(range_id)
                .filter(|range| range.epoch == range_epoch)
                .cloned()
                .ok_or_else(|| {
                    transport_error(format!(
                        "unknown or stale range {range_id} epoch {range_epoch}"
                    ))
                })?;
            Ok(ClusterDataResponse::RangeWriteProbe(
                service
                    .lock()
                    .probe_range_write_for_peer(&range, caller_node_id, index)?,
            ))
        }
        ClusterDataRequest::AdvanceRangeDigest {
            range_id,
            range_epoch,
            session_id,
            expected_checksum_sha256,
            limits,
        } => {
            let range = published_topology
                .read()
                .range_by_id(range_id)
                .filter(|range| range.epoch == range_epoch)
                .cloned()
                .ok_or_else(|| {
                    transport_error(format!(
                        "unknown or stale range {range_id} epoch {range_epoch}"
                    ))
                })?;
            Ok(ClusterDataResponse::RangeDigestState(
                service.lock().advance_persisted_range_digest(
                    &range,
                    caller_node_id,
                    session_id,
                    expected_checksum_sha256.as_deref(),
                    &limits,
                    crate::distribution::unix_time_ms(),
                )?,
            ))
        }
        ClusterDataRequest::ExportRangeDigestBucket {
            range_id,
            range_epoch,
            session_id,
            bucket,
            resume_after_key,
            limits,
        } => {
            let range = published_topology
                .read()
                .range_by_id(range_id)
                .filter(|range| range.epoch == range_epoch)
                .cloned()
                .ok_or_else(|| {
                    transport_error(format!(
                        "unknown or stale range {range_id} epoch {range_epoch}"
                    ))
                })?;
            Ok(ClusterDataResponse::RangeDigestBucket(
                service.lock().export_range_digest_bucket_step(
                    &range,
                    caller_node_id,
                    session_id,
                    bucket,
                    resume_after_key.as_deref(),
                    &limits,
                    crate::distribution::unix_time_ms(),
                )?,
            ))
        }
        ClusterDataRequest::ApplyRangeDigestRepair {
            range_id,
            range_epoch,
            batch,
            limits,
        } => {
            let range = published_topology
                .read()
                .range_by_id(range_id)
                .filter(|range| range.epoch == range_epoch)
                .cloned()
                .ok_or_else(|| {
                    transport_error(format!(
                        "unknown or stale range {range_id} epoch {range_epoch}"
                    ))
                })?;
            Ok(ClusterDataResponse::RangeDigestRepairState(
                service.lock().apply_range_digest_repair_batch(
                    &range,
                    caller_node_id,
                    &batch,
                    &limits,
                    crate::distribution::unix_time_ms(),
                )?,
            ))
        }
        ClusterDataRequest::Heartbeat {
            node_id,
            incarnation,
            used_bytes,
            capacity_bytes,
            labels,
            tls_certificate_sha256,
            now_ms,
        } => {
            if &node_id != caller_node_id {
                return Err(transport_error(
                    "heartbeat node identity does not match authenticated caller",
                ));
            }
            if let (Some(consensus), Some(distribution_store)) =
                (metadata_consensus, metadata_distribution_store)
            {
                let status = consensus.lock().status();
                if status.role != crate::distribution_consensus::MetadataConsensusRole::Leader {
                    return Err(transport_error(format!(
                        "cluster node is not the metadata leader; current leader is {}",
                        status
                            .leader_id
                            .as_ref()
                            .map(ClusterNodeId::as_str)
                            .unwrap_or("unknown")
                    )));
                }
                distribution_store.lock().queue_heartbeat_with_certificate(
                    &node_id,
                    incarnation,
                    used_bytes,
                    capacity_bytes,
                    labels,
                    tls_certificate_sha256,
                    now_ms,
                )?;
                return Ok(ClusterDataResponse::Topology(
                    consensus.lock().committed_topology().clone(),
                ));
            }
            let store = control_store.ok_or_else(|| {
                transport_error("cluster node is not the active metadata controller")
            })?;
            let mut store = store.lock();
            store.heartbeat_with_certificate(
                &node_id,
                incarnation,
                used_bytes,
                capacity_bytes,
                labels,
                tls_certificate_sha256,
                now_ms,
            )?;
            Ok(ClusterDataResponse::Topology(store.topology().clone()))
        }
        ClusterDataRequest::StageTlsCertificateRotation {
            node_id,
            next_tls_certificate_sha256,
            now_ms,
        } => {
            if &node_id != caller_node_id {
                return Err(transport_error(
                    "TLS certificate rotation identity does not match authenticated caller",
                ));
            }
            if let (Some(consensus), Some(distribution_store)) =
                (metadata_consensus, metadata_distribution_store)
            {
                let status = consensus.lock().status();
                if status.role != crate::distribution_consensus::MetadataConsensusRole::Leader {
                    return Err(transport_error(format!(
                        "cluster node is not the metadata leader; current leader is {}",
                        status
                            .leader_id
                            .as_ref()
                            .map(ClusterNodeId::as_str)
                            .unwrap_or("unknown")
                    )));
                }
                distribution_store.lock().queue_tls_certificate_rotation(
                    &node_id,
                    next_tls_certificate_sha256,
                    &node_id,
                    now_ms,
                )?;
                return Ok(ClusterDataResponse::Topology(
                    consensus.lock().committed_topology().clone(),
                ));
            }
            let store = control_store.ok_or_else(|| {
                transport_error("cluster node is not the active metadata controller")
            })?;
            let mut store = store.lock();
            store.stage_tls_certificate_rotation(
                &node_id,
                next_tls_certificate_sha256,
                &node_id,
                now_ms,
            )?;
            Ok(ClusterDataResponse::Topology(store.topology().clone()))
        }
        ClusterDataRequest::AbortTlsCertificateRotation { node_id, now_ms } => {
            if &node_id != caller_node_id {
                return Err(transport_error(
                    "TLS certificate rotation abort identity does not match authenticated caller",
                ));
            }
            if let (Some(consensus), Some(distribution_store)) =
                (metadata_consensus, metadata_distribution_store)
            {
                let status = consensus.lock().status();
                if status.role != crate::distribution_consensus::MetadataConsensusRole::Leader {
                    return Err(transport_error(format!(
                        "cluster node is not the metadata leader; current leader is {}",
                        status
                            .leader_id
                            .as_ref()
                            .map(ClusterNodeId::as_str)
                            .unwrap_or("unknown")
                    )));
                }
                distribution_store
                    .lock()
                    .queue_tls_certificate_rotation_abort(&node_id, &node_id, now_ms)?;
                return Ok(ClusterDataResponse::Topology(
                    consensus.lock().committed_topology().clone(),
                ));
            }
            let store = control_store.ok_or_else(|| {
                transport_error("cluster node is not the active metadata controller")
            })?;
            let mut store = store.lock();
            store.abort_tls_certificate_rotation(&node_id, &node_id, now_ms)?;
            Ok(ClusterDataResponse::Topology(store.topology().clone()))
        }
        ClusterDataRequest::RegisterMetadataLearner { node, now_ms } => {
            if node.metadata_role != MetadataMemberRole::Learner {
                return Err(transport_error(
                    "metadata registration requires a learner node",
                ));
            }
            if &node.id != caller_node_id {
                let topology = published_topology.read_recursive();
                if !topology.is_metadata_voter(caller_node_id) {
                    return Err(transport_error(
                        "a bootstrap caller may register only its own learner identity",
                    ));
                }
            }
            let consensus = metadata_consensus
                .ok_or_else(|| transport_error("metadata consensus is not active on this node"))?;
            let (committed, actor) = {
                let consensus = consensus.lock();
                let status = consensus.status();
                if status.role != crate::distribution_consensus::MetadataConsensusRole::Leader {
                    return Err(transport_error(format!(
                        "cluster node is not the metadata leader; current leader is {}",
                        status
                            .leader_id
                            .as_ref()
                            .map(ClusterNodeId::as_str)
                            .unwrap_or("unknown")
                    )));
                }
                (consensus.committed_topology().clone(), status.node_id)
            };
            let store = metadata_distribution_store.ok_or_else(|| {
                transport_error("metadata distribution store is not active on this node")
            })?;
            store.lock().queue_metadata_learner(node, &actor, now_ms)?;
            Ok(ClusterDataResponse::Topology(committed))
        }
        ClusterDataRequest::PromoteMetadataLearner {
            node_id,
            installed_commit_index,
            installed_topology_generation,
            now_ms,
        } => {
            if &node_id != caller_node_id {
                return Err(transport_error(
                    "metadata promotion node identity does not match authenticated caller",
                ));
            }
            let consensus = metadata_consensus
                .ok_or_else(|| transport_error("metadata consensus is not active on this node"))?;
            let committed = {
                let consensus = consensus.lock();
                let status = consensus.status();
                if status.role != crate::distribution_consensus::MetadataConsensusRole::Leader {
                    return Err(transport_error(format!(
                        "cluster node is not the metadata leader; current leader is {}",
                        status
                            .leader_id
                            .as_ref()
                            .map(ClusterNodeId::as_str)
                            .unwrap_or("unknown")
                    )));
                }
                let topology = consensus.committed_topology();
                let node = topology.nodes.get(&node_id).ok_or_else(|| {
                    transport_error(format!("unknown metadata learner {node_id}"))
                })?;
                if node.metadata_role == MetadataMemberRole::Voter {
                    return Ok(ClusterDataResponse::Topology(topology.clone()));
                }
                if node.metadata_role != MetadataMemberRole::Learner {
                    return Err(transport_error(format!(
                        "cluster node {node_id} is not a metadata learner"
                    )));
                }
                if installed_commit_index < status.commit_index
                    || installed_topology_generation != status.topology_generation
                {
                    return Err(transport_error(format!(
                        "metadata learner {node_id} is not caught up: installed commit/generation \
                         {installed_commit_index}/{installed_topology_generation}, leader \
                         {}/{}",
                        status.commit_index, status.topology_generation
                    )));
                }
                topology.clone()
            };
            let store = metadata_distribution_store.ok_or_else(|| {
                transport_error("metadata distribution store is not active on this node")
            })?;
            store
                .lock()
                .queue_metadata_promotion(&node_id, caller_node_id, now_ms)?;
            Ok(ClusterDataResponse::Topology(committed))
        }
        ClusterDataRequest::FetchBootstrapSnapshot => {
            let consensus = metadata_consensus
                .ok_or_else(|| transport_error("metadata consensus is not active on this node"))?;
            let (topology, metadata_leader_id) = {
                let consensus = consensus.lock();
                let status = consensus.status();
                let leader = if status.role
                    == crate::distribution_consensus::MetadataConsensusRole::Leader
                {
                    Some(status.node_id)
                } else {
                    status.leader_id
                };
                (consensus.committed_topology().clone(), leader)
            };
            let store = metadata_distribution_store.ok_or_else(|| {
                transport_error("metadata distribution store is not active on this node")
            })?;
            let snapshot = ClusterBootstrapSnapshot {
                topology,
                config_template: store.lock().config().clone(),
                metadata_leader_id,
            };
            snapshot.validate()?;
            Ok(ClusterDataResponse::BootstrapSnapshot(snapshot))
        }
        ClusterDataRequest::FetchTopology => {
            if let Some(consensus) = metadata_consensus {
                let consensus = consensus.lock();
                let status = consensus.status();
                if status.role != crate::distribution_consensus::MetadataConsensusRole::Leader {
                    return Err(transport_error(format!(
                        "cluster node is not the metadata leader; current leader is {}",
                        status
                            .leader_id
                            .as_ref()
                            .map(ClusterNodeId::as_str)
                            .unwrap_or("unknown")
                    )));
                }
                return Ok(ClusterDataResponse::Topology(
                    consensus.committed_topology().clone(),
                ));
            }
            let store = control_store.ok_or_else(|| {
                transport_error("cluster node is not the active metadata controller")
            })?;
            Ok(ClusterDataResponse::Topology(
                store.lock().topology().clone(),
            ))
        }
        ClusterDataRequest::MetadataVote { request } => {
            if &request.candidate_id != caller_node_id {
                return Err(transport_error(
                    "metadata vote candidate does not match authenticated caller",
                ));
            }
            let consensus = metadata_consensus
                .ok_or_else(|| transport_error("metadata consensus is not active on this node"))?;
            let mut consensus = consensus.lock();
            if let Some(actual) = listener_database {
                consensus.require_listener_database(actual)?;
            }
            Ok(ClusterDataResponse::MetadataVote(
                consensus.handle_vote_request(request)?,
            ))
        }
        ClusterDataRequest::MetadataLeadershipTransfer { request } => {
            // Identity DATA only. The caller was authenticated against its
            // pinned membership certificate before dispatch; the store itself
            // decides whether that caller is the leader it follows now.
            if &request.leader_id != caller_node_id {
                return Err(transport_error(
                    "metadata leadership transfer leader does not match authenticated caller",
                ));
            }
            let consensus = metadata_consensus
                .ok_or_else(|| transport_error("metadata consensus is not active on this node"))?;
            let mut consensus = consensus.lock();
            if let Some(actual) = listener_database {
                consensus.require_listener_database(actual)?;
            }
            Ok(ClusterDataResponse::MetadataLeadershipTransfer(
                consensus.handle_leadership_transfer(
                    &request,
                    metadata_leadership_transfer::CAMPAIGN_WINDOW,
                )?,
            ))
        }
        ClusterDataRequest::MetadataAppend { request } => {
            if &request.leader_id != caller_node_id {
                return Err(transport_error(
                    "metadata append leader does not match authenticated caller",
                ));
            }
            let consensus = metadata_consensus
                .ok_or_else(|| transport_error("metadata consensus is not active on this node"))?;
            let (response, committed, commit_advanced) = {
                let mut consensus = consensus.lock();
                let commit_before = consensus.status().commit_index;
                if let Some(actual) = listener_database {
                    consensus.require_listener_database(actual)?;
                }
                let response = consensus.handle_append_request(request)?;
                let committed = consensus.committed_topology().clone();
                let commit_advanced = consensus.status().commit_index > commit_before;
                (response, committed, commit_advanced)
            };
            // A durable restrictive snapshot must reach the shared view even
            // when this OLD physical actor cannot produce a countable ACK.
            // Persistence errors returned above never reach this branch.
            if commit_advanced {
                if let Some(store) = metadata_distribution_store {
                    store
                        .lock()
                        .install_authoritative_topology(committed.clone())?;
                }
                let mut published = published_topology.write();
                if committed.generation > published.generation {
                    *published = committed;
                } else if committed.generation == published.generation && committed != *published {
                    return Err(transport_error(
                        "metadata commit conflicts with published topology generation",
                    ));
                }
            }
            Ok(ClusterDataResponse::MetadataAppend(response))
        }
        ClusterDataRequest::MetadataReadProbe { request } => {
            if &request.append.leader_id != caller_node_id {
                return Err(transport_error(
                    "metadata read probe leader does not match authenticated caller",
                ));
            }
            let consensus = metadata_consensus
                .ok_or_else(|| transport_error("metadata consensus is not active on this node"))?;
            let (response, committed, commit_advanced) = {
                let mut consensus = consensus.lock();
                let commit_before = consensus.status().commit_index;
                if let Some(actual) = listener_database {
                    consensus.require_listener_database(actual)?;
                }
                let response = consensus.handle_read_authority_probe(request)?;
                let committed = consensus.committed_topology().clone();
                let commit_advanced = consensus.status().commit_index > commit_before;
                (response, committed, commit_advanced)
            };
            // Success=false is not a voter proof; committed state is still
            // durable and must publish retirement/replacement to the listener.
            if commit_advanced {
                if let Some(store) = metadata_distribution_store {
                    store
                        .lock()
                        .install_authoritative_topology(committed.clone())?;
                }
                let mut published = published_topology.write();
                if committed.generation > published.generation {
                    *published = committed;
                } else if committed.generation == published.generation && committed != *published {
                    return Err(transport_error(
                        "metadata commit conflicts with published topology generation",
                    ));
                }
            }
            Ok(ClusterDataResponse::MetadataReadProbe(response))
        }
        ClusterDataRequest::RecoveryCertifyHistorical { .. }
        | ClusterDataRequest::RecoveryCertifySparseHistorical { .. }
        | ClusterDataRequest::RecoveryApplyHistorical { .. } => Err(transport_error(
            "authenticated native historical recovery runtime is not active",
        )),
        ClusterDataRequest::ObserveNativeAbortCandidate { .. }
        | ClusterDataRequest::PromiseNativeAbort { .. }
        | ClusterDataRequest::ObserveNativeAbortPromise { .. }
        | ClusterDataRequest::ResolveNativeAbort { .. } => Err(transport_error(
            "authenticated native abort runtime is not active",
        )),
        ClusterDataRequest::PrepareNativeReady { .. }
        | ClusterDataRequest::ObserveNativeReady { .. }
        | ClusterDataRequest::CompleteNativeRecovery { .. }
        | ClusterDataRequest::ActivateNativeRecovery { .. }
        | ClusterDataRequest::ObserveNativeCompletion { .. } => Err(transport_error(
            "authenticated native-ready runtime is not active",
        )),
        ClusterDataRequest::ObserveCurrentNativeRange { .. } => Err(transport_error(
            "authenticated native read observation runtime is not active",
        )),
        ClusterDataRequest::RecoveryFencedProbe { .. } => Err(transport_error(
            "recovery observations require authenticated receiver runtime",
        )),
        ClusterDataRequest::RecoveryEpochFence { .. } => Err(transport_error(
            "native recovery requires authenticated receiver runtime",
        )),
        ClusterDataRequest::AcquireMetadataRecoveryRole { .. } => Err(transport_error(
            "metadata recovery-role acquisition requires the authenticated runtime",
        )),
        ClusterDataRequest::MetadataReadAcquire { .. } => Err(transport_error(
            "metadata acquisition requires its authenticated runtime provider",
        )),
        ClusterDataRequest::HostMetadataReadAcquire { .. } => Err(transport_error(
            "host metadata acquisition requires its authenticated runtime provider",
        )),
        ClusterDataRequest::NativeInitialPreparation { .. } => Err(transport_error(
            "initial preparation requires its actual protected factory provider",
        )),
        ClusterDataRequest::NativeInitialBirthOffer { .. } => Err(transport_error(
            "initial birth acquisition requires its actual factory provider",
        )),
        ClusterDataRequest::NativeLearnerBirth { .. } => Err(transport_error(
            "actual provisional learner birth handler is not active",
        )),
    }
}

/// Test-only actual receiver dispatch. The trusted caller argument is the
/// same lower boundary as embedded metadata tests, NOT TLS authentication.
#[cfg(test)]
pub(crate) fn test_dispatch_metadata_append_with_actual_store(
    service: &Arc<Mutex<ClusterDataNodeService>>,
    metadata: &Arc<Mutex<MetadataConsensusStore>>,
    published: &Arc<RwLock<ClusterTopology>>,
    caller: &ClusterNodeId,
    request: MetadataAppendRequest,
) -> Result<MetadataAppendResponse> {
    let actual_open = service.lock().listener_open_guard();
    match dispatch_cluster_data_request(
        service.as_ref(),
        None,
        Some(metadata),
        None,
        published,
        caller,
        ClusterDataRequest::MetadataAppend { request },
        Some(&actual_open),
    )? {
        ClusterDataResponse::MetadataAppend(reply) => Ok(reply),
        _ => Err(transport_error(
            "actual metadata dispatch returned wrong response",
        )),
    }
}

/// Restricted client used by an empty server before its identity appears in
/// cluster topology. The server accepts only bootstrap snapshot fetches and a
/// self-registration as a metadata learner from this caller.
pub struct TcpClusterBootstrapClient {
    cluster_id: ClusterId,
    caller_node_id: ClusterNodeId,
    config: ClusterNetworkTransportConfig,
    client_tls: Option<ReplicationClientTls>,
    client_certificate_sha256: Option<String>,
    trusted_destination_fingerprints: RwLock<BTreeMap<ClusterNodeId, (String, Option<String>)>>,
    next_request_id: AtomicU64,
}

impl std::fmt::Debug for TcpClusterBootstrapClient {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TcpClusterBootstrapClient")
            .field("cluster_id", &self.cluster_id)
            .field("caller_node_id", &self.caller_node_id)
            .field("config", &self.config)
            .field("tls_configured", &self.client_tls.is_some())
            .finish_non_exhaustive()
    }
}

impl TcpClusterBootstrapClient {
    pub fn new(
        cluster_id: ClusterId,
        caller_node_id: ClusterNodeId,
        config: ClusterNetworkTransportConfig,
    ) -> Result<Self> {
        config.validate()?;
        let client_tls = if config.dev_localhost_plaintext {
            None
        } else {
            Some(build_client_tls(
                config
                    .tls
                    .as_ref()
                    .expect("validated cluster TLS configuration"),
            )?)
        };
        let client_certificate_sha256 = if client_tls.is_some() {
            Some(replication_certificate_sha256(
                &config
                    .tls
                    .as_ref()
                    .expect("validated cluster TLS configuration")
                    .cert_path,
            )?)
        } else {
            None
        };
        Ok(Self {
            cluster_id,
            caller_node_id,
            config,
            client_tls,
            client_certificate_sha256,
            trusted_destination_fingerprints: RwLock::new(BTreeMap::new()),
            next_request_id: AtomicU64::new(1),
        })
    }

    pub fn fetch_snapshot(
        &self,
        destination_node_id: &ClusterNodeId,
        destination_address: &str,
    ) -> Result<ClusterBootstrapSnapshot> {
        self.fetch_snapshot_inner(None, destination_node_id, destination_address)
    }

    pub(crate) fn fetch_snapshot_cancellable(
        &self,
        parent: &CancellationToken,
        destination_node_id: &ClusterNodeId,
        destination_address: &str,
    ) -> Result<ClusterBootstrapSnapshot> {
        parent.check()?;
        let snapshot =
            self.fetch_snapshot_inner(Some(parent), destination_node_id, destination_address)?;
        parent.check()?;
        Ok(snapshot)
    }

    fn fetch_snapshot_inner(
        &self,
        parent: Option<&CancellationToken>,
        destination_node_id: &ClusterNodeId,
        destination_address: &str,
    ) -> Result<ClusterBootstrapSnapshot> {
        let (response, peer_certificate_sha256) = self.call_inner(
            parent,
            destination_node_id,
            destination_address,
            ClusterDataRequest::FetchBootstrapSnapshot,
        )?;
        match response {
            ClusterDataResponse::BootstrapSnapshot(snapshot) => {
                snapshot.validate()?;
                if snapshot.topology.cluster_id != self.cluster_id {
                    return Err(transport_error(
                        "bootstrap snapshot belongs to another cluster",
                    ));
                }
                let destination = snapshot
                    .topology
                    .nodes
                    .get(destination_node_id)
                    .ok_or_else(|| {
                        transport_error(format!(
                            "bootstrap snapshot omits destination node {destination_node_id}"
                        ))
                    })?;
                verify_destination_certificate(
                    destination_node_id,
                    destination.tls_certificate_sha256.as_deref(),
                    destination.pending_tls_certificate_sha256.as_deref(),
                    peer_certificate_sha256.as_deref(),
                )?;
                let mut trusted = self.trusted_destination_fingerprints.write();
                for (node_id, node) in &snapshot.topology.nodes {
                    if let Some(fingerprint) = &node.tls_certificate_sha256 {
                        trusted.insert(
                            node_id.clone(),
                            (
                                fingerprint.clone(),
                                node.pending_tls_certificate_sha256.clone(),
                            ),
                        );
                    }
                }
                Ok(snapshot)
            }
            response => Err(unexpected_response("bootstrap snapshot", response)),
        }
    }

    pub fn register_metadata_learner(
        &self,
        destination_node_id: &ClusterNodeId,
        destination_address: &str,
        node: ClusterNode,
        now_ms: u64,
    ) -> Result<ClusterTopology> {
        if node.id != self.caller_node_id || node.metadata_role != MetadataMemberRole::Learner {
            return Err(transport_error(
                "bootstrap client may register only its own learner identity",
            ));
        }
        if self.client_certificate_sha256.is_some()
            && node.tls_certificate_sha256.as_ref() != self.client_certificate_sha256.as_ref()
        {
            return Err(transport_error(
                "bootstrap learner fingerprint does not match the client certificate",
            ));
        }
        if node.pending_tls_certificate_sha256.is_some() {
            return Err(transport_error(
                "bootstrap learner cannot pre-stage a TLS certificate rotation",
            ));
        }
        match self
            .call(
                destination_node_id,
                destination_address,
                ClusterDataRequest::RegisterMetadataLearner { node, now_ms },
            )?
            .0
        {
            ClusterDataResponse::Topology(topology) => Ok(topology),
            response => Err(unexpected_response("topology", response)),
        }
    }

    fn call(
        &self,
        destination_node_id: &ClusterNodeId,
        destination_address: &str,
        request: ClusterDataRequest,
    ) -> Result<(ClusterDataResponse, Option<String>)> {
        self.call_inner(None, destination_node_id, destination_address, request)
    }

    fn call_inner(
        &self,
        parent: Option<&CancellationToken>,
        destination_node_id: &ClusterNodeId,
        destination_address: &str,
        request: ClusterDataRequest,
    ) -> Result<(ClusterDataResponse, Option<String>)> {
        if let Some(parent) = parent {
            parent.check()?;
        }
        let deadline = parent.map(|parent| {
            let network = Instant::now() + Duration::from_millis(self.config.io_timeout_ms);
            parent
                .deadline()
                .map_or(network, |original| original.min(network))
        });
        let request_id = self.next_request_id.fetch_add(1, Ordering::Relaxed);
        let envelope = ClusterDataRequestEnvelope {
            expected_native_destination: None,
            protocol_version: CLUSTER_DATA_PROTOCOL_VERSION,
            cluster_id: self.cluster_id.clone(),
            caller_node_id: self.caller_node_id.clone(),
            destination_node_id: destination_node_id.clone(),
            request_id,
            request,
        };
        let address_resolved = if parent.is_some() {
            // Native pre-root discovery cannot spend its budget in DNS.
            destination_address.parse::<SocketAddr>().map_err(|_| {
                transport_error("deadline-bound native bootstrap requires a numeric SocketAddr")
            })?
        } else {
            let mut addrs = destination_address.to_socket_addrs()?;
            addrs.next().ok_or_else(|| {
                transport_error(format!(
                    "cluster address `{destination_address}` resolved empty"
                ))
            })?
        };
        if parent.is_some() && self.client_tls.is_none() {
            return Err(transport_error(
                "deadline-bound native bootstrap requires mutual TLS",
            ));
        }
        if self.config.dev_localhost_plaintext && !address_resolved.ip().is_loopback() {
            return Err(transport_error(
                "plaintext cluster bootstrap RPC may connect only to loopback",
            ));
        }
        if let Some(parent) = parent {
            parent.check()?;
        }
        let connect = Duration::from_millis(self.config.connect_timeout_ms);
        let connect = match deadline {
            Some(deadline) => connect.min(
                deadline
                    .checked_duration_since(Instant::now())
                    .filter(|duration| !duration.is_zero())
                    .ok_or_else(|| {
                        transport_error("native bootstrap deadline expired before connect")
                    })?,
            ),
            None => connect,
        };
        let stream = TcpStream::connect_timeout(&address_resolved, connect)?;
        configure_stream(&stream, &self.config)?;
        let expected_certificate_sha256 = self
            .trusted_destination_fingerprints
            .read()
            .get(destination_node_id)
            .cloned();
        let (response, peer_certificate_sha256) = if let Some(tls) = self.client_tls.as_ref() {
            let server_name = server_name_from_address(destination_address)?;
            let stream = client_tls_stream(Arc::clone(&tls.config), &server_name, stream)?;
            let (response, peer) = if let (Some(parent), Some(deadline)) = (parent, deadline) {
                let mut stream = StreamOwned::new(
                    stream.conn,
                    DeadlineTcpStream::new(stream.sock, parent.clone(), deadline),
                );
                let peer = complete_client_tls_handshake(&mut stream)?;
                verify_destination_certificate(
                    destination_node_id,
                    expected_certificate_sha256
                        .as_ref()
                        .map(|(active, _)| active.as_str()),
                    expected_certificate_sha256
                        .as_ref()
                        .and_then(|(_, pending)| pending.as_deref()),
                    Some(&peer),
                )?;
                send_json_frame(&mut stream, &envelope, self.config.max_frame_bytes)?;
                (
                    recv_json_frame::<ClusterDataResponseEnvelope>(
                        &mut stream,
                        self.config.max_frame_bytes,
                    )?,
                    peer,
                )
            } else {
                let mut stream = stream;
                let peer_certificate_sha256 = complete_client_tls_handshake(&mut stream)?;
                verify_destination_certificate(
                    destination_node_id,
                    expected_certificate_sha256
                        .as_ref()
                        .map(|(active, _)| active.as_str()),
                    expected_certificate_sha256
                        .as_ref()
                        .and_then(|(_, pending)| pending.as_deref()),
                    Some(&peer_certificate_sha256),
                )?;
                send_json_frame(&mut stream, &envelope, self.config.max_frame_bytes)?;
                (
                    recv_json_frame::<ClusterDataResponseEnvelope>(
                        &mut stream,
                        self.config.max_frame_bytes,
                    )?,
                    peer_certificate_sha256,
                )
            };
            (response, Some(peer))
        } else {
            let mut stream = stream;
            verify_destination_certificate(
                destination_node_id,
                expected_certificate_sha256
                    .as_ref()
                    .map(|(active, _)| active.as_str()),
                expected_certificate_sha256
                    .as_ref()
                    .and_then(|(_, pending)| pending.as_deref()),
                None,
            )?;
            send_json_frame(&mut stream, &envelope, self.config.max_frame_bytes)?;
            (
                recv_json_frame::<ClusterDataResponseEnvelope>(
                    &mut stream,
                    self.config.max_frame_bytes,
                )?,
                None,
            )
        };
        if let Some(parent) = parent {
            parent.check()?;
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                return Err(transport_error("native bootstrap deadline expired"));
            }
        }
        if response.protocol_version != CLUSTER_DATA_PROTOCOL_VERSION
            || response.cluster_id != self.cluster_id
            || response.source_node_id != *destination_node_id
            || response.request_id != request_id
        {
            return Err(transport_error(
                "cluster bootstrap RPC response identity or protocol mismatch",
            ));
        }
        response
            .response
            .map(|response| (response, peer_certificate_sha256))
            .map_err(|remote| {
                transport_error(format!(
                    "cluster node {destination_node_id} rejected bootstrap RPC {}: {}",
                    remote.code, remote.message
                ))
            })
    }
}

pub struct TcpClusterRelocationTransport {
    cluster_id: ClusterId,
    caller_node_id: ClusterNodeId,
    topology: Arc<RwLock<ClusterTopology>>,
    config: ClusterNetworkTransportConfig,
    client_tls: Option<ReplicationClientTls>,
    client_certificate_sha256: Option<String>,
    caller_incarnation: u64,
    next_request_id: AtomicU64,
    evidence: Option<Arc<evidence::Observer>>,
}

impl std::fmt::Debug for TcpClusterRelocationTransport {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TcpClusterRelocationTransport")
            .field("cluster_id", &self.cluster_id)
            .field("caller_node_id", &self.caller_node_id)
            .field("config", &self.config)
            .field("tls_configured", &self.client_tls.is_some())
            .finish_non_exhaustive()
    }
}

impl MetadataReadProbeTransport for TcpClusterRelocationTransport {
    fn acquire_recovery_role(
        &self,
        destination: &ClusterNodeId,
        request: MetadataRecoveryRoleRequest,
        parent: &CancellationToken,
    ) -> Result<MetadataRecoveryRoleObservation> {
        self.acquire_metadata_recovery_role_observation(destination, request, parent)
    }
    fn local_participant(&self) -> MetadataReadParticipant {
        self.local_metadata_read_participant()
    }
    fn probe(
        &self,
        destination: &ClusterNodeId,
        request: MetadataReadProbeRequest,
        cancellation: &CancellationToken,
    ) -> Result<MetadataReadAck> {
        self.probe_metadata_read_authority_cancellable(destination, request, cancellation)
    }
}

impl ClusterSchemaStageTransport for TcpClusterRelocationTransport {
    fn stage_signed_schema_bundle(
        &mut self,
        node_id: &ClusterNodeId,
        signed_bundle: &SignedClusterSchemaBundle,
    ) -> Result<ClusterSchemaStageReceipt> {
        TcpClusterRelocationTransport::stage_signed_schema_bundle(
            self,
            node_id,
            signed_bundle.clone(),
        )
    }
}

impl ClusterSchemaActivationTransport for TcpClusterRelocationTransport {
    fn advance_signed_schema_activation(
        &mut self,
        node_id: &ClusterNodeId,
        rollout_id: Uuid,
        stage_id: Uuid,
        base_fingerprint_sha256: &str,
        target_fingerprint_sha256: &str,
    ) -> Result<ClusterSchemaActivationReceipt> {
        TcpClusterRelocationTransport::advance_signed_schema_activation(
            self,
            node_id,
            rollout_id,
            stage_id,
            base_fingerprint_sha256.to_string(),
            target_fingerprint_sha256.to_string(),
        )
    }
}

impl ClusterSchemaFinalizationTransport for TcpClusterRelocationTransport {
    fn finalize_signed_schema_activation(
        &mut self,
        node_id: &ClusterNodeId,
        activation: &ClusterSchemaActivationReceipt,
    ) -> Result<ClusterSchemaFinalizationReceipt> {
        TcpClusterRelocationTransport::finalize_signed_schema_activation(
            self,
            node_id,
            activation.clone(),
        )
    }
}

impl TcpClusterRelocationTransport {
    pub fn from_topology(
        cluster_id: ClusterId,
        caller_node_id: ClusterNodeId,
        topology: ClusterTopology,
        config: ClusterNetworkTransportConfig,
    ) -> Result<Self> {
        Self::new(
            cluster_id,
            caller_node_id,
            Arc::new(RwLock::new(topology)),
            config,
        )
    }

    pub fn new(
        cluster_id: ClusterId,
        caller_node_id: ClusterNodeId,
        topology: Arc<RwLock<ClusterTopology>>,
        config: ClusterNetworkTransportConfig,
    ) -> Result<Self> {
        config.validate()?;
        let client_certificate_sha256 = if config.dev_localhost_plaintext {
            None
        } else {
            Some(replication_certificate_sha256(
                &config
                    .tls
                    .as_ref()
                    .expect("validated cluster TLS configuration")
                    .cert_path,
            )?)
        };
        let caller_incarnation = {
            let topology = topology.read_recursive();
            topology.validate()?;
            if topology.cluster_id != cluster_id {
                return Err(transport_error(format!(
                    "transport cluster {} does not match topology {}",
                    cluster_id, topology.cluster_id
                )));
            }
            let caller = topology.nodes.get(&caller_node_id).ok_or_else(|| {
                transport_error(format!(
                    "transport caller {caller_node_id} is not a cluster member"
                ))
            })?;
            if caller.tls_certificate_sha256.is_some()
                && !client_certificate_sha256
                    .as_deref()
                    .is_some_and(|fingerprint| caller.accepts_tls_certificate_sha256(fingerprint))
            {
                return Err(transport_error(format!(
                    "transport caller {caller_node_id} certificate does not match membership"
                )));
            }
            caller.incarnation
        };
        let client_tls = if config.dev_localhost_plaintext {
            None
        } else {
            Some(build_client_tls(
                config
                    .tls
                    .as_ref()
                    .expect("validated cluster TLS configuration"),
            )?)
        };
        Ok(Self {
            cluster_id,
            caller_node_id,
            topology,
            config,
            client_tls,
            client_certificate_sha256,
            caller_incarnation,
            next_request_id: AtomicU64::new(1),
            evidence: None,
        })
    }

    /// Optional exact per-RPC diagnostics. The observer cannot supply replies
    /// or authority; its persistence failure permanently fences this observed
    /// transport. This transport acquires no engine latch for callbacks; a
    /// caller opting in must itself hold no engine guard. Sink IO must be
    /// bounded by its host; original RPC deadlines are never renewed.
    pub fn with_rpc_evidence_observer(
        mut self,
        observer: Arc<dyn ClusterRpcEvidenceObserver>,
        limits: ClusterRpcEvidenceLimits,
    ) -> Result<Self> {
        if self.evidence.is_some() {
            return Err(transport_error(
                "RPC evidence observer cannot be replaced or rearmed",
            ));
        }
        self.evidence = Some(evidence::Observer::new(observer, limits)?);
        Ok(self)
    }
    pub(crate) fn require_rpc_evidence_current(&self) -> Result<()> {
        match &self.evidence {
            Some(observer) => observer.require_current(),
            None => Ok(()),
        }
    }

    pub(crate) fn require_rpc_evidence_call_entry(&self) -> Result<()> {
        match &self.evidence {
            Some(observer) => observer.require_call_entry(),
            None => Ok(()),
        }
    }

    pub fn install_topology(&self, topology: ClusterTopology) -> Result<bool> {
        topology.validate()?;
        if topology.cluster_id != self.cluster_id {
            return Err(transport_error("refusing topology from another cluster"));
        }
        let mut installed = self.topology.write();
        crate::distribution::ensure_range_image_domain(
            installed.range_image_bootstrap_id,
            topology.range_image_bootstrap_id,
        )?;
        if topology.generation < installed.generation {
            return Ok(false);
        }
        if topology.generation == installed.generation {
            if topology != *installed {
                return Err(transport_error(
                    "conflicting topology at the same generation",
                ));
            }
            return Ok(false);
        }
        *installed = topology;
        Ok(true)
    }

    pub fn ping(&self, node_id: &ClusterNodeId) -> Result<()> {
        match self.call(node_id, ClusterDataRequest::Ping)? {
            ClusterDataResponse::Pong => Ok(()),
            response => Err(unexpected_response("pong", response)),
        }
    }

    /// Internal application events RPC. Callers must be authenticated members;
    /// application hosts must scope namespaces before entering this boundary.
    /// Reads return applied local state, without a linearizable read barrier.
    pub fn application_event(
        &self,
        destination: &ClusterNodeId,
        request: crate::ClusterEventRequest,
    ) -> Result<crate::ClusterEventResponse> {
        self.application_event_cancellable(&CancellationToken::uncancelable(), destination, request)
    }

    pub(crate) fn application_event_cancellable(
        &self,
        cancellation: &CancellationToken,
        destination: &ClusterNodeId,
        request: crate::ClusterEventRequest,
    ) -> Result<crate::ClusterEventResponse> {
        request.operation.validate()?;
        if let crate::ClusterEventOperation::Get { namespace, key } = &request.operation {
            use crate::distribution_native_read::{NativeEventGetRequest, NativeEventGetResult};
            let remaining = cancellation
                .deadline()
                .map(|d| d.saturating_duration_since(Instant::now()))
                .unwrap_or(Duration::from_secs(5))
                .min(Duration::from_secs(5));
            cancellation.check()?;
            let get = NativeEventGetRequest {
                version: 1,
                mode: crate::distribution_native_read::NativeEventReadMode::DeploymentDefault,
                business_request_id: Uuid::now_v7(),
                challenge: Uuid::now_v7(),
                range_id: request.range_id,
                range_epoch: request.range_epoch,
                namespace: namespace.clone(),
                key: key.clone(),
                budget_ms: u64::try_from(remaining.as_millis())
                    .unwrap_or(5000)
                    .clamp(1, 5000),
            };
            return match self
                .native_event_get_cancellable(cancellation, destination, &get)?
                .result
            {
                NativeEventGetResult::Value { value, .. }
                | NativeEventGetResult::LegacyValue { value } => {
                    Ok(crate::ClusterEventResponse::Value {
                        value: value.into_option(),
                    })
                }
                NativeEventGetResult::Redirect { .. } => {
                    Err(transport_error("typed native Get requires route refresh"))
                }
                NativeEventGetResult::Unavailable { detail, .. } => Err(transport_error(format!(
                    "strong_point_read_unavailable: {detail}"
                ))),
            };
        }
        match self.call_cancellable(
            cancellation,
            destination,
            ClusterDataRequest::ApplicationEvent(request),
        )? {
            ClusterDataResponse::ApplicationEvent(result) => Ok(result),
            response => Err(unexpected_response("application event", response)),
        }
    }

    /// One application event exchange whose reply may be awaited for as long
    /// as `cancellation` allows, while the TCP connect alone must finish by
    /// `connect_by`. The event client keeps listening to a member that
    /// accepted its request after that attempt's slice of the request budget
    /// has ended; an unreachable address must still not hold the attempt
    /// beyond the slice, because a blocking connect cannot be cancelled.
    pub(crate) fn application_event_listening(
        &self,
        cancellation: &CancellationToken,
        connect_by: Instant,
        destination: &ClusterNodeId,
        request: crate::ClusterEventRequest,
    ) -> Result<crate::ClusterEventResponse> {
        request.operation.validate()?;
        if matches!(request.operation, crate::ClusterEventOperation::Get { .. }) {
            return self.application_event_cancellable(cancellation, destination, request);
        }
        match self
            .call_with_native_destination_connect_bound(
                cancellation,
                destination,
                ClusterDataRequest::ApplicationEvent(request),
                false,
                Some(connect_by),
            )?
            .0
        {
            ClusterDataResponse::ApplicationEvent(result) => Ok(result),
            response => Err(unexpected_response("application event", response)),
        }
    }

    pub(crate) fn native_event_get_cancellable(
        &self,
        cancellation: &CancellationToken,
        destination: &ClusterNodeId,
        request: &crate::distribution_native_read::NativeEventGetRequest,
    ) -> Result<crate::distribution_native_read::NativeEventGetReply> {
        self.native_event_get_connect_bound(cancellation, None, destination, request)
    }

    /// The typed read counterpart of `application_event_listening`: the
    /// connect must finish by `connect_by`; the reply may be awaited for as
    /// long as `cancellation` allows.
    pub(crate) fn native_event_get_listening(
        &self,
        cancellation: &CancellationToken,
        connect_by: Instant,
        destination: &ClusterNodeId,
        request: &crate::distribution_native_read::NativeEventGetRequest,
    ) -> Result<crate::distribution_native_read::NativeEventGetReply> {
        self.native_event_get_connect_bound(cancellation, Some(connect_by), destination, request)
    }

    fn native_event_get_connect_bound(
        &self,
        cancellation: &CancellationToken,
        connect_by: Option<Instant>,
        destination: &ClusterNodeId,
        request: &crate::distribution_native_read::NativeEventGetRequest,
    ) -> Result<crate::distribution_native_read::NativeEventGetReply> {
        request.validate()?;
        cancellation.check()?;
        let expected_enforced_store = self
            .topology
            .read_recursive()
            .nodes
            .get(destination)
            .and_then(|node| node.native_store_birth_v1.as_ref())
            .is_some_and(|birth| birth.writer_enforcement_version() == 1);
        let mut wire_request = request.clone();
        if expected_enforced_store {
            wire_request.mode = crate::distribution_native_read::NativeEventReadMode::Strong;
        }
        let (response, _, _) = self.call_with_native_destination_connect_bound(
            cancellation,
            destination,
            ClusterDataRequest::NativeEventGet(wire_request.clone()),
            false,
            connect_by,
        )?;
        let ClusterDataResponse::NativeEventGet(reply) = response else {
            return Err(unexpected_response(
                "correlated typed Get (no legacy downgrade)",
                response,
            ));
        };
        reply.validate_for(&wire_request)?;
        if matches!(
            &reply.result,
            crate::distribution_native_read::NativeEventGetResult::LegacyValue { .. }
        ) && self
            .topology
            .read_recursive()
            .nodes
            .get(destination)
            .and_then(|n| n.native_store_birth_v1.as_ref())
            .is_some_and(|birth| birth.writer_enforcement_version() == 1)
        {
            return Err(transport_error(
                "enforced native member returned a legacy read",
            ));
        }
        cancellation.check()?;
        Ok(reply)
    }

    #[cfg(test)]
    pub(crate) fn test_original_event_get(
        &self,
        cancellation: &CancellationToken,
        destination: &ClusterNodeId,
        request: crate::ClusterEventRequest,
    ) -> Result<crate::distribution_native_read::NativeEventGetReply> {
        match self.call_cancellable(
            cancellation,
            destination,
            ClusterDataRequest::ApplicationEvent(request),
        )? {
            ClusterDataResponse::NativeEventGet(reply) => Ok(reply),
            other => Err(unexpected_response("original Get mismatch refusal", other)),
        }
    }

    /// Transfer one signed schema stage over the member-bound cluster RPC.
    /// Only the current metadata leader is accepted by the destination, and
    /// the destination verifies the signature using its own host trust store.
    pub fn stage_signed_schema_bundle(
        &self,
        node_id: &ClusterNodeId,
        signed_bundle: SignedClusterSchemaBundle,
    ) -> Result<ClusterSchemaStageReceipt> {
        signed_bundle.bundle.verify()?;
        {
            let topology = self.topology.read_recursive();
            let node = topology.nodes.get(node_id).ok_or_else(|| {
                transport_error(format!(
                    "cluster schema staging destination {node_id} is not a member"
                ))
            })?;
            if node.lifecycle != ClusterNodeLifecycle::Active
                || node.metadata_role != MetadataMemberRole::Voter
            {
                return Err(transport_error(format!(
                    "cluster schema staging destination {node_id} is not an active voter"
                )));
            }
        }
        match self.call(
            node_id,
            ClusterDataRequest::StageSignedSchemaBundle {
                signed_bundle: signed_bundle.clone(),
            },
        )? {
            ClusterDataResponse::SchemaStage(receipt) => {
                receipt.validate_for(&signed_bundle)?;
                Ok(receipt)
            }
            response => Err(unexpected_response(
                "cluster schema stage receipt",
                response,
            )),
        }
    }

    /// Advance one bounded local activation step after metadata consensus has
    /// published the all-voter target-digest fence.
    pub fn advance_signed_schema_activation(
        &self,
        node_id: &ClusterNodeId,
        rollout_id: Uuid,
        stage_id: Uuid,
        base_fingerprint_sha256: String,
        target_fingerprint_sha256: String,
    ) -> Result<ClusterSchemaActivationReceipt> {
        if rollout_id.is_nil() || stage_id.is_nil() {
            return Err(transport_error(
                "cluster schema activation request identity is invalid",
            ));
        }
        {
            let topology = self.topology.read_recursive();
            if !topology.nodes.contains_key(node_id) {
                return Err(transport_error(format!(
                    "cluster schema activation destination {node_id} is not a member"
                )));
            }
            let voters = topology.metadata_voters();
            if !voters.contains(node_id) {
                return Err(transport_error(format!(
                    "cluster schema activation destination {node_id} is not a voter"
                )));
            }
            require_schema_activation_authority(
                &topology,
                &voters,
                &base_fingerprint_sha256,
                &target_fingerprint_sha256,
            )?;
        }
        match self.call(
            node_id,
            ClusterDataRequest::AdvanceSignedSchemaActivation {
                rollout_id,
                stage_id,
                base_fingerprint_sha256,
                target_fingerprint_sha256,
            },
        )? {
            ClusterDataResponse::SchemaActivation(receipt) => Ok(receipt),
            response => Err(unexpected_response(
                "cluster schema activation receipt",
                response,
            )),
        }
    }

    /// Verify a node's exact completion receipt, preserve a compact durable
    /// finalization proof, and remove its signed stage and activation cursor.
    pub fn finalize_signed_schema_activation(
        &self,
        node_id: &ClusterNodeId,
        activation: ClusterSchemaActivationReceipt,
    ) -> Result<ClusterSchemaFinalizationReceipt> {
        activation.validate_completion_for_node(node_id)?;
        {
            let topology = self.topology.read_recursive();
            let node = topology.nodes.get(node_id).ok_or_else(|| {
                transport_error(format!(
                    "cluster schema finalization destination {node_id} is not a member"
                ))
            })?;
            if node.lifecycle != ClusterNodeLifecycle::Active
                || node.metadata_role != MetadataMemberRole::Voter
                || node.labels.get(SCHEMA_COMPATIBILITY_NODE_LABEL)
                    != Some(&activation.target_fingerprint_sha256)
                || node
                    .labels
                    .contains_key(SCHEMA_COMPATIBILITY_TARGET_NODE_LABEL)
            {
                return Err(transport_error(format!(
                    "cluster schema finalization destination {node_id} is not fenced at the target"
                )));
            }
        }
        match self.call(
            node_id,
            ClusterDataRequest::FinalizeSignedSchemaActivation {
                activation: activation.clone(),
            },
        )? {
            ClusterDataResponse::SchemaFinalization(receipt) => {
                receipt.validate_for(node_id, &activation)?;
                Ok(receipt)
            }
            response => Err(unexpected_response(
                "cluster schema finalization receipt",
                response,
            )),
        }
    }

    pub fn heartbeat(
        &self,
        controller_node_id: &ClusterNodeId,
        incarnation: u64,
        used_bytes: u64,
        capacity_bytes: u64,
        labels: BTreeMap<String, String>,
        now_ms: u64,
    ) -> Result<ClusterTopology> {
        match self.call(
            controller_node_id,
            ClusterDataRequest::Heartbeat {
                node_id: self.caller_node_id.clone(),
                incarnation,
                used_bytes,
                capacity_bytes,
                labels,
                tls_certificate_sha256: self.client_certificate_sha256.clone(),
                now_ms,
            },
        )? {
            ClusterDataResponse::Topology(topology) => Ok(topology),
            response => Err(unexpected_response("topology", response)),
        }
    }

    pub fn stage_tls_certificate_rotation(
        &self,
        leader_node_id: &ClusterNodeId,
        next_tls_certificate_sha256: String,
        now_ms: u64,
    ) -> Result<ClusterTopology> {
        match self.call(
            leader_node_id,
            ClusterDataRequest::StageTlsCertificateRotation {
                node_id: self.caller_node_id.clone(),
                next_tls_certificate_sha256,
                now_ms,
            },
        )? {
            ClusterDataResponse::Topology(topology) => Ok(topology),
            response => Err(unexpected_response("topology", response)),
        }
    }

    pub fn abort_tls_certificate_rotation(
        &self,
        leader_node_id: &ClusterNodeId,
        now_ms: u64,
    ) -> Result<ClusterTopology> {
        match self.call(
            leader_node_id,
            ClusterDataRequest::AbortTlsCertificateRotation {
                node_id: self.caller_node_id.clone(),
                now_ms,
            },
        )? {
            ClusterDataResponse::Topology(topology) => Ok(topology),
            response => Err(unexpected_response("topology", response)),
        }
    }

    /// Read a member's committed metadata snapshot during route discovery.
    /// The caller validates the snapshot before installing its topology.
    pub fn fetch_metadata_snapshot(
        &self,
        member_node_id: &ClusterNodeId,
    ) -> Result<ClusterBootstrapSnapshot> {
        self.fetch_metadata_snapshot_cancellable(&CancellationToken::uncancelable(), member_node_id)
    }

    pub(crate) fn fetch_metadata_snapshot_cancellable(
        &self,
        cancellation: &CancellationToken,
        member_node_id: &ClusterNodeId,
    ) -> Result<ClusterBootstrapSnapshot> {
        match self.call_cancellable(
            cancellation,
            member_node_id,
            ClusterDataRequest::FetchBootstrapSnapshot,
        )? {
            ClusterDataResponse::BootstrapSnapshot(snapshot) => Ok(snapshot),
            response => Err(unexpected_response("metadata snapshot", response)),
        }
    }

    pub fn fetch_topology(&self, controller_node_id: &ClusterNodeId) -> Result<ClusterTopology> {
        self.fetch_topology_cancellable(&CancellationToken::uncancelable(), controller_node_id)
    }

    pub(crate) fn fetch_topology_cancellable(
        &self,
        cancellation: &CancellationToken,
        controller_node_id: &ClusterNodeId,
    ) -> Result<ClusterTopology> {
        match self.call_cancellable(
            cancellation,
            controller_node_id,
            ClusterDataRequest::FetchTopology,
        )? {
            ClusterDataResponse::Topology(topology) => Ok(topology),
            response => Err(unexpected_response("topology", response)),
        }
    }

    pub fn register_metadata_learner(
        &self,
        leader_node_id: &ClusterNodeId,
        node: ClusterNode,
        now_ms: u64,
    ) -> Result<ClusterTopology> {
        match self.call(
            leader_node_id,
            ClusterDataRequest::RegisterMetadataLearner { node, now_ms },
        )? {
            ClusterDataResponse::Topology(topology) => Ok(topology),
            response => Err(unexpected_response("topology", response)),
        }
    }

    pub fn promote_metadata_learner(
        &self,
        leader_node_id: &ClusterNodeId,
        installed_commit_index: u64,
        installed_topology_generation: u64,
        now_ms: u64,
    ) -> Result<ClusterTopology> {
        match self.call(
            leader_node_id,
            ClusterDataRequest::PromoteMetadataLearner {
                node_id: self.caller_node_id.clone(),
                installed_commit_index,
                installed_topology_generation,
                now_ms,
            },
        )? {
            ClusterDataResponse::Topology(topology) => Ok(topology),
            response => Err(unexpected_response("topology", response)),
        }
    }

    pub fn request_metadata_vote(
        &self,
        voter_node_id: &ClusterNodeId,
        request: MetadataVoteRequest,
    ) -> Result<MetadataVoteResponse> {
        self.request_metadata_vote_cancellable(
            voter_node_id,
            request,
            &CancellationToken::uncancelable(),
        )
    }

    pub(crate) fn request_metadata_vote_cancellable(
        &self,
        voter_node_id: &ClusterNodeId,
        request: MetadataVoteRequest,
        parent: &CancellationToken,
    ) -> Result<MetadataVoteResponse> {
        parent.check()?;
        if request.candidate_id != self.caller_node_id {
            return Err(transport_error(
                "metadata vote candidate must be the transport caller",
            ));
        }
        match self.call_cancellable(
            parent,
            voter_node_id,
            ClusterDataRequest::MetadataVote { request },
        )? {
            ClusterDataResponse::MetadataVote(response)
                if response.voter_id == *voter_node_id
                    && response.cluster_id == self.cluster_id =>
            {
                Ok(response)
            }
            ClusterDataResponse::MetadataVote(_) => {
                Err(transport_error("metadata vote response identity mismatch"))
            }
            response => Err(unexpected_response("metadata vote", response)),
        }
    }

    pub fn append_metadata(
        &self,
        follower_node_id: &ClusterNodeId,
        request: MetadataAppendRequest,
    ) -> Result<MetadataAppendResponse> {
        self.append_metadata_cancellable(
            follower_node_id,
            request,
            &CancellationToken::uncancelable(),
        )
    }

    pub fn local_metadata_read_participant(&self) -> MetadataReadParticipant {
        MetadataReadParticipant::from_transport(
            self.caller_node_id.clone(),
            self.caller_incarnation,
            self.client_certificate_sha256.clone(),
            self.config.dev_localhost_plaintext,
        )
    }

    /// One fresh, authenticated read-authority probe. There is intentionally
    /// no fallback to ordinary/cached Append acknowledgments or old servers.
    pub fn probe_metadata_read_authority(
        &self,
        destination: &ClusterNodeId,
        request: MetadataReadProbeRequest,
    ) -> Result<MetadataReadAck> {
        self.probe_metadata_read_authority_cancellable(
            destination,
            request,
            &CancellationToken::uncancelable(),
        )
    }

    /// Deadline-bound metadata APIs deliberately require numeric socket
    /// endpoints. They never start an unbounded synchronous DNS lookup.
    fn require_numeric_metadata_destination(
        &self,
        destination: &ClusterNodeId,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        let topology = loop {
            cancellation.check()?;
            if let Some(topology) = self.topology.try_read_for(Duration::from_millis(10)) {
                break topology;
            }
        };
        let node = topology
            .nodes
            .get(destination)
            .ok_or_else(|| transport_error("metadata RPC destination is absent"))?;
        node.address.parse::<SocketAddr>().map_err(|_| {
            transport_error("deadline-bound metadata RPC requires a numeric SocketAddr")
        })?;
        Ok(())
    }

    pub fn probe_metadata_read_authority_cancellable(
        &self,
        destination: &ClusterNodeId,
        request: MetadataReadProbeRequest,
        cancellation: &CancellationToken,
    ) -> Result<MetadataReadAck> {
        cancellation.check()?;
        // Even a caller without its own deadline receives this fixed network
        // deadline across admission and the actual exchange.
        let cancellation = cancellation
            .child_with_deadline(Instant::now() + Duration::from_millis(self.config.io_timeout_ms));
        self.require_numeric_metadata_destination(destination, &cancellation)?;
        let (response, participant) = self.call_with_read_participant_cancellable(
            &cancellation,
            destination,
            ClusterDataRequest::MetadataReadProbe {
                request: request.clone(),
            },
        )?;
        match response {
            ClusterDataResponse::MetadataReadProbe(response) => {
                MetadataReadAck::from_transport(&request, destination, participant, response)
            }
            response => Err(unexpected_response(
                "metadata read authority probe",
                response,
            )),
        }
    }

    pub(crate) fn acquire_metadata_recovery_role_observation(
        &self,
        metadata_leader: &ClusterNodeId,
        request: MetadataRecoveryRoleRequest,
        parent: &CancellationToken,
    ) -> Result<MetadataRecoveryRoleObservation> {
        let started = Instant::now();
        request.validate()?;
        if request.recipient_node_id != self.caller_node_id
            || request.recipient_incarnation != self.caller_incarnation
        {
            return Err(transport_error(
                "recovery-role request is not this authenticated recipient",
            ));
        }
        let token = parent.child_with_deadline(started + Duration::from_millis(request.budget_ms));
        self.require_numeric_metadata_destination(metadata_leader, &token)?;
        let (response, participant) = self.call_with_read_participant_cancellable(
            &token,
            metadata_leader,
            ClusterDataRequest::AcquireMetadataRecoveryRole {
                request: request.clone(),
            },
        )?;
        match response {
            ClusterDataResponse::MetadataRecoveryRole(response) => {
                MetadataRecoveryRoleObservation::from_transport(
                    &request,
                    &self.cluster_id,
                    metadata_leader,
                    participant,
                    response,
                    token.deadline().unwrap(),
                    started,
                    &token,
                )
            }
            response => Err(unexpected_response(
                "fresh metadata recovery-role witness",
                response,
            )),
        }
    }

    /// Obtain fresh metadata from its actual leader, including when the range
    /// leader is another member. Unsupported/unwired servers fail closed;
    /// there is no cached-topology, ordinary Append or eventual-read fallback.
    pub fn acquire_metadata_read_observation(
        &self,
        metadata_leader: &ClusterNodeId,
        read_request_id: Uuid,
        range_id: RangeId,
        range_epoch: u64,
        budget: Duration,
        parent: &CancellationToken,
    ) -> Result<MetadataReadObservation> {
        let request_started = Instant::now();
        parent.check()?;
        if budget.is_zero() || budget > Duration::from_secs(5) {
            return Err(transport_error(
                "metadata acquisition budget must be at most five seconds",
            ));
        }
        let cancellation = parent.child_with_deadline(request_started + budget);
        self.require_numeric_metadata_destination(metadata_leader, &cancellation)?;
        let deadline = cancellation
            .deadline()
            .expect("bounded acquisition deadline");
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .ok_or_else(|| transport_error("metadata acquisition deadline expired"))?;
        let request = MetadataReadAcquireRequest {
            protocol_version: METADATA_READ_ACQUISITION_PROTOCOL_VERSION,
            acquisition_id: Uuid::now_v7(),
            read_request_id,
            requester_node_id: self.caller_node_id.clone(),
            requester_incarnation: self.caller_incarnation,
            range_id,
            range_epoch,
            budget_ms: remaining
                .as_millis()
                .try_into()
                .map_err(|_| transport_error("metadata acquisition duration overflow"))?,
        };
        request.validate()?;
        let (response, participant) = self.call_with_read_participant_cancellable(
            &cancellation,
            metadata_leader,
            ClusterDataRequest::MetadataReadAcquire {
                request: request.clone(),
            },
        )?;
        match response {
            ClusterDataResponse::MetadataReadAcquire(response) => {
                let observation = MetadataReadObservation::from_transport(
                    &request,
                    &self.cluster_id,
                    metadata_leader,
                    participant,
                    response,
                    deadline,
                    request_started,
                )?;
                cancellation.check()?;
                Ok(observation)
            }
            response => Err(unexpected_response("fresh metadata acquisition", response)),
        }
    }

    fn native_ready_observation(
        &self,
        destination: &ClusterNodeId,
        request: &crate::distribution_range_recovery::NativeReadyRequest,
        prepare: bool,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_recovery::NativeReadyObservation> {
        let token = request.cancellation(parent)?;
        let payload = if prepare {
            ClusterDataRequest::PrepareNativeReady {
                request: request.clone(),
            }
        } else {
            ClusterDataRequest::ObserveNativeReady {
                request: request.clone(),
            }
        };
        crate::distribution_range_consensus::validate_native_json_size(
            &ClusterDataRequestEnvelope {
                expected_native_destination: None,
                protocol_version: CLUSTER_DATA_PROTOCOL_VERSION,
                cluster_id: self.cluster_id.clone(),
                caller_node_id: self.caller_node_id.clone(),
                destination_node_id: destination.clone(),
                request_id: u64::MAX,
                request: &payload,
            },
            self.config.max_frame_bytes,
        )?;
        let (response, peer) =
            self.call_with_read_participant_cancellable(&token, destination, payload)?;
        match response {
            ClusterDataResponse::NativeReady(reply) => {
                crate::distribution_range_recovery::NativeReadyObservation::from_transport(
                    AuthenticatedNativeReadyReply { reply, peer },
                    request,
                    token.deadline().unwrap(),
                )
            }
            response => Err(unexpected_response(
                "actual frozen native readiness",
                response,
            )),
        }
    }
    pub(crate) fn prepare_native_ready_observation(
        &self,
        destination: &ClusterNodeId,
        request: &crate::distribution_range_recovery::NativeReadyRequest,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_recovery::NativeReadyObservation> {
        self.native_ready_observation(destination, request, true, parent)
    }
    pub(crate) fn observe_native_ready_observation(
        &self,
        destination: &ClusterNodeId,
        request: &crate::distribution_range_recovery::NativeReadyRequest,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_recovery::NativeReadyObservation> {
        self.native_ready_observation(destination, request, false, parent)
    }
    pub(crate) fn observe_current_native_range(
        &self,
        destination: &ClusterNodeId,
        request: &crate::distribution_native_read::NativeRangeReadProbeRequest,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_native_read::NativeRangeReadObservation> {
        let token = request.cancellation(parent)?;
        let mut bounded_request = request.clone();
        bounded_request.budget_ms = u64::try_from(
            token
                .deadline()
                .and_then(|d| d.checked_duration_since(Instant::now()))
                .ok_or_else(|| transport_error("native read probe deadline expired"))?
                .as_millis(),
        )
        .unwrap_or(5000)
        .clamp(1, 5000);
        let payload = ClusterDataRequest::ObserveCurrentNativeRange {
            request: bounded_request,
        };
        crate::distribution_range_consensus::validate_native_json_size(
            &ClusterDataRequestEnvelope {
                expected_native_destination: None,
                protocol_version: CLUSTER_DATA_PROTOCOL_VERSION,
                cluster_id: self.cluster_id.clone(),
                caller_node_id: self.caller_node_id.clone(),
                destination_node_id: destination.clone(),
                request_id: u64::MAX,
                request: &payload,
            },
            self.config.max_frame_bytes,
        )?;
        let (response, peer) =
            self.call_with_read_participant_cancellable(&token, destination, payload)?;
        match response {
            ClusterDataResponse::NativeRangeRead(reply) => {
                if &reply.facts.node_id != destination || peer.node_id() != destination {
                    return Err(transport_error(
                        "native read response destination identity differs",
                    ));
                }
                crate::distribution_native_read::NativeRangeReadObservation::from_transport(
                    AuthenticatedNativeRangeReadReply { reply, peer },
                    request,
                    token,
                )
            }
            response => Err(unexpected_response(
                "authenticated current native read observation",
                response,
            )),
        }
    }
    fn native_completion_observation(
        &self,
        destination: &ClusterNodeId,
        request: &crate::distribution_range_recovery::NativeCompletionRequest,
        complete: bool,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_recovery::NativeCompletionObservation> {
        let token = request.cancellation(parent)?;
        let payload = if complete {
            ClusterDataRequest::CompleteNativeRecovery {
                request: request.clone(),
            }
        } else {
            ClusterDataRequest::ObserveNativeCompletion {
                request: request.clone(),
            }
        };
        crate::distribution_range_consensus::validate_native_json_size(
            &ClusterDataRequestEnvelope {
                expected_native_destination: None,
                protocol_version: CLUSTER_DATA_PROTOCOL_VERSION,
                cluster_id: self.cluster_id.clone(),
                caller_node_id: self.caller_node_id.clone(),
                destination_node_id: destination.clone(),
                request_id: u64::MAX,
                request: &payload,
            },
            self.config.max_frame_bytes,
        )?;
        let (response, peer) =
            self.call_with_read_participant_cancellable(&token, destination, payload)?;
        match response {
            ClusterDataResponse::NativeCompletion(reply) => {
                crate::distribution_range_recovery::NativeCompletionObservation::from_transport(
                    AuthenticatedNativeCompletionReply { reply, peer },
                    request,
                    token.deadline().unwrap(),
                )
            }
            response => Err(unexpected_response(
                "actual frozen native completion",
                response,
            )),
        }
    }
    /// Invalid/replayed wire characterization only. Production senders use the
    /// actual-certificate constructor, never this DTO entry point.
    #[cfg(test)]
    pub(crate) fn test_send_native_origin_request(
        &self,
        destination: &ClusterNodeId,
        request: crate::distribution_native_apply::NativeOriginApplyRequest,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_native_apply::NativeReplicaApplyObservation> {
        self.native_replica_observation(
            destination,
            ClusterDataRequest::ApplyNativeOrigin {
                request: request.clone(),
            },
            request.bootstrap_id,
            request.command.range_id,
            request.command.range_epoch,
            request.challenge,
            parent,
        )
    }
    fn native_replica_observation(
        &self,
        destination: &ClusterNodeId,
        payload: ClusterDataRequest,
        bootstrap_id: Uuid,
        range_id: RangeId,
        range_epoch: u64,
        challenge: Uuid,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_native_apply::NativeReplicaApplyObservation> {
        parent.check()?;
        let (response, peer) =
            self.call_with_read_participant_cancellable(parent, destination, payload)?;
        match response {
            ClusterDataResponse::NativeReplica(reply) => {
                if &reply.node_id != destination
                    || peer.node_id() != destination
                    || peer.member_incarnation() != reply.member_incarnation
                    || reply.bootstrap_id != bootstrap_id
                    || reply.range_id != range_id
                    || reply.range_epoch != range_epoch
                    || reply.challenge != challenge
                {
                    return Err(transport_error(
                        "native replica reply identity/domain/challenge differs",
                    ));
                }
                crate::distribution_native_apply::NativeReplicaApplyObservation::from_transport(
                    AuthenticatedNativeReplicaReply { reply },
                )
            }
            response => Err(unexpected_response(
                "actual native replica materialization/status",
                response,
            )),
        }
    }
    pub(crate) fn complete_native_recovery_observation(
        &self,
        destination: &ClusterNodeId,
        request: &crate::distribution_range_recovery::NativeCompletionRequest,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_recovery::NativeCompletionObservation> {
        self.native_completion_observation(destination, request, true, parent)
    }
    pub(crate) fn observe_native_completion_observation(
        &self,
        destination: &ClusterNodeId,
        request: &crate::distribution_range_recovery::NativeCompletionRequest,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_recovery::NativeCompletionObservation> {
        self.native_completion_observation(destination, request, false, parent)
    }
    pub(crate) fn recovery_historical_command_observation(
        &self,
        destination: &ClusterNodeId,
        request: &crate::distribution_range_recovery::RecoveryHistoricalCommandRequest,
        apply: bool,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_recovery::RecoveryHistoryObservation> {
        self.recovery_historical_command_observation_inner(
            destination,
            request,
            apply,
            false,
            parent,
        )
    }
    pub(crate) fn recovery_sparse_historical_command_observation(
        &self,
        destination: &ClusterNodeId,
        request: &crate::distribution_range_recovery::RecoveryHistoricalCommandRequest,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_recovery::RecoveryHistoryObservation> {
        self.recovery_historical_command_observation_inner(
            destination,
            request,
            false,
            true,
            parent,
        )
    }
    fn recovery_historical_command_observation_inner(
        &self,
        destination: &ClusterNodeId,
        request: &crate::distribution_range_recovery::RecoveryHistoricalCommandRequest,
        apply: bool,
        sparse: bool,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_recovery::RecoveryHistoryObservation> {
        let token = request.cancellation(parent)?;
        let probe = request.probe()?;
        let payload = if sparse {
            ClusterDataRequest::RecoveryCertifySparseHistorical {
                request: request.clone(),
            }
        } else if apply {
            ClusterDataRequest::RecoveryApplyHistorical {
                request: request.clone(),
            }
        } else {
            ClusterDataRequest::RecoveryCertifyHistorical {
                request: request.clone(),
            }
        };
        crate::distribution_range_consensus::validate_native_json_size(
            &ClusterDataRequestEnvelope {
                expected_native_destination: None,
                protocol_version: CLUSTER_DATA_PROTOCOL_VERSION,
                cluster_id: self.cluster_id.clone(),
                caller_node_id: self.caller_node_id.clone(),
                destination_node_id: destination.clone(),
                request_id: u64::MAX,
                request: &payload,
            },
            self.config.max_frame_bytes,
        )?;
        let (response, peer) =
            self.call_with_read_participant_cancellable(&token, destination, payload)?;
        match response {
            ClusterDataResponse::RecoveryFencedProbe(reply) => {
                crate::distribution_range_recovery::RecoveryHistoryObservation::from_transport(
                    AuthenticatedRecoveryProbeReply { reply, peer },
                    &probe,
                    token.deadline().unwrap(),
                )
            }
            response => Err(unexpected_response("historical native recovery", response)),
        }
    }
    pub(crate) fn recovery_fenced_history_observation(
        &self,
        destination: &ClusterNodeId,
        request: &crate::distribution_range_recovery::RecoveryFencedProbeRequest,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_recovery::RecoveryHistoryObservation> {
        let token = request.cancellation(parent)?;
        let deadline = token.deadline().unwrap();
        let (response, peer) = self.call_with_read_participant_cancellable(
            &token,
            destination,
            ClusterDataRequest::RecoveryFencedProbe {
                request: request.clone(),
            },
        )?;
        match response {
            ClusterDataResponse::RecoveryFencedProbe(reply) => {
                crate::distribution_range_recovery::RecoveryHistoryObservation::from_transport(
                    AuthenticatedRecoveryProbeReply { reply, peer },
                    request,
                    deadline,
                )
            }
            response => Err(unexpected_response(
                "fenced recovery history observation",
                response,
            )),
        }
    }
    pub(crate) fn recovery_epoch_fence_observation(
        &self,
        destination: &ClusterNodeId,
        request: &crate::distribution_range_recovery::RecoveryEpochFenceRequest,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_recovery::RecoveryFenceObservation> {
        let token = request.cancellation(parent)?;
        let deadline = token.deadline().unwrap();
        let (response, peer) = self.call_with_read_participant_cancellable(
            &token,
            destination,
            ClusterDataRequest::RecoveryEpochFence {
                request: request.clone(),
            },
        )?;
        match response {
            ClusterDataResponse::RecoveryEpochFence(reply) => {
                if reply.phase != crate::distribution_range_recovery::RecoveryFenceObservationPhase::ActiveRecovery {
                    return Err(transport_error("epoch fence endpoint returned a non-active authority phase"));
                }
                crate::distribution_range_recovery::RecoveryFenceObservation::from_transport(
                    AuthenticatedRecoveryFenceReply { reply, peer },
                    &request.scope,
                    deadline,
                )
            }
            response => Err(unexpected_response("native recovery epoch fence", response)),
        }
    }

    fn call(
        &self,
        destination_node_id: &ClusterNodeId,
        request: ClusterDataRequest,
    ) -> Result<ClusterDataResponse> {
        self.call_with_read_participant(destination_node_id, request)
            .map(|(response, _)| response)
    }

    fn call_with_read_participant(
        &self,
        destination_node_id: &ClusterNodeId,
        request: ClusterDataRequest,
    ) -> Result<(ClusterDataResponse, MetadataReadParticipant)> {
        self.call_with_read_participant_cancellable(
            &CancellationToken::uncancelable(),
            destination_node_id,
            request,
        )
    }

    fn call_cancellable(
        &self,
        cancellation: &CancellationToken,
        destination_node_id: &ClusterNodeId,
        request: ClusterDataRequest,
    ) -> Result<ClusterDataResponse> {
        self.call_with_read_participant_cancellable(cancellation, destination_node_id, request)
            .map(|(response, _)| response)
    }

    fn call_with_read_participant_cancellable(
        &self,
        cancellation: &CancellationToken,
        destination_node_id: &ClusterNodeId,
        request: ClusterDataRequest,
    ) -> Result<(ClusterDataResponse, MetadataReadParticipant)> {
        self.call_with_native_destination_cancellable(cancellation, destination_node_id, request)
            .map(|(response, peer, _)| (response, peer))
    }

    /// How long a caller waits for the reply of `request`: the network
    /// deadline, or for a request the receiver serves for its own budget
    /// (see `served_budget`) that budget and a margin for the reply, so a
    /// member that completes its work inside its budget is heard.
    fn network_wait(&self, request: &ClusterDataRequest, destination: &ClusterNodeId) -> Duration {
        // A committed birth selects the client's wait policy only. The
        // receiver still independently checks its actual open and birth.
        let enforced_metadata_destination =
            matches!(request, ClusterDataRequest::MetadataReadAcquire { .. })
                && self.topology.try_read().is_some_and(|topology| {
                    topology
                        .nodes
                        .get(destination)
                        .and_then(|node| node.native_store_birth_v1.as_ref())
                        .is_some_and(|birth| birth.writer_enforcement_version() == 1)
                });
        let network = Duration::from_millis(self.config.io_timeout_ms);
        served_budget(request, enforced_metadata_destination)
            .map_or(network, |budget| network.max(budget + SERVED_REPLY_MARGIN))
    }

    fn call_with_native_destination_cancellable(
        &self,
        cancellation: &CancellationToken,
        destination_node_id: &ClusterNodeId,
        request: ClusterDataRequest,
    ) -> Result<(
        ClusterDataResponse,
        MetadataReadParticipant,
        Option<crate::distribution::NativeStoreBirthV1>,
    )> {
        self.call_with_native_destination_peer_transport(
            cancellation,
            destination_node_id,
            request,
            false,
        )
    }

    // HOT alone opts into typed socket-failure provenance. Its transmitted
    // request budget is bounded by the actual call child; no longer wire TTL.
    fn call_with_native_destination_peer_transport(
        &self,
        cancellation: &CancellationToken,
        destination_node_id: &ClusterNodeId,
        request: ClusterDataRequest,
        classify_peer_io: bool,
    ) -> Result<(
        ClusterDataResponse,
        MetadataReadParticipant,
        Option<crate::distribution::NativeStoreBirthV1>,
    )> {
        self.call_with_native_destination_connect_bound(
            cancellation,
            destination_node_id,
            request,
            classify_peer_io,
            None,
        )
    }

    // `connect_by` can only shorten the TCP connect; the exchange itself
    // keeps the caller's cancellation and the network deadline unchanged.
    fn call_with_native_destination_connect_bound(
        &self,
        cancellation: &CancellationToken,
        destination_node_id: &ClusterNodeId,
        request: ClusterDataRequest,
        classify_peer_io: bool,
        connect_by: Option<Instant>,
    ) -> Result<(
        ClusterDataResponse,
        MetadataReadParticipant,
        Option<crate::distribution::NativeStoreBirthV1>,
    )> {
        let Some(observer) = &self.evidence else {
            return self.call_with_native_destination_inner(
                cancellation,
                destination_node_id,
                request,
                None,
                None,
                classify_peer_io,
                connect_by,
            );
        };
        // Diagnostic IO consumes the same network/caller window; it cannot
        // move the original connect/read deadline into the future.
        let network_deadline = Instant::now() + self.network_wait(&request, destination_node_id);
        let deadline = cancellation
            .deadline()
            .map_or(network_deadline, |parent| parent.min(network_deadline));
        let mut observed = evidence::Attempt::begin(
            observer.clone(),
            &self.caller_node_id,
            destination_node_id,
            &request,
            cancellation,
            deadline,
        )?;
        let result = self.call_with_native_destination_inner(
            cancellation,
            destination_node_id,
            request,
            Some(&mut observed),
            Some(network_deadline),
            classify_peer_io,
            connect_by,
        );
        if !matches!(&result, Err(BicDbError::RpcEvidenceFailure { .. })) {
            observed.finish(&result)?;
            let after_evidence = cancellation.check().and_then(|()| {
                if Instant::now() >= deadline {
                    Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "cluster RPC original deadline expired during evidence recording",
                    )
                    .into())
                } else {
                    Ok(())
                }
            });
            if let Err(error) = after_evidence {
                let peer_timeout_only = classify_peer_io
                    && matches!(error, BicDbError::QueryTimedOut)
                    && !cancellation.is_cancel_requested()
                    && result
                        .as_ref()
                        .err()
                        .and_then(HotRecoveryPeerFailure::from_error)
                        .is_some();
                if !peer_timeout_only {
                    observed.return_boundary_error(&error)?;
                    return Err(error);
                }
            }
        }
        result
    }
    fn call_with_native_destination_inner(
        &self,
        cancellation: &CancellationToken,
        destination_node_id: &ClusterNodeId,
        request: ClusterDataRequest,
        mut observed: Option<&mut evidence::Attempt>,
        observed_network_deadline: Option<Instant>,
        classify_peer_io: bool,
        connect_by: Option<Instant>,
    ) -> Result<(
        ClusterDataResponse,
        MetadataReadParticipant,
        Option<crate::distribution::NativeStoreBirthV1>,
    )> {
        cancellation.check()?;
        let numeric_metadata_read = (classify_peer_io
            && matches!(
                &request,
                ClusterDataRequest::ApplyNativeOrigin { .. }
                    | ClusterDataRequest::ObserveNativeOrigin { .. }
            ))
            || matches!(
                &request,
                ClusterDataRequest::NativeRemoteImageSourceFrame { .. }
                    | ClusterDataRequest::NativeRemoteOld { .. }
                    | ClusterDataRequest::NativeRemoteNew { .. }
                    | ClusterDataRequest::NativeJointHandoffStep { .. }
                    | ClusterDataRequest::NativeObserveRegisteredExportNew { .. }
                    | ClusterDataRequest::NativeSourceExportRetirement { .. }
                    | ClusterDataRequest::NativeSourceDiscovery { .. }
                    | ClusterDataRequest::NativeDecisionSourceProvenance { .. }
                    | ClusterDataRequest::MetadataReadProbe { .. }
                    | ClusterDataRequest::MetadataReadAcquire { .. }
                    | ClusterDataRequest::HostMetadataReadAcquire { .. }
                    | ClusterDataRequest::NativeInitialBirthOffer { .. }
                    | ClusterDataRequest::NativeInitialPreparation { .. }
                    | ClusterDataRequest::NativeLearnerBirth { .. }
                    | ClusterDataRequest::AcquireMetadataRecoveryRole { .. }
                    | ClusterDataRequest::RecertifyNativeOrigin { .. }
                    | ClusterDataRequest::MaterializeNativeCompleted { .. }
                    | ClusterDataRequest::RecoveryEpochFence { .. }
                    | ClusterDataRequest::RecoveryFencedProbe { .. }
                    | ClusterDataRequest::PrepareNativeReady { .. }
                    | ClusterDataRequest::ObserveNativeReady { .. }
                    | ClusterDataRequest::ObserveNativeAbortCandidate { .. }
                    | ClusterDataRequest::PromiseNativeAbort { .. }
                    | ClusterDataRequest::ObserveNativeAbortPromise { .. }
                    | ClusterDataRequest::ResolveNativeAbort { .. }
                    | ClusterDataRequest::CompleteNativeRecovery { .. }
                    | ClusterDataRequest::ActivateNativeRecovery { .. }
                    | ClusterDataRequest::ObserveNativeCompletion { .. }
                    | ClusterDataRequest::ObserveCurrentNativeRange { .. }
                    | ClusterDataRequest::RecoveryCertifyHistorical { .. }
                    | ClusterDataRequest::RecoveryCertifySparseHistorical { .. }
                    | ClusterDataRequest::RecoveryApplyHistorical { .. }
            );
        let network_deadline = observed_network_deadline
            .unwrap_or_else(|| Instant::now() + self.network_wait(&request, destination_node_id));
        let deadline = cancellation
            .deadline()
            .map_or(network_deadline, |parent| parent.min(network_deadline));
        let (
            address,
            expected_certificate_sha256,
            pending_certificate_sha256,
            incarnation,
            expected_native_destination,
            route_generation,
        ) = {
            let topology = loop {
                cancellation.check()?;
                if Instant::now() >= deadline {
                    return Err(transport_error(
                        "cluster RPC deadline expired waiting for topology",
                    ));
                }
                if let Some(topology) = self.topology.try_read_for(Duration::from_millis(10)) {
                    break topology;
                }
            };
            let node = topology.nodes.get(destination_node_id).ok_or_else(|| {
                transport_error(format!("unknown cluster node {destination_node_id}"))
            })?;
            if node.lifecycle == ClusterNodeLifecycle::Decommissioned {
                return Err(transport_error(format!(
                    "cluster node {destination_node_id} is decommissioned"
                )));
            }
            if request.requires_native_metadata_destination() {
                if let Some(birth) = &node.native_store_birth_v1 {
                    birth.validate_for(topology.range_image_bootstrap_id, node.incarnation)?;
                }
            }
            (
                node.address.clone(),
                node.tls_certificate_sha256.clone(),
                node.pending_tls_certificate_sha256.clone(),
                node.incarnation,
                if request.requires_native_metadata_destination() {
                    node.native_store_birth_v1.clone()
                } else {
                    None
                },
                topology.generation,
            )
        };
        let request_id = self.next_request_id.fetch_add(1, Ordering::Relaxed);
        let envelope = ClusterDataRequestEnvelope {
            expected_native_destination: expected_native_destination.clone(),
            protocol_version: CLUSTER_DATA_PROTOCOL_VERSION,
            cluster_id: self.cluster_id.clone(),
            caller_node_id: self.caller_node_id.clone(),
            destination_node_id: destination_node_id.clone(),
            request_id,
            request,
        };
        if let Some(observed) = observed.as_deref_mut() {
            observed.dispatch(
                &envelope,
                route_generation,
                &address,
                self.config.max_frame_bytes,
            )?;
        }
        // Check the address from the same locked snapshot used for this
        // dispatch; a concurrent topology change cannot introduce DNS after
        // metadata-read preflight has admitted a numeric endpoint.
        let address_resolved = if numeric_metadata_read {
            address.parse::<SocketAddr>().map_err(|_| {
                transport_error("deadline-bound metadata RPC requires a numeric SocketAddr")
            })?
        } else {
            let mut addrs = address.to_socket_addrs()?;
            addrs.next().ok_or_else(|| {
                transport_error(format!("cluster address `{address}` resolved empty"))
            })?
        };
        if self.config.dev_localhost_plaintext && !address_resolved.ip().is_loopback() {
            return Err(transport_error(
                "plaintext cluster data RPC may connect only to loopback",
            ));
        }
        cancellation.check()?;
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .filter(|remaining| !remaining.is_zero())
            .ok_or_else(|| transport_error("cluster RPC deadline expired before connect"))?;
        let remaining = match connect_by {
            Some(connect_by) => connect_by
                .checked_duration_since(Instant::now())
                .filter(|slice| !slice.is_zero())
                .ok_or_else(|| transport_error("cluster RPC connect slice expired before connect"))?
                .min(remaining),
            None => remaining,
        };
        let stream = TcpStream::connect_timeout(
            &address_resolved,
            Duration::from_millis(self.config.connect_timeout_ms).min(remaining),
        )
        .map_err(|error| {
            hot_recovery_peer::mark_socket_failure(
                error,
                classify_peer_io,
                hot_recovery_peer::SocketStage::Connect,
            )
        })?;
        configure_stream(&stream, &self.config)?;
        let exchange = (|| -> Result<_> {
            let pair = if let Some(tls) = self.client_tls.as_ref() {
                let server_name = server_name_from_address(&address)?;
                let stream = client_tls_stream(Arc::clone(&tls.config), &server_name, stream)?;
                let mut stream = StreamOwned::new(
                    stream.conn,
                    DeadlineTcpStream::new(stream.sock, cancellation.clone(), deadline),
                );
                let peer_certificate_sha256 = complete_client_tls_handshake(&mut stream)?;
                verify_destination_certificate(
                    destination_node_id,
                    expected_certificate_sha256.as_deref(),
                    pending_certificate_sha256.as_deref(),
                    Some(&peer_certificate_sha256),
                )?;
                note_request_write_started();
                let response = if let Some(observed) = observed.as_deref_mut() {
                    observed.send(&mut stream)?;
                    observed.receive(&mut stream, self.config.max_frame_bytes)?
                } else {
                    send_json_frame(&mut stream, &envelope, self.config.max_frame_bytes)?;
                    recv_json_frame::<ClusterDataResponseEnvelope>(
                        &mut stream,
                        self.config.max_frame_bytes,
                    )?
                };
                (response, Some(peer_certificate_sha256))
            } else {
                let mut stream = DeadlineTcpStream::new(stream, cancellation.clone(), deadline);
                verify_destination_certificate(
                    destination_node_id,
                    expected_certificate_sha256.as_deref(),
                    pending_certificate_sha256.as_deref(),
                    None,
                )?;
                note_request_write_started();
                let response = if let Some(observed) = observed.as_deref_mut() {
                    observed.send(&mut stream)?;
                    observed.receive(&mut stream, self.config.max_frame_bytes)?
                } else {
                    send_json_frame(&mut stream, &envelope, self.config.max_frame_bytes)?;
                    recv_json_frame::<ClusterDataResponseEnvelope>(
                        &mut stream,
                        self.config.max_frame_bytes,
                    )?
                };
                (response, None)
            };
            Ok(pair)
        })();
        // Mark ONLY genuine socket-exchange IO, before semantic/identity
        // interpretation. A complete response, caller cancellation and local
        // validation/JSON/evidence failure never acquire this provenance.
        let exchange = exchange.map_err(|error| match error {
            BicDbError::Io(error) => hot_recovery_peer::mark_socket_failure(
                error,
                classify_peer_io,
                hot_recovery_peer::SocketStage::Exchange,
            ),
            other => other,
        });
        if let (Some(observed), Err(error)) = (observed.as_deref_mut(), &exchange) {
            if !matches!(error, BicDbError::RpcEvidenceFailure { .. }) {
                observed.exchange_error(error)?;
            }
        }
        // A real evidence failure is already a non-success outcome. Preserve
        // its typed dispatch status and original cause before caller cancellation
        // can replace it; this exception never admits a late decoded SUCCESS.
        if matches!(&exchange, Err(BicDbError::RpcEvidenceFailure { .. })) {
            return Err(exchange.err().expect("checked actual evidence failure"));
        }
        // Preserve caller cancellation semantics and reject late decoded
        // responses. Socket progress does not renew the whole RPC budget.
        if let Err(error) = cancellation.check() {
            // NON-success only: preserve an actual socket timeout from a
            // shorter HOT subrequest. Its sender separately checks the original
            // phase parent. No decoded reply/expired observation uses this.
            if classify_peer_io
                && matches!(error, BicDbError::QueryTimedOut)
                && !cancellation.is_cancel_requested()
                && exchange
                    .as_ref()
                    .err()
                    .and_then(HotRecoveryPeerFailure::from_error)
                    .is_some()
            {
                return Err(exchange.err().expect("checked peer transport failure"));
            }
            return Err(error);
        }
        if Instant::now() >= deadline {
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "cluster RPC deadline expired",
            )
            .into());
        }
        let (response, presented_certificate_sha256) = exchange?;
        let protocol_matches = response.protocol_version == CLUSTER_DATA_PROTOCOL_VERSION;
        let cluster_matches = response.cluster_id == self.cluster_id;
        let source_matches = response.source_node_id == *destination_node_id;
        let request_matches = response.request_id == request_id;
        let native_matches = expected_native_destination
            .as_ref()
            .is_none_or(|expected| response.actual_native_source.as_ref() == Some(expected));
        if !(protocol_matches
            && cluster_matches
            && source_matches
            && request_matches
            && native_matches)
        {
            // Bounded escaped identities explain which refusal fired without
            // logging a response body, native credentials or complete birth.
            let label = |value: &str| format!("{:?}", value.chars().take(96).collect::<String>());
            return Err(transport_error(format!(
                "cluster data RPC response identity or protocol mismatch: address={} resolved_address={} caller={} matches(protocol={},cluster={},source={},request_id={},native_source={}) expected(protocol={},cluster={},source={},request_id={},native_present={}) actual(protocol={},cluster={},source={},request_id={},native_present={})",
                label(&address), address_resolved, label(self.caller_node_id.as_str()),
                protocol_matches, cluster_matches, source_matches, request_matches, native_matches,
                CLUSTER_DATA_PROTOCOL_VERSION, label(self.cluster_id.as_str()), label(destination_node_id.as_str()), request_id, expected_native_destination.is_some(),
                response.protocol_version, label(response.cluster_id.as_str()), label(response.source_node_id.as_str()), response.request_id, response.actual_native_source.is_some(),
            )));
        }
        response
            .response
            .map(|response| {
                (
                    response,
                    MetadataReadParticipant::from_transport(
                        destination_node_id.clone(),
                        incarnation,
                        presented_certificate_sha256,
                        self.config.dev_localhost_plaintext,
                    ),
                    expected_native_destination,
                )
            })
            .map_err(|remote| {
                transport_error(format!(
                    "cluster node {destination_node_id} rejected RPC {}: {}",
                    remote.code, remote.message
                ))
            })
    }
}

fn server_name_from_address(address: &str) -> Result<String> {
    if let Some(rest) = address.strip_prefix('[') {
        let (host, suffix) = rest
            .split_once(']')
            .ok_or_else(|| transport_error(format!("invalid cluster address `{address}`")))?;
        if !suffix.starts_with(':') {
            return Err(transport_error(format!(
                "cluster address `{address}` has no port"
            )));
        }
        return Ok(host.to_string());
    }
    let (host, _) = address
        .rsplit_once(':')
        .ok_or_else(|| transport_error(format!("cluster address `{address}` has no port")))?;
    if host.is_empty() {
        return Err(transport_error(format!(
            "cluster address `{address}` has no host"
        )));
    }
    Ok(host.to_string())
}

fn unexpected_response(expected: &str, response: ClusterDataResponse) -> BicDbError {
    transport_error(format!(
        "cluster data RPC expected {expected}, received {response:?}"
    ))
}

impl RangeWriteTransport for TcpClusterRelocationTransport {
    fn observe_native_abort_candidate(
        &self,
        destination: &ClusterNodeId,
        request: &crate::distribution_range_recovery::NativeAbortRequest,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_recovery::NativeAbortCandidateObservation> {
        self.native_abort_candidate_exchange(destination, request, parent)
    }
    fn observe_native_abort_promise(
        &self,
        destination: &ClusterNodeId,
        request: &crate::distribution_range_recovery::NativeAbortRequest,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_recovery::NativeAbortPromiseObservation> {
        self.native_abort_existing_promise_exchange(destination, request, parent)
    }
    fn promise_native_abort(
        &self,
        destination: &ClusterNodeId,
        request: &crate::distribution_range_recovery::NativeAbortRequest,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_recovery::NativeAbortPromiseObservation> {
        self.native_abort_promise_exchange(destination, request, parent)
    }

    fn validate_native_origin_pre_admission(
        &self,
        voters: &[ClusterNodeId],
        command: &RangeWriteCommand,
        intent: &crate::distribution_range_consensus::NativeRangeCommandIntent,
    ) -> Result<()> {
        crate::distribution_range_consensus::validate_native_recovery_command_size(command)?;
        if self.config.max_frame_bytes
            < crate::distribution_range_consensus::MIN_NATIVE_RECOVERY_FRAME_BYTES
        {
            return Err(transport_error(
                "native ordinary transport requires >=4MiB complete frames",
            ));
        }
        for destination in voters {
            let request = NativeCommandRequestRef::ApplyNativeOrigin {
                request: NativeOriginApplyRequestRef {
                    protocol_version: crate::distribution_native_apply::NATIVE_ORIGIN_SCOPE_VERSION,
                    command,
                    bootstrap_id: intent.bootstrap_id(),
                    restore_activation: intent.restore_activation(),
                    origin_scope_sha256: intent.scope_sha256(),
                    challenge: Uuid::nil(),
                    budget_ms: crate::distribution_native_apply::NATIVE_ORDINARY_BUDGET_MS,
                },
            };
            crate::distribution_range_consensus::validate_native_json_size(
                &ClusterDataRequestEnvelope {
                    expected_native_destination: None,
                    protocol_version: CLUSTER_DATA_PROTOCOL_VERSION,
                    cluster_id: self.cluster_id.clone(),
                    caller_node_id: self.caller_node_id.clone(),
                    destination_node_id: destination.clone(),
                    request_id: u64::MAX,
                    request,
                },
                self.config.max_frame_bytes,
            )?;
        }
        Ok(())
    }
    fn apply_native_origin(
        &self,
        destination: &ClusterNodeId,
        command: &RangeWriteCommand,
        certificate: &crate::distribution_range_consensus::NativeRangeCommitCertificate,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_native_apply::NativeReplicaApplyObservation> {
        let request = crate::distribution_native_apply::NativeOriginApplyRequest::from_certificate(
            command,
            certificate,
            parent,
        )?;
        let token = request.token(parent)?;
        crate::distribution_range_consensus::validate_native_json_size(
            &ClusterDataRequestEnvelope {
                expected_native_destination: None,
                protocol_version: CLUSTER_DATA_PROTOCOL_VERSION,
                cluster_id: self.cluster_id.clone(),
                caller_node_id: self.caller_node_id.clone(),
                destination_node_id: destination.clone(),
                request_id: u64::MAX,
                request: ClusterDataRequest::ApplyNativeOrigin {
                    request: request.clone(),
                },
            },
            self.config.max_frame_bytes,
        )?;
        self.native_replica_observation(
            destination,
            ClusterDataRequest::ApplyNativeOrigin {
                request: request.clone(),
            },
            request.bootstrap_id,
            command.range_id,
            command.range_epoch,
            request.challenge,
            &token,
        )
    }
    fn observe_native_origin(
        &self,
        destination: &ClusterNodeId,
        request: &crate::distribution_native_apply::NativeOriginStatusRequest,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_native_apply::NativeReplicaApplyObservation> {
        let token = request.token(parent)?;
        self.native_replica_observation(
            destination,
            ClusterDataRequest::ObserveNativeOrigin {
                request: request.clone(),
            },
            request.bootstrap_id,
            request.range_id,
            request.range_epoch,
            request.challenge,
            &token,
        )
    }
    fn recertify_native_origin(
        &self,
        destination: &ClusterNodeId,
        command: &RangeWriteCommand,
        parent: &CancellationToken,
    ) -> Result<RangeWriteAck> {
        crate::distribution_range_consensus::validate_native_recovery_command_size(command)?;
        for payload in [
            ClusterDataRequest::PrepareRangeWrite {
                command: command.clone(),
            },
            ClusterDataRequest::CommitRangeWrite {
                command: command.clone(),
            },
        ] {
            match self
                .call_with_read_participant_cancellable(parent, destination, payload)?
                .0
            {
                ClusterDataResponse::RangeWrite(ack)
                    if ack.node_id == *destination
                        && ack.range_id == command.range_id
                        && ack.range_epoch == command.range_epoch
                        && ack.index == command.index
                        && matches!(
                            ack.state,
                            RangeWriteState::Prepared
                                | RangeWriteState::Committed
                                | RangeWriteState::QuorumCommitted
                                | RangeWriteState::Applied
                        ) => {}
                other => {
                    return Err(unexpected_response(
                        "native replay durable command staging",
                        other,
                    ))
                }
            }
        }
        match self
            .call_with_read_participant_cancellable(
                parent,
                destination,
                ClusterDataRequest::CertifyRangeWrite {
                    command: command.clone(),
                },
            )?
            .0
        {
            ClusterDataResponse::RangeWrite(ack) => Ok(ack),
            other => Err(unexpected_response(
                "native replay actual certification",
                other,
            )),
        }
    }
    fn observe_current_native_range(
        &self,
        destination: &ClusterNodeId,
        request: &crate::distribution_native_read::NativeRangeReadProbeRequest,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_native_read::NativeRangeReadObservation> {
        self.observe_current_native_range(destination, request, parent)
    }
    fn observe_native_completion_observation(
        &self,
        destination: &ClusterNodeId,
        request: &crate::distribution_range_recovery::NativeCompletionRequest,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_recovery::NativeCompletionObservation> {
        self.observe_native_completion_observation(destination, request, parent)
    }
    fn prepare_native_ready_observation(
        &self,
        destination: &ClusterNodeId,
        request: &crate::distribution_range_recovery::NativeReadyRequest,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_recovery::NativeReadyObservation> {
        self.prepare_native_ready_observation(destination, request, parent)
    }
    fn observe_native_ready_observation(
        &self,
        destination: &ClusterNodeId,
        request: &crate::distribution_range_recovery::NativeReadyRequest,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_recovery::NativeReadyObservation> {
        self.observe_native_ready_observation(destination, request, parent)
    }

    fn recovery_historical_command_observation(
        &self,
        destination: &ClusterNodeId,
        request: &crate::distribution_range_recovery::RecoveryHistoricalCommandRequest,
        apply: bool,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_recovery::RecoveryHistoryObservation> {
        self.recovery_historical_command_observation(destination, request, apply, parent)
    }

    fn recovery_sparse_historical_command_observation(
        &self,
        destination: &ClusterNodeId,
        request: &crate::distribution_range_recovery::RecoveryHistoricalCommandRequest,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_recovery::RecoveryHistoryObservation> {
        self.recovery_sparse_historical_command_observation(destination, request, parent)
    }

    fn validate_native_command_pre_admission(
        &self,
        destinations: &[ClusterNodeId],
        command: &RangeWriteCommand,
    ) -> Result<()> {
        use crate::distribution_range_consensus::{
            validate_native_json_size, validate_native_recovery_command_size,
            MIN_NATIVE_RECOVERY_FRAME_BYTES,
        };
        validate_native_recovery_command_size(command)?;
        if self.config.max_frame_bytes < MIN_NATIVE_RECOVERY_FRAME_BYTES {
            return Err(transport_error(
                "native recovery requires configured max_frame_bytes >= 4MiB; legacy transport limits are unchanged",
            ));
        }
        for destination in destinations {
            for request in [
                NativeCommandRequestRef::PrepareRangeWrite { command },
                NativeCommandRequestRef::CommitRangeWrite { command },
                NativeCommandRequestRef::CertifyRangeWrite { command },
                NativeCommandRequestRef::ApplyRangeWrite { command },
                NativeCommandRequestRef::AbortRangeWrite { command },
            ] {
                let envelope = ClusterDataRequestEnvelope {
                    expected_native_destination: None,
                    protocol_version: CLUSTER_DATA_PROTOCOL_VERSION,
                    cluster_id: self.cluster_id.clone(),
                    caller_node_id: self.caller_node_id.clone(),
                    destination_node_id: destination.clone(),
                    // Conservative width without consuming a live request ID.
                    request_id: u64::MAX,
                    request,
                };
                validate_native_json_size(&envelope, self.config.max_frame_bytes)?;
            }
        }
        Ok(())
    }

    fn recovery_fenced_history_observation(
        &self,
        destination: &ClusterNodeId,
        request: &crate::distribution_range_recovery::RecoveryFencedProbeRequest,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_recovery::RecoveryHistoryObservation> {
        self.recovery_fenced_history_observation(destination, request, parent)
    }
    fn recovery_epoch_fence_observation(
        &self,
        destination: &ClusterNodeId,
        request: &crate::distribution_range_recovery::RecoveryEpochFenceRequest,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_recovery::RecoveryFenceObservation> {
        self.recovery_epoch_fence_observation(destination, request, parent)
    }

    fn install_range_backup_fence(
        &self,
        destination: &ClusterNodeId,
        plan_id: Uuid,
        range_id: RangeId,
        range_epoch: u64,
        installed_at_ms: u64,
        expires_at_ms: u64,
    ) -> Result<RangeWriteProgress> {
        match self.call(
            destination,
            ClusterDataRequest::InstallRangeBackupFence {
                plan_id,
                range_id,
                range_epoch,
                installed_at_ms,
                expires_at_ms,
            },
        )? {
            ClusterDataResponse::RangeWriteProgress(progress) => Ok(progress),
            response => Err(unexpected_response("range backup fence progress", response)),
        }
    }

    fn release_range_backup_fence(
        &self,
        destination: &ClusterNodeId,
        plan_id: Uuid,
        range_id: RangeId,
        range_epoch: u64,
    ) -> Result<bool> {
        match self.call(
            destination,
            ClusterDataRequest::ReleaseRangeBackupFence {
                plan_id,
                range_id,
                range_epoch,
            },
        )? {
            ClusterDataResponse::RangeBackupFenceReleased(released) => Ok(released),
            response => Err(unexpected_response("range backup fence release", response)),
        }
    }

    fn range_write_progress(
        &self,
        destination: &ClusterNodeId,
        range_id: crate::distribution::RangeId,
        range_epoch: u64,
    ) -> Result<RangeWriteProgress> {
        match self.call(
            destination,
            ClusterDataRequest::RangeWriteProgress {
                range_id,
                range_epoch,
            },
        )? {
            ClusterDataResponse::RangeWriteProgress(progress) => Ok(progress),
            response => Err(unexpected_response("range-write progress", response)),
        }
    }

    fn apply_range_write_repair(
        &self,
        destination: &ClusterNodeId,
        batch: &RangeWriteRepairBatch,
        limits: &RangeWriteRepairLimits,
    ) -> Result<RangeWriteProgress> {
        match self.call(
            destination,
            ClusterDataRequest::ApplyRangeWriteRepair {
                batch: batch.clone(),
                limits: *limits,
            },
        )? {
            ClusterDataResponse::RangeWriteProgress(progress) => Ok(progress),
            response => Err(unexpected_response("range-write repair progress", response)),
        }
    }

    fn fetch_range_write_repair(
        &self,
        source: &ClusterNodeId,
        range_id: crate::distribution::RangeId,
        range_epoch: u64,
        previous_resolved_index: u64,
        limits: &RangeWriteRepairLimits,
    ) -> Result<RangeWriteRepairBatch> {
        match self.call(
            source,
            ClusterDataRequest::FetchRangeWriteRepair {
                range_id,
                range_epoch,
                previous_resolved_index,
                limits: *limits,
            },
        )? {
            ClusterDataResponse::RangeWriteRepair(batch) => Ok(batch),
            response => Err(unexpected_response("range-write repair batch", response)),
        }
    }

    fn probe_range_write(
        &self,
        source: &ClusterNodeId,
        range_id: crate::distribution::RangeId,
        range_epoch: u64,
        index: u64,
    ) -> Result<RangeWriteProbe> {
        match self.call(
            source,
            ClusterDataRequest::ProbeRangeWrite {
                range_id,
                range_epoch,
                index,
            },
        )? {
            ClusterDataResponse::RangeWriteProbe(probe) => Ok(probe),
            response => Err(unexpected_response("range-write probe", response)),
        }
    }

    fn prepare_range_write(
        &self,
        destination: &ClusterNodeId,
        command: &RangeWriteCommand,
    ) -> Result<RangeWriteAck> {
        match self.call(
            destination,
            ClusterDataRequest::PrepareRangeWrite {
                command: command.clone(),
            },
        )? {
            ClusterDataResponse::RangeWrite(ack) => Ok(ack),
            response => Err(unexpected_response("range-write acknowledgement", response)),
        }
    }

    fn commit_range_write(
        &self,
        destination: &ClusterNodeId,
        command: &RangeWriteCommand,
    ) -> Result<RangeWriteAck> {
        match self.call(
            destination,
            ClusterDataRequest::CommitRangeWrite {
                command: command.clone(),
            },
        )? {
            ClusterDataResponse::RangeWrite(ack) => Ok(ack),
            response => Err(unexpected_response("range-write acknowledgement", response)),
        }
    }

    fn certify_range_write(
        &self,
        destination: &ClusterNodeId,
        command: &RangeWriteCommand,
    ) -> Result<RangeWriteAck> {
        match self.call(
            destination,
            ClusterDataRequest::CertifyRangeWrite {
                command: command.clone(),
            },
        )? {
            ClusterDataResponse::RangeWrite(ack) => Ok(ack),
            response => Err(unexpected_response("range-write acknowledgement", response)),
        }
    }

    fn apply_range_write(
        &self,
        destination: &ClusterNodeId,
        command: &RangeWriteCommand,
    ) -> Result<RangeWriteAck> {
        match self.call(
            destination,
            ClusterDataRequest::ApplyRangeWrite {
                command: command.clone(),
            },
        )? {
            ClusterDataResponse::RangeWrite(ack) => Ok(ack),
            response => Err(unexpected_response("range-write acknowledgement", response)),
        }
    }

    fn abort_range_write(
        &self,
        destination: &ClusterNodeId,
        command: &RangeWriteCommand,
    ) -> Result<RangeWriteAck> {
        match self.call(
            destination,
            ClusterDataRequest::AbortRangeWrite {
                command: command.clone(),
            },
        )? {
            ClusterDataResponse::RangeWrite(ack) => Ok(ack),
            response => Err(unexpected_response("range-write acknowledgement", response)),
        }
    }
}

impl RangeDigestTransport for TcpClusterRelocationTransport {
    fn advance_range_digest(
        &self,
        destination: &ClusterNodeId,
        range_id: RangeId,
        range_epoch: u64,
        session_id: Uuid,
        expected_checksum_sha256: Option<&str>,
        limits: &RangeDigestLimits,
        now_ms: u64,
    ) -> Result<RangeDigestState> {
        let _ = now_ms;
        match self.call(
            destination,
            ClusterDataRequest::AdvanceRangeDigest {
                range_id,
                range_epoch,
                session_id,
                expected_checksum_sha256: expected_checksum_sha256.map(str::to_string),
                limits: *limits,
            },
        )? {
            ClusterDataResponse::RangeDigestState(state) => Ok(state),
            response => Err(unexpected_response("range digest state", response)),
        }
    }

    fn export_range_digest_bucket(
        &self,
        destination: &ClusterNodeId,
        range_id: RangeId,
        range_epoch: u64,
        session_id: Uuid,
        bucket: u32,
        resume_after_key: Option<&str>,
        limits: &RangeDigestLimits,
        now_ms: u64,
    ) -> Result<RangeDigestBucketScanStep> {
        let _ = now_ms;
        match self.call(
            destination,
            ClusterDataRequest::ExportRangeDigestBucket {
                range_id,
                range_epoch,
                session_id,
                bucket,
                resume_after_key: resume_after_key.map(str::to_string),
                limits: *limits,
            },
        )? {
            ClusterDataResponse::RangeDigestBucket(step) => {
                step.validate(limits)?;
                if step.source_node_id != *destination
                    || step.range_id != range_id
                    || step.range_epoch != range_epoch
                    || step.session_id != session_id
                    || step.bucket != bucket
                    || step.expected_previous_resume.as_deref() != resume_after_key
                {
                    return Err(transport_error(
                        "range digest bucket response identity or cursor mismatch",
                    ));
                }
                Ok(step)
            }
            response => Err(unexpected_response("range digest bucket step", response)),
        }
    }
}

impl RangeDigestRepairTransport for TcpClusterRelocationTransport {
    fn apply_range_digest_repair(
        &self,
        destination: &ClusterNodeId,
        range_id: RangeId,
        range_epoch: u64,
        batch: &RangeDigestRepairBatch,
        limits: &RangeDigestRepairLimits,
        now_ms: u64,
    ) -> Result<RangeDigestRepairState> {
        let _ = now_ms;
        batch.validate(limits)?;
        if batch.destination_node_id != *destination
            || batch.range_id != range_id
            || batch.range_epoch != range_epoch
        {
            return Err(transport_error(
                "range digest repair request identity mismatch",
            ));
        }
        match self.call(
            destination,
            ClusterDataRequest::ApplyRangeDigestRepair {
                range_id,
                range_epoch,
                batch: batch.clone(),
                limits: *limits,
            },
        )? {
            ClusterDataResponse::RangeDigestRepairState(state) => {
                state.validate(limits)?;
                state.validate_batch_identity(batch)?;
                if state.applied_batches != batch.sequence
                    || state.last_batch_sha256.as_deref() != Some(batch.checksum_sha256.as_str())
                {
                    return Err(transport_error(
                        "range digest repair response sequence mismatch",
                    ));
                }
                Ok(state)
            }
            response => Err(unexpected_response("range digest repair state", response)),
        }
    }
}

impl TcpClusterRelocationTransport {
    pub(crate) fn export_native_learner_schema(
        &self,
        destination: &ClusterNodeId,
        range: &RangeDescriptor,
        parent: &CancellationToken,
    ) -> Result<ClusterSchemaBundle> {
        parent.check()?;
        let reply = self.call_cancellable(
            parent,
            destination,
            ClusterDataRequest::ExportSchemaBundle {
                range_id: range.id,
                range_epoch: range.epoch,
            },
        )?;
        let ClusterDataResponse::SchemaBundle(bundle) = reply else {
            return Err(transport_error(
                "native schema source returned another response",
            ));
        };
        crate::distribution_range_consensus::validate_native_json_size(&bundle, 2 * 1024 * 1024)?;
        bundle.verify()?;
        parent.check()?;
        Ok(bundle)
    }
}

impl ClusterRelocationTransport for TcpClusterRelocationTransport {
    fn prepare_learner(
        &mut self,
        relocation: &RangeRelocation,
        range: &RangeDescriptor,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        cancellation.check()?;
        let bundle = match self.call_cancellable(
            cancellation,
            &range.leader,
            ClusterDataRequest::ExportSchemaBundle {
                range_id: range.id,
                range_epoch: range.epoch,
            },
        )? {
            ClusterDataResponse::SchemaBundle(bundle) => bundle,
            response => return Err(unexpected_response("cluster schema bundle", response)),
        };
        cancellation.check()?;
        match self.call_cancellable(
            cancellation,
            &relocation.target,
            ClusterDataRequest::InstallSchemaBundle {
                relocation: relocation.clone(),
                range: range.clone(),
                bundle,
            },
        )? {
            ClusterDataResponse::Ack => {}
            response => return Err(unexpected_response("schema install ack", response)),
        }
        cancellation.check()?;
        match self.call_cancellable(
            cancellation,
            &relocation.target,
            ClusterDataRequest::PrepareLearner {
                relocation: relocation.clone(),
            },
        )? {
            ClusterDataResponse::Ack => Ok(()),
            response => Err(unexpected_response("ack", response)),
        }
    }

    fn copy_snapshot_step(
        &mut self,
        relocation: &RangeRelocation,
        range: &RangeDescriptor,
        options: &RangeSnapshotOptions,
        cancellation: &CancellationToken,
    ) -> Result<SnapshotCopyProgress> {
        cancellation.check()?;
        let source = range.leader.clone();
        let step = match self.call_cancellable(
            cancellation,
            &source,
            ClusterDataRequest::ExportSnapshot {
                relocation: relocation.clone(),
                range: range.clone(),
                options: options.clone(),
            },
        )? {
            ClusterDataResponse::SnapshotStep(step) => step,
            response => return Err(unexpected_response("snapshot step", response)),
        };
        cancellation.check()?;
        match self.call_cancellable(
            cancellation,
            &relocation.target,
            ClusterDataRequest::ApplySnapshot {
                relocation: relocation.clone(),
                range: range.clone(),
                step,
            },
        )? {
            ClusterDataResponse::SnapshotProgress(progress) => Ok(progress),
            response => Err(unexpected_response("snapshot progress", response)),
        }
    }

    fn catch_up_step(
        &mut self,
        relocation: &RangeRelocation,
        range: &RangeDescriptor,
        max_commit_frames: usize,
        cancellation: &CancellationToken,
    ) -> Result<CatchUpProgress> {
        cancellation.check()?;
        let durable = match self.call_cancellable(
            cancellation,
            &relocation.target,
            ClusterDataRequest::LearnerWatermark {
                relocation: relocation.clone(),
            },
        )? {
            ClusterDataResponse::LearnerWatermark(watermark) => watermark,
            response => return Err(unexpected_response("learner watermark", response)),
        };
        cancellation.check()?;
        let batch = match self.call_cancellable(
            cancellation,
            &range.leader,
            ClusterDataRequest::ExportCatchUp {
                relocation: Some(relocation.clone()),
                range: range.clone(),
                durable_commit_sequence: durable,
                max_commit_frames,
            },
        )? {
            ClusterDataResponse::CatchUpBatch(batch) => batch,
            response => return Err(unexpected_response("catch-up batch", response)),
        };
        cancellation.check()?;
        match self.call_cancellable(
            cancellation,
            &relocation.target,
            ClusterDataRequest::ApplyCatchUp {
                relocation: relocation.clone(),
                range: range.clone(),
                batch,
            },
        )? {
            ClusterDataResponse::CatchUpProgress(progress) => Ok(progress),
            response => Err(unexpected_response("catch-up progress", response)),
        }
    }

    fn cleanup_source(
        &mut self,
        relocation: &RangeRelocation,
        range: &RangeDescriptor,
        resume_after_key: Option<&str>,
        max_records: usize,
        cancellation: &CancellationToken,
    ) -> Result<CleanupProgress> {
        cancellation.check()?;
        let progress = if let Some(source) = relocation.source.as_ref() {
            match self.call_cancellable(
                cancellation,
                source,
                ClusterDataRequest::CleanupSource {
                    relocation: relocation.clone(),
                    range: range.clone(),
                    resume_after_key: resume_after_key.map(str::to_string),
                    max_records,
                },
            )? {
                ClusterDataResponse::CleanupProgress(progress) => progress,
                response => return Err(unexpected_response("cleanup progress", response)),
            }
        } else {
            CleanupProgress {
                resume_after_key: None,
                records_deleted: relocation.cleanup_records_deleted,
                completed: true,
            }
        };
        if progress.completed {
            cancellation.check()?;
            match self.call_cancellable(
                cancellation,
                &relocation.target,
                ClusterDataRequest::CompleteRelocation {
                    relocation: relocation.clone(),
                },
            )? {
                ClusterDataResponse::Ack => {}
                response => return Err(unexpected_response("ack", response)),
            }
        }
        Ok(progress)
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn native_read_own_budget_is_limited_to_strong_and_enforced_metadata() {
        use crate::distribution_native_read::{NativeEventGetRequest, NativeEventReadMode};
        let mut get = NativeEventGetRequest {
            version: 1,
            mode: NativeEventReadMode::Strong,
            business_request_id: Uuid::new_v4(),
            challenge: Uuid::new_v4(),
            range_id: RangeId::new(1).unwrap(),
            range_epoch: 1,
            namespace: "items".into(),
            key: "key".into(),
            budget_ms: 5_000,
        };
        let metadata = ClusterDataRequest::MetadataReadAcquire {
            request: MetadataReadAcquireRequest {
                protocol_version: METADATA_READ_ACQUISITION_PROTOCOL_VERSION,
                acquisition_id: Uuid::new_v4(),
                read_request_id: get.business_request_id,
                requester_node_id: ClusterNodeId::new("n1").unwrap(),
                requester_incarnation: 1,
                range_id: get.range_id,
                range_epoch: 1,
                budget_ms: 4_000,
            },
        };
        assert_eq!(
            served_budget(&ClusterDataRequest::NativeEventGet(get.clone()), false),
            Some(Duration::from_secs(5))
        );
        get.mode = NativeEventReadMode::DeploymentDefault;
        assert_eq!(
            served_budget(&ClusterDataRequest::NativeEventGet(get.clone()), true),
            None
        );
        assert_eq!(
            served_budget(
                &ClusterDataRequest::ApplicationEvent(get.legacy_request()),
                true
            ),
            None
        );
        assert_eq!(served_budget(&metadata, false), None);
        assert_eq!(served_budget(&metadata, true), Some(Duration::from_secs(4)));
        assert_eq!(served_budget(&ClusterDataRequest::Ping, true), None);
    }

    #[test]
    fn strong_served_window_reserves_reply_margin_and_obeys_short_parent() {
        use crate::distribution_native_read::{NativeEventGetRequest, NativeEventReadMode};
        let now = Instant::now();
        let network = now + Duration::from_secs(2);
        let served = served_deadline(network, 5_000, now);
        let served_work = Duration::from_secs(5) - SERVED_REPLY_MARGIN;
        assert_eq!(served, now + served_work);
        assert_eq!(served_deadline(network, 10_000, now), served);
        assert_eq!(served_deadline(network, 290, now), network);
        let long_network = now + Duration::from_secs(30);
        assert_eq!(served_deadline(long_network, 5_000, now), long_network);

        let get = NativeEventGetRequest {
            version: 1,
            mode: NativeEventReadMode::Strong,
            business_request_id: Uuid::new_v4(),
            challenge: Uuid::new_v4(),
            range_id: RangeId::new(1).unwrap(),
            range_epoch: 1,
            namespace: "items".into(),
            key: "key".into(),
            budget_ms: 5_000,
        };
        let short = Instant::now() + Duration::from_secs(3);
        let parent = CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(short));
        let child = get.cancellation(&parent).unwrap();
        assert_eq!(child.deadline(), Some(short));
        parent.cancel();
        assert!(child.check().is_err());
    }

    #[test]
    fn native_preflight_binds_actual_envelope_and_refuses_small_frame_without_io() {
        use crate::distribution_range_consensus::{
            native_origin_fixture, native_ready_test_command,
        };
        let (_root, _db, topology, _spec) = native_origin_fixture();
        let range = topology.range_for_key("items", "frame").unwrap();
        let caller = range.leader.clone();
        let command = native_ready_test_command(
            topology.cluster_id.clone(),
            range,
            1,
            caller.clone(),
            &crate::db::CommitAdmissionIntent {
                transaction_id: 1,
                mutations: vec![crate::db::CommitAdmissionMutation {
                    collection: "items".into(),
                    record_id: "frame".into(),
                    record: Some(crate::Record::new("frame")),
                }],
            },
        )
        .unwrap();
        let base = ClusterNetworkTransportConfig {
            dev_localhost_plaintext: true,
            ..Default::default()
        };
        let transport = TcpClusterRelocationTransport::new(
            topology.cluster_id.clone(),
            caller.clone(),
            Arc::new(RwLock::new(topology.clone())),
            base,
        )
        .unwrap();
        transport
            .validate_native_command_pre_admission(std::slice::from_ref(&caller), &command)
            .unwrap();
        assert_eq!(transport.next_request_id.load(Ordering::SeqCst), 1);
        let borrowed = ClusterDataRequestEnvelope {
            expected_native_destination: None,
            protocol_version: CLUSTER_DATA_PROTOCOL_VERSION,
            cluster_id: topology.cluster_id.clone(),
            caller_node_id: caller.clone(),
            destination_node_id: caller.clone(),
            request_id: u64::MAX,
            request: NativeCommandRequestRef::CertifyRangeWrite { command: &command },
        };
        let actual = ClusterDataRequestEnvelope {
            expected_native_destination: None,
            protocol_version: CLUSTER_DATA_PROTOCOL_VERSION,
            cluster_id: topology.cluster_id.clone(),
            caller_node_id: caller.clone(),
            destination_node_id: caller.clone(),
            request_id: u64::MAX,
            request: ClusterDataRequest::CertifyRangeWrite {
                command: command.clone(),
            },
        };
        assert_eq!(
            serde_json::to_vec(&borrowed).unwrap(),
            serde_json::to_vec(&actual).unwrap()
        );
        let small = TcpClusterRelocationTransport::new(
            topology.cluster_id.clone(),
            caller.clone(),
            Arc::new(RwLock::new(topology)),
            ClusterNetworkTransportConfig {
                dev_localhost_plaintext: true,
                max_frame_bytes: 64 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(small
            .validate_native_command_pre_admission(std::slice::from_ref(&caller), &command)
            .unwrap_err()
            .to_string()
            .contains("max_frame_bytes >= 4MiB"));
        assert_eq!(small.next_request_id.load(Ordering::SeqCst), 1);
        // No listener exists: both validation paths complete without network I/O.
    }

    #[test]
    fn actual_wrong_listener_route_reports_exact_identity_predicates_and_endpoint() {
        let root = tempfile::tempdir().unwrap();
        let config = crate::DistributionConfig {
            enabled: true,
            cluster_id: ClusterId::new("actual-identity-route-control").unwrap(),
            node_id: ClusterNodeId::new("n1").unwrap(),
            replication_factor: 1,
            initial_ranges: 1,
            transport: ClusterNetworkTransportConfig {
                dev_localhost_plaintext: true,
                io_timeout_ms: 500,
                connect_timeout_ms: 100,
                ..Default::default()
            },
            ..Default::default()
        };
        let mut store = DistributionStore::initialize_at(
            root.path().join("topology"),
            config.clone(),
            false,
            1,
        )
        .unwrap();
        let n2 = ClusterNodeId::new("n2").unwrap();
        store
            .join_node(
                ClusterNode::new(n2.clone(), "127.0.0.1:1", 1, 1_000_000, 1).unwrap(),
                &config.node_id,
                1,
            )
            .unwrap();
        let topology = Arc::new(RwLock::new(store.topology().clone()));
        let database = Arc::new(RwLock::new(
            crate::BicDb::open_with_config(
                root.path().join("data"),
                crate::DbConfig::default().with_fsync(false),
            )
            .unwrap(),
        ));
        let service = Arc::new(Mutex::new(
            ClusterDataNodeService::open(
                config.cluster_id.clone(),
                config.node_id.clone(),
                root.path().join("service"),
                database,
                false,
            )
            .unwrap(),
        ));
        let reservation = TcpListener::bind("127.0.0.1:0").unwrap();
        let reserved_address = reservation.local_addr().unwrap();
        assert_eq!(
            TcpListener::bind(reserved_address).unwrap_err().kind(),
            std::io::ErrorKind::AddrInUse
        );
        let listener = start_cluster_data_server_on_listener_with_metadata_read_provider(
            reservation.try_clone().unwrap(),
            config.transport.clone(),
            topology.clone(),
            service,
            None,
            None,
            None,
            None,
        )
        .unwrap();
        assert_eq!(listener.local_addr(), reserved_address);
        let address = listener.local_addr().to_string();
        // Both expected destinations route to ONE actual n1 listener. This is
        // request/topology DATA, not a forged response or authorization token.
        for id in [&config.node_id, &n2] {
            topology.write().nodes.get_mut(id).unwrap().address = address.clone();
        }
        let transport = TcpClusterRelocationTransport::new(
            config.cluster_id.clone(),
            config.node_id.clone(),
            topology.clone(),
            config.transport.clone(),
        )
        .unwrap();
        transport.ping(&config.node_id).unwrap();
        let wrong_source = transport.ping(&n2).unwrap_err().to_string();
        assert!(
            wrong_source.contains(&format!("resolved_address={address}")),
            "{wrong_source}"
        );
        assert!(wrong_source.contains("matches(protocol=true,cluster=true,source=false,request_id=true,native_source=true)"),"{wrong_source}");
        assert!(wrong_source.contains("source=\"n2\""), "{wrong_source}");
        assert!(wrong_source.contains("source=\"n1\""), "{wrong_source}");
        let mut foreign = topology.read().clone();
        foreign.cluster_id = ClusterId::new("expected-foreign-cluster").unwrap();
        let transport = TcpClusterRelocationTransport::new(
            foreign.cluster_id.clone(),
            config.node_id.clone(),
            Arc::new(RwLock::new(foreign)),
            config.transport,
        )
        .unwrap();
        let wrong_cluster = transport.ping(&config.node_id).unwrap_err().to_string();
        assert!(
            wrong_cluster.contains(&format!("resolved_address={address}")),
            "{wrong_cluster}"
        );
        assert!(wrong_cluster.contains("matches(protocol=true,cluster=false,source=true,request_id=true,native_source=true)"),"{wrong_cluster}");
        listener.join().unwrap();
    }

    #[test]
    fn metadata_read_authority_round_correlates_fresh_wire_and_preserves_legacy_append_shape() {
        let root = tempfile::tempdir().unwrap();
        let config = crate::DistributionConfig {
            enabled: true,
            cluster_id: ClusterId::new("metadata-read-wire").unwrap(),
            node_id: ClusterNodeId::new("n1").unwrap(),
            replication_factor: 1,
            initial_ranges: 1,
            transport: ClusterNetworkTransportConfig {
                dev_localhost_plaintext: true,
                io_timeout_ms: 500,
                connect_timeout_ms: 100,
                ..Default::default()
            },
            ..Default::default()
        };
        let mut distribution = DistributionStore::initialize_at(
            root.path().join("topology"),
            config.clone(),
            false,
            1,
        )
        .unwrap();
        for name in ["n2", "n3"] {
            distribution
                .join_node(
                    ClusterNode::new(
                        ClusterNodeId::new(name).unwrap(),
                        "127.0.0.1:1",
                        1,
                        1_000_000,
                        1,
                    )
                    .unwrap(),
                    &config.node_id,
                    1,
                )
                .unwrap();
        }
        let initial = distribution.topology().clone();
        let n2 = ClusterNodeId::new("n2").unwrap();
        let mut leader = MetadataConsensusStore::open(
            root.path().join("leader"),
            config.cluster_id.clone(),
            config.node_id.clone(),
            initial.clone(),
            false,
        )
        .unwrap();
        let mut follower = MetadataConsensusStore::open(
            root.path().join("follower"),
            config.cluster_id.clone(),
            n2.clone(),
            initial.clone(),
            false,
        )
        .unwrap();
        leader.start_election().unwrap();
        leader
            .become_leader(&BTreeSet::from([config.node_id.clone(), n2.clone()]))
            .unwrap();
        let request = leader.append_request_from(1, 16).unwrap();
        let legacy = serde_json::to_value(ClusterDataRequest::MetadataAppend {
            request: request.clone(),
        })
        .unwrap();
        assert_eq!(
            legacy,
            serde_json::json!({"MetadataAppend":{"request":request}})
        );
        assert!(!legacy.to_string().contains("context_id"));
        let response = follower
            .handle_append_request(leader.append_request_from(1, 16).unwrap())
            .unwrap();
        leader.record_append_response(&n2, &response).unwrap();
        // Apply the committed anchor before binding port zero. No metadata
        // publication is needed for the cache-only test address adjustment.
        follower
            .handle_append_request(leader.append_request_from(1, 16).unwrap())
            .unwrap();
        let follower = Arc::new(Mutex::new(follower));
        let topology = Arc::new(RwLock::new(initial));
        let database = Arc::new(RwLock::new(
            crate::BicDb::open_with_config(
                root.path().join("data"),
                crate::DbConfig::default().with_fsync(false),
            )
            .unwrap(),
        ));
        let service = Arc::new(Mutex::new(
            ClusterDataNodeService::open(
                config.cluster_id.clone(),
                n2.clone(),
                root.path().join("service"),
                database,
                false,
            )
            .unwrap(),
        ));
        let listener = start_cluster_data_server(
            "127.0.0.1:0",
            config.transport.clone(),
            Arc::clone(&topology),
            service,
            None,
            Some(Arc::clone(&follower)),
            None,
        )
        .unwrap();
        topology.write().nodes.get_mut(&n2).unwrap().address = listener.local_addr().to_string();
        let transport = TcpClusterRelocationTransport::new(
            config.cluster_id.clone(),
            config.node_id.clone(),
            topology,
            config.transport.clone(),
        )
        .unwrap();
        let local = transport.local_metadata_read_participant();
        let mut context = leader
            .begin_read_authority(Uuid::now_v7(), Duration::from_secs(1), &local)
            .unwrap();
        let request = leader.read_authority_probe(&context, &n2, 1, 16).unwrap();
        let ack = transport
            .probe_metadata_read_authority(&n2, request)
            .unwrap();
        leader
            .record_read_authority_ack(&mut context, &ack)
            .unwrap();
        let authority = leader.finish_read_authority(context).unwrap();
        assert_eq!(authority.read_index(), 1);
        assert!(authority.applied_index() >= authority.read_index());
        let next = leader
            .begin_read_authority(Uuid::now_v7(), Duration::from_secs(1), &local)
            .unwrap();
        assert!(
            leader.finish_read_authority(next).is_err(),
            "wire reply must not turn into a cached read quorum"
        );
        listener.join().unwrap();
    }

    #[test]
    fn member_heartbeat_envelopes_do_not_wait_for_the_data_service_mutex() {
        let root = tempfile::tempdir().unwrap();
        let config = crate::DistributionConfig {
            enabled: true,
            replication_factor: 1,
            initial_ranges: 1,
            transport: ClusterNetworkTransportConfig {
                io_timeout_ms: 300,
                connect_timeout_ms: 100,
                ..Default::default()
            },
            ..Default::default()
        };
        let store =
            DistributionStore::initialize_at(root.path(), config.clone(), false, 1000).unwrap();
        let topology = Arc::new(RwLock::new(store.topology().clone()));
        let db = Arc::new(RwLock::new(
            crate::BicDb::open_with_config(
                root.path().join("data"),
                crate::DbConfig::default().with_fsync(false),
            )
            .unwrap(),
        ));
        let service = Arc::new(Mutex::new(
            ClusterDataNodeService::open(
                config.cluster_id.clone(),
                config.node_id.clone(),
                root.path().join("service"),
                db,
                false,
            )
            .unwrap(),
        ));
        let listener = start_cluster_data_server(
            "127.0.0.1:0",
            config.transport.clone(),
            Arc::clone(&topology),
            Arc::clone(&service),
            None,
            None,
            None,
        )
        .unwrap();
        topology
            .write()
            .nodes
            .get_mut(&config.node_id)
            .unwrap()
            .address = listener.local_addr().to_string();
        let transport = TcpClusterRelocationTransport::new(
            config.cluster_id.clone(),
            config.node_id.clone(),
            Arc::clone(&topology),
            config.transport.clone(),
        )
        .unwrap();
        // Simulate a long data copy/apply operation. A separate metadata
        // scheduler must still get through authentication and dispatch.
        let _data_busy = service.lock();
        transport.ping(&config.node_id).unwrap();
    }

    #[test]
    fn application_events_reject_registered_learners() {
        let root = tempfile::tempdir().unwrap();
        let config = crate::DistributionConfig {
            enabled: true,
            replication_factor: 1,
            initial_ranges: 1,
            ..Default::default()
        };
        let store =
            DistributionStore::initialize_at(root.path(), config.clone(), false, 1000).unwrap();
        let node = store.topology().nodes[&config.node_id].clone();
        let request = ClusterDataRequest::ApplicationEvent(crate::ClusterEventRequest {
            range_id: store.topology().ranges.values().next().unwrap().id,
            range_epoch: 1,
            operation: crate::ClusterEventOperation::Get {
                namespace: "app".into(),
                key: "event".into(),
            },
        });
        authorize_cluster_data_caller(&node.id, Some(&node), &request, None, true).unwrap();
        let learner = node.as_metadata_learner();
        assert!(
            authorize_cluster_data_caller(&learner.id, Some(&learner), &request, None, true)
                .unwrap_err()
                .to_string()
                .contains("active voting members")
        );
    }

    /// D-1: the relocation data plane was dispatched without the authenticated
    /// caller, so any member holding a valid certificate — not just the
    /// relocation's source — could drive forged snapshot batches into a live
    /// relocation's target, where they persist through
    /// `bypass_commit_admission` + `write_upserts_unchecked`. Every range-write
    /// RPC beside it is leader-fenced; this plane was the one that was not.
    #[test]
    fn relocation_data_plane_rejects_a_non_participant_caller() {
        let topology_root = tempfile::tempdir().unwrap();
        let actor = ClusterNodeId::new("n1").unwrap();
        let cluster_id = ClusterId::new("cluster-a").unwrap();
        let config = crate::DistributionConfig {
            enabled: true,
            cluster_id: cluster_id.clone(),
            node_id: actor.clone(),
            node_address: "127.0.0.1:9441".to_string(),
            node_capacity_bytes: 10_000,
            replication_factor: 2,
            initial_ranges: 4,
            suspect_after_ms: 1_000,
            dead_after_ms: 2_000,
            ..crate::DistributionConfig::default()
        };
        let mut topology =
            DistributionStore::initialize_at(topology_root.path(), config, false, 10).unwrap();
        topology
            .join_node(
                crate::ClusterNode::new(
                    ClusterNodeId::new("n2").unwrap(),
                    "127.0.0.1:9442",
                    1,
                    10_000,
                    20,
                )
                .unwrap(),
                &actor,
                20,
            )
            .unwrap();
        let (_, relocations) = topology
            .start_failure_repair_cycle(
                &crate::RebalanceOptions {
                    max_replica_moves: 1,
                    max_moves_per_node: 1,
                    unknown_range_bytes: 1,
                    ..crate::RebalanceOptions::default()
                },
                &actor,
                30,
            )
            .unwrap();
        let relocation = topology.relocation(relocations[0]).unwrap().clone();
        let range = topology
            .topology()
            .range_by_id(relocation.range_id)
            .unwrap()
            .clone();

        // A member that is neither the range leader, nor the relocation's
        // source, nor its target.
        let outsider = ClusterNodeId::new("n99").unwrap();
        assert!(relocation.target != outsider);
        assert!(relocation.source.as_ref() != Some(&outsider));
        assert!(range.leader != outsider);

        let error =
            validate_relocation_source_caller(&outsider, &relocation, Some(&range)).unwrap_err();
        assert!(
            error.to_string().contains("is not the source"),
            "unexpected refusal: {error}"
        );

        // The relocation is driven from the source side, so the TARGET is not
        // a legitimate caller either. Admitting it would let a compromised
        // learner pull the source's range out through ExportSnapshot /
        // ExportCatchUp, or destroy data on it through CleanupSource.
        assert!(relocation.target != range.leader);
        assert!(relocation.source.as_ref() != Some(&relocation.target));
        let error =
            validate_relocation_source_caller(&relocation.target, &relocation, Some(&range))
                .unwrap_err();
        assert!(
            error.to_string().contains("is not the source"),
            "the target must not be able to drive the source side: {error}"
        );

        // The source side still passes, so a live relocation cannot stall.
        for source in [relocation.source.clone(), Some(range.leader.clone())]
            .into_iter()
            .flatten()
        {
            validate_relocation_source_caller(&source, &relocation, Some(&range))
                .unwrap_or_else(|error| panic!("source {source} must be accepted: {error}"));
        }

        // Metadata leadership is allowed to differ from range leadership, but
        // it authorizes only the exact relocation/range in its committed
        // generation. This is the production path used by the cluster
        // supervisor when the target (or another voter) wins an election.
        let committed = topology.topology().clone();
        let consensus_root = tempfile::tempdir().unwrap();
        let mut consensus = MetadataConsensusStore::open(
            consensus_root.path(),
            cluster_id,
            relocation.target.clone(),
            committed.clone(),
            false,
        )
        .unwrap();
        consensus.start_election().unwrap();
        consensus
            .become_leader(&BTreeSet::from([actor.clone(), relocation.target.clone()]))
            .unwrap();
        let consensus = Arc::new(Mutex::new(consensus));
        let published = RwLock::new(committed.clone());
        validate_relocation_controller_caller(
            &relocation.target,
            &relocation,
            Some(&range),
            Some(&consensus),
            &published,
        )
        .unwrap();

        let mut forged = relocation.clone();
        forged.snapshot_bytes_copied = forged.snapshot_bytes_copied.saturating_add(1);
        let error = validate_relocation_controller_caller(
            &relocation.target,
            &forged,
            Some(&range),
            Some(&consensus),
            &published,
        )
        .unwrap_err();
        assert!(error.to_string().contains("exact committed topology"));

        let mut stale = committed;
        stale.generation = stale.generation.saturating_add(1);
        let stale = RwLock::new(stale);
        let error = validate_relocation_controller_caller(
            &relocation.target,
            &relocation,
            Some(&range),
            Some(&consensus),
            &stale,
        )
        .unwrap_err();
        assert!(error.to_string().contains("consensus topology generation"));
    }
    use super::*;
    use ed25519_dalek::{Signer, SigningKey};
    use std::collections::BTreeSet;

    const CERT_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const CERT_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    fn node(id: &str) -> ClusterNode {
        ClusterNode::new(
            ClusterNodeId::new(id).unwrap(),
            "127.0.0.1:9444",
            1,
            10_000,
            1,
        )
        .unwrap()
    }

    fn heartbeat(fingerprint: Option<&str>) -> ClusterDataRequest {
        ClusterDataRequest::Heartbeat {
            node_id: ClusterNodeId::new("n1").unwrap(),
            incarnation: 1,
            used_bytes: 0,
            capacity_bytes: 10_000,
            labels: BTreeMap::new(),
            tls_certificate_sha256: fingerprint.map(str::to_string),
            now_ms: 2,
        }
    }

    #[test]
    fn signed_schema_stage_requires_metadata_leader_and_returns_durable_receipt() {
        let root = tempfile::tempdir().unwrap();
        let node_id = ClusterNodeId::new("n1").unwrap();
        let cluster_id = ClusterId::new("signed-schema-stage-rpc").unwrap();
        let config = crate::distribution::DistributionConfig {
            enabled: true,
            cluster_id: cluster_id.clone(),
            node_id: node_id.clone(),
            node_address: "127.0.0.1:9444".to_string(),
            replication_factor: 1,
            initial_ranges: 1,
            ..crate::distribution::DistributionConfig::default()
        };
        let distribution = crate::distribution::DistributionStore::initialize_at(
            root.path().join("control"),
            config,
            false,
            1,
        )
        .unwrap();
        let topology = distribution.topology().clone();
        let published = RwLock::new(topology.clone());
        let consensus_root = root.path().join("consensus");
        std::fs::create_dir_all(&consensus_root).unwrap();
        let mut consensus = MetadataConsensusStore::open(
            &consensus_root,
            cluster_id.clone(),
            node_id.clone(),
            topology,
            false,
        )
        .unwrap();
        consensus.start_election().unwrap();
        consensus
            .become_leader(&BTreeSet::from([node_id.clone()]))
            .unwrap();
        let consensus = Arc::new(Mutex::new(consensus));

        let db = Arc::new(RwLock::new(
            crate::BicDb::open_with_config(
                root.path().join("data"),
                crate::DbConfig::default().with_fsync(false),
            )
            .unwrap(),
        ));
        db.write().create_collection("items").unwrap();
        db.write()
            .insert("items", crate::Record::new("kept"))
            .unwrap();
        let base = db.read().schema_compatibility_fingerprint().unwrap();
        let mut base_topology = published.read().clone();
        base_topology.generation += 1;
        base_topology
            .nodes
            .get_mut(&node_id)
            .unwrap()
            .labels
            .insert(
                SCHEMA_COMPATIBILITY_NODE_LABEL.to_string(),
                base.sha256.clone(),
            );
        base_topology.validate().unwrap();
        consensus
            .lock()
            .propose_topology(base_topology.clone())
            .unwrap();
        assert_eq!(
            consensus.lock().committed_topology(),
            &base_topology,
            "the single-voter metadata quorum must commit the base advertisement"
        );
        *published.write() = base_topology;

        let mut desired = crate::BicDb::open_with_config(
            root.path().join("desired"),
            crate::DbConfig::default().with_fsync(false),
        )
        .unwrap();
        desired.create_collection("items").unwrap();
        desired.create_collection("new_items").unwrap();
        let bundle = desired.cluster_schema_bundle().unwrap();
        let signing_key = SigningKey::from_bytes(&[21; 32]);
        let signed_bundle = SignedClusterSchemaBundle {
            format_version: crate::SIGNED_CLUSTER_SCHEMA_BUNDLE_FORMAT_VERSION,
            signature_ed25519_hex: hex::encode(
                signing_key
                    .sign(&bundle.signing_message().unwrap())
                    .to_bytes(),
            ),
            signer_key_id: "release-key".to_string(),
            bundle,
        };
        let service = Mutex::new(
            ClusterDataNodeService::open_with_schema_trust(
                cluster_id,
                node_id.clone(),
                root.path().join("data"),
                Arc::clone(&db),
                BTreeMap::from([(
                    "release-key".to_string(),
                    signing_key.verifying_key().to_bytes(),
                )]),
                crate::ClusterSchemaStageLimits::default(),
                false,
            )
            .unwrap(),
        );

        let request = ClusterDataRequest::StageSignedSchemaBundle {
            signed_bundle: signed_bundle.clone(),
        };
        let wrong_leader = ClusterNodeId::new("n2").unwrap();
        let error = dispatch_cluster_data_request(
            &service,
            None,
            Some(&consensus),
            None,
            &published,
            &wrong_leader,
            request.clone(),
            None,
        )
        .unwrap_err();
        assert!(error.to_string().contains("is not metadata leader"));

        let first = dispatch_cluster_data_request(
            &service,
            None,
            Some(&consensus),
            None,
            &published,
            &node_id,
            request.clone(),
            None,
        )
        .unwrap();
        let second = dispatch_cluster_data_request(
            &service,
            None,
            Some(&consensus),
            None,
            &published,
            &node_id,
            request,
            None,
        )
        .unwrap();
        let (first, second) = match (first, second) {
            (ClusterDataResponse::SchemaStage(first), ClusterDataResponse::SchemaStage(second)) => {
                (first, second)
            }
            responses => panic!("unexpected responses: {responses:?}"),
        };
        first.validate_for(&signed_bundle).unwrap();
        assert_eq!(first, second);
        assert_eq!(first.base_fingerprint_sha256, base.sha256);
        assert_eq!(
            db.read().schema_compatibility_fingerprint().unwrap(),
            base,
            "remote staging must not activate schema"
        );
        assert!(db.read().get("items", "kept").unwrap().is_some());

        let rollout_id = Uuid::now_v7();
        let activation = ClusterDataRequest::AdvanceSignedSchemaActivation {
            rollout_id,
            stage_id: first.stage_id,
            base_fingerprint_sha256: base.sha256.clone(),
            target_fingerprint_sha256: signed_bundle.bundle.fingerprint.sha256.clone(),
        };
        let error = dispatch_cluster_data_request(
            &service,
            None,
            Some(&consensus),
            None,
            &published,
            &node_id,
            activation.clone(),
            None,
        )
        .unwrap_err();
        assert!(error.to_string().contains(
            "do not share the exact committed strict fence or additive compatibility window"
        ));

        let mut window = published.read().clone();
        window
            .open_schema_compatibility_window(
                &BTreeSet::from([node_id.clone()]),
                &base.sha256,
                &signed_bundle.bundle.fingerprint.sha256,
                node_id.clone(),
                10,
            )
            .unwrap();
        consensus.lock().propose_topology(window.clone()).unwrap();
        assert_eq!(consensus.lock().committed_topology(), &window);
        *published.write() = window;

        let wrong_base = ClusterDataRequest::AdvanceSignedSchemaActivation {
            rollout_id,
            stage_id: first.stage_id,
            base_fingerprint_sha256: "cc".repeat(32),
            target_fingerprint_sha256: signed_bundle.bundle.fingerprint.sha256.clone(),
        };
        let error = dispatch_cluster_data_request(
            &service,
            None,
            Some(&consensus),
            None,
            &published,
            &node_id,
            wrong_base,
            None,
        )
        .unwrap_err();
        assert!(error.to_string().contains(
            "do not share the exact committed strict fence or additive compatibility window"
        ));

        let response = dispatch_cluster_data_request(
            &service,
            None,
            Some(&consensus),
            None,
            &published,
            &node_id,
            activation,
            None,
        )
        .unwrap();
        let receipt = match response {
            ClusterDataResponse::SchemaActivation(receipt) => receipt,
            response => panic!("unexpected response: {response:?}"),
        };
        receipt
            .validate_for(&node_id, rollout_id, &first, &signed_bundle)
            .unwrap();
        assert!(receipt.complete());
        assert_eq!(
            db.read().schema_compatibility_fingerprint().unwrap(),
            signed_bundle.bundle.fingerprint
        );
        assert!(db.read().get("items", "kept").unwrap().is_some());
        let reopened_cluster_id = service.lock().cluster_id().clone();
        drop(service);
        let service = Mutex::new(
            ClusterDataNodeService::open_with_schema_trust(
                reopened_cluster_id,
                node_id.clone(),
                root.path().join("data"),
                Arc::clone(&db),
                BTreeMap::from([(
                    "release-key".to_string(),
                    signing_key.verifying_key().to_bytes(),
                )]),
                crate::ClusterSchemaStageLimits::default(),
                false,
            )
            .unwrap(),
        );
        let range_id = published.read().range_for_token(0).unwrap().id;
        require_local_schema_compatibility(&service, &published, range_id).unwrap();

        let finalization = ClusterDataRequest::FinalizeSignedSchemaActivation {
            activation: receipt.clone(),
        };
        let error = dispatch_cluster_data_request(
            &service,
            None,
            Some(&consensus),
            None,
            &published,
            &node_id,
            finalization.clone(),
            None,
        )
        .unwrap_err();
        assert!(error
            .to_string()
            .contains("is not fenced at the completed target"));

        let mut promoted = published.read().clone();
        promoted
            .promote_schema_compatibility_window(
                &BTreeSet::from([node_id.clone()]),
                &base.sha256,
                &signed_bundle.bundle.fingerprint.sha256,
                node_id.clone(),
                11,
            )
            .unwrap();
        consensus.lock().propose_topology(promoted.clone()).unwrap();
        assert_eq!(consensus.lock().committed_topology(), &promoted);
        *published.write() = promoted;
        let error = dispatch_cluster_data_request(
            &service,
            None,
            Some(&consensus),
            None,
            &published,
            &wrong_leader,
            finalization.clone(),
            None,
        )
        .unwrap_err();
        assert!(error.to_string().contains("is not metadata leader"));
        let first_finalization = dispatch_cluster_data_request(
            &service,
            None,
            Some(&consensus),
            None,
            &published,
            &node_id,
            finalization.clone(),
            None,
        )
        .unwrap();
        let retried_finalization = dispatch_cluster_data_request(
            &service,
            None,
            Some(&consensus),
            None,
            &published,
            &node_id,
            finalization,
            None,
        )
        .unwrap();
        let (first_finalization, retried_finalization) =
            match (first_finalization, retried_finalization) {
                (
                    ClusterDataResponse::SchemaFinalization(first),
                    ClusterDataResponse::SchemaFinalization(retried),
                ) => (first, retried),
                responses => panic!("unexpected responses: {responses:?}"),
            };
        first_finalization.validate_for(&node_id, &receipt).unwrap();
        assert_eq!(first_finalization, retried_finalization);
        assert!(!root
            .path()
            .join("data")
            .join(crate::DEFAULT_CLUSTER_SCHEMA_STAGE)
            .exists());
        assert!(!root
            .path()
            .join("data")
            .join(crate::DEFAULT_CLUSTER_SCHEMA_ACTIVATION)
            .exists());
        assert!(root
            .path()
            .join("data")
            .join(crate::DEFAULT_CLUSTER_SCHEMA_FINALIZATION)
            .exists());
    }

    #[test]
    fn data_rpc_schema_fence_checks_advertisement_and_live_database() {
        let root = tempfile::tempdir().unwrap();
        let node_id = ClusterNodeId::new("n1").unwrap();
        let cluster_id = ClusterId::new("schema-fence-rpc").unwrap();
        let config = crate::distribution::DistributionConfig {
            enabled: true,
            cluster_id: cluster_id.clone(),
            node_id: node_id.clone(),
            node_address: "127.0.0.1:9444".to_string(),
            replication_factor: 1,
            initial_ranges: 1,
            ..crate::distribution::DistributionConfig::default()
        };
        let store = crate::distribution::DistributionStore::initialize_at(
            root.path().join("control"),
            config,
            false,
            1,
        )
        .unwrap();
        let mut topology = store.topology().clone();
        let range_id = topology.range_for_token(0).unwrap().id;
        let db = Arc::new(RwLock::new(
            crate::BicDb::open_with_config(
                root.path().join("data"),
                crate::DbConfig::default().with_fsync(false),
            )
            .unwrap(),
        ));
        db.write().create_collection("items").unwrap();
        let actual = db.read().schema_compatibility_fingerprint().unwrap();
        let service = Mutex::new(
            ClusterDataNodeService::open(
                cluster_id,
                node_id.clone(),
                root.path().join("data"),
                db,
                false,
            )
            .unwrap(),
        );
        topology
            .nodes
            .get_mut(&node_id)
            .unwrap()
            .labels
            .insert(SCHEMA_COMPATIBILITY_NODE_LABEL.to_string(), "f".repeat(64));
        let published = RwLock::new(topology);
        let error = require_local_schema_compatibility(&service, &published, range_id).unwrap_err();
        assert!(error.to_string().contains("local"), "{error}");

        published
            .write()
            .nodes
            .get_mut(&node_id)
            .unwrap()
            .labels
            .insert(SCHEMA_COMPATIBILITY_NODE_LABEL.to_string(), actual.sha256);
        require_local_schema_compatibility(&service, &published, range_id).unwrap();
    }

    #[test]
    fn bound_member_rpc_identity_must_match_presented_leaf_certificate() {
        let caller_id = ClusterNodeId::new("n1").unwrap();
        let caller = node("n1").with_tls_certificate_sha256(CERT_A).unwrap();

        authorize_cluster_data_caller(
            &caller_id,
            Some(&caller),
            &ClusterDataRequest::Ping,
            Some(CERT_A),
            false,
        )
        .unwrap();
        let error = authorize_cluster_data_caller(
            &caller_id,
            Some(&caller),
            &ClusterDataRequest::Ping,
            Some(CERT_B),
            false,
        )
        .unwrap_err();
        assert!(error.to_string().contains("does not match membership"));
    }

    #[test]
    fn range_digest_rpc_is_bound_to_member_mtls_identity() {
        let caller_id = ClusterNodeId::new("n1").unwrap();
        let caller = node("n1").with_tls_certificate_sha256(CERT_A).unwrap();
        let session_id = Uuid::new_v4();
        let advance = ClusterDataRequest::AdvanceRangeDigest {
            range_id: RangeId::new(1).unwrap(),
            range_epoch: 1,
            session_id,
            expected_checksum_sha256: None,
            limits: RangeDigestLimits::default(),
        };
        authorize_cluster_data_caller(&caller_id, Some(&caller), &advance, Some(CERT_A), false)
            .unwrap();
        let error =
            authorize_cluster_data_caller(&caller_id, Some(&caller), &advance, Some(CERT_B), false)
                .unwrap_err();
        assert!(error.to_string().contains("does not match membership"));
        assert_eq!(
            advance.range_id_for_schema_fence(),
            Some(RangeId::new(1).unwrap())
        );

        let export = ClusterDataRequest::ExportRangeDigestBucket {
            range_id: RangeId::new(1).unwrap(),
            range_epoch: 1,
            session_id,
            bucket: 7,
            resume_after_key: Some("patients\0patient-00".to_string()),
            limits: RangeDigestLimits::default(),
        };
        authorize_cluster_data_caller(&caller_id, Some(&caller), &export, Some(CERT_A), false)
            .unwrap();
        let error =
            authorize_cluster_data_caller(&caller_id, Some(&caller), &export, Some(CERT_B), false)
                .unwrap_err();
        assert!(error.to_string().contains("does not match membership"));
        assert_eq!(
            export.range_id_for_schema_fence(),
            Some(RangeId::new(1).unwrap())
        );
    }

    #[test]
    fn legacy_member_is_fenced_until_matching_bind_heartbeat() {
        let caller_id = ClusterNodeId::new("n1").unwrap();
        let caller = node("n1");

        let error = authorize_cluster_data_caller(
            &caller_id,
            Some(&caller),
            &ClusterDataRequest::Ping,
            Some(CERT_A),
            false,
        )
        .unwrap_err();
        assert!(error.to_string().contains("must bind"));
        let error = authorize_cluster_data_caller(
            &caller_id,
            Some(&caller),
            &heartbeat(Some(CERT_B)),
            Some(CERT_A),
            false,
        )
        .unwrap_err();
        assert!(error.to_string().contains("must bind"));
        authorize_cluster_data_caller(
            &caller_id,
            Some(&caller),
            &heartbeat(Some(CERT_A)),
            Some(CERT_A),
            false,
        )
        .unwrap();
    }

    #[test]
    fn bootstrap_identity_can_only_register_itself_with_presented_certificate() {
        let caller_id = ClusterNodeId::new("n2").unwrap();
        let learner = node("n2")
            .with_tls_certificate_sha256(CERT_A)
            .unwrap()
            .as_metadata_learner();
        let registration = ClusterDataRequest::RegisterMetadataLearner {
            node: learner,
            now_ms: 2,
        };

        authorize_cluster_data_caller(
            &caller_id,
            None,
            &ClusterDataRequest::FetchBootstrapSnapshot,
            Some(CERT_A),
            false,
        )
        .unwrap();
        authorize_cluster_data_caller(&caller_id, None, &registration, Some(CERT_A), false)
            .unwrap();
        let error =
            authorize_cluster_data_caller(&caller_id, None, &registration, Some(CERT_B), false)
                .unwrap_err();
        assert!(error.to_string().contains("not bound"));
        let error = authorize_cluster_data_caller(
            &caller_id,
            None,
            &ClusterDataRequest::Ping,
            Some(CERT_A),
            false,
        )
        .unwrap_err();
        assert!(error.to_string().contains("not a member"));
    }

    #[test]
    fn staged_rotation_accepts_overlap_but_only_new_heartbeat_activates() {
        let caller_id = ClusterNodeId::new("n1").unwrap();
        let mut caller = node("n1").with_tls_certificate_sha256(CERT_A).unwrap();
        caller.pending_tls_certificate_sha256 = Some(CERT_B.to_string());

        authorize_cluster_data_caller(
            &caller_id,
            Some(&caller),
            &ClusterDataRequest::Ping,
            Some(CERT_B),
            false,
        )
        .unwrap();
        authorize_cluster_data_caller(
            &caller_id,
            Some(&caller),
            &heartbeat(Some(CERT_B)),
            Some(CERT_B),
            false,
        )
        .unwrap();
        let error = authorize_cluster_data_caller(
            &caller_id,
            Some(&caller),
            &heartbeat(Some(CERT_A)),
            Some(CERT_B),
            false,
        )
        .unwrap_err();
        assert!(error.to_string().contains("heartbeat TLS fingerprint"));

        let stage = ClusterDataRequest::StageTlsCertificateRotation {
            node_id: caller_id.clone(),
            next_tls_certificate_sha256:
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc".to_string(),
            now_ms: 3,
        };
        let error =
            authorize_cluster_data_caller(&caller_id, Some(&caller), &stage, Some(CERT_B), false)
                .unwrap_err();
        assert!(error.to_string().contains("active certificate"));
        authorize_cluster_data_caller(
            &caller_id,
            Some(&caller),
            &ClusterDataRequest::AbortTlsCertificateRotation {
                node_id: caller_id.clone(),
                now_ms: 4,
            },
            Some(CERT_B),
            false,
        )
        .unwrap();
    }
}

#[cfg(test)]
mod event_client_retry_tests {
    mod caller_query_budget_tests;
    mod inflight_budget_tests;
    use super::*;
    mod error_preservation_tests;
    use std::time::Instant;

    struct Observed {
        applications: AtomicUsize,
        snapshots: AtomicUsize,
        controller_reads: AtomicUsize,
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum SilentFirst {
        None,
        Application,
        Discovery,
    }

    fn request_after_route_change(
        follower: bool,
        transient_failures: usize,
        silent_first: SilentFirst,
    ) -> (Option<serde_json::Value>, Arc<Observed>) {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let config = crate::DistributionConfig {
            enabled: true,
            node_address: listener.local_addr().unwrap().to_string(),
            initial_ranges: 1,
            replication_factor: 1,
            transport: ClusterNetworkTransportConfig {
                connect_timeout_ms: 100,
                io_timeout_ms: if silent_first == SilentFirst::None {
                    500
                } else {
                    5_000
                },
                ..Default::default()
            },
            ..Default::default()
        };
        let store = DistributionStore::initialize_at(root.path(), config, false, 1000).unwrap();
        let snapshot = ClusterBootstrapSnapshot {
            topology: store.topology().clone(),
            config_template: store.config().clone(),
            metadata_leader_id: None,
        };
        snapshot.validate().unwrap();
        let client = crate::ClusterEventClient::new(store.config(), snapshot.topology.clone())
            .unwrap()
            .with_request_timeout(Duration::from_secs(2))
            .unwrap();
        let max_frame_bytes = store.config().transport.max_frame_bytes;
        let observed = Arc::new(Observed {
            applications: AtomicUsize::new(0),
            snapshots: AtomicUsize::new(0),
            controller_reads: AtomicUsize::new(0),
        });
        let seen = Arc::clone(&observed);
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = Arc::clone(&stop);
        let serving = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut failures = transient_failures;
            let mut discovered = false;
            let mut silent_remaining = silent_first != SilentFirst::None;
            let mut silent = Vec::new();
            let unavailable = || ClusterDataRemoteError {
                code: "temporarily_unavailable".into(),
                message: "metadata election is in progress".into(),
            };
            while !stopping.load(Ordering::SeqCst) {
                let mut stream = match listener.accept() {
                    Ok((stream, _)) => stream,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(Instant::now() < deadline, "event request did not stop");
                        thread::sleep(Duration::from_millis(5));
                        continue;
                    }
                    Err(error) => panic!("RPC accept failed: {error}"),
                };
                stream
                    .set_read_timeout(Some(Duration::from_secs(1)))
                    .unwrap();
                let request: ClusterDataRequestEnvelope =
                    recv_json_frame(&mut stream, max_frame_bytes).unwrap();
                let should_be_silent = silent_remaining
                    && match &request.request {
                        ClusterDataRequest::ApplicationEvent(_)
                        | ClusterDataRequest::NativeEventGet(_) => {
                            silent_first == SilentFirst::Application
                        }
                        ClusterDataRequest::FetchBootstrapSnapshot => {
                            silent_first == SilentFirst::Discovery
                        }
                        _ => false,
                    };
                if should_be_silent {
                    silent_remaining = false;
                    // Accept a complete request but send no response. Wait for
                    // the client itself to close this socket, rather than
                    // restoring availability with a test timer. As on a real
                    // member, one unanswered exchange does not stop the
                    // listener from accepting others meanwhile.
                    silent.push(thread::spawn(move || {
                        stream
                            .set_read_timeout(Some(Duration::from_secs(6)))
                            .unwrap();
                        let mut byte = [0u8; 1];
                        match stream.read(&mut byte) {
                            Ok(0) => {}
                            Err(error)
                                if matches!(
                                    error.kind(),
                                    std::io::ErrorKind::ConnectionReset
                                        | std::io::ErrorKind::UnexpectedEof
                                ) => {}
                            result => {
                                panic!("silent request was not closed by client: {result:?}")
                            }
                        }
                    }));
                    continue;
                }
                let response = match request.request {
                    ClusterDataRequest::NativeEventGet(get) => {
                        seen.applications.fetch_add(1, Ordering::SeqCst);
                        if discovered {
                            Ok(ClusterDataResponse::NativeEventGet(crate::distribution_native_read::NativeEventGetReply::new(
                                &get,crate::distribution_native_read::NativeEventGetResult::LegacyValue {
                                    value:Some(serde_json::json!({"kept":true})).into(),
                                },
                            )))
                        } else {
                            Err(unavailable())
                        }
                    }
                    ClusterDataRequest::ApplicationEvent(_) => {
                        seen.applications.fetch_add(1, Ordering::SeqCst);
                        if discovered {
                            Ok(ClusterDataResponse::ApplicationEvent(
                                crate::ClusterEventResponse::Value {
                                    value: Some(serde_json::json!({"kept": true})),
                                },
                            ))
                        } else {
                            Err(unavailable())
                        }
                    }
                    ClusterDataRequest::FetchBootstrapSnapshot => {
                        seen.snapshots.fetch_add(1, Ordering::SeqCst);
                        if failures > 0 {
                            failures -= 1;
                            Err(unavailable())
                        } else if follower {
                            discovered = true;
                            Ok(ClusterDataResponse::BootstrapSnapshot(snapshot.clone()))
                        } else {
                            Err(ClusterDataRemoteError {
                                code: "legacy_controller".into(),
                                message: "metadata consensus is not active on this node".into(),
                            })
                        }
                    }
                    ClusterDataRequest::FetchTopology => {
                        seen.controller_reads.fetch_add(1, Ordering::SeqCst);
                        if failures > 0 {
                            failures -= 1;
                            Err(unavailable())
                        } else if follower {
                            Err(ClusterDataRemoteError {
                                code: "not_leader".into(),
                                message: "this member is a follower".into(),
                            })
                        } else {
                            discovered = true;
                            Ok(ClusterDataResponse::Topology(snapshot.topology.clone()))
                        }
                    }
                    request => panic!("unexpected discovery request: {request:?}"),
                };
                send_json_frame(
                    &mut stream,
                    &ClusterDataResponseEnvelope {
                        actual_native_source: None,
                        protocol_version: request.protocol_version,
                        cluster_id: request.cluster_id,
                        source_node_id: request.destination_node_id,
                        request_id: request.request_id,
                        response,
                    },
                    max_frame_bytes,
                )
                .unwrap();
            }
            for exchange in silent {
                exchange.join().unwrap();
            }
        });
        let result = client.get("retry", "kept");
        stop.store(true, Ordering::SeqCst);
        serving.join().unwrap();
        (result.unwrap(), observed)
    }

    #[test]
    fn transient_topology_refresh_does_not_abort_an_event_request() {
        let (value, observed) = request_after_route_change(false, 2, SilentFirst::None);
        assert_eq!(value, Some(serde_json::json!({"kept": true})));
        assert_eq!(observed.applications.load(Ordering::SeqCst), 2);
        assert!(observed.controller_reads.load(Ordering::SeqCst) >= 2);
    }

    #[test]
    fn a_known_follower_can_supply_committed_route_discovery() {
        let (value, observed) = request_after_route_change(true, 0, SilentFirst::None);
        assert_eq!(value, Some(serde_json::json!({"kept": true})));
        assert_eq!(observed.applications.load(Ordering::SeqCst), 2);
        assert_eq!(observed.snapshots.load(Ordering::SeqCst), 1);
        assert_eq!(observed.controller_reads.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn legacy_metadata_controllers_remain_usable_for_discovery() {
        let (value, observed) = request_after_route_change(false, 0, SilentFirst::None);
        assert_eq!(value, Some(serde_json::json!({"kept": true})));
        assert_eq!(observed.snapshots.load(Ordering::SeqCst), 1);
        assert_eq!(observed.controller_reads.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn silent_event_route_leaves_budget_for_discovery_and_retry() {
        let started = Instant::now();
        let (value, _) = request_after_route_change(true, 0, SilentFirst::Application);
        assert_eq!(value, Some(serde_json::json!({"kept": true})));
        assert!(started.elapsed() < Duration::from_millis(2500));
    }

    #[test]
    fn silent_discovery_member_cannot_exhaust_the_retry_budget() {
        let started = Instant::now();
        let (value, _) = request_after_route_change(true, 0, SilentFirst::Discovery);
        assert_eq!(value, Some(serde_json::json!({"kept": true})));
        assert!(started.elapsed() < Duration::from_millis(2500));
    }

    /// One member that always serves discovery promptly. Its FIRST
    /// application request (an append, or a typed read when `read`) is
    /// answered only after `first_reply_after` (never when `None`); every
    /// later one is refused at once, as a range leader refuses a second
    /// command while the first is still being committed.
    fn request_to_working_leader(
        request_timeout: Duration,
        first_reply_after: Option<Duration>,
        read: bool,
    ) -> (Result<serde_json::Value>, Duration, usize) {
        let root = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let config = crate::DistributionConfig {
            enabled: true,
            node_address: listener.local_addr().unwrap().to_string(),
            initial_ranges: 1,
            replication_factor: 1,
            transport: ClusterNetworkTransportConfig {
                connect_timeout_ms: 100,
                io_timeout_ms: 10_000,
                ..Default::default()
            },
            ..Default::default()
        };
        let store = DistributionStore::initialize_at(root.path(), config, false, 1000).unwrap();
        let snapshot = ClusterBootstrapSnapshot {
            topology: store.topology().clone(),
            config_template: store.config().clone(),
            metadata_leader_id: None,
        };
        snapshot.validate().unwrap();
        let client = crate::ClusterEventClient::new(store.config(), snapshot.topology.clone())
            .unwrap()
            .with_request_timeout(request_timeout)
            .unwrap();
        let max_frame_bytes = store.config().transport.max_frame_bytes;
        let applications = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&applications);
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = Arc::clone(&stop);
        let serving = thread::spawn(move || {
            while !stopping.load(Ordering::SeqCst) {
                let mut stream = match listener.accept() {
                    Ok((stream, _)) => stream,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                        continue;
                    }
                    Err(error) => panic!("RPC accept failed: {error}"),
                };
                let snapshot = snapshot.clone();
                let seen = Arc::clone(&seen);
                // The member keeps serving discovery and later requests
                // while its first application request is still executing.
                thread::spawn(move || {
                    stream.set_nonblocking(false).unwrap();
                    stream
                        .set_read_timeout(Some(Duration::from_secs(2)))
                        .unwrap();
                    let Ok(request) =
                        recv_json_frame::<ClusterDataRequestEnvelope>(&mut stream, max_frame_bytes)
                    else {
                        return;
                    };
                    let response = match request.request {
                        ClusterDataRequest::ApplicationEvent(_)
                        | ClusterDataRequest::NativeEventGet(_) => {
                            if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                                let Some(delay) = first_reply_after else {
                                    // Accepted, never answered: wait for the
                                    // client itself to end the exchange.
                                    stream
                                        .set_read_timeout(Some(Duration::from_secs(20)))
                                        .unwrap();
                                    let _ = stream.read(&mut [0u8; 1]);
                                    return;
                                };
                                thread::sleep(delay);
                                Ok(match request.request {
                                    ClusterDataRequest::NativeEventGet(get) => {
                                        // The member is never told more than
                                        // the caller's whole budget.
                                        assert!(
                                            u128::from(get.budget_ms)
                                                <= request_timeout.as_millis()
                                        );
                                        ClusterDataResponse::NativeEventGet(crate::distribution_native_read::NativeEventGetReply::new(
                                            &get,
                                            crate::distribution_native_read::NativeEventGetResult::LegacyValue {
                                                value: Some(serde_json::json!({"kept": true})).into(),
                                            },
                                        ))
                                    }
                                    _ => ClusterDataResponse::ApplicationEvent(
                                        crate::ClusterEventResponse::Appended { inserted: true },
                                    ),
                                })
                            } else {
                                Err(ClusterDataRemoteError {
                                    code: "cluster_data_operation_failed".into(),
                                    message: "range is still applying a command; busy".into(),
                                })
                            }
                        }
                        ClusterDataRequest::FetchBootstrapSnapshot => {
                            Ok(ClusterDataResponse::BootstrapSnapshot(snapshot))
                        }
                        request => panic!("unexpected request: {request:?}"),
                    };
                    // The client may already have returned.
                    let _ = send_json_frame(
                        &mut stream,
                        &ClusterDataResponseEnvelope {
                            actual_native_source: None,
                            protocol_version: request.protocol_version,
                            cluster_id: request.cluster_id,
                            source_node_id: request.destination_node_id,
                            request_id: request.request_id,
                            response,
                        },
                        max_frame_bytes,
                    );
                });
            }
        });
        let started = Instant::now();
        let result = if read {
            client
                .get("retry", "kept")
                .map(|value| serde_json::json!(value))
        } else {
            client
                .append("retry", "kept", serde_json::json!({"kept": true}))
                .map(|inserted| serde_json::json!(inserted))
        };
        let elapsed = started.elapsed();
        stop.store(true, Ordering::SeqCst);
        serving.join().unwrap();
        (result, elapsed, applications.load(Ordering::SeqCst))
    }

    #[test]
    fn a_leader_still_committing_past_the_attempt_slice_answers_the_same_request() {
        // The first attempt's slice is half of the budget. The leader needs
        // longer than that, and refuses the retries sent meanwhile. Hanging
        // up at the slice would lose the only answer the leader ever gives.
        let (result, elapsed, applications) = request_to_working_leader(
            Duration::from_secs(3),
            Some(Duration::from_millis(1800)),
            false,
        );
        assert_eq!(
            result.unwrap(),
            serde_json::json!(true),
            "the first attempt's own new ACK is returned"
        );
        assert!(elapsed >= Duration::from_millis(1800));
        assert!(elapsed < Duration::from_secs(3));
        assert!(
            applications >= 2,
            "the slice still releases the request to discovery and a retry"
        );
    }

    #[test]
    fn a_read_needing_more_than_half_the_budget_answers_the_same_request() {
        // The read's first slice is half of the budget. The member needs
        // longer, within the budget it was told, and refuses the read sent
        // beside it meanwhile.
        let (result, elapsed, reads) = request_to_working_leader(
            Duration::from_secs(3),
            Some(Duration::from_millis(1800)),
            true,
        );
        assert_eq!(result.unwrap(), serde_json::json!({"kept": true}));
        assert!(elapsed >= Duration::from_millis(1800));
        assert!(elapsed < Duration::from_secs(3));
        assert!(
            reads >= 2,
            "the slice still releases the request to discovery and a retry"
        );
    }

    #[test]
    fn an_exhausted_request_budget_is_not_reported_as_unreachable_members() {
        // Every member answered discovery throughout. The request ran out of
        // budget waiting for its route; that is what the error must say.
        let (result, elapsed, _) = request_to_working_leader(Duration::from_secs(1), None, false);
        let error = result.unwrap_err().to_string();
        assert!(
            !error.contains("no event cluster member is reachable"),
            "members that answered discovery were reported unreachable: {error}"
        );
        assert!(elapsed >= Duration::from_millis(900));
        assert!(elapsed < Duration::from_millis(2500));
    }

    #[test]
    fn permanently_silent_old_leader_refreshes_from_another_member() {
        let root = tempfile::tempdir().unwrap();
        let old_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let new_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        old_listener.set_nonblocking(true).unwrap();
        new_listener.set_nonblocking(true).unwrap();
        let config = crate::DistributionConfig {
            enabled: true,
            node_address: old_listener.local_addr().unwrap().to_string(),
            initial_ranges: 1,
            replication_factor: 1,
            transport: ClusterNetworkTransportConfig {
                connect_timeout_ms: 100,
                io_timeout_ms: 5_000,
                ..Default::default()
            },
            ..Default::default()
        };
        let store = DistributionStore::initialize_at(root.path(), config, false, 1000).unwrap();
        let old_id = store.config().node_id.clone();
        let new_id = ClusterNodeId::new("zz-new-route").unwrap();
        assert!(old_id < new_id, "the silent member must be probed first");
        let mut initial = store.topology().clone();
        let mut member = initial.nodes[&old_id].clone();
        member.id = new_id.clone();
        member.address = new_listener.local_addr().unwrap().to_string();
        initial.nodes.insert(new_id.clone(), member);
        initial.validate().unwrap();
        let mut moved = initial.clone();
        moved.generation += 1;
        let range = moved.ranges.values_mut().next().unwrap();
        range.epoch += 1;
        range.leader = new_id.clone();
        range.replicas[0].node_id = new_id.clone();
        let moved_epoch = range.epoch;
        let snapshot = ClusterBootstrapSnapshot {
            topology: moved,
            config_template: store.config().clone(),
            metadata_leader_id: None,
        };
        snapshot.validate().unwrap();
        let client = crate::ClusterEventClient::new(store.config(), initial)
            .unwrap()
            .with_request_timeout(Duration::from_secs(3))
            .unwrap();
        let max_frame_bytes = store.config().transport.max_frame_bytes;
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = Arc::clone(&stop);
        let old_requests = Arc::new(AtomicUsize::new(0));
        let seen_old = Arc::clone(&old_requests);
        let old_server = thread::spawn(move || {
            let until = Instant::now() + Duration::from_secs(8);
            let mut held = Vec::new();
            while !stopping.load(Ordering::SeqCst) {
                assert!(Instant::now() < until);
                match old_listener.accept() {
                    Ok((stream, _)) => {
                        seen_old.fetch_add(1, Ordering::SeqCst);
                        held.push(stream);
                        assert!(held.len() <= 32);
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                    }
                    Err(error) => panic!("old listener failed: {error}"),
                }
            }
        });
        let stopping = Arc::clone(&stop);
        let served = Arc::new(AtomicUsize::new(0));
        let seen_new = Arc::clone(&served);
        let new_server = thread::spawn(move || {
            let until = Instant::now() + Duration::from_secs(8);
            while !stopping.load(Ordering::SeqCst) {
                assert!(Instant::now() < until);
                let mut stream = match new_listener.accept() {
                    Ok((stream, _)) => stream,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                        continue;
                    }
                    Err(error) => panic!("new listener failed: {error}"),
                };
                stream
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                let request: ClusterDataRequestEnvelope =
                    recv_json_frame(&mut stream, max_frame_bytes).unwrap();
                let response = match request.request {
                    ClusterDataRequest::FetchBootstrapSnapshot => {
                        ClusterDataResponse::BootstrapSnapshot(snapshot.clone())
                    }
                    ClusterDataRequest::NativeEventGet(get) => {
                        assert_eq!(request.destination_node_id, new_id);
                        assert_eq!(get.range_epoch, moved_epoch);
                        seen_new.fetch_add(1, Ordering::SeqCst);
                        ClusterDataResponse::NativeEventGet(crate::distribution_native_read::NativeEventGetReply::new(
                            &get,crate::distribution_native_read::NativeEventGetResult::LegacyValue {
                                value:Some(serde_json::json!({"kept":true})).into(),
                            },
                        ))
                    }
                    ClusterDataRequest::ApplicationEvent(event) => {
                        assert_eq!(request.destination_node_id, new_id);
                        assert_eq!(event.range_epoch, moved_epoch);
                        seen_new.fetch_add(1, Ordering::SeqCst);
                        ClusterDataResponse::ApplicationEvent(crate::ClusterEventResponse::Value {
                            value: Some(serde_json::json!({"kept": true})),
                        })
                    }
                    request => panic!("unexpected healthy member request: {request:?}"),
                };
                send_json_frame(
                    &mut stream,
                    &ClusterDataResponseEnvelope {
                        actual_native_source: None,
                        protocol_version: request.protocol_version,
                        cluster_id: request.cluster_id,
                        source_node_id: request.destination_node_id,
                        request_id: request.request_id,
                        response: Ok(response),
                    },
                    max_frame_bytes,
                )
                .unwrap();
            }
        });
        let started = Instant::now();
        let result = client.get("retry", "kept");
        let elapsed = started.elapsed();
        stop.store(true, Ordering::SeqCst);
        old_server.join().unwrap();
        new_server.join().unwrap();
        assert_eq!(result.unwrap(), Some(serde_json::json!({"kept": true})));
        assert!(elapsed < Duration::from_millis(3500), "{elapsed:?}");
        assert!(old_requests.load(Ordering::SeqCst) >= 2);
        assert_eq!(served.load(Ordering::SeqCst), 1);
    }
}
