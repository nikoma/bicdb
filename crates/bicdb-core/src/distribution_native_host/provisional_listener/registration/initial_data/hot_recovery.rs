//! PROCESS-owned hot DATA maintenance. No finite DataOpen/client call starts
//! this worker. Outside each bounded attempt the worker retains Weak only.
use super::*;
use crate::distribution_consensus::MetadataRecoveryRolePurpose;
use crate::distribution_native_host::{joined_data_handoff::trace_enabled, range_move_trace};
use crate::distribution_range_consensus::{
    NativeHotReplicaBinding, RangeWriteCommand, RangeWriteCoordinator, RangeWriteProgress,
    RangeWriteState, RangeWriteTransport, RecoveryFenceScope,
};
use crate::distribution_range_recovery::{
    NativeCompletionRequest, NativeReadyRequest, RecoveryEpochFenceRequest,
    RecoveryHistoricalCommandRequest, RecoveryRoleAdmission,
};
use crate::distribution_transport::{
    HotRecoveryPeerFailure, HotRecoveryPeerOpen, HotRecoveryPhaseRequest,
};
use std::collections::BTreeSet;
use std::sync::OnceLock;
use std::thread::JoinHandle;

mod replica_debt;
#[cfg(test)]
pub(crate) use replica_debt::NativeHotDebtScheduleHold;
const MAX_JOBS: usize = 64;
/// Idle led ranges passed over by one attempt before it yields to pacing.
const MAX_IDLE_RANGE_SCAN: usize = 64;
/// A non-Fence peer subrequest shorter than this was truncated by THIS
/// sender's nearly exhausted attempt budget. Its socket timeout says nothing
/// about the peer, which answered the previous phase of the same job.
const MIN_UNSTARVED_PEER_IO_MS: u64 = 1000;
/// A phase producer is not started with less than this left in the attempt:
/// it could not finish, and the time it would burn is better spent by the
/// immediately following attempt, which resumes at the same retained phase.
const MIN_PHASE_START_MS: u64 = 1000;
/// Pacing between attempts. While every led range was last seen admitted and
/// nothing is retained, the attempt is a few memory reads, so a new actual
/// origin Pending is noticed quickly; any real work keeps the longer pacing.
const QUIET_PACING: Duration = Duration::from_millis(100);
const WORK_PACING: Duration = Duration::from_millis(500);
/// Commit re-drive attempts that reached no Commit quorum before the
/// forward session is started anyway (it then decides from the members'
/// durable votes, or refuses naming them). A short re-drive is retried first:
/// the session's own fence makes every later Commit refuse.
const MAX_SHORT_COMMIT_REDRIVES: u32 = 20;
/// How a reopened leader's unfinished command is recovered.
#[derive(Debug)]
enum Tail {
    /// Recovered forward (Fence, Certify, Apply, ...).
    Forward,
    /// The original append also left this open an exact next Pending.
    ForwardPending,
    /// The leader's own Commit round is finished first (own Commit vote,
    /// then the original Commit re-sent to every other voter), then the
    /// command is recovered forward like `Forward`.
    Redrive,
    /// Aborted (Fence, AbortResolve, Prepare, ...).
    Abort,
    /// The live origin already durably cleaned up its own rejected write.
    AbortWithNoEffect(String),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Fence,
    Certify,
    Apply,
    /// Abort of a Prepared-only slot: candidate, promises, resolution.
    AbortResolve,
    Prepare,
    Complete,
    Activate,
    Publish,
    Replica,
}
enum JobOutcome {
    Completed,
    TrackAlreadyAdmitted,
}
struct Job {
    scope: RecoveryFenceScope,
    command: RangeWriteCommand,
    range: crate::RangeDescriptor,
    members: Vec<ClusterNodeId>,
    phase: Phase,
    position: usize,
    // Durable successful per-recipient phase facts are scheduling only. Each
    // actual inner QQ and final recovered publisher still reprove authority.
    phase_observed: BTreeSet<ClusterNodeId>,
    semantic_veto: BTreeMap<ClusterNodeId, Phase>,
    peer_retry_after: BTreeMap<ClusterNodeId, Instant>,
    recipient_next: BTreeMap<ClusterNodeId, Phase>,
    replica_binding: Option<NativeHotReplicaBinding>,
    peer_opens: BTreeMap<ClusterNodeId, HotRecoveryPeerOpen>,
    /// The command is aborted (Fence, AbortResolve, Prepare, ...) instead of
    /// recovered forward (Fence, Certify, Apply, Prepare, ...).
    abort: bool,
    /// Checksum of the origin's actual Core no-effect intent, once known.
    abort_candidate: Option<String>,
    /// A fresh session WITHOUT a command (Fence, Prepare, Complete, Activate)
    /// at the origin's fenced native point, for an admitted range one of
    /// whose members holds a durable activation that its current process
    /// never armed (`native_activation_dormant`): such a member refuses the
    /// range until a session activates it in its own open. Nothing is
    /// published: the leader's admission of the range is never withdrawn.
    rearm: bool,
    /// Re-arm only: each fenced member's clean native index (Fence reply).
    fenced: BTreeMap<ClusterNodeId, Option<u64>>,
    /// Diagnostic only: the first error each peer returned in each phase.
    first_peer_errors: BTreeMap<String, String>,
    /// Diagnostic only: the leader's own Commit round was re-driven before
    /// this session's fence.
    commit_redriven: bool,
}
impl Job {
    fn note_peer_error(&mut self, node: &ClusterNodeId, error: &crate::BicDbError) {
        let key = format!("{node}:{:?}", self.phase);
        if self.first_peer_errors.len() < 16 && !self.first_peer_errors.contains_key(&key) {
            let message = error.to_string().chars().take(900).collect::<String>();
            self.first_peer_errors.insert(key, message);
        }
    }
}
#[derive(Default)]
struct State {
    jobs: BTreeMap<crate::RangeId, Job>,
    replica_debts: BTreeMap<crate::RangeId, replica_debt::ReplicaDebt>,
    cursor: usize,
    /// Commit re-drives per range that reached no Commit quorum so far.
    short_commit_redrives: BTreeMap<crate::RangeId, u32>,
    joined_aborts_pending_leadership: BTreeSet<crate::RangeId>,
}
struct MaintenanceSource {
    database: Arc<RwLock<BicDb>>,
    service: Arc<Mutex<ClusterDataNodeService>>,
    provider: Arc<crate::distribution_metadata_read_provider::MetadataReadProvider>,
    transport: Arc<TcpClusterRelocationTransport>,
    node_id: ClusterNodeId,
    ranges: Vec<crate::RangeDescriptor>,
    reopened: bool,
    registered_joined: bool,
}

#[derive(Default)]
struct JoinedRecoveryTrace {
    // Fixed call-site names only. Each keeps the last value and marks changes
    // for the worker to emit after it releases the service and DB guards.
    events: BTreeMap<&'static str, (String, bool)>,
}

pub(in crate::distribution_native_host::provisional_listener::registration) struct NativeHotRecoveryMaintenance
{
    source: MaintenanceSource,
    coordinator: Arc<RangeWriteCoordinator<TcpClusterRelocationTransport>>,
    host: Arc<crate::db::InstalledNativeWriterHostGuard>,
    runtime: Arc<RangeRecoveryRuntime>,
    admission: Arc<NativeInitialDataAdmission>,
    state: Mutex<State>,
    #[cfg(test)]
    debt_schedule_test: Mutex<()>,
    last: Mutex<Option<serde_json::Value>>,
    joined_trace: Option<Mutex<JoinedRecoveryTrace>>,
    // Scheduling hint only: the last attempt found every scanned led range
    // admitted and had no retained job, candidate or replica obligation.
    quiet: AtomicBool,
    stopping: AtomicBool,
    process: OnceLock<CancellationToken>,
    worker: Mutex<Option<JoinHandle<()>>>,
}
fn trace_text(text: &str) -> String {
    // Keep machine-local diagnostics on one line and inside the fixture's
    // bounded trace excerpts. Never format a command or row payload here.
    text.chars()
        .take(180)
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

fn trace_error(error: &crate::BicDbError) -> String {
    trace_text(&error.to_string())
}

impl Drop for NativeHotRecoveryMaintenance {
    fn drop(&mut self) {
        self.request_shutdown();
    }
}
impl NativeHotRecoveryMaintenance {
    pub(super) fn new(owner: &NativeInitialDataHost) -> Result<Arc<Self>> {
        let enrollment = owner
            .enrollment
            .as_ref()
            .ok_or_else(|| invalid("hot DATA owner has no original enrollment"))?;
        let initial = &owner.initial;
        Ok(Self::from_source(
            MaintenanceSource {
                database: initial.seed.database.clone(),
                service: initial.service.clone(),
                provider: initial.provider.clone(),
                transport: initial.transport.clone(),
                node_id: initial.seed.spec.node_id.clone(),
                ranges: initial.seed.spec.initial_ranges.clone(),
                reopened: initial.reopened(),
                registered_joined: false,
            },
            enrollment,
            owner
                .runtime
                .as_ref()
                .ok_or_else(|| invalid("hot DATA owner has no actual runtime"))?,
            owner
                .admission
                .as_ref()
                .ok_or_else(|| invalid("hot DATA owner has no actual admission"))?,
        ))
    }
    pub(in crate::distribution_native_host::provisional_listener::registration) fn for_registered_joined(
        parts: &super::super::registered_replica::RegisteredAssignedParts,
        range: &crate::RangeDescriptor,
        enrollment: &NativeInitialWriterEnrollment,
        admission: &Arc<NativeInitialDataAdmission>,
    ) -> Arc<Self> {
        Self::from_source(
            MaintenanceSource {
                database: parts.factory.database.clone(),
                service: parts.backend.service.clone(),
                provider: parts.backend.provider.clone(),
                transport: parts.backend.transport.clone(),
                node_id: parts.backend.node_id.clone(),
                ranges: vec![range.clone()],
                reopened: false,
                registered_joined: true,
            },
            enrollment,
            &parts.runtime,
            admission,
        )
    }
    fn from_source(
        source: MaintenanceSource,
        enrollment: &NativeInitialWriterEnrollment,
        runtime: &Arc<RangeRecoveryRuntime>,
        admission: &Arc<NativeInitialDataAdmission>,
    ) -> Arc<Self> {
        let joined_trace = (source.registered_joined && trace_enabled())
            .then(|| Mutex::new(JoinedRecoveryTrace::default()));
        Arc::new(Self {
            source,
            joined_trace,
            coordinator: enrollment.coordinator.clone(),
            host: enrollment.guard.clone(),
            runtime: runtime.clone(),
            admission: admission.clone(),
            state: Mutex::new(State::default()),
            #[cfg(test)]
            debt_schedule_test: Mutex::new(()),
            last: Mutex::new(None),
            quiet: AtomicBool::new(false),
            stopping: AtomicBool::new(false),
            process: OnceLock::new(),
            worker: Mutex::new(None),
        })
    }
    pub(in crate::distribution_native_host::provisional_listener::registration) fn note_start_error(
        &self,
        error: &crate::BicDbError,
    ) {
        let message = error.to_string();
        self.record(serde_json::json!({"phase":"start_refused","error":if message.len()<=4096{message}else{"diagnostic exceeds bound".into()},"diagnostic_not_authority":true}));
    }
    /// True once a process token was bound; the worker may hold the original
    /// writer objects from then on.
    pub(super) fn process_bound(&self) -> bool {
        self.process.get().is_some()
    }
    pub(in crate::distribution_native_host::provisional_listener::registration) fn request_shutdown(
        &self,
    ) {
        self.stopping.store(true, Ordering::Release);
        if let Some(token) = self.process.get() {
            token.cancel();
        }
    }
    fn live(&self, token: &CancellationToken) -> Result<()> {
        token.check()?;
        if self.stopping.load(Ordering::Acquire) {
            return Err(invalid("hot DATA maintenance is stopping"));
        }
        self.admission
            .require_listener(&self.source.service, &self.runtime)
    }
    pub(in crate::distribution_native_host::provisional_listener::registration) fn start(
        self: &Arc<Self>,
        process: &CancellationToken,
    ) -> Result<()> {
        self.live(process)?;
        let mut worker = self
            .worker
            .try_lock()
            .ok_or_else(|| invalid("hot DATA worker owner busy"))?;
        if worker.is_some() {
            return Ok(());
        }
        if self.process.get().is_none() {
            let _ = self.process.set(process.child());
        }
        let token = self.process.get().unwrap().clone();
        token.check()?;
        let weak = Arc::downgrade(self);
        let trace_identity = self.joined_trace.as_ref().map(|_| {
            let range = &self.source.ranges[0];
            format!(
                "node={} range={} epoch={} leader={}",
                self.source.node_id, range.id, range.epoch, range.leader
            )
        });
        *worker = Some(std::thread::Builder::new()
            .name("native-hot-data-recovery".into())
            .spawn(move || {
                let started = Instant::now();
                if let Some(identity) = &trace_identity {
                    range_move_trace(started, || format!("joined hot recovery worker_start {identity}"));
                }
                let exit = loop {
                    if token.check().is_err() {
                        break "process_canceled_or_expired";
                    }
                    let start = Instant::now();
                    let Some(owner) = weak.upgrade() else {
                        break "owner_ended";
                    };
                    if owner.stopping.load(Ordering::Acquire) {
                        break "owner_stopping";
                    }
                    let action = token.child_with_deadline(Instant::now() + Duration::from_secs(5));
                    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| owner.tick(&action))) {
                        Ok(Ok(())) => owner.trace_joined("attempt", || "ok".into()),
                        Ok(Err(error)) => owner.trace_joined("attempt", || trace_error(&error)),
                        Err(_) => {
                            owner.record(serde_json::json!({"phase":"panic","scope":"owned exact job retained; no recovered grant","remaining_ms":0}));
                            owner.trace_joined("attempt", || "panic".into());
                        }
                    }
                    if let Some(identity) = &trace_identity {
                        owner.flush_joined_trace(start, identity);
                    }
                    let pacing = if owner.quiet.load(Ordering::Acquire) { QUIET_PACING } else { WORK_PACING };
                    drop(owner);
                    while token.check().is_ok() && start.elapsed() < pacing {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                };
                if let Some(identity) = &trace_identity {
                    range_move_trace(started, || format!("joined hot recovery worker_exit {identity} reason={exit}"));
                }
            })
            .map_err(|e| invalid(&format!("hot DATA worker spawn failed: {e}")))?);
        self.live(process)
    }
    pub(in crate::distribution_native_host::provisional_listener::registration) fn try_join_finished(
        &self,
    ) -> bool {
        let Some(mut worker) = self.worker.try_lock() else {
            return false;
        };
        if worker.as_ref().is_some_and(|w| !w.is_finished()) {
            return false;
        }
        if let Some(worker) = worker.take() {
            let _ = worker.join();
        }
        true
    }
    pub(in crate::distribution_native_host::provisional_listener::registration) fn stop(
        &self,
        parent: &CancellationToken,
    ) -> Result<()> {
        self.request_shutdown();
        while !self.try_join_finished() {
            parent.check()?;
            std::thread::sleep(Duration::from_millis(5));
        }
        Ok(())
    }
    pub(in crate::distribution_native_host::provisional_listener::registration) fn diagnostic(
        &self,
    ) -> Option<serde_json::Value> {
        self.last.try_lock().and_then(|v| v.clone())
    }
    fn trace_joined(&self, event: &'static str, detail: impl FnOnce() -> String) {
        let Some(mut trace) = self
            .joined_trace
            .as_ref()
            .and_then(|trace| trace.try_lock())
        else {
            return;
        };
        let entry = trace.events.entry(event).or_default();
        let message = detail();
        if entry.0 != message {
            *entry = (message, true);
        }
    }
    fn flush_joined_trace(&self, started: Instant, identity: &str) {
        let Some(mut trace) = self
            .joined_trace
            .as_ref()
            .and_then(|trace| trace.try_lock())
        else {
            return;
        };
        let changed = trace
            .events
            .iter_mut()
            .filter_map(|(event, (message, dirty))| {
                std::mem::take(dirty).then(|| (*event, message.clone()))
            })
            .collect::<Vec<_>>();
        drop(trace);
        for (event, message) in changed {
            range_move_trace(started, || {
                format!("joined hot recovery {event} {identity} {message}")
            });
        }
    }
    fn record(&self, value: serde_json::Value) {
        self.trace_joined("snapshot", || {
            let mut fields = format!(
                "phase={} reason={} position={} completed={} phase_members={}",
                value["phase"],
                value["reason"],
                value["position"],
                value["completed"],
                value["phase_observed"]
            );
            if let Some(error) = value["error"].as_str() {
                fields.push_str(&format!(" error={}", trace_text(error)));
            }
            fields
        });
        if let Some((peer, error)) = value["first_peer_errors"]
            .as_object()
            .and_then(|errors| errors.iter().next())
        {
            self.trace_joined("peer_refusal", || {
                format!(
                    "peer_phase={} error={}",
                    trace_text(peer),
                    trace_text(error.as_str().unwrap_or_default())
                )
            });
        }
        #[cfg(test)]
        eprintln!("NATIVE_HOT_DATA_MAINTENANCE {value}");
        if let Some(mut last) = self.last.try_lock() {
            *last = Some(value);
        }
    }
    fn remaining(token: &CancellationToken) -> Result<u64> {
        token.check()?;
        token
            .deadline()
            .and_then(|d| d.checked_duration_since(Instant::now()))
            .filter(|d| !d.is_zero())
            .map(|d| d.as_millis().clamp(1, 5000) as u64)
            .ok_or(crate::BicDbError::QueryTimedOut)
    }
    fn fresh_role(
        &self,
        range: &crate::RangeDescriptor,
        nonce: Uuid,
        purpose: &MetadataRecoveryRolePurpose,
        token: &CancellationToken,
    ) -> Result<RecoveryRoleAdmission> {
        self.live(token)?;
        let actor = self.source.transport.local_metadata_read_participant();
        let business = Uuid::now_v7();
        let challenge = Uuid::now_v7();
        let witness = self.source.provider.witness_recovery_role(
            &actor,
            business,
            range.id,
            range.epoch,
            nonce,
            challenge,
            purpose.clone(),
            token,
        )?;
        RecoveryRoleAdmission::from_witness(
            witness,
            &actor,
            &self.source.node_id,
            business,
            range.id,
            range.epoch,
            nonce,
            challenge,
            purpose,
        )
    }
    fn fresh_role_for_scope(
        &self,
        range: &crate::RangeDescriptor,
        scope: &RecoveryFenceScope,
        parent: &CancellationToken,
    ) -> Result<RecoveryRoleAdmission> {
        let role = self.fresh_role(range, scope.recovery_nonce, &scope.purpose, parent)?;
        scope.require_role(&role)?;
        Ok(role)
    }
    fn fresh_live_tail_role(
        &self,
        range: &crate::RangeDescriptor,
        command: &RangeWriteCommand,
        no_effect_sha256: Option<&str>,
        nonce: Uuid,
        parent: &CancellationToken,
    ) -> Result<RecoveryRoleAdmission> {
        self.live(parent)?;
        let decision = {
            let service = self
                .source
                .service
                .try_lock()
                .ok_or_else(|| invalid("hot recovery intent actual service busy"))?;
            let db = self
                .source
                .database
                .try_read()
                .ok_or_else(|| invalid("hot recovery intent actual DB busy"))?;
            if let Some(expected) = no_effect_sha256 {
                let retained = service.observe_native_abort_no_effect(&db, range, command)?;
                if retained.as_deref() != Some(expected) {
                    return Err(invalid(
                        "hot recovery lost the selected durable no-effect receipt",
                    ));
                }
            }
            service.with_writer_data_domain_store(&db, |store| {
                db.observe_hot_joint_recovery_intent(
                    store,
                    range,
                    command,
                    no_effect_sha256,
                    parent,
                )
            })?
        };
        let purpose =
            decision
                .as_ref()
                .map_or(MetadataRecoveryRolePurpose::NormalRecovery, |decision| {
                    MetadataRecoveryRolePurpose::CurrentJointRecovery {
                        joint_decision_sha256: decision.checksum_sha256().into(),
                    }
                });
        let role = self.fresh_role(range, nonce, &purpose, parent)?;
        if let Some(decision) = decision {
            let members = role.member_credentials();
            if crate::distribution_native_read::canonical_range(role.current_range())
                != crate::distribution_native_read::canonical_range(decision.activation_range())
                || role.restore_activation() != decision.restore_activation()
                || role.expected_schema_sha256() != Some(decision.schema_sha256())
                || members.len() != decision.new_members().len()
                || decision.new_members().iter().any(|(id, expected)| {
                    members.get(id).is_none_or(|member| {
                        member.incarnation != expected.incarnation
                            || member.active_certificate_sha256 != expected.tls_certificate_sha256
                            || member.pending_certificate_sha256
                                != expected.pending_tls_certificate_sha256
                    })
                })
            {
                return Err(invalid(
                    "hot recovery role differs from the protected joint decision",
                ));
            }
        }
        role.require_live_request()?;
        Ok(role)
    }
    /// The command to recover and how.
    fn candidate(
        &self,
        range: &crate::RangeDescriptor,
        token: &CancellationToken,
    ) -> Result<Option<(RangeWriteCommand, Tail)>> {
        self.live(token)?;
        let service = self
            .source
            .service
            .try_lock()
            .ok_or_else(|| invalid("hot candidate actual service busy"))?;
        let db = self
            .source
            .database
            .try_read()
            .ok_or_else(|| invalid("hot candidate actual DB busy"))?;
        let prefix = db.native_range_prefix_observation(range.id)?;
        if prefix.pending_command_index.is_some() && !self.source.reopened {
            // A native Pending may coexist with the original enrolled route.
            // This is candidate discovery and grants no range operation.
            service.with_writer_data_domain_store(&db, |store| {
                let writer = store.native_writer_host_state()?;
                self.host
                    .require_data_domain_origin(&db, &self.coordinator, &writer)?;
                writer.require_range(range)
            })?;
        } else {
            self.host
                .require_for_coordinator(&db, range, &self.coordinator)?;
        }
        if self.source.registered_joined {
            let reason = if prefix.invalidated {
                Some("native_prefix_invalidated")
            } else if prefix.materialized_pending_index.is_some() {
                Some("native_pending_already_materialized")
            } else {
                None
            };
            if let Some(reason) = reason {
                self.record_joined_tail_refusal(
                    range,
                    &prefix,
                    &service.range_write_progress(range.id),
                    reason,
                );
                return Ok(None);
            }
        }
        let Some(index) = prefix.pending_command_index else {
            if self.source.registered_joined {
                return self.joined_unmaterialized_candidate(&service, &db, &prefix, range);
            }
            if let Some((command, own)) =
                self.reopened_committed_candidate(&service, &db, &prefix, range)?
            {
                // Only the leader's own (uncertified) Commit vote: finish its
                // Commit round first.
                let tail = if own == RangeWriteState::Committed {
                    Tail::Redrive
                } else {
                    Tail::Forward
                };
                return Ok(Some((command, tail)));
            }
            let prepared = self.reopened_prepared_candidate(&service, &db, &prefix, range)?;
            if prepared.is_none() && self.source.reopened {
                // Nothing to propose. Name the shape when neither this
                // recovery nor the ordinary reopened leader recovery handles
                // it, so the range is never refused silently.
                let progress = service.range_write_progress(range.id);
                let next = service
                    .probe_range_write_for_peer(
                        range,
                        &self.source.node_id,
                        progress.resolved_through.saturating_add(1),
                    )?
                    .entry
                    .map(|e| e.state);
                let writer_start = service.unfinished_native_writer_start(&db, range)?;
                let tail_state = super::reopened_tail_state(&progress, &prefix, next, writer_start);
                if !matches!(tail_state, "clean" | "native_completed_raw_unresolved") {
                    self.record(serde_json::json!({"phase":"reopened_tail_refused","range_id":range.id,
                        "tail_state":tail_state,"resolved_through":progress.resolved_through,
                        "last_index":progress.last_index,"native_applied_index":prefix.native_applied_index,
                        "unfinished_native_writer_start_index":writer_start,
                        "scope":"no hot recovery candidate for this reopened tail; the range stays refused","diagnostic_not_authority":true}));
                }
            }
            return Ok(prepared);
        };
        if prefix.invalidated
            || prefix.materialized_pending_index.is_some()
            || prefix.native_applied_index.and_then(|r| r.checked_add(1)) != Some(index)
        {
            return Err(invalid("hot original pre-WAL repair requires an actual next unmaterialized native Pending; other recovery remains unsupported"));
        }
        let entry = service
            .probe_range_write_for_peer(range, &self.source.node_id, index)?
            .entry
            .ok_or_else(|| invalid("hot Pending has no retained actual command"))?;
        entry.command.validate()?;
        self.trace_joined("candidate_read", || {
            format!(
                "native_applied={:?} native_pending={index} raw_next_state={:?}",
                prefix.native_applied_index, entry.state
            )
        });
        if !matches!(
            entry.state,
            RangeWriteState::QuorumCommitted | RangeWriteState::Applied
        ) || prefix.pending_command_id.as_deref() != Some(entry.command.command_id.as_str())
            || entry.command.range_epoch != range.epoch
            || entry.command.leader_node_id != self.source.node_id
        {
            return Err(invalid(
                "hot Pending is not this original same-epoch committed command",
            ));
        }
        self.live(token)?;
        Ok(Some((entry.command, Tail::ForwardPending)))
    }
    fn joined_unmaterialized_candidate(
        &self,
        service: &ClusterDataNodeService,
        db: &BicDb,
        prefix: &crate::db::NativeRangePrefixObservation,
        range: &crate::RangeDescriptor,
    ) -> Result<Option<(RangeWriteCommand, Tail)>> {
        let progress = service.range_write_progress(range.id);
        let refuse = |reason| {
            self.record_joined_tail_refusal(range, prefix, &progress, reason);
            Ok(None)
        };
        let Some(applied) = prefix.native_applied_index else {
            return refuse("native_prefix_unavailable");
        };
        let Some(index) = applied.checked_add(1) else {
            return refuse("native_index_exhausted");
        };
        if progress.current_epoch > range.epoch {
            return refuse("raw_epoch_ahead");
        }
        if progress.compacted_through > applied {
            return refuse("raw_compaction_ahead_of_native_prefix");
        }
        if progress.last_index == applied && progress.resolved_through == applied {
            // Raw progress can be clean while an origin slot already exists
            // before Prepare. The live worker cannot mint an abort receipt.
            if service.unfinished_native_writer_start(db, range)?.is_some() {
                return refuse("writer_started_without_raw_prepare");
            }
            return Ok(None);
        }
        if progress.resolved_through != applied || progress.last_index != index {
            return refuse("raw_history_is_not_a_single_unresolved_extension");
        }
        let Some(entry) = service
            .probe_range_write_for_peer(range, &self.source.node_id, index)?
            .entry
        else {
            return refuse("next_raw_command_unavailable");
        };
        if entry.command.range_id != range.id
            || entry.command.index != index
            || entry.command.range_epoch != range.epoch
            || entry.command.leader_node_id != self.source.node_id
        {
            return refuse("next_raw_command_has_different_range_epoch_or_origin");
        }
        entry.command.validate()?;
        self.trace_joined("candidate_read", || format!(
            "native_applied={applied} raw_next={index} raw_next_state={:?} raw_last={} raw_resolved={}",
            entry.state, progress.last_index, progress.resolved_through));
        match entry.state {
            RangeWriteState::Prepared => {
                match service.observe_native_abort_no_effect(db, range, &entry.command)? {
                    Some(receipt) => Ok(Some((entry.command, Tail::AbortWithNoEffect(receipt)))),
                    None => refuse("raw_prepare_has_no_durable_origin_no_effect"),
                }
            }
            // The local raw certificate is already durable. The existing
            // reservation drains local writes, then the fresh fenced quorum
            // proves the decision again.
            RangeWriteState::QuorumCommitted | RangeWriteState::Applied => {
                Ok(Some((entry.command, Tail::Forward)))
            }
            // The original Commit round may still finish. Fencing now could
            // prevent those outstanding Commit votes from becoming durable.
            RangeWriteState::Committed => refuse("raw_commit_lacks_durable_certificate"),
            RangeWriteState::Aborted => refuse("raw_abort_without_matching_native_resolution"),
        }
    }
    fn record_joined_tail_refusal(
        &self,
        range: &crate::RangeDescriptor,
        prefix: &crate::db::NativeRangePrefixObservation,
        progress: &RangeWriteProgress,
        reason: &str,
    ) {
        self.trace_joined("candidate_refused", || format!(
            "reason={reason} native_applied={:?} pending={:?} materialized_pending={:?} raw_last={} raw_resolved={} raw_compacted={} raw_epoch={}",
            prefix.native_applied_index, prefix.pending_command_index, prefix.materialized_pending_index,
            progress.last_index, progress.resolved_through, progress.compacted_through, progress.current_epoch));
        self.record(serde_json::json!({
            "phase": "joined_tail_refused",
            "reason": reason,
            "range_id": range.id,
            "epoch": range.epoch,
            "native_applied_index": prefix.native_applied_index,
            "native_pending_index": prefix.pending_command_index,
            "native_materialized_pending_index": prefix.materialized_pending_index,
            "raw_last_index": progress.last_index,
            "raw_resolved_through": progress.resolved_through,
            "raw_compacted_through": progress.compacted_through,
            "raw_epoch": progress.current_epoch,
            "diagnostic_not_authority": true,
        }));
    }
    /// REOPENED owner only. The earlier process of this node ended after its
    /// own raw log recorded the next command with its own Commit vote or a
    /// commit certificate (Committed/QuorumCommitted/Applied) and before it
    /// wrote the native Pending, so
    /// the native prefix ends just below that command. That command is
    /// never aborted; it may only be recovered forward, which the session's
    /// Certify phase decides from fenced member votes or refuses. It is
    /// proposed to the SAME fenced session as a Pending one (Fence, Certify,
    /// Apply, Prepare, Complete, Activate, Publish), in which every member
    /// re-proves the command from its own durable state. Every other state
    /// (materialized or invalidated prefix, a gap) stays
    /// unsupported and is not proposed.
    fn reopened_committed_candidate(
        &self,
        service: &crate::ClusterDataNodeService,
        db: &crate::BicDb,
        prefix: &crate::db::NativeRangePrefixObservation,
        range: &crate::RangeDescriptor,
    ) -> Result<Option<(RangeWriteCommand, RangeWriteState)>> {
        if !self.source.reopened
            || prefix.invalidated
            || prefix.materialized_pending_index.is_some()
        {
            return Ok(None);
        }
        let Some(index) = prefix.native_applied_index.and_then(|r| r.checked_add(1)) else {
            return Ok(None);
        };
        let progress = service.range_write_progress(range.id);
        if progress.resolved_through.checked_add(1) != Some(index) || progress.last_index < index {
            return Ok(None);
        }
        let Some(entry) = service
            .probe_range_write_for_peer(range, &self.source.node_id, index)?
            .entry
        else {
            return Ok(None);
        };
        entry.command.validate()?;
        // A Committed (uncertified) own vote is proposed too: the session's
        // Certify phase decides it only from a fenced member quorum holding
        // a certificate or Commit votes (`HistoricalCommandDecisionRound`),
        // and refuses otherwise; it is never aborted (its slot is ever-Commit).
        if !matches!(
            entry.state,
            RangeWriteState::Committed
                | RangeWriteState::QuorumCommitted
                | RangeWriteState::Applied
        ) || entry.command.index != index
            || entry.command.range_id != range.id
            || entry.command.range_epoch != range.epoch
            || entry.command.leader_node_id != self.source.node_id
        {
            return Ok(None);
        }
        // Only a slot left by an EARLIER process is taken over; one this
        // open started stays with its own retained admission.
        if db.native_abort_slot_started_this_open(range.id, index) {
            return Ok(None);
        }
        Ok(Some((entry.command, entry.state)))
    }
    /// REOPENED owner only. The earlier process of this node ended after its
    /// own raw log recorded the next command as Prepared and before its own
    /// Commit vote: no member can have committed it (the origin durably marks
    /// its slot ever-Commit before sending Commit to anyone) and Core wrote
    /// nothing for it (application WAL follows the admission ticket, which
    /// follows the local Commit). It is aborted through the existing abort
    /// protocol, whose promise quorum re-proves the absence of any Commit at
    /// every member. Here only the raw shape is selected; the Core producer
    /// of the no-effect intent re-proves the protected slot itself.
    ///
    /// A Prepared slot that is already ever-Commit (the process ended inside
    /// its local Commit) is never aborted: its Commit round is re-driven
    /// (`Tail::Redrive`), since the coordinator chose commit irrevocably.
    fn reopened_prepared_candidate(
        &self,
        service: &crate::ClusterDataNodeService,
        db: &crate::BicDb,
        prefix: &crate::db::NativeRangePrefixObservation,
        range: &crate::RangeDescriptor,
    ) -> Result<Option<(RangeWriteCommand, Tail)>> {
        if !self.source.reopened
            || prefix.invalidated
            || prefix.materialized_pending_index.is_some()
        {
            return Ok(None);
        }
        let Some(index) = prefix.native_applied_index.and_then(|r| r.checked_add(1)) else {
            return Ok(None);
        };
        let progress = service.range_write_progress(range.id);
        if progress.resolved_through.checked_add(1) != Some(index) {
            return Ok(None);
        }
        let prepared = progress.last_index == index;
        let command = if prepared {
            let Some(entry) = service
                .probe_range_write_for_peer(range, &self.source.node_id, index)?
                .entry
            else {
                return Ok(None);
            };
            if entry.state != RangeWriteState::Prepared {
                return Ok(None);
            }
            entry.command
        } else if progress.last_index.checked_add(1) == Some(index) {
            // Ended between the writer-start and the local Prepare: the
            // command exists only in the protected slot.
            let Some(command) = db.native_abort_slot_command(range.id, index)? else {
                return Ok(None);
            };
            command
        } else {
            return Ok(None);
        };
        command.validate()?;
        if command.index != index
            || command.range_id != range.id
            || command.range_epoch != range.epoch
            || command.leader_node_id != self.source.node_id
        {
            return Ok(None);
        }
        // The earlier process ended inside its own local Commit: after the
        // protected slot was marked ever-Commit and before its raw Commit
        // vote was persisted. The origin sends Commit only after that vote
        // is durable, so no member holds a Commit vote or a certificate, and
        // an ever-Commit slot is never aborted. Its Commit round is finished
        // instead (own vote, then the original Commit to the followers).
        if db
            .native_abort_slot_inventory()?
            .iter()
            .any(|s| s.command.range_id == range.id && s.command.index == index && s.ever_commit)
        {
            if !prepared {
                // Not reachable by the write order (the local Prepare
                // precedes the ever-Commit mark); never guessed at.
                return Err(invalid(&format!(
                    "reopened leader slot {index} of range {} is ever-Commit without a raw Prepared entry; the range stays refused",
                    range.id
                )));
            }
            return Ok(Some((command, Tail::Redrive)));
        }
        Ok(Some((command, Tail::Abort)))
    }
    /// An admitted led range needs a fresh re-arm session when one of its
    /// members holds a durable activation that its current process never
    /// armed: this node itself (`native_activation_dormant`, read locally),
    /// or a follower whose re-observation of the converged session refused
    /// for exactly that reason. A retained, not converged session is never
    /// replaced (its physical obligations stay with it). Scheduling only.
    fn rearm_wanted(&self, state: &State, range: &crate::RangeDescriptor) -> bool {
        match state.replica_debts.get(&range.id) {
            Some(debt) if !debt.converged() => return false,
            Some(debt) if debt.rearm_requested() => return true,
            _ => {}
        }
        self.source
            .service
            .try_lock()
            .is_some_and(|service| service.native_activation_dormant(range.id))
    }
    /// The re-arm session's provisional anchor: this origin's own Applied
    /// command at its native point, when its raw log is resolved exactly
    /// there with nothing pending. The anchor is fixed again from the fenced
    /// origin (`anchor_rearm`); every phase reproves the point itself.
    fn rearm_candidate(
        &self,
        range: &crate::RangeDescriptor,
        token: &CancellationToken,
    ) -> Result<Option<RangeWriteCommand>> {
        self.live(token)?;
        let service = self
            .source
            .service
            .try_lock()
            .ok_or_else(|| invalid("hot re-arm candidate actual service busy"))?;
        let db = self
            .source
            .database
            .try_read()
            .ok_or_else(|| invalid("hot re-arm candidate actual DB busy"))?;
        self.host
            .require_for_coordinator(&db, range, &self.coordinator)?;
        let prefix = db.native_range_prefix_observation(range.id)?;
        let Some(index) = prefix.native_applied_index else {
            return Ok(None);
        };
        let progress = service.range_write_progress(range.id);
        if prefix.invalidated
            || prefix.pending_command_index.is_some()
            || prefix.materialized_pending_index.is_some()
            || progress.resolved_through != index
            || progress.last_index != index
        {
            return Ok(None);
        }
        self.own_applied_command(&service, range, index)
    }
    fn own_applied_command(
        &self,
        service: &crate::ClusterDataNodeService,
        range: &crate::RangeDescriptor,
        index: u64,
    ) -> Result<Option<RangeWriteCommand>> {
        let Some(entry) = service
            .probe_range_write_for_peer(range, &self.source.node_id, index)?
            .entry
        else {
            return Ok(None);
        };
        entry.command.validate()?;
        if entry.state != RangeWriteState::Applied
            || entry.command.index != index
            || entry.command.range_id != range.id
            || entry.command.range_epoch != range.epoch
        {
            return Ok(None);
        }
        Ok(Some(entry.command))
    }
    /// After the re-arm Fence: the session's point is the FENCED origin's
    /// clean native index (no admission can move it any more). A follower
    /// fenced at another point is not sent this session's Prepare (it would
    /// refuse it); it is continued as replica debt through the completed
    /// materialization of the anchor command, like any follower that missed
    /// the session's early phases.
    fn anchor_rearm(&self, job: &mut Job) -> Result<()> {
        let origin = &self.source.node_id;
        let index = job.fenced.get(origin).copied().flatten().ok_or_else(|| {
            invalid("hot re-arm: the fenced origin is not at a clean native point")
        })?;
        if index != job.command.index {
            let service = self
                .source
                .service
                .try_lock()
                .ok_or_else(|| invalid("hot re-arm anchor actual service busy"))?;
            job.command = self
                .own_applied_command(&service, &job.range, index)?
                .ok_or_else(|| {
                    invalid("hot re-arm: the fenced origin point is not its own Applied command")
                })?;
        }
        for (node, fenced) in &job.fenced {
            if node != origin
                && *fenced != Some(index)
                && job.recipient_next.get(node) == Some(&Phase::Prepare)
            {
                job.recipient_next.insert(node.clone(), Phase::Certify);
            }
        }
        Ok(())
    }
    pub(super) fn tick(&self, parent: &CancellationToken) -> Result<()> {
        self.live(parent)?;
        let mut state = self
            .state
            .try_lock()
            .ok_or_else(|| invalid("hot DATA maintenance attempt already active"))?;
        let ranges = self
            .source
            .ranges
            .iter()
            .filter(|r| r.leader == self.source.node_id)
            .collect::<Vec<_>>();
        if ranges.is_empty() {
            return Ok(());
        }
        // Retained jobs and new actual origin Pendings come first: idle led
        // ranges are passed over (memory/local reads only) so such a range
        // is not delayed by one pacing interval per idle range. Retained
        // replica obligations keep their previous one-range-per-attempt
        // cadence below.
        let first = state.cursor % ranges.len();
        let mut selected = None;
        // Any path below that does or may do real work clears this first.
        self.quiet.store(false, Ordering::Release);
        let mut quiet = ranges.len() <= MAX_IDLE_RANGE_SCAN;
        for offset in 0..ranges.len().min(MAX_IDLE_RANGE_SCAN) {
            let at = (first + offset) % ranges.len();
            let range = (*ranges[at]).clone();
            #[cfg(test)]
            if crate::distribution_range_consensus::native_abort::test_hot_recovery_frozen(range.id)
            {
                continue;
            }
            if state.jobs.contains_key(&range.id) {
                state.cursor = (at + 1) % ranges.len();
                selected = Some(range);
                break;
            }
            if state.joined_aborts_pending_leadership.contains(&range.id) {
                self.live(parent)?;
                self.coordinator.recover_exact_native_leadership(&range)?;
                state.joined_aborts_pending_leadership.remove(&range.id);
            }
            // SKIP ONLY: this cached scheduling hint never grants APP/Strong
            // or repairs a Pending. Actual Unknown release clears readiness;
            // retained jobs always continue through all fresh proof boundaries.
            // An admitted range is passed over unless one of its members
            // holds a durable activation its current process never armed.
            let rearm = self
                .coordinator
                .initial_data_leader_admission_observed(&range);
            let rearm_requested = rearm && self.rearm_wanted(&state, &range);
            self.trace_joined("admission_snapshot", || {
                format!("recovered_epoch_observed={rearm} rearm_requested={rearm_requested}")
            });
            if rearm && !rearm_requested {
                continue;
            }
            // Do not discard an older session's frozen/uncaught-up physical
            // obligations when another origin failure appears. A separate
            // completed-decision/new-session dominance producer is required.
            // A session whose every follower was last observed activated and
            // at the actual source cut, with no retained veto, has no such
            // obligation left: only that one may be retired below.
            quiet = false;
            if state
                .replica_debts
                .get(&range.id)
                .is_some_and(|debt| !debt.converged())
            {
                state.cursor = (at + 1) % ranges.len();
                return Err(invalid("new origin recovery with retained replica session debt needs explicit continuation; old debt is preserved"));
            }
            let candidate = if rearm {
                self.rearm_candidate(&range, parent)
                    .map(|command| command.map(|command| (command, Tail::Forward)))
            } else {
                self.candidate(&range, parent)
            };
            let (command, tail) = match candidate {
                Ok(Some(candidate)) => candidate,
                Ok(None) => continue,
                Err(error) => {
                    state.cursor = (at + 1) % ranges.len();
                    self.record(serde_json::json!({"phase":"candidate_refused","range_id":range.id,"rearm":rearm,
                        "error":error.to_string().chars().take(4096).collect::<String>(),"diagnostic_not_authority":true}));
                    return Err(error);
                }
            };
            state.cursor = (at + 1) % ranges.len();
            self.trace_joined("candidate_selected", || {
                let recovery = match &tail {
                    Tail::Forward | Tail::ForwardPending => "forward",
                    Tail::Redrive => "redrive",
                    Tail::Abort => "abort",
                    Tail::AbortWithNoEffect(_) => "abort_with_durable_no_effect",
                };
                format!(
                    "command_index={} recovery={recovery} rearm={rearm}",
                    command.index
                )
            });
            let abort = matches!(tail, Tail::Abort | Tail::AbortWithNoEffect(_));
            let commit_redriven = matches!(tail, Tail::Redrive);
            let own_live_pending = matches!(tail, Tail::ForwardPending) && !self.source.reopened;
            let own_live_no_effect =
                matches!(tail, Tail::AbortWithNoEffect(_)) && !self.source.reopened;
            if commit_redriven {
                // BEFORE the fence: every member's Commit refuses while a
                // recovery context of the range is active.
                let outcome = self.redrive_commit_round(&range, &command, parent);
                let short = match outcome {
                    Ok((committed, refused, quorum)) => {
                        self.record(serde_json::json!({"phase":"commit_redrive","range_id":range.id,"command_id":command.command_id,
                            "commit_votes":committed,"quorum":quorum,"refused":refused,"diagnostic_not_authority":true}));
                        committed.len() < quorum
                    }
                    Err(error) => {
                        self.record(serde_json::json!({"phase":"candidate_refused","range_id":range.id,"command_id":command.command_id,
                            "error":error.to_string().chars().take(4096).collect::<String>(),"diagnostic_not_authority":true}));
                        return Err(error);
                    }
                };
                if short {
                    let attempts = state.short_commit_redrives.entry(range.id).or_insert(0);
                    *attempts += 1;
                    if *attempts < MAX_SHORT_COMMIT_REDRIVES {
                        return Err(invalid(&format!(
                            "commit re-drive of range {} command {} reached no Commit quorum (attempt {attempts}); retried before any fence",
                            range.id, command.command_id
                        )));
                    }
                }
                state.short_commit_redrives.remove(&range.id);
            }
            if let Some(retired) = state.replica_debts.remove(&range.id) {
                self.record(
                    retired.diagnostic("converged_session_retired_for_new_actual_origin_pending"),
                );
            }
            if state.jobs.len() + state.replica_debts.len() >= MAX_JOBS {
                return Err(invalid("hot DATA retained job bound exhausted"));
            }
            // The abort candidate is produced BEFORE the fence: a recovery
            // fence freezes the range's mutation gate, and the producer's
            // write carries an ordinary counted lease. No job exists until
            // the actual durable intent does.
            let abort_candidate = if let Tail::AbortWithNoEffect(receipt) = tail {
                Some(receipt)
            } else if abort {
                let mut service = self
                    .source
                    .service
                    .try_lock()
                    .ok_or_else(|| invalid("hot abort candidate actual service busy"))?;
                match service.reopened_native_abort_candidate(&range, &command) {
                    Ok(candidate) => Some(candidate),
                    Err(error) => {
                        drop(service);
                        self.record(serde_json::json!({"phase":"abort_candidate_refused","range_id":range.id,"abort":true,
                            "command_id":command.command_id,"error":error.to_string().chars().take(4096).collect::<String>(),"diagnostic_not_authority":true}));
                        return Err(error);
                    }
                }
            } else {
                None
            };
            let nonce = Uuid::now_v7();
            let no_effect_intent = if own_live_no_effect {
                abort_candidate.as_deref()
            } else {
                None
            };
            let admitted = if own_live_pending || no_effect_intent.is_some() {
                self.fresh_live_tail_role(&range, &command, no_effect_intent, nonce, parent)
            } else {
                self.fresh_role(
                    &range,
                    nonce,
                    &MetadataRecoveryRolePurpose::NormalRecovery,
                    parent,
                )
            }
            .and_then(|role| RecoveryFenceScope::from_role(&role).map(|scope| (role, scope)));
            self.trace_joined("candidate_admission", || match &admitted {
                Ok(_) => format!("command_index={} role_observed", command.index),
                Err(error) => format!(
                    "command_index={} role_refused {}",
                    command.index,
                    trace_error(error)
                ),
            });
            let (role, scope) = admitted?;
            let mut members = role
                .member_credentials()
                .keys()
                .cloned()
                .collect::<Vec<_>>();
            // Actual original origin opens LAST; followers release first.
            members.sort_by_key(|n| *n == self.source.node_id);
            let recipient_next = members.iter().cloned().map(|n| (n, Phase::Fence)).collect();
            state.jobs.insert(
                range.id,
                Job {
                    scope,
                    command,
                    range: range.clone(),
                    members,
                    phase: Phase::Fence,
                    position: 0,
                    phase_observed: BTreeSet::new(),
                    semantic_veto: BTreeMap::new(),
                    peer_retry_after: BTreeMap::new(),
                    recipient_next,
                    replica_binding: None,
                    peer_opens: BTreeMap::new(),
                    abort,
                    abort_candidate,
                    rearm,
                    fenced: BTreeMap::new(),
                    first_peer_errors: BTreeMap::new(),
                    commit_redriven,
                },
            );
            selected = Some(range);
            break;
        }
        let Some(range) = selected else {
            let range = ranges[first];
            state.cursor = (first + 1) % ranges.len();
            if self
                .coordinator
                .initial_data_leader_admission_observed(range)
            {
                if let Some(debt) = state.replica_debts.get_mut(&range.id) {
                    return self.run_replica_debt(debt, parent);
                }
            }
            if quiet && state.replica_debts.is_empty() {
                self.quiet.store(true, Ordering::Release);
            }
            return Ok(());
        };
        let job = state.jobs.get_mut(&range.id).unwrap();
        let result = self.run_job(job, parent);
        let track_already_admitted = matches!(&result, Ok(JobOutcome::TrackAlreadyAdmitted));
        let completed = matches!(&result, Ok(JobOutcome::Completed));
        let mut detail = serde_json::json!({"range_id":range.id,"epoch":job.range.epoch,"abort":job.abort,"rearm":job.rearm,"recovery_nonce":job.scope.recovery_nonce,
            "command_id":job.command.command_id,"command_sha256":job.command.checksum_sha256,"phase":format!("{:?}",job.phase),"position":job.position,
            "completed":completed,"tracking_existing_admission":track_already_admitted,"commit_redriven":job.commit_redriven,"phase_observed":job.phase_observed,"semantic_veto":job.semantic_veto.iter().map(|(n,p)|(n.to_string(),format!("{p:?}"))).collect::<BTreeMap<_,_>>(),"remaining_ms":parent.deadline().map(|d|d.saturating_duration_since(Instant::now()).as_millis()),"first_peer_errors":job.first_peer_errors,"diagnostic_not_authority":true});
        if let Err(error) = &result {
            let message = error.to_string();
            detail["error"] = serde_json::json!(if message.len() <= 4096 {
                message
            } else {
                "hot DATA error exceeds diagnostic bound".to_owned()
            });
        }
        self.record(detail);
        if result.is_ok() && job.abort {
            let mut done = state
                .jobs
                .remove(&range.id)
                .expect("actual abort job retained");
            let not_activated = done
                .recipient_next
                .keys()
                .filter(|n| **n != done.range.leader)
                .cloned()
                .collect::<Vec<_>>();
            self.record(serde_json::json!({"phase":"abort_activated_ordinary_leadership_recovery_next","range_id":range.id,"abort":true,
                "command_id":done.command.command_id,"followers_not_activated":not_activated,"diagnostic_not_authority":true}));
            // Tracking only: the activated members are re-observed like
            // those of a published session, so that one restarted later is
            // re-armed. The aborted command is never materialized at a
            // follower: no follower is left owing a phase of this session.
            // One that was not activated in it holds no activation of this
            // open either; it is re-armed by a fresh session once the range
            // is admitted again.
            done.recipient_next.clear();
            let mut debt = replica_debt::ReplicaDebt::from_activated(done);
            if !not_activated.is_empty() {
                debt.request_rearm();
            }
            state.replica_debts.insert(range.id, debt);
            if self.source.registered_joined {
                state.joined_aborts_pending_leadership.insert(range.id);
            }
            return Ok(());
        }
        if result.is_ok() {
            let finished = state
                .jobs
                .remove(&range.id)
                .expect("actual finished job retained");
            // Move every retained obligation and original observation. An
            // already admitted range still needs fresh follower observations.
            state.replica_debts.insert(
                range.id,
                replica_debt::ReplicaDebt::from_activated(finished),
            );
            let boundary = if track_already_admitted {
                "queued_after_existing_admission"
            } else {
                "queued_after_actual_publish"
            };
            self.record(state.replica_debts[&range.id].diagnostic(boundary));
        }
        result.map(|_| ())
    }
    fn phase_request(job: &Job, budget_ms: u64) -> HotRecoveryPhaseRequest {
        match job.phase {
            Phase::Fence => HotRecoveryPhaseRequest::Fence(RecoveryEpochFenceRequest {
                scope: job.scope.clone(),
                budget_ms,
            }),
            Phase::Certify | Phase::Apply => HotRecoveryPhaseRequest::Historical {
                request: RecoveryHistoricalCommandRequest {
                    scope: job.scope.clone(),
                    command: job.command.clone(),
                    budget_ms,
                },
                apply: job.phase == Phase::Apply,
            },
            Phase::Prepare => HotRecoveryPhaseRequest::Prepare(NativeReadyRequest {
                scope: job.scope.clone(),
                challenge: Uuid::now_v7(),
                budget_ms,
            }),
            Phase::Complete | Phase::Activate => HotRecoveryPhaseRequest::Complete {
                request: NativeCompletionRequest {
                    scope: job.scope.clone(),
                    challenge: Uuid::now_v7(),
                    budget_ms,
                },
                activate: job.phase == Phase::Activate,
            },
            Phase::AbortResolve | Phase::Publish | Phase::Replica => unreachable!(),
        }
    }
    fn run_job(&self, job: &mut Job, parent: &CancellationToken) -> Result<JobOutcome> {
        self.live(parent)?;
        // Reacquired actual role, never a cached topology/phase counter.
        let (held, role) = if matches!(
            job.scope.purpose,
            MetadataRecoveryRolePurpose::CurrentJointRecovery { .. }
        ) {
            let role = self.fresh_role_for_scope(&job.range, &job.scope, parent)?;
            let held = self.coordinator.reserve_hot_current_joint_recovery(
                &self.runtime,
                &self.host,
                &role,
                &job.scope,
                parent,
            )?;
            (held, role)
        } else {
            let held = self.coordinator.reserve_hot_native_recovery(
                &self.runtime,
                &self.host,
                &job.range,
                parent,
            )?;
            let role = self.fresh_role_for_scope(&job.range, &job.scope, parent)?;
            (held, role)
        };
        let phase_parent = parent.child_with_deadline(role.deadline());
        // Per attempt and phase: a transport cooldown may defer a peer only
        // while the origin plus a majority can be observed without it.
        let mut cooldown_probe = false;
        loop {
            self.live(&phase_parent)?;
            role.require_live_request()?;
            held.require_actual_store_slot()?;
            if job.phase == Phase::Publish {
                if !job.semantic_veto.is_empty() {
                    return Err(invalid(
                        "hot recovery retains an unresolved actual peer semantic veto",
                    ));
                }
                if Self::remaining(&phase_parent)? < MIN_PHASE_START_MS {
                    return Err(crate::BicDbError::QueryTimedOut);
                }
                let fresh = self.fresh_role_for_scope(&job.range, &job.scope, &phase_parent)?;
                let retained_binding = job.replica_binding.is_some();
                if job.replica_binding.is_none() {
                    job.replica_binding = Some(self.coordinator.capture_hot_replica_binding(
                        &self.runtime,
                        &self.host,
                        &held,
                        &fresh,
                        &phase_parent,
                    )?);
                }
                self.coordinator.require_hot_replica_binding(
                    &self.runtime,
                    &self.host,
                    job.replica_binding.as_ref().unwrap(),
                    &fresh,
                    &phase_parent,
                )?;
                if job.rearm {
                    // The members are activated in their current opens; the
                    // range was admitted before and its admission is kept.
                    // The binding continues the session as replica debt.
                    return Ok(JobOutcome::Completed);
                }
                let fully_activated = job.recipient_next.is_empty()
                    && job
                        .members
                        .iter()
                        .all(|node| job.peer_opens.contains_key(node));
                #[cfg(test)]
                if crate::distribution_range_consensus::native_abort::test_hold_retained_hot_publish(
                    fresh.bootstrap_id(),
                    job.range.id,
                    fully_activated,
                ) {
                    return Err(invalid("test held hot recovery Publish"));
                }
                // A retained Publish can lose the race to ordinary reopened
                // leadership recovery. When all members finished Activate,
                // preserve the session for tracking if that leader already
                // admitted and advanced the exact original range.
                if retained_binding
                    && fully_activated
                    && self
                        .coordinator
                        .initial_data_leader_admission_observed(&job.range)
                {
                    let original_origin =
                        job.peer_opens.get(&self.source.node_id).ok_or_else(|| {
                            invalid("retained activated Publish has no original origin observation")
                        })?;
                    if self.coordinator.can_track_already_admitted_hot_replicas(
                        &self.runtime,
                        &self.host,
                        &held,
                        job.replica_binding.as_ref().unwrap(),
                        &fresh,
                        &job.scope,
                        &job.command,
                        original_origin,
                        &phase_parent,
                    )? {
                        return Ok(JobOutcome::TrackAlreadyAdmitted);
                    }
                }
                self.coordinator.publish_hot_native_recovery(
                    &self.runtime,
                    &self.host,
                    &held,
                    &fresh,
                    &job.scope,
                    &job.command,
                    &phase_parent,
                )?;
                return Ok(JobOutcome::Completed);
            }
            if job.phase == Phase::AbortResolve {
                self.run_abort_resolve(job, &phase_parent)?;
                let fresh = self.fresh_role_for_scope(&job.range, &job.scope, &phase_parent)?;
                held.require_actual_store_slot()?;
                fresh.require_live_request()?;
                job.position = 0;
                cooldown_probe = false;
                job.phase_observed.clear();
                job.phase = Phase::Prepare;
                continue;
            }
            if job.position == job.members.len() {
                // This threshold schedules the NEXT real producer. It is NOT
                // a QQ, role, recovered epoch or admission grant. Original
                // origin success and all known semantic vetoes are mandatory.
                let fresh = self.fresh_role_for_scope(&job.range, &job.scope, &phase_parent)?;
                held.require_actual_store_slot()?;
                if job.phase_observed.len() < job.members.len() / 2 + 1
                    || !job.phase_observed.contains(&self.source.node_id)
                    || !job.semantic_veto.is_empty()
                {
                    job.position = 0;
                    // SKIP HINT ONLY: the cooldown exists to avoid paying a
                    // silent minority's timeout again. It must never hold back
                    // the very peer whose real answer the majority needs.
                    // Probe each still-eligible deferred peer once more now;
                    // only its actual successful observation is counted.
                    let now = Instant::now();
                    if !cooldown_probe
                        && job.semantic_veto.is_empty()
                        && job.members.iter().any(|n| {
                            *n != self.source.node_id
                                && !job.phase_observed.contains(n)
                                && job.recipient_next.get(n) == Some(&job.phase)
                                && job.peer_retry_after.get(n).is_some_and(|d| now < *d)
                        })
                    {
                        cooldown_probe = true;
                        continue;
                    }
                    return Err(invalid("hot native phase lacks actual original-origin and majority recipient observations"));
                }
                self.live(&phase_parent)?;
                fresh.require_live_request()?;
                if job.abort && job.phase == Phase::Activate {
                    // The hot publication proves an APPLIED command; an
                    // aborted slot is published by the ordinary leadership
                    // recovery over the activated session, as after any
                    // completed abort. Nothing is granted here. The binding
                    // only lets the session's members be tracked afterwards.
                    if job.replica_binding.is_none() {
                        job.replica_binding = Some(self.coordinator.capture_hot_replica_binding(
                            &self.runtime,
                            &self.host,
                            &held,
                            &fresh,
                            &phase_parent,
                        )?);
                    }
                    return Ok(JobOutcome::Completed);
                }
                if job.rearm && job.phase == Phase::Fence {
                    self.anchor_rearm(job)?;
                }
                job.position = 0;
                cooldown_probe = false;
                job.phase_observed.clear();
                job.phase = match job.phase {
                    Phase::Fence if job.abort => Phase::AbortResolve,
                    Phase::Fence if job.rearm => Phase::Prepare,
                    Phase::Fence => Phase::Certify,
                    Phase::Certify => Phase::Apply,
                    Phase::Apply => Phase::Prepare,
                    Phase::Prepare => Phase::Complete,
                    Phase::Complete => Phase::Activate,
                    Phase::Activate => Phase::Publish,
                    Phase::AbortResolve | Phase::Publish | Phase::Replica => unreachable!(),
                };
                continue;
            }
            let node = job.members[job.position].clone();
            let origin = node == self.source.node_id;
            if job.phase_observed.contains(&node) && !job.semantic_veto.contains_key(&node) {
                job.position += 1;
                continue;
            }
            // A follower without an actual successful observation of every
            // EARLIER phase of this session is never sent the current phase:
            // its receiver would refuse the out-of-order request, and that
            // refusal would become a permanent veto no later same-phase
            // success could clear. It is not counted here; its retained
            // per-recipient next phase is continued as replica debt after the
            // origin-plus-majority publication.
            if !origin
                && !job.semantic_veto.contains_key(&node)
                && job.recipient_next.get(&node) != Some(&job.phase)
            {
                job.position += 1;
                continue;
            }
            // A previous authenticated rejection cannot become skippable when
            // that same physical voter later disappears. Only a fresh actual
            // successful SAME-peer/SAME-phase observation clears this veto.
            let deferred = !origin
                && !job.semantic_veto.contains_key(&node)
                && job
                    .peer_retry_after
                    .get(&node)
                    .is_some_and(|d| Instant::now() < *d);
            if deferred && !cooldown_probe {
                job.position += 1;
                continue;
            }
            let budget_ms = Self::remaining(&phase_parent)?;
            if budget_ms < MIN_PHASE_START_MS {
                // Not a peer statement and not progress: resume this same
                // retained phase/recipient in the next attempt.
                return Err(crate::BicDbError::QueryTimedOut);
            }
            let io_ms = if origin {
                budget_ms
            } else if job.phase == Phase::Fence {
                budget_ms.min(500)
            } else if deferred {
                // Bounded re-probe: leave budget for the other deferred peer
                // and for the mandatory original origin.
                (budget_ms / 2).max(1)
            } else {
                budget_ms.saturating_sub(250).max(1)
            };
            let request = Self::phase_request(job, budget_ms);
            #[cfg(test)]
            eprintln!("NATIVE_HOT_DATA_PHASE node={} target={} phase={:?} command={} nonce={} remaining_ms={} subrequest_ms={}", self.source.node_id,node,job.phase,job.command.command_id,job.scope.recovery_nonce,budget_ms,io_ms);
            let result = self
                .source
                .transport
                .hot_recovery_phase_observation(
                    &node,
                    request,
                    job.command.index,
                    Duration::from_millis(io_ms),
                    &phase_parent,
                )
                .map(|receipt| {
                    (
                        receipt.observed_open().clone(),
                        receipt.fenced_clean_native_index(),
                    )
                });
            // Expired caller/role or changed original service slot aborts the
            // whole attempt regardless of any shorter peer socket timeout.
            self.live(&phase_parent)?;
            role.require_live_request()?;
            held.require_actual_store_slot()?;
            match result {
                Ok((actual_open, fenced_index)) => {
                    if let Some(original) = job.peer_opens.get(&node) {
                        if let Err(error) = original.require_same(&actual_open) {
                            job.semantic_veto.insert(node.clone(), job.phase);
                            return Err(error);
                        }
                    } else {
                        job.peer_opens.insert(node.clone(), actual_open);
                    }
                    job.phase_observed.insert(node.clone());
                    match job.phase {
                        Phase::Fence => {
                            let next = if job.abort {
                                Phase::AbortResolve
                            } else if job.rearm {
                                job.fenced.insert(node.clone(), fenced_index);
                                Phase::Prepare
                            } else {
                                Phase::Certify
                            };
                            job.recipient_next.insert(node.clone(), next);
                        }
                        Phase::Certify => {
                            job.recipient_next.insert(node.clone(), Phase::Apply);
                        }
                        Phase::Apply => {
                            job.recipient_next.insert(node.clone(), Phase::Prepare);
                        }
                        Phase::Prepare => {
                            job.recipient_next.insert(node.clone(), Phase::Complete);
                        }
                        Phase::Complete => {
                            job.recipient_next.insert(node.clone(), Phase::Activate);
                        }
                        Phase::Activate => {
                            job.recipient_next.remove(&node);
                        }
                        Phase::AbortResolve | Phase::Publish | Phase::Replica => unreachable!(),
                    }
                    job.semantic_veto.remove(&node);
                    job.peer_retry_after.remove(&node);
                }
                Err(error) => {
                    job.note_peer_error(&node, &error);
                    if let Some(peer) = HotRecoveryPeerFailure::from_error(&error) {
                        #[cfg(test)]
                        eprintln!("NATIVE_HOT_PEER_UNAVAILABLE node={} target={} phase={:?} kind={:?} may_have_dispatched={} count_success=false", self.source.node_id,node,job.phase,peer.kind(),peer.may_have_dispatched());
                        if origin || job.semantic_veto.contains_key(&node) {
                            return Err(error);
                        }
                        let timed_out = matches!(
                            peer.kind(),
                            std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
                        );
                        // This sender's own nearly exhausted attempt budget
                        // truncated the subrequest. End the attempt without
                        // success, veto or cooldown; the next attempt asks the
                        // same peer again with a whole budget.
                        if timed_out
                            && job.phase != Phase::Fence
                            && io_ms < MIN_UNSTARVED_PEER_IO_MS
                        {
                            return Err(error);
                        }
                        // SKIP ONLY; never change current voters or a QQ. A
                        // persistent blackhole does not consume first budget
                        // again in every later phase. Bounded next probe.
                        let until = Instant::now() + Duration::from_secs(10);
                        if timed_out {
                            // Ordering hint for ordinary admission after the
                            // publication; it grants and counts nothing.
                            self.coordinator.note_native_voter_stalled(&node, until);
                        }
                        job.peer_retry_after.insert(node, until);
                    } else {
                        // Sender-local cancellation/expiry is not an
                        // authenticated semantic statement by this voter.
                        // It still aborts this attempt and never enables skip
                        // or successful phase progress. Remote timeout/busy
                        // replies remain generic authenticated Cluster errors
                        // and conservatively retain their actual-peer veto.
                        if !matches!(
                            error,
                            crate::BicDbError::QueryCanceled | crate::BicDbError::QueryTimedOut
                        ) {
                            job.semantic_veto.insert(node, job.phase);
                        }
                        return Err(error);
                    }
                }
            }
            job.position += 1;
        }
    }
}
impl NativeHotRecoveryMaintenance {
    /// REOPENED leader only, before its session's fence: finish the Commit
    /// round of its own command whose slot its earlier process marked
    /// ever-Commit. The leader casts its own Commit vote when its raw entry
    /// is still Prepared (`reopened_native_commit_vote` re-proves the slot),
    /// then re-sends the original Commit to every other voter, each of which
    /// re-proves it through its unchanged Commit receiver. Nothing here
    /// decides the command: the forward session's Certify phase decides it
    /// from the fenced members' durable votes. Returns the Commit votes
    /// (own included when cast), the refusals and the quorum. An error (the
    /// slot proof or the own vote was refused) leaves the range refused by
    /// that reason.
    ///
    /// When this node's store holds a durable activation of an earlier
    /// session that this open never armed, its own Commit path refuses
    /// (`require_no_active_recovery`) until a fresh session activates the
    /// range here. The own vote is then not cast (the slot is still
    /// re-proven ever-Commit, which is what forbids its abort); the Commit is
    /// still re-sent to the other voters, whose own checks are unchanged,
    /// and the session decides only from the votes that exist.
    #[allow(clippy::type_complexity)]
    fn redrive_commit_round(
        &self,
        range: &crate::RangeDescriptor,
        command: &RangeWriteCommand,
        token: &CancellationToken,
    ) -> Result<(BTreeSet<ClusterNodeId>, BTreeMap<String, String>, usize)> {
        self.live(token)?;
        let origin = self.source.node_id.clone();
        let refusal = |error: crate::BicDbError| {
            invalid(&format!(
                "reopened leader slot {} of range {} is ever-Commit while its raw entry is not committed, and casting its own Commit vote was refused: {error}; an ever-Commit slot is never aborted; the range stays refused",
                command.index, range.id
            ))
        };
        let own = {
            let mut service = self
                .source
                .service
                .try_lock()
                .ok_or_else(|| invalid("hot commit re-drive actual service busy"))?;
            let entry = service
                .probe_range_write_for_peer(range, &origin, command.index)?
                .entry
                .ok_or_else(|| invalid("hot commit re-drive: the raw entry vanished"))?;
            if entry.command != *command {
                return Err(invalid(
                    "hot commit re-drive: the raw entry holds another command",
                ));
            }
            match entry.state {
                RangeWriteState::Prepared if service.native_activation_dormant(range.id) => {
                    let db = self
                        .source
                        .database
                        .try_read()
                        .ok_or_else(|| invalid("hot commit re-drive actual DB busy"))?;
                    service
                        .require_reopened_native_commit_slot(&db, range, command)
                        .map_err(refusal)?;
                    None
                }
                RangeWriteState::Prepared => Some(
                    service
                        .reopened_native_commit_vote(range, command)
                        .map_err(refusal)?
                        .state,
                ),
                state => {
                    // As on the Prepared path: a slot this open started
                    // stays with its own retained admission.
                    let db = self
                        .source
                        .database
                        .try_read()
                        .ok_or_else(|| invalid("hot commit re-drive actual DB busy"))?;
                    if db.native_abort_slot_started_this_open(range.id, command.index) {
                        return Err(invalid(&format!(
                            "hot commit re-drive: slot {} of range {} was started by this open; only its own admission may decide it",
                            command.index, range.id
                        )));
                    }
                    Some(state)
                }
            }
        };
        if let Some(own) = own {
            if !matches!(
                own,
                RangeWriteState::Committed
                    | RangeWriteState::QuorumCommitted
                    | RangeWriteState::Applied
            ) {
                return Err(invalid(&format!(
                    "hot commit re-drive: own vote state {own:?} is not a Commit vote"
                )));
            }
        }
        self.live(token)?;
        let (mut committed, mut refused) =
            self.coordinator.redrive_reopened_commit_votes(command)?;
        if own.is_some() {
            committed.insert(origin);
        } else {
            refused.insert(
                origin,
                "own vote not cast: this store holds a durable activation of an earlier session that this open never armed".into(),
            );
        }
        let voters = range
            .replicas
            .iter()
            .filter(|r| r.role == crate::distribution::RangeReplicaRole::Voter)
            .count();
        Ok((
            committed,
            refused
                .into_iter()
                .map(|(node, error)| (node.to_string(), error))
                .collect(),
            voters / 2 + 1,
        ))
    }
    /// The abort of a Prepared-only slot, with the existing requests
    /// unchanged: the origin's own Core no-effect intent (the candidate), then
    /// resolution at the origin FIRST, which creates the permanent promises of
    /// a member quorum (each member refuses with Irreversible on any Commit
    /// evidence), then resolution at each fenced follower, which collects
    /// those promises itself. Requires the origin plus a majority.
    fn run_abort_resolve(&self, job: &mut Job, parent: &CancellationToken) -> Result<()> {
        let origin = self.source.node_id.clone();
        if job.abort_candidate.is_none() {
            self.live(parent)?;
            let mut service = self
                .source
                .service
                .try_lock()
                .ok_or_else(|| invalid("hot abort candidate actual service busy"))?;
            job.abort_candidate =
                Some(service.reopened_native_abort_candidate(&job.range, &job.command)?);
        }
        let order = std::iter::once(origin.clone())
            .chain(
                job.members
                    .iter()
                    .filter(|n| {
                        **n != origin && job.recipient_next.get(*n) == Some(&Phase::AbortResolve)
                    })
                    .cloned(),
            )
            .collect::<Vec<_>>();
        let mut failures = BTreeMap::new();
        for node in order {
            if job.phase_observed.contains(&node) {
                continue;
            }
            let budget_ms = Self::remaining(parent)?;
            if budget_ms < MIN_PHASE_START_MS {
                return Err(crate::BicDbError::QueryTimedOut);
            }
            let request = crate::distribution_range_recovery::NativeAbortRequest {
                scope: job.scope.clone(),
                range_index: job.command.index,
                origin_node_id: origin.clone(),
                candidate_sha256: job.abort_candidate.clone(),
                challenge: Uuid::now_v7(),
                budget_ms: budget_ms.min(4500),
            };
            #[cfg(test)]
            eprintln!("NATIVE_HOT_DATA_PHASE node={origin} target={node} phase=AbortResolve command={} nonce={} remaining_ms={budget_ms}", job.command.command_id, job.scope.recovery_nonce);
            match self
                .source
                .transport
                .resolve_native_abort_at(&node, &request, parent)
            {
                Ok((index, _, _)) if index == job.command.index => {
                    job.phase_observed.insert(node.clone());
                    job.recipient_next.insert(node.clone(), Phase::Prepare);
                    job.semantic_veto.remove(&node);
                }
                Ok((index, _, _)) => {
                    return Err(invalid(&format!(
                        "hot abort resolution at {node} returned index {index}"
                    )));
                }
                Err(error) if node == origin => {
                    let message = error.to_string();
                    if message.contains("irreversible") {
                        if matches!(
                            job.scope.purpose,
                            MetadataRecoveryRolePurpose::CurrentJointRecovery { .. }
                        ) {
                            return Err(invalid(&format!(
                                "joint NoData refused by irreversible Commit evidence: {message}"
                            )));
                        }
                        // A member holds Commit evidence: never abort. Only
                        // the forward recovery may still decide this command.
                        job.abort = false;
                        job.phase = Phase::Certify;
                        job.position = 0;
                        job.phase_observed.clear();
                        for next in job.recipient_next.values_mut() {
                            if *next == Phase::AbortResolve {
                                *next = Phase::Certify;
                            }
                        }
                        return Err(invalid(&format!(
                            "abort of a reopened Prepared slot refused by Commit evidence; only forward recovery may decide it: {message}"
                        )));
                    }
                    return Err(error);
                }
                Err(error) => {
                    failures.insert(
                        node.to_string(),
                        error.to_string().chars().take(1024).collect::<String>(),
                    );
                }
            }
            self.live(parent)?;
        }
        if job.phase_observed.len() < job.members.len() / 2 + 1
            || !job.phase_observed.contains(&origin)
        {
            return Err(invalid(&format!(
                "hot abort resolution lacks the origin plus a member majority: {failures:?}"
            )));
        }
        Ok(())
    }
}
#[cfg(test)]
impl NativeHotRecoveryMaintenance {
    pub(in crate::distribution_native_host::provisional_listener::registration) fn started_for_test(
        &self,
    ) -> bool {
        self.process.get().is_some()
    }
}
#[cfg(test)]
impl NativeHotRecoveryMaintenance {
    pub(super) fn scope_for_test(
        &self,
        range: &crate::RangeDescriptor,
        parent: &CancellationToken,
    ) -> Result<RecoveryFenceScope> {
        RecoveryFenceScope::from_role(&self.fresh_role(
            range,
            Uuid::now_v7(),
            &MetadataRecoveryRolePurpose::NormalRecovery,
            parent,
        )?)
    }
}

/// Test scheduling hold ONLY. It owns the actual existing state mutex and
/// exposes no state, mutator, range reservation, role or permission. Rc marker
/// keeps it !Send/!Sync even if parking_lot feature selection changes.
#[cfg(test)]
pub(crate) struct NativeHotControllerTestHold<'a> {
    _held: parking_lot::MutexGuard<'a, State>,
    _not_send: std::marker::PhantomData<std::rc::Rc<()>>,
}
#[cfg(test)]
impl NativeHotRecoveryMaintenance {
    pub(in crate::distribution_native_host::provisional_listener::registration) fn hold_controller_for_test(
        &self,
        parent: &CancellationToken,
    ) -> Result<NativeHotControllerTestHold<'_>> {
        if parent.deadline().is_none() {
            return Err(invalid(
                "test controller hold needs a finite acquisition deadline",
            ));
        }
        loop {
            parent.check()?;
            if let Some(held) = self.state.try_lock() {
                parent.check()?;
                return Ok(NativeHotControllerTestHold {
                    _held: held,
                    _not_send: std::marker::PhantomData,
                });
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    }
}
