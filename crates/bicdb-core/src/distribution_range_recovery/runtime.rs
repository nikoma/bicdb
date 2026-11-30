//! Receiver-owned recovery sessions. Metadata/network waits and actual range
//! drain happen outside service/DB latches. A durable fence retains its freeze
//! even when its response is lost or the caller's one-shot budget expires.
use super::*;
#[cfg(test)]
mod hot_reply_loss_test;
use crate::distribution_data::ClusterDataNodeService;
use crate::distribution_metadata_read_provider::MetadataReadProvider;
use crate::distribution_range_mutation::{FrozenRangeMutationPermit, RangeMutationGate};
use crate::CancellationToken;
use parking_lot::Mutex;
use std::collections::BTreeSet;
use std::sync::Arc;

#[cfg(feature = "tls-replication")]
mod completed_materialize;
mod current_image_replacement;
mod current_image_resume;
#[cfg(feature = "tls-replication")]
mod joined_remote_transfer;
mod native_abort;
mod native_activation;
#[cfg(test)]
mod native_apply_pre_effect_test;
mod native_completion;
mod native_completion_quorum;
mod native_read;
mod native_ready;
mod native_ready_quorum;
mod native_recertify;
mod normal_apply;
mod participants;
#[cfg(feature = "tls-replication")]
mod registered_closed;
#[cfg(feature = "tls-replication")]
pub(crate) use joined_remote_transfer::JoinedRemoteImageInstallFreeze;
#[cfg(feature = "tls-replication")]
mod registered_remote_transfer;
#[cfg(all(test, feature = "tls-replication"))]
pub(crate) use registered_remote_transfer::test_before_registered_remote_rotation;
#[cfg(feature = "tls-replication")]
pub(crate) use registered_remote_transfer::RegisteredRemoteImageInstallFreeze;
#[cfg(feature = "tls-replication")]
mod strong_point_read;

const MAX_CONTEXTS: usize = 4;
// A collector must leave capacity for the readonly peer observations needed
// by other collectors. This reserves progress capacity without extra workers.
const MAX_EXCLUSIVE_CONTEXTS: usize = 2;
const MAX_SESSIONS: usize = 64;
const LATCH_POLL: Duration = Duration::from_millis(5);
/// How long a finished collection waits for its workers to leave. Each worker
/// holds the operation's range context, so until it exits the next recovery
/// step on this range is refused as busy although the operation has returned.
/// Idle workers leave as soon as they are scheduled; only a worker still
/// inside a peer exchange can outlast this, and then busy is the truth.
const WORKER_EXIT_WAIT: Duration = Duration::from_millis(250);

/// Waits, bounded by `WORKER_EXIT_WAIT` in total, for already cancelled or
/// disconnected workers to leave. A worker that outlasts the bound is left
/// detached and keeps its own context; it is never abandoned mid-exchange.
fn wait_for_worker_exit(handles: impl IntoIterator<Item = std::thread::JoinHandle<()>>) {
    let until = Instant::now() + WORKER_EXIT_WAIT;
    for handle in handles {
        while !handle.is_finished() && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(1));
        }
        if handle.is_finished() {
            let _ = handle.join();
        }
    }
}

/// Owner of one collection round's workers. Leaving the round cancels them
/// and waits, bounded, for them to release the operation's range context.
/// Declare it BEFORE the round's job/result channels: those then drop first,
/// so an idle worker sees a disconnect at once instead of at its next poll.
/// The verdict itself is never delayed by a healthy round; only teardown
/// waits, and only for a worker still inside a peer exchange.
struct CollectionWorkers {
    cancellation: CancellationToken,
    handles: Vec<std::thread::JoinHandle<()>>,
}
impl CollectionWorkers {
    fn new(cancellation: CancellationToken) -> Self {
        Self {
            cancellation,
            handles: Vec::new(),
        }
    }
    fn push(&mut self, handle: std::thread::JoinHandle<()>) {
        self.handles.push(handle);
    }
}
impl Drop for CollectionWorkers {
    fn drop(&mut self) {
        self.cancellation.cancel();
        wait_for_worker_exit(self.handles.drain(..));
    }
}

#[derive(Debug)]
struct Session {
    scope: RecoveryFenceScope,
    frozen: Option<Arc<FrozenRangeMutationPermit>>,
    image_preflight:
        Option<crate::distribution_range_consensus::NativeImageInstallTransferPreflight>,
    native_prepared: Option<Arc<crate::distribution_range_consensus::PreparedNativeRecoveryReady>>,
}
#[derive(Debug, Default)]
struct Sessions {
    current: BTreeMap<RangeId, Session>,
    installing: BTreeMap<RangeId, current_image_resume::InstallingResumeSession>,
    replacing: BTreeMap<RangeId, current_image_replacement::InstallingReplacementSession>,
    active: BTreeSet<RangeId>,
    contexts: usize,
    /// Diagnostic only: who holds each counted context and since when, so a
    /// busy refusal names its holder. Never consulted for admission.
    holders: Vec<ContextHolder>,
    next_holder: u64,
    #[cfg(feature = "tls-replication")]
    registered_remote:
        BTreeMap<RangeId, Arc<registered_remote_transfer::RegisteredRemoteFreezeCustody>>,
    #[cfg(feature = "tls-replication")]
    joined_remote: BTreeMap<RangeId, Arc<joined_remote_transfer::JoinedRemoteFreezeCustody>>,
}

#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct NativeCompletionReplyBarrier {
    entered: std::sync::atomic::AtomicBool,
    released: std::sync::atomic::AtomicBool,
}
#[cfg(test)]
impl NativeCompletionReplyBarrier {
    pub(crate) fn entered(&self) -> bool {
        self.entered.load(std::sync::atomic::Ordering::SeqCst)
    }
    pub(crate) fn release(&self) {
        self.released
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

#[derive(Debug)]
pub(crate) struct RangeRecoveryRuntime {
    service: Arc<Mutex<ClusterDataNodeService>>,
    provider: Arc<MetadataReadProvider>,
    local_node_id: ClusterNodeId,
    gate: RangeMutationGate,
    #[cfg(feature = "tls-replication")]
    event_dispatcher:
        Mutex<std::sync::Weak<crate::distribution_native_read::NativeStrongEventDispatcher>>,
    sessions: Arc<Mutex<Sessions>>,
    participant_transport:
        Option<Arc<dyn crate::distribution_range_consensus::RangeWriteTransport>>,
    #[cfg(test)]
    test_hot_completion_reply_loss: Mutex<Option<std::sync::Weak<hot_reply_loss_test::ReplyLoss>>>,
    #[cfg(test)]
    test_native_apply_pre_effect:
        Mutex<Option<std::sync::Weak<native_apply_pre_effect_test::NativeApplyPreEffect>>>,
    #[cfg(test)]
    test_completion_reply_barrier: Mutex<Option<Arc<NativeCompletionReplyBarrier>>>,
    #[cfg(test)]
    test_read_io_barrier: Mutex<Option<Arc<native_read::NativeReadIoBarrier>>>,
    #[cfg(all(test, feature = "tls-replication"))]
    test_point_snapshot_barrier: Mutex<Option<Arc<strong_point_read::NativePointSnapshotBarrier>>>,
}
#[derive(Debug)]
struct ContextHolder {
    id: u64,
    range: RangeId,
    exclusive: bool,
    at: &'static std::panic::Location<'static>,
    since: Instant,
}
impl Sessions {
    /// Diagnostic text of a refused reservation: which bound refused it and
    /// who holds the contexts. DATA for an error message, never authority.
    fn busy(&self, range: RangeId, exclusive: bool) -> String {
        let reason = if self.current.get(&range).is_some_and(|s| s.frozen.is_none()) {
            "range freeze is leased to an image installer"
        } else if self.contexts >= MAX_CONTEXTS {
            "all receiver contexts are in use"
        } else if exclusive && self.active.contains(&range) {
            "range has an exclusive context"
        } else {
            "all exclusive receiver contexts are in use"
        };
        let held = self
            .holders
            .iter()
            .map(|h| {
                format!(
                    "{} {} by {}:{} for {}ms",
                    h.range,
                    if h.exclusive { "exclusive" } else { "observer" },
                    h.at.file().rsplit('/').next().unwrap_or(h.at.file()),
                    h.at.line(),
                    h.since.elapsed().as_millis()
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "receiver recovery context/range is busy: {}: {reason}; held: [{held}]",
            range
        )
    }
}
struct Operation {
    sessions: Arc<Mutex<Sessions>>,
    range: RangeId,
    exclusive: bool,
    holder: u64,
}
impl Drop for Operation {
    fn drop(&mut self) {
        let mut sessions = self.sessions.lock();
        sessions.contexts -= 1;
        let holder = self.holder;
        sessions.holders.retain(|h| h.id != holder);
        if self.exclusive {
            sessions.active.remove(&self.range);
        }
    }
}
// Declared BEFORE the receiver's original Operation owner so this trace drops
// AFTER that owner on return/unwind. A Weak count is diagnostic only: never
// upgraded, never a currentness or capacity grant, and no lifetime extension.
#[cfg(test)]
struct NativeProbeOperationExit {
    operation: Option<std::sync::Weak<Operation>>,
    trace: NativeProbeTraceSpan,
}
#[cfg(test)]
impl NativeProbeOperationExit {
    fn new(
        phase: &'static str,
        node: &ClusterNodeId,
        scope: &RecoveryFenceScope,
        challenge: Uuid,
        deadline: Option<Instant>,
    ) -> Self {
        Self {
            operation: None,
            trace: NativeProbeTraceSpan::new(
                phase,
                "receiver-operation",
                node,
                scope,
                challenge,
                deadline,
            ),
        }
    }
    fn bind(&mut self, operation: &Arc<Operation>) {
        self.operation = Some(Arc::downgrade(operation));
        self.trace.detail("reserved=true");
    }
    fn detail(&self, fields: impl AsRef<str>) {
        self.trace.detail(fields);
    }
    fn outcome<T>(&mut self, result: &Result<T>) {
        self.trace.detail(format!(
            "result_ok={} error={:?}",
            result.is_ok(),
            result.as_ref().err().map(ToString::to_string)
        ));
        if result.is_ok() {
            self.trace.complete();
        }
    }
}
#[cfg(test)]
impl Drop for NativeProbeOperationExit {
    fn drop(&mut self) {
        self.trace.detail(format!(
            "receiver_operation_strong_after_original_owner_drop={:?}",
            self.operation.as_ref().map(std::sync::Weak::strong_count)
        ));
    }
}
/// Exclusive owned installer lease. Dropping it preserves an A-owned freeze;
/// only actual catalogue adoption may later authorize returning to recovery N.
/// There is deliberately no extraction or Clone operation.
pub(crate) struct RecoveryImageInstallFreeze {
    runtime: Arc<RangeRecoveryRuntime>,
    scope: RecoveryFenceScope,
    frozen: Option<FrozenRangeMutationPermit>,
    preflight: Option<crate::distribution_range_consensus::NativeImageInstallTransferPreflight>,
    returned: bool,
}
impl std::fmt::Debug for RecoveryImageInstallFreeze {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecoveryImageInstallFreeze")
            .field("range", &self.scope.range_id)
            .field("frozen", &self.frozen)
            .finish_non_exhaustive()
    }
}
impl RecoveryImageInstallFreeze {
    /// Consume the exact leased image owner only after genuine joint native
    /// and catalogue activation. The old recovery refusal stays durable; its
    /// obsolete in-memory session is retired without minting normal Ready.
    pub(crate) fn release_after_joint_activation(
        &mut self,
        image: &crate::distribution_range_image_install::NativeImageCatalogueFinalization,
        activation: &crate::distribution_range_consensus::NativeJointCatalogueActivationReceipt,
        parent: &CancellationToken,
    ) -> Result<()> {
        parent.check()?;
        activation.require_live()?;
        let frozen = self
            .frozen
            .as_ref()
            .ok_or_else(|| invalid("joint image lease already consumed"))?;
        let service = self
            .runtime
            .service
            .try_lock()
            .ok_or_else(|| invalid("joint recovery image release service busy"))?;
        service.require_native_joint_image_release(image, frozen, activation)?;
        let preflight = self
            .preflight
            .as_ref()
            .ok_or_else(|| invalid("joint image lost original transfer preflight"))?;
        let base = image.base();
        if self.returned
            || base.capture_range().id != self.scope.range_id
            || base.attempt_id() != preflight.attempt_id()
            || base.session_id() != self.scope.freeze_owner()?
            || base.nonce() != self.scope.recovery_nonce
            || base.attempt_id() != frozen.owner()
        {
            return Err(invalid(
                "joint image release changed the exact retained recovery transfer",
            ));
        }
        let mut sessions = self
            .runtime
            .sessions
            .try_lock()
            .ok_or_else(|| invalid("joint recovery image sessions busy"))?;
        let session = sessions
            .current
            .get(&self.scope.range_id)
            .ok_or_else(|| invalid("joint image lost retained recovery session"))?;
        if !session.scope.same_session(&self.scope)
            || session.frozen.is_some()
            || session.native_prepared.is_some()
            || sessions.active.contains(&self.scope.range_id)
        {
            return Err(invalid(
                "joint image recovery session still has another operation/owner",
            ));
        }
        parent.check()?;
        activation.require_live()?;
        // Every fallible check precedes owner consumption. Drop sees None and
        // cannot reinstall an obsolete A-owned freeze into recovery N.
        sessions.current.remove(&self.scope.range_id);
        self.returned = true;
        let released = self.frozen.take();
        drop(sessions);
        drop(service);
        drop(released);
        Ok(())
    }
    pub(crate) fn release_after_fresh_joint_activation(
        &mut self,
        image: &crate::distribution_range_image_install::NativeImageCatalogueFinalization,
        admission: &crate::distribution_range_handoff::NativeJointReleaseAdmission,
    ) -> Result<()> {
        admission.require_live()?;
        let frozen = self
            .frozen
            .as_ref()
            .ok_or_else(|| invalid("joint image lease already consumed"))?;
        let service = self
            .runtime
            .service
            .try_lock()
            .ok_or_else(|| invalid("joint recovery image release service busy"))?;
        admission.require_recipient(&self.runtime.service, admission.native())?;
        service.require_fresh_native_joint_image_release(image, frozen, admission)?;
        let preflight = self
            .preflight
            .as_ref()
            .ok_or_else(|| invalid("joint image lost original transfer preflight"))?;
        let base = image.base();
        if self.returned
            || base.capture_range().id != self.scope.range_id
            || base.attempt_id() != preflight.attempt_id()
            || base.session_id() != self.scope.freeze_owner()?
            || base.nonce() != self.scope.recovery_nonce
            || base.attempt_id() != frozen.owner()
        {
            return Err(invalid(
                "joint image release changed the exact retained recovery transfer",
            ));
        }
        let mut sessions = self
            .runtime
            .sessions
            .try_lock()
            .ok_or_else(|| invalid("joint recovery image sessions busy"))?;
        let session = sessions
            .current
            .get(&self.scope.range_id)
            .ok_or_else(|| invalid("joint image lost retained recovery session"))?;
        if !session.scope.same_session(&self.scope)
            || session.frozen.is_some()
            || session.native_prepared.is_some()
            || sessions.active.contains(&self.scope.range_id)
        {
            return Err(invalid(
                "joint image recovery session still has another operation/owner",
            ));
        }
        admission.require_live()?;
        // Every fallible check precedes owner consumption. Drop sees None and
        // cannot reinstall an obsolete A-owned freeze into recovery N.
        sessions.current.remove(&self.scope.range_id);
        self.returned = true;
        let released = self.frozen.take();
        drop(sessions);
        drop(service);
        drop(released);
        Ok(())
    }
    pub(crate) fn try_as_frozen(&self) -> Result<&FrozenRangeMutationPermit> {
        self.frozen.as_ref().ok_or_else(|| {
            invalid("actual image freeze was already consumed; new phase cannot revive it")
        })
    }
    pub(crate) fn as_frozen(&self) -> &FrozenRangeMutationPermit {
        self.frozen
            .as_ref()
            .expect("owned image freeze consumed only during Drop")
    }
    pub(crate) fn preflight(
        &self,
    ) -> &crate::distribution_range_consensus::NativeImageInstallTransferPreflight {
        self.preflight
            .as_ref()
            .expect("retained image transfer preflight")
    }
    /// Actual no-data abort is independently authorized, even if the original
    /// transfer's request has expired. A modified attempt must resume/adopt.
    pub(crate) fn return_untouched(
        mut self,
        role: &crate::distribution_range_consensus::NativeImageInstallRole<'_>,
        parent: &CancellationToken,
    ) -> Result<()> {
        self.scope.require_role(role.role())?;
        let token = parent.child_with_deadline(role.role().deadline());
        token.check()?;
        let mut service = self
            .runtime
            .service
            .try_lock()
            .ok_or_else(|| invalid("service busy returning untouched image freeze"))?;
        service.return_untouched_recovery_image_transfer(
            self.preflight.as_ref().unwrap(),
            role,
            self.frozen.as_mut().unwrap(),
            &token,
        )?;
        self.returned = true;
        Ok(())
    }
    /// The sealed finalization retains the actual native image/base/intent and
    /// catalogue adoption. Its diagnostic receipt alone cannot return a lease.
    pub(crate) fn return_after_catalogue_adoption(
        mut self,
        finalization: crate::distribution_range_image_install::NativeImageCatalogueFinalization,
        role: &crate::distribution_range_consensus::NativeImageInstallRole<'_>,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_image_install::FinalizedNativeRecoveryImage> {
        self.scope.require_role(role.role())?;
        let token = parent.child_with_deadline(role.role().deadline());
        token.check()?;
        let actual = finalization.catalogue();
        let preflight = self.preflight.as_ref().unwrap();
        if actual.range_id() != self.scope.range_id
            || actual.attempt_id() != preflight.attempt_id()
            || actual.session_id() != self.scope.freeze_owner()?
            || actual.nonce() != self.scope.recovery_nonce
        {
            return Err(invalid(
                "catalogue finalization differs from the exact leased image attempt",
            ));
        }
        let service = self
            .runtime
            .service
            .try_lock()
            .ok_or_else(|| invalid("service busy returning adopted image freeze"))?;
        let image = service.return_adopted_recovery_image_transfer(
            finalization,
            role,
            &self.scope,
            self.frozen.as_mut().unwrap(),
            &token,
        )?;
        self.returned = true;
        Ok(image)
    }
}
impl Drop for RecoveryImageInstallFreeze {
    fn drop(&mut self) {
        let Some(frozen) = self.frozen.take() else {
            return;
        };
        let mut sessions = self.runtime.sessions.lock();
        let session = sessions
            .current
            .get_mut(&self.scope.range_id)
            .expect("leased recovery session remains retained");
        // No runtime operation can replace a session whose freeze is leased.
        assert!(session.frozen.is_none() && session.scope.same_session(&self.scope));
        session.frozen = Some(Arc::new(frozen));
        session.image_preflight = if self.returned {
            None
        } else {
            self.preflight.take()
        };
    }
}
impl RangeRecoveryRuntime {
    /// Recover only a provably untouched dropped transfer. The original facts
    /// remain bounded in the session after Drop; a fresh role cannot replace
    /// them with caller-selected counters or a new source/attempt.
    pub(crate) fn return_untouched_image_transfer(
        self: &Arc<Self>,
        scope: &RecoveryFenceScope,
        role: &crate::distribution_range_consensus::NativeImageInstallRole<'_>,
        parent: &CancellationToken,
    ) -> Result<()> {
        let _operation = self.reserve(scope.range_id)?;
        scope.require_role(role.role())?;
        let token = parent.child_with_deadline(role.role().deadline());
        token.check()?;
        let (frozen, preflight) = {
            let mut sessions = self.sessions.lock();
            let session = sessions
                .current
                .get_mut(&scope.range_id)
                .ok_or_else(|| invalid("no dropped image recovery session"))?;
            if !session.scope.same_session(scope) {
                return Err(invalid("dropped image belongs to another recovery session"));
            }
            let frozen = session
                .frozen
                .as_mut()
                .ok_or_else(|| invalid("image freeze is still leased"))?;
            if Arc::get_mut(frozen).is_none() {
                return Err(invalid("dropped image still has a callback/source owner"));
            }
            self.gate
                .validate_quiescent_frozen(scope.range_id, frozen)?;
            let preflight = session
                .image_preflight
                .as_ref()
                .ok_or_else(|| invalid("no retained untouched-transfer preflight"))?;
            if frozen.owner() != preflight.attempt_id()
                || preflight.original_freeze_owner() != scope.freeze_owner()?
            {
                return Err(invalid("dropped transfer owner/scope differs"));
            }
            let frozen = Arc::try_unwrap(session.frozen.take().unwrap())
                .expect("unique retained image freeze");
            (frozen, session.image_preflight.take().unwrap())
        };
        RecoveryImageInstallFreeze {
            runtime: Arc::clone(self),
            scope: scope.clone(),
            frozen: Some(frozen),
            preflight: Some(preflight),
            returned: false,
        }
        .return_untouched(role, &token)
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn transfer_image_install(
        self: &Arc<Self>,
        scope: &RecoveryFenceScope,
        source: &crate::distribution_range_image::TentativeNativeRangeImageSourceAuthorization<'_>,
        role: &crate::distribution_range_consensus::NativeImageInstallRole<'_>,
        purpose: crate::distribution_range_consensus::ImageInstallPurpose,
        attempt_id: Uuid,
        parent: &CancellationToken,
    ) -> Result<RecoveryImageInstallFreeze> {
        let _operation = self.reserve(scope.range_id)?;
        if attempt_id == scope.freeze_owner()? {
            return Err(invalid("image attempt must have a distinct freeze owner"));
        }
        scope.require_role(role.role())?;
        let token = parent.child_with_deadline(role.role().deadline());
        let original = self.source_capture_freeze(scope)?;
        let preflight = {
            let mut service = loop {
                token.check()?;
                if let Some(service) = self.service.try_lock_for(LATCH_POLL) {
                    break service;
                }
            };
            service.preflight_recovery_image_transfer(
                source, role, &original, purpose, attempt_id, &token,
            )?
        };
        if preflight.range_id() != scope.range_id
            || preflight.nonce() != scope.recovery_nonce
            || preflight.session_id() != scope.freeze_owner()?
            || preflight.original_freeze_owner() != scope.freeze_owner()?
        {
            return Err(invalid(
                "actual image transfer preflight has a different recovery session",
            ));
        }
        // Discard our temporary read reference. No source/read callback may
        // retain another Arc when the only owner changes N -> attempt A.
        drop(original);
        token.check()?;
        let mut sessions = self.sessions.lock();
        let session = sessions
            .current
            .get_mut(&scope.range_id)
            .ok_or_else(|| invalid("recovery session disappeared before image transfer"))?;
        if !session.scope.same_session(scope) {
            return Err(invalid("recovery session changed before image transfer"));
        }
        let arc = session
            .frozen
            .as_mut()
            .ok_or_else(|| invalid("recovery freeze is already leased"))?;
        let frozen = Arc::get_mut(arc)
            .ok_or_else(|| invalid("source/callback still owns recovery freeze"))?;
        if frozen.owner() != preflight.original_freeze_owner() {
            return Err(invalid(
                "recovery freeze owner changed before image transfer",
            ));
        }
        let service = self
            .service
            .try_lock()
            .ok_or_else(|| invalid("service is busy before image freeze transfer"))?;
        service.rotate_recovery_image_transfer(&preflight, source, role, frozen, &token)?;
        drop(service);
        let arc = session.frozen.take().unwrap();
        let frozen =
            Arc::try_unwrap(arc).expect("unique recovery freeze checked under session lock");
        Ok(RecoveryImageInstallFreeze {
            runtime: Arc::clone(self),
            scope: scope.clone(),
            frozen: Some(frozen),
            preflight: Some(preflight),
            returned: false,
        })
    }
    /// Restart a DROPPED image transfer of the same retained recovery session
    /// under a new attempt. The dropped attempt may already have modified its
    /// target, so it can neither be returned as untouched nor adopted. The
    /// dropped attempt's freeze stays the only exclusion owner throughout:
    /// it is never released, and it is rotated from the dropped attempt to
    /// the new one under the same checks as the first transfer. The Store
    /// preflight and the installer independently require the same handoff
    /// lineage and a physical state that never completed; the new installer
    /// starts its bounded clear and copy again. This grants no rows, serving
    /// or recovery authority, and it cannot return the freeze to its session.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn restart_dropped_image_transfer(
        self: &Arc<Self>,
        scope: &RecoveryFenceScope,
        source: &crate::distribution_range_image::TentativeNativeRangeImageSourceAuthorization<'_>,
        role: &crate::distribution_range_consensus::NativeImageInstallRole<'_>,
        purpose: crate::distribution_range_consensus::ImageInstallPurpose,
        attempt_id: Uuid,
        parent: &CancellationToken,
    ) -> Result<RecoveryImageInstallFreeze> {
        let _operation = self.reserve(scope.range_id)?;
        scope.require_role(role.role())?;
        let token = parent.child_with_deadline(role.role().deadline());
        token.check()?;
        let (dropped_attempt, original) = {
            let sessions = self.sessions.lock();
            let session = sessions
                .current
                .get(&scope.range_id)
                .ok_or_else(|| invalid("no dropped image recovery session"))?;
            if !session.scope.same_session(scope) {
                return Err(invalid("dropped image belongs to another recovery session"));
            }
            let frozen = session
                .frozen
                .as_ref()
                .ok_or_else(|| invalid("image freeze is still leased"))?;
            let dropped = session
                .image_preflight
                .as_ref()
                .ok_or_else(|| invalid("no retained dropped-transfer preflight"))?;
            if frozen.owner() != dropped.attempt_id()
                || dropped.original_freeze_owner() != scope.freeze_owner()?
                || attempt_id == dropped.attempt_id()
                || attempt_id == scope.freeze_owner()?
            {
                return Err(invalid(
                    "dropped transfer owner/scope differs or the attempt is not new",
                ));
            }
            self.gate
                .validate_quiescent_frozen(scope.range_id, frozen)?;
            (dropped.attempt_id(), Arc::clone(frozen))
        };
        let preflight = {
            let mut service = loop {
                token.check()?;
                if let Some(service) = self.service.try_lock_for(LATCH_POLL) {
                    break service;
                }
            };
            service.preflight_recovery_image_transfer(
                source, role, &original, purpose, attempt_id, &token,
            )?
        };
        if preflight.range_id() != scope.range_id
            || preflight.nonce() != scope.recovery_nonce
            || preflight.session_id() != scope.freeze_owner()?
            || preflight.original_freeze_owner() != dropped_attempt
            || preflight.attempt_id() != attempt_id
        {
            return Err(invalid(
                "restarted image transfer preflight has a different recovery session",
            ));
        }
        // Discard the temporary read reference before the only owner rotates
        // from the dropped attempt to the new attempt.
        drop(original);
        token.check()?;
        let mut sessions = self.sessions.lock();
        let session = sessions
            .current
            .get_mut(&scope.range_id)
            .ok_or_else(|| invalid("recovery session disappeared before image restart"))?;
        if !session.scope.same_session(scope)
            || session
                .image_preflight
                .as_ref()
                .is_none_or(|dropped| dropped.attempt_id() != dropped_attempt)
        {
            return Err(invalid("recovery session changed before image restart"));
        }
        let arc = session
            .frozen
            .as_mut()
            .ok_or_else(|| invalid("recovery freeze is already leased"))?;
        let frozen = Arc::get_mut(arc)
            .ok_or_else(|| invalid("source/callback still owns the dropped image freeze"))?;
        if frozen.owner() != dropped_attempt {
            return Err(invalid(
                "dropped image freeze owner changed before image restart",
            ));
        }
        let service = self
            .service
            .try_lock()
            .ok_or_else(|| invalid("service is busy before image restart transfer"))?;
        service.rotate_recovery_image_transfer(&preflight, source, role, frozen, &token)?;
        drop(service);
        let arc = session.frozen.take().unwrap();
        session.image_preflight = None;
        let frozen =
            Arc::try_unwrap(arc).expect("unique recovery freeze checked under session lock");
        Ok(RecoveryImageInstallFreeze {
            runtime: Arc::clone(self),
            scope: scope.clone(),
            frozen: Some(frozen),
            preflight: Some(preflight),
            returned: false,
        })
    }
    /// Read-only freeze sharing. SourceCapture must atomically acquire its
    /// own exclusive read pin; this Arc cannot grant a frozen write bypass.
    pub(crate) fn source_capture_freeze(
        &self,
        scope: &RecoveryFenceScope,
    ) -> Result<Arc<FrozenRangeMutationPermit>> {
        let sessions = self.sessions.lock();
        let session = sessions
            .current
            .get(&scope.range_id)
            .ok_or_else(|| invalid("no retained recovery source freeze"))?;
        if !session.scope.same_session(scope)
            || session
                .frozen
                .as_ref()
                .ok_or_else(|| invalid("recovery freeze is leased to an image installer"))?
                .owner()
                != scope.freeze_owner()?
        {
            return Err(invalid(
                "source freeze is from another actual recovery session",
            ));
        }
        let frozen = session
            .frozen
            .as_ref()
            .ok_or_else(|| invalid("recovery freeze is leased to an image installer"))?;
        self.gate
            .validate_quiescent_frozen(scope.range_id, frozen)?;
        Ok(Arc::clone(frozen))
    }
    pub(crate) fn observe_history(
        &self,
        observer: &MetadataReadParticipant,
        request: &RecoveryFencedProbeRequest,
        parent: &CancellationToken,
    ) -> Result<RecoveryHistoryObservation> {
        let token = request.cancellation(parent)?;
        let _operation = self.reserve_observer(request.scope.range_id)?;
        self.observe_history_inner(observer, request, &token)
    }
    fn observe_history_inner(
        &self,
        observer: &MetadataReadParticipant,
        request: &RecoveryFencedProbeRequest,
        token: &CancellationToken,
    ) -> Result<RecoveryHistoryObservation> {
        let business = Uuid::now_v7();
        let challenge = Uuid::now_v7();
        let scope = &request.scope;
        let purpose = RecoveryObservationRoleAdmission::purpose(scope)?;
        let witness = self.provider.witness_recovery_role(
            observer,
            business,
            scope.range_id,
            scope.range_epoch,
            scope.recovery_nonce,
            challenge,
            purpose,
            &token,
        )?;
        let role = RecoveryObservationRoleAdmission::from_witness(
            witness,
            observer,
            &self.local_node_id,
            business,
            challenge,
            scope,
        )?;
        let token = token.child_with_deadline(role.deadline());
        // This cannot create/refresh a durable fence; the service below must
        // find the exact already-persisted session and native DB incarnation.
        let frozen = if matches!(
            scope.purpose,
            MetadataRecoveryRolePurpose::CurrentJointRecovery { .. }
        ) {
            self.source_capture_freeze(scope)?
        } else {
            let service = loop {
                token.check()?;
                if let Some(service) = self.service.try_lock_for(LATCH_POLL) {
                    break service;
                }
            };
            service.require_persisted_recovery_scope(scope)?;
            drop(service);
            self.frozen(scope, &token, false)?
        };
        let service = loop {
            token.check()?;
            if let Some(service) = self.service.try_lock_for(LATCH_POLL) {
                break service;
            }
        };
        let reply = service.observe_native_recovery_history(&role, request, &frozen, &token)?;
        token.check()?;
        RecoveryHistoryObservation::from_local(
            reply,
            self.provider.local_participant(),
            request,
            token.deadline().unwrap(),
        )
    }
    pub(crate) fn new(
        service: Arc<Mutex<ClusterDataNodeService>>,
        provider: Arc<MetadataReadProvider>,
    ) -> Self {
        let (local_node_id, gate) = {
            let service = service.lock();
            (service.node_id().clone(), service.range_mutation_gate())
        };
        Self::from_actual_service_parts(service, provider, local_node_id, gate)
    }
    pub(crate) fn new_cancellable(
        service: Arc<Mutex<ClusterDataNodeService>>,
        provider: Arc<MetadataReadProvider>,
        parent: &CancellationToken,
    ) -> Result<Self> {
        let (local_node_id, gate) = loop {
            parent.check()?;
            if let Some(actual) = service.try_lock_for(LATCH_POLL) {
                parent.check()?;
                break (actual.node_id().clone(), actual.range_mutation_gate());
            }
        };
        Ok(Self::from_actual_service_parts(
            service,
            provider,
            local_node_id,
            gate,
        ))
    }
    fn from_actual_service_parts(
        service: Arc<Mutex<ClusterDataNodeService>>,
        provider: Arc<MetadataReadProvider>,
        local_node_id: ClusterNodeId,
        gate: RangeMutationGate,
    ) -> Self {
        Self {
            service,
            provider,
            local_node_id,
            gate,
            #[cfg(feature = "tls-replication")]
            event_dispatcher: Mutex::new(std::sync::Weak::new()),
            sessions: Arc::new(Mutex::new(Sessions::default())),
            participant_transport: None,
            #[cfg(test)]
            test_hot_completion_reply_loss: Mutex::new(None),
            #[cfg(test)]
            test_native_apply_pre_effect: Mutex::new(None),
            #[cfg(test)]
            test_completion_reply_barrier: Mutex::new(None),
            #[cfg(test)]
            test_read_io_barrier: Mutex::new(None),
            #[cfg(all(test, feature = "tls-replication"))]
            test_point_snapshot_barrier: Mutex::new(None),
        }
    }
    pub(crate) fn with_participant_transport(
        mut self,
        transport: Arc<dyn crate::distribution_range_consensus::RangeWriteTransport>,
    ) -> Self {
        self.participant_transport = Some(transport);
        self
    }
    #[cfg(test)]
    pub(crate) fn test_install_completion_reply_barrier(
        &self,
    ) -> Arc<NativeCompletionReplyBarrier> {
        let barrier = Arc::new(NativeCompletionReplyBarrier::default());
        let mut slot = self.test_completion_reply_barrier.lock();
        assert!(slot.is_none());
        *slot = Some(Arc::clone(&barrier));
        barrier
    }
    #[cfg(test)]
    pub(crate) fn test_wait_completion_reply(&self, token: &CancellationToken) -> Result<()> {
        // One-shot test-only reply loss boundary, after the ACTUAL producer
        // returned validated native-WAL completion evidence. No DB/service lock.
        let barrier = self.test_completion_reply_barrier.lock().take();
        if let Some(barrier) = barrier {
            barrier
                .entered
                .store(true, std::sync::atomic::Ordering::SeqCst);
            while !barrier.released.load(std::sync::atomic::Ordering::SeqCst) {
                token.check()?;
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        Ok(())
    }
    pub(crate) fn active_contexts(&self) -> Result<usize> {
        self.sessions
            .try_lock()
            .map(|sessions| sessions.contexts)
            .ok_or_else(|| invalid("native runtime context ownership busy"))
    }
    #[cfg(test)]
    pub(crate) fn test_active_context_count(&self) -> usize {
        self.sessions.lock().contexts
    }
    #[track_caller]
    fn reserve(&self, range: RangeId) -> Result<Arc<Operation>> {
        self.reserve_context(range, true)
    }
    #[track_caller]
    fn reserve_observer(&self, range: RangeId) -> Result<Arc<Operation>> {
        self.reserve_context(range, false)
    }
    #[track_caller]
    fn reserve_context(&self, range: RangeId, exclusive: bool) -> Result<Arc<Operation>> {
        self.reserve_context_locked(range, exclusive, self.sessions.lock())
    }
    /// The refusal a Strong read of `range` would meet at its admission
    /// because the range's exclusive context is held now, read without
    /// waiting (`None` when free, or when the contexts latch is busy, which
    /// the admission itself decides). An early refusal of what the admission
    /// would refuse anyway; it grants nothing.
    pub(crate) fn point_context_held(&self, range: RangeId) -> Option<String> {
        let sessions = self.sessions.try_lock()?;
        sessions
            .active
            .contains(&range)
            .then(|| sessions.busy(range, true))
    }
    #[track_caller]
    fn try_reserve_point_context(&self, range: RangeId) -> Result<Arc<Operation>> {
        let sessions = self
            .sessions
            .try_lock()
            .ok_or_else(|| invalid("receiver contexts are busy before point-read admission"))?;
        self.reserve_context_locked(range, true, sessions)
    }
    #[track_caller]
    fn reserve_context_locked(
        &self,
        range: RangeId,
        exclusive: bool,
        mut sessions: parking_lot::MutexGuard<'_, Sessions>,
    ) -> Result<Arc<Operation>> {
        if sessions
            .current
            .get(&range)
            .is_some_and(|s| s.frozen.is_none())
            || sessions.contexts >= MAX_CONTEXTS
            || (exclusive
                && (sessions.active.len() >= MAX_EXCLUSIVE_CONTEXTS
                    || !sessions.active.insert(range)))
        {
            return Err(invalid(&sessions.busy(range, exclusive)));
        }
        sessions.contexts += 1;
        sessions.next_holder += 1;
        let holder = sessions.next_holder;
        sessions.holders.push(ContextHolder {
            id: holder,
            range,
            exclusive,
            at: std::panic::Location::caller(),
            since: Instant::now(),
        });
        Ok(Arc::new(Operation {
            sessions: Arc::clone(&self.sessions),
            range,
            exclusive,
            holder,
        }))
    }
    fn frozen(
        &self,
        scope: &RecoveryFenceScope,
        token: &CancellationToken,
        replace: bool,
    ) -> Result<Arc<FrozenRangeMutationPermit>> {
        token.check()?;
        {
            let mut sessions = self.sessions.lock();
            if let Some(session) = sessions.current.get_mut(&scope.range_id) {
                let actual = session
                    .frozen
                    .as_ref()
                    .ok_or_else(|| invalid("recovery freeze is leased to an image installer"))?;
                if actual.owner() != session.scope.freeze_owner()? {
                    return Err(invalid("retained image freeze requires actual catalogue adoption before any recovery rotation"));
                }
                if session.scope.same_session(scope) {
                    let frozen = session.frozen.as_ref().ok_or_else(|| {
                        invalid("recovery freeze is leased to an image installer")
                    })?;
                    if frozen.owner() != scope.freeze_owner()? {
                        return Err(invalid("image installation has not returned its freeze through catalogue adoption"));
                    }
                    self.gate
                        .validate_quiescent_frozen(scope.range_id, frozen)?;
                    return Ok(Arc::clone(frozen));
                }
                if !replace {
                    return Err(invalid(
                        "read-only observation cannot rotate a recovery freeze",
                    ));
                }
                // Every replace caller already passed actual fresh metadata,
                // birth and durable-session preflight. Dropping this readonly
                // pin keeps the old durable refusal and owned freeze intact;
                // outstanding status holders still force a bounded retry.
                session.native_prepared.take();
                let frozen =
                    Arc::get_mut(session.frozen.as_mut().ok_or_else(|| {
                        invalid("recovery freeze is leased to an image installer")
                    })?)
                    .ok_or_else(|| {
                        invalid("old recovery freeze still has a source/callback owner")
                    })?;
                frozen.try_rotate_owner(scope.freeze_owner()?)?;
                session.scope = scope.clone();
                return Ok(Arc::clone(session.frozen.as_ref().unwrap()));
            }
            if sessions.current.len() + sessions.installing.len() + sessions.replacing.len()
                >= MAX_SESSIONS
            {
                return Err(invalid("receiver recovery session bound reached"));
            }
        }
        let remaining = token
            .deadline()
            .and_then(|d| d.checked_duration_since(Instant::now()))
            .ok_or_else(|| invalid("recovery drain deadline expired"))?;
        // No service/database/session-map lock while waiting for WAL callbacks.
        let frozen =
            Arc::new(
                self.gate
                    .freeze(scope.range_id, scope.freeze_owner()?, remaining, token)?,
            );
        token.check()?;
        let mut sessions = self.sessions.lock();
        sessions.current.insert(
            scope.range_id,
            Session {
                scope: scope.clone(),
                frozen: Some(Arc::clone(&frozen)),
                image_preflight: None,
                native_prepared: None,
            },
        );
        Ok(frozen)
    }
    fn preflight_recovery_with_retained_frozen(
        &self,
        service: &ClusterDataNodeService,
        role: &RecoveryRoleAdmission,
        scope: &RecoveryFenceScope,
        token: &CancellationToken,
    ) -> Result<()> {
        if matches!(
            scope.purpose,
            MetadataRecoveryRolePurpose::CurrentJointRecovery { .. }
        ) {
            let frozen = self
                .sessions
                .try_lock()
                .ok_or_else(|| invalid("receiver recovery session busy during fence preflight"))?
                .current
                .get(&scope.range_id)
                .filter(|session| session.scope.same_session(scope))
                .and_then(|session| session.frozen.clone());
            if let Some(frozen) = frozen.as_deref() {
                self.gate
                    .validate_quiescent_frozen(scope.range_id, frozen)?;
                return service.preflight_native_recovery_with_frozen(
                    role,
                    scope,
                    Some(frozen),
                    token,
                );
            }
        }
        service.preflight_native_recovery(role, scope, token)
    }
    pub(crate) fn fence_epoch(
        &self,
        initiator: &MetadataReadParticipant,
        request: &RecoveryEpochFenceRequest,
        parent: &CancellationToken,
    ) -> Result<RecoveryFenceObservation> {
        let token = request.cancellation(parent)?;

        // FENCE_TRACE_BEGIN
        #[cfg(test)]
        let _fence_trace = super::fence_trace::Context::enter(
            "receiver",
            &self.local_node_id,
            &request.scope,
            None,
            parent.deadline(),
            None,
            token.deadline(),
        );
        // FENCE_TRACE_END

        // FENCE_TRACE_BEGIN
        #[cfg(test)]
        crate::distribution_range_recovery::fence_trace::mark("runtime-reserve-begin");
        // FENCE_TRACE_END
        let _operation = self.reserve(request.scope.range_id)?;

        // FENCE_TRACE_BEGIN
        #[cfg(test)]
        crate::distribution_range_recovery::fence_trace::mark("runtime-reserve-ok");
        // FENCE_TRACE_END
        let business = Uuid::now_v7();
        let challenge = Uuid::now_v7();
        let scope = &request.scope;
        // Actual initiating peer and fresh recipient challenge enter a new
        // metadata leader begin/probe/record/finish; no cached role fallback.

        // FENCE_TRACE_BEGIN
        #[cfg(test)]
        crate::distribution_range_recovery::fence_trace::mark("recipient-witness-begin");
        // FENCE_TRACE_END
        let observation = self.provider.witness_recovery_role(
            initiator,
            business,
            scope.range_id,
            scope.range_epoch,
            scope.recovery_nonce,
            challenge,
            scope.purpose.clone(),
            &token,
        )?;

        // FENCE_TRACE_BEGIN
        #[cfg(test)]
        crate::distribution_range_recovery::fence_trace::mark("recipient-witness-ok");
        // FENCE_TRACE_END
        let role = RecoveryRoleAdmission::from_witness(
            observation,
            initiator,
            &self.local_node_id,
            business,
            scope.range_id,
            scope.range_epoch,
            scope.recovery_nonce,
            challenge,
            &scope.purpose,
        )?;
        scope.require_role(&role)?;
        let token = token.child_with_deadline(role.deadline());
        // FENCE_TRACE_BEGIN
        #[cfg(test)]
        super::fence_trace::role_ids(business, role.context_id(), role.recipient_challenge());
        // FENCE_TRACE_END

        // FENCE_TRACE_BEGIN
        #[cfg(test)]
        super::fence_trace::deadlines(
            "recipient-role-bound",
            parent.deadline(),
            Some(role.deadline()),
            token.deadline(),
        );
        // FENCE_TRACE_END

        {
            // FENCE_TRACE_BEGIN
            #[cfg(test)]
            crate::distribution_range_recovery::fence_trace::mark(
                "preflight-service-acquire-begin",
            );
            // FENCE_TRACE_END
            let service = loop {
                token.check()?;
                if let Some(service) = self.service.try_lock_for(LATCH_POLL) {
                    break service;
                }
            };

            // FENCE_TRACE_BEGIN
            #[cfg(test)]
            crate::distribution_range_recovery::fence_trace::mark("preflight-service-acquire-ok");
            // FENCE_TRACE_END

            // FENCE_TRACE_BEGIN
            #[cfg(test)]
            crate::distribution_range_recovery::fence_trace::mark("service-preflight-begin");
            // FENCE_TRACE_END
            self.preflight_recovery_with_retained_frozen(&service, &role, scope, &token)?;
            // FENCE_TRACE_BEGIN
            #[cfg(test)]
            crate::distribution_range_recovery::fence_trace::mark("service-preflight-ok");
            // FENCE_TRACE_END
        }

        // FENCE_TRACE_BEGIN
        #[cfg(test)]
        crate::distribution_range_recovery::fence_trace::mark("runtime-freeze-drain-begin");
        // FENCE_TRACE_END
        let frozen = self.frozen(scope, &token, true)?;

        // FENCE_TRACE_BEGIN
        #[cfg(test)]
        crate::distribution_range_recovery::fence_trace::mark("runtime-freeze-drain-ok");
        // FENCE_TRACE_END
        token.check()?;
        // FENCE_TRACE_BEGIN
        #[cfg(test)]
        crate::distribution_range_recovery::fence_trace::mark("postfreeze-service-acquire-begin");
        // FENCE_TRACE_END
        let mut service = loop {
            token.check()?;
            if let Some(service) = self.service.try_lock_for(LATCH_POLL) {
                break service;
            }
        };

        // FENCE_TRACE_BEGIN
        #[cfg(test)]
        crate::distribution_range_recovery::fence_trace::mark("postfreeze-service-acquire-ok");
        // FENCE_TRACE_END

        // FENCE_TRACE_BEGIN
        #[cfg(test)]
        crate::distribution_range_recovery::fence_trace::mark("service-fence-producer-begin");
        // FENCE_TRACE_END
        let reply = service.fence_native_recovery(&role, scope, &frozen, &token)?;

        // FENCE_TRACE_BEGIN
        #[cfg(test)]
        crate::distribution_range_recovery::fence_trace::mark("service-fence-producer-ok");
        // FENCE_TRACE_END
        token.check()?;
        // FENCE_TRACE_BEGIN
        #[cfg(test)]
        crate::distribution_range_recovery::fence_trace::mark("local-observation-projection-begin");
        // FENCE_TRACE_END
        RecoveryFenceObservation::from_local(
            reply,
            self.provider.local_participant(),
            scope,
            token.deadline().unwrap(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{RangeImageBirthMember, RangeImageBirthSpec};
    use crate::{
        BicDb, ClusterDataNodeService, ClusterNode, DbConfig, DistributionConfig,
        DistributionStore, PlannedReplicaMove, RebalancePlan, ReplicaMoveReason, StorageMode,
    };
    use parking_lot::RwLock;

    #[test]
    fn collection_workers_release_their_context_before_teardown_returns() {
        let context = Arc::new(());
        let token = CancellationToken::uncancelable().child();
        let mut workers = CollectionWorkers::new(token.clone());
        for _ in 0..4 {
            let held = Arc::clone(&context);
            let token = token.clone();
            workers.push(std::thread::spawn(move || {
                let _held = held;
                while token.check().is_ok() {
                    std::thread::sleep(LATCH_POLL);
                }
            }));
        }
        assert_eq!(Arc::strong_count(&context), 5);
        drop(workers);
        assert_eq!(
            Arc::strong_count(&context),
            1,
            "a finished collection cannot return while cancelled workers still hold its context"
        );
    }

    #[test]
    fn collection_workers_teardown_wait_is_bounded_for_a_stuck_worker() {
        let context = Arc::new(());
        let release = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let token = CancellationToken::uncancelable().child();
        let mut workers = CollectionWorkers::new(token.clone());
        {
            let held = Arc::clone(&context);
            let release = Arc::clone(&release);
            // Stand-in for an exchange that does not observe cancellation.
            workers.push(std::thread::spawn(move || {
                let _held = held;
                while !release.load(std::sync::atomic::Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }));
        }
        let started = Instant::now();
        drop(workers);
        let waited = started.elapsed();
        assert!(token.check().is_err());
        assert!(
            waited >= WORKER_EXIT_WAIT,
            "teardown returned early: {waited:?}"
        );
        assert!(
            waited < Duration::from_secs(5),
            "teardown wait must stay bounded: {waited:?}"
        );
        assert_eq!(
            Arc::strong_count(&context),
            2,
            "a worker that outlasts the bound keeps its context"
        );
        release.store(true, std::sync::atomic::Ordering::SeqCst);
        let until = Instant::now() + Duration::from_secs(5);
        while Arc::strong_count(&context) != 1 {
            assert!(Instant::now() < until, "released worker failed to leave");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn actual_runtime_handoff_uses_committed_session_owner_after_normal_preflight() {
        let root = tempfile::tempdir().unwrap();
        let node = ClusterNodeId::new("n1").unwrap();
        let target = ClusterNodeId::new("n2").unwrap();
        let bootstrap = Uuid::now_v7();
        let config = DistributionConfig {
            enabled: true,
            cluster_id: crate::ClusterId::new("actual-runtime-handoff").unwrap(),
            node_id: node.clone(),
            node_address: "127.0.0.1:10101".into(),
            initial_ranges: 1,
            replication_factor: 1,
            range_image_bootstrap_id: Some(bootstrap),
            ..Default::default()
        };
        let mut control =
            DistributionStore::initialize_at(root.path().join("control"), config, true, 1).unwrap();
        control
            .join_node(
                ClusterNode::new(target.clone(), "127.0.0.1:10102", 1, 1_000_000, 2).unwrap(),
                &node,
                2,
            )
            .unwrap();
        let initial = control.topology().ranges.values().next().unwrap().clone();
        control
            .apply_rebalance_plan(
                &RebalancePlan {
                    id: "runtime-owner-plan".into(),
                    topology_generation: control.topology().generation,
                    created_at_ms: 3,
                    replica_moves: vec![PlannedReplicaMove {
                        range_id: initial.id,
                        expected_epoch: initial.epoch,
                        source: Some(node.clone()),
                        target: target.clone(),
                        estimated_bytes: 0,
                        reason: ReplicaMoveReason::LoadBalance,
                    }],
                    leader_transfers: vec![],
                    unplaced_ranges: vec![],
                    estimated_bytes_in_flight: 0,
                },
                &node,
                3,
            )
            .unwrap();
        let topology = control.topology().clone();
        let range = topology.ranges.values().next().unwrap().clone();
        let plan = topology.relocations.values().next().unwrap();
        let session = plan.handoff_session.as_ref().unwrap();
        assert_ne!(session.session_id, session.nonce);
        let providers = super::super::test_recovery_metadata_cluster(
            &root.path().join("metadata"),
            &topology,
            &node,
        )
        .unwrap();
        let provider = Arc::clone(&providers[&node]);
        let spec = RangeImageBirthSpec {
            cluster_id: topology.cluster_id.clone(),
            bootstrap_id: bootstrap,
            node_id: node.clone(),
            member_incarnation: topology.nodes[&node].incarnation,
            initial_members: topology
                .nodes
                .iter()
                .map(|(id, m)| {
                    (
                        id.clone(),
                        RangeImageBirthMember {
                            incarnation: m.incarnation,
                            tls_certificate_sha256: m.tls_certificate_sha256.clone(),
                            pending_tls_certificate_sha256: m
                                .pending_tls_certificate_sha256
                                .clone(),
                        },
                    )
                })
                .collect(),
            // Actual completed learner birth, not fabricated empty range R0.
            initial_ranges: vec![],
            restore_activation: None,
        };
        let dbconfig = DbConfig::default()
            .with_fsync(true)
            .with_storage_mode(StorageMode::ServerPaged)
            .with_paged_buffer_pool_bytes(8 * 1024 * 1024);
        let dbpath = root.path().join("db");
        let (db, _) = BicDb::create_new_range_image_database(&dbpath, dbconfig, spec).unwrap();
        let db = Arc::new(RwLock::new(db));
        let service = Arc::new(Mutex::new(
            ClusterDataNodeService::open(
                topology.cluster_id.clone(),
                node.clone(),
                &dbpath,
                Arc::clone(&db),
                true,
            )
            .unwrap(),
        ));
        let runtime = RangeRecoveryRuntime::new(Arc::clone(&service), Arc::clone(&provider));
        // Readonly peer probes must coexist with the one mutating collector,
        // but all reservations share a finite cap and detached work retains it.
        let exclusive = runtime.reserve(range.id).unwrap();
        let draining_worker = Arc::clone(&exclusive);
        let observers = (0..3)
            .map(|_| runtime.reserve_observer(range.id).unwrap())
            .collect::<Vec<_>>();
        assert!(runtime.reserve_observer(range.id).is_err());
        assert!(runtime.reserve(range.id).is_err());
        drop(observers);
        drop(exclusive);
        assert!(
            runtime.reserve(range.id).is_err(),
            "worker still owns exclusive reservation"
        );
        drop(draining_worker);
        drop(runtime.reserve(range.id).unwrap());
        let first_collector = runtime.reserve(range.id).unwrap();
        let second_collector = runtime
            .reserve(RangeId::new(range.id.get() + 1).unwrap())
            .unwrap();
        assert!(runtime
            .reserve(RangeId::new(range.id.get() + 2).unwrap())
            .is_err());
        let peer_observer = runtime.reserve_observer(range.id).unwrap();
        drop((first_collector, second_collector, peer_observer));
        let parent = CancellationToken::uncancelable()
            .child_with_deadline(Instant::now() + Duration::from_secs(5));
        let role_for = |purpose: MetadataRecoveryRolePurpose, nonce: Uuid| {
            let caller = provider.local_participant();
            let business = Uuid::now_v7();
            let challenge = Uuid::now_v7();
            let witness = provider
                .witness_recovery_role(
                    &caller,
                    business,
                    range.id,
                    range.epoch,
                    nonce,
                    challenge,
                    purpose.clone(),
                    &parent,
                )
                .unwrap();
            RecoveryRoleAdmission::from_witness(
                witness,
                &caller,
                &node,
                business,
                range.id,
                range.epoch,
                nonce,
                challenge,
                &purpose,
            )
            .unwrap()
        };
        let normal = role_for(MetadataRecoveryRolePurpose::NormalRecovery, Uuid::now_v7());
        let normal_scope = RecoveryFenceScope::from_role(&normal).unwrap();
        {
            let _blocked_database = db.write();
            let started = Instant::now();
            assert!(service
                .lock()
                .preflight_native_recovery(&normal, &normal_scope, &parent)
                .is_err());
            assert!(
                started.elapsed() < Duration::from_millis(200),
                "service cannot wait for an outer DB writer while holding its latch"
            );
        }
        let first = runtime
            .fence_epoch(
                &provider.local_participant(),
                &RecoveryEpochFenceRequest {
                    scope: normal_scope.clone(),
                    budget_ms: 3000,
                },
                &parent,
            )
            .unwrap();
        assert!(first.is_active_recovery());
        assert_eq!(
            runtime
                .source_capture_freeze(&normal_scope)
                .unwrap()
                .owner(),
            normal_scope.recovery_nonce
        );
        let mut changed = topology.clone();
        changed.generation += 1;
        changed.nodes.get_mut(&node).unwrap().tls_certificate_sha256 = Some("ab".repeat(32));
        changed.validate().unwrap();
        let changed_role = super::super::test_handoff_role_admission(
            &root.path().join("changed-credentials-metadata"),
            &changed,
            &node,
            &node,
            &node,
            plan.id,
            Duration::from_secs(3),
        )
        .unwrap();
        let changed_scope = RecoveryFenceScope::from_role(changed_role.role()).unwrap();
        assert!(service.lock().preflight_native_recovery(changed_role.role(),&changed_scope,&parent).is_err(),
            "Normal-to-Handoff bridge cannot rebind old voter credentials without an actual activation/ancestry proof");
        assert_eq!(
            runtime
                .source_capture_freeze(&normal_scope)
                .unwrap()
                .owner(),
            normal_scope.recovery_nonce
        );
        let handoff = role_for(
            MetadataRecoveryRolePurpose::CommittedHandoff {
                relocation_id: plan.id,
                plan_id: plan.plan_id.clone(),
                session_id: session.session_id,
                nonce: session.nonce,
            },
            session.nonce,
        );
        let scope = RecoveryFenceScope::from_role(&handoff).unwrap();
        assert_eq!(
            normal_scope.range_configuration_sha256,
            scope.range_configuration_sha256
        );
        assert_ne!(
            normal_scope.configuration_sha256,
            scope.configuration_sha256
        );
        let observed = runtime
            .fence_epoch(
                &provider.local_participant(),
                &RecoveryEpochFenceRequest {
                    scope: scope.clone(),
                    budget_ms: 3000,
                },
                &parent,
            )
            .unwrap();
        assert!(observed.is_active_recovery());
        assert_eq!(observed.native().native_applied_index, None);
        let frozen = runtime.source_capture_freeze(&scope).unwrap();
        assert_eq!(frozen.owner(), session.session_id);
        let gate = db.read().range_mutation_gate();
        let pin = gate.try_source_capture_read_pin(range.id, &frozen).unwrap();
        assert!(gate.try_controlled_mutation(&frozen).is_err());
        drop(pin);
        drop(frozen);
        let refused = role_for(MetadataRecoveryRolePurpose::NormalRecovery, Uuid::now_v7());
        let refused_scope = RecoveryFenceScope::from_role(&refused).unwrap();
        assert!(runtime
            .fence_epoch(
                &provider.local_participant(),
                &RecoveryEpochFenceRequest {
                    scope: refused_scope,
                    budget_ms: 3000,
                },
                &parent
            )
            .is_err());
        assert_eq!(
            runtime.source_capture_freeze(&scope).unwrap().owner(),
            session.session_id,
            "rejected normal takeover cannot rotate the actual committed-session freeze"
        );
    }
}
