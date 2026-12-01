//! A NEW immutable initial-DATA receiver, never an expanded old control mode.
//! The owner is retained before every fallible publication/drain/network step.
use super::*;
use crate::db::{NativeInitialDataGenesis, NativeWriterHostState};
use crate::distribution_native_read::NativeStrongEventDispatcher;
use crate::distribution_range_recovery::RangeRecoveryRuntime;
use crate::RangeWriteCoordinator;
use std::sync::Weak;

mod cleanup;
pub(super) mod hot_recovery;
mod old_step;
mod writer_data_domain;
use cleanup::{NativeInitialDataCleanup, NativeInitialDataCleanupSender};
use hot_recovery::NativeHotRecoveryMaintenance;
use old_step::RetainedInitialOldTable;
mod source_discovery;
#[cfg(test)]
pub(crate) use old_step::{
    after_remote_native_old_wal, before_native_old_wal, CancelOldOwnBeforeNativeWal,
    CancelRemoteOldAfterNativeWal,
};
pub(crate) use old_step::{NativeInitialOldConstraintStep, NativeInitialOldStep};

#[derive(Clone, Debug, serde::Serialize)]
pub struct NativeInitialDataRangeStatus {
    pub range_id: crate::RangeId,
    pub epoch: u64,
    pub local_leader: bool,
    pub leader_admission_observed: bool,
}
#[derive(Clone, Debug, serde::Serialize)]
pub struct NativeInitialDataStatus {
    pub receiver_listening: bool,
    pub writer_policy_current: bool,
    pub dispatcher_published: bool,
    pub strong_readiness: &'static str,
    pub replica_readiness: &'static str,
    pub ranges: Vec<NativeInitialDataRangeStatus>,
    pub cleanup_quarantined_owners: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub writer_binding_diagnostic: Option<serde_json::Value>,
    pub registry_refresh_last_attempt: Option<serde_json::Value>,
    pub hot_recovery_last_attempt: Option<serde_json::Value>,
    /// Reopened owner only: the last attempt to recover the ranges this node
    /// leads through the ordinary leader recovery. Diagnostic DATA only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reopened_leader_recovery_last_attempt: Option<serde_json::Value>,
}

/// Only this actual INITIAL owner constructs it after policy publication. It
/// is a lifetime/ingress fence, never a data QQ, Strong permit or replica vote.
pub(crate) struct NativeInitialDataAdmission {
    service: Weak<Mutex<ClusterDataNodeService>>,
    runtime: Weak<RangeRecoveryRuntime>,
    // Mutable only after this actual owner's durable policy refresh. OLD
    // operations separately retain their exact original writer snapshot.
    writer: parking_lot::RwLock<Arc<NativeWriterHostState>>,
    source_writer: parking_lot::RwLock<Weak<crate::db::InstalledNativeWriterHostGuard>>,
    source_coordinator:
        parking_lot::RwLock<Weak<RangeWriteCoordinator<TcpClusterRelocationTransport>>>,
    // Original service/open identity is never replaced by policy refresh.
    database: crate::distribution_data::ClusterServiceOpenGuard,
    root: PathBuf,
    store_open: Uuid,
    // Actual service SLOT identity, not merely a live removed Store/old ID.
    store_slot: crate::distribution_data::RangeWriteServiceSlotGuard,
    life: Weak<AtomicBool>,
    published: Arc<AtomicBool>,
    image_sources: Weak<crate::distribution_range_image::NativeRemoteImageSourceRegistry>,
    old_closures: Weak<RetainedInitialOldTable>,
    old_metadata: Weak<Mutex<crate::distribution_consensus::MetadataConsensusStore>>,
    old_provider: Weak<crate::distribution_metadata_read_provider::MetadataReadProvider>,
    old_transport: Weak<TcpClusterRelocationTransport>,
    // The same retained continuation tables the owning host drives. Sharing
    // changes who may run one bounded step, never what that step must prove.
    writer_data_domains: Weak<Mutex<super::writer_data_domain::NativeHostWriterDataDomains>>,
    bridge_steps: Weak<super::bridge_step::NativeBridgeMemberSteps>,
    // Joined continuation of an original Registered receiver only: that
    // receiver keeps serving its own bridge observations and host commands
    // on this owner's socket. Empty on every INITIAL and generic Joined host.
    registered_bridge: Weak<super::NativeRegisteredReplicaAdmission>,
}
impl NativeInitialDataAdmission {
    /// The original Registered receiver whose step RPC this socket serves.
    pub(crate) fn registered_bridge_receiver(
        &self,
    ) -> Option<Arc<super::NativeRegisteredReplicaAdmission>> {
        self.registered_bridge.upgrade()
    }
    /// Necessary original INITIAL process/slot/writer identity only. All
    /// metadata/native proof is independent; this memory check creates none.
    pub(crate) fn require_remote_new_original_memory(
        &self,
        original: &Arc<NativeWriterHostState>,
    ) -> Result<()> {
        if !self
            .life
            .upgrade()
            .is_some_and(|life| life.load(Ordering::Acquire))
            || !self.published.load(Ordering::Acquire)
        {
            return Err(invalid("remote NEW original INITIAL owner ended"));
        }
        self.database.require_live()?;
        self.store_slot.require_live()?;
        let writer = self
            .writer
            .try_read()
            .ok_or_else(|| invalid("remote NEW original writer identity busy"))?;
        if !Arc::ptr_eq(&writer, original) {
            return Err(invalid("remote NEW original writer replaced"));
        }
        original.require_remote_new_registration_memory()
    }
    /// The currently installed writer policy of this same retained owner.
    pub(super) fn writer(&self) -> Arc<NativeWriterHostState> {
        Arc::clone(&self.writer.read())
    }
    /// Only the retained owner calls this, after the replacement policy is
    /// durable and its hook installed. Lifetime, Store slot and root stay the
    /// original ones; this is not a role, quorum or serving grant.
    pub(super) fn replace_writer(&self, writer: Arc<NativeWriterHostState>) {
        *self.writer.write() = writer;
    }
    /// Follow only the existing INITIAL owner's completed actual policy
    /// replacement. This installs no policy or grant; Joined has no source
    /// registry and cannot populate these bindings through writer refresh.
    fn replace_initial_writer(
        &self,
        writer: Arc<NativeWriterHostState>,
        guard: &Arc<crate::db::InstalledNativeWriterHostGuard>,
        coordinator: &Arc<RangeWriteCoordinator<TcpClusterRelocationTransport>>,
    ) -> Result<()> {
        if self.image_sources.upgrade().is_none() {
            return Err(invalid(
                "Joined/non-INITIAL owner cannot acquire donor bindings",
            ));
        }
        let mut current = self.writer.write();
        *self.source_writer.write() = Arc::downgrade(guard);
        *self.source_coordinator.write() = Arc::downgrade(coordinator);
        *current = writer;
        Ok(())
    }
    /// A Registered member that joined DATA through the joint handoff binds
    /// the same necessary lifetime/slot/writer refusals as an INITIAL owner.
    /// It has no image-source registry and no INITIAL genesis.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn for_joined_owner(
        service: &Arc<Mutex<ClusterDataNodeService>>,
        runtime: &Arc<RangeRecoveryRuntime>,
        database: crate::distribution_data::ClusterServiceOpenGuard,
        writer: Arc<NativeWriterHostState>,
        root: PathBuf,
        store_slot: crate::distribution_data::RangeWriteServiceSlotGuard,
        life: &Arc<AtomicBool>,
        published: Arc<AtomicBool>,
        registered_bridge: Weak<super::NativeRegisteredReplicaAdmission>,
    ) -> Self {
        Self {
            service: Arc::downgrade(service),
            runtime: Arc::downgrade(runtime),
            writer: parking_lot::RwLock::new(writer),
            source_writer: parking_lot::RwLock::new(Weak::new()),
            source_coordinator: parking_lot::RwLock::new(Weak::new()),
            database,
            root,
            store_open: store_slot.id(),
            store_slot,
            life: Arc::downgrade(life),
            published,
            image_sources: Weak::new(),
            // A Joined lifecycle supplies no INITIAL OLD/source authority.
            old_closures: Weak::new(),
            old_metadata: Weak::new(),
            old_provider: Weak::new(),
            old_transport: Weak::new(),
            writer_data_domains: Weak::new(),
            bridge_steps: Weak::new(),
            registered_bridge,
        }
    }
    pub(crate) fn require_live(&self) -> Result<()> {
        if !self
            .life
            .upgrade()
            .is_some_and(|live| live.load(Ordering::Acquire))
        {
            return Err(invalid("initial DATA owner is stopping or ended"));
        }
        self.database.require_live()?;
        self.store_slot.require_live()?;
        if self.store_slot.id() != self.store_open {
            return Err(invalid("initial DATA actual Store slot/open differs"));
        }
        self.writer().require_store(&self.root, self.store_open)
    }
    /// Necessary same-service/current-slot refusal, never routing/Q/read/write
    /// authority. The constructor captured the actual slot under that service.
    pub(crate) fn require_routing_service(
        &self,
        service: &Arc<Mutex<ClusterDataNodeService>>,
        expected_store_open: Uuid,
    ) -> Result<()> {
        self.require_live()?;
        if self
            .service
            .upgrade()
            .is_none_or(|actual| !Arc::ptr_eq(&actual, service))
            || self.store_open != expected_store_open
        {
            return Err(invalid(
                "initial DATA routing belongs to another actual service/Store",
            ));
        }
        Ok(())
    }
    pub(crate) fn require_listener(
        &self,
        service: &Arc<Mutex<ClusterDataNodeService>>,
        runtime: &Arc<RangeRecoveryRuntime>,
    ) -> Result<()> {
        self.require_live()?;
        if self
            .service
            .upgrade()
            .is_none_or(|actual| !Arc::ptr_eq(&actual, service))
            || self
                .runtime
                .upgrade()
                .is_none_or(|actual| !Arc::ptr_eq(&actual, runtime))
        {
            return Err(invalid(
                "initial DATA receiver changed actual service/runtime",
            ));
        }
        Ok(())
    }
    /// Necessary source-only ingress refusal. Joined owners deliberately have
    /// no actual INITIAL source registry/process, even though they share the
    /// immutable Append/Get listener. No role or capture grant is made here.
    pub(crate) fn require_initial_source_hosting(&self) -> Result<()> {
        self.require_live()?;
        self.image_sources
            .upgrade()
            .ok_or_else(|| invalid("Joined/non-INITIAL owner has no source hosting authority"))?
            .require_original_process()
    }
    pub(crate) fn observe_remote_image_source_frame(
        &self,
        actual_target: &crate::distribution_consensus::MetadataReadParticipant,
        request: &crate::distribution_range_image::NativeRemoteImageSourceRequestV1,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_image::ActualNativeRemoteImageSourceFrame> {
        self.require_live()?;
        let sources = self
            .image_sources
            .upgrade()
            .ok_or_else(|| invalid("actual source image owner ended"))?;
        let frame = sources.observe_frame(actual_target, request, parent)?;
        self.require_live()?;
        parent.check()?;
        Ok(frame)
    }
    pub(crate) fn application_published(&self) -> Result<bool> {
        self.require_live()?;
        Ok(self.published.load(Ordering::Acquire))
    }
}

pub(super) struct NativeInitialDataHost {
    initial: Arc<NativeInitialConsensusLaunch>,
    enrollment: Option<NativeInitialWriterEnrollment>,
    genesis: BTreeMap<crate::RangeId, NativeInitialDataGenesis>,
    runtime: Option<Arc<RangeRecoveryRuntime>>,
    dispatcher: Option<Arc<NativeStrongEventDispatcher>>,
    admission: Option<Arc<NativeInitialDataAdmission>>,
    old_listener: Option<ClusterDataServerHandle>,
    drained: Option<DrainedClusterDataListener>,
    listener: Option<ClusterDataServerHandle>,
    life: Arc<AtomicBool>,
    published: Arc<AtomicBool>,
    stopping: bool,
    cleanup: Option<NativeInitialDataCleanupSender>,
    hot_recovery: Option<Arc<NativeHotRecoveryMaintenance>>,
    registry_refresh_last_attempt: Option<serde_json::Value>,
    reopened_leader_recovery_last_attempt: Option<serde_json::Value>,
    image_sources: Option<Arc<crate::distribution_range_image::NativeRemoteImageSourceRegistry>>,
    old_closures: Arc<RetainedInitialOldTable>,
    writer_data_domains: Arc<Mutex<super::writer_data_domain::NativeHostWriterDataDomains>>,
    bridge_steps: Arc<super::bridge_step::NativeBridgeMemberSteps>,
}
impl Drop for NativeInitialDataHost {
    fn drop(&mut self) {
        self.life.store(false, Ordering::Release);
        self.published.store(false, Ordering::Release);
        if let Some(hot) = &self.hot_recovery {
            hot.request_shutdown();
        }
        if let Some(dispatcher) = &self.dispatcher {
            // Atomic ingress flags above are immediate. A contended binding
            // is cleared by the retained cleanup worker, never waited on here.
            dispatcher.try_clear_for_cleanup();
        }
        for listener in [&self.listener, &self.old_listener].into_iter().flatten() {
            listener.request_shutdown();
        }
        if self.enrollment.is_some() {
            // The reaper exists BEFORE any installed hook. Dropping never
            // waits for network/DB/commit locks and never creates new grants.
            let cleanup = NativeInitialDataCleanup::take_from(self);
            if let Some(sender) = &self.cleanup {
                sender.defer(cleanup);
            } else {
                // Construction cannot install without the reaper. Preserve
                // owners rather than accidentally revoke/lose an unknown cut.
                cleanup.quarantine();
            }
        }
    }
}
/// How long a DATA listener start repeats a busy latch refusal. The holders
/// are this node's own short metadata/service sections.
const LISTENER_LATCH_WAIT: Duration = Duration::from_millis(250);
impl NativeInitialDataHost {
    pub(super) fn start_hot_process(&self, process: &CancellationToken) -> Result<()> {
        process.check()?;
        if let Some(sources) = &self.image_sources {
            sources.bind_original_process(process)?;
        }
        if !self.published.load(Ordering::Acquire) {
            return Ok(());
        }
        self.hot_recovery
            .as_ref()
            .ok_or_else(|| invalid("published DATA host lost retained maintenance owner"))?
            .start(process)
    }
    /// The write coordinator of the ranges this open DATA owner leads.
    pub(super) fn range_write_coordinator(
        &self,
    ) -> Option<
        Arc<
            crate::distribution_range_consensus::RangeWriteCoordinator<
                TcpClusterRelocationTransport,
            >,
        >,
    > {
        self.enrollment
            .as_ref()
            .map(|enrollment| Arc::clone(&enrollment.coordinator))
    }
    pub(super) fn is_running(&self) -> bool {
        // A failed finite drain retains the owner/handle for retry, but must
        // not let the CLI restart a metadata supervisor on a stopping socket.
        !self.stopping && self.listener.is_some()
    }
    fn new(
        initial: Arc<NativeInitialConsensusLaunch>,
        listener: ClusterDataServerHandle,
    ) -> Result<Self> {
        if initial.seed.spec.initial_ranges.is_empty() {
            return Err(invalid("blank learner has no INITIAL data ranges"));
        }
        Ok(Self {
            initial,
            enrollment: None,
            image_sources: None,
            old_closures: Arc::new(Mutex::new(BTreeMap::new())),
            registry_refresh_last_attempt: None,
            reopened_leader_recovery_last_attempt: None,
            writer_data_domains: Default::default(),
            bridge_steps: Default::default(),
            genesis: BTreeMap::new(),
            runtime: None,
            dispatcher: None,
            admission: None,
            old_listener: Some(listener),
            drained: None,
            listener: None,
            life: Arc::new(AtomicBool::new(true)),
            published: Arc::new(AtomicBool::new(false)),
            stopping: false,
            cleanup: None,
            hot_recovery: None,
        })
    }
    fn advance(
        &mut self,
        leader: &ClusterNodeId,
        network: &ClusterNetworkTransportConfig,
        parent: &CancellationToken,
    ) -> Result<()> {
        parent.check()?;
        if self.stopping {
            return Err(invalid("stopping INITIAL data owner cannot restart"));
        }
        if self.cleanup.is_none() {
            // This retained revocation-only worker must exist BEFORE an
            // actual hook can create coor -> service -> DB ownership.
            self.cleanup = Some(NativeInitialDataCleanupSender::ensure(parent)?);
        }
        if self.enrollment.is_none() {
            let topology = self
                .initial
                .topology
                .try_read()
                .ok_or_else(|| invalid("initial DATA routing busy"))?
                .clone();
            let database = self
                .initial
                .seed
                .database
                .try_read()
                .ok_or_else(|| invalid("initial DATA database busy"))?;
            // No R0 reconstruction: these sealed facts come from this SAME
            // retained INITIAL factory, protected original native anchors.
            // A reopened owner holds no genesis proof and never asks for
            // one: its ranges take the ordinary leader recovery below.
            if !self.initial.reopened() {
                for range in &self.initial.seed.spec.initial_ranges {
                    let proof = database.observe_initial_data_genesis(
                        &self.initial.seed.factory,
                        range,
                        &topology,
                    )?;
                    self.genesis.insert(range.id, proof);
                }
            }
            drop(database);
            let initial = self.initial.clone();
            initial.enroll_initial_writer_retained(leader, parent, |owner| {
                self.enrollment = Some(owner)
            })?;
        }
        let enrollment = self.enrollment.as_ref().unwrap();
        if self.runtime.is_none() {
            self.runtime = Some(Arc::new(
                RangeRecoveryRuntime::new_cancellable(
                    self.initial.service.clone(),
                    self.initial.provider.clone(),
                    parent,
                )?
                .with_participant_transport(self.initial.transport.clone()),
            ));
        }
        let runtime = self.runtime.as_ref().unwrap();
        if self.dispatcher.is_none() {
            self.dispatcher = Some(NativeStrongEventDispatcher::new(
                &self.initial.service,
                runtime,
                &self.initial.transport,
                &self.initial.topology,
            )?);
        }
        if self.image_sources.is_none() {
            self.image_sources = Some(Arc::new(
                crate::distribution_range_image::NativeRemoteImageSourceRegistry::new(
                    self.initial.transport.clone(),
                    self.initial.provider.clone(),
                ),
            ));
        }
        if self.admission.is_none() {
            let service = self
                .initial
                .service
                .try_lock()
                .ok_or_else(|| invalid("initial DATA service busy"))?;
            let reopened_range;
            let range = match self.genesis.values().next() {
                Some(proof) => proof.range(),
                None => {
                    // Reopened owner: any range this node currently votes
                    // in, from the configuration its new policy was built on.
                    reopened_range = self
                        .initial
                        .topology
                        .try_read()
                        .ok_or_else(|| invalid("reopened DATA routing busy"))?
                        .ranges
                        .values()
                        .find(|range| {
                            range.replicas.iter().any(|replica| {
                                replica.node_id == self.initial.seed.spec.node_id
                                    && replica.role == crate::distribution::RangeReplicaRole::Voter
                            })
                        })
                        .cloned()
                        .ok_or_else(|| {
                            invalid("reopened INITIAL owner votes in no committed range")
                        })?;
                    &reopened_range
                }
            };
            let (writer, root) = service.retain_initial_data_writer(
                &enrollment.coordinator,
                &enrollment.guard,
                range,
            )?;
            self.admission = Some(Arc::new(NativeInitialDataAdmission {
                service: Arc::downgrade(&self.initial.service),
                runtime: Arc::downgrade(runtime),
                writer: parking_lot::RwLock::new(writer),
                source_writer: parking_lot::RwLock::new(Arc::downgrade(&enrollment.guard)),
                source_coordinator: parking_lot::RwLock::new(Arc::downgrade(
                    &enrollment.coordinator,
                )),
                database: service.listener_open_guard(),
                root,
                store_open: service.native_initial_listener_store_open_id(),
                store_slot: service.native_replica_listener_store_open_guard(),
                life: Arc::downgrade(&self.life),
                published: self.published.clone(),
                image_sources: Arc::downgrade(self.image_sources.as_ref().unwrap()),
                old_closures: Arc::downgrade(&self.old_closures),
                old_metadata: Arc::downgrade(&self.initial.metadata),
                old_provider: Arc::downgrade(&self.initial.provider),
                old_transport: Arc::downgrade(&self.initial.transport),
                writer_data_domains: Arc::downgrade(&self.writer_data_domains),
                bridge_steps: Arc::downgrade(&self.bridge_steps),
                registered_bridge: Weak::new(),
            }));
        }
        if self.hot_recovery.is_none() {
            // Construction retains original objects only. Finite DataOpen
            // NEVER starts a maintenance worker or creates process authority.
            self.hot_recovery = Some(NativeHotRecoveryMaintenance::new(self)?);
        }
        let admission = self.admission.as_ref().unwrap();
        admission.require_live()?;
        if self.drained.is_none() {
            self.drained = Some(
                self.old_listener
                    .as_mut()
                    .ok_or_else(|| invalid("initial DATA stopping owner absent"))?
                    .stop_and_drain(parent)?,
            );
        }
        self.drained
            .as_ref()
            .unwrap()
            .require_service(&self.initial.service)?;
        self.old_listener.take();
        self.start_listener(network, parent)?;
        let enrollment = self.enrollment.as_ref().unwrap();
        let runtime = self.runtime.as_ref().unwrap();
        let admission = self.admission.as_ref().unwrap();
        parent.check()?;
        // Replica protocol is available now; APP remains explicitly closed
        // until all LOCAL leader ranges pass actual cancellable readiness.
        for proof in self.genesis.values() {
            if proof.range().leader == self.initial.seed.spec.node_id
                && !enrollment
                    .coordinator
                    .initial_data_leader_admission_observed(proof.range())
            {
                enrollment.coordinator.recover_initial_native_genesis(
                    runtime,
                    &enrollment.guard,
                    proof,
                    leader,
                    parent,
                )?;
            }
        }
        parent.check()?;
        let already_published = self.published.load(Ordering::Acquire);
        let dispatcher = self.dispatcher.as_ref().unwrap();
        dispatcher.publish(&enrollment.coordinator, &enrollment.guard)?;
        if let Err(error) = parent.check().and_then(|_| admission.require_live()) {
            // APP and typed Get are still fenced by published=false. Clearing
            // this first unpublished slot cannot revoke an acknowledged APP.
            if !already_published {
                dispatcher.clear();
            }
            return Err(error);
        }
        // Ingress publication is the successful action's linearization point.
        // Do not revoke an earlier successful publication on a later retry.
        self.published.store(true, Ordering::Release);
        if self.initial.reopened() {
            // Publication admits nothing for a led range by itself: every
            // write still requires that range's recovered epoch, which only
            // the recovery below (or the hot maintenance) can establish.
            // Its refusal is retained for the owner's later attempts.
            let _ = self.recover_reopened_leadership(parent);
        }
        Ok(())
    }
    /// Reopened owner only. The ranges this node leads have no recovered
    /// epoch in this process. Run the ordinary leader recovery: it needs a
    /// current voter quorum, refuses a leader that is behind that quorum and
    /// refuses any unresolved tail (those need native recovery), and grants
    /// nothing else. Returns the number of led ranges still unrecovered.
    fn recover_reopened_leadership(&mut self, parent: &CancellationToken) -> Result<usize> {
        parent.check()?;
        if !self.initial.reopened() || self.stopping || !self.published.load(Ordering::Acquire) {
            return Ok(0);
        }
        let coordinator = Arc::clone(
            &self
                .enrollment
                .as_ref()
                .ok_or_else(|| invalid("reopened leader recovery requires the retained writer"))?
                .coordinator,
        );
        self.admission
            .as_ref()
            .ok_or_else(|| invalid("reopened leader recovery requires the retained admission"))?
            .require_live()?;
        let led = self
            .initial
            .topology
            .try_read()
            .ok_or_else(|| invalid("reopened leader recovery routing busy"))?
            .ranges
            .values()
            .filter(|range| range.leader == self.initial.seed.spec.node_id)
            .cloned()
            .collect::<Vec<_>>();
        let pending = |coordinator: &RangeWriteCoordinator<TcpClusterRelocationTransport>| {
            led.iter()
                .filter(|range| !coordinator.initial_data_leader_admission_observed(range))
                .count()
        };
        if pending(&coordinator) == 0 {
            // A refusal shown earlier is stale once every led range is
            // admitted again (here, or by the hot recovery's publication).
            if self
                .reopened_leader_recovery_last_attempt
                .as_ref()
                .is_some_and(|last| last["result"] != "recovered")
            {
                self.reopened_leader_recovery_last_attempt = Some(serde_json::json!({
                    "result": "recovered", "still_unrecovered": 0,
                    "scope": "every led range is admitted again in this process; diagnostic, not authority"}));
            }
            return Ok(0);
        }
        // The tails this attempt starts from (local reads only), so a
        // recovered attempt still names what it recovered.
        let tails = led
            .iter()
            .filter(|range| !coordinator.initial_data_leader_admission_observed(range))
            .map(|range| self.reopened_tail_diagnostic(range))
            .collect::<Vec<_>>();
        let outcome = coordinator.recover_reopened_local_leadership(64);
        let remaining = pending(&coordinator);
        self.reopened_leader_recovery_last_attempt = Some(match &outcome {
            Ok(recovered) => serde_json::json!({
                "result": "recovered", "ranges": recovered, "still_unrecovered": remaining,
                "recovered_tails": tails,
                "scope": "ordinary leader recovery of this process; diagnostic, not authority"}),
            Err(error) => {
                let unrecovered = led
                    .iter()
                    .filter(|range| !coordinator.initial_data_leader_admission_observed(range))
                    .map(|range| self.reopened_tail_diagnostic(range))
                    .collect::<Vec<_>>();
                serde_json::json!({
                    "result": "refused_or_pending", "still_unrecovered": remaining,
                    "error": error.to_string().chars().take(2048).collect::<String>(),
                    "unrecovered_ranges": unrecovered,
                    "scope": "this node's own durable log tail; diagnostic, not authority"})
            }
        });
        parent.check()?;
        outcome.map(|_| remaining)
    }
    /// What this node's own durable state says about the tail of a led range
    /// whose leadership the ordinary recovery refused: local reads only, no
    /// peer is asked and nothing is decided from it.
    fn reopened_tail_diagnostic(&self, range: &crate::RangeDescriptor) -> serde_json::Value {
        let local = (|| -> Result<serde_json::Value> {
            let service = self
                .initial
                .service
                .try_lock()
                .ok_or_else(|| invalid("tail diagnostic service busy"))?;
            let progress = service.range_write_progress(range.id);
            let next = progress.resolved_through.saturating_add(1);
            let entry = service
                .probe_range_write_for_peer(range, &self.initial.seed.spec.node_id, next)?
                .entry;
            drop(service);
            let database = self
                .initial
                .seed
                .database
                .try_read()
                .ok_or_else(|| invalid("tail diagnostic database busy"))?;
            let prefix = database.native_range_prefix_observation(range.id)?;
            let writer_start = self
                .initial
                .service
                .try_lock()
                .ok_or_else(|| invalid("tail diagnostic service busy"))?
                .unfinished_native_writer_start(&database, range)?;
            let tail_state = reopened_tail_state(
                &progress,
                &prefix,
                entry.as_ref().map(|e| e.state),
                writer_start,
            );
            Ok(serde_json::json!({
                "tail_state": tail_state,
                "unfinished_native_writer_start_index": writer_start,
                "resolved_through": progress.resolved_through,
                "last_index": progress.last_index,
                "first_unresolved_index": next,
                "first_unresolved_state": entry.as_ref().map(|e| format!("{:?}", e.state)),
                "first_unresolved_command_id": entry.as_ref().map(|e| e.command.command_id.clone()),
                "native_applied_index": prefix.native_applied_index,
                "native_pending_command_index": prefix.pending_command_index,
                "native_materialized_pending_index": prefix.materialized_pending_index,
                "native_prefix_invalidated": prefix.invalidated,
            }))
        })();
        match local {
            Ok(mut value) => {
                value["range_id"] = serde_json::json!(range.id);
                value["epoch"] = serde_json::json!(range.epoch);
                value
            }
            Err(error) => serde_json::json!({
                "range_id": range.id, "epoch": range.epoch,
                "unreadable": error.to_string().chars().take(512).collect::<String>()}),
        }
    }
    /// Start the immutable DATA listener from the retained original runtime
    /// and admission. Finite and non-waiting: a busy latch is an error the
    /// same owner retries.
    fn start_listener(
        &mut self,
        network: &ClusterNetworkTransportConfig,
        parent: &CancellationToken,
    ) -> Result<()> {
        if self.listener.is_some() {
            return Ok(());
        }
        let runtime = self
            .runtime
            .as_ref()
            .ok_or_else(|| invalid("initial DATA listener has no actual runtime"))?;
        let admission = self
            .admission
            .as_ref()
            .ok_or_else(|| invalid("initial DATA listener has no actual admission"))?;
        let address: std::net::SocketAddr = network_address(&self.initial, parent)?
            .parse()
            .map_err(|_| invalid("initial DATA requires numeric local address"))?;
        // The control listener is already drained here: until this start
        // succeeds the node has no ingress. The start takes the service and
        // metadata latches without waiting, and this node's own metadata
        // scheduler holds them for short moments. Repeat only that busy
        // refusal, briefly and inside the caller's finite budget, instead of
        // leaving the node unreachable until the next operator retry.
        let started = Instant::now();
        loop {
            match crate::distribution_transport::start_cluster_initial_native_data_server(
                address,
                network.clone(),
                self.initial.topology.clone(),
                self.initial.service.clone(),
                self.initial.metadata.clone(),
                self.initial.provider.clone(),
                runtime.clone(),
                admission.clone(),
            ) {
                Ok(listener) => {
                    self.listener = Some(listener);
                    return Ok(());
                }
                Err(crate::BicDbError::Cluster(refusal))
                    if refusal.contains("busy") && started.elapsed() < LISTENER_LATCH_WAIT =>
                {
                    parent.check()?;
                    std::thread::sleep(Duration::from_millis(2));
                }
                Err(error) => return Err(error),
            }
        }
    }
    /// The control listener is drained before the DATA listener starts, and
    /// that start is non-waiting. If it was refused (a busy latch), this node
    /// has NO ingress: its metadata scheduler pauses and relinquishes, it can
    /// no longer hear the leader the others elect, and a DATA open that first
    /// requires a known leader could then never reach the listener start
    /// again. Restoring the lost ingress therefore precedes, and does not
    /// depend on, the leader lookup. It grants nothing: the listener and its
    /// per-request admission are exactly those of the ordinary transition.
    fn restore_lost_listener(
        &mut self,
        network: &ClusterNetworkTransportConfig,
        parent: &CancellationToken,
    ) -> Result<()> {
        parent.check()?;
        let Some(drained) = self.drained.as_ref() else {
            return Ok(());
        };
        if self.stopping || self.listener.is_some() {
            return Ok(());
        }
        drained.require_service(&self.initial.service)?;
        self.admission
            .as_ref()
            .ok_or_else(|| invalid("initial DATA listener has no actual admission"))?
            .require_live()?;
        self.start_listener(network, parent)
    }
    pub(super) fn bind_image_source_process(&self, process: &CancellationToken) -> Result<()> {
        process.check()?;
        self.admission_for_old_step()?.require_live()?;
        self.image_sources
            .as_ref()
            .ok_or_else(|| invalid("source registry absent"))?
            .bind_original_process(process)
    }
    pub(super) fn admission_for_old_step(&self) -> Result<&Arc<NativeInitialDataAdmission>> {
        if !self.is_running() {
            return Err(invalid("original initial DATA source is stopping"));
        }
        let admission = self
            .admission
            .as_ref()
            .ok_or_else(|| invalid("actual source admission absent"))?;
        admission.require_live()?;
        Ok(admission)
    }
    /// Capture actual owner bindings before consuming OLD ownership. No
    /// fallible publication follows a take without an opaque retained owner.
    pub(super) fn retain_remote_image_source(
        &self,
        old: &mut Option<crate::distribution_range_handoff::NativeJointOldClosedQuorum>,
        target_attempt: Uuid,
        original_request: &CancellationToken,
    ) -> Result<crate::distribution_range_image::NativeRetainedRemoteImageSource> {
        original_request.check()?;
        if !self.is_running() {
            return Err(invalid("source initial DATA owner is not running"));
        }
        let admission = self
            .admission
            .as_ref()
            .ok_or_else(|| invalid("source admission absent"))?;
        let runtime = self
            .runtime
            .as_ref()
            .ok_or_else(|| invalid("source runtime absent"))?;
        let enrollment = self
            .enrollment
            .as_ref()
            .ok_or_else(|| invalid("source original writer absent"))?;
        let registry = self
            .image_sources
            .as_ref()
            .ok_or_else(|| invalid("source image registry absent"))?;
        admission.require_listener(&self.initial.service, runtime)?;
        registry.require_original_process()?;
        let actual = old
            .take()
            .ok_or_else(|| invalid("source OLD quorum already transferred"))?;
        Ok(registry.retain_initial_source(
            admission.clone(),
            runtime.clone(),
            self.initial.service.clone(),
            self.initial.metadata.clone(),
            enrollment.guard.clone(),
            enrollment.coordinator.clone(),
            actual,
            target_attempt,
        ))
    }
    pub(super) fn collect_remote_old_at_actual_donor(
        &self,
        range: crate::RangeId,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_handoff::NativeRemoteOldCutCertificate> {
        self.collect_remote_old_at_actual_donor_inner(range, parent, |_, _, _| Ok(()))
    }
    // The callback is a source-test seam at the actual post-fetch boundary.
    // It holds no engine/MStore lock and cannot replace any frame or grant.
    fn collect_remote_old_at_actual_donor_inner(
        &self,
        range: crate::RangeId,
        parent: &CancellationToken,
        after_fetch: impl FnOnce(
            &HostMetadataReadObservation,
            Uuid,
            &[crate::distribution_transport::AuthenticatedNativeRemoteOldFrame],
        ) -> Result<()>,
    ) -> Result<crate::distribution_range_handoff::NativeRemoteOldCutCertificate> {
        self.admission_for_old_step()?
            .collect_remote_old_for_source(range, parent, after_fetch)
    }
    #[cfg(test)]
    pub(super) fn test_collect_remote_old_at_actual_donor(
        &self,
        range: crate::RangeId,
        parent: &CancellationToken,
        after_fetch: impl FnOnce(
            &HostMetadataReadObservation,
            Uuid,
            &[crate::distribution_transport::AuthenticatedNativeRemoteOldFrame],
        ) -> Result<()>,
    ) -> Result<crate::distribution_range_handoff::NativeRemoteOldCutCertificate> {
        self.collect_remote_old_at_actual_donor_inner(range, parent, after_fetch)
    }
    pub(super) fn retain_remote_image_from_remote_old(
        &self,
        old: &mut Option<crate::distribution_range_handoff::NativeRemoteOldCutCertificate>,
        target_attempt: Uuid,
        original_request: &CancellationToken,
    ) -> Result<crate::distribution_range_image::NativeRetainedRemoteImageSource> {
        original_request.check()?;
        let admission = self.admission_for_old_step()?;
        let runtime = self
            .runtime
            .as_ref()
            .ok_or_else(|| invalid("actual remote donor runtime absent"))?;
        let enrollment = self
            .enrollment
            .as_ref()
            .ok_or_else(|| invalid("actual remote donor writer absent"))?;
        let registry = self
            .image_sources
            .as_ref()
            .ok_or_else(|| invalid("actual remote donor registry absent"))?;
        registry.require_original_process()?;
        admission.require_listener(&self.initial.service, runtime)?;
        let certificate = old
            .as_ref()
            .ok_or_else(|| invalid("actual remote OLD certificate absent"))?;
        if certificate.selected_source_id() != &self.initial.seed.spec.node_id
            || target_attempt.is_nil()
        {
            return Err(invalid(
                "actual remote OLD certificate belongs to another donor/attempt",
            ));
        }
        certificate.require_current()?;
        // All fallible owner checks precede take. The returned retainer owns
        // the actual certificate/capture progress before publication starts.
        let certificate = old.take().unwrap();
        Ok(registry.retain_initial_source_from_remote_old(
            admission.clone(),
            runtime.clone(),
            self.initial.service.clone(),
            self.initial.metadata.clone(),
            enrollment.guard.clone(),
            enrollment.coordinator.clone(),
            certificate,
            target_attempt,
        ))
    }

    fn status(&self, parent: &CancellationToken) -> Result<NativeInitialDataStatus> {
        parent.check()?;
        let writer_policy_current = match &self.admission {
            Some(admission) => {
                admission.require_live().is_ok()
                    && self.initial.topology.try_read().is_some_and(|topology| {
                        admission.writer().require_topology(&topology).is_ok()
                    })
            }
            None => false,
        };
        let observed = |range: &crate::RangeDescriptor| NativeInitialDataRangeStatus {
            range_id: range.id,
            epoch: range.epoch,
            local_leader: range.leader == self.initial.seed.spec.node_id,
            leader_admission_observed: self.enrollment.as_ref().is_some_and(|owner| {
                owner
                    .coordinator
                    .initial_data_leader_admission_observed(range)
            }),
        };
        let ranges = if self.initial.reopened() {
            // A reopened owner has no genesis proofs: report the ranges it
            // votes in according to its own published routing DATA.
            self.initial
                .topology
                .try_read()
                .ok_or_else(|| invalid("reopened DATA status routing busy"))?
                .ranges
                .values()
                .filter(|range| {
                    range
                        .replicas
                        .iter()
                        .any(|replica| replica.node_id == self.initial.seed.spec.node_id)
                })
                .map(observed)
                .collect()
        } else {
            self.genesis
                .values()
                .map(|proof| observed(proof.range()))
                .collect()
        };
        Ok(NativeInitialDataStatus {
            receiver_listening: self.listener.is_some(),
            writer_policy_current,
            dispatcher_published: self.published.load(Ordering::Acquire),
            replica_readiness: "actual policy/native/refusal checks at every replica RPC",
            strong_readiness:
                "request-scoped fresh MQ/data QQ/MVCC/final MQ; publication is not readiness",
            ranges,
            cleanup_quarantined_owners: NativeInitialDataCleanupSender::quarantined_owners(),
            registry_refresh_last_attempt: self.registry_refresh_last_attempt.clone(),
            reopened_leader_recovery_last_attempt: self
                .reopened_leader_recovery_last_attempt
                .clone(),
            hot_recovery_last_attempt: self.hot_recovery.as_ref().and_then(|h| h.diagnostic()),
            writer_binding_diagnostic: self.enrollment.as_ref().map(|owner| {
                let mut diagnostic = owner.guard.binding_diagnostic();
                diagnostic["retained_owner_coordinator_id"] =
                    serde_json::json!(owner.coordinator.native_writer_coordinator_id());
                diagnostic
            }),
        })
    }
    fn refresh_registry(&mut self, parent: &CancellationToken) -> Result<()> {
        parent.check()?;
        if self.stopping || self.enrollment.is_none() || self.admission.is_none() {
            return Ok(());
        }
        let admission = self.admission.as_ref().unwrap();
        admission.require_live()?;
        // Cached C only skips unnecessary maintenance. It never publishes a
        // policy or grants APP/Strong; those paths keep all actual checks.
        if self
            .initial
            .topology
            .try_read()
            .is_some_and(|c| admission.writer().require_topology(&c).is_ok())
        {
            return Ok(());
        }
        let result = self.perform_registry_refresh(parent);
        self.registry_refresh_last_attempt = Some(match &result {
            Ok(()) => serde_json::json!({"result":"verified_same_writer_registry_audit_published",
                "scope":"metadata-only policy facts; not Ready or a new role"}),
            Err(error) => {
                serde_json::json!({"result":"refused_or_pending","error":error.to_string()})
            }
        });
        result
    }
    fn perform_registry_refresh(&self, parent: &CancellationToken) -> Result<()> {
        let token = parent.child_with_deadline(Instant::now() + Duration::from_secs(5));
        token.check()?;
        let (route, current) = {
            let metadata = self.initial.lock_initial_metadata(&token)?;
            (
                metadata
                    .status()
                    .leader_id
                    .ok_or_else(|| invalid("registry refresh metadata leader unknown"))?,
                metadata.committed_topology().clone(),
            )
        };
        // Real owned committed C is routing DATA only. Fresh authority is
        // obtained below with no DB/service/metadata guards across network.
        self.initial.transport.install_topology(current)?;
        let business = Uuid::now_v7();
        let metadata = self.initial.transport.acquire_host_metadata_observation(
            &route,
            business,
            Duration::from_secs(5),
            &token,
        )?;
        let current = metadata.committed_topology(business)?.clone();
        let enrollment = self
            .enrollment
            .as_ref()
            .ok_or_else(|| invalid("registry refresh original enrollment ended"))?;
        let database = self
            .initial
            .seed
            .database
            .try_read()
            .ok_or_else(|| invalid("registry refresh actual database busy"))?;
        let prepared = ClusterDataNodeService::prepare_native_writer_registry_refresh(
            &self.initial.service,
            &database,
            &enrollment.coordinator,
            &enrollment.guard,
            metadata,
            business,
        )?;
        // Installs routing facts only, never creates a recovery/serving grant.
        self.initial.transport.install_topology(current)?;
        enrollment.guard.refresh_metadata_registry(
            &database,
            &enrollment.coordinator,
            prepared,
            &token,
        )
    }
    /// A surviving original member that keeps range leadership across a
    /// joint handoff leads a new epoch that nothing has recovered yet: the
    /// joined target recovers only when leadership moves to it. Run the same
    /// coordinator recovery here. It grants nothing by itself; every write
    /// still proves its own writer, Serving domain and quorum.
    fn recover_data_leadership(&mut self, parent: &CancellationToken) -> Result<usize> {
        parent.check()?;
        if self.stopping {
            return Err(invalid(
                "stopping INITIAL data owner cannot recover leadership",
            ));
        }
        self.admission
            .as_ref()
            .ok_or_else(|| invalid("leader recovery requires the retained admission"))?
            .require_live()?;
        let coordinator = Arc::clone(
            &self
                .enrollment
                .as_ref()
                .ok_or_else(|| invalid("leader recovery requires the retained writer"))?
                .coordinator,
        );
        let recovered = coordinator.recover_local_leadership(64)?;
        parent.check()?;
        Ok(recovered)
    }
    /// Re-enroll the SAME retained coordinator at the current committed DATA
    /// configuration. A range whose voter set or epoch changed (a committed
    /// learner allocation, or a completed joint membership change) is outside
    /// the previously installed policy, and the metadata-only registry refresh
    /// deliberately refuses such a change. This publishes a complete new
    /// native policy from a fresh host metadata observation; it creates no
    /// leadership, recovered epoch, Ready or Strong permission.
    ///
    /// APP ingress is closed across the replacement and reopened only if it
    /// was published before. A process-owned maintenance worker retains the
    /// original writer objects, so this bounded continuation is refused once
    /// that worker has been started.
    fn refresh_data_policy(&mut self, parent: &CancellationToken) -> Result<()> {
        parent.check()?;
        if self.stopping {
            return Err(invalid("stopping INITIAL data owner cannot change policy"));
        }
        if self
            .hot_recovery
            .as_ref()
            .is_some_and(|hot| hot.process_bound())
        {
            return Err(invalid(
                "DATA policy change is unavailable while process maintenance owns the original writer",
            ));
        }
        let admission = self
            .admission
            .as_ref()
            .ok_or_else(|| invalid("DATA policy change requires the retained admission"))?
            .clone();
        let dispatcher = self
            .dispatcher
            .as_ref()
            .ok_or_else(|| invalid("DATA policy change requires the retained dispatcher"))?
            .clone();
        let coordinator = Arc::clone(
            &self
                .enrollment
                .as_ref()
                .ok_or_else(|| invalid("DATA policy change requires the retained writer"))?
                .coordinator,
        );
        let token = parent.child_with_deadline(Instant::now() + Duration::from_secs(5));
        let route = {
            let metadata = self.initial.lock_initial_metadata(&token)?;
            let status = metadata.status();
            if status.role == MetadataConsensusRole::Leader {
                status.node_id
            } else {
                status
                    .leader_id
                    .ok_or_else(|| invalid("DATA policy change metadata leader unknown"))?
            }
        };
        let business = Uuid::now_v7();
        let observed = self.initial.transport.acquire_host_metadata_observation(
            &route,
            business,
            Duration::from_secs(5),
            &token,
        )?;
        let topology = observed.committed_topology(business)?.clone();
        let range = topology
            .ranges
            .values()
            .next()
            .cloned()
            .ok_or_else(|| invalid("DATA policy change has no committed range"))?;
        self.initial.transport.install_topology(topology)?;
        let policy = {
            let service = self
                .initial
                .service
                .try_lock()
                .ok_or_else(|| invalid("DATA policy change service busy"))?;
            let database = self
                .initial
                .seed
                .database
                .try_read()
                .ok_or_else(|| invalid("DATA policy change database busy"))?;
            service.prepare_native_host_writer_enrollment(&database, observed, business)?
        };
        let context = policy.metadata_context_id();
        let term = policy.metadata_term();
        let read_index = policy.metadata_read_index();
        // Close APP before the hook is replaced. Nothing below reopens it on
        // an error: the retained owner stays closed until a later success.
        let was_published = self.published.swap(false, Ordering::AcqRel);
        dispatcher.clear();
        let guard = {
            let database = self
                .initial
                .seed
                .database
                .try_read()
                .ok_or_else(|| invalid("DATA policy change database busy before policy"))?;
            Arc::new(
                database.install_enrolled_native_coordinator(Arc::clone(&coordinator), policy)?,
            )
        };
        // Retain the actual installed owner before any fallible postcheck.
        self.enrollment = Some(NativeInitialWriterEnrollment {
            coordinator: Arc::clone(&coordinator),
            guard: Arc::clone(&guard),
            metadata_context_id: context,
            metadata_term: term,
            metadata_read_index: read_index,
        });
        let (writer, _root) = {
            let service = self
                .initial
                .service
                .try_lock()
                .ok_or_else(|| invalid("DATA policy change service busy after policy"))?;
            service.retain_initial_data_writer(&coordinator, &guard, &range)?
        };
        admission.replace_initial_writer(writer, &guard, &coordinator)?;
        admission.require_live()?;
        self.hot_recovery = Some(NativeHotRecoveryMaintenance::new(self)?);
        dispatcher.publish(&coordinator, &guard)?;
        token.check()?;
        admission.require_live()?;
        if was_published {
            self.published.store(true, Ordering::Release);
        }
        Ok(())
    }
    /// Drop this host's retained OLD closure owner for one range once the
    /// collector that consumed it has finished. Only custody is released; the
    /// durable promise, native close record and joint state are untouched.
    fn forget_old_closure(&self, range: crate::RangeId) -> Result<bool> {
        Ok(self
            .old_closures
            .try_lock()
            .ok_or_else(|| invalid("retained OLD owner table busy"))?
            .remove(&range)
            .is_some())
    }
    pub(super) fn stop(&mut self, parent: &CancellationToken) -> Result<()> {
        self.stopping = true;
        self.life.store(false, Ordering::Release);
        self.published.store(false, Ordering::Release);
        if let Some(hot) = &self.hot_recovery {
            hot.request_shutdown();
        }
        if let Some(dispatcher) = &self.dispatcher {
            while !dispatcher.try_clear_for_cleanup() {
                parent.check()?;
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        if let Some(hot) = &self.hot_recovery {
            hot.stop(parent)?;
        }
        if let Some(listener) = self.listener.as_mut() {
            listener.stop_and_drain(parent)?;
        }
        if let Some(listener) = self.old_listener.as_mut() {
            listener.stop_and_drain(parent)?;
        }
        loop {
            parent.check()?;
            let active = self.dispatcher.as_ref().map_or(0, |d| d.active_workers());
            let contexts = match &self.runtime {
                Some(runtime) => runtime.active_contexts()?,
                None => 0,
            };
            if active == 0 && contexts == 0 {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        if let Some(owner) = &self.enrollment {
            // A busy table is a step still running: treated as unresolved.
            if self
                .writer_data_domains
                .try_lock()
                .is_none_or(|domains| domains.unresolved())
            {
                return Err(invalid("INITIAL unknown DATA-domain publication retained; explicit reconciliation required"));
            }
            let database = self
                .initial
                .seed
                .database
                .try_read()
                .ok_or_else(|| invalid("initial DATA database busy during stop"))?;
            // Dispatcher clear above fences NEW requests only. Existing
            // workers retain their real proofs; keep the hook installed until
            // actual listener/worker/context drain. Compare AND clear under the
            // actual admission/hook locks: never erase a replacement writer.
            owner
                .guard
                .retire_if_current(&database, &owner.coordinator)?;
        }
        self.listener.take();
        self.old_listener.take();
        Ok(())
    }
}
/// The name of a reopened led range's tail shape, from this node's own
/// durable raw log and native prefix (`next` = the raw log's first
/// unresolved entry). Diagnostic only: every recovery path re-proves its own
/// state, and a name here neither grants nor refuses anything. The names
/// say which recovery handles the shape:
/// - ordinary reopened leader recovery: `clean`,
///   `native_completed_raw_unresolved` (State C: the native prefix covers
///   the own certified first unresolved entry);
/// - hot recovery: `native_pending`, `own_commit_tail`, `prepared_tail`,
///   `writer_start_only_tail`;
/// - none (the range stays refused until an operator repairs it):
///   `native_prefix_invalidated`, `native_materialized_pending`,
///   `native_prefix_unknown`, `unhandled_reopened_tail`.
pub(super) fn reopened_tail_state(
    progress: &crate::RangeWriteProgress,
    prefix: &crate::db::NativeRangePrefixObservation,
    next_state: Option<crate::distribution_range_consensus::RangeWriteState>,
    writer_start: Option<u64>,
) -> &'static str {
    use crate::distribution_range_consensus::RangeWriteState as S;
    if prefix.invalidated {
        return "native_prefix_invalidated";
    }
    if prefix.materialized_pending_index.is_some() {
        return "native_materialized_pending";
    }
    if prefix.pending_command_index.is_some() {
        return "native_pending";
    }
    let Some(native) = prefix.native_applied_index else {
        return "native_prefix_unknown";
    };
    let (resolved, last) = (progress.resolved_through, progress.last_index);
    let above = native.checked_add(1);
    if resolved == native && last == native {
        return match writer_start {
            None => "clean",
            Some(index) if Some(index) == above => "writer_start_only_tail",
            Some(_) => "unhandled_reopened_tail",
        };
    }
    if resolved.checked_add(1) == Some(native)
        && last == native
        && next_state == Some(S::QuorumCommitted)
    {
        return "native_completed_raw_unresolved";
    }
    if resolved == native && Some(last) == above {
        return match next_state {
            Some(S::Committed | S::QuorumCommitted | S::Applied) => "own_commit_tail",
            Some(S::Prepared) => "prepared_tail",
            _ => "unhandled_reopened_tail",
        };
    }
    "unhandled_reopened_tail"
}

fn network_address(
    initial: &NativeInitialConsensusLaunch,
    parent: &CancellationToken,
) -> Result<String> {
    parent.check()?;
    let topology = initial
        .topology
        .try_read()
        .ok_or_else(|| invalid("initial DATA topology busy"))?;
    Ok(topology
        .nodes
        .get(&initial.seed.spec.node_id)
        .ok_or_else(|| invalid("initial DATA local node absent"))?
        .address
        .clone())
}

impl NativeMetadataControlHost {
    /// See `NativeInitialDataHost::refresh_data_policy`.
    pub(crate) fn refresh_initial_data_policy(&mut self, parent: &CancellationToken) -> Result<()> {
        self.data
            .as_mut()
            .ok_or_else(|| invalid("actual initial DATA owner absent"))?
            .refresh_data_policy(parent)
    }
    /// See `NativeInitialDataHost::recover_data_leadership`.
    pub(crate) fn recover_initial_data_leadership(
        &mut self,
        parent: &CancellationToken,
    ) -> Result<usize> {
        self.data
            .as_mut()
            .ok_or_else(|| invalid("actual initial DATA owner absent"))?
            .recover_data_leadership(parent)
    }
    pub(crate) fn forget_initial_old_closure(&self, range: crate::RangeId) -> Result<bool> {
        self.data
            .as_ref()
            .ok_or_else(|| invalid("actual initial DATA owner absent"))?
            .forget_old_closure(range)
    }
    pub(crate) fn refresh_initial_data_registry(
        &mut self,
        parent: &CancellationToken,
    ) -> Result<()> {
        if let Some(data) = self.data.as_mut() {
            let registry = data.refresh_registry(parent);
            let hot = data
                .hot_recovery
                .as_ref()
                .map_or(Ok(()), |h| h.tick(parent));
            let reopened = data.recover_reopened_leadership(parent);
            registry?;
            hot?;
            reopened?;
        }
        Ok(())
    }
    pub(crate) fn open_initial_data(&mut self, parent: &CancellationToken) -> Result<()> {
        parent.check()?;
        if self.data.is_none() {
            let initial = self.backend.initial_data_launch()?;
            if initial.seed.spec.initial_ranges.is_empty() {
                return Err(invalid("initial DATA factory has no ranges"));
            }
            let listener = self.listener.take().ok_or_else(|| {
                invalid("running actual control listener required before DATA transition")
            })?;
            self.data = Some(NativeInitialDataHost::new(initial, listener)?);
        }
        // Before anything that needs the cluster: a node whose listener
        // start was refused after its control listener was drained must get
        // its ingress back even while it knows no metadata leader.
        self.data
            .as_mut()
            .unwrap()
            .restore_lost_listener(&self.network, parent)?;
        let leader = self
            .controller
            .as_ref()
            .ok_or_else(|| invalid("actual control provider absent"))?
            .bootstrap(parent)?
            .metadata_leader_id
            .ok_or_else(|| invalid("current metadata leader unknown for DATA open"))?;
        self.data
            .as_mut()
            .unwrap()
            .advance(&leader, &self.network, parent)?;
        // Only an actual retained automatic-metadata owner supplies this
        // separate PROCESS authority; never substitute the finite open token.
        if let Some(process) = self.data_process.get() {
            if let Err(error) = self.data.as_ref().unwrap().start_hot_process(process) {
                if let Some(hot) = &self.data.as_ref().unwrap().hot_recovery {
                    hot.note_start_error(&error);
                }
            }
        }
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn test_retained_initial_data_writer_guard(
        &self,
    ) -> Result<Arc<crate::db::InstalledNativeWriterHostGuard>> {
        Ok(Arc::clone(
            &self
                .data
                .as_ref()
                .and_then(|data| data.enrollment.as_ref())
                .ok_or_else(|| invalid("test original retained writer absent"))?
                .guard,
        ))
    }
    #[cfg(test)]
    pub(crate) fn test_prepare_initial_data_registry_refresh(
        &self,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_data::NativeWriterRegistryRefresh> {
        parent.check()?;
        let data = self
            .data
            .as_ref()
            .ok_or_else(|| invalid("test needs actual DATA owner"))?;
        let (route, c) = {
            let metadata = data.initial.lock_initial_metadata(parent)?;
            (
                metadata
                    .status()
                    .leader_id
                    .ok_or_else(|| invalid("test metadata leader absent"))?,
                metadata.committed_topology().clone(),
            )
        };
        data.initial.transport.install_topology(c)?;
        let business = Uuid::now_v7();
        let metadata = data.initial.transport.acquire_host_metadata_observation(
            &route,
            business,
            Duration::from_secs(5),
            parent,
        )?;
        let original = data
            .enrollment
            .as_ref()
            .ok_or_else(|| invalid("test original writer absent"))?;
        let database = data
            .initial
            .seed
            .database
            .try_read()
            .ok_or_else(|| invalid("test DB busy"))?;
        ClusterDataNodeService::prepare_native_writer_registry_refresh(
            &data.initial.service,
            &database,
            &original.coordinator,
            &original.guard,
            metadata,
            business,
        )
    }
    #[cfg(test)]
    pub(crate) fn test_apply_initial_data_registry_refresh(
        &self,
        prepared: crate::distribution_data::NativeWriterRegistryRefresh,
        parent: &CancellationToken,
    ) -> Result<()> {
        let data = self
            .data
            .as_ref()
            .ok_or_else(|| invalid("test needs actual DATA owner"))?;
        let original = data
            .enrollment
            .as_ref()
            .ok_or_else(|| invalid("test original writer absent"))?;
        let database = data
            .initial
            .seed
            .database
            .try_read()
            .ok_or_else(|| invalid("test DB busy"))?;
        original
            .guard
            .refresh_metadata_registry(&database, &original.coordinator, prepared, parent)
    }
    #[cfg(test)]
    pub(crate) fn test_force_initial_data_registry_refresh(
        &self,
        parent: &CancellationToken,
    ) -> Result<()> {
        self.data
            .as_ref()
            .ok_or_else(|| invalid("test needs actual DATA owner"))?
            .perform_registry_refresh(parent)
    }
    #[cfg(test)]
    pub(crate) fn test_replace_initial_data_writer_after_identity_check(
        &self,
        leader: &ClusterNodeId,
        parent: &CancellationToken,
    ) -> Result<NativeInitialWriterEnrollment> {
        let data = self
            .data
            .as_ref()
            .ok_or_else(|| invalid("test needs actual DATA owner"))?;
        let old = data
            .enrollment
            .as_ref()
            .ok_or_else(|| invalid("test needs actual old writer"))?;
        {
            let database = data
                .initial
                .seed
                .database
                .try_read()
                .ok_or_else(|| invalid("test actual DB busy"))?;
            let range = data
                .genesis
                .values()
                .next()
                .ok_or_else(|| invalid("test actual range missing"))?
                .range();
            old.guard
                .require_for_coordinator(&database, range, &old.coordinator)?;
        }
        data.initial.enroll_initial_writer(leader, parent)
    }
    #[cfg(test)]
    pub(crate) fn test_initial_data_routing_inputs(
        &self,
    ) -> Result<(
        Arc<NativeMetadataRegistrationController>,
        Arc<NativeInitialDataAdmission>,
    )> {
        Ok((
            self.controller
                .clone()
                .ok_or_else(|| invalid("actual controller absent"))?,
            self.data
                .as_ref()
                .and_then(|data| data.admission.clone())
                .ok_or_else(|| invalid("actual INITIAL admission absent"))?,
        ))
    }
    pub(crate) fn initial_data_status(
        &self,
        parent: &CancellationToken,
    ) -> Result<Option<NativeInitialDataStatus>> {
        self.data
            .as_ref()
            .map(|owner| owner.status(parent))
            .transpose()
    }
}

#[cfg(test)]
impl NativeMetadataControlHost {
    /// Reproduce exactly the state a refused DATA listener start leaves
    /// behind: control listener drained, no DATA listener, and the paused
    /// metadata scheduler's relinquished leadership.
    pub(crate) fn test_lose_initial_data_listener_and_relinquish(
        &mut self,
        parent: &CancellationToken,
    ) -> Result<()> {
        let data = self
            .data
            .as_mut()
            .ok_or_else(|| invalid("test needs actual DATA owner"))?;
        if data.drained.is_none() {
            return Err(invalid("test needs the drained control listener"));
        }
        let mut listener = data
            .listener
            .take()
            .ok_or_else(|| invalid("test needs the running DATA listener"))?;
        listener.stop_and_drain(parent)?;
        drop(listener);
        data.initial
            .lock_initial_metadata(parent)?
            .relinquish_leadership()?;
        Ok(())
    }
    pub(crate) fn test_hot_recovery_bindings(
        &self,
    ) -> Result<(
        Arc<
            crate::distribution_range_consensus::RangeWriteCoordinator<
                TcpClusterRelocationTransport,
            >,
        >,
        Arc<crate::db::InstalledNativeWriterHostGuard>,
        Arc<RangeRecoveryRuntime>,
        Arc<TcpClusterRelocationTransport>,
    )> {
        let data = self
            .data
            .as_ref()
            .ok_or_else(|| invalid("actual DATA owner absent"))?;
        let enrollment = data
            .enrollment
            .as_ref()
            .ok_or_else(|| invalid("actual original writer absent"))?;
        Ok((
            enrollment.coordinator.clone(),
            enrollment.guard.clone(),
            data.runtime.as_ref().unwrap().clone(),
            data.initial.transport.clone(),
        ))
    }
    /// One attempt of the hot DATA maintenance on the calling thread. No
    /// process worker is bound or started.
    pub(crate) fn test_hot_recovery_attempt(&self, parent: &CancellationToken) -> Result<()> {
        self.data
            .as_ref()
            .and_then(|d| d.hot_recovery.as_ref())
            .ok_or_else(|| invalid("published DATA host has no hot maintenance owner"))?
            .tick(parent)
    }
    pub(crate) fn test_hot_worker_started(&self) -> bool {
        self.data
            .as_ref()
            .and_then(|d| d.hot_recovery.as_ref())
            .is_some_and(|h| h.started_for_test())
    }
}
#[cfg(test)]
impl NativeMetadataControlHost {
    pub(crate) fn test_actual_hot_scope(
        &self,
        range: &crate::RangeDescriptor,
        parent: &CancellationToken,
    ) -> Result<crate::distribution_range_consensus::RecoveryFenceScope> {
        self.data
            .as_ref()
            .and_then(|d| d.hot_recovery.as_ref())
            .ok_or_else(|| invalid("actual hot owner absent"))?
            .scope_for_test(range, parent)
    }
}

#[cfg(test)]
impl NativeMetadataControlHost {
    pub(crate) fn test_hold_hot_controller_for_fault(
        &self,
        parent: &CancellationToken,
    ) -> Result<hot_recovery::NativeHotControllerTestHold<'_>> {
        self.data
            .as_ref()
            .and_then(|data| data.hot_recovery.as_ref())
            .ok_or_else(|| invalid("test hold requires actual retained DATA controller"))?
            .hold_controller_for_test(parent)
    }
}

#[cfg(test)]
impl NativeMetadataControlHost {
    pub(crate) fn test_hold_hot_replica_debt_schedule(
        &self,
        parent: &CancellationToken,
    ) -> Result<hot_recovery::NativeHotDebtScheduleHold<'_>> {
        self.data
            .as_ref()
            .and_then(|data| data.hot_recovery.as_ref())
            .ok_or_else(|| invalid("test debt hold requires actual retained DATA controller"))?
            .hold_debt_schedule_for_test(parent)
    }
}

// Network-only TEST cut: preserve actual DATA owner, policy, coordinator,
// dispatcher, runtime, DB/Store and metadata supervisor. No cold authority.
#[cfg(test)]
impl NativeMetadataControlHost {
    pub(crate) fn test_pause_initial_data_listener_only(
        &mut self,
        parent: &CancellationToken,
    ) -> Result<()> {
        let data = self
            .data
            .as_mut()
            .ok_or_else(|| invalid("actual DATA owner required"))?;
        data.admission
            .as_ref()
            .ok_or_else(|| invalid("actual DATA admission absent"))?
            .require_live()?;
        let listener = data
            .listener
            .as_mut()
            .ok_or_else(|| invalid("actual DATA listener absent"))?;
        let drained = listener.stop_and_drain(parent)?;
        drained.require_service(&data.initial.service)?;
        data.drained = Some(drained);
        data.listener.take();
        parent.check()
    }
    pub(crate) fn test_resume_same_initial_data_listener_only(
        &mut self,
        parent: &CancellationToken,
    ) -> Result<()> {
        parent.check()?;
        let data = self
            .data
            .as_mut()
            .ok_or_else(|| invalid("same retained DATA owner required"))?;
        if data.stopping || data.listener.is_some() {
            return Err(invalid("actual DATA listener is stopping or still running"));
        }
        let admission = data
            .admission
            .as_ref()
            .ok_or_else(|| invalid("actual original DATA admission absent"))?;
        let runtime = data
            .runtime
            .as_ref()
            .ok_or_else(|| invalid("actual original runtime absent"))?;
        admission.require_listener(&data.initial.service, runtime)?;
        data.drained
            .as_ref()
            .ok_or_else(|| invalid("actual stopped/drained listener receipt required"))?
            .require_service(&data.initial.service)?;
        let address: std::net::SocketAddr = network_address(&data.initial, parent)?
            .parse()
            .map_err(|_| invalid("actual local address is not numeric"))?;
        data.listener = Some(
            crate::distribution_transport::start_cluster_initial_native_data_server(
                address,
                self.network.clone(),
                data.initial.topology.clone(),
                data.initial.service.clone(),
                data.initial.metadata.clone(),
                data.initial.provider.clone(),
                runtime.clone(),
                admission.clone(),
            )?,
        );
        admission.require_listener(&data.initial.service, runtime)?;
        parent.check()
    }
}
