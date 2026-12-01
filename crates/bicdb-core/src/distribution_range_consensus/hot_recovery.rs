//! HOT original-origin coordination. Reservations exclude APP/Strong while
//! fresh opaque authority is consumed; no raw progress setter is exposed.
use super::*;
mod replica_debt;
use crate::db::InstalledNativeWriterHostGuard;
use crate::distribution_consensus::MetadataRecoveryRolePurpose;
use crate::distribution_range_mutation::FrozenRangeMutationPermit;
use crate::distribution_range_recovery::{RangeRecoveryRuntime, RecoveryRoleAdmission};
use crate::TcpClusterRelocationTransport;
pub(crate) use replica_debt::{NativeHotReplicaBinding, NativeHotReplicaProgress};

pub(crate) struct NativeHotRangeReservation<'a> {
    actual: RangeAdmissionReservation<'a, TcpClusterRelocationTransport>,
    range: RangeDescriptor,
    store_open: Uuid,
    store_slot: crate::distribution_data::RangeWriteServiceSlotGuard,
    current_joint: Option<RecoveryFenceScope>,
    _waiter: NativeHotWaiter<'a>,
}
impl NativeHotRangeReservation<'_> {
    /// Necessary original-slot refusal, never range/read/write permission.
    pub(crate) fn require_actual_store_slot(&self) -> Result<()> {
        self.store_slot.require_live()?;
        if self.store_slot.id() != self.store_open {
            return Err(range_write_error(
                "hot repair original service Store slot/open changed",
            ));
        }
        Ok(())
    }
}
struct NativeHotWaiter<'a> {
    coordinator: &'a RangeWriteCoordinator<TcpClusterRelocationTransport>,
    range: RangeId,
    owner: Uuid,
}
impl Drop for NativeHotWaiter<'_> {
    fn drop(&mut self) {
        // SAME lock order as the reader and enqueue path. No engine/network
        // guard is held by this bounded attempt's memory-only cleanup.
        let _active = self.coordinator.active_ranges.lock();
        let mut waiters = self.coordinator.hot_recovery_waiters.lock();
        if waiters.get(&self.range) == Some(&self.owner) {
            waiters.remove(&self.range);
            self.coordinator.active_range_changed.notify_all();
        }
    }
}
impl RangeWriteCoordinator<TcpClusterRelocationTransport> {
    pub(crate) fn reserve_hot_native_recovery<'a>(
        self: &'a Arc<Self>,
        runtime: &Arc<RangeRecoveryRuntime>,
        host: &Arc<InstalledNativeWriterHostGuard>,
        range: &RangeDescriptor,
        parent: &CancellationToken,
    ) -> Result<NativeHotRangeReservation<'a>> {
        self.reserve_hot_range(runtime, host, range, None, parent)
    }

    /// Scheduler only. Each phase must acquire its own protected producer
    /// and no retained freeze is shared across phase RPCs.
    pub(crate) fn reserve_hot_current_joint_recovery<'a>(
        self: &'a Arc<Self>,
        runtime: &Arc<RangeRecoveryRuntime>,
        host: &Arc<InstalledNativeWriterHostGuard>,
        role: &RecoveryRoleAdmission,
        scope: &RecoveryFenceScope,
        parent: &CancellationToken,
    ) -> Result<NativeHotRangeReservation<'a>> {
        scope.require_role(role)?;
        if !matches!(
            scope.purpose,
            MetadataRecoveryRolePurpose::CurrentJointRecovery { .. }
        ) || role.local_node_id() != &self.local_node_id
            || role.initiator_node_id() != &self.local_node_id
        {
            return Err(range_write_error(
                "hot joint reservation requires the original actual leader",
            ));
        }
        let token = parent.child_with_deadline(role.deadline());
        let held = self.reserve_hot_range(
            runtime,
            host,
            role.current_range(),
            Some((role, scope)),
            &token,
        )?;
        self.require_hot_reservation(&held, role)?;
        token.check()?;
        Ok(held)
    }

    fn reserve_hot_range<'a>(
        self: &'a Arc<Self>,
        runtime: &Arc<RangeRecoveryRuntime>,
        host: &Arc<InstalledNativeWriterHostGuard>,
        range: &RangeDescriptor,
        joint: Option<(&RecoveryRoleAdmission, &RecoveryFenceScope)>,
        parent: &CancellationToken,
    ) -> Result<NativeHotRangeReservation<'a>> {
        parent.check()?;
        if !self.native_image_mode || range.leader != self.local_node_id {
            return Err(range_write_error(
                "hot recovery requires actual local native origin",
            ));
        }
        runtime.require_point_read_service(&self.local_service, &self.local_node_id)?;
        let frozen = joint.and_then(|(_, scope)| runtime.source_capture_freeze(scope).ok());
        let service = loop {
            parent.check()?;
            if let Some(s) = self.local_service.try_lock_for(Duration::from_millis(5)) {
                break s;
            }
        };
        let db = service.database();
        let db = db
            .try_read()
            .ok_or_else(|| range_write_error("hot recovery actual DB busy"))?;
        if let Some((role, scope)) = joint {
            service.with_writer_data_domain_store(&db, |store| {
                self.require_hot_joint_reservation_domain(
                    &db,
                    store,
                    host,
                    role,
                    scope,
                    frozen.as_deref(),
                )
            })?;
        } else {
            host.require_for_coordinator(&db, range, self)?;
            service.require_native_writer_host_for_range(&db, range)?;
        }
        let store_slot = service.native_replica_listener_store_open_guard();
        let store_open = service.native_initial_listener_store_open_id();
        store_slot.require_live()?;
        if store_slot.id() != store_open {
            return Err(range_write_error(
                "hot repair actual service Store slot/open differs",
            ));
        }
        parent.check()?;
        drop(db);
        drop(service);
        drop(frozen);
        let deadline = parent.deadline().ok_or_else(|| {
            range_write_error("hot recovery reservation requires original deadline")
        })?;
        let owner = Uuid::now_v7();
        {
            let _active = self.active_ranges.lock();
            let mut waiters = self.hot_recovery_waiters.lock();
            if waiters.contains_key(&range.id) || waiters.len() >= 64 {
                return Err(range_write_error(
                    "actual hot recovery waiter busy or bounded capacity exhausted",
                ));
            }
            waiters.insert(range.id, owner);
        }
        let waiter = NativeHotWaiter {
            coordinator: self.as_ref(),
            range: range.id,
            owner,
        };
        // Declared AFTER waiter: unwind also drops active before waiter Drop.
        let mut active = self.active_ranges.lock();
        // On cancellation/error drop active BEFORE waiter cleanup reacquires
        // the same mutex. Explicitly scope the wait result to preserve order.
        let acquired =
            (|| -> Result<RangeAdmissionReservation<'a, TcpClusterRelocationTransport>> {
                loop {
                    parent.check()?;
                    store_slot.require_live()?;
                    if !active.contains_key(&range.id) {
                        let reservation_id = format!("hot-recovery:{}", Uuid::now_v7());
                        active.insert(range.id, reservation_id.clone());
                        return Ok(RangeAdmissionReservation {
                            coordinator: self.as_ref(),
                            range_id: range.id,
                            reservation_id,
                            release_on_drop: true,
                        });
                    }
                    let remaining = deadline
                        .checked_duration_since(Instant::now())
                        .ok_or(crate::BicDbError::QueryTimedOut)?;
                    self.active_range_changed
                        .wait_for(&mut active, remaining.min(Duration::from_millis(5)));
                }
            })();
        drop(active);
        let actual = acquired?;
        Ok(NativeHotRangeReservation {
            actual,
            range: crate::distribution_native_read::canonical_range(range),
            store_open,
            store_slot,
            current_joint: joint.map(|(_, scope)| scope.clone()),
            _waiter: waiter,
        })
    }

    fn require_hot_joint_reservation_domain(
        self: &Arc<Self>,
        db: &crate::BicDb,
        store: &RangeWriteStore,
        host: &Arc<InstalledNativeWriterHostGuard>,
        role: &RecoveryRoleAdmission,
        scope: &RecoveryFenceScope,
        frozen: Option<&FrozenRangeMutationPermit>,
    ) -> Result<()> {
        scope.require_role(role)?;
        let MetadataRecoveryRolePurpose::CurrentJointRecovery {
            joint_decision_sha256,
        } = &scope.purpose
        else {
            return Err(range_write_error(
                "missing protected joint reservation purpose",
            ));
        };
        let writer = store.native_writer_host_state()?;
        host.require_data_domain_origin(db, self, &writer)?;
        let installed = self
            .native_writer_host
            .lock()
            .as_ref()
            .and_then(std::sync::Weak::upgrade);
        if db.incarnation_id() != self.local_incarnation
            || installed.is_none_or(|actual| !Arc::ptr_eq(&writer, &actual))
        {
            return Err(range_write_error(
                "hot joint reservation changed installed writer/coordinator",
            ));
        }
        let topology = self
            .topology
            .try_read()
            .ok_or_else(|| range_write_error("hot joint reservation topology busy"))?;
        let range = crate::distribution_native_read::canonical_range(role.current_range());
        if topology
            .range_by_id(scope.range_id)
            .is_none_or(|actual| crate::distribution_native_read::canonical_range(actual) != range)
        {
            return Err(range_write_error(
                "hot joint reservation changed routed range",
            ));
        }
        writer.require_topology(&topology)?;
        drop(topology);

        let native = db.native_recovery_admission(
            role.cluster_id(),
            role.bootstrap_id(),
            role.local_node_id(),
            role.local_member_incarnation(),
        )?;
        store.require_native_recovery_identity(role, &native)?;
        let decision =
            db.read_native_joint_decision(&native, scope.range_id, joint_decision_sha256)?;
        let decision = decision.data();
        if crate::distribution_native_read::canonical_range(decision.activation_range()) != range {
            return Err(range_write_error(
                "hot joint reservation changed protected activation range",
            ));
        }
        for node in decision.new_members().keys() {
            if decision.new_member_birth(node) != Some(role.native_store_birth(node)?) {
                return Err(range_write_error(
                    "hot joint reservation changed protected voter birth",
                ));
            }
        }
        store.current_joint_local_handoff_promise(
            decision,
            frozen.map(|frozen| (db, scope, frozen)),
        )?;
        // The selected catalogue slot, when present, also verifies its
        // actual retained original writer. A still-open predecessor may
        // have another nonce while we are reserving for its successor.
        let selected = store
            .selected_current_joint_scope(scope.range_id)?
            .is_some_and(|saved| saved.same_session(scope));
        if frozen.is_none() {
            if selected {
                store.require_hot_open_for_scope(db, scope)?;
            } else {
                // Only an actually released existing joint open can precede
                // the next operation. Ordinary full writer materialization
                // may be unresolved here; the phase producer validates it.
                if !store.native_joint_open_allowed(scope.range_id)? {
                    return Err(range_write_error(
                        "hot joint reservation has no actual preceding open",
                    ));
                }
                db.range_mutation_gate()
                    .observe_native_read_stamp(scope.range_id)?
                    .require_current()?;
            }
        }
        scope.require_role(role)
    }

    fn require_hot_reservation(
        &self,
        held: &NativeHotRangeReservation<'_>,
        role: &RecoveryRoleAdmission,
    ) -> Result<()> {
        held.require_actual_store_slot()?;
        if let Some(scope) = held.current_joint.as_ref() {
            scope.require_role(role)?;
        } else if matches!(
            role.purpose(),
            MetadataRecoveryRolePurpose::CurrentJointRecovery { .. }
        ) {
            return Err(range_write_error(
                "hot joint role requires its own protected reservation",
            ));
        }
        if !std::ptr::eq(held.actual.coordinator, self)
            || held.actual.range_id != role.current_range().id
            || held.range != crate::distribution_native_read::canonical_range(role.current_range())
            || self.active_ranges.lock().get(&held.actual.range_id)
                != Some(&held.actual.reservation_id)
        {
            return Err(range_write_error(
                "hot repair lost the SAME original coordinator/range reservation",
            ));
        }
        Ok(())
    }
    pub(crate) fn publish_hot_native_recovery(
        self: &Arc<Self>,
        runtime: &Arc<RangeRecoveryRuntime>,
        host: &Arc<InstalledNativeWriterHostGuard>,
        held: &NativeHotRangeReservation<'_>,
        role: &RecoveryRoleAdmission,
        scope: &RecoveryFenceScope,
        command: &RangeWriteCommand,
        parent: &CancellationToken,
    ) -> Result<()> {
        let token = parent.child_with_deadline(role.deadline());
        token.check()?;
        scope.require_role(role)?;
        self.require_hot_reservation(held, role)?;
        runtime.require_point_read_service(&self.local_service, &self.local_node_id)?;
        let remaining = || -> Result<Duration> {
            token.check()?;
            token
                .deadline()
                .and_then(|d| d.checked_duration_since(Instant::now()))
                .filter(|d| !d.is_zero())
                .map(|d| d.min(Duration::from_secs(5)))
                .ok_or(BicDbError::QueryTimedOut)
        };
        let metadata_leader = runtime
            .event_metadata_leader_hint(&token)?
            .ok_or_else(|| range_write_error("hot recovery current metadata leader unknown"))?;
        let business = Uuid::now_v7();
        let first = self.transport.acquire_metadata_read_observation(
            &metadata_leader,
            business,
            scope.range_id,
            scope.range_epoch,
            remaining()?,
            &token,
        )?;
        self.require_hot_reservation(held, role)?;
        let candidate =
            runtime.acquire_native_read_candidate(first, business, Uuid::now_v7(), &token)?;
        self.require_hot_reservation(held, role)?;
        let collected = {
            let service = loop {
                token.check()?;
                if let Some(s) = self.local_service.try_lock_for(Duration::from_millis(5)) {
                    break s;
                }
            };
            let db = service.database();
            let db = db.try_read().ok_or_else(|| {
                range_write_error("hot recovery DB busy validating original writer")
            })?;
            host.require_for_coordinator(&db, role.current_range(), self)?;
            drop(db);
            candidate.into_hot_recovered_open(&service, role, scope, command, &token)?
        };
        // No DB/service latch crosses either network boundary.
        self.require_hot_reservation(held, role)?;
        let final_metadata = self.transport.acquire_metadata_read_observation(
            &metadata_leader,
            business,
            scope.range_id,
            scope.range_epoch,
            remaining()?,
            &token,
        )?;
        self.require_hot_reservation(held, role)?;
        let service = loop {
            token.check()?;
            if let Some(s) = self.local_service.try_lock_for(Duration::from_millis(5)) {
                break s;
            }
        };
        collected.require_current(&service, &final_metadata, business)?;
        let db = service.database();
        let db = db.try_read().ok_or_else(|| {
            range_write_error("hot recovery DB busy before recovered publication")
        })?;
        host.require_for_coordinator(&db, role.current_range(), self)?;
        self.require_hot_reservation(held, role)?;
        let topology = self
            .topology
            .try_read()
            .ok_or_else(|| range_write_error("hot recovery topology publication busy"))?;
        if topology
            .range_by_id(scope.range_id)
            .is_none_or(|r| crate::distribution_native_read::canonical_range(r) != held.range)
        {
            return Err(range_write_error(
                "hot repair original range changed before publication",
            ));
        }
        token.check()?;
        role.require_live_request()?;
        self.recovered_epochs
            .lock()
            .insert(scope.range_id, scope.range_epoch);
        // SAME reservation still excludes every APP ACK until this last check.
        if let Err(error) = token
            .check()
            .and_then(|_| final_metadata.require_live_request(business))
            .and_then(|_| role.require_live_request())
            .and_then(|_| held.require_actual_store_slot())
            // The routing read guard taken above is still held: prove the
            // host against that same guard instead of locking it again.
            .and_then(|_| {
                host.require_for_coordinator_with_topology(
                    &db,
                    role.current_range(),
                    self,
                    &topology,
                )
            })
        {
            self.recovered_epochs.lock().remove(&scope.range_id);
            return Err(error);
        }
        Ok(())
    }
    /// REOPENED leader only, before any fence of its hot recovery session,
    /// and only once its own slot is ever-Commit:
    /// re-send the ORIGINAL Commit of its own unfinished command to every
    /// other voter through the ordinary Commit request, exactly what its
    /// earlier process would have sent next. Each receiver runs its unchanged
    /// Commit checks (leader/epoch fencing, its own slot and raw entry for
    /// this exact command, no abort promise or no-effect intent, no active
    /// recovery context) and nothing here is a decision: the caller's forward
    /// session decides from the members' durable votes as before. Returns the
    /// voters whose validated reply carries a Commit vote and the refusals.
    pub(crate) fn redrive_reopened_commit_votes(
        &self,
        command: &RangeWriteCommand,
    ) -> Result<(BTreeSet<ClusterNodeId>, BTreeMap<ClusterNodeId, String>)> {
        command.validate()?;
        let range = self
            .topology
            .read_recursive()
            .range_by_id(command.range_id)
            .cloned()
            .ok_or_else(|| range_write_error("commit re-drive: range is not routed"))?;
        if range.leader != self.local_node_id
            || command.leader_node_id != self.local_node_id
            || command.range_epoch != range.epoch
        {
            return Err(range_write_error(
                "commit re-drive: only the same-epoch leader re-sends its own Commit",
            ));
        }
        if self.recovered_epochs.lock().get(&range.id) == Some(&range.epoch) {
            return Err(range_write_error(
                "commit re-drive: the range is admitted; an ordinary admission owns its slots",
            ));
        }
        // Commit is (re)sent only once this origin's own slot is durably
        // ever-Commit (no no-effect intent, no promise): its abort is then
        // impossible everywhere, exactly as for the original round.
        self.local_service
            .lock()
            .require_own_ever_commit_slot(&range, command)?;
        let voters = range
            .replicas
            .iter()
            .filter(|r| r.role == RangeReplicaRole::Voter && r.node_id != self.local_node_id)
            .map(|r| r.node_id.clone())
            .collect::<Vec<_>>();
        let mut committed = BTreeSet::new();
        let mut refused = BTreeMap::new();
        for (voter, ack) in voter_fan_out(&voters, true, |voter| {
            self.transport.commit_range_write(voter, command)
        }) {
            match ack {
                Some(Ok(ack))
                    if self.validate_ack(&voter, command, &ack).is_ok()
                        && matches!(
                            ack.state,
                            RangeWriteState::Committed
                                | RangeWriteState::QuorumCommitted
                                | RangeWriteState::Applied
                        ) =>
                {
                    committed.insert(voter);
                }
                Some(Ok(ack)) => {
                    refused.insert(
                        voter,
                        format!("reply without a Commit vote: {:?}", ack.state),
                    );
                }
                Some(Err(error)) => {
                    refused.insert(voter, error.to_string().chars().take(600).collect());
                }
                None => {
                    refused.insert(voter, "voter exchange ended abnormally".into());
                }
            }
        }
        Ok((committed, refused))
    }
}
#[cfg(test)]
impl RangeWriteCoordinator<TcpClusterRelocationTransport> {
    pub(crate) fn test_hot_waiter_and_active(&self, range: RangeId) -> (bool, Option<String>) {
        let active = self.active_ranges.lock();
        (
            self.hot_recovery_waiters.lock().contains_key(&range),
            active.get(&range).cloned(),
        )
    }
}
