//! After the decision is durable and the membership is final, every NEW
//! member is driven ONLY through bounded bridge step RPCs. The driver hands
//! no member a lease, role, own observation, quorum or phase object and never
//! calls a member's in-process preparation; host handles are used for
//! memory-only observation of what each member itself retained.
use super::*;
use crate::distribution_range_handoff::{
    test_arm_bridge_second_window_fault, test_take_second_window_fault,
    NativeBridgeSecondWindowFault, NativeJointBridgePhaseKindV1 as PhaseKind,
    NativeJointDecisionData, NativeJointHandoffStepOperationV1 as StepOperation,
    NativeJointHandoffStepOutcomeV1, NativeJointHandoffStepRequestV1,
    NativeJointHandoffStepStageV1 as StepStage, NativeRemoteBridgePublicationCertificateRound,
};
use crate::distribution_transport::AuthenticatedNativeJointBridgeStepFrame;

pub(super) fn is_case(case: SourceCase) -> bool {
    matches!(
        case,
        SourceCase::NativeBridgeStepPrepareObserve
            | SourceCase::NativeBridgeStepRefusals
            | SourceCase::NativeBridgeStepPublish
            | SourceCase::NativeBridgeStepPublishFaults
            | SourceCase::NativeBridgeStepOpen
            | SourceCase::NativeBridgeStepRelease
    )
}
#[test]
fn native_bridge_step_release_retires_old_custody_then_every_member_releases_own_freeze() {
    run_registered_image_baseline_with_source(
        Case::Required,
        Some(SourceCase::NativeBridgeStepRelease),
    );
}
#[test]
fn native_bridge_step_open_every_member_activates_own_catalogue_and_recovers_unconfirmed() {
    run_registered_image_baseline_with_source(
        Case::Required,
        Some(SourceCase::NativeBridgeStepOpen),
    );
}
#[test]
fn native_bridge_step_publish_every_member_publishes_own_bridge_and_certificate_counts_all() {
    run_registered_image_baseline_with_source(
        Case::Required,
        Some(SourceCase::NativeBridgeStepPublish),
    );
}
#[test]
fn native_bridge_step_publish_refuses_unprepared_and_recovers_unconfirmed_second_window() {
    run_registered_image_baseline_with_source(
        Case::Required,
        Some(SourceCase::NativeBridgeStepPublishFaults),
    );
}
#[test]
fn native_bridge_step_prepare_retains_member_custody_and_phase_observations_agree() {
    run_registered_image_baseline_with_source(
        Case::Required,
        Some(SourceCase::NativeBridgeStepPrepareObserve),
    );
}
#[test]
fn native_bridge_step_refuses_non_initiator_outsider_and_foreign_decision_or_epoch() {
    run_registered_image_baseline_with_source(
        Case::Required,
        Some(SourceCase::NativeBridgeStepRefusals),
    );
}

fn index(local: &ClusterNodeId) -> usize {
    (0..5).find(|i| node(*i) == *local).unwrap()
}
fn prepare_operation(data: &NativeJointDecisionData) -> StepOperation {
    StepOperation::BridgePrepare {
        decision_sha256: data.checksum_sha256().into(),
    }
}
fn publish_operation(data: &NativeJointDecisionData) -> StepOperation {
    StepOperation::BridgePublish {
        decision_sha256: data.checksum_sha256().into(),
    }
}
fn open_operation(data: &NativeJointDecisionData) -> StepOperation {
    StepOperation::BridgeOpen {
        decision_sha256: data.checksum_sha256().into(),
    }
}
fn retire_operation(data: &NativeJointDecisionData) -> StepOperation {
    StepOperation::RetireOldCustody {
        decision_sha256: data.checksum_sha256().into(),
    }
}
fn release_operation(data: &NativeJointDecisionData) -> StepOperation {
    StepOperation::BridgeRelease {
        decision_sha256: data.checksum_sha256().into(),
    }
}
fn source_retire_operation(data: &NativeJointDecisionData) -> StepOperation {
    StepOperation::SourceRetire {
        decision_sha256: data.checksum_sha256().into(),
    }
}
fn writer_policy_operation(data: &NativeJointDecisionData) -> StepOperation {
    StepOperation::BridgeWriterPolicy {
        decision_sha256: data.checksum_sha256().into(),
    }
}
fn target_serve_operation(data: &NativeJointDecisionData) -> StepOperation {
    StepOperation::TargetServe {
        decision_sha256: data.checksum_sha256().into(),
    }
}
fn observe_operation(data: &NativeJointDecisionData, kind: PhaseKind) -> StepOperation {
    StepOperation::BridgePhaseObserve {
        decision_sha256: data.checksum_sha256().into(),
        kind,
    }
}
struct Ledger<'a> {
    entries: Vec<serde_json::Value>,
    output: &'a std::path::Path,
}
impl Ledger<'_> {
    fn record(&mut self, entry: serde_json::Value) {
        self.entries.push(entry);
        evidence(
            &self.output.join("native-bridge-step-ledger.json"),
            &self.entries,
        )
        .unwrap();
    }
}
/// One genuine pinned exchange from `client`. The request identity is built
/// from decision DATA; the member proves everything else itself.
fn exchange(
    client: &TcpClusterRelocationTransport,
    member: &ClusterNodeId,
    data: &NativeJointDecisionData,
    operation: StepOperation,
    ledger: &mut Ledger<'_>,
) -> Result<AuthenticatedNativeJointBridgeStepFrame> {
    exchange_with_parent(client, member, data, operation, ledger, budget(5000))
}

fn exchange_with_parent(
    client: &TcpClusterRelocationTransport,
    member: &ClusterNodeId,
    data: &NativeJointDecisionData,
    operation: StepOperation,
    ledger: &mut Ledger<'_>,
    parent: crate::CancellationToken,
) -> Result<AuthenticatedNativeJointBridgeStepFrame> {
    let remaining = || {
        parent
            .deadline()
            .expect("test bridge request has an absolute deadline")
            .saturating_duration_since(Instant::now())
    };
    parent.check()?;
    let business = Uuid::now_v7();
    let own = client.acquire_host_metadata_observation(&node(0), business, remaining(), &parent)?;
    parent.check()?;
    let request = NativeJointHandoffStepRequestV1::from_decision(
        data,
        operation.clone(),
        business,
        (remaining().as_millis() as u64).max(1),
    )?;
    let started = Instant::now();
    let result = match &operation {
        StepOperation::BridgePrepare { .. } => {
            client.request_native_joint_bridge_prepare(member, data, &request, &own, &parent)
        }
        StepOperation::BridgePublish { .. } => {
            client.request_native_joint_bridge_publish(member, data, &request, &own, &parent)
        }
        StepOperation::BridgeOpen { .. } => {
            client.request_native_joint_bridge_open(member, data, &request, &own, &parent)
        }
        StepOperation::RetireOldCustody { .. } => client
            .request_native_joint_bridge_retire_old_custody(member, data, &request, &own, &parent),
        StepOperation::BridgeRelease { .. } => {
            client.request_native_joint_bridge_release(member, data, &request, &own, &parent)
        }
        StepOperation::BridgePhaseObserve { kind, .. } => client
            .request_native_joint_bridge_phase_observation(
                member, data, *kind, &request, &own, &parent,
            ),
        StepOperation::BridgeWriterPolicy { .. } => {
            client.request_native_joint_bridge_writer_policy(member, data, &request, &own, &parent)
        }
        StepOperation::TargetServe { .. } => {
            client.request_native_joint_target_serve(member, data, &request, &own, &parent)
        }
        StepOperation::SourceRetire { .. }
        | StepOperation::TargetInstall { .. }
        | StepOperation::SourceExportRetire { .. } => {
            unreachable!()
        }
    };
    ledger.record(serde_json::json!({
        "operation":"native_joint_bridge_step","request":request,"recipient":member,
        "actual_initiator":client.local_metadata_read_participant().node_id(),
        "elapsed_ms":started.elapsed().as_millis() as u64,
        "outcome":result.as_ref().ok().map(|actual|actual.outcome()),
        "metadata_anchor":result.as_ref().ok().map(|actual|actual.metadata_anchor()),
        "exact_error":result.as_ref().err().map(ToString::to_string),
        "reply_is_checksummed_DATA_not_authority":true,
    }));
    let frame = result?;
    frame.require_live()?;
    assert_eq!(&frame.reply().node_id, member);
    assert_eq!(frame.actual_peer(), member);
    assert_eq!(
        frame.actual_peer_incarnation(),
        data.new_members()[member].incarnation
    );
    assert_eq!(&frame.reply().birth, frame.actual_peer_birth());
    assert_eq!(
        frame.actual_observer(),
        client.local_metadata_read_participant().node_id()
    );
    Ok(frame)
}
/// Repeats the same logical step until the member reports its retained
/// preparation. Every call is one bounded request.
fn prepare(
    client: &TcpClusterRelocationTransport,
    member: &ClusterNodeId,
    data: &NativeJointDecisionData,
    ledger: &mut Ledger<'_>,
) -> AuthenticatedNativeJointBridgeStepFrame {
    for _ in 0..6 {
        let frame = exchange(client, member, data, prepare_operation(data), ledger).unwrap();
        if frame.outcome().complete {
            return frame;
        }
    }
    panic!("member {member} did not retain its preparation in six bounded steps");
}
fn recipient_final_metadata_gate_busy(error: &BicDbError, member: &ClusterNodeId) -> bool {
    matches!(
        error,
        BicDbError::Cluster(message)
            if message == &format!(
                "cluster node {member} rejected RPC cluster_data_operation_failed: cluster error: metadata consensus: metadata final version gate busy"
            )
    )
}

/// Repeats the same logical publish step until the member reports its own
/// confirmed durable bridge. Every call is one bounded request.
fn publish(
    client: &TcpClusterRelocationTransport,
    member: &ClusterNodeId,
    data: &NativeJointDecisionData,
    ledger: &mut Ledger<'_>,
) -> AuthenticatedNativeJointBridgeStepFrame {
    for attempt in 1..=4 {
        let frame = match exchange(client, member, data, publish_operation(data), ledger) {
            Ok(frame) => frame,
            // The receiver refuses immediately when its final version guard
            // is contended. A new exchange acquires a fresh proof, and the
            // failed exchange still counts against the same four attempts.
            Err(error) if attempt < 4 && recipient_final_metadata_gate_busy(&error, member) => {
                continue
            }
            Err(error) => {
                panic!("member {member} refused bridge publication on step {attempt}/4: {error}")
            }
        };
        if frame.outcome().complete {
            return frame;
        }
        assert_eq!(frame.outcome().stage, StepStage::BridgePublication);
        assert!(frame.outcome().bridge_receipt_sha256.is_none());
    }
    panic!("member {member} did not confirm its bridge publication in four bounded steps");
}
/// Repeats the same logical open step until the member reports its own
/// confirmed durable catalogue activation.
fn open(
    client: &TcpClusterRelocationTransport,
    member: &ClusterNodeId,
    data: &NativeJointDecisionData,
    ledger: &mut Ledger<'_>,
) -> AuthenticatedNativeJointBridgeStepFrame {
    for _ in 0..4 {
        let frame = exchange(client, member, data, open_operation(data), ledger).unwrap();
        if frame.outcome().complete {
            return frame;
        }
        assert_eq!(frame.outcome().stage, StepStage::BridgeActivation);
        assert!(frame.outcome().activation_sha256.is_none());
    }
    panic!("member {member} did not confirm its catalogue activation in four bounded steps");
}
/// Repeats the same logical release step until the member reports its own
/// confirmed armed generation.
fn release(
    client: &TcpClusterRelocationTransport,
    member: &ClusterNodeId,
    data: &NativeJointDecisionData,
    ledger: &mut Ledger<'_>,
) -> AuthenticatedNativeJointBridgeStepFrame {
    for attempt in 1..=4 {
        let frame = match exchange(client, member, data, release_operation(data), ledger) {
            Ok(frame) => frame,
            Err(error) if attempt < 4 && recipient_final_metadata_gate_busy(&error, member) => {
                continue
            }
            Err(error) => panic!("member {member} refused release on step {attempt}/4: {error}"),
        };
        if frame.outcome().complete {
            return frame;
        }
        assert_eq!(frame.outcome().stage, StepStage::BridgeRelease);
        assert!(frame.outcome().released.is_none());
    }
    panic!("member {member} did not confirm its release in four bounded steps");
}
/// Reach the injected second window even if the receiver refuses an earlier
/// attempt because another task holds its final version latch. Each refusal
/// is recorded, and each exchange acquires fresh metadata observations.
fn release_with_injected_second_window(
    client: &TcpClusterRelocationTransport,
    member: &ClusterNodeId,
    data: &NativeJointDecisionData,
    ledger: &mut Ledger<'_>,
) -> AuthenticatedNativeJointBridgeStepFrame {
    let parent = budget(5000);
    for attempt in 1..=4 {
        match exchange_with_parent(
            client,
            member,
            data,
            release_operation(data),
            ledger,
            parent.clone(),
        ) {
            Ok(frame) => {
                assert!(
                    test_take_second_window_fault(member, data.checksum_sha256()).is_none(),
                    "member {member} returned before reaching the injected second window"
                );
                return frame;
            }
            Err(error) if attempt < 4 && recipient_final_metadata_gate_busy(&error, member) => {
                continue
            }
            Err(error) => {
                panic!("member {member} refused the injected release on step {attempt}/4: {error}")
            }
        }
    }
    unreachable!("the final release attempt returns or panics")
}

/// What the member itself retained and durably holds of its publication.
fn publication(
    controls: &[NativeMetadataControlHost],
    target_control: &NativeMetadataControlHost,
    member: &ClusterNodeId,
    range: crate::RangeId,
) -> Option<serde_json::Value> {
    let i = index(member);
    if i == 4 {
        target_control
            .test_registered_bridge_publication(range)
            .unwrap()
    } else {
        controls[i].test_initial_bridge_publication(range).unwrap()
    }
}
/// The member's durable bridge is its own, for this decision, with pointer
/// and archive equal, and its durable votes name EVERY NEW member with the
/// preparation identity that member itself reported.
fn assert_durable_bridge(
    evidence: &serde_json::Value,
    member: &ClusterNodeId,
    data: &NativeJointDecisionData,
    prepared: &BTreeMap<ClusterNodeId, NativeJointHandoffStepOutcomeV1>,
) -> String {
    let durable = &evidence["durable_bridge"];
    assert!(durable.is_object(), "{member} holds no durable bridge");
    assert_eq!(durable["decision_sha256"], data.checksum_sha256());
    assert_eq!(durable["local_node_id"], serde_json::json!(member));
    assert_eq!(durable["archive_equals_pointer"], true);
    let votes = durable["new_prepared"].as_object().unwrap();
    assert_eq!(
        votes.keys().cloned().collect::<BTreeSet<_>>(),
        data.new_members()
            .keys()
            .map(|node| node.as_str().to_owned())
            .collect::<BTreeSet<_>>()
    );
    let mut contexts = BTreeSet::new();
    for (node, original) in prepared {
        let vote = &votes[node.as_str()];
        assert_eq!(
            vote["preparation_sha256"],
            serde_json::json!(original.preparation_sha256)
        );
        assert_eq!(
            vote["native_database_incarnation"],
            serde_json::json!(original.native_database_incarnation)
        );
        assert_eq!(
            vote["actual_local_visibility_sequence"],
            serde_json::json!(original.local_visibility_sequence)
        );
        assert!(contexts.insert(vote["metadata_context_id"].to_string()));
        assert_ne!(
            vote["metadata_context_id"],
            durable["post_quorum_metadata_context_id"]
        );
        assert!(vote["metadata_term"].as_u64() <= durable["post_quorum_metadata_term"].as_u64());
        assert!(
            vote["metadata_read_index"].as_u64()
                <= durable["post_quorum_metadata_read_index"].as_u64()
        );
    }
    durable["checksum_sha256"].as_str().unwrap().to_owned()
}
/// Fault-control exchange: decoded DATA or the member's exact refusal.
fn raw(
    client: &TcpClusterRelocationTransport,
    member: &ClusterNodeId,
    request: &NativeJointHandoffStepRequestV1,
    name: &str,
    ledger: &mut Ledger<'_>,
) -> String {
    let result = client.test_send_joint_bridge_step_request(member, request, &budget(5000));
    ledger.record(serde_json::json!({
        "operation":name,"request":request,"recipient":member,
        "actual_initiator":client.local_metadata_read_participant().node_id(),
        "returned_success":result.is_ok(),
        "exact_error":result.as_ref().err().map(ToString::to_string),
    }));
    result
        .err()
        .unwrap_or_else(|| panic!("{name} must be refused by the member itself"))
        .to_string()
}
fn retained(
    controls: &[NativeMetadataControlHost],
    target_control: &NativeMetadataControlHost,
    member: &ClusterNodeId,
    range: crate::RangeId,
) -> Option<serde_json::Value> {
    let i = index(member);
    if i == 4 {
        target_control
            .test_registered_bridge_preparation(range)
            .unwrap()
    } else {
        controls[i].test_initial_bridge_preparation(range).unwrap()
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn exercise(
    case: SourceCase,
    decision: NativeJointDurableDecision,
    controls: &mut [NativeMetadataControlHost],
    all_clients: &[Arc<TcpClusterRelocationTransport>],
    target_control: &mut NativeMetadataControlHost,
    current: &ClusterTopology,
    selected: crate::RangeId,
    output: &std::path::Path,
    donor: usize,
    export: crate::distribution_range_image::NativeRetainedRemoteImageSource,
    metadata: &[Arc<Mutex<crate::MetadataConsensusStore>>],
    template: &crate::DistributionConfig,
    services: &[Arc<Mutex<crate::ClusterDataNodeService>>],
    original_gateway: &crate::ClusterEventClient,
    factory: &Arc<crate::distribution_native_host::NativeUnassignedLearnerFactory>,
    acknowledged: &[serde_json::Value],
) {
    assert!(is_case(case));
    let data = decision.data().clone();
    // The in-process driver's decision custody ends here, exactly where the
    // in-process route hands it over. Each member keeps its own original
    // owners (retained OLD closure / Registered joint target) in its own host.
    drop(decision.into_new_serving_owners().unwrap());
    let mut ledger = Ledger {
        entries: Vec::new(),
        output,
    };
    let new = data.new_members().keys().cloned().collect::<Vec<_>>();
    let committed_leader = current.range_by_id(selected).unwrap().leader.clone();
    assert!(new.contains(&node(4)) && new.contains(&committed_leader));
    // The coordinator is the metadata leader. It cannot send itself an RPC,
    // so its own preparation is triggered by the committed range leader.
    let initiator = |member: &ClusterNodeId| -> usize {
        if *member != node(0) {
            0
        } else {
            assert_ne!(committed_leader, node(0));
            index(&committed_leader)
        }
    };
    let outsider = data
        .old_members()
        .keys()
        .find(|old| !new.contains(old))
        .cloned()
        .expect("one original member retires");
    let bystander = new
        .iter()
        .find(|n| **n != node(0) && **n != committed_leader)
        .cloned()
        .expect("a NEW member that is neither metadata nor range leader");
    ledger.record(
        serde_json::json!({"operation":"fixture_identities","new_members":new,
        "metadata_leader":node(0),"committed_range_leader":committed_leader,
        "retired_original_member":outsider,"non_initiator_new_member":bystander,
        "decision_sha256":data.checksum_sha256()}),
    );
    for member in &new {
        assert!(retained(controls, target_control, member, selected).is_none());
    }
    if matches!(
        case,
        SourceCase::NativeBridgeStepPublish
            | SourceCase::NativeBridgeStepPublishFaults
            | SourceCase::NativeBridgeStepOpen
            | SourceCase::NativeBridgeStepRelease
    ) {
        let clients = new
            .iter()
            .map(|member| (member.clone(), all_clients[initiator(member)].clone()))
            .collect::<BTreeMap<_, _>>();
        if matches!(case, SourceCase::NativeBridgeStepRelease) {
            // The fixture's in-process donor seed retained the remote export
            // certificate outside any discovery attempt. Its custody moves to
            // the donor's own original registry, where a process that served
            // discovery itself would hold it.
            assert!(new.contains(&node(donor)), "the donor is a survivor");
            controls[donor].test_adopt_remote_export_custody(selected, export);
            return exercise_release(
                &data,
                &new,
                &clients,
                all_clients,
                controls,
                target_control,
                &bystander,
                donor,
                selected,
                metadata,
                template,
                services,
                &outsider,
                current,
                original_gateway,
                factory,
                acknowledged,
                output,
                &mut ledger,
            );
        }
        let _export = export;
        exercise_publish(
            case,
            &data,
            &new,
            &clients,
            all_clients,
            controls,
            target_control,
            &committed_leader,
            &bystander,
            selected,
            &mut ledger,
        );
        return;
    }
    if matches!(case, SourceCase::NativeBridgeStepRefusals) {
        let foreign = |operation: StepOperation| {
            NativeJointHandoffStepRequestV1::from_decision(&data, operation, Uuid::now_v7(), 5000)
                .unwrap()
        };
        // 1. A mutation from a NEW member that is not the coordinator.
        for victim in new.iter().filter(|n| **n != bystander) {
            let error = raw(
                &all_clients[index(&bystander)],
                victim,
                &foreign(prepare_operation(&data)),
                "bridge_prepare_from_non_initiator_new_member",
                &mut ledger,
            );
            assert!(error.contains("not an admitted initiator"), "{error}");
            assert!(retained(controls, target_control, victim, selected).is_none());
        }
        // 2. A read-only observation from a peer outside the NEW member set.
        let outsider_is_coordinator = outsider == node(0);
        if !outsider_is_coordinator {
            for victim in &new {
                let error = raw(
                    &all_clients[index(&outsider)],
                    victim,
                    &foreign(observe_operation(&data, PhaseKind::Preparation)),
                    "bridge_phase_observe_from_retired_original_member",
                    &mut ledger,
                );
                assert!(error.contains("not an admitted initiator"), "{error}");
            }
        }
        // 3. The coordinator naming another decision, then another epoch.
        for victim in new.iter().filter(|n| **n != node(0)) {
            let mut other = foreign(prepare_operation(&data));
            let digest = if data.checksum_sha256().starts_with('0') {
                "1".repeat(64)
            } else {
                "0".repeat(64)
            };
            other.operation = StepOperation::BridgePrepare {
                decision_sha256: digest,
            };
            let error = raw(
                &all_clients[0],
                victim,
                &other,
                "bridge_prepare_names_another_decision",
                &mut ledger,
            );
            assert!(
                error.contains("differs from the decision committed in own metadata"),
                "{error}"
            );
            let mut other = foreign(prepare_operation(&data));
            other.range_epoch += 1;
            let error = raw(
                &all_clients[0],
                victim,
                &other,
                "bridge_prepare_names_another_epoch",
                &mut ledger,
            );
            assert!(
                error.contains("differs from the decision committed in own metadata"),
                "{error}"
            );
            // 4. Nothing retained: a phase observation has nothing to attest.
            let error = raw(
                &all_clients[0],
                victim,
                &foreign(observe_operation(&data, PhaseKind::Preparation)),
                "bridge_phase_observe_before_any_preparation",
                &mut ledger,
            );
            assert!(error.contains("retains no preparation"), "{error}");
            assert!(retained(controls, target_control, victim, selected).is_none());
        }
        // 5. The binding the target's host applies again when it EXECUTES a
        // serve command it accepted earlier, against its own fresh committed
        // metadata: the same committed decision passes; a relocation that
        // changed or ended since the command was accepted refuses.
        let committed = metadata[0].lock().committed_topology().clone();
        let serve = foreign(target_serve_operation(&data));
        let bind = |topology: &ClusterTopology, request: &NativeJointHandoffStepRequestV1| {
            NativeMetadataControlHost::test_require_committed_bridge_decision(
                topology,
                &node(4),
                request,
            )
            .map_err(|error| error.to_string())
        };
        bind(&committed, &serve).expect("the committed decision binds the serve command");
        let mut ended = committed.clone();
        ended.relocations.remove(&serve.relocation_id);
        let error = bind(&ended, &serve).unwrap_err();
        assert!(
            error.contains("relocation absent from own metadata"),
            "{error}"
        );
        let mut superseded = committed.clone();
        superseded
            .relocations
            .get_mut(&serve.relocation_id)
            .unwrap()
            .handoff_session
            .as_mut()
            .unwrap()
            .nonce = Uuid::now_v7();
        let error = bind(&superseded, &serve).unwrap_err();
        assert!(
            error.contains("differs from the decision committed in own metadata"),
            "{error}"
        );
        let mut replaced = committed.clone();
        replaced
            .relocations
            .get_mut(&serve.relocation_id)
            .unwrap()
            .native_joint_handoff_v1 = None;
        let error = bind(&replaced, &serve).unwrap_err();
        assert!(error.contains("decision is not committed"), "{error}");
        let mut other_scope = serve.clone();
        other_scope.scope_sha256 = if serve.scope_sha256.starts_with('0') {
            "1".repeat(64)
        } else {
            "0".repeat(64)
        };
        let error = bind(&committed, &other_scope).unwrap_err();
        assert!(error.contains("scope differs"), "{error}");
        ledger.record(serde_json::json!({"operation":"serve_execution_binding",
            "committed_decision_binds":true,"ended_relocation_refused":true,
            "changed_session_refused":true,"missing_record_refused":true,
            "other_scope_refused":true}));
        // The strict client itself refuses to bind a request to a decision
        // the caller did not observe.
        let mut other = foreign(prepare_operation(&data));
        other.range_epoch += 1;
        assert!(other.require_decision(&data).is_err());
        ledger.record(serde_json::json!({"operation":"refusal_summary",
            "outsider_observation_refusal_exercised":!outsider_is_coordinator,
            "no_member_retained_a_preparation":true}));
        assert!(
            !outsider_is_coordinator,
            "fixture's retired member is the metadata leader; outsider refusal not exercised"
        );
        return;
    }
    // (a) Every NEW member prepares ITSELF and retains its own custody.
    let mut prepared = BTreeMap::<ClusterNodeId, NativeJointHandoffStepOutcomeV1>::new();
    let mut contexts = BTreeSet::new();
    for member in &new {
        let client = &all_clients[initiator(member)];
        // The admitted initiator names the committed decision under another
        // scope: refused against the member's own committed record BEFORE an
        // entry exists, so the correct preparation below is not blocked.
        let mut other = NativeJointHandoffStepRequestV1::from_decision(
            &data,
            prepare_operation(&data),
            Uuid::now_v7(),
            5000,
        )
        .unwrap();
        other.scope_sha256 = if other.scope_sha256.starts_with('0') {
            "1".repeat(64)
        } else {
            "0".repeat(64)
        };
        let error = raw(
            client,
            member,
            &other,
            "bridge_prepare_names_another_scope",
            &mut ledger,
        );
        assert!(
            error.contains("scope differs from the certified decision committed in own metadata"),
            "{error}"
        );
        assert!(
            publication(controls, target_control, member, selected).is_none(),
            "a refused preparation left an entry on {member}"
        );
        let frame = prepare(client, member, &data, &mut ledger);
        let outcome = frame.outcome().clone();
        assert_eq!(
            outcome.decision_sha256.as_deref(),
            Some(data.checksum_sha256())
        );
        assert!(outcome.phase_kind.is_none() && outcome.window_remaining_ms.is_none());
        let custody = retained(controls, target_control, member, selected)
            .expect("the member itself retained its preparation");
        assert_eq!(custody["node"], serde_json::json!(member));
        assert_eq!(
            custody["native_preparation_sha256"],
            serde_json::json!(outcome.preparation_sha256)
        );
        assert_eq!(
            custody["actual_preparation_incarnation"],
            serde_json::json!(outcome.native_database_incarnation)
        );
        assert!(custody["original_session_error"].is_null());
        assert!(contexts.insert(frame.metadata_anchor().2));
        // An identical retry returns the SAME retained preparation.
        let again = prepare(client, member, &data, &mut ledger);
        assert_eq!(again.outcome(), &outcome);
        assert!(contexts.insert(again.metadata_anchor().2));
        let after = retained(controls, target_control, member, selected).unwrap();
        assert_eq!(
            after["native_preparation_sha256"],
            custody["native_preparation_sha256"]
        );
        assert_eq!(
            after["original_metadata_context"],
            custody["original_metadata_context"]
        );
        ledger.record(
            serde_json::json!({"operation":"member_retained_preparation_custody",
            "member":member,"custody":custody,"identical_retry":true}),
        );
        prepared.insert(member.clone(), outcome);
    }
    // (b) One NEW member collects read-only PREPARATION observations from
    // every other NEW member over its own transport inside one window. A
    // second observer covers the first one as recipient.
    let second = new.iter().find(|n| **n != node(4)).unwrap().clone();
    for observer in [node(4), second] {
        let client = &all_clients[index(&observer)];
        let window = Instant::now();
        let mut frames = Vec::new();
        for member in new.iter().filter(|n| **n != observer) {
            let frame = exchange(
                client,
                member,
                &data,
                observe_operation(&data, PhaseKind::Preparation),
                &mut ledger,
            )
            .unwrap();
            let outcome = frame.outcome();
            let original = &prepared[member];
            assert_eq!(outcome.phase_kind, Some(PhaseKind::Preparation));
            assert_eq!(outcome.decision_sha256, original.decision_sha256);
            assert_eq!(outcome.preparation_sha256, original.preparation_sha256);
            assert_eq!(
                outcome.native_database_incarnation,
                original.native_database_incarnation
            );
            assert_eq!(
                outcome.local_visibility_sequence,
                original.local_visibility_sequence
            );
            assert_eq!(
                outcome.decision_receipt_sha256,
                original.decision_receipt_sha256
            );
            assert_eq!(outcome.store_open_id, original.store_open_id);
            // The exact writer registration the member proved under its lock.
            assert!(outcome.writer_identity_sha256.is_some());
            assert_eq!(
                outcome.writer_identity_sha256,
                original.writer_identity_sha256
            );
            // The member's own DISTINCT fresh metadata observation.
            assert!(contexts.insert(frame.metadata_anchor().2));
            assert!(frame.window_deadline() > Instant::now());
            assert!(frame.window_deadline() <= window + Duration::from_secs(5) * 2);
            frames.push(frame);
        }
        assert_eq!(frames.len(), new.len() - 1);
        // Every frame is still inside its own window when the last arrives,
        // and the whole collection fitted one four-second phase.
        for frame in &frames {
            frame.require_live().unwrap();
        }
        assert!(window.elapsed() <= Duration::from_secs(4));
        let terms = frames
            .iter()
            .map(|frame| frame.metadata_anchor().0)
            .collect::<BTreeSet<_>>();
        assert_eq!(terms.len(), 1, "one metadata term across the window");
        ledger.record(
            serde_json::json!({"operation":"preparation_phase_observations_agree",
            "observer":observer,"frames":frames.len(),
            "collection_elapsed_ms":window.elapsed().as_millis() as u64}),
        );
    }
    // The later phase kinds have no retained member state in this slice.
    let error = exchange(
        &all_clients[0],
        new.iter().find(|n| **n != node(0)).unwrap(),
        &data,
        observe_operation(&data, PhaseKind::Open),
        &mut ledger,
    )
    .err()
    .expect("no member can attest an Open phase before it publishes")
    .to_string();
    assert!(error.contains("no retained member state yet"), "{error}");
}

/// After every NEW member prepared itself, each one publishes its OWN bridge
/// through one step RPC from the coordinator. The driver never touches a
/// member's service, quorum or phase object.
#[allow(clippy::too_many_arguments)]
fn exercise_publish(
    case: SourceCase,
    data: &NativeJointDecisionData,
    new: &[ClusterNodeId],
    clients: &BTreeMap<ClusterNodeId, Arc<TcpClusterRelocationTransport>>,
    all_clients: &[Arc<TcpClusterRelocationTransport>],
    controls: &[NativeMetadataControlHost],
    target_control: &NativeMetadataControlHost,
    committed_leader: &ClusterNodeId,
    bystander: &ClusterNodeId,
    selected: crate::RangeId,
    ledger: &mut Ledger<'_>,
) {
    let evidence_of =
        |member: &ClusterNodeId| publication(controls, target_control, member, selected);
    let foreign = |operation: StepOperation| {
        NativeJointHandoffStepRequestV1::from_decision(data, operation, Uuid::now_v7(), 5000)
            .unwrap()
    };
    if matches!(case, SourceCase::NativeBridgeStepOpen) {
        return exercise_open(
            data,
            new,
            clients,
            all_clients,
            controls,
            target_control,
            committed_leader,
            bystander,
            selected,
            ledger,
        );
    }
    let mut prepared = BTreeMap::<ClusterNodeId, NativeJointHandoffStepOutcomeV1>::new();
    if matches!(case, SourceCase::NativeBridgeStepPublishFaults) {
        let victim = bystander.clone();
        let late = new
            .iter()
            .rev()
            .find(|n| **n != victim && **n != node(0) && *n != committed_leader)
            .cloned()
            .expect("a second NEW member that is neither leader");
        // 1. Nothing prepared: a publish has no retained preparation.
        let error = raw(
            &clients[&victim],
            &victim,
            &foreign(publish_operation(data)),
            "bridge_publish_before_any_preparation",
            ledger,
        );
        assert!(error.contains("retains no preparation"), "{error}");
        assert!(evidence_of(&victim).is_none());
        for member in new.iter().filter(|n| **n != late) {
            let frame = prepare(&clients[member], member, data, ledger);
            prepared.insert(member.clone(), frame.outcome().clone());
        }
        // 2. One NEW member is not prepared: the publisher's own first
        // window cannot be completed, so nothing is written and its own
        // read pin stays held.
        let error = exchange(
            &clients[&victim],
            &victim,
            data,
            publish_operation(data),
            ledger,
        )
        .err()
        .expect("publish before every NEW member is prepared must fail")
        .to_string();
        eprintln!("NATIVE_BRIDGE_PUBLISH_BEFORE_ALL_PREPARED exact_error={error}");
        let after = evidence_of(&victim).unwrap();
        assert!(after["durable_bridge"].is_null(), "{after}");
        assert_eq!(after["read_pin_released"], false);
        assert_eq!(after["bridge_confirmed"], false);
        assert!(after["retained_bridge_sha256"].is_null());
        // 3. A publish from a NEW member that is not the coordinator.
        let other = new
            .iter()
            .find(|n| **n != victim && **n != late)
            .cloned()
            .unwrap();
        let error = raw(
            &all_clients[index(&victim)],
            &other,
            &foreign(publish_operation(data)),
            "bridge_publish_from_non_initiator_new_member",
            ledger,
        );
        assert!(error.contains("not an admitted initiator"), "{error}");
        assert!(evidence_of(&other).unwrap()["durable_bridge"].is_null());
        assert_eq!(evidence_of(&other).unwrap()["read_pin_released"], false);
        let frame = prepare(&clients[&late], &late, data, ledger);
        prepared.insert(late.clone(), frame.outcome().clone());
        // 4/5. The durable write happens, then the second window does not
        // confirm an unchanged member set: fail closed, keep the marker,
        // report nothing; the next call recovers the SAME bridge.
        for (member, fault) in [
            (
                victim.clone(),
                NativeBridgeSecondWindowFault::ChangedIdentity,
            ),
            (late.clone(), NativeBridgeSecondWindowFault::LostReply),
        ] {
            test_arm_bridge_second_window_fault(&member, data.checksum_sha256(), fault);
            let frame = exchange(
                &clients[&member],
                &member,
                data,
                publish_operation(data),
                ledger,
            )
            .unwrap();
            let outcome = frame.outcome();
            assert!(!outcome.complete, "{fault:?} must not confirm");
            assert_eq!(outcome.stage, StepStage::BridgePublication);
            assert!(outcome.bridge_receipt_sha256.is_none());
            let unconfirmed = evidence_of(&member).unwrap();
            assert_eq!(unconfirmed["publication_pending"], true);
            assert_eq!(unconfirmed["bridge_confirmed"], false);
            assert_eq!(unconfirmed["read_pin_released"], true);
            let checksum = assert_durable_bridge(&unconfirmed, &member, data, &prepared);
            assert_eq!(unconfirmed["retained_bridge_sha256"], checksum);
            // Recovery under a distinct fresh phase: exact original audit.
            let frame = publish(&clients[&member], &member, data, ledger);
            assert_eq!(
                frame.outcome().bridge_receipt_sha256.as_deref(),
                Some(checksum.as_str())
            );
            let recovered = evidence_of(&member).unwrap();
            assert_eq!(recovered["durable_bridge"], unconfirmed["durable_bridge"]);
            assert_eq!(recovered["publication_pending"], false);
            assert_eq!(recovered["bridge_confirmed"], true);
            ledger.record(
                serde_json::json!({"operation":"unconfirmed_second_window_recovered",
                "member":member,"fault":format!("{fault:?}"),"bridge_sha256":checksum,
                "durable_audit_unchanged":true}),
            );
        }
        // The remaining members publish normally.
        for member in new {
            let frame = publish(&clients[member], member, data, ledger);
            let after = evidence_of(member).unwrap();
            let checksum = assert_durable_bridge(&after, member, data, &prepared);
            assert_eq!(
                frame.outcome().bridge_receipt_sha256.as_deref(),
                Some(checksum.as_str())
            );
        }
        return;
    }
    for member in new {
        let frame = prepare(&clients[member], member, data, ledger);
        assert!(frame.outcome().writer_identity_sha256.is_some());
        prepared.insert(member.clone(), frame.outcome().clone());
    }
    let identities = prepared
        .values()
        .map(|outcome| outcome.writer_identity_sha256.clone().unwrap())
        .collect::<BTreeSet<_>>();
    assert_eq!(identities.len(), new.len(), "one registration per member");
    for member in new {
        let before = evidence_of(member).unwrap();
        assert!(before["durable_bridge"].is_null());
        assert_eq!(before["read_pin_released"], false);
    }
    let mut receipts = BTreeMap::new();
    for (position, member) in new.iter().enumerate() {
        let started = Instant::now();
        let frame = publish(&clients[member], member, data, ledger);
        let outcome = frame.outcome().clone();
        let original = &prepared[member];
        assert_eq!(outcome.preparation_sha256, original.preparation_sha256);
        assert_eq!(outcome.store_open_id, original.store_open_id);
        assert_eq!(
            outcome.decision_receipt_sha256,
            original.decision_receipt_sha256
        );
        assert_eq!(
            outcome.writer_identity_sha256,
            original.writer_identity_sha256
        );
        let after = evidence_of(member).unwrap();
        assert_eq!(after["publication_pending"], false);
        assert_eq!(after["bridge_confirmed"], true);
        assert_eq!(after["read_pin_released"], true);
        let checksum = assert_durable_bridge(&after, member, data, &prepared);
        assert_eq!(
            outcome.bridge_receipt_sha256.as_deref(),
            Some(checksum.as_str())
        );
        assert_eq!(after["retained_bridge_sha256"], checksum);
        // Only this member's own pin went with its own publication.
        for later in &new[position + 1..] {
            let untouched = evidence_of(later).unwrap();
            assert!(untouched["durable_bridge"].is_null());
            assert_eq!(untouched["read_pin_released"], false);
        }
        // An identical retry returns the SAME outcome and rewrites nothing.
        let again = publish(&clients[member], member, data, ledger);
        assert_eq!(again.outcome(), &outcome);
        assert_eq!(
            evidence_of(member).unwrap()["durable_bridge"],
            after["durable_bridge"]
        );
        ledger.record(
            serde_json::json!({"operation":"member_published_own_bridge",
            "member":member,"bridge_sha256":checksum,
            "elapsed_ms":started.elapsed().as_millis() as u64,
            "durable_bridge":after["durable_bridge"],"identical_retry":true}),
        );
        receipts.insert(member.clone(), checksum);
    }
    // Coordinator-side aggregation from authenticated frames only.
    let coordinator = node(0);
    let begin = || {
        NativeRemoteBridgePublicationCertificateRound::begin(
            data.clone(),
            coordinator.clone(),
            &budget(5000),
        )
        .unwrap()
    };
    let frame_of = |member: &ClusterNodeId, ledger: &mut Ledger<'_>| {
        publish(&clients[member], member, data, ledger)
    };
    // (i) Omitting one NEW member.
    let mut round = begin();
    for member in &new[1..] {
        round.record(frame_of(member, ledger)).unwrap();
    }
    let error = round.finish().err().unwrap().to_string();
    assert!(error.contains("cannot omit or replace"), "{error}");
    // (ii) Counting one member twice, (iii) a frame of another operation,
    // (iv) a frame another initiator observed.
    let plain = new
        .iter()
        .find(|n| **n != coordinator && *n != committed_leader)
        .unwrap();
    let mut round = begin();
    round.record(frame_of(plain, ledger)).unwrap();
    let error = round
        .record(frame_of(plain, ledger))
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("already counted"), "{error}");
    let mut round = begin();
    let error = round
        .record(prepare(&clients[plain], plain, data, ledger))
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("not a confirmed publication"), "{error}");
    let foreign_frame = publish(&all_clients[index(committed_leader)], plain, data, ledger);
    let error = round.record(foreign_frame).err().unwrap().to_string();
    assert!(error.contains("observed by another initiator"), "{error}");
    // (v) Every NEW member exactly once.
    let mut round = begin();
    for member in new {
        round.record(frame_of(member, ledger)).unwrap();
    }
    let certificate = round.finish().unwrap();
    certificate.require_current().unwrap();
    assert_eq!(certificate.data(), data);
    assert_eq!(certificate.receipts().unwrap(), receipts);
    let checksum = certificate.checksum_sha256().unwrap();
    assert_eq!(checksum, certificate.checksum_sha256().unwrap());
    ledger.record(
        serde_json::json!({"operation":"bridge_publication_certificate",
        "coordinator":coordinator,"receipts":receipts,"certificate_sha256":checksum,
        "built_only_from_authenticated_frames":true}),
    );
    // Every member now attests its own durable bridge in an OPEN observation;
    // the release kind still has no retained member state.
    for member in new {
        let frame = exchange(
            &clients[member],
            member,
            data,
            observe_operation(data, PhaseKind::Open),
            ledger,
        )
        .unwrap();
        assert_eq!(
            frame.outcome().bridge_receipt_sha256.as_ref(),
            Some(&receipts[member])
        );
        assert!(frame.outcome().bridge_anchor.is_some());
        assert_eq!(
            frame.outcome().writer_identity_sha256,
            prepared[member].writer_identity_sha256
        );
    }
    let error = exchange(
        &all_clients[0],
        new.iter().find(|n| **n != node(0)).unwrap(),
        data,
        observe_operation(data, PhaseKind::Release),
        ledger,
    )
    .err()
    .expect("no member can attest a Release phase before the release step exists")
    .to_string();
    assert!(error.contains("no retained member state yet"), "{error}");
}

/// After prepare and publish, each member persists its OWN catalogue
/// activation through one step RPC. Covers the refusals, one unconfirmed
/// second window and its recovery, and the durable state of every member.
#[allow(clippy::too_many_arguments)]
fn exercise_open(
    data: &NativeJointDecisionData,
    new: &[ClusterNodeId],
    clients: &BTreeMap<ClusterNodeId, Arc<TcpClusterRelocationTransport>>,
    all_clients: &[Arc<TcpClusterRelocationTransport>],
    controls: &[NativeMetadataControlHost],
    target_control: &NativeMetadataControlHost,
    committed_leader: &ClusterNodeId,
    bystander: &ClusterNodeId,
    selected: crate::RangeId,
    ledger: &mut Ledger<'_>,
) {
    let evidence_of =
        |member: &ClusterNodeId| publication(controls, target_control, member, selected);
    let foreign = |operation: StepOperation| {
        NativeJointHandoffStepRequestV1::from_decision(data, operation, Uuid::now_v7(), 5000)
            .unwrap()
    };
    let mut prepared = BTreeMap::<ClusterNodeId, NativeJointHandoffStepOutcomeV1>::new();
    for member in new {
        let frame = prepare(&clients[member], member, data, ledger);
        prepared.insert(member.clone(), frame.outcome().clone());
    }
    let victim = bystander.clone();
    let late = new
        .iter()
        .rev()
        .find(|n| **n != victim && **n != node(0) && *n != committed_leader)
        .cloned()
        .expect("a second NEW member that is neither leader");
    // 1. Prepared but not published: the member holds no confirmed bridge.
    let error = raw(
        &clients[&victim],
        &victim,
        &foreign(open_operation(data)),
        "bridge_open_before_own_publication",
        ledger,
    );
    assert!(
        error.contains("holds no confirmed bridge publication"),
        "{error}"
    );
    let mut bridges = BTreeMap::new();
    for member in new.iter().filter(|n| **n != late) {
        let frame = publish(&clients[member], member, data, ledger);
        bridges.insert(
            member.clone(),
            frame.outcome().bridge_receipt_sha256.clone().unwrap(),
        );
    }
    // 2. One NEW member has not published: the opener's own first window
    // cannot be completed, so no catalogue activation is written.
    let error = exchange(
        &clients[&victim],
        &victim,
        data,
        open_operation(data),
        ledger,
    )
    .err()
    .expect("open before every NEW member published must fail")
    .to_string();
    eprintln!("NATIVE_BRIDGE_OPEN_BEFORE_ALL_PUBLISHED exact_error={error}");
    let after = evidence_of(&victim).unwrap();
    assert!(after["durable_activation_sha256"].is_null(), "{after}");
    assert_eq!(after["activation_confirmed"], false);
    assert!(after["retained_activation_sha256"].is_null());
    // 3. An open from a NEW member that is not the coordinator.
    let other = new
        .iter()
        .find(|n| **n != victim && **n != late)
        .cloned()
        .unwrap();
    let error = raw(
        &all_clients[index(&victim)],
        &other,
        &foreign(open_operation(data)),
        "bridge_open_from_non_initiator_new_member",
        ledger,
    );
    assert!(error.contains("not an admitted initiator"), "{error}");
    assert!(evidence_of(&other).unwrap()["durable_activation_sha256"].is_null());
    let frame = publish(&clients[&late], &late, data, ledger);
    bridges.insert(
        late.clone(),
        frame.outcome().bridge_receipt_sha256.clone().unwrap(),
    );
    // 4. The durable activation happens, then the second window does not
    // confirm an unchanged member set: fail closed, report nothing, and the
    // next call recovers the SAME activation.
    test_arm_bridge_second_window_fault(
        &victim,
        data.checksum_sha256(),
        NativeBridgeSecondWindowFault::ChangedIdentity,
    );
    let frame = exchange(
        &clients[&victim],
        &victim,
        data,
        open_operation(data),
        ledger,
    )
    .unwrap();
    assert!(!frame.outcome().complete);
    assert_eq!(frame.outcome().stage, StepStage::BridgeActivation);
    assert!(frame.outcome().activation_sha256.is_none());
    let unconfirmed = evidence_of(&victim).unwrap();
    assert_eq!(unconfirmed["activation_pending"], true);
    assert_eq!(unconfirmed["activation_confirmed"], false);
    assert!(unconfirmed["durable_activation_sha256"].is_string());
    assert_eq!(
        unconfirmed["retained_activation_sha256"],
        unconfirmed["durable_activation_sha256"]
    );
    assert_eq!(
        unconfirmed["retained_activation_bridge_sha256"],
        serde_json::json!(bridges[&victim]),
        "the first-window write must use this member's own actual bridge"
    );
    for member in new.iter().filter(|member| **member != victim) {
        let peer = evidence_of(member).unwrap();
        assert!(
            peer["durable_activation_sha256"].is_null(),
            "{member}: {peer}"
        );
        assert_eq!(peer["activation_confirmed"], false, "{member}: {peer}");
    }
    let mut activations = BTreeMap::new();
    for member in new {
        let started = Instant::now();
        let frame = open(&clients[member], member, data, ledger);
        let outcome = frame.outcome().clone();
        assert_eq!(
            outcome.bridge_receipt_sha256.as_ref(),
            Some(&bridges[member])
        );
        assert_eq!(
            outcome.preparation_sha256,
            prepared[member].preparation_sha256
        );
        assert_eq!(
            outcome.writer_identity_sha256,
            prepared[member].writer_identity_sha256
        );
        let after = evidence_of(member).unwrap();
        assert_eq!(after["activation_pending"], false);
        assert_eq!(after["activation_confirmed"], true);
        // The actual protected catalogue fact, read from the member's store.
        assert_eq!(
            after["durable_activation_sha256"],
            serde_json::json!(outcome.activation_sha256)
        );
        assert_eq!(
            after["retained_activation_sha256"],
            after["durable_activation_sha256"]
        );
        assert_eq!(
            after["retained_activation_bridge_sha256"],
            serde_json::json!(bridges[member])
        );
        // The bridge under the activation is the one published before.
        assert_eq!(
            assert_durable_bridge(&after, member, data, &prepared),
            bridges[member]
        );
        // Only the original Registered receiver retains a release owner.
        assert_eq!(after["release_owner_retained"], *member == node(4));
        if *member == victim {
            assert_eq!(
                after["durable_activation_sha256"],
                unconfirmed["durable_activation_sha256"]
            );
        }
        // An identical retry returns the SAME outcome and rewrites nothing.
        let again = open(&clients[member], member, data, ledger);
        assert_eq!(again.outcome(), &outcome);
        assert_eq!(
            evidence_of(member).unwrap()["durable_activation_sha256"],
            after["durable_activation_sha256"]
        );
        ledger.record(
            serde_json::json!({"operation":"member_activated_own_catalogue",
            "member":member,"activation_sha256":outcome.activation_sha256,
            "bridge_sha256":bridges[member],
            "elapsed_ms":started.elapsed().as_millis() as u64,
            "release_owner_retained":after["release_owner_retained"],"identical_retry":true}),
        );
        activations.insert(member.clone(), outcome.activation_sha256.clone().unwrap());
    }
    assert_eq!(activations.len(), new.len());
    // Every activated member still attests its own durable bridge.
    for member in new {
        let frame = exchange(
            &clients[member],
            member,
            data,
            observe_operation(data, PhaseKind::Open),
            ledger,
        )
        .unwrap();
        assert_eq!(
            frame.outcome().bridge_receipt_sha256.as_ref(),
            Some(&bridges[member])
        );
    }
}

/// After prepare, publish and open, every member is driven through custody
/// retirement and its own release purely by step RPC. Covers the Release
/// observation, the refusals, one unconfirmed second window and its recovery.
#[allow(clippy::too_many_arguments)]
fn exercise_release(
    data: &NativeJointDecisionData,
    new: &[ClusterNodeId],
    clients: &BTreeMap<ClusterNodeId, Arc<TcpClusterRelocationTransport>>,
    all_clients: &[Arc<TcpClusterRelocationTransport>],
    controls: &mut [NativeMetadataControlHost],
    target_control: &mut NativeMetadataControlHost,
    bystander: &ClusterNodeId,
    donor: usize,
    selected: crate::RangeId,
    metadata: &[Arc<Mutex<crate::MetadataConsensusStore>>],
    template: &crate::DistributionConfig,
    services: &[Arc<Mutex<crate::ClusterDataNodeService>>],
    outsider: &ClusterNodeId,
    current: &ClusterTopology,
    original_gateway: &crate::ClusterEventClient,
    factory: &Arc<crate::distribution_native_host::NativeUnassignedLearnerFactory>,
    acknowledged: &[serde_json::Value],
    output: &std::path::Path,
    ledger: &mut Ledger<'_>,
) {
    macro_rules! evidence_of {
        ($member:expr) => {
            publication(&*controls, &*target_control, $member, selected)
        };
    }
    let foreign = |operation: StepOperation| {
        NativeJointHandoffStepRequestV1::from_decision(data, operation, Uuid::now_v7(), 5000)
            .unwrap()
    };
    let target = node(4);
    let survivors = new
        .iter()
        .filter(|n| **n != target)
        .cloned()
        .collect::<Vec<_>>();
    for member in new {
        prepare(&clients[member], member, data, ledger);
    }
    // 1. No member has a release continuation before its own activation.
    for member in new {
        publish(&clients[member], member, data, ledger);
    }
    let error = exchange(
        &clients[bystander],
        bystander,
        data,
        observe_operation(data, PhaseKind::Release),
        ledger,
    )
    .err()
    .expect("no member can attest a Release phase before it activated")
    .to_string();
    assert!(error.contains("no retained member state yet"), "{error}");
    let error = raw(
        &clients[bystander],
        bystander,
        &foreign(release_operation(data)),
        "bridge_release_before_own_activation",
        ledger,
    );
    assert!(
        error.contains("holds no confirmed catalogue activation"),
        "{error}"
    );
    let mut activations = BTreeMap::new();
    let mut bridges = BTreeMap::new();
    for member in new {
        let frame = open(&clients[member], member, data, ledger);
        activations.insert(
            member.clone(),
            frame.outcome().activation_sha256.clone().unwrap(),
        );
        bridges.insert(
            member.clone(),
            frame.outcome().bridge_receipt_sha256.clone().unwrap(),
        );
    }
    // 2. Release observation: durably open, still Frozen, same identity.
    let observe = |member: &ClusterNodeId, ledger: &mut Ledger<'_>| {
        exchange(
            &clients[member],
            member,
            data,
            observe_operation(data, PhaseKind::Release),
            ledger,
        )
        .unwrap()
        .outcome()
        .clone()
    };
    let mut identities = BTreeMap::new();
    for member in new {
        let outcome = observe(member, ledger);
        assert_eq!(
            outcome.activation_sha256.as_ref(),
            Some(&activations[member])
        );
        assert_eq!(
            outcome.bridge_receipt_sha256.as_ref(),
            Some(&bridges[member])
        );
        assert_eq!(outcome.released, Some(false));
        assert!(outcome.released_generation.is_none());
        assert_eq!(
            evidence_of!(member).unwrap()["durable_activation_sha256"],
            serde_json::json!(outcome.activation_sha256)
        );
        identities.insert(member.clone(), outcome.writer_identity_sha256.clone());
    }
    // 3. A survivor that still holds OLD custody refuses its own release;
    // its preparation custody and freeze are untouched.
    let error = raw(
        &clients[bystander],
        bystander,
        &foreign(release_operation(data)),
        "bridge_release_before_old_custody_retirement",
        ledger,
    );
    assert!(error.contains("still retains OLD custody"), "{error}");
    let after = evidence_of!(bystander).unwrap();
    assert_eq!(after["preparation_custody_retained"], true);
    assert_eq!(after["release_pending"], false);
    assert_eq!(observe(bystander, ledger).released, Some(false));
    // 4. Mutations from a NEW member that is not the coordinator.
    let other = new
        .iter()
        .find(|n| *n != bystander && **n != target)
        .cloned()
        .unwrap();
    for (name, operation) in [
        (
            "bridge_retire_old_custody_from_non_initiator_new_member",
            retire_operation(data),
        ),
        (
            "bridge_release_from_non_initiator_new_member",
            release_operation(data),
        ),
    ] {
        let error = raw(
            &all_clients[index(bystander)],
            &other,
            &foreign(operation),
            name,
            ledger,
        );
        assert!(error.contains("not an admitted initiator"), "{error}");
    }
    assert!(controls[index(&other)]
        .test_constraint_close_custody(selected)
        .is_ok());
    assert_eq!(
        controls[donor]
            .test_remote_export_custody_retired(selected)
            .unwrap(),
        Some(false)
    );
    // 5. Custody retirement on every NEW member; repeatable.
    for member in new {
        for _ in 0..2 {
            let frame = exchange(
                &clients[member],
                member,
                data,
                retire_operation(data),
                ledger,
            )
            .unwrap();
            let outcome = frame.outcome();
            assert!(outcome.complete);
            assert_eq!(outcome.old_custody_retired, Some(true));
            assert_eq!(
                outcome.activation_sha256.as_ref(),
                Some(&activations[member])
            );
        }
        let after = evidence_of!(member).unwrap();
        assert_eq!(after["old_custody_retired"], true);
        // Retirement ends OLD memory custody only.
        assert_eq!(after["preparation_custody_retained"], true);
        assert_eq!(after["release_confirmed"], false);
        if *member != target {
            assert!(controls[index(member)]
                .test_constraint_close_custody(selected)
                .is_err());
        }
    }
    assert_eq!(
        controls[donor]
            .test_remote_export_custody_retired(selected)
            .unwrap(),
        Some(true)
    );
    // 6. The target releases first. Its release happens, then the second
    // window does not confirm an unchanged member set: fail closed, report
    // nothing, and the next call continues the SAME dropped owner.
    test_arm_bridge_second_window_fault(
        &target,
        data.checksum_sha256(),
        NativeBridgeSecondWindowFault::ChangedIdentity,
    );
    let frame = release_with_injected_second_window(&clients[&target], &target, data, ledger);
    assert!(!frame.outcome().complete);
    assert_eq!(frame.outcome().stage, StepStage::BridgeRelease);
    assert!(frame.outcome().released.is_none());
    let unconfirmed = evidence_of!(&target).unwrap();
    assert_eq!(unconfirmed["release_pending"], true);
    assert_eq!(unconfirmed["release_confirmed"], false);
    assert_eq!(unconfirmed["preparation_custody_retained"], false);
    // A release its own second window did not confirm is not attested to
    // any peer: durably open, reported NOT released, no writer audit.
    let attested = observe(&target, ledger);
    assert_eq!(attested.released, Some(false));
    assert!(attested.released_generation.is_none());
    assert_eq!(
        attested.activation_sha256.as_ref(),
        Some(&activations[&target])
    );
    let audit = exchange(
        &clients[&target],
        &target,
        data,
        observe_operation(data, PhaseKind::WriterAudit),
        ledger,
    )
    .unwrap();
    assert_eq!(audit.outcome().released, Some(false));
    assert!(audit.reply().writer_audit.is_none());
    let mut generations = BTreeMap::new();
    for member in std::iter::once(&target).chain(survivors.iter()) {
        let started = Instant::now();
        if generations.len() + 1 == new.len() {
            // The LAST member's release happens and its second window does
            // not confirm. Every other member is released and confirmed, yet
            // another member's writer policy window does not count this one
            // as released until its own retry confirmed.
            test_arm_bridge_second_window_fault(
                member,
                data.checksum_sha256(),
                NativeBridgeSecondWindowFault::ChangedIdentity,
            );
            let frame = release_with_injected_second_window(&clients[member], member, data, ledger);
            assert!(!frame.outcome().complete);
            let unconfirmed = evidence_of!(member).unwrap();
            assert_eq!(unconfirmed["release_pending"], true);
            assert_eq!(unconfirmed["release_confirmed"], false);
            assert_eq!(unconfirmed["preparation_custody_retained"], false);
            let attested = observe(member, ledger);
            assert_eq!(attested.released, Some(false));
            assert!(attested.released_generation.is_none());
            let earlier = survivors.iter().find(|n| *n != member).unwrap();
            assert!(generations.contains_key(earlier));
            let error = raw(
                &clients[earlier],
                earlier,
                &foreign(writer_policy_operation(data)),
                "bridge_writer_policy_while_a_release_is_unconfirmed",
                ledger,
            );
            assert!(error.contains("Frozen or unarmed"), "{error}");
            assert_eq!(
                controls[index(earlier)]
                    .test_initial_bridge_writer_policy(selected)
                    .unwrap()["policy_confirmed"],
                false
            );
            ledger.record(
                serde_json::json!({"operation":"unconfirmed_release_is_not_attested",
                "member":member,"observer":earlier,"writer_policy_refused":true}),
            );
        }
        let frame = release(&clients[member], member, data, ledger);
        let outcome = frame.outcome().clone();
        assert_eq!(outcome.released, Some(true));
        assert_eq!(
            outcome.activation_sha256.as_ref(),
            Some(&activations[member])
        );
        assert_eq!(
            outcome.bridge_receipt_sha256.as_ref(),
            Some(&bridges[member])
        );
        let generation = outcome.released_generation.unwrap();
        let after = evidence_of!(member).unwrap();
        assert_eq!(after["release_pending"], false);
        assert_eq!(after["release_confirmed"], true);
        assert_eq!(after["released_generation"], serde_json::json!(generation));
        assert_eq!(after["preparation_custody_retained"], false);
        // The member's own fresh observation agrees.
        let observed = observe(member, ledger);
        assert_eq!(observed.released, Some(true));
        assert_eq!(observed.released_generation, Some(generation));
        assert_eq!(observed.writer_identity_sha256, identities[member]);
        // An identical retry returns the SAME outcome and releases nothing.
        let again = release(&clients[member], member, data, ledger);
        assert_eq!(again.outcome(), &outcome);
        // Members released later are still Frozen at this point.
        for later in new
            .iter()
            .filter(|n| !generations.contains_key(*n) && *n != member)
        {
            assert_eq!(observe(later, ledger).released, Some(false));
        }
        // The activation record needs EVERY member released: the
        // coordinator's own member first, then every other one.
        if generations.len() + 1 < new.len() {
            let error = controls[0]
                .certify_remote_joint_activation(data, &budget(5000))
                .err()
                .expect("no activation certificate while a member is still Frozen")
                .to_string();
            assert!(
                error.contains("holds no confirmed release")
                    || error.contains("still has an actual Frozen or unarmed owner"),
                "{error}"
            );
            // The writer policy needs EVERY member released as well: the
            // step-route form of the in-process early-policy refusal.
            if *member == target {
                // The target's step only records the command; its host
                // thread runs it, fails closed and retains the failure.
                let frame = exchange(
                    &clients[&target],
                    &target,
                    data,
                    writer_policy_operation(data),
                    ledger,
                )
                .unwrap();
                assert!(!frame.outcome().complete);
                assert_eq!(frame.outcome().stage, StepStage::BridgeHostCommand);
                assert!(frame.outcome().host_command_error.is_none());
                let error = target_control
                    .advance_joint_bridge_host_commands(&budget(5000))
                    .err()
                    .expect("an actual Frozen member cannot count as released")
                    .to_string();
                assert!(error.contains("Frozen or unarmed"), "{error}");
                assert!(!factory.database.read().commit_admission_ready());
                assert!(target_control
                    .test_registered_first_policy_evidence()
                    .is_err());
            } else {
                let error = raw(
                    &clients[member],
                    member,
                    &foreign(writer_policy_operation(data)),
                    "bridge_writer_policy_while_a_member_is_frozen",
                    ledger,
                );
                assert!(error.contains("Frozen or unarmed"), "{error}");
                let frozen = new
                    .iter()
                    .find(|n| !generations.contains_key(*n) && *n != member)
                    .unwrap();
                let error = raw(
                    &clients[frozen],
                    frozen,
                    &foreign(writer_policy_operation(data)),
                    "bridge_writer_policy_before_own_release",
                    ledger,
                );
                assert!(error.contains("holds no confirmed release"), "{error}");
                assert_eq!(
                    controls[index(member)]
                        .test_initial_bridge_writer_policy(selected)
                        .unwrap()["policy_confirmed"],
                    false
                );
            }
        }
        ledger.record(serde_json::json!({"operation":"member_released_own_freeze",
            "member":member,"released_generation":generation,
            "elapsed_ms":started.elapsed().as_millis() as u64,"identical_retry":true}));
        generations.insert(member.clone(), generation);
    }
    assert_eq!(generations.len(), new.len());
    for member in new {
        let observed = observe(member, ledger);
        assert_eq!(observed.released_generation, Some(generations[member]));
        assert_eq!(
            observed.activation_sha256.as_ref(),
            Some(&activations[member])
        );
    }
    // 6a. Refusals before any writer policy exists.
    let policy = |member: &ClusterNodeId, ledger: &mut Ledger<'_>| {
        exchange(
            &clients[member],
            member,
            data,
            writer_policy_operation(data),
            ledger,
        )
        .unwrap()
    };
    for (name, recipient, operation) in [
        (
            "bridge_writer_policy_from_non_initiator_new_member",
            &other,
            writer_policy_operation(data),
        ),
        (
            "target_writer_policy_from_non_initiator_new_member",
            &target,
            writer_policy_operation(data),
        ),
        (
            "target_serve_from_non_initiator_new_member",
            &target,
            target_serve_operation(data),
        ),
    ] {
        let error = raw(
            &all_clients[index(bystander)],
            recipient,
            &foreign(operation),
            name,
            ledger,
        );
        assert!(error.contains("not an admitted initiator"), "{error}");
    }
    let error = raw(
        &clients[&target],
        &target,
        &foreign(target_serve_operation(data)),
        "target_serve_before_writer_policy",
        ledger,
    );
    assert!(
        error.contains("holds no confirmed writer policy"),
        "{error}"
    );
    let error = raw(
        &clients[&other],
        &other,
        &foreign(target_serve_operation(data)),
        "target_serve_sent_to_a_survivor",
        ledger,
    );
    assert!(
        error.contains("requires the original Registered target"),
        "{error}"
    );
    // 6b. The WRITER AUDIT observation carries the member's own audit of the
    // very observation behind its frame; a RELEASE observation carries none.
    let audit_of = |member: &ClusterNodeId, ledger: &mut Ledger<'_>| {
        let frame = exchange(
            &clients[member],
            member,
            data,
            observe_operation(data, PhaseKind::WriterAudit),
            ledger,
        )
        .unwrap();
        let audit = frame
            .reply()
            .writer_audit
            .clone()
            .expect("a released member carries its own audit");
        assert_eq!(
            audit["evidence"]["context_id"],
            serde_json::json!(frame.metadata_anchor().2)
        );
        assert_eq!(
            audit["request"]["requester_node_id"],
            serde_json::json!(member)
        );
        assert_eq!(
            frame.outcome().released_generation,
            Some(generations[member])
        );
        audit
    };
    assert!(exchange(
        &clients[bystander],
        bystander,
        data,
        observe_operation(data, PhaseKind::Release),
        ledger,
    )
    .unwrap()
    .reply()
    .writer_audit
    .is_none());
    // An audit of ANOTHER member than the authenticated peer, then the
    // peer's own audit of ANOTHER observation than the frame's: the
    // collecting member refuses both before any durable write.
    let foreign_audit = audit_of(&other, ledger);
    let stale_audit = audit_of(bystander, ledger);
    for (name, substitute, expected) in [
        (
            "bridge_writer_policy_audit_of_another_member",
            foreign_audit,
            "all-released/post-MQ audit changed",
        ),
        (
            "bridge_writer_policy_audit_anchor_differs_from_frame",
            stale_audit,
            "differs from the anchor of its frame",
        ),
    ] {
        crate::distribution_native_host::provisional_listener::registration::test_arm_writer_audit_substitute(
            bystander,
            &activations[bystander],
            substitute,
        );
        let error = raw(
            &clients[&other],
            &other,
            &foreign(writer_policy_operation(data)),
            name,
            ledger,
        );
        assert!(error.contains(expected), "{error}");
        let state = controls[index(&other)]
            .test_initial_bridge_writer_policy(selected)
            .unwrap();
        assert_eq!(state["policy_confirmed"], false, "{state}");
        assert_eq!(state["policy_publication_retained"], false, "{state}");
    }
    // 6c. Every survivor publishes its own Serving policy. On the first one
    // the durable policy exists and its second window then reports a changed
    // member: fail closed, report nothing, the next call reconciles it.
    test_arm_bridge_second_window_fault(
        &other,
        data.checksum_sha256(),
        NativeBridgeSecondWindowFault::ChangedIdentity,
    );
    let frame = policy(&other, ledger);
    assert!(!frame.outcome().complete);
    assert_eq!(frame.outcome().stage, StepStage::BridgeWriterPolicy);
    assert!(frame.outcome().writer_policy_installed.is_none());
    let state = controls[index(&other)]
        .test_initial_bridge_writer_policy(selected)
        .unwrap();
    assert_eq!(state["policy_pending"], true, "{state}");
    assert_eq!(state["policy_confirmed"], false, "{state}");
    assert_eq!(state["policy_publication_retained"], true, "{state}");
    let writer_policy = |member: &ClusterNodeId, ledger: &mut Ledger<'_>| {
        for _ in 0..4 {
            let frame = policy(member, ledger);
            if frame.outcome().complete {
                return frame;
            }
            assert_eq!(frame.outcome().stage, StepStage::BridgeWriterPolicy);
        }
        panic!("member {member} did not confirm its writer policy in four bounded steps");
    };
    for member in &survivors {
        let started = Instant::now();
        let outcome = writer_policy(member, ledger).outcome().clone();
        assert_eq!(outcome.writer_policy_installed, Some(true));
        assert!(outcome.target_recovered_ranges.is_none());
        assert_eq!(outcome.released_generation, Some(generations[member]));
        assert_eq!(
            outcome.activation_sha256.as_ref(),
            Some(&activations[member])
        );
        let state = controls[index(member)]
            .test_initial_bridge_writer_policy(selected)
            .unwrap();
        assert_eq!(state["policy_pending"], false, "{state}");
        assert_eq!(state["policy_confirmed"], true, "{state}");
        assert_eq!(state["policy_publication_retained"], false, "{state}");
        // An identical retry returns the SAME outcome and writes nothing.
        assert_eq!(writer_policy(member, ledger).outcome(), &outcome);
        // No survivor's policy installs a writer on the target.
        assert!(!factory.database.read().commit_admission_ready());
        ledger.record(
            serde_json::json!({"operation":"survivor_published_own_writer_policy",
            "member":member,"elapsed_ms":started.elapsed().as_millis() as u64,
            "identical_retry":true}),
        );
    }
    // 6d. The target. Its step records the command for its host thread and
    // reports what the early attempt retained; the command is armed again.
    let frame = policy(&target, ledger);
    assert!(!frame.outcome().complete);
    assert_eq!(frame.outcome().stage, StepStage::BridgeHostCommand);
    assert!(
        frame
            .outcome()
            .host_command_error
            .as_deref()
            .is_some_and(|text| text.contains("Frozen or unarmed")),
        "{:?}",
        frame.outcome()
    );
    // While a receiver-driven install step holds the shared custody the host
    // cannot become the DATA owner: retained, reported, retryable.
    let in_flight = target_control
        .test_hold_registered_install_step_in_flight()
        .unwrap();
    let error = target_control
        .advance_joint_bridge_host_commands(&budget(5000))
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("install step in flight; retry the DATA owner transition"),
        "{error}"
    );
    drop(in_flight);
    assert!(!factory.database.read().commit_admission_ready());
    let frame = policy(&target, ledger);
    assert_eq!(frame.outcome().stage, StepStage::BridgeHostCommand);
    assert!(
        frame
            .outcome()
            .host_command_error
            .as_deref()
            .is_some_and(|text| text.contains("install step in flight")),
        "{:?}",
        frame.outcome()
    );
    // The call the owning process loop makes.
    let started = Instant::now();
    assert!(target_control
        .advance_joint_bridge_host_commands(&budget(5000))
        .unwrap());
    assert!(factory.database.read().commit_admission_ready());
    assert_eq!(
        target_control
            .test_registered_first_policy_evidence()
            .unwrap()["stage"],
        "Installed"
    );
    assert!(!target_control
        .advance_joint_bridge_host_commands(&budget(5000))
        .unwrap());
    // The coordinator reads the retained outcome on the rebound socket.
    let target_policy = policy(&target, ledger).outcome().clone();
    assert!(target_policy.complete);
    assert_eq!(target_policy.writer_policy_installed, Some(true));
    assert!(target_policy.target_recovered_ranges.is_none());
    assert_eq!(
        target_policy.released_generation,
        Some(generations[&target])
    );
    assert_eq!(policy(&target, ledger).outcome(), &target_policy);
    ledger.record(
        serde_json::json!({"operation":"target_host_thread_installed_first_writer_policy",
        "elapsed_ms":started.elapsed().as_millis() as u64,
        "host_commands":target_control.test_registered_bridge_host_commands().unwrap(),
        "outcome_read_on_rebound_assigned_closed_socket":true}),
    );
    // 6e. Target serve, and what the in-process driver asserts at its end.
    let serve = |ledger: &mut Ledger<'_>| {
        exchange(
            &clients[&target],
            &target,
            data,
            target_serve_operation(data),
            ledger,
        )
        .unwrap()
        .outcome()
        .clone()
    };
    let mut served = None;
    super::data_tests::exercise_with_serve(
        "NativeBridgeStepRelease",
        data.activation_range().leader != target,
        target_control,
        controls,
        original_gateway,
        services,
        current,
        data,
        acknowledged,
        output,
        &mut |control| {
            let pending = serve(ledger);
            assert!(!pending.complete);
            assert_eq!(pending.stage, StepStage::BridgeHostCommand);
            assert!(pending.host_command_error.is_none());
            // One host command at a time: while this one is pending even a
            // replay of the completed writer policy is refused.
            let error = raw(
                &clients[&target],
                &target,
                &foreign(writer_policy_operation(data)),
                "target_writer_policy_replay_while_serve_is_pending",
                ledger,
            );
            assert!(
                error.contains("another command of this member is pending"),
                "{error}"
            );
            assert!(control
                .advance_joint_bridge_host_commands(&budget(5000))
                .unwrap());
            // The socket is now the ordinary DATA listener on the same
            // address; the same original receiver answers the repeated step.
            let outcome = serve(ledger);
            assert!(outcome.complete);
            assert_eq!(outcome.writer_policy_installed, Some(true));
            assert!(outcome.target_recovered_ranges.is_some());
            assert_eq!(serve(ledger), outcome);
            assert_eq!(policy(&target, ledger).outcome(), &target_policy);
            assert!(!control
                .advance_joint_bridge_host_commands(&budget(5000))
                .unwrap());
            served = Some(outcome);
        },
    );
    let served = served.unwrap();
    eprintln!(
        "NATIVE_BRIDGE_TARGET_SERVED activation_leader={} target_recovered_ranges={:?}",
        data.activation_range().leader,
        served.target_recovered_ranges
    );
    assert!(factory.database.read().commit_admission_ready());
    let selected_record = acknowledged[0]["record_id"].as_str().unwrap();
    let actual_selected = factory
        .database
        .read()
        .get(crate::CLUSTER_EVENTS_COLLECTION, selected_record)
        .unwrap();
    assert_eq!(
        serde_json::to_value(actual_selected.as_ref().unwrap()).unwrap(),
        acknowledged[0]["actual_full_record"]
    );
    ledger.record(
        serde_json::json!({"operation":"target_serves_after_step_driven_move",
        "target_recovered_ranges":served.target_recovered_ranges,
        "activation_leader":data.activation_range().leader,
        "host_commands":target_control.test_registered_bridge_host_commands().unwrap(),
        "original_client_acks_strong_read_and_new_append_acknowledged":true}),
    );
    // 7. The coordinator (the metadata leader; in this fixture it holds no
    // replica of the moved range, so it is outside the new set) observes
    // the all-released quorum over its own transport. Its digest is the
    // in-process function of the same durable per-member facts.
    assert!(!new.contains(&node(0)));
    let members = new
        .iter()
        .map(|member| {
            (
                member.clone(),
                data.new_members()[member].incarnation,
                bridges[member].clone(),
                activations[member].clone(),
            )
        })
        .collect::<Vec<_>>();
    let expected = hex::encode(<sha2::Sha256 as sha2::Digest>::digest(
        serde_json::to_vec(&(
            "bicdb-native-joint-activated-quorum-v1",
            data.checksum_sha256(),
            data.promise().relocation_id,
            data.activation_range().id,
            data.activation_range().epoch,
            &members,
        ))
        .unwrap(),
    ));
    // 8. The existing metadata stage commits the activation record from it.
    let relocation = data.promise().relocation_id;
    let stage_of = || {
        let committed = metadata[0].lock().committed_topology().clone();
        let record = committed.relocations[&relocation]
            .native_joint_handoff_v1
            .clone()
            .unwrap();
        (
            record.stage(),
            record.activated_quorum_sha256().map(str::to_owned),
        )
    };
    assert_eq!(
        stage_of(),
        (
            crate::distribution::NativeJointHandoffStageV1::AwaitingActivation,
            None
        )
    );
    // The outside coordinator must yield to an already admitted append on
    // the target, even before that append has written a Pending record.
    let gate = factory.database.read().range_mutation_gate();
    let mutation = gate.try_enter(selected).unwrap();
    let refused = exchange(
        &all_clients[0],
        &target,
        data,
        observe_operation(data, PhaseKind::Release),
        ledger,
    );
    let error = refused.err().expect("active mutation must refuse RELEASE");
    assert!(
        error
            .to_string()
            .contains("released joint observation is busy"),
        "{error}"
    );
    // A retained TargetServe reply can use its remaining budget to drain the
    // existing mutation. It must still prove the release after the real
    // preexisting permit has been dropped.
    std::thread::scope(|scope| {
        let replay_budget = budget(5000);
        let deadline = replay_budget.deadline().unwrap();
        let replay = scope.spawn(|| {
            exchange_with_parent(
                &all_clients[0],
                &target,
                data,
                target_serve_operation(data),
                ledger,
                replay_budget,
            )
        });
        loop {
            match gate.try_enter_native_origin(selected) {
                Ok(newcomer) => drop(newcomer),
                Err(error) => {
                    assert!(
                        error
                            .to_string()
                            .contains("native origin must yield to a live release observation"),
                        "{error}"
                    );
                    break;
                }
            }
            assert!(
                Instant::now() < deadline && !replay.is_finished(),
                "retained TargetServe did not reserve an observation turn"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            !replay.is_finished(),
            "an active mutation cannot certify release"
        );
        drop(mutation);
        let outcome = replay.join().unwrap().unwrap();
        assert_eq!(outcome.outcome(), &served);
    });
    let observed = exchange(
        &all_clients[0],
        &target,
        data,
        observe_operation(data, PhaseKind::Release),
        ledger,
    )
    .unwrap();
    assert_eq!(observed.outcome().released, Some(true));
    assert_eq!(
        observed.outcome().released_generation,
        Some(generations[&target])
    );
    assert_eq!(
        observed.outcome().activation_sha256.as_ref(),
        Some(&activations[&target])
    );
    let planning = |parent: &CancellationToken| {
        let (fresh, business) = own(&all_clients[0], parent);
        let snapshot = crate::ClusterBootstrapSnapshot {
            topology: fresh.committed_topology(business).unwrap().clone(),
            config_template: template.clone(),
            metadata_leader_id: Some(node(0)),
        };
        let root = tempfile::tempdir().unwrap();
        let config = crate::provision_cluster_member_directory(
            root.path(),
            &snapshot,
            &node(0),
            template.transport.clone(),
            true,
        )
        .unwrap();
        let view = crate::DistributionStore::open(root.path(), config, true)
            .unwrap()
            .fork_ephemeral();
        (view, fresh, business, root)
    };
    let record = || {
        let parent = budget(5000);
        let (mut view, fresh, business, _root) = planning(&parent);
        // The proof is a live bounded window: observe it right before use.
        let certificate = controls[0]
            .certify_remote_joint_activation(data, &parent)
            .unwrap();
        assert_eq!(certificate.checksum_sha256(), expected);
        assert!(certificate.data() == data);
        let changed = view
            .record_native_joint_activation(&certificate, &fresh, business, &node(0), 204)
            .unwrap();
        if changed {
            commit_candidate(
                controls,
                metadata,
                all_clients,
                view.topology().clone(),
                &parent,
            );
        }
        changed
    };
    // The retired source refuses to retire before the activation record is
    // committed in ITS OWN metadata.
    assert!(!new.contains(outsider));
    let error = raw(
        &all_clients[0],
        outsider,
        &foreign(source_retire_operation(data)),
        "source_retire_before_activation_record",
        ledger,
    );
    assert!(
        error.contains("differs from the decision committed in own metadata"),
        "{error}"
    );
    assert!(record());
    assert_eq!(
        stage_of(),
        (
            crate::distribution::NativeJointHandoffStageV1::AwaitingCleanup,
            Some(expected.clone())
        )
    );
    // A second, distinct observation of the same completed Open yields the
    // SAME record: nothing more is committed.
    assert!(!record());
    ledger.record(
        serde_json::json!({"operation":"remote_activation_record_committed",
        "activated_quorum_sha256":expected,"members":members,
        "stage":"AwaitingCleanup","second_certificate_commits_nothing":true}),
    );
    // A released member of the new set observing the same quorum through
    // its own member state plus the other members' frames computes the
    // SAME digest: observer kind does not enter the record.
    let member_observer = new.iter().find(|n| **n != target).cloned().unwrap();
    let by_member = controls[index(&member_observer)]
        .certify_remote_joint_activation(data, &budget(5000))
        .unwrap();
    assert_eq!(by_member.checksum_sha256(), expected);
    drop(by_member);
    // 9. The retired source records its own retirement by one step RPC.
    // Refused from a non-initiator and on a member of the final membership.
    let error = raw(
        &all_clients[index(bystander)],
        outsider,
        &foreign(source_retire_operation(data)),
        "source_retire_from_non_initiator_new_member",
        ledger,
    );
    assert!(error.contains("not an admitted initiator"), "{error}");
    let error = raw(
        &clients[bystander],
        bystander,
        &foreign(source_retire_operation(data)),
        "source_retire_sent_to_a_final_member",
        ledger,
    );
    assert!(
        error.contains("differs from the decision committed in own metadata"),
        "{error}"
    );
    let retire_source = |parent: &CancellationToken, ledger: &mut Ledger<'_>| {
        let business = Uuid::now_v7();
        let observed = all_clients[0]
            .acquire_host_metadata_observation(&node(0), business, Duration::from_secs(5), parent)
            .unwrap();
        let request = NativeJointHandoffStepRequestV1::from_decision(
            data,
            source_retire_operation(data),
            business,
            5000,
        )
        .unwrap();
        let frame = all_clients[0]
            .request_native_joint_source_retire(outsider, data, &request, &observed, parent)
            .unwrap();
        ledger.record(
            serde_json::json!({"operation":"native_joint_source_retire_step",
            "request":request,"recipient":outsider,"actual_initiator":node(0),
            "outcome":frame.outcome(),"reply_is_checksummed_DATA_not_authority":true}),
        );
        assert_eq!(frame.actual_peer(), outsider);
        assert_eq!(
            frame.actual_peer_incarnation(),
            data.old_members()[outsider].incarnation
        );
        frame
    };
    let parent = budget(5000);
    let (mut view, fresh, business, _root) = planning(&parent);
    let frame = retire_source(&parent, ledger);
    let reported = frame.outcome().source_retirement.clone().unwrap();
    assert_eq!(&reported.node_id, outsider);
    assert_eq!(reported.activated_quorum_sha256, expected);
    assert_eq!(reported.decision_sha256, data.checksum_sha256());
    let certificate =
        crate::distribution_data::NativeRemoteJointSourceRetirementCertificate::from_frame(
            data, frame,
        )
        .unwrap();
    assert!(view
        .complete_native_joint_source_retirement(&certificate, &fresh, business, &node(0), 205)
        .unwrap());
    commit_candidate(
        controls,
        metadata,
        all_clients,
        view.topology().clone(),
        &parent,
    );
    let committed = metadata[0].lock().committed_topology().clone();
    let plan = &committed.relocations[&relocation];
    assert_eq!(plan.phase, crate::distribution::RelocationPhase::Completed);
    let cleaned = plan.native_joint_handoff_v1.as_ref().unwrap();
    assert_eq!(
        cleaned.stage(),
        crate::distribution::NativeJointHandoffStageV1::Cleaned
    );
    // The source's own store holds exactly the record it reported.
    let parent = budget(5000);
    let (source_own, source_business) = own(&all_clients[index(outsider)], &parent);
    let held = crate::ClusterDataNodeService::retire_actual_native_joint_source(
        &services[index(outsider)],
        &source_own,
        source_business,
        selected,
        &parent,
    )
    .unwrap();
    assert_eq!(held.checksum_sha256(), reported.checksum_sha256);
    // A repeated step reports the SAME record and completes nothing more.
    let (mut view, fresh, business, _root) = planning(&parent);
    let again = retire_source(&parent, ledger);
    assert_eq!(again.outcome().source_retirement.as_ref(), Some(&reported));
    let certificate =
        crate::distribution_data::NativeRemoteJointSourceRetirementCertificate::from_frame(
            data, again,
        )
        .unwrap();
    assert!(!view
        .complete_native_joint_source_retirement(&certificate, &fresh, business, &node(0), 206)
        .unwrap());
    ledger.record(
        serde_json::json!({"operation":"relocation_completed_from_remote_frames",
        "retired_source":outsider,"source_retirement_sha256":reported.checksum_sha256,
        "phase":"Completed","stage":"Cleaned","repeated_step_same_record":true}),
    );

    assert_eq!(data.activation_range().leader, target);
    let predecessor = factory
        .database
        .read()
        .current_native_range_source_lineage(selected)
        .unwrap()
        .range_index();
    let failed_key = super::data_tests::new_key(&committed, selected, "joint-no-effect");
    for member in &survivors {
        services[index(member)]
            .lock()
            .test_refuse_native_prepare_after_start(true);
    }
    let failed = original_gateway.append("items", &failed_key, serde_json::json!({"failed":true}));
    for member in &survivors {
        services[index(member)]
            .lock()
            .test_refuse_native_prepare_after_start(false);
    }
    assert!(
        failed.is_err(),
        "the append unexpectedly acknowledged: {failed:?}"
    );
    let abort_index = predecessor + 1;
    {
        let db = factory.database.read();
        let prefix = db.native_range_prefix_observation(selected).unwrap();
        assert_eq!(prefix.native_applied_index, Some(predecessor));
        assert_eq!(prefix.pending_command_index, None);
        let slot = db
            .native_abort_slot_inventory()
            .unwrap()
            .into_iter()
            .find(|slot| slot.command.range_id == selected && slot.command.index == abort_index)
            .expect("the failed Prepare left its protected writer slot");
        assert!(!slot.ever_commit);
        assert!(slot.no_effect_sha256.is_some());
    }

    let process = budget(60_000);
    target_control.retain_data_process(&process).unwrap();
    target_control
        .refresh_joined_data_registry(&budget(5000))
        .unwrap();
    assert!(target_control.test_joined_hot_worker_started());
    let abort_budget = process.child_with_deadline(Instant::now() + Duration::from_secs(30));
    loop {
        let advanced = factory.database.try_read().is_some_and(|db| {
            db.native_range_prefix_observation(selected)
                .is_ok_and(|prefix| {
                    prefix.native_applied_index == Some(abort_index)
                        && prefix.pending_command_index.is_none()
                })
        });
        if advanced {
            break;
        }
        assert!(
            abort_budget.check().is_ok(),
            "joint NoData recovery did not resolve its native slot: {:?}",
            target_control.joined_data_status()
        );
        std::thread::sleep(Duration::from_millis(25));
    }
    let prior_key = acknowledged[0]["key"].as_str().unwrap();
    loop {
        match original_gateway.get_strong("items", prior_key) {
            Ok(value) => {
                assert_eq!(
                    serde_json::to_value(value).unwrap(),
                    acknowledged[0]["value"]
                );
                break;
            }
            Err(error) => assert!(
                abort_budget.check().is_ok(),
                "joint NoData recovery did not restore Strong service: {error}, {:?}",
                target_control.joined_data_status()
            ),
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert_eq!(
        original_gateway.get_strong("items", &failed_key).unwrap(),
        None
    );
    let fresh_key = super::data_tests::new_key(&committed, selected, "joint-no-effect-next-ack");
    let payload = serde_json::json!({"after_joint_no_data":true});
    assert!(original_gateway
        .append("items", &fresh_key, payload.clone())
        .unwrap());
    assert_eq!(
        original_gateway.get_strong("items", &fresh_key).unwrap(),
        Some(payload)
    );

    let pending_key = super::data_tests::new_key(&committed, selected, "joint-post-wal");
    let pending_id = crate::cluster_event_record_id("items", &pending_key).unwrap();
    let pending_payload = serde_json::json!({"committed_before_native_receipt": true});
    let held = target_control
        .test_hold_joined_hot_controller(&budget(1000))
        .unwrap();
    let pending_index = {
        let db = factory.database.read();
        let before = db.native_range_prefix_observation(selected).unwrap();
        let mut transaction = db.begin_transaction().unwrap();
        transaction
            .insert(
                crate::CLUSTER_EVENTS_COLLECTION,
                crate::Record::new(pending_id).with_metadata(pending_payload.clone()),
            )
            .unwrap();
        BicDb::test_reject_next_native_after_local_wal();
        let error = transaction.commit().unwrap_err();
        assert!(
            error.to_string().contains("post-WAL/pre-native-prefix"),
            "{error}"
        );
        let failed = db.native_range_prefix_observation(selected).unwrap();
        assert_eq!(failed.native_applied_index, before.native_applied_index);
        assert_eq!(failed.materialized_pending_index, None);
        let index = failed
            .pending_command_index
            .expect("the committed command left an actual Pending");
        assert_eq!(
            Some(index),
            before.native_applied_index.map(|index| index + 1)
        );
        index
    };
    drop(held);
    let forward_budget = process.child_with_deadline(Instant::now() + Duration::from_secs(30));
    loop {
        let advanced = factory.database.try_read().is_some_and(|db| {
            db.native_range_prefix_observation(selected)
                .is_ok_and(|prefix| {
                    prefix.native_applied_index == Some(pending_index)
                        && prefix.pending_command_index.is_none()
                })
        });
        if advanced {
            break;
        }
        assert!(
            forward_budget.check().is_ok(),
            "joint forward recovery did not materialize the original command: {:?}",
            target_control.joined_data_status()
        );
        std::thread::sleep(Duration::from_millis(25));
    }
    loop {
        match original_gateway.get_strong("items", &pending_key) {
            Ok(value) => {
                assert_eq!(value, Some(pending_payload));
                break;
            }
            Err(error) => assert!(
                forward_budget.check().is_ok(),
                "joint forward recovery did not restore Strong service: {error}, {:?}",
                target_control.joined_data_status()
            ),
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    process.cancel();
}
