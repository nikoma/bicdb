//! Qualified-purpose successor of the preserved EXPECTED-RED b277 baseline.
//! A real completed handoff and NEW Prepare-only slot must recover all the way
//! through canonical Abort3, NEW completion/release, real ACK4 and StrongR4.
use super::*;
use crate::distribution_range_recovery::{
    NativeAbortRequest, NativeCompletionRequest, NativeReadyRequest, RecoveryFenceQuorumRound,
};
use std::collections::BTreeSet;

#[test]
fn native_post_joint_actual_new_domain_prepare_only_recovers_then_ack4_and_strong() {
    assert_eq!(
        run_complete_joint_with_continuation(0, JointFullContinuation::PostJointNoDataRecovery),
        JointTestOutcome::FullHandoffThenPostJointNoDataAck4Strong,
        "an earlier handoff/adversarial result cannot qualify post-joint recovery"
    );
}
fn token() -> CancellationToken {
    CancellationToken::uncancelable().child_with_deadline(Instant::now() + Duration::from_secs(5))
}
/// Only expiry of the caller's own bounded request is an uncertain outcome
/// that a fresh request may retry; every protocol refusal stays terminal.
fn caller_budget_expired(error: &crate::BicDbError) -> bool {
    let message = error.to_string();
    matches!(error, crate::BicDbError::QueryTimedOut)
        || message.contains("query timeout")
        || message.contains("deadline expired")
        || message.contains("timed out")
}
fn members(range: &crate::RangeDescriptor) -> BTreeSet<ClusterNodeId> {
    range
        .replicas
        .iter()
        .filter(|r| r.role == crate::RangeReplicaRole::Voter)
        .map(|r| r.node_id.clone())
        .collect()
}
pub(super) fn snapshot(
    fixture: &EnforcedNetwork,
    range: &crate::RangeDescriptor,
    id: &ClusterNodeId,
) -> serde_json::Value {
    let mut result = {
        let db = fixture.native.databases[id].read();
        let native = db.current_native_range_source_lineage(range.id).unwrap();
        let raw: serde_json::Value = serde_json::from_slice(
            &std::fs::read(
                db.data_path()
                    .join(crate::distribution_range_consensus::DEFAULT_RANGE_WRITE_LOG),
            )
            .unwrap(),
        )
        .unwrap();
        let key = range.id.get().to_string();
        serde_json::json!({
            "node":id,"r":native.range_index(),"h0":native.logical_genesis_sha256(),"h":native.logical_history_sha256(),
            "history_generation":native.history_generation(),"local_data_b":native.actual_local_visibility_sequence(),
            "uid":db.local_namespace_identity("items").unwrap(),"physical_range":native.base_range(),
            "effective_range":native.native_write_range().unwrap(),"effective_members":native.native_write_members().unwrap(),
            "slots":db.native_abort_slot_inventory().unwrap(),
            "handoff_promise":raw["catalog"]["handoff_promises"][&key],
            "joint":raw["catalog"]["native_joint_handoffs"][&key],
            "recovery_fence":raw["catalog"]["recovery_fences"][&key],
                "current_joint_recovery":raw["catalog"]["current_joint_recoveries"][&key],
            "raw_range_log":raw["catalog"]["ranges"][&key],
        })
    };
    // Release the actual DB borrow BEFORE taking this same service's latch.
    result["progress"] = serde_json::to_value(
        fixture.native.services[id]
            .lock()
            .range_write_progress(range.id),
    )
    .unwrap();
    result
}
pub(super) fn report(fixture: &EnforcedNetwork, name: &str, value: &serde_json::Value) {
    let envelope = serde_json::json!({"source_revision":std::env::var("BICDB_TEST_SOURCE_SHA").ok(),"test":std::thread::current().name(),"actual_data":value});
    crate::storage::write_atomic(
        &fixture.native.root.path().join(name),
        &serde_json::to_vec_pretty(&envelope).unwrap(),
        true,
    )
    .unwrap();
}
pub(super) fn require_inherited(
    fixture: &EnforcedNetwork,
    range: &crate::RangeDescriptor,
    before: &BTreeMap<ClusterNodeId, serde_json::Value>,
    ack1: &crate::Record,
    ack2: &crate::Record,
) {
    for (id, old) in before {
        let now = snapshot(fixture, range, id);
        assert_eq!(
            now["uid"], old["uid"],
            "{id}: target namespace identity must survive"
        );
        assert_eq!(
            now["history_generation"], old["history_generation"],
            "{id}: no history replacement"
        );
        assert_eq!(
            now["handoff_promise"], old["handoff_promise"],
            "{id}: permanent handoff refusal must survive"
        );
        for (field, original) in old["joint"]
            .as_object()
            .expect("actual protected joint state")
            .iter()
        {
            assert_eq!(
                &now["joint"][field], original,
                "{id}: original joint decision/activation field {field} must survive"
            );
        }
        let current_slots = now["slots"].as_array().unwrap();
        for original in old["slots"].as_array().unwrap() {
            assert!(
                current_slots.contains(original),
                "{id}: inherited protected Commit/slot audit changed: {original}"
            );
        }
        let db = fixture.native.databases[id].read();
        let generation: Uuid = serde_json::from_value(old["history_generation"].clone()).unwrap();
        let entry = db
            .read_native_history_entry(range.id, generation, old["r"].as_u64().unwrap())
            .unwrap();
        assert_eq!(
            entry.commitment_sha256,
            old["h"].as_str().unwrap(),
            "{id}: inherited native prefix commitment"
        );
        assert_eq!(
            db.get("items", &ack1.id).unwrap().as_deref(),
            Some(ack1),
            "{id}: original ACK1 payload"
        );
        if members(range).contains(id) {
            assert_eq!(
                db.get("items", &ack2.id).unwrap().as_deref(),
                Some(ack2),
                "{id}: real target-leader ACK2 payload"
            );
        }
    }
}
pub(super) fn diagnostic_cut(
    fixture: &EnforcedNetwork,
    range: &crate::RangeDescriptor,
    ack1: &crate::Record,
    ack2: &crate::Record,
    failed_key: &str,
) -> BTreeMap<ClusterNodeId, serde_json::Value> {
    fixture.native.databases.keys().map(|id| {
        let actual = {
            let database = fixture.native.databases[id].read();
            let path = database.data_path().join(crate::distribution_range_consensus::DEFAULT_RANGE_WRITE_LOG);
            let bytes = std::fs::read(path).unwrap();
            let raw: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            let key = range.id.get().to_string();
            let native = match database.current_native_range_source_lineage(range.id) {
                Ok(point) => serde_json::json!({
                    "r":point.range_index(),"h0":point.logical_genesis_sha256(),"h":point.logical_history_sha256(),
                    "local_data_b":point.actual_local_visibility_sequence(),"history_generation":point.history_generation(),
                    "physical_range":point.base_range(),"effective_range":point.native_write_range().unwrap(),
                    "effective_members":point.native_write_members().unwrap(),
                }),
                Err(error) => serde_json::json!({"actual_source_refusal":error.to_string()}),
            };
            serde_json::json!({
                "node":id,"database_open":database.incarnation_id().to_string(),
                "catalogue_sha256":hex::encode(<sha2::Sha256 as sha2::Digest>::digest(&bytes)),
                "native":native,"uid":database.local_namespace_identity("items").unwrap(),
                "slots":database.native_abort_slot_inventory().unwrap(),
                "recovery_fence":raw["catalog"]["recovery_fences"][&key],
                "current_joint_recovery":raw["catalog"]["current_joint_recoveries"][&key],
                "handoff_promise":raw["catalog"]["handoff_promises"][&key],
                "joint":raw["catalog"]["native_joint_handoffs"][&key],
                "raw_range_log":raw["catalog"]["ranges"][&key],
                "ACK1":database.get("items", &ack1.id).unwrap().as_deref(),
                "ACK2":database.get("items", &ack2.id).unwrap().as_deref(),
                "no_ACK3_key":failed_key,"no_ACK3_record":database.get("items",failed_key).unwrap().as_deref(),
            })
        };
        // No service latch is acquired while the actual DB read is retained.
        let progress = fixture.native.services[id].lock().range_write_progress(range.id);
        let mut actual = actual;
        actual["progress"] = serde_json::to_value(progress).unwrap();
        (id.clone(), actual)
    }).collect()
}

pub(super) fn fresh_new_scope(
    fixture: &EnforcedNetwork,
    range: &crate::RangeDescriptor,
    inherited: &BTreeMap<ClusterNodeId, serde_json::Value>,
    ack1: &crate::Record,
    ack2: &crate::Record,
    failed_key: &str,
) -> RecoveryFenceScope {
    // The existing same-voter helper hardcodes old0/1/2. This scope instead
    // derives EVERY actual NEW voter from the committed descriptor.
    let before_fences = diagnostic_cut(fixture, range, ack1, ack2, failed_key);
    let actor = fixture.clients[&range.leader].local_metadata_read_participant();
    let business = Uuid::now_v7();
    let challenge = Uuid::now_v7();
    let nonce = Uuid::now_v7();
    let parent = token();
    // Discovery yields request DATA from the ACTUAL protected native joint
    // domain. Only the independently gathered metadata role and each real
    // receiver's protected-domain producer can authorize the NEW refusal.
    let purpose = fixture.native.services[&range.leader]
        .lock()
        .observe_current_joint_recovery_purpose(range.id, &parent)
        .unwrap();
    let witness = fixture.providers[&range.leader]
        .witness_recovery_role(
            &actor,
            business,
            range.id,
            range.epoch,
            nonce,
            challenge,
            purpose.clone(),
            &parent,
        )
        .unwrap();
    let role = crate::distribution_range_recovery::RecoveryRoleAdmission::from_witness(
        witness,
        &actor,
        &range.leader,
        business,
        range.id,
        range.epoch,
        nonce,
        challenge,
        &purpose,
    )
    .unwrap();
    assert_eq!(
        role.member_credentials()
            .keys()
            .cloned()
            .collect::<BTreeSet<_>>(),
        members(range)
    );
    let authority_report = serde_json::json!({"context_id":role.context_id(),"term":role.metadata_term(),"read_index":role.metadata_read_index(),"range":role.current_range(),"members":role.member_credentials(),"nonce":nonce,"purpose":purpose});
    let mut round = RecoveryFenceQuorumRound::begin(role, &parent).unwrap();
    let scope = round.scope().clone();
    for survivor in [node("n1"), node("n2")] {
        assert!(
            before_fences[&survivor]["recovery_fence"].is_null(),
            "genuine old-close survivor did not fabricate a generic recovery scope"
        );
        assert!(!before_fences[&survivor]["handoff_promise"].is_null());
    }
    assert!(
        !before_fences[&range.leader]["recovery_fence"].is_null(),
        "actual image target keeps its original generic image/handoff recovery refusal"
    );
    assert!(
        before_fences[&range.leader]["handoff_promise"].is_null(),
        "target never pretends to be an OLD promise voter"
    );
    let mut replies = Vec::new();
    let mut observed_destinations = Vec::new();
    for destination in members(range) {
        let request = RecoveryEpochFenceRequest {
            scope: scope.clone(),
            budget_ms: 4000,
        };
        let rpc_started = Instant::now();
        let actual = fixture.clients[&range.leader].recovery_epoch_fence_observation(
            &destination,
            &request,
            &parent,
        );
        let actual = actual.map(Arc::new);
        eprintln!("ACTUAL_POST_JOINT_FENCE recipient={destination} purpose={:?} context={} error={:?} rpc_ms={} original_remaining_ms={}", scope.purpose, scope.metadata_context_id, actual.as_ref().err(), rpc_started.elapsed().as_millis(), parent.deadline().unwrap().saturating_duration_since(Instant::now()).as_millis());
        // Count the real challenged response immediately, before any fixture
        // export, native/row verification, idle wait or fsynced report. The
        // SAME original five-second token still bounds every record/finish.
        let recorded = match &actual {
            Ok(observation) => round.record(Arc::clone(observation)),
            Err(_) => Ok(()),
        };
        eprintln!("ACTUAL_POST_JOINT_FENCE_RECORD recipient={destination} error={:?} original_remaining_ms={}", recorded.as_ref().err(), parent.deadline().unwrap().saturating_duration_since(Instant::now()).as_millis());
        let reply = match &actual {
            Ok(observed) => serde_json::json!({
                "authenticated_peer":{"node":observed.authenticated_peer().node_id(),"incarnation":observed.authenticated_peer().member_incarnation(),"certificate_sha256":observed.authenticated_peer().certificate_sha256(),"plaintext_loopback":observed.authenticated_peer().plaintext_loopback()},"scope":observed.scope(),
                "actual_store_open_id":observed.store_open_id(),"actual_native_database_open":observed.native_database_incarnation(),
                "progress":observed.progress(),"native_observation":observed.native(),
            }),
            Err(error) => serde_json::json!({"error":error.to_string()}),
        };
        replies.push(serde_json::json!({"recipient":destination,"actual_request":request,"actual_response":reply}));
        if actual.is_err() || recorded.is_err() {
            // Partial failure still captures ALL genuine replies and exact
            // native/raw state before positive acceptance fails.
            let after_fences = diagnostic_cut(fixture, range, ack1, ack2, failed_key);
            report(
                fixture,
                "actual-post-joint-new-metadata-authority.json",
                &authority_report,
            );
            report(
                fixture,
                "actual-post-joint-before-new-fences.json",
                &serde_json::json!({
                    "scope":scope,"business_ACK_count":2,"snapshots":before_fences,
                    "election_precondition":"declared actual committed metadata leadership in same-open fixture; not automatic election qualification",
                }),
            );
            // Save exact partial-success state before assertions or the positive
            // acceptance failure. Earlier recipients' legitimate fences are NOT
            // rolled back or represented as a completed full NEW quorum.
            report(
                fixture,
                "actual-post-joint-new-fence-progress.json",
                &serde_json::json!({
                    "scope":scope,"replies_so_far":replies,"before":before_fences,"after":after_fences,
                    "business_ACK_count":2,"candidate_or_NoData_apply_reached":false,
                }),
            );
            if let Some(error) = actual.as_ref().err().or(recorded.as_ref().err()) {
                report(
                    fixture,
                    "actual-post-joint-new-fence-refusal.json",
                    &serde_json::json!({
                        "scenario":"FAILED_POST_JOINT_NEW_RECOVERY_FENCE",
                        "failing_recipient":destination,"exact_error":error.to_string(),
                        "actual_request":request,"fresh_scope":scope,"actual_responses":replies,
                        "before_partial_fences":before_fences,"after_partial_fences":after_fences,
                        "NoData_candidate_reached":false,"NoData_apply_reached":false,
                        "business_ACK_count":2,"no_ACK_for_index3":true,
                    }),
                );
                // Assertions precede the SAME positive acceptance failure; a safe
                // refusal is never counted as successful recovery/Abort/Ready.
                require_inherited(fixture, range, inherited, ack1, ack2);
                for (id, before) in &before_fences {
                    let after = &after_fences[id];
                    for field in [
                        "native",
                        "uid",
                        "slots",
                        "handoff_promise",
                        "joint",
                        "raw_range_log",
                        "ACK1",
                        "ACK2",
                        "no_ACK3_record",
                    ] {
                        assert_eq!(after[field],before[field],"{id}: fence refusal must preserve protected data/Commit/no-effect/ACK field {field}");
                    }
                }
                eprintln!("ACTUAL_POST_JOINT_FENCE_REFUSAL_AUDITED recipient={destination} exact_error={error} protected-prefix-and-ACKs-unchanged=true partial-fences-retained=true no-NoData-apply-claim=true");
            }
            actual.expect("post-joint NEW-domain actual recovery fence MUST succeed; audited refusal alone does not qualify recovery");
            recorded.expect("actual fence quorum must count genuine replies within the ORIGINAL five-second collector budget");
        }
        observed_destinations.push(destination);
    }
    let finished = round.finish();
    eprintln!(
        "ACTUAL_POST_JOINT_FENCE_FINISH error={:?} original_remaining_ms={}",
        finished.as_ref().err(),
        parent
            .deadline()
            .unwrap()
            .saturating_duration_since(Instant::now())
            .as_millis()
    );
    // Never allow late deferred verification to revive this quorum. Finish and
    // require_live are checked now, on the original token, before heavy work.
    let complete = finished.and_then(|quorum| quorum.require_live());
    let after_fences = diagnostic_cut(fixture, range, ack1, ack2, failed_key);
    report(
        fixture,
        "actual-post-joint-new-metadata-authority.json",
        &authority_report,
    );
    report(
        fixture,
        "actual-post-joint-before-new-fences.json",
        &serde_json::json!({
            "scope":scope,"business_ACK_count":2,"snapshots":before_fences,
            "election_precondition":"declared actual committed metadata leadership in same-open fixture; not automatic election qualification",
        }),
    );
    report(
        fixture,
        "actual-post-joint-new-fence-progress.json",
        &serde_json::json!({
            "scope":scope,"replies_so_far":replies,"before":before_fences,"after":after_fences,
            "business_ACK_count":2,"candidate_or_NoData_apply_reached":false,
            "original_budget_collector_finish_error":complete.as_ref().err().map(ToString::to_string),
        }),
    );
    complete.expect("actual full fence collection and require_live MUST finish within the SAME original five-second budget");
    // Actual Runtime Frozen owners remain held for EVERY receiver throughout
    // deferred verification. Every original native/row/archive assertion stays.
    for destination in observed_destinations {
        let old = &before_fences[&destination];
        let after = &after_fences[&destination];
        for field in [
            "native",
            "uid",
            "slots",
            "handoff_promise",
            "joint",
            "raw_range_log",
            "ACK1",
            "ACK2",
            "no_ACK3_record",
        ] {
            assert_eq!(
                after[field], old[field],
                "{destination}: new fence preserves actual {field}"
            );
        }
        let original_nonce = if old["recovery_fence"].is_null() {
            assert!(
                !old["handoff_promise"].is_null(),
                "survivor original refusal is the actual permanent native joint promise"
            );
            assert!(!old["joint"]["old_closed_native_sha256"].is_null());
            old["handoff_promise"]["nonce"].as_str().unwrap()
        } else {
            old["recovery_fence"]["scope"]["recovery_nonce"]
                .as_str()
                .unwrap()
        };
        assert_eq!(
            after["current_joint_recovery"]["archived"][original_nonce]["fence"],
            old["recovery_fence"],
            "exact original refusal, phase, certification and retired-nonce archive"
        );
        assert_eq!(after["current_joint_recovery"]["binding"]["local_handoff_promise"],old["handoff_promise"],
            "the exact actual LOCAL promise/floor is archived; global plan cut is never substituted");
        assert_eq!(after["current_joint_recovery"]["original_handoff_promise"],old["joint"]["serving_activation"]["promise"],
            "protected global request promise remains immutable independently of local resolved cut");
        assert_eq!(
            after["current_joint_recovery"]["binding"]["local_old_close_sha256"],
            old["joint"]["old_closed_native_sha256"],
            "actual local protected closure pointer, including genuine None on image target"
        );
        assert_eq!(
            after["recovery_fence"]["scope"]["purpose"],
            serde_json::to_value(&purpose).unwrap()
        );
        assert!(after["recovery_fence"]["retired_nonces"]
            .as_array()
            .unwrap()
            .iter()
            .any(|nonce| nonce == original_nonce));
        assert_eq!(
            after["current_joint_recovery"]["archived"][original_nonce]["binding"]
                ["local_handoff_promise"],
            old["handoff_promise"],
            "original native refusal/floor is explicit even when optional generic fence is absent"
        );
        let lost_current = fixture.native.services[&destination]
            .lock()
            .test_missing_current_joint_generic_custody(range.id)
            .unwrap_err();
        assert!(
            lost_current
                .to_string()
                .contains("current joint recovery constraints"),
            "new current refusal custody cannot disappear: {lost_current}"
        );
    }
    fixture.idle();
    scope
}
pub(super) fn exercise_actual_new_domain_prepare_only_recovery(
    fixture: &EnforcedNetwork,
    range: &crate::RangeDescriptor,
    ack1: &crate::Record,
    ack2: &crate::Record,
) {
    let new_members = members(range);
    assert_eq!(
        new_members,
        BTreeSet::from([node("n1"), node("n2"), node("n3")])
    );
    assert_eq!(range.leader, node("n3"));
    let before = fixture
        .native
        .databases
        .keys()
        .map(|id| (id.clone(), snapshot(fixture, range, id)))
        .collect::<BTreeMap<_, _>>();
    for id in &new_members {
        assert_eq!(before[id]["r"], 2);
    }
    require_inherited(fixture, range, &before, ack1, ack2);
    report(
        fixture,
        "actual-post-joint-no-data-before.json",
        &serde_json::json!({"acceptance_baseline_source":"b277260b0b114d1f892ecad8d2e5e7a03ba7da5a","prerequisite_fixture_base":"eb5b454a578f77309900e2a248fc0b779391333e","prerequisite":"actual all3 release + ACK1/ACK2 + StrongR2","snapshots":before}),
    );
    for id in new_members.iter().filter(|id| *id != &range.leader) {
        fixture.native.services[id]
            .lock()
            .test_refuse_native_prepare_after_start(true);
    }
    let failed_key = fixture.key(range.id, "post-joint-new-domain-prepare-only-no-ACK3");
    let db = fixture.native.databases[&range.leader].write();
    let wal = db.tx_log_handle().stats();
    let mut tx = db.begin_transaction().unwrap();
    tx.insert("items", crate::Record::new(&failed_key)).unwrap();
    let outcome = tx.observe_outcome();
    let error = tx.commit().unwrap_err();
    assert_eq!(
        outcome.outcome(),
        crate::TransactionOutcome::Aborted,
        "real prepare-only cleanup: {error}"
    );
    assert!(!matches!(
        &error,
        crate::BicDbError::CommitOutcomeUnknown { .. }
    ));
    assert_eq!(db.tx_log_handle().stats().written_seq, wal.written_seq);
    assert_eq!(
        db.tx_log_handle().stats().commits_written,
        wal.commits_written
    );
    drop(db);
    fixture.idle();
    for id in new_members.iter().filter(|id| *id != &range.leader) {
        fixture.native.services[id]
            .lock()
            .test_refuse_native_prepare_after_start(false);
    }
    let command = fixture.native.services[&range.leader]
        .lock()
        .prepared_range_writes(range.id)
        .into_iter()
        .find(|c| c.index == 3)
        .expect("actual new leader RawPrepare3");
    assert_eq!(command.range_epoch, range.epoch);
    assert_eq!(command.leader_node_id, range.leader);
    let origin_no_effect = {
        let service = fixture.native.services[&range.leader].lock();
        let db = fixture.native.databases[&range.leader].read();
        service
            .observe_native_abort_no_effect(&db, range, &command)
            .unwrap()
    };
    assert!(
        origin_no_effect.is_some(),
        "the live scheduler can observe actual Core cleanup without another write"
    );
    for id in &new_members {
        let actual = snapshot(fixture, range, id);
        assert_eq!(actual["r"], before[id]["r"]);
        assert_eq!(actual["h"], before[id]["h"]);
        assert_eq!(actual["local_data_b"], before[id]["local_data_b"]);
        let db = fixture.native.databases[id].read();
        assert!(db.get("items", &failed_key).unwrap().is_none());
        let slot = db
            .native_abort_slot_inventory()
            .unwrap()
            .into_iter()
            .find(|s| s.command.range_id == range.id && s.command.index == 3)
            .unwrap();
        assert_eq!(slot.command, command);
        assert!(!slot.ever_commit);
        assert!(slot.abort_promise_sha256.is_none());
        assert_eq!(
            slot.domain.member_ids(),
            new_members,
            "actual protected NEW domain"
        );
        assert_eq!(slot.predecessor_index, 2);
        assert_eq!(
            slot.predecessor_history_sha256,
            before[id]["h"].as_str().unwrap()
        );
        assert_eq!(
            slot.no_effect_sha256.is_some(),
            id == &range.leader,
            "only real Core origin cleanup mints no-effect"
        );
    }
    require_inherited(fixture, range, &before, ack1, ack2);
    report(
        fixture,
        "actual-post-joint-prepare-only.json",
        &serde_json::json!({"actual_command":command,"outcome":format!("{:?}",outcome.outcome()),"actual_prepare_failure":error.to_string(),"failed_key":failed_key,"business_ACK_count":2,"no_ACK_for_index3":true,"snapshots":fixture.native.databases.keys().map(|id|(id.clone(),snapshot(fixture,range,id))).collect::<BTreeMap<_,_>>()}),
    );
    let scope = fresh_new_scope(fixture, range, &before, ack1, ack2, &failed_key);
    let request = NativeAbortRequest {
        scope: scope.clone(),
        range_index: 3,
        origin_node_id: range.leader.clone(),
        candidate_sha256: None,
        challenge: Uuid::now_v7(),
        budget_ms: 4500,
    };
    let candidate = fixture.clients[&range.leader]
        .observe_native_abort_candidate(&range.leader, &request, &token())
        .unwrap();
    assert_eq!(candidate.record().command, command);
    assert_eq!(candidate.record().predecessor_index(), 2);
    assert_eq!(
        candidate.record().predecessor_history_sha256(),
        before[&range.leader]["h"].as_str().unwrap()
    );
    assert_eq!(candidate.record().domain.member_ids(), new_members);
    let actual_no_effect = serde_json::to_value(candidate.record()).unwrap();
    assert_eq!(
        actual_no_effect["local_data_visibility"],
        before[&range.leader]["local_data_b"]
    );
    assert!(actual_no_effect["actual_native_page_xid"].as_u64().unwrap() > 0);

    let request = NativeAbortRequest {
        candidate_sha256: Some(candidate.sha256().into()),
        ..request
    };
    report(
        fixture,
        "actual-post-joint-no-data-candidate.json",
        &serde_json::json!({"scope":scope,"command":command,"actual_no_effect_candidate":candidate.record(),"snapshots":new_members.iter().map(|id|(id.clone(),snapshot(fixture,range,id))).collect::<BTreeMap<_,_>>()}),
    );
    for id in &new_members {
        let promised = fixture.clients[&range.leader].promise_native_abort(id, &request, &token());
        eprintln!(
            "ACTUAL_POST_JOINT_NEW_PROMISE recipient={id} error={:?}",
            promised.as_ref().err()
        );
        promised
            .expect("actual present NEW-domain prepare-only slot must produce a permanent promise");
        fixture.idle();
    }
    let promises = new_members
        .iter()
        .map(|id| {
            let db = fixture.native.databases[id].read();
            let actual = db
                .observe_actual_native_abort_promise(range.id, 3)
                .unwrap()
                .unwrap();
            assert_eq!(actual.command_sha256, command.checksum_sha256);
            assert_eq!(actual.candidate_sha256, candidate.sha256());
            assert_eq!(actual.domain.member_ids(), new_members);
            (id.clone(), actual)
        })
        .collect::<BTreeMap<_, _>>();
    report(
        fixture,
        "actual-post-joint-no-data-before-resolve.json",
        &serde_json::json!({"scope":scope,"command":command,"actual_no_effect_candidate":candidate.record(),"actual_permanent_NEW_promises":promises,"snapshots":new_members.iter().map(|id|(id.clone(),snapshot(fixture,range,id))).collect::<BTreeMap<_,_>>()}),
    );
    for id in &new_members {
        // Each resolve is one bounded request (4.5 s) covering two fresh role
        // reads, the candidate fetch, the promise round and the durable
        // decision. On a contended host that budget can expire AFTER the
        // recipient durably published canonical Abort3; the caller then sees a
        // timeout while native R is already 3. That is an uncertain outcome,
        // not a refusal: the protocol's answer is a fresh bounded request,
        // which must return the ORIGINAL covered decision. Anything other than
        // caller-budget expiry is still terminal on the first attempt.
        let mut resolved = None;
        for attempt in 0..3 {
            let attempt_request = if attempt == 0 {
                request.clone()
            } else {
                NativeAbortRequest {
                    challenge: Uuid::now_v7(),
                    ..request.clone()
                }
            };
            let started = Instant::now();
            let result = fixture.clients[&range.leader].resolve_native_abort_at(
                id,
                &attempt_request,
                &token(),
            );
            fixture.idle();
            let native_index = fixture.native.databases[id]
                .read()
                .current_native_range_source_lineage(range.id)
                .unwrap()
                .range_index();
            eprintln!(
                "ACTUAL_POST_JOINT_NEW_RESOLVE recipient={id} attempt={attempt} elapsed_ms={} native_index={native_index} error={:?}",
                started.elapsed().as_millis(),
                result.as_ref().err().map(|e| e.to_string())
            );
            assert!(
                native_index == 2 || native_index == 3,
                "{id}: resolve can only keep R2 or publish canonical Abort3"
            );
            match result {
                Err(error) if attempt < 2 && caller_budget_expired(&error) => eprintln!(
                    "ACTUAL_POST_JOINT_NEW_RESOLVE bounded-fresh-retry recipient={id} attempt={attempt} uncertain-native-index={native_index}"
                ),
                result => {
                    resolved = Some(result);
                    break;
                }
            }
        }
        let resolved = resolved.expect("bounded resolve loop always records its last result");
        if let Err(error) = &resolved {
            let stopped = new_members
                .iter()
                .map(|n| (n.clone(), snapshot(fixture, range, n)))
                .collect::<BTreeMap<_, _>>();
            report(
                fixture,
                "actual-post-joint-no-data-refusal.json",
                &serde_json::json!({"scenario":"FAILED_UNSUPPORTED_POST_JOINT_NEW_DOMAIN_NO_DATA","failing_recipient":id,"error":error.to_string(),"scope":scope,"command":command,"candidate":candidate.record(),"promises":promises,"snapshots":stopped}),
            );
            require_inherited(fixture, range, &before, ack1, ack2);
            for member in &new_members {
                let db = fixture.native.databases[member].read();
                let source = db.current_native_range_source_lineage(range.id).unwrap();
                // Members are resolved one at a time and a failed request may
                // itself have published before its reply was lost, so a member
                // is either untouched at R2 or holds the canonical Abort3.
                if source.range_index() == 2 {
                    assert_eq!(
                        source.logical_history_sha256(),
                        before[member]["h"].as_str().unwrap()
                    );
                    assert_eq!(
                        db.observe_actual_native_abort_promise(range.id, 3)
                            .unwrap()
                            .as_ref(),
                        Some(&promises[member])
                    );
                } else {
                    assert_eq!(source.range_index(), 3);
                    assert_eq!(
                        db.read_native_history_entry(range.id, source.history_generation(), 3)
                            .unwrap()
                            .outcome,
                        crate::db::range_image_native::history::NativeLogicalHistoryOutcomeV1::Aborted
                    );
                }
                assert_eq!(
                    source.actual_local_visibility_sequence(),
                    before[member]["local_data_b"].as_u64().unwrap()
                );
                assert!(db.get("items", &failed_key).unwrap().is_none());
            }
        }
        let (r,_actual_decision_sha,b)=resolved.expect("post-joint NEW-domain Abort3 recovery MUST succeed; refusal alone is not recovery qualification");
        assert_eq!(r, 3);
        assert_eq!(b, before[id]["local_data_b"].as_u64().unwrap());
        let db = fixture.native.databases[id].read();
        let source = db.current_native_range_source_lineage(range.id).unwrap();
        assert_eq!(source.range_index(), 3);
        assert_eq!(
            db.read_native_history_entry(range.id, source.history_generation(), 3)
                .unwrap()
                .outcome,
            crate::db::range_image_native::history::NativeLogicalHistoryOutcomeV1::Aborted
        );
    }
    require_inherited(fixture, range, &before, ack1, ack2);
    for id in &new_members {
        fixture.clients[&range.leader]
            .prepare_native_ready_observation(
                id,
                &NativeReadyRequest {
                    scope: scope.clone(),
                    challenge: Uuid::now_v7(),
                    budget_ms: 4500,
                },
                &token(),
            )
            .unwrap();
        fixture.idle();
    }
    // Actual readonly TLS observation of a durable but uncompleted phase is a
    // DENIAL, never absence/Ready/completion evidence. Capture outside the
    // independent request budget and preserve every actual row/raw/native fact.
    let uncompleted_before = diagnostic_cut(fixture, range, ack1, ack2, &failed_key);
    let denial_parent = token();
    let denied = fixture.clients[&range.leader]
        .observe_native_completion_observation(
            &node("n1"),
            &NativeCompletionRequest {
                scope: scope.clone(),
                challenge: Uuid::now_v7(),
                budget_ms: 4500,
            },
            &denial_parent,
        )
        .unwrap_err();
    denial_parent.check().unwrap();
    assert!(
        denied
            .to_string()
            .contains("native completion has not actually persisted"),
        "{denied}"
    );
    assert_eq!(
        diagnostic_cut(fixture, range, ack1, ack2, &failed_key),
        uncompleted_before
    );
    eprintln!("ACTUAL_POST_JOINT_UNCOMPLETED_OBSERVATION_DENIED live_original_request=true no_state_change=true no_completion_or_absence_grant=true");
    for id in &new_members {
        fixture.clients[&range.leader]
            .complete_native_recovery_observation(
                id,
                &NativeCompletionRequest {
                    scope: scope.clone(),
                    challenge: Uuid::now_v7(),
                    budget_ms: 4500,
                },
                &token(),
            )
            .unwrap();
        fixture.idle();
    }
    let actor = fixture.clients[&range.leader].local_metadata_read_participant();
    for id in new_members
        .iter()
        .filter(|id| *id != &range.leader)
        .chain(std::iter::once(&range.leader))
    {
        fixture.runtimes[id]
            .activate_native_recovery(
                &actor,
                &NativeCompletionRequest {
                    scope: scope.clone(),
                    challenge: Uuid::now_v7(),
                    budget_ms: 4500,
                },
                &token(),
            )
            .unwrap();
        fixture.idle();
    }
    fixture.coordinators[&range.leader]
        .recover_local_leadership(8)
        .unwrap();
    assert_strong(fixture, range, &ack1.id, Some(ack1), 3);
    assert_strong(fixture, range, &ack2.id, Some(ack2), 3);
    assert_strong(fixture, range, &failed_key, None, 3);

    let ack4 =
        crate::Record::new(fixture.key(range.id, "post-joint-real-ACK4-after-canonical-Abort3"));
    {
        let db = fixture.native.databases[&range.leader].write();
        let mut tx = db.begin_transaction().unwrap();
        tx.insert("items", ack4.clone()).unwrap();
        tx.commit().unwrap();
    }
    crate::storage::write_atomic(
        &fixture
            .native
            .root
            .path()
            .join("actual-joint-selected-range-ack-ledger.json"),
        &serde_json::to_vec(&vec![ack1, ack2, &ack4]).unwrap(),
        true,
    )
    .unwrap();
    require_inherited(fixture, range, &before, ack1, ack2);
    for id in &new_members {
        let db = fixture.native.databases[id].read();
        let native = db.current_native_range_source_lineage(range.id).unwrap();
        assert_eq!(native.range_index(), 4);
        assert!(db.get("items", &failed_key).unwrap().is_none());
        assert_eq!(db.get("items", &ack4.id).unwrap().as_deref(), Some(&ack4));
        assert_eq!(
            db.read_native_history_entry(range.id, native.history_generation(), 3)
                .unwrap()
                .outcome,
            crate::db::range_image_native::history::NativeLogicalHistoryOutcomeV1::Aborted
        );
    }
    assert_strong(fixture, range, &ack4.id, Some(&ack4), 4);
    assert_strong(fixture, range, &ack1.id, Some(ack1), 4);
    assert_strong(fixture, range, &ack2.id, Some(ack2), 4);
    eprintln!("ACTUAL_POST_JOINT_NO_DATA_TERMINAL inherited-ACK1-ACK2=true PrepareOnly3-noACK=true actual-NoData3=true real-businessACKs=3 rangeR=4 StrongR4=true old-promises-and-Commit-obligations-preserved=true");
}

fn assert_strong(
    fixture: &EnforcedNetwork,
    range: &crate::RangeDescriptor,
    key: &str,
    expected: Option<&crate::Record>,
    r: u64,
) {
    let request = fixture.request(key, range);
    let parent = token();
    let first = fixture.clients[&range.leader]
        .acquire_metadata_read_observation(
            &node("n1"),
            request.business_request_id,
            range.id,
            range.epoch,
            Duration::from_secs(5),
            &parent,
        )
        .unwrap();
    let read = observed(fixture.coordinators[&range.leader].strong_point_read(
        &fixture.runtimes[&range.leader],
        Some(fixture.hosts[&range.leader].clone()),
        fixture.clients[&range.leader].clone(),
        first,
        request,
        &parent,
    ));
    assert_eq!(read.record().map(|record| record.as_ref()), expected);
    assert_eq!(read.audit().range_index, r);
    fixture.idle();
}
