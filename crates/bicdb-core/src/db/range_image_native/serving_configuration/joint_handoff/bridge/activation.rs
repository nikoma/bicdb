//! Protected local joint-domain bridge from an ACTUAL NEW prepared quorum.
//! Native publication precedes catalogue/open activation. This historical
//! record alone cannot release a freeze or admit an application operation.
use super::*;
mod continuity;
mod recovery;
mod recovery_intent;
use crate::distribution_range_handoff::{
    NativeJointActivationAdmission, NativeJointDecisionData, NativeJointPreparedServingVoteData,
};
pub(crate) use continuity::NativeJointHistoricalCutScope;
pub(crate) use recovery::{NativeCurrentJointBinding, NativeCurrentJointRecoveryDomain};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct NativeJointServingBridgeRecord {
    version: u32,
    decision: NativeJointDecisionData,
    prepared: NativeJointServingPreparationRecord,
    new_prepared: BTreeMap<ClusterNodeId, NativeJointPreparedServingVoteData>,
    post_quorum_metadata_context_id: Uuid,
    post_quorum_metadata_term: u64,
    post_quorum_metadata_read_index: u64,
    native_page_xid: u64,
    checksum_sha256: String,
}
fn key(range: RangeId) -> String {
    format!("joint-handoff/serving-bridge/current/{range}")
}
fn archive_key(range: RangeId, sha: &str) -> String {
    format!("joint-handoff/serving-bridge/history/{range}/{sha}")
}
impl NativeJointServingBridgeRecord {
    fn checksum(&self) -> Result<String> {
        let mut unsigned = self.clone();
        unsigned.checksum_sha256.clear();
        Ok(hex::encode(sha2::Sha256::digest(bounded_json(
            &unsigned,
            MAX_NATIVE_RECEIPT_BYTES,
        )?)))
    }
    fn validate(&self) -> Result<()> {
        self.decision.validate()?;
        self.prepared.validate()?;
        let digest = |s: &str| {
            s.len() == 64
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        };
        if self.version != 1
            || self.native_page_xid == 0
            || self.prepared.decision_sha256 != self.decision.checksum_sha256()
            || self.prepared.range_id != self.decision.old_range().id
            || self.prepared.range_index != self.decision.range_index()
            || self.prepared.logical_genesis_sha256 != self.decision.logical_genesis_sha256()
            || self.prepared.logical_history_sha256 != self.decision.logical_history_sha256()
            || self.new_prepared.len() < self.decision.new_members().len() / 2 + 1
            || self.new_prepared.len() > self.decision.new_members().len()
            || !self
                .new_prepared
                .contains_key(&self.decision.activation_range().leader)
            || !self.new_prepared.contains_key(&self.prepared.local_node_id)
            || self.post_quorum_metadata_context_id.is_nil()
            || self.post_quorum_metadata_term == 0
            || self.post_quorum_metadata_read_index == 0
            || self.new_prepared.iter().any(|(node, vote)| {
                !self.decision.new_members().contains_key(node)
                    || !digest(&vote.preparation_sha256)
                    || vote.native_database_incarnation.is_empty()
                    || vote.metadata_context_id.is_nil()
                    || vote.metadata_context_id == self.post_quorum_metadata_context_id
                    || vote.metadata_term == 0
                    || vote.metadata_read_index == 0
                    || vote.metadata_term > self.post_quorum_metadata_term
                    || vote.metadata_read_index > self.post_quorum_metadata_read_index
            })
            || self
                .new_prepared
                .get(&self.prepared.local_node_id)
                .is_none_or(|vote| {
                    vote.preparation_sha256 != self.prepared.checksum_sha256
                        || vote.actual_local_visibility_sequence
                            != self.prepared.actual_local_visibility_sequence
                        || vote.metadata_term < self.prepared.metadata_term
                        || vote.metadata_read_index < self.prepared.metadata_read_index
                })
            || self.checksum()? != self.checksum_sha256
        {
            return Err(invalid(
                "damaged protected NEW-quorum native serving bridge",
            ));
        }
        Ok(())
    }
    fn same_decision_and_local_point(&self, other: &Self) -> bool {
        self.version == other.version
            && self.decision == other.decision
            && self.prepared == other.prepared
    }
    fn require_actual_point(
        &self,
        database: &BicDb,
        native: &NativeRecoveryAdmission,
    ) -> Result<(SourceRangeImageLineage, NativeJointDecisionReceipt)> {
        let actual = database.current_native_range_source_lineage(self.prepared.range_id)?;
        let decision = self.require_actual_point_from_lineage(database, native, &actual)?;
        Ok((actual, decision))
    }
    fn require_actual_point_from_lineage(
        &self,
        database: &BicDb,
        native: &NativeRecoveryAdmission,
        actual: &SourceRangeImageLineage,
    ) -> Result<NativeJointDecisionReceipt> {
        let decision = self.require_actual_anchor(database, native, &actual.birth, &actual.base)?;
        self.require_materialized_point(actual)?;
        Ok(decision)
    }
    fn require_materialized_point(&self, actual: &SourceRangeImageLineage) -> Result<()> {
        if actual.range_index() < self.prepared.range_index
            || actual.actual_local_visibility_sequence()
                < self.prepared.actual_local_visibility_sequence
            || (actual.range_index() == self.prepared.range_index
                && (actual.native_receipt_sha256() != self.prepared.native_receipt_sha256
                    || actual.actual_local_visibility_sequence()
                        != self.prepared.actual_local_visibility_sequence))
        {
            return Err(invalid(
                "joint bridge is ahead of actual validated native materialization",
            ));
        }
        Ok(())
    }
    // No SourceLineage recursion: prefix validation may consume this protected
    // native domain, while actual local materialization is validated afterward.
    fn require_actual_anchor(
        &self,
        database: &BicDb,
        native: &NativeRecoveryAdmission,
        birth: &NativeDatabaseBirth,
        base: &NativeRangeBaseBinding,
    ) -> Result<NativeJointDecisionReceipt> {
        native.require_current(database)?;
        self.decision.require_actual_native(native)?;
        if native.birth_id() != self.prepared.birth_id
            || native.birth_sha256() != self.prepared.birth_sha256
            || native.local_node_id() != &self.prepared.local_node_id
            || native.local_member_incarnation() != self.prepared.local_incarnation
            || native.writer_enforcement_version() != 1
            || !format::native_joint_data_handoff_active(database.data_path())?
        {
            return Err(invalid(
                "joint bridge actual native birth/member/enforcement changed",
            ));
        }
        let decision = database.read_native_joint_decision(
            native,
            self.prepared.range_id,
            self.decision.checksum_sha256(),
        )?;
        if decision.data() != &self.decision
            || decision.checksum_sha256() != self.prepared.local_decision_sha256
        {
            return Err(invalid(
                "joint bridge lost its actual complete protected old/new decision",
            ));
        }
        let generations = database.native_range_image_generation_pair(self.prepared.range_id)?;
        if birth.birth_id != self.prepared.birth_id
            || birth.checksum_sha256 != self.prepared.birth_sha256
            || base.checksum_sha256 != self.prepared.physical_base_sha256
            || base.history_generation != self.prepared.history_generation
            || base.logical_genesis_sha256 != self.prepared.logical_genesis_sha256
            || base.schema_sha256 != self.decision.schema_sha256()
            || base.restore_activation.as_ref() != self.decision.restore_activation()
            || base.local_namespace_ids != self.prepared.local_namespace_ids
            || generations
                != (
                    self.prepared.global_image_generation,
                    self.prepared.range_image_generation,
                )
        {
            return Err(invalid(
                "joint bridge has no matching actual local physical/native anchor",
            ));
        }
        let entry = database.read_native_history_entry(
            self.prepared.range_id,
            self.prepared.history_generation,
            self.prepared.range_index,
        )?;
        if entry.commitment_sha256 != self.prepared.logical_history_sha256 {
            return Err(invalid(
                "joint bridge point is not in actual immutable local history",
            ));
        }
        let prepared: NativeJointServingPreparationRecord = database
            .read_native_range_image_record(&preparation_key(self.prepared.range_id))?
            .ok_or_else(|| invalid("joint bridge native preparation missing"))?;
        let archived: NativeJointServingPreparationRecord = database
            .read_native_range_image_record(&preparation_history_key(
                self.prepared.range_id,
                &self.prepared.checksum_sha256,
            ))?
            .ok_or_else(|| invalid("joint bridge immutable native preparation missing"))?;
        prepared.validate()?;
        archived.validate()?;
        if prepared != self.prepared || archived != self.prepared {
            return Err(invalid(
                "joint bridge actual preparation pointer/archive changed",
            ));
        }
        Ok(decision)
    }
}

/// Loaded only from an actual protected native record and immutable archive.
/// The physical image remains unchanged; catalogue/open admission is separate.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::db::range_image_native) struct NativeJointServingDomain {
    record: NativeJointServingBridgeRecord,
}
impl NativeJointServingDomain {
    pub(in crate::db::range_image_native) fn range(&self) -> &RangeDescriptor {
        self.record.decision.activation_range()
    }
    pub(in crate::db::range_image_native) fn members(
        &self,
    ) -> &BTreeMap<ClusterNodeId, RangeImageBirthMember> {
        self.record.decision.new_members()
    }
    pub(in crate::db::range_image_native) fn decision_sha256(&self) -> &str {
        self.record.decision.checksum_sha256()
    }
    pub(in crate::db::range_image_native) fn plan_sha256(&self) -> Result<String> {
        self.record.decision.plan_sha256()
    }
    pub(in crate::db::range_image_native) fn native_bridge_sha256(&self) -> &str {
        &self.record.checksum_sha256
    }
    pub(in crate::db::range_image_native) fn range_index(&self) -> u64 {
        self.record.prepared.range_index
    }
    pub(in crate::db::range_image_native) fn require_materialized(
        &self,
        base: &NativeRangeBaseBinding,
        prefix: Option<&NativeCertifiedRangePrefix>,
    ) -> Result<()> {
        let index = prefix.map_or(base.range_index, |prefix| prefix.range_index());
        let b = prefix.map_or(base.actual_local_visibility_sequence, |prefix| {
            prefix.actual_local_visibility_sequence()
        });
        if index < self.record.prepared.range_index
            || b < self.record.prepared.actual_local_visibility_sequence
        {
            return Err(invalid(
                "joint native domain has no actual materialized local cut",
            ));
        }
        Ok(())
    }
}
impl BicDb {
    /// Recover ONLY the actual previously protected current/archive receipt.
    /// This reads no caller audit and performs no WAL write or deadline refresh.
    pub(crate) fn read_existing_native_joint_serving_bridge(
        &self,
        fresh: &CommittedNativeJointDecisionObservation,
        prepared: &NativeJointServingPreparation,
    ) -> Result<Option<NativeJointServingBridgeReceipt>> {
        fresh.require_current(self)?;
        prepared.native.require_current(self)?;
        let Some(record) =
            self.read_native_range_image_record::<NativeJointServingBridgeRecord>(&key(prepared
                .record
                .range_id))?
        else {
            return Ok(None);
        };
        record.validate()?;
        let (term, index, _) = fresh.metadata_anchor();
        if record.prepared != prepared.record
            || &record.decision != fresh.data()
            || fresh.native_receipt().checksum_sha256() != record.prepared.local_decision_sha256
            || fresh.native_receipt().native_database_incarnation()
                != prepared.native_database_incarnation()
            || term < record.post_quorum_metadata_term
            || index < record.post_quorum_metadata_read_index
        {
            return Err(invalid("joint publication recovery changed actual preparation/open/decision or regressed metadata"));
        }
        let native = self.native_recovery_admission(
            prepared.native.cluster_id(),
            prepared.native.bootstrap_id(),
            prepared.native.local_node_id(),
            prepared.native.local_member_incarnation(),
        )?;
        let receipt = NativeJointServingBridgeReceipt { native, record };
        receipt.require_current(self)?;
        fresh.require_current(self)?;
        Ok(Some(receipt))
    }
    pub(in crate::db::range_image_native) fn read_native_joint_serving_domain(
        &self,
        birth: &NativeDatabaseBirth,
        base: &NativeRangeBaseBinding,
    ) -> Result<Option<NativeJointServingDomain>> {
        let Some(record) =
            self.read_native_range_image_record::<NativeJointServingBridgeRecord>(&key(base
                .range
                .id))?
        else {
            return Ok(None);
        };
        record.validate()?;
        let native = self.native_recovery_admission(
            &birth.spec.cluster_id,
            birth.spec.bootstrap_id,
            &birth.spec.node_id,
            birth.spec.member_incarnation,
        )?;
        record.require_actual_anchor(self, &native, birth, base)?;
        let archived: NativeJointServingBridgeRecord = self
            .read_native_range_image_record(&archive_key(base.range.id, &record.checksum_sha256))?
            .ok_or_else(|| invalid("native joint domain immutable archive missing"))?;
        archived.validate()?;
        if archived != record {
            return Err(invalid("native joint domain pointer/archive differ"));
        }
        Ok(Some(NativeJointServingDomain { record }))
    }
}

/// Protected historical/native-domain result, NOT an actual-open catalogue
/// activation or application permission. It has no arbitrary-parts factory.
pub(crate) struct NativeJointServingBridgeReceipt {
    native: NativeRecoveryAdmission,
    record: NativeJointServingBridgeRecord,
}
/// One SAME-service validation borrow, never a request/serving permission.
/// The actual native journal stays held and the caller supplies its real freeze.
/// No scope survives a network call or supplies a new deadline.
enum NativeJointScopeJournal<'a> {
    Owned(crate::db::range_image_native::NativeImageJournalGuard<'a>),
    Borrowed(&'a crate::db::range_image_native::NativeImageJournalGuard<'a>),
}
impl NativeJointScopeJournal<'_> {
    fn require_database(&self, database: &BicDb) -> Result<()> {
        match self {
            Self::Owned(journal) => journal.require_database(database),
            Self::Borrowed(journal) => journal.require_database(database),
        }
    }
}
enum NativeJointScopeLineage<'a> {
    Owned(SourceRangeImageLineage),
    Borrowed(&'a SourceRangeImageLineage),
}
impl std::ops::Deref for NativeJointScopeLineage<'_> {
    type Target = SourceRangeImageLineage;
    fn deref(&self) -> &Self::Target {
        match self {
            Self::Owned(lineage) => lineage,
            Self::Borrowed(lineage) => lineage,
        }
    }
}
pub(crate) struct NativeJointBridgeReadScope<'a> {
    database: &'a BicDb,
    native: &'a NativeJointServingBridgeReceipt,
    journal: NativeJointScopeJournal<'a>,
    lineage: NativeJointScopeLineage<'a>,
}
#[cfg(feature = "tls-replication")]
impl NativeJointServingBridgeReceipt {
    fn require_closed_writer_binding(
        &self,
        native: &NativeRecoveryAdmission,
        decision: &NativeJointDecisionData,
        local_decision_sha256: &str,
    ) -> Result<()> {
        let bridge_native = &self.native;
        if self.data() != decision
            || self.record.prepared.local_decision_sha256 != local_decision_sha256
            || native.database_incarnation() != bridge_native.database_incarnation()
            || native.cluster_id() != bridge_native.cluster_id()
            || native.bootstrap_id() != bridge_native.bootstrap_id()
            || native.local_node_id() != bridge_native.local_node_id()
            || native.local_member_incarnation() != bridge_native.local_member_incarnation()
            || native.birth_id() != bridge_native.birth_id()
            || native.birth_sha256() != bridge_native.birth_sha256()
            || native.abort_protocol_version() != bridge_native.abort_protocol_version()
            || native.writer_enforcement_version() != bridge_native.writer_enforcement_version()
            || native.metadata_initialization_version()
                != bridge_native.metadata_initialization_version()
            || native.restore_activation() != bridge_native.restore_activation()
        {
            return Err(invalid(
                "joint bridge scope changed CLOSED writer decision/native point",
            ));
        }
        Ok(())
    }
}

impl NativeJointBridgeReadScope<'_> {
    /// The journal already validated this member's decision CURRENT, archive,
    /// provenance and lineage. A CLOSED audit may borrow that exact point
    /// while it independently proves its own audit, metadata Store and prefix.
    #[cfg(feature = "tls-replication")]
    pub(in crate::db::range_image_native) fn closed_writer_lineage(
        &self,
        database: &BicDb,
        native: &NativeRecoveryAdmission,
        decision: &NativeJointDecisionData,
        local_decision_sha256: &str,
    ) -> Result<&SourceRangeImageLineage> {
        self.journal.require_database(database)?;
        if !std::ptr::eq(database, self.database) {
            return Err(invalid("joint open scope substituted actual database"));
        }
        self.native
            .require_closed_writer_binding(native, decision, local_decision_sha256)?;
        Ok(&self.lineage)
    }

    pub(crate) fn current_range_index(&self) -> u64 {
        self.lineage.range_index()
    }
    pub(crate) fn current_logical_history_sha256(&self) -> &str {
        self.lineage.logical_history_sha256()
    }
    pub(crate) fn current_local_visibility_sequence(&self) -> u64 {
        self.lineage.actual_local_visibility_sequence()
    }
    pub(crate) fn require_prepared_catalogue_history(
        &self,
        catalogue: &crate::distribution_range_consensus::NativeJointBridgeCatalogue,
        admission: &crate::distribution_range_handoff::NativeJointOpenAdmission,
        parent: &CancellationToken,
    ) -> Result<()> {
        self.journal.require_database(self.database)?;
        for (index, expected) in catalogue.decisions() {
            parent.check()?;
            admission.require_live()?;
            if *index == 0 || *index > self.lineage.range_index() {
                return Err(invalid(
                    "joint open history omitted an irreversible index beyond actual native cut",
                ));
            }
            let entry = self.database.read_native_history_entry(
                self.native.data().old_range().id,
                self.lineage.history_generation(),
                *index,
            )?;
            let matches = match (expected, &entry.outcome) {
                (
                    crate::distribution_range_consensus::NativeReadCatalogueDecision::Applied(
                        expected,
                    ),
                    NativeLogicalHistoryOutcomeV1::Applied {
                        command_checksum_sha256,
                    },
                ) => expected == command_checksum_sha256,
                (
                    crate::distribution_range_consensus::NativeReadCatalogueDecision::Aborted,
                    NativeLogicalHistoryOutcomeV1::Aborted,
                ) => true,
                _ => false,
            };
            if entry.index != *index || !matches {
                return Err(invalid(
                    "frozen joint open contradicts actual complete retained/native command history",
                ));
            }
        }
        Ok(())
    }
    pub(crate) fn database(&self) -> &BicDb {
        self.database
    }
    pub(crate) fn native(&self) -> &NativeJointServingBridgeReceipt {
        self.native
    }
    pub(crate) fn require_native(&self, native: &NativeJointServingBridgeReceipt) -> Result<()> {
        self.journal.require_database(self.database)?;
        if !std::ptr::eq(native, self.native) {
            return Err(invalid(
                "joint read scope substituted actual native receipt",
            ));
        }
        Ok(())
    }
    pub(crate) fn require_committed_identity(
        &self,
        committed: &CommittedNativeJointDecisionObservation,
    ) -> Result<()> {
        self.journal.require_database(self.database)?;
        if committed.data() != self.native.data()
            || committed.native_receipt().checksum_sha256()
                != self.native.record.prepared.local_decision_sha256
            || committed.native_receipt().native_database_incarnation()
                != self.native.native_database_incarnation()
        {
            return Err(invalid(
                "joint read scope changed actual local protected decision/open",
            ));
        }
        Ok(())
    }
    pub(crate) fn require_prepared_frozen(
        &self,
        prepared: &NativeJointServingPreparation,
        frozen: &FrozenRangeMutationPermit,
    ) -> Result<()> {
        self.journal.require_database(self.database)?;
        self.database
            .range_mutation_gate()
            .validate_quiescent_frozen(self.native.record.prepared.range_id, frozen)?;
        if prepared.record != self.native.record.prepared
            || prepared.native_database_incarnation() != self.native.native_database_incarnation()
            || self.lineage.range_index() != self.native.record.prepared.range_index
            || self.lineage.actual_local_visibility_sequence()
                != self.native.record.prepared.actual_local_visibility_sequence
            || self.lineage.logical_genesis_sha256()
                != self.native.record.prepared.logical_genesis_sha256
            || self.lineage.logical_history_sha256()
                != self.native.record.prepared.logical_history_sha256
        {
            return Err(invalid(
                "joint frozen read scope changed actual preparation/materialized point",
            ));
        }
        Ok(())
    }
}
impl NativeJointServingBridgeReceipt {
    pub(crate) fn current_read_scope<'a>(
        &'a self,
        database: &'a BicDb,
    ) -> Result<NativeJointBridgeReadScope<'a>> {
        self.current_read_scope_and_decision(database)
            .map(|(scope, _)| scope)
    }

    pub(crate) fn current_read_scope_and_decision<'a>(
        &'a self,
        database: &'a BicDb,
    ) -> Result<(NativeJointBridgeReadScope<'a>, NativeJointDecisionReceipt)> {
        let journal = database.try_native_image_journal()?;
        // The returned receipt and lineage are the actual validated point,
        // with the native journal held through the caller's local checks.
        let (lineage, decision) = self.require_current_lineage(database)?;
        Ok((
            NativeJointBridgeReadScope {
                database,
                native: self,
                journal: NativeJointScopeJournal::Owned(journal),
                lineage: NativeJointScopeLineage::Owned(lineage),
            },
            decision,
        ))
    }
    // Only the actual completion scope supplies this journal + validated
    // lineage. The private enum cannot be constructed by another module.
    pub(in crate::db::range_image_native) fn read_scope_for_completion<'a>(
        &'a self,
        completion: &'a crate::db::NativeCompletionReadScope<'_>,
    ) -> Result<NativeJointBridgeReadScope<'a>> {
        let database = completion.database();
        completion.require_identity(
            completion.prepared(),
            completion.store(),
            completion.role(),
        )?;
        completion.journal().require_database(database)?;
        let lineage = completion.lineage();
        let range = completion.prepared().scope().range_id;
        if self.record.prepared.range_id != range
            || lineage.base.range.id != range
            || self.native.database_incarnation() != database.incarnation_id()
            || self.native.birth_id() != lineage.birth.birth_id
            || self.native.birth_sha256() != lineage.birth.checksum_sha256
        {
            return Err(invalid(
                "borrowed completion bridge changed actual range/birth/DB open",
            ));
        }
        self.record.validate()?;
        self.record
            .require_actual_point_from_lineage(database, &self.native, lineage)?;
        self.require_pointer_archive(database)?;
        Ok(NativeJointBridgeReadScope {
            database,
            native: self,
            journal: NativeJointScopeJournal::Borrowed(completion.journal()),
            lineage: NativeJointScopeLineage::Borrowed(lineage),
        })
    }
    pub(in crate::db::range_image_native) fn read_scope_for_observer<'a>(
        &'a self,
        observer: &'a crate::db::NativeReadyObserverReadScope<'_>,
    ) -> Result<NativeJointBridgeReadScope<'a>> {
        let database = observer.database();
        observer.require_identity(
            database,
            observer.prepared(),
            observer.store(),
            observer.observer(),
            observer.request(),
        )?;
        observer.journal().require_database(database)?;
        let lineage = observer.lineage();
        let range = observer.prepared().scope().range_id;
        if self.record.prepared.range_id != range
            || lineage.base.range.id != range
            || self.native.database_incarnation() != database.incarnation_id()
            || self.native.birth_id() != lineage.birth.birth_id
            || self.native.birth_sha256() != lineage.birth.checksum_sha256
        {
            return Err(invalid(
                "borrowed observer bridge changed actual range/birth/DB open",
            ));
        }
        self.record.validate()?;
        self.record
            .require_actual_point_from_lineage(database, &self.native, lineage)?;
        self.require_pointer_archive(database)?;
        Ok(NativeJointBridgeReadScope {
            database,
            native: self,
            journal: NativeJointScopeJournal::Borrowed(observer.journal()),
            lineage: NativeJointScopeLineage::Borrowed(lineage),
        })
    }
    pub(in crate::db::range_image_native) fn read_scope_for_activation<'a>(
        &'a self,
        activation: &'a crate::db::NativeActivationReadScope<'_>,
    ) -> Result<NativeJointBridgeReadScope<'a>> {
        let database = activation.database();
        activation.require_identity(
            database,
            activation.prepared(),
            activation.store(),
            activation.role(),
        )?;
        activation.journal().require_database(database)?;
        let lineage = activation.lineage();
        let range = activation.prepared().scope().range_id;
        if self.record.prepared.range_id != range
            || lineage.base.range.id != range
            || self.native.database_incarnation() != database.incarnation_id()
            || self.native.birth_id() != lineage.birth.birth_id
            || self.native.birth_sha256() != lineage.birth.checksum_sha256
        {
            return Err(invalid(
                "borrowed activation bridge changed actual range/birth/DB open",
            ));
        }
        self.record.validate()?;
        self.record
            .require_actual_point_from_lineage(database, &self.native, lineage)?;
        self.require_pointer_archive(database)?;
        Ok(NativeJointBridgeReadScope {
            database,
            native: self,
            journal: NativeJointScopeJournal::Borrowed(activation.journal()),
            lineage: NativeJointScopeLineage::Borrowed(lineage),
        })
    }
    pub(crate) fn checksum_sha256(&self) -> &str {
        &self.record.checksum_sha256
    }
    pub(crate) fn data(&self) -> &NativeJointDecisionData {
        &self.record.decision
    }
    pub(crate) fn local_node_id(&self) -> &ClusterNodeId {
        self.native.local_node_id()
    }
    pub(crate) fn actual_local_visibility_sequence(&self) -> u64 {
        self.record.prepared.actual_local_visibility_sequence
    }
    pub(crate) fn preparation_catalogue_sha256(&self) -> &str {
        &self.record.prepared.catalogue_sha256
    }
    pub(crate) fn native_preparation_sha256(&self) -> &str {
        &self.record.prepared.checksum_sha256
    }
    pub(crate) fn native_database_incarnation(&self) -> &str {
        self.native.database_incarnation()
    }
    pub(crate) fn metadata_anchor(&self) -> (u64, u64, Uuid) {
        (
            self.record.post_quorum_metadata_term,
            self.record.post_quorum_metadata_read_index,
            self.record.post_quorum_metadata_context_id,
        )
    }
    pub(crate) fn require_current(&self, database: &BicDb) -> Result<()> {
        self.require_current_lineage(database).map(|_| ())
    }
    // Private read reuse only. A borrowed scope acquires its journal BEFORE
    // calling this and keeps it through all local validation; the ordinary
    // currentness API above discards the lineage and returns no scoped grant.
    fn require_current_lineage(
        &self,
        database: &BicDb,
    ) -> Result<(SourceRangeImageLineage, NativeJointDecisionReceipt)> {
        self.record.validate()?;
        let actual = self.record.require_actual_point(database, &self.native)?;
        self.require_pointer_archive(database)?;
        Ok(actual)
    }
    fn require_pointer_archive(&self, database: &BicDb) -> Result<()> {
        let range = self.record.prepared.range_id;
        let current: NativeJointServingBridgeRecord = database
            .read_native_range_image_record(&key(range))?
            .ok_or_else(|| invalid("native joint bridge pointer missing"))?;
        let archive: NativeJointServingBridgeRecord = database
            .read_native_range_image_record(&archive_key(range, &self.record.checksum_sha256))?
            .ok_or_else(|| invalid("immutable native joint bridge missing"))?;
        current.validate()?;
        archive.validate()?;
        if current != self.record || archive != self.record {
            return Err(invalid("native joint bridge pointer/archive changed"));
        }
        Ok(())
    }
}
impl BicDb {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn publish_native_joint_serving_bridge(
        &self,
        admission: &NativeJointActivationAdmission,
        original: &CommittedNativeJointDecisionObservation,
        prepared: &NativeJointServingPreparation,
        store: &RangeWriteStore,
        catalogue: &NativeJointBridgeCatalogue,
        image: Option<&dyn NativeJointImageMaterialization>,
        frozen: &FrozenRangeMutationPermit,
        parent: &CancellationToken,
    ) -> Result<NativeJointServingBridgeReceipt> {
        #[cfg(test)]
        let mut trace = crate::distribution_range_handoff::NativeJointPhaseTrace::new(
            "bridge-publish-native-total",
            prepared.local_node_id(),
            admission.test_phase_cancellation(),
        );
        if admission.has_fresh_publication_phase()
            || admission
                .committed()
                .native_receipt()
                .native_metadata_initialization_version()
                == 1
        {
            let result = self.publish_scoped_native_joint_bridge(
                admission, original, prepared, store, catalogue, image, frozen, parent,
            );
            #[cfg(test)]
            if result.is_ok() {
                trace.complete();
            }
            return result;
        }
        parent.check()?;
        admission.require_external_preparations_current()?;
        admission.committed().require_current(self)?;
        prepared.require_current(self, store, original, catalogue, image, frozen)?;
        if prepared.checksum_sha256() != admission.local_preparation().checksum_sha256()
            || prepared.native_database_incarnation()
                != admission.local_preparation().native_database_incarnation()
            || admission.data() != original.data()
        {
            return Err(invalid(
                "joint publisher substituted a local preparation/open",
            ));
        }
        let (term, index, context) = admission.committed().metadata_anchor();
        let mut record = NativeJointServingBridgeRecord {
            version: 1,
            decision: admission.data().clone(),
            prepared: prepared.record.clone(),
            new_prepared: admission.votes(),
            post_quorum_metadata_context_id: context,
            post_quorum_metadata_term: term,
            post_quorum_metadata_read_index: index,
            native_page_xid: 0,
            checksum_sha256: String::new(),
        };
        #[cfg(test)]
        let mut anchor_trace = crate::distribution_range_handoff::NativeJointPhaseTrace::new(
            "bridge-native-actual-point",
            prepared.local_node_id(),
            admission.test_phase_cancellation(),
        );
        record.require_actual_point(self, &prepared.native)?;
        #[cfg(test)]
        {
            anchor_trace.complete();
            drop(anchor_trace);
        }
        let controlled = self.range_mutations.try_controlled_mutation(frozen)?;
        self.range_mutations.validate(
            record.prepared.range_id,
            &RangeMutationAuthority::Controlled(&controlled),
        )?;
        let journal = self.try_native_image_journal()?;
        if !self.config.fsync || !format::native_joint_data_handoff_active(self.data_path())? {
            return Err(invalid(
                "native joint bridge requires actual fsync/reader fence",
            ));
        }
        let range = record.prepared.range_id;
        if let Some(old) =
            self.read_native_range_image_record::<NativeJointServingBridgeRecord>(&key(range))?
        {
            old.validate()?;
            if !old.same_decision_and_local_point(&record)
                || term < old.post_quorum_metadata_term
                || index < old.post_quorum_metadata_read_index
            {
                return Err(invalid("native joint bridge retry changed decision/physical point or regressed metadata"));
            }
            // Native success/catalogue uncertainty retains the ORIGINAL real
            // NEW-quorum audit rather than rewriting it with a fresh context.
            record = old;
        } else {
            #[cfg(test)]
            let mut wal_trace = crate::distribution_range_handoff::NativeJointPhaseTrace::new(
                "bridge-native-page-wal",
                prepared.local_node_id(),
                admission.test_phase_cancellation(),
            );
            self.in_paged_transaction(|paged, xid| {
                record.native_page_xid = xid;
                record.checksum_sha256 = record.checksum()?;
                record.validate()?;
                let archive = archive_key(range, &record.checksum_sha256);
                if self
                    .read_native_range_image_record::<NativeJointServingBridgeRecord>(&archive)?
                    .is_some()
                {
                    return Err(invalid(
                        "native joint bridge archive exists without pointer",
                    ));
                }
                let bytes = bounded_json(&record, MAX_NATIVE_RECEIPT_BYTES)?;
                for key in [archive, key(range)] {
                    paged
                        .store()
                        .put(xid, &native_key(&key), &bytes)
                        .map_err(|e| BicDbError::PagedStorage(e.to_string()))?;
                }
                Ok(())
            })?
            .ok_or_else(|| invalid("joint bridge has no actual native page store"))?;
            #[cfg(test)]
            wal_trace.complete();
        }
        let native = self.native_recovery_admission(
            prepared.native.cluster_id(),
            prepared.native.bootstrap_id(),
            prepared.native.local_node_id(),
            prepared.native.local_member_incarnation(),
        )?;
        let receipt = NativeJointServingBridgeReceipt { native, record };
        #[cfg(test)]
        let mut readback_trace = crate::distribution_range_handoff::NativeJointPhaseTrace::new(
            "bridge-native-post-write-readback",
            prepared.local_node_id(),
            admission.test_phase_cancellation(),
        );
        receipt.require_current(self)?;
        drop(journal);
        drop(controlled);
        parent.check()?;
        admission.require_live()?;
        prepared.require_current(self, store, original, catalogue, image, frozen)?;
        receipt.require_current(self)?;
        #[cfg(test)]
        {
            readback_trace.complete();
            trace.complete();
        }
        Ok(receipt)
    }
}

impl NativeJointPreparedPublicationScope<'_> {
    /// Explicit POST-write proof: actual newly selected pointer AND archive,
    /// plus an independently reread physical/native source contract. The old
    /// scoped lineage is only a comparison baseline, never the poststate.
    fn require_bridge_postcondition(
        &self,
        receipt: &NativeJointServingBridgeReceipt,
        controlled: Option<&ControlledFrozenMutationPermit>,
    ) -> Result<()> {
        #[cfg(test)]
        let mut trace = crate::distribution_range_handoff::NativeJointPhaseTrace::from_deadline(
            "publication-poststate-new-pointer-archive-and-physical",
            self.prepared.local_node_id(),
            self.committed.deadline(),
        );
        self.journal.require_database(self.database)?;
        let range = self.prepared.record.range_id;
        let validate_owner = || -> Result<()> {
            if let Some(controlled) = controlled {
                self.database
                    .range_mutation_gate()
                    .validate(range, &RangeMutationAuthority::Controlled(controlled))
            } else {
                self.database
                    .range_mutation_gate()
                    .validate_quiescent_frozen(range, self.frozen)
            }
        };
        validate_owner()?;
        receipt.native.require_current(self.database)?;
        receipt.record.validate()?;
        if receipt.record.prepared != self.prepared.record
            || &receipt.record.decision != self.committed.data()
        {
            return Err(invalid(
                "scoped native publication returned another actual preparation/decision",
            ));
        }
        for key in [
            key(range),
            archive_key(range, &receipt.record.checksum_sha256),
        ] {
            let actual: NativeJointServingBridgeRecord = self
                .database
                .read_native_range_image_record(&key)?
                .ok_or_else(|| invalid("post-WAL native joint pointer/archive missing"))?;
            actual.validate()?;
            if actual != receipt.record {
                return Err(invalid(
                    "post-WAL native joint pointer/archive differs from actual receipt",
                ));
            }
        }
        let actual = self.database.current_native_range_source_lineage(range)?;
        self.require_unchanged_post_lineage(&actual)?;
        self.require_retained_history(&actual)?;
        receipt.record.require_actual_anchor(
            self.database,
            &receipt.native,
            &actual.birth,
            &actual.base,
        )?;
        self.prepared.record.require_binding_with_actual(
            self.database,
            &self.prepared.native,
            self.committed,
            self.catalogue,
            &actual,
        )?;
        // This checker does not demand controlled==0. The actual Controlled
        // token above replaces quiescence during our own durable callback.
        self.catalogue.require_current(
            self.store,
            self.database,
            self.committed,
            self.image,
            self.frozen,
        )?;
        validate_owner()?;
        #[cfg(test)]
        trace.complete();
        Ok(())
    }
    fn actual_existing_bridge(&self) -> Result<Option<NativeJointServingBridgeRecord>> {
        let Some(record) = self
            .database
            .read_native_range_image_record::<NativeJointServingBridgeRecord>(&key(self
                .prepared
                .record
                .range_id))?
        else {
            return Ok(None);
        };
        record.validate()?;
        let (term, index, _) = self.committed.metadata_anchor();
        if record.prepared != self.prepared.record
            || &record.decision != self.committed.data()
            || record.prepared.local_decision_sha256
                != self.committed.native_receipt().checksum_sha256()
            || term < record.post_quorum_metadata_term
            || index < record.post_quorum_metadata_read_index
        {
            return Err(invalid(
                "scoped native retry changed protected preparation/decision or regressed metadata",
            ));
        }
        Ok(Some(record))
    }
    fn receipt_from_actual(
        &self,
        record: NativeJointServingBridgeRecord,
    ) -> Result<NativeJointServingBridgeReceipt> {
        let native = self.database.native_recovery_admission(
            self.prepared.native.cluster_id(),
            self.prepared.native.bootstrap_id(),
            self.prepared.native.local_node_id(),
            self.prepared.native.local_member_incarnation(),
        )?;
        Ok(NativeJointServingBridgeReceipt { native, record })
    }
}
impl BicDb {
    #[allow(clippy::too_many_arguments)]
    fn publish_scoped_native_joint_bridge(
        &self,
        admission: &NativeJointActivationAdmission,
        original: &CommittedNativeJointDecisionObservation,
        prepared: &NativeJointServingPreparation,
        store: &RangeWriteStore,
        catalogue: &NativeJointBridgeCatalogue,
        image: Option<&dyn NativeJointImageMaterialization>,
        frozen: &FrozenRangeMutationPermit,
        parent: &CancellationToken,
    ) -> Result<NativeJointServingBridgeReceipt> {
        parent.check()?;
        let part = std::cell::Cell::new(std::time::Instant::now());
        let traced = |what: &str| {
            crate::distribution_native_host::range_move_trace(
                part.replace(std::time::Instant::now()),
                || format!("native bridge publication part: {what}"),
            )
        };
        // Complete final SAME physical participant set, before the local
        // journal. No foreign service/database or network call occurs below.
        #[cfg(test)]
        let mut foreign_trace = crate::distribution_range_handoff::NativeJointPhaseTrace::new(
            "publication-final-foreign-before-journal",
            prepared.local_node_id(),
            admission.test_phase_cancellation(),
        );
        admission.require_external_preparations_current()?;
        #[cfg(test)]
        {
            foreign_trace.complete();
            drop(foreign_trace);
        }

        traced("final foreign boundary");
        let scope =
            prepared.publication_read_scope(self, store, original, catalogue, image, frozen)?;
        traced("publication read scope");
        // Check for an existing bridge under the same journal that governs
        // the write. A missing bridge grants nothing. The controlled pre-WAL
        // boundary below still runs the complete local and MStore checks.
        let early_existing = admission
            .has_protected_remote_publication_window()
            .then(|| scope.actual_existing_bridge())
            .transpose()?;
        if !matches!(&early_existing, Some(None)) {
            admission.require_local_publication_scope(&scope, store)?;
            admission
                .committed()
                .require_native_publication_metadata(self, store)?;
        }
        if !self.config.fsync || !format::native_joint_data_handoff_active(self.data_path())? {
            return Err(invalid(
                "scoped native joint publication requires actual fsync/reader fence",
            ));
        }
        traced("local scope and metadata");
        let (term, index, context) = admission.committed().metadata_anchor();
        let existing = match early_existing {
            Some(existing) => existing,
            None => scope.actual_existing_bridge()?,
        };
        let recovered = existing.is_some();
        if !recovered {
            // A recovery-only admission never writes.
            admission.require_may_write()?;
        }
        // Protected success is historical fact; preserve EXACT original QQ and
        // post-QQ audit even when the new phase has a different MQ context.
        let mut record = existing.unwrap_or_else(|| NativeJointServingBridgeRecord {
            version: 1,
            decision: admission.data().clone(),
            prepared: prepared.record.clone(),
            new_prepared: admission.votes(),
            post_quorum_metadata_context_id: context,
            post_quorum_metadata_term: term,
            post_quorum_metadata_read_index: index,
            native_page_xid: 0,
            checksum_sha256: String::new(),
        });
        let controlled = if recovered {
            None
        } else {
            Some(self.range_mutations.try_controlled_mutation(frozen)?)
        };
        if let Some(controlled) = &controlled {
            self.range_mutations.validate(
                record.prepared.range_id,
                &RangeMutationAuthority::Controlled(controlled),
            )?;
            parent.check()?;
            admission.require_local_publication_scope(&scope, store)?;
            admission
                .committed()
                .require_native_publication_metadata(self, store)?;
            #[cfg(test)]
            let mut wal_trace = crate::distribution_range_handoff::NativeJointPhaseTrace::new(
                "bridge-native-page-wal",
                prepared.local_node_id(),
                admission.test_phase_cancellation(),
            );
            self.in_paged_transaction(|paged, xid| {
                admission
                    .committed()
                    .require_native_publication_metadata(self, store)?;
                record.native_page_xid = xid;
                record.checksum_sha256 = record.checksum()?;
                record.validate()?;
                let archive = archive_key(record.prepared.range_id, &record.checksum_sha256);
                if self
                    .read_native_range_image_record::<NativeJointServingBridgeRecord>(&archive)?
                    .is_some()
                {
                    return Err(invalid(
                        "scoped native archive exists without actual current pointer",
                    ));
                }
                let bytes = bounded_json(&record, MAX_NATIVE_RECEIPT_BYTES)?;
                for key in [archive, key(record.prepared.range_id)] {
                    paged
                        .store()
                        .put(xid, &native_key(&key), &bytes)
                        .map_err(|e| BicDbError::PagedStorage(e.to_string()))?;
                }
                // Every other member's frame is live at the commit point.
                admission.pass_commit_point()?;
                Ok(())
            })?
            .ok_or_else(|| invalid("scoped native joint publisher has no actual page store"))?;
            #[cfg(test)]
            wal_trace.complete();
        }
        traced(if recovered {
            "existing bridge recovered"
        } else {
            "journal committed"
        });
        if recovered {
            // An earlier attempt's exact bridge: the recovery decision is this
            // attempt's commit point.
            admission.pass_recovery_point()?;
        }
        let receipt = scope.receipt_from_actual(record)?;
        scope.require_bridge_postcondition(&receipt, controlled.as_ref())?;
        if !recovered {
            // A write happened since the checks above: prove the scope and
            // the metadata again. A recovery wrote nothing, under the same
            // continuously held scope, so repeating those two complete checks
            // right after them proved nothing more; on a slow host they were
            // what a recovery attempt ran out of time in.
            admission.require_local_publication_scope(&scope, store)?;
            admission
                .committed()
                .require_native_publication_metadata(self, store)?;
        }
        drop(controlled);
        traced("post-write proofs");
        self.range_mutations
            .validate_quiescent_frozen(prepared.record.range_id, frozen)?;
        // Actual fsync is historical on any later refusal. The SAME actual
        // scope/journal/hook/A remains held through the local version gate.
        parent.check()?;
        admission.require_live()?;
        admission
            .committed()
            .require_native_publication_metadata(self, store)?;
        #[cfg(test)]
        eprintln!("ACTUAL_JOINT_SCOPED_PUBLICATION node={} recovered_exact_original_audit={} new-pointer-archive-and-unchanged-physical-poststate=true",prepared.local_node_id(),recovered);
        let _version = admission.committed().native_publication_guard()?;
        Ok(receipt)
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn recover_scoped_native_joint_bridge(
        &self,
        admission: &NativeJointActivationAdmission,
        prepared: &NativeJointServingPreparation,
        store: &RangeWriteStore,
        catalogue: &NativeJointBridgeCatalogue,
        image: Option<&dyn NativeJointImageMaterialization>,
        frozen: &FrozenRangeMutationPermit,
        parent: &CancellationToken,
    ) -> Result<Option<NativeJointServingBridgeReceipt>> {
        parent.check()?;
        admission.require_external_preparations_current()?;
        let scope = prepared.publication_read_scope(
            self,
            store,
            admission.committed(),
            catalogue,
            image,
            frozen,
        )?;
        admission.require_local_publication_scope(&scope, store)?;
        admission
            .committed()
            .require_native_publication_metadata(self, store)?;
        let Some(record) = scope.actual_existing_bridge()? else {
            parent.check()?;
            admission.require_live()?;
            return Ok(None);
        };
        let receipt = scope.receipt_from_actual(record)?;
        scope.require_bridge_postcondition(&receipt, None)?;
        admission.require_local_publication_scope(&scope, store)?;
        admission
            .committed()
            .require_native_publication_metadata(self, store)?;
        parent.check()?;
        admission.require_live()?;
        admission
            .committed()
            .require_native_publication_metadata(self, store)?;
        let _version = admission.committed().native_publication_guard()?;
        Ok(Some(receipt))
    }
}

#[cfg(test)]
impl BicDb {
    /// Read the actual protected bridge pointer and its archive as DATA only;
    /// never a publication, Open or serving grant.
    pub(crate) fn test_joint_bridge_record(
        &self,
        range: RangeId,
    ) -> Result<Option<serde_json::Value>> {
        let Some(record) =
            self.read_native_range_image_record::<NativeJointServingBridgeRecord>(&key(range))?
        else {
            return Ok(None);
        };
        record.validate()?;
        let archive = self.read_native_range_image_record::<NativeJointServingBridgeRecord>(
            &archive_key(range, &record.checksum_sha256),
        )?;
        Ok(Some(serde_json::json!({
            "checksum_sha256":record.checksum_sha256,
            "decision_sha256":record.decision.checksum_sha256(),
            "local_node_id":record.prepared.local_node_id,
            "new_prepared":record.new_prepared,
            "post_quorum_metadata_context_id":record.post_quorum_metadata_context_id,
            "post_quorum_metadata_term":record.post_quorum_metadata_term,
            "post_quorum_metadata_read_index":record.post_quorum_metadata_read_index,
            "archive_equals_pointer":archive.as_ref() == Some(&record),
        })))
    }
}
