//! Historical decided-cut continuity ONLY, even while legal newer commands
//! are pending. This type cannot become SourceLineage/Ready/row-read evidence.
use super::*;
pub(crate) struct NativeJointHistoricalCutScope<'a> {
    database: &'a BicDb,
    native: &'a NativeJointServingBridgeReceipt,
    journal: NativeJointScopeJournal<'a>,
    contract: SourceRangeImageLineage,
    pending: Option<(u64, String)>,
    #[cfg(feature = "tls-replication")]
    closed_decision: Option<NativeJointDecisionReceipt>,
}
impl NativeJointServingBridgeReceipt {
    /// A fresh remote release observation of a dropped owner may contend
    /// with a live append. Check actual range mutation admission again under
    /// the journal before reading history, so an observer cannot hold the
    /// journal through an already admitted append's WAL materialization.
    pub(crate) fn released_observation_cut_scope<'a>(
        &'a self,
        database: &'a BicDb,
    ) -> Result<(
        NativeJointHistoricalCutScope<'a>,
        crate::distribution_range_mutation::NativeRangeReadStamp,
    )> {
        let stamp = database
            .range_mutation_gate()
            .observe_native_read_stamp(self.record.prepared.range_id)
            .map_err(|error| invalid(format!("released joint observation is busy: {error}")))?;
        let journal = database.try_native_image_journal()?;
        stamp
            .require_current()
            .map_err(|error| invalid(format!("released joint observation is busy: {error}")))?;
        let cut = self
            .historical_cut_scope_with_journal(database, NativeJointScopeJournal::Owned(journal))?;
        Ok((cut, stamp))
    }

    pub(crate) fn uses_protected_release_observation(&self) -> bool {
        self.native.metadata_initialization_version() == 1
    }

    pub(crate) fn historical_cut_scope<'a>(
        &'a self,
        database: &'a BicDb,
    ) -> Result<NativeJointHistoricalCutScope<'a>> {
        self.historical_cut_scope_with_journal(
            database,
            NativeJointScopeJournal::Owned(database.try_native_image_journal()?),
        )
    }
    pub(in crate::db::range_image_native) fn historical_cut_scope_under_journal<'a>(
        &'a self,
        database: &'a BicDb,
        journal: &'a crate::db::range_image_native::NativeImageJournalGuard<'a>,
    ) -> Result<NativeJointHistoricalCutScope<'a>> {
        self.historical_cut_scope_with_journal(database, NativeJointScopeJournal::Borrowed(journal))
    }
    fn historical_cut_scope_with_journal<'a>(
        &'a self,
        database: &'a BicDb,
        journal: NativeJointScopeJournal<'a>,
    ) -> Result<NativeJointHistoricalCutScope<'a>> {
        journal.require_database(database)?;
        self.record.validate()?;
        self.native.require_current(database)?;
        // Contract reader deliberately does NOT assert source visibility while
        // pending. The immutable old-cut membership/anchor is still verified.
        let contract =
            database.native_range_source_lineage_contract(self.record.prepared.range_id)?;
        let _decision = self.record.require_actual_anchor(
            database,
            &self.native,
            &contract.birth,
            &contract.base,
        )?;
        if contract.range_index() < self.record.prepared.range_index
            || contract.actual_local_visibility_sequence()
                < self.record.prepared.actual_local_visibility_sequence
        {
            return Err(invalid(
                "historical joint cut exceeds actual certified native contract",
            ));
        }
        let current: NativeJointServingBridgeRecord = database
            .read_native_range_image_record(&key(self.record.prepared.range_id))?
            .ok_or_else(|| invalid("historical joint bridge current record missing"))?;
        let archive: NativeJointServingBridgeRecord = database
            .read_native_range_image_record(&archive_key(
                self.record.prepared.range_id,
                &self.record.checksum_sha256,
            ))?
            .ok_or_else(|| invalid("historical joint bridge archive missing"))?;
        current.validate()?;
        archive.validate()?;
        if current != self.record || archive != self.record {
            return Err(invalid("historical joint bridge pointer/archive changed"));
        }
        let pending = database.joint_pending_obligation_under_journal(&contract)?;
        Ok(NativeJointHistoricalCutScope {
            database,
            native: self,
            journal,
            contract,
            pending,
            #[cfg(feature = "tls-replication")]
            closed_decision: Some(_decision),
        })
    }
}
impl NativeJointHistoricalCutScope<'_> {
    /// A fresh release frame still requires the strict current bridge point.
    /// Reuse the contract and pointer/archive already verified by this journal.
    pub(crate) fn require_current_release_frame_point(&self) -> Result<()> {
        self.journal.require_database(self.database)?;
        if self.pending.is_some() {
            return Err(invalid(
                "unfinished native command; source range image unavailable",
            ));
        }
        self.database.check_recovery_state()?;
        self.native
            .record
            .require_materialized_point(&self.contract)
    }
    #[cfg(feature = "tls-replication")]
    pub(crate) fn take_closed_writer_decision(&mut self) -> Result<NativeJointDecisionReceipt> {
        self.journal.require_database(self.database)?;
        self.closed_decision
            .take()
            .ok_or_else(|| invalid("historical scope decision receipt already taken"))
    }

    /// A CLOSED writer needs the strict no-pending lineage. The historical
    /// contract is reusable only while this same journal proves that condition.
    #[cfg(feature = "tls-replication")]
    pub(in crate::db::range_image_native) fn closed_writer_lineage(
        &self,
        database: &BicDb,
        native: &NativeRecoveryAdmission,
        decision: &NativeJointDecisionData,
        local_decision_sha256: &str,
    ) -> Result<&SourceRangeImageLineage> {
        self.journal.require_database(database)?;
        if !std::ptr::eq(database, self.database) || self.pending.is_some() {
            return Err(invalid(
                "historical scope lacks a strict locked CLOSED writer point",
            ));
        }
        self.native
            .require_closed_writer_binding(native, decision, local_decision_sha256)?;
        database.check_recovery_state()?;
        Ok(&self.contract)
    }

    /// Actual certified CONTRACT position only; pending physical data can be
    /// ahead, so this is never a current row-read/visibility permission.
    pub(crate) fn certified_contract_index(&self) -> u64 {
        self.contract.range_index()
    }
    pub(crate) fn covers_actual_resolution(
        &self,
        index: u64,
        decision: &crate::distribution_range_consensus::NativeReadCatalogueDecision,
    ) -> Result<bool> {
        self.journal.require_database(self.database)?;
        if index > self.contract.range_index() {
            return Ok(false);
        }
        let entry = self.database.read_native_history_entry(
            self.native.data().old_range().id,
            self.contract.history_generation(),
            index,
        )?;
        Ok(entry.index == index
            && match (decision, &entry.outcome) {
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
            })
    }
    pub(crate) fn database(&self) -> &BicDb {
        self.database
    }
    pub(crate) fn native(&self) -> &NativeJointServingBridgeReceipt {
        self.native
    }
    pub(crate) fn pending_obligation(&self) -> Option<&(u64, String)> {
        self.pending.as_ref()
    }
    pub(crate) fn require_native(&self, native: &NativeJointServingBridgeReceipt) -> Result<()> {
        self.journal.require_database(self.database)?;
        if !std::ptr::eq(native, self.native) {
            return Err(invalid("historical cut scope substituted actual receipt"));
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
                "historical cut scope changed actual local decision/open",
            ));
        }
        Ok(())
    }
    pub(crate) fn covers_actual_command(&self, index: u64, checksum: &str) -> Result<bool> {
        self.journal.require_database(self.database)?;
        if index > self.contract.range_index() {
            return Ok(false);
        }
        let entry = self.database.read_native_history_entry(
            self.native.data().old_range().id,
            self.contract.history_generation(),
            index,
        )?;
        Ok(entry.index == index
            && matches!(entry.outcome,NativeLogicalHistoryOutcomeV1::Applied {command_checksum_sha256} if command_checksum_sha256==checksum))
    }
}
