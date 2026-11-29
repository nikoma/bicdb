//! Local scheduling input for hot recovery, including an unfinished append.
use super::*;
use crate::distribution_range_consensus::{RangeWriteCommand, RangeWriteStore};

impl BicDb {
    /// The protected bridge and its matching local catalogue activation
    /// suggest a purpose for a separate fresh metadata request. A historical
    /// cut may coexist with Pending; it grants no read, fence or write.
    pub(crate) fn observe_hot_joint_recovery_intent(
        &self,
        store: &RangeWriteStore,
        range: &RangeDescriptor,
        command: &RangeWriteCommand,
        parent: &CancellationToken,
    ) -> Result<Option<NativeJointDecisionData>> {
        parent.check()?;
        let journal = self.try_native_image_journal()?;
        let Some(record) =
            self.read_native_range_image_record::<NativeJointServingBridgeRecord>(&key(range.id))?
        else {
            return Ok(None);
        };
        record.validate()?;
        let birth = self
            .read_native_birth()?
            .ok_or_else(|| invalid("hot joint intent has no actual native birth"))?;
        let native = self.native_recovery_admission(
            &birth.spec.cluster_id,
            birth.spec.bootstrap_id,
            &birth.spec.node_id,
            birth.spec.member_incarnation,
        )?;
        if native.local_node_id() != &range.leader
            || crate::distribution_native_read::canonical_range(record.decision.activation_range())
                != crate::distribution_native_read::canonical_range(range)
            || native.writer_enforcement_version() != 1
            || native.abort_protocol_version() != 1
        {
            return Err(invalid(
                "hot joint intent differs from actual current leader domain",
            ));
        }
        let bridge = Arc::new(NativeJointServingBridgeReceipt { native, record });
        let cut = bridge.historical_cut_scope_under_journal(self, &journal)?;
        if !cut.pending_obligation().is_some_and(|(index, checksum)| {
            *index == command.index && checksum == &command.checksum_sha256
        }) {
            return Err(invalid(
                "hot joint intent no longer has the selected Pending command",
            ));
        }
        store.require_actual_abort_catalogue(self)?;
        store.require_verified_native_catalogue_custody(self.data_path())?;
        store.observe_native_joint_activation_fact_at_historical_cut(&cut, bridge.clone())?;
        parent.check()?;
        Ok(Some(bridge.data().clone()))
    }
}
