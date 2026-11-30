//! Monotone writer-start/ever-Commit facts. Format alone grants no abort vote.
use super::*;
use crate::db::{NativeRecoveryAdmission, RangeImageBirthMember, SourceRangeImageLineage};
use crate::distribution_consensus::{MetadataRecoveryRolePurpose, MetadataRestoreActivation};
use crate::distribution_range_mutation::{
    ControlledFrozenMutationPermit, FrozenRangeMutationPermit,
};
use crate::distribution_range_recovery::{RecoveryObservationRoleAdmission, RecoveryRoleAdmission};

pub(super) const NATIVE_ABORT_CATALOG_FORMAT: u32 = 15;
const MAX_ABORT_SLOTS: usize = 4096;
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct NativeAbortDomain {
    cluster_id: ClusterId,
    bootstrap_id: Uuid,
    range: RangeDescriptor,
    members: BTreeMap<ClusterNodeId, RangeImageBirthMember>,
    schema_sha256: String,
    restore_activation: Option<MetadataRestoreActivation>,
}
fn stable_range(range: &RangeDescriptor) -> RangeDescriptor {
    let mut r = crate::distribution_native_read::canonical_range(range);
    // Same-voter recovery may change epoch/leader, never span, placement,
    // replica IDs, credentials, schema or restore ancestry.
    r.epoch = 1;
    if let Some(first) = r.replicas.first() {
        r.leader = first.node_id.clone();
    }
    r
}
impl NativeAbortDomain {
    pub(crate) fn member_ids(&self) -> BTreeSet<ClusterNodeId> {
        self.members.keys().cloned().collect()
    }
    fn from_source(source: &SourceRangeImageLineage, range: &RangeDescriptor) -> Result<Self> {
        if stable_range(source.native_write_range()?) != stable_range(range) {
            return Err(range_write_error(
                "abort writer-start physical/effective range differs",
            ));
        }
        Ok(Self {
            cluster_id: source.cluster_id().clone(),
            bootstrap_id: source.bootstrap_id(),
            range: stable_range(range),
            members: source.native_write_members()?,
            schema_sha256: source.schema_sha256().into(),
            restore_activation: source.restore_activation().cloned(),
        })
    }
    pub(crate) fn require_recovery_source(
        &self,
        source: &SourceRangeImageLineage,
        role: &RecoveryRoleAdmission,
    ) -> Result<()> {
        self.require_role(role)?;
        if let crate::distribution_consensus::MetadataRecoveryRolePurpose::CurrentJointRecovery {
            joint_decision_sha256,
        } = role.purpose()
        {
            if source.current_joint_decision_sha256() != Some(joint_decision_sha256.as_str())
                || self.range != stable_range(source.native_write_range()?)
                || self.members != source.native_write_members()?
                || self.schema_sha256 != source.schema_sha256()
                || self.restore_activation.as_ref() != source.restore_activation()
            {
                return Err(range_write_error(
                    "NoData current-domain proof differs from actual protected joint lineage",
                ));
            }
            return Ok(());
        }
        // This is a NO-DATA recovery check, not an ordinary write grant. A
        // historical-only serving floor may coexist with the actual physical
        // same-voter prefix which the fresh promises are about to resolve.
        if self.cluster_id != *source.cluster_id()
            || self.bootstrap_id != source.bootstrap_id()
            || self.range != stable_range(source.base_range())
            || source.base_range().epoch > role.current_range().epoch
            || self.members != source.physical_range_members()?
            || self.schema_sha256 != source.schema_sha256()
            || self.restore_activation.as_ref() != source.restore_activation()
        {
            return Err(range_write_error("abort recovery needs actual same-voter physical history; joint-domain bridge is required otherwise"));
        }
        Ok(())
    }
    /// Historical stored-decision binding only. The caller must read the
    /// protected bridge, not supply a decoded decision as live authority.
    pub(crate) fn require_protected_joint_data(
        &self,
        data: &crate::distribution_range_handoff::NativeJointDecisionData,
        scope: &RecoveryFenceScope,
        index: u64,
    ) -> Result<()> {
        if !matches!(&scope.purpose,crate::distribution_consensus::MetadataRecoveryRolePurpose::CurrentJointRecovery {joint_decision_sha256} if joint_decision_sha256==data.checksum_sha256())
            || self.cluster_id != *data.cluster_id()
            || self.bootstrap_id != data.bootstrap_id()
            || self.range != stable_range(data.activation_range())
            || &self.members != data.new_members()
            || self.schema_sha256 != data.schema_sha256()
            || self.restore_activation.as_ref() != data.restore_activation()
            || scope.range_epoch != data.activation_range().epoch
            || scope.initiator_node_id != data.activation_range().leader
            || index <= data.range_index()
        {
            return Err(range_write_error("stored current-joint NoData decision changed actual protected NEW domain or original cut"));
        }
        Ok(())
    }
    pub(crate) fn require_observer(
        &self,
        role: &crate::distribution_range_recovery::RecoveryObservationRoleAdmission,
    ) -> Result<()> {
        if self.cluster_id != *role.cluster_id()
            || self.bootstrap_id != role.bootstrap_id()
            || self.range != stable_range(role.current_range())
            || self.restore_activation.as_ref() != role.restore_activation()
            || self.members.len() != role.member_credentials().len()
            || self.members.iter().any(|(id, m)| {
                role.member_credentials().get(id).is_none_or(|a| {
                    m.incarnation != a.incarnation
                        || m.tls_certificate_sha256 != a.active_certificate_sha256
                        || m.pending_tls_certificate_sha256 != a.pending_certificate_sha256
                })
            })
            || role.expected_schema_sha256() != Some(self.schema_sha256.as_str())
        {
            return Err(range_write_error(
                "abort observation needs exact fresh same-voter schema/restore domain",
            ));
        }
        Ok(())
    }
    pub(crate) fn require_role(&self, role: &RecoveryRoleAdmission) -> Result<()> {
        role.require_live_request()?;
        if !matches!(
            role.purpose(),
            crate::distribution_consensus::MetadataRecoveryRolePurpose::NormalRecovery
            | crate::distribution_consensus::MetadataRecoveryRolePurpose::CurrentJointRecovery { .. }
        ) || self.cluster_id != *role.cluster_id()
            || self.bootstrap_id != role.bootstrap_id()
            || self.range != stable_range(role.current_range())
            || self.restore_activation.as_ref() != role.restore_activation()
            || self.members.len() != role.member_credentials().len()
            || self.members.iter().any(|(id, m)| {
                role.member_credentials().get(id).is_none_or(|a| {
                    m.incarnation != a.incarnation
                        || m.tls_certificate_sha256 != a.active_certificate_sha256
                        || m.pending_tls_certificate_sha256 != a.pending_certificate_sha256
                })
            })
            || role.expected_schema_sha256() != Some(self.schema_sha256.as_str())
        {
            return Err(range_write_error(
                "abort requires exact same-voter schema/birth/restore domain",
            ));
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct NativeAbortSlot {
    domain: NativeAbortDomain,
    command_id: String,
    command_sha256: String,
    transaction_id: u64,
    original_epoch: u64,
    original_leader: ClusterNodeId,
    ever_commit: bool,
    no_effect_sha256: Option<String>,
    promise: Option<NativeAbortPromiseRecord>,
    resolved_native_receipt_sha256: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct NativeAbortPromiseRecord {
    candidate_sha256: String,
    command_sha256: String,
    promised_index: u64,
    first_recovery_nonce: Uuid,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct NativeAbortRange {
    domain: NativeAbortDomain,
    native_birth_id: Uuid,
    native_birth_sha256: String,
    start_native_index: u64,
    start_native_history_sha256: String,
    slots: BTreeMap<u64, NativeAbortSlot>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct NativeAbortProtocol {
    store_id: Uuid,
    ranges: BTreeMap<RangeId, NativeAbortRange>,
}
impl NativeAbortProtocol {
    pub(super) fn store_id(&self) -> Uuid {
        self.store_id
    }
    pub(super) fn require_unstarted_registered_receiver(&self) -> Result<()> {
        if !self.ranges.is_empty() {
            return Err(range_write_error(
                "assigned CLOSED receiver with existing writer-start domains is unsupported",
            ));
        }
        Ok(())
    }
    pub(super) fn validate(&self) -> Result<()> {
        if self.store_id.is_nil() {
            return Err(range_write_error("native abort catalogue StoreID is nil"));
        }
        for (range, record) in &self.ranges {
            if record.domain.range.id != *range
                || record.native_birth_id.is_nil()
                || record.native_birth_sha256.len() != 64
                || record.start_native_history_sha256.len() != 64
                || record.slots.len() > MAX_ABORT_SLOTS
            {
                return Err(range_write_error(
                    "damaged native abort writer-start record",
                ));
            }
            for (index, slot) in &record.slots {
                if slot.domain.range.id != *range
                    || *index <= record.start_native_index
                    || slot.command_sha256.len() != 64
                    || slot.command_id.is_empty()
                    || slot.original_epoch == 0
                    || slot.promise.as_ref().is_some_and(|p| {
                        slot.ever_commit
                            || p.promised_index != *index
                            || p.command_sha256 != slot.command_sha256
                            || p.candidate_sha256.len() != 64
                            || p.first_recovery_nonce.is_nil()
                    })
                {
                    return Err(range_write_error("damaged/contradictory native abort slot"));
                }
            }
        }
        Ok(())
    }
    pub(super) fn range(&self, range: RangeId) -> Option<&NativeAbortRange> {
        self.ranges.get(&range)
    }
}
pub(super) enum NativeAdmissionRejection {
    PrepareOnly(NativePrepareOnlyRejection),
    CommitMayHavePersisted(NativeUncertainAdmissionRejection),
}
/// Keeps the actual originating lease until Core finishes physical cleanup.
/// It is deliberately not convertible to a prepare-only/no-effect receipt.
#[derive(Debug)]
pub struct NativeUncertainAdmissionRejection {
    command: RangeWriteCommand,
    database_incarnation: String,
    mutation: RangeMutationPermit,
}
impl NativeUncertainAdmissionRejection {
    pub(super) fn new(
        command: &RangeWriteCommand,
        database_incarnation: String,
        mutation: RangeMutationPermit,
    ) -> Self {
        Self {
            command: command.clone(),
            database_incarnation,
            mutation,
        }
    }
    pub(crate) fn require_attempt(
        &self,
        database: &crate::BicDb,
        transaction: u64,
        mutations_sha256: &str,
    ) -> Result<()> {
        if self.database_incarnation != database.incarnation_id()
            || self.command.transaction_id != transaction
            || crate::db::admission_mutations_sha256(&self.command.mutations)? != mutations_sha256
        {
            return Err(range_write_error(
                "uncertain admission cleanup differs from actual Core attempt",
            ));
        }
        database.range_mutation_gate().validate(
            self.command.range_id,
            &RangeMutationAuthority::Mutation(&self.mutation),
        )
    }
}
/// Created only by the actual local Store start producer before any Prepare.
/// The Core receives it only through a typed native admission rejection.
#[derive(Debug)]
pub struct NativePrepareOnlyRejection {
    command: RangeWriteCommand,
    domain: NativeAbortDomain,
    native_birth_id: Uuid,
    native_birth_sha256: String,
    database_incarnation: String,
    store_open_id: Uuid,
    predecessor_index: u64,
    predecessor_history_sha256: String,
    local_data_visibility: u64,
    mutation: Option<RangeMutationPermit>,
}
impl NativePrepareOnlyRejection {
    pub(super) fn retain_mutation(mut self, mutation: RangeMutationPermit) -> Self {
        self.mutation = Some(mutation);
        self
    }
    pub(crate) fn require_mutation(&self, gate: &RangeMutationGate) -> Result<()> {
        let permit = self.mutation.as_ref().ok_or_else(|| {
            range_write_error("abort cleanup lost its actual originating mutation lease")
        })?;
        gate.validate(
            self.command.range_id,
            &RangeMutationAuthority::Mutation(permit),
        )
    }
    pub(crate) fn command(&self) -> &RangeWriteCommand {
        &self.command
    }
    pub(crate) fn domain(&self) -> &NativeAbortDomain {
        &self.domain
    }
    pub(crate) fn database_incarnation(&self) -> &str {
        &self.database_incarnation
    }
    pub(crate) fn birth_id(&self) -> Uuid {
        self.native_birth_id
    }
    pub(crate) fn birth_sha256(&self) -> &str {
        &self.native_birth_sha256
    }
    pub(crate) fn predecessor_index(&self) -> u64 {
        self.predecessor_index
    }
    pub(crate) fn predecessor_history_sha256(&self) -> &str {
        &self.predecessor_history_sha256
    }
    pub(crate) fn local_data_visibility(&self) -> u64 {
        self.local_data_visibility
    }
}
enum AbortReadValidation<'scope, 'db> {
    Standalone,
    Serving(&'scope crate::db::NativeServingObservationScope<'db>),
}
impl AbortReadValidation<'_, '_> {
    fn history(
        &self,
        db: &crate::BicDb,
        range: RangeId,
        native_r: u64,
        indices: impl Iterator<Item = u64>,
    ) -> Result<()> {
        match self {
            Self::Standalone => db.require_native_abort_control_history(range, native_r, indices),
            Self::Serving(scope) => db.require_native_abort_control_history_in_read_scope(
                scope, range, native_r, indices,
            ),
        }
    }
    fn receipt(&self, db: &crate::BicDb, range: RangeId, index: u64, expected: &str) -> Result<()> {
        match self {
            Self::Standalone => {
                db.require_actual_native_abort_decision_digest(range, index, expected)
            }
            Self::Serving(scope) => db.require_actual_native_abort_decision_digest_in_read_scope(
                scope, range, index, expected,
            ),
        }
    }
}

impl RangeWriteStore {
    pub(crate) fn abort_catalogue_owner(root: &Path) -> Result<bicdb_page::DirectoryLock> {
        let owned = root.join("native-range-catalogue-owner");
        fs::create_dir_all(&owned)?;
        bicdb_page::DirectoryLock::acquire(&owned).map_err(|e| {
            range_write_error(format!(
                "native range catalogue already owned/unavailable: {e}"
            ))
        })
    }
    fn read_bounded_abort_catalogue(path: &Path) -> Result<Vec<u8>> {
        let file = File::open(path)?;
        let mut bytes = Vec::new();
        file.take(64 * 1024 * 1024 + 1).read_to_end(&mut bytes)?;
        if bytes.len() > 64 * 1024 * 1024 {
            return Err(range_write_error(
                "native range catalogue byte bound exceeded",
            ));
        }
        Ok(bytes)
    }
    pub(crate) fn require_abort_catalogue_identity(
        root: &Path,
        cluster: &ClusterId,
        node: &ClusterNodeId,
        store_id: Uuid,
    ) -> Result<()> {
        let bytes = Self::read_bounded_abort_catalogue(&root.join(DEFAULT_RANGE_WRITE_LOG))
            .map_err(|e| match e {
                BicDbError::Io(ref io) if io.kind() == std::io::ErrorKind::NotFound => {
                    BicDbError::NativeRangeCatalogueCustodyMissing
                }
                other => range_write_error(format!(
                    "registered native range catalogue unavailable; never reset: {other}"
                )),
            })?;
        if bytes.len() > 64 * 1024 * 1024 {
            return Err(range_write_error(
                "native range catalogue byte bound exceeded",
            ));
        }
        let catalogue = serde_json::from_slice::<RangeWriteEnvelope>(&bytes)?.verify()?;
        if &catalogue.cluster_id != cluster
            || &catalogue.node_id != node
            || catalogue.native_abort_protocol.as_ref().map(|p| p.store_id) != Some(store_id)
        {
            return Err(range_write_error(
                "actual protected native range catalogue StoreID/domain differs",
            ));
        }
        Ok(())
    }
    pub(crate) fn initialize_abort_catalogue_identity(
        pending: &crate::db::NativeAbortCatalogueBootstrap<'_, '_>,
    ) -> Result<()> {
        let (root, cluster, node, store_id, writer_enforced) = pending.require_current()?;
        let root = root.as_path();
        let cluster = &cluster;
        let node = &node;
        if store_id.is_nil() {
            return Err(range_write_error("nil native range catalogue StoreID"));
        }
        let _owner = Self::abort_catalogue_owner(root)?;
        let path = root.join(DEFAULT_RANGE_WRITE_LOG);
        if fs::metadata(&path).is_ok_and(|m| m.len() > 64 * 1024 * 1024) {
            return Err(range_write_error(
                "native factory catalogue byte bound exceeded",
            ));
        }
        let (mut catalog, existing) = match fs::read(&path) {
            Ok(bytes) => {
                let old = serde_json::from_slice::<RangeWriteEnvelope>(&bytes)?.verify()?;
                if &old.cluster_id != cluster || &old.node_id != node {
                    return Err(range_write_error(
                        "fresh native catalogue belongs to another identity",
                    ));
                }
                if old.native_abort_protocol.as_ref().map(|p| p.store_id) != Some(store_id)
                    || old.native_writer_enforcement_version != writer_enforced.then_some(1)
                {
                    return Err(range_write_error("pending native catalogue requires SAME protected StoreUUID/writer profile; protocol-None is never fresh authority"));
                }
                if !old.ranges.is_empty()
                    || !old.recovery_fences.is_empty()
                    || !old.handoff_promises.is_empty()
                    || !old.image_install_intents.is_empty()
                    || !old.native_image_bases.is_empty()
                    || !old.backup_fences.is_empty()
                    || old
                        .sparse_committed_decisions
                        .as_ref()
                        .is_some_and(|r| !r.is_empty())
                    || old
                        .native_abort_protocol
                        .as_ref()
                        .is_some_and(|p| !p.ranges.is_empty())
                    || old
                        .installing_committed_certifications
                        .as_ref()
                        .is_some_and(|m| !m.is_empty())
                    || old
                        .installing_recovery_handovers
                        .as_ref()
                        .is_some_and(|m| !m.is_empty())
                    || old
                        .native_joint_handoffs
                        .as_ref()
                        .is_some_and(|m| !m.is_empty())
                {
                    return Err(range_write_error(
                        "actual factory cannot initialize over a used range catalogue",
                    ));
                }
                (old, true)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (
                RangeWriteCatalog {
                    format_version: NATIVE_ABORT_CATALOG_FORMAT,
                    native_writer_enforcement_version: writer_enforced.then_some(1),
                    cluster_id: cluster.clone(),
                    node_id: node.clone(),
                    ranges: BTreeMap::new(),
                    backup_fences: BTreeMap::new(),
                    handoff_promises: BTreeMap::new(),
                    image_install_intents: BTreeMap::new(),
                    recovery_fences: BTreeMap::new(),
                    native_image_bases: BTreeMap::new(),
                    sparse_committed_decisions: Some(BTreeMap::new()),
                    installing_committed_certifications: Some(BTreeMap::new()),
                    installing_recovery_handovers: Some(BTreeMap::new()),
                    native_joint_handoffs: None,
                    native_abort_protocol: None,
                    current_joint_recoveries: None,
                },
                false,
            ),
            Err(e) => return Err(e.into()),
        };
        catalog.format_version = catalog.format_version.max(NATIVE_ABORT_CATALOG_FORMAT);
        super::image_install_certification::ensure_installing_certification_maps(&mut catalog);
        catalog.native_abort_protocol = Some(NativeAbortProtocol {
            store_id,
            ranges: BTreeMap::new(),
        });
        catalog
            .sparse_committed_decisions
            .get_or_insert_with(BTreeMap::new);
        if writer_enforced {
            catalog.native_writer_enforcement_version = Some(1);
        }
        let envelope = RangeWriteEnvelope::new(catalog)?;
        envelope.clone().verify()?;
        pending.require_current()?;
        if existing {
            // Exact original Pending/raw15 retry only; re-sync unchanged bytes,
            // never adopt an arbitrary old empty catalogue or clear obligations.
            crate::storage::write_atomic(&path, &serde_json::to_vec_pretty(&envelope)?, true)?;
        } else {
            Self::write_new_native_catalogue(root, &envelope)?;
        }
        pending.require_current()?;
        Self::require_abort_catalogue_identity(root, cluster, node, store_id)
    }
    pub(crate) fn reconcile_actual_abort_control(&mut self, database: &crate::BicDb) -> Result<()> {
        self.require_actual_abort_catalogue(database)?;
        if database.native_abort_catalogue_store_id()?.is_none() {
            return Ok(());
        }
        database.reconcile_native_abort_no_effect_slots()?;
        let actual = database.native_abort_slot_inventory()?;
        let native_birth = database.current_native_abort_birth_identity()?;
        let before = self.catalog.native_abort_protocol.clone();
        let was_uncertain = self.recovery_persistence_uncertain;
        // Importing restrictive native facts still mutates the in-memory
        // catalogue. Retain refusal across every validation/publication error;
        // a successful import must not clear earlier unrelated uncertainty.
        self.recovery_persistence_uncertain = true;
        let protocol = self
            .catalog
            .native_abort_protocol
            .as_mut()
            .ok_or_else(|| range_write_error("abort control lacks registered catalogue"))?;
        for record in actual {
            let range = protocol
                .ranges
                .entry(record.command.range_id)
                .or_insert_with(|| NativeAbortRange {
                    domain: record.domain.clone(),
                    native_birth_id: native_birth.0,
                    native_birth_sha256: native_birth.1.clone(),
                    start_native_index: record.predecessor_index,
                    start_native_history_sha256: record.predecessor_history_sha256.clone(),
                    slots: BTreeMap::new(),
                });
            let slot = range
                .slots
                .entry(record.command.index)
                .or_insert_with(|| NativeAbortSlot {
                    domain: record.domain.clone(),
                    command_id: record.command.command_id.clone(),
                    command_sha256: record.command.checksum_sha256.clone(),
                    transaction_id: record.command.transaction_id,
                    original_epoch: record.command.range_epoch,
                    original_leader: record.command.leader_node_id.clone(),
                    ever_commit: false,
                    no_effect_sha256: None,
                    promise: None,
                    resolved_native_receipt_sha256: None,
                });
            if slot.domain != record.domain
                || slot.command_sha256 != record.command.checksum_sha256
                || slot.command_id != record.command.command_id
                || (slot.ever_commit && !record.ever_commit)
                || slot.no_effect_sha256.is_some()
                    && slot.no_effect_sha256 != record.no_effect_sha256
            {
                return Err(range_write_error("range catalogue control contradicts actual protected native slot; promise reconciliation requires actual audit"));
            }
            if let Some(promise) = database.observe_actual_native_abort_promise(
                record.command.range_id,
                record.command.index,
            )? {
                let actual = NativeAbortPromiseRecord {
                    candidate_sha256: promise.candidate_sha256,
                    command_sha256: promise.command_sha256,
                    promised_index: promise.range_index,
                    first_recovery_nonce: promise.first_scope.recovery_nonce,
                };
                if slot.promise.as_ref().is_some_and(|old| old != &actual) {
                    return Err(range_write_error(
                        "protected native promise contradicts catalogue",
                    ));
                }
                slot.promise = Some(actual);
            } else if slot.promise.is_some() {
                return Err(range_write_error(
                    "catalogue promise lacks actual native-WAL audit",
                ));
            }
            slot.ever_commit = record.ever_commit;
            slot.no_effect_sha256 = record.no_effect_sha256;
        }
        if before != self.catalog.native_abort_protocol {
            // This constructor-only write imports restrictive facts from the
            // actual protected native journal, before any host policy/ACK.
            self.persist_verified_open_catalog()?;
        }
        self.recovery_persistence_uncertain = was_uncertain;
        Ok(())
    }

    /// Compare the actual protected slot inventory with this SAME Store mirror.
    /// A retained candidate is an audit, not the selected global payload. Its
    /// permanent vote survives independently proven materialization at the slot.
    pub(crate) fn require_actual_abort_controls_covered(
        &self,
        db: &crate::BicDb,
        range_id: RangeId,
        actual_native_r: u64,
    ) -> Result<()> {
        self.require_actual_abort_controls_read(
            db,
            range_id,
            actual_native_r,
            AbortReadValidation::Standalone,
        )
    }
    pub(crate) fn require_actual_abort_controls_in_read_scope(
        &self,
        scope: &crate::db::NativeServingObservationScope<'_>,
    ) -> Result<()> {
        let db = scope.database();
        scope.require_database_store(db, self)?;
        let (range, native_r) = scope.actual_range_point();
        self.require_actual_abort_controls_read(
            db,
            range,
            native_r,
            AbortReadValidation::Serving(scope),
        )
    }
    fn require_actual_abort_controls_read(
        &self,
        db: &crate::BicDb,
        range_id: RangeId,
        actual_native_r: u64,
        read: AbortReadValidation<'_, '_>,
    ) -> Result<()> {
        // Compare the Store against the very observation used to read the
        // slots and promises. Entry and exit each take their own observation.
        let identity = db.observe_native_abort_slot_identity()?;
        self.require_actual_abort_store_id(identity.as_ref().map(|identity| identity.store_id()))?;
        let Some(identity) = identity else {
            return Ok(());
        };
        let actual = db.native_abort_slot_inventory_for(&identity)?;
        let actual = actual
            .iter()
            .filter(|r| r.command.range_id == range_id)
            .collect::<Vec<_>>();
        let mirror = self
            .catalog
            .native_abort_protocol
            .as_ref()
            .and_then(|p| p.ranges.get(&range_id));
        if mirror.map_or(0, |r| r.slots.len()) != actual.len() {
            return Err(range_write_error(
                "actual protected abort inventory differs from range catalogue",
            ));
        }
        read.history(
            db,
            range_id,
            actual_native_r,
            actual.iter().map(|r| r.command.index),
        )?;
        for record in actual {
            let slot = mirror
                .and_then(|r| r.slots.get(&record.command.index))
                .ok_or_else(|| {
                    range_write_error("protected writer-start absent from catalogue mirror")
                })?;
            if record.command.index > actual_native_r
                || slot.domain != record.domain
                || slot.command_id != record.command.command_id
                || slot.command_sha256 != record.command.checksum_sha256
                || slot.transaction_id != record.command.transaction_id
                || slot.original_epoch != record.command.range_epoch
                || slot.original_leader != record.command.leader_node_id
                || slot.ever_commit != record.ever_commit
                || slot.no_effect_sha256 != record.no_effect_sha256
            {
                return Err(range_write_error(format!(
                    "native read/ready has unresolved or mismatched protected slot control: range={range_id} index={} actualR={actual_native_r} domain_match={} command_match={} ever_commit_mirror={} native={} no_effect_match={}",
                    record.command.index, slot.domain == record.domain,
                    slot.command_id == record.command.command_id && slot.command_sha256 == record.command.checksum_sha256,
                    slot.ever_commit, record.ever_commit, slot.no_effect_sha256 == record.no_effect_sha256,
                )));
            }
            if let Some(expected) = &slot.resolved_native_receipt_sha256 {
                read.receipt(db, range_id, record.command.index, expected)?;
            }
            let promise = db.observe_actual_native_abort_promise_for(
                &identity,
                range_id,
                record.command.index,
            )?;
            match (&slot.promise, promise) {
                (None, None) => {}
                (Some(saved), Some(actual))
                    if saved.candidate_sha256 == actual.candidate_sha256
                        && saved.command_sha256 == actual.command_sha256
                        && saved.promised_index == actual.range_index
                        && saved.first_recovery_nonce == actual.first_scope.recovery_nonce => {}
                _ => {
                    return Err(range_write_error(
                        "actual permanent abort audit/catalogue differs",
                    ))
                }
            }
        }
        Ok(())
    }
    pub(crate) fn require_actual_abort_catalogue(&self, database: &crate::BicDb) -> Result<()> {
        self.require_actual_abort_store_id(database.native_abort_catalogue_store_id()?)
    }
    fn require_actual_abort_store_id(&self, actual: Option<Uuid>) -> Result<()> {
        if actual
            != self
                .catalog
                .native_abort_protocol
                .as_ref()
                .map(|p| p.store_id)
        {
            return Err(range_write_error(
                "actual native range catalogue/open identity changed",
            ));
        }
        Ok(())
    }
    pub(crate) fn requires_native_abort_tracking(&self) -> Result<bool> {
        crate::format::native_abort_history_active(&self.root)
    }
    /// Read-only. The lowest writer-start slot of this range above the
    /// given native index: a command of this node that started and is not
    /// covered by the native prefix. It grants and resolves nothing.
    pub(crate) fn native_abort_start_beyond(
        &self,
        range_id: RangeId,
        native_index: u64,
    ) -> Option<u64> {
        self.catalog
            .native_abort_protocol
            .as_ref()
            .and_then(|protocol| protocol.ranges.get(&range_id))
            .and_then(|range| {
                range
                    .slots
                    .range(native_index.saturating_add(1)..)
                    .next()
                    .map(|(index, _)| *index)
            })
    }
    pub(crate) fn has_native_abort_attempt(&self, command: &RangeWriteCommand) -> Result<bool> {
        let slot = self
            .catalog
            .native_abort_protocol
            .as_ref()
            .and_then(|p| p.ranges.get(&command.range_id))
            .and_then(|r| r.slots.get(&command.index));
        if let Some(slot) = slot {
            if slot.command_sha256 != command.checksum_sha256
                || slot.command_id != command.command_id
            {
                return Err(range_write_error(
                    "native abort writer-start belongs to another command at this slot",
                ));
            }
        }
        Ok(slot.is_some())
    }
    pub(crate) fn start_native_abort_attempt(
        &mut self,
        database: &crate::BicDb,
        native: &NativeRecoveryAdmission,
        source: &SourceRangeImageLineage,
        range: &RangeDescriptor,
        command: &RangeWriteCommand,
        authority: &RangeMutationAuthority<'_>,
    ) -> Result<NativePrepareOnlyRejection> {
        native.require_current(database)?;
        if native.abort_protocol_version() != 1
            || native.writer_enforcement_version() != 1
            || native.metadata_initialization_version() != 1
        {
            return Err(range_write_error(
                "old native birth lacks from-birth abort eligibility",
            ));
        }
        self.require_actual_abort_catalogue(database)?;
        self.require_native_catalog_durability(database.data_path())?;
        self.require_no_active_recovery(range.id)?;
        self.require_no_image_install(range.id)?;
        validate_native_recovery_command_size(command)?;
        command.validate()?;
        if self.catalog.node_id != *native.local_node_id()
            || self.catalog.cluster_id != *native.cluster_id()
            || command.range_id != range.id
            || command.range_epoch != range.epoch
            || command.leader_node_id != range.leader
        {
            return Err(range_write_error(
                "native abort start actual identity/command differs",
            ));
        }
        // The same service prepared this actual no-Pending lineage. The
        // protected writer-start revalidates the full contract and directly
        // checks for Pending under the journal before it publishes.
        let domain = NativeAbortDomain::from_source(source, range)?;
        let progress = self.progress(range.id);
        if progress.last_index != source.range_index()
            || progress.resolved_through != source.range_index()
            || command.index
                != source
                    .range_index()
                    .checked_add(1)
                    .ok_or_else(|| range_write_error("native index exhausted"))?
        {
            return Err(range_write_error(
                "untracked/unfinished slots cannot acquire an abort writer-start fence",
            ));
        }
        if let Some(existing) = self
            .catalog
            .native_abort_protocol
            .as_ref()
            .and_then(|p| p.ranges.get(&range.id))
        {
            if (existing.domain != domain
                && existing.slots.keys().any(|i| *i > source.range_index()))
                || existing.native_birth_id != native.birth_id()
                || existing.native_birth_sha256 != native.birth_sha256()
                || existing.slots.len() >= MAX_ABORT_SLOTS
                || existing.slots.contains_key(&command.index)
            {
                return Err(range_write_error(
                    "native abort start domain changed or permanent slot bound reached",
                ));
            }
        }
        if self.catalog.image_install_intents.values().any(|i| {
            matches!(
                i.source_purpose,
                crate::distribution_range_image::RangeImageSourcePurposeV1::CurrentVoterRepair
            ) && i.protected_proposal.is_none()
        }) {
            return Err(range_write_error(
                "abort format upgrade cannot invalidate another legacy image intent",
            ));
        }
        database.start_native_abort_slot(
            command,
            &domain,
            source,
            range,
            self.catalog.ranges.get(&range.id).map(|r| &r.entries),
            authority,
        )?;
        crate::format::enable_native_abort_history(&self.root)?;
        self.catalog.format_version = self.catalog.format_version.max(NATIVE_ABORT_CATALOG_FORMAT);
        self.catalog
            .sparse_committed_decisions
            .get_or_insert_with(BTreeMap::new);
        let record = self
            .catalog
            .native_abort_protocol
            .as_mut()
            .ok_or_else(|| range_write_error("native birth lacks registered abort catalogue"))?
            .ranges
            .entry(range.id)
            .or_insert_with(|| NativeAbortRange {
                domain: domain.clone(),
                native_birth_id: native.birth_id(),
                native_birth_sha256: native.birth_sha256().into(),
                start_native_index: source.range_index(),
                start_native_history_sha256: source.logical_history_sha256().into(),
                slots: BTreeMap::new(),
            });
        // The only advancing domain is the actual protected effective native
        // lineage after every prior slot is physically covered. Old slot
        // domains/audits stay intact; metadata alone cannot authorize this.
        record.domain = domain.clone();
        record.slots.insert(
            command.index,
            NativeAbortSlot {
                domain: domain.clone(),
                command_id: command.command_id.clone(),
                command_sha256: command.checksum_sha256.clone(),
                transaction_id: command.transaction_id,
                original_epoch: command.range_epoch,
                original_leader: command.leader_node_id.clone(),
                ever_commit: false,
                no_effect_sha256: None,
                promise: None,
                resolved_native_receipt_sha256: None,
            },
        );
        self.persist_recovery_catalog()?;
        Ok(NativePrepareOnlyRejection {
            command: command.clone(),
            domain,
            native_birth_id: native.birth_id(),
            native_birth_sha256: native.birth_sha256().into(),
            database_incarnation: native.database_incarnation().into(),
            store_open_id: self.open_id,
            predecessor_index: source.range_index(),
            predecessor_history_sha256: source.logical_history_sha256().into(),
            local_data_visibility: source.actual_local_visibility_sequence(),
            mutation: None,
        })
    }
    pub(super) fn require_no_native_abort_promise(&self, range: RangeId, index: u64) -> Result<()> {
        if self
            .catalog
            .native_abort_protocol
            .as_ref()
            .and_then(|p| p.ranges.get(&range))
            .and_then(|r| r.slots.get(&index))
            .is_some_and(|s| s.promise.is_some())
        {
            return Err(range_write_error(
                "permanent slot-wide native AbortPromise refuses Commit/Certify/Apply",
            ));
        }
        Ok(())
    }
    pub(crate) fn preflight_actual_native_commit_entry(
        &self,
        command: &RangeWriteCommand,
    ) -> Result<()> {
        self.require_native_writer_command(command)?;
        self.require_durable_recovery_catalog()?;
        self.require_no_image_install(command.range_id)?;
        self.require_no_active_recovery(command.range_id)?;
        self.preflight_native_commit_slot(command)?;
        self.require_no_native_abort_promise(command.range_id, command.index)?;
        match self
            .catalog
            .ranges
            .get(&command.range_id)
            .and_then(|r| r.entries.get(&command.index))
        {
            Some(entry)
                if entry.command == *command
                    && matches!(
                        entry.state,
                        RangeWriteState::Prepared
                            | RangeWriteState::Committed
                            | RangeWriteState::QuorumCommitted
                            | RangeWriteState::Applied
                    ) =>
            {
                Ok(())
            }
            _ => Err(range_write_error(
                "native Commit vote has no matching actual non-aborted retained entry",
            )),
        }
    }
    pub(super) fn preflight_native_commit_slot(&self, command: &RangeWriteCommand) -> Result<()> {
        if let Some(protocol) = &self.catalog.native_abort_protocol {
            let slot = protocol
                .ranges
                .get(&command.range_id)
                .and_then(|r| r.slots.get(&command.index))
                .ok_or_else(|| {
                    range_write_error("untracked slot lacks durable native writer-start evidence")
                })?;
            if slot.command_sha256 != command.checksum_sha256
                || slot.command_id != command.command_id
                || slot.promise.is_some()
                || slot.no_effect_sha256.is_some()
            {
                return Err(range_write_error(
                    "native Commit conflicts with permanent slot/no-effect control",
                ));
            }
        }
        Ok(())
    }
    pub(super) fn mark_native_ever_commit(&mut self, command: &RangeWriteCommand) -> Result<()> {
        if let Some(protocol) = self.catalog.native_abort_protocol.as_mut() {
            let slot = protocol.ranges.get_mut(&command.range_id).and_then(|r| r.slots.get_mut(&command.index))
                .ok_or_else(|| range_write_error("old/untracked native slot cannot be retroactively committed by abort-aware writer"))?;
            if slot.command_sha256 != command.checksum_sha256
                || slot.command_id != command.command_id
                || slot.promise.is_some()
                || slot.no_effect_sha256.is_some()
            {
                return Err(range_write_error(
                    "native commit conflicts with immutable abort slot/no-effect intent",
                ));
            }
            slot.ever_commit = true;
        }
        Ok(())
    }
    pub(crate) fn finish_native_prepare_only_rejection(
        &mut self,
        database: &crate::BicDb,
        rejected: NativePrepareOnlyRejection,
        no_effect: &crate::db::NativeTransactionNoEffect,
    ) -> Result<()> {
        no_effect.require_rejection(database, &rejected)?;
        self.require_native_catalog_durability(database.data_path())?;
        if self.open_id != rejected.store_open_id {
            return Err(range_write_error("abort origin Store was reopened"));
        }
        let slot = self
            .catalog
            .native_abort_protocol
            .as_ref()
            .and_then(|p| p.ranges.get(&rejected.command.range_id))
            .and_then(|r| r.slots.get(&rejected.command.index))
            .ok_or_else(|| range_write_error("actual aborted attempt writer-start is absent"))?;
        if slot.ever_commit
            || slot.promise.is_some()
            || slot.command_sha256 != rejected.command.checksum_sha256
        {
            return Err(range_write_error(
                "prepare-only cleanup cannot overwrite Commit/promise/another command",
            ));
        }
        let receipt = database.persist_native_transaction_no_effect(&rejected, no_effect)?;
        let slot = self
            .catalog
            .native_abort_protocol
            .as_mut()
            .unwrap()
            .ranges
            .get_mut(&rejected.command.range_id)
            .unwrap()
            .slots
            .get_mut(&rejected.command.index)
            .unwrap();
        slot.no_effect_sha256 = Some(receipt);
        self.persist_recovery_catalog()
    }
}

impl RangeWriteStore {
    /// REOPENED origin only. The candidate checksum of this node's own
    /// unfinished slot `index`: the existing Core no-effect intent, or a new
    /// one when the raw log holds exactly a Prepared entry for the slot's
    /// command as the first unresolved index and the mirrored slot shows no
    /// Commit vote, no promise and no intent. The Core producer re-proves the
    /// slot from its protected journal (`persist_reopened_native_no_effect`).
    pub(crate) fn reopened_native_abort_candidate(
        &mut self,
        database: &crate::BicDb,
        range: &RangeDescriptor,
        command: &RangeWriteCommand,
        authority: &RangeMutationAuthority<'_>,
    ) -> Result<String> {
        if let Some(existing) = self.reopened_native_abort_slot(database, range, command)? {
            return Ok(existing);
        }
        let receipt = database.persist_reopened_native_no_effect(
            command,
            &self.catalog.node_id,
            range,
            authority,
        )?;
        let slot = self
            .catalog
            .native_abort_protocol
            .as_mut()
            .and_then(|p| p.ranges.get_mut(&range.id))
            .and_then(|r| r.slots.get_mut(&command.index))
            .ok_or_else(|| range_write_error("reopened abort slot vanished"))?;
        slot.no_effect_sha256 = Some(receipt.clone());
        self.persist_recovery_catalog()?;
        Ok(receipt)
    }
    /// The raw/mirror shape check of `reopened_native_abort_candidate`:
    /// `Some` with the existing intent's checksum, `None` when one may be
    /// produced, an error for every other state.
    pub(crate) fn reopened_native_abort_slot(
        &self,
        database: &crate::BicDb,
        range: &RangeDescriptor,
        command: &RangeWriteCommand,
    ) -> Result<Option<String>> {
        self.require_native_catalog_durability(database.data_path())?;
        self.require_actual_abort_catalogue(database)?;
        let progress = self.progress(range.id);
        let raw = self
            .catalog
            .ranges
            .get(&range.id)
            .and_then(|r| r.entries.get(&command.index));
        // Either the raw log holds exactly this Prepared command as its only
        // unresolved entry, or the process ended between the writer-start
        // and the local Prepare and the raw log holds nothing at the index
        // (no Prepare can then have been sent: the local one precedes them).
        let prepared = progress.last_index == command.index
            && raw.is_some_and(|e| e.state == RangeWriteState::Prepared && e.command == *command);
        let unprepared = progress.last_index.checked_add(1) == Some(command.index) && raw.is_none();
        if progress.resolved_through.checked_add(1) != Some(command.index)
            || !(prepared || unprepared)
        {
            return Err(range_write_error(
                "reopened abort requires exactly one Prepared first unresolved entry, or none after the writer-start",
            ));
        }
        let slot = self
            .catalog
            .native_abort_protocol
            .as_ref()
            .and_then(|p| p.ranges.get(&range.id))
            .and_then(|r| r.slots.get(&command.index))
            .ok_or_else(|| range_write_error("reopened abort slot absent from the catalogue"))?;
        if slot.ever_commit
            || slot.promise.is_some()
            || slot.command_sha256 != command.checksum_sha256
            || slot.command_id != command.command_id
        {
            return Err(range_write_error(
                "reopened abort slot shows a Commit vote, a promise or another command",
            ));
        }
        // An earlier attempt of this open, or of an earlier one, may already
        // have published it; the candidate observation re-proves it.
        Ok(slot.no_effect_sha256.clone())
    }
}

/// Local evidence constructors are private to actual Store methods. The
/// projection and original clock cannot be replaced by a caller's new request.
#[derive(Debug)]
pub(crate) struct LocalAbortCandidate {
    reply: crate::distribution_range_recovery::native_abort::NativeAbortCandidateReply,
    cancellation: CancellationToken,
}
impl LocalAbortCandidate {
    pub(crate) fn into_evidence(
        self,
    ) -> (
        crate::distribution_range_recovery::native_abort::NativeAbortCandidateReply,
        CancellationToken,
    ) {
        (self.reply, self.cancellation)
    }
}
#[derive(Debug)]
pub(crate) struct LocalAbortPromise {
    reply: crate::distribution_range_recovery::native_abort::NativeAbortPromiseReply,
    cancellation: CancellationToken,
}
impl LocalAbortPromise {
    pub(crate) fn into_evidence(
        self,
    ) -> (
        crate::distribution_range_recovery::native_abort::NativeAbortPromiseReply,
        CancellationToken,
    ) {
        (self.reply, self.cancellation)
    }
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum JointAbortRole {
    Observer(Uuid),
    Mutation(Uuid),
}

/// Same-call protected abort fact. Minted only from an actual Active fence,
/// live role, original writer and runtime-owned freeze before Controlled work.
pub(crate) struct FencedNativeJointAbort<'a> {
    database: &'a crate::BicDb,
    frozen: &'a FrozenRangeMutationPermit,
    scope: &'a RecoveryFenceScope,
    index: u64,
    role: JointAbortRole,
    store_open: Uuid,
    fact: crate::db::NativeCurrentJointRecoveryDomain,
}
impl FencedNativeJointAbort<'_> {
    pub(crate) fn data(&self) -> &crate::distribution_range_handoff::NativeJointDecisionData {
        self.fact.data()
    }

    fn require_identity(
        &self,
        db: &crate::BicDb,
        scope: &RecoveryFenceScope,
        index: u64,
        role: JointAbortRole,
        range: &RangeDescriptor,
    ) -> Result<()> {
        if !std::ptr::eq(self.database, db)
            || self.scope != scope
            || self.index != index
            || self.role != role
            || scope.freeze_owner()? != self.frozen.owner()
        {
            return Err(range_write_error(
                "fenced joint Abort proof changed DB/role/scope/slot",
            ));
        }
        let writer = self
            .fact
            .original_writer()
            .upgrade()
            .ok_or_else(|| range_write_error("fenced joint Abort original writer ended"))?;
        writer.require_store(db.data_path(), self.store_open)?;
        #[cfg(feature = "tls-replication")]
        {
            let _ = range;
            db.borrow_original_native_writer_identity(writer)?;
        }
        #[cfg(not(feature = "tls-replication"))]
        writer.require_database(db, range)?;
        Ok(())
    }

    pub(crate) fn require_observer(
        &self,
        db: &crate::BicDb,
        role: &RecoveryObservationRoleAdmission,
        request: &crate::distribution_range_recovery::NativeAbortRequest,
    ) -> Result<()> {
        role.require_scope(&request.scope)?;
        self.require_identity(
            db,
            &request.scope,
            request.range_index,
            JointAbortRole::Observer(role.metadata_context_id()),
            role.current_range(),
        )?;
        db.range_mutation_gate()
            .validate_quiescent_frozen(request.scope.range_id, self.frozen)
    }

    pub(crate) fn require_mutation(
        &self,
        db: &crate::BicDb,
        role: &RecoveryRoleAdmission,
        scope: &RecoveryFenceScope,
        index: u64,
        authority: &RangeMutationAuthority<'_>,
    ) -> Result<()> {
        scope.require_role(role)?;
        self.require_identity(
            db,
            scope,
            index,
            JointAbortRole::Mutation(role.context_id()),
            role.current_range(),
        )?;
        let RangeMutationAuthority::Controlled(controlled) = authority else {
            return Err(range_write_error(
                "fenced joint Abort requires its actual Controlled lease",
            ));
        };
        let gate = db.range_mutation_gate();
        gate.validate_frozen(scope.range_id, self.frozen)?;
        gate.validate_controlled(scope.range_id, controlled)
    }
}

impl RangeWriteStore {
    fn observe_fenced_joint_abort<'a>(
        &self,
        db: &'a crate::BicDb,
        scope: &'a RecoveryFenceScope,
        frozen: &'a FrozenRangeMutationPermit,
        index: u64,
        role: JointAbortRole,
        parent: &CancellationToken,
    ) -> Result<FencedNativeJointAbort<'a>> {
        self.require_durable_recovery_catalog()?;
        self.require_active_recovery_scope_record(scope)?;
        let fact = self.require_fenced_current_joint_scope_domain(db, scope, frozen, parent)?;
        if index <= fact.data().range_index() {
            return Err(range_write_error(
                "new joint NoData cannot reinterpret original closed slots",
            ));
        }
        Ok(FencedNativeJointAbort {
            database: db,
            frozen,
            scope,
            index,
            role,
            store_open: self.open_id,
            fact,
        })
    }

    pub(crate) fn prepare_joint_abort_mutation<'a>(
        &self,
        db: &'a crate::BicDb,
        role: &RecoveryRoleAdmission,
        request: &'a crate::distribution_range_recovery::NativeAbortRequest,
        frozen: &'a FrozenRangeMutationPermit,
        parent: &CancellationToken,
    ) -> Result<Option<FencedNativeJointAbort<'a>>> {
        if !matches!(
            request.scope.purpose,
            MetadataRecoveryRolePurpose::CurrentJointRecovery { .. }
        ) {
            return Ok(None);
        }
        request.scope.require_role(role)?;
        let fact = self.observe_fenced_joint_abort(
            db,
            &request.scope,
            frozen,
            request.range_index,
            JointAbortRole::Mutation(role.context_id()),
            parent,
        )?;
        fact.fact.require_role(role)?;
        parent.check()?;
        Ok(Some(fact))
    }

    fn require_abort_mutation_scope(
        &self,
        db: &crate::BicDb,
        native: &NativeRecoveryAdmission,
        role: &RecoveryRoleAdmission,
        request: &crate::distribution_range_recovery::NativeAbortRequest,
        joint: Option<&FencedNativeJointAbort<'_>>,
        authority: &RangeMutationAuthority<'_>,
    ) -> Result<()> {
        let scope = &request.scope;
        if !matches!(
            scope.purpose,
            MetadataRecoveryRolePurpose::CurrentJointRecovery { .. }
        ) {
            return self.require_recovery_scope(role, native, scope);
        }
        let joint = joint
            .ok_or_else(|| range_write_error("joint Abort lost its same-call fenced proof"))?;
        joint.require_mutation(db, role, scope, request.range_index, authority)?;
        self.require_durable_recovery_catalog()?;
        self.require_native_catalog_durability(db.data_path())?;
        self.require_native_writer_host_base()?;
        self.require_no_catalogue_image_install(scope.range_id)?;
        self.require_native_recovery_identity(role, native)?;
        self.require_active_recovery_scope_record(scope)?;
        if joint.store_open != self.open_id
            || self
                .selected_current_joint_scope(scope.range_id)?
                .is_none_or(|saved| !saved.same_session(scope))
            || self.catalog.recovery_fences[&scope.range_id].native_database_incarnation
                != native.database_incarnation()
            || self.catalog.backup_fences.contains_key(&scope.range_id)
        {
            return Err(range_write_error(
                "fenced joint Abort changed actual Store/active scope",
            ));
        }
        Ok(())
    }

    fn observe_abort_read_scope<'a>(
        &self,
        db: &'a crate::BicDb,
        native: &NativeRecoveryAdmission,
        role: &RecoveryObservationRoleAdmission,
        request: &'a crate::distribution_range_recovery::NativeAbortRequest,
        frozen: Option<&'a FrozenRangeMutationPermit>,
        parent: &CancellationToken,
    ) -> Result<Option<FencedNativeJointAbort<'a>>> {
        if !matches!(
            request.scope.purpose,
            MetadataRecoveryRolePurpose::CurrentJointRecovery { .. }
        ) {
            self.observe_fenced_recovery_history(role, native, &request.scope, None)?;
            return Ok(None);
        }
        let frozen = frozen.ok_or_else(|| {
            range_write_error("joint Abort observation requires its actual retained freeze")
        })?;
        self.observe_fenced_history_with_freeze(db, role, native, &request.scope, frozen, None)?;
        self.observe_fenced_joint_abort(
            db,
            &request.scope,
            frozen,
            request.range_index,
            JointAbortRole::Observer(role.metadata_context_id()),
            parent,
        )
        .map(Some)
    }

    pub(crate) fn observe_actual_abort_candidate(
        &self,
        db: &crate::BicDb,
        native: &NativeRecoveryAdmission,
        role: &crate::distribution_range_recovery::RecoveryObservationRoleAdmission,
        request: &crate::distribution_range_recovery::NativeAbortRequest,
        frozen: Option<&FrozenRangeMutationPermit>,
        parent: &CancellationToken,
    ) -> Result<LocalAbortCandidate> {
        let cancellation = request
            .cancellation(parent)?
            .child_with_deadline(role.deadline());
        let joint =
            self.observe_abort_read_scope(db, native, role, request, frozen, &cancellation)?;
        self.require_actual_abort_catalogue(db)?;
        let record = db.observe_actual_native_no_effect(native, role, request, joint.as_ref())?;
        let slot = self
            .catalog
            .native_abort_protocol
            .as_ref()
            .and_then(|p| p.ranges.get(&request.scope.range_id))
            .and_then(|r| r.slots.get(&request.range_index))
            .ok_or_else(|| {
                range_write_error("actual candidate slot absent from current catalogue")
            })?;
        if slot.ever_commit
            || slot.command_sha256 != record.command.checksum_sha256
            || slot.no_effect_sha256.as_deref() != Some(record.checksum_sha256())
        {
            return Err(range_write_error(
                "actual candidate/current catalogue disagree",
            ));
        }
        if let Some(joint) = joint.as_ref() {
            joint.require_observer(db, role, request)?;
        }
        cancellation.check()?;
        Ok(LocalAbortCandidate {
            reply: crate::distribution_range_recovery::native_abort::NativeAbortCandidateReply {
                request: request.clone(),
                record,
                node_id: self.catalog.node_id.clone(),
                member_incarnation: native.local_member_incarnation(),
                store_open_id: self.open_id,
                native_database_incarnation: native.database_incarnation().into(),
                observed_metadata_context_id: role.metadata_context_id(),
                observed_metadata_term: role.metadata_term(),
                observed_metadata_read_index: role.metadata_read_index(),
            },
            cancellation,
        })
    }
}

impl RangeWriteStore {
    pub(crate) fn promise_actual_native_abort(
        &mut self,
        db: &crate::BicDb,
        native: &NativeRecoveryAdmission,
        role: &RecoveryRoleAdmission,
        request: &crate::distribution_range_recovery::NativeAbortRequest,
        candidate: &crate::distribution_range_recovery::NativeAbortCandidateObservation,
        controlled: &ControlledFrozenMutationPermit,
        joint: Option<&FencedNativeJointAbort<'_>>,
        parent: &CancellationToken,
    ) -> Result<LocalAbortPromise> {
        use crate::distribution_range_recovery::native_abort::{
            NativeAbortPromiseDisposition, NativeAbortPromiseReply,
        };
        let cancellation = request
            .cancellation(parent)?
            .child_with_deadline(role.deadline());
        let authority = &RangeMutationAuthority::Controlled(controlled);
        self.require_abort_mutation_scope(db, native, role, request, joint, authority)?;
        self.require_actual_abort_catalogue(db)?;
        candidate.require_for_role(role, request)?;
        if let Some(joint) = joint {
            candidate.record().domain.require_protected_joint_data(
                joint.data(),
                &request.scope,
                request.range_index,
            )?;
        }
        let command = &candidate.record().command;
        let actual_slots = db.native_abort_slot_inventory()?;
        let old = actual_slots.iter().find(|s| {
            s.command.range_id == request.scope.range_id && s.command.index == request.range_index
        });
        let raw = self
            .catalog
            .ranges
            .get(&request.scope.range_id)
            .and_then(|r| r.entries.get(&request.range_index));
        let actual_committed =
            db.actual_native_abort_committed_command(native, role, request, joint, authority)?;
        let irreversible = actual_committed.or_else(|| {
            old.filter(|s| s.ever_commit)
                .map(|s| s.command.checksum_sha256.clone())
                .or_else(|| {
                    raw.filter(|e| {
                        matches!(
                            e.state,
                            RangeWriteState::Committed
                                | RangeWriteState::QuorumCommitted
                                | RangeWriteState::Applied
                        )
                    })
                    .map(|e| e.command.checksum_sha256.clone())
                })
        });
        let disposition = if let Some(command_sha256) = irreversible {
            NativeAbortPromiseDisposition::Irreversible { command_sha256 }
        } else {
            if old.is_none() {
                // The absence is meaningful ONLY inside this actual cap1,
                // from-birth registered StoreID and drained complete prefix.
                let source = db.current_native_range_source_lineage(request.scope.range_id)?;
                let domain = candidate.record().domain.clone();
                domain.require_recovery_source(&source, role)?;
                let progress = self.progress(request.scope.range_id);
                if domain != candidate.record().domain
                    || source.range_index().checked_add(1) != Some(request.range_index)
                    || progress.last_index != source.range_index()
                    || progress.resolved_through != source.range_index()
                {
                    return Err(range_write_error(
                        "absent abort slot lacks actual admitted complete writer-start history",
                    ));
                }
                if let Some(joint) = joint {
                    db.start_fenced_native_abort_slot(
                        command, &domain, &source, role, request, joint, authority,
                    )?;
                } else {
                    db.start_native_abort_slot(
                        command,
                        &domain,
                        &source,
                        role.current_range(),
                        None,
                        authority,
                    )?;
                }
                // Import the actual newly protected restrictive start. It
                // changes neither resolved/last counters nor data rows.
                self.reconcile_actual_abort_control(db)?;
            }
            let promise = db.persist_actual_native_abort_promise(
                native, role, request, candidate, joint, authority,
            )?;
            let slot = self
                .catalog
                .native_abort_protocol
                .as_mut()
                .and_then(|p| p.ranges.get_mut(&request.scope.range_id))
                .and_then(|r| r.slots.get_mut(&request.range_index))
                .ok_or_else(|| range_write_error("actual protected promise slot not mirrored"))?;
            let proposed = NativeAbortPromiseRecord {
                candidate_sha256: promise.candidate_sha256.clone(),
                command_sha256: promise.command_sha256.clone(),
                promised_index: promise.range_index,
                first_recovery_nonce: promise.first_scope.recovery_nonce,
            };
            if slot.promise.as_ref().is_some_and(|old| old != &proposed) {
                return Err(range_write_error("permanent native promise audit changed"));
            }
            slot.promise = Some(proposed);
            self.persist_recovery_catalog()?;
            NativeAbortPromiseDisposition::Permanent {
                promise_sha256: promise.checksum_sha256,
                original_candidate_sha256: promise.candidate_sha256,
                original_command_sha256: promise.command_sha256,
            }
        };
        if joint.is_some() {
            self.require_abort_mutation_scope(db, native, role, request, joint, authority)?;
        }
        cancellation.check()?;
        Ok(LocalAbortPromise {
            reply: NativeAbortPromiseReply {
                request: request.clone(),
                node_id: self.catalog.node_id.clone(),
                member_incarnation: native.local_member_incarnation(),
                store_open_id: self.open_id,
                native_database_incarnation: native.database_incarnation().into(),
                candidate_sha256: candidate.sha256().into(),
                native_birth_id: native.birth_id(),
                native_birth_sha256: native.birth_sha256().into(),
                abort_protocol_version: native.abort_protocol_version(),
                predecessor_index: candidate.record().predecessor_index(),
                predecessor_history_sha256: candidate.record().predecessor_history_sha256().into(),
                disposition,
                observed_metadata_context_id: role.context_id(),
                observed_metadata_term: role.metadata_term(),
                observed_metadata_read_index: role.metadata_read_index(),
            },
            cancellation,
        })
    }
}

impl RangeWriteStore {
    pub(crate) fn observe_existing_native_abort_promise(
        &self,
        db: &crate::BicDb,
        native: &NativeRecoveryAdmission,
        role: &crate::distribution_range_recovery::RecoveryObservationRoleAdmission,
        request: &crate::distribution_range_recovery::NativeAbortRequest,
        frozen: Option<&FrozenRangeMutationPermit>,
        parent: &CancellationToken,
    ) -> Result<LocalAbortPromise> {
        use crate::distribution_range_recovery::native_abort::{
            NativeAbortPromiseDisposition, NativeAbortPromiseReply,
        };
        let cancellation = request
            .cancellation(parent)?
            .child_with_deadline(role.deadline());
        let joint =
            self.observe_abort_read_scope(db, native, role, request, frozen, &cancellation)?;
        self.require_actual_abort_catalogue(db)?;
        if native.abort_protocol_version() != 1 || native.writer_enforcement_version() != 1 {
            return Err(range_write_error(
                "readonly abort observation needs actual from-birth eligibility",
            ));
        }
        let candidate_sha256 = request.candidate_sha256.as_ref().ok_or_else(|| {
            range_write_error(
                "readonly abort observation needs the selected actual candidate digest",
            )
        })?;
        let (promise, actual_slot) =
            db.observe_native_abort_promise_for_observer(native, role, request, joint.as_ref())?;
        let slot = self
            .catalog
            .native_abort_protocol
            .as_ref()
            .and_then(|p| p.ranges.get(&request.scope.range_id))
            .and_then(|r| r.slots.get(&request.range_index))
            .ok_or_else(|| {
                range_write_error("readonly promise is absent from the SAME Store mirror")
            })?;
        let saved = slot
            .promise
            .as_ref()
            .ok_or_else(|| range_write_error("readonly promise has no SAME Store audit"))?;
        if slot.ever_commit
            || slot.domain != promise.domain
            || slot.domain != actual_slot.domain
            || slot.command_id != actual_slot.command.command_id
            || slot.command_sha256 != actual_slot.command.checksum_sha256
            || slot.transaction_id != actual_slot.command.transaction_id
            || slot.original_epoch != actual_slot.command.range_epoch
            || slot.original_leader != actual_slot.command.leader_node_id
            || slot.no_effect_sha256 != actual_slot.no_effect_sha256
            || saved.candidate_sha256 != promise.candidate_sha256
            || saved.command_sha256 != promise.command_sha256
            || saved.promised_index != promise.range_index
            || saved.first_recovery_nonce != promise.first_scope.recovery_nonce
        {
            return Err(range_write_error(
                "readonly permanent promise/native mirror differs",
            ));
        }
        if self
            .catalog
            .ranges
            .get(&request.scope.range_id)
            .and_then(|r| r.entries.get(&request.range_index))
            .is_some_and(|e| {
                matches!(
                    e.state,
                    RangeWriteState::Committed
                        | RangeWriteState::QuorumCommitted
                        | RangeWriteState::Applied
                )
            })
        {
            return Err(range_write_error(
                "readonly abort vote contradicts a retained irreversible decision",
            ));
        }
        if let Some(joint) = joint.as_ref() {
            joint.require_observer(db, role, request)?;
        }
        cancellation.check()?;
        Ok(LocalAbortPromise {
            reply: NativeAbortPromiseReply {
                request: request.clone(),
                node_id: self.catalog.node_id.clone(),
                member_incarnation: native.local_member_incarnation(),
                store_open_id: self.open_id,
                native_database_incarnation: native.database_incarnation().into(),
                candidate_sha256: candidate_sha256.clone(),
                native_birth_id: native.birth_id(),
                native_birth_sha256: native.birth_sha256().into(),
                abort_protocol_version: native.abort_protocol_version(),
                predecessor_index: promise.predecessor_index,
                predecessor_history_sha256: promise.predecessor_history_sha256,
                disposition: NativeAbortPromiseDisposition::Permanent {
                    promise_sha256: promise.checksum_sha256,
                    original_candidate_sha256: promise.candidate_sha256,
                    original_command_sha256: promise.command_sha256,
                },
                observed_metadata_context_id: role.metadata_context_id(),
                observed_metadata_term: role.metadata_term(),
                observed_metadata_read_index: role.metadata_read_index(),
            },
            cancellation,
        })
    }
    pub(crate) fn preflight_native_abort_publication(
        &self,
        db: &crate::BicDb,
        native: &NativeRecoveryAdmission,
        role: &RecoveryRoleAdmission,
        quorum: &crate::distribution_range_recovery::NativeAbortQuorum,
        joint: Option<&FencedNativeJointAbort<'_>>,
        authority: &RangeMutationAuthority<'_>,
    ) -> Result<()> {
        quorum.require_recipient_role(role)?;
        self.require_abort_mutation_scope(db, native, role, quorum.request(), joint, authority)?;
        self.require_actual_abort_catalogue(db)?;
        quorum.candidate().record().domain.require_role(role)?;
        if let Some(joint) = joint {
            quorum
                .candidate()
                .record()
                .domain
                .require_protected_joint_data(
                    joint.data(),
                    &quorum.request().scope,
                    quorum.request().range_index,
                )?;
        }
        if self
            .catalog
            .handoff_promises
            .contains_key(&role.current_range().id)
            && joint.is_none()
            || self
                .catalog
                .backup_fences
                .contains_key(&role.current_range().id)
        {
            return Err(range_write_error(
                "ordinary same-voter abort cannot clear a handoff/backup promise",
            ));
        }
        if let Some(entry) = self
            .catalog
            .ranges
            .get(&role.current_range().id)
            .and_then(|r| r.entries.get(&quorum.request().range_index))
        {
            if matches!(
                entry.state,
                RangeWriteState::Committed
                    | RangeWriteState::QuorumCommitted
                    | RangeWriteState::Applied
            ) {
                return Err(range_write_error("local irreversible decision needs already-decided adoption, not a new abort vote"));
            }
        }
        Ok(())
    }
    pub(crate) fn mark_actual_native_abort_resolved(
        &mut self,
        db: &crate::BicDb,
        native: &NativeRecoveryAdmission,
        role: &RecoveryRoleAdmission,
        quorum: &crate::distribution_range_recovery::NativeAbortQuorum,
        receipt: &crate::db::NativeRecoveryAbortedReceipt,
        joint: Option<&FencedNativeJointAbort<'_>>,
        controlled: &ControlledFrozenMutationPermit,
    ) -> Result<()> {
        let authority = &RangeMutationAuthority::Controlled(controlled);
        self.preflight_native_abort_publication(db, native, role, quorum, joint, authority)?;
        receipt.require_current(db, role)?;
        let command = &quorum.candidate().record().command;
        if receipt.range_id() != command.range_id || receipt.range_index() != command.index {
            return Err(range_write_error(
                "native abort receipt describes another slot",
            ));
        }
        let progress = self.progress(command.range_id);
        if progress.resolved_through >= command.index {
            // Actual immutable Aborted history was checked above. Do not
            // rewind or reclassify any later catalogue entry on an old retry.
            return Ok(());
        }
        if progress.resolved_through.checked_add(1) != Some(command.index)
            || (progress.last_index != command.index
                && progress.last_index.checked_add(1) != Some(command.index))
        {
            return Err(range_write_error(
                "canonical abort cannot numerically repair a raw-prefix gap",
            ));
        }
        let log = self
            .catalog
            .ranges
            .entry(command.range_id)
            .or_insert_with(|| RangeWriteLog {
                current_epoch: role.current_range().epoch,
                last_index: 0,
                resolved_through: 0,
                compacted_through: 0,
                entries: BTreeMap::new(),
            });
        if let Some(entry) = log.entries.get_mut(&command.index) {
            if !matches!(
                entry.state,
                RangeWriteState::Prepared | RangeWriteState::Aborted
            ) {
                return Err(range_write_error(
                    "canonical abort conflicts with another local command; retain original audit",
                ));
            }
            entry.state = RangeWriteState::Aborted;
        } else {
            log.entries.insert(
                command.index,
                RangeWriteLogEntry {
                    command: command.clone(),
                    state: RangeWriteState::Aborted,
                },
            );
            log.last_index = command.index;
        }
        advance_resolved(log);
        let slot = self
            .catalog
            .native_abort_protocol
            .as_mut()
            .and_then(|p| p.ranges.get_mut(&command.range_id))
            .and_then(|r| r.slots.get_mut(&command.index))
            .ok_or_else(|| {
                range_write_error("actual native abort has no permanent slot control")
            })?;
        slot.resolved_native_receipt_sha256 = Some(receipt.decision_sha256().into());
        self.persist_recovery_catalog()?;
        if joint.is_some() {
            self.require_abort_mutation_scope(
                db,
                native,
                role,
                quorum.request(),
                joint,
                authority,
            )?;
            receipt.require_current(db, role)?;
        }
        Ok(())
    }
}

/// Test only: an admission that stops at a chosen point as if its process
/// ended there. It returns an outcome-unknown error WITHOUT a prepare-only
/// rejection, so no no-effect intent is written and the durable state is the
/// one a process death at that point leaves.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TestNativeAdmissionStop {
    AfterWriterStart,
    AfterLocalPrepare,
    AfterPrepareQuorum,
    /// Inside the origin's local Commit: after the protected slot is marked
    /// ever-Commit, before the raw Commit vote is persisted.
    AfterEverCommitMark,
    AfterLocalCommit,
    AfterCommitQuorum,
    /// In the origin's local application callback: after its native
    /// completion (Core WAL, certified native prefix, history leaf, pending
    /// deleted), before its raw log marks the command Applied.
    AfterNativeCompletion,
}
#[cfg(test)]
static TEST_NATIVE_ADMISSION_STOP: std::sync::Mutex<Option<(RangeId, TestNativeAdmissionStop)>> =
    std::sync::Mutex::new(None);
#[cfg(test)]
pub(crate) fn test_arm_native_admission_stop(range: RangeId, point: TestNativeAdmissionStop) {
    *TEST_NATIVE_ADMISSION_STOP.lock().unwrap() = Some((range, point));
}
/// True once per arming, for the armed range and point.
#[cfg(test)]
pub(crate) fn test_take_native_admission_stop(
    range: RangeId,
    point: TestNativeAdmissionStop,
) -> bool {
    let mut armed = TEST_NATIVE_ADMISSION_STOP.lock().unwrap();
    if *armed == Some((range, point)) {
        *armed = None;
        let mut freeze = TEST_FREEZE_HOT_RECOVERY_AFTER_STOP.lock().unwrap();
        if let Some((frozen, fired)) = freeze.as_mut() {
            *fired |= *frozen == range;
        }
        return true;
    }
    false
}
/// Test only: once the armed stop of `range` fires, the hot recovery of the
/// range's leader does nothing more until `test_thaw_hot_recovery`, as if
/// the process had ended at the stop (a real process death leaves no live
/// process that could recover the tail in place).
#[cfg(test)]
static TEST_FREEZE_HOT_RECOVERY_AFTER_STOP: std::sync::Mutex<Option<(RangeId, bool)>> =
    std::sync::Mutex::new(None);
#[cfg(test)]
pub(crate) fn test_freeze_hot_recovery_after_stop(range: RangeId) {
    *TEST_FREEZE_HOT_RECOVERY_AFTER_STOP.lock().unwrap() = Some((range, false));
}
#[cfg(test)]
pub(crate) fn test_hot_recovery_frozen(range: RangeId) -> bool {
    *TEST_FREEZE_HOT_RECOVERY_AFTER_STOP.lock().unwrap() == Some((range, true))
}
#[cfg(test)]
pub(crate) fn test_thaw_hot_recovery() {
    *TEST_FREEZE_HOT_RECOVERY_AFTER_STOP.lock().unwrap() = None;
}

#[cfg(test)]
static TEST_RETAINED_HOT_PUBLISH: std::sync::Mutex<BTreeMap<(Uuid, RangeId), bool>> =
    std::sync::Mutex::new(BTreeMap::new());

#[cfg(test)]
pub(crate) struct TestRetainedHotPublish((Uuid, RangeId));

#[cfg(test)]
impl TestRetainedHotPublish {
    pub(crate) fn new(bootstrap: Uuid, range: RangeId) -> Self {
        let key = (bootstrap, range);
        assert!(TEST_RETAINED_HOT_PUBLISH
            .lock()
            .unwrap()
            .insert(key, false)
            .is_none());
        Self(key)
    }

    pub(crate) fn reached_fully_activated_publish(&self) -> bool {
        TEST_RETAINED_HOT_PUBLISH.lock().unwrap()[&self.0]
    }
}

#[cfg(test)]
impl Drop for TestRetainedHotPublish {
    fn drop(&mut self) {
        TEST_RETAINED_HOT_PUBLISH.lock().unwrap().remove(&self.0);
    }
}

#[cfg(test)]
pub(crate) fn test_hold_retained_hot_publish(
    bootstrap: Uuid,
    range: RangeId,
    fully_activated: bool,
) -> bool {
    let mut retained = TEST_RETAINED_HOT_PUBLISH.lock().unwrap();
    if let Some(reached) = retained.get_mut(&(bootstrap, range)) {
        *reached |= fully_activated;
        return true;
    }
    false
}

#[cfg(test)]
pub(crate) fn test_native_admission_stop_armed() -> bool {
    TEST_NATIVE_ADMISSION_STOP.lock().unwrap().is_some()
}
