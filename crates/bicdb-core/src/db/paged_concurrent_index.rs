//! Durable ownership of a private ServerPaged B-tree baseline. Its entries
//! have no query authority. A completed baseline can enroll subsequent
//! ordinary commits and WAL replay while the index remains invalid.
use super::fts_build::{PagedBTreeBackfillBatch, PagedBTreeBackfillSource};
use super::*;
use crate::paged_collection::IndexEntryFormat;

mod drop;
mod publication;
mod validation;

#[cfg(test)]
pub(super) use drop::tests::seed_published;
pub use drop::ConcurrentDrop as PagedConcurrentIndexDrop;
pub use publication::Publication as PagedConcurrentIndexPublication;
#[cfg(test)]
pub(super) use tests::config as test_config;
pub use validation::{
    Batch as PagedConcurrentIndexValidationBatch, Validation as PagedConcurrentIndexValidation,
};

const VERSION: u32 = 1;

/// One live worker's exact source snapshot and cursor. The public index map
/// is never consulted when scanning. An interrupted worker must retire the
/// private generation before creating a fresh reservation and snapshot.
#[allow(dead_code)]
pub struct Baseline {
    reservation: Reservation,
    db_open_id: u64,
    source: Option<PagedBTreeBackfillSource>,
    after_id: Option<String>,
    limits: PagedBTreeBuildLimits,
    // The managed CREATE driver holds the Baseline through all phases.
    _live_sql_build: Option<LiveSqlBuild>,
}

#[derive(Debug, Default)]
pub(super) struct LiveSqlBuilds {
    runs: Mutex<FxHashSet<Uuid>>,
    changed: parking_lot::Condvar,
}

struct LiveSqlBuild {
    owners: Arc<LiveSqlBuilds>,
    run_id: Uuid,
}

impl Drop for LiveSqlBuild {
    fn drop(&mut self) {
        self.owners.runs.lock().remove(&self.run_id);
        self.owners.changed.notify_all();
    }
}

/// A detached wait for one managed CREATE lease. It carries no snapshot or
/// catalog authority. Callers must reauthorize the SQL operation after wake.
pub struct PagedConcurrentIndexBuildWait {
    owners: Arc<LiveSqlBuilds>,
    run_id: Uuid,
}

impl PagedConcurrentIndexBuildWait {
    pub fn wait(&self, cancellation: &CancellationToken) -> Result<()> {
        let mut runs = self.owners.runs.lock();
        while runs.contains(&self.run_id) {
            cancellation.check()?;
            self.owners
                .changed
                .wait_for(&mut runs, std::time::Duration::from_millis(10));
        }
        cancellation.check()
    }
}

#[allow(dead_code)]
pub struct BaselineBatch {
    run_id: Uuid,
    after_id: Option<String>,
    batch: PagedBTreeBackfillBatch,
}

#[allow(dead_code)]
impl Baseline {
    pub fn scan(&self, cancellation: &CancellationToken) -> Result<BaselineBatch> {
        cancellation.check()?;
        let source = self.source.as_ref().ok_or_else(|| {
            BicDbError::Index("private concurrent index baseline is complete".into())
        })?;
        let batch = source.scan(self.after_id.as_deref(), self.limits)?;
        cancellation.check()?;
        Ok(BaselineBatch {
            run_id: self.reservation.run_id,
            after_id: self.after_id.clone(),
            batch,
        })
    }

    /// Apply one batch under shared catalog access. None is end-of-scan, a
    /// worker-local fact that grants no visibility after reopen.
    pub fn apply(
        &mut self,
        db: &BicDb,
        batch: BaselineBatch,
        cancellation: &CancellationToken,
    ) -> Result<Option<u64>> {
        cancellation.check()?;
        let reservation = &self.reservation;
        if self.source.is_none()
            || self.after_id != batch.after_id
            || reservation.run_id != batch.run_id
            || db.owned_reservation(reservation)?.phase != Phase::Baseline
            || db
                .paged_records
                .as_ref()
                .is_none_or(|paged| !batch.batch.belongs_to_page_store(paged))
        {
            return Err(BicDbError::Index(
                "private concurrent index baseline batch lost its owner or cursor".into(),
            ));
        }
        db.ensure_writable("write concurrent index baseline")?;
        db.require_current_paged_concurrent_index(reservation)?;
        db.require_private_baseline_namespace(reservation)?;
        let Some(last_id) = batch.batch.last_id().map(str::to_owned) else {
            self.source = None;
            return Ok(None);
        };
        let definition = &reservation.definition;
        let durable = reservation.durable_definition();
        let indexed =
            batch
                .batch
                .apply_cancellable(db, definition, &durable, Some(cancellation), false)?;
        self.after_id = Some(last_id);
        Ok(Some(indexed))
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Phase {
    #[default]
    Reserved,
    Baseline,
    ReadyInvalid {
        after_commit_seq: u64,
    },
    ValidatedInvalid {
        after_commit_seq: u64,
        through_commit_seq: u64,
        page_snapshot_xmax: bicdb_page::Xid,
    },
    Published {
        after_commit_seq: u64,
        through_commit_seq: u64,
        page_snapshot_xmax: bicdb_page::Xid,
    },
    DropInvalid {
        after_commit_seq: u64,
        page_snapshot_xmax: bicdb_page::Xid,
    },
    DropDead {
        through_commit_seq: u64,
    },
    Retiring,
}

impl Phase {
    fn is_reserved(&self) -> bool {
        *self == Self::Reserved
    }

    fn has_private_baseline(self) -> bool {
        !matches!(self, Self::Reserved | Self::Published { .. })
    }

    fn is_published(self) -> bool {
        matches!(self, Self::Published { .. })
    }

    fn is_dropping(self) -> bool {
        matches!(self, Self::DropInvalid { .. } | Self::DropDead { .. })
    }

    fn validation_cut(self) -> Option<(u64, u64, bicdb_page::Xid)> {
        match self {
            Self::ValidatedInvalid {
                after_commit_seq,
                through_commit_seq,
                page_snapshot_xmax,
            }
            | Self::Published {
                after_commit_seq,
                through_commit_seq,
                page_snapshot_xmax,
            } => Some((after_commit_seq, through_commit_seq, page_snapshot_xmax)),
            _ => None,
        }
    }
}

/// SQL relation identity stored atomically with its private index run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PagedConcurrentSqlIndexIdentity {
    pub schema_name: String,
    pub index_name: String,
    pub index_oid: u32,
    pub table_oid: u32,
}

impl PagedConcurrentSqlIndexIdentity {
    fn validate(&self) -> Result<()> {
        if ![&self.schema_name, &self.index_name]
            .into_iter()
            .all(|name| !name.is_empty() && name.len() <= 63 && !name.contains('\0'))
            || self.index_oid == 0
            || self.table_oid == 0
            || self.index_oid == self.table_oid
        {
            return Err(BicDbError::FormatCompatibility(
                "invalid SQL concurrent index relation identity".into(),
            ));
        }
        Ok(())
    }
}

/// This origin enters the lifecycle at DropInvalid. The SQL catalog row
/// remains separate from the Core index catalog and needs its own cleanup.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct OrdinaryIndexDropOrigin {
    catalog_digest: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reservation {
    version: u32,
    run_id: Uuid,
    definition: IndexDefinition,
    backing_id: Uuid,
    physical_collection: String,
    physical_index: String,
    entry_format: IndexEntryFormat,
    // Only published SQL runs can replace their original CREATE generation.
    // DROP carries the same generation until its own reclamation is complete.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reindex_run_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ordinary_drop: Option<OrdinaryIndexDropOrigin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sql_identity: Option<PagedConcurrentSqlIndexIdentity>,
    #[serde(default, skip_serializing_if = "Phase::is_reserved")]
    phase: Phase,
}

impl Reservation {
    fn durable_definition(&self) -> PagedDurableIndexDef {
        PagedDurableIndexDef {
            name: self.effective_physical_index().into_owned(),
            fields: self.definition.fields.clone(),
            kind: IndexKind::BTree,
            predicate: None,
            entry_format: self.entry_format,
            unique: false,
            nulls_not_distinct: false,
        }
    }

    fn ready_after(&self) -> Option<u64> {
        match self.phase {
            Phase::ReadyInvalid { after_commit_seq }
            | Phase::DropInvalid {
                after_commit_seq, ..
            }
            | Phase::ValidatedInvalid {
                after_commit_seq, ..
            } => Some(after_commit_seq),
            _ => None,
        }
    }

    fn physical_name(run_id: Uuid) -> String {
        format!("cic.__btree.{run_id}")
    }

    fn effective_physical_index(&self) -> std::borrow::Cow<'_, str> {
        match self.reindex_run_id {
            Some(run) => std::borrow::Cow::Owned(format!("{}.__btree.{run}", self.definition.name)),
            None => std::borrow::Cow::Borrowed(&self.physical_index),
        }
    }

    fn owns_name(&self, name: &str) -> bool {
        self.definition.name.eq_ignore_ascii_case(name)
            || self.physical_index.eq_ignore_ascii_case(name)
            || self.reindex_run_id.is_some()
                && self.effective_physical_index().eq_ignore_ascii_case(name)
    }

    fn allows_alias(&self, logical: &str, physical: &str) -> bool {
        (!self.owns_name(logical) && !self.owns_name(physical))
            || (self.phase.is_published()
                && logical == self.definition.name
                && physical == self.effective_physical_index().as_ref())
    }

    pub(super) fn validate_catalog_binding(
        &self,
        indexes: &[IndexDefinition],
        bindings: &BTreeMap<String, String>,
    ) -> Result<()> {
        let mut matches = indexes
            .iter()
            .filter(|definition| self.owns_name(&definition.name));
        let expected = self.phase.is_published().then_some(&self.definition);
        if matches.next() != expected
            || matches.next().is_some()
            || (self.phase.is_published()
                && bindings.get(&self.definition.name).map(String::as_str)
                    != Some(self.effective_physical_index().as_ref()))
            || bindings
                .iter()
                .any(|(logical, physical)| !self.allows_alias(logical, physical))
        {
            return Err(BicDbError::FormatCompatibility(
                "paged concurrent index reservation collides with another index identity or lost its exact published binding"
                    .into(),
            ));
        }
        Ok(())
    }

    /// Compare exact generation ownership independently of catalog phase.
    #[doc(hidden)]
    pub fn same_run(&self, other: &Self) -> bool {
        self.run_id == other.run_id
            && self.definition == other.definition
            && self.backing_id == other.backing_id
            && self.physical_collection == other.physical_collection
            && self.physical_index == other.physical_index
            && self.reindex_run_id == other.reindex_run_id
            && self.ordinary_drop == other.ordinary_drop
            && self.entry_format == other.entry_format
            && self.sql_identity == other.sql_identity
            && self.version == other.version
    }

    fn validate(&self) -> Result<()> {
        if self.version != VERSION
            || self.run_id.is_nil()
            || self.backing_id.is_nil()
            || self.entry_format != IndexEntryFormat::V2
        {
            return Err(BicDbError::FormatCompatibility(
                "invalid paged concurrent index reservation identity".into(),
            ));
        }
        if let Some(origin) = &self.ordinary_drop {
            if !ordinary_drop_physical_name(&self.definition.name, &self.physical_index)
                || self.reindex_run_id.is_some()
                || self.sql_identity.is_none()
                || !self.phase.is_dropping()
                || origin.catalog_digest == [0; 32]
            {
                return Err(BicDbError::FormatCompatibility(
                    "invalid adopted ordinary index drop origin".into(),
                ));
            }
            validate_ordinary_drop_definition(&self.definition)?;
        } else if self.physical_index != Self::physical_name(self.run_id)
            || self
                .definition
                .name
                .eq_ignore_ascii_case(&self.physical_index)
        {
            return Err(BicDbError::FormatCompatibility(
                "invalid paged concurrent index generation identity".into(),
            ));
        }
        if let Some(run) = self.reindex_run_id {
            if run.is_nil()
                || run == self.run_id
                || !(self.phase.is_published() || self.phase.is_dropping())
                || self.sql_identity.is_none()
            {
                return Err(BicDbError::FormatCompatibility(
                    "invalid managed SQL index replacement generation".into(),
                ));
            }
        }
        if let Some((after_commit_seq, through_commit_seq, page_snapshot_xmax)) =
            self.phase.validation_cut()
        {
            if through_commit_seq < after_commit_seq || page_snapshot_xmax == 0 {
                return Err(BicDbError::FormatCompatibility(
                    "invalid concurrent index validation cut".into(),
                ));
            }
        }
        if (self.phase.is_published() || self.phase.is_dropping()) && self.sql_identity.is_none() {
            return Err(BicDbError::FormatCompatibility(
                "published or dropping concurrent index is missing its SQL identity".into(),
            ));
        }
        if matches!(
            self.phase,
            Phase::DropInvalid {
                page_snapshot_xmax: 0,
                ..
            }
        ) {
            return Err(BicDbError::FormatCompatibility(
                "concurrent index drop has an invalid reader cutoff".into(),
            ));
        }
        if let Some(identity) = &self.sql_identity {
            identity.validate()?;
        }
        validate_collection_name(&self.physical_collection)?;
        validate_definition(&self.definition)
    }
}

fn validate_definition(definition: &IndexDefinition) -> Result<()> {
    validate_index_definition(definition)?;
    if definition.kind != IndexKind::BTree
        || definition.unique
        || definition.predicate.is_some()
        || definition.exclusion.is_some()
        || definition.fields.iter().any(|field| match field {
            IndexField::Id | IndexField::Timestamp | IndexField::Geometry => false,
            IndexField::MetadataPath(path) => path.len() != 1 || path[0].is_empty(),
            _ => true,
        })
    {
        return Err(BicDbError::Unsupported(
            "concurrent index reservations require a nonunique plain B-tree definition".into(),
        ));
    }
    Ok(())
}

fn ordinary_drop_physical_name(logical: &str, physical: &str) -> bool {
    physical == logical
        || physical
            .strip_prefix(logical)
            .and_then(|suffix| suffix.strip_prefix(".__btree."))
            .and_then(|suffix| Uuid::parse_str(suffix).ok())
            .is_some_and(|run| !run.is_nil() && physical == format!("{logical}.__btree.{run}"))
}

fn validate_ordinary_drop_definition(definition: &IndexDefinition) -> Result<()> {
    validate_definition(definition)?;
    if definition.nulls_not_distinct
        || definition.fields.is_empty()
        || definition
            .fields
            .iter()
            .any(|field| !matches!(field, IndexField::MetadataPath(_)))
    {
        return Err(BicDbError::Unsupported(
            "ordinary concurrent index drop requires plain nonunique column B-tree keys".into(),
        ));
    }
    Ok(())
}

pub(super) fn take_reservations(
    catalog: &mut IndexCatalog,
    aliases: &BTreeMap<String, String>,
    features: &BTreeSet<String>,
    enabled: bool,
) -> Result<BTreeMap<String, Reservation>> {
    let mut reservations = BTreeMap::new();
    let mut names = BTreeSet::new();
    let mut active_collections = BTreeSet::new();
    let mut sql_names = BTreeSet::new();
    let mut sql_oids = BTreeSet::new();
    for reservation in std::mem::take(&mut catalog.paged_concurrent_index_reservations) {
        let ordinary = reservation.ordinary_drop.is_some();
        let reader_fence = if ordinary {
            format::PAGED_ORDINARY_INDEX_CONCURRENT_DROP_V1
        } else {
            format::PAGED_CONCURRENT_INDEX_RESERVATION_V1
        };
        if !features.contains(reader_fence) || !enabled {
            return Err(BicDbError::FormatCompatibility(
                "paged concurrent index reservations require their reader fence and ServerPaged index catalog"
                    .into(),
            ));
        }
        reservation.validate()?;
        if let Some(identity) = &reservation.sql_identity {
            if (!ordinary && !features.contains(format::PAGED_CONCURRENT_SQL_INDEX_IDENTITY_V1))
                || !sql_names.insert((identity.schema_name.clone(), identity.index_name.clone()))
                || !sql_oids.insert(identity.index_oid)
            {
                return Err(BicDbError::FormatCompatibility(
                    "SQL concurrent index requires its reader fence and exclusive SQL identity"
                        .into(),
                ));
            }
        }
        if !ordinary
            && (reservation.phase.is_published() || reservation.phase.is_dropping())
            && !features.contains(format::PAGED_CONCURRENT_SQL_INDEX_PUBLISHED_V1)
        {
            return Err(BicDbError::FormatCompatibility(
                "published SQL concurrent index requires its reader fence".into(),
            ));
        }
        if reservation.reindex_run_id.is_some()
            && !features.contains(format::PAGED_MANAGED_INDEX_REINDEX_V1)
        {
            return Err(BicDbError::FormatCompatibility(
                "managed SQL index replacement requires its reader fence".into(),
            ));
        }
        if !ordinary
            && reservation.phase.is_dropping()
            && !features.contains(format::PAGED_CONCURRENT_SQL_INDEX_DROP_V1)
        {
            return Err(BicDbError::FormatCompatibility(
                "dropping SQL concurrent index requires its reader fence".into(),
            ));
        }
        if !ordinary
            && !reservation.phase.is_reserved()
            && !features.contains(format::PAGED_CONCURRENT_INDEX_BASELINE_V1)
        {
            return Err(BicDbError::FormatCompatibility(
                "private concurrent index baseline requires its reader fence".into(),
            ));
        }
        if !ordinary
            && (reservation.ready_after().is_some()
                || reservation.phase.is_published()
                || reservation.phase.is_dropping())
            && !features.contains(format::PAGED_CONCURRENT_INDEX_READY_V1)
        {
            return Err(BicDbError::FormatCompatibility(
                "ready invalid concurrent index requires its writer fence".into(),
            ));
        }
        if !ordinary
            && (reservation.phase.validation_cut().is_some() || reservation.phase.is_dropping())
            && !features.contains(format::PAGED_CONCURRENT_INDEX_VALIDATION_V1)
        {
            return Err(BicDbError::FormatCompatibility(
                "validated invalid concurrent index requires its reader fence".into(),
            ));
        }
        if reservation.phase.has_private_baseline()
            && !active_collections.insert(reservation.definition.collection.clone())
        {
            return Err(BicDbError::FormatCompatibility(
                "multiple private concurrent index baselines own one collection".into(),
            ));
        }
        if !names.insert(reservation.definition.name.to_ascii_lowercase())
            || (reservation.physical_index != reservation.definition.name
                && !names.insert(reservation.physical_index.to_ascii_lowercase()))
            || (reservation.reindex_run_id.is_some()
                && !names.insert(reservation.effective_physical_index().to_ascii_lowercase()))
            || aliases
                .iter()
                .any(|(logical, physical)| !reservation.allows_alias(logical, physical))
        {
            return Err(BicDbError::FormatCompatibility(
                "paged concurrent index reservation collides with another index identity".into(),
            ));
        }
        reservation.validate_catalog_binding(&catalog.indexes, &catalog.btree_bindings)?;
        reservations.insert(reservation.definition.name.clone(), reservation);
    }
    Ok(reservations)
}

/// Durable catalog status for a concurrent index owner. Core-only runs
/// release their reservation after publication.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PagedConcurrentIndexCatalogState {
    pub ready: bool,
    pub valid: bool,
    pub live: bool,
}

/// An exact concurrent run as seen by a host's SQL resolver.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PagedConcurrentSqlIndex {
    pub identity: PagedConcurrentSqlIndexIdentity,
    pub definition: IndexDefinition,
    pub run_id: Uuid,
    pub state: PagedConcurrentIndexCatalogState,
    reindex_run_id: Option<Uuid>,
    ordinary_catalog_digest: Option<[u8; 32]>,
}

impl PagedConcurrentSqlIndex {
    /// The exact ordinary SQL catalog row still protected by this owner.
    #[doc(hidden)]
    pub fn ordinary_catalog_digest(&self) -> Option<[u8; 32]> {
        self.ordinary_catalog_digest
    }
}

/// Durable original SQL ownership for an interrupted blocking rebuild.
/// The journal separately records the exact pre-swap physical binding.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ManagedReindexOwner {
    sql_identity: PagedConcurrentSqlIndexIdentity,
    creation_run_id: Uuid,
    backing_id: Uuid,
}

impl Reservation {
    /// SQL identity held by an adopted ordinary index's drop tombstone.
    #[doc(hidden)]
    pub fn ordinary_sql_drop_identity(&self) -> Option<&PagedConcurrentSqlIndexIdentity> {
        self.ordinary_drop.as_ref()?;
        self.sql_identity.as_ref()
    }

    fn catalog_state(&self) -> PagedConcurrentIndexCatalogState {
        PagedConcurrentIndexCatalogState {
            ready: self.ready_after().is_some() || self.phase.is_published(),
            valid: self.phase.is_published(),
            live: !matches!(self.phase, Phase::Retiring | Phase::DropDead { .. }),
        }
    }
}

impl BicDb {
    /// SQL must authorize the exact catalog hit before exposing its descriptor.
    #[doc(hidden)]
    pub fn resolve_paged_concurrent_sql_index(
        &self,
        schema_name: &str,
        index_name: &str,
    ) -> Result<Option<PagedConcurrentSqlIndex>> {
        self.check_recovery_state()?;
        self.paged_concurrent_index_reservations
            .values()
            .find_map(|reservation| {
                reservation.sql_identity.as_ref().and_then(|identity| {
                    (identity.schema_name == schema_name && identity.index_name == index_name)
                        .then(|| self.checked_paged_concurrent_sql_index(reservation, identity))
                })
            })
            .transpose()
    }

    /// Concurrent builders may own bytes before their indexes are published.
    pub fn paged_collection_has_concurrent_index_reservation(&self, collection: &str) -> bool {
        self.paged_concurrent_index_reservations
            .values()
            .any(|reservation| reservation.definition.collection == collection)
    }

    #[doc(hidden)]
    pub fn paged_concurrent_sql_indexes<'a>(
        &self,
        collections: impl IntoIterator<Item = &'a str>,
    ) -> Result<Vec<PagedConcurrentSqlIndex>> {
        self.check_recovery_state()?;
        if self.paged_concurrent_index_reservations.is_empty() {
            return Ok(Vec::new());
        }
        let selected = collections.into_iter().collect::<BTreeSet<_>>();
        self.paged_concurrent_index_reservations
            .values()
            .filter(|reservation| selected.contains(reservation.definition.collection.as_str()))
            .filter_map(|reservation| {
                reservation
                    .sql_identity
                    .as_ref()
                    .map(|identity| self.checked_paged_concurrent_sql_index(reservation, identity))
            })
            .collect()
    }

    fn checked_paged_concurrent_sql_index(
        &self,
        reservation: &Reservation,
        identity: &PagedConcurrentSqlIndexIdentity,
    ) -> Result<PagedConcurrentSqlIndex> {
        self.require_current_paged_concurrent_index(reservation)?;
        if reservation.phase.is_published() {
            let physical = reservation.effective_physical_index();
            let current = self.indexes.get(&reservation.definition.name);
            if !current.is_some_and(|index| {
                let index = index.read();
                index.definition == reservation.definition && index.paged_read_through
            }) || self
                .btree_bindings
                .lock()
                .get(&reservation.definition.name)
                .map(String::as_str)
                != Some(physical.as_ref())
                || self.paged_records.as_ref().is_none_or(|paged| {
                    paged.resolve_index_name(&reservation.definition.name) != physical.as_ref()
                })
            {
                return Err(BicDbError::FormatCompatibility(
                    "published SQL concurrent index lost its exact serving generation".into(),
                ));
            }
        } else {
            self.require_private_baseline_namespace(reservation)?;
        }
        Ok(PagedConcurrentSqlIndex {
            identity: identity.clone(),
            definition: reservation.definition.clone(),
            run_id: reservation.run_id,
            state: reservation.catalog_state(),
            reindex_run_id: reservation.reindex_run_id,
            ordinary_catalog_digest: reservation
                .ordinary_drop
                .as_ref()
                .map(|origin| origin.catalog_digest),
        })
    }

    pub(super) fn managed_reindex_owner(
        &self,
        index: &PagedConcurrentSqlIndex,
    ) -> Result<ManagedReindexOwner> {
        let reservation = self
            .paged_concurrent_index_reservations
            .get(&index.definition.name)
            .filter(|owner| owner.phase.is_published())
            .ok_or_else(|| {
                BicDbError::Unsupported("managed REINDEX requires a published SQL B-tree".into())
            })?;
        let current = self.checked_paged_concurrent_sql_index(reservation, &index.identity)?;
        if current != *index || reservation.sql_identity.as_ref() != Some(&index.identity) {
            return Err(BicDbError::Index(
                "managed REINDEX SQL owner changed".into(),
            ));
        }
        Ok(ManagedReindexOwner {
            sql_identity: index.identity.clone(),
            creation_run_id: reservation.run_id,
            backing_id: reservation.backing_id,
        })
    }

    pub(super) fn require_managed_reindex_owner(
        &self,
        name: &str,
        owner: &ManagedReindexOwner,
    ) -> Result<IndexDefinition> {
        let reservation = self
            .paged_concurrent_index_reservations
            .get(name)
            .filter(|candidate| {
                candidate.phase.is_published()
                    && candidate.run_id == owner.creation_run_id
                    && candidate.backing_id == owner.backing_id
                    && candidate.sql_identity.as_ref() == Some(&owner.sql_identity)
            })
            .ok_or_else(|| BicDbError::Index("managed REINDEX durable owner changed".into()))?;
        let index = self.checked_paged_concurrent_sql_index(reservation, &owner.sql_identity)?;
        let paged = self.paged_records.as_ref().expect("validated page store");
        let physical = reservation.effective_physical_index();
        if paged.resolve_index_name(&physical) != physical.as_ref()
            || paged.entry_format_cached(&physical)? != reservation.entry_format
        {
            return Err(BicDbError::Index(
                "managed REINDEX physical generation changed".into(),
            ));
        }
        Ok(index.definition)
    }

    pub(super) fn stage_managed_reindex_publication(
        &mut self,
        name: &str,
        owner: &ManagedReindexOwner,
        run_id: Uuid,
    ) -> Result<Reservation> {
        self.require_managed_reindex_owner(name, owner)?;
        let previous = self.paged_concurrent_index_reservations[name].clone();
        let mut replacement = previous.clone();
        replacement.reindex_run_id = Some(run_id);
        replacement.validate()?;
        self.paged_concurrent_index_reservations
            .insert(name.to_owned(), replacement);
        Ok(previous)
    }

    pub(super) fn require_managed_reindex_inactive_namespace(
        &self,
        name: &str,
        physical: &str,
    ) -> Result<()> {
        if self
            .paged_concurrent_index_reservations
            .values()
            .any(|reservation| {
                reservation.definition.name != name && reservation.owns_name(physical)
            })
        {
            return Err(BicDbError::Index(
                "managed REINDEX cannot retire another reservation's generation".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn seal_managed_reindex_prefix(&self) -> Result<()> {
        if !standalone_ready_config(&self.config) || self.commit_admission.read().is_some() {
            return Err(BicDbError::Unsupported(
                "managed REINDEX requires durable standalone ServerPaged storage".into(),
            ));
        }
        let _cut = self.serializable_commit_admission.write();
        let through = self.last_commit_seq();
        if self.last_committed_tx.load(AtomicOrdering::SeqCst) != through {
            return Err(BicDbError::Index(
                "managed REINDEX requires an applied commit prefix".into(),
            ));
        }
        self.tx_log.flush_pending()?;
        self.deferred_materialize_barrier()?;
        persist_commit_seq_floor(&self.path, through, 0, 0, true)
    }

    #[doc(hidden)]
    pub fn paged_concurrent_sql_index_oids(&self) -> Result<Vec<u32>> {
        self.check_recovery_state()?;
        Ok(self
            .paged_concurrent_index_reservations
            .values()
            .filter_map(|reservation| reservation.sql_identity.as_ref())
            .map(|identity| identity.index_oid)
            .collect())
    }

    /// The exact Core reservation name is required. A SQL caller must resolve
    /// and authorize its SQL descriptor before using this status.
    #[doc(hidden)]
    pub fn paged_concurrent_index_catalog_state(
        &self,
        name: &str,
    ) -> Result<Option<PagedConcurrentIndexCatalogState>> {
        self.check_recovery_state()?;
        Ok(self
            .paged_concurrent_index_reservations
            .get(name)
            .map(Reservation::catalog_state))
    }
}

pub(super) struct ReadyIndex {
    pub(super) after_commit_seq: u64,
    pub(super) definition: PagedDurableIndexDef,
}

pub(super) fn ready_indexes_for_replay(
    reservations: &BTreeMap<String, Reservation>,
    metas: &[CollectionMeta],
    paged: Option<&crate::paged_collection::PagedRecords>,
    config: &DbConfig,
    recovered_commit_seq: u64,
) -> Result<FxHashMap<String, ReadyIndex>> {
    let mut ready = FxHashMap::default();
    for reservation in reservations.values() {
        let after_commit_seq = reservation.ready_after();
        if after_commit_seq.is_none() && reservation.sql_identity.is_none() {
            continue;
        }
        let collection = &reservation.definition.collection;
        let paged = paged.ok_or_else(|| {
            BicDbError::FormatCompatibility("private concurrent index lost its page store".into())
        })?;
        let matches = metas.iter().any(|meta| {
            meta.name == *collection
                && meta.local_namespace_id == Some(reservation.backing_id)
                && meta.storage() == reservation.physical_collection.as_str()
                && meta.renamed_from.is_none()
        });
        let physical = reservation.effective_physical_index();
        if !matches
            || !standalone_ready_config(config)
            || after_commit_seq.is_some_and(|cut| recovered_commit_seq < cut)
            || paged.physical_collection(collection).as_ref()
                != reservation.physical_collection.as_str()
            || paged.resolve_index_name(&physical) != physical.as_ref()
            || paged.entry_format_cached(&physical)? != reservation.entry_format
        {
            return Err(BicDbError::FormatCompatibility(
                "private concurrent index backing, commit cut or storage mode changed".into(),
            ));
        }
        if let Some((_, through_commit_seq, page_snapshot_xmax)) =
            reservation.phase.validation_cut()
        {
            if recovered_commit_seq < through_commit_seq
                || paged.latest_snapshot().xmax < page_snapshot_xmax
            {
                return Err(BicDbError::FormatCompatibility(
                    "private concurrent index validation cut is beyond the recovered storage"
                        .into(),
                ));
            }
        }
        match reservation.phase {
            Phase::DropInvalid {
                page_snapshot_xmax, ..
            } if paged.latest_snapshot().xmax < page_snapshot_xmax => {
                return Err(BicDbError::FormatCompatibility(
                    "concurrent index drop reader cut is beyond recovered storage".into(),
                ));
            }
            Phase::DropDead { through_commit_seq } if recovered_commit_seq < through_commit_seq => {
                return Err(BicDbError::FormatCompatibility(
                    "concurrent index drop writer cut is beyond recovered storage".into(),
                ));
            }
            _ => {}
        }
        if let Some(after_commit_seq) = after_commit_seq {
            ready.insert(
                collection.clone(),
                ReadyIndex {
                    after_commit_seq,
                    definition: reservation.durable_definition(),
                },
            );
        }
    }
    Ok(ready)
}

fn standalone_ready_config(config: &DbConfig) -> bool {
    config.fsync
        && !config.replication.enabled
        && !config.consensus.enabled
        && !config.require_commit_admission
}

impl BicDb {
    pub(super) fn has_concurrent_sql_index_reservation(&self, collection: Option<&str>) -> bool {
        self.paged_concurrent_index_reservations
            .values()
            .any(|reservation| {
                reservation.sql_identity.is_some()
                    && collection.is_none_or(|name| name == reservation.definition.collection)
            })
    }

    /// SQL structural changes need a lifecycle-aware operation while a
    /// concurrent index descriptor owns this exact table.
    #[doc(hidden)]
    pub fn require_no_concurrent_sql_index_owner(&self, table: &str) -> Result<()> {
        self.check_recovery_state()?;
        if self.has_concurrent_sql_index_reservation(Some(table)) {
            return Err(BicDbError::Unsupported(
                "relation has a SQL concurrent index that requires lifecycle-aware DDL".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn is_published_concurrent_sql_index(&self, name: &str) -> bool {
        self.paged_concurrent_index_reservations
            .get(name)
            .is_some_and(|reservation| reservation.phase.is_published())
    }

    pub(super) fn has_concurrent_index_baseline(&self, collection: Option<&str>) -> bool {
        self.paged_concurrent_index_reservations
            .values()
            .any(|reservation| {
                reservation.phase.has_private_baseline()
                    && collection.is_none_or(|name| name == reservation.definition.collection)
            })
    }

    pub(super) fn require_no_concurrent_index_baseline(&self, collection: &str) -> Result<()> {
        if self.has_concurrent_index_baseline(Some(collection))
            || self.has_concurrent_sql_index_reservation(Some(collection))
        {
            return Err(BicDbError::Index(format!(
                "collection `{collection}` owns a concurrent index generation"
            )));
        }
        Ok(())
    }

    fn owned_reservation(&self, reservation: &Reservation) -> Result<&Reservation> {
        self.paged_concurrent_index_reservations
            .get(&reservation.definition.name)
            .filter(|owned| owned.same_run(reservation))
            .ok_or_else(|| {
                BicDbError::Index("concurrent index run no longer owns its reservation".into())
            })
    }

    fn require_private_baseline_namespace(&self, reservation: &Reservation) -> Result<()> {
        let paged = self.paged_records.as_ref().ok_or_else(|| {
            BicDbError::Index("private concurrent index baseline lost its page store".into())
        })?;
        let physical = reservation.effective_physical_index();
        if paged.raw_row_capability_issued()
            || paged.resolve_index_name(&physical) != physical.as_ref()
            || paged.entry_format_cached(&physical)? != reservation.entry_format
        {
            return Err(BicDbError::Index(
                "private concurrent index baseline requires exclusive raw access and an unaliased generation".into(),
            ));
        }
        self.require_unbound_index_generation(paged, &physical)
    }

    fn persist_reservation_transition(
        &mut self,
        previous: Reservation,
        phase: Option<Phase>,
    ) -> Result<()> {
        self.ensure_writable("change concurrent index reservation state")?;
        if !self.config.fsync {
            return Err(BicDbError::Unsupported(
                "concurrent index transitions require durable catalog publication".into(),
            ));
        }
        let _enrollment_cut = self.serializable_commit_admission.write();
        if phase == Some(Phase::Retiring) && previous.ready_after().is_some() {
            self.close_concurrent_drop_commit_prefix()?;
        }
        let name = previous.definition.name.clone();
        if let Some(phase) = phase {
            let mut updated = previous.clone();
            updated.phase = phase;
            self.paged_concurrent_index_reservations
                .insert(name.clone(), updated);
        } else {
            self.paged_concurrent_index_reservations.remove(&name);
        }
        if let Err(error) = self.persist_index_catalog() {
            self.paged_concurrent_index_reservations
                .insert(name, previous);
            return Err(error);
        }
        Ok(())
    }

    #[allow(dead_code)]
    pub fn begin_paged_concurrent_index_baseline(
        &mut self,
        reservation: &Reservation,
        limits: PagedBTreeBuildLimits,
        cancellation: &CancellationToken,
    ) -> Result<Baseline> {
        cancellation.check()?;
        self.ensure_writable("start private concurrent index baseline")?;
        limits.validate()?;
        if !standalone_ready_config(&self.config) || self.commit_admission.read().is_some() {
            return Err(BicDbError::Unsupported(
                "private concurrent index baselines require durable standalone ServerPaged storage"
                    .into(),
            ));
        }
        self.require_current_paged_concurrent_index(reservation)?;
        let owned = self.owned_reservation(reservation)?.clone();
        if !owned.phase.is_reserved()
            || self.has_concurrent_index_baseline(Some(&reservation.definition.collection))
        {
            return Err(BicDbError::Index(
                "private concurrent index baseline already started; retire interrupted work before retry".into(),
            ));
        }
        self.require_private_baseline_namespace(reservation)?;
        format::enable_paged_concurrent_index_baseline(&self.path, &self.durability)?;
        self.persist_reservation_transition(owned, Some(Phase::Baseline))?;
        let live_sql_build = reservation.sql_identity.as_ref().map(|_| {
            let owners = self.live_paged_concurrent_sql_builds.clone();
            owners.runs.lock().insert(reservation.run_id);
            LiveSqlBuild {
                owners,
                run_id: reservation.run_id,
            }
        });
        let paged = self.paged_records.as_ref().expect("validated page store");
        let source =
            PagedBTreeBackfillSource::pin(paged.clone(), &reservation.definition.collection);
        Ok(Baseline {
            reservation: reservation.clone(),
            db_open_id: self.instance_id(),
            source: Some(source),
            after_id: None,
            limits,
            _live_sql_build: live_sql_build,
        })
    }

    /// Bind subsequent commits to this exact private generation. The ended
    /// cursor is process-local proof. Reopening a Baseline row never fabricates
    /// it, and completing this cut still grants no query or validation result.
    #[allow(dead_code)]
    pub fn enroll_paged_concurrent_index_writer(
        &mut self,
        baseline: &Baseline,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        cancellation.check()?;
        self.ensure_writable("enroll private concurrent index writer")?;
        if baseline.source.is_some() || baseline.db_open_id != self.instance_id() {
            return Err(BicDbError::Index(
                "concurrent index enrollment requires this open's completed baseline".into(),
            ));
        }
        if !standalone_ready_config(&self.config) || self.commit_admission.read().is_some() {
            return Err(BicDbError::Unsupported(
                "private concurrent index enrollment requires durable standalone ServerPaged storage"
                    .into(),
            ));
        }
        let reservation = &baseline.reservation;
        self.require_current_paged_concurrent_index(reservation)?;
        self.require_private_baseline_namespace(reservation)?;
        let previous = self.owned_reservation(reservation)?.clone();
        if previous.phase != Phase::Baseline {
            return Err(BicDbError::Index(
                "concurrent index writer cannot enroll outside its baseline phase".into(),
            ));
        }
        // All normal committers take this gate before reserving their sequence
        // and resolving durable definitions. Pending transactions can still
        // commit through the newly enrolled generation after this cut.
        let _enrollment_cut = self.serializable_commit_admission.write();
        let after_commit_seq = self.last_commit_seq();
        if self.last_committed_tx.load(AtomicOrdering::SeqCst) != after_commit_seq {
            return Err(BicDbError::Index(
                "concurrent index enrollment requires an applied commit prefix".into(),
            ));
        }
        self.tx_log.flush_pending()?;
        self.deferred_materialize_barrier()?;
        cancellation.check()?;
        // Preserve the cutoff even when the last sequence was a no-WAL
        // commit. Leave the existing WAL base and transaction-id floor alone.
        persist_commit_seq_floor(&self.path, after_commit_seq, 0, 0, true)?;
        format::enable_paged_concurrent_index_ready(&self.path, &self.durability)?;
        let name = reservation.definition.name.clone();
        let mut ready = previous.clone();
        ready.phase = Phase::ReadyInvalid { after_commit_seq };
        self.paged_concurrent_index_reservations
            .insert(name.clone(), ready);
        if let Err(error) = self.persist_index_catalog() {
            self.paged_concurrent_index_reservations
                .insert(name, previous);
            return Err(error);
        }
        Ok(())
    }

    pub(super) fn ready_private_index_for_write(
        &self,
        collection: &str,
        commit_seq: u64,
    ) -> Result<Option<PagedDurableIndexDef>> {
        for reservation in self.paged_concurrent_index_reservations.values() {
            if reservation.definition.collection != collection {
                continue;
            }
            let Some(after_commit_seq) = reservation.ready_after() else {
                continue;
            };
            if commit_seq <= after_commit_seq {
                return Err(BicDbError::Index(
                    "live commit precedes private concurrent index enrollment".into(),
                ));
            }
            self.require_current_paged_concurrent_index(reservation)?;
            self.require_private_baseline_namespace(reservation)?;
            return Ok(Some(reservation.durable_definition()));
        }
        Ok(None)
    }

    /// Stop the worker durably, then retire at most one bounded batch from
    /// its exact V2 namespace. Returns true once the name has been released.
    #[allow(dead_code)]
    pub(super) fn retire_paged_concurrent_index_baseline_step(
        &mut self,
        reservation: &Reservation,
        cancellation: &CancellationToken,
    ) -> Result<bool> {
        cancellation.check()?;
        self.ensure_writable("retire private concurrent index baseline")?;
        if !self.config.fsync {
            return Err(BicDbError::Unsupported(
                "concurrent index retirement requires durable catalog publication".into(),
            ));
        }
        let mut owned = self.owned_reservation(reservation)?.clone();
        match owned.phase {
            Phase::Reserved => {
                self.release_paged_concurrent_index(reservation)?;
                return Ok(true);
            }
            Phase::Baseline | Phase::ReadyInvalid { .. } | Phase::ValidatedInvalid { .. } => {
                self.require_private_baseline_namespace(reservation)?;
                self.persist_reservation_transition(owned.clone(), Some(Phase::Retiring))?;
                owned.phase = Phase::Retiring;
            }
            Phase::Retiring => {}
            Phase::Published { .. } | Phase::DropInvalid { .. } | Phase::DropDead { .. } => {
                return Err(BicDbError::Unsupported(
                    "a published SQL concurrent index needs SQL-managed DROP INDEX".into(),
                ));
            }
        }
        if self.remove_private_index_generation_batch(&owned, cancellation)? {
            self.persist_reservation_transition(owned, None)?;
            return Ok(true);
        }
        Ok(false)
    }

    fn remove_private_index_generation_batch(
        &self,
        reservation: &Reservation,
        cancellation: &CancellationToken,
    ) -> Result<bool> {
        self.require_private_baseline_namespace(reservation)?;
        let paged = self.paged_records.as_ref().expect("validated page store");
        let snapshot = paged.latest_snapshot();
        let keys = paged.scan_physical_index_batch_after_raw(
            &snapshot,
            &reservation.effective_physical_index(),
            None,
            paged.page_only_batch_writes().min(128),
            paged.page_only_batch_bytes(),
        )?;
        if keys.is_empty() {
            return Ok(true);
        }
        self.in_paged_transaction(|paged, xid| {
            for (key, _, _) in keys {
                cancellation.check()?;
                paged.delete_raw(xid, &key)?;
            }
            cancellation.check()
        })?;
        Ok(false)
    }

    pub(super) fn require_unreserved_paged_index_name(&self, name: &str) -> Result<()> {
        if self
            .paged_concurrent_index_reservations
            .values()
            .any(|reservation| reservation.owns_name(name))
        {
            return Err(BicDbError::Index(format!(
                "index `{name}` is reserved by a concurrent build"
            )));
        }
        Ok(())
    }

    // A later tranche supplies the owning build driver. Keep these operations
    // private until there is a complete ready, validation and publish path.
    #[allow(dead_code)]
    pub fn reserve_paged_concurrent_index(
        &mut self,
        definition: IndexDefinition,
    ) -> Result<Reservation> {
        self.reserve_paged_concurrent_index_with_identity(definition, None)
    }

    /// The SQL caller must bind and authorize both names under its catalog
    /// lock before entering Core. This record and the run publish together.
    #[doc(hidden)]
    pub fn reserve_paged_concurrent_sql_index(
        &mut self,
        definition: IndexDefinition,
        identity: PagedConcurrentSqlIndexIdentity,
    ) -> Result<Reservation> {
        self.reserve_paged_concurrent_index_with_identity(definition, Some(identity))
    }

    fn reserve_paged_concurrent_index_with_identity(
        &mut self,
        definition: IndexDefinition,
        sql_identity: Option<PagedConcurrentSqlIndexIdentity>,
    ) -> Result<Reservation> {
        self.ensure_writable("reserve concurrent paged index")?;
        validate_definition(&definition)?;
        if let Some(identity) = &sql_identity {
            identity.validate()?;
            if !standalone_ready_config(&self.config) || self.commit_admission.read().is_some() {
                return Err(BicDbError::Unsupported(
                    "private SQL concurrent index reservations require durable standalone ServerPaged storage"
                        .into(),
                ));
            }
            if self
                .paged_concurrent_index_reservations
                .values()
                .any(|reservation| {
                    reservation.sql_identity.as_ref().is_some_and(|existing| {
                        existing.index_oid == identity.index_oid
                            || (existing.schema_name == identity.schema_name
                                && existing.index_name == identity.index_name)
                    })
                })
            {
                return Err(BicDbError::Index(
                    "SQL index name or OID is already reserved by a concurrent build".into(),
                ));
            }
        }
        let paged = self.paged_records.as_ref().ok_or_else(|| {
            BicDbError::Unsupported("concurrent index reservations require ServerPaged".into())
        })?;
        if !self.config.fsync || !self.config.load_secondary_indexes {
            return Err(BicDbError::Unsupported(
                "concurrent index reservations require durable index catalog publication".into(),
            ));
        }
        if sql_identity.is_some() && paged.raw_row_capability_issued() {
            return Err(BicDbError::Unsupported(
                "private SQL concurrent index requires exclusive heap authority".into(),
            ));
        }
        self.validate_secure_index_definition(&definition)?;
        let backing_id = self
            .local_namespace_identity(&definition.collection)?
            .ok_or_else(|| {
                BicDbError::Unsupported(
                    "concurrent index reservations require a durable local backing identity".into(),
                )
            })?;
        self.require_unreserved_paged_index_name(&definition.name)?;
        let run_id = Uuid::now_v7();
        let reservation = Reservation {
            version: VERSION,
            run_id,
            backing_id,
            physical_collection: paged
                .physical_collection(&definition.collection)
                .into_owned(),
            physical_index: Reservation::physical_name(run_id),
            entry_format: IndexEntryFormat::V2,
            reindex_run_id: None,
            ordinary_drop: None,
            sql_identity,
            phase: Phase::Reserved,
            definition,
        };
        reservation.validate()?;
        self.require_unreserved_paged_index_name(&reservation.physical_index)?;
        let collides = self.indexes.keys().any(|name| reservation.owns_name(name))
            || self
                .btree_bindings
                .lock()
                .iter()
                .any(|(logical, physical)| {
                    reservation.owns_name(logical) || reservation.owns_name(physical)
                })
            || self
                .fts_generations
                .lock()
                .indexes
                .iter()
                .any(|(logical, physical)| {
                    reservation.owns_name(logical) || reservation.owns_name(physical)
                });
        let name = reservation.definition.name.clone();
        if collides
            || self.paged_btree_build_path(&name).try_exists()?
            || crate::fts_build::FtsBuildWorkspace::inspect_existing(
                &self.path.join(DEFAULT_FTS_BUILD_DIR),
                &name,
            )?
            .is_some()
        {
            return Err(BicDbError::Index(format!(
                "index `{name}` is already owned by another index or build"
            )));
        }
        format::enable_paged_concurrent_index_reservation(&self.path, &self.durability)?;
        if reservation.sql_identity.is_some() {
            format::enable_paged_concurrent_sql_index_identity(&self.path, &self.durability)?;
        }
        self.paged_concurrent_index_reservations
            .insert(name.clone(), reservation.clone());
        if let Err(error) = self.persist_index_catalog() {
            self.paged_concurrent_index_reservations.remove(&name);
            return Err(error);
        }
        Ok(reservation)
    }

    #[allow(dead_code)]
    pub(super) fn require_current_paged_concurrent_index(
        &self,
        reservation: &Reservation,
    ) -> Result<()> {
        self.check_recovery_state()?;
        let collection = &reservation.definition.collection;
        if self
            .paged_concurrent_index_reservations
            .get(&reservation.definition.name)
            .is_none_or(|owned| !owned.same_run(reservation))
            || self.local_namespace_identity(collection)? != Some(reservation.backing_id)
            || self.paged_records.as_ref().is_none_or(|paged| {
                paged.physical_collection(collection).as_ref()
                    != reservation.physical_collection.as_str()
            })
        {
            return Err(BicDbError::Index(
                "concurrent index reservation no longer owns its original backing".into(),
            ));
        }
        Ok(())
    }

    #[allow(dead_code)]
    pub(super) fn release_paged_concurrent_index(
        &mut self,
        reservation: &Reservation,
    ) -> Result<()> {
        let Some(owned) = self
            .paged_concurrent_index_reservations
            .get(&reservation.definition.name)
            .filter(|owned| owned.same_run(reservation))
        else {
            return Err(BicDbError::Index(
                "concurrent index release does not own this reservation".into(),
            ));
        };
        if !owned.phase.is_reserved() {
            return Err(BicDbError::Index(
                "retire the private index baseline before releasing its reservation".into(),
            ));
        }
        self.persist_reservation_transition(owned.clone(), None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(in crate::db) fn config() -> DbConfig {
        DbConfig::default()
            .with_storage_mode(StorageMode::ServerPaged)
            .with_fsync(true)
            .with_paged_buffer_pool_bytes(8 * 1024 * 1024)
    }

    pub(super) fn definition(name: &str) -> IndexDefinition {
        IndexDefinition {
            name: name.into(),
            collection: "items".into(),
            fields: vec![IndexField::MetadataPath(vec!["value".into()])],
            unique: false,
            nulls_not_distinct: false,
            kind: IndexKind::BTree,
            predicate: None,
            exclusion: None,
        }
    }

    pub(super) fn row(id: &str, value: i64) -> Record {
        Record::new(id).with_metadata(serde_json::json!({ "value": value }))
    }

    pub(super) fn private_entry(db: &BicDb, owned: &Reservation, id: &str, value: i64) -> bool {
        let paged = db.paged_records.as_ref().unwrap();
        let key = encode_index_key(&[IndexValue::from(value)]);
        paged
            .get_index_entry(&paged.latest_snapshot(), &owned.physical_index, &key, id)
            .unwrap()
            .is_some()
    }

    pub(super) fn seed_ready(root: &Path) -> Reservation {
        seed_ready_with_sql_identity(root, None)
    }

    pub(super) fn seed_ready_with_sql_identity(
        root: &Path,
        identity: Option<PagedConcurrentSqlIndexIdentity>,
    ) -> Reservation {
        let mut db = BicDb::open_with_config(root, config()).unwrap();
        db.activate_local_namespace_identity_v1().unwrap();
        db.create_collection("items").unwrap();
        db.insert("items", row("deleted", 1)).unwrap();
        db.insert("items", row("updated", 2)).unwrap();
        let owned = db
            .reserve_paged_concurrent_index_with_identity(definition("pending"), identity)
            .unwrap();
        let cancellation = CancellationToken::uncancelable();
        let mut baseline = db
            .begin_paged_concurrent_index_baseline(
                &owned,
                PagedBTreeBuildLimits::default(),
                &cancellation,
            )
            .unwrap();
        assert!(db
            .enroll_paged_concurrent_index_writer(&baseline, &cancellation)
            .is_err());
        loop {
            let batch = baseline.scan(&cancellation).unwrap();
            if baseline.apply(&db, batch, &cancellation).unwrap().is_none() {
                break;
            }
        }
        assert!(private_entry(&db, &owned, "deleted", 1));
        assert!(private_entry(&db, &owned, "updated", 2));
        db.enroll_paged_concurrent_index_writer(&baseline, &cancellation)
            .unwrap();
        assert_eq!(
            db.owned_reservation(&owned).unwrap().ready_after(),
            Some(db.last_commit_seq())
        );
        assert!(db.index_definitions().is_empty());
        owned
    }

    pub(super) fn stage_ready_mutations(tx: &mut Transaction) {
        tx.delete("items", "deleted").unwrap();
        tx.insert("items", row("updated", 3)).unwrap();
        tx.insert("items", row("inserted", 4)).unwrap();
    }

    fn assert_ready_mutations(db: &BicDb, owned: &Reservation) {
        assert!(db.owned_reservation(owned).unwrap().ready_after().is_some());
        assert!(db.index_definitions().is_empty());
        assert!(db.lookup_index("pending", &[IndexValue::from(3)]).is_err());
        assert!(!private_entry(db, owned, "deleted", 1));
        assert!(!private_entry(db, owned, "updated", 2));
        assert!(private_entry(db, owned, "updated", 3));
        assert!(private_entry(db, owned, "inserted", 4));
    }

    #[test]
    fn ready_invalid_enrolls_shared_and_exclusive_writes_across_reopen() {
        let root = tempfile::tempdir().unwrap();
        let owned = seed_ready(root.path());
        {
            let db = BicDb::open_with_config(root.path(), config()).unwrap();
            let mut tx = db.begin_transaction().unwrap();
            stage_ready_mutations(&mut tx);
            let sequence = db.commit_buffered_transaction(&mut tx).unwrap();
            db.tx_log_handle().write_durable(sequence).unwrap();
            tx.finalize_commit_admission().unwrap();
            db.deferred_materialize_barrier().unwrap();
            assert_ready_mutations(&db, &owned);
        }
        {
            let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
            assert_ready_mutations(&db, &owned);
            assert!(db.delete("items", "inserted").unwrap());
            db.insert("items", row("updated", 5)).unwrap();
            db.bulk_load_insert("items", [row("bulk", 6)]).unwrap();
        }
        let db = BicDb::open_with_config(root.path(), config()).unwrap();
        assert!(!private_entry(&db, &owned, "inserted", 4));
        assert!(!private_entry(&db, &owned, "updated", 3));
        assert!(private_entry(&db, &owned, "updated", 5));
        assert!(private_entry(&db, &owned, "bulk", 6));
        assert!(db.paged_records_handle().is_none());
        assert!(db.index_definitions().is_empty());
    }

    #[test]
    #[ignore = "subprocess crash fixture"]
    fn ready_invalid_child_commit() {
        let root = std::env::var_os("BICDB_TEST_PRIVATE_READY_ROOT").unwrap();
        let db = BicDb::open_with_config(Path::new(&root), config()).unwrap();
        let mut tx = db.begin_transaction().unwrap();
        stage_ready_mutations(&mut tx);
        eprintln!("ready-invalid child entering the real commit path");
        let _ = db.commit_buffered_transaction(&mut tx);
        panic!("child missed the post-WAL pre-page crash cut");
    }

    #[test]
    fn ready_invalid_replays_a_post_enrollment_wal_decision() {
        let root = tempfile::tempdir().unwrap();
        let owned = seed_ready(root.path());
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "db::paged_concurrent_index::tests::ready_invalid_child_commit",
                "--nocapture",
            ])
            .current_dir(root.path())
            .env("BICDB_TEST_PRIVATE_READY_ROOT", root.path())
            .env("BICDB_TEST_CRASH_AT", "commit.after_txlog_durable")
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("entering the real commit path"), "{stderr}");
        assert!(
            !stderr.contains("missed the post-WAL pre-page crash cut"),
            "{stderr}"
        );
        assert!(!output.status.success(), "{stderr}");
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(output.status.signal(), Some(libc::SIGABRT), "{stderr}");
        }
        let db = BicDb::open_with_config(root.path(), config()).unwrap();
        assert_ready_mutations(&db, &owned);
        assert!(db.get("items", "deleted").unwrap().is_none());
        assert_eq!(
            db.get("items", "updated").unwrap().unwrap().metadata["value"],
            3
        );
        assert_eq!(
            db.get("items", "inserted").unwrap().unwrap().metadata["value"],
            4
        );
    }

    #[test]
    fn detached_scan_allows_writes_and_refetches_the_current_heap() {
        use std::sync::mpsc;
        use std::time::Duration;

        let root = tempfile::tempdir().unwrap();
        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        db.activate_local_namespace_identity_v1().unwrap();
        db.create_collection("items").unwrap();
        db.insert("items", row("a_deleted", 1)).unwrap();
        db.insert("items", row("z_changed", 2)).unwrap();
        let owned = db
            .reserve_paged_concurrent_index(definition("pending"))
            .unwrap();
        let limits = PagedBTreeBuildLimits {
            max_batch_rows: 1,
            ..PagedBTreeBuildLimits::default()
        };
        let cancel = CancellationToken::uncancelable();
        let db = RwLock::new(db);
        let mut prior_writer = db.read().begin_transaction().unwrap();
        prior_writer.delete("items", "a_deleted").unwrap();
        prior_writer.insert("items", row("z_changed", 3)).unwrap();
        let mut baseline = db
            .write()
            .begin_paged_concurrent_index_baseline(&owned, limits, &cancel)
            .unwrap();
        let (scanned, scan_observed) = mpsc::channel();
        let (resume, allow_writeback) = mpsc::channel();
        std::thread::scope(|scope| {
            let db = &db;
            let cancel = &cancel;
            scope.spawn(move || {
                // The scan is detached. Nothing holds the database or page
                // writer guard across the pause or the concurrent commit.
                let first = baseline.scan(cancel).unwrap();
                scanned.send(()).unwrap();
                allow_writeback
                    .recv_timeout(Duration::from_secs(10))
                    .unwrap();
                assert_eq!(baseline.apply(&db.read(), first, cancel).unwrap(), Some(0));
                let second = baseline.scan(cancel).unwrap();
                assert_eq!(baseline.apply(&db.read(), second, cancel).unwrap(), Some(1));
                let end = baseline.scan(cancel).unwrap();
                assert_eq!(baseline.apply(&db.read(), end, cancel).unwrap(), None);
            });
            scan_observed.recv_timeout(Duration::from_secs(10)).unwrap();
            {
                let mut db = db.write();
                assert!(db.paged_records_handle().is_none());
                assert!(db.rename_collection("items", "moved").is_err());
                assert!(db.drop_collection("items").is_err());
            }
            let (sequence, log) = {
                let db = db.read();
                (
                    db.commit_buffered_transaction(&mut prior_writer).unwrap(),
                    db.tx_log_handle(),
                )
            };
            log.write_durable(sequence).unwrap();
            prior_writer.finalize_commit_admission().unwrap();
            db.read().deferred_materialize_barrier().unwrap();
            {
                let mut db = db.write();
                db.bulk_load_insert("items", [row("m_after_snapshot", 4)])
                    .unwrap();
            }
            resume.send(()).unwrap();
        });
        let db = db.read();
        assert!(!private_entry(&db, &owned, "a_deleted", 1));
        assert!(!private_entry(&db, &owned, "z_changed", 2));
        assert!(private_entry(&db, &owned, "z_changed", 3));
        assert!(!private_entry(&db, &owned, "m_after_snapshot", 4));
        assert!(db.index_definitions().is_empty());
        assert!(db.lookup_index("pending", &[IndexValue::from(3)]).is_err());
    }

    #[test]
    fn a_canceled_baseline_reopens_private_and_retires_before_retry() {
        let root = tempfile::tempdir().unwrap();
        let cancel = CancellationToken::uncancelable();
        let limits = PagedBTreeBuildLimits {
            max_batch_rows: 1,
            ..PagedBTreeBuildLimits::default()
        };
        let owned = {
            let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
            db.activate_local_namespace_identity_v1().unwrap();
            db.create_collection("items").unwrap();
            db.insert("items", row("a", 1)).unwrap();
            db.insert("items", row("b", 2)).unwrap();
            let owned = db
                .reserve_paged_concurrent_index(definition("pending"))
                .unwrap();
            let mut baseline = db
                .begin_paged_concurrent_index_baseline(&owned, limits, &cancel)
                .unwrap();
            let first = baseline.scan(&cancel).unwrap();
            assert_eq!(baseline.apply(&db, first, &cancel).unwrap(), Some(1));
            let second = baseline.scan(&cancel).unwrap();
            let canceled = CancellationToken::uncancelable();
            canceled.cancel();
            assert!(matches!(
                baseline.apply(&db, second, &canceled),
                Err(BicDbError::QueryCanceled)
            ));
            assert!(private_entry(&db, &owned, "a", 1));
            assert!(!private_entry(&db, &owned, "b", 2));
            owned
        };
        let format_path = root.path().join(format::FORMAT_METADATA_FILE);
        let saved_format = fs::read(&format_path).unwrap();
        let mut metadata = format::read_or_legacy_metadata(root.path()).unwrap();
        assert!(metadata
            .feature_flags
            .remove(format::PAGED_CONCURRENT_INDEX_BASELINE_V1));
        fs::write(&format_path, serde_json::to_vec(&metadata).unwrap()).unwrap();
        assert!(matches!(
            BicDb::open_with_config(root.path(), config()),
            Err(BicDbError::FormatCompatibility(message)) if message.contains("baseline requires its reader fence")
        ));
        fs::write(format_path, saved_format).unwrap();
        {
            let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
            assert!(db.paged_records_handle().is_none());
            assert!(db.index_definitions().is_empty());
            assert!(db
                .begin_paged_concurrent_index_baseline(&owned, limits, &cancel)
                .is_err());
            assert!(!db
                .retire_paged_concurrent_index_baseline_step(&owned, &cancel)
                .unwrap());
        }
        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        assert!(!private_entry(&db, &owned, "a", 1));
        assert!(db
            .retire_paged_concurrent_index_baseline_step(&owned, &cancel)
            .unwrap());
        assert!(db.drop_collection("items").unwrap());
        db.create_collection("items").unwrap();
        let next = db
            .reserve_paged_concurrent_index(definition("pending"))
            .unwrap();
        assert_ne!(owned.physical_index, next.physical_index);
        assert!(db
            .retire_paged_concurrent_index_baseline_step(&owned, &cancel)
            .is_err());
    }

    #[test]
    fn prior_raw_capability_refuses_the_first_baseline_phase() {
        let root = tempfile::tempdir().unwrap();
        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        db.activate_local_namespace_identity_v1().unwrap();
        db.create_collection("items").unwrap();
        let owned = db
            .reserve_paged_concurrent_index(definition("pending"))
            .unwrap();
        drop(db.paged_records_handle().unwrap());
        assert!(db
            .begin_paged_concurrent_index_baseline(
                &owned,
                PagedBTreeBuildLimits::default(),
                &CancellationToken::uncancelable(),
            )
            .is_err());
        assert!(db.owned_reservation(&owned).unwrap().phase.is_reserved());
        assert!(!format::read_or_legacy_metadata(root.path())
            .unwrap()
            .feature_flags
            .contains(format::PAGED_CONCURRENT_INDEX_BASELINE_V1));
        db.release_paged_concurrent_index(&owned).unwrap();
    }

    #[test]
    fn reservation_survives_reopen_without_enrolling_writes_or_queries() {
        let root = tempfile::tempdir().unwrap();
        let reservation = {
            let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
            db.create_collection("items").unwrap();
            let pending = definition("pending");
            assert!(db.reserve_paged_concurrent_index(pending.clone()).is_err());
            db.activate_local_namespace_identity_v1().unwrap();
            let reservation = db.reserve_paged_concurrent_index(pending).unwrap();
            db.require_current_paged_concurrent_index(&reservation)
                .unwrap();
            db.create_index(definition("unrelated")).unwrap();
            assert!(db.rename_index("unrelated", "PENDING").is_err());
            reservation
        };

        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        db.require_current_paged_concurrent_index(&reservation)
            .unwrap();
        assert_eq!(db.index_definitions(), [definition("unrelated")]);
        assert!(db.create_index(definition("pending")).is_err());
        assert!(db
            .create_index(definition(&reservation.physical_index))
            .is_err());
        assert!(db.drop_index("pending").is_err());
        assert!(db
            .reserve_paged_concurrent_index(definition("PENDING"))
            .is_err());
        db.insert(
            "items",
            Record::new("row").with_metadata(serde_json::json!({"value": 7})),
        )
        .unwrap();
        let paged = db.paged_records.as_ref().unwrap();
        let snapshot = paged.latest_snapshot();
        assert!(!paged
            .index_has_entries(&snapshot, &reservation.physical_index)
            .unwrap());
        assert!(db.lookup_index("pending", &[IndexValue::from(7)]).is_err());
        let mut changed = reservation.clone();
        changed.run_id = Uuid::now_v7();
        assert!(db.release_paged_concurrent_index(&changed).is_err());
        db.release_paged_concurrent_index(&reservation).unwrap();
        drop(db);

        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        assert!(db.paged_concurrent_index_reservations.is_empty());
        assert!(format::read_or_legacy_metadata(root.path())
            .unwrap()
            .feature_flags
            .contains(format::PAGED_CONCURRENT_INDEX_RESERVATION_V1));
        let replacement = db
            .reserve_paged_concurrent_index(definition("pending"))
            .unwrap();
        assert_ne!(replacement.physical_index, reservation.physical_index);
        assert!(db.release_paged_concurrent_index(&reservation).is_err());
    }

    #[test]
    fn reservation_cannot_adopt_a_recreated_collection_after_reopen() {
        let root = tempfile::tempdir().unwrap();
        let reservation = {
            let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
            db.activate_local_namespace_identity_v1().unwrap();
            db.create_collection("items").unwrap();
            let reservation = db
                .reserve_paged_concurrent_index(definition("pending"))
                .unwrap();
            assert!(db.drop_collection("items").unwrap());
            db.create_collection("items").unwrap();
            assert_ne!(
                db.local_namespace_identity("items").unwrap(),
                Some(reservation.backing_id)
            );
            reservation
        };
        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        assert!(db
            .require_current_paged_concurrent_index(&reservation)
            .is_err());
        db.release_paged_concurrent_index(&reservation).unwrap();
        db.create_index(definition("pending")).unwrap();
    }

    #[test]
    fn sql_identity_reopens_with_the_exact_ready_generation() {
        let root = tempfile::tempdir().unwrap();
        let token = CancellationToken::uncancelable();
        let limits = PagedBTreeBuildLimits::default();
        let identity = PagedConcurrentSqlIndexIdentity {
            schema_name: "public".into(),
            index_name: "pending".into(),
            index_oid: 1_000_007,
            table_oid: 33_007,
        };
        let reservation = {
            let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
            db.activate_local_namespace_identity_v1().unwrap();
            db.create_collection("items").unwrap();
            db.insert("items", row("live", 4)).unwrap();
            let owned = db
                .reserve_paged_concurrent_sql_index(definition("pending"), identity.clone())
                .unwrap();
            let before = db
                .resolve_paged_concurrent_sql_index("public", "pending")
                .unwrap()
                .unwrap();
            assert!(!before.state.ready && !before.state.valid && before.state.live);
            assert_eq!(before.run_id, owned.run_id);
            assert!(db.drop_collection("items").is_err());
            assert!(db.paged_records_handle().is_none());
            let mut duplicate = identity.clone();
            duplicate.index_name = "other".into();
            assert!(db
                .reserve_paged_concurrent_sql_index(definition("other"), duplicate)
                .is_err());

            let mut baseline = db
                .begin_paged_concurrent_index_baseline(&owned, limits, &token)
                .unwrap();
            loop {
                let batch = baseline.scan(&token).unwrap();
                if baseline.apply(&db, batch, &token).unwrap().is_none() {
                    break;
                }
            }
            db.enroll_paged_concurrent_index_writer(&baseline, &token)
                .unwrap();
            owned
        };

        let mut reopened = BicDb::open_with_config(root.path(), config()).unwrap();
        let observed = reopened
            .resolve_paged_concurrent_sql_index("public", "pending")
            .unwrap()
            .unwrap();
        assert_eq!(observed.identity, identity);
        assert_eq!(observed.run_id, reservation.run_id);
        assert!(observed.state.ready && !observed.state.valid && observed.state.live);
        assert!(reopened
            .resolve_paged_concurrent_sql_index("other", "pending")
            .unwrap()
            .is_none());
        reopened.insert("items", row("live", 8)).unwrap();
        assert!(private_entry(&reopened, &reservation, "live", 8));

        let mut validation = reopened
            .begin_paged_concurrent_index_validation(&reservation, limits, &token)
            .unwrap();
        loop {
            let batch = validation.scan(&token).unwrap();
            if validation.apply(&reopened, batch, &token).unwrap() {
                break;
            }
        }
        reopened
            .record_paged_concurrent_index_validation(&validation, &token)
            .unwrap();
        assert!(reopened.index_definitions().is_empty());
        assert!(reopened
            .lookup_index("pending", &[IndexValue::from(8)])
            .is_err());
        let publication = reopened
            .begin_paged_concurrent_index_publication(&reservation, &token)
            .unwrap();
        let io_fault =
            bicdb_page::test_faults::arm_io_failure("index_catalog.rename", root.path(), 1, false);
        assert!(matches!(
            reopened.try_publish_paged_concurrent_index(&publication, &token),
            Err(BicDbError::WriteFailed { site, .. }) if site == "index_catalog.rename"
        ));
        assert!(matches!(
            reopened.owned_reservation(&reservation).unwrap().phase,
            Phase::ValidatedInvalid { .. }
        ));
        assert!(reopened.indexes.is_empty());
        assert!(reopened.btree_bindings.lock().is_empty());
        drop(io_fault);
        drop(publication);
        drop(reopened);

        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        let publication = db
            .begin_paged_concurrent_index_publication(&reservation, &token)
            .unwrap();
        assert!(db
            .try_publish_paged_concurrent_index(&publication, &token)
            .unwrap());
        drop(publication);
        drop(db);

        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        let observed = db
            .resolve_paged_concurrent_sql_index("public", "pending")
            .unwrap()
            .unwrap();
        assert_eq!(observed.identity, identity);
        assert_eq!(observed.run_id, reservation.run_id);
        assert!(observed.state.ready && observed.state.valid && observed.state.live);
        assert!(db
            .ready_private_index_for_write("items", db.last_commit_seq() + 1)
            .unwrap()
            .is_none());
        assert_eq!(
            db.paged_concurrent_sql_index_oids().unwrap(),
            vec![identity.index_oid]
        );
        assert!(db.paged_records_handle().is_none());
        assert!(db.drop_index("pending").is_err());
        assert!(db.rename_index("pending", "other").is_err());
        assert!(db.rebuild_paged_btree_index("pending", None).is_err());
        assert!(db.drop_collection("items").is_err());
        db.insert("items", row("live", 10)).unwrap();
        assert!(db
            .lookup_index("pending", &[IndexValue::from(8)])
            .unwrap()
            .is_empty());
        assert_eq!(
            db.lookup_index("pending", &[IndexValue::from(10)]).unwrap(),
            vec!["live".to_string()]
        );
        drop(db);

        let catalog_path = root.path().join(DEFAULT_INDEX_CATALOG);
        let saved_catalog = fs::read(&catalog_path).unwrap();
        let mut invalid_catalog: IndexCatalog = serde_json::from_slice(&saved_catalog).unwrap();
        invalid_catalog.btree_bindings.remove("pending");
        fs::write(&catalog_path, serde_json::to_vec(&invalid_catalog).unwrap()).unwrap();
        assert!(matches!(
            BicDb::open_with_config(root.path(), config()),
            Err(BicDbError::FormatCompatibility(message)) if message.contains("exact published binding")
        ));
        fs::write(catalog_path, saved_catalog).unwrap();

        let mut format = format::read_or_legacy_metadata(root.path()).unwrap();
        assert!(format
            .feature_flags
            .remove(format::PAGED_CONCURRENT_SQL_INDEX_PUBLISHED_V1));
        fs::write(
            root.path().join(format::FORMAT_METADATA_FILE),
            serde_json::to_vec(&format).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            BicDb::open_with_config(root.path(), config()),
            Err(BicDbError::FormatCompatibility(message)) if message.contains("published SQL concurrent index requires its reader fence")
        ));
    }

    #[test]
    fn reopen_refuses_unfenced_or_duplicate_reservations() {
        let root = tempfile::tempdir().unwrap();
        let reservation = {
            let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
            db.activate_local_namespace_identity_v1().unwrap();
            db.create_collection("items").unwrap();
            db.reserve_paged_concurrent_index(definition("pending"))
                .unwrap()
        };
        assert!(matches!(
            BicDb::open_with_config(root.path(), config().with_secondary_indexes(false)),
            Err(BicDbError::FormatCompatibility(message)) if message.contains("index catalog")
        ));
        let path = root.path().join(format::FORMAT_METADATA_FILE);
        let saved = fs::read(&path).unwrap();
        let mut metadata = format::read_or_legacy_metadata(root.path()).unwrap();
        assert!(metadata
            .feature_flags
            .remove(format::PAGED_CONCURRENT_INDEX_RESERVATION_V1));
        fs::write(&path, serde_json::to_vec(&metadata).unwrap()).unwrap();
        assert!(matches!(
            BicDb::open_with_config(root.path(), config()),
            Err(BicDbError::FormatCompatibility(message)) if message.contains("reader fence")
        ));
        fs::write(path, saved).unwrap();

        let path = root.path().join(DEFAULT_INDEX_CATALOG);
        let mut catalog: IndexCatalog = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        catalog
            .paged_concurrent_index_reservations
            .push(reservation);
        fs::write(path, serde_json::to_vec(&catalog).unwrap()).unwrap();
        assert!(matches!(
            BicDb::open_with_config(root.path(), config()),
            Err(BicDbError::FormatCompatibility(message)) if message.contains("collides")
        ));
    }
}
