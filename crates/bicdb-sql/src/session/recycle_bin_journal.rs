//! Durable intent for recycle moves. Decisions are ordinary writes in the
//! caller's transaction, so its row changes and DDL decision share one WAL commit.
use super::recycle_bin::*;
use super::*;
const INTENTS: &str = "__bicdb_recycle_intents";
const PURGES: &str = "__bicdb_recycle_purges";
const CREATIONS: &str = "__bicdb_recycle_creations";

/// Native rollback journals are implementation collections, never SQL tables.
/// Compare physical names exactly so identically named user relations in a
/// private SQL schema remain accessible through their encoded storage name.
pub(crate) fn is_catalog_journal_collection(name: &str) -> bool {
    [INTENTS, PURGES, CREATIONS].contains(&name) || super::rename_journal::is_collection(name)
}

/// Check for live recovery work without materializing journal payloads or
/// registering a repair while an unrelated native transaction is active.
pub(super) fn collection_has_visible_records(db: &BicDb, collection: &str) -> Result<bool> {
    match db.collection_policy(collection) {
        Ok(_) => {}
        Err(BicDbError::CollectionNotFound(_)) => return Ok(false),
        Err(error) => return Err(error.into()),
    }
    let reader = db.begin_transaction()?;
    let mut after: Option<String> = None;
    loop {
        let lower = after
            .as_deref()
            .map(std::ops::Bound::Excluded)
            .unwrap_or(std::ops::Bound::Unbounded);
        let (ids, complete) = reader.scan_collection_record_key_batch_in_range_unchecked(
            collection,
            lower,
            std::ops::Bound::Unbounded,
            false,
            128,
        )?;
        if ids.is_empty() && !complete {
            return Err(SqlError::InvalidSql(
                "catalog-intent probe made no progress".into(),
            ));
        }
        for id in &ids {
            if reader.get(collection, id)?.is_some() {
                reader.rollback()?;
                return Ok(true);
            }
        }
        if complete {
            reader.rollback()?;
            return Ok(false);
        }
        after = ids.last().cloned();
    }
}

pub(super) fn has_pending_recovery(db: &BicDb) -> Result<bool> {
    for collection in [INTENTS, PURGES, CREATIONS] {
        if collection_has_visible_records(db, collection)? {
            return Ok(true);
        }
    }
    super::rename_journal::has_pending_recovery(db)
}

const CREATED_PREFIX: &str = "__bicdb_created_";
#[derive(Clone, Serialize, Deserialize)]
struct CreationIntent {
    table: String,
    storage: String,
    order: u64,
}

// A reused logical name alone cannot prove that startup owns its backing.
// Allocate an unreachable, unique backing only after its identity is durable.
// The outer transaction removes this intent in the same decision as its rows.
pub(super) fn create_replacement_collection(
    session: &mut SqlSession<'_>,
    name: &str,
) -> Result<bool> {
    if session.tx.is_none()
        || !session.ddl_undo.iter().any(|undo| match undo {
            DdlUndo::RestoreFromRecycleBin { target, .. }
            | DdlUndo::RestoreScopedRecycleMove { target, .. } => target == name,
            DdlUndo::RestoreRenameJournal { old_table, .. } => old_table == name,
            _ => false,
        })
    {
        return Ok(false);
    }
    let storage = format!("{CREATED_PREFIX}{}", uuid::Uuid::new_v4().simple());
    let sequence = {
        let db = session.db_mut()?;
        db.enable_sql_catalog_intents()?;
        db.create_collection(CREATIONS)?;
        let mut tx = db.begin_transaction()?;
        let intent = CreationIntent {
            table: name.to_string(),
            storage: storage.clone(),
            order: tx.id().0,
        };
        tx.insert(
            CREATIONS,
            Record::new(&storage).with_metadata(serde_json::to_value(intent)?),
        )?;
        tx.commit_with_sequence()?
    };
    session.ddl_undo.push(DdlUndo::DropCollection {
        name: name.to_string(),
        creation_intent: Some(storage.clone()),
        creation_receipt: None,
    });
    stage("recreate_intent");
    let access = replacement_scope(session, name, &storage)?;
    let owner = session.tx.take().expect("explicit replacement transaction");
    let created = session
        .db_mut()
        .and_then(|db| Ok(db.create_collection_for_transaction_undo(&owner, &storage, name)?));
    session.tx = Some(owner);
    let receipt = created?;
    let Some(DdlUndo::DropCollection {
        creation_receipt, ..
    }) = session.ddl_undo.last_mut()
    else {
        unreachable!("replacement undo was registered before native creation")
    };
    *creation_receipt = Some(receipt);
    stage("recreate_backing");
    session.db_mut()?.rename_collection(&storage, name)?;
    stage("recreate_name");
    drop(access);
    session
        .tx
        .as_mut()
        .expect("explicit replacement transaction")
        .delete_many_with_statement_snapshots(CREATIONS, [(&storage, sequence)])?;
    stage("recreate_decision");
    Ok(true)
}

fn replacement_scope(
    session: &SqlSession<'_>,
    name: &str,
    storage: &str,
) -> Result<Option<bicdb_core::CatalogScopeAccess>> {
    let id = session.ddl_undo.iter().rev().find_map(|undo| match undo {
        DdlUndo::RestoreScopedRecycleMove { bin_name, target } if target == name => {
            Some(bin_name.as_str())
        }
        _ => None,
    });
    let Some(id) = id else {
        return Ok(None);
    };
    let db = session.db_ref();
    let scope = db
        .catalog_scope_for_context(id)?
        .ok_or_else(|| SqlError::InvalidSql("replacement lost its scoped recycle move".into()))?;
    if !has_undecided_scoped_move(db, id)? {
        return Err(SqlError::InvalidSql(
            "replacement requires an undecided recycle move".into(),
        ));
    }
    session
        .tx
        .as_ref()
        .expect("transactional replacement")
        .check_catalog_scope_owner(&scope)?;
    Ok(Some(db.enter_catalog_scope_with_publication_resources(
        &scope,
        &[storage.to_string()],
    )?))
}

fn validate_creation(intent: &CreationIntent, id: &str) -> Result<()> {
    require_user_relation_name(&intent.table)?;
    if intent.storage != id
        || !id.starts_with(CREATED_PREFIX)
        || uuid::Uuid::parse_str(&id[CREATED_PREFIX.len()..]).is_err()
    {
        return Err(SqlError::InvalidSql(
            "invalid replacement creation intent identity".into(),
        ));
    }
    Ok(())
}

fn rollback_creation(db: &mut BicDb, intent: &CreationIntent) -> Result<()> {
    rollback_creation_with_owner(db, intent, None, &[], None)
}

fn rollback_creation_with_owner(
    db: &mut BicDb,
    intent: &CreationIntent,
    mut owner: Option<&mut Transaction>,
    contexts: &[String],
    receipt: Option<&bicdb_core::CatalogCreatedCollectionUndo>,
) -> Result<()> {
    let collections = db.collections();
    let target = collections.iter().find(|meta| meta.name == intent.table);
    let staged = collections.iter().find(|meta| meta.name == intent.storage);
    if target.is_some() && staged.is_some()
        || target.is_some_and(|meta| meta.storage() != intent.storage)
        || staged.is_some_and(|meta| meta.storage() != intent.storage)
    {
        return Err(SqlError::InvalidSql(format!(
            "ambiguous replacement backing for {}",
            intent.table
        )));
    }
    if (target.is_some() || staged.is_some()) && receipt.is_some() {
        let receipt = receipt.unwrap();
        let current = match owner.as_deref() {
            Some(owner) => db.check_created_collection_undo_owner(owner, receipt)?,
            None => db.check_created_collection_undo_identity(receipt)?,
        };
        if current != intent.table && current != intent.storage {
            return Err(SqlError::InvalidSql(
                "replacement creation witness has a different live name".into(),
            ));
        }
    }
    if target.is_some() {
        // Every removed object belongs to the independently proven backing;
        // never prune a collection merely because its logical name was reused.
        let (grants, triggers, sequences) = {
            // Full rollback consumed the business reader. Re-enter only the
            // independently checked undecided context while discovering this
            // backing's metadata; mutation guards below are per record.
            let _access = super::rename_journal::record_mutation_access(
                db,
                owner.as_deref(),
                contexts,
                SCHEMA_COLLECTION,
                &intent.table,
            )?;
            (
                list_privileges(db)?,
                list_triggers(db)?,
                list_sequences(db)?,
            )
        };
        {
            let _access = super::rename_journal::record_mutation_access(
                db,
                owner.as_deref(),
                contexts,
                SCHEMA_COLLECTION,
                &intent.table,
            )?;
            delete_schema(db, &intent.table)?;
        }
        for grant in grants {
            if grant.object_type == PrivilegeObjectType::Table && grant.object_name == intent.table
            {
                let _access = super::rename_journal::record_mutation_access(
                    db,
                    owner.as_deref(),
                    contexts,
                    PRIVILEGE_COLLECTION,
                    &privilege_key(&grant),
                )?;
                delete_privilege(db, &grant)?;
            }
        }
        for trigger in triggers {
            if trigger.table_name == intent.table {
                let _access = super::rename_journal::record_mutation_access(
                    db,
                    owner.as_deref(),
                    contexts,
                    TRIGGER_COLLECTION,
                    &trigger_key(&intent.table, &trigger.name),
                )?;
                delete_trigger(db, &trigger.name, Some(&intent.table))?;
            }
        }
        for sequence in sequences {
            if sequence.owned_by_table.as_deref() == Some(&intent.table) {
                let _access = super::rename_journal::record_mutation_access(
                    db,
                    owner.as_deref(),
                    contexts,
                    SEQUENCE_COLLECTION,
                    &sequence.name,
                )?;
                delete_sequence(db, &sequence.name)?;
            }
        }
        let _access = if contexts.iter().any(|id| is_recycle_bin_name(id)) {
            super::rename_journal::record_mutation_access(
                db,
                owner.as_deref(),
                contexts,
                SCHEMA_COLLECTION,
                &intent.table,
            )?
        } else {
            None
        };
        match (owner.as_deref_mut(), receipt) {
            (Some(owner), Some(receipt)) => db.undo_created_collection(owner, receipt)?,
            _ => {
                db.drop_collection(&intent.table)?;
            }
        }
    } else if staged.is_some() {
        match (owner.as_deref_mut(), receipt) {
            (Some(owner), Some(receipt)) => db.undo_created_collection(owner, receipt)?,
            _ => {
                db.drop_collection(&intent.storage)?;
            }
        }
    }
    db.delete(CREATIONS, &intent.storage)?;
    Ok(())
}

pub(super) fn undo_session_creation(
    session: &mut SqlSession<'_>,
    id: &str,
    receipt: Option<&bicdb_core::CatalogCreatedCollectionUndo>,
) -> Result<()> {
    let record = session
        .db_ref()
        .get(CREATIONS, id)?
        .ok_or_else(|| SqlError::InvalidSql("missing replacement creation intent".into()))?;
    let intent: CreationIntent = serde_json::from_value(record.metadata.clone())?;
    validate_creation(&intent, id)?;
    let contexts = session.rename_journal_contexts();
    let mut owner = session.tx.take();
    let result = session.db_mut().and_then(|db| {
        rollback_creation_with_owner(db, &intent, owner.as_mut(), &contexts, receipt)
    });
    session.tx = owner;
    result
}
#[derive(Clone, Serialize, Deserialize)]
struct MoveIntent {
    entry: RecycleBinEntry,
    definitions: Vec<bicdb_core::IndexDefinition>,
    #[serde(default)]
    order: u64,
    #[serde(default)]
    restore: Option<RestorePlan>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    backing: Option<ScopedMoveBacking>,
}

#[derive(Clone, Serialize, Deserialize)]
struct ScopedMoveBacking {
    storage: String,
    namespace_id: uuid::Uuid,
    records: Vec<(String, String)>,
}
#[derive(Clone, Serialize, Deserialize)]
pub(super) struct RestorePlan {
    pub(super) id: String,
    pub(super) target: String,
    pub(super) schema: TableSchema,
    pub(super) sequences: Vec<SequenceSchema>,
    pub(super) indexes: Vec<(String, String)>,
}
pub(super) fn prepare(db: &mut BicDb, entry: &RecycleBinEntry) -> Result<u64> {
    db.enable_sql_catalog_intents()?;
    db.create_collection(INTENTS)?;
    prepare_inner(db, entry, None, None)
}
pub(super) fn prepare_restore(
    db: &mut BicDb,
    entry: &RecycleBinEntry,
    plan: RestorePlan,
) -> Result<u64> {
    db.enable_sql_catalog_intents()?;
    db.create_collection(INTENTS)?;
    prepare_inner(db, entry, Some(plan), None)
}
fn prepare_inner(
    db: &mut BicDb,
    entry: &RecycleBinEntry,
    restore: Option<RestorePlan>,
    backing: Option<ScopedMoveBacking>,
) -> Result<u64> {
    let source = if restore.is_some() {
        &entry.bin_name
    } else {
        &entry.table
    };
    let definitions = db
        .index_definitions()
        .into_iter()
        .filter(|index| &index.collection == source)
        .collect();
    let mut tx = db.begin_transaction()?;
    let intent = MoveIntent {
        entry: entry.clone(),
        definitions,
        order: tx.id().0,
        restore,
        backing,
    };
    let id = intent
        .restore
        .as_ref()
        .map(|plan| plan.id.as_str())
        .unwrap_or(&entry.bin_name);
    tx.insert(
        INTENTS,
        Record::new(id).with_metadata(serde_json::to_value(&intent)?),
    )?;
    Ok(tx.commit_with_sequence()?)
}

fn load_scoped_move(db: &BicDb, id: &str) -> Result<Option<MoveIntent>> {
    let Some(record) = db.get(INTENTS, id)? else {
        return Ok(None);
    };
    let intent: MoveIntent = serde_json::from_value(record.metadata.clone())?;
    if intent.entry.bin_name != id || intent.restore.is_some() || intent.backing.is_none() {
        return Err(SqlError::InvalidSql(
            "invalid scoped recycle move intent identity".into(),
        ));
    }
    validate_scoped_drop(db, &intent)?;
    Ok(Some(intent))
}

fn validate_scoped_drop(db: &BicDb, intent: &MoveIntent) -> Result<()> {
    db.require_sql_scoped_recycle_move_v1()?;
    let entry = &intent.entry;
    require_user_relation_name(&entry.table)?;
    if !entry
        .bin_name
        .strip_prefix("__bicdb_bin_")
        .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok())
        || entry.schema.name != entry.table
        || !intent.definitions.is_empty()
        || !entry.indexes.is_empty()
        || !entry.schema.indexes.is_empty()
        || intent.restore.is_some()
    {
        return Err(SqlError::InvalidSql(
            "scoped recycle move changed source or destination identity".into(),
        ));
    }
    Ok(())
}

pub(super) fn has_undecided_scoped_move(db: &BicDb, id: &str) -> Result<bool> {
    Ok(load_scoped_move(db, id)?.is_some())
}

pub(super) fn finish_scoped_move(db: &BicDb, id: &str) -> Result<()> {
    if has_undecided_scoped_move(db, id)? {
        return Err(SqlError::InvalidSql(
            "cannot release an undecided recycle move scope".into(),
        ));
    }
    if let Some(scope) = db.catalog_scope_for_context(id)? {
        db.finish_catalog_scope(&scope)?;
    }
    Ok(())
}

fn scoped_move_resources(
    db: &BicDb,
    entry: &RecycleBinEntry,
) -> Result<(Vec<String>, Vec<(String, String)>)> {
    let mut names = vec![entry.table.clone(), entry.bin_name.clone()];
    names.extend(
        db.catalog_operation_scope_collections()
            .iter()
            .map(|name| (*name).into()),
    );
    let mut records = vec![
        (SCHEMA_COLLECTION.into(), entry.table.clone()),
        (INTENTS.into(), entry.bin_name.clone()),
        (PURGES.into(), entry.bin_name.clone()),
        (RECYCLE_BIN_COLLECTION.into(), entry.bin_name.clone()),
    ];
    for grant in &entry.grants {
        records.push((PRIVILEGE_COLLECTION.into(), privilege_key(grant)));
    }
    for trigger in &entry.triggers {
        records.push((
            TRIGGER_COLLECTION.into(),
            trigger_key(&entry.table, &trigger.name),
        ));
    }
    for sequence in &entry.sequences {
        records.push((SEQUENCE_COLLECTION.into(), sequence.name.clone()));
    }
    // A replacement created under the retained logical name can emit default
    // ACLs that were not on the dropped table.
    for default in list_default_privileges(db)?.into_iter().filter(|default| {
        default.object_type == PrivilegeObjectType::Table
            && default.grantor.eq_ignore_ascii_case(&entry.owner)
            && (default.schema_name == "*"
                || default
                    .schema_name
                    .eq_ignore_ascii_case(&entry.schema.schema_name))
    }) {
        let grant = PrivilegeGrant {
            column: None,
            object_type: PrivilegeObjectType::Table,
            object_name: entry.table.clone(),
            grantee: default.grantee,
            privilege: default.privilege,
        };
        records.push((PRIVILEGE_COLLECTION.into(), privilege_key(&grant)));
    }
    Ok((names, records))
}

pub(super) fn prepare_scoped_move(
    session: &mut SqlSession<'_>,
    entry: &RecycleBinEntry,
) -> Result<(u64, bicdb_core::CatalogScopeAccess)> {
    let (names, records) = scoped_move_resources(session.db_ref(), entry)?;
    let namespace_id = session
        .db_ref()
        .local_namespace_identity(&entry.table)?
        .ok_or_else(|| {
            SqlError::InvalidSql("recycle move lacks an exact namespace identity".into())
        })?;
    let storage = session
        .db_ref()
        .collections()
        .into_iter()
        .find(|meta| meta.name == entry.table)
        .map(|meta| meta.storage().to_string())
        .ok_or_else(|| SqlError::InvalidSql("recycle move source does not exist".into()))?;
    {
        let db = session.db_mut()?;
        db.enable_sql_catalog_intents()?;
        // Reserve record identities only after the catalog backings exist.
        for collection in [
            INTENTS,
            PURGES,
            RECYCLE_BIN_COLLECTION,
            PRIVILEGE_COLLECTION,
        ] {
            db.create_collection(collection)?;
        }
    }
    let owner = session.tx.as_ref().expect("transactional recycle move");
    if session
        .db_ref()
        .collection_row_lock_holders(&entry.table)
        .iter()
        .any(|id| *id != owner.id())
    {
        return Err(BicDbError::TransactionConflict(
            "cannot drop table while another transaction holds its row locks".into(),
        )
        .into());
    }
    let scope = owner.reserve_catalog_resources(&names, &records)?;
    let mut scope_releasable = true;
    let prepared = (|| -> Result<_> {
        let access = session.db_ref().enter_catalog_scope(&scope)?;
        session.db_ref().enable_sql_scoped_recycle_move_v1()?;
        // Keep admission if journal publication or its cleanup has an
        // uncertain outcome. No backing mutation is allowed in that case.
        scope_releasable = false;
        let sequence = prepare_inner(
            session.db_mut()?,
            entry,
            None,
            Some(ScopedMoveBacking {
                storage,
                namespace_id,
                records,
            }),
        )?;
        let owner = session.tx.as_ref().expect("transactional recycle move");
        if let Err(error) = owner.retain_catalog_scope(&scope, &entry.bin_name) {
            clear(session.db_mut()?, &entry.bin_name)?;
            scope_releasable = true;
            return Err(error.into());
        }
        Ok((sequence, access))
    })();
    if prepared.is_err() && scope_releasable {
        let owner = session.tx.as_ref().expect("transactional recycle move");
        let _ = owner.release_catalog_scope(&scope);
    }
    prepared
}

pub(super) fn undo_scoped_move(session: &mut SqlSession<'_>, id: &str) -> Result<()> {
    let db = session.db_ref();
    let Some(intent) = load_scoped_move(db, id)? else {
        return finish_scoped_move(db, id);
    };
    let scope = db
        .catalog_scope_for_context(id)?
        .ok_or_else(|| SqlError::InvalidSql("missing live recycle move scope".into()))?;
    match session.tx.as_ref() {
        Some(owner) => owner.check_catalog_scope_owner(&scope)?,
        None => db.resume_catalog_scope_for_recovery(&scope)?,
    }
    let entry = &intent.entry;
    let backing = intent.backing.as_ref().expect("validated scoped move");
    db.check_catalog_scope_resources(
        &scope,
        &[entry.table.clone(), entry.bin_name.clone()],
        &backing.records,
    )?;
    let access = db.enter_catalog_scope(&scope)?;
    let mut owner = session.tx.take();
    let result = session
        .db_mut()
        .and_then(|db| rollback_drop_move(db, &intent, owner.as_mut()));
    session.tx = owner;
    drop(access);
    result?;
    finish_scoped_move(session.db_ref(), id)
}
pub(super) fn decide(session: &mut SqlSession<'_>, bin: &str, sequence: u64) -> Result<()> {
    match session.tx.as_mut() {
        Some(tx) => tx.delete_many_with_statement_snapshots(INTENTS, [(bin, sequence)])?,
        None => {
            session.db_mut()?.delete(INTENTS, bin)?;
        }
    }
    Ok(())
}
pub(super) fn clear(db: &mut BicDb, bin: &str) -> Result<()> {
    // Called after metadata restoration, so repeated recovery stays safe.
    let mut tx = db.begin_transaction()?;
    tx.delete(INTENTS, bin)?;
    tx.commit()?;
    Ok(())
}
#[inline]
pub(super) fn stage(_name: &str) {
    #[cfg(test)]
    if std::env::var("BICDB_TEST_RECYCLE_CUT").ok().as_deref() == Some(_name) {
        std::process::exit(99);
    }
}
pub(super) fn clear_if_present(db: &mut BicDb, bin: &str) -> Result<()> {
    match db.get(INTENTS, bin) {
        Ok(Some(_)) => clear(db, bin),
        Ok(None) | Err(BicDbError::CollectionNotFound(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}
pub(super) fn prepare_purge(db: &mut BicDb, entry: &RecycleBinEntry) -> Result<()> {
    db.enable_sql_catalog_intents()?;
    db.create_collection(PURGES)?;
    db.insert(
        PURGES,
        Record::new(entry.bin_name.clone()).with_metadata(serde_json::to_value(entry)?),
    )?;
    Ok(())
}
pub(super) fn schedule_purge(session: &mut SqlSession<'_>, entry: &RecycleBinEntry) -> Result<()> {
    session.db_mut()?.create_collection(PURGES)?;
    session.tx.as_mut().expect("transactional purge").insert(
        PURGES,
        Record::new(&entry.bin_name).with_metadata(serde_json::to_value(entry)?),
    )?;
    Ok(())
}
pub(super) fn purge_is_decided(db: &BicDb, bin: &str) -> Result<bool> {
    match db.get(PURGES, bin) {
        Ok(record) => Ok(record.is_some()),
        Err(BicDbError::CollectionNotFound(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}
pub(super) fn finish_purge(db: &mut BicDb, entry: &RecycleBinEntry) -> Result<()> {
    if db
        .collections()
        .iter()
        .any(|meta| meta.name == entry.bin_name)
    {
        db.drop_collection(&entry.bin_name)?;
    }
    stage("purge_collection");
    stage("deferred_purge_collection");
    // Decided purges are already hidden from the public recycle-bin view.
    let has_entry = match db.get(RECYCLE_BIN_COLLECTION, &entry.bin_name) {
        Ok(record) => record.is_some(),
        Err(BicDbError::CollectionNotFound(_)) => false,
        Err(error) => return Err(error.into()),
    };
    if has_entry {
        delete_recycle_bin_entry(db, &entry.bin_name)?;
    }
    stage("purge_entry");
    stage("deferred_purge_entry");
    clear_if_present(db, &entry.bin_name)?;
    db.delete(PURGES, &entry.bin_name)?;
    Ok(())
}
pub(super) fn recover_purges(db: &mut BicDb) -> Result<usize> {
    let records = match db.scan_collection(PURGES) {
        Ok(records) => records,
        Err(BicDbError::CollectionNotFound(_)) => return Ok(0),
        Err(error) => return Err(error.into()),
    };
    let count = records.len();
    for record in records {
        let entry: RecycleBinEntry = serde_json::from_value(record.metadata)?;
        if record.id != entry.bin_name
            || !entry.bin_name.starts_with("__bicdb_bin_")
            || uuid::Uuid::parse_str(&entry.bin_name["__bicdb_bin_".len()..]).is_err()
        {
            return Err(SqlError::InvalidSql(
                "invalid recycle purge intent identity".into(),
            ));
        }
        finish_purge(db, &entry)?;
    }
    Ok(count)
}
pub(super) fn recover(db: &mut BicDb) -> Result<usize> {
    let purge_repairs = recover_purges(db)?;
    let records = match db.scan_collection(INTENTS) {
        Ok(records) => records,
        Err(BicDbError::CollectionNotFound(_)) => Vec::new(),
        Err(error) => return Err(error.into()),
    };
    let mut intents = records
        .into_iter()
        .map(|record| {
            let intent: MoveIntent = serde_json::from_value(record.metadata)?;
            let id = intent
                .restore
                .as_ref()
                .map(|plan| plan.id.as_str())
                .unwrap_or(&intent.entry.bin_name);
            if record.id != id {
                return Err(SqlError::InvalidSql(
                    "recycle intent identity mismatch".into(),
                ));
            }
            if intent.backing.is_some() {
                validate_scoped_drop(db, &intent)?;
            }
            Ok(intent)
        })
        .collect::<Result<Vec<_>>>()?;
    let creations = match db.scan_collection(CREATIONS) {
        Ok(records) => records,
        Err(BicDbError::CollectionNotFound(_)) => Vec::new(),
        Err(error) => return Err(error.into()),
    };
    enum PendingIntent {
        Move(MoveIntent),
        Creation(CreationIntent),
        Rename(super::rename_journal::PendingRename),
    }
    let mut pending = intents
        .drain(..)
        .map(PendingIntent::Move)
        .collect::<Vec<_>>();
    for record in creations {
        let creation: CreationIntent = serde_json::from_value(record.metadata)?;
        validate_creation(&creation, &record.id)?;
        pending.push(PendingIntent::Creation(creation));
    }
    pending.extend(
        super::rename_journal::pending(db)?
            .into_iter()
            .map(PendingIntent::Rename),
    );
    pending.sort_by_key(|intent| {
        std::cmp::Reverse(match intent {
            PendingIntent::Move(intent) => intent.order,
            PendingIntent::Creation(intent) => intent.order,
            PendingIntent::Rename(intent) => intent.order,
        })
    });
    let mut repaired = purge_repairs;
    for intent in pending {
        let intent = match intent {
            PendingIntent::Move(intent) => intent,
            PendingIntent::Rename(intent) => {
                super::rename_journal::rollback(db, &intent.id)?;
                repaired += 1;
                continue;
            }
            PendingIntent::Creation(intent) => {
                rollback_creation(db, &intent)?;
                repaired += 1;
                continue;
            }
        };
        if intent.restore.is_some() {
            rollback_restore(db, &intent)?;
            repaired += 1;
            continue;
        }
        rollback_drop_move(db, &intent, None)?;
        repaired += 1;
    }
    super::rename_journal::collect_orphans(db)?;
    Ok(repaired)
}

fn restore_backing_state(db: &BicDb, intent: &MoveIntent) -> Result<bool> {
    let plan = intent.restore.as_ref().expect("restore intent");
    let collections = db.collections();
    let target = collections.iter().any(|meta| meta.name == plan.target);
    let bin = collections
        .iter()
        .any(|meta| meta.name == intent.entry.bin_name);
    if target == bin {
        return Err(SqlError::InvalidSql(format!(
            "ambiguous pending restore intent {}",
            plan.id
        )));
    }
    let indexes = db.index_definitions();
    for definition in &intent.definitions {
        let restored = plan
            .indexes
            .iter()
            .find(|(from, _)| from == &definition.name)
            .map(|(_, to)| to)
            .ok_or_else(|| SqlError::InvalidSql("restore intent missing index mapping".into()))?;
        let matching = indexes
            .iter()
            .filter(|index| index.name == definition.name || index.name == *restored)
            .collect::<Vec<_>>();
        let [current] = matching.as_slice() else {
            return Err(SqlError::InvalidSql(format!(
                "ambiguous pending restore index {}",
                definition.name
            )));
        };
        let mut expected = definition.clone();
        expected.name = current.name.clone();
        expected.collection = if target {
            plan.target.clone()
        } else {
            intent.entry.bin_name.clone()
        };
        if **current != expected {
            return Err(SqlError::InvalidSql(format!(
                "conflicting pending restore index {}",
                current.name
            )));
        }
    }
    Ok(target)
}
fn rollback_restore(db: &mut BicDb, intent: &MoveIntent) -> Result<()> {
    let plan = intent.restore.as_ref().expect("restore intent");
    if restore_backing_state(db, intent)? {
        db.rename_collection(&plan.target, &intent.entry.bin_name)?;
    }
    let indexes = db.index_definitions();
    for (scoped, restored) in &plan.indexes {
        if scoped != restored && indexes.iter().any(|index| index.name == *restored) {
            if !db.rename_index(restored, scoped)? {
                return Err(SqlError::InvalidSql(format!(
                    "pending restore index {restored} disappeared"
                )));
            }
        }
    }
    delete_schema(db, &plan.target)?;
    for grant in &intent.entry.grants {
        let mut grant = grant.clone();
        grant.object_name = plan.target.clone();
        delete_privilege(db, &grant)?;
    }
    for trigger in &intent.entry.triggers {
        delete_trigger(db, &trigger.name, Some(&plan.target))?;
    }
    for sequence in &plan.sequences {
        delete_sequence(db, &sequence.name)?;
    }
    save_recycle_bin_entry(db, &intent.entry)?;
    clear(db, &plan.id)?;
    sql_index_definitions_cache_clear();
    Ok(())
}
pub(super) fn undo_restore(session: &mut SqlSession<'_>, id: &str) -> Result<()> {
    let record = session
        .db_ref()
        .get(INTENTS, id)?
        .ok_or_else(|| SqlError::InvalidSql("missing restore undo intent".into()))?;
    let intent: MoveIntent = serde_json::from_value(record.metadata.clone())?;
    let plan = intent
        .restore
        .as_ref()
        .ok_or_else(|| SqlError::InvalidSql("invalid restore undo intent".into()))?;
    if restore_backing_state(session.db_ref(), &intent)? {
        session.rename_recycle_collection(&plan.target, &intent.entry.bin_name)?;
    }
    rollback_restore(session.db_mut()?, &intent)
}

fn rollback_drop_move(
    db: &mut BicDb,
    intent: &MoveIntent,
    owner: Option<&mut Transaction>,
) -> Result<()> {
    let entry = &intent.entry;
    let collections = db.collections();
    let original = collections.iter().any(|c| c.name == entry.table);
    let bin = collections.iter().any(|c| c.name == entry.bin_name);
    if let Some(backing) = &intent.backing {
        validate_scoped_drop(db, intent)?;
        let expected_name = if bin { &entry.bin_name } else { &entry.table };
        let (storage, namespace) = db
            .resolve_native_backing(&backing.storage, backing.namespace_id)?
            .ok_or_else(|| {
                SqlError::InvalidSql("scoped recycle move lost its original backing".into())
            })?;
        if !collections.iter().any(|meta| {
            &meta.name == expected_name
                && meta.storage() == storage
                && meta.local_namespace_id == Some(namespace)
        }) {
            return Err(SqlError::InvalidSql(
                "scoped recycle move found a different actual backing".into(),
            ));
        }
        if db
            .index_definitions()
            .iter()
            .any(|definition| &definition.collection == expected_name)
            || db.has_vector_index(expected_name)
            || db.flashback_config(expected_name)?.is_some()
        {
            return Err(SqlError::InvalidSql(
                "scoped recycle move found unreserved backing dependencies".into(),
            ));
        }
    }
    if original == bin {
        return Err(SqlError::InvalidSql(format!(
            "ambiguous pending recycle intent {}: expected exactly one backing collection",
            entry.bin_name
        )));
    }
    // Validate all index identities before changing names. An original
    // namespace reused by another object must survive for diagnosis.
    let indexes = db.index_definitions();
    let mut renames = Vec::new();
    for definition in &intent.definitions {
        let scoped = entry
            .indexes
            .iter()
            .find(|(_, name)| name == &definition.name)
            .map(|(name, _)| name)
            .ok_or_else(|| SqlError::InvalidSql("recycle intent missing index mapping".into()))?;
        let matches = indexes
            .iter()
            .filter(|index| index.name == definition.name || index.name == *scoped)
            .collect::<Vec<_>>();
        let [current] = matches.as_slice() else {
            return Err(SqlError::InvalidSql(format!(
                "ambiguous pending recycle index {}",
                definition.name
            )));
        };
        let mut expected = definition.clone();
        expected.name = current.name.clone();
        expected.collection = if bin {
            entry.bin_name.clone()
        } else {
            entry.table.clone()
        };
        if **current != expected {
            return Err(SqlError::InvalidSql(format!(
                "pending recycle index {} has conflicting definition",
                current.name
            )));
        }
        if current.name != definition.name {
            renames.push((current.name.clone(), definition.name.clone()));
        }
    }
    if bin {
        if let Some(owner) = owner {
            db.rename_collection_preserving_pending_writes(owner, &entry.bin_name, &entry.table)?;
        } else {
            db.rename_collection(&entry.bin_name, &entry.table)?;
        }
    }
    for (from, to) in renames {
        if !db.rename_index(&from, &to)? {
            return Err(SqlError::InvalidSql(format!(
                "pending recycle index {from} disappeared"
            )));
        }
    }
    save_schema(db, &entry.schema)?;
    for grant in &entry.grants {
        save_privilege(db, grant)?;
    }
    for trigger in &entry.triggers {
        save_trigger(db, trigger)?;
    }
    for sequence in &entry.sequences {
        save_sequence(db, sequence)?;
    }
    let has_entry = if intent.backing.is_some() {
        db.get(RECYCLE_BIN_COLLECTION, &entry.bin_name)?.is_some()
    } else {
        list_recycle_bin(db)?
            .iter()
            .any(|e| e.bin_name == entry.bin_name)
    };
    if has_entry {
        delete_recycle_bin_entry(db, &entry.bin_name)?;
    }
    clear(db, &entry.bin_name)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bicdb_core::{DbConfig, StorageMode};
    use std::process::Command;
    fn config(paged: bool) -> DbConfig {
        DbConfig::default().with_storage_mode(if paged {
            StorageMode::ServerPaged
        } else {
            StorageMode::EmbeddedMemory
        })
    }
    fn seed_crash_source(db: &mut BicDb) {
        let mut sql = SqlSession::new(db);
        for statement in [
            "CREATE ROLE cut_reader LOGIN NOSUPERUSER",
            "CREATE TABLE crash_source(k int PRIMARY KEY,v text,seq_id serial)",
            "CREATE INDEX crash_source_v ON crash_source(v)",
            "GRANT SELECT ON crash_source TO cut_reader",
            "CREATE FUNCTION cut_trigger_fn() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
            "CREATE TRIGGER cut_trigger BEFORE UPDATE ON crash_source FOR EACH ROW EXECUTE FUNCTION cut_trigger_fn()",
            "INSERT INTO crash_source(k,v) VALUES(1,'acknowledged')",
        ] {sql.execute(statement).unwrap_or_else(|error|panic!("{statement}: {error}"));}
    }
    fn assert_restored_metadata(db: &BicDb) {
        assert!(list_privileges(db)
            .unwrap()
            .iter()
            .any(|grant| grant.object_name == "crash_source" && grant.grantee == "cut_reader"));
        assert!(list_triggers(db)
            .unwrap()
            .iter()
            .any(|trigger| trigger.table_name == "crash_source" && trigger.name == "cut_trigger"));
        assert!(list_sequences(db).unwrap().iter().any(|sequence| sequence
            .owned_by_table
            .as_deref()
            == Some("crash_source")
            && sequence.owned_by_column.as_deref() == Some("seq_id")));
        assert!(load_schema(db, "crash_source")
            .unwrap()
            .unwrap()
            .columns
            .iter()
            .any(|column| column.name == "seq_id" && column.default_sequence.is_some()));
    }
    #[test]
    fn crash_cut_child() {
        let Ok(path) = std::env::var("BICDB_TEST_RECYCLE_PATH") else {
            return;
        };
        let paged = std::env::var("BICDB_TEST_RECYCLE_PAGED").unwrap() == "true";
        let explicit = std::env::var("BICDB_TEST_RECYCLE_EXPLICIT").unwrap() == "true";
        let mut db = BicDb::open_with_config(path, config(paged)).unwrap();
        let mut session = SqlSession::new(&mut db);
        let cut = std::env::var("BICDB_TEST_RECYCLE_CUT").unwrap();
        if cut.starts_with("deferred_purge_") {
            session.execute("SET bicdb.recyclebin=off").unwrap();
            session.execute("BEGIN").unwrap();
            session.execute("SAVEPOINT before_purge").unwrap();
            session.execute("DROP TABLE crash_source PURGE").unwrap();
            if cut == "deferred_purge_rollback" {
                session.execute("ROLLBACK TO before_purge").unwrap();
            } else if cut != "deferred_purge_pending" {
                session.execute("COMMIT").unwrap();
            }
            std::process::exit(99);
        }
        if cut.starts_with("recreate_") {
            session.execute("BEGIN").unwrap();
            session.execute("SAVEPOINT before_recreate").unwrap();
            session.execute("DROP TABLE crash_source").unwrap();
            session
                .execute("CREATE TABLE crash_source(k int PRIMARY KEY,v text)")
                .unwrap();
            session
                .execute("INSERT INTO crash_source VALUES(2,'replacement')")
                .unwrap();
            if cut.starts_with("recreate_repeat_") {
                session.execute("DROP TABLE crash_source").unwrap();
                session
                    .execute("CREATE TABLE crash_source(k int PRIMARY KEY,v text)")
                    .unwrap();
                session
                    .execute("INSERT INTO crash_source VALUES(3,'second replacement')")
                    .unwrap();
            }
            if cut.ends_with("_commit") {
                session.execute("COMMIT").unwrap();
            } else if cut.ends_with("_rollback") {
                session.execute("ROLLBACK TO before_recreate").unwrap();
            }
            std::process::exit(99);
        }
        if cut.starts_with("restore_") {
            session.execute("DROP TABLE crash_source").unwrap();
            if explicit {
                session.execute("BEGIN").unwrap();
                session.execute("SAVEPOINT before_restore").unwrap();
            }
            session
                .execute("FLASHBACK TABLE crash_source TO BEFORE DROP")
                .unwrap();
            if cut == "restore_commit" {
                session.execute("COMMIT").unwrap();
            }
            if cut == "restore_rollback" {
                session.execute("ROLLBACK TO before_restore").unwrap();
            }
            std::process::exit(99);
        }
        if cut.starts_with("cycle_") {
            session.execute("BEGIN").unwrap();
            session.execute("SAVEPOINT before_cycle").unwrap();
            session.execute("DROP TABLE crash_source").unwrap();
            session
                .execute("FLASHBACK TABLE crash_source TO BEFORE DROP")
                .unwrap();
            session.execute("DROP TABLE crash_source").unwrap();
            if cut == "cycle_commit" {
                session.execute("COMMIT").unwrap();
            }
            if cut == "cycle_rollback" {
                session.execute("ROLLBACK TO before_cycle").unwrap();
            }
            std::process::exit(99);
        }
        if explicit {
            session.execute("BEGIN").unwrap();
            session.execute("SAVEPOINT before_drop").unwrap();
            session
                .execute("UPDATE crash_source SET v='pending' WHERE k=1")
                .unwrap();
        }
        session.execute("DROP TABLE crash_source").unwrap();
        let stage = std::env::var("BICDB_TEST_RECYCLE_CUT").unwrap();
        if stage.starts_with("purge_") {
            session.execute("PURGE RECYCLEBIN").unwrap();
        }
        if stage == "commit" {
            session.execute("COMMIT").unwrap();
        }
        if stage == "rollback" {
            session.execute("ROLLBACK TO before_drop").unwrap();
        }
        std::process::exit(99);
    }
    #[test]
    fn replacement_intent_never_deletes_a_different_backing_with_the_same_name() {
        for paged in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let mut db = BicDb::open_with_config(root.path(), config(paged)).unwrap();
            seed_crash_source(&mut db);
            let intent = CreationIntent {
                table: "crash_source".into(),
                storage: format!("{CREATED_PREFIX}{}", uuid::Uuid::new_v4().simple()),
                order: 1,
            };
            assert!(rollback_creation(&mut db, &intent)
                .unwrap_err()
                .to_string()
                .contains("ambiguous"));
            assert_restored_metadata(&db);
            let mut sql = SqlSession::new(&mut db);
            assert_eq!(
                sql.execute("SELECT k,v FROM crash_source").unwrap().rows,
                vec![vec![
                    SqlValue::Int(1),
                    SqlValue::String("acknowledged".into())
                ]]
            );
        }
    }

    #[test]
    fn process_crash_deferred_purge_obeys_the_outer_transaction_decision() {
        for paged in [false, true] {
            for stage in [
                "deferred_purge_pending",
                "deferred_purge_rollback",
                "deferred_purge_decided",
                "deferred_purge_collection",
                "deferred_purge_entry",
            ] {
                let root = tempfile::tempdir().unwrap();
                {
                    let mut db = BicDb::open_with_config(root.path(), config(paged)).unwrap();
                    seed_crash_source(&mut db);
                }
                let output = Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "session::recycle_bin_journal::tests::crash_cut_child",
                        "--nocapture",
                    ])
                    .env("BICDB_TEST_RECYCLE_PATH", root.path())
                    .env("BICDB_TEST_RECYCLE_PAGED", paged.to_string())
                    .env("BICDB_TEST_RECYCLE_EXPLICIT", "true")
                    .env("BICDB_TEST_RECYCLE_CUT", stage)
                    .output()
                    .unwrap();
                assert_eq!(
                    output.status.code(),
                    Some(99),
                    "{paged}/{stage}: {} {}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
                for reopen in 0..2 {
                    let mut db = BicDb::open_with_config(root.path(), config(paged)).unwrap();
                    super::super::recycle_bin::recover_interrupted_recycle_bin_renames(&mut db)
                        .unwrap_or_else(|error| panic!("{paged}/{stage}/{reopen}: {error}"));
                    ensure_primary_key_indexes(&mut db).unwrap();
                    let mut sql = SqlSession::new(&mut db);
                    if matches!(stage, "deferred_purge_pending" | "deferred_purge_rollback") {
                        assert_eq!(
                            sql.execute("SELECT k,v FROM crash_source").unwrap().rows,
                            vec![vec![
                                SqlValue::Int(1),
                                SqlValue::String("acknowledged".into())
                            ]]
                        );
                        assert_restored_metadata(sql.db_ref());
                    } else {
                        assert!(sql.execute("SELECT * FROM crash_source").is_err());
                    }
                    assert!(list_recycle_bin(sql.db_ref()).unwrap().is_empty());
                }
            }
        }
    }

    #[test]
    fn process_crash_recreated_name_restores_only_its_proven_backing() {
        for paged in [false, true] {
            for stage in [
                "recreate_intent",
                "recreate_backing",
                "recreate_name",
                "recreate_decision",
                "recreate_pending",
                "recreate_commit",
                "recreate_rollback",
                "recreate_repeat_pending",
                "recreate_repeat_commit",
                "recreate_repeat_rollback",
            ] {
                let root = tempfile::tempdir().unwrap();
                {
                    let mut db = BicDb::open_with_config(root.path(), config(paged)).unwrap();
                    seed_crash_source(&mut db);
                }
                let output = Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "session::recycle_bin_journal::tests::crash_cut_child",
                        "--nocapture",
                    ])
                    .env("BICDB_TEST_RECYCLE_PATH", root.path())
                    .env("BICDB_TEST_RECYCLE_PAGED", paged.to_string())
                    .env("BICDB_TEST_RECYCLE_EXPLICIT", "true")
                    .env("BICDB_TEST_RECYCLE_CUT", stage)
                    .output()
                    .unwrap();
                assert_eq!(
                    output.status.code(),
                    Some(99),
                    "{paged}/{stage}: {} {}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
                for reopen in 0..2 {
                    let mut db = BicDb::open_with_config(root.path(), config(paged)).unwrap();
                    super::super::recycle_bin::recover_interrupted_recycle_bin_renames(&mut db)
                        .unwrap_or_else(|error| panic!("{paged}/{stage}/{reopen}: {error}"));
                    ensure_primary_key_indexes(&mut db).unwrap();
                    let mut sql = SqlSession::new(&mut db);
                    let (id, value) = if stage == "recreate_repeat_commit" {
                        (3, "second replacement")
                    } else if stage == "recreate_commit" {
                        (2, "replacement")
                    } else {
                        (1, "acknowledged")
                    };
                    assert_eq!(
                        sql.execute("SELECT k,v FROM crash_source").unwrap().rows,
                        vec![vec![SqlValue::Int(id), SqlValue::String(value.into())]],
                        "{paged}/{stage}/{reopen}"
                    );
                    if !stage.ends_with("_commit") {
                        assert_restored_metadata(sql.db_ref());
                    }
                    assert_eq!(
                        sql.execute(&format!(
                            "INSERT INTO crash_source(k,v) VALUES({id},'duplicate')"
                        ))
                        .unwrap_err()
                        .sqlstate(),
                        "23505"
                    );
                }
            }
        }
    }

    #[test]
    fn process_crash_every_move_stage_and_transaction_decision() {
        for paged in [false, true] {
            for explicit in [false, true] {
                let mut stages = vec![
                    "intent",
                    "collection",
                    "index",
                    "schema",
                    "dependents",
                    "entry",
                    "decision",
                ];
                if explicit {
                    stages.extend(["commit", "rollback"]);
                }
                for stage in stages {
                    let root = tempfile::tempdir().unwrap();
                    {
                        let mut db = BicDb::open_with_config(root.path(), config(paged)).unwrap();
                        seed_crash_source(&mut db);
                    }
                    let output = Command::new(std::env::current_exe().unwrap())
                        .args([
                            "--exact",
                            "session::recycle_bin_journal::tests::crash_cut_child",
                            "--nocapture",
                        ])
                        .env("BICDB_TEST_RECYCLE_PATH", root.path())
                        .env("BICDB_TEST_RECYCLE_PAGED", paged.to_string())
                        .env("BICDB_TEST_RECYCLE_EXPLICIT", explicit.to_string())
                        .env("BICDB_TEST_RECYCLE_CUT", stage)
                        .output()
                        .unwrap();
                    assert_eq!(
                        output.status.code(),
                        Some(99),
                        "{paged}/{explicit}/{stage}: {} {}",
                        String::from_utf8_lossy(&output.stdout),
                        String::from_utf8_lossy(&output.stderr)
                    );
                    let committed = stage == "commit" || (!explicit && stage == "decision");
                    for reopen in 0..2 {
                        let mut db = BicDb::open_with_config(root.path(), config(paged)).unwrap();
                        super::super::recycle_bin::recover_interrupted_recycle_bin_renames(&mut db)
                            .unwrap_or_else(|e| panic!("{paged}/{explicit}/{stage}/{reopen}: {e}"));
                        ensure_primary_key_indexes(&mut db).unwrap();
                        let mut sql = SqlSession::new(&mut db);
                        if committed && reopen == 0 {
                            assert!(sql.execute("SELECT * FROM crash_source").is_err());
                            sql.execute("FLASHBACK TABLE crash_source TO BEFORE DROP")
                                .unwrap();
                        }
                        let rows = sql.execute("SELECT k,v FROM crash_source").unwrap().rows;
                        assert_eq!(
                            rows,
                            vec![vec![
                                SqlValue::Int(1),
                                SqlValue::String(
                                    if committed && explicit {
                                        "pending"
                                    } else {
                                        "acknowledged"
                                    }
                                    .into()
                                )
                            ]],
                            "{paged}/{explicit}/{stage}/{reopen}"
                        );
                        assert_restored_metadata(sql.db_ref());
                        assert_eq!(
                            sql.execute("INSERT INTO crash_source(k,v) VALUES(1,'duplicate')")
                                .unwrap_err()
                                .sqlstate(),
                            "23505"
                        );
                    }
                }
            }
        }
    }
    #[test]
    fn process_crash_purge_intent_finishes_without_startup_blocker() {
        for paged in [false, true] {
            for stage in ["purge_intent", "purge_collection", "purge_entry"] {
                let root = tempfile::tempdir().unwrap();
                {
                    let mut db = BicDb::open_with_config(root.path(), config(paged)).unwrap();
                    seed_crash_source(&mut db);
                }
                let output = Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "session::recycle_bin_journal::tests::crash_cut_child",
                        "--nocapture",
                    ])
                    .env("BICDB_TEST_RECYCLE_PATH", root.path())
                    .env("BICDB_TEST_RECYCLE_PAGED", paged.to_string())
                    .env("BICDB_TEST_RECYCLE_EXPLICIT", "false")
                    .env("BICDB_TEST_RECYCLE_CUT", stage)
                    .output()
                    .unwrap();
                assert_eq!(
                    output.status.code(),
                    Some(99),
                    "{paged}/{stage}: {} {}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
                for _ in 0..2 {
                    let mut db = BicDb::open_with_config(root.path(), config(paged)).unwrap();
                    super::super::recycle_bin::recover_interrupted_recycle_bin_renames(&mut db)
                        .unwrap();
                    ensure_primary_key_indexes(&mut db).unwrap();
                    assert!(list_recycle_bin(&db).unwrap().is_empty());
                    assert!(!db
                        .collections()
                        .iter()
                        .any(|meta| meta.name == "crash_source"
                            || meta.name.starts_with("__bicdb_bin_")));
                    assert!(SqlSession::new(&mut db)
                        .execute("SELECT * FROM crash_source")
                        .is_err());
                }
            }
        }
    }
    #[test]
    fn process_crash_every_restore_stage_and_repeated_ddl() {
        for paged in [false, true] {
            for explicit in [false, true] {
                let mut stages = vec![
                    "restore_intent",
                    "restore_collection",
                    "restore_index",
                    "restore_schema",
                    "restore_dependents",
                    "restore_entry",
                    "restore_decision",
                ];
                if explicit {
                    stages.extend([
                        "restore_commit",
                        "restore_rollback",
                        "cycle_pending",
                        "cycle_commit",
                        "cycle_rollback",
                    ]);
                }
                for stage in stages {
                    let root = tempfile::tempdir().unwrap();
                    {
                        let mut db = BicDb::open_with_config(root.path(), config(paged)).unwrap();
                        seed_crash_source(&mut db);
                    }
                    let output = Command::new(std::env::current_exe().unwrap())
                        .args([
                            "--exact",
                            "session::recycle_bin_journal::tests::crash_cut_child",
                            "--nocapture",
                        ])
                        .env("BICDB_TEST_RECYCLE_PATH", root.path())
                        .env("BICDB_TEST_RECYCLE_PAGED", paged.to_string())
                        .env("BICDB_TEST_RECYCLE_EXPLICIT", explicit.to_string())
                        .env("BICDB_TEST_RECYCLE_CUT", stage)
                        .output()
                        .unwrap();
                    assert_eq!(
                        output.status.code(),
                        Some(99),
                        "{paged}/{explicit}/{stage}: {} {}",
                        String::from_utf8_lossy(&output.stdout),
                        String::from_utf8_lossy(&output.stderr)
                    );
                    let restored = stage == "restore_commit"
                        || (!explicit && stage == "restore_decision")
                        || stage == "cycle_pending"
                        || stage == "cycle_rollback";
                    for reopen in 0..2 {
                        let mut db = BicDb::open_with_config(root.path(), config(paged)).unwrap();
                        super::super::recycle_bin::recover_interrupted_recycle_bin_renames(&mut db)
                            .unwrap_or_else(|error| {
                                panic!("{paged}/{explicit}/{stage}/{reopen}: {error}")
                            });
                        ensure_primary_key_indexes(&mut db).unwrap();
                        let mut sql = SqlSession::new(&mut db);
                        if !restored && reopen == 0 {
                            assert!(
                                sql.execute("SELECT * FROM crash_source").is_err(),
                                "{paged}/{explicit}/{stage}"
                            );
                            sql.execute("FLASHBACK TABLE crash_source TO BEFORE DROP")
                                .unwrap();
                        }
                        assert_eq!(
                            sql.execute("SELECT k,v FROM crash_source").unwrap().rows,
                            vec![vec![
                                SqlValue::Int(1),
                                SqlValue::String("acknowledged".into())
                            ]],
                            "{paged}/{explicit}/{stage}/{reopen}"
                        );
                        assert_restored_metadata(sql.db_ref());
                        assert_eq!(
                            sql.execute("INSERT INTO crash_source(k,v) VALUES(1,'duplicate')")
                                .unwrap_err()
                                .sqlstate(),
                            "23505"
                        );
                    }
                }
            }
        }
    }
}
