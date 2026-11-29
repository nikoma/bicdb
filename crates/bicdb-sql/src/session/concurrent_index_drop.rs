//! Resolve and authorize DROP INDEX CONCURRENTLY for the host.
//! The host begins the transition while retaining the authorization guard.
use super::*;
use crate::pg_opclasses::pg_default_opclass_for_type;
use bicdb_core::{
    PagedConcurrentIndexDrop, PagedConcurrentIndexReservation, PagedConcurrentSqlIndexIdentity,
};
use sha2::{Digest, Sha256};
use sqlparser::keywords::Keyword;

pub enum PreparedConcurrentIndexDrop {
    Execute(PagedConcurrentIndexReservation),
    Adopt(PreparedOrdinaryConcurrentIndexDrop),
    Skipped(SqlResult),
}

/// An ordinary index bound to its executable definition and persisted SQL row.
#[doc(hidden)]
pub struct PreparedOrdinaryConcurrentIndexDrop {
    definition: IndexDefinition,
    identity: PagedConcurrentSqlIndexIdentity,
    catalog_digest: [u8; 32],
}

impl PreparedOrdinaryConcurrentIndexDrop {
    /// The host retains the authorization guard through this transition.
    #[doc(hidden)]
    pub fn begin(
        self,
        db: &mut BicDb,
        cancellation: &CancellationToken,
    ) -> Result<(PagedConcurrentIndexReservation, PagedConcurrentIndexDrop)> {
        db.adopt_paged_ordinary_sql_index_for_concurrent_drop(
            &self.definition,
            self.identity,
            self.catalog_digest,
            cancellation,
        )
        .map_err(SqlError::from)
    }
}

fn ordinary_drop_unsupported() -> SqlError {
    SqlError::Unsupported(
        "DROP INDEX CONCURRENTLY requires a managed index or a directly backed ordinary B-tree"
            .into(),
    )
}

fn ordinary_drop_conflict() -> SqlError {
    BicDbError::TransactionConflict(
        "DROP INDEX CONCURRENTLY lost its exact ordinary SQL catalog entry".into(),
    )
    .into()
}

fn index_catalog_digest(index: &serde_json::Value) -> Result<[u8; 32]> {
    Ok(Sha256::digest(serde_json::to_vec(index)?).into())
}

fn ordinary_index_catalog_position(
    indexes: &[serde_json::Value],
    name: &str,
) -> Result<Option<usize>> {
    let mut matching = indexes.iter().enumerate().filter_map(|(position, index)| {
        (index.get("name").and_then(serde_json::Value::as_str) == Some(name)).then_some(position)
    });
    let position = matching.next();
    if matching.next().is_some() {
        return Err(ordinary_drop_conflict());
    }
    Ok(position)
}

struct DropRequest {
    names: Vec<ObjectName>,
    if_exists: bool,
    cascade: bool,
}

fn parse_drop_request(sql: &str) -> Result<Option<DropRequest>> {
    let syntax = |error: sqlparser::parser::ParserError| SqlError::InvalidSql(error.to_string());
    let mut parser = Parser::new(&PostgreSqlDialect {})
        .try_with_sql(sql)
        .map_err(syntax)?;
    while parser.consume_token(&Token::SemiColon) {}
    if !parser.parse_keywords(&[Keyword::DROP, Keyword::INDEX, Keyword::CONCURRENTLY]) {
        return Ok(None);
    }
    let if_exists = parser.parse_keywords(&[Keyword::IF, Keyword::EXISTS]);
    let names = parser
        .parse_comma_separated(|parser| parser.parse_object_name(false))
        .map_err(syntax)?;
    let cascade = parser.parse_keyword(Keyword::CASCADE);
    if !cascade {
        parser.parse_keyword(Keyword::RESTRICT);
    }
    while parser.consume_token(&Token::SemiColon) {}
    if parser.peek_token().token != Token::EOF {
        return Err(SqlError::InvalidSql(
            "unexpected token after DROP INDEX CONCURRENTLY".into(),
        ));
    }
    Ok(Some(DropRequest {
        names,
        if_exists,
        cascade,
    }))
}

impl SqlSession<'_> {
    /// Transaction-block state comes from the actual client command, including
    /// the host's implicit multi-command block. The returned handle owns no
    /// database lock. The host must authorize and start DROP under one
    /// catalog guard. The driver rechecks identity on every state change.
    #[doc(hidden)]
    pub fn prepare_paged_concurrent_index_drop(
        &self,
        sql: &str,
        client_transaction_block: bool,
    ) -> Result<Option<PreparedConcurrentIndexDrop>> {
        let Some(request) = parse_drop_request(sql)? else {
            return Ok(None);
        };
        if oracle::is_oracle_database(self.db_ref())? {
            return Ok(None);
        }
        if client_transaction_block || self.tx.is_some() {
            return Err(SqlError::data_exception_public(
                "25001",
                "DROP INDEX CONCURRENTLY cannot run inside a transaction block",
                None,
            ));
        }
        let [object] = request.names.as_slice() else {
            return Err(SqlError::Unsupported(
                "DROP INDEX CONCURRENTLY does not support dropping multiple objects".into(),
            ));
        };
        if request.cascade {
            return Err(SqlError::Unsupported(
                "DROP INDEX CONCURRENTLY does not support CASCADE".into(),
            ));
        }
        self.require_transaction_write()?;
        self.require_no_index_event_triggers("DROP INDEX")?;
        let temp = self.temp_schema_name();
        let _temp_scope = crate::search_path::TempSchemaScope::enter(temp.as_deref());
        let parts = object_name_parts(object);
        let (name, namespace) = match parts.as_slice() {
            [name] => (name, None),
            [namespace, name] => (name, Some(namespace)),
            [catalog, namespace, name] => {
                if catalog != &crate::eval::current_database_from_gucs(&self.session_gucs) {
                    return Err(SqlError::Unsupported(format!(
                        "cross-database references are not implemented: \"{object}\""
                    )));
                }
                (name, Some(namespace))
            }
            _ => {
                return Err(SqlError::InvalidSql(format!(
                    "improper qualified name: {object}"
                )))
            }
        };
        let role = current_user_from_gucs(&self.session_gucs);
        let namespaces = match namespace {
            Some(namespace) => {
                let actual = if namespace == "pg_temp" {
                    temp.as_deref().unwrap_or(namespace)
                } else {
                    namespace
                };
                if !self.concurrent_drop_namespace_exists(actual)? {
                    return concurrent_drop_missing(
                        "schema",
                        namespace,
                        "3F000",
                        request.if_exists,
                    )
                    .map(Some);
                }
                if !role_can_use_schema(self.db_ref(), &role, actual)? {
                    return Err(BicDbError::Authorization(format!(
                        "permission denied for schema {namespace}"
                    ))
                    .into());
                }
                vec![actual.to_owned()]
            }
            None => self.concurrent_drop_search_path(&role, temp.as_deref())?,
        };
        for namespace in namespaces {
            let physical = relation_name_from_parts(&[namespace.clone(), name.clone()])?;
            let occupant = if is_virtual_table(&physical) {
                Some(RelationNamespaceOccupant::OtherRelation)
            } else {
                relation_namespace_occupant(self.db_ref(), &namespace, name)?
            };
            match occupant {
                None => {}
                Some(RelationNamespaceOccupant::OtherRelation) => {
                    return Err(SqlError::coded_public(
                        "42809",
                        format!("\"{name}\" is not an index"),
                        None,
                        None,
                    ));
                }
                Some(RelationNamespaceOccupant::Indexes(indexes)) => {
                    if indexes.len() == 1 {
                        let (catalog_name, table) =
                            indexes.first().expect("exactly one index owner");
                        self.require_concurrent_drop_ownership(&namespace, name, table)?;
                        return self
                            .prepare_ordinary_concurrent_drop(&namespace, name, catalog_name, table)
                            .map(|prepared| Some(PreparedConcurrentIndexDrop::Adopt(prepared)));
                    }
                    return Err(SqlError::InvalidSql(format!(
                        "index {object} has ambiguous owning relations"
                    )));
                }
                Some(RelationNamespaceOccupant::ConcurrentIndex(index)) => {
                    self.require_concurrent_drop_ownership(
                        &namespace,
                        name,
                        &index.definition.collection,
                    )?;
                    let reservation = self
                        .db_ref()
                        .verify_paged_concurrent_sql_index_drop_owner(&index)?;
                    return Ok(Some(PreparedConcurrentIndexDrop::Execute(reservation)));
                }
            }
        }
        concurrent_drop_missing("index", name, "42704", request.if_exists).map(Some)
    }

    fn prepare_ordinary_concurrent_drop(
        &self,
        namespace: &str,
        name: &str,
        catalog_name: &str,
        table: &str,
    ) -> Result<PreparedOrdinaryConcurrentIndexDrop> {
        let db = self.db_ref();
        let record = db
            .get(SCHEMA_COLLECTION, table)?
            .ok_or_else(ordinary_drop_unsupported)?;
        let schema: TableSchema = serde_json::from_value(record.metadata.clone())?;
        self.require_independent_index(&schema, catalog_name)?;
        if !db.is_server_paged()
            || !db.local_namespace_identity_feature_active()
            || catalog_name != name
            || schema.partitioning.is_some()
            || schema.partition_of.is_some()
            || schema.unlogged
            || schema.of_type.is_some()
            || crate::search_path::is_temp_schema(namespace)
        {
            return Err(ordinary_drop_unsupported());
        }

        let indexes = record
            .metadata
            .get("indexes")
            .and_then(serde_json::Value::as_array)
            .ok_or_else(ordinary_drop_unsupported)?;
        let index = ordinary_index_catalog_position(indexes, name)?
            .map(|position| &indexes[position])
            .ok_or_else(ordinary_drop_unsupported)?;
        let saved: IndexSchema = serde_json::from_value(index.clone())?;
        if saved.unique
            || saved.access_method != "btree"
            || saved.metadata_only
            || saved.partition_only
            || saved.partition_parent.is_some()
            || !saved.internal_index_names.is_empty()
            || !saved.source_expressions.is_empty()
            || !saved.included_columns.is_empty()
            || saved.predicate.is_some()
        {
            return Err(ordinary_drop_unsupported());
        }
        let storage = sql_index_storage_name(namespace, name);
        let definition = db
            .index_definitions()
            .into_iter()
            .find(|definition| definition.name == storage && definition.collection == table)
            .ok_or_else(ordinary_drop_unsupported)?;
        if definition.kind != IndexKind::BTree
            || definition.unique
            || definition.predicate.is_some()
            || definition.exclusion.is_some()
            || definition.nulls_not_distinct
            || definition.fields.is_empty()
        {
            return Err(ordinary_drop_unsupported());
        }
        let mut columns = Vec::with_capacity(definition.fields.len());
        let mut classes = Vec::with_capacity(definition.fields.len());
        for field in &definition.fields {
            let IndexField::MetadataPath(path) = field else {
                return Err(ordinary_drop_unsupported());
            };
            let [key] = path.as_slice() else {
                return Err(ordinary_drop_unsupported());
            };
            let column = schema
                .column(key)
                .filter(|column| column.name == *key && !column.hidden)
                .ok_or_else(ordinary_drop_unsupported)?;
            let class = pg_default_opclass_for_type(db, "btree", &column.pg_type)?
                .ok_or_else(ordinary_drop_unsupported)?;
            columns.push(column.name.clone());
            classes.push(class.name.to_string());
        }
        let expression = columns
            .iter()
            .map(|column| pg_partition_key_identifier(column))
            .collect::<Vec<_>>()
            .join(", ");
        if saved.expression != expression
            || saved.operator_classes != classes
            || saved.collations
                != constraint_collation_oids(std::slice::from_ref(&schema), table, &columns)
        {
            return Err(ordinary_drop_unsupported());
        }
        let identity = PagedConcurrentSqlIndexIdentity {
            schema_name: namespace.to_owned(),
            index_name: name.to_owned(),
            index_oid: u32::try_from(secondary_index_oid(namespace, name))
                .map_err(|_| ordinary_drop_unsupported())?,
            table_oid: u32::try_from(table_relation_oid(&schema))
                .map_err(|_| ordinary_drop_unsupported())?,
        };
        Ok(PreparedOrdinaryConcurrentIndexDrop {
            definition,
            identity,
            catalog_digest: index_catalog_digest(index)?,
        })
    }

    /// Reclaim one bounded slice. The last slice removes only the bound
    /// inline SQL entry and then releases its Core owner under the same
    /// write guard. A restart can repeat this after the catalog commit.
    #[doc(hidden)]
    pub fn reclaim_paged_ordinary_index_drop(
        db: &mut BicDb,
        reservation: &PagedConcurrentIndexReservation,
        cancellation: &CancellationToken,
    ) -> Result<bool> {
        let identity = reservation
            .ordinary_sql_drop_identity()
            .ok_or_else(ordinary_drop_conflict)?;
        if !db.reclaim_paged_ordinary_sql_index_drop_step(reservation, cancellation)? {
            return Ok(false);
        }
        let descriptor =
            resolve_concurrent_sql_index(db, &identity.schema_name, &identity.index_name)?
                .ok_or_else(ordinary_drop_conflict)?;
        let current = db.verify_paged_concurrent_sql_index_drop_owner(&descriptor)?;
        if !current.same_run(reservation) {
            return Err(ordinary_drop_conflict());
        }
        let digest = descriptor
            .ordinary_catalog_digest()
            .ok_or_else(ordinary_drop_conflict)?;
        let table = &descriptor.definition.collection;
        let mut record = db
            .get(SCHEMA_COLLECTION, table)?
            .ok_or_else(ordinary_drop_conflict)?
            .as_ref()
            .clone();
        let indexes = record
            .metadata
            .get_mut("indexes")
            .and_then(serde_json::Value::as_array_mut)
            .ok_or_else(ordinary_drop_conflict)?;
        if let Some(position) = ordinary_index_catalog_position(indexes, &identity.index_name)? {
            if index_catalog_digest(&indexes[position])? != digest {
                return Err(ordinary_drop_conflict());
            }
            indexes.remove(position);
            let saved: TableSchema = serde_json::from_value(record.metadata.clone())?;
            cancellation.check()?;
            super::partition_admission::publish_schema_change(db, table.clone(), Some(record))?;
            cache_saved_schema(db, &saved);
        }
        db.finish_paged_ordinary_sql_index_drop(reservation, cancellation)?;
        Ok(true)
    }

    fn concurrent_drop_namespace_exists(&self, namespace: &str) -> Result<bool> {
        Ok(is_known_schema(self.db_ref(), namespace)?
            || load_namespace(self.db_ref(), namespace)?.is_some())
    }

    fn concurrent_drop_search_path(&self, role: &str, temp: Option<&str>) -> Result<Vec<String>> {
        let configured = self
            .session_gucs
            .get("search_path")
            .map(String::as_str)
            .unwrap_or("\"$user\", public");
        let mut names = crate::search_path::parse_search_path(configured, role);
        if !names.iter().any(|namespace| namespace == "pg_catalog") {
            names.insert(0, "pg_catalog".into());
        }
        if temp.is_some() && !names.iter().any(|namespace| namespace == "pg_temp") {
            names.insert(0, "pg_temp".into());
        }
        let mut path = Vec::new();
        for configured in &names {
            let namespace = if configured == "pg_temp" {
                let Some(temp) = temp else { continue };
                temp
            } else {
                configured.as_str()
            };
            if !path.iter().any(|known| known == namespace)
                && self.concurrent_drop_namespace_exists(namespace)?
                && role_can_use_schema(self.db_ref(), role, namespace)?
            {
                path.push(namespace.to_owned());
            }
        }
        Ok(path)
    }

    fn require_concurrent_drop_ownership(
        &self,
        namespace: &str,
        name: &str,
        table: &str,
    ) -> Result<()> {
        if let Some(schema) = load_namespace(self.db_ref(), namespace)? {
            if self.current_user_holds_role(&schema.owner)? {
                return Ok(());
            }
        }
        self.require_table_ownership(table, "drop its index")
            .map_err(|error| match error {
                SqlError::BicDb(BicDbError::Authorization(_)) => SqlError::data_exception_public(
                    "42501",
                    format!("must be owner of index {name}"),
                    None,
                ),
                other => other,
            })
    }
}

fn concurrent_drop_missing(
    kind: &str,
    name: &str,
    missing_state: &'static str,
    if_exists: bool,
) -> Result<PreparedConcurrentIndexDrop> {
    let message = format!("{kind} \"{name}\" does not exist");
    if !if_exists {
        return Err(SqlError::data_exception_public(
            missing_state,
            message,
            None,
        ));
    }
    let mut result = SqlResult::command("DROP INDEX");
    result.notices.push(SqlNotice {
        sqlstate: "00000".into(),
        message: format!("{message}, skipping"),
        fields: Vec::new(),
    });
    Ok(PreparedConcurrentIndexDrop::Skipped(result))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bicdb_core::{
        DbConfig, PagedBTreeBuildLimits, PagedConcurrentSqlIndexIdentity, StorageMode,
    };

    fn config() -> DbConfig {
        DbConfig::default()
            .with_storage_mode(StorageMode::ServerPaged)
            .with_fsync(true)
    }

    fn publish(db: &mut BicDb) -> PagedConcurrentIndexReservation {
        let schema = load_schema(db, "items").unwrap().unwrap();
        let name = "Ix.Dot";
        let reservation = db
            .reserve_paged_concurrent_sql_index(
                IndexDefinition {
                    name: sql_index_storage_name("public", name),
                    collection: schema.name.clone(),
                    fields: vec![IndexField::MetadataPath(vec!["k".into()])],
                    unique: false,
                    nulls_not_distinct: false,
                    kind: IndexKind::BTree,
                    predicate: None,
                    exclusion: None,
                },
                PagedConcurrentSqlIndexIdentity {
                    schema_name: "public".into(),
                    index_name: name.into(),
                    index_oid: u32::try_from(secondary_index_oid("public", name)).unwrap(),
                    table_oid: u32::try_from(table_relation_oid(&schema)).unwrap(),
                },
            )
            .unwrap();
        let token = CancellationToken::uncancelable();
        let limits = PagedBTreeBuildLimits::default();
        let mut baseline = db
            .begin_paged_concurrent_index_baseline(&reservation, limits, &token)
            .unwrap();
        loop {
            let batch = baseline.scan(&token).unwrap();
            if baseline.apply(db, batch, &token).unwrap().is_none() {
                break;
            }
        }
        db.enroll_paged_concurrent_index_writer(&baseline, &token)
            .unwrap();
        let mut work = db
            .begin_paged_concurrent_index_validation(&reservation, limits, &token)
            .unwrap();
        loop {
            let batch = work.scan(&token).unwrap();
            if work.apply(db, batch, &token).unwrap() {
                break;
            }
        }
        db.record_paged_concurrent_index_validation(&work, &token)
            .unwrap();
        let publication = db
            .begin_paged_concurrent_index_publication(&reservation, &token)
            .unwrap();
        assert!(db
            .try_publish_paged_concurrent_index(&publication, &token)
            .unwrap());
        reservation
    }

    fn error(session: &SqlSession<'_>, sql: &str, in_block: bool) -> SqlError {
        match session.prepare_paged_concurrent_index_drop(sql, in_block) {
            Err(error) => error,
            Ok(_) => panic!("unexpected DROP preparation result for {sql}"),
        }
    }

    fn prepare(session: &SqlSession<'_>, sql: &str) -> PagedConcurrentIndexReservation {
        match session
            .prepare_paged_concurrent_index_drop(sql, false)
            .unwrap()
        {
            Some(PreparedConcurrentIndexDrop::Execute(owner)) => owner,
            _ => panic!("expected exact DROP owner for {sql}"),
        }
    }

    #[test]
    fn drop_preparation_preserves_postgres_error_order_and_notice() {
        let root = tempfile::tempdir().unwrap();
        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        let mut session = SqlSession::new(&mut db);
        session.execute("CREATE TABLE items (k integer)").unwrap();
        let multiple_cascade = "DROP INDEX CONCURRENTLY missing, absent CASCADE";
        assert_eq!(error(&session, multiple_cascade, true).sqlstate(), "25001");
        session.execute("BEGIN").unwrap();
        assert_eq!(error(&session, multiple_cascade, false).sqlstate(), "25001");
        session.execute("ROLLBACK").unwrap();
        let multiple = error(&session, multiple_cascade, false);
        assert_eq!(multiple.sqlstate(), "0A000");
        assert!(multiple.to_string().contains("multiple objects"));
        let cascade = error(
            &session,
            "DROP INDEX CONCURRENTLY IF EXISTS missing CASCADE",
            false,
        );
        assert_eq!(cascade.sqlstate(), "0A000");
        assert!(cascade.to_string().contains("does not support CASCADE"));
        assert_eq!(
            error(&session, "DROP INDEX CONCURRENTLY missing", false).sqlstate(),
            "42704",
        );
        assert_eq!(
            error(
                &session,
                "DROP INDEX CONCURRENTLY no_namespace.missing",
                false
            )
            .sqlstate(),
            "3F000",
        );
        assert_eq!(
            error(
                &session,
                "DROP INDEX CONCURRENTLY IF EXISTS pg_class",
                false
            )
            .sqlstate(),
            "42809",
        );
        let result = session
            .prepare_paged_concurrent_index_drop(
                "; /* outside /* nested */ comment */ DROP INDEX /* gap */ CONCURRENTLY IF EXISTS missing RESTRICT;",
                false,
            )
            .unwrap();
        let Some(PreparedConcurrentIndexDrop::Skipped(result)) = result else {
            panic!("IF EXISTS should produce a skipped command");
        };
        assert_eq!(result.notices[0].sqlstate, "00000");
        assert_eq!(
            result.notices[0].message,
            "index \"missing\" does not exist, skipping"
        );
        assert!(session
            .prepare_paged_concurrent_index_drop("DROP INDEX ordinary", false)
            .unwrap()
            .is_none());
    }

    #[test]
    fn drop_preparation_authorizes_exact_owner_and_restores_it_after_reopen() {
        let root = tempfile::tempdir().unwrap();
        let token = CancellationToken::uncancelable();
        let sql = "DROP INDEX CONCURRENTLY public.\"Ix.Dot\"";
        {
            let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
            let mut session = SqlSession::new(&mut db);
            for statement in [
                "CREATE TABLE items (k integer)",
                "INSERT INTO items VALUES (1)",
                "CREATE SCHEMA earlier",
                "CREATE VIEW earlier.\"Ix.Dot\" AS SELECT 1 AS k",
                "CREATE ROLE drop_outsider",
                "GRANT USAGE ON SCHEMA public TO drop_outsider",
            ] {
                session.execute(statement).unwrap();
            }
            drop(session);
            db.activate_local_namespace_identity_v1().unwrap();
            publish(&mut db);
        }

        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        let mut session = SqlSession::new(&mut db);
        session
            .execute("SET search_path TO earlier, public")
            .unwrap();
        let wrong_kind = error(
            &session,
            "DROP INDEX CONCURRENTLY IF EXISTS \"Ix.Dot\"",
            false,
        );
        assert_eq!(wrong_kind.sqlstate(), "42809");
        assert_eq!(
            error(&session, "DROP INDEX CONCURRENTLY public.\"ix.dot\"", false).sqlstate(),
            "42704"
        );
        session.execute("SET ROLE drop_outsider").unwrap();
        let denied = error(&session, sql, false);
        assert_eq!(denied.sqlstate(), "42501");
        assert!(denied.to_string().contains("must be owner of index Ix.Dot"));
        session.execute("RESET ROLE").unwrap();
        let owner = prepare(&session, sql);
        drop(session);
        let prior = db
            .resolve_paged_concurrent_sql_index("public", "Ix.Dot")
            .unwrap()
            .unwrap();
        assert!(prior.state.valid);
        let ticket = db
            .prepare_paged_concurrent_sql_index_drop(&owner, &token)
            .unwrap()
            .unwrap();
        drop(ticket);
        drop(db);

        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        let resumed = prepare(&SqlSession::new(&mut db), sql);
        let ticket = db
            .prepare_paged_concurrent_sql_index_drop(&resumed, &token)
            .unwrap()
            .unwrap();
        assert!(db
            .try_mark_paged_concurrent_sql_index_drop_dead(&ticket, &token)
            .unwrap());
        drop(ticket);
        drop(db);

        let mut db = BicDb::open_with_config(root.path(), config()).unwrap();
        let dead = prepare(&SqlSession::new(&mut db), sql);
        assert!(db
            .prepare_paged_concurrent_sql_index_drop(&dead, &token)
            .unwrap()
            .is_none());
        while !db
            .reclaim_paged_concurrent_sql_index_drop_step(&dead, &token)
            .unwrap()
        {}
        publish(&mut db);
        assert!(db
            .verify_paged_concurrent_sql_index_drop_owner(&prior)
            .is_err());
        assert!(db
            .prepare_paged_concurrent_sql_index_drop(&owner, &token)
            .is_err());
        assert!(
            db.resolve_paged_concurrent_sql_index("public", "Ix.Dot")
                .unwrap()
                .unwrap()
                .state
                .valid
        );
    }
}
