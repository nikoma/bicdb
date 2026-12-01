//! Resolve index DDL in its namespace and protect constraint-owned backings.
use super::*;

enum IndexDdlTarget {
    Ordinary(String, String),
    Managed(bicdb_core::PagedConcurrentSqlIndex),
}

pub(crate) fn unsupported_reindex_index_scope() -> SqlError {
    SqlError::Unsupported(
        "REINDEX INDEX supports standalone, blocking rebuilds in the existing tablespace".into(),
    )
}

fn unsupported_reindex_inventory() -> SqlError {
    SqlError::Unsupported(
        "REINDEX requires ordinary SQL tables with directly backed B-trees".into(),
    )
}

fn ordinary_table_reindex_inventory(
    db: &BicDb,
    schema: &TableSchema,
    definitions: &[IndexDefinition],
) -> Result<Vec<IndexDefinition>> {
    if schema.partitioning.is_some()
        || schema.partition_of.is_some()
        || schema.oracle_partitioning.is_some()
        || db.has_vector_index(&schema.name)
        || schema
            .constraints
            .iter()
            .any(|constraint| matches!(constraint, ConstraintSchema::Exclusion { .. }))
    {
        return Err(unsupported_reindex_inventory());
    }
    let definitions: Vec<_> = definitions
        .iter()
        .filter(|definition| definition.collection == schema.name)
        .cloned()
        .collect();
    let by_name: BTreeMap<_, _> = definitions
        .iter()
        .map(|definition| (definition.name.as_str(), definition))
        .collect();
    if definitions.iter().any(|definition| {
        definition.kind != bicdb_core::IndexKind::BTree || definition.exclusion.is_some()
    }) || schema.indexes.iter().any(|index| {
        index.access_method != "btree"
            || index.metadata_only
            || index.partition_only
            || index.partition_parent.is_some()
            || !index.internal_index_names.is_empty()
            || !by_name
                .contains_key(sql_index_storage_name(&schema.schema_name, &index.name).as_str())
    }) {
        return Err(unsupported_reindex_inventory());
    }
    for expected in unique_constraint_index_definitions_for_schema(schema) {
        if !by_name
            .get(expected.name.as_str())
            .is_some_and(|actual| unique_constraint_index_definition_matches(actual, &expected))
        {
            return Err(unsupported_reindex_inventory());
        }
    }
    if let Some(expected) = primary_key_index_definition_for_schema(schema) {
        // A historical heap-only primary key has no separate index. An
        // existing secondary backing must still match the owning key.
        if by_name
            .get(expected.name.as_str())
            .is_some_and(|actual| !unique_constraint_index_definition_matches(actual, &expected))
        {
            return Err(unsupported_reindex_inventory());
        }
    }
    Ok(definitions)
}

impl<'db> SqlSession<'db> {
    /// Check exactly the owning table's namespace for a CREATE INDEX name.
    /// Returns true when IF NOT EXISTS already has an occupied target.
    pub(super) fn require_index_target_namespace(
        &self,
        namespace: &str,
        name: &str,
        if_not_exists: bool,
    ) -> Result<bool> {
        let namespace = if namespace.is_empty() {
            "public"
        } else {
            namespace
        };
        if oracle::is_oracle_database(self.db_ref())?
            || !relation_namespace_occupied(self.db_ref(), namespace, name)?
        {
            return Ok(false);
        }
        if if_not_exists {
            crate::statement_context::relation_exists_skipping(name);
            return Ok(true);
        }
        Err(SqlError::InvalidSql(format!(
            "relation \"{}\" already exists",
            catalog_display_name(name)
        )))
    }

    pub(super) fn resolve_index_for_ddl(
        &self,
        name: &ObjectName,
    ) -> Result<Option<(String, String)>> {
        match self.resolve_index_ddl_target(name)? {
            Some(IndexDdlTarget::Ordinary(index, table)) => Ok(Some((index, table))),
            Some(IndexDdlTarget::Managed(index)) => {
                self.require_table_ownership(
                    &index.definition.collection,
                    "modify an index on it",
                )?;
                Err(SqlError::Unsupported(if index.state.valid {
                    "DDL on a published SQL concurrent index requires SQL-managed DDL".into()
                } else {
                    "DDL on a private SQL concurrent index is not supported".into()
                }))
            }
            None => Ok(None),
        }
    }

    fn resolve_index_ddl_target(&self, name: &ObjectName) -> Result<Option<IndexDdlTarget>> {
        let parts = object_name_parts(name);
        let oracle = oracle::is_oracle_database(self.db_ref())?;
        let (logical, namespaces): (&str, Vec<String>) = match parts.as_slice() {
            [index] => (
                index,
                crate::search_path::active_path()
                    .map(|path| path.to_vec())
                    .unwrap_or_else(|| vec!["public".into()]),
            ),
            [namespace, index] if namespace == "pg_temp" && !oracle => {
                (index, self.temp_schema_name().into_iter().collect())
            }
            [namespace, index] => (index, vec![namespace.clone()]),
            _ => {
                return Err(SqlError::InvalidSql(format!(
                    "index name must have one or two identifiers: {name}"
                )))
            }
        };
        for namespace in namespaces {
            let occupant = if oracle {
                let physical = relation_name_from_parts(&[namespace.clone(), logical.into()])?;
                ordinary_index_names_in_namespace(self.db_ref(), &namespace, logical, physical)?
                    .map(RelationNamespaceOccupant::Indexes)
            } else {
                relation_namespace_occupant(self.db_ref(), &namespace, logical)?
            };
            match occupant {
                None => {}
                Some(RelationNamespaceOccupant::ConcurrentIndex(index)) => {
                    return Ok(Some(IndexDdlTarget::Managed(index)));
                }
                Some(RelationNamespaceOccupant::OtherRelation) => {
                    return Err(SqlError::coded_public(
                        "42809",
                        format!("relation \"{logical}\" is not an index"),
                        None,
                        None,
                    ));
                }
                Some(RelationNamespaceOccupant::Indexes(mut candidates)) => {
                    if candidates.len() == 1 {
                        return Ok(candidates
                            .pop_first()
                            .map(|(index, table)| IndexDdlTarget::Ordinary(index, table)));
                    }
                    return Err(SqlError::InvalidSql(format!(
                        "index {name} has ambiguous owning relations"
                    )));
                }
            }
        }
        Ok(None)
    }

    pub(crate) fn rebuild_sql_index(&mut self, name: &ObjectName, oid: i64) -> Result<()> {
        self.require_transaction_write()?;
        let unsupported = || {
            SqlError::Unsupported("REINDEX INDEX requires a directly backed B-tree or an eligible stored tsvector index".into())
        };
        let (index, table) = match self.resolve_index_ddl_target(name)? {
            Some(IndexDdlTarget::Ordinary(index, table)) => (index, table),
            Some(IndexDdlTarget::Managed(index)) => {
                if self.tx.is_some() {
                    return Err(unsupported_reindex_index_scope());
                }
                self.require_reindex_maintain(
                    &index.identity.index_name,
                    &index.definition.collection,
                )?;
                if i64::from(index.identity.index_oid) != oid {
                    return Err(SqlError::InvalidSql(
                        "REINDEX INDEX lost its bound catalog identity".into(),
                    ));
                }
                let cancellation = self.cancellation.clone();
                let report = self
                    .db_mut()?
                    .rebuild_paged_concurrent_sql_index(&index, &cancellation)?;
                if !report.verification.valid {
                    return Err(BicDbError::Index(format!(
                        "index {name} did not verify after rebuild"
                    ))
                    .into());
                }
                return Ok(());
            }
            None => return Err(unsupported()),
        };
        self.require_reindex_maintain(&index, &table)?;
        let db = self.db_ref();
        let storage_mode = db.format_metadata()?.storage_mode;
        let namespace = relation_catalog_namespace(db, &table)?;
        let storage = sql_index_storage_name(&namespace, &index);
        let owner = self.fresh_index_reindex_owner(&table, &namespace, &index, &storage, oid)?;
        let Some(definition) = db
            .index_definitions()
            .into_iter()
            .find(|definition| definition.name == storage && definition.collection == table)
        else {
            return Err(unsupported());
        };
        if owner.is_some() && definition.kind != IndexKind::BTree {
            return Err(unsupported_reindex_index_scope());
        }
        if storage_mode == bicdb_core::StorageMode::ServerPaged
            && definition.kind == IndexKind::FullText
        {
            return self.rebuild_sql_stored_tsvector_index(&definition, &index);
        }
        if definition.kind != IndexKind::BTree {
            return Err(unsupported());
        }
        let db = self.db_mut()?;
        let valid = match storage_mode {
            bicdb_core::StorageMode::EmbeddedMemory => db.rebuild_index(&storage)?.valid,
            bicdb_core::StorageMode::ServerPaged => {
                db.rebuild_paged_btree_index(&storage, owner)?
                    .verification
                    .valid
            }
            bicdb_core::StorageMode::Unknown(_) => return Err(unsupported()),
        };
        if !valid {
            return Err(
                BicDbError::Index(format!("index {name} did not verify after rebuild")).into(),
            );
        }
        Ok(())
    }

    fn fresh_index_reindex_owner(
        &self,
        table: &str,
        namespace: &str,
        index: &str,
        storage: &str,
        oid: i64,
    ) -> Result<Option<bicdb_core::TransactionId>> {
        let Some(tx) = self.tx.as_ref() else {
            return Ok(None);
        };
        if !self.implicit_simple_batch
            || self.in_subtransaction()
            || tx.has_pending_writes(table)
            || oid != secondary_index_oid(namespace, index)
        {
            return Err(unsupported_reindex_index_scope());
        }
        let schema =
            load_schema(self.db_ref(), table)?.ok_or_else(unsupported_reindex_index_scope)?;
        if schema.schema_name != namespace
            || schema.partitioning.is_some()
            || schema.partition_of.is_some()
            || schema.oracle_partitioning.is_some()
            || schema.unlogged
            || crate::search_path::is_temp_schema(namespace)
            || !schema.indexes.iter().any(|candidate| {
                candidate.name == index
                    && candidate.access_method == "btree"
                    && !candidate.metadata_only
                    && !candidate.partition_only
                    && candidate.partition_parent.is_none()
                    && candidate.internal_index_names.is_empty()
            })
        {
            return Err(unsupported_reindex_index_scope());
        }

        // The complete batch undo must still own removal of this collection
        // and this index. DDL that can move or restore either one breaks the
        // proof based on the original creation entries.
        let [DdlUndo::DropCollection {
            name,
            creation_intent: None,
            creation_receipt: None,
        }, DdlUndo::DeleteSchema { table: schema_name }, index_undo @ ..] =
            self.ddl_undo.as_slice()
        else {
            return Err(unsupported_reindex_index_scope());
        };
        if name != table || schema_name != table {
            return Err(unsupported_reindex_index_scope());
        }
        let mut owns_index = false;
        for undo in index_undo {
            match undo {
                DdlUndo::DropIndex { name } => owns_index |= name == storage,
                DdlUndo::RestoreSchema { schema } if schema.name == table => {}
                _ => return Err(unsupported_reindex_index_scope()),
            }
        }
        if !owns_index {
            return Err(unsupported_reindex_index_scope());
        }
        Ok(Some(tx.id()))
    }

    fn require_reindex_maintain(&self, index: &str, table: &str) -> Result<()> {
        self.require_maintain_privilege(table, "reindex it")
            .map_err(|error| match error {
                SqlError::BicDb(BicDbError::Authorization(_)) => SqlError::data_exception_public(
                    "42501",
                    format!(
                        "permission denied for index {}",
                        catalog_display_name(index)
                    ),
                    None,
                ),
                other => other,
            })
    }

    fn rebuild_sql_stored_tsvector_index(
        &mut self,
        definition: &IndexDefinition,
        index_name: &str,
    ) -> Result<()> {
        let unsupported = || {
            SqlError::Unsupported(
            "full-text REINDEX requires a single stored tsvector column on an ordinary SQL table".into(),
        )
        };
        let schema = load_schema(self.db_ref(), &definition.collection)?.ok_or_else(unsupported)?;
        if schema.partitioning.is_some()
            || schema.partition_of.is_some()
            || schema.oracle_partitioning.is_some()
            || schema.unlogged
            || crate::search_path::is_temp_schema(&schema.schema_name)
        {
            return Err(unsupported());
        }
        let index = schema
            .indexes
            .iter()
            .find(|index| {
                index.name == index_name
                    && index.name == definition.name
                    && !index.metadata_only
                    && !index.unique
                    && !index.partition_only
                    && index.partition_parent.is_none()
                    && index.predicate.is_none()
                    && index.included_columns.is_empty()
                    && index.internal_index_names.is_empty()
                    && matches!(index.access_method.as_str(), "gin" | "gist")
            })
            .ok_or_else(unsupported)?;
        let Expr::Identifier(column) = parse_routine_expr(
            index
                .source_expressions
                .first()
                .unwrap_or(&index.expression),
        )?
        else {
            return Err(unsupported());
        };
        let column = column.value;
        if !schema
            .column(&column)
            .is_some_and(|column| !column.hidden && column.pg_type == "tsvector")
            || schema.virtual_generated_columns.contains(&column)
            || index.source_expressions.len() > 1
        {
            return Err(unsupported());
        }
        let projection = full_text_projection_field(&definition.name);
        if definition.fields != [IndexField::MetadataPath(vec![projection.clone()])] {
            return Err(unsupported());
        }
        let cancellation = self.cancellation.clone();
        self.db_mut()?.rebuild_paged_full_text_index(definition, &column, &cancellation, |record| {
            let value = record_column_value(record, &schema, &column);
            let actual = record.metadata.get(&projection).filter(|value| !value.is_null());
            if let Some(actual) = actual {
                let expected = crate::fts::fts_index_projection(&value)?;
                if *actual != expected {
                    return Err(BicDbError::Index(format!(
                        "full-text REINDEX found a heap projection inconsistent with stored column {column}",
                    )).into());
                }
            }
            let (length, distinct, terms) = crate::fts::fts_doc_terms_parts(&value)?;
            let retain = actual.is_none()
                && terms.iter().any(|(term, _)| bicdb_core::full_text_term_is_indexable(term));
            Ok((BicDb::encode_fts_doc_terms(length, distinct, &terms), retain))
        })
    }

    pub(crate) fn rebuild_sql_table_indexes(&mut self, oid: i64) -> Result<()> {
        let db = self.db_ref();
        // The regclass lookup already resolved search_path, quoting and same
        // names in other namespaces. Authorize and rebuild that exact table.
        let schemas = list_schemas_shared(db)?;
        let mut matches = schemas
            .iter()
            .filter(|schema| table_relation_oid(schema) == oid);
        let schema = matches.next().ok_or_else(unsupported_reindex_inventory)?;
        if matches.next().is_some() {
            return Err(SqlError::InvalidSql(
                "REINDEX TABLE resolved an ambiguous relation OID".into(),
            ));
        }
        self.require_maintain_privilege(&schema.name, "reindex it")?;
        self.require_transaction_write()?;
        let definitions = ordinary_table_reindex_inventory(db, schema, &db.index_definitions())?;
        let table = schema.name.clone();
        self.db_mut()?
            .rebuild_collection_btree_indexes(&table, &definitions)?;
        Ok(())
    }

    pub(crate) fn rebuild_sql_schema_indexes(&mut self, namespace: &str) -> Result<()> {
        let db = self.db_ref();
        let owner = match load_namespace(db, namespace)? {
            Some(schema) => schema.owner,
            None if matches!(namespace, "pg_catalog" | "information_schema") => {
                BOOTSTRAP_ROLE_NAME.to_string()
            }
            None => {
                return Err(SqlError::data_exception_public(
                    "3F000",
                    format!("schema \"{namespace}\" does not exist"),
                    None,
                ))
            }
        };
        self.require_reindex_namespace_owner(Some(&owner), "schema", namespace)?;
        self.rebuild_sql_namespace_indexes(|name| name == namespace)
    }

    pub(crate) fn rebuild_sql_database_indexes(&mut self, database: &str) -> Result<()> {
        let owner = list_databases(self.db_ref())?
            .into_iter()
            .find(|entry| entry.name.eq_ignore_ascii_case(database))
            .map(|entry| entry.owner);
        self.require_reindex_namespace_owner(owner.as_deref(), "database", database)?;
        let own_temp = self.temp_schema_name();
        self.rebuild_sql_namespace_indexes(|name| {
            !matches!(name, "pg_catalog" | "information_schema" | "pg_toast")
                && (!crate::search_path::is_temp_schema(name) || own_temp.as_deref() == Some(name))
        })
    }

    fn require_reindex_namespace_owner(
        &self,
        owner: Option<&str>,
        kind: &str,
        name: &str,
    ) -> Result<()> {
        if self.current_user_is_superuser()? || self.current_user_holds_role("pg_maintain")? {
            return Ok(());
        }
        if let Some(owner) = owner {
            if self.current_user_holds_role(owner)? {
                return Ok(());
            }
        }
        Err(SqlError::data_exception_public(
            "42501",
            format!("must be owner of {kind} {name}"),
            None,
        ))
    }

    fn rebuild_sql_namespace_indexes(&mut self, includes: impl Fn(&str) -> bool) -> Result<()> {
        self.require_transaction_write()?;
        let db = self.db_ref();
        let definitions = db.index_definitions();
        for view in list_views(db)? {
            if view.materialized
                && includes(&relation_catalog_namespace(db, &view.name)?)
                && (!view.indexes.is_empty()
                    || definitions
                        .iter()
                        .any(|index| index.collection == view.name)
                    || db.has_vector_index(&view.name))
            {
                return Err(unsupported_reindex_inventory());
            }
        }
        let tables = list_schemas_shared(db)?
            .iter()
            .filter(|schema| {
                includes(if schema.schema_name.is_empty() {
                    "public"
                } else {
                    &schema.schema_name
                })
            })
            .map(|schema| {
                Ok((
                    schema.name.clone(),
                    ordinary_table_reindex_inventory(db, schema, &definitions)?,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let db = self.db_mut()?;
        for (table, indexes) in tables {
            db.rebuild_collection_btree_indexes(&table, &indexes)?;
        }
        Ok(())
    }

    pub(super) fn require_independent_index(
        &self,
        schema: &TableSchema,
        index: &str,
    ) -> Result<()> {
        let primary = !primary_key_columns_for_schema(schema).is_empty()
            && schema.primary_key_constraint_name() == index;
        let key_owned = schema.constraints.iter().any(|constraint| matches!(constraint,
            ConstraintSchema::Unique { name, .. } | ConstraintSchema::UniqueWithNullPolicy { name, .. } if name.as_str() == index));
        let exclusion_owned = schema.constraints.iter().any(|constraint| {
            matches!(constraint, ConstraintSchema::Exclusion { name, .. } if name.as_str() == index)
        });
        if (primary || key_owned) && oracle::is_oracle_database(self.db_ref())? {
            return Err(oracle::errors::database_error(
                -2429,
                "2BP01",
                "cannot drop index used for enforcement of unique/primary key",
            ));
        }
        if primary || key_owned || exclusion_owned {
            return Err(SqlError::dependent_objects_still_exist(format!(
                "cannot drop index {index} because constraint {index} on table {} requires it",
                catalog_display_name(&schema.name)
            )));
        }
        Ok(())
    }

    pub(super) fn execute_drop_indexes(
        &mut self,
        names: &[ObjectName],
        if_exists: bool,
    ) -> Result<SqlResult> {
        let mut planned = BTreeSet::new();
        // Resolve and authorize the entire statement before removing any
        // Native executable or stored descriptor. IF EXISTS does not override
        // a dependency, and CASCADE cannot drop a constraint's own index.
        for name in names {
            let Some((index, table)) = self.resolve_index_for_ddl(name)? else {
                if if_exists {
                    crate::statement_context::notice_skipping_missing(
                        "index",
                        &relation_name_for_message(&relation_name(name)?),
                    );
                    continue;
                }
                return Err(SqlError::InvalidSql(format!("index `{name}` not found")));
            };
            self.require_table_ownership(&table, "drop an index on it")?;
            if let Some(schema) = load_schema(self.db_ref(), &table)? {
                self.require_independent_index(&schema, &index)?;
            }
            for descendant in self.partition_index_drop_plan(&table, &index)? {
                planned.insert(descendant);
            }
            planned.insert((table, index));
        }
        for (table, index) in planned {
            let existed = self.drop_session_index(&index, Some(&table))?;
            if !existed && !if_exists {
                return Err(SqlError::InvalidSql(format!("index `{index}` not found")));
            }
        }
        Ok(SqlResult::command("DROP INDEX"))
    }
}

#[cfg(test)]
mod concurrent_identity_tests {
    use super::*;
    use bicdb_core::{
        CancellationToken, DbConfig, PagedBTreeBuildLimits, PagedConcurrentSqlIndexIdentity,
        StorageMode,
    };

    #[test]
    fn relation_creators_and_index_ddl_share_the_postgres_namespace() {
        let root = tempfile::tempdir().unwrap();
        let mut db = BicDb::open(root.path()).unwrap();
        let mut sql = SqlSession::new(&mut db);
        for statement in [
            "CREATE TABLE items (k integer)",
            "CREATE INDEX occupied ON items (k)",
            "CREATE TABLE mover (k integer)",
            "CREATE SCHEMA earlier",
            "CREATE VIEW earlier.occupied AS SELECT 1 AS k",
        ] {
            sql.execute(statement).unwrap();
        }
        for statement in [
            "CREATE TABLE occupied (k integer)",
            "CREATE TABLE occupied AS SELECT 1 AS k",
            "CREATE TABLE occupied (LIKE items)",
            "CREATE VIEW occupied AS SELECT 1 AS k",
            "CREATE MATERIALIZED VIEW occupied AS SELECT 1 AS k",
            "CREATE SEQUENCE occupied",
            "CREATE INDEX mover ON items (k)",
            "ALTER TABLE mover RENAME TO occupied",
        ] {
            let error = sql.execute(statement).unwrap_err();
            assert_eq!(error.sqlstate(), "42P07", "{statement}: {error}");
        }
        let error = sql
            .execute(r#"CREATE SEQUENCE public."occupied""#)
            .unwrap_err();
        assert_eq!(error.sqlstate(), "42P07");
        for statement in [
            "CREATE SEQUENCE IF NOT EXISTS occupied",
            r#"CREATE SEQUENCE IF NOT EXISTS public."occupied""#,
        ] {
            let result = sql.execute(statement).unwrap();
            assert_eq!(result.notices.len(), 1, "{statement}");
            assert_eq!(result.notices[0].sqlstate, "42P07", "{statement}");
            assert_eq!(
                result.notices[0].message, "relation \"occupied\" already exists, skipping",
                "{statement}"
            );
            assert!(load_sequence(sql.db_ref(), "occupied").unwrap().is_none());
        }

        sql.execute("SET search_path TO earlier, public").unwrap();
        let error = sql.execute("DROP INDEX occupied").unwrap_err();
        assert_eq!(error.sqlstate(), "42809", "{error}");
        sql.execute("DROP INDEX public.occupied").unwrap();
        sql.execute("CREATE INDEX IF NOT EXISTS mover ON public.items (k)")
            .unwrap();
        assert!(sql.execute("DROP INDEX public.mover").is_err());
        sql.execute("CREATE TABLE public.\"QuotedName\" (k integer)")
            .unwrap();
        sql.execute("CREATE INDEX quotedname ON public.items (k)")
            .unwrap();
    }

    fn assert_concurrent_catalog_state(
        db: &mut BicDb,
        index_oid: i64,
        ready: bool,
        valid: bool,
        live: bool,
    ) {
        let mut sql = SqlSession::new(db);
        fn rows(session: &mut SqlSession<'_>, query: &str) -> Vec<Vec<SqlValue>> {
            session.execute(query).unwrap().rows
        }
        let flags = format!(
            "SELECT indisready, indisvalid, indislive FROM pg_catalog.pg_index WHERE indexrelid = {index_oid}"
        );
        assert_eq!(
            rows(&mut sql, &flags),
            vec![vec![
                SqlValue::Bool(ready),
                SqlValue::Bool(valid),
                SqlValue::Bool(live)
            ]]
        );
        assert_eq!(
            rows(&mut sql, "SELECT 'public.pending'::regclass::oid"),
            vec![vec![SqlValue::Int(index_oid)]]
        );
        let definition = "CREATE INDEX pending ON public.items USING btree (k)";
        assert_eq!(
            rows(
                &mut sql,
                &format!("SELECT pg_get_indexdef({index_oid}::oid)")
            ),
            vec![vec![SqlValue::String(definition.into())]]
        );
        assert_eq!(
            rows(&mut sql, "SELECT indexdef FROM pg_catalog.pg_indexes WHERE schemaname = 'public' AND indexname = 'pending'"),
            vec![vec![SqlValue::String(definition.into())]]
        );
        let keys = format!(
            "SELECT attname, format_type(atttypid, atttypmod) FROM pg_catalog.pg_attribute WHERE attrelid = {index_oid} AND attnum > 0"
        );
        assert_eq!(
            rows(&mut sql, &keys),
            vec![vec![
                SqlValue::String("k".into()),
                SqlValue::String("integer".into())
            ]]
        );
    }

    #[test]
    fn private_sql_identity_resolves_exact_namespace_and_reserves_oid() {
        let root = tempfile::tempdir().unwrap();
        let config = DbConfig::default()
            .with_storage_mode(StorageMode::ServerPaged)
            .with_fsync(true);
        let requested_name = "pending";
        let index_oid = secondary_index_oid("public", requested_name);
        let reservation = {
            let mut db = BicDb::open_with_config(root.path(), config.clone()).unwrap();
            SqlSession::new(&mut db)
                .execute("CREATE TABLE items (k integer)")
                .unwrap();
            db.activate_local_namespace_identity_v1().unwrap();
            let schema = load_schema(&db, "items").unwrap().unwrap();
            require_unused_relation_oid(&db, index_oid).unwrap();
            db.reserve_paged_concurrent_sql_index(
                IndexDefinition {
                    name: sql_index_storage_name("public", requested_name),
                    collection: schema.name.clone(),
                    kind: IndexKind::BTree,
                    fields: vec![IndexField::MetadataPath(vec!["k".into()])],
                    unique: false,
                    predicate: None,
                    exclusion: None,
                    nulls_not_distinct: false,
                },
                PagedConcurrentSqlIndexIdentity {
                    schema_name: "public".into(),
                    index_name: requested_name.into(),
                    table_oid: u32::try_from(table_relation_oid(&schema)).unwrap(),
                    index_oid: u32::try_from(index_oid).unwrap(),
                },
            )
            .unwrap()
        };
        let mut db = BicDb::open_with_config(root.path(), config.clone()).unwrap();
        let hit = crate::schema_meta::resolve_concurrent_sql_index(&db, "public", requested_name)
            .unwrap()
            .unwrap();
        assert!(!hit.state.ready && !hit.state.valid && hit.state.live);
        assert!(
            crate::schema_meta::resolve_concurrent_sql_index(&db, "other", requested_name)
                .unwrap()
                .is_none()
        );
        assert!(require_unused_relation_oid(&db, index_oid).is_err());
        assert_concurrent_catalog_state(&mut db, index_oid, false, false, true);
        let mut sql = SqlSession::new(&mut db);
        assert!(sql.execute("CREATE INDEX pending ON items (k)").is_err());
        let parse_name = |input: &str| {
            Parser::new(&PostgreSqlDialect {})
                .try_with_sql(input)
                .unwrap()
                .parse_object_name(false)
                .unwrap()
        };
        assert!(matches!(
            sql.resolve_index_for_ddl(&parse_name("public.pending")),
            Err(SqlError::Unsupported(message)) if message.contains("private SQL concurrent index")
        ));
        assert!(sql
            .resolve_index_for_ddl(&parse_name("other.pending"))
            .unwrap()
            .is_none());
        assert!(sql
            .execute("ALTER TABLE items RENAME COLUMN k TO other")
            .is_err());
        assert!(sql.execute("DROP TABLE items").is_err());
        sql.execute("CREATE ROLE concurrent_outsider").unwrap();
        sql.execute("SET ROLE concurrent_outsider").unwrap();
        let denied = sql.execute("DROP INDEX public.pending").unwrap_err();
        assert_eq!(denied.sqlstate(), "42501");
        sql.execute("RESET ROLE").unwrap();
        drop(sql);

        let limits = PagedBTreeBuildLimits::default();
        let token = CancellationToken::uncancelable();
        let mut baseline = db
            .begin_paged_concurrent_index_baseline(&reservation, limits, &token)
            .unwrap();
        loop {
            let batch = baseline.scan(&token).unwrap();
            if baseline.apply(&db, batch, &token).unwrap().is_none() {
                break;
            }
        }
        db.enroll_paged_concurrent_index_writer(&baseline, &token)
            .unwrap();
        assert_concurrent_catalog_state(&mut db, index_oid, true, false, true);
        let mut validation = db
            .begin_paged_concurrent_index_validation(&reservation, limits, &token)
            .unwrap();
        loop {
            let batch = validation.scan(&token).unwrap();
            if validation.apply(&db, batch, &token).unwrap() {
                break;
            }
        }
        db.record_paged_concurrent_index_validation(&validation, &token)
            .unwrap();
        let publication = db
            .begin_paged_concurrent_index_publication(&reservation, &token)
            .unwrap();
        assert!(db
            .try_publish_paged_concurrent_index(&publication, &token)
            .unwrap());
        drop(publication);
        drop(db);

        let mut db = BicDb::open_with_config(root.path(), config).unwrap();
        let published =
            crate::schema_meta::resolve_concurrent_sql_index(&db, "public", requested_name)
                .unwrap()
                .unwrap();
        assert_eq!(published.run_id, hit.run_id);
        assert_eq!(published.identity, hit.identity);
        assert!(published.state.ready && published.state.valid && published.state.live);
        assert!(require_unused_relation_oid(&db, index_oid).is_err());
        assert_concurrent_catalog_state(&mut db, index_oid, true, true, true);
        let sql = SqlSession::new(&mut db);
        assert!(matches!(
            sql.resolve_index_for_ddl(&parse_name("public.pending")),
            Err(SqlError::Unsupported(message)) if message.contains("published SQL concurrent index")
        ));
        drop(sql);

        let drop_ticket = db
            .prepare_paged_concurrent_sql_index_drop(&reservation, &token)
            .unwrap()
            .unwrap();
        assert_concurrent_catalog_state(&mut db, index_oid, true, false, true);
        assert!(db
            .try_mark_paged_concurrent_sql_index_drop_dead(&drop_ticket, &token)
            .unwrap());
        assert_concurrent_catalog_state(&mut db, index_oid, false, false, false);
        while !db
            .reclaim_paged_concurrent_sql_index_drop_step(&reservation, &token)
            .unwrap()
        {}
        let mut sql = SqlSession::new(&mut db);
        assert_eq!(
            sql.execute("SELECT to_regclass('public.pending')")
                .unwrap()
                .rows,
            vec![vec![SqlValue::Null]]
        );
    }
}
