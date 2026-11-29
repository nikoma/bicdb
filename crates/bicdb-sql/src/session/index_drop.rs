//! Resolve index DDL in its namespace and protect constraint-owned backings.
use super::*;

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
    pub(super) fn resolve_index_for_ddl(
        &self,
        name: &ObjectName,
    ) -> Result<Option<(String, String)>> {
        let parts = object_name_parts(name);
        let (logical, namespaces): (&str, Vec<String>) = match parts.as_slice() {
            [index] => (
                index,
                crate::search_path::active_path()
                    .map(|path| path.to_vec())
                    .unwrap_or_else(|| vec!["public".into()]),
            ),
            [namespace, index] => (index, vec![namespace.clone()]),
            _ => {
                return Err(SqlError::InvalidSql(format!(
                    "index name must have one or two identifiers: {name}"
                )))
            }
        };
        let schemas = list_schemas(self.db_ref())?;
        let views = list_views(self.db_ref())?;
        let definitions = self.db_ref().index_definitions();
        for namespace in namespaces {
            // CREATE INDEX may store a qualified index under the encoded
            // relation identity. Keep that exact identity for the later
            // removal; comparing only the visible last identifier misses it.
            let qualified = relation_name_from_parts(&[namespace.clone(), logical.into()])?;
            let identities = BTreeSet::from([logical.to_string(), qualified]);
            let mut candidates = BTreeSet::new();
            for schema in &schemas {
                let schema_namespace = if schema.schema_name.is_empty() {
                    "public"
                } else {
                    &schema.schema_name
                };
                if schema_namespace != namespace {
                    continue;
                }
                for identity in &identities {
                    let storage = sql_index_storage_name(&namespace, identity);
                    if (!primary_key_columns_for_schema(schema).is_empty()
                        && schema.primary_key_constraint_name() == *identity)
                        || schema.constraints.iter().any(|constraint| matches!(constraint,
                            ConstraintSchema::Unique { name, .. } | ConstraintSchema::UniqueWithNullPolicy { name, .. } | ConstraintSchema::Exclusion { name, .. } if name == identity))
                        || schema.indexes.iter().any(|index| &index.name == identity)
                        || definitions.iter().any(|index| index.name == storage && index.collection == schema.name)
                    { candidates.insert((identity.clone(), schema.name.clone())); }
                }
            }
            for view in &views {
                if relation_catalog_namespace(self.db_ref(), &view.name)? == namespace {
                    for identity in &identities {
                        let storage = sql_index_storage_name(&namespace, identity);
                        if view.indexes.iter().any(|index| &index.name == identity)
                            || definitions
                                .iter()
                                .any(|index| index.name == storage && index.collection == view.name)
                        {
                            candidates.insert((identity.clone(), view.name.clone()));
                        }
                    }
                }
            }
            // Native-only collections retain their existing public-namespace
            // SQL exposure. A namespace-qualified SQL relation must match its
            // actual schema/view above, never another namespace's index name.
            if namespace == "public" {
                for index in &definitions {
                    if index.name == sql_index_storage_name(&namespace, logical)
                        && !schemas.iter().any(|schema| schema.name == index.collection)
                        && !views.iter().any(|view| view.name == index.collection)
                    {
                        candidates.insert((logical.to_string(), index.collection.clone()));
                    }
                }
            }
            match candidates.len() {
                0 => {}
                1 => return Ok(candidates.into_iter().next()),
                _ => {
                    return Err(SqlError::InvalidSql(format!(
                        "index {name} has ambiguous owning relations"
                    )))
                }
            }
        }
        Ok(None)
    }

    pub(crate) fn rebuild_sql_index(&mut self, name: &ObjectName) -> Result<()> {
        self.require_transaction_write()?;
        let unsupported = || {
            SqlError::Unsupported("REINDEX INDEX requires a directly backed B-tree or an eligible stored tsvector index".into())
        };
        let Some((index, table)) = self.resolve_index_for_ddl(name)? else {
            return Err(unsupported());
        };
        self.require_maintain_privilege(&table, "reindex it")
            .map_err(|error| match error {
                SqlError::BicDb(BicDbError::Authorization(_)) => SqlError::data_exception_public(
                    "42501",
                    format!(
                        "permission denied for index {}",
                        catalog_display_name(&index)
                    ),
                    None,
                ),
                other => other,
            })?;
        let db = self.db_ref();
        let storage_mode = db.format_metadata()?.storage_mode;
        let namespace = relation_catalog_namespace(db, &table)?;
        let storage = sql_index_storage_name(&namespace, &index);
        let Some(definition) = db
            .index_definitions()
            .into_iter()
            .find(|definition| definition.name == storage && definition.collection == table)
        else {
            return Err(unsupported());
        };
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
                db.rebuild_paged_btree_index(&storage, None)?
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
                let primary = !primary_key_columns_for_schema(&schema).is_empty()
                    && schema.primary_key_constraint_name() == index;
                let key_owned = schema.constraints.iter().any(|constraint| matches!(constraint,
                    ConstraintSchema::Unique { name, .. } | ConstraintSchema::UniqueWithNullPolicy { name, .. } if name == &index));
                let exclusion_owned = schema.constraints.iter().any(|constraint| {
                    matches!(constraint,
                    ConstraintSchema::Exclusion { name, .. } if name == &index)
                });
                if (primary || key_owned) && oracle::is_oracle_database(self.db_ref())? {
                    return Err(oracle::errors::database_error(
                        -2429,
                        "2BP01",
                        "cannot drop index used for enforcement of unique/primary key",
                    ));
                }
                if primary || key_owned || exclusion_owned {
                    return Err(SqlError::dependent_objects_still_exist(format!("cannot drop index {index} because constraint {index} on table {} requires it", catalog_display_name(&table))));
                }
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
