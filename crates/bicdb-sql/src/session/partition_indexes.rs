//! Indexes on partitioned tables, kept as PostgreSQL keeps them: an index on
//! a partitioned table has one attached index on every partition (created,
//! or an equivalent existing one adopted), new and attached partitions get
//! theirs, an attached index cannot be dropped on its own and dropping the
//! parent's index drops the whole tree.
use super::*;

impl<'db> SqlSession<'db> {
    pub(super) fn has_catalog_only_partition_indexes(&self, table: &str) -> Result<bool> {
        Ok(load_schema(self.db_ref(), table)?
            .is_some_and(|schema| schema.indexes.iter().any(|index| index.partition_only)))
    }

    pub(super) fn guard_indexed_partition_column_change(
        &self,
        schema: &TableSchema,
        column: &str,
        dropping: bool,
    ) -> Result<()> {
        if oracle::is_oracle_database(self.db_ref())? {
            return Ok(());
        }
        let Some(existing) = schema.column(column) else {
            return Ok(());
        };
        let column = existing.name.as_str();
        if let Some(link) = &schema.partition_of {
            if load_schema(self.db_ref(), &link.parent_table)?
                .is_some_and(|parent| parent.column(column).is_some())
            {
                let operation = if dropping { "drop" } else { "rename" };
                return Err(SqlError::data_exception_public(
                    "42P16",
                    format!("cannot {operation} inherited column \"{column}\""),
                    None,
                ));
            }
        }
        if dropping
            && schema.indexes.iter().any(|index| {
                !index.partition_only
                    && !index.included_columns.is_empty()
                    && crate::ddl_alter::index_references_column(index, column)
            })
        {
            return Err(SqlError::Unsupported(
                "drop the dependent index with INCLUDE before dropping this column".into(),
            ));
        }
        if schema.indexes.iter().any(|index| {
            index.partition_only && crate::ddl_alter::index_references_column(index, column)
        }) && !partition::children(self.db_ref(), schema)?.is_empty()
        {
            return Err(SqlError::Unsupported(
                "changing this column requires rebinding a partitioned index and its descendants"
                    .into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn execute_create_index(&mut self, create_index: &CreateIndex) -> Result<SqlResult> {
        let table = relation_name(&create_index.table_name)?;
        if crate::foreign_data::foreign_table(self.db_ref(), self.read_tx(), &table)?.is_some() {
            return Err(SqlError::data_exception_public(
                "42809",
                "cannot create an index on a foreign table",
                None,
            ));
        }
        if let Some(name) = &create_index.name {
            let physical = relation_name(name)?;
            let logical = catalog_display_name(&physical);
            let schema = relation_catalog_namespace(self.db_ref(), &table)?;
            let relation = relation_name_from_parts(&[schema, logical])?;
            if crate::foreign_data::foreign_table(self.db_ref(), self.read_tx(), &relation)?
                .is_some()
            {
                if create_index.if_not_exists {
                    crate::statement_context::relation_exists_skipping(&catalog_display_name(
                        &relation,
                    ));
                    return Ok(SqlResult::command("CREATE INDEX"));
                }
                crate::foreign_data::require_unclaimed_relation_name(
                    self.db_ref(),
                    self.read_tx(),
                    &relation,
                )?;
            }
        }
        let Some(schema) = load_schema(self.db_ref(), &table)? else {
            return self.execute_create_index_on_relation(create_index);
        };
        if schema.partitioning.is_none() {
            return self.execute_create_index_on_relation(create_index);
        }
        self.require_table_ownership(&table, "create an index on it")?;
        if create_index.unique {
            let columns = create_index
                .columns
                .iter()
                .map(|column| match &column.column.expr {
                    Expr::Identifier(ident) => normalize_ident(ident),
                    // An expression column never covers a key column.
                    other => format!("\u{0}{other}"),
                })
                .collect::<Vec<_>>();
            partition::unique_covers_key(&schema, "UNIQUE", &columns)?;
        }
        let before = schema
            .indexes
            .iter()
            .map(|index| index.name.clone())
            .collect::<BTreeSet<_>>();
        let result = self.execute_create_index_on_relation(create_index)?;
        let schema = load_schema(self.db_ref(), &table)?
            .ok_or_else(|| SqlError::InvalidCollection(table.clone()))?;
        // IF NOT EXISTS on an existing name creates nothing to propagate.
        let Some(index) = schema
            .indexes
            .iter()
            .find(|index| !before.contains(&index.name))
            .cloned()
        else {
            return Ok(result);
        };
        for child in partition::children(self.db_ref(), &schema)? {
            self.attach_partition_index(&child, &index)?;
        }
        Ok(result)
    }

    pub(super) fn execute_partition_index_only(
        &mut self,
        index: &CreateIndex,
    ) -> Result<SqlResult> {
        let table = relation_name(&index.table_name)?;
        let schema = load_schema(self.db_ref(), &table)?
            .ok_or_else(|| SqlError::InvalidCollection(table.clone()))?;
        self.require_table_ownership(&table, "create an index on it")?;
        if index.unique {
            let columns = index
                .columns
                .iter()
                .filter_map(|column| match &column.column.expr {
                    Expr::Identifier(ident) => Some(ident_value(ident)),
                    _ => None,
                })
                .collect::<Vec<_>>();
            partition::unique_covers_key(&schema, "UNIQUE", &columns)?;
            return Err(SqlError::Unsupported(
                "UNIQUE partitioned indexes ON ONLY require partitioned conflict arbitration"
                    .into(),
            ));
        }
        self.create_index_on_relation(index, true)
    }

    pub(super) fn execute_attach_partition_index(
        &mut self,
        parent: &ObjectName,
        partition: &ObjectName,
    ) -> Result<()> {
        self.require_transaction_write()?;
        let (parent_index, parent_table) =
            self.resolve_index_for_ddl(parent)?.ok_or_else(|| {
                SqlError::undefined_object(format!("index \"{parent}\" does not exist"))
            })?;
        let (child_index, child_table) =
            self.resolve_index_for_ddl(partition)?.ok_or_else(|| {
                SqlError::undefined_object(format!("index \"{partition}\" does not exist"))
            })?;
        self.require_table_ownership(&parent_table, "attach a partition index to it")?;
        self.require_table_ownership(&child_table, "attach its index")?;
        let parent = load_schema(self.db_ref(), &parent_table)?
            .ok_or_else(|| SqlError::InvalidCollection(parent_table.clone()))?;
        let mut child = load_schema(self.db_ref(), &child_table)?
            .ok_or_else(|| SqlError::InvalidCollection(child_table.clone()))?;
        if parent.partitioning.is_none() {
            return Err(SqlError::data_exception_public(
                "42809",
                format!(
                    "index \"{}\" is not a partitioned index",
                    catalog_display_name(&parent_index)
                ),
                None,
            ));
        }
        let failure = |code, detail: &str| {
            SqlError::data_exception_public(
                code,
                format!(
                    "cannot attach index \"{}\" as a partition of index \"{}\"",
                    catalog_display_name(&child_index),
                    catalog_display_name(&parent_index)
                ),
                None,
            )
            .with_error_detail(ErrorDetail::plain(Some(detail.to_string()), None))
        };
        if !child.partition_of.as_ref().is_some_and(|link| {
            link.parent_table == parent.name && link.parent_schema == parent.schema_name
        }) {
            return Err(failure(
                "55000",
                "The index belongs to a relation that is not a partition of the parent table.",
            ));
        }
        let parent_primary = primary_key_columns_for_schema(&parent);
        if !parent_primary.is_empty() && parent.primary_key_constraint_name() == parent_index {
            if child.primary_key_constraint_name() != child_index
                || primary_key_columns_for_schema(&child) != parent_primary
            {
                return Err(failure("42P17", "The index definitions do not match."));
            }
            if let Some(link) = child.partition_of.as_mut() {
                if link.primary_index_attached {
                    return Ok(());
                }
                link.primary_index_attached = true;
            }
            return self.save_session_schema(&child);
        }
        let Some(parent_index_schema) = parent
            .indexes
            .iter()
            .find(|index| index.name == parent_index)
        else {
            return Err(SqlError::Unsupported(
                "attaching this type of partition index is not supported".into(),
            ));
        };
        let Some(position) = child
            .indexes
            .iter()
            .position(|index| index.name == child_index)
        else {
            return Err(failure("42P17", "The index definitions do not match."));
        };
        let definition = &child.indexes[position];
        if let Some(attached) = definition.partition_parent.as_deref() {
            if attached == parent_index {
                return Ok(());
            }
            return Err(failure(
                "55000",
                "The index is already attached to another index.",
            ));
        }
        if child
            .indexes
            .iter()
            .any(|index| index.partition_parent.as_deref() == Some(&parent_index))
        {
            return Err(failure(
                "55000",
                "Another index is already attached for this partition.",
            ));
        }
        if !partition_index_is_ready(self.db_ref(), &parent, parent_index_schema)
            || !partition_index_keys_match(parent_index_schema, definition)
            || !partition_index_is_ready(self.db_ref(), &child, definition)
        {
            return Err(failure("42P17", "The index definitions do not match."));
        }
        child.indexes[position].partition_parent = Some(parent_index);
        self.save_session_schema(&child)
    }

    /// Give a new or newly attached partition every index of its parent.
    pub(crate) fn inherit_partition_indexes(
        &mut self,
        child: &str,
        parent: &TableSchema,
    ) -> Result<()> {
        for index in parent
            .indexes
            .iter()
            .filter(|index| !index.metadata_only || index.partition_only)
            .cloned()
            .collect::<Vec<_>>()
        {
            let child = load_schema(self.db_ref(), child)?
                .ok_or_else(|| SqlError::InvalidCollection(child.to_string()))?;
            self.attach_partition_index(&child, &index)?;
        }
        Ok(())
    }

    /// Attach `parent_index` to `child`: adopt an equivalent unattached index
    /// (PostgreSQL's ATTACH PARTITION matching), else build one named as
    /// PostgreSQL's ChooseIndexName would. A partitioned child recurses.
    fn attach_partition_index(
        &mut self,
        child: &TableSchema,
        parent_index: &IndexSchema,
    ) -> Result<()> {
        if let Some(existing) = child.indexes.iter().find(|index| {
            index.partition_parent.is_none()
                && index.expression == parent_index.expression
                && index.unique == parent_index.unique
                && index.access_method == parent_index.access_method
                && index.predicate == parent_index.predicate
                && index.included_columns == parent_index.included_columns
                && (!parent_index.partition_only
                    || (partition_index_keys_match(parent_index, index)
                        && partition_index_is_ready(self.db_ref(), child, index)))
        }) {
            let name = existing.name.clone();
            let mut updated = child.clone();
            for index in &mut updated.indexes {
                if index.name == name {
                    index.partition_parent = Some(parent_index.name.clone());
                }
            }
            self.save_session_schema(&updated)?;
            if updated.partitioning.is_some() {
                let index = updated
                    .indexes
                    .iter()
                    .find(|index| index.name == name)
                    .cloned()
                    .expect("adopted index");
                for grandchild in partition::children(self.db_ref(), &updated)? {
                    if !grandchild
                        .indexes
                        .iter()
                        .any(|candidate| candidate.partition_parent.as_deref() == Some(&name))
                    {
                        self.attach_partition_index(&grandchild, &index)?;
                    }
                }
            }
            return Ok(());
        }
        let name = self.choose_partition_index_name(child, parent_index)?;
        let sql = format!(
            "CREATE {}INDEX {} ON {} USING {} ({}){}{}",
            if parent_index.unique { "UNIQUE " } else { "" },
            quote_identifier_if_needed(&name),
            relation_sql_name(child),
            parent_index.access_method,
            parent_index.expression,
            index_include_clause(&parent_index.included_columns),
            parent_index
                .predicate
                .as_ref()
                .map(|predicate| format!(" WHERE {predicate}"))
                .unwrap_or_default()
        );
        let statement = Parser::parse_sql(&PostgreSqlDialect {}, &sql)
            .map_err(|error| SqlError::InvalidSql(error.to_string()))?;
        let [Statement::CreateIndex(create_index)] = statement.as_slice() else {
            return Err(SqlError::InvalidSql(format!(
                "cannot rebuild partition index from {sql}"
            )));
        };
        self.execute_create_index(create_index)?;
        let index_name = local_table_index_name(child, &name)?;
        let mut updated = load_schema(self.db_ref(), &child.name)?
            .ok_or_else(|| SqlError::InvalidCollection(child.name.clone()))?;
        let position = updated
            .indexes
            .iter()
            .position(|index| index.name == index_name)
            .ok_or_else(|| SqlError::InvalidSql("created partition index is missing".into()))?;
        let index = &updated.indexes[position];
        if parent_index.partition_only
            && (!partition_index_keys_match(parent_index, index)
                || !partition_index_is_ready(self.db_ref(), &updated, index))
        {
            return Err(SqlError::Unsupported(
                "cannot build an equivalent partition index".into(),
            ));
        }
        updated.indexes[position].partition_parent = Some(parent_index.name.clone());
        self.save_session_schema(&updated)
    }

    /// PostgreSQL's ChooseIndexName for a partition's index:
    /// `<table>_<columns>_idx`, numbered on collision.
    fn choose_partition_index_name(
        &self,
        child: &TableSchema,
        parent_index: &IndexSchema,
    ) -> Result<String> {
        self.choose_default_index_name(child, &parent_index.expression)
    }

    /// The name PostgreSQL gives an unnamed index of `schema` on
    /// `expression` (its column list): `<table>_<columns>_idx`, numbered on
    /// collision with any relation or index name.
    pub(crate) fn choose_default_index_name(
        &self,
        schema: &TableSchema,
        expression: &str,
    ) -> Result<String> {
        let table = catalog_display_name(&schema.name);
        let table = table.rsplit('.').next().unwrap_or(&table).to_string();
        let columns = index_name_columns(expression);
        let base = truncate_identifier(&format!("{table}_{columns}"), 63 - "_idx".len());
        let temporary = crate::search_path::is_temp_schema(&schema.schema_name);
        let mut taken = BTreeSet::new();
        if !temporary {
            for schema in list_schemas(self.db_ref())? {
                taken.insert(schema.name.clone());
                taken.insert(schema.primary_key_constraint_name());
                for index in schema.indexes {
                    taken.insert(index.name);
                }
            }
            for definition in self.db_ref().index_definitions() {
                taken.insert(definition.name.clone());
            }
        }
        let mut candidate = format!("{base}_idx");
        let mut suffix = 0;
        while taken.contains(&candidate)
            || (temporary
                && relation_namespace_occupied(self.db_ref(), &schema.schema_name, &candidate)?)
        {
            suffix += 1;
            candidate = format!("{base}_idx{suffix}");
        }
        Ok(candidate)
    }

    /// DROP INDEX rules for partition indexes: an attached one is required by
    /// its parent (2BP01); dropping a parent's index drops its descendants.
    pub(crate) fn partition_index_drop_plan(
        &self,
        table: &str,
        index: &str,
    ) -> Result<Vec<(String, String)>> {
        let Some(schema) = load_schema(self.db_ref(), table)? else {
            return Ok(Vec::new());
        };
        if let Some(parent) = schema
            .indexes
            .iter()
            .find(|candidate| candidate.name == index)
            .and_then(|candidate| candidate.partition_parent.clone())
        {
            return Err(SqlError::dependent_objects_still_exist(format!(
                "cannot drop index {index} because index {parent} requires it"
            )));
        }
        let mut out = Vec::new();
        let mut pending = vec![(schema, index.to_string())];
        while let Some((parent, name)) = pending.pop() {
            if parent.partitioning.is_none() {
                continue;
            }
            for child in partition::children(self.db_ref(), &parent)? {
                if let Some(found) = child
                    .indexes
                    .iter()
                    .find(|candidate| candidate.partition_parent.as_deref() == Some(&name))
                {
                    out.push((child.name.clone(), found.name.clone()));
                    pending.push((child.clone(), found.name.clone()));
                }
            }
        }
        Ok(out)
    }
}

/// The metadata name of an unqualified index on a table. Temporary tables
/// use their owning session's namespace for explicitly and automatically
/// named indexes alike.
pub(super) fn local_table_index_name(schema: &TableSchema, name: &str) -> Result<String> {
    if crate::search_path::is_temp_schema(&schema.schema_name) {
        relation_name_from_parts(&[schema.schema_name.clone(), name.to_string()])
    } else {
        Ok(name.to_string())
    }
}

fn partition_index_keys_match(parent: &IndexSchema, child: &IndexSchema) -> bool {
    // PostgreSQL CompareIndexInfo matches B-tree keys, opfamilies and
    // collations. Sort and NULL placement flags do not affect attachment.
    fn key_expressions(index: &IndexSchema) -> Option<Vec<String>> {
        let sql = format!(
            "CREATE INDEX compare_index ON compare_table ({})",
            index.expression
        );
        let statements = Parser::parse_sql(&PostgreSqlDialect {}, &sql).ok()?;
        let [Statement::CreateIndex(index)] = statements.as_slice() else {
            return None;
        };
        Some(
            index
                .columns
                .iter()
                .map(|key| crate::sql_text::sql_text(&key.column.expr))
                .collect(),
        )
    }
    let same_keys = parent.expression == child.expression
        || key_expressions(parent)
            .is_some_and(|keys| key_expressions(child).as_ref() == Some(&keys));
    same_keys
        && parent.unique == child.unique
        && parent.access_method == child.access_method
        && parent.predicate == child.predicate
        && parent.included_columns == child.included_columns
        && parent.operator_classes == child.operator_classes
        && parent.collations == child.collations
}

fn partition_index_is_ready(db: &BicDb, schema: &TableSchema, index: &IndexSchema) -> bool {
    if index.partition_only {
        return schema.partitioning.is_some();
    }
    if index.metadata_only || index.access_method != "btree" {
        return false;
    }
    let name = sql_index_storage_name(&schema.schema_name, &index.name);
    index_definitions_shared(db).iter().any(|definition| {
        definition.collection == schema.name
            && definition.name == name
            && definition.kind == IndexKind::BTree
            && definition.unique == index.unique
            && !definition.nulls_not_distinct
            && definition.predicate.is_some() == index.predicate.is_some()
            && definition.exclusion.is_none()
    })
}

pub(crate) fn partition_index_tree_is_valid(
    db: &BicDb,
    schema: &TableSchema,
    index: &IndexSchema,
) -> Result<bool> {
    fn valid(
        db: &BicDb,
        schema: &TableSchema,
        index: &IndexSchema,
        visited: &mut BTreeSet<String>,
    ) -> Result<bool> {
        if !partition_index_is_ready(db, schema, index) || !visited.insert(schema.name.clone()) {
            return Ok(false);
        }
        if schema.partitioning.is_some() {
            for child in partition::children(db, schema)? {
                let mut attached = child
                    .indexes
                    .iter()
                    .filter(|candidate| candidate.partition_parent.as_deref() == Some(&index.name));
                let Some(child_index) = attached.next() else {
                    return Ok(false);
                };
                if attached.next().is_some()
                    || !partition_index_keys_match(index, child_index)
                    || !valid(db, &child, child_index, visited)?
                {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
    valid(db, schema, index, &mut BTreeSet::new())
}

pub(crate) fn index_include_clause(columns: &[String]) -> String {
    if columns.is_empty() {
        return String::new();
    }
    format!(
        " INCLUDE ({})",
        columns
            .iter()
            .map(|column| quote_identifier_if_needed(column))
            .collect::<Vec<_>>()
            .join(", ")
    )
}

fn normalize_ident(ident: &Ident) -> String {
    if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        ident.value.to_ascii_lowercase()
    }
}

/// ChooseIndexColumnNames: a column keeps its name, an expression is named
/// by its function (`lower`) or `expr`, joined with `_`.
fn index_name_columns(expression: &str) -> String {
    let parsed = Parser::new(&PostgreSqlDialect {})
        .try_with_sql(expression)
        .and_then(|mut parser| parser.parse_comma_separated(Parser::parse_order_by_expr));
    let Ok(columns) = parsed else {
        return "expr".into();
    };
    columns
        .iter()
        .map(|column| match &column.expr {
            Expr::Identifier(ident) => normalize_ident(ident),
            Expr::Function(function) => object_name(&function.name)
                .map(|name| {
                    name.rsplit('.')
                        .next()
                        .unwrap_or(&name)
                        .to_ascii_lowercase()
                })
                .unwrap_or_else(|_| "expr".into()),
            _ => "expr".into(),
        })
        .collect::<Vec<_>>()
        .join("_")
}

fn truncate_identifier(value: &str, max: usize) -> String {
    let mut out = String::new();
    for ch in value.chars() {
        if out.len() + ch.len_utf8() > max {
            break;
        }
        out.push(ch);
    }
    out
}

fn quote_identifier_if_needed(name: &str) -> String {
    pg_partition_key_identifier(name)
}

/// The SQL name of a stored relation, schema-qualified outside `public`.
fn relation_sql_name(schema: &TableSchema) -> String {
    let display = catalog_display_name(&schema.name);
    let local = display.rsplit('.').next().unwrap_or(&display).to_string();
    if schema.schema_name.is_empty() || schema.schema_name == "public" {
        pg_partition_key_identifier(&local)
    } else {
        format!(
            "{}.{}",
            pg_partition_key_identifier(&schema.schema_name),
            pg_partition_key_identifier(&local)
        )
    }
}

impl<'db> SqlSession<'db> {
    /// CHECK constraints added to a partitioned table hold on every
    /// partition, as PostgreSQL adds them there (validating existing rows of
    /// each partition unless NOT VALID). Other constraint kinds keep their
    /// own propagation rules.
    pub(crate) fn propagate_partition_checks(
        &mut self,
        parent: &TableSchema,
        added: &[ConstraintSchema],
        not_valid: bool,
    ) -> Result<()> {
        let checks = added
            .iter()
            .filter(|constraint| matches!(constraint, ConstraintSchema::Check { .. }))
            .cloned()
            .collect::<Vec<_>>();
        if checks.is_empty() {
            return Ok(());
        }
        for mut child in partition::physical_tables(self.db_ref(), parent)?
            .into_iter()
            .skip(1)
        {
            self.capture_table_state_undo(&child.name.clone(), &child)?;
            for constraint in &checks {
                let name = constraint_name(constraint);
                if child
                    .constraints
                    .iter()
                    .any(|existing| constraint_name(existing) == name)
                {
                    continue;
                }
                if !not_valid {
                    validate_existing_constraint(self.db_ref(), &child.name, &child, constraint)?;
                }
                child.constraints.push(constraint.clone());
            }
            self.save_session_schema(&child)?;
        }
        Ok(())
    }
}
