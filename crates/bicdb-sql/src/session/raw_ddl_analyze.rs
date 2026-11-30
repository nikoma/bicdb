//! Split out of the parent module to keep files digestible; behavior
//! unchanged — a separate `impl` block on the same type.
use super::*;

impl<'db> SqlSession<'db> {
    pub(crate) fn execute_raw_analyze(&mut self, sql: &str) -> Result<Option<SqlResult>> {
        let statements = split_sql_statements(sql);
        if statements.is_empty() {
            return Ok(None);
        }
        let mut targets = Vec::with_capacity(statements.len());
        for statement in &statements {
            let Some(target) = raw_analyze_target(statement)? else {
                return Ok(None);
            };
            targets.push(target);
        }
        for target in targets {
            match target {
                Some(table) => {
                    self.require_maintain_privilege(&table, "analyze it")?;
                    self.analyze_collection_with_type_statistics(&table)?
                }
                None => self.analyze_all_permitted_with_type_statistics()?,
            }
        }
        Ok(Some(SqlResult::command("ANALYZE")))
    }

    pub(crate) fn execute_raw_create_sequence(&mut self, sql: &str) -> Result<Option<SqlResult>> {
        let statements = split_sql_statements(sql);
        if statements.is_empty() {
            return Ok(None);
        }
        let mut sequences = Vec::new();
        for statement in &statements {
            let Some((schema, sequence, if_not_exists)) = raw_create_sequence(statement)? else {
                return Ok(None);
            };
            sequences.push((schema, sequence, if_not_exists));
        }
        for (schema, sequence, if_not_exists) in sequences {
            self.require_schema_create_privilege(&schema)?;
            if self.check_sequence_creation_namespace(&schema, &sequence.name, if_not_exists)? {
                continue;
            }
            if if_not_exists && load_sequence(self.db_ref(), &sequence.name)?.is_some() {
                crate::statement_context::relation_exists_skipping(&sequence.name);
            }
            self.create_session_sequence_if_missing(sequence, if_not_exists)?;
        }
        Ok(Some(SqlResult::command("CREATE SEQUENCE")))
    }

    pub(crate) fn execute_raw_alter_sequence(&mut self, sql: &str) -> Result<Option<SqlResult>> {
        let statements = split_sql_statements(sql);
        if statements.is_empty() {
            return Ok(None);
        }
        let mut changes = Vec::new();
        for statement in &statements {
            let Some(change) = raw_alter_sequence(statement)? else {
                return Ok(None);
            };
            changes.push(change);
        }
        for change in changes {
            let name = if oracle::is_oracle_database(self.db_ref())? {
                normalize_sequence_name(&change.target)?
            } else {
                match self.postgres_sequence_name(&change.target) {
                    Ok(name) => name,
                    Err(error) if change.if_exists && error.sqlstate() == "42P01" => {
                        let (_, name) = identifier_schema_and_name(&change.target);
                        crate::statement_context::notice_skipping_missing("relation", &name);
                        continue;
                    }
                    Err(error) => return Err(error),
                }
            };
            match change.action {
                RawAlterSequenceAction::OwnerTo(owner) => {
                    ensure_known_role(&list_roles(self.db_ref())?, &owner)?;
                    let mut sequence = load_sequence_required(self.db_ref(), &name)?;
                    let object = format!("sequence {name}");
                    self.require_object_ownership(&sequence.owner, &object, "change its owner")?;
                    self.require_settable_new_owner(&owner, &object)?;
                    sequence.owner = owner;
                    self.save_session_sequence(&sequence)?;
                }
                RawAlterSequenceAction::OwnedBy(owner) => {
                    let mut sequence = load_sequence_required(self.db_ref(), &name)?;
                    self.require_object_ownership(
                        &sequence.owner,
                        &format!("sequence {name}"),
                        "change its ownership",
                    )?;
                    let identity_owned = match (
                        sequence.owned_by_table.as_deref(),
                        sequence.owned_by_column.as_deref(),
                    ) {
                        (Some(table), Some(column)) => load_schema(self.db_ref(), table)?
                            .as_ref()
                            .and_then(|schema| schema.column(column))
                            .is_some_and(|column| column.identity.is_some()),
                        _ => false,
                    };
                    if identity_owned {
                        return Err(SqlError::Unsupported(
                            "cannot change ownership of identity sequence".to_string(),
                        ));
                    }
                    self.set_sequence_owned_by(&mut sequence, owner.as_ref())?;
                    self.save_session_sequence(&sequence)?;
                }
                RawAlterSequenceAction::Restart(value) => {
                    let mut sequence = load_sequence_required(self.db_ref(), &name)?;
                    self.require_object_ownership(
                        &sequence.owner,
                        &format!("sequence {name}"),
                        "restart it",
                    )?;
                    let value = value.unwrap_or(sequence.start_value);
                    validate_sequence_value(&sequence, value, "RESTART")?;
                    sequence.last_value = value;
                    sequence.is_called = false;
                    self.save_session_sequence(&sequence)?;
                }
                RawAlterSequenceAction::Parameters(options) => {
                    let mut sequence = load_sequence_required(self.db_ref(), &name)?;
                    self.require_object_ownership(
                        &sequence.owner,
                        &format!("sequence {name}"),
                        "alter it",
                    )?;
                    options.apply(self.db_ref(), &mut sequence)?;
                    self.save_session_sequence(&sequence)?;
                }
            }
        }
        Ok(Some(SqlResult::command("ALTER SEQUENCE")))
    }

    /// `ALTER TABLE ... ALTER COLUMN ... ADD GENERATED ... AS IDENTITY
    /// (SEQUENCE NAME ...)` — pg_dump's standalone identity attach. Binds
    /// the column to the (pg_dump-created) named sequence so later
    /// `setval`s line up; creates a default backing sequence only if the
    /// named one is absent.
    pub(crate) fn execute_raw_alter_add_identity(
        &mut self,
        sql: &str,
    ) -> Result<Option<SqlResult>> {
        let statements = split_sql_statements(sql);
        if statements.is_empty() {
            return Ok(None);
        }
        let mut changes = Vec::new();
        for statement in &statements {
            let Some(change) = raw_alter_add_identity(statement)? else {
                return Ok(None);
            };
            changes.push(change);
        }
        for change in changes {
            let table = resolve_session_relation_name(self.db_ref(), &change.table)?;
            self.require_table_ownership(&table, "ALTER TABLE")?;
            self.db_ref()
                .require_no_concurrent_sql_index_owner(&table)?;
            let mut schema = load_schema(self.db_ref(), &table)?
                .ok_or_else(|| SqlError::InvalidCollection(table.clone()))?;
            let idx = schema
                .columns
                .iter()
                .position(|column| column.name.eq_ignore_ascii_case(&change.column))
                .ok_or_else(|| SqlError::UndefinedColumn {
                    table: table.clone(),
                    column: change.column.clone(),
                })?;
            if !matches!(
                schema.columns[idx].pg_type.as_str(),
                "int2" | "int4" | "int8"
            ) {
                return Err(SqlError::invalid_parameter_value(
                    "identity column type must be smallint, integer, or bigint",
                ));
            }
            if schema.columns[idx].identity.is_some() {
                return Err(SqlError::object_not_in_prerequisite_state(format!(
                    "column \"{}\" of relation \"{}\" is already an identity column",
                    change.column, table
                )));
            }
            let sequence_name = match &change.sequence_name {
                Some(name) => resolve_session_relation_name_if_exists(self.db_ref(), name),
                None => sequence_name_for_column(&table, &schema.columns[idx].name),
            };
            if load_sequence(self.db_ref(), &sequence_name)?.is_none() {
                let mut sequence = sequence_from_options(
                    sequence_name.clone(),
                    &schema.columns[idx].pg_type,
                    &[],
                )?;
                sequence.owned_by_table = Some(table.clone());
                sequence.owned_by_column = Some(schema.columns[idx].name.clone());
                self.create_session_sequence_if_missing(sequence, false)?;
            }
            schema.columns[idx].identity = Some(change.kind.clone());
            schema.columns[idx].default_sequence = Some(sequence_name);
            schema.columns[idx].nullable = false;
            self.save_session_schema(&schema)?;
        }
        Ok(Some(SqlResult::command("ALTER TABLE")))
    }

    pub(crate) fn execute_raw_alter_identity_restart(
        &mut self,
        sql: &str,
    ) -> Result<Option<SqlResult>> {
        let statements = split_sql_statements(sql);
        if statements.is_empty() {
            return Ok(None);
        }
        let mut changes = Vec::new();
        for statement in &statements {
            let Some(change) = raw_alter_identity_restart(statement)? else {
                return Ok(None);
            };
            changes.push(change);
        }
        for change in changes {
            self.require_table_ownership(&change.table, "ALTER TABLE")?;
            self.db_ref()
                .require_no_concurrent_sql_index_owner(&change.table)?;
            let schema = load_schema(self.db_ref(), &change.table)?
                .ok_or_else(|| SqlError::InvalidCollection(change.table.clone()))?;
            let column =
                schema
                    .column(&change.column)
                    .ok_or_else(|| SqlError::UndefinedColumn {
                        table: change.table.clone(),
                        column: change.column.clone(),
                    })?;
            if column.identity.is_none() {
                return Err(SqlError::object_not_in_prerequisite_state(format!(
                    "column \"{}\" of relation \"{}\" is not an identity column",
                    change.column, change.table
                )));
            }
            let sequence_name = column.default_sequence.as_ref().ok_or_else(|| {
                SqlError::object_not_in_prerequisite_state(format!(
                    "identity column \"{}\" has no sequence",
                    change.column
                ))
            })?;
            let mut sequence = load_sequence_required(self.db_ref(), sequence_name)?;
            let value = change.value.unwrap_or(sequence.start_value);
            validate_sequence_value(&sequence, value, "RESTART")?;
            sequence.last_value = value;
            sequence.is_called = false;
            self.save_session_sequence(&sequence)?;
        }
        Ok(Some(SqlResult::command("ALTER TABLE")))
    }

    pub(crate) fn validate_column_compression(column: &ColumnSchema) -> Result<()> {
        if column.type_storage() == 'p' {
            return Err(SqlError::Unsupported(format!(
                "column data type {} does not support compression",
                column.pg_type
            )));
        }
        Ok(())
    }

    pub(crate) fn execute_raw_create_table_compression(
        &mut self,
        sql: &str,
    ) -> Result<Option<SqlResult>> {
        let Some(rewrite) = raw_create_table_compression(sql)? else {
            return Ok(None);
        };
        let statements = parse_statements(&rewrite.rewritten_sql)?;
        let [Statement::CreateTable(create_table)] = statements.as_slice() else {
            return Err(SqlError::InvalidSql(
                "CREATE TABLE compression rewrite did not produce one CREATE TABLE statement"
                    .to_string(),
            ));
        };
        self.execute_create_table_with_compression(create_table, &rewrite.columns)
            .map(Some)
    }

    pub(crate) fn execute_raw_alter_column_compression(
        &mut self,
        sql: &str,
    ) -> Result<Option<SqlResult>> {
        let Some(change) = raw_alter_column_compression(sql)? else {
            return Ok(None);
        };
        let Some(mut schema) = load_schema(self.db_ref(), &change.table)? else {
            if change.if_exists {
                return Ok(Some(SqlResult::command("ALTER TABLE")));
            }
            return Err(SqlError::InvalidCollection(change.table));
        };
        self.require_table_ownership(&change.table, "ALTER TABLE")?;
        self.db_ref()
            .require_no_concurrent_sql_index_owner(&change.table)?;
        let column = schema
            .columns
            .iter_mut()
            .find(|column| column.name == change.column)
            .ok_or_else(|| SqlError::UndefinedColumn {
                table: change.table.clone(),
                column: change.column.clone(),
            })?;
        Self::validate_column_compression(column)?;
        column.compression = change.compression;
        self.save_session_schema(&schema)?;
        Ok(Some(SqlResult::command("ALTER TABLE")))
    }

    pub(crate) fn execute_raw_alter_table_set_schema(
        &mut self,
        sql: &str,
    ) -> Result<Option<SqlResult>> {
        let statements = split_sql_statements(sql);
        if statements.is_empty() {
            return Ok(None);
        }
        let mut changes = Vec::with_capacity(statements.len());
        for statement in &statements {
            let Some(change) = raw_alter_table_set_schema(statement)? else {
                return Ok(None);
            };
            changes.push(change);
        }
        for change in changes {
            self.apply_raw_alter_table_set_schema(change)?;
        }
        Ok(Some(SqlResult::command("ALTER TABLE")))
    }

    pub(crate) fn apply_raw_alter_table_set_schema(
        &mut self,
        change: RawAlterTableSetSchema,
    ) -> Result<()> {
        let Some(schema) = load_schema(self.db_ref(), &change.table)? else {
            if change.if_exists {
                return Ok(());
            }
            return Err(SqlError::InvalidCollection(change.table));
        };
        // Moving a relation is a change to it, and PostgreSQL requires
        // ownership. Ungated, any role could relocate another tenant's table.
        self.require_table_ownership(&change.table, "set its schema")?;
        self.db_ref()
            .require_no_concurrent_sql_index_owner(&change.table)?;
        if !is_known_schema(self.db_ref(), &change.schema_name)?
            && load_namespace(self.db_ref(), &change.schema_name)?.is_none()
        {
            return Err(SqlError::InvalidSql(format!(
                "schema \"{}\" does not exist",
                change.schema_name
            )));
        }
        // Moving an object into a schema creates it there.
        self.require_schema_create_privilege(&change.schema_name)?;
        if schema.schema_name == change.schema_name {
            return Ok(());
        }
        // Updating only schema_name leaves the physical namespace encoding and
        // dependent relation bindings at the old name. Do not publish a catalog
        // move that ordinary qualified SELECT/INSERT cannot actually resolve.
        Err(SqlError::Unsupported(
            "ALTER TABLE SET SCHEMA requires an atomic physical relation and dependency move"
                .into(),
        ))
    }

    pub(crate) fn execute_raw_create_partition_table(
        &mut self,
        sql: &str,
    ) -> Result<Option<SqlResult>> {
        let statements = split_sql_statements(sql);
        if statements.is_empty() {
            return Ok(None);
        }
        let mut partitions = Vec::with_capacity(statements.len());
        for statement in &statements {
            let Some(partition) = raw_create_partition_table(statement)? else {
                return Ok(None);
            };
            partitions.push(partition);
        }
        for partition in partitions {
            if self.has_catalog_only_partition_indexes(&partition.parent_table)? {
                self.with_statement_transaction(|session| {
                    session.apply_raw_create_partition_table(partition)
                })?;
            } else {
                self.apply_raw_create_partition_table(partition)?;
            }
        }
        Ok(Some(SqlResult::command("CREATE TABLE")))
    }

    pub(crate) fn execute_raw_create_table_like(&mut self, sql: &str) -> Result<Option<SqlResult>> {
        let statements = split_sql_statements(sql);
        if statements.is_empty() {
            return Ok(None);
        }
        let mut definitions = Vec::with_capacity(statements.len());
        for statement in &statements {
            let Some(definition) = raw_create_table_like(statement)? else {
                return Ok(None);
            };
            definitions.push(definition);
        }
        for definition in definitions {
            self.apply_raw_create_table_like(definition)?;
        }
        Ok(Some(SqlResult::command("CREATE TABLE")))
    }

    pub(crate) fn apply_raw_create_table_like(
        &mut self,
        definition: RawCreateTableLike,
    ) -> Result<()> {
        self.require_schema_create_privilege(&definition.schema_name)?;
        if !matches!(
            definition.schema_name.as_str(),
            "public" | "pg_catalog" | "information_schema"
        ) {
            self.create_session_namespace_if_missing(
                NamespaceSchema {
                    dropped: false,
                    name: definition.schema_name.clone(),
                    owner: current_user_from_gucs(&self.session_gucs),
                },
                true,
            )?;
        }

        let relation_exists = (!oracle::is_oracle_database(self.db_ref())?
            && relation_namespace_occupied(
                self.db_ref(),
                &definition.schema_name,
                &definition.table,
            )?)
            || load_schema(self.db_ref(), &definition.table)?.is_some()
            || load_sequence(self.db_ref(), &definition.table)?.is_some()
            || load_view(self.db_ref(), &definition.table)?.is_some()
            || user_collection_names(self.db_ref())
                .iter()
                .any(|name| name.eq_ignore_ascii_case(&definition.table));
        if relation_exists {
            if definition.if_not_exists {
                return Ok(());
            }
            return Err(SqlError::InvalidSql(format!(
                "relation \"{}\" already exists",
                definition.table
            )));
        }

        // The source is found as any relation reference is: through the
        // search_path, temporary schema first.
        let source_name = self
            .resolve_written_relation(&definition.source_parts)
            .unwrap_or_else(|| definition.source_table.clone());
        let source = load_schema(self.db_ref(), &source_name)?
            .ok_or_else(|| SqlError::InvalidCollection(definition.source_table.clone()))?;
        let mut columns = source
            .columns
            .iter()
            .filter(|column| !column.hidden)
            .cloned()
            .collect::<Vec<_>>();
        if !definition.options.include_constraints {
            for column in &mut columns {
                column.primary_key = false;
            }
        }
        if !definition.options.include_defaults {
            for column in &mut columns {
                column.default_sequence = None;
                column.default_value = None;
                column.default_expr = None;
                column.identity = None;
            }
        }

        let primary_key_name = definition
            .options
            .include_constraints
            .then(|| source.primary_key_name.clone())
            .flatten();
        let constraints = if definition.options.include_constraints {
            source.constraints.clone()
        } else {
            Vec::new()
        };
        // LIKE ... INCLUDING CONSTRAINTS clones the source's foreign keys onto
        // the new table, which attaches it to whatever those keys point at.
        // That is FK creation by another route, and it bypassed the REFERENCES
        // gate the declared paths enforce — the same "gate on path A, same
        // effect via path B" shape the gate exists to close.
        self.require_reference_privilege(&definition.table, &constraints)?;
        let indexes = if definition.options.include_indexes {
            source
                .indexes
                .iter()
                .map(|index| {
                    let mut index = index.clone();
                    index.name = copied_like_index_name(
                        &index.name,
                        &definition.source_table,
                        &definition.table,
                    );
                    index.metadata_only = true;
                    index
                })
                .collect()
        } else {
            Vec::new()
        };

        if !columns.iter().any(|column| column.primary_key) {
            columns.push(ColumnSchema {
                comment: None,
                name: SYNTHETIC_PRIMARY_KEY.to_string(),
                pg_type: "text".to_string(),
                user_type: None,
                collation: None,
                type_modifier: None,
                array_ndims: 0,
                compression: None,
                primary_key: true,
                hidden: true,
                nullable: false,
                vector_dim: None,
                default_sequence: None,
                default_value: None,
                default_expr: None,
                generated_expr: None,
                identity: None,
                attributes: Default::default(),
            });
        }

        let row_type_oid =
            table_row_type_oid(namespace_oid(&definition.schema_name), &definition.table);
        let row_array_type_oid =
            table_row_array_type_oid(namespace_oid(&definition.schema_name), &definition.table);
        let schema = TableSchema {
            comment: None,
            name: definition.table,
            schema_name: definition.schema_name,
            row_type_oid: Some(row_type_oid),
            row_array_type_oid: Some(row_array_type_oid),
            columns,
            primary_key_name,
            implicit_primary_key_name: None,
            indexes,
            constraints,
            rls_enabled: source.rls_enabled,
            rls_forced: source.rls_forced,
            referential_checks_disabled: false,
            policies: source.policies,
            owner: Some(current_user_from_gucs(&self.session_gucs)),
            partitioning: definition.partitioning,
            partition_of: None,
            oracle_partitioning: None,
            unlogged: false,
            virtual_generated_columns: Vec::new(),
            inherits: Vec::new(),
            inheritance_children: Vec::new(),
            no_inherit_constraints: Vec::new(),
            temporal_foreign_keys: Vec::new(),
            of_type: None,
        };
        partition::validate_new_key(self.db_ref(), &schema)?;
        if schema.partitioning.is_some() {
            partition::validate_definition(&schema)?;
        }
        self.create_session_collection(&schema.name)?;
        self.save_session_schema(&schema)?;
        Ok(())
    }

    pub(crate) fn apply_raw_create_partition_table(
        &mut self,
        partition: RawCreatePartitionTable,
    ) -> Result<()> {
        self.require_schema_create_privilege(&partition.partition_schema)?;
        if !matches!(
            partition.partition_schema.as_str(),
            "public" | "pg_catalog" | "information_schema"
        ) {
            self.create_session_namespace_if_missing(
                NamespaceSchema {
                    dropped: false,
                    name: partition.partition_schema.clone(),
                    owner: current_user_from_gucs(&self.session_gucs),
                },
                true,
            )?;
        }

        let relation_exists = (!oracle::is_oracle_database(self.db_ref())?
            && relation_namespace_occupied(
                self.db_ref(),
                &partition.partition_schema,
                &partition.partition_table,
            )?)
            || load_schema(self.db_ref(), &partition.partition_table)?.is_some()
            || load_sequence(self.db_ref(), &partition.partition_table)?.is_some()
            || load_view(self.db_ref(), &partition.partition_table)?.is_some()
            || user_collection_names(self.db_ref())
                .iter()
                .any(|name| name.eq_ignore_ascii_case(&partition.partition_table));
        if relation_exists {
            if partition.if_not_exists {
                return Ok(());
            }
            return Err(SqlError::InvalidSql(format!(
                "relation \"{}\" already exists",
                catalog_display_name(&partition.partition_table)
            )));
        }

        // Creating a partition OF someone else's partitioned table extends
        // that table, so it needs the parent's authority.
        self.require_table_ownership(&partition.parent_table, "create a partition of it")?;
        let parent = load_schema(self.db_ref(), &partition.parent_table)?
            .ok_or_else(|| SqlError::InvalidCollection(partition.parent_table.clone()))?;
        if parent.partitioning.is_none() {
            return Err(SqlError::InvalidSql(format!(
                "relation \"{}\" is not a partitioned table",
                partition.parent_table
            )));
        }

        let row_type_oid = table_row_type_oid(
            namespace_oid(&partition.partition_schema),
            &partition.partition_table,
        );
        let row_array_type_oid = table_row_array_type_oid(
            namespace_oid(&partition.partition_schema),
            &partition.partition_table,
        );
        let oracle = oracle::is_oracle_database(self.db_ref())?;
        let parent_primary_columns = primary_key_columns_for_schema(&parent);
        let mut constraints = parent.constraints.clone();
        let primary_key_name = if oracle {
            (!parent.has_hidden_primary_key())
                .then(|| default_primary_key_name(&partition.partition_table))
        } else if parent_primary_columns.is_empty() {
            None
        } else {
            let name = allocate_partition_primary_key_name(
                self.db_ref(),
                &partition.partition_schema,
                &partition.partition_table,
                &constraints,
            )?;
            let parent_primary_name = parent.primary_key_constraint_name();
            for constraint in &mut constraints {
                if let ConstraintSchema::Unique {
                    name: key, columns, ..
                }
                | ConstraintSchema::UniqueWithNullPolicy {
                    name: key, columns, ..
                } = constraint
                {
                    if *key == parent_primary_name && *columns == parent_primary_columns {
                        *key = name.clone();
                    }
                }
            }
            Some(name)
        };
        let child = TableSchema {
            comment: None,
            name: partition.partition_table,
            schema_name: partition.partition_schema,
            row_type_oid: Some(row_type_oid),
            row_array_type_oid: Some(row_array_type_oid),
            columns: parent.columns.clone(),
            primary_key_name,
            implicit_primary_key_name: None,
            indexes: Vec::new(),
            constraints,
            rls_enabled: false,
            rls_forced: false,
            referential_checks_disabled: false,
            policies: Vec::new(),
            owner: Some(current_user_from_gucs(&self.session_gucs)),
            partitioning: partition.partitioning,
            partition_of: Some(PartitionOfSchema {
                primary_index_attached: !oracle && !parent_primary_columns.is_empty(),
                parent_table: partition.parent_table,
                parent_schema: if parent.schema_name.is_empty() {
                    partition.parent_schema
                } else {
                    parent.schema_name.clone()
                },
                bound: partition.bound,
                execution_version: None,
            }),
            oracle_partitioning: None,
            unlogged: false,
            virtual_generated_columns: Vec::new(),
            inherits: Vec::new(),
            inheritance_children: Vec::new(),
            no_inherit_constraints: Vec::new(),
            temporal_foreign_keys: Vec::new(),
            of_type: None,
        };
        partition::validate_new_key(self.db_ref(), &child)?;
        partition::validate_definition(&child)?;
        partition::validate_attachment(self.db_ref(), self.read_tx(), &parent, &child, true)?;
        self.validate_partition_trigger_attachment(&child, &parent)?;
        self.create_session_collection(&child.name)?;
        self.save_partition_schema_and_triggers(&child, Some(&parent))?;
        self.inherit_partition_indexes(&child.name, &parent)?;
        Ok(())
    }

    pub(crate) fn execute_raw_partition_ddl(&mut self, sql: &str) -> Result<Option<SqlResult>> {
        let statements = split_sql_statements(sql);
        if statements.is_empty() {
            return Ok(None);
        }
        enum Action {
            Table(RawAlterTablePartition),
            AttachIndex(ObjectName, ObjectName),
        }
        let mut tag = None;
        let mut actions = Vec::new();
        for statement in &statements {
            if let Some(action) = raw_alter_table_partition_action(statement)? {
                tag = Some("ALTER TABLE");
                actions.push(Action::Table(action));
                continue;
            }
            if let Some((parent, child)) = raw_alter_index_partition_action(statement)? {
                tag = Some("ALTER INDEX");
                if !oracle::is_oracle_database(self.db_ref())? {
                    actions.push(Action::AttachIndex(parent, child));
                }
                continue;
            }
            let Some(command_tag) = raw_partition_ddl_command_tag(statement)? else {
                return Ok(None);
            };
            tag = Some(command_tag);
        }
        for action in actions {
            match action {
                Action::Table(action) => {
                    let inherits_catalog_indexes = match &action {
                        RawAlterTablePartition::Attach { parent_table, .. } => {
                            self.has_catalog_only_partition_indexes(parent_table)?
                        }
                        _ => false,
                    };
                    if inherits_catalog_indexes {
                        self.with_statement_transaction(|session| {
                            session.apply_raw_alter_table_partition(action)
                        })?;
                    } else {
                        self.apply_raw_alter_table_partition(action)?;
                    }
                }
                Action::AttachIndex(parent, child) => {
                    self.execute_attach_partition_index(&parent, &child)?
                }
            }
        }
        Ok(Some(SqlResult::command(tag.unwrap_or("ALTER TABLE"))))
    }

    pub(crate) fn apply_raw_alter_table_partition(
        &mut self,
        action: RawAlterTablePartition,
    ) -> Result<()> {
        match action {
            RawAlterTablePartition::Attach {
                parent_table,
                parent_schema,
                partition_table,
                partition_schema,
                bound,
            } => {
                // Both relations change: the parent gains a partition and the
                // attached table becomes part of it. Ownership of both is
                // required, as in PostgreSQL.
                self.require_table_ownership(&parent_table, "attach a partition to it")?;
                self.require_table_ownership(&partition_table, "attach it as a partition")?;
                self.db_ref()
                    .require_no_concurrent_sql_index_owner(&parent_table)?;
                self.db_ref()
                    .require_no_concurrent_sql_index_owner(&partition_table)?;
                let parent = load_schema(self.db_ref(), &parent_table)?
                    .ok_or_else(|| SqlError::InvalidCollection(parent_table.clone()))?;
                if parent.partitioning.is_none() {
                    return Err(SqlError::InvalidSql(format!(
                        "relation \"{}\" is not a partitioned table",
                        parent_table
                    )));
                }
                let mut partition = load_schema(self.db_ref(), &partition_table)?
                    .ok_or_else(|| SqlError::InvalidCollection(partition_table.clone()))?;
                if partition.partition_of.is_some() {
                    return Err(SqlError::InvalidSql(
                        "relation is already a partition".into(),
                    ));
                }
                if partition.schema_name != partition_schema {
                    return Err(SqlError::InvalidSql(
                        "partition namespace does not match relation".into(),
                    ));
                }
                partition.partition_of = Some(PartitionOfSchema {
                    primary_index_attached: false,
                    parent_table,
                    parent_schema: if parent.schema_name.is_empty() {
                        parent_schema
                    } else {
                        parent.schema_name.clone()
                    },
                    bound,
                    execution_version: None,
                });
                partition::validate_attachment(
                    self.db_ref(),
                    self.read_tx(),
                    &parent,
                    &partition,
                    false,
                )?;
                // The partition takes on the parent's foreign keys (validated
                // above), so writes that name it directly are checked too.
                for constraint in &parent.constraints {
                    if let ConstraintSchema::ForeignKey { name, .. } = constraint {
                        if !partition
                            .constraints
                            .iter()
                            .any(|existing| constraint_name(existing) == name)
                        {
                            partition.constraints.push(constraint.clone());
                        }
                    }
                }
                self.save_partition_schema_and_triggers(&partition, Some(&parent))?;
                self.inherit_partition_indexes(&partition.name, &parent)?;
            }
            RawAlterTablePartition::Detach {
                parent_table,
                parent_schema,
                partition_table,
            } => {
                self.require_table_ownership(&parent_table, "detach a partition from it")?;
                self.require_table_ownership(&partition_table, "detach it")?;
                let mut partition = load_schema(self.db_ref(), &partition_table)?
                    .ok_or_else(|| SqlError::InvalidCollection(partition_table.clone()))?;
                if !partition.partition_of.as_ref().is_some_and(|link| {
                    link.parent_table == parent_table && link.parent_schema == parent_schema
                }) {
                    return Err(SqlError::InvalidSql(
                        "relation is not a partition of this parent".into(),
                    ));
                }
                self.detach_temporal_foreign_keys(&mut partition)?;
                partition.partition_of = None;
                // Its indexes stay, detached from the parent's indexes.
                for index in &mut partition.indexes {
                    index.partition_parent = None;
                }
                self.save_partition_schema_and_triggers(&partition, None)?;
            }
        }
        Ok(())
    }

    pub(crate) fn execute_raw_exclusion_constraint_ddl(
        &mut self,
        sql: &str,
    ) -> Result<Option<SqlResult>> {
        let statements = split_sql_statements(sql);
        if statements.is_empty() {
            return Ok(None);
        }
        if let [statement] = statements.as_slice() {
            if let Some(ddl) = crate::persistence_ddl::parse_persistence_ddl(statement)? {
                return self.execute_persistence_ddl(ddl).map(Some);
            }
            if let Some((create, table, constraints)) =
                raw_create_table_exclusion_constraints(statement)?
            {
                return self
                    .execute_create_table_with_exclusions(&create, &table, constraints)
                    .map(Some);
            }
        }
        let mut parsed = Vec::new();
        for statement in &statements {
            let Some((table, constraint)) = raw_alter_table_exclusion_constraint(statement)? else {
                return Ok(None);
            };
            parsed.push((table, constraint));
        }
        for (table, constraint) in parsed {
            self.require_table_ownership(&table, "ALTER TABLE")?;
            self.db_ref()
                .require_no_concurrent_sql_index_owner(&table)?;
            let mut schema = load_schema(self.db_ref(), &table)?
                .ok_or_else(|| SqlError::InvalidCollection(table.clone()))?;
            validate_constraint_columns(self.db_ref(), &table, &schema, &constraint)?;
            let name = constraint_name(&constraint);
            if schema
                .constraints
                .iter()
                .any(|candidate| constraint_name(candidate) == name)
            {
                return Err(SqlError::duplicate_constraint(&table, name));
            }
            validate_existing_constraint(self.db_ref(), &table, &schema, &constraint)?;
            schema.constraints.push(constraint);
            self.save_session_schema(&schema)?;
        }
        Ok(Some(SqlResult::command("ALTER TABLE")))
    }

    /// UNLOGGED tables and VIRTUAL generated columns: the statement runs in
    /// the parser-accepted form, then the table records what was declared.
    fn execute_persistence_ddl(
        &mut self,
        ddl: crate::persistence_ddl::PersistenceDdl,
    ) -> Result<SqlResult> {
        use crate::persistence_ddl::PersistenceDdl;
        match ddl {
            PersistenceDdl::Inherit {
                mut table,
                if_exists,
                parents,
            } => {
                crate::search_path::bind_raw_relation(self.db_ref(), &mut table);
                let table = relation_name(&table)?;
                let mut result = SqlResult::command("ALTER TABLE");
                for (mut parent, inherit) in parents {
                    crate::search_path::bind_raw_relation(self.db_ref(), &mut parent);
                    let parent = relation_name(&parent)?;
                    result = self.alter_table_inheritance(&table, if_exists, &parent, inherit)?;
                }
                Ok(result)
            }
            PersistenceDdl::SetPersistence {
                table,
                if_exists,
                unlogged,
            } => {
                let resolved = resolve_session_relation_name(self.db_ref(), &table)?;
                let Some(mut schema) = load_schema(self.db_ref(), &resolved)? else {
                    if if_exists {
                        return Ok(SqlResult::command("ALTER TABLE"));
                    }
                    return Err(SqlError::InvalidCollection(table));
                };
                self.require_table_ownership(&resolved, "ALTER TABLE")?;
                self.db_ref()
                    .require_no_concurrent_sql_index_owner(&resolved)?;
                if schema.unlogged != unlogged {
                    schema.unlogged = unlogged;
                    self.save_session_schema(&schema)?;
                }
                Ok(SqlResult::command("ALTER TABLE"))
            }
            PersistenceDdl::Rewritten {
                sql,
                table,
                create,
                if_not_exists,
                unlogged,
                virtual_columns,
                no_inherit_checks,
                no_inherit_not_null,
            } => {
                // A raw CREATE can become parseable only after the rewrite.
                // Its target and parent names must bind through the same
                // path as ordinary CREATE TABLE statements.
                let rebound = match (create, crate::search_path::active_path()) {
                    (true, Some(path)) => {
                        crate::search_path::bind_create_table_text(self.db_ref(), &sql, &path)?
                    }
                    _ => None,
                };
                let (sql, table) = rebound.unwrap_or((sql, table));
                let before = load_schema(
                    self.db_ref(),
                    &resolve_session_relation_name_if_exists(self.db_ref(), &table),
                )?;
                // CREATE TABLE IF NOT EXISTS, or ADD COLUMN IF NOT EXISTS,
                // that finds the object declares nothing.
                let existed = match &before {
                    Some(_) if create => true,
                    Some(schema) => {
                        if_not_exists
                            && virtual_columns
                                .iter()
                                .any(|column| schema.column(column).is_some())
                    }
                    None => false,
                };
                let result = {
                    let _scope = create.then(|| {
                        crate::persistence_ddl::CreateTableRewriteScope::enter(
                            &table,
                            crate::persistence_ddl::CreateTableRewriteFlags {
                                no_inherit_not_null: no_inherit_not_null.clone(),
                                virtual_columns: virtual_columns.clone(),
                            },
                        )
                    });
                    self.execute_inner(&sql)?
                };
                if existed {
                    return Ok(result);
                }
                let resolved = resolve_session_relation_name(self.db_ref(), &table)?;
                let mut schema = load_schema(self.db_ref(), &resolved)?
                    .ok_or_else(|| SqlError::InvalidCollection(resolved.clone()))?;
                schema.unlogged |= unlogged;
                for column in virtual_columns {
                    if !schema.virtual_generated_columns.contains(&column) {
                        schema.virtual_generated_columns.push(column);
                    }
                }
                for column in no_inherit_not_null {
                    let name = not_null_constraint_name(&schema.name, &column);
                    if !schema.no_inherit_constraints.contains(&name) {
                        schema.no_inherit_constraints.push(name);
                    }
                }
                for expression in no_inherit_checks {
                    let expected = crate::sql_text::sql_text(&parse_check_expression(&expression)?);
                    for constraint in &schema.constraints {
                        if let ConstraintSchema::Check {
                            name,
                            expression: stored,
                            ..
                        } = constraint
                        {
                            if *stored == expected && !schema.no_inherit_constraints.contains(name)
                            {
                                schema.no_inherit_constraints.push(name.clone());
                            }
                        }
                    }
                }
                self.save_session_schema(&schema)?;
                Ok(result)
            }
        }
    }

    /// `CREATE TABLE` with `EXCLUDE` table constraints: the table is created
    /// from the remaining definition and the constraints are added to it in
    /// the same statement; if adding one fails the table is dropped again.
    fn execute_create_table_with_exclusions(
        &mut self,
        create: &str,
        table: &str,
        constraints: Vec<String>,
    ) -> Result<SqlResult> {
        let result = self.execute_inner(create)?;
        let resolved = resolve_session_relation_name(self.db_ref(), table)?;
        let added = (|| -> Result<()> {
            for constraint in constraints {
                let alter = format!("ALTER TABLE {table} ADD {constraint}");
                let Some((_, constraint)) = raw_alter_table_exclusion_constraint(&alter)? else {
                    return Err(SqlError::InvalidSql(format!(
                        "invalid exclusion constraint {constraint}"
                    )));
                };
                let mut schema = load_schema(self.db_ref(), &resolved)?
                    .ok_or_else(|| SqlError::InvalidCollection(resolved.clone()))?;
                validate_constraint_columns(self.db_ref(), &resolved, &schema, &constraint)?;
                let name = constraint_name(&constraint);
                if schema
                    .constraints
                    .iter()
                    .any(|candidate| constraint_name(candidate) == name)
                {
                    return Err(SqlError::duplicate_constraint(&resolved, name));
                }
                schema.constraints.push(constraint);
                self.save_session_schema(&schema)?;
            }
            Ok(())
        })();
        if let Err(error) = added {
            if self.tx.is_none() {
                let _ = self.execute_inner(&format!("DROP TABLE {table}"));
            }
            return Err(error);
        }
        Ok(result)
    }

    pub(crate) fn apply_search_path_setting(&mut self, values: &[Expr]) -> Result<()> {
        if let [value] = values {
            if is_setting_default(value) {
                return self.apply_setting_default("search_path".into());
            }
        }
        if values.is_empty() {
            return Err(SqlError::InvalidSql(
                "SET search_path expects at least one schema".to_string(),
            ));
        }
        // Oracle's preview consumes a path string whose literals may already
        // include the identifier quotes used for its namespace lookup.
        let oracle_path = oracle::is_oracle_database(self.db_ref())?;
        let path = values
            .iter()
            .map(|value| {
                let name = match value {
                    Expr::Identifier(ident) if !oracle_path && ident.quote_style.is_none() => {
                        ident.value.to_ascii_lowercase()
                    }
                    _ => eval_setting_value(value)?.to_cell(),
                };
                Ok(if oracle_path {
                    name
                } else {
                    pg_quote_ident(&name)
                })
            })
            .collect::<Result<Vec<_>>>()?
            .join(", ");
        Arc::make_mut(&mut self.session_gucs).insert("search_path".to_string(), path);
        Ok(())
    }

    pub(crate) fn apply_setting(&mut self, name: &ObjectName, value: &Expr) -> Result<()> {
        let setting = object_name(name)?.to_ascii_lowercase();
        if is_setting_default(value) {
            return self.apply_setting_default(setting);
        }
        let value = eval_setting_value(value)?;
        self.apply_setting_value(setting, value)
    }

    pub(crate) fn apply_setting_value(&mut self, setting: String, value: SqlValue) -> Result<()> {
        self.require_local_transaction_setting_control(&setting)?;
        if setting == "server_encoding" {
            return Err(SqlError::data_exception_public(
                "55P02",
                "parameter \"server_encoding\" cannot be changed",
                None,
            ));
        }
        if setting == super::read_only::SETTING {
            return Err(SqlError::Unsupported(
                "transaction access mode must be changed with SET TRANSACTION".into(),
            ));
        }
        if setting == "bicdb.sql_profile" {
            return Err(SqlError::Unsupported(
                "bicdb.sql_profile is fixed at database open and connection startup".to_string(),
            ));
        }
        if setting == POSTGRES_VERSION_BANNER_GUC {
            return Err(protected_security_setting_error(&setting));
        }
        if is_protected_security_setting(&setting)
            && !self.postgres_compatibility_security_gucs_enabled()
        {
            return Err(protected_security_setting_error(&setting));
        }
        match setting.as_str() {
            "transaction_isolation"
                if !oracle::preview_routine_language_enabled(self.db_ref())? =>
            {
                let value = value.to_cell();
                let level = super::transaction_defaults::transaction_isolation_level(&value)
                    .ok_or_else(|| {
                        SqlError::invalid_parameter_value(format!(
                            "invalid value for parameter transaction_isolation: {value}"
                        ))
                    })?;
                self.apply_transaction_modes(&[TransactionMode::IsolationLevel(level)])
            }
            "transaction_deferrable"
                if !oracle::preview_routine_language_enabled(self.db_ref())? =>
            {
                let enabled =
                    crate::eval::parse_pg_bool_text(&value.to_cell()).ok_or_else(|| {
                        SqlError::invalid_parameter_value(
                            "transaction_deferrable requires a boolean",
                        )
                    })?;
                self.apply_transaction_deferrability(enabled)
            }
            "default_transaction_isolation" => {
                let value = super::transaction_defaults::validate_default_isolation(
                    &value.to_cell(),
                    oracle::preview_routine_language_enabled(self.db_ref())?,
                )?;
                Arc::make_mut(&mut self.session_gucs).insert(setting, value.into());
                Ok(())
            }
            "bicdb.max_lag" => {
                let duration = value.to_cell();
                if bicdb_core::query_budget::parse_duration(&duration).is_none() {
                    return Err(SqlError::InvalidSql(
                        "bicdb.max_lag must be a nonnegative duration, e.g. '2s'".into(),
                    ));
                }
                Arc::make_mut(&mut self.session_gucs).insert(setting, duration);
                Ok(())
            }
            "bicdb.vector_search" => {
                let SqlValue::String(mode) = value else {
                    return Err(SqlError::InvalidSql(
                        "bicdb.vector_search expects 'exact' or 'ann'".to_string(),
                    ));
                };
                self.settings.vector_search = match mode.to_ascii_lowercase().as_str() {
                    "exact" => VectorSearchMode::Exact,
                    "ann" => VectorSearchMode::Ann,
                    other => {
                        return Err(SqlError::InvalidSql(format!(
                            "unsupported bicdb.vector_search value '{other}'; expected exact or ann"
                        )));
                    }
                };
                Ok(())
            }
            "bicdb.ef_search" => {
                let value = match value {
                    SqlValue::Int(value) => value,
                    SqlValue::String(value) => value.parse::<i64>().map_err(|_| {
                        SqlError::InvalidSql(
                            "bicdb.ef_search expects a positive integer".to_string(),
                        )
                    })?,
                    _ => {
                        return Err(SqlError::InvalidSql(
                            "bicdb.ef_search expects a positive integer".to_string(),
                        ));
                    }
                };
                if value <= 0 {
                    return Err(SqlError::InvalidSql(
                        "bicdb.ef_search expects a positive integer".to_string(),
                    ));
                }
                self.settings.ef_search = value as usize;
                Ok(())
            }
            "application_name" => {
                let name = value.to_cell();
                if name.as_bytes().contains(&0) {
                    return Err(SqlError::InvalidSql(
                        "SET application_name does not allow NUL bytes".to_string(),
                    ));
                }
                Arc::make_mut(&mut self.session_gucs)
                    .insert(setting, postgres_application_name(&name));
                Ok(())
            }
            // Opt-in commit-time delta repair for increment-shaped updates
            // (see core RepairPlan); also enabled globally by the
            // BICDB_UPDATE_REPAIR env var.
            "bicdb.update_repair" => {
                Arc::make_mut(&mut self.session_gucs).insert(setting, value.to_cell());
                Ok(())
            }
            "client_encoding" => {
                let encoding = value.to_cell();
                if encoding.eq_ignore_ascii_case("utf8")
                    || encoding.eq_ignore_ascii_case("utf-8")
                    || encoding.eq_ignore_ascii_case("unicode")
                {
                    Arc::make_mut(&mut self.session_gucs)
                        .insert("client_encoding".to_string(), "UTF8".to_string());
                    Ok(())
                } else {
                    Err(SqlError::Unsupported(format!(
                        "SET client_encoding supports only UTF8, got {encoding}"
                    )))
                }
            }
            "client_min_messages" => {
                let level = value.to_cell().to_ascii_lowercase();
                match level.as_str() {
                    "debug" | "debug1" | "debug2" | "debug3" | "debug4" | "debug5" | "log"
                    | "info" | "notice" | "warning" | "error" | "fatal" | "panic" => {
                        Arc::make_mut(&mut self.session_gucs)
                            .insert("client_min_messages".to_string(), level);
                        Ok(())
                    }
                    other => Err(SqlError::Unsupported(format!(
                        "SET client_min_messages got unsupported value {other}"
                    ))),
                }
            }
            "datestyle" => {
                let style = merge_datestyle_setting(
                    self.session_gucs.get("datestyle").map(String::as_str),
                    &value.to_cell(),
                )?;
                Arc::make_mut(&mut self.session_gucs).insert("datestyle".to_string(), style);
                Ok(())
            }
            "default_table_access_method" => {
                let method = value.to_cell();
                if method.trim().is_empty() {
                    return Err(SqlError::InvalidSql(
                        "SET default_table_access_method expects a value".to_string(),
                    ));
                }
                Arc::make_mut(&mut self.session_gucs).insert(setting, method);
                Ok(())
            }
            "default_tablespace" => {
                Arc::make_mut(&mut self.session_gucs).insert(setting, value.to_cell());
                Ok(())
            }
            "restrict_nonsystem_relation_kind" => {
                Arc::make_mut(&mut self.session_gucs).insert(setting, value.to_cell());
                Ok(())
            }
            "search_path" => {
                Arc::make_mut(&mut self.session_gucs).insert(setting, value.to_cell());
                Ok(())
            }
            "extra_float_digits" => {
                let text = value.to_cell();
                // An integer setting also takes a number it rounds.
                let digits = text
                    .trim()
                    .parse::<i64>()
                    .ok()
                    .or_else(|| {
                        text.trim()
                            .parse::<f64>()
                            .ok()
                            .filter(|value| value.is_finite())
                            .map(|value| value.round() as i64)
                    })
                    .ok_or_else(|| {
                        SqlError::invalid_parameter_value(format!(
                            "invalid value for parameter \"extra_float_digits\": \"{text}\""
                        ))
                    })?;
                if !(-15..=3).contains(&digits) {
                    return Err(SqlError::invalid_parameter_value(format!(
                        "{digits} is outside the valid range for parameter \"extra_float_digits\" (-15 .. 3)"
                    )));
                }
                Arc::make_mut(&mut self.session_gucs)
                    .insert("extra_float_digits".to_string(), digits.to_string());
                crate::set_extra_float_digits(digits as i32);
                Ok(())
            }
            "bytea_output" => {
                let output = value.to_cell().to_ascii_lowercase();
                if !matches!(output.as_str(), "hex" | "escape") {
                    return Err(SqlError::invalid_parameter_value(format!(
                        "invalid value for parameter bytea_output: {output}"
                    )));
                }
                Arc::make_mut(&mut self.session_gucs).insert("bytea_output".to_string(), output);
                Ok(())
            }
            "default_text_search_config" => {
                let name = value.to_cell();
                let catalog =
                    crate::fts::authored::Catalog::load(self.db_ref(), &self.session_gucs)?;
                let authored = match catalog.resolve(&name)? {
                    Some(crate::fts::authored::Configuration::Authored(config)) => {
                        Some(config.qualified_name())
                    }
                    _ => None,
                };
                if authored.is_none() && !crate::fts::is_text_search_config(&name) {
                    return Err(SqlError::invalid_parameter_value(format!(
                        "invalid value for parameter \"default_text_search_config\": \"{name}\""
                    )));
                }
                let name = authored.unwrap_or_else(|| {
                    if name.contains('.') {
                        name.to_ascii_lowercase()
                    } else {
                        format!("pg_catalog.{}", name.to_ascii_lowercase())
                    }
                });
                crate::set_default_text_search_config(&name);
                Arc::make_mut(&mut self.session_gucs)
                    .insert("default_text_search_config".to_string(), name);
                Ok(())
            }
            "escape_string_warning" => {
                let enabled = value.to_cell().to_ascii_lowercase();
                let setting = match enabled.as_str() {
                    "on" | "true" | "yes" | "1" => "on",
                    "off" | "false" | "no" | "0" => "off",
                    _ => {
                        return Err(SqlError::invalid_parameter_value(
                            "parameter \"escape_string_warning\" requires a Boolean value",
                        ))
                    }
                };
                Arc::make_mut(&mut self.session_gucs)
                    .insert("escape_string_warning".to_string(), setting.to_string());
                Ok(())
            }
            "standard_conforming_strings" => {
                let enabled = value.to_cell().to_ascii_lowercase();
                let setting =
                    match enabled.as_str() {
                        "on" | "true" | "yes" | "1" => "on",
                        "off" | "false" | "no" | "0" => "off",
                        _ => return Err(SqlError::invalid_parameter_value(
                            "parameter \"standard_conforming_strings\" requires a Boolean value",
                        )),
                    };
                Arc::make_mut(&mut self.session_gucs).insert(
                    "standard_conforming_strings".to_string(),
                    setting.to_string(),
                );
                Ok(())
            }
            "intervalstyle" => {
                let style = value.to_cell().to_ascii_lowercase();
                match style.as_str() {
                    "postgres" | "postgres_verbose" | "sql_standard" | "iso_8601" => {
                        Arc::make_mut(&mut self.session_gucs)
                            .insert("intervalstyle".to_string(), style);
                        Ok(())
                    }
                    other => Err(SqlError::Unsupported(format!(
                        "SET intervalstyle got unsupported value {other}"
                    ))),
                }
            }
            "check_function_bodies" => {
                let enabled = normalize_bool_setting(&setting, &value.to_cell())?;
                Arc::make_mut(&mut self.session_gucs).insert(setting, enabled);
                Ok(())
            }
            "xmlbinary" => {
                let mode = value.to_cell().to_ascii_lowercase();
                if !matches!(mode.as_str(), "base64" | "hex") {
                    return Err(SqlError::invalid_parameter_value(format!(
                        "invalid value for parameter \"xmlbinary\": \"{mode}\""
                    )));
                }
                Arc::make_mut(&mut self.session_gucs).insert(setting, mode);
                Ok(())
            }
            "xmloption" => {
                let written = value.to_cell();
                let option = written.to_ascii_lowercase();
                if !matches!(option.as_str(), "content" | "document") {
                    return Err(SqlError::coded(
                        "22023",
                        format!("invalid value for parameter \"xmloption\": \"{written}\""),
                        None,
                        Some("Available values: content, document.".to_owned()),
                    ));
                }
                Arc::make_mut(&mut self.session_gucs).insert(setting, option);
                Ok(())
            }
            name if crate::timeout_guc::is_timeout(name) => {
                let timeout = crate::timeout_guc::normalize(name, &value.to_cell())?;
                Arc::make_mut(&mut self.session_gucs).insert(setting, timeout);
                Ok(())
            }
            "jit" | "row_security" | "synchronize_seqscans" => {
                let enabled = normalize_bool_setting(&setting, &value.to_cell())?;
                Arc::make_mut(&mut self.session_gucs).insert(setting, enabled);
                Ok(())
            }
            "timezone" => self.apply_timezone_value(value),
            other if super::planner_gucs::is_planner_guc(other) => {
                let normalized =
                    super::planner_gucs::normalize_planner_guc(other, &value.to_cell())?
                        .expect("planner setting checked");
                Arc::make_mut(&mut self.session_gucs).insert(setting, normalized);
                Ok(())
            }
            "max_stack_depth" => {
                if !self.current_user_is_superuser()? {
                    return Err(SqlError::BicDb(BicDbError::Authorization(
                        "permission denied to set parameter \"max_stack_depth\"".to_string(),
                    )));
                }
                let kb = crate::max_stack_depth::parse_setting(&value.to_cell())?;
                Arc::make_mut(&mut self.session_gucs).insert(setting, kb.to_string());
                Ok(())
            }
            "role" => self.apply_set_role(&value.to_cell()),
            "max_prepared_transactions" => Err(restart_only_setting(&setting)),
            "session_authorization" => self.apply_set_session_authorization(Some(&value.to_cell())),
            // Reserved identity plumbing; forging either would allow RLS or
            // SET SESSION AUTHORIZATION privilege escalation.
            INITIAL_SESSION_AUTHORIZATION_GUC
            | RLS_CHECK_AS_GUC
            | SESSION_CLIENT_ADDRESS_GUC
            | SESSION_CLIENT_HOST_GUC => Err(SqlError::BicDb(BicDbError::Authorization(format!(
                "parameter \"{setting}\" cannot be changed"
            )))),
            // Custom (dotted) GUCs are settable like in PostgreSQL; they are
            // the primary identity vehicle for GUC-driven RLS policies.
            other if other.contains('.') => {
                Arc::make_mut(&mut self.session_gucs).insert(setting, value.to_cell());
                Ok(())
            }
            other => Err(SqlError::Unsupported(format!(
                "SET {other} is not supported"
            ))),
        }
    }

    pub(crate) fn apply_timezone_setting(&mut self, value: &Expr) -> Result<()> {
        // Both DEFAULT and LOCAL denote the reset value in SET TIME ZONE.
        if is_setting_default(value)
            || matches!(value, Expr::Identifier(ident)
                if ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("local"))
        {
            return self.apply_setting_default("timezone".into());
        }
        let value = eval_setting_value(value)?;
        self.apply_timezone_value(value)
    }

    pub(crate) fn apply_timezone_value(&mut self, value: SqlValue) -> Result<()> {
        let mut timezone = value.to_cell();
        // A numeric setting is hours east of UTC (ISO sign), named as
        // PostgreSQL names it: `<+05>-05`.
        if let Ok(hours) = timezone.trim().parse::<f64>() {
            if hours.is_finite() && hours.abs() <= 15.0 + 59.0 / 60.0 {
                let seconds = (hours * 3600.0).round() as i64;
                let magnitude = seconds.abs();
                let mut text = format!("{:02}", magnitude / 3600);
                if magnitude % 3600 != 0 {
                    text.push_str(&format!(":{:02}", magnitude % 3600 / 60));
                }
                let (east, west) = if seconds > 0 { ('+', '-') } else { ('-', '+') };
                timezone = format!("<{east}{text}>{west}{text}");
            }
        }
        let normalized = if oracle::is_oracle_database(self.db_ref())? {
            validate_timezone_name(&timezone).then(|| timezone.clone())
        } else {
            crate::datestyle_output::normalize_timezone_setting(&timezone)
        }
        .ok_or_else(|| {
            SqlError::invalid_parameter_value(format!(
                "invalid value for parameter \"TimeZone\": \"{timezone}\""
            ))
        })?;
        Arc::make_mut(&mut self.session_gucs).insert("timezone".to_string(), normalized);
        Ok(())
    }

    pub(crate) fn execute_statement(&mut self, statement: &Statement) -> Result<SqlResult> {
        self.ensure_read_only_statement(statement)?;
        recycle_bin::ensure_replica_catalog_statement_ready(self.db_ref(), statement)?;
        crate::citext::guard_heap_statement(self.db_ref(), statement)?;
        let citext_bound = crate::citext::bind_statement(
            self.db_ref(),
            statement,
            &current_user_from_gucs(&self.session_gucs),
        )?;
        let _citext = crate::citext::ScalarScope::enter(citext_bound.is_some());
        let statement = citext_bound.as_deref().unwrap_or(statement);
        let operator_casts = if let Statement::Query(query) = statement {
            crate::operator_type_calls::bind_query(&self.sql_engine(), query)?.map(Statement::Query)
        } else {
            None
        };
        let statement = operator_casts.as_ref().unwrap_or(statement);
        // User-defined operators bind to their functions before execution.
        let bound = match crate::pg_operators::operators_to_bind(self.db_ref(), statement)? {
            Some(operators) => crate::pg_operators::bind_statement_operators(
                &self.sql_engine(),
                &self.session_gucs,
                &operators,
                statement,
            )?
            .map(Box::new),
            None => None,
        };
        let statement = bound.as_deref().unwrap_or(statement);
        // Named, defaulted and variadic user-function calls bind to their
        // positional form before execution.
        let calls_bound =
            crate::routine_calls::bind_statement_calls(self.db_ref(), statement)?.map(Box::new);
        let statement = calls_bound.as_deref().unwrap_or(statement);
        // User-defined casts convert explicit casts, implicit function
        // arguments and INSERT assignments.
        let casts_bound =
            crate::user_casts::bind_statement_casts(&self.sql_engine(), statement)?.map(Box::new);
        let statement = casts_bound.as_deref().unwrap_or(statement);
        // Element/field assignment targets bind to whole-column forms; the
        // rebound statement is boxed so this recursive frame stays small.
        let assignments_bound =
            crate::parse_compat_postfix::bind_assignment_targets(self.db_ref(), statement)?;
        let statement = assignments_bound.as_deref().unwrap_or(statement);
        // Set-returning functions of a select list that the executors do not
        // expand themselves run from the FROM clause (ProjectSet semantics).
        let srf_bound =
            crate::srf_projection::bind_statement_set_returning_calls(self.db_ref(), statement)?
                .map(Box::new);
        let statement = srf_bound.as_deref().unwrap_or(statement);
        if let Some(result) = self.apply_instead_rule(statement)? {
            return Ok(result);
        }
        if matches!(statement, Statement::Merge(_)) {
            return self
                .with_statement_transaction(|session| session.execute_statement_inner(statement));
        }
        if matches!(
            statement,
            Statement::DropFunction(_)
                | Statement::DropProcedure { .. }
                | Statement::CreateOperator(_)
                | Statement::AlterOperator(_)
                | Statement::DropOperator(_)
        ) {
            // Routine deletion records DDL undo. Keep all names in one DROP
            // atomic when a later lookup, owner check or dependency fails.
            return self
                .with_statement_transaction(|session| session.execute_statement_inner(statement));
        }
        if matches!(
            statement,
            Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_)
        ) {
            if let Some(rewritten) = rewrite_dml_call_forms(statement) {
                return self.execute_statement(&rewritten);
            }
        }
        if matches!(
            statement,
            Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_)
        ) && (self.tx.is_some()
            // A shared session cannot write outside a transaction: run the
            // statement in one, so its row locks wait on the shared path and
            // the caller commits it, instead of escalating to exclusive access.
            || !self.exclusive
            // Primary arbitration needs a transaction even on the exclusive
            // autocommit fallback, so its nonparking row reservation runs
            // before the legacy direct-write path can wait on another owner.
            || matches!(statement, Statement::Insert(insert)
                if matches!(insert.on.as_ref(), Some(OnInsert::OnConflict(conflict))
                    if matches!(conflict.action, OnConflictAction::DoUpdate(_))))
            || self.mutation_needs_atomic_effects(statement)?)
        {
            return self
                .with_statement_transaction(|session| session.execute_statement_inner(statement));
        }
        self.execute_statement_inner(statement)
    }

    fn execute_statement_inner(&mut self, statement: &Statement) -> Result<SqlResult> {
        let _collations = crate::collations::ActiveCollations::install(self.db_ref())?;
        crate::collations::reject_unsupported_nondeterministic(statement)?;
        match statement {
            Statement::Query(query) => match self.execute_select_into(query)? {
                Some(result) => Ok(result),
                None => self.execute_query(query),
            },
            Statement::CreateCollation(create) => self.execute_create_collation(create),
            Statement::AlterCollation(alter) => self.execute_alter_collation(alter),
            Statement::Drop {
                object_type: ObjectType::Collation,
                if_exists,
                names,
                cascade,
                ..
            } => self.execute_drop_collation(*if_exists, names, *cascade),
            Statement::ShowVariable { variable } => self.sql_engine().execute_show(variable),
            Statement::CreateTable(create_table) => self.execute_create_table(create_table),
            Statement::CreateView(create_view) => self.execute_create_view(create_view),
            Statement::CreateSequence {
                temporary,
                if_not_exists,
                name,
                data_type,
                sequence_options,
                owned_by,
            } => self.execute_create_sequence(
                *temporary,
                *if_not_exists,
                name,
                data_type.as_ref(),
                sequence_options,
                owned_by.as_ref(),
            ),
            Statement::CreateDomain(create_domain) => self.execute_create_domain(create_domain),
            Statement::CreateType {
                name,
                representation,
            } => self.execute_create_type(name, representation.as_ref()),
            Statement::AlterType(alter_type) => self.execute_alter_type(alter_type),
            Statement::Lock(lock) => self.execute_lock(lock),
            Statement::CreateSchema {
                schema_name,
                if_not_exists,
                ..
            } => self.execute_create_schema(schema_name, *if_not_exists),
            Statement::CreateExtension(create_extension) => {
                self.execute_create_extension(create_extension)
            }
            // A DROP EXTENSION inside a statement batch: the extension
            // catalog command parser owns its semantics.
            Statement::DropExtension(_) => self
                .execute_raw_extension_catalog(&statement.to_string())?
                .ok_or_else(|| {
                    SqlError::Unsupported(format!("unsupported SQL statement {statement}"))
                }),
            Statement::Drop {
                object_type,
                if_exists,
                names,
                cascade,
                purge,
                ..
            } => self.execute_drop(*object_type, *if_exists, names, *cascade, *purge),
            Statement::AlterTable(alter_table) => self.execute_alter_table(alter_table),
            Statement::CreateIndex(create_index) => self.execute_create_index(create_index),
            Statement::CreateFunction(create_function) => {
                self.execute_create_function(create_function)
            }
            Statement::AlterFunction(alter_function) => self.execute_alter_function(alter_function),
            Statement::CreateProcedure {
                or_alter,
                name,
                params,
                language,
                body,
            } => self.execute_create_procedure(
                *or_alter,
                name,
                params.as_ref(),
                language.as_ref(),
                body,
            ),
            Statement::CreateTrigger(create_trigger) => self.execute_create_trigger(create_trigger),
            Statement::Comment { .. } => Ok(SqlResult::command("COMMENT")),
            Statement::CreateRole(create_role) => self.execute_create_role(create_role),
            Statement::AlterRole { name, operation } => self.execute_alter_role(name, operation),
            Statement::DropFunction(drop_function) => self.execute_drop_function(drop_function),
            Statement::CreateOperator(create) => self.execute_create_operator(create),
            Statement::AlterOperator(alter) => self.execute_alter_operator(alter),
            Statement::DropOperator(drop) => self.execute_drop_operator(drop),
            Statement::DropProcedure {
                if_exists,
                proc_desc,
                ..
            } => self.execute_drop_procedure(*if_exists, proc_desc),
            Statement::DropTrigger(drop_trigger) => self.execute_drop_trigger(drop_trigger),
            Statement::Call(function) => self.execute_call(function),
            Statement::Insert(insert) => self
                .execute_insert(insert)
                .map(|result| with_returning_command_tag(result, "INSERT 0")),
            Statement::Merge(merge) => self.execute_merge(merge),
            Statement::Update(update) => self
                .execute_update(update)
                .map(|result| with_returning_command_tag(result, "UPDATE")),
            Statement::Delete(delete) => self
                .execute_delete(delete)
                .map(|result| with_returning_command_tag(result, "DELETE")),
            Statement::Truncate(truncate) => self.execute_truncate(truncate),
            Statement::Analyze(analyze) => self.execute_analyze(analyze.table_name.as_ref()),
            Statement::Discard { object_type } => {
                if matches!(object_type, DiscardObject::ALL) {
                    self.discard_all()?;
                }
                if matches!(object_type, DiscardObject::SEQUENCES) {
                    *self.sequence_values.borrow_mut() = SequenceSessionValues::default();
                }
                if matches!(object_type, DiscardObject::ALL | DiscardObject::TEMP) {
                    self.discard_session_temp_objects()?;
                }
                Ok(SqlResult::command(match object_type {
                    DiscardObject::ALL => "DISCARD ALL",
                    DiscardObject::PLANS => "DISCARD PLANS",
                    DiscardObject::SEQUENCES => "DISCARD SEQUENCES",
                    DiscardObject::TEMP => "DISCARD TEMP",
                }))
            }
            Statement::Grant(grant) => self.execute_grant(grant),
            Statement::Revoke(revoke) => self.execute_revoke(revoke),
            Statement::CreatePolicy(create_policy) => self.execute_create_policy(create_policy),
            Statement::AlterPolicy(alter_policy) => self.execute_alter_policy(alter_policy),
            Statement::DropPolicy(drop_policy) => self.execute_drop_policy(drop_policy),
            Statement::Explain { .. } => self.execute_explain_statement(statement),
            other => Err(SqlError::Unsupported(format!(
                "unsupported SQL statement {other}"
            ))),
        }
    }

    pub(crate) fn execute_analyze(&mut self, table_name: Option<&ObjectName>) -> Result<SqlResult> {
        if let Some(table_name) = table_name {
            let collection = relation_name(table_name)?;
            // ANALYZE samples real column values into pg_stats, so running it
            // is a read of the table's contents. Ungated, it turned the
            // statistics catalog into an on-demand exfiltration primitive:
            // analyze someone else's table, then read their values back out.
            self.require_maintain_privilege(&collection, "analyze it")?;
            self.analyze_collection_with_type_statistics(&collection)?;
        } else {
            self.analyze_all_permitted_with_type_statistics()?;
        }
        Ok(SqlResult::command("ANALYZE"))
    }

    /// A bare `ANALYZE` follows PostgreSQL: a superuser analyzes every table;
    /// anyone else analyzes the tables they own and the rest are skipped
    /// (PostgreSQL warns "skipping ... only table or database owner can
    /// analyze it"). Refusing the whole statement instead broke every client
    /// that ends a load with a plain ANALYZE as the schema's owning role —
    /// HammerDB's TPC-C schema build among them — while gaining nothing: the
    /// per-table gate below is what keeps foreign statistics out of pg_stats.
    pub(crate) fn analyze_all_permitted_with_type_statistics(&mut self) -> Result<()> {
        if self.current_user_is_superuser()? {
            return self.analyze_all_with_type_statistics();
        }
        let owned = list_schemas(self.db_ref())?
            .into_iter()
            .map(|schema| schema.name)
            .filter(|table| self.require_maintain_privilege(table, "analyze it").is_ok())
            .collect::<Vec<_>>();
        for collection in owned {
            self.analyze_collection_with_type_statistics(&collection)?;
        }
        Ok(())
    }

    /// PostgreSQL 17's MAINTAIN rule (ANALYZE, REFRESH MATERIALIZED VIEW,
    /// ...): the owner, a role granted MAINTAIN, or a pg_maintain member.
    /// Statistics stay behind pg_stats' own SELECT filter, so this never
    /// discloses sampled values to a role that cannot read the table.
    pub(crate) fn require_maintain_privilege(&self, table: &str, action: &str) -> Result<()> {
        match self.require_table_ownership(table, action) {
            Ok(()) => Ok(()),
            Err(error) => {
                let role = current_user_from_gucs(&self.session_gucs);
                if role_has_table_privilege(self.db_ref(), &role, table, "MAINTAIN")? {
                    Ok(())
                } else {
                    Err(error)
                }
            }
        }
    }

    pub(crate) fn analyze_collection_with_type_statistics(
        &mut self,
        collection: &str,
    ) -> Result<()> {
        self.db_mut()?.analyze_collection(collection)?;
        self.enrich_statistics_from_sample(collection)
    }

    pub(crate) fn analyze_all_with_type_statistics(&mut self) -> Result<()> {
        self.db_mut()?.analyze()?;
        let collections = list_schemas(self.db_ref())?
            .into_iter()
            .map(|schema| schema.name)
            .collect::<Vec<_>>();
        for collection in collections {
            self.enrich_statistics_from_sample(&collection)?;
        }
        Ok(())
    }

    /// One bounded sample of the table (see `analyze_sample_limit`) feeds the
    /// typed, range and network enrichment passes. Each pass used to scan and
    /// materialize the whole table on its own, which is what took the TPC-C
    /// seed loader past 50 GB inside HammerDB's closing ANALYZE.
    fn enrich_statistics_from_sample(&mut self, collection: &str) -> Result<()> {
        let Some(schema) = load_schema(self.db_ref(), collection)? else {
            return Ok(());
        };
        if self.db_ref().table_statistics(collection).is_none() {
            return Ok(());
        }
        let (records, total_rows) = self
            .db_ref()
            .sample_collection(collection, analyze_sample_limit())?;
        self.enrich_typed_statistics(collection, &schema, &records, total_rows)?;
        self.enrich_range_statistics(collection, &schema, &records)?;
        self.enrich_network_statistics(collection, &schema, &records)
    }

    pub(crate) fn enrich_typed_statistics(
        &mut self,
        collection: &str,
        schema: &TableSchema,
        records: &[Record],
        total_rows: usize,
    ) -> Result<()> {
        let Some(mut table_stats) = self.db_ref().table_statistics(collection).cloned() else {
            return Ok(());
        };
        let sample_rows = records.len();

        for column in schema.columns.iter().filter(|column| !column.hidden) {
            let field = IndexField::MetadataPath(vec![column.name.clone()]);
            let Some(column_stats) = table_stats.columns.values_mut().find(|stats| {
                index_field_matches(&stats.field, &field)
                    || (column.primary_key && stats.field == IndexField::Id)
            }) else {
                continue;
            };
            let mut null_count = 0usize;
            let mut width_bytes = 0usize;
            let mut frequencies = BTreeMap::<String, (String, usize)>::new();
            let mut ordered = Vec::<(String, String)>::new();
            for record in records {
                let value = record_column_value(record, schema, &column.name);
                if matches!(value, SqlValue::Null) {
                    null_count += 1;
                    continue;
                }
                let label = column_typed_index_label(column, &value)?;
                let display = value.to_cell();
                width_bytes = width_bytes.saturating_add(display.len());
                ordered.push((label.clone(), display.clone()));
                let frequency = frequencies.entry(label).or_insert((display, 0));
                frequency.1 += 1;
            }
            ordered.sort_by(|left, right| left.0.cmp(&right.0));
            let mut common = frequencies
                .iter()
                .map(|(label, (value, count))| (label.clone(), value.clone(), *count))
                .collect::<Vec<_>>();
            common.sort_by(|left, right| right.2.cmp(&left.2).then_with(|| left.0.cmp(&right.0)));
            common.truncate(100);
            // The sample's absolute counts are read by the planner as row
            // estimates for the whole table; scale them (no-op when the
            // sample is the table).
            for entry in &mut common {
                entry.2 = scale_sample_count(entry.2, sample_rows, total_rows);
            }
            let non_null = ordered.len();
            column_stats.null_count = scale_sample_count(null_count, sample_rows, total_rows);
            column_stats.distinct_count = estimate_distinct_from_sample(
                frequencies.len(),
                frequencies
                    .values()
                    .filter(|(_, count)| *count == 1)
                    .count(),
                sample_rows,
                total_rows,
            );
            if column.user_type.is_some() || uses_typed_storage(&column.pg_type) {
                column_stats.min = ordered
                    .first()
                    .map(|(label, _)| IndexValue::String(label.clone()));
                column_stats.max = ordered
                    .last()
                    .map(|(label, _)| IndexValue::String(label.clone()));
                column_stats.most_common = common
                    .iter()
                    .map(|(label, _, count)| ValueFrequency {
                        value: IndexValue::String(label.clone()),
                        count: *count,
                    })
                    .collect();
            }
            let histogram = histogram_quantiles(ordered, 100);
            column_stats.typed = Some(TypedColumnStatistics {
                pg_type: column.pg_type.clone(),
                avg_width: if non_null == 0 {
                    0
                } else {
                    width_bytes / non_null
                },
                most_common: common
                    .into_iter()
                    .map(|(_, value, count)| TypedValueFrequency { value, count })
                    .collect(),
                histogram_keys: histogram.iter().map(|(label, _)| label.clone()).collect(),
                histogram_values: histogram.into_iter().map(|(_, value)| value).collect(),
            });
        }
        self.db_mut()?.replace_table_statistics(table_stats)?;
        Ok(())
    }

    pub(crate) fn enrich_range_statistics(
        &mut self,
        collection: &str,
        schema: &TableSchema,
        records: &[Record],
    ) -> Result<()> {
        let range_columns = schema
            .columns
            .iter()
            .filter(|column| {
                is_builtin_range_type(&column.pg_type)
                    || is_builtin_multirange_type(&column.pg_type)
            })
            .collect::<Vec<_>>();
        if range_columns.is_empty() {
            return Ok(());
        }
        let Some(mut table_stats) = self.db_ref().table_statistics(collection).cloned() else {
            return Ok(());
        };

        for column in range_columns {
            let mut samples = Vec::new();
            let mut bounds = Vec::new();
            let mut lengths = Vec::new();
            let mut empty_count = 0usize;
            for record in records {
                let value = record_column_value(record, schema, &column.name);
                if matches!(value, SqlValue::Null) {
                    continue;
                }
                let Some(parsed) = parse_pg_canonical_special(&column.pg_type, &value.to_cell())
                    .map_err(|error| SqlError::InvalidSql(error.to_string()))?
                else {
                    continue;
                };
                match parsed {
                    PgCanonicalValue::Range(range) => {
                        if range.empty {
                            empty_count += 1;
                        }
                        if let Some(length) = range_statistics_length(&range)? {
                            lengths.push(length);
                        }
                        bounds.push(range.to_postgres_text());
                        samples.push(range.to_postgres_text());
                    }
                    PgCanonicalValue::Multirange(ranges) => {
                        if ranges.is_empty() {
                            empty_count += 1;
                        }
                        let mut total = SqlValue::String("0".to_string());
                        let mut finite = true;
                        for range in &ranges {
                            let Some(length) = range_statistics_length(range)? else {
                                finite = false;
                                break;
                            };
                            total = eval_pg_numeric_arithmetic(
                                total,
                                &BinaryOperator::Plus,
                                SqlValue::String(length),
                            )?;
                        }
                        if finite && !ranges.is_empty() {
                            lengths.push(total.to_cell());
                        }
                        if let (Some(first), Some(last)) = (ranges.first(), ranges.last()) {
                            bounds.push(
                                PgRange {
                                    subtype: first.subtype.clone(),
                                    empty: false,
                                    lower: first.lower.clone(),
                                    upper: last.upper.clone(),
                                }
                                .to_postgres_text(),
                            );
                        }
                        samples.push(format_pg_multirange(&ranges));
                    }
                    _ => continue,
                }
            }
            samples.sort_by(|left, right| {
                column_typed_compare(
                    column,
                    &SqlValue::String(left.clone()),
                    &SqlValue::String(right.clone()),
                )
                .unwrap_or(Ordering::Equal)
            });
            let bounds_type =
                pg_range_statistics_bounds_type(&column.pg_type).unwrap_or(column.pg_type.as_str());
            bounds.sort_by(|left, right| {
                pg_typed_compare(
                    bounds_type,
                    &SqlValue::String(left.clone()),
                    &SqlValue::String(right.clone()),
                )
                .unwrap_or(Ordering::Equal)
            });
            lengths.sort_by(|left, right| {
                pg_typed_compare(
                    "numeric",
                    &SqlValue::String(left.clone()),
                    &SqlValue::String(right.clone()),
                )
                .unwrap_or(Ordering::Equal)
            });
            let sample_count = samples.len();
            let range = RangeStatistics {
                pg_type: column.pg_type.clone(),
                sample_count,
                empty_count,
                samples: histogram_quantiles(samples, 100),
                bounds_histogram: histogram_quantiles(bounds, 100),
                length_histogram: histogram_quantiles(lengths, 100),
            };
            if let Some(column_stats) = table_stats.columns.values_mut().find(|stats| {
                index_field_matches(
                    &stats.field,
                    &IndexField::MetadataPath(vec![column.name.clone()]),
                )
            }) {
                column_stats.range = Some(range);
            }
        }
        self.db_mut()?.replace_table_statistics(table_stats)?;
        Ok(())
    }

    pub(crate) fn enrich_network_statistics(
        &mut self,
        collection: &str,
        schema: &TableSchema,
        records: &[Record],
    ) -> Result<()> {
        let network_columns = schema
            .columns
            .iter()
            .filter(|column| matches!(column.pg_type.as_str(), "inet" | "cidr"))
            .collect::<Vec<_>>();
        if network_columns.is_empty() {
            return Ok(());
        }
        let Some(mut table_stats) = self.db_ref().table_statistics(collection).cloned() else {
            return Ok(());
        };

        for column in network_columns {
            let mut samples = Vec::new();
            for record in records {
                let value = record_column_value(record, schema, &column.name);
                if matches!(value, SqlValue::Null) {
                    continue;
                }
                let Some(PgCanonicalValue::Network(network)) =
                    parse_pg_canonical_special(&column.pg_type, &value.to_cell())
                        .map_err(|error| SqlError::InvalidSql(error.to_string()))?
                else {
                    continue;
                };
                samples.push(network.to_postgres_text());
            }
            samples.sort_by(|left, right| {
                column_typed_compare(
                    column,
                    &SqlValue::String(left.clone()),
                    &SqlValue::String(right.clone()),
                )
                .unwrap_or(Ordering::Equal)
            });
            let sample_count = samples.len();
            let network = NetworkStatistics {
                pg_type: column.pg_type.clone(),
                sample_count,
                samples: histogram_quantiles(samples, 100),
            };
            if let Some(column_stats) = table_stats.columns.values_mut().find(|stats| {
                index_field_matches(
                    &stats.field,
                    &IndexField::MetadataPath(vec![column.name.clone()]),
                )
            }) {
                column_stats.network = Some(network);
            }
        }
        self.db_mut()?.replace_table_statistics(table_stats)?;
        Ok(())
    }

    pub(crate) fn execute_create_schema(
        &mut self,
        schema_name: &SchemaName,
        if_not_exists: bool,
    ) -> Result<SqlResult> {
        let name = schema_name_value(schema_name)?;
        self.require_database_create_privilege()?;
        let owner = match schema_name {
            SchemaName::Simple(_) => current_user_from_gucs(&self.session_gucs),
            SchemaName::NamedAuthorization(_, owner) | SchemaName::UnnamedAuthorization(owner) => {
                let owner = normalize_role_name(&ident_value(owner));
                ensure_known_role(&list_roles(self.db_ref())?, &owner)?;
                self.require_settable_new_owner(&owner, &format!("schema {name}"))?;
                owner
            }
        };
        if if_not_exists && load_namespace(self.db_ref(), &name)?.is_some() {
            crate::statement_context::report_notice(
                None,
                "42P06",
                format!("schema \"{name}\" already exists, skipping"),
            );
        }
        self.create_session_namespace_if_missing(
            NamespaceSchema {
                name,
                owner,
                dropped: false,
            },
            if_not_exists,
        )?;
        Ok(SqlResult::command("CREATE SCHEMA"))
    }

    pub(crate) fn execute_raw_alter_schema_owner(
        &mut self,
        sql: &str,
    ) -> Result<Option<SqlResult>> {
        let Some((name, owner)) = parse_raw_alter_schema_owner(sql)? else {
            return Ok(None);
        };
        ensure_known_role(&list_roles(self.db_ref())?, &owner)?;
        let previous = load_namespace(self.db_ref(), &name)?;
        let current_owner = previous
            .as_ref()
            .map(|namespace| namespace.owner.clone())
            .unwrap_or_else(current_role_name);
        let object = format!("schema {name}");
        self.require_object_ownership(&current_owner, &object, "change its owner")?;
        self.require_settable_new_owner(&owner, &object)?;
        save_namespace(
            self.db_mut()?,
            NamespaceSchema {
                dropped: false,
                name: name.clone(),
                owner,
            },
        )?;
        if self.tx.is_some() {
            match previous {
                Some(namespace) => self.ddl_undo.push(DdlUndo::RestoreNamespace { namespace }),
                None => self
                    .ddl_undo
                    .push(DdlUndo::DeleteNamespace { namespace: name }),
            }
        }
        Ok(Some(SqlResult::command("ALTER SCHEMA")))
    }

    pub(crate) fn execute_raw_pg_dump_range_type(
        &mut self,
        sql: &str,
    ) -> Result<Option<SqlResult>> {
        let Some(normalized) = normalize_pg_dump_range_zero_options(sql)? else {
            return Ok(None);
        };
        let statements = parse_statements(&normalized)?;
        let [statement] = statements.as_slice() else {
            return Err(SqlError::InvalidSql(
                "CREATE TYPE AS RANGE must contain one statement".to_string(),
            ));
        };
        Ok(Some(self.execute_statement(statement)?))
    }

    pub(crate) fn execute_raw_alter_view_owner(&mut self, sql: &str) -> Result<Option<SqlResult>> {
        let Some((name, owner)) = parse_raw_alter_view_owner(sql)? else {
            return Ok(None);
        };
        self.alter_view_owner(&name, owner).map(Some)
    }

    /// `ALTER VIEW name OWNER TO`, also reached through `ALTER TABLE`, which
    /// PostgreSQL accepts for views.
    pub(crate) fn alter_view_owner(&mut self, name: &str, owner: String) -> Result<SqlResult> {
        let name = name.to_string();
        ensure_known_role(&list_roles(self.db_ref())?, &owner)?;
        let mut view = load_view(self.db_ref(), &name)?
            .ok_or_else(|| SqlError::InvalidCollection(name.clone()))?;
        let current_owner = view.owner.clone().unwrap_or_else(current_role_name);
        self.require_object_ownership(&current_owner, &format!("view {name}"), "change its owner")?;
        // Views execute with DEFINER semantics (`materialize_view_with_selection`
        // runs the body as the view owner), so handing one to a role the caller
        // does not hold is a read-privilege escalation: the caller keeps SELECT
        // on the view and the view keeps the new owner's access to the source
        // tables. Only a role you could `SET ROLE` to may receive it.
        self.require_settable_new_owner(&owner, &format!("view {name}"))?;
        view.owner = Some(owner);
        self.save_session_view(&view)?;
        Ok(SqlResult::command("ALTER VIEW"))
    }

    pub(crate) fn execute_create_extension(
        &mut self,
        create_extension: &CreateExtension,
    ) -> Result<SqlResult> {
        let name = ident_value(&create_extension.name);
        let default_schema = if matches!(
            name.as_str(),
            crate::citext::NAME | crate::foreign_data::POSTGRES_FDW
        ) {
            crate::search_path::current_schema_names(false)
                .into_iter()
                .find(|schema| {
                    name != crate::foreign_data::POSTGRES_FDW
                        || !crate::search_path::is_temp_schema(schema)
                })
                .unwrap_or_default()
        } else {
            "public".to_string()
        };
        let extension = ExtensionSchema {
            name,
            schema: create_extension
                .schema
                .as_ref()
                .map(ident_value)
                .unwrap_or(default_schema),
            version: create_extension.version.as_ref().map(ident_value),
            citext_type: None,
        };
        self.create_postgres_extension(extension, create_extension.if_not_exists)
    }

    fn create_postgres_extension(
        &mut self,
        extension: ExtensionSchema,
        if_not_exists: bool,
    ) -> Result<SqlResult> {
        if extension.name == crate::citext::NAME {
            return self.create_citext_extension(extension, if_not_exists);
        }
        if extension.name == crate::foreign_data::POSTGRES_FDW {
            return self.create_postgres_fdw(extension, if_not_exists);
        }
        self.require_extension_creation_authority(&extension.name)?;
        reject_postgis_extension(&extension.name)?;
        let (name, schema) = (extension.name.clone(), extension.schema.clone());
        save_extension_if_missing(self.db_mut()?, extension, if_not_exists)?;
        self.install_extension_objects(&name, &schema)?;
        Ok(SqlResult::command("CREATE EXTENSION"))
    }

    pub(crate) fn execute_raw_create_extension(&mut self, sql: &str) -> Result<Option<SqlResult>> {
        let Some((extension, if_not_exists)) = parse_raw_create_extension(sql)? else {
            return Ok(None);
        };
        self.create_postgres_extension(extension, if_not_exists)
            .map(Some)
    }

    pub(crate) fn execute_raw_extension_catalog(&mut self, sql: &str) -> Result<Option<SqlResult>> {
        let Some(ddl) = parse_extension_catalog_ddl(sql)? else {
            return Ok(None);
        };
        if let ExtensionCatalogDdl::DropExtension { name, cascade, .. } = &ddl {
            if name == crate::foreign_data::POSTGRES_FDW && self.drop_postgres_fdw(*cascade)? {
                return Ok(Some(SqlResult::command("DROP EXTENSION")));
            }
        }
        // The whole extension/app-hosting surface — install, activate,
        // upgrade, drop, plus RESOURCE / EVENT SUBSCRIPTION / WEBSITE — loads
        // and runs executable WASM that registers HTTP routes, database-event
        // handlers and queue consumers. It was reachable by any authenticated
        // role. PostgreSQL requires superuser for CREATE EXTENSION.
        self.require_superuser_for_admin_operation("manage extensions")?;
        let command = match ddl {
            ExtensionCatalogDdl::Install {
                name,
                module_sha256,
                manifest,
                if_not_exists,
            } => {
                reject_postgis_extension(&name)?;
                if name.eq_ignore_ascii_case(crate::foreign_data::POSTGRES_FDW)
                    && load_extension(self.db_ref(), &name)?.is_none()
                {
                    return Err(SqlError::Unsupported(
                        "postgres_fdw is reserved for the built-in catalog extension".into(),
                    ));
                }
                let legacy = list_extensions(self.db_ref())?
                    .into_iter()
                    .find(|extension| extension.name.eq_ignore_ascii_case(&name));
                if legacy.is_some() && load_extension(self.db_ref(), &name)?.is_none() {
                    return Err(SqlError::InvalidSql(format!(
                        "extension \"{name}\" already exists without an executable package"
                    )));
                }
                let installation = ExtensionInstallation {
                    manifest,
                    module_sha256,
                    state: ExtensionState::Staged,
                    installed_at_ms: unix_now_ms(),
                    activation: None,
                    last_error: None,
                };
                let created =
                    install_extension(self.db_mut()?, installation.clone(), if_not_exists)?;
                if created {
                    let legacy_created = legacy.is_none();
                    if legacy_created {
                        if let Err(error) = save_extension_if_missing(
                            self.db_mut()?,
                            ExtensionSchema {
                                name: name.clone(),
                                schema: "public".to_string(),
                                version: Some(installation.manifest.identity.version.clone()),
                                citext_type: None,
                            },
                            false,
                        ) {
                            let _ = delete_extension(self.db_mut()?, &name, true);
                            return Err(error);
                        }
                    }
                    if self.tx.is_some() {
                        if legacy_created {
                            self.ddl_undo
                                .push(DdlUndo::DeleteLegacyExtension { name: name.clone() });
                        }
                        self.ddl_undo
                            .push(DdlUndo::DeleteExtensionInstallation { name });
                    }
                }
                "CREATE EXTENSION"
            }
            ExtensionCatalogDdl::ActivateSingleNode { name } => {
                let previous = activate_extension_single_node(self.db_mut()?, &name)?;
                if self.tx.is_some() {
                    for installation in previous {
                        self.ddl_undo
                            .push(DdlUndo::RestoreExtensionInstallation { installation });
                    }
                }
                "ALTER EXTENSION"
            }
            ExtensionCatalogDdl::UpgradeSingleNode {
                name,
                module_sha256,
                manifest,
            } => {
                let previous_legacy = list_extensions(self.db_ref())?
                    .into_iter()
                    .find(|extension| extension.name.eq_ignore_ascii_case(&name));
                let version = manifest.identity.version.clone();
                let changed =
                    upgrade_extension_single_node(self.db_mut()?, &name, module_sha256, manifest)?;
                self.db_mut()?.insert(
                    EXTENSION_COLLECTION,
                    Record::new(&name).with_metadata(serde_json::to_value(ExtensionSchema {
                        name: name.clone(),
                        schema: "public".to_string(),
                        version: Some(version),
                        citext_type: None,
                    })?),
                )?;
                if self.tx.is_some() {
                    for installation in changed {
                        self.ddl_undo
                            .push(DdlUndo::RestoreExtensionInstallation { installation });
                    }
                    match previous_legacy {
                        Some(extension) => self
                            .ddl_undo
                            .push(DdlUndo::RestoreLegacyExtension { extension }),
                        None => self.ddl_undo.push(DdlUndo::DeleteLegacyExtension { name }),
                    }
                }
                "ALTER EXTENSION"
            }
            ExtensionCatalogDdl::Disable { name, cascade } => {
                let previous = disable_extension(self.db_mut()?, &name, cascade)?;
                if self.tx.is_some() {
                    for installation in previous {
                        self.ddl_undo
                            .push(DdlUndo::RestoreExtensionInstallation { installation });
                    }
                }
                "ALTER EXTENSION"
            }
            ExtensionCatalogDdl::DropExtension {
                name,
                if_exists,
                cascade,
            } => {
                let installation = load_extension(self.db_ref(), &name)?;
                let installations_before = if installation.is_some() && cascade {
                    list_installed_extensions(self.db_ref())?
                } else {
                    Vec::new()
                };
                let legacy = list_extensions(self.db_ref())?
                    .into_iter()
                    .find(|extension| extension.name.eq_ignore_ascii_case(&name));
                if installation.is_none() && legacy.is_none() {
                    if !if_exists {
                        return Err(SqlError::InvalidSql(format!(
                            "extension \"{name}\" does not exist"
                        )));
                    }
                    return Ok(Some(SqlResult::command("DROP EXTENSION")));
                }
                if let Some(member) = legacy.as_ref().and_then(|ext| ext.citext_type.as_ref()) {
                    self.require_object_ownership(&member.owner, "extension citext", "drop it")?;
                    crate::citext::guard_extension_drop(self.db_ref(), member.oid, cascade)?;
                }
                self.remove_extension_objects(&name, cascade)?;
                let resources = if installation.is_some() {
                    list_rest_resources(self.db_ref())?
                        .into_iter()
                        .filter(|resource| resource.extension.eq_ignore_ascii_case(&name))
                        .collect::<Vec<_>>()
                } else {
                    Vec::new()
                };
                let bindings = if installation.is_some() {
                    list_event_bindings(self.db_ref())?
                        .into_iter()
                        .filter(|binding| binding.extension.eq_ignore_ascii_case(&name))
                        .collect::<Vec<_>>()
                } else {
                    Vec::new()
                };
                let websites = if installation.is_some() {
                    list_websites(self.db_ref())?
                        .into_iter()
                        .filter(|website| website.extension.eq_ignore_ascii_case(&name))
                        .collect::<Vec<_>>()
                } else {
                    Vec::new()
                };
                let mut website_releases = Vec::new();
                for website in &websites {
                    website_releases.extend(list_website_releases(self.db_ref(), &website.name)?);
                }
                if installation.is_some() {
                    delete_extension(self.db_mut()?, &name, cascade)?;
                }
                if legacy.is_some() {
                    match self.db_mut()?.delete(EXTENSION_COLLECTION, &name) {
                        Ok(_) | Err(BicDbError::CollectionNotFound(_)) => {}
                        Err(error) => return Err(error.into()),
                    }
                }
                if self.tx.is_some() {
                    for resource in resources {
                        self.ddl_undo
                            .push(DdlUndo::RestoreExtensionResource { resource });
                    }
                    for binding in bindings {
                        self.ddl_undo
                            .push(DdlUndo::RestoreExtensionEventBinding { binding });
                    }
                    for release in website_releases {
                        self.ddl_undo
                            .push(DdlUndo::RestoreExtensionWebsiteRelease { release });
                    }
                    for website in websites {
                        self.ddl_undo
                            .push(DdlUndo::RestoreExtensionWebsite { website });
                    }
                    if let Some(installation) = installation {
                        self.ddl_undo
                            .push(DdlUndo::RestoreExtensionInstallation { installation });
                    }
                    for dependent in installations_before {
                        if !dependent.manifest.identity.name.eq_ignore_ascii_case(&name) {
                            self.ddl_undo.push(DdlUndo::RestoreExtensionInstallation {
                                installation: dependent,
                            });
                        }
                    }
                    if let Some(extension) = legacy {
                        self.ddl_undo
                            .push(DdlUndo::RestoreLegacyExtension { extension });
                    }
                }
                "DROP EXTENSION"
            }
            ExtensionCatalogDdl::CreateResource {
                definition,
                if_not_exists,
            } => {
                let name = definition.name.clone();
                if save_rest_resource(self.db_mut()?, definition, if_not_exists)?
                    && self.tx.is_some()
                {
                    self.ddl_undo
                        .push(DdlUndo::DeleteExtensionResource { name });
                }
                "CREATE RESOURCE"
            }
            ExtensionCatalogDdl::DropResource { name, if_exists } => {
                let previous = load_rest_resource(self.db_ref(), &name)?;
                if !delete_rest_resource(self.db_mut()?, &name)? && !if_exists {
                    return Err(SqlError::InvalidSql(format!(
                        "resource `{name}` does not exist"
                    )));
                }
                if self.tx.is_some() {
                    if let Some(resource) = previous {
                        self.ddl_undo
                            .push(DdlUndo::RestoreExtensionResource { resource });
                    }
                }
                "DROP RESOURCE"
            }
            ExtensionCatalogDdl::CreateEventBinding {
                definition,
                if_not_exists,
            } => {
                let name = definition.name.clone();
                if save_event_binding(self.db_mut()?, definition, if_not_exists)?
                    && self.tx.is_some()
                {
                    self.ddl_undo
                        .push(DdlUndo::DeleteExtensionEventBinding { name });
                }
                "CREATE EVENT SUBSCRIPTION"
            }
            ExtensionCatalogDdl::DropEventBinding { name, if_exists } => {
                let previous = load_event_binding(self.db_ref(), &name)?;
                if !delete_event_binding(self.db_mut()?, &name)? && !if_exists {
                    return Err(SqlError::InvalidSql(format!(
                        "event subscription `{name}` does not exist"
                    )));
                }
                if self.tx.is_some() {
                    if let Some(binding) = previous {
                        self.ddl_undo
                            .push(DdlUndo::RestoreExtensionEventBinding { binding });
                    }
                }
                "DROP EVENT SUBSCRIPTION"
            }
            ExtensionCatalogDdl::CreateWebsite {
                definition,
                if_not_exists,
            } => {
                let name = definition.name.clone();
                if save_website(self.db_mut()?, definition, if_not_exists)? && self.tx.is_some() {
                    self.ddl_undo.push(DdlUndo::DeleteExtensionWebsite { name });
                }
                "CREATE WEBSITE"
            }
            ExtensionCatalogDdl::PublishWebsite { release, activate } => {
                let website = release.website.clone();
                let version = release.version.clone();
                save_website_release(self.db_mut()?, release)?;
                let previous = if activate {
                    match activate_website_version(self.db_mut()?, &website, &version) {
                        Ok(previous) => Some(previous),
                        Err(error) => {
                            let _ = delete_website_release(self.db_mut()?, &website, &version);
                            return Err(error);
                        }
                    }
                } else {
                    None
                };
                if self.tx.is_some() {
                    self.ddl_undo
                        .push(DdlUndo::DeleteExtensionWebsiteRelease { website, version });
                    if let Some(website) = previous {
                        self.ddl_undo
                            .push(DdlUndo::RestoreExtensionWebsite { website });
                    }
                }
                "PUBLISH WEBSITE"
            }
            ExtensionCatalogDdl::ActivateWebsite { name, version } => {
                let previous = activate_website_version(self.db_mut()?, &name, &version)?;
                if self.tx.is_some() {
                    self.ddl_undo
                        .push(DdlUndo::RestoreExtensionWebsite { website: previous });
                }
                "ALTER WEBSITE"
            }
            ExtensionCatalogDdl::RollbackWebsite { name } => {
                let previous = rollback_website(self.db_mut()?, &name)?;
                if self.tx.is_some() {
                    self.ddl_undo
                        .push(DdlUndo::RestoreExtensionWebsite { website: previous });
                }
                "ALTER WEBSITE"
            }
            ExtensionCatalogDdl::DropWebsite {
                name,
                if_exists,
                cascade,
            } => {
                let previous = load_website(self.db_ref(), &name)?;
                let releases = if previous.is_some() {
                    list_website_releases(self.db_ref(), &name)?
                } else {
                    Vec::new()
                };
                if !delete_website(self.db_mut()?, &name, cascade)? && !if_exists {
                    return Err(SqlError::InvalidSql(format!(
                        "website `{name}` does not exist"
                    )));
                }
                if self.tx.is_some() {
                    for release in releases {
                        self.ddl_undo
                            .push(DdlUndo::RestoreExtensionWebsiteRelease { release });
                    }
                    if let Some(website) = previous {
                        self.ddl_undo
                            .push(DdlUndo::RestoreExtensionWebsite { website });
                    }
                }
                "DROP WEBSITE"
            }
        };
        Ok(Some(SqlResult::command(command)))
    }
}

/// A data-modifying statement with RETURNING produces rows but completes with
/// its own command tag (`UPDATE n`, `DELETE n`, `INSERT 0 n`), as in
/// PostgreSQL; without one the wire layer reported `SELECT n`.
fn with_returning_command_tag(mut result: SqlResult, verb: &str) -> SqlResult {
    if result.command_tag.is_none() {
        result.command_tag = Some(format!("{verb} {}", result.rows.len()));
    }
    result
}

fn is_setting_default(expr: &Expr) -> bool {
    matches!(expr, Expr::Identifier(ident)
        if ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("default"))
}
