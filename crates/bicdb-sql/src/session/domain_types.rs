//! Split out of the parent module to keep files digestible; behavior
//! unchanged — a separate `impl` block on the same type.
use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
enum SchemaDrop {
    Ordinary,
    TemporaryContents,
    TemporaryNamespace,
}

struct DependentView {
    name: String,
    materialized: bool,
    source: String,
}

fn view_kind(materialized: bool) -> &'static str {
    if materialized {
        "materialized view"
    } else {
        "view"
    }
}

impl DependentView {
    fn description(&self) -> String {
        format!(
            "{} {}",
            view_kind(self.materialized),
            catalog_display_name(&self.name)
        )
    }

    fn detail(&self) -> String {
        format!("{} depends on {}", self.description(), self.source)
    }
}

pub(super) fn validate_index_columns(index: &CreateIndex, columns: &[ColumnSchema]) -> Result<()> {
    let check = |ident: &Ident| {
        let name = ident_value(ident);
        if columns
            .iter()
            .any(|column| !column.hidden && column.name == name)
            || POSTGRES_SYSTEM_COLUMN_NAMES.contains(&name.as_str())
            || [
                "id",
                "metadata",
                "timestamp",
                "payload",
                "vector",
                "geometry",
            ]
            .contains(&name.as_str())
        {
            Ok(())
        } else {
            Err(SqlError::data_exception_public(
                "42703",
                format!("column \"{name}\" does not exist"),
                None,
            ))
        }
    };
    let expressions = index
        .columns
        .iter()
        .map(|column| &column.column.expr)
        .chain(index.predicate.iter());
    for expression in expressions {
        let result = sqlparser::ast::visit_expressions(expression, |expr| {
            let name = match expr {
                Expr::Identifier(name) => Some(name),
                Expr::CompoundIdentifier(parts) => parts.last(),
                _ => None,
            };
            match name.map(check).transpose() {
                Ok(_) => ControlFlow::Continue(()),
                Err(error) => ControlFlow::Break(error),
            }
        });
        if let ControlFlow::Break(error) = result {
            return Err(error);
        }
    }
    index.include.iter().try_for_each(check)
}

/// Bind the PostgreSQL operator class and preserve the ordinary CREATE INDEX
/// diagnostics for a named class with the wrong access method or input type.
pub(super) fn bind_index_operator_class(
    db: &BicDb,
    access_method: &str,
    pg_type: &str,
    name: Option<&str>,
) -> Result<&'static PgOpclassSpec> {
    if let Some(name) = name {
        if let Some(class) = pg_opclass_named_for_type(db, access_method, pg_type, name)? {
            return Ok(class);
        }
        let bare_name = name.rsplit('.').next().unwrap_or(name);
        if pg_opclass_specs().iter().any(|spec| {
            spec.method_oid == access_method_oid(access_method) && spec.name == bare_name
        }) {
            return Err(SqlError::data_exception(
                "42804",
                format!("operator class \"{name}\" does not accept data type {pg_type}"),
                Some(pg_type.to_string()),
            ));
        }
        return Err(SqlError::undefined_object(format!(
            "operator class \"{name}\" does not exist for access method \"{access_method}\""
        )));
    }
    pg_default_opclass_for_type(db, access_method, pg_type)?.ok_or_else(|| {
        SqlError::undefined_object(format!(
            "data type {pg_type} has no default operator class for access method \"{access_method}\""
        ))
    })
}

impl<'db> SqlSession<'db> {
    pub(crate) fn drop_user_type_definition(
        &mut self,
        user_type: &UserTypeSchema,
        cascade: bool,
        dropped: &mut BTreeSet<(String, String)>,
    ) -> Result<()> {
        let identity = (user_type.schema_name.clone(), user_type.name.clone());
        if dropped.contains(&identity) {
            return Ok(());
        }

        if let UserTypeKind::Multirange {
            range_schema_name,
            range_name,
            ..
        } = &user_type.kind
        {
            let range_identity = (range_schema_name.clone(), range_name.clone());
            if !dropped.contains(&range_identity) {
                if let Some(range) = load_user_type(self.db_ref(), range_schema_name, range_name)? {
                    if !cascade {
                        return Err(SqlError::dependent_objects_still_exist(format!(
                            "cannot drop type {}.{} because type {}.{} requires it",
                            user_type.schema_name, user_type.name, range.schema_name, range.name
                        )));
                    }
                    self.drop_user_type_definition(&range, true, dropped)?;
                    return Ok(());
                }
            }
        }

        let paired_multirange_oid = match &user_type.kind {
            UserTypeKind::Range { multirange_oid, .. } => Some(*multirange_oid),
            _ => None,
        };

        let dependents = list_user_types(self.db_ref())?
            .into_iter()
            .filter(|candidate| {
                Some(candidate.oid) != paired_multirange_oid
                    && user_type_kind_depends_on_oid(&candidate.kind, user_type.oid)
            })
            .collect::<Vec<_>>();
        if let Some(dependent) = dependents.first().filter(|_| !cascade) {
            return Err(SqlError::dependent_objects_still_exist(format!(
                "cannot drop type {}.{} because type {}.{} depends on it",
                user_type.schema_name, user_type.name, dependent.schema_name, dependent.name
            )));
        }
        for dependent in dependents {
            self.drop_user_type_definition(&dependent, true, dropped)?;
        }

        let typed_tables = self.typed_tables_of(user_type)?;
        if let Some(table) = typed_tables.first().filter(|_| !cascade) {
            return Err(SqlError::coded(
                "2BP01",
                format!(
                    "cannot drop type {} because other objects depend on it",
                    user_type.name
                ),
                Some(format!(
                    "table {} depends on type {}",
                    relation_name_for_message(&table.name),
                    user_type.name
                )),
                Some("Use DROP ... CASCADE to drop the dependent objects too.".to_string()),
            ));
        }
        for table in typed_tables {
            crate::statement_context::notice_drop_cascades(&[format!(
                "table {}",
                relation_name_for_message(&table.name)
            )]);
            let target = catalog_display_name(&table.name)
                .split('.')
                .map(super::not_null_constraints::quote)
                .collect::<Vec<_>>()
                .join(".");
            self.execute_inner(&format!("DROP TABLE {target} CASCADE"))?;
        }

        let routines = list_routines(self.db_ref())?
            .into_iter()
            .filter(|routine| routine_depends_on_user_type(routine, user_type))
            .collect::<Vec<_>>();
        if let Some(routine) = routines.first().filter(|_| !cascade) {
            return Err(SqlError::dependent_objects_still_exist(format!(
                "cannot drop type {}.{} because function {} depends on it",
                user_type.schema_name, user_type.name, routine.name
            )));
        }
        for routine in routines {
            self.delete_session_routine(&routine)?;
        }

        let mut columns = Vec::new();
        for schema in list_schemas(self.db_ref())? {
            for column in schema.columns {
                if column
                    .user_type
                    .as_ref()
                    .is_some_and(|column_type| column_type.oid == user_type.oid)
                {
                    columns.push((schema.name.clone(), column.name));
                }
            }
        }
        let type_name = if user_type.schema_name == "public" {
            user_type.name.clone()
        } else {
            format!("{}.{}", user_type.schema_name, user_type.name)
        };
        let column_objects = columns
            .iter()
            .map(|(table, column)| {
                format!("column {column} of table {}", catalog_display_name(table))
            })
            .collect::<Vec<_>>();
        if !columns.is_empty() && !cascade {
            return Err(SqlError::coded(
                "2BP01",
                format!("cannot drop type {type_name} because other objects depend on it"),
                Some(
                    column_objects
                        .iter()
                        .map(|object| format!("{object} depends on type {type_name}"))
                        .collect::<Vec<_>>()
                        .join("\n"),
                ),
                Some("Use DROP ... CASCADE to drop the dependent objects too.".to_string()),
            ));
        }
        if cascade && !columns.is_empty() {
            crate::statement_context::notice_drop_cascades(&column_objects);
        }
        for (table, column) in columns {
            let mut schema = load_schema(self.db_ref(), &table)?
                .ok_or_else(|| SqlError::InvalidCollection(table.clone()))?;
            let dependent_statistics = self.prepare_column_drop(&table, &schema, &column)?;
            alter_table_drop_column(
                self.ddl_rows()?,
                &table,
                &mut schema,
                &column,
                false,
                &dependent_statistics,
            )?;
            self.change_column_privileges(&table, &column, None)?;
        }

        if let UserTypeKind::Range {
            multirange_schema_name,
            multirange_name,
            ..
        } = &user_type.kind
        {
            dropped.insert(identity.clone());
            if let Some(multirange) =
                load_user_type(self.db_ref(), multirange_schema_name, multirange_name)?
            {
                if let Err(error) = self.drop_user_type_definition(&multirange, cascade, dropped) {
                    dropped.remove(&identity);
                    return Err(error);
                }
            }
        }
        let privilege_name = user_type_privilege_name(&user_type.schema_name, &user_type.name);
        for grant in list_privileges(self.db_ref())?
            .into_iter()
            .filter(|grant| {
                grant.object_type == PrivilegeObjectType::Type
                    && grant.object_name == privilege_name
            })
            .collect::<Vec<_>>()
        {
            self.delete_session_privilege(&grant)?;
        }
        self.delete_session_user_type(&user_type.schema_name, &user_type.name)?;
        dropped.insert(identity);
        Ok(())
    }

    pub(crate) fn sync_user_type_columns(
        &mut self,
        user_type: &UserTypeSchema,
        renamed_label: Option<(&str, &str)>,
    ) -> Result<()> {
        let mut validation_type = user_type.clone();
        if let UserTypeKind::Domain { constraints, .. } = &mut validation_type.kind {
            constraints.retain(|constraint| constraint.validated);
        }
        for mut schema in list_schemas(self.db_ref())? {
            let dependent_columns = schema
                .columns
                .iter()
                .enumerate()
                .filter_map(|(index, column)| {
                    column
                        .user_type
                        .as_ref()
                        .filter(|column_type| column_type.oid == user_type.oid)
                        .map(|column_type| (index, column_type.array))
                })
                .collect::<Vec<_>>();
            if dependent_columns.is_empty() {
                continue;
            }
            for record in self.db_ref().scan_collection(&schema.name)? {
                for (index, array) in &dependent_columns {
                    let column = &schema.columns[*index];
                    if column.primary_key {
                        continue;
                    }
                    let mut value = record_column_value(&record, &schema, &column.name);
                    if let Some((from, to)) = renamed_label {
                        rename_enum_label_in_value(&mut value, from, to);
                    }
                    let column_type = validation_type.column_type(*array);
                    cast_value_to_user_type(value, &column_type)?;
                }
            }
            self.capture_table_state_undo(&schema.name, &schema)?;
            for (index, array) in &dependent_columns {
                let column_type = user_type.column_type(*array);
                schema.columns[*index].pg_type = column_type.formatted_name();
                schema.columns[*index].user_type = Some(column_type);
            }
            if let Some((from, to)) = renamed_label {
                for mut record in self.db_ref().scan_collection(&schema.name)? {
                    for (index, _) in &dependent_columns {
                        let column = &schema.columns[*index];
                        if column.primary_key {
                            continue;
                        }
                        let mut value = record_column_value(&record, &schema, &column.name);
                        rename_enum_label_in_value(&mut value, from, to);
                        set_record_column(&mut record, Some(&schema), &column.name, value)?;
                    }
                    self.db_mut()?.insert(&schema.name, record)?;
                }
            }
            save_schema(self.db_mut()?, &schema)?;
        }
        let replacements = BTreeMap::from([(user_type.oid, user_type.clone())]);
        for mut dependent in list_user_types(self.db_ref())? {
            if dependent.oid == user_type.oid {
                continue;
            }
            if replace_user_type_kind_references(&mut dependent.kind, &replacements) {
                self.save_session_user_type(&dependent)?;
                self.sync_user_type_columns(&dependent, None)?;
            }
        }
        Ok(())
    }

    /// A temporary view (`CREATE TEMP VIEW v`, `CREATE VIEW pg_temp.v`, or a
    /// view over a temporary relation, which PostgreSQL makes temporary with
    /// a NOTICE) lives in the session's temporary schema and is dropped with
    /// it. Returns the statement with its name placed there, or `None` for a
    /// permanent view.
    fn temporary_view_target(&mut self, create_view: &CreateView) -> Result<Option<CreateView>> {
        let parts = object_name_parts(&create_view.name);
        let temp_name = self.temp_schema_name();
        let is_temp_schema =
            |schema: &str| schema == "pg_temp" || temp_name.as_deref() == Some(schema);
        let explicit_temp = matches!(parts.as_slice(), [schema, _] if is_temp_schema(schema));
        if parts.len() == 2 && explicit_temp && parts[0] != "pg_temp" && !create_view.temporary {
            // Already placed in this session's temporary schema.
            return Ok(None);
        }
        let mut reads_temp = false;
        let _ = sqlparser::ast::visit_relations(create_view.query.as_ref(), |relation| {
            let relation_parts = object_name_parts(relation);
            if matches!(relation_parts.as_slice(), [schema, _]
                if schema == "pg_temp" || crate::search_path::is_temp_schema(schema))
            {
                reads_temp = true;
                return std::ops::ControlFlow::Break(());
            }
            std::ops::ControlFlow::Continue(())
        });
        if reads_temp && create_view.materialized {
            return Err(SqlError::coded(
                "0A000",
                "materialized views must not use temporary tables or views",
                None,
                None,
            ));
        }
        let explicit_permanent_schema = parts.len() == 2 && !explicit_temp;
        if !(create_view.temporary || explicit_temp || reads_temp) {
            return Ok(None);
        }
        let view = parts.last().cloned().unwrap_or_default();
        if !create_view.temporary && !explicit_temp {
            crate::statement_context::report_notice(
                None,
                "00000",
                format!("view \"{view}\" will be a temporary view"),
            );
        }
        if explicit_permanent_schema {
            return Err(SqlError::coded(
                "42P16",
                "cannot create temporary relation in non-temporary schema",
                None,
                None,
            ));
        }
        let temp_schema = self.temp_schema_for_creation();
        self.ensure_temp_namespace(&temp_schema)?;
        let mut placed = create_view.clone();
        placed.temporary = false;
        placed.name = ObjectName::from(vec![
            Ident::with_quote('"', temp_schema),
            Ident::with_quote('"', view),
        ]);
        Ok(Some(placed))
    }

    /// Creates the session's temporary schema on first use.
    fn ensure_temp_namespace(&mut self, temp_schema: &str) -> Result<()> {
        if load_namespace(self.db_ref(), temp_schema)?.is_none() {
            self.create_session_namespace_if_missing(
                NamespaceSchema {
                    dropped: false,
                    name: temp_schema.to_string(),
                    owner: current_user_from_gucs(&self.session_gucs),
                },
                true,
            )?;
        }
        Ok(())
    }

    pub(crate) fn execute_create_view(&mut self, create_view: &CreateView) -> Result<SqlResult> {
        self.execute_create_view_with_options(create_view, None, true)
    }

    /// `with_data` is false for `CREATE MATERIALIZED VIEW ... WITH NO DATA`.
    pub(crate) fn execute_create_view_with_options(
        &mut self,
        create_view: &CreateView,
        mut check_option: Option<super::updatable_views::CheckOption>,
        with_data: bool,
    ) -> Result<SqlResult> {
        if crate::citext::reads_heap(self.db_ref(), create_view.query.as_ref())? {
            return Err(crate::citext::unsupported_heap_use());
        }
        if let Some(placed) = self.temporary_view_target(create_view)? {
            return self.execute_create_view_with_options(&placed, check_option, with_data);
        }
        if create_view.or_alter {
            return Err(SqlError::Unsupported(
                "CREATE OR ALTER VIEW is not supported".to_string(),
            ));
        }

        if self.column_references_checkable() && !oracle::is_oracle_database(self.db_ref())? {
            for relation in
                super::view_dependencies::relations(&crate::sql_text::sql_text(&create_view.query))?
            {
                let resolved = resolve_session_relation_name_if_exists(self.db_ref(), &relation);
                if load_sequence(self.db_ref(), &resolved)?.is_none() {
                    crate::session::functions_insert::require_dml_target_exists(
                        self.db_ref(),
                        &resolved,
                    )?;
                }
            }
            self.sql_engine()
                .check_statement_column_references(&Statement::Query(create_view.query.clone()))?;
        }

        let requested = relation_name(&create_view.name)?;
        // Replacement preserves a legacy view's key and relation/type OIDs.
        let view = load_view(self.db_ref(), &requested)?
            .map(|view| view.name)
            .unwrap_or(requested);
        require_user_relation_name(&view)?;
        self.require_schema_create_privilege(&relation_schema_name(&create_view.name))?;
        let occupied_other_kind = !oracle::is_oracle_database(self.db_ref())?
            && load_view(self.db_ref(), &view)?.is_none()
            && relation_namespace_occupied(
                self.db_ref(),
                &relation_schema_name(&create_view.name),
                &view,
            )?;
        if occupied_other_kind && create_view.if_not_exists {
            crate::statement_context::relation_exists_skipping(&view);
            return Ok(SqlResult::command(if create_view.materialized {
                "CREATE MATERIALIZED VIEW"
            } else {
                "CREATE VIEW"
            }));
        }
        if occupied_other_kind
            || load_schema(self.db_ref(), &view)?.is_some()
            || load_sequence(self.db_ref(), &view)?.is_some()
            || user_collection_names(self.db_ref())
                .iter()
                .any(|name| name.eq_ignore_ascii_case(&view))
        {
            return Err(SqlError::InvalidSql(format!(
                "relation \"{view}\" already exists"
            )));
        }
        if load_view(self.db_ref(), &view)?.is_some() && !create_view.or_replace {
            if create_view.if_not_exists {
                return Ok(SqlResult::command("CREATE VIEW"));
            }
            return Err(SqlError::InvalidSql(format!(
                "relation \"{view}\" already exists"
            )));
        }

        if load_view(self.db_ref(), &view)?.is_none() {
            require_unused_relation_oid(self.db_ref(), named_relation_oid(&view))?;
        }
        let mut columns = match view_columns_from_query(&create_view.query) {
            Ok(columns) => columns,
            Err(metadata_error) => {
                let typed_columns = (!create_view.materialized)
                    .then(|| {
                        self.sql_engine()
                            .query_describe_output_columns(&create_view.query)
                    })
                    .flatten()
                    .filter(|columns| columns.iter().all(|(_, kind)| kind.is_some()));
                let query_result = if let Some(columns) = typed_columns {
                    let (names, types) = columns.into_iter().unzip();
                    Ok(SqlResult::empty(names).with_column_types(types))
                } else {
                    self.sql_engine().execute_query(&create_view.query)
                };
                match query_result {
                    // Keep the result's column types (integer, uuid, ...): a view over a UNION
                    // typed everything as text, so its integers compared and sorted as text.
                    Ok(result) => result
                        .columns
                        .iter()
                        .enumerate()
                        .map(|(idx, name)| {
                            let mut column = text_column_schema(name.clone());
                            if let Some(Some(pg_type)) = result.column_types.get(idx) {
                                let array_ndims =
                                    pg_type.matches("[]").count().try_into().unwrap_or(0);
                                column.pg_type = pg_type.clone();
                                column.array_ndims = array_ndims;
                            }
                            column
                        })
                        .collect::<Vec<_>>(),
                    Err(SqlError::Unsupported(_) | SqlError::InvalidCollection(_)) => {
                        return Err(metadata_error);
                    }
                    Err(error) => return Err(error),
                }
            }
        };
        inherit_view_source_column_types(self.db_ref(), &create_view.query, &mut columns)?;
        if !create_view.columns.is_empty() {
            if create_view.columns.len() != columns.len() {
                return Err(SqlError::InvalidSql(format!(
                    "CREATE VIEW specifies {} column names, but query returns {} columns",
                    create_view.columns.len(),
                    columns.len()
                )));
            }
            for (column, alias) in columns.iter_mut().zip(create_view.columns.iter()) {
                column.name = alias.name.value.clone();
                if let Some(data_type) = &alias.data_type {
                    let (pg_type, vector_dim) = pg_type_from_data_type(data_type)?;
                    column.pg_type = pg_type;
                    column.type_modifier = pg_type_modifier_from_data_type(data_type)?;
                    column.vector_dim = vector_dim;
                }
            }
        }
        apply_catalog_view_column_types(
            &view,
            &crate::sql_text::sql_text(&create_view.query),
            &mut columns,
        );

        let clause_check_option = check_option;
        let mut security_invoker = false;
        let mut security_barrier = false;
        let mut reloptions = Vec::new();
        if let CreateTableOptions::With(options) = &create_view.options {
            for option in options {
                let SqlOption::KeyValue { key, value } = option else {
                    return Err(SqlError::Unsupported(format!(
                        "CREATE VIEW option {option} is not supported"
                    )));
                };
                let (name, text) = super::view_options::option_text(key, value);
                match super::view_options::apply_view_option(&name, &text)? {
                    super::view_options::ViewOption::SecurityBarrier(enabled) => {
                        security_barrier = enabled
                    }
                    super::view_options::ViewOption::SecurityInvoker(enabled) => {
                        security_invoker = enabled
                    }
                    super::view_options::ViewOption::CheckOption(option) => {
                        check_option = Some(option)
                    }
                }
                super::view_options::set_reloption(&mut reloptions, &name, &text);
            }
        }
        if let Some(option) = clause_check_option {
            super::view_options::set_reloption(&mut reloptions, "check_option", option.as_str());
        }
        if create_view.materialized && !reloptions.is_empty() {
            return Err(SqlError::Unsupported(
                "storage parameters of materialized views are not supported".to_string(),
            ));
        }
        if create_view.materialized {
            // A materialized view READS its sources and stores the result, so
            // PostgreSQL requires SELECT on them at creation time. A plain view
            // stores only the definition and is gated when it is read, which is
            // why the check is scoped to the materialized case.
            self.sql_engine()
                .authorize_read_relations(&create_view.query)?;
        }
        let namespace = relation_schema_name(&create_view.name);
        let (row_type_oid, row_array_type_oid) =
            if let Some(existing) = load_view(self.db_ref(), &view)? {
                let existing = catalog_view_schema(self.db_ref(), existing)?;
                (existing.row_type_oid(), existing.row_array_type_oid())
            } else {
                reserve_relation_type_oids(self.db_mut()?, &namespace, &view)?
            };
        let mut schema = ViewSchema {
            name: view,
            row_type_oid: Some(row_type_oid),
            row_array_type_oid: Some(row_array_type_oid),
            query_sql: crate::sql_text::sql_text(&create_view.query),
            columns,
            materialized: create_view.materialized,
            indexes: Vec::new(),
            owner: Some(current_user_from_gucs(&self.session_gucs)),
            security_invoker,
            security_barrier,
            check_option: check_option.map(|option| option.as_str().to_string()),
            reloptions,
            snapshot: None,
        };
        self.validate_view_check_option(&schema)?;
        if schema.materialized {
            let rows = if with_data && super::materialized_views::snapshot_supported(&schema) {
                self.compute_materialized_rows(&schema)?
            } else {
                Vec::new()
            };
            schema.snapshot = super::materialized_views::snapshot_for(&schema, with_data, rows);
        }
        self.save_session_view(&schema)?;
        Ok(SqlResult::command(if create_view.materialized {
            "CREATE MATERIALIZED VIEW"
        } else {
            "CREATE VIEW"
        }))
    }

    pub(crate) fn execute_lock(&mut self, lock: &Lock) -> Result<SqlResult> {
        let relation_names = catalog_table_names(self.db_ref())
            .into_iter()
            .map(|table| table.to_ascii_lowercase())
            .collect::<BTreeSet<_>>();
        for target in &lock.tables {
            let table = relation_name(&target.name)?;
            if !relation_names.contains(&table.to_ascii_lowercase()) {
                return Err(SqlError::InvalidCollection(table));
            }
            // PostgreSQL's LockTableAclCheck: UPDATE, DELETE, TRUNCATE or
            // MAINTAIN permit any mode; SELECT also permits ACCESS SHARE and
            // INSERT also permits modes up to ROW EXCLUSIVE.
            use sqlparser::ast::LockTableMode;
            let mode = lock
                .lock_mode
                .clone()
                .unwrap_or(LockTableMode::AccessExclusive);
            let mut privileges = vec!["UPDATE", "DELETE", "TRUNCATE", "MAINTAIN"];
            if matches!(mode, LockTableMode::AccessShare) {
                privileges.push("SELECT");
            }
            if matches!(
                mode,
                LockTableMode::AccessShare | LockTableMode::RowShare | LockTableMode::RowExclusive
            ) {
                privileges.push("INSERT");
            }
            let role = current_user_from_gucs(&self.session_gucs);
            let mut allowed = false;
            for privilege in privileges {
                if role_has_table_privilege(self.db_ref(), &role, &table, privilege)? {
                    allowed = true;
                    break;
                }
            }
            if !allowed {
                return Err(SqlError::BicDb(BicDbError::Authorization(
                    relation_permission_denied_message(self.db_ref(), &table),
                )));
            }
        }
        Ok(SqlResult::command("LOCK TABLE"))
    }

    pub(crate) fn execute_create_sequence(
        &mut self,
        temporary: bool,
        if_not_exists: bool,
        name: &ObjectName,
        data_type: Option<&DataType>,
        sequence_options: &[SequenceOptions],
        owned_by: Option<&ObjectName>,
    ) -> Result<SqlResult> {
        if temporary {
            let parts = object_name_parts(name);
            let temp_schema = self.temp_schema_for_creation();
            let sequence = match parts.as_slice() {
                [sequence] => sequence.clone(),
                [schema, sequence] if schema == "pg_temp" || *schema == temp_schema => {
                    sequence.clone()
                }
                _ => {
                    return Err(SqlError::coded(
                        "42P16",
                        "cannot create temporary relation in non-temporary schema",
                        None,
                        None,
                    ))
                }
            };
            self.ensure_temp_namespace(&temp_schema)?;
            let placed = ObjectName::from(vec![
                Ident::with_quote('"', temp_schema),
                Ident::with_quote('"', sequence),
            ]);
            return self.execute_create_sequence(
                false,
                if_not_exists,
                &placed,
                data_type,
                sequence_options,
                owned_by,
            );
        }
        let sequence_data_type = if let Some(data_type) = data_type {
            let (pg_type, _) = pg_type_from_data_type(data_type)?;
            if !matches!(pg_type.as_str(), "int2" | "int4" | "int8") {
                return Err(SqlError::Unsupported(
                    "CREATE SEQUENCE AS supports only integer types".to_string(),
                ));
            }
            pg_type
        } else {
            "int8".to_string()
        };
        let namespace = relation_schema_name(name);
        self.require_schema_create_privilege(&namespace)?;
        let sequence_name = relation_name(name)?;
        if self.check_sequence_creation_namespace(&namespace, &sequence_name, if_not_exists)? {
            return Ok(SqlResult::command("CREATE SEQUENCE"));
        }
        let mut sequence =
            sequence_from_options(sequence_name, &sequence_data_type, sequence_options)?;
        if if_not_exists && load_sequence(self.db_ref(), &sequence.name)?.is_some() {
            crate::statement_context::relation_exists_skipping(&sequence.name);
            return Ok(SqlResult::command("CREATE SEQUENCE"));
        }
        sequence.owner = current_user_from_gucs(&self.session_gucs);
        self.set_sequence_owned_by(&mut sequence, owned_by)?;
        self.create_session_sequence_if_missing(sequence, if_not_exists)?;
        Ok(SqlResult::command("CREATE SEQUENCE"))
    }

    /// Check the exact PostgreSQL creation namespace before writing a sequence.
    /// True means IF NOT EXISTS already found an occupied relation name.
    pub(super) fn check_sequence_creation_namespace(
        &self,
        namespace: &str,
        sequence: &str,
        if_not_exists: bool,
    ) -> Result<bool> {
        if oracle::is_oracle_database(self.db_ref())?
            || !relation_namespace_occupied(self.db_ref(), namespace, sequence)?
        {
            return Ok(false);
        }
        if if_not_exists {
            crate::statement_context::relation_exists_skipping(sequence);
            return Ok(true);
        }
        Err(SqlError::coded_public(
            "42P07",
            format!(
                "relation \"{}\" already exists",
                catalog_display_name(sequence)
            ),
            None,
            None,
        ))
    }

    pub(super) fn set_sequence_owned_by(
        &self,
        sequence: &mut SequenceSchema,
        owner: Option<&ObjectName>,
    ) -> Result<()> {
        let parts = owner.map(object_name_parts).unwrap_or_default();
        if owner.is_none() || parts == ["none"] {
            sequence.owned_by_table = None;
            sequence.owned_by_column = None;
            return Ok(());
        }
        let invalid_owned_by = || {
            SqlError::coded_public(
                "42601",
                "invalid OWNED BY option",
                None,
                Some("Specify OWNED BY table.column or OWNED BY NONE.".to_string()),
            )
        };
        let [relation @ .., column] = parts.as_slice() else {
            return Err(invalid_owned_by());
        };
        if relation.is_empty() || relation.len() > 2 {
            return Err(invalid_owned_by());
        }
        let db = self.db_ref();
        let reference = relation
            .iter()
            .map(|name| pg_quote_ident(name))
            .collect::<Vec<_>>()
            .join(".");
        let missing = || {
            SqlError::coded_public(
                "42P01",
                format!("relation \"{}\" does not exist", relation.join(".")),
                None,
                None,
            )
        };
        let oid = resolve_regclass_oid(db, &reference)?.ok_or_else(missing)?;
        let class = pg_class_rows_filtered(db, None, None, Some(&BTreeSet::from([oid])))?
            .into_iter()
            .next()
            .ok_or_else(missing)?;
        let name = virtual_cell(&class, "relname").to_cell();
        let kind = virtual_cell(&class, "relkind").to_cell();
        let unsupported = match kind.as_str() {
            "r" | "p" | "f" | "v" => None,
            "i" => Some("indexes"),
            "I" => Some("partitioned indexes"),
            "m" => Some("materialized views"),
            "S" => Some("sequences"),
            "c" => Some("composite types"),
            _ => Some("this relation type"),
        };
        if let Some(relation_type) = unsupported {
            return Err(SqlError::coded_public(
                "42809",
                format!("sequence cannot be owned by relation \"{name}\""),
                Some(format!(
                    "This operation is not supported for {relation_type}."
                )),
                None,
            ));
        }
        if class
            .get("relowner")
            .and_then(sql_value_i64)
            .unwrap_or(role_oid(BOOTSTRAP_ROLE_NAME))
            != role_oid(&sequence.owner)
        {
            return Err(SqlError::coded_public(
                "55000",
                "sequence must have same owner as table it is linked to",
                None,
                None,
            ));
        }
        let namespace = namespace_oid(&sequence_catalog_namespace(db, &sequence.name)?);
        if class.get("relnamespace").and_then(sql_value_i64) != Some(namespace) {
            return Err(SqlError::coded_public(
                "55000",
                "sequence must be in same schema as table it is linked to",
                None,
                None,
            ));
        }
        let Some(CatalogRelationTarget::Relation(table)) =
            catalog_relation_target_for_oid(db, oid)?
        else {
            return Err(missing());
        };
        if !catalog_columns_for_relation(db, &table)?
            .iter()
            .any(|field| field.name == *column)
        {
            return Err(SqlError::coded_public(
                "42703",
                format!("column \"{column}\" of relation \"{name}\" does not exist"),
                None,
                None,
            ));
        }
        sequence.owned_by_table = Some(table);
        sequence.owned_by_column = Some(column.clone());
        Ok(())
    }

    /// Drops one table, after its partitions: PostgreSQL drops a partitioned table's partitions
    /// with it. Dropping the parent first used to remove its storage and then fail to unpublish
    /// its catalog entry (its partitions still named it as their parent), which left a catalog
    /// entry without storage and a database that no longer opened. Returns whether anything
    /// existed.
    fn drop_table_and_partitions(
        &mut self,
        table: &str,
        dropping: &[String],
        cascade: bool,
        purge: bool,
    ) -> Result<bool> {
        self.db_ref().require_no_concurrent_sql_index_owner(table)?;
        let partitions = list_schemas(self.db_ref())?
            .into_iter()
            .filter(|schema| {
                schema
                    .partition_of
                    .as_ref()
                    .is_some_and(|link| link.parent_table.eq_ignore_ascii_case(table))
                    && !schema.name.eq_ignore_ascii_case(table)
            })
            .map(|schema| schema.name)
            .collect::<Vec<_>>();
        for partition in &partitions {
            self.drop_table_and_partitions(partition, dropping, cascade, purge)?;
        }
        let schema = load_schema(self.db_ref(), table)?;
        if let Some(schema) = &schema {
            self.detach_dropped_inheritance_table(schema, dropping, cascade)?;
            self.drop_temporal_foreign_keys_referencing(table, dropping, cascade)?;
            let views = self.views_depending_on_table(&schema.name, "table", dropping)?;
            self.drop_table_inbound_foreign_keys(schema, dropping, cascade, &views)?;
            if cascade {
                // Dependents first: a view is dropped after the views on it.
                for view in views.iter().rev() {
                    self.delete_session_view(&view.name)?;
                }
            }
            self.drop_table_row_type_dependents(schema, cascade)?;
            // Keep the exact backing until an explicit transaction
            // decides. Copying rows back on rollback assigns newer
            // versions that its retained snapshot cannot see.
            let deferred_purge = self.tx.is_some() && (purge || !self.recycle_bin_enabled());
            if (!purge || deferred_purge)
                && self.move_table_to_recycle_bin(table, schema, deferred_purge)?
            {
                return Ok(true);
            }
        }
        let schema_existed = schema.is_some();
        // A table's triggers belong to it and are dropped with it.
        for trigger in list_triggers(self.db_ref())?
            .into_iter()
            .filter(|trigger| trigger.table_name.eq_ignore_ascii_case(table))
        {
            self.delete_dropped_table_trigger(&trigger.name, &trigger.table_name)?;
        }
        let existed = self.drop_session_collection(table)?;
        self.delete_session_schema(table)?;
        if existed || schema_existed {
            self.drop_owned_sequences_for_table(table)?;
        }
        Ok(existed || schema_existed)
    }

    pub(crate) fn execute_drop(
        &mut self,
        object_type: ObjectType,
        if_exists: bool,
        names: &[ObjectName],
        cascade: bool,
        purge: bool,
    ) -> Result<SqlResult> {
        match object_type {
            ObjectType::Table => {
                let dropping = names
                    .iter()
                    .map(relation_name)
                    .collect::<Result<Vec<_>>>()?;
                for name in &dropping {
                    if crate::foreign_data::foreign_table(self.db_ref(), self.read_tx(), name)?
                        .is_some()
                    {
                        return Err(SqlError::data_exception_public(
                            "42809",
                            format!("\"{}\" is not a table", catalog_display_name(name)),
                            None,
                        ));
                    }
                }
                for table in &dropping {
                    self.require_table_ownership(table, "drop it")?;
                    self.db_ref().require_no_concurrent_sql_index_owner(table)?;
                }
                for table in &dropping {
                    if !self.drop_table_and_partitions(table, &dropping, cascade, purge)? {
                        if !if_exists {
                            return Err(SqlError::RaisedException {
                                sqlstate: "42P01".to_string(),
                                message: format!(
                                    "table \"{}\" does not exist",
                                    relation_name_for_message(&table)
                                ),
                                detail: None,
                            });
                        }
                        crate::statement_context::notice_skipping_missing(
                            "table",
                            &relation_name_for_message(&table),
                        );
                    }
                }
                Ok(SqlResult::command("DROP TABLE"))
            }
            ObjectType::Index => self.execute_drop_indexes(names, if_exists),
            ObjectType::Sequence => {
                for name in names {
                    let sequence = relation_name(name)?;
                    if let Some(owned) = load_sequence(self.db_ref(), &sequence)? {
                        self.require_object_ownership(
                            &owned.owner,
                            &format!("sequence {sequence}"),
                            "drop it",
                        )?;
                        let mut dependent_column =
                            list_schemas(self.db_ref())?.into_iter().find_map(|schema| {
                                schema.columns.iter().find_map(|column| {
                                    column
                                        .default_sequence
                                        .as_deref()
                                        .is_some_and(|candidate| {
                                            candidate.eq_ignore_ascii_case(&sequence)
                                        })
                                        .then(|| {
                                            (
                                                schema.name.clone(),
                                                column.name.clone(),
                                                column.identity.is_some(),
                                            )
                                        })
                                })
                            });
                        if dependent_column.is_none() {
                            dependent_column = match (
                                owned.owned_by_table.as_ref(),
                                owned.owned_by_column.as_ref(),
                            ) {
                                (Some(table), Some(column)) => load_schema(self.db_ref(), table)?
                                    .and_then(|schema| {
                                        schema.column(column).map(|column_schema| {
                                            (
                                                table.clone(),
                                                column.clone(),
                                                column_schema.identity.is_some(),
                                            )
                                        })
                                    }),
                                _ => None,
                            };
                        }
                        if let Some((table, column, identity)) = &dependent_column {
                            if *identity {
                                return Err(SqlError::dependent_objects_still_exist(format!(
                                    "cannot drop sequence {sequence} because column {column} of table {table} requires it"
                                )));
                            }
                            if !cascade {
                                return Err(SqlError::dependent_objects_still_exist(format!(
                                    "cannot drop sequence {sequence} because other objects depend on it"
                                )));
                            }
                            if let Some(mut schema) = load_schema(self.db_ref(), table)? {
                                if let Some(column) = schema
                                    .columns
                                    .iter_mut()
                                    .find(|candidate| candidate.name.eq_ignore_ascii_case(column))
                                {
                                    if column.default_sequence.as_deref().is_some_and(|candidate| {
                                        candidate.eq_ignore_ascii_case(&sequence)
                                    }) {
                                        column.default_sequence = None;
                                        column.default_value = None;
                                        column.default_expr = None;
                                        self.save_session_schema(&schema)?;
                                    }
                                }
                            }
                        }
                    }
                    let existed = self.delete_session_sequence(&sequence)?;
                    if !existed && !if_exists {
                        return Err(SqlError::InvalidSql(format!(
                            "sequence `{sequence}` does not exist"
                        )));
                    }
                    if !existed {
                        crate::statement_context::notice_skipping_missing(
                            "sequence",
                            &relation_name_for_message(&sequence),
                        );
                    }
                }
                Ok(SqlResult::command("DROP SEQUENCE"))
            }
            ObjectType::Type => {
                let mut dropped = BTreeSet::new();
                for name in names {
                    let (schema_name, name) = user_type_identity(name)?;
                    if dropped.contains(&(schema_name.clone(), name.clone())) {
                        continue;
                    }
                    let Some(user_type) = load_user_type(self.db_ref(), &schema_name, &name)?
                    else {
                        if if_exists {
                            crate::statement_context::notice_skipping_missing("type", &name);
                            continue;
                        }
                        return Err(SqlError::undefined_type(format!("{schema_name}.{name}")));
                    };
                    self.require_object_ownership(
                        &user_type.owner,
                        &format!("type {schema_name}.{name}"),
                        "drop it",
                    )?;
                    self.drop_user_type_definition(&user_type, cascade, &mut dropped)?;
                }
                Ok(SqlResult::command("DROP TYPE"))
            }
            ObjectType::View => self.execute_drop_views(names, if_exists, cascade, Some(false)),
            ObjectType::MaterializedView => {
                if oracle::is_oracle_database(self.db_ref())? {
                    return Err(SqlError::Unsupported(
                        "MATERIALIZED VIEW is not supported".to_string(),
                    ));
                }
                self.execute_drop_views(names, if_exists, cascade, Some(true))
            }
            ObjectType::Role | ObjectType::User => {
                self.require_role_management_privilege("drop roles")?;
                let mut roles_to_drop = Vec::new();
                for name in names {
                    let role = normalize_role_name(&object_name(name)?);
                    if role == current_role_name() {
                        return Err(SqlError::InvalidSql(format!(
                            "current user cannot be dropped: role \"{role}\""
                        )));
                    }
                    if !role_exists(self.db_ref(), &role)? {
                        if if_exists {
                            crate::statement_context::notice_skipping_missing("role", &role);
                            continue;
                        }
                        return Err(SqlError::UndefinedRole { name: role });
                    }
                    if is_predefined_role(&role) {
                        return Err(SqlError::dependent_objects_still_exist(format!(
                            "cannot drop role {role} because it is required by the database system"
                        )));
                    }
                    let target = load_role_schema(self.db_ref(), &role)?
                        .ok_or_else(|| SqlError::UndefinedRole { name: role.clone() })?;
                    self.ensure_role_target_manageable(&target, "drop")?;
                    // PostgreSQL refuses to drop a role that still owns
                    // objects.
                    let table_dependency = list_schemas(self.db_ref())?.into_iter().any(|schema| {
                        schema
                            .owner
                            .as_deref()
                            .is_some_and(|owner| owner.eq_ignore_ascii_case(&role))
                            || schema.policies.iter().any(|policy| {
                                policy
                                    .roles
                                    .iter()
                                    .any(|name| name.eq_ignore_ascii_case(&role))
                            })
                    });
                    let owns_type = list_user_types(self.db_ref())?
                        .into_iter()
                        .any(|object| object.owner.eq_ignore_ascii_case(&role));
                    let owns_sequence = list_sequences(self.db_ref())?
                        .into_iter()
                        .any(|object| object.owner.eq_ignore_ascii_case(&role));
                    let owns_view = list_views(self.db_ref())?.into_iter().any(|object| {
                        object
                            .owner
                            .as_deref()
                            .is_some_and(|owner| owner.eq_ignore_ascii_case(&role))
                    });
                    let owns_routine = list_routines(self.db_ref())?
                        .into_iter()
                        .any(|object| object.owner().eq_ignore_ascii_case(&role));
                    let owns_namespace = list_namespaces(self.db_ref())?
                        .into_iter()
                        .any(|object| object.owner.eq_ignore_ascii_case(&role));
                    let owns_database = list_databases(self.db_ref())?
                        .into_iter()
                        .any(|object| object.owner.eq_ignore_ascii_case(&role));
                    let owns_event_trigger = self.role_owns_event_trigger(&role)?;
                    let owns_text_search_configuration = crate::fts::authored::list(self.db_ref())?
                        .iter()
                        .any(|config| config.owner.eq_ignore_ascii_case(&role));
                    let owns_text_search_dictionary =
                        crate::fts::authored::list_dictionaries(self.db_ref())?
                            .iter()
                            .any(|dictionary| dictionary.owner.eq_ignore_ascii_case(&role));
                    let has_privileges = list_privileges(self.db_ref())?
                        .into_iter()
                        .any(|grant| grant.grantee.eq_ignore_ascii_case(&role));
                    let has_default_privileges = list_default_privileges(self.db_ref())?
                        .into_iter()
                        .any(|grant| {
                            grant.grantee.eq_ignore_ascii_case(&role)
                                || grant.grantor.eq_ignore_ascii_case(&role)
                        });
                    let has_granted_membership = list_role_memberships(self.db_ref())?
                        .into_iter()
                        .any(|grant| {
                            grant.grantor.eq_ignore_ascii_case(&role)
                                && !grant.role.eq_ignore_ascii_case(&role)
                                && !grant.member.eq_ignore_ascii_case(&role)
                        });
                    let foreign_data_dependency = crate::foreign_data::role_is_referenced(
                        self.db_ref(),
                        self.read_tx(),
                        &role,
                    )?;
                    if table_dependency
                        || foreign_data_dependency
                        || owns_type
                        || owns_sequence
                        || owns_view
                        || owns_routine
                        || owns_namespace
                        || owns_database
                        || owns_event_trigger
                        || owns_text_search_configuration
                        || owns_text_search_dictionary
                        || has_privileges
                        || has_default_privileges
                        || has_granted_membership
                    {
                        return Err(SqlError::dependent_objects_still_exist(format!(
                            "role \"{role}\" cannot be dropped because some objects depend on it"
                        )));
                    }
                    roles_to_drop.push(role);
                }
                // Validate the whole DROP list before deleting its first role.
                // A later dependency failure must not partially deprovision it.
                for role in roles_to_drop {
                    for membership in list_role_memberships(self.db_ref())? {
                        if membership.role.eq_ignore_ascii_case(&role)
                            || membership.member.eq_ignore_ascii_case(&role)
                        {
                            self.capture_membership_undo(&membership.role, &membership.member)?;
                            delete_role_membership(
                                self.db_mut()?,
                                &membership.role,
                                &membership.member,
                            )?;
                        }
                    }
                    self.remove_session_role_record(&role)?;
                }
                Ok(SqlResult::command("DROP ROLE"))
            }
            ObjectType::Schema if !oracle::preview_routine_language_enabled(self.db_ref())? => {
                self.execute_drop_schema(if_exists, names, cascade)
            }
            _ => Err(SqlError::Unsupported(format!(
                "DROP {object_type} is not supported"
            ))),
        }
    }

    /// `DROP SCHEMA [IF EXISTS] name [, ...] [CASCADE | RESTRICT]`. RESTRICT
    /// (the default) refuses a schema that still holds objects; CASCADE drops
    /// its tables, views, sequences, routines and types with it. Every schema
    /// and contained object is checked before anything is dropped, so a
    /// refused statement leaves the catalog unchanged.
    fn execute_drop_views(
        &mut self,
        names: &[ObjectName],
        if_exists: bool,
        cascade: bool,
        expected_materialized: Option<bool>,
    ) -> Result<SqlResult> {
        let dropping = names
            .iter()
            .map(relation_name)
            .collect::<Result<Vec<_>>>()?;
        let expected_kind = view_kind(expected_materialized.unwrap_or(false));
        let postgres = !oracle::is_oracle_database(self.db_ref())?;
        let mut present = Vec::new();
        for name in &dropping {
            let Some(view) = load_view(self.db_ref(), name)? else {
                if postgres && expected_materialized.is_some() {
                    let other_kind = if load_schema(self.db_ref(), name)?.is_some() {
                        Some("table")
                    } else if load_sequence(self.db_ref(), name)?.is_some() {
                        Some("sequence")
                    } else {
                        None
                    };
                    if let Some(other_kind) = other_kind {
                        return Err(SqlError::coded(
                            "42809",
                            format!(
                                "\"{}\" is not a {expected_kind}",
                                relation_name_for_message(name)
                            ),
                            None,
                            Some(format!(
                                "Use DROP {} to remove a {other_kind}.",
                                other_kind.to_ascii_uppercase(),
                            )),
                        ));
                    }
                }
                if if_exists {
                    crate::statement_context::notice_skipping_missing(
                        expected_kind,
                        &relation_name_for_message(name),
                    );
                    continue;
                }
                if expected_materialized == Some(true) {
                    return Err(SqlError::data_exception_public(
                        "42P01",
                        format!(
                            "materialized view \"{}\" does not exist",
                            relation_name_for_message(name)
                        ),
                        None,
                    ));
                }
                return Err(SqlError::InvalidCollection(name.clone()));
            };
            let kind = view_kind(view.materialized);
            let shown = relation_name_for_message(name);
            if postgres
                && expected_materialized.is_some_and(|expected| expected != view.materialized)
            {
                return Err(SqlError::coded(
                    "42809",
                    format!("\"{shown}\" is not a {expected_kind}"),
                    None,
                    Some(format!(
                        "Use DROP {} to remove a {kind}.",
                        kind.to_ascii_uppercase()
                    )),
                ));
            }
            let owner = view.owner.unwrap_or_else(current_role_name);
            self.require_object_ownership(&owner, &format!("{kind} {shown}"), "drop it")?;
            if !cascade {
                let dependents = self.views_depending_on_table(name, kind, &dropping)?;
                if !dependents.is_empty() {
                    return Err(SqlError::coded(
                        "2BP01",
                        format!("cannot drop {kind} {shown} because other objects depend on it"),
                        Some(
                            dependents
                                .iter()
                                .map(DependentView::detail)
                                .collect::<Vec<_>>()
                                .join("\n"),
                        ),
                        Some("Use DROP ... CASCADE to drop the dependent objects too.".to_string()),
                    ));
                }
            }
            present.push((name, kind));
        }
        for (name, kind) in present {
            if cascade {
                let dependents = self.views_depending_on_table(name, kind, &dropping)?;
                crate::statement_context::notice_drop_cascades(
                    &dependents
                        .iter()
                        .map(DependentView::description)
                        .collect::<Vec<_>>(),
                );
                for dependent in dependents.iter().rev() {
                    self.delete_session_view(&dependent.name)?;
                }
            }
            self.delete_session_view(name)?;
        }
        Ok(SqlResult::command(if expected_materialized == Some(true) {
            "DROP MATERIALIZED VIEW"
        } else {
            "DROP VIEW"
        }))
    }

    pub(crate) fn execute_drop_schema(
        &mut self,
        if_exists: bool,
        names: &[ObjectName],
        cascade: bool,
    ) -> Result<SqlResult> {
        self.drop_schemas(if_exists, names, cascade, SchemaDrop::Ordinary)
    }

    /// DISCARD clears this session's objects and retains its allocated namespace.
    pub(crate) fn discard_session_temp_objects(&mut self) -> Result<()> {
        let Some(temp) = self.temp_schema_name() else {
            return Ok(());
        };
        self.remove_temp_objects(&temp, SchemaDrop::TemporaryContents)
    }

    pub(crate) fn drop_temp_schema_named(&mut self, temp: &str) -> Result<()> {
        self.remove_temp_objects(temp, SchemaDrop::TemporaryNamespace)
    }

    fn remove_temp_objects(&mut self, temp: &str, operation: SchemaDrop) -> Result<()> {
        if !crate::search_path::is_temp_schema(temp)
            || load_namespace(self.db_ref(), temp)?.is_none()
        {
            return Ok(());
        }
        // The rules of the schema's relations go with them.
        let prefix = relation_name_from_parts(&[temp.to_string(), String::new()])?;
        let relations = crate::query_rules::list_rules(self.db_ref())?
            .iter()
            .filter(|rule| rule.table.starts_with(&prefix))
            .map(|rule| rule.table.clone())
            .collect::<Vec<_>>();
        let name = ObjectName::from(vec![Ident::with_quote('"', temp.to_string())]);
        self.drop_schemas(true, &[name], true, operation)?;
        let rules = crate::query_rules::drop_rules_of_relations(self.db_mut()?, &relations)?;
        let actions = super::temp_tables::take_on_commit(temp);
        if self.tx.is_some() {
            self.ddl_undo
                .extend(rules.into_iter().map(|(key, rule)| DdlUndo::RestoreRule {
                    key,
                    previous: Some(rule),
                }));
            self.ddl_undo.push(DdlUndo::RestoreTempOnCommit {
                schema: temp.to_string(),
                actions,
            });
        }
        Ok(())
    }

    fn drop_schemas(
        &mut self,
        if_exists: bool,
        names: &[ObjectName],
        cascade: bool,
        operation: SchemaDrop,
    ) -> Result<SqlResult> {
        let temporary = operation != SchemaDrop::Ordinary;
        struct Contents {
            namespace: NamespaceSchema,
            tables: Vec<String>,
            views: Vec<ViewSchema>,
            sequences: Vec<String>,
            routines: Vec<RoutineSchema>,
            types: Vec<UserTypeSchema>,
            operators: Vec<crate::pg_operators::OperatorSchema>,
            text_search_configurations: Vec<crate::fts::authored::AuthoredConfig>,
            text_search_dictionaries: Vec<crate::fts::authored::AuthoredDictionary>,
        }
        let mut targets: Vec<Contents> = Vec::new();
        let mut seen_text_search_configurations = BTreeSet::new();
        for name in names {
            let schema = object_name(name)?;
            if temporary && !crate::search_path::is_temp_schema(&schema) {
                return Err(SqlError::InvalidSql(format!(
                    "{schema} is not a temporary schema"
                )));
            }
            if (matches!(schema.as_str(), "pg_catalog" | "information_schema")
                || schema.starts_with("pg_toast")
                || schema.starts_with("pg_temp"))
                && !temporary
            {
                return Err(SqlError::dependent_objects_still_exist(format!(
                    "cannot drop schema {schema} because it is required by the database system"
                )));
            }
            if targets.iter().any(|target| target.namespace.name == schema) {
                continue;
            }
            let Some(namespace) = load_namespace(self.db_ref(), &schema)? else {
                if if_exists {
                    crate::statement_context::notice_skipping_missing("schema", &schema);
                    continue;
                }
                return Err(SqlError::data_exception_public(
                    "3F000",
                    format!("schema \"{schema}\" does not exist"),
                    None,
                ));
            };
            self.require_object_ownership(
                &namespace.owner,
                &format!("schema {schema}"),
                "drop it",
            )?;
            if cascade
                && load_extension_schema(self.db_ref(), crate::citext::NAME)?.is_some_and(
                    |extension| extension.schema == schema && extension.citext_type.is_some(),
                )
            {
                return Err(SqlError::Unsupported(
                    "DROP SCHEMA CASCADE with an installed citext extension is not supported"
                        .into(),
                ));
            }
            if !temporary
                && crate::foreign_data::postgres_fdw_depends_on_schema(
                    self.db_ref(),
                    self.read_tx(),
                    &schema,
                )?
            {
                if cascade {
                    return Err(SqlError::Unsupported(
                        "DROP SCHEMA CASCADE with postgres_fdw objects is not supported".into(),
                    ));
                }
                return Err(SqlError::dependent_objects_still_exist(format!(
                    "cannot drop schema {schema} because postgres_fdw objects depend on it"
                )));
            }
            let in_schema = |relation: &str| {
                relation_catalog_namespace(self.db_ref(), relation)
                    .is_ok_and(|namespace| namespace == schema)
            };
            let views = list_views(self.db_ref())?
                .into_iter()
                .filter(|view| in_schema(&view.name))
                .collect::<Vec<_>>();
            let tables = user_collection_names(self.db_ref())
                .into_iter()
                .filter(|table| in_schema(table) && !views.iter().any(|view| &view.name == table))
                .collect::<Vec<_>>();
            let sequences = list_sequences(self.db_ref())?
                .into_iter()
                .filter(|sequence| in_schema(&sequence.name))
                .map(|sequence| sequence.name)
                .collect::<Vec<_>>();
            let routines = list_routines(self.db_ref())?
                .into_iter()
                .filter(|routine| routine_schema_name(routine) == schema)
                .collect::<Vec<_>>();
            let types = list_user_types(self.db_ref())?
                .into_iter()
                .filter(|user_type| user_type.schema_name == schema)
                .collect::<Vec<_>>();
            let operators = self.schema_operators(&schema)?;
            let text_search_dictionaries: Vec<_> =
                crate::fts::authored::list_dictionaries(self.db_ref())?
                    .iter()
                    .filter(|dictionary| dictionary.schema == schema)
                    .cloned()
                    .collect();
            let local_dictionary_ids = text_search_dictionaries
                .iter()
                .map(|dictionary| dictionary.oid)
                .collect();
            let text_search_configurations = crate::fts::authored::list(self.db_ref())?
                .iter()
                .filter(|config| {
                    (config.schema == schema
                        || super::text_search_dictionaries::dictionary_dependencies(
                            config,
                            &local_dictionary_ids,
                        ))
                        && seen_text_search_configurations.insert(config.oid)
                })
                .cloned()
                .collect();
            targets.push(Contents {
                namespace,
                tables,
                views,
                sequences,
                routines,
                types,
                operators,
                text_search_configurations,
                text_search_dictionaries,
            });
        }
        let mut cascaded = Vec::new();
        let active_path = crate::search_path::active_path();
        for target in &targets {
            let schema = &target.namespace.name;
            let schema_visible = active_path.as_ref().map_or(schema == "public", |path| {
                path.iter().any(|component| component == schema)
            });
            let quoted_schema = pg_quote_ident(schema);
            let mut objects = Vec::new();
            let relations = target
                .tables
                .iter()
                .map(|name| ("table", name))
                .chain(
                    target
                        .views
                        .iter()
                        .map(|view| (view_kind(view.materialized), &view.name)),
                )
                .chain(target.sequences.iter().map(|name| ("sequence", name)));
            for (kind, name) in relations {
                let short = pg_quote_ident(&catalog_display_name(name));
                let qualified = format!("{quoted_schema}.{short}");
                let mut display = &qualified;
                if schema_visible {
                    let target_oid = resolve_regclass_oid(self.db_ref(), &qualified)?;
                    if target_oid.is_some()
                        && resolve_regclass_oid(self.db_ref(), &short)? == target_oid
                    {
                        display = &short;
                    }
                }
                objects.push(format!("{kind} {display}"));
            }
            objects.extend(
                target
                    .routines
                    .iter()
                    .map(|routine| {
                        format!(
                            "function {schema}.{}",
                            routine_schema_and_name(&routine.name).1
                        )
                    })
                    .chain(
                        target
                            .types
                            .iter()
                            .map(|user_type| format!("type {schema}.{}", user_type.name)),
                    )
                    .chain(
                        target
                            .operators
                            .iter()
                            .map(|operator| format!("operator {}", operator.id.display())),
                    ),
            );
            objects.extend(target.text_search_configurations.iter().map(|config| {
                let name = if schema_visible && config.schema == *schema {
                    pg_quote_ident(&config.name)
                } else {
                    config.qualified_name()
                };
                format!("text search configuration {name}")
            }));
            objects.extend(target.text_search_dictionaries.iter().map(|dictionary| {
                let name = if schema_visible {
                    pg_quote_ident(&dictionary.name)
                } else {
                    dictionary.qualified_name()
                };
                format!("text search dictionary {name}")
            }));
            if !cascade {
                if let Some(first) = objects.first() {
                    return Err(SqlError::dependent_objects_still_exist(format!(
                        "cannot drop schema {schema} because other objects depend on it \
                         ({first} depends on schema {schema})"
                    )));
                }
                continue;
            }
            // CASCADE: the caller must be able to drop every contained object.
            for table in &target.tables {
                self.require_table_ownership(table, "drop it")?;
            }
            for view in &target.views {
                let owner = view.owner.clone().unwrap_or_else(current_role_name);
                let kind = view_kind(view.materialized);
                self.require_object_ownership(&owner, &format!("{kind} {}", view.name), "drop it")?;
            }
            for sequence in &target.sequences {
                if let Some(loaded) = load_sequence(self.db_ref(), sequence)? {
                    self.require_object_ownership(
                        &loaded.owner,
                        &format!("sequence {sequence}"),
                        "drop it",
                    )?;
                }
            }
            for routine in &target.routines {
                self.require_object_ownership(
                    routine.owner(),
                    &format!("function {}", routine.name),
                    "drop it",
                )?;
            }
            for user_type in &target.types {
                self.require_object_ownership(
                    &user_type.owner,
                    &format!("type {schema}.{}", user_type.name),
                    "drop it",
                )?;
            }
            for operator in &target.operators {
                self.require_object_ownership(
                    &operator.owner(),
                    &format!("operator {}.{}", operator.id.schema, operator.id.name),
                    "drop it",
                )?;
            }
            cascaded.push((target, objects));
        }
        // PostgreSQL lists the objects CASCADE drops; routines, types,
        // operators and sequences (which may belong to a column) are printed
        // differently there, so the list is reported only without them.
        let reportable = cascaded.iter().all(|(target, _)| {
            target.routines.is_empty()
                && target.types.is_empty()
                && target.operators.is_empty()
                && target.sequences.is_empty()
        });
        if cascade && reportable && operation != SchemaDrop::TemporaryContents {
            let objects = cascaded
                .into_iter()
                .flat_map(|(_, objects)| objects)
                .collect::<Vec<_>>();
            crate::statement_context::notice_drop_cascades(&objects);
        }
        for target in targets {
            let schema = target.namespace.name.clone();
            let qualified = |relation: &str| {
                ObjectName::from(vec![
                    Ident::with_quote('"', schema.clone()),
                    Ident::with_quote('"', catalog_display_name(relation)),
                ])
            };
            let relations = target
                .tables
                .iter()
                .chain(target.views.iter().map(|view| &view.name))
                .cloned()
                .collect::<BTreeSet<_>>();
            for trigger in list_triggers(self.db_ref())? {
                if relations.contains(&trigger.table_name) {
                    self.delete_dropped_table_trigger(&trigger.name, &trigger.table_name)?;
                }
            }
            let views = target
                .views
                .iter()
                .map(|view| qualified(&view.name))
                .collect::<Vec<_>>();
            if !views.is_empty() {
                self.execute_drop_views(&views, true, true, None)?;
            }
            let tables = target
                .tables
                .iter()
                .map(|table| qualified(table))
                .collect::<Vec<_>>();
            if !tables.is_empty() {
                self.execute_drop(ObjectType::Table, true, &tables, true, true)?;
            }
            let sequences = target
                .sequences
                .iter()
                .map(|sequence| qualified(sequence))
                .collect::<Vec<_>>();
            if !sequences.is_empty() {
                self.execute_drop(ObjectType::Sequence, true, &sequences, true, true)?;
            }
            // Operators go before the functions that implement them.
            let operators = target
                .operators
                .iter()
                .map(|operator| operator.id.clone())
                .collect::<Vec<_>>();
            self.drop_operators(&operators)?;
            for config in target.text_search_configurations {
                self.remove_text_search_configuration(config)?;
            }
            for dictionary in target.text_search_dictionaries {
                self.remove_text_search_dictionary(dictionary)?;
            }
            // Further overloads first: dropping a name's first routine moves
            // its next overload to the name's plain catalog key.
            let mut routines = target.routines.iter().collect::<Vec<_>>();
            routines.sort_by_key(|routine| routine.overload.is_none());
            for routine in routines {
                self.delete_session_routine(routine)?;
            }
            let types = target
                .types
                .iter()
                .map(|user_type| {
                    ObjectName::from(vec![
                        Ident::with_quote('"', schema.clone()),
                        Ident::with_quote('"', user_type.name.clone()),
                    ])
                })
                .collect::<Vec<_>>();
            if !types.is_empty() {
                self.execute_drop(ObjectType::Type, true, &types, true, true)?;
            }
            if operation == SchemaDrop::TemporaryContents {
                continue;
            }
            for grant in list_privileges(self.db_ref())? {
                if grant.object_type == PrivilegeObjectType::Schema && grant.object_name == schema {
                    self.delete_session_privilege(&grant)?;
                }
            }
            for grant in list_default_privileges(self.db_ref())? {
                if grant.schema_name == schema {
                    self.delete_session_default_privilege(&grant)?;
                }
            }
            delete_namespace(self.db_mut()?, &schema)?;
            if self.tx.is_some() {
                self.ddl_undo.push(DdlUndo::RestoreNamespace {
                    namespace: target.namespace,
                });
            }
        }
        Ok(SqlResult::command("DROP SCHEMA"))
    }

    /// Foreign keys of other tables that reference `target` keep it from
    /// being dropped; with CASCADE only those constraints are dropped, never
    /// the referencing tables or their rows. Tables dropped by the same
    /// statement do not count.
    /// The views that depend on `table` (directly or through other views),
    /// each with the object it depends on (`table t`, `view v`), in the order
    /// PostgreSQL reports them: each view followed by the views on it. Views
    /// over tables that the same statement drops are not dependents, and an
    /// Oracle-profile database keeps its views (they become invalid).
    fn views_depending_on_table(
        &self,
        table: &str,
        kind: &str,
        dropping: &[String],
    ) -> Result<Vec<DependentView>> {
        if oracle::is_oracle_database(self.db_ref())? {
            return Ok(Vec::new());
        }
        let views = list_views(self.db_ref())?
            .into_iter()
            .map(|view| {
                let relations =
                    super::view_dependencies::relations(&view.query_sql).unwrap_or_default();
                (view.name, view.materialized, relations)
            })
            .collect::<Vec<_>>();
        let mut found: Vec<DependentView> = Vec::new();
        fn visit(
            views: &[(String, bool, BTreeSet<String>)],
            object: &str,
            description: String,
            dropping: &[String],
            found: &mut Vec<DependentView>,
        ) {
            for (view, materialized, relations) in views {
                let depends = relations
                    .iter()
                    .any(|relation| relation.eq_ignore_ascii_case(object));
                if depends
                    && !found.iter().any(|seen| &seen.name == view)
                    && !dropping.iter().any(|name| name.eq_ignore_ascii_case(view))
                {
                    let dependent = DependentView {
                        name: view.clone(),
                        materialized: *materialized,
                        source: description.clone(),
                    };
                    let description = dependent.description();
                    found.push(dependent);
                    visit(views, view, description, dropping, found);
                }
            }
        }
        visit(
            &views,
            table,
            format!("{kind} {}", catalog_display_name(table)),
            dropping,
            &mut found,
        );
        Ok(found)
    }

    fn drop_table_inbound_foreign_keys(
        &mut self,
        target: &TableSchema,
        dropping: &[String],
        cascade: bool,
        views: &[DependentView],
    ) -> Result<()> {
        let references_target = |constraint: &ConstraintSchema| {
            matches!(constraint, ConstraintSchema::ForeignKey { foreign_table, .. }
                if foreign_table.eq_ignore_ascii_case(&target.name))
        };
        let mut dependents = Vec::new();
        for child in list_schemas(self.db_ref())? {
            if child.name.eq_ignore_ascii_case(&target.name)
                || dropping
                    .iter()
                    .any(|name| name.eq_ignore_ascii_case(&child.name))
                || !child.constraints.iter().any(references_target)
            {
                continue;
            }
            for constraint in child.constraints.iter().filter(|c| references_target(c)) {
                dependents.push(format!(
                    "constraint {} on table {}",
                    constraint_name(constraint),
                    catalog_display_name(&child.name)
                ));
            }
        }
        let table = catalog_display_name(&target.name);
        let mut depends = dependents
            .iter()
            .map(|dependent| format!("{dependent} depends on table {table}"))
            .collect::<Vec<_>>();
        for view in views {
            dependents.push(view.description());
            depends.push(view.detail());
        }
        if !dependents.is_empty() && cascade {
            crate::statement_context::notice_drop_cascades(&dependents);
        }
        if !views.is_empty() && !cascade {
            return Err(SqlError::coded(
                "2BP01",
                format!("cannot drop table {table} because other objects depend on it"),
                Some(depends.join("\n")),
                Some("Use DROP ... CASCADE to drop the dependent objects too.".to_string()),
            ));
        }
        for mut child in list_schemas(self.db_ref())? {
            if child.name.eq_ignore_ascii_case(&target.name)
                || dropping
                    .iter()
                    .any(|name| name.eq_ignore_ascii_case(&child.name))
                || !child.constraints.iter().any(references_target)
            {
                continue;
            }
            if !cascade {
                if oracle::preview_routine_language_enabled(self.db_ref())? {
                    return Err(oracle::errors::database_error(
                        -2449,
                        "2BP01",
                        "unique/primary keys in table referenced by foreign keys",
                    ));
                }
                return Err(SqlError::coded(
                    "2BP01",
                    format!("cannot drop table {table} because other objects depend on it"),
                    Some(depends.join("\n")),
                    Some("Use DROP ... CASCADE to drop the dependent objects too.".to_string()),
                ));
            }
            child
                .constraints
                .retain(|constraint| !references_target(constraint));
            self.save_session_schema(&child)?;
        }
        Ok(())
    }

    pub(crate) fn drop_table_row_type_dependents(
        &mut self,
        source: &TableSchema,
        cascade: bool,
    ) -> Result<()> {
        let target_oid = source.row_type_oid();
        let target_relation_oid = table_relation_oid(source);
        let dependent_types = list_user_types(self.db_ref())?
            .into_iter()
            .filter(|user_type| user_type_kind_depends_on_oid(&user_type.kind, target_oid))
            .collect::<Vec<_>>();
        let dependent_columns = list_schemas(self.db_ref())?
            .into_iter()
            .filter(|schema| schema.row_type_oid() != target_oid)
            .flat_map(|schema| {
                schema
                    .columns
                    .iter()
                    .filter(|column| {
                        column.user_type.as_ref().is_some_and(|column_type| {
                            user_type_column_depends_on_oid(column_type, target_oid)
                        })
                    })
                    .map(|column| (schema.name.clone(), column.name.clone()))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let dependent_defaults = list_schemas(self.db_ref())?
            .into_iter()
            .filter(|schema| schema.row_type_oid() != target_oid)
            .flat_map(|schema| {
                schema
                    .columns
                    .iter()
                    .filter(|column| {
                        column.pg_type == "regclass"
                            && column.default_value == Some(SqlValue::Int(target_relation_oid))
                    })
                    .map(|column| (schema.name.clone(), column.name.clone()))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        if !cascade {
            if let Some((table, column)) = dependent_defaults.first() {
                return Err(SqlError::dependent_objects_still_exist(format!(
                    "cannot drop table {} because default value for column {column} of table {table} depends on it",
                    source.name
                )));
            }
            if let Some((table, column)) = dependent_columns.first() {
                return Err(SqlError::dependent_objects_still_exist(format!(
                    "cannot drop table {} because column {column} of table {table} depends on its row type",
                    source.name
                )));
            }
            if let Some(user_type) = dependent_types.first() {
                return Err(SqlError::dependent_objects_still_exist(format!(
                    "cannot drop table {} because type {} depends on its row type",
                    source.name,
                    user_type.column_type(false).formatted_name()
                )));
            }
            return Ok(());
        }

        let mut dropped = BTreeSet::new();
        for user_type in dependent_types {
            if load_user_type(self.db_ref(), &user_type.schema_name, &user_type.name)?.is_some() {
                self.drop_user_type_definition(&user_type, true, &mut dropped)?;
            }
        }
        for (table, column) in dependent_columns {
            let Some(mut schema) = load_schema(self.db_ref(), &table)? else {
                continue;
            };
            if schema.column(&column).is_none() {
                continue;
            }
            let dependent_statistics = self.prepare_column_drop(&table, &schema, &column)?;
            alter_table_drop_column(
                self.ddl_rows()?,
                &table,
                &mut schema,
                &column,
                false,
                &dependent_statistics,
            )?;
        }
        for (table, column) in dependent_defaults {
            let Some(mut schema) = load_schema(self.db_ref(), &table)? else {
                continue;
            };
            let Some(column_index) = schema
                .columns
                .iter()
                .position(|candidate| candidate.name == column)
            else {
                continue;
            };
            self.capture_table_state_undo(&table, &schema)?;
            let column_schema = &mut schema.columns[column_index];
            column_schema.default_value = None;
            column_schema.default_expr = None;
            save_schema(self.db_mut()?, &schema)?;
        }
        Ok(())
    }

    fn prepare_column_drop(
        &mut self,
        table: &str,
        schema: &TableSchema,
        column: &str,
    ) -> Result<Vec<Record>> {
        let mut dependent_statistics = Vec::new();
        if !oracle::is_oracle_database(self.db_ref())? {
            if let Some(index) = drop_column_index(schema, column) {
                dependent_statistics = crate::stats_ext::directly_dependent_statistics(
                    self.db_ref(),
                    table,
                    &schema.columns[index].name,
                )?;
            }
        }
        self.capture_table_state_with_statistics_undo(table, schema, &dependent_statistics)?;
        Ok(dependent_statistics)
    }

    pub(crate) fn execute_alter_table(&mut self, alter_table: &AlterTable) -> Result<SqlResult> {
        if alter_table.if_exists {
            let target = relation_name(&alter_table.name)?;
            if load_schema(self.db_ref(), &target)?.is_none()
                && load_view(self.db_ref(), &target)?.is_none()
                && load_sequence(self.db_ref(), &target)?.is_none()
            {
                crate::statement_context::notice_skipping_missing(
                    "relation",
                    &relation_name_for_message(&target),
                );
                return Ok(SqlResult::command("ALTER TABLE"));
            }
        }
        let target = relation_name(&alter_table.name)?;
        self.require_table_ownership(&target, "ALTER TABLE")?;
        self.db_ref()
            .require_no_concurrent_sql_index_owner(&target)?;
        if let Some(result) = self.execute_inherited_alter_table(alter_table)? {
            return Ok(result);
        }
        // PostgreSQL accepts ALTER TABLE ... OWNER TO for a view (pg_dump
        // emits it for every view).
        if let [AlterTableOperation::OwnerTo { new_owner }] = alter_table.operations.as_slice() {
            let target = relation_name(&alter_table.name)?;
            if load_schema(self.db_ref(), &target)?.is_none()
                && load_view(self.db_ref(), &target)?.is_some()
            {
                let owner = match new_owner {
                    Owner::Ident(ident) => normalize_role_name(&ident_value(ident)),
                    Owner::CurrentRole | Owner::CurrentUser => {
                        current_user_from_gucs(&self.session_gucs)
                    }
                    Owner::SessionUser => session_user_from_gucs(&self.session_gucs),
                };
                self.alter_view_owner(&target, owner)?;
                return Ok(SqlResult::command("ALTER TABLE"));
            }
        }
        let mut table = target;
        let mut schema = load_schema(self.db_ref(), &table)?
            .ok_or_else(|| SqlError::InvalidCollection(table.clone()))?;
        Self::reject_typed_table_change(&schema, &alter_table.operations)?;
        if schema.row_type_oid.is_none() {
            schema.row_type_oid = Some(schema.row_type_oid());
        }
        if schema.row_array_type_oid.is_none() {
            schema.row_array_type_oid = Some(schema.row_array_type_oid());
        }
        let mut schema_dirty = false;
        let mut partition_columns_published = true;

        for operation in &alter_table.operations {
            if !matches!(
                operation,
                AlterTableOperation::AddColumn { .. }
                    | AlterTableOperation::AlterColumn {
                        op: AlterColumnOperation::SetDataType { .. }
                            | AlterColumnOperation::SetDefault { .. }
                            | AlterColumnOperation::DropDefault,
                        ..
                    }
            ) {
                partition_columns_published = false;
            }
            match operation {
                AlterTableOperation::AddColumn {
                    column_def,
                    if_not_exists,
                    ..
                } => {
                    reject_postgres_system_column_name(&ident_value(&column_def.name))?;
                    if *if_not_exists && schema.column(&ident_value(&column_def.name)).is_some() {
                        crate::statement_context::report_notice(
                            None,
                            "42701",
                            format!(
                                "column \"{}\" of relation \"{}\" already exists, skipping",
                                ident_value(&column_def.name),
                                relation_name_for_message(&table)
                            ),
                        );
                        continue;
                    }
                    self.ensure_table_row_type_change_allowed(&schema)?;
                    if schema.partitioning.is_some()
                        && self.alter_partition_add_column(
                            &mut schema,
                            column_def,
                            *if_not_exists,
                        )?
                    {
                        continue;
                    }
                    partition_columns_published = false;
                    // A column of a user type needs USAGE on it (PostgreSQL's
                    // aclcheck in ATExecAddColumn), as CREATE TABLE does.
                    if !*if_not_exists || schema.column(&ident_value(&column_def.name)).is_none() {
                        let column = column_schema_from_def(self.db_ref(), column_def)?;
                        self.ensure_user_type_usage(column.user_type.as_ref())?;
                    }
                    self.capture_table_state_undo(&table, &schema)?;
                    if !self.alter_table_add_generated_column(
                        &table,
                        &mut schema,
                        column_def,
                        *if_not_exists,
                    )? {
                        let expression_default =
                            if schema.column(&ident_value(&column_def.name)).is_none() {
                                self.catalog_cast_default_backfill(&table, column_def)?
                            } else {
                                None
                            };
                        let adds_generated =
                            schema.column(&ident_value(&column_def.name)).is_none()
                                && column_def.options.iter().any(|option| {
                                    matches!(
                                        option.option,
                                        ColumnOption::Generated {
                                            generation_expr: Some(_),
                                            ..
                                        }
                                    )
                                });
                        alter_table_add_column(
                            self.ddl_rows()?,
                            &table,
                            &mut schema,
                            column_def,
                            *if_not_exists,
                            expression_default,
                        )?;
                        if adds_generated {
                            // Existing rows take the generated value, as in
                            // PostgreSQL's table rewrite.
                            let mut records = self.db_ref().scan_collection(&table)?;
                            self.materialize_generated_columns(&table, &schema, &mut records)?;
                            for record in records {
                                self.db_mut()?.insert(&table, record)?;
                            }
                        }
                    }
                }
                AlterTableOperation::AddConstraint {
                    constraint,
                    not_valid,
                } => {
                    // Only the FK shape is inspected here: the general
                    // converter rejects forms this path handles specially
                    // (PRIMARY KEY USING INDEX), and gating must not change
                    // which constraints are accepted.
                    if let TableConstraint::ForeignKey(foreign_key) = constraint {
                        self.require_reference_privilege(
                            &table,
                            &[ConstraintSchema::ForeignKey {
                                constraint_id: String::new(),
                                name: String::new(),
                                columns: Vec::new(),
                                foreign_table: relation_name(&foreign_key.foreign_table)?,
                                referred_columns: Vec::new(),
                                on_delete: ForeignKeyAction::NoAction,
                                on_update: ForeignKeyAction::NoAction,
                                validated: true,
                                deferrable: false,
                                initially_deferred: false,
                            }],
                        )?;
                    }
                    if let (TableConstraint::ForeignKey(foreign_key), false) =
                        (constraint, *not_valid)
                    {
                        let name = foreign_key
                            .name
                            .as_ref()
                            .map(ident_value)
                            .unwrap_or_else(|| table.clone());
                        crate::schema_meta::guard_foreign_key_targets(
                            self.db_ref(),
                            &[(name, relation_name(&foreign_key.foreign_table)?)],
                        )?;
                    }
                    self.capture_table_state_undo(&table, &schema)?;
                    let constraints_before = schema.constraints.len();
                    if let Some((old_index_name, new_index_name)) = alter_table_add_constraint(
                        self.db_mut()?,
                        &table,
                        &mut schema,
                        constraint,
                        *not_valid,
                    )? {
                        if !self.rename_session_index(&old_index_name, &new_index_name, &table)? {
                            return Err(SqlError::InvalidSql(format!(
                                "index \"{old_index_name}\" does not exist"
                            )));
                        }
                    }
                    if schema.partitioning.is_some() {
                        let added = schema.constraints
                            [constraints_before.min(schema.constraints.len())..]
                            .to_vec();
                        self.propagate_partition_checks(&schema, &added, *not_valid)?;
                    }
                    schema_dirty = true;
                }
                AlterTableOperation::DropConstraint {
                    if_exists, name, ..
                } if schema
                    .temporal_foreign_keys
                    .iter()
                    .any(|foreign_key| foreign_key.name == ident_value(name)) =>
                {
                    let _ = if_exists;
                    self.capture_table_state_undo(&table, &schema)?;
                    let dropped = ident_value(name);
                    schema
                        .temporal_foreign_keys
                        .retain(|foreign_key| foreign_key.name != dropped);
                    schema_dirty = true;
                }
                AlterTableOperation::DropConstraint {
                    if_exists, name, ..
                } => {
                    self.capture_table_state_undo(&table, &schema)?;
                    if let Some(index_name) = alter_table_drop_constraint(
                        &table,
                        &mut schema,
                        &ident_value(name),
                        *if_exists,
                    )? {
                        self.drop_session_index(&index_name, Some(&table))?;
                    }
                    schema_dirty = true;
                }
                AlterTableOperation::RenameConstraint { old_name, new_name } => {
                    self.capture_table_state_undo(&table, &schema)?;
                    if let Some((old_index_name, new_index_name)) = alter_table_rename_constraint(
                        &table,
                        &mut schema,
                        &ident_value(old_name),
                        &ident_value(new_name),
                    )? {
                        if !self.rename_session_index(&old_index_name, &new_index_name, &table)? {
                            return Err(SqlError::InvalidSql(format!(
                                "index \"{old_index_name}\" does not exist"
                            )));
                        }
                    }
                    schema_dirty = true;
                }
                AlterTableOperation::ValidateConstraint { name } => {
                    let validating = ident_value(name);
                    let targets = schema
                        .constraints
                        .iter()
                        .filter_map(|constraint| match constraint {
                            ConstraintSchema::ForeignKey {
                                name,
                                foreign_table,
                                validated: false,
                                ..
                            } if *name == validating => Some((name.clone(), foreign_table.clone())),
                            _ => None,
                        })
                        .collect::<Vec<_>>();
                    crate::schema_meta::guard_foreign_key_targets(self.db_ref(), &targets)?;
                    self.capture_table_state_undo(&table, &schema)?;
                    alter_table_validate_constraint(
                        self.db_ref(),
                        &table,
                        &mut schema,
                        &ident_value(name),
                    )?;
                    schema_dirty = true;
                }
                AlterTableOperation::DropColumn {
                    column_names,
                    if_exists,
                    drop_behavior,
                    ..
                } => {
                    for column in column_names {
                        let column_name = ident_value(column);
                        if schema.column(&column_name).is_some()
                            && partition::key_references_column(&schema, &column_name)
                        {
                            return Err(SqlError::data_exception(
                                "42P16",
                                format!(
                                    "cannot drop column \"{column_name}\" because it is part of the partition key of relation \"{}\"",
                                    catalog_display_name(&table)
                                ),
                                Some(column_name.clone()),
                            ));
                        }
                        self.guard_indexed_partition_column_change(&schema, &column_name, true)?;
                        if !*if_exists || schema.column(&column_name).is_some() {
                            self.ensure_table_row_type_change_allowed(&schema)?;
                        }
                        let owned_sequence = schema
                            .column(&column_name)
                            .and_then(|column| column.default_sequence.clone());
                        let dependent_statistics =
                            self.prepare_column_drop(&table, &schema, &column_name)?;
                        if let Some(column) = schema.column(&column_name) {
                            let column = column.name.clone();
                            handle_policy_column_drop(
                                &mut schema,
                                &column,
                                matches!(
                                    drop_behavior,
                                    Some(sqlparser::ast::DropBehavior::Cascade)
                                ),
                            )?;
                        }
                        alter_table_drop_column(
                            self.ddl_rows()?,
                            &table,
                            &mut schema,
                            &column_name,
                            *if_exists,
                            &dependent_statistics,
                        )?;
                        self.change_column_privileges(&table, &column_name, None)?;
                        if let Some(sequence_name) = owned_sequence {
                            if load_sequence(self.db_ref(), &sequence_name)?.is_some_and(
                                |sequence| {
                                    sequence.owned_by_table.as_deref() == Some(table.as_str())
                                        && sequence.owned_by_column.as_deref().is_some_and(
                                            |owner_column| {
                                                owner_column.eq_ignore_ascii_case(&column_name)
                                            },
                                        )
                                },
                            ) {
                                self.delete_session_sequence(&sequence_name)?;
                            }
                        }
                    }
                }
                AlterTableOperation::RenameColumn {
                    old_column_name,
                    new_column_name,
                } => {
                    let old_column = ident_value(old_column_name);
                    let new_column = ident_value(new_column_name);
                    self.guard_indexed_partition_column_change(&schema, &old_column, false)?;
                    let previous_schema = schema.clone();
                    let attribute_index = previous_schema
                        .columns
                        .iter()
                        .filter(|column| !column.hidden)
                        .position(|column| column.name.eq_ignore_ascii_case(&old_column));
                    let owned_sequence = schema
                        .column(&old_column)
                        .and_then(|column| column.default_sequence.clone());
                    let mut original_statistics = Vec::new();
                    let mut updated_statistics = Vec::new();
                    if !oracle::is_oracle_database(self.db_ref())? {
                        // Match the same actual column the physical rename
                        // resolves, before the schema or its rows change.
                        if let Some(index) = drop_column_index(&schema, &old_column) {
                            let actual = &schema.columns[index].name;
                            (original_statistics, updated_statistics) =
                                crate::stats_ext::rename_expression_statistics_column(
                                    self.db_ref(),
                                    &schema,
                                    actual,
                                    &new_column,
                                )?
                                .into_iter()
                                .unzip();
                        }
                    }
                    self.capture_table_state_with_statistics_undo(
                        &table,
                        &schema,
                        &original_statistics,
                    )?;
                    if let Some(column) = schema.column(&old_column) {
                        let column = column.name.clone();
                        rename_policy_column_references(&mut schema, &column, &new_column)?;
                    }
                    alter_table_rename_column(
                        self.db_mut()?,
                        &table,
                        &mut schema,
                        &old_column,
                        &new_column,
                        updated_statistics,
                    )?;
                    self.change_column_privileges(&table, &old_column, Some(&new_column))?;
                    if let Some(index) = attribute_index {
                        self.apply_table_row_type_change(
                            &previous_schema,
                            &schema,
                            &CompositeAttributeMutation::Rename {
                                index,
                                name: new_column.clone(),
                            },
                        )?;
                    }
                    if let Some(sequence_name) = owned_sequence {
                        let mut sequence = load_sequence_required(self.db_ref(), &sequence_name)?;
                        if sequence.owned_by_table.as_deref() == Some(table.as_str())
                            && sequence
                                .owned_by_column
                                .as_deref()
                                .is_some_and(|column| column.eq_ignore_ascii_case(&old_column))
                        {
                            sequence.owned_by_column = Some(new_column);
                            self.save_session_sequence(&sequence)?;
                        }
                    }
                }
                AlterTableOperation::RenameTable { table_name } => {
                    let target = match table_name {
                        RenameTableNameKind::To(name) | RenameTableNameKind::As(name) => name,
                    };
                    let parts = object_name_parts(target);
                    let [new_name] = parts.as_slice() else {
                        return Err(SqlError::InvalidSql(
                            "RENAME TO requires an unqualified table name".into(),
                        ));
                    };
                    // RENAME changes the relation's name inside its existing
                    // namespace. Resolving a new unqualified relation would
                    // instead select public and cross the schema boundary.
                    let new_table =
                        relation_name_from_parts(&[schema.schema_name.clone(), new_name.clone()])?;
                    if load_user_type(self.db_ref(), &schema.schema_name, new_name)?.is_some() {
                        return Err(SqlError::data_exception(
                            "42710",
                            format!("type \"{new_name}\" already exists"),
                            Some(new_name.clone()),
                        ));
                    }
                    rename_table::apply(self, &table, &new_table, &mut schema)?;
                    table = new_table;
                }
                AlterTableOperation::AlterColumn { column_name, op } => {
                    let column_name = ident_value(column_name);
                    if let AlterColumnOperation::SetDataType {
                        data_type, using, ..
                    } = op
                    {
                        self.alter_table_set_column_type(
                            &table,
                            &mut schema,
                            &column_name,
                            data_type,
                            using.as_ref(),
                        )?;
                    } else {
                        if (schema.partitioning.is_some() || schema.partition_of.is_some())
                            && matches!(
                                op,
                                AlterColumnOperation::SetDefault { .. }
                                    | AlterColumnOperation::DropDefault
                            )
                        {
                            self.alter_partition_column_default(&mut schema, &column_name, op)?;
                            continue;
                        }
                        let not_null_change = schema.partitioning.is_some()
                            && matches!(
                                op,
                                AlterColumnOperation::SetNotNull
                                    | AlterColumnOperation::DropNotNull
                            );
                        // SET NOT NULL reaches every partition (deepest
                        // first, so no partition is ever nullable under a
                        // NOT NULL parent); DROP NOT NULL follows the parent.
                        let descendants = if not_null_change {
                            partition::physical_tables(self.db_ref(), &schema)?
                                .into_iter()
                                .skip(1)
                                .collect::<Vec<_>>()
                        } else {
                            Vec::new()
                        };
                        if matches!(op, AlterColumnOperation::SetNotNull) {
                            for mut child in descendants.iter().rev().cloned() {
                                let child_name = child.name.clone();
                                self.capture_table_state_undo(&child_name, &child)?;
                                alter_table_alter_column(
                                    self.ddl_rows()?,
                                    &child_name,
                                    &mut child,
                                    &column_name,
                                    op,
                                )?;
                            }
                        }
                        self.capture_table_state_undo(&table, &schema)?;
                        alter_table_alter_column(
                            self.ddl_rows()?,
                            &table,
                            &mut schema,
                            &column_name,
                            op,
                        )?;
                        if matches!(op, AlterColumnOperation::DropNotNull) {
                            for mut child in descendants {
                                let child_name = child.name.clone();
                                self.capture_table_state_undo(&child_name, &child)?;
                                alter_table_alter_column(
                                    self.ddl_rows()?,
                                    &child_name,
                                    &mut child,
                                    &column_name,
                                    op,
                                )?;
                            }
                        }
                    }
                }
                AlterTableOperation::EnableRowLevelSecurity => {
                    self.capture_table_state_undo(&table, &schema)?;
                    schema.rls_enabled = true;
                    schema_dirty = true;
                }
                AlterTableOperation::SetOptionsParens { options }
                    if matches!(options.as_slice(), [SqlOption::KeyValue { key, .. }]
                        if key.value.eq_ignore_ascii_case(oracle::partitioning::OPTION)) =>
                {
                    // Lowered Oracle `MODIFY PARTITION BY`; not a native option.
                    if !oracle::preview_routine_language_enabled(self.db_ref())? {
                        return Err(SqlError::Unsupported(format!(
                            "table option {} requires the Oracle preview profile",
                            oracle::partitioning::OPTION
                        )));
                    }
                    let [SqlOption::KeyValue { value, .. }] = options.as_slice() else {
                        unreachable!()
                    };
                    let Expr::Value(ValueWithSpan {
                        value: Value::SingleQuotedString(metadata),
                        ..
                    }) = value
                    else {
                        return Err(SqlError::InvalidSql(
                            "partitioning metadata must be a string".into(),
                        ));
                    };
                    self.capture_table_state_undo(&table, &schema)?;
                    oracle::partitioning::apply_option(&mut schema, metadata)?;
                    schema_dirty = true;
                }
                AlterTableOperation::DisableRowLevelSecurity => {
                    // The enabled and forced flags are independent, matching
                    // pg_class.relrowsecurity / relforcerowsecurity.
                    self.capture_table_state_undo(&table, &schema)?;
                    schema.rls_enabled = false;
                    schema_dirty = true;
                }
                AlterTableOperation::ForceRowLevelSecurity => {
                    self.capture_table_state_undo(&table, &schema)?;
                    schema.rls_forced = true;
                    schema_dirty = true;
                }
                AlterTableOperation::NoForceRowLevelSecurity => {
                    self.capture_table_state_undo(&table, &schema)?;
                    schema.rls_forced = false;
                    schema_dirty = true;
                }
                AlterTableOperation::OwnerTo { new_owner } => {
                    self.capture_table_state_undo(&table, &schema)?;
                    let owner = match new_owner {
                        Owner::Ident(ident) => normalize_role_name(&ident_value(ident)),
                        Owner::CurrentRole | Owner::CurrentUser => {
                            current_user_from_gucs(&self.session_gucs)
                        }
                        Owner::SessionUser => session_user_from_gucs(&self.session_gucs),
                    };
                    ensure_known_role(&list_roles(self.db_ref())?, &owner)?;
                    // Same laundering primitive ALTER TYPE/FUNCTION already
                    // gate: you may only hand an object to a role you hold.
                    self.require_settable_new_owner(&owner, &format!("table {table}"))?;
                    schema.owner = Some(owner);
                    schema_dirty = true;
                }
                AlterTableOperation::DisableTrigger { name } => {
                    self.alter_table_set_trigger_enabled_mode(
                        &table,
                        name,
                        TriggerEnabledMode::Disabled,
                    )?;
                }
                AlterTableOperation::EnableTrigger { name } => {
                    self.alter_table_set_trigger_enabled_mode(
                        &table,
                        name,
                        TriggerEnabledMode::Origin,
                    )?;
                }
                AlterTableOperation::EnableReplicaTrigger { name } => {
                    self.alter_table_set_trigger_enabled_mode(
                        &table,
                        name,
                        TriggerEnabledMode::Replica,
                    )?;
                }
                AlterTableOperation::EnableAlwaysTrigger { name } => {
                    self.alter_table_set_trigger_enabled_mode(
                        &table,
                        name,
                        TriggerEnabledMode::Always,
                    )?;
                }
                other => {
                    return Err(SqlError::Unsupported(format!(
                        "ALTER TABLE operation {other} is not supported"
                    )));
                }
            }
        }

        if schema_dirty {
            save_schema(self.db_mut()?, &schema)?;
            for definition in unique_constraint_index_definitions_for_schema(&schema) {
                let exists = self
                    .db_ref()
                    .index_definitions()
                    .into_iter()
                    .any(|existing| {
                        existing.name.eq_ignore_ascii_case(&definition.name)
                            && unique_constraint_index_definition_matches(&existing, &definition)
                    });
                if !exists {
                    self.create_session_index(definition)?;
                }
            }
        }
        if schema.partitioning.is_some() && !partition_columns_published {
            sync_partition_children_from_parent(self.db_mut()?, &schema)?;
        }
        Ok(SqlResult::command("ALTER TABLE"))
    }

    pub(crate) fn alter_table_set_column_type(
        &mut self,
        table: &str,
        schema: &mut TableSchema,
        column_name: &str,
        data_type: &DataType,
        using: Option<&Expr>,
    ) -> Result<()> {
        let column_index = schema
            .columns
            .iter()
            .position(|column| column.name.eq_ignore_ascii_case(column_name))
            .ok_or_else(|| SqlError::UndefinedColumn {
                table: table.to_string(),
                column: column_name.to_string(),
            })?;
        if schema.partition_of.is_some() {
            return Err(SqlError::data_exception(
                "42P16",
                format!("cannot alter inherited column \"{column_name}\""),
                Some(column_name.to_string()),
            ));
        }
        if partition::key_references_column(schema, column_name) {
            return Err(SqlError::data_exception(
                "42P16",
                format!(
                    "cannot alter column \"{column_name}\" because it is part of the partition key of relation \"{table}\""
                ),
                Some(column_name.to_string()),
            ));
        }
        if let Some(generated) = schema.columns.iter().find(|column| {
            !column.name.eq_ignore_ascii_case(column_name)
                && column
                    .generated_expr
                    .as_deref()
                    .is_some_and(|expr| sql_contains_identifier(expr, column_name))
        }) {
            return Err(SqlError::Unsupported(format!(
                "cannot alter type of a column used by a generated column: column \"{column_name}\" is used by generated column \"{}\"",
                generated.name
            )));
        }
        self.ensure_table_row_type_change_allowed(schema)?;

        let previous_column = schema.columns[column_index].clone();
        let synthetic = ColumnDef {
            // The stored spelling is already resolved. Reconstructing an
            // unquoted identifier would rename a quoted column during TYPE.
            name: Ident::with_quote('"', previous_column.name.clone()),
            data_type: data_type.clone(),
            options: Vec::new(),
        };
        let mut updated_column = column_schema_from_def(self.db_ref(), &synthetic)?;
        if let Some(policy) = policies_referencing_column(schema, &previous_column.name)?.first() {
            return Err(SqlError::coded(
                "0A000",
                "cannot alter type of a column used in a policy definition",
                Some(format!(
                    "policy {} on table {} depends on column \"{}\"",
                    policy.name,
                    catalog_display_name(table),
                    previous_column.name
                )),
                None,
            ));
        }
        let source_metadata_only = using.is_none()
            && (oracle::temporal_columns::source(&updated_column).is_some()
                && oracle::temporal_columns::source(&previous_column).is_none_or(|source| {
                    Some(source) == oracle::temporal_columns::source(&updated_column)
                })
                || matches!(
                    updated_column.type_modifier,
                    Some(PgTypeModifier::OracleCharacterV1 { .. })
                ) && (matches!(
                    previous_column.type_modifier,
                    Some(PgTypeModifier::Character { .. })
                ) || previous_column.type_modifier == updated_column.type_modifier))
            && previous_column.user_type.is_none()
            && updated_column.user_type.is_none()
            && previous_column.pg_type == updated_column.pg_type
            && previous_column.catalog_typmod() == updated_column.catalog_typmod();
        if !source_metadata_only {
            self.ensure_column_type_view_dependencies_allow_change(table, column_name)?;
        }
        self.ensure_user_type_usage(updated_column.user_type.as_ref())?;
        updated_column.primary_key = previous_column.primary_key;
        updated_column.hidden = previous_column.hidden;
        updated_column.nullable = previous_column.nullable;
        updated_column.compression = previous_column.compression;
        updated_column.default_sequence = previous_column.default_sequence.clone();
        updated_column.default_value = previous_column.default_value.clone();
        updated_column.default_expr = previous_column.default_expr.clone();
        updated_column.generated_expr = previous_column.generated_expr.clone();
        updated_column.identity = previous_column.identity.clone();
        if updated_column.collation.is_none()
            && (pg_type_is_collatable(&updated_column.pg_type)
                || updated_column
                    .user_type
                    .as_ref()
                    .is_some_and(|user_type| user_type.scalar_collation_oid() != 0))
        {
            updated_column.collation = previous_column.collation.clone();
        }

        if using.is_none() && !column_assignment_cast_allowed(&previous_column, &updated_column) {
            return Err(SqlError::data_exception(
                "42804",
                format!(
                    "column \"{column_name}\" cannot be cast automatically to type {}",
                    updated_column.formatted_pg_type()
                ),
                Some(column_name.to_string()),
            ));
        }
        let blob_rewrite = oracle::lob_storage::is_column(&previous_column)
            || oracle::lob_storage::is_column(&updated_column);
        if blob_rewrite {
            if self.tx.is_some() || schema.partitioning.is_some() {
                return Err(SqlError::Unsupported("Oracle BLOB column reconciliation requires a quiescent, unpartitioned table outside an active transaction".into()));
            }
            if previous_column.pg_type != "bytea" || updated_column.pg_type != "bytea" {
                return Err(SqlError::Unsupported(
                    "Oracle BLOB column reconciliation requires binary source and target storage"
                        .into(),
                ));
            }
        }
        self.rewrite_altered_column_default(table, &previous_column, &mut updated_column)?;

        let mut updated_parent = schema.clone();
        updated_parent.columns[column_index] = updated_column;
        self.revalidate_altered_column_indexes(&previous_column, &mut updated_parent, column_name)?;

        let mut changes = vec![(schema.clone(), updated_parent.clone())];
        if schema.partitioning.is_some() {
            let mut pending = vec![schema.name.to_ascii_lowercase()];
            let candidates = list_schemas(self.db_ref())?;
            while let Some(parent_name) = pending.pop() {
                for child in &candidates {
                    let is_child = child.partition_of.as_ref().is_some_and(|partition| {
                        partition.parent_table.eq_ignore_ascii_case(&parent_name)
                    });
                    if !is_child
                        || changes
                            .iter()
                            .any(|(previous, _)| previous.name.eq_ignore_ascii_case(&child.name))
                    {
                        continue;
                    }
                    let parent = changes
                        .iter()
                        .find(|(previous, _)| previous.name.eq_ignore_ascii_case(&parent_name))
                        .map(|(_, updated)| updated)
                        .expect("partition parent queued after its type change");
                    let mut updated = schema_with_parent_inheritance(child.clone(), parent);
                    let child_index = updated
                        .columns
                        .iter()
                        .position(|column| column.name == previous_column.name)
                        .ok_or_else(|| SqlError::UndefinedColumn {
                            table: updated.name.clone(),
                            column: previous_column.name.clone(),
                        })?;
                    let previous_child_column = child.columns[child_index].clone();
                    let inherited_type = &parent.columns[column_index];
                    let child_column = &mut updated.columns[child_index];
                    child_column.pg_type = inherited_type.pg_type.clone();
                    child_column.user_type = inherited_type.user_type.clone();
                    child_column.collation = inherited_type.collation.clone();
                    child_column.type_modifier = inherited_type.type_modifier.clone();
                    child_column.array_ndims = inherited_type.array_ndims;
                    child_column.vector_dim = inherited_type.vector_dim;
                    self.rewrite_altered_column_default(
                        &child.name,
                        &previous_child_column,
                        child_column,
                    )?;
                    self.revalidate_altered_column_indexes(
                        &previous_column,
                        &mut updated,
                        column_name,
                    )?;
                    pending.push(child.name.to_ascii_lowercase());
                    changes.push((child.clone(), updated));
                }
            }
        }

        let rewrite = blob_rewrite
            || using.is_some()
            || column_type_change_requires_rewrite(
                &previous_column,
                &updated_parent.columns[column_index],
            );
        // TEXT and VARCHAR share one stored representation. Cast and validate
        // every current value against the requested length, but only stage
        // a physical rewrite if at least one value changes. An indexed
        // expression may depend on the declared type, so leave it to the
        // ordinary rewrite path.
        let same_string_storage = using.is_none()
            && !blob_rewrite
            && !oracle::is_oracle_database(self.db_ref())?
            && schema.partitioning.is_none()
            && previous_column.user_type.is_none()
            && updated_parent.columns[column_index].user_type.is_none()
            && matches!(previous_column.pg_type.as_str(), "text" | "varchar")
            && matches!(
                updated_parent.columns[column_index].pg_type.as_str(),
                "text" | "varchar"
            )
            && !previous_column.primary_key
            && schema.indexes.is_empty()
            && self
                .db_ref()
                .index_definitions()
                .iter()
                .all(|index| index.collection != table)
            && self.db_ref().collection_policy(table)?.is_none()
            && self.db_ref().mutation_policy(table)?.is_none();
        let retain_unchanged_rows = source_metadata_only || same_string_storage;
        let mut planned = Vec::with_capacity(changes.len());
        let mut unchanged_source_tables = BTreeSet::new();
        for (previous, updated) in changes {
            let mut records = self.ddl_rows()?.visible(&previous.name)?;
            let mut unchanged_source = retain_unchanged_rows;
            if rewrite {
                for record in &mut records {
                    let current = if oracle::lob_storage::is_column(&previous.columns[column_index])
                    {
                        oracle::lob_storage::read(record, &previous.name, column_name)?
                    } else {
                        record_column_value(record, &previous, column_name)
                    };
                    let original = retain_unchanged_rows.then(|| current.clone());
                    let value = if let Some(expr) = using {
                        self.eval_target_record_expr(
                            &previous.name,
                            &previous.name,
                            &previous,
                            record,
                            expr,
                        )?
                        .ok_or_else(|| {
                            SqlError::Unsupported(format!(
                                "unsupported ALTER COLUMN TYPE USING expression {expr}"
                            ))
                        })?
                    } else if matches!(current, SqlValue::Null) {
                        SqlValue::Null
                    } else {
                        current
                    };
                    let value = if matches!(value, SqlValue::Null) {
                        SqlValue::Null
                    } else {
                        cast_value_to_column_type(value, &updated.columns[column_index])?
                    };
                    if original.as_ref() == Some(&value) {
                        continue;
                    }
                    unchanged_source = false;
                    if previous.columns[column_index].primary_key {
                        let mut fields = record_fields_for_schema(record, &previous);
                        fields.insert(column_name.to_string(), value);
                        *record = record_from_fields_with_db(
                            self.db_ref(),
                            &previous.name,
                            Some(&updated),
                            fields,
                        )?;
                    } else {
                        set_record_column(record, Some(&updated), column_name, value)?;
                    }
                }
            }
            self.validate_planned_alter_record_constraints(&updated, &records)?;
            if unchanged_source {
                unchanged_source_tables.insert(previous.name.clone());
            }
            planned.push((previous, updated, records));
        }
        self.validate_planned_alter_foreign_keys(&planned)?;

        if schema.partitioning.is_some() {
            self.publish_partition_schema_change(&planned)?;
            *schema = updated_parent;
            return Ok(());
        }

        for (previous, _, _) in &planned {
            if unchanged_source_tables.contains(&previous.name) {
                // Validated metadata-only changes need a catalog undo entry,
                // not a copy of the table's rows.
                if self.tx.is_some() {
                    self.ddl_undo.push(DdlUndo::RestoreSchema {
                        schema: previous.clone(),
                    });
                }
            } else {
                self.capture_table_state_undo(&previous.name, previous)?;
            }
        }
        let snapshots = planned
            .iter()
            .map(|(previous, _, _)| {
                let records = if unchanged_source_tables.contains(&previous.name) {
                    None
                } else {
                    Some(self.db_ref().scan_collection(&previous.name)?)
                };
                Ok((previous.name.clone(), previous.clone(), records))
            })
            .collect::<Result<Vec<_>>>()?;
        let apply_result = (|| -> Result<()> {
            for (previous, updated, records) in &planned {
                if blob_rewrite {
                    let old_column = &previous.columns[column_index];
                    let mut old_ids = Vec::new();
                    if oracle::lob_storage::is_column(old_column) {
                        for record in self.db_ref().scan_collection(&previous.name)? {
                            if let SqlValue::OracleLob(blob) = oracle::lob_storage::read(
                                &record,
                                &previous.name,
                                &old_column.name,
                            )? {
                                if let Some(descriptor) = blob.stored_descriptor() {
                                    old_ids.push(descriptor.value_id);
                                }
                            }
                        }
                    }
                    oracle::lob_storage::rewrite_column(
                        self.db_mut()?,
                        &previous.name,
                        old_column,
                        updated,
                        records.clone(),
                        old_ids,
                    )?;
                    continue;
                }
                if unchanged_source_tables.contains(&previous.name) {
                    save_schema(self.db_mut()?, updated)?;
                    continue;
                }
                let updated_ids = records
                    .iter()
                    .map(|record| record.id.clone())
                    .collect::<BTreeSet<_>>();
                let mut rows = self.ddl_rows()?;
                for record in records {
                    rows.store(&previous.name, record.clone())?;
                }
                let pending_upserts = rows
                    .tx
                    .as_deref()
                    .map(|tx| {
                        tx.pending_records(&previous.name)
                            .iter()
                            .map(|record| record.id.clone())
                            .collect::<BTreeSet<_>>()
                    })
                    .unwrap_or_default();
                if let Some(id) = pending_upserts.iter().find(|id| !updated_ids.contains(*id)) {
                    rows.remove_replaced(&previous.name, id)?;
                }
                for old in rows.db.scan_collection(&previous.name)? {
                    if updated_ids.contains(&old.id) {
                        continue;
                    }
                    // A row this transaction deleted stays deleted at COMMIT.
                    if !pending_upserts.contains(&old.id)
                        && rows.tx.as_deref().is_some_and(|tx| {
                            tx.has_pending_write_for_record(&previous.name, &old.id)
                        })
                    {
                        continue;
                    }
                    rows.remove_replaced(&previous.name, &old.id)?;
                }
                save_schema(self.db_mut()?, updated)?;
            }
            Ok(())
        })();
        if let Err(error) = apply_result {
            for (name, previous, records) in snapshots.into_iter().rev() {
                if let Some(records) = records {
                    restore_table_state(self.db_mut()?, &name, &previous, records, Vec::new())?;
                } else {
                    save_schema(self.db_mut()?, &previous)?;
                }
            }
            return Err(error);
        }
        *schema = updated_parent;
        Ok(())
    }

    pub(crate) fn validate_planned_alter_record_constraints(
        &self,
        schema: &TableSchema,
        records: &[Record],
    ) -> Result<()> {
        let check_engine = self.sql_engine();
        validate_record_batch_local_constraints(
            &schema.name,
            schema,
            records,
            Some(&check_engine),
        )?;
        for arbiter in unique_arbiters_for_table(self.db_ref(), &schema.name, schema).iter() {
            let mut seen = BTreeSet::new();
            for record in records {
                let values = unique_key_values(record, schema, &arbiter.key);
                if arbiter.skips_null_key(&values) || !arbiter.applies_to(record)? {
                    continue;
                }
                let key = typed_unique_key_label(schema, &arbiter.key, &values)?;
                if !seen.insert(key) {
                    return Err(unique_key_violation(
                        schema,
                        &arbiter.name,
                        &arbiter.key,
                        &values,
                    ));
                }
            }
        }
        for constraint in &schema.constraints {
            let ConstraintSchema::Exclusion {
                name,
                equal_columns,
                range,
                predicate,
                ..
            } = constraint
            else {
                continue;
            };
            let predicate = exclusion_predicate_expr(predicate)?;
            validate_exclusion_record_pairs(
                &schema.name,
                schema,
                name,
                equal_columns,
                range,
                predicate.as_ref(),
                records,
                false,
            )?;
        }
        Ok(())
    }

    pub(crate) fn rewrite_altered_column_default(
        &mut self,
        table: &str,
        previous: &ColumnSchema,
        updated: &mut ColumnSchema,
    ) -> Result<()> {
        if previous.default_expr.is_none()
            && previous.default_value.is_none()
            && previous.default_sequence.is_none()
        {
            return Ok(());
        }
        if !column_assignment_cast_allowed(previous, updated) {
            return Err(SqlError::data_exception(
                "42804",
                format!(
                    "default for column \"{}\" cannot be cast automatically to type {}",
                    previous.name,
                    updated.formatted_pg_type()
                ),
                Some(table.to_string()),
            ));
        }
        if let Some(value) = previous.default_value.clone() {
            updated.default_value = Some(cast_value_to_column_type(value, updated)?);
        }
        if previous.default_sequence.is_some()
            && !matches!(updated.pg_type.as_str(), "int2" | "int4" | "int8")
        {
            return Err(SqlError::data_exception(
                "42804",
                format!(
                    "default for column \"{}\" cannot be cast automatically to type {}",
                    previous.name,
                    updated.formatted_pg_type()
                ),
                Some(table.to_string()),
            ));
        }
        Ok(())
    }

    pub(crate) fn revalidate_altered_column_indexes(
        &self,
        previous_column: &ColumnSchema,
        schema: &mut TableSchema,
        column_name: &str,
    ) -> Result<()> {
        let schema_snapshot = schema.clone();
        for index in &mut schema.indexes {
            let expressions = if index.source_expressions.is_empty() {
                index
                    .expression
                    .split(',')
                    .map(str::trim)
                    .map(str::to_string)
                    .collect::<Vec<_>>()
            } else {
                index.source_expressions.clone()
            };
            for (position, expression) in expressions.iter().enumerate() {
                let Ok(expr) = Self::parse_default_expr(expression) else {
                    continue;
                };
                if !sql_contains_identifier(expression, column_name) {
                    continue;
                }
                let Some(pg_type) = projected_expr_pg_type(&expr, Some(&schema_snapshot)) else {
                    continue;
                };
                let Some(current) = index.operator_classes.get(position).cloned() else {
                    continue;
                };
                let previous_default = pg_default_opclass_for_type(
                    self.db_ref(),
                    &index.access_method,
                    &previous_column.pg_type,
                )?;
                if previous_default.is_some_and(|default| {
                    current
                        .rsplit('.')
                        .next()
                        .is_some_and(|name| name == default.name)
                }) {
                    let next = pg_default_opclass_for_type(
                        self.db_ref(),
                        &index.access_method,
                        &pg_type,
                    )?
                    .ok_or_else(|| {
                        SqlError::undefined_object(format!(
                            "data type {pg_type} has no default operator class for access method \"{}\"",
                            index.access_method
                        ))
                    })?;
                    index.operator_classes[position] = next.name.to_string();
                } else if pg_opclass_named_for_type(
                    self.db_ref(),
                    &index.access_method,
                    &pg_type,
                    &current,
                )?
                .is_none()
                {
                    return Err(SqlError::data_exception(
                        "42804",
                        format!("operator class \"{current}\" does not accept data type {pg_type}"),
                        Some(pg_type),
                    ));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn validate_planned_alter_foreign_keys(
        &self,
        planned: &[(TableSchema, TableSchema, Vec<Record>)],
    ) -> Result<()> {
        let mut schemas = list_schemas(self.db_ref())?;
        for (_, updated, _) in planned {
            if let Some(schema) = schemas
                .iter_mut()
                .find(|schema| schema.name.eq_ignore_ascii_case(&updated.name))
            {
                *schema = updated.clone();
            }
        }
        let changed = planned
            .iter()
            .map(|(_, updated, _)| updated.name.to_ascii_lowercase())
            .collect::<BTreeSet<_>>();

        for local_schema in &schemas {
            for constraint in &local_schema.constraints {
                let ConstraintSchema::ForeignKey {
                    name,
                    columns,
                    foreign_table,
                    referred_columns,
                    ..
                } = constraint
                else {
                    continue;
                };
                if !changed.contains(&local_schema.name.to_ascii_lowercase())
                    && !changed.contains(&foreign_table.to_ascii_lowercase())
                {
                    continue;
                }
                let foreign_schema = schemas
                    .iter()
                    .find(|schema| schema.name.eq_ignore_ascii_case(foreign_table))
                    .ok_or_else(|| foreign_key_violation(&local_schema.name, name))?;
                for (local, referred) in columns.iter().zip(referred_columns) {
                    let local_column = local_schema.column(local).ok_or_else(|| {
                        SqlError::InvalidSql(format!(
                            "foreign key constraint \"{name}\" references a missing column"
                        ))
                    })?;
                    let foreign_column = foreign_schema.column(referred).ok_or_else(|| {
                        SqlError::InvalidSql(format!(
                            "foreign key constraint \"{name}\" references a missing column"
                        ))
                    })?;
                    validate_foreign_key_type_pair(
                        name,
                        local,
                        local_column,
                        referred,
                        foreign_column,
                    )?;
                }

                let local_records = planned
                    .iter()
                    .find(|(_, updated, _)| updated.name.eq_ignore_ascii_case(&local_schema.name))
                    .map(|(_, _, records)| records.clone())
                    .unwrap_or(self.db_ref().scan_collection(&local_schema.name)?);
                let foreign_records = planned
                    .iter()
                    .find(|(_, updated, _)| updated.name.eq_ignore_ascii_case(foreign_table))
                    .map(|(_, _, records)| records.clone())
                    .unwrap_or(self.db_ref().scan_collection(foreign_table)?);
                for record in local_records {
                    let key = record_column_values(&record, local_schema, columns);
                    if key.iter().all(|value| matches!(value, SqlValue::Null)) {
                        continue;
                    }
                    let mut found = false;
                    for foreign_record in &foreign_records {
                        let foreign_key =
                            record_column_values(foreign_record, foreign_schema, referred_columns);
                        if typed_column_values_not_distinct(
                            foreign_schema,
                            referred_columns,
                            &foreign_key,
                            &key,
                        )? {
                            found = true;
                            break;
                        }
                    }
                    if !found {
                        return Err(foreign_key_missing_violation(
                            &local_schema.name,
                            local_schema,
                            name,
                            columns,
                            &key,
                            foreign_table,
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) fn ensure_column_type_view_dependencies_allow_change(
        &self,
        table: &str,
        column_name: &str,
    ) -> Result<()> {
        for view in list_views(self.db_ref())? {
            // Stored SQL uses logical, possibly qualified names. The physical
            // collection name for a non-public schema is not a SQL token.
            let references_table = view_dependencies::relations(&view.query_sql)?.contains(table);
            if references_table && sql_contains_identifier(&view.query_sql, column_name) {
                return Err(SqlError::Unsupported(format!(
                    "cannot alter type of a column used by view or rule: view {} depends on column \"{column_name}\"",
                    view.name
                )));
            }
        }
        Ok(())
    }

    pub(crate) fn alter_table_add_generated_column(
        &mut self,
        table: &str,
        schema: &mut TableSchema,
        column_def: &ColumnDef,
        if_not_exists: bool,
    ) -> Result<bool> {
        let serial_type = serial_type(&column_def.data_type);
        let identity = identity_options(column_def)?;
        if serial_type.is_none() && identity.is_none() {
            return Ok(false);
        }

        let mut column = column_schema_from_def(self.db_ref(), column_def)?;
        self.ensure_user_type_usage(column.user_type.as_ref())?;
        if schema.column(&column.name).is_some() {
            if if_not_exists {
                return Ok(true);
            }
            return Err(SqlError::InvalidSql(format!(
                "column \"{}\" of relation \"{table}\" already exists",
                column.name
            )));
        }
        if identity.is_some() && !matches!(column.pg_type.as_str(), "int2" | "int4" | "int8") {
            return Err(SqlError::invalid_parameter_value(
                "identity column type must be smallint, integer, or bigint",
            ));
        }

        let sequence_name = sequence_name_for_column(table, &column.name);
        let mut sequence = if let Some(serial_type) = serial_type {
            SequenceSchema::new_typed(sequence_name.clone(), serial_type, 1)
        } else {
            let (_, options) = identity.clone().expect("generated column kind checked");
            sequence_from_options(sequence_name.clone(), &column.pg_type, options)?
        };
        sequence.owned_by_table = Some(table.to_string());
        sequence.owned_by_column = Some(column.name.clone());

        column.nullable = false;
        column.default_sequence = Some(sequence_name.clone());
        column.default_value = None;
        column.default_expr = None;
        column.identity = identity.map(|(kind, _)| kind);

        self.create_session_sequence_if_missing(sequence, false)?;
        let mut records = self.db_ref().scan_collection(table)?;
        let values = self.nextvals(&sequence_name, records.len())?;
        let mut updated_schema = schema.clone();
        updated_schema.add_column(column.clone());
        for (record, value) in records.iter_mut().zip(values) {
            set_record_column(
                record,
                Some(&updated_schema),
                &column.name,
                SqlValue::Int(value),
            )?;
            self.db_mut()?.insert(table, record.clone())?;
        }
        save_schema(self.db_mut()?, &updated_schema)?;
        *schema = updated_schema;
        Ok(true)
    }

    pub(crate) fn alter_table_set_trigger_enabled_mode(
        &mut self,
        table: &str,
        name: &Ident,
        mode: TriggerEnabledMode,
    ) -> Result<()> {
        let trigger_name = ident_value(name);
        if matches!(
            mode,
            TriggerEnabledMode::Origin | TriggerEnabledMode::Disabled
        ) && (trigger_name.eq_ignore_ascii_case("all")
            || trigger_name.eq_ignore_ascii_case("user"))
        {
            for mut trigger in list_triggers(self.db_ref())?
                .into_iter()
                .filter(|trigger| trigger.table_name.eq_ignore_ascii_case(table))
            {
                trigger.set_enabled_mode(mode);
                self.save_session_trigger(&trigger)?;
            }
            // `ALL` also covers the internal foreign-key triggers, which only
            // a superuser may disable (PostgreSQL's rule); `USER` never does.
            if trigger_name.eq_ignore_ascii_case("all") && self.current_user_is_superuser()? {
                let disabled = mode == TriggerEnabledMode::Disabled;
                if let Some(mut schema) = load_schema(self.db_ref(), table)? {
                    if schema.referential_checks_disabled != disabled {
                        schema.referential_checks_disabled = disabled;
                        save_schema(self.db_mut()?, &schema)?;
                    }
                }
            }
            return Ok(());
        }

        let mut trigger = load_trigger(self.db_ref(), table, &trigger_name)?.ok_or_else(|| {
            SqlError::InvalidSql(format!(
                "trigger \"{trigger_name}\" for relation \"{table}\" does not exist"
            ))
        })?;
        trigger.set_enabled_mode(mode);
        self.save_session_trigger(&trigger)
    }

    pub(crate) fn execute_create_policy(
        &mut self,
        create_policy: &CreatePolicy,
    ) -> Result<SqlResult> {
        let table = relation_name(&create_policy.table_name)?;
        // CR-4: an ungated CREATE POLICY let any user attach a permissive
        // `USING (true)` policy to someone else's RLS table.
        self.require_policy_table_ownership(&table, "CREATE POLICY")?;
        let mut schema = load_schema(self.db_ref(), &table)?
            .ok_or_else(|| SqlError::InvalidCollection(table.clone()))?;
        let name = ident_value(&create_policy.name);
        if schema.policies.iter().any(|existing| existing.name == name) {
            return Err(duplicate_policy(&table, &name));
        }
        let command = match create_policy.command {
            None | Some(CreatePolicyCommand::All) => PolicyCommand::All,
            Some(CreatePolicyCommand::Select) => PolicyCommand::Select,
            Some(CreatePolicyCommand::Insert) => PolicyCommand::Insert,
            Some(CreatePolicyCommand::Update) => PolicyCommand::Update,
            Some(CreatePolicyCommand::Delete) => PolicyCommand::Delete,
        };
        validate_policy_clauses(
            command,
            create_policy.using.is_some(),
            create_policy.with_check.is_some(),
        )?;
        let using_expr = create_policy
            .using
            .as_ref()
            .map(|expr| self.validated_policy_expression(&schema, expr))
            .transpose()?;
        let check_expr = create_policy
            .with_check
            .as_ref()
            .map(|expr| self.validated_policy_expression(&schema, expr))
            .transpose()?;
        let roles = self.policy_roles_from_owners(create_policy.to.as_deref())?;
        schema.policies.push(PolicySchema {
            name,
            command,
            using_expr,
            check_expr,
            permissive: !matches!(
                create_policy.policy_type,
                Some(CreatePolicyType::Restrictive)
            ),
            enforced: true,
            roles,
        });
        self.save_session_schema(&schema)?;
        Ok(SqlResult::command("CREATE POLICY"))
    }

    pub(crate) fn execute_alter_policy(&mut self, alter_policy: &AlterPolicy) -> Result<SqlResult> {
        let table = relation_name(&alter_policy.table_name)?;
        self.require_policy_table_ownership(&table, "ALTER POLICY")?;
        let mut schema = load_schema(self.db_ref(), &table)?
            .ok_or_else(|| SqlError::InvalidCollection(table.clone()))?;
        let name = ident_value(&alter_policy.name);
        let position = schema
            .policies
            .iter()
            .position(|policy| policy.name == name)
            .ok_or_else(|| missing_policy(&table, &name))?;
        match &alter_policy.operation {
            AlterPolicyOperation::Rename { new_name } => {
                let new_name = ident_value(new_name);
                if schema.policies.iter().any(|policy| policy.name == new_name) {
                    return Err(duplicate_policy(&table, &new_name));
                }
                schema.policies[position].name = new_name;
            }
            AlterPolicyOperation::Apply {
                to,
                using,
                with_check,
            } => {
                let command = schema.policies[position].command;
                validate_policy_clauses(
                    command,
                    using.is_some() || schema.policies[position].using_expr.is_some(),
                    with_check.is_some() || schema.policies[position].check_expr.is_some(),
                )?;
                if let Some(using) = using {
                    schema.policies[position].using_expr =
                        Some(self.validated_policy_expression(&schema, using)?);
                }
                if let Some(with_check) = with_check {
                    schema.policies[position].check_expr =
                        Some(self.validated_policy_expression(&schema, with_check)?);
                }
                if to.is_some() {
                    schema.policies[position].roles =
                        self.policy_roles_from_owners(to.as_deref())?;
                }
            }
        }
        self.save_session_schema(&schema)?;
        Ok(SqlResult::command("ALTER POLICY"))
    }

    pub(crate) fn execute_drop_policy(&mut self, drop_policy: &DropPolicy) -> Result<SqlResult> {
        let table = relation_name(&drop_policy.table_name)?;
        // Dropping the isolating policy is as powerful as adding a permissive
        // one, so it needs the same gate.
        self.require_policy_table_ownership(&table, "DROP POLICY")?;
        let mut schema = load_schema(self.db_ref(), &table)?
            .ok_or_else(|| SqlError::InvalidCollection(table.clone()))?;
        let name = ident_value(&drop_policy.name);
        // Policies have no dependents, so CASCADE and RESTRICT are both no-ops.
        let original_len = schema.policies.len();
        schema.policies.retain(|policy| policy.name != name);
        if schema.policies.len() == original_len && !drop_policy.if_exists {
            return Err(missing_policy(&table, &name));
        }
        if schema.policies.len() == original_len {
            crate::statement_context::report_notice(
                None,
                "00000",
                format!(
                    "policy \"{name}\" for relation \"{}\" does not exist, skipping",
                    object_name(&drop_policy.table_name)?
                ),
            );
            return Ok(SqlResult::command("DROP POLICY"));
        }
        self.save_session_schema(&schema)?;
        Ok(SqlResult::command("DROP POLICY"))
    }

    fn require_policy_table_ownership(&self, table: &str, action: &str) -> Result<()> {
        self.require_table_ownership(table, action)
            .map_err(|error| match error {
                SqlError::BicDb(BicDbError::Authorization(_)) => SqlError::data_exception(
                    "42501",
                    format!(
                        "must be owner of table {}",
                        relation_name_for_message(table)
                    ),
                    None,
                ),
                error => error,
            })
    }

    pub(crate) fn validated_policy_expression(
        &self,
        schema: &TableSchema,
        expr: &Expr,
    ) -> Result<String> {
        if expr_contains_aggregate(expr) {
            return Err(SqlError::data_exception(
                "42803",
                "aggregate functions are not allowed in policy expressions",
                None,
            ));
        }
        validate_policy_expression_columns(schema, expr)?;
        let text = format!("({})", crate::sql_text::sql_text(expr));
        // Guarantee the stored text round-trips through the policy-expression
        // parser used at enforcement time.
        parse_policy_expression(&text)?;
        Ok(text)
    }

    pub(crate) fn policy_roles_from_owners(&self, to: Option<&[Owner]>) -> Result<Vec<String>> {
        let Some(owners) = to else {
            return Ok(default_policy_roles());
        };
        let known_roles = list_roles(self.db_ref())?;
        let mut roles = Vec::new();
        for owner in owners {
            let role = match owner {
                Owner::Ident(ident) => normalize_role_name(&ident_value(ident)),
                Owner::CurrentRole | Owner::CurrentUser => {
                    current_user_from_gucs(&self.session_gucs)
                }
                Owner::SessionUser => session_user_from_gucs(&self.session_gucs),
            };
            if role != "public" {
                ensure_known_role(&known_roles, &role)?;
            }
            if !roles.contains(&role) {
                roles.push(role);
            }
        }
        if roles.is_empty() {
            return Ok(default_policy_roles());
        }
        Ok(roles)
    }

    /// The recognized `DO $carrier_*$` blocks are provisioning shortcuts that
    /// write the privilege store directly, so none of the statement-level
    /// gates apply to them. They are only ever issued by role-sql
    /// provisioning, which runs as a superuser.
    fn require_superuser_for_provisioning_block(&self, block: &str) -> Result<()> {
        if self.current_user_is_superuser()? {
            return Ok(());
        }
        Err(SqlError::BicDb(BicDbError::Authorization(format!(
            "must be superuser to run the {block} provisioning block"
        ))))
    }

    pub(crate) fn execute_raw_do_ddl(&mut self, sql: &str) -> Result<Option<SqlResult>> {
        let (head, _) = trim_leading_sql_comments_with_offset(sql.trim());
        if strip_prefix_ci(head, "DO ").is_some() && split_sql_statements(head).len() != 1 {
            // Anonymous-block recognizers own one statement. Let the batch
            // dispatcher preserve the block and execute its following SQL.
            return Ok(None);
        }
        let normalized = normalize_sql(sql);
        if normalized.starts_with("do $carrier_revoke_relations$")
            && normalized.contains("from pg_catalog.pg_class as class")
            && normalized.contains("revoke all on table %s from public, carrier_app")
        {
            // This block deletes EVERY table grant to public/carrier_app in
            // one shot, straight through the privilege store rather than via
            // REVOKE, so the grantor gate never sees it. Provisioning-only:
            // require the authority that provisioning runs with.
            self.require_superuser_for_provisioning_block("carrier_revoke_relations")?;
            let revocations = list_privileges(self.db_ref())?
                .into_iter()
                .filter(|privilege| {
                    privilege.object_type == PrivilegeObjectType::Table
                        && (privilege.grantee.eq_ignore_ascii_case("public")
                            || privilege.grantee.eq_ignore_ascii_case("carrier_app"))
                })
                .collect::<Vec<_>>();
            for privilege in revocations {
                self.delete_session_privilege(&privilege)?;
            }
            return Ok(Some(SqlResult::command("DO")));
        }
        if normalized.starts_with("do $carrier_runtime_role$")
            && normalized.contains("target_role constant text :=")
            && normalized.contains("execute format('create role %i ")
        {
            // Carrier's runtime-role block loops over CREATE/ALTER ROLE with
            // PL/pgSQL retry handlers for PostgreSQL's cluster-global catalog
            // race. BicDB's role store has no such race, so the block reduces
            // to one CREATE or ALTER ROLE with the flags it names.
            self.require_superuser_for_provisioning_block("carrier_runtime_role")?;
            let block = parse_raw_do_carrier_runtime_role(sql)?;
            let exists = list_roles(self.db_ref())?
                .iter()
                .any(|role| role.name.eq_ignore_ascii_case(&block.role));
            let verb = if exists { "ALTER" } else { "CREATE" };
            self.execute(&format!(
                "{verb} ROLE \"{}\" {}",
                block.role.replace('"', "\"\""),
                block.options
            ))?;
            return Ok(Some(SqlResult::command("DO")));
        }
        if normalized.starts_with("do $carrier_context_key$")
            && normalized.contains("insert into carrier_private.context_signing_keys")
            && normalized.contains("current_setting('carrier.context_signing_key', true)")
        {
            let supplied_key = self
                .session_gucs
                .get("carrier.context_signing_key")
                .filter(|key| key.len() >= 32)
                .ok_or_else(|| {
                    SqlError::BicDb(BicDbError::Authorization(
                        "set transaction-local carrier.context_signing_key to at least 32 random bytes before applying role-sql"
                            .to_string(),
                    ))
                })?
                .clone();
            self.execute(&format!(
                "INSERT INTO carrier_private.context_signing_keys \
                 (key_id, secret, installed_at) VALUES (1, {}, clock_timestamp()) \
                 ON CONFLICT (key_id) DO UPDATE SET secret = EXCLUDED.secret, \
                 installed_at = EXCLUDED.installed_at",
                pg_quote_literal(&supplied_key)
            ))?;
            return Ok(Some(SqlResult::command("DO")));
        }
        if normalized.starts_with("do $carrier_context_crypto$")
            && normalized.contains("public.hmac(bytea, bytea, text)")
            && normalized.contains("public.digest(bytea, text)")
        {
            // hmac/digest are extension-provided BicDB builtins, not catalog
            // routines, and execute with no relation authority of their own.
            return Ok(Some(SqlResult::command("DO")));
        }
        if let Some(block) = parse_raw_do_carrier_function_dependency_grants(sql)? {
            self.require_superuser_for_provisioning_block("carrier_function_dependency_grants")?;
            let previous = list_privileges(self.db_ref())?;
            let result = apply_carrier_function_dependency_grants(self.db_mut()?, &block.role);
            if self.tx.is_some() {
                for grant in list_privileges(self.db_ref())? {
                    if !previous.contains(&grant) {
                        self.ddl_undo.push(DdlUndo::DeletePrivilege { grant });
                    }
                }
            }
            result?;
            return Ok(Some(SqlResult::command("DO")));
        }
        if let Some(block) = parse_raw_do_relation_compatibility(sql)? {
            for (legacy, canonical) in block.relation_pairs {
                let legacy_exists = load_schema(self.db_ref(), &legacy)?.is_some()
                    || load_view(self.db_ref(), &legacy)?.is_some();
                let canonical_exists = load_schema(self.db_ref(), &canonical)?.is_some()
                    || load_view(self.db_ref(), &canonical)?.is_some();
                if !canonical_exists {
                    if !legacy_exists {
                        return Err(SqlError::InvalidSql(format!(
                            "cannot establish canonical relation {canonical}: legacy relation {legacy} is also missing"
                        )));
                    }
                    self.execute(&format!(
                        "ALTER TABLE public.{legacy} RENAME TO {canonical}"
                    ))?;
                }
                if load_schema(self.db_ref(), &legacy)?.is_none()
                    && load_view(self.db_ref(), &legacy)?.is_none()
                {
                    self.execute(&format!(
                        "CREATE VIEW public.{legacy} WITH (security_invoker = true) AS SELECT * FROM public.{canonical}"
                    ))?;
                }
            }
            return Ok(Some(SqlResult::command("DO")));
        }
        if let Some(block) = parse_raw_do_compatibility_view_grants(sql)? {
            if list_roles(self.db_ref())?
                .iter()
                .any(|role| role.name.eq_ignore_ascii_case(&block.role))
            {
                for view in block.views {
                    self.execute(&format!(
                        "GRANT SELECT, INSERT, UPDATE, DELETE ON public.{view} TO {}",
                        block.role
                    ))?;
                }
            }
            return Ok(Some(SqlResult::command("DO")));
        }
        match parse_raw_do_if_exists_ddl(sql) {
            Ok(Some(block)) => {
                let mut should_execute = true;
                for guard in &block.guards {
                    let rows = self.sql_engine().execute(&guard.exists_sql)?.rows;
                    let exists = !rows.is_empty();
                    should_execute &= if guard.negated { !exists } else { exists };
                }
                if should_execute {
                    self.execute(&block.ddl)?;
                }
                return Ok(Some(SqlResult::command("DO")));
            }
            Ok(None) => return Ok(None),
            // Not the IF-EXISTS shape: run the body as a real anonymous
            // PLpgSQL block through the routine interpreter — the same
            // machinery stored procedures and triggers execute with, so
            // DECLARE, FOR ... IN query LOOP, IF, and EXECUTE all behave.
            Err(_) => {}
        }
        let Some(body) = raw_do_block_body(sql)? else {
            return Ok(None);
        };
        let language = raw_do_block_language(sql)?.unwrap_or_else(|| "plpgsql".into());
        oracle::validate_routine_language(self.db_ref(), &language)?;
        let oracle_block =
            oracle::preview_routine_language_version(&language).is_some_and(|version| version >= 6);
        if language != "plpgsql" && !oracle_block {
            return Err(SqlError::UnsupportedPlpgsqlFeature(format!(
                "DO language {language} is not supported"
            )));
        }
        let _lobs = oracle::lobs::Scope::new(
            oracle::preview_routine_language_version(&language).is_some_and(|v| v >= 29),
        );
        let _number_formats = oracle::number_formats::Scope::new(
            oracle::preview_routine_language_version(&language)
                .is_some_and(|version| version >= 24),
        );
        let _context = oracle::session_context::Scope::new(
            oracle::preview_routine_language_version(&language)
                .is_some_and(|version| version >= 22),
        );
        let _multisets = oracle::collections::multisets::Scope::new(
            oracle::preview_routine_language_version(&language)
                .is_some_and(|version| version >= 21),
        );
        let _collections = oracle::collections::RoutineScope::new(
            oracle::preview_routine_language_version(&language)
                .is_some_and(|version| version >= 19),
        );
        let _grammar = oracle::syntax::Scope::new(
            oracle::preview_routine_language_version(&language).is_some_and(|v| v >= 13),
        );
        let _dynamic = oracle::dynamic_sql::Scope::new(
            oracle::preview_routine_language_version(&language).is_some_and(|v| v >= 16),
        );
        let (mut declarations, mut statements, mut exception_handlers) = {
            let _dialect = routines::PostgresDialectScope::new(!oracle_block);
            parse_plpgsql_body(&body)?
        };
        routines::parameterized_cursors::validate_capabilities(
            &language,
            &declarations,
            &statements,
            &exception_handlers,
        )?;
        let mut oracle_error_diagnostics = None;
        if oracle_block {
            oracle::routine_arithmetic::prepare_local_declarations(&mut declarations)?;
            routines::nested_blocks::prepare_declared_types(
                &mut statements,
                &mut exception_handlers,
            )?;
            let schema = oracle::preview_schema(
                self.db_ref(),
                self.session_gucs.get("search_path").map(String::as_str),
                &session_user_from_gucs(&self.session_gucs),
            )?
            .unwrap_or_else(default_schema_name);
            if oracle::preview_routine_language_version(&language).is_some_and(|v| v >= 25) {
                oracle::output::lower(&mut statements, &mut exception_handlers)?;
            }
            if oracle::lobs::enabled() {
                oracle::lobs::lower(&mut statements, &mut exception_handlers)?;
            }
            if oracle::preview_routine_language_version(&language).is_some_and(|v| v >= 14) {
                oracle::errors::lower(&mut statements, &mut exception_handlers)?;
                oracle_error_diagnostics = oracle::errors::prepare_diagnostics(
                    &mut [],
                    &mut declarations,
                    &mut statements,
                    &mut exception_handlers,
                );
            }
            oracle::routines::bind_block_namespace(
                Some(self.db_ref()),
                &mut declarations,
                &mut statements,
                &mut exception_handlers,
                &schema,
                oracle::preview_routine_language_version(&language).is_some_and(|v| v >= 12),
            )?;
            oracle::routines::lower_datetime_trunc(
                &mut [],
                &mut declarations,
                &mut statements,
                &mut exception_handlers,
            );
            oracle::routine_arithmetic::lower(
                self.db_ref(),
                false,
                oracle::collections::routine_constructors_enabled().then_some(schema.as_str()),
                oracle::preview_routine_language_version(&language)
                    .is_some_and(|version| version >= 23),
                oracle::preview_routine_language_version(&language)
                    .is_some_and(|version| version >= 20),
                true,
                oracle::preview_routine_language_version(&language)
                    .is_some_and(|version| version >= 7),
                oracle::preview_routine_language_version(&language)
                    .is_some_and(|version| version >= 8),
                oracle::preview_routine_language_version(&language)
                    .is_some_and(|version| version >= 9),
                oracle::preview_routine_language_version(&language)
                    .is_some_and(|version| version >= 28),
                oracle::preview_routine_language_version(&language)
                    .is_some_and(|version| version >= 10),
                oracle::preview_routine_language_version(&language)
                    .is_some_and(|version| version >= 11),
                oracle::preview_routine_language_version(&language)
                    .is_some_and(|version| version >= 27),
                &mut [],
                &mut declarations,
                &mut statements,
                &mut exception_handlers,
            )?;
        }
        if !oracle_block {
            if let Some(path) = crate::search_path::active_path() {
                crate::search_path::bind_routine_parts(
                    self.db_ref(),
                    &mut [],
                    &mut declarations,
                    &mut statements,
                    &mut exception_handlers,
                    &path,
                );
            }
        }
        let symbols = routine_symbol_names(&[], &declarations, &statements, &exception_handlers);
        bind_routine_expressions(
            &[],
            !oracle_block,
            &symbols,
            &mut declarations,
            &mut statements,
            &mut exception_handlers,
            crate::routine_overloads::user_function_names(self.db_ref())?,
        );
        let lines = routines::extract_routine_lines(&mut statements, &mut exception_handlers);
        let owns_transaction = self.tx.is_none()
            && (routine_declarations_may_write(&declarations)
                || routine_block_may_write(&statements)
                || routine_handlers_may_write(&exception_handlers));
        if owns_transaction {
            self.execute("BEGIN")?;
        }
        // Anonymous blocks own temporary AST nodes. Do not cache them under a
        // surrounding stored routine's stable IR identity.
        let previous_defer = self.defer_commit;
        self.defer_commit |= oracle_block;
        let previous_ir = self.current_routine_ir.take();
        let previous_owned = std::mem::replace(&mut self.ir_owned_statement, false);
        let result = (|| {
            let mut frame = RoutineFrame::new_with_symbols(&[], &[], &symbols)?;
            if !oracle_block {
                frame.context_label = Some(Arc::from("PL/pgSQL function inline_code_block"));
                frame.lines = lines.0.clone();
            }
            frame.oracle_statement_rollback = oracle_block;
            frame.oracle_procedural_evaluation = oracle_block;
            frame.oracle_error_diagnostics = oracle_error_diagnostics;
            let template =
                RoutineFrameTemplate::build_with_declarations(&[], &symbols, &declarations);
            frame.assignment_types = template.assignment_types;
            frame.oracle_dates = template.oracle_dates;
            self.initialize_routine_frame(&mut frame, &declarations)?;
            self.execute_routine_block(&mut frame, &statements, &exception_handlers)?;
            if owns_transaction {
                self.fire_deferred_row_triggers()?;
            }
            Ok(())
        })();
        self.defer_commit = previous_defer;
        self.current_routine_ir = previous_ir;
        self.ir_owned_statement = previous_owned;
        match result {
            Ok(()) => {
                if owns_transaction && !self.defer_commit {
                    self.commit()?;
                }
            }
            Err(error) => {
                if owns_transaction {
                    self.execute("ROLLBACK")?;
                }
                return Err(error);
            }
        }
        Ok(Some(SqlResult::command("DO")))
    }

    pub(crate) fn execute_create_index_on_relation(
        &mut self,
        create_index: &CreateIndex,
    ) -> Result<SqlResult> {
        self.create_index_on_relation(create_index, false)
    }

    pub(super) fn create_index_on_relation(
        &mut self,
        create_index: &CreateIndex,
        partition_only: bool,
    ) -> Result<SqlResult> {
        if create_index.concurrently {
            return Err(concurrent_index_creation_error(self.tx.is_some()));
        }
        let table = relation_name(&create_index.table_name)?;
        // Building an index changes the storage and write cost of someone
        // else's relation, so it takes that relation's authority.
        self.require_table_ownership(&table, "create an index on it")?;
        let Some(mut schema) = load_schema(self.db_ref(), &table)? else {
            if let Some(mut view) = load_view(self.db_ref(), &table)? {
                if !view.materialized {
                    return Err(SqlError::Unsupported(
                        "indexes on logical views are not supported".to_string(),
                    ));
                }
                if !oracle::is_oracle_database(self.db_ref())? {
                    validate_index_columns(create_index, &view.columns)?;
                }
                let index_name = create_index
                    .name
                    .as_ref()
                    .map(index_relation_name)
                    .transpose()?
                    .unwrap_or_else(|| format!("idx_{}_{}", table, view.indexes.len() + 1));

                let namespace = relation_catalog_namespace(self.db_ref(), &view.name)?;
                if self.require_index_target_namespace(
                    &namespace,
                    &index_name,
                    create_index.if_not_exists,
                )? {
                    return Ok(SqlResult::command("CREATE INDEX"));
                }
                if !self
                    .db_ref()
                    .index_definitions()
                    .iter()
                    .any(|definition| definition.name == index_name)
                    && !view.indexes.iter().any(|index| index.name == index_name)
                {
                    require_unused_relation_oid(
                        self.db_ref(),
                        secondary_index_oid(
                            &relation_schema_name(&create_index.table_name),
                            &index_name,
                        ),
                    )?;
                }
                if view.indexes.iter().any(|index| index.name == index_name) {
                    if create_index.if_not_exists {
                        return Ok(SqlResult::command("CREATE INDEX"));
                    }
                    return Err(SqlError::InvalidSql(format!(
                        "index `{index_name}` already exists"
                    )));
                }
                view.indexes.push(IndexSchema {
                    name: index_name,
                    expression: create_index
                        .columns
                        .iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                        .join(", "),
                    source_expressions: Vec::new(),
                    operator_classes: create_index
                        .columns
                        .iter()
                        .filter_map(|column| {
                            column.operator_class.as_ref().map(ToString::to_string)
                        })
                        .collect(),
                    internal_index_names: Vec::new(),
                    collations: create_index
                        .columns
                        .iter()
                        .map(|column| index_expr_collation_oid(&view.columns, &column.column.expr))
                        .collect::<Result<Vec<_>>>()?,
                    unique: create_index.unique,
                    access_method: index_access_method_name(create_index.using.as_ref())
                        .to_string(),
                    metadata_only: true,
                    predicate: None,
                    partition_parent: None,
                    partition_only: false,
                    included_columns: Vec::new(),
                });
                save_view(self.db_mut()?, &view)?;
                return Ok(SqlResult::command("CREATE INDEX"));
            }
            return Err(SqlError::InvalidCollection(table.clone()));
        };
        let citext_column = crate::citext::create_index_column(&schema, create_index)?;
        if !oracle::is_oracle_database(self.db_ref())? {
            validate_index_columns(create_index, &schema.columns)?;
        }
        if !schema.virtual_generated_columns.is_empty() {
            // PostgreSQL 18 computes virtual columns on read and cannot
            // index them, in a key or an expression alike.
            let mut references_virtual = false;
            let _ = sqlparser::ast::visit_expressions(create_index, |expr| {
                let name = match expr {
                    Expr::Identifier(ident) => Some(ident_value(ident)),
                    Expr::CompoundIdentifier(parts) => parts.last().map(ident_value),
                    _ => None,
                };
                if name.is_some_and(|name| schema.virtual_generated_columns.contains(&name)) {
                    references_virtual = true;
                }
                std::ops::ControlFlow::<()>::Continue(())
            });
            if references_virtual {
                return Err(SqlError::Unsupported(
                    "indexes on virtual generated columns are not supported".to_string(),
                ));
            }
        }
        let index_name = create_index
            .name
            .as_ref()
            .map(|name| {
                // An index on a temporary table lives in the temporary
                // schema, so it can repeat a permanent index's name.
                match object_name_parts(name).as_slice() {
                    [index] if crate::search_path::is_temp_schema(&schema.schema_name) => {
                        super::partition_indexes::local_table_index_name(&schema, index)
                    }
                    _ => index_relation_name(name),
                }
            })
            .transpose()?
            .map_or_else(
                || {
                    // PostgreSQL's ChooseIndexName: <table>_<columns>_idx.
                    let expression = create_index
                        .columns
                        .iter()
                        .map(crate::sql_text::sql_text)
                        .collect::<Vec<_>>()
                        .join(", ");
                    let name = self.choose_default_index_name(&schema, &expression)?;
                    super::partition_indexes::local_table_index_name(&schema, &name)
                },
                Ok,
            )?;
        let pending_full_text = if partition_only {
            None
        } else {
            self.owned_pending_full_text_build(create_index, &schema, &table, &index_name)?
        };
        if pending_full_text.is_none()
            && self.require_index_target_namespace(
                &schema.schema_name,
                &index_name,
                create_index.if_not_exists,
            )?
        {
            return Ok(SqlResult::command("CREATE INDEX"));
        }
        // The unfinished Core definition does not yet have a SQL catalog OID.
        if pending_full_text.is_some()
            || (!self
                .db_ref()
                .index_definitions()
                .iter()
                .any(|definition| definition.name == index_name)
                && !schema.indexes.iter().any(|index| index.name == index_name))
        {
            require_unused_relation_oid(
                self.db_ref(),
                secondary_index_oid(&schema.schema_name, &index_name),
            )?;
        }

        let expression = create_index
            .columns
            .iter()
            .map(crate::sql_text::sql_text)
            .collect::<Vec<_>>()
            .join(", ");
        let collations = create_index
            .columns
            .iter()
            .map(|column| index_expr_collation_oid(&schema.columns, &column.column.expr))
            .collect::<Result<Vec<_>>>()?;
        if schema.indexes.iter().any(|index| index.name == index_name) {
            if create_index.if_not_exists {
                crate::statement_context::relation_exists_skipping(&index_name);
                return Ok(SqlResult::command("CREATE INDEX"));
            }
            return Err(SqlError::InvalidSql(format!(
                "index `{index_name}` already exists"
            )));
        }
        // Index names share the schema's relation namespace: IF NOT EXISTS
        // skips when the name is taken by an index on another table too.
        if create_index.if_not_exists
            && self
                .db_ref()
                .index_definitions()
                .iter()
                .any(|definition| definition.name == index_name)
        {
            crate::statement_context::relation_exists_skipping(&index_name);
            return Ok(SqlResult::command("CREATE INDEX"));
        }
        if partition_only
            && (citext_column.is_some()
                || !matches!(
                    create_index.using,
                    None | Some(sqlparser::ast::IndexType::BTree)
                )
                || !create_index.with.is_empty()
                || !create_index.index_options.is_empty()
                || !create_index.alter_options.is_empty()
                || create_index.nulls_distinct == Some(false))
        {
            return Err(SqlError::Unsupported(
                "partitioned CREATE INDEX ON ONLY supports B-tree keys and default index options"
                    .into(),
            ));
        }
        if let Some(column) = citext_column {
            let collations = vec![column.collation_oid()];
            let column = column.name.clone();
            return self.with_statement_transaction(|session| {
                session.create_session_citext_index(IndexDefinition {
                    nulls_not_distinct: false,
                    name: index_name.clone(),
                    collection: table,
                    fields: vec![IndexField::MetadataPath(vec![column])],
                    unique: true,
                    kind: IndexKind::BTree,
                    predicate: None,
                    exclusion: None,
                })?;
                schema.indexes.push(IndexSchema {
                    name: index_name,
                    expression,
                    source_expressions: Vec::new(),
                    operator_classes: Vec::new(),
                    internal_index_names: Vec::new(),
                    collations,
                    unique: true,
                    access_method: "btree".into(),
                    metadata_only: false,
                    predicate: None,
                    partition_parent: None,
                    partition_only: false,
                    included_columns: Vec::new(),
                });
                session.save_session_schema(&schema)?;
                Ok(SqlResult::command("CREATE INDEX"))
            });
        }
        let access_method = index_access_method_name(create_index.using.as_ref()).to_string();
        if access_method_oid(&access_method) == 0 {
            return Err(SqlError::undefined_object(format!(
                "access method \"{access_method}\" does not exist"
            )));
        }
        if create_index.unique && access_method == "hash" {
            return Err(SqlError::Unsupported(
                "access method \"hash\" does not support unique indexes".to_string(),
            ));
        }
        let geometric_types = create_index
            .columns
            .iter()
            .map(|column| projected_expr_pg_type(&column.column.expr, Some(&schema)))
            .collect::<Vec<_>>();
        if geometric_types
            .iter()
            .flatten()
            .any(|pg_type| is_geometric_type(Some(pg_type)))
        {
            if create_index.unique && matches!(access_method.as_str(), "gist" | "spgist" | "brin") {
                return Err(SqlError::Unsupported(format!(
                    "access method \"{access_method}\" does not support unique indexes"
                )));
            }
            if geometric_types.iter().any(|pg_type| {
                pg_type
                    .as_deref()
                    .is_none_or(|pg_type| !is_geometric_type(Some(pg_type)))
            }) {
                return Err(SqlError::Unsupported(
                    "mixed planar geometric and non-geometric index columns are not supported"
                        .to_string(),
                ));
            }
            for (column, pg_type) in create_index.columns.iter().zip(&geometric_types) {
                let pg_type = pg_type.as_deref().unwrap_or("unknown");
                let default_opclass = geometric_index_default_opclass(&access_method, pg_type)
                    .ok_or_else(|| {
                        SqlError::undefined_object(format!(
                            "data type {pg_type} has no default operator class for access method \"{access_method}\""
                        ))
                    })?;
                if let Some(operator_class) = column.operator_class.as_ref() {
                    let operator_class = operator_class.to_string();
                    if !geometric_index_opclass_supported(&access_method, pg_type, &operator_class)
                    {
                        return Err(SqlError::data_exception(
                            "42804",
                            format!(
                                "operator class \"{operator_class}\" does not accept data type {pg_type}"
                            ),
                            Some(pg_type.to_string()),
                        ));
                    }
                } else if default_opclass.is_empty() {
                    unreachable!("validated geometric index has a default operator class");
                }
            }
        }
        let trigram = create_index.columns.iter().any(|column| {
            column
                .operator_class
                .as_ref()
                .is_some_and(|class| class.to_string().rsplit('.').next() == Some("gin_trgm_ops"))
        });
        if trigram
            && (access_method != "gin" || create_index.unique || create_index.columns.len() != 1)
        {
            return Err(SqlError::Unsupported(
                "gin_trgm_ops requires one non-unique GIN text expression".into(),
            ));
        }
        let mut selected_operator_classes = Vec::with_capacity(create_index.columns.len());
        for column in &create_index.columns {
            let Some(pg_type) = projected_expr_pg_type(&column.column.expr, Some(&schema)) else {
                continue;
            };
            let spelling = column.operator_class.as_ref().map(ToString::to_string);
            let class = bind_index_operator_class(
                self.db_ref(),
                &access_method,
                &pg_type,
                spelling.as_deref(),
            )?;
            selected_operator_classes.push(spelling.unwrap_or_else(|| class.name.to_string()));
        }
        if let Some(pg_type) = create_index.columns.iter().find_map(|column| {
            type_without_comparison_operators(
                projected_expr_pg_type(&column.column.expr, Some(&schema)).as_deref(),
            )
        }) {
            return Err(SqlError::undefined_object(format!(
                "data type {pg_type} has no default operator class for access method \"{access_method}\""
            )));
        }
        if access_method == "spgist" {
            if create_index.columns.len() > 1 {
                return Err(SqlError::Unsupported(
                    "access method \"spgist\" does not support multicolumn indexes".to_string(),
                ));
            }
            if let Some(pg_type) = create_index
                .columns
                .first()
                .and_then(|column| projected_expr_pg_type(&column.column.expr, Some(&schema)))
                .filter(|pg_type| is_builtin_multirange_type(pg_type))
            {
                return Err(SqlError::undefined_object(format!(
                    "data type {pg_type} has no default operator class for access method \"spgist\""
                )));
            }
        }
        if is_executable_geometric_index(create_index, &schema) {
            let mut records = match self.tx.as_ref() {
                Some(tx) => tx.scan_collection(&table).map_err(SqlError::from)?,
                None => self
                    .db_ref()
                    .scan_collection(&table)
                    .map_err(SqlError::from)?,
            };
            let mut source_expressions = Vec::with_capacity(create_index.columns.len());
            let mut operator_classes = Vec::with_capacity(create_index.columns.len());
            let mut internal_index_names = Vec::with_capacity(create_index.columns.len());
            let mut projections = Vec::with_capacity(create_index.columns.len());
            for (position, column) in create_index.columns.iter().enumerate() {
                let expression_ast = column.column.expr.clone();
                let pg_type = projected_expr_pg_type(&expression_ast, Some(&schema))
                    .expect("executable geometric index has a known type");
                let projection = geometric_projection_field(&index_name, position);
                self.materialize_geometric_projection(
                    &table,
                    &schema,
                    &projection,
                    &expression_ast,
                    &pg_type,
                    &mut records,
                )?;
                source_expressions.push(crate::sql_text::sql_text(&expression_ast));
                operator_classes.push(
                    column
                        .operator_class
                        .as_ref()
                        .map(ToString::to_string)
                        .unwrap_or_else(|| {
                            geometric_index_default_opclass(&access_method, &pg_type)
                                .expect("validated geometric index opclass")
                                .to_string()
                        }),
                );
                internal_index_names.push(geometric_internal_index_name(&index_name, position));
                projections.push(projection);
            }
            if !records.is_empty() {
                self.insert_session_records(&table, records)?;
            }
            for (internal_name, projection) in internal_index_names.iter().zip(projections) {
                self.create_session_index(IndexDefinition {
                    nulls_not_distinct: false,
                    name: internal_name.clone(),
                    collection: table.clone(),
                    fields: vec![IndexField::MetadataPath(vec![projection])],
                    unique: false,
                    kind: IndexKind::Spatial,
                    predicate: None,
                    exclusion: None,
                })?;
            }
            schema.indexes.push(IndexSchema {
                name: index_name,
                expression,
                source_expressions,
                operator_classes,
                internal_index_names,
                collations,
                unique: false,
                access_method,
                metadata_only: false,
                predicate: None,
                partition_parent: None,
                partition_only: false,
                included_columns: Vec::new(),
            });
            self.save_session_schema(&schema)?;
            return Ok(SqlResult::command("CREATE INDEX"));
        }
        if is_executable_jsonb_index(create_index, &schema) {
            let expression_ast = create_index.columns[0].column.expr.clone();
            let mut records = match self.tx.as_ref() {
                Some(tx) => tx.scan_collection(&table).map_err(SqlError::from)?,
                None => self
                    .db_ref()
                    .scan_collection(&table)
                    .map_err(SqlError::from)?,
            };
            let projection = jsonb_projection_field(&index_name);
            self.materialize_inverted_projection(
                &table,
                &schema,
                &projection,
                &expression_ast,
                IndexKind::Jsonb,
                &mut records,
            )?;
            if !records.is_empty() {
                self.insert_session_records(&table, records)?;
            }
            self.create_session_index(IndexDefinition {
                nulls_not_distinct: false,
                name: index_name.clone(),
                collection: table.clone(),
                fields: vec![IndexField::MetadataPath(vec![projection])],
                unique: false,
                kind: IndexKind::Jsonb,
                predicate: None,
                exclusion: None,
            })?;
            schema.indexes.push(IndexSchema {
                name: index_name,
                expression,
                source_expressions: Vec::new(),
                operator_classes: selected_operator_classes.clone(),
                internal_index_names: Vec::new(),
                collations,
                unique: false,
                access_method,
                metadata_only: false,
                predicate: None,
                partition_parent: None,
                partition_only: false,
                included_columns: Vec::new(),
            });
            self.save_session_schema(&schema)?;
            return Ok(SqlResult::command("CREATE INDEX"));
        }
        if trigram || is_executable_array_index(create_index, &schema) {
            let expression_ast = create_index.columns[0].column.expr.clone();
            let mut records = match self.tx.as_ref() {
                Some(tx) => tx.scan_collection(&table).map_err(SqlError::from)?,
                None => self
                    .db_ref()
                    .scan_collection(&table)
                    .map_err(SqlError::from)?,
            };
            let projection = if trigram {
                format!("{TRIGRAM_PROJECTION_PREFIX}{index_name}")
            } else {
                array_projection_field(&index_name)
            };
            self.materialize_inverted_projection(
                &table,
                &schema,
                &projection,
                &expression_ast,
                IndexKind::Array,
                &mut records,
            )?;
            if !records.is_empty() {
                self.insert_session_records(&table, records)?;
            }
            self.create_session_index(IndexDefinition {
                nulls_not_distinct: false,
                name: index_name.clone(),
                collection: table.clone(),
                fields: vec![IndexField::MetadataPath(vec![projection])],
                unique: false,
                kind: IndexKind::Array,
                predicate: None,
                exclusion: None,
            })?;
            schema.indexes.push(IndexSchema {
                name: index_name,
                expression,
                source_expressions: if trigram {
                    vec![crate::sql_text::sql_text(&expression_ast)]
                } else {
                    Vec::new()
                },
                operator_classes: selected_operator_classes.clone(),
                internal_index_names: Vec::new(),
                collations,
                unique: false,
                access_method,
                metadata_only: false,
                predicate: None,
                partition_parent: None,
                partition_only: false,
                included_columns: Vec::new(),
            });
            self.save_session_schema(&schema)?;
            return Ok(SqlResult::command("CREATE INDEX"));
        }
        if is_executable_fts_index(create_index, &schema) {
            let expression_ast = create_index.columns[0].column.expr.clone();
            // Paged mode outside a transaction: write one compact doc-terms
            // blob per row and a pair of bounded sorted posting runs. The
            // checkpoint advances after every batch, so an interrupted CREATE
            // resumes strictly after the last durable pk. Posting-run sorting
            // and compression are engine-owned and parallel; SQL only
            // evaluates the declared expression for each bounded row batch.
            if self.tx.is_none() && self.db_ref().is_server_paged() {
                let (context, signature) = match pending_full_text {
                    Some(build) => build,
                    None => {
                        let context = super::raw_index_fts::FullTextBuildContext::capture(self)?;
                        let signature = context.source_signature(&expression_ast)?;
                        (context, signature)
                    }
                };
                let progress = self
                    .db_ref()
                    .prepare_sql_full_text_build(&index_name, &table, &signature)
                    .map_err(SqlError::from)?;
                if progress.needs_tokenization {
                    let batch_rows = (progress.memory_bytes / (64 * 1024)).clamp(64, 8_192);
                    let blob_budget = (progress.memory_bytes / 2).max(64 * 1024);
                    let mut sql_error = None;
                    let streamed = self
                        .db_ref()
                        .for_each_record_batch_after_cancellable(
                            &table,
                            progress.resume_after.as_deref(),
                            batch_rows,
                            &self.cancellation,
                            |batch| {
                                let tokenized = match self.parallel_full_text_doc_blobs(
                                    &table,
                                    &schema,
                                    &expression_ast,
                                    &batch,
                                    progress.workers,
                                    &context,
                                ) {
                                    Ok(blobs) => blobs,
                                    Err(error) => {
                                        sql_error = Some(error);
                                        return Ok(false);
                                    }
                                };
                                let mut blobs = Vec::new();
                                let mut blob_bytes = 0usize;
                                for (pk, blob) in tokenized {
                                    blob_bytes = blob_bytes
                                        .saturating_add(pk.len())
                                        .saturating_add(blob.len())
                                        .saturating_add(32);
                                    blobs.push((pk, blob));
                                    if blob_bytes >= blob_budget {
                                        self.db_ref()
                                            .append_full_text_build_batch(&index_name, &blobs)?;
                                        blobs.clear();
                                        blob_bytes = 0;
                                    }
                                }
                                self.db_ref()
                                    .append_full_text_build_batch(&index_name, &blobs)?;
                                Ok(true)
                            },
                        )
                        .map_err(SqlError::from)?;
                    if let Some(error) = sql_error {
                        return Err(error);
                    }
                    if !streamed {
                        return Err(SqlError::Unsupported(
                            "bounded full-text build requires server_paged storage".to_string(),
                        ));
                    }
                    self.db_ref()
                        .finish_full_text_tokenization(&index_name)
                        .map_err(SqlError::from)?;
                }
            } else {
                let mut records = match self.tx.as_ref() {
                    Some(tx) => tx.scan_collection(&table).map_err(SqlError::from)?,
                    None => self
                        .db_ref()
                        .scan_collection(&table)
                        .map_err(SqlError::from)?,
                };
                self.materialize_full_text_projection(
                    &table,
                    &schema,
                    &full_text_projection_field(&index_name),
                    &expression_ast,
                    &mut records,
                )?;
                if !records.is_empty() {
                    self.insert_session_records(&table, records)?;
                }
            }
            self.create_session_index(super::raw_index_fts::sql_full_text_index_definition(
                &table,
                &index_name,
            ))?;
            schema.indexes.push(IndexSchema {
                name: index_name,
                expression,
                source_expressions: Vec::new(),
                operator_classes: selected_operator_classes.clone(),
                internal_index_names: Vec::new(),
                collations,
                unique: create_index.unique,
                access_method,
                metadata_only: false,
                predicate: None,
                partition_parent: None,
                partition_only: false,
                included_columns: Vec::new(),
            });
            self.save_session_schema(&schema)?;
            return Ok(SqlResult::command("CREATE INDEX"));
        }
        let fields = match create_index
            .columns
            .iter()
            .map(|column| index_field_from_expr_for_schema(&schema, &column.column.expr))
            .collect::<Result<Vec<_>>>()
        {
            Ok(fields) => fields,
            // A catalog placeholder cannot enforce a uniqueness promise.
            Err(error) if create_index.unique || partition_only => return Err(error),
            Err(_) => {
                schema.indexes.push(IndexSchema {
                    name: index_name,
                    expression,
                    source_expressions: Vec::new(),
                    operator_classes: selected_operator_classes.clone(),
                    internal_index_names: Vec::new(),
                    collations,
                    unique: create_index.unique,
                    access_method,
                    metadata_only: true,
                    predicate: None,
                    partition_parent: None,
                    partition_only: false,
                    included_columns: Vec::new(),
                });
                self.save_session_schema(&schema)?;
                return Ok(SqlResult::command("CREATE INDEX"));
            }
        };
        let included_columns = create_index
            .include
            .iter()
            .map(ident_value)
            .collect::<Vec<_>>();
        if partition_only {
            let mut included = BTreeSet::new();
            for name in &included_columns {
                if !schema.column(name).is_some_and(|column| !column.hidden) {
                    return Err(SqlError::data_exception_public(
                        "42703",
                        format!("column \"{name}\" does not exist"),
                        None,
                    ));
                }
                if !included.insert(name) || create_index.columns.iter().any(|key| {
                    matches!(&key.column.expr, Expr::Identifier(ident) if ident_value(ident) == name.as_str())
                }) {
                    return Err(SqlError::invalid_parameter_value(
                        "included columns must not intersect with key columns",
                    ));
                }
            }

            let supported_keys = create_index.columns.iter().all(|key| {
                let expression = unwrap_nested_expr(&key.column.expr);
                let column = match expression {
                    Expr::Identifier(column) => {
                        return schema.column(&ident_value(column)).is_some()
                    }
                    Expr::Function(function)
                        if matches!(
                            object_name(&function.name).ok().as_deref(),
                            Some("lower" | "upper" | "pg_catalog.lower" | "pg_catalog.upper")
                        ) =>
                    {
                        let Some(args) = positional_function_args(&function.args) else {
                            return false;
                        };
                        match args.as_slice() {
                            [argument] => match unwrap_nested_expr(argument) {
                                Expr::Identifier(column) => column,
                                _ => return false,
                            },
                            _ => return false,
                        }
                    }
                    _ => return false,
                };
                schema
                    .column(&ident_value(column))
                    .is_some_and(|column| column.pg_type == "text")
            });
            if !supported_keys
                || fields.iter().any(|field| {
                    !matches!(
                        field,
                        IndexField::Id
                            | IndexField::MetadataPath(_)
                            | IndexField::Lower(_)
                            | IndexField::Upper(_)
                    )
                })
            {
                return Err(SqlError::Unsupported(
                    "partitioned CREATE INDEX ON ONLY requires executable B-tree keys".into(),
                ));
            }
            if let Some(predicate) = &create_index.predicate {
                partial_index_predicate(&schema, predicate)?;
            }
            schema.indexes.push(IndexSchema {
                name: index_name,
                expression,
                source_expressions: create_index
                    .columns
                    .iter()
                    .map(|column| crate::sql_text::sql_text(&column.column.expr))
                    .collect(),
                operator_classes: selected_operator_classes,
                internal_index_names: Vec::new(),
                collations,
                unique: create_index.unique,
                access_method,
                metadata_only: true,
                predicate: create_index
                    .predicate
                    .as_ref()
                    .map(crate::sql_text::sql_text),
                partition_parent: None,
                partition_only: true,
                included_columns,
            });
            self.save_session_schema(&schema)?;
            return Ok(SqlResult::command("CREATE INDEX"));
        }
        // A legacy scalar envelope without an ordered key cannot be silently
        // indexed as NULL. Require explicit type reconciliation before build.
        fn has_timestamp_day(field: &IndexField) -> bool {
            match field {
                IndexField::TimestampDay(_) => true,
                IndexField::Lower(inner)
                | IndexField::Upper(inner)
                | IndexField::OracleUpperV1(inner)
                | IndexField::OracleUpperNationalV1(inner)
                | IndexField::OracleLowerV1(inner)
                | IndexField::OracleLowerNationalV1(inner)
                | IndexField::Trim(inner)
                | IndexField::TrimTrailingSpaces(inner)
                | IndexField::Coalesce { field: inner, .. } => has_timestamp_day(inner),
                IndexField::FirstNonNull(fields) => fields.iter().any(has_timestamp_day),
                _ => false,
            }
        }
        if fields.iter().any(has_timestamp_day) {
            let records = match self.tx.as_ref() {
                Some(tx) => tx.scan_collection(&table).map_err(SqlError::from)?,
                None => self
                    .db_ref()
                    .scan_collection(&table)
                    .map_err(SqlError::from)?,
            };
            if records
                .iter()
                .any(|record| !bicdb_core::timestamp_day_index_inputs_supported(record, &fields))
            {
                return Err(SqlError::Unsupported("timestamp day index requires canonical ordered storage keys; reconcile source column types first".into()));
            }
        }
        // A non-unique index with an unsupported predicate can be a superset
        // of the requested keys. An invalid predicate still fails the DDL.
        let predicate = match create_index.predicate.as_ref() {
            Some(predicate) => match partial_index_predicate(&schema, predicate) {
                Ok(translated) => Some(translated),
                Err(SqlError::Unsupported(_)) if !create_index.unique => None,
                Err(error) => return Err(error),
            },
            None => None,
        };
        let predicate_text = predicate
            .as_ref()
            .and(create_index.predicate.as_ref())
            .map(crate::sql_text::sql_text);
        self.create_session_index(IndexDefinition {
            nulls_not_distinct: create_index.nulls_distinct == Some(false),
            name: index_name.clone(),
            collection: table.clone(),
            fields,
            unique: create_index.unique,
            kind: IndexKind::BTree,
            predicate,
            exclusion: None,
        })?;
        schema.indexes.push(IndexSchema {
            name: index_name,
            expression,
            source_expressions: Vec::new(),
            operator_classes: selected_operator_classes,
            internal_index_names: Vec::new(),
            collations,
            unique: create_index.unique,
            access_method,
            metadata_only: false,
            predicate: predicate_text,
            partition_parent: None,
            partition_only: false,
            included_columns,
        });
        self.save_session_schema(&schema)?;
        Ok(SqlResult::command("CREATE INDEX"))
    }

    /// USAGE on a user type named by a routine signature (`name`,
    /// `schema.name`, or either with `[]`). Built-in types need nothing.
    pub(crate) fn ensure_type_name_usage(&self, pg_type: &str) -> Result<()> {
        let base = pg_type.trim().trim_end_matches("[]").trim();
        let parts = sql_identifier_parts(base).unwrap_or_default();
        let (schema_name, name) = match parts.as_slice() {
            [name] => ("public".to_string(), name.clone()),
            [schema_name, name] => (schema_name.clone(), name.clone()),
            _ => return Ok(()),
        };
        let Some(user_type) = load_user_type(self.db_ref(), &schema_name, &name)? else {
            return Ok(());
        };
        if self.current_user_is_superuser()? {
            return Ok(());
        }
        let role = current_user_from_gucs(&self.session_gucs);
        if role_can_use_user_type(self.db_ref(), &role, &user_type)? {
            return Ok(());
        }
        Err(type_usage_denied(&user_type))
    }

    pub(crate) fn execute_create_function(
        &mut self,
        create_function: &CreateFunction,
    ) -> Result<SqlResult> {
        self.execute_create_function_with_leakproof(create_function, false)
    }

    pub(super) fn execute_create_function_with_leakproof(
        &mut self,
        create_function: &CreateFunction,
        leakproof: bool,
    ) -> Result<SqlResult> {
        if create_function.temporary {
            return Err(SqlError::Unsupported(
                "temporary functions are not supported".to_string(),
            ));
        }
        if create_function.or_alter {
            return Err(SqlError::Unsupported(
                "CREATE OR ALTER FUNCTION is not supported".to_string(),
            ));
        }
        // Routines key on the BARE name everywhere (routine_key, the raw
        // CREATE FUNCTION path, the raw trigger path, and the runtime fire
        // site). `relation_name` would hash a non-public schema into the
        // key, making this function invisible to every one of those — the
        // restored-trigger "function does not exist" failure.
        let _lobs = oracle::lobs::Scope::new(
            oracle::preview_routine_language_version(
                create_function
                    .language
                    .as_ref()
                    .map(ident_value)
                    .as_deref()
                    .unwrap_or("sql"),
            )
            .is_some_and(|v| v >= 29),
        );
        let (function_schema, name) =
            routine_creation_schema_and_name(&object_name(&create_function.name)?);
        // `CREATE FUNCTION pg_temp.f()` lives in the session's temporary
        // schema and ends with it.
        let function_schema = if function_schema == "pg_temp"
            || crate::search_path::is_temp_schema(&function_schema)
        {
            let temp = self.temp_schema_for_creation();
            if load_namespace(self.db_ref(), &temp)?.is_none() {
                self.create_session_namespace_if_missing(
                    NamespaceSchema {
                        dropped: false,
                        name: temp.clone(),
                        owner: current_user_from_gucs(&self.session_gucs),
                    },
                    true,
                )?;
            }
            temp
        } else {
            function_schema
        };
        let (return_type, returns_set) = create_function
            .return_type
            .as_ref()
            .map(routine_return_type)
            .transpose()?
            .unwrap_or_else(|| ("void".to_string(), false));
        let requested_language = self.routine_language_name(create_function.language.as_ref())?;
        let inline_sql = matches!(
            create_function.function_body,
            Some(CreateFunctionBody::Return(_) | CreateFunctionBody::AsBeginEnd(_))
        );
        if inline_sql && requested_language != "sql" {
            return Err(SqlError::data_exception_public(
                "42P13",
                "inline SQL function body only valid for language SQL",
                None,
            ));
        }
        let (language, internal_symbol) = if requested_language == "internal" {
            let symbol = create_function_internal_symbol(create_function)?;
            if pg_internal_codec_type(&symbol).is_none()
                && !matches!(
                    symbol.as_str(),
                    "int4range_canonical" | "int8range_canonical" | "daterange_canonical"
                )
            {
                return Err(SqlError::Unsupported(format!(
                    "LANGUAGE internal symbol {symbol} is not a registered safe BicDB codec"
                )));
            }
            (requested_language, Some(symbol))
        } else {
            self.ensure_routine_language_supported(&requested_language)?;
            (requested_language, None)
        };
        let (return_type_schema, return_type_declaration) = create_function
            .return_type
            .as_ref()
            .map(routine_return_type_schema)
            .transpose()?
            .unwrap_or((
                RoutineTypeSchema {
                    pg_type: "void".to_string(),
                    type_modifier: None,
                },
                "void".to_string(),
            ));
        let arg_types = routine_argument_type_schemas(create_function.args.as_ref())?;
        // Argument and result types need USAGE (PostgreSQL's
        // aclcheck_error_type in ProcedureCreate's callers).
        for routine_type in arg_types.iter().chain(std::iter::once(&return_type_schema)) {
            self.ensure_type_name_usage(&routine_type.pg_type)?;
        }
        let (input_types, mut output_types) =
            routine_argument_directions(create_function.args.as_ref(), &arg_types);
        if inline_sql
            && input_types
                .iter()
                .any(|arg| polymorphic_type_family(&arg.pg_type).is_some())
        {
            return Err(SqlError::data_exception_public(
                "42P13",
                "SQL function with unquoted function body cannot have polymorphic arguments",
                None,
            ));
        }
        output_types.extend(explicit_return_type_schemas(
            create_function.return_type.as_ref(),
        )?);
        let trigger_return = matches!(return_type.as_str(), "trigger" | "event_trigger")
            .then_some(return_type.as_str());
        validate_routine_pseudo_types(
            &input_types,
            &output_types,
            arg_types.len(),
            trigger_return,
            &language,
        )?;
        let mut bound_inline = None;
        if inline_sql {
            let mut declaration = create_function.clone();
            match &mut declaration.function_body {
                Some(CreateFunctionBody::Return(expression)) => {
                    crate::search_path::bind_inline_sql_body(self.db_ref(), expression);
                }
                Some(CreateFunctionBody::AsBeginEnd(block)) => {
                    crate::search_path::bind_inline_sql_body(self.db_ref(), &mut block.statements);
                }
                _ => unreachable!("inline function body checked above"),
            }
            bound_inline = Some(declaration);
        }
        let create_function = bound_inline.as_ref().unwrap_or(create_function);
        let routine = RoutineSchema {
            oracle_invalid: None,
            name,
            schema: function_schema,
            kind: RoutineKind::Function,
            args: create_function
                .args
                .as_ref()
                .map(|args| args.iter().map(crate::sql_text::sql_text).collect())
                .unwrap_or_default(),
            arg_types,
            return_type,
            return_type_modifier: return_type_schema.type_modifier,
            return_type_declaration: Some(return_type_declaration),
            returns_set,
            language,
            definition: crate::sql_atomic_body::render_function(create_function),
            internal_symbol,
            owner: Some(current_user_from_gucs(&self.session_gucs)),
            security_definer: matches!(create_function.security, Some(FunctionSecurity::Definer)),
            leakproof,
            overload: None,
            catalog_oid: None,
        };
        if inline_sql {
            validate_inline_sql_routine(&self.sql_engine(), create_function, &routine)?;
        }
        if create_function.or_replace
            && list_user_types(self.db_ref())?
                .iter()
                .any(|user_type| base_type_uses_routine(user_type, &routine.name))
        {
            return Err(SqlError::dependent_objects_still_exist(format!(
                "cannot replace function {} because a base type depends on it",
                routine.name
            )));
        }
        self.save_session_routine_if_missing(
            routine,
            create_function.if_not_exists,
            create_function.or_replace,
        )?;
        Ok(SqlResult::command("CREATE FUNCTION"))
    }
}

fn duplicate_policy(table: &str, policy: &str) -> SqlError {
    SqlError::data_exception(
        "42710",
        format!(
            "policy \"{policy}\" for table \"{}\" already exists",
            relation_name_for_message(table)
        ),
        None,
    )
}

fn missing_policy(table: &str, policy: &str) -> SqlError {
    SqlError::undefined_object(format!(
        "policy \"{policy}\" for table \"{}\" does not exist",
        relation_name_for_message(table)
    ))
}

fn policies_referencing_column<'a>(
    schema: &'a TableSchema,
    column: &str,
) -> Result<Vec<&'a PolicySchema>> {
    let table = catalog_display_name(&schema.name);
    let mut dependent = Vec::new();
    for policy in &schema.policies {
        for expression in [&policy.using_expr, &policy.check_expr]
            .into_iter()
            .flatten()
        {
            let mut expression = parse_policy_expression(expression)?;
            if bind_policy_column(&mut expression, &schema.schema_name, &table, column, None) {
                dependent.push(policy);
                break;
            }
        }
    }
    Ok(dependent)
}

fn handle_policy_column_drop(schema: &mut TableSchema, column: &str, cascade: bool) -> Result<()> {
    let dependent = policies_referencing_column(schema, column)?;
    if dependent.is_empty() {
        return Ok(());
    }
    let table = catalog_display_name(&schema.name);
    let objects = dependent
        .iter()
        .map(|policy| format!("policy {} on table {table}", policy.name))
        .collect::<Vec<_>>();
    if !cascade {
        let target = format!("column {column} of table {table}");
        let detail = objects
            .iter()
            .map(|object| format!("{object} depends on {target}"))
            .collect::<Vec<_>>()
            .join("\n");
        return Err(SqlError::coded(
            "2BP01",
            format!("cannot drop {target} because other objects depend on it"),
            Some(detail),
            Some("Use DROP ... CASCADE to drop the dependent objects too.".into()),
        ));
    }
    let names: BTreeSet<_> = dependent
        .into_iter()
        .map(|policy| policy.name.clone())
        .collect();
    schema
        .policies
        .retain(|policy| !names.contains(&policy.name));
    crate::statement_context::notice_drop_cascades(&objects);
    Ok(())
}

fn rename_policy_column_references(
    schema: &mut TableSchema,
    column: &str,
    new: &str,
) -> Result<()> {
    let table = catalog_display_name(&schema.name);
    for policy in &mut schema.policies {
        for stored in [&mut policy.using_expr, &mut policy.check_expr]
            .into_iter()
            .flatten()
        {
            let mut expression = parse_policy_expression(stored)?;
            if bind_policy_column(
                &mut expression,
                &schema.schema_name,
                &table,
                column,
                Some(new),
            ) {
                *stored = format!("({})", crate::sql_text::sql_text(&expression));
            }
        }
    }
    Ok(())
}

// Bind identifiers in the policy's own relation scope. Subqueries have their
// own relation namespaces and must resolve their references in that scope.
fn bind_policy_column(
    expr: &mut Expr,
    schema: &str,
    table: &str,
    column: &str,
    rename: Option<&str>,
) -> bool {
    use sqlparser::ast::{VisitMut, VisitorMut};
    use std::ops::ControlFlow;

    struct Binder<'a> {
        schema: &'a str,
        table: &'a str,
        column: &'a str,
        rename: Option<&'a str>,
        queries: usize,
        found: bool,
    }

    impl VisitorMut for Binder<'_> {
        type Break = ();

        fn pre_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
            self.queries += 1;
            ControlFlow::Continue(())
        }

        fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
            self.queries -= 1;
            ControlFlow::Continue(())
        }

        fn pre_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<()> {
            if self.queries != 0 {
                return ControlFlow::Continue(());
            }
            let reference = match expression {
                Expr::Identifier(column)
                    if column.quote_style.is_some()
                        || !matches!(
                            ident_value(column).as_str(),
                            "current_user" | "session_user" | "current_role"
                        ) =>
                {
                    column
                }
                Expr::CompoundIdentifier(parts) => match parts.as_mut_slice() {
                    [table, column] if ident_value(table) == self.table => column,
                    [schema, table, column]
                        if ident_value(schema) == self.schema
                            && ident_value(table) == self.table =>
                    {
                        column
                    }
                    _ => return ControlFlow::Continue(()),
                },
                _ => return ControlFlow::Continue(()),
            };
            if ident_value(reference) == self.column {
                self.found = true;
                if let Some(name) = self.rename {
                    *reference = if pg_quote_ident(name) == name {
                        Ident::new(name)
                    } else {
                        Ident::with_quote('"', name)
                    };
                }
            }
            ControlFlow::Continue(())
        }
    }

    let mut binder = Binder {
        schema,
        table: table.rsplit('.').next().unwrap_or(table),
        column,
        rename,
        queries: 0,
        found: false,
    };
    let _ = expr.visit(&mut binder);
    binder.found
}

struct CarrierRuntimeRoleBlock {
    role: String,
    options: String,
}

/// The role name and role flags a `DO $carrier_runtime_role$` block names:
/// `target_role CONSTANT TEXT := 'carrier_app'` and
/// `EXECUTE format('CREATE ROLE %I LOGIN NOSUPERUSER ...', target_role)`.
fn parse_raw_do_carrier_runtime_role(sql: &str) -> Result<CarrierRuntimeRoleBlock> {
    let role_pattern = regex::Regex::new(r"(?i)target_role\s+CONSTANT\s+TEXT\s*:=\s*'([^']+)'")
        .expect("static regex");
    let options_pattern =
        regex::Regex::new(r"(?i)CREATE ROLE %I\s+([A-Z][A-Z ]*?)\s*'").expect("static regex");
    let role = role_pattern
        .captures(sql)
        .and_then(|captures| captures.get(1))
        .map(|capture| capture.as_str().to_string());
    let options = options_pattern
        .captures(sql)
        .and_then(|captures| captures.get(1))
        .map(|capture| capture.as_str().trim().to_string());
    match (role, options) {
        (Some(role), Some(options)) if !role.is_empty() && !options.is_empty() => {
            Ok(CarrierRuntimeRoleBlock { role, options })
        }
        _ => Err(SqlError::InvalidSql(
            "carrier_runtime_role block must name a target_role and its CREATE ROLE flags"
                .to_string(),
        )),
    }
}
