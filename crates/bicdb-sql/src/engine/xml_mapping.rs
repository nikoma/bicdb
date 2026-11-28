use crate::xml::{schema_mapping::XmlSchemaType, XmlMappingRoot};
use crate::*;
use sqlparser::ast::{Visit, Visitor};
use std::ops::ControlFlow;

type XmlColumns = Vec<(String, XmlSchemaType)>;
type XmlRelationDescriptor = (String, String, XmlColumns);

struct ReadOnlyXmlQuery;

impl Visitor for ReadOnlyXmlQuery {
    type Break = String;

    fn pre_visit_statement(&mut self, statement: &Statement) -> ControlFlow<Self::Break> {
        match statement {
            Statement::Query(_) => ControlFlow::Continue(()),
            other => ControlFlow::Break(
                other
                    .to_string()
                    .split_whitespace()
                    .next()
                    .unwrap_or("SQL")
                    .to_string(),
            ),
        }
    }

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        if let Some(lock) = query.locks.first() {
            return ControlFlow::Break(format!("SELECT {}", lock.lock_type));
        }
        if query
            .body
            .as_select()
            .is_some_and(|select| select.into.is_some())
        {
            return ControlFlow::Break("SELECT INTO".to_string());
        }
        ControlFlow::Continue(())
    }
}

impl SqlEngine<'_> {
    pub(crate) fn eval_xml_mapping(
        &self,
        name: &str,
        args: &[SqlValue],
    ) -> Result<Option<SqlValue>> {
        let name = name.strip_prefix("pg_catalog.").unwrap_or(name);
        let (source, count, nulls, forest, namespace) = match (name, args) {
            ("cursor_to_xml", [source, count, nulls, forest, namespace]) => {
                (Some(source), Some(count), nulls, forest, namespace)
            }
            (
                "table_to_xml"
                | "query_to_xml"
                | "table_to_xmlschema"
                | "table_to_xml_and_xmlschema"
                | "query_to_xmlschema"
                | "query_to_xml_and_xmlschema"
                | "cursor_to_xmlschema"
                | "schema_to_xml"
                | "schema_to_xmlschema"
                | "schema_to_xml_and_xmlschema",
                [source, nulls, forest, namespace],
            ) => (Some(source), None, nulls, forest, namespace),
            (
                "database_to_xml" | "database_to_xmlschema" | "database_to_xml_and_xmlschema",
                [nulls, forest, namespace],
            ) => (None, None, nulls, forest, namespace),
            ("database_to_xml" | "database_to_xmlschema" | "database_to_xml_and_xmlschema", _) => {
                return Err(SqlError::undefined_function(format!(
                    "{name} expects three arguments"
                )));
            }
            ("cursor_to_xml", _) => {
                return Err(SqlError::undefined_function(format!(
                    "{name} expects five arguments"
                )));
            }
            (
                "table_to_xml"
                | "query_to_xml"
                | "table_to_xmlschema"
                | "table_to_xml_and_xmlschema"
                | "query_to_xmlschema"
                | "query_to_xml_and_xmlschema"
                | "cursor_to_xmlschema"
                | "schema_to_xml"
                | "schema_to_xmlschema"
                | "schema_to_xml_and_xmlschema",
                _,
            ) => {
                return Err(SqlError::undefined_function(format!(
                    "{name} expects four arguments"
                )));
            }
            _ => return Ok(None),
        };
        if args.iter().any(|value| matches!(value, SqlValue::Null)) {
            return Ok(Some(SqlValue::Null));
        }
        let nulls = sql_value_bool(nulls)
            .ok_or_else(|| SqlError::invalid_parameter_value("nulls must be boolean"))?;
        let forest = sql_value_bool(forest)
            .ok_or_else(|| SqlError::invalid_parameter_value("tableforest must be boolean"))?;
        let namespace = namespace.to_cell();
        let Some(source) = source else {
            let value = if name == "database_to_xmlschema" {
                self.map_database_schema(&namespace)?
            } else {
                let schema = if name == "database_to_xml_and_xmlschema" {
                    Some(self.map_database_schema(&namespace)?)
                } else {
                    None
                };
                self.map_database_rows(
                    nulls,
                    forest,
                    XmlMappingRoot {
                        namespace: &namespace,
                        schema: schema.as_deref(),
                    },
                )?
            };
            return Ok(Some(SqlValue::String(value)));
        };
        if let Some(count) = count {
            let count = sql_value_i64(count)
                .and_then(|count| i32::try_from(count).ok())
                .ok_or_else(|| {
                    SqlError::invalid_parameter_value("cursor count must be an integer")
                })?;
            let mut result = crate::session::fetch_xml_cursor_rows(&source.to_cell(), count)?;
            self.normalize_xml_result_types(&mut result)?;
            return crate::xml::map_query_rows(
                &result,
                "table",
                "row",
                nulls,
                forest,
                Some(XmlMappingRoot {
                    namespace: &namespace,
                    schema: None,
                }),
                || self.check_cancellation(),
            )
            .map(|value| Some(SqlValue::String(value)));
        }
        if matches!(name, "query_to_xmlschema" | "cursor_to_xmlschema") {
            let source = source.to_cell();
            let columns = if name == "cursor_to_xmlschema" {
                self.resolve_xml_schema_columns(
                    crate::session::describe_xml_cursor(&source)?,
                    None,
                )?
            } else {
                self.describe_xml_query(&source)?
            };
            return Ok(Some(SqlValue::String(
                self.render_xml_schema(&columns, None, nulls, forest, &namespace),
            )));
        }
        if name == "table_to_xmlschema" {
            let oid = i64::from(oid_alias_numeric_value(self.db_ref(), "regclass", source)?);
            let (schema, table, columns) = self.describe_xml_relation(oid)?;
            return Ok(Some(SqlValue::String(self.render_xml_schema(
                &columns,
                Some((&schema, &table)),
                nulls,
                forest,
                &namespace,
            ))));
        }
        if matches!(
            name,
            "schema_to_xml" | "schema_to_xmlschema" | "schema_to_xml_and_xmlschema"
        ) {
            let requested = source.to_cell();
            let schema = self.require_xml_namespace(&requested)?;
            let value = if name == "schema_to_xmlschema" {
                self.map_namespace_schema(&schema, forest, &namespace)?
            } else {
                let xsd = if name == "schema_to_xml_and_xmlschema" {
                    Some(self.map_namespace_schema(&schema, forest, &namespace)?)
                } else {
                    None
                };
                self.map_schema_rows(
                    &schema,
                    nulls,
                    forest,
                    Some(XmlMappingRoot {
                        namespace: &namespace,
                        schema: xsd.as_deref(),
                    }),
                )?
            };
            return Ok(Some(SqlValue::String(value)));
        }
        let (query, document_name, row_name, schema) =
            if matches!(name, "table_to_xml" | "table_to_xml_and_xmlschema") {
                let oid = i64::from(oid_alias_numeric_value(self.db_ref(), "regclass", source)?);
                let schema = if name == "table_to_xml_and_xmlschema" {
                    let (schema, table, columns) = self.describe_xml_relation(oid)?;
                    Some(self.render_xml_schema(
                        &columns,
                        Some((&schema, &table)),
                        nulls,
                        forest,
                        &namespace,
                    ))
                } else {
                    None
                };
                let relation = resolve_regclass_name(self.db_ref(), oid)?.ok_or_else(|| {
                    SqlError::data_exception_public(
                        "XX000",
                        format!("cache lookup failed for relation {oid}"),
                        None,
                    )
                })?;
                let parts = crate::virtual_tables::sql_identifier_parts(&relation)?;
                let label = parts.last().expect("resolved relation has a name").clone();
                let relation = parts
                    .iter()
                    .map(|part| pg_quote_ident(part))
                    .collect::<Vec<_>>()
                    .join(".");
                let row_name = if forest {
                    label.clone()
                } else {
                    "row".to_string()
                };
                (format!("SELECT * FROM {relation}"), label, row_name, schema)
            } else {
                let query = source.to_cell();
                let schema = if name == "query_to_xml_and_xmlschema" {
                    let columns = self.describe_xml_query(&query)?;
                    Some(self.render_xml_schema(&columns, None, nulls, forest, &namespace))
                } else {
                    None
                };
                (query, "table".to_string(), "row".to_string(), schema)
            };

        let result = self.xml_query_result(&query)?;
        crate::xml::map_query_rows(
            &result,
            &document_name,
            &row_name,
            nulls,
            forest,
            Some(XmlMappingRoot {
                namespace: &namespace,
                schema: schema.as_deref(),
            }),
            || self.check_cancellation(),
        )
        .map(|value| Some(SqlValue::String(value)))
    }

    fn describe_xml_query(&self, query: &str) -> Result<XmlColumns> {
        let multi_query_error = || {
            SqlError::data_exception_public("42P11", "cannot open multi-query plan as cursor", None)
        };
        let commands = split_sql_statements(query);
        let [command] = commands.as_slice() else {
            return Err(multi_query_error());
        };
        let mut queries = read_only_xml_queries(command)?;
        if queries.len() != 1 {
            return Err(multi_query_error());
        }
        let query = queries.pop().expect("one cursor query");
        self.authorize_read_relations(&query)?;
        // A schema-only call describes the cursor without consuming it.
        let columns = self
            .query_describe_output_columns(&query)
            .ok_or_else(multi_query_error)?;
        let projection = query.body.as_select().filter(|select| {
            select.projection.len() == columns.len()
                && select.projection.iter().all(|item| {
                    matches!(
                        item,
                        SelectItem::UnnamedExpr(_) | SelectItem::ExprWithAlias { .. }
                    )
                })
        });
        self.resolve_xml_schema_columns(
            columns,
            projection.map(|select| select.projection.as_slice()),
        )
    }

    fn resolve_xml_schema_columns(
        &self,
        columns: Vec<(String, Option<String>)>,
        projection: Option<&[SelectItem]>,
    ) -> Result<XmlColumns> {
        let mut authored_types = None;
        let mut result = Vec::with_capacity(columns.len());
        for (index, (name, kind)) in columns.into_iter().enumerate() {
            let expression = projection.and_then(|items| match &items[index] {
                SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
                    Some(expr)
                }
                _ => None,
            });
            let directly_cast = match expression {
                Some(
                    Expr::Cast { data_type, .. } | Expr::TypedString(TypedString { data_type, .. }),
                ) => {
                    // Retain the identity of quoted components even when the generic
                    // query descriptor has flattened their display spelling.
                    user_type_column_from_data_type(self.db_ref(), data_type)?
                }
                _ => None,
            };
            let kind = if let Some(directly_cast) = directly_cast {
                XmlSchemaType::from_authored(&directly_cast)
            } else {
                self.resolve_xml_schema_type(
                    kind.as_deref().unwrap_or("text"),
                    &mut authored_types,
                )?
            };
            result.push((name, kind));
        }
        Ok(result)
    }

    fn resolve_xml_schema_type(
        &self,
        spelling: &str,
        authored_types: &mut Option<Vec<UserTypeSchema>>,
    ) -> Result<XmlSchemaType> {
        if let Some(oid) = crate::pg_types::pg_type_oid_by_name(spelling) {
            if let Some(spec) = crate::pg_types::pg_type_spec_by_oid(oid) {
                return Ok(XmlSchemaType::Builtin(spec.name.to_string()));
            }
            if let Some(spec) = crate::pg_types::pg_array_element_spec_by_oid(oid) {
                return Ok(XmlSchemaType::Builtin(format!("_{}", spec.name)));
            }
        }
        let db = self.db_ref();
        if let Some(oid) = pg_user_type_oid_by_name(db, spelling)?.map(i64::from) {
            if let Some(ty) = load_user_type_by_oid(db, oid)? {
                return Ok(XmlSchemaType::from_authored(
                    &ty.column_type(oid == ty.array_oid),
                ));
            }
            if let Some(row_type) = pg_table_row_regtype_name(db, oid)? {
                let (name, array) = row_type
                    .strip_suffix("[]")
                    .map_or((row_type.as_str(), false), |name| (name, true));
                if let Ok(parts) = crate::sql_identifier_parts(name) {
                    let (schema, name) = match parts.as_slice() {
                        [name] => ("public", name.as_str()),
                        [schema, name] => (schema.as_str(), name.as_str()),
                        _ => return Ok(XmlSchemaType::Builtin(spelling.to_string())),
                    };
                    let prefix = if array { "_" } else { "" };
                    return Ok(XmlSchemaType::from_catalog_name(
                        schema.to_string(),
                        format!("{prefix}{name}"),
                    ));
                }
            }
        }
        let array = spelling.ends_with("[]");
        let scalar = spelling.strip_suffix("[]").unwrap_or(spelling);
        // Result descriptors may retain only a display spelling with dots
        // from quoted catalog names. Recover it from exact authored names.
        if authored_types.is_none() {
            *authored_types = Some(list_user_types(db)?);
        }
        if let Some(ty) = authored_types.iter().flatten().find(|ty| {
            if ty.schema_name == "public" {
                scalar == ty.name
            } else {
                scalar
                    .strip_prefix(&ty.schema_name)
                    .and_then(|rest| rest.strip_prefix('.'))
                    == Some(ty.name.as_str())
            }
        }) {
            return Ok(XmlSchemaType::from_authored(&ty.column_type(array)));
        }
        Ok(XmlSchemaType::Builtin(spelling.to_string()))
    }

    fn describe_xml_relation(&self, oid: i64) -> Result<XmlRelationDescriptor> {
        let relation = self.xml_query_result(&format!(
            "SELECT n.nspname, c.relname, c.relkind
               FROM pg_catalog.pg_class AS c
               JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
              WHERE c.oid = {oid}"
        ))?;
        let Some(row) = relation.rows.first() else {
            return Err(SqlError::data_exception_public(
                "XX000",
                format!("could not open relation with OID {oid}"),
                None,
            ));
        };
        let schema = row[0].to_cell();
        let table = row[1].to_cell();
        let kind = row[2].to_cell();
        let unsupported = match kind.as_str() {
            "i" | "I" => Some("indexes"),
            "c" => Some("composite types"),
            _ => None,
        };
        if let Some(unsupported) = unsupported {
            return Err(SqlError::coded(
                "42809",
                format!("cannot open relation \"{table}\""),
                Some(format!(
                    "This operation is not supported for {unsupported}."
                )),
                None,
            ));
        }

        Ok((schema, table, self.describe_xml_relation_columns(oid)?))
    }

    fn describe_xml_relation_columns(&self, oid: i64) -> Result<XmlColumns> {
        // A schema-only operation reads the public catalog descriptor. The
        // data export separately applies relation and column access checks.
        let attributes = self.xml_query_result(&format!(
            "SELECT a.attname, n.nspname, t.typname, t.oid
               FROM pg_catalog.pg_attribute AS a
               JOIN pg_catalog.pg_type AS t ON t.oid = a.atttypid
               JOIN pg_catalog.pg_namespace AS n ON n.oid = t.typnamespace
              WHERE a.attrelid = {oid} AND a.attnum > 0 AND NOT a.attisdropped
              ORDER BY a.attnum"
        ))?;
        attributes
            .rows
            .into_iter()
            .map(|row| {
                let name = row[0].to_cell();
                let namespace = row[1].to_cell();
                let pg_type = row[2].to_cell();
                let oid = sql_value_i64(&row[3]).expect("pg_type.oid is an integer");
                let kind = if namespace != "pg_catalog" {
                    load_user_type_by_oid(self.db_ref(), oid)?
                        .map(|ty| {
                            XmlSchemaType::from_authored(&ty.column_type(oid == ty.array_oid))
                        })
                        .unwrap_or_else(|| XmlSchemaType::from_catalog_name(namespace, pg_type))
                } else {
                    XmlSchemaType::from_catalog_name(namespace, pg_type)
                };
                Ok((name, kind))
            })
            .collect()
    }

    fn render_xml_schema(
        &self,
        columns: &[(String, XmlSchemaType)],
        relation: Option<(&str, &str)>,
        nulls: bool,
        forest: bool,
        namespace: &str,
    ) -> String {
        crate::xml::schema_mapping::query_schema(
            columns,
            &current_database_from_gucs(&self.session_gucs),
            relation,
            namespace,
            nulls,
            forest,
            self.xml_binary_hex(),
        )
    }

    fn xml_binary_hex(&self) -> bool {
        self.session_gucs
            .get("xmlbinary")
            .is_some_and(|mode| mode == "hex")
    }

    fn require_xml_namespace(&self, schema: &str) -> Result<String> {
        let temp_schema = (schema == "pg_temp")
            .then(crate::search_path::active_temp_schema)
            .flatten();
        let resolved = temp_schema.as_deref().unwrap_or(schema);
        let label = pg_quote_literal(resolved);
        let found = self.xml_query_result(&format!(
            "SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = {label}"
        ))?;
        if found.rows.is_empty() {
            return Err(SqlError::data_exception_public(
                "3F000",
                format!("schema \"{schema}\" does not exist"),
                None,
            ));
        }
        let role = current_user_from_gucs(&self.session_gucs);
        if temp_schema.is_none() && !role_can_use_schema(self.db_ref(), &role, resolved)? {
            return Err(SqlError::data_exception_public(
                "42501",
                format!("permission denied for schema {schema}"),
                None,
            ));
        }
        Ok(resolved.to_owned())
    }

    fn xml_visible_namespaces(&self) -> Result<Vec<String>> {
        let role = current_user_from_gucs(&self.session_gucs);
        let mut result = Vec::new();
        for schema in list_namespaces(self.db_ref())? {
            self.check_cancellation()?;
            if !schema.name.starts_with("pg_")
                && schema.name != "information_schema"
                && role_can_use_schema(self.db_ref(), &role, &schema.name)?
            {
                result.push(schema.name);
            }
        }
        result.sort();
        Ok(result)
    }

    fn xml_visible_tables(&self, schemas: &[&str], ordered: bool) -> Result<Vec<(i64, String)>> {
        if schemas.is_empty() {
            return Ok(Vec::new());
        }
        let labels = schemas
            .iter()
            .map(|schema| pg_quote_literal(schema))
            .collect::<Vec<_>>()
            .join(", ");
        let order = if ordered { "ORDER BY c.relname" } else { "" };
        // PostgreSQL schema exports use table-level SELECT and include
        // ordinary tables, views and materialized views.
        let tables = self.xml_query_result(&format!(
            "SELECT c.oid, c.relname
               FROM pg_catalog.pg_class AS c
               JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
              WHERE n.nspname IN ({labels})
                AND c.relkind IN ('r', 'v', 'm')
                AND pg_catalog.has_table_privilege(c.oid, 'SELECT')
              {order}"
        ))?;
        Ok(tables
            .rows
            .into_iter()
            .map(|row| {
                let oid = sql_value_i64(&row[0]).expect("pg_class.oid is an integer");
                (oid, row[1].to_cell())
            })
            .collect())
    }

    fn xml_visible_column_types(&self, tables: &[(i64, String)]) -> Result<Vec<XmlSchemaType>> {
        let mut types = Vec::new();
        for (oid, _) in tables {
            self.check_cancellation()?;
            types.extend(
                self.describe_xml_relation_columns(*oid)?
                    .into_iter()
                    .map(|(_, kind)| kind),
            );
        }
        Ok(types)
    }

    fn map_namespace_schema(&self, schema: &str, forest: bool, namespace: &str) -> Result<String> {
        let tables = self.xml_visible_tables(&[schema], true)?;
        let types = self.xml_visible_column_types(&tables)?;
        Ok(crate::xml::schema_mapping::namespace_schema(
            tables.iter().map(|(_, table)| table.as_str()),
            types.iter(),
            &current_database_from_gucs(&self.session_gucs),
            schema,
            namespace,
            forest,
            self.xml_binary_hex(),
        ))
    }

    fn map_database_schema(&self, namespace: &str) -> Result<String> {
        let schemas = self.xml_visible_namespaces()?;
        let schema_names = schemas.iter().map(String::as_str).collect::<Vec<_>>();
        let tables = self.xml_visible_tables(&schema_names, false)?;
        let types = self.xml_visible_column_types(&tables)?;
        Ok(crate::xml::schema_mapping::database_schema(
            schema_names.into_iter(),
            types.iter(),
            &current_database_from_gucs(&self.session_gucs),
            namespace,
            self.xml_binary_hex(),
        ))
    }

    fn map_database_rows(
        &self,
        nulls: bool,
        forest: bool,
        root: XmlMappingRoot<'_>,
    ) -> Result<String> {
        let mut contents = String::new();
        for schema in self.xml_visible_namespaces()? {
            contents.push_str(&self.map_schema_rows(&schema, nulls, forest, None)?);
            contents.push('\n');
        }
        let database = current_database_from_gucs(&self.session_gucs);
        Ok(crate::xml::wrap_xml_mapping(
            &contents,
            &database,
            Some(root),
        ))
    }

    fn map_schema_rows(
        &self,
        schema: &str,
        nulls: bool,
        forest: bool,
        root: Option<XmlMappingRoot<'_>>,
    ) -> Result<String> {
        let tables = self.xml_visible_tables(&[schema], true)?;
        let source_schema = pg_quote_ident(schema);
        let mut contents = String::new();
        for (_, table) in tables {
            self.check_cancellation()?;
            let source = pg_quote_ident(&table);
            let result =
                self.xml_query_result(&format!("SELECT * FROM {source_schema}.{source}"))?;
            let row_name = if forest { &table } else { "row" };
            contents.push_str(&crate::xml::map_query_rows(
                &result,
                &table,
                row_name,
                nulls,
                forest,
                None,
                || self.check_cancellation(),
            )?);
            contents.push('\n');
        }
        Ok(crate::xml::wrap_xml_mapping(&contents, schema, root))
    }

    fn xml_query_result(&self, query: &str) -> Result<SqlResult> {
        let mut result = None;
        for command in split_sql_statements(query) {
            for query in read_only_xml_queries(&command)? {
                self.authorize_read_relations(&query)?;
                let mut output = self.execute_query(&query)?;
                if let Some(described) = self.query_describe_output_columns(&query) {
                    if described.len() == output.columns.len() {
                        output.columns = described.iter().map(|(name, _)| name.clone()).collect();
                        output.column_types.resize(output.columns.len(), None);
                        for ((_, declared), actual) in
                            described.into_iter().zip(&mut output.column_types)
                        {
                            if actual.is_none() {
                                *actual = declared;
                            }
                        }
                    }
                }
                result = Some(output);
            }
        }
        let mut result = result
            .ok_or_else(|| SqlError::data_exception_public("22000", "invalid query", None))?;
        self.normalize_xml_result_types(&mut result)?;
        Ok(result)
    }

    fn normalize_xml_result_types(&self, result: &mut SqlResult) -> Result<()> {
        for pg_type in result.column_types.iter_mut().flatten() {
            *pg_type = common_type_base_name(self.db_ref(), pg_type)?;
        }
        Ok(())
    }
}

fn read_only_xml_queries(command: &str) -> Result<Vec<Box<Query>>> {
    let statements = parse_statements(command)?;
    if let ControlFlow::Break(operation) = statements.visit(&mut ReadOnlyXmlQuery) {
        let operation = match statements.as_slice() {
            [Statement::Query(query)]
                if matches!(operation.as_str(), "INSERT" | "UPDATE" | "DELETE" | "MERGE")
                    && !matches!(
                        query.body.as_ref(),
                        SetExpr::Insert(_)
                            | SetExpr::Update(_)
                            | SetExpr::Delete(_)
                            | SetExpr::Merge(_)
                    ) =>
            {
                "SELECT"
            }
            _ => operation.as_str(),
        };
        return Err(SqlError::data_exception_public(
            "0A000",
            format!("{operation} is not allowed in a non-volatile function"),
            None,
        )
        .with_context_line(format!("SQL statement \"{command}\"")));
    }
    Ok(statements
        .into_iter()
        .map(|statement| match statement {
            Statement::Query(query) => query,
            _ => unreachable!("checked for read-only statements"),
        })
        .collect())
}
