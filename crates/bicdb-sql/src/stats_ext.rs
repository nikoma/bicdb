//! Extended statistics objects: `CREATE STATISTICS`, `ALTER STATISTICS`,
//! `DROP STATISTICS` and `pg_statistic_ext`.
//!
//! The objects are recorded with PostgreSQL's validation (columns exist,
//! at least two columns unless an expression is given, unique names, table
//! ownership) so DDL and catalog queries behave as in PostgreSQL. BicDB's
//! planner does not use them; they carry no data (`pg_statistic_ext_data`
//! stays empty), which PostgreSQL also shows before ANALYZE.

use crate::*;
use sqlparser::ast::{Visit, Visitor};
use sqlparser::tokenizer::Token;
use std::ops::ControlFlow;

pub(crate) const STATS_COLLECTION: &str = "__bicdb_pg_statistic_ext";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct StatsObject {
    pub(crate) name: String,
    pub(crate) schema: String,
    /// Physical relation name.
    pub(crate) table: String,
    /// A durably reserved row-type identity prevents an object from following
    /// a different relation that reuses the same spelling.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    relation_row_type_oid: Option<i64>,
    pub(crate) columns: Vec<String>,
    pub(crate) expressions: Vec<String>,
    /// Exact column references in expressions which were bound in the known
    /// single-table scope. None denotes historical or unclassified provenance.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    expression_columns: Option<BTreeSet<String>>,
    /// 'd' ndistinct, 'f' dependencies, 'm' mcv, 'e' expressions.
    pub(crate) kinds: Vec<char>,
    pub(crate) owner: String,
    pub(crate) stattarget: Option<i64>,
}

fn key(schema: &str, name: &str) -> String {
    format!("{schema}.{name}")
}

/// Raw before-images and replacements must have the catalog reader
/// capability before they can enter a schema DDL batch.
pub(crate) fn require_stats_records_reader(db: &BicDb, records: &[Record]) -> Result<()> {
    if records.iter().any(|record| {
        record
            .metadata
            .get("expression_columns")
            .is_some_and(|columns| !columns.is_null())
    }) {
        db.require_sql_statistics_expression_binding_v1()?;
    }
    Ok(())
}

pub(crate) fn list_stats(db: &BicDb) -> Result<Vec<StatsObject>> {
    let records = match db.scan_collection(STATS_COLLECTION) {
        Ok(records) => records,
        Err(BicDbError::CollectionNotFound(_)) => Vec::new(),
        Err(error) => return Err(error.into()),
    };
    let mut objects = records
        .into_iter()
        .map(|record| serde_json::from_value(record.metadata).map_err(SqlError::from))
        .collect::<Result<Vec<StatsObject>>>()?;
    if objects
        .iter()
        .any(|object| object.expression_columns.is_some())
    {
        db.require_sql_statistics_expression_binding_v1()?;
    }
    let mut relations = BTreeMap::new();
    if objects
        .iter()
        .any(|object| object.relation_row_type_oid.is_some())
    {
        for schema in list_schemas(db)? {
            if let Some(oid) = schema.row_type_oid {
                // A missing or ambiguous identity never follows another
                // relation. Normally the allocator makes the OID unique.
                relations
                    .entry(oid)
                    .and_modify(|name| *name = None)
                    .or_insert(Some(schema.name));
            }
        }
    }
    objects.retain_mut(|object| {
        if object.expression_columns.is_some() && object.relation_row_type_oid.is_none() {
            return false;
        }
        if let Some(oid) = object.relation_row_type_oid {
            let Some(Some(name)) = relations.get(&oid) else {
                return false;
            };
            // An actual rename preserves the reserved identity. Use the
            // current physical name for catalog rows and definition display.
            object.table.clone_from(name);
        }
        relation_exists(db, &object.table)
    });
    objects.sort_by(|left, right| left.name.cmp(&right.name));
    Ok(objects)
}

/// Raw catalog records for named statistics with a recorded dependency on
/// this column. Resolve persisted table identities as the catalog reader does
/// and keep each original record for the table DDL's undo.
pub(crate) fn directly_dependent_statistics(
    db: &BicDb,
    table: &str,
    column: &str,
) -> Result<Vec<Record>> {
    list_stats(db)?
        .into_iter()
        .filter(|object| object.table == table && object.depends_on_column(column))
        .map(|object| object.raw_record(db))
        .collect()
}

impl StatsObject {
    fn depends_on_column(&self, column: &str) -> bool {
        self.columns.iter().any(|target| target == column)
            || self
                .expression_columns
                .as_ref()
                .is_some_and(|targets| targets.contains(column))
    }

    fn raw_record(&self, db: &BicDb) -> Result<Record> {
        db.get(STATS_COLLECTION, &key(&self.schema, &self.name))?
            .map(|record| (*record).clone())
            .ok_or_else(|| SqlError::InvalidSql("dependent statistics record disappeared".into()))
    }
}

/// The schema change and these catalog replacements must be published
/// together. Keep the raw prior records for rollback.
pub(crate) fn rename_expression_statistics_column(
    db: &BicDb,
    schema: &TableSchema,
    old_column: &str,
    new_column: &str,
) -> Result<Vec<(Record, Record)>> {
    let mut changes = Vec::new();
    for mut object in list_stats(db)?
        .into_iter()
        .filter(|object| object.table == schema.name && object.depends_on_column(old_column))
    {
        let Some(ref mut recorded) = object.expression_columns else {
            continue;
        };
        let mut columns = BTreeSet::new();
        for expression in &mut object.expressions {
            let mut expr = parse_statistics_expression(expression)?;
            if !bind_statistics_expression(
                &mut expr,
                schema,
                &mut columns,
                Some((old_column, new_column)),
            ) {
                return Err(unsupported(
                    "recorded statistics expression binding changed",
                ));
            }
            *expression = crate::sql_text::sql_text(&expr);
        }
        if columns != *recorded {
            return Err(unsupported(
                "recorded statistics expression binding changed",
            ));
        }
        if recorded.remove(old_column) {
            recorded.insert(new_column.to_string());
        }
        for column in &mut object.columns {
            if column == old_column {
                *column = new_column.to_string();
            }
        }
        let previous = object.raw_record(db)?;
        let mut updated = previous.clone();
        updated.metadata["columns"] = serde_json::to_value(&object.columns)?;
        updated.metadata["expressions"] = serde_json::to_value(&object.expressions)?;
        updated.metadata["expression_columns"] = serde_json::to_value(&object.expression_columns)?;
        changes.push((previous, updated));
    }
    Ok(changes)
}

fn reserved_table_identity(db: &BicDb, schema: &TableSchema) -> Result<Option<i64>> {
    let Some(oid) = schema.row_type_oid else {
        return Ok(None);
    };
    // Renaming / altering an old relation can persist its historical name
    // hash. Only a real reservation proves DROP cannot reassign its identity.
    match db.get(USER_TYPE_OID_COLLECTION, &format!("oid:{oid}")) {
        Ok(Some(record)) => {
            let reservation: UserTypeOidReservation =
                serde_json::from_value(record.metadata.clone())?;
            Ok(
                (reservation.oid == oid && reservation.version == USER_TYPE_OID_ALLOCATOR_VERSION)
                    .then_some(oid),
            )
        }
        Ok(None) | Err(BicDbError::CollectionNotFound(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn save(db: &mut BicDb, object: &StatsObject) -> Result<()> {
    if object.expression_columns.is_some() {
        db.enable_sql_statistics_expression_binding_v1()?;
    }
    db.create_collection(STATS_COLLECTION)?;
    db.insert(
        STATS_COLLECTION,
        Record::new(key(&object.schema, &object.name)).with_metadata(serde_json::to_value(object)?),
    )?;
    Ok(())
}

fn delete(db: &mut BicDb, schema: &str, name: &str) -> Result<()> {
    match db.delete(STATS_COLLECTION, &key(schema, name)) {
        Ok(_) | Err(BicDbError::CollectionNotFound(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn restore_stats(
    db: &mut BicDb,
    previous: Option<&StatsObject>,
    schema: &str,
    name: &str,
) -> Result<()> {
    match previous {
        Some(object) => save(db, object),
        None => delete(db, schema, name),
    }
}

fn syntax(message: impl Into<String>) -> SqlError {
    SqlError::data_exception_public("42601", message.into(), None)
}

fn unsupported(message: impl Into<String>) -> SqlError {
    SqlError::data_exception_public("0A000", message.into(), None)
}

fn statistics_relation(text: &str) -> Result<ObjectName> {
    let mut parser = sqlparser::parser::Parser::new(&PostgreSqlDialect {})
        .try_with_sql(text)
        .map_err(|error| syntax(error.to_string()))?;
    let name = parser.parse_object_name(false).ok();
    match name {
        Some(name) if parser.peek_token().token == Token::EOF => Ok(name),
        _ => Err(unsupported(
            "CREATE STATISTICS only supports relation names in the FROM clause",
        )),
    }
}

fn parse_statistics_expression(item: &str) -> Result<Expr> {
    let mut parser = sqlparser::parser::Parser::new(&PostgreSqlDialect {})
        .try_with_sql(item)
        .map_err(|error| syntax(error.to_string()))?;
    let expr = parser
        .parse_expr()
        .map_err(|error| syntax(error.to_string()))?;
    if parser.peek_token().token != Token::EOF {
        return Err(syntax("unexpected token in statistics target"));
    }
    Ok(expr)
}

fn statistics_target(item: &str) -> Result<Expr> {
    let expr = parse_statistics_expression(item)?;
    let parenthesized = matches!(expr, Expr::Nested(_));
    let expr = unwrap_nested_expr(&expr);
    if matches!(expr, Expr::Tuple(_))
        || (!parenthesized
            && !matches!(
                expr,
                Expr::Identifier(_)
                    | Expr::Function(_)
                    | Expr::Extract { .. }
                    | Expr::Substring { .. }
                    | Expr::Trim { .. }
                    | Expr::Position { .. }
                    | Expr::Overlay { .. }
                    | Expr::Ceil { .. }
                    | Expr::Floor { .. }
                    | Expr::Cast {
                        kind: sqlparser::ast::CastKind::Cast,
                        ..
                    }
            ))
    {
        return Err(syntax(
            "statistics targets must be column names, function calls, or parenthesized expressions",
        ));
    }
    Ok(expr.clone())
}

fn statistics_column_name(expr: &Expr, schema: &TableSchema) -> Option<String> {
    match unwrap_nested_expr(expr) {
        Expr::Identifier(ident) => Some(ident_value(ident)),
        Expr::CompoundIdentifier(parts) => {
            let (last, qualifier) = parts.split_last()?;
            let table = catalog_display_name(&schema.name);
            match qualifier {
                [name] if ident_value(name) == table => Some(ident_value(last)),
                [namespace, name]
                    if ident_value(namespace) == schema.schema_name
                        && ident_value(name) == table =>
                {
                    Some(ident_value(last))
                }
                _ => None,
            }
        }
        _ => None,
    }
}

/// Recognize the expression nodes whose references can be identified and
/// renamed without relying on generic name checking or reparsing legacy
/// text against a potentially different schema. Compound field access and
/// other scoped syntax retain their historical provenance.
fn bind_statistics_expression(
    expr: &mut Expr,
    schema: &TableSchema,
    columns: &mut BTreeSet<String>,
    rename: Option<(&str, &str)>,
) -> bool {
    match expr {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => {
            let Some(name) = statistics_column_name(expr, schema) else {
                return false;
            };
            if schema.column(&name).is_none_or(|column| column.hidden) {
                return false;
            }
            if let Some((_, new_column)) = rename.filter(|(old, _)| *old == name) {
                *expr = Expr::Identifier(Ident::with_quote('"', new_column));
            } else if matches!(expr, Expr::CompoundIdentifier(_)) {
                // The relation is separately bound by its OID. A local
                // name keeps the same binding across a table rename.
                *expr = Expr::Identifier(Ident::with_quote('"', name.as_str()));
            }
            columns.insert(name);
            true
        }
        Expr::Value(_) => true,
        Expr::Nested(inner) | Expr::UnaryOp { expr: inner, .. } => {
            bind_statistics_expression(inner, schema, columns, rename)
        }
        Expr::BinaryOp { left, right, .. } => {
            bind_statistics_expression(left, schema, columns, rename)
                && bind_statistics_expression(right, schema, columns, rename)
        }
        _ => false,
    }
}

fn check_statistics_column(schema: &TableSchema, column: &str) -> Result<()> {
    if schema
        .virtual_generated_columns
        .iter()
        .any(|name| name == column)
    {
        return Err(unsupported(
            "statistics creation on virtual generated columns is not supported",
        ));
    }
    if schema.column(column).is_none_or(|column| column.hidden)
        && matches!(
            column,
            "tableoid" | "ctid" | "xmin" | "xmax" | "cmin" | "cmax"
        )
    {
        return Err(unsupported(
            "statistics creation on system columns is not supported",
        ));
    }
    Ok(())
}

struct StatisticsExpressionColumns<'a> {
    schema: &'a TableSchema,
    field_names: BTreeSet<*const Expr>,
}

impl Visitor for StatisticsExpressionColumns<'_> {
    type Break = SqlError;

    fn pre_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        ControlFlow::Break(unsupported("cannot use subquery in statistics expression"))
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        if let Expr::CompoundFieldAccess { access_chain, .. } = expr {
            // A field name in `(composite).field` is not a table column.
            self.field_names
                .extend(access_chain.iter().filter_map(|access| match access {
                    sqlparser::ast::AccessExpr::Dot(field) => Some(std::ptr::from_ref(field)),
                    _ => None,
                }));
        }
        if !self.field_names.contains(&std::ptr::from_ref(expr)) {
            if let Some(column) = statistics_column_name(expr, self.schema) {
                if let Err(error) = check_statistics_column(self.schema, &column) {
                    return ControlFlow::Break(error);
                }
            }
        }
        ControlFlow::Continue(())
    }
}

fn split_name(name: &str) -> (String, String) {
    let parts = crate::sql_identifier_parts(name).unwrap_or_else(|_| vec![name.to_string()]);
    match parts.as_slice() {
        [schema, name] => (schema.clone(), name.clone()),
        _ => (
            "public".to_string(),
            parts.last().cloned().unwrap_or_default(),
        ),
    }
}

fn undefined_object(name: &str) -> SqlError {
    SqlError::data_exception_public(
        "42704",
        format!("statistics object \"{name}\" does not exist"),
        None,
    )
}

impl SqlSession<'_> {
    fn record_stats_undo(&mut self, schema: &str, name: &str) -> Result<()> {
        if self.tx.is_some() {
            // A dropped relation hides its old statistics while a replacement
            // may take the same statistics key. Rollback must keep the old
            // raw row so a restored table gets its original object back.
            let previous = match self.db_ref().get(STATS_COLLECTION, &key(schema, name)) {
                Ok(Some(record)) => {
                    require_stats_records_reader(
                        self.db_ref(),
                        std::slice::from_ref(record.as_ref()),
                    )?;
                    Some(serde_json::from_value(record.metadata.clone())?)
                }
                Ok(None) | Err(BicDbError::CollectionNotFound(_)) => None,
                Err(error) => return Err(error.into()),
            };
            self.ddl_undo
                .push(crate::session::DdlUndo::RestoreStatistics {
                    schema: schema.to_string(),
                    name: name.to_string(),
                    previous: previous.map(Box::new),
                });
        }
        Ok(())
    }

    /// CREATE STATISTICS / ALTER STATISTICS / DROP STATISTICS.
    pub(crate) fn execute_raw_statistics(&mut self, sql: &str) -> Result<Option<SqlResult>> {
        let text = sql.trim().trim_end_matches(';').trim();
        let words = split_sql_words(text);
        let lower = words
            .iter()
            .take(2)
            .map(|word| word.to_ascii_lowercase())
            .collect::<Vec<_>>();
        match lower.as_slice() {
            [create, statistics] if create == "create" && statistics == "statistics" => {}
            [alter, statistics] if alter == "alter" && statistics == "statistics" => {
                return self.alter_statistics(&words).map(Some);
            }
            [drop, statistics] if drop == "drop" && statistics == "statistics" => {
                return self.drop_statistics(text).map(Some);
            }
            _ => return Ok(None),
        }
        if split_sql_statements(sql).len() != 1 {
            return Ok(None);
        }
        // CREATE STATISTICS [IF NOT EXISTS] [name] [(kinds)] ON items FROM table
        let rest = text[text
            .to_ascii_lowercase()
            .find("statistics")
            .expect("keyword")
            + 10..]
            .trim();
        let end_error = || {
            if sql.trim_end().ends_with(';') {
                syntax("syntax error at or near \";\"")
            } else {
                syntax("syntax error at end of input")
            }
        };
        let on_at = find_top_level_keyword(rest, "ON").ok_or_else(|| {
            if find_top_level_keyword(rest, "FROM").is_some() {
                syntax("syntax error at or near \"FROM\"")
            } else {
                end_error()
            }
        })?;
        let from_at = find_top_level_keyword(&rest[on_at..], "FROM")
            .map(|at| at + on_at)
            .ok_or_else(end_error)?;
        let mut head = rest[..on_at].trim();
        let mut if_not_exists = false;
        if head
            .get(..13)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("if not exists"))
        {
            if_not_exists = true;
            head = head[13..].trim();
        }
        let (name_text, kinds_text) = match head.find('(') {
            Some(open) => (
                head[..open].trim(),
                Some(
                    head[open + 1..]
                        .strip_suffix(')')
                        .ok_or_else(|| syntax("invalid statistics kind list"))?
                        .trim(),
                ),
            ),
            None => (head, None),
        };
        let items = split_top_level_commas_nested(rest[on_at + 2..from_at].trim());
        let table_text = rest[from_at + 4..].trim();
        let relation = relation_name(&statistics_relation(table_text)?)?;
        let table = resolve_session_relation_name_if_exists(self.db_ref(), &relation);
        let Some(schema) = load_schema(self.db_ref(), &table)? else {
            return Err(SqlError::data_exception_public(
                "42P01",
                format!("relation \"{table_text}\" does not exist"),
                None,
            ));
        };
        self.require_table_ownership(&table, "create statistics on it")?;
        if items.len() > 8 {
            return Err(SqlError::data_exception_public(
                "54011",
                "cannot have more than 8 columns in statistics",
                None,
            ));
        }
        if items.is_empty() {
            return Err(syntax("CREATE STATISTICS requires targets"));
        }
        let mut columns = Vec::new();
        let mut expressions = Vec::new();
        let mut expression_defs = Vec::new();
        let mut expression_keys = BTreeSet::new();
        for item in &items {
            let expr = statistics_target(item.trim())?;
            let Some(column) = statistics_column_name(&expr, &schema) else {
                if let ControlFlow::Break(error) = expr.visit(&mut StatisticsExpressionColumns {
                    schema: &schema,
                    field_names: BTreeSet::new(),
                }) {
                    return Err(error);
                }
                let text = crate::sql_text::sql_text(&expr);
                if !expression_keys.insert(text.clone()) {
                    return Err(SqlError::data_exception_public(
                        "42701",
                        "duplicate expression in statistics definition",
                        None,
                    ));
                }
                expressions.push(text);
                expression_defs.push(expr);
                continue;
            };
            check_statistics_column(&schema, &column)?;
            let Some(definition) = schema.column(&column).filter(|column| !column.hidden) else {
                return Err(SqlError::data_exception_public(
                    "42703",
                    format!("column \"{column}\" does not exist"),
                    None,
                ));
            };
            if let Some(pg_type) = crate::pg_types::pg_type_spec(&definition.pg_type) {
                if crate::pg_opclasses::pg_default_opclass("btree", pg_type.name).is_none() {
                    return Err(unsupported(format!(
                        "column \"{column}\" cannot be used in statistics because its type {} has no default btree operator class",
                        pg_type.display_name
                    )));
                }
            }
            if columns.contains(&column) {
                return Err(SqlError::data_exception_public(
                    "42701",
                    "duplicate column name in statistics definition",
                    None,
                ));
            }
            columns.push(column);
        }
        if columns.len() + expressions.len() < 2 && expressions.is_empty() {
            return Err(SqlError::data_exception_public(
                "42P17",
                "extended statistics require at least 2 columns",
                None,
            ));
        }
        if items.len() == 1 && !expressions.is_empty() && kinds_text.is_some() {
            return Err(unsupported("when building statistics on a single expression, statistics kinds may not be specified"));
        }
        if !expressions.is_empty() {
            let projection = format!("SELECT {} FROM {table_text}", expressions.join(", "));
            let statements = parse_statements(&projection)?;
            let [statement @ Statement::Query(_)] = statements.as_slice() else {
                return Err(syntax("invalid statistics expression"));
            };
            self.sql_engine()
                .check_statement_column_references(statement)?;
        }
        let mut kinds = Vec::new();
        if let Some(kinds_text) = kinds_text {
            for kind in kinds_text.split(',') {
                kinds.push(match kind.trim().to_ascii_lowercase().as_str() {
                    "ndistinct" => 'd',
                    "dependencies" => 'f',
                    "mcv" => 'm',
                    other => {
                        return Err(syntax(format!("unrecognized statistics kind \"{other}\"")));
                    }
                });
            }
        } else if columns.len() + expressions.len() >= 2 {
            kinds = vec!['d', 'f', 'm'];
        }
        if !expressions.is_empty() {
            kinds.push('e');
        }
        let existing = list_stats(self.db_ref())?;
        let (stats_schema, name) = if name_text.is_empty() {
            // PostgreSQL's chosen name: table_col1_col2_stat[N].
            let mut base = schema.name.clone();
            for column in &columns {
                base.push('_');
                base.push_str(column);
            }
            if !expressions.is_empty() {
                base.push_str("_expr");
            }
            base.push_str("_stat");
            let mut candidate = base.clone();
            let mut suffix = 1;
            while existing.iter().any(|object| object.name == candidate) {
                candidate = format!("{base}{suffix}");
                suffix += 1;
            }
            (schema.schema_name.clone(), candidate)
        } else {
            split_name(name_text)
        };
        if existing
            .iter()
            .any(|object| object.schema == stats_schema && object.name == name)
        {
            if if_not_exists {
                return Ok(Some(SqlResult::command("CREATE STATISTICS")));
            }
            return Err(SqlError::data_exception_public(
                "42P07",
                format!("statistics object \"{name}\" already exists"),
                None,
            ));
        }
        let mut relation_row_type_oid = reserved_table_identity(self.db_ref(), &schema)?;
        let mut expression_columns = None;
        if !expressions.is_empty() {
            if relation_row_type_oid.is_some() {
                let mut bound = BTreeSet::new();
                let mut resolved = Vec::with_capacity(expressions.len());
                for mut expr in expression_defs {
                    if !bind_statistics_expression(&mut expr, &schema, &mut bound, None) {
                        break;
                    }
                    resolved.push(crate::sql_text::sql_text(&expr));
                }
                if resolved.len() == expressions.len() {
                    expression_columns = Some(bound);
                    expressions = resolved;
                }
            }
            if expression_columns.is_none() {
                relation_row_type_oid = None;
            }
        }
        let object = StatsObject {
            name,
            schema: stats_schema,
            table,
            relation_row_type_oid,
            columns,
            expressions,
            expression_columns,
            kinds,
            owner: current_user_from_gucs(&self.session_gucs),
            stattarget: None,
        };
        self.record_stats_undo(&object.schema, &object.name)?;
        save(self.db_mut()?, &object)?;
        Ok(Some(SqlResult::command("CREATE STATISTICS")))
    }

    fn find_statistics(&self, name: &str) -> Result<Option<StatsObject>> {
        let (schema, name) = split_name(name);
        Ok(list_stats(self.db_ref())?
            .into_iter()
            .find(|object| object.name == name && object.schema == schema))
    }

    fn require_statistics_owner(&self, object: &StatsObject) -> Result<()> {
        if self.current_user_is_superuser()? || self.current_user_holds_role(&object.owner)? {
            return Ok(());
        }
        Err(SqlError::BicDb(BicDbError::Authorization(format!(
            "must be owner of statistics object {}",
            object.name
        ))))
    }

    fn alter_statistics(&mut self, words: &[String]) -> Result<SqlResult> {
        // ALTER STATISTICS [IF EXISTS] name { RENAME TO n | SET STATISTICS n
        // | OWNER TO r | SET SCHEMA s }
        let mut index = 2;
        let mut if_exists = false;
        if words
            .get(2)
            .is_some_and(|word| word.eq_ignore_ascii_case("if"))
            && words
                .get(3)
                .is_some_and(|word| word.eq_ignore_ascii_case("exists"))
        {
            if_exists = true;
            index = 4;
        }
        let name = words
            .get(index)
            .ok_or_else(|| syntax("ALTER STATISTICS requires a name"))?;
        let Some(mut object) = self.find_statistics(name)? else {
            if if_exists {
                return Ok(SqlResult::command("ALTER STATISTICS"));
            }
            return Err(undefined_object(&split_name(name).1));
        };
        self.require_statistics_owner(&object)?;
        let action = words[index + 1..]
            .iter()
            .map(|word| word.to_ascii_lowercase())
            .collect::<Vec<_>>();
        let original = (object.schema.clone(), object.name.clone());
        match action
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .as_slice()
        {
            ["rename", "to", _] => {
                let new_name = split_name(&words[index + 3]).1;
                if list_stats(self.db_ref())?
                    .iter()
                    .any(|other| other.schema == object.schema && other.name == new_name)
                {
                    return Err(SqlError::data_exception_public(
                        "42P07",
                        format!(
                            "statistics object \"{new_name}\" already exists in schema \"{}\"",
                            object.schema
                        ),
                        None,
                    ));
                }
                object.name = new_name;
            }
            ["set", "statistics", value] => {
                let value = if *value == "default" {
                    None
                } else {
                    let target = value
                        .parse::<i64>()
                        .map_err(|_| syntax("invalid statistics target"))?;
                    if !(-1..=10000).contains(&target) {
                        return Err(SqlError::invalid_parameter_value(format!(
                            "statistics target {target} is out of range"
                        )));
                    }
                    (target >= 0).then_some(target)
                };
                object.stattarget = value;
            }
            ["owner", "to", _] => object.owner = crate::normalize_role_name(&words[index + 3]),
            ["set", "schema", _] => object.schema = normalize_object_name(&words[index + 3]),
            _ => return Err(syntax("unsupported ALTER STATISTICS form")),
        }
        self.record_stats_undo(&original.0, &original.1)?;
        delete(self.db_mut()?, &original.0, &original.1)?;
        self.record_stats_undo(&object.schema, &object.name)?;
        save(self.db_mut()?, &object)?;
        Ok(SqlResult::command("ALTER STATISTICS"))
    }

    fn drop_statistics(&mut self, text: &str) -> Result<SqlResult> {
        let mut rest = text[text
            .to_ascii_lowercase()
            .find("statistics")
            .expect("keyword")
            + 10..]
            .trim();
        let mut if_exists = false;
        if rest.len() >= 9 && rest[..9].eq_ignore_ascii_case("if exists") {
            if_exists = true;
            rest = rest[9..].trim();
        }
        let lower = rest.to_ascii_lowercase();
        for tail in [" cascade", " restrict"] {
            if lower.ends_with(tail) {
                rest = rest[..rest.len() - tail.len()].trim_end();
            }
        }
        let mut targets = Vec::new();
        for name in split_top_level_commas_nested(rest) {
            match self.find_statistics(name.trim())? {
                Some(object) => targets.push(object),
                None if if_exists => {}
                None => return Err(undefined_object(&split_name(name.trim()).1)),
            }
        }
        for object in targets {
            self.require_statistics_owner(&object)?;
            self.record_stats_undo(&object.schema, &object.name)?;
            delete(self.db_mut()?, &object.schema, &object.name)?;
        }
        Ok(SqlResult::command("DROP STATISTICS"))
    }
}

fn statistics_object_oid(object: &StatsObject) -> i64 {
    stable_name_hash_wide(
        1_900_000_000,
        &format!("pg_statistic_ext:{}", key(&object.schema, &object.name)),
        100_000_000,
    )
}

pub(crate) fn statistics_definition_for_oid(
    db: &BicDb,
    oid: i64,
    columns_only: bool,
) -> Result<Option<String>> {
    let mut matches = list_stats(db)?
        .into_iter()
        .filter(|object| statistics_object_oid(object) == oid);
    let Some(object) = matches.next() else {
        return Ok(None);
    };
    if matches.next().is_some() {
        return Err(unsupported("statistics definition oid is ambiguous"));
    }
    let Some(schema) = load_schema(db, &object.table)? else {
        return Ok(None);
    };
    // PostgreSQL prints simple keys in attribute-number order.
    let columns = schema
        .columns
        .iter()
        .filter(|column| !column.hidden && object.columns.contains(&column.name))
        .map(|column| pg_quote_ident(&column.name))
        .collect::<Vec<_>>();
    if columns.len() != object.columns.len() {
        return Ok(None);
    }
    if !object.expressions.is_empty() {
        return Err(unsupported(
            "deparsing statistics expressions requires their resolved definition",
        ));
    }
    let columns = columns.join(", ");
    if columns_only {
        return Ok(Some(columns));
    }
    let kinds = [('d', "ndistinct"), ('f', "dependencies"), ('m', "mcv")]
        .into_iter()
        .filter_map(|(kind, name)| object.kinds.contains(&kind).then_some(name))
        .collect::<Vec<_>>();
    let kinds = if kinds.len() == 3 {
        String::new()
    } else {
        format!(" ({})", kinds.join(", "))
    };
    let table = pg_quote_ident(&catalog_display_name(&schema.name));
    // Resolve the unqualified spelling under the current statement's search
    // path. The statistics object still belongs to its original table OID.
    let table_sql = if resolve_regclass_oid(db, &table)? == Some(table_relation_oid(&schema)) {
        table
    } else {
        format!("{}.{table}", pg_quote_ident(&schema.schema_name))
    };
    Ok(Some(format!(
        "CREATE STATISTICS {}.{}{kinds} ON {columns} FROM {table_sql}",
        pg_quote_ident(&object.schema),
        pg_quote_ident(&object.name),
    )))
}

/// `pg_statistic_ext` rows.
pub(crate) fn pg_statistic_ext_rows(db: &BicDb) -> Result<Vec<BTreeMap<String, SqlValue>>> {
    let table_oids = table_oids(db);
    let mut rows = Vec::new();
    for object in list_stats(db)? {
        let schema = load_schema(db, &object.table)?;
        let mut keys = object
            .columns
            .iter()
            .filter_map(|column| {
                schema
                    .as_ref()?
                    .columns
                    .iter()
                    .position(|candidate| &candidate.name == column)
                    .map(|index| index + 1)
            })
            .collect::<Vec<_>>();
        keys.sort_unstable();
        let keys = keys
            .into_iter()
            .map(|key| key.to_string())
            .collect::<Vec<_>>()
            .join(" ");
        rows.push(virtual_row([
            ("oid", SqlValue::Int(statistics_object_oid(&object))),
            (
                "stxrelid",
                SqlValue::Int(*table_oids.get(&object.table).unwrap_or(&0)),
            ),
            ("stxname", SqlValue::String(object.name.clone())),
            ("stxnamespace", SqlValue::Int(namespace_oid(&object.schema))),
            ("stxowner", SqlValue::Int(role_oid(&object.owner))),
            ("stxkeys", SqlValue::String(keys)),
            (
                "stxstattarget",
                object
                    .stattarget
                    .map(SqlValue::Int)
                    .unwrap_or(SqlValue::Null),
            ),
            (
                "stxkind",
                array_value(
                    object
                        .kinds
                        .iter()
                        .map(|kind| SqlValue::String(kind.to_string()))
                        .collect(),
                ),
            ),
            (
                "stxexprs",
                if object.expressions.is_empty() {
                    SqlValue::Null
                } else {
                    SqlValue::String(object.expressions.join(", "))
                },
            ),
        ]));
    }
    Ok(rows)
}

pub(crate) const PG_STATISTIC_EXT_COLUMNS: [(&str, &str); 9] = [
    ("oid", "oid"),
    ("stxrelid", "oid"),
    ("stxname", "name"),
    ("stxnamespace", "oid"),
    ("stxowner", "oid"),
    ("stxkeys", "int2vector"),
    ("stxstattarget", "int2"),
    ("stxkind", "char[]"),
    ("stxexprs", "pg_node_tree"),
];
