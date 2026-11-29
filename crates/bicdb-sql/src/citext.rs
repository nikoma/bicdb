//! PostgreSQL citext base type and scalar comparisons in the database's C locale.
use crate::*;
use sqlparser::ast::{CastKind, FunctionArgumentList, ObjectNamePart};
use std::cell::Cell;
use std::ops::ControlFlow;

pub(crate) const NAME: &str = "citext";
pub(crate) const VERSION: &str = "1.8";
pub(crate) const DESCRIPTION: &str = "data type for case-insensitive character strings";

pub(crate) fn member(schema: String, owner: String, oid: i64, array_oid: i64) -> UserTypeSchema {
    UserTypeSchema {
        name: NAME.into(),
        schema_name: schema,
        owner,
        comment: Some(DESCRIPTION.into()),
        acl_explicit: false,
        oid,
        array_oid,
        kind: UserTypeKind::Base {
            codec_type: "text".into(),
            input: "citextin".into(),
            output: "citextout".into(),
            receive: Some("citextrecv".into()),
            send: Some("citextsend".into()),
            internal_length: -1,
            passed_by_value: false,
            alignment: 'i',
            storage: 'x',
            category: 'S',
            preferred: false,
            default_expr: None,
            element_type: None,
            delimiter: ',',
            collatable: true,
        },
    }
}

/// The OID for an already resolved scalar citext result type.
pub fn pg_citext_type_oid_by_name(db: &BicDb, declaration: &str) -> Result<Option<i32>> {
    if declaration.rsplit('.').next() != Some(NAME) {
        return Ok(None);
    }
    let Some(member) = load_extension_schema(db, NAME)?.and_then(|extension| extension.citext_type)
    else {
        return Ok(None);
    };
    if member.column_type(false).formatted_name() != declaration {
        return Ok(None);
    }
    i32::try_from(member.oid)
        .map(Some)
        .map_err(|_| SqlError::numeric_value_out_of_range("citext type OID exceeds int4"))
}

pub(crate) fn is_member(kind: &UserTypeKind) -> bool {
    matches!(kind, UserTypeKind::Base { input, .. } if input == "citextin")
}

pub(crate) fn unsupported() -> SqlError {
    SqlError::Unsupported(
        "citext currently supports scalar SELECT projections and ordinary scalar comparisons"
            .into(),
    )
}

pub(crate) fn unsupported_heap_use() -> SqlError {
    SqlError::Unsupported(
        "stored citext supports heap columns, simple unique B-tree indexes, literal INSERT and simple SELECT".into(),
    )
}

fn stored_member(column: &ColumnSchema) -> Option<&UserTypeColumnSchema> {
    column.user_type.as_ref().filter(|ty| is_member(&ty.kind))
}

pub(crate) fn has_heap_columns(schema: &TableSchema) -> bool {
    schema
        .columns
        .iter()
        .any(|column| stored_member(column).is_some())
}

fn installed_member(db: &BicDb) -> Result<Option<UserTypeSchema>> {
    Ok(load_extension_schema(db, NAME)?.and_then(|ext| ext.citext_type))
}

pub(crate) fn heap_column_from_def(db: &BicDb, column: &ColumnDef) -> Result<ColumnSchema> {
    if !names_citext(&column.data_type) {
        return column_schema_from_def(db, column);
    }
    let Some(ty) = lookup_user_type_column_from_data_type(db, &column.data_type)?
        .filter(|ty| is_member(&ty.kind))
    else {
        return column_schema_from_def(db, column);
    };
    if ty.array
        || column
            .options
            .iter()
            .any(|option| !matches!(option.option, ColumnOption::Null | ColumnOption::NotNull))
        || !installed_member(db)?.is_some_and(|member| member.oid == ty.oid)
    {
        return Err(unsupported_heap_use());
    }
    let _scope = ScalarScope::enter(true);
    column_schema_from_def(db, column)
}

pub(crate) fn guard_memory_table(db: &BicDb, sql: &str) -> Result<()> {
    for statement in parse_statements(sql)? {
        if let Statement::CreateTable(table) = statement {
            for column in &table.columns {
                if names_citext(&column.data_type)
                    && lookup_user_type_column_from_data_type(db, &column.data_type)?
                        .is_some_and(|ty| is_member(&ty.kind))
                {
                    return Err(unsupported_heap_use());
                }
            }
        }
    }
    Ok(())
}

pub(crate) fn validate_heap_schema(db: &BicDb, schema: &TableSchema) -> Result<()> {
    if !has_heap_columns(schema) {
        return Ok(());
    }
    if !schema.has_hidden_primary_key()
        || !schema.constraints.is_empty()
        || schema
            .indexes
            .iter()
            .any(|index| catalog_index_column(schema, index).is_none())
        || schema.partitioning.is_some()
        || schema.partition_of.is_some()
        || schema.of_type.is_some()
        || !schema.inherits.is_empty()
        || !schema.inheritance_children.is_empty()
        || schema.rls_enabled
        || schema.rls_forced
        || !schema.policies.is_empty()
        || crate::search_path::is_temp_schema(&schema.schema_name)
    {
        return Err(unsupported_heap_use());
    }
    let member = installed_member(db)?.ok_or_else(unsupported_heap_use)?;
    if schema.columns.iter().any(|column| {
        stored_member(column).is_some_and(|ty| {
            ty.oid != member.oid
                || ty.array
                || column.primary_key
                || column.collation.is_some()
                || column.default_value.is_some()
                || column.default_expr.is_some()
                || column.generated_expr.is_some()
        })
    }) {
        return Err(unsupported_heap_use());
    }
    Ok(())
}

fn catalog_index_column<'a>(
    schema: &'a TableSchema,
    index: &IndexSchema,
) -> Option<&'a ColumnSchema> {
    if !index.unique
        || index.access_method != "btree"
        || index.metadata_only
        || !index.source_expressions.is_empty()
        || !index.operator_classes.is_empty()
        || !index.internal_index_names.is_empty()
        || index.predicate.is_some()
        || index.partition_parent.is_some()
    {
        return None;
    }
    let parts = sql_identifier_parts(&index.expression).ok()?;
    index_column(schema, &IndexField::MetadataPath(parts))
        .filter(|column| index.collations.as_slice() == [column.collation_oid()])
}

pub(crate) fn create_index_column<'a>(
    schema: &'a TableSchema,
    index: &CreateIndex,
) -> Result<Option<&'a ColumnSchema>> {
    if !has_heap_columns(schema) {
        return Ok(None);
    }
    let [entry] = index.columns.as_slice() else {
        return Err(unsupported_heap_use());
    };
    if !index.unique
        || index.concurrently
        || !matches!(index.using, None | Some(sqlparser::ast::IndexType::BTree))
        || !index.include.is_empty()
        || index.nulls_distinct == Some(false)
        || !index.with.is_empty()
        || index.predicate.is_some()
        || !index.index_options.is_empty()
        || !index.alter_options.is_empty()
        || entry.operator_class.is_some()
        || entry.column.options.asc.is_some()
        || entry.column.options.nulls_first.is_some()
        || !matches!(&entry.column.expr, Expr::Identifier(_))
    {
        return Err(unsupported_heap_use());
    }
    heap_column(schema, &entry.column.expr)
        .filter(|column| stored_member(column).is_some_and(|ty| !ty.array))
        .map(Some)
        .ok_or_else(unsupported_heap_use)
}

pub(crate) fn index_column<'a>(
    schema: &'a TableSchema,
    field: &IndexField,
) -> Option<&'a ColumnSchema> {
    let IndexField::MetadataPath(path) = field else {
        return None;
    };
    let [name] = path.as_slice() else {
        return None;
    };
    schema
        .column(name)
        .filter(|column| !column.hidden && stored_member(column).is_some_and(|ty| !ty.array))
}

pub(crate) fn reject_indexes(schema: &TableSchema) -> Result<()> {
    if has_heap_columns(schema) {
        return Err(unsupported_heap_use());
    }
    Ok(())
}

fn heap_relation(db: &BicDb, name: &ObjectName) -> Result<Option<Arc<TableSchema>>> {
    let relation = relation_name(name)?;
    let relation = resolve_session_relation_name_if_exists(db, &relation);
    Ok(load_schema_shared(db, &relation)?.filter(|schema| has_heap_columns(schema)))
}

pub(crate) fn reads_heap<T: sqlparser::ast::Visit>(db: &BicDb, node: &T) -> Result<bool> {
    if !db.sql_citext_heap_v1_enabled() {
        return Ok(false);
    }
    match sqlparser::ast::visit_relations(node, |name| match heap_relation(db, name) {
        Ok(Some(_)) => ControlFlow::Break(Ok(true)),
        Ok(None) => ControlFlow::Continue(()),
        Err(error) => ControlFlow::Break(Err(error)),
    }) {
        ControlFlow::Break(result) => result,
        ControlFlow::Continue(()) => Ok(false),
    }
}

pub(crate) fn guard_heap_statement(db: &BicDb, statement: &Statement) -> Result<()> {
    if !db.sql_citext_heap_v1_enabled() {
        return Ok(());
    }
    match statement {
        Statement::Query(_) | Statement::Drop { .. } => return Ok(()),
        Statement::CreateIndex(index) if heap_relation(db, &index.table_name)?.is_some() => {
            return Ok(());
        }
        Statement::Insert(insert) => {
            if let TableObject::TableName(name) = &insert.table {
                if heap_relation(db, name)?.is_some() {
                    return validate_heap_insert(insert, true);
                }
            }
        }
        Statement::AlterTable(alter) if heap_relation(db, &alter.name)?.is_some() => {
            return Err(unsupported_heap_use());
        }
        _ => {}
    }
    if reads_heap(db, statement)? {
        return Err(unsupported_heap_use());
    }
    Ok(())
}

fn heap_column<'a>(schema: &'a TableSchema, expr: &Expr) -> Option<&'a ColumnSchema> {
    match expr {
        Expr::Identifier(ident) => schema.column(&ident_value(ident)).filter(|col| !col.hidden),
        Expr::Nested(inner) => heap_column(schema, inner),
        _ => None,
    }
}

/// Only an equality already rewritten by the heap binder has the same
/// semantics as the folded key. Cast-to-text comparisons retain spelling.
fn index_equality_literal<'a>(
    selection: &'a Expr,
    schema: &TableSchema,
    column: &ColumnSchema,
) -> Option<&'a str> {
    fn folded_operand(operand: &Expr) -> Option<&Expr> {
        let Expr::Function(fun) = operand else {
            return None;
        };
        let FunctionArguments::List(args) = &fun.args else {
            return None;
        };
        let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Cast { expr, .. }))) =
            args.args.first()
        else {
            return None;
        };
        (text_operand(expr, true) == *operand).then_some(expr.as_ref())
    }
    for term in and_terms(selection) {
        let Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } = term
        else {
            continue;
        };
        for (key, bound) in [(left, right), (right, left)] {
            let Some(key) = folded_operand(key) else {
                continue;
            };
            if !heap_column(schema, key).is_some_and(|key| key.name == column.name) {
                continue;
            }
            if let Some(Expr::Value(value)) = folded_operand(bound) {
                if let Value::SingleQuotedString(literal) = &value.value {
                    return Some(literal);
                }
            }
        }
    }
    None
}

fn native_index_matches(
    definition: &IndexDefinition,
    schema: &TableSchema,
    index: &IndexSchema,
    column: &ColumnSchema,
) -> bool {
    definition.name == sql_index_storage_name(&schema.schema_name, &index.name)
        && definition.collection == schema.name
        && definition.kind == IndexKind::BTree
        && definition.unique
        && !definition.nulls_not_distinct
        && definition.predicate.is_none()
        && definition.exclusion.is_none()
        && matches!(definition.fields.as_slice(), [field] if index_column(schema, field).is_some_and(|key| key.name == column.name))
}

/// A killed process can interrupt native and SQL index publication. Do not
/// admit writes with missing uniqueness enforcement or an invisible unique key.
pub(crate) fn validate_index_writes(db: &BicDb, schema: &TableSchema) -> Result<()> {
    if !db.sql_citext_btree_v1_enabled() && schema.indexes.is_empty() {
        return Ok(());
    }
    let indexes = index_definitions_shared(db);
    let native = || {
        indexes.iter().filter(|index| {
            index.collection == schema.name
                && index
                    .fields
                    .iter()
                    .any(|field| index_column(schema, field).is_some())
        })
    };
    let valid = |index, definition| {
        catalog_index_column(schema, index)
            .is_some_and(|column| native_index_matches(definition, schema, index, column))
    };
    if !schema
        .indexes
        .iter()
        .all(|index| native().any(|definition| valid(index, definition)))
        || !native().all(|definition| schema.indexes.iter().any(|index| valid(index, definition)))
    {
        return Err(SqlError::Unsupported(
            "CITEXT index catalog and native storage disagree; drop the incomplete index before writing".into(),
        ));
    }
    Ok(())
}

pub(crate) fn index_probe(
    db: &BicDb,
    schema: &TableSchema,
    selection: &Expr,
) -> Result<Option<(String, IndexValue)>> {
    if schema.indexes.is_empty() || !db.sql_citext_btree_v1_enabled() || !has_heap_columns(schema) {
        return Ok(None);
    }
    let native_indexes = index_definitions_shared(db);
    for index in &schema.indexes {
        let Some(column) = catalog_index_column(schema, index) else {
            continue;
        };
        let Some(literal) = index_equality_literal(selection, schema, column) else {
            continue;
        };
        if let Some(definition) = native_indexes
            .iter()
            .find(|definition| native_index_matches(definition, schema, index, column))
        {
            let key = column_typed_index_label(column, &SqlValue::String(literal.into()))?;
            return Ok(Some((definition.name.clone(), IndexValue::String(key))));
        }
    }
    Ok(None)
}

fn bind_heap_predicate(
    schema: &TableSchema,
    member: &UserTypeSchema,
    expr: &mut Expr,
) -> Result<()> {
    match expr {
        Expr::Nested(inner) => bind_heap_predicate(schema, member, inner),
        Expr::IsNull(inner) | Expr::IsNotNull(inner) if heap_column(schema, inner).is_some() => {
            Ok(())
        }
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And | BinaryOperator::Or,
            right,
        } => {
            bind_heap_predicate(schema, member, left)?;
            bind_heap_predicate(schema, member, right)
        }
        Expr::BinaryOp { left, op, right }
            if matches!(
                op,
                BinaryOperator::Eq
                    | BinaryOperator::NotEq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq
            ) =>
        {
            let member_operand = |operand: &Expr| {
                heap_column(schema, operand)
                    .and_then(stored_member)
                    .is_some_and(|ty| !ty.array && ty.oid == member.oid)
            };
            let left_member = member_operand(left);
            let right_member = member_operand(right);
            let literal = |operand: &Expr| match operand {
                Expr::Cast {
                    expr, data_type, ..
                } if is_text_type(data_type) => crate::planner::is_unknown_literal(expr),
                _ => crate::planner::is_unknown_literal(operand),
            };
            if !(left_member || right_member)
                || !(left_member || literal(left))
                || !(right_member || literal(right))
            {
                return Err(unsupported_heap_use());
            }
            let fold = (left_member || crate::planner::is_unknown_literal(left))
                && (right_member || crate::planner::is_unknown_literal(right))
                && crate::search_path::current_schema_names(false).contains(&member.schema_name);
            // This rewrite runs after SQL operator binding. The executor's
            // standard comparison is already the comparison of the text keys.
            let operator = op.clone();
            *expr = Expr::BinaryOp {
                left: Box::new(text_operand(left, fold)),
                op: operator,
                right: Box::new(text_operand(right, fold)),
            };
            Ok(())
        }
        _ => Err(unsupported_heap_use()),
    }
}

pub(crate) fn bind_heap_query(db: &BicDb, query: &Query) -> Result<Option<Box<Query>>> {
    if !reads_heap(db, query)? {
        return Ok(None);
    }
    let mut bound = Box::new(query.clone());
    if !has_simple_select_shape(&bound)
        || bound.for_clause.is_some()
        || bound.settings.is_some()
        || bound.format_clause.is_some()
        || !bound.pipe_operators.is_empty()
    {
        return Err(unsupported_heap_use());
    }
    let SetExpr::Select(select) = bound.body.as_mut() else {
        return Err(unsupported_heap_use());
    };
    if select.top.is_some()
        || select.prewhere.is_some()
        || select.exclude.is_some()
        || select.value_table_mode.is_some()
        || select.select_modifiers.is_some()
        || !select.lateral_views.is_empty()
        || !select.connect_by.is_empty()
        || !select.cluster_by.is_empty()
        || !select.distribute_by.is_empty()
        || !select.sort_by.is_empty()
        || !select.optimizer_hints.is_empty()
    {
        return Err(unsupported_heap_use());
    }
    let [TableWithJoins {
        relation:
            TableFactor::Table {
                name,
                alias: None,
                args: None,
                version: None,
                with_ordinality: false,
                json_path: None,
                sample: None,
                with_hints,
                partitions,
                index_hints,
            },
        joins,
    }] = select.from.as_slice()
    else {
        return Err(unsupported_heap_use());
    };
    if !joins.is_empty()
        || !with_hints.is_empty()
        || !partitions.is_empty()
        || !index_hints.is_empty()
    {
        return Err(unsupported_heap_use());
    }
    let schema = heap_relation(db, name)?.ok_or_else(unsupported_heap_use)?;
    let member = installed_member(db)?.ok_or_else(unsupported_heap_use)?;
    for item in &mut select.projection {
        match item {
            SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
                if heap_column(&schema, expr).is_some() {
                    continue;
                }
                if matches!(expr, Expr::Cast {expr, data_type, ..}
                    if is_text_type(data_type) && heap_column(&schema, expr).is_some())
                {
                    continue;
                }
                bind_heap_predicate(&schema, &member, expr)?;
            }
            SelectItem::Wildcard(options)
                if *options == sqlparser::ast::WildcardAdditionalOptions::default() => {}
            _ => return Err(unsupported_heap_use()),
        }
    }
    if let Some(selection) = &mut select.selection {
        bind_heap_predicate(&schema, &member, selection)?;
    }
    Ok(Some(bound))
}

pub(crate) fn validate_heap_insert(insert: &Insert, no_ctes: bool) -> Result<()> {
    let Some(source) = insert.source.as_deref() else {
        return Err(unsupported_heap_use());
    };
    let SetExpr::Values(values) = source.body.as_ref() else {
        return Err(unsupported_heap_use());
    };
    if !no_ctes
        || insert.on.is_some()
        || insert.returning.is_some()
        || source.with.is_some()
        || source.order_by.is_some()
        || source.limit_clause.is_some()
        || source.fetch.is_some()
        || !source.locks.is_empty()
        || values
            .rows
            .iter()
            .flat_map(|row| row.iter())
            .any(|expr| !matches!(expr, Expr::Value(_)))
    {
        return Err(unsupported_heap_use());
    }
    Ok(())
}

pub(crate) fn guard_extension_drop(db: &BicDb, oid: i64, cascade: bool) -> Result<()> {
    if !db.sql_citext_heap_v1_enabled() {
        return Ok(());
    }
    let used = list_schemas(db)?.iter().any(|schema| {
        schema
            .columns
            .iter()
            .any(|column| stored_member(column).is_some_and(|ty| ty.oid == oid))
    });
    if used {
        return Err(if cascade {
            SqlError::Unsupported(
                "DROP EXTENSION citext CASCADE with dependent columns is not supported".into(),
            )
        } else {
            SqlError::dependent_objects_still_exist(
                "cannot drop extension citext because other objects depend on it",
            )
        });
    }
    Ok(())
}

thread_local! {
    static SCALAR: Cell<bool> = const { Cell::new(false) };
}

pub(crate) struct ScalarScope(bool);

impl ScalarScope {
    pub(crate) fn enter(allowed: bool) -> Self {
        Self(SCALAR.replace(allowed))
    }

    pub(crate) fn allowed() -> bool {
        SCALAR.get()
    }
}

impl Drop for ScalarScope {
    fn drop(&mut self) {
        SCALAR.set(self.0);
    }
}

// The ordinary user-type resolver defaults unqualified types to public. Use
// the SQL search path for this extension, preserving any earlier user type.
pub(crate) fn resolve_unqualified(
    db: &BicDb,
    array: bool,
) -> Result<Option<Option<UserTypeColumnSchema>>> {
    let Some(member) = load_extension_schema(db, NAME)?.and_then(|ext| ext.citext_type) else {
        return Ok(None);
    };
    for namespace in crate::search_path::current_schema_names(false) {
        if namespace == member.schema_name {
            return Ok(Some(Some(member.column_type(array))));
        }
        if let Some(user_type) = load_user_type(db, &namespace, NAME)? {
            return Ok(Some(Some(user_type.column_type(array))));
        }
        if let Some(schema) = relation_row_schema_by_type_name(db, &namespace, NAME)? {
            return Ok(Some(Some(table_row_type_column(&schema, array))));
        }
    }
    Ok(Some(None))
}

fn expression_member(db: &BicDb, expr: &Expr) -> Result<Option<UserTypeColumnSchema>> {
    let data_type = match expr {
        Expr::Cast { data_type, .. } => data_type,
        Expr::TypedString(value) => &value.data_type,
        _ => return Ok(None),
    };
    if !names_citext(data_type) {
        return Ok(None);
    }
    match lookup_user_type_column_from_data_type(db, data_type) {
        Ok(value) => Ok(value.filter(|user_type| is_member(&user_type.kind))),
        // Leave a missing or otherwise invalid type to normal resolution.
        Err(SqlError::UndefinedType { .. }) => Ok(None),
        Err(error) => Err(error),
    }
}

fn names_citext(data_type: &DataType) -> bool {
    match data_type {
        DataType::Custom(name, _) => name
            .0
            .last()
            .and_then(|part| part.as_ident())
            .is_some_and(|ident| ident_value(ident) == NAME),
        DataType::Array(
            ArrayElemTypeDef::AngleBracket(element)
            | ArrayElemTypeDef::SquareBracket(element, _)
            | ArrayElemTypeDef::Parenthesis(element),
        ) => names_citext(element),
        _ => false,
    }
}

pub(crate) fn contains_member<T: sqlparser::ast::Visit>(db: &BicDb, node: &T) -> Result<bool> {
    match sqlparser::ast::visit_expressions(node, |expr| match expression_member(db, expr) {
        Ok(Some(_)) => ControlFlow::Break(Ok(true)),
        Ok(None) => ControlFlow::Continue(()),
        Err(error) => ControlFlow::Break(Err(error)),
    }) {
        ControlFlow::Break(result) => result,
        ControlFlow::Continue(()) => Ok(false),
    }
}

fn scalar_member(db: &BicDb, expr: &Expr) -> Result<Option<UserTypeColumnSchema>> {
    let expr = match expr {
        Expr::Nested(inner) => return scalar_member(db, inner),
        expr => expr,
    };
    let Some(member) = expression_member(db, expr)? else {
        return Ok(None);
    };
    if member.array
        || matches!(expr, Expr::Cast { expr, .. } if contains_member(db, expr.as_ref())?)
        || sqlparser::ast::visit_expressions(expr, |inner| {
            if matches!(inner, Expr::Collate { .. }) {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        })
        .is_break()
    {
        return Err(unsupported());
    }
    Ok(Some(member))
}

fn is_text_type(data_type: &DataType) -> bool {
    pg_type_from_data_type(data_type)
        .is_ok_and(|(name, _)| matches!(name.as_str(), "text" | "varchar"))
}

fn explicitly_text(expr: &Expr) -> bool {
    match expr {
        Expr::Nested(inner) => explicitly_text(inner),
        Expr::Cast { data_type, .. } => is_text_type(data_type),
        _ => false,
    }
}

fn bind_projection(db: &BicDb, expr: &mut Expr) -> Result<()> {
    if !contains_member(db, expr)? || scalar_member(db, expr)?.is_some() {
        return Ok(());
    }
    match expr {
        Expr::Nested(inner) => bind_projection(db, inner),
        Expr::Cast {
            expr: inner,
            data_type,
            ..
        } if is_text_type(data_type) && scalar_member(db, inner)?.is_some() => Ok(()),
        Expr::Function(function)
            if matches!(
                object_name_parts(&function.name).as_slice(),
                [name] if name == "pg_typeof"
            ) || matches!(
                object_name_parts(&function.name).as_slice(),
                [schema, name] if schema == "pg_catalog" && name == "pg_typeof"
            ) =>
        {
            let args = crate::function_arg_list(function);
            if function.over.is_none()
                && function.filter.is_none()
                && args.len() == 1
                && args
                    .first()
                    .is_some_and(|arg| scalar_member(db, arg).is_ok_and(|m| m.is_some()))
            {
                Ok(())
            } else {
                Err(unsupported())
            }
        }
        Expr::IsNull(inner) | Expr::IsNotNull(inner) if scalar_member(db, inner)?.is_some() => {
            Ok(())
        }
        Expr::BinaryOp { left, op, right }
            if matches!(
                op,
                BinaryOperator::Eq
                    | BinaryOperator::NotEq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq
            ) =>
        {
            let left_member = scalar_member(db, left)?;
            let right_member = scalar_member(db, right)?;
            let Some(member) = left_member.as_ref().or(right_member.as_ref()) else {
                return Err(unsupported());
            };
            let supported =
                |operand: &Expr, member: &Option<UserTypeColumnSchema>| -> Result<bool> {
                    Ok(member.is_some()
                        || (!contains_member(db, operand)?
                            && (crate::planner::is_unknown_literal(operand)
                                || explicitly_text(operand))))
                };
            if !supported(left, &left_member)? || !supported(right, &right_member)? {
                return Err(unsupported());
            }
            let fold = (left_member.is_some() || crate::planner::is_unknown_literal(left))
                && (right_member.is_some() || crate::planner::is_unknown_literal(right))
                && crate::search_path::current_schema_names(false).contains(&member.schema_name);
            // PostgreSQL folds in the database's default LC_CTYPE (C here)
            // before comparing. Typed text selects the ordinary text operator.
            *expr = Expr::BinaryOp {
                left: Box::new(text_operand(left, fold)),
                op: BinaryOperator::PGCustomBinaryOperator(vec![
                    "pg_catalog".into(),
                    op.to_string(),
                ]),
                right: Box::new(text_operand(right, fold)),
            };
            Ok(())
        }
        _ => Err(unsupported()),
    }
}

fn text_operand(operand: &Expr, fold: bool) -> Expr {
    let text = Expr::Cast {
        kind: CastKind::Cast,
        expr: Box::new(operand.clone()),
        data_type: DataType::Text,
        array: false,
        format: None,
    };
    if !fold {
        return text;
    }
    let string = |value: &str| Expr::Value(Value::SingleQuotedString(value.into()).into());
    Expr::Function(Function {
        name: ObjectName(vec![
            ObjectNamePart::Identifier(Ident::new("pg_catalog")),
            ObjectNamePart::Identifier(Ident::new("translate")),
        ]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: [
                text,
                string("ABCDEFGHIJKLMNOPQRSTUVWXYZ"),
                string("abcdefghijklmnopqrstuvwxyz"),
            ]
            .into_iter()
            .map(|arg| FunctionArg::Unnamed(FunctionArgExpr::Expr(arg)))
            .collect(),
            clauses: Vec::new(),
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: Vec::new(),
    })
}

pub(crate) fn bind_statement(
    db: &BicDb,
    statement: &Statement,
    role: &str,
) -> Result<Option<Box<Statement>>> {
    if !contains_member(db, statement)? {
        return Ok(None);
    }
    if let Some(extension) = load_extension_schema(db, NAME)? {
        if !role_can_use_schema(db, role, &extension.schema)? {
            return Err(SqlError::BicDb(BicDbError::Authorization(format!(
                "permission denied for schema {}",
                extension.schema,
            ))));
        }
    }
    let mut bound = Box::new(statement.clone());
    let Statement::Query(query) = bound.as_mut() else {
        return Err(unsupported());
    };
    if !is_scalar_select(query) {
        return Err(unsupported());
    }
    let SetExpr::Select(select) = query.body.as_mut() else {
        unreachable!("verified scalar SELECT");
    };
    for item in &mut select.projection {
        match item {
            SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
                bind_projection(db, expr)?;
            }
            _ => return Err(unsupported()),
        }
    }
    Ok(Some(bound))
}

fn has_simple_select_shape(query: &Query) -> bool {
    let SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    query.with.is_none()
        && query.order_by.is_none()
        && query.limit_clause.is_none()
        && query.fetch.is_none()
        && query.locks.is_empty()
        && select.into.is_none()
        && select.distinct.is_none()
        && select.having.is_none()
        && select.qualify.is_none()
        && select.named_window.is_empty()
        && matches!(&select.group_by, GroupByExpr::Expressions(keys, modifiers)
            if keys.is_empty() && modifiers.is_empty())
}

fn is_scalar_select(query: &Query) -> bool {
    has_simple_select_shape(query)
        && query
            .body
            .as_select()
            .is_some_and(|select| select.from.is_empty() && select.selection.is_none())
}

fn projection_expression(item: &SelectItem) -> Option<&Expr> {
    match item {
        SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => Some(expr),
        _ => None,
    }
}

fn direct_citext_declaration(expr: &Expr) -> Option<&DataType> {
    match expr {
        Expr::Nested(expr) => direct_citext_declaration(expr),
        Expr::Cast { data_type, .. } if names_citext(data_type) => Some(data_type),
        Expr::TypedString(value) if names_citext(&value.data_type) => Some(&value.data_type),
        _ => None,
    }
}

/// Resolve scalar projection OIDs without opening the executable cast scope.
pub(crate) fn describe_projection_types(
    db: &BicDb,
    query: &Query,
    session: Option<(&HashMap<String, String>, Option<&str>)>,
    columns: &mut [(String, Option<String>)],
) -> Result<()> {
    if !is_scalar_select(query) {
        return Ok(());
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        unreachable!("verified scalar SELECT");
    };
    if select.projection.len() != columns.len()
        || !select
            .projection
            .iter()
            .filter_map(projection_expression)
            .any(|expr| direct_citext_declaration(expr).is_some())
    {
        return Ok(());
    }
    let _path = if let Some((gucs, temp)) = session {
        Some(crate::search_path::PathScope::enter(
            crate::search_path::binding_path_with_temp(db, gucs, temp)?,
        ))
    } else {
        None
    };
    for (item, (_, result_type)) in select.projection.iter().zip(columns) {
        let Some(expr) = projection_expression(item) else {
            continue;
        };
        let Some(data_type) = direct_citext_declaration(expr) else {
            continue;
        };
        // Preserve an undefined-type error here. Resolving only the bare
        // name as text would leak a type outside the connection's path.
        let Some(user_type) = lookup_user_type_column_from_data_type(db, data_type)? else {
            continue;
        };
        if !is_member(&user_type.kind) {
            *result_type = Some(user_type.formatted_name());
            continue;
        }
        let Some(member) = scalar_member(db, expr)? else {
            continue;
        };
        if let Some((gucs, _)) = session {
            let role = current_user_from_gucs(gucs);
            if !role_can_use_schema(db, &role, &member.schema_name)? {
                return Err(SqlError::BicDb(BicDbError::Authorization(format!(
                    "permission denied for schema {}",
                    member.schema_name,
                ))));
            }
        }
        *result_type = Some(member.formatted_name());
    }
    Ok(())
}
