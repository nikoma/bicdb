//! Schema/catalog metadata helpers: foreign key cascade constraint discovery, migration SQL splitting, extension bookkeeping, schema/namespace/extension listing, role membership and ACL values, session relation resolution, and view persistence.
//!
//! Extracted verbatim from `lib.rs` (phase-1 mechanical module split).
//! Moved items were bumped to `pub(crate)` so existing call sites keep
//! resolving; `lib.rs` re-exports this module via `pub use schema_meta::*;`.

// Glue import: bring every crate-root item (including the root's private
// imports and the other split modules' re-exports) into scope so the moved
// code compiles unchanged.
use crate::*;
use sqlparser::ast::{Visit, VisitMut, Visitor, VisitorMut};
use sqlparser::tokenizer::Span;

/// Discover candidates internally, then admit only the actual parent and
/// referencing descriptors before exposing them. An unrelated UPDATE must
/// not observe every table merely to establish that it has no incoming FK.
/// `table` and the partitioned tables it is a partition of: a foreign key
/// that references a partitioned table protects the rows of its partitions.
fn referenced_relation_names(schemas: &[TableSchema], table: &str) -> Vec<String> {
    let mut names = vec![table.to_ascii_lowercase()];
    let mut current = schemas
        .iter()
        .find(|schema| schema.name.eq_ignore_ascii_case(table));
    let mut guard = 0;
    while let Some(link) = current.and_then(|schema| schema.partition_of.as_ref()) {
        guard += 1;
        if guard > 64 {
            break;
        }
        names.push(link.parent_table.to_ascii_lowercase());
        current = schemas
            .iter()
            .find(|schema| schema.name.eq_ignore_ascii_case(&link.parent_table));
    }
    names
}

fn references_one_of(names: &[String], foreign_table: &str) -> bool {
    names
        .iter()
        .any(|name| name.eq_ignore_ascii_case(foreign_table))
}

fn inbound_foreign_key_schemas(db: &BicDb, table: &str) -> Result<Vec<TableSchema>> {
    check_sql_catalog_read(db, SCHEMA_COLLECTION, Some(table))?;
    let schemas = schema_catalog_snapshot_shared(db)?;
    let names = referenced_relation_names(&schemas, table);
    let mut matches = Vec::new();
    for schema in schemas.iter().filter(|schema| schema.constraints.iter().any(|constraint| {
        matches!(constraint, ConstraintSchema::ForeignKey { foreign_table, .. } if references_one_of(&names, foreign_table))
    })) {
        check_sql_catalog_read(db, SCHEMA_COLLECTION, Some(&schema.name))?;
        matches.push(schema.clone());
    }
    Ok(matches)
}

pub(crate) fn inbound_foreign_key_update_constraints_uncached(
    db: &BicDb,
    table: &str,
) -> Result<Vec<InboundForeignKeyUpdate>> {
    let mut constraints = Vec::new();
    let names = referenced_relation_names(&schema_catalog_snapshot_shared(db)?, table);
    for child_schema in inbound_foreign_key_schemas(db, table)?.iter() {
        for constraint in &child_schema.constraints {
            let ConstraintSchema::ForeignKey {
                name,
                columns,
                foreign_table,
                referred_columns,
                on_update,
                ..
            } = constraint
            else {
                continue;
            };
            if references_one_of(&names, foreign_table) {
                constraints.push(InboundForeignKeyUpdate {
                    referenced_table: foreign_table.clone(),
                    child_schema: child_schema.clone(),
                    name: name.clone(),
                    columns: columns.clone(),
                    referred_columns: referred_columns.clone(),
                    on_update: *on_update,
                });
            }
        }
    }
    Ok(constraints)
}

pub(crate) fn inbound_foreign_key_delete_constraints_uncached(
    db: &BicDb,
    table: &str,
) -> Result<Vec<InboundForeignKeyDelete>> {
    sql_profile_foreign_key_parent_delete_schema_scan();
    let mut constraints = Vec::new();
    let names = referenced_relation_names(&schema_catalog_snapshot_shared(db)?, table);
    for child_schema in inbound_foreign_key_schemas(db, table)?.iter() {
        for constraint in &child_schema.constraints {
            let ConstraintSchema::ForeignKey {
                name,
                columns,
                foreign_table,
                referred_columns,
                on_delete,
                ..
            } = constraint
            else {
                continue;
            };
            if references_one_of(&names, foreign_table) {
                constraints.push(InboundForeignKeyDelete {
                    referenced_table: foreign_table.clone(),
                    child_schema: child_schema.clone(),
                    name: name.clone(),
                    columns: columns.clone(),
                    referred_columns: referred_columns.clone(),
                    on_delete: *on_delete,
                });
            }
        }
    }
    Ok(constraints)
}

pub(crate) fn changed_parent_update_keys(
    schema: &TableSchema,
    referred_columns: &[String],
    before_after_records: &[(Record, Record)],
) -> Result<Vec<(Vec<String>, Vec<SqlValue>)>> {
    let mut changes = Vec::new();
    let mut seen = BTreeSet::new();
    for (before, after) in before_after_records {
        let old_key = record_column_values(before, schema, referred_columns);
        let new_key = record_column_values(after, schema, referred_columns);
        if typed_column_values_not_distinct(schema, referred_columns, &old_key, &new_key)? {
            continue;
        }
        let old_label = typed_column_key_label(schema, referred_columns, &old_key)?;
        if seen.insert(old_label.clone()) {
            changes.push((old_label, new_key));
        }
    }
    Ok(changes)
}

pub(crate) fn parse_profiled_statements(db: &BicDb, sql: &str) -> Result<Vec<Statement>> {
    let mut statements = parse_statements_with_session(sql, None, Some(db))?;
    fold_profiled_select_aliases(db, &mut statements)?;
    Ok(statements)
}

pub(crate) fn parse_session_statements(
    db: &BicDb,
    sql: &str,
    authored: bool,
) -> Result<Vec<Statement>> {
    let mut statements = parse_statements_with_session(sql, Some(db), authored.then_some(db))?;
    fold_profiled_select_aliases(db, &mut statements)?;
    Ok(statements)
}

fn unfolded_select_alias(alias: &Ident) -> bool {
    // A label constructed with Ident::new has no authored source spelling.
    alias.quote_style.is_none()
        && alias.span != Span::empty()
        && alias.value.bytes().any(|byte| byte.is_ascii_uppercase())
}

pub(crate) fn has_unfolded_select_alias(statement: &Statement) -> bool {
    struct FindAlias;

    impl Visitor for FindAlias {
        type Break = ();

        fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
            if select.projection.iter().any(|item| {
                matches!(item, SelectItem::ExprWithAlias { alias, .. } if unfolded_select_alias(alias))
            }) {
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
    }

    Visit::visit(statement, &mut FindAlias).is_break()
}

/// Fold authored select-list aliases before planning, caching, or Describe.
/// Oracle lowering and alias generation operate on their own ASTs.
pub(crate) fn fold_profiled_select_aliases(
    db: &BicDb,
    statements: &mut impl VisitMut,
) -> Result<()> {
    struct FoldAliases<'db> {
        db: &'db BicDb,
        postgres: Option<bool>,
    }

    impl VisitorMut for FoldAliases<'_> {
        type Break = SqlError;

        fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<SqlError> {
            for item in &mut select.projection {
                let SelectItem::ExprWithAlias { alias, .. } = item else {
                    continue;
                };
                if !unfolded_select_alias(alias) {
                    continue;
                }
                let postgres = match self.postgres {
                    Some(postgres) => postgres,
                    None => match oracle::is_oracle_database(self.db) {
                        Ok(oracle) => *self.postgres.insert(!oracle),
                        Err(error) => return ControlFlow::Break(error),
                    },
                };
                if !postgres {
                    return ControlFlow::Continue(());
                }
                alias.value.make_ascii_lowercase();
            }
            ControlFlow::Continue(())
        }
    }

    match VisitMut::visit(statements, &mut FoldAliases { db, postgres: None }) {
        ControlFlow::Continue(()) => Ok(()),
        ControlFlow::Break(error) => Err(error),
    }
}

pub(crate) fn parse_statements(sql: &str) -> Result<Vec<Statement>> {
    parse_statements_with_session(sql, None, None)
}

fn parse_statements_with_session(
    sql: &str,
    session_db: Option<&BicDb>,
    authored_db: Option<&BicDb>,
) -> Result<Vec<Statement>> {
    #[cfg(test)]
    SQL_PARSE_STATEMENT_CALLS.with(|calls| *calls.borrow_mut() += 1);

    ensure_parser_stack_margin();
    reject_oversized_sql(sql)?;
    let authored_db = authored_db.filter(|_| crate::json_table::mentions_json_table(sql));
    let atomic = crate::sql_atomic_body::lower(sql);
    let sql = atomic.as_ref().map_or(sql, |lowered| lowered.sql.as_str());
    let recursive = crate::recursive_search_cycle::lower(sql);
    let sql = recursive
        .as_ref()
        .map_or(sql, |lowered| lowered.sql.as_str());
    let lowered_paths = match authored_db {
        Some(db) => crate::json_table::lower_authored_paths(db, sql)?,
        None => None,
    };
    if let Some(lowered) = &lowered_paths {
        reject_oversized_sql(lowered)?;
    }
    let sql = lowered_paths.as_deref().unwrap_or(sql);
    let parse_sql = rewrite_postgres_parse_compat(sql);
    let sql_for_parse = parse_sql.as_deref().unwrap_or(sql);
    let conflict_targets = crate::conflict_inference::lower(sql_for_parse);
    let sql_for_parse = conflict_targets
        .as_ref()
        .map_or(sql_for_parse, |targets| targets.sql.as_str());
    let bounded_sql = crate::boolean_parse::prepare(sql_for_parse)?;
    let sql_for_parse = bounded_sql.as_ref();
    let check_xml_names =
        sql_for_parse.contains("bicdb_xmlattributes") || sql_for_parse.contains("bicdb_xmlforest");
    let mut statements = match crate::table_queries::parse(sql_for_parse) {
        Ok(statements) => statements,
        Err(original) => {
            let rewritten = crate::lock_lists::rewrite(sql_for_parse)?;
            let candidate = rewritten.as_deref().unwrap_or(sql_for_parse);
            reject_oversized_sql(candidate)?;
            let parsed = if rewritten.is_some() {
                crate::table_queries::parse(candidate)
            } else {
                Err(original)
            };
            match parsed {
                Ok(statements) => statements,
                Err(error) => match oracle::lock_waits::parse_lowered(candidate)? {
                    Some(statements) => statements,
                    None => match oracle::collections::multisets::fallback(candidate)? {
                        Some(statements) => statements,
                        None => match oracle::syntax::fallback(candidate)? {
                            Some(statements) => statements,
                            None => return Err(SqlError::InvalidSql(error.to_string())),
                        },
                    },
                },
            }
        }
    };
    // Refuse a pathologically deep expression before ANY recursive pass touches
    // it — the precedence visitor below, the evaluator, and even Drop all
    // overflow the stack (aborting the process) on a hostile AST.
    reject_deep_expressions(&statements)?;
    let check_xmltable_aliases = sql_for_parse.contains("bicdb_xmltable_json");
    let check_xmltable_namespaces =
        sql_for_parse.contains(crate::xml::XMLTABLE_DUPLICATE_NAMESPACE);
    if let Some(targets) = conflict_targets {
        targets.restore(&mut statements)?;
        reject_deep_expressions(&statements)?;
    }
    if let Some(atomic) = &atomic {
        atomic.restore(&mut statements)?;
        reject_deep_expressions(&statements)?;
    }
    if let Some(recursive) = &recursive {
        recursive.restore(&mut statements, session_db)?;
        reject_deep_expressions(&statements)?;
    }
    crate::table_queries::reject_unlowered(&statements)?;
    if check_xml_names {
        crate::xml::validate_xml_constructor_names(&statements)?;
    }
    if check_xmltable_namespaces {
        crate::xml::validate_xmltable_namespaces(&statements)?;
    }
    if check_xmltable_aliases {
        crate::xml::validate_xmltable_aliases(&statements)?;
    }
    restore_postgres_distinct_boolean_precedence(&mut statements);
    restore_postgres_whole_row_function_args(&mut statements);
    crate::similar_to::rewrite_similar_to(&mut statements);
    resolve_pg_typeof_unknown_literals(&mut statements);
    crate::parse_compat_postfix::bind_jsonpath_named_args(&mut statements)?;
    // Catalog and legacy routine text retain their original lowering behavior.
    if let Some(db) = authored_db {
        crate::json_table::validate_authored_columns(db, &statements)?;
    }
    crate::json_table::rewrite_json_tables(&mut statements)?;
    Ok(statements)
}

/// `pg_typeof('literal')` is `unknown` in PostgreSQL: the untyped literal
/// is never resolved to text when nothing asks for a type.
fn resolve_pg_typeof_unknown_literals(statements: &mut Vec<Statement>) {
    let _ = visit_expressions_mut(statements, |expr| {
        if let Expr::Function(function) = expr {
            let is_typeof = object_name(&function.name).is_ok_and(|name| {
                name.eq_ignore_ascii_case("pg_typeof")
                    || name.eq_ignore_ascii_case("pg_catalog.pg_typeof")
            });
            if is_typeof {
                if let FunctionArguments::List(list) = &function.args {
                    if let [FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(
                        ValueWithSpan {
                            value: Value::SingleQuotedString(_),
                            ..
                        },
                    )))] = list.args.as_slice()
                    {
                        *expr = Expr::Cast {
                            kind: sqlparser::ast::CastKind::DoubleColon,
                            expr: Box::new(Expr::Value(
                                Value::SingleQuotedString("unknown".to_string()).into(),
                            )),
                            data_type: DataType::Custom(
                                ObjectName::from(vec![Ident::new("regtype")]),
                                Vec::new(),
                            ),
                            array: false,
                            format: None,
                        };
                    }
                }
            }
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
}

fn ensure_parser_stack_margin() {
    static INITIALIZED: std::sync::Once = std::sync::Once::new();
    INITIALIZED.call_once(|| {
        // sqlparser already uses segmented stacks at its recursive entry
        // points. Its default 128 KiB margin is smaller than an unoptimized
        // nested-join parsing step, including parse_joins and its callers.
        // Cold pg_depend reads inside a rule/routine reached the guard page
        // between those entry checks. Keep the existing 2 MiB segments and
        // ordinary worker stacks, but switch segments before that step can
        // exhaust them. Preserve a larger margin configured by the host.
        let margin = 512 * 1024;
        if recursive::get_minimum_stack_size() < margin {
            recursive::set_minimum_stack_size(margin);
        }
    });
}

/// PostgreSQL reads `f(alias.*)` as the whole-row value `f(alias)` (for example
/// `to_jsonb(c.*)` or `row_to_json(t.*)`); sqlparser keeps it as a qualified
/// wildcard argument that no evaluator accepts. Rewrite it to the whole-row
/// identifier so every path sees the form it already supports.
pub(crate) fn restore_postgres_whole_row_function_args(statements: &mut Vec<Statement>) {
    let _ = visit_expressions_mut(statements, |expr| {
        if let Expr::Function(function) = expr {
            if let FunctionArguments::List(list) = &mut function.args {
                for arg in &mut list.args {
                    let FunctionArg::Unnamed(FunctionArgExpr::QualifiedWildcard(name)) = arg else {
                        continue;
                    };
                    let [sqlparser::ast::ObjectNamePart::Identifier(alias)] = name.0.as_slice()
                    else {
                        continue;
                    };
                    *arg = FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(
                        alias.clone(),
                    )));
                }
            }
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
}

/// sqlparser 0.62 parses the right operand of `IS [NOT] DISTINCT FROM` with
/// `parse_expr()`, so an unparenthesized following `AND` or `OR` is absorbed
/// into that operand. PostgreSQL binds `IS [NOT] DISTINCT FROM` more tightly:
/// `a IS DISTINCT FROM b OR c` means `(a IS DISTINCT FROM b) OR c`.
///
/// Repair the parser AST centrally so every BicDB execution and describe path
/// sees PostgreSQL's operator precedence. Explicitly parenthesized boolean
/// operands remain `Expr::Nested` and are intentionally left unchanged.
pub(crate) fn restore_postgres_distinct_boolean_precedence(statements: &mut Vec<Statement>) {
    let _ = visit_expressions_mut(statements, |expr| {
        let repaired = match expr {
            Expr::IsDistinctFrom(left, right) => Some(reassociate_distinct_boolean_rhs(
                left.as_ref().clone(),
                right.as_ref().clone(),
                false,
            )),
            Expr::IsNotDistinctFrom(left, right) => Some(reassociate_distinct_boolean_rhs(
                left.as_ref().clone(),
                right.as_ref().clone(),
                true,
            )),
            _ => None,
        };
        if let Some(repaired) = repaired {
            *expr = repaired;
        }
        ControlFlow::<()>::Continue(())
    });
}

fn reassociate_distinct_boolean_rhs(left: Expr, right: Expr, negated: bool) -> Expr {
    match right {
        Expr::BinaryOp {
            left: boolean_left,
            op,
            right: boolean_right,
        } if matches!(op, BinaryOperator::And | BinaryOperator::Or) => Expr::BinaryOp {
            left: Box::new(reassociate_distinct_boolean_rhs(
                left,
                *boolean_left,
                negated,
            )),
            op,
            right: boolean_right,
        },
        right if negated => Expr::IsNotDistinctFrom(Box::new(left), Box::new(right)),
        right => Expr::IsDistinctFrom(Box::new(left), Box::new(right)),
    }
}

/// Cheap check for "no executable statements": true iff the text contains only
/// whitespace, bare `;`, and SQL comments. Equivalent to
/// `split_sql_statements(sql).is_empty()` without tokenizing the whole string
/// into an allocated `Vec` — the per-statement hot path calls this once per
/// execute just to reject empty input, so it must exit at the first real byte.
pub fn sql_has_no_statements(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut idx = 0;
    while idx < bytes.len() {
        match bytes[idx] {
            b if b.is_ascii_whitespace() => idx += 1,
            b';' => idx += 1,
            b'-' if bytes.get(idx + 1) == Some(&b'-') => {
                idx += 2;
                while idx < bytes.len() && bytes[idx] != b'\n' {
                    idx += 1;
                }
            }
            b'/' if bytes.get(idx + 1) == Some(&b'*') => {
                idx += 2;
                loop {
                    if idx >= bytes.len() {
                        // Unterminated block comment: split_sql_statements
                        // swallows the rest of the input too.
                        return true;
                    }
                    if bytes[idx] == b'*' && bytes.get(idx + 1) == Some(&b'/') {
                        idx += 2;
                        break;
                    }
                    idx += 1;
                }
            }
            _ => return false,
        }
    }
    true
}

/// The first keyword of a statement, after leading whitespace, semicolons and
/// comments, or `None` when the text does not start with an identifier.
pub fn leading_sql_keyword(sql: &str) -> Option<&str> {
    let bytes = sql.as_bytes();
    let mut idx = 0;
    while idx < bytes.len() {
        match bytes[idx] {
            b if b.is_ascii_whitespace() => idx += 1,
            b';' => idx += 1,
            b'-' if bytes.get(idx + 1) == Some(&b'-') => {
                idx += 2;
                while idx < bytes.len() && bytes[idx] != b'\n' {
                    idx += 1;
                }
            }
            b'/' if bytes.get(idx + 1) == Some(&b'*') => {
                idx += 2;
                loop {
                    if idx >= bytes.len() {
                        return None;
                    }
                    if bytes[idx] == b'*' && bytes.get(idx + 1) == Some(&b'/') {
                        idx += 2;
                        break;
                    }
                    idx += 1;
                }
            }
            _ => break,
        }
    }
    let start = idx;
    while idx < bytes.len() && (bytes[idx].is_ascii_alphabetic() || bytes[idx] == b'_') {
        idx += 1;
    }
    (idx > start).then(|| &sql[start..idx])
}

/// Statements that none of the raw-text handlers in `execute_inner` can
/// match: they go straight to the parser. Every raw handler keys on a DDL /
/// admin verb (CREATE, ALTER, DROP, COMMENT, ANALYZE, VACUUM, RESET, GRANT,
/// REVOKE, DO, MERGE/ROLLUP/EXPLAIN MATERIALIZED, PACK, PROCESS, TRIM) or
/// on a SELECT shape, so a statement that starts with one of these verbs
/// cannot be theirs. TPC-C's whole mix arrives as `CALL`, and every one of
/// those used to pay ~40 text probes plus the builtin matcher before parsing.
pub fn leading_keyword_bypasses_raw_probes(sql: &str) -> bool {
    leading_sql_keyword(sql).is_some_and(|keyword| {
        ["call", "insert", "update", "delete"]
            .iter()
            .any(|verb| keyword.eq_ignore_ascii_case(verb))
    })
}

/// Utility commands that PostgreSQL executes before acquiring a transaction
/// snapshot. The other statements acquire one at execution even if Parse
/// was able to prepare them without it.
pub fn postgres_execution_requires_snapshot(sql: &str) -> bool {
    if sql_has_no_statements(sql) {
        return false;
    }
    !leading_sql_keyword(sql).is_some_and(|keyword| {
        [
            "begin",
            "start",
            "commit",
            "end",
            "rollback",
            "abort",
            "savepoint",
            "release",
            "lock",
            "set",
            "reset",
            "show",
            "fetch",
            "move",
            "listen",
            "notify",
            "unlisten",
            "checkpoint",
        ]
        .iter()
        .any(|utility| keyword.eq_ignore_ascii_case(utility))
    })
}

/// Extended-protocol Parse and Bind take a snapshot for statements that need
/// parse analysis or planning. A parameterized Bind also needs a snapshot.
pub fn postgres_parse_requires_snapshot(sql: &str) -> bool {
    let Ok(statements) = parse_statements(sql) else {
        return false;
    };
    matches!(statements.as_slice(), [statement] if postgres_statement_has_parse_snapshot(statement))
}

pub(crate) fn postgres_statement_has_parse_snapshot(statement: &Statement) -> bool {
    match statement {
        Statement::CreateTable(table) => table.query.is_some(),
        Statement::Query(_)
        | Statement::Insert(_)
        | Statement::Update(_)
        | Statement::Delete(_)
        | Statement::Merge(_)
        | Statement::Declare { .. }
        | Statement::Explain { .. }
        | Statement::Call(_) => true,
        _ => false,
    }
}

pub fn split_sql_statements(sql: &str) -> Vec<String> {
    let bytes = sql.as_bytes();
    let mut statements = Vec::new();
    let mut start = 0;
    let mut idx = 0;
    let mut single_quoted = false;
    let mut double_quoted = false;
    let mut line_comment = false;
    let mut dollar_quote: Option<String> = None;
    let mut atomic = crate::sql_atomic_body::atomic_bodies(sql)
        .into_iter()
        .peekable();

    while idx < bytes.len() {
        if atomic.peek().is_some_and(|body| body.span.start == idx) {
            idx = atomic.next().expect("an atomic span starts here").span.end;
            continue;
        }
        if line_comment {
            if bytes[idx] == b'\n' {
                line_comment = false;
            }
            idx += 1;
            continue;
        }
        if let Some(delimiter) = dollar_quote.as_ref() {
            if bytes[idx..].starts_with(delimiter.as_bytes()) {
                idx += delimiter.len();
                dollar_quote = None;
            } else {
                idx += 1;
            }
            continue;
        }
        if single_quoted {
            if bytes[idx] == b'\'' {
                if bytes.get(idx + 1) == Some(&b'\'') {
                    idx += 2;
                } else {
                    single_quoted = false;
                    idx += 1;
                }
            } else {
                idx += 1;
            }
            continue;
        }
        if double_quoted {
            if bytes[idx] == b'"' {
                double_quoted = false;
            }
            idx += 1;
            continue;
        }

        match bytes[idx] {
            b'\'' => {
                single_quoted = true;
                idx += 1;
            }
            b'"' => {
                double_quoted = true;
                idx += 1;
            }
            b'-' if bytes.get(idx + 1) == Some(&b'-') => {
                line_comment = true;
                idx += 2;
            }
            b'/' if bytes.get(idx + 1) == Some(&b'*') => {
                idx = end_nested_block_comment(bytes, idx).unwrap_or(bytes.len());
            }
            b'$' => {
                if let Some(delimiter) = dollar_quote_delimiter(&sql[idx..]) {
                    idx += delimiter.len();
                    dollar_quote = Some(delimiter);
                } else {
                    idx += 1;
                }
            }
            b';' => {
                let statement = sql[start..idx].trim();
                if has_executable_sql(statement) {
                    statements.push(statement.to_string());
                }
                start = idx + 1;
                idx += 1;
            }
            _ => idx += 1,
        }
    }

    let statement = sql[start..].trim();
    if has_executable_sql(statement) {
        statements.push(statement.to_string());
    }
    statements
}

fn end_nested_block_comment(bytes: &[u8], start: usize) -> Option<usize> {
    let mut idx = start + 2;
    let mut depth = 1_usize;
    while idx + 1 < bytes.len() {
        match (bytes[idx], bytes[idx + 1]) {
            (b'/', b'*') => {
                depth += 1;
                idx += 2;
            }
            (b'*', b'/') => {
                depth -= 1;
                idx += 2;
                if depth == 0 {
                    return Some(idx);
                }
            }
            _ => idx += 1,
        }
    }
    None
}

pub(crate) fn has_executable_sql(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut idx = 0usize;
    while idx < bytes.len() {
        match bytes[idx] {
            byte if byte.is_ascii_whitespace() => idx += 1,
            b'-' if bytes.get(idx + 1) == Some(&b'-') => {
                idx += 2;
                while idx < bytes.len() && bytes[idx] != b'\n' {
                    idx += 1;
                }
            }
            b'/' if bytes.get(idx + 1) == Some(&b'*') => {
                let Some(end) = end_nested_block_comment(bytes, idx) else {
                    // Let the SQL parser report an unterminated comment.
                    return true;
                };
                idx = end;
            }
            _ => return true,
        }
    }
    false
}

fn routine_user_type_column(db: &BicDb, name: &str) -> Result<Option<UserTypeColumnSchema>> {
    let Some(oid) = resolve_regtype_oid(db, name)? else {
        return Ok(None);
    };
    let oid = i64::from(oid);
    Ok(match catalog_oid(db, oid)? {
        Some(CatalogOid::User(types, position)) => {
            let ty = &types[position];
            Some(ty.column_type(ty.array_oid == oid))
        }
        Some(CatalogOid::Row(index, position)) => {
            let schema = &index.schemas[position];
            Some(table_row_type_column(
                schema,
                schema.row_array_type_oid() == oid,
            ))
        }
        None => None,
    })
}

pub(crate) fn cast_routine_return_value(
    db: &BicDb,
    value: SqlValue,
    routine: &RoutineSchema,
) -> Result<SqlValue> {
    if oracle::lobs::returns_blob(routine)? {
        return oracle::lobs::resolve_export(oracle::lobs::coerce(value)?);
    }
    let return_type = routine.return_type.trim();
    if matches!(return_type, "" | "void" | "record" | "trigger") {
        return Ok(value);
    }
    if let Some(pg_type) = pg_type_regtype_name(return_type) {
        return cast_value_to_pg_type(value, &pg_type);
    }
    if let Some(user_type) = routine_user_type_column(db, return_type)? {
        return cast_value_to_user_type(value, &user_type);
    }
    let pg_type = collapse_sql_whitespace(return_type).to_ascii_lowercase();
    cast_value_to_pg_type(value, &pg_type)
}

pub(crate) fn dollar_quote_delimiter(sql: &str) -> Option<String> {
    let bytes = sql.as_bytes();
    if bytes.first() != Some(&b'$') {
        return None;
    }
    let end = bytes[1..].iter().position(|byte| *byte == b'$')? + 1;
    if bytes[1..end]
        .iter()
        .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
    {
        Some(sql[..=end].to_string())
    } else {
        None
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MigrationStatementSafety {
    TransactionalDdl,
    OnlineSafeDdl,
    RowRewrite,
    NonDdl,
    Unsupported,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct MigrationStatementPlan {
    pub ordinal: usize,
    pub sql: String,
    pub safety: MigrationStatementSafety,
    pub reason: String,
}

pub fn plan_migration_sql(sql: &str) -> Result<Vec<MigrationStatementPlan>> {
    let statements = parse_statements(sql)?;
    Ok(statements
        .iter()
        .enumerate()
        .map(|(idx, statement)| {
            let (safety, reason) = classify_migration_statement(statement);
            MigrationStatementPlan {
                ordinal: idx + 1,
                sql: crate::sql_text::sql_text(statement),
                safety,
                reason,
            }
        })
        .collect())
}

pub fn split_migration_sql(sql: &str) -> Result<Vec<String>> {
    Ok(plan_migration_sql(sql)?
        .into_iter()
        .map(|statement| statement.sql)
        .collect())
}

pub(crate) fn classify_migration_statement(
    statement: &Statement,
) -> (MigrationStatementSafety, String) {
    match statement {
        Statement::CreateTable(_)
        | Statement::CreateView(_)
        | Statement::CreateSequence { .. }
        | Statement::CreateFunction(_)
        | Statement::CreateProcedure { .. }
        | Statement::CreateTrigger(_)
        | Statement::CreateRole(_) => (
            MigrationStatementSafety::TransactionalDdl,
            "metadata is committed through BicDB atomic catalog/record writes".to_string(),
        ),
        Statement::CreateIndex(_) => (
            MigrationStatementSafety::OnlineSafeDdl,
            "BicDB builds secondary indexes from committed records before catalog publication"
                .to_string(),
        ),
        Statement::Drop {
            object_type, names, ..
        } => match object_type {
            ObjectType::Table | ObjectType::Index | ObjectType::Sequence | ObjectType::View => (
                MigrationStatementSafety::TransactionalDdl,
                format!(
                    "DROP {object_type} uses atomic catalog updates for {} object(s)",
                    names.len()
                ),
            ),
            _ => (
                MigrationStatementSafety::Unsupported,
                format!("DROP {object_type} is not supported by BicDB migrations"),
            ),
        },
        Statement::DropFunction(_)
        | Statement::DropProcedure { .. }
        | Statement::AlterFunction(_)
        | Statement::DropTrigger(_) => (
            MigrationStatementSafety::TransactionalDdl,
            "routine/trigger metadata is stored in BicDB system catalogs".to_string(),
        ),
        Statement::AlterTable(alter_table) => classify_alter_table_migration(alter_table),
        Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_) => (
            MigrationStatementSafety::NonDdl,
            "DML is allowed in migrations but is row-transactional, not DDL".to_string(),
        ),
        Statement::Analyze(_) => (
            MigrationStatementSafety::OnlineSafeDdl,
            "ANALYZE updates planner statistics from committed records".to_string(),
        ),
        Statement::Lock(_) => (
            MigrationStatementSafety::TransactionalDdl,
            "LOCK TABLE is accepted as a migration coordination command; BicDB serializes catalog writes"
                .to_string(),
        ),
        _ => (
            MigrationStatementSafety::Unsupported,
            format!("statement is not supported by BicDB migrations: {statement}"),
        ),
    }
}

pub(crate) fn classify_alter_table_migration(
    alter_table: &AlterTable,
) -> (MigrationStatementSafety, String) {
    let mut saw_online_safe = false;
    for operation in &alter_table.operations {
        match operation {
            AlterTableOperation::AddColumn { column_def, .. } => {
                let nullable = column_def
                    .options
                    .iter()
                    .all(|option| !matches!(option.option, ColumnOption::NotNull));
                let has_default = column_def
                    .options
                    .iter()
                    .any(|option| matches!(option.option, ColumnOption::Default(_)));
                if nullable && !has_default {
                    saw_online_safe = true;
                } else {
                    return (
                        MigrationStatementSafety::RowRewrite,
                        "ADD COLUMN with NOT NULL or DEFAULT may rewrite existing rows; use add nullable column, chunked backfill, validate, then enforce".to_string(),
                    );
                }
            }
            AlterTableOperation::AddConstraint { .. }
            | AlterTableOperation::DropConstraint { .. }
            | AlterTableOperation::RenameConstraint { .. }
            | AlterTableOperation::EnableRowLevelSecurity
            | AlterTableOperation::DisableRowLevelSecurity => {
                saw_online_safe = true;
            }
            AlterTableOperation::AlterColumn { op, .. } => match op {
                AlterColumnOperation::SetNotNull
                | AlterColumnOperation::DropNotNull
                | AlterColumnOperation::SetDefault { .. }
                | AlterColumnOperation::DropDefault => saw_online_safe = true,
                AlterColumnOperation::SetDataType { .. }
                | AlterColumnOperation::AddGenerated { .. } => {
                    return (
                        MigrationStatementSafety::RowRewrite,
                        format!(
                            "ALTER COLUMN {op} may rewrite existing rows and is not migration-transactional"
                        ),
                    );
                }
            },
            AlterTableOperation::DropColumn { .. }
            | AlterTableOperation::RenameColumn { .. }
            | AlterTableOperation::RenameTable { .. } => {
                return (
                    MigrationStatementSafety::RowRewrite,
                    format!(
                        "ALTER TABLE operation {operation} rewrites records or collection files"
                    ),
                );
            }
            other => {
                return (
                    MigrationStatementSafety::Unsupported,
                    format!("ALTER TABLE operation {other} is not supported by BicDB migrations"),
                );
            }
        }
    }
    if saw_online_safe {
        (
            MigrationStatementSafety::OnlineSafeDdl,
            "ALTER TABLE operation follows BicDB online-safe metadata-first migration patterns"
                .to_string(),
        )
    } else {
        (
            MigrationStatementSafety::TransactionalDdl,
            "empty ALTER TABLE has no mutation".to_string(),
        )
    }
}

pub fn parse_transaction_control(sql: &str) -> Result<Option<TransactionControl>> {
    parse_transaction_control_for_profile(sql, oracle::POSTGRES_PROFILE)
}

/// Extract the PostgreSQL transaction option that sqlparser's transaction AST
/// cannot represent. Keep the other modes in SQL for ordinary AST validation.
pub fn postgres_transaction_deferrability(sql: &str) -> Result<Option<(String, bool)>> {
    use sqlparser::keywords::Keyword;
    use sqlparser::tokenizer::{Token, Tokenizer};

    if !leading_sql_keyword(sql).is_some_and(|word| {
        ["begin", "start", "set"]
            .iter()
            .any(|keyword| word.eq_ignore_ascii_case(keyword))
    }) || !sql
        .split(|ch: char| !ch.is_ascii_alphabetic())
        .any(|word| word.eq_ignore_ascii_case("deferrable"))
    {
        return Ok(None);
    }
    if split_sql_statements(sql).len() != 1 {
        return Ok(None);
    }
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, sql)
        .tokenize()
        .map_err(|error| SqlError::InvalidSql(error.to_string()))?
        .into_iter()
        .filter(|token| !matches!(token, Token::Whitespace(_) | Token::EOF))
        .collect::<Vec<_>>();
    let keyword = |token: &Token| match token {
        Token::Word(word) if word.quote_style.is_none() => word.keyword,
        _ => Keyword::NoKeyword,
    };
    let starts_with = |prefix: &[Keyword]| {
        tokens.len() >= prefix.len()
            && tokens
                .iter()
                .zip(prefix)
                .all(|(token, k)| keyword(token) == *k)
    };
    if !starts_with(&[Keyword::BEGIN])
        && !starts_with(&[Keyword::START, Keyword::TRANSACTION])
        && !starts_with(&[Keyword::SET, Keyword::TRANSACTION])
    {
        return Ok(None);
    }
    let mut options = tokens
        .iter()
        .enumerate()
        .filter(|(_, token)| keyword(token) == Keyword::DEFERRABLE);
    let Some((end, _)) = options.next() else {
        return Ok(None);
    };
    if options.next().is_some() {
        return Err(SqlError::InvalidSql(
            "conflicting or redundant transaction options".into(),
        ));
    }
    let render = |tokens: &[Token]| {
        tokens
            .iter()
            .map(Token::to_string)
            .collect::<Vec<_>>()
            .join(" ")
    };
    let deferrable = keyword(&tokens[end - 1]) != Keyword::NOT;
    let start = if deferrable { end } else { end - 1 };
    let left = if tokens.get(start - 1) == Some(&Token::Comma) {
        start - 1
    } else {
        start
    };
    // A complete prefix prevents accepting the option inside another mode,
    // such as READ DEFERRABLE ONLY.
    parse_statements(&render(&tokens[..left]))?;
    let right = if left == start && tokens.get(end + 1) == Some(&Token::Comma) {
        end + 2
    } else {
        end + 1
    };
    let stripped = format!("{} {}", render(&tokens[..left]), render(&tokens[right..]));
    if !matches!(
        parse_statements(&stripped)?.as_slice(),
        [Statement::StartTransaction { .. }]
            | [Statement::Set(Set::SetTransaction { session: false, .. })]
    ) {
        return Err(SqlError::InvalidSql(
            "invalid DEFERRABLE transaction command".into(),
        ));
    }
    Ok(Some((stripped, deferrable)))
}

/// Parse transport transaction commands under the database's fixed SQL profile.
pub fn parse_transaction_control_for_profile(
    sql: &str,
    profile: &str,
) -> Result<Option<TransactionControl>> {
    parse_transaction_control_for_session(sql, profile, false)
}

/// Classify transport commands that can inherit an active transaction's
/// access mode. BEGIN and session defaults use their own modes.
pub fn parse_transaction_control_for_session(
    sql: &str,
    profile: &str,
    transaction_read_only: bool,
) -> Result<Option<TransactionControl>> {
    let deferrable = if profile == oracle::ORACLE_PREVIEW_PROFILE {
        None
    } else {
        postgres_transaction_deferrability(sql)?
    };
    let statements = parse_statements(deferrable.as_ref().map_or(sql, |(sql, _)| sql))?;
    let [statement] = statements.as_slice() else {
        return Ok(None);
    };
    match statement {
        Statement::StartTransaction { modes, .. } => {
            validate_profile_transaction_modes(modes, profile == oracle::ORACLE_PREVIEW_PROFILE)?;
            Ok(Some(TransactionControl::Begin))
        }
        Statement::Set(Set::SetTransaction {
            modes,
            snapshot,
            session,
        }) => {
            if snapshot.is_some() {
                // SET TRANSACTION SNAPSHOT runs as an ordinary statement of
                // the open transaction (see session/exported_snapshots.rs).
                return Ok(None);
            }
            if *session || profile == oracle::ORACLE_PREVIEW_PROFILE {
                validate_profile_transaction_modes(
                    modes,
                    profile == oracle::ORACLE_PREVIEW_PROFILE,
                )?;
            } else {
                validate_postgres_transaction_modes(modes, transaction_read_only)?;
            }
            Ok((!session).then_some(TransactionControl::SetTransaction))
        }
        _ => Ok(None),
    }
}

/// The explicit mode of a transaction command, independent of connection
/// defaults. Transport hosts use this after validating BEGIN's grammar.
pub fn parse_transaction_isolation_for_profile(
    sql: &str,
    profile: &str,
) -> Result<Option<&'static str>> {
    let deferrable = if profile == oracle::ORACLE_PREVIEW_PROFILE {
        None
    } else {
        postgres_transaction_deferrability(sql)?
    };
    let statements = parse_statements(deferrable.as_ref().map_or(sql, |(sql, _)| sql))?;
    let [statement] = statements.as_slice() else {
        return Ok(None);
    };
    let modes = match statement {
        Statement::StartTransaction { modes, .. } => modes,
        Statement::Set(Set::SetTransaction {
            modes,
            session: false,
            ..
        }) => modes,
        _ => return Ok(None),
    };
    validate_profile_transaction_modes(modes, profile == oracle::ORACLE_PREVIEW_PROFILE)?;
    Ok(modes.iter().find_map(|mode| match mode {
        TransactionMode::IsolationLevel(TransactionIsolationLevel::ReadCommitted) => {
            Some("read committed")
        }
        TransactionMode::IsolationLevel(TransactionIsolationLevel::ReadUncommitted) => {
            Some("read uncommitted")
        }
        TransactionMode::IsolationLevel(TransactionIsolationLevel::RepeatableRead) => {
            Some("repeatable read")
        }
        TransactionMode::IsolationLevel(TransactionIsolationLevel::Serializable) => {
            Some("serializable")
        }
        _ => None,
    }))
}

pub(crate) fn validate_profile_transaction_modes(
    modes: &[TransactionMode],
    oracle_preview: bool,
) -> Result<()> {
    if !oracle_preview {
        return validate_transaction_modes(modes);
    }
    if modes.iter().any(|mode| {
        matches!(
            mode,
            TransactionMode::IsolationLevel(TransactionIsolationLevel::ReadUncommitted)
        )
    }) {
        return Err(SqlError::Unsupported(
            "transaction isolation level READ UNCOMMITTED is not supported by the Oracle profile"
                .into(),
        ));
    }
    let read_only = modes.iter().any(|mode| {
        matches!(
            mode,
            TransactionMode::AccessMode(TransactionAccessMode::ReadOnly)
        )
    });
    if !read_only
        && modes.iter().any(|mode| {
            matches!(
                mode,
                TransactionMode::IsolationLevel(TransactionIsolationLevel::RepeatableRead)
            )
        })
    {
        return Err(SqlError::Unsupported(
            "transaction isolation level REPEATABLE READ requires READ ONLY".into(),
        ));
    }
    validate_transaction_modes(modes)
}

pub(crate) fn validate_start_transaction_modes(modes: &[TransactionMode]) -> Result<()> {
    validate_transaction_modes(modes)
}

pub(crate) fn validate_set_transaction_modes(modes: &[TransactionMode]) -> Result<()> {
    validate_transaction_modes(modes)
}

pub(crate) fn validate_transaction_modes(modes: &[TransactionMode]) -> Result<()> {
    validate_postgres_transaction_modes(modes, false)
}

pub(crate) fn validate_postgres_transaction_modes(
    modes: &[TransactionMode],
    _inherited_read_only: bool,
) -> Result<()> {
    for mode in modes {
        if let TransactionMode::IsolationLevel(level) = mode {
            match level {
                // PostgreSQL implements READ UNCOMMITTED with READ COMMITTED
                // visibility while preserving the requested isolation label.
                TransactionIsolationLevel::ReadCommitted
                | TransactionIsolationLevel::ReadUncommitted
                | TransactionIsolationLevel::RepeatableRead
                | TransactionIsolationLevel::Serializable => {}
                TransactionIsolationLevel::Snapshot => {
                    return Err(SqlError::Unsupported(
                        "transaction isolation level SNAPSHOT is not supported".to_string(),
                    ));
                }
            }
        }
    }
    Ok(())
}

pub(crate) fn parse_query(sql: &str) -> Result<Query> {
    let mut statements = parse_statements(sql)?;
    let Some(Statement::Query(query)) = statements.pop() else {
        return Err(SqlError::InvalidSql(format!("invalid view query {sql}")));
    };
    Ok(*query)
}

pub(crate) fn savepoint_name(name: &Ident) -> String {
    if name.quote_style.is_some() {
        name.value.clone()
    } else {
        name.value.to_ascii_lowercase()
    }
}

pub(crate) fn ensure_schema_collection(db: &mut BicDb) -> Result<()> {
    db.create_collection(SCHEMA_COLLECTION)?;
    Ok(())
}

pub(crate) fn ensure_namespace_collection(db: &mut BicDb) -> Result<()> {
    db.create_collection(NAMESPACE_COLLECTION)?;
    Ok(())
}

pub(crate) fn ensure_database_collection(db: &mut BicDb) -> Result<()> {
    db.create_collection(DATABASE_COLLECTION)?;
    Ok(())
}

pub(crate) fn ensure_extension_collection(db: &mut BicDb) -> Result<()> {
    db.create_collection(EXTENSION_COLLECTION)?;
    Ok(())
}

pub(crate) fn ensure_user_type_collection(db: &mut BicDb) -> Result<()> {
    db.create_collection(USER_TYPE_COLLECTION)?;
    Ok(())
}

pub(crate) fn ensure_user_type_oid_collection(db: &mut BicDb) -> Result<()> {
    db.create_collection(USER_TYPE_OID_COLLECTION)?;
    Ok(())
}

pub(crate) fn ensure_sequence_collection(db: &mut BicDb) -> Result<()> {
    db.create_collection(SEQUENCE_COLLECTION)?;
    Ok(())
}

pub(crate) fn ensure_view_collection(db: &mut BicDb) -> Result<()> {
    db.create_collection(VIEW_COLLECTION)?;
    Ok(())
}

pub(crate) fn ensure_routine_collection(db: &mut BicDb) -> Result<()> {
    db.create_collection(ROUTINE_COLLECTION)?;
    Ok(())
}

pub(crate) fn ensure_trigger_collection(db: &mut BicDb) -> Result<()> {
    db.create_collection(TRIGGER_COLLECTION)?;
    Ok(())
}

pub(crate) fn ensure_notification_collection(db: &mut BicDb) -> Result<()> {
    db.create_collection(NOTIFICATION_COLLECTION)?;
    Ok(())
}

pub(crate) fn ensure_role_collection(db: &mut BicDb) -> Result<()> {
    db.create_collection(ROLE_COLLECTION)?;
    Ok(())
}

pub(crate) fn ensure_role_membership_collection(db: &mut BicDb) -> Result<()> {
    db.create_collection(ROLE_MEMBERSHIP_COLLECTION)?;
    Ok(())
}

pub(crate) fn ensure_privilege_collection(db: &mut BicDb) -> Result<()> {
    db.create_collection(PRIVILEGE_COLLECTION)?;
    Ok(())
}

pub(crate) fn ensure_default_privilege_collection(db: &mut BicDb) -> Result<()> {
    db.create_collection(DEFAULT_PRIVILEGE_COLLECTION)?;
    Ok(())
}

/// The cached table schema, shared. A cache hit is a refcount bump; callers
/// that only read the schema should use this (or `load_schema_shared`) —
/// `load_schema` clones the whole TableSchema for callers that mutate it.
pub(crate) fn load_schema_raw_shared(
    db: &BicDb,
    table: &str,
) -> Result<Option<std::sync::Arc<TableSchema>>> {
    check_sql_catalog_read(db, SCHEMA_COLLECTION, Some(table))?;
    if let Some(schema) = sql_schema_cache_get(db, table) {
        return Ok(schema);
    }
    let schema = match db.get(SCHEMA_COLLECTION, table) {
        Ok(Some(record)) => {
            let bytes = if sql_profile_active() {
                serde_json::to_vec(&record.metadata)?.len()
            } else {
                0
            };
            sql_profile_schema_load(bytes);
            let schema = serde_json::from_value::<TableSchema>(record.metadata.clone())?;
            oracle::temporal_columns::validate(db, &schema)?;
            oracle::character_columns::validate(db, &schema)?;
            oracle::national_columns::validate(db, &schema)?;
            oracle::lob_columns::validate(db, &schema)?;
            if requires_partition_index_catalog(&schema) {
                db.require_sql_partition_index_v1()?;
            }
            Some(std::sync::Arc::new(schema))
        }
        Ok(None) => {
            sql_profile_schema_load(0);
            None
        }
        Err(BicDbError::CollectionNotFound(_)) => {
            sql_profile_schema_load(0);
            None
        }
        Err(error) => return Err(error.into()),
    };
    sql_schema_cache_set(db, table, schema.clone());
    Ok(schema)
}

pub(crate) fn load_schema_raw(db: &BicDb, table: &str) -> Result<Option<TableSchema>> {
    Ok(load_schema_raw_shared(db, table)?.map(|schema| (*schema).clone()))
}

/// `load_schema` without the clone: partition children are reconciled into a
/// fresh Arc; everything else is the cached Arc itself.
pub(crate) fn load_schema_shared(
    db: &BicDb,
    table: &str,
) -> Result<Option<std::sync::Arc<TableSchema>>> {
    let Some(schema) = load_schema_raw_shared(db, table)? else {
        return Ok(None);
    };
    if schema.partition_of.is_none() {
        return Ok(Some(schema));
    }
    reconcile_partition_schema(db, (*schema).clone())
        .map(std::sync::Arc::new)
        .map(Some)
}

/// Column names of a FROM table reference, for resolving `ORDER BY n` over `SELECT *`.
pub(crate) fn table_factor_column_names(db: &BicDb, relation: &TableFactor) -> Option<Vec<String>> {
    let TableFactor::Table {
        name, args: None, ..
    } = relation
    else {
        return None;
    };
    let table = relation_name(name).ok()?;
    if let Some(schema) = load_schema(db, &table).ok().flatten() {
        return Some(
            schema
                .columns
                .iter()
                .filter(|column| !column.hidden)
                .map(|column| column.name.clone())
                .collect(),
        );
    }
    let view = load_view(db, &table).ok()??;
    Some(
        view.columns
            .iter()
            .filter(|column| !column.hidden)
            .map(|column| column.name.clone())
            .collect(),
    )
}

pub(crate) fn load_schema(db: &BicDb, table: &str) -> Result<Option<TableSchema>> {
    let Some(schema) = load_schema_raw(db, table)? else {
        return Ok(None);
    };
    reconcile_partition_schema(db, schema).map(Some)
}

pub(crate) fn list_schemas_raw(db: &BicDb) -> Result<Vec<TableSchema>> {
    check_sql_catalog_read(db, SCHEMA_COLLECTION, None)?;
    schema_catalog_snapshot_raw(db)
}

// Internal catalog snapshots may assemble indexes before the selected key is
// known. They never authorize observation; callers must admit the exact hit
// (or a conservative whole-catalog miss) before exposing any metadata.
fn schema_catalog_snapshot_raw(db: &BicDb) -> Result<Vec<TableSchema>> {
    db.check_recovery_state()?;
    #[cfg(test)]
    SQL_SCHEMA_LIST_RAW_LOADS.with(|loads| *loads.borrow_mut() += 1);

    let records = match db.scan_collection(SCHEMA_COLLECTION) {
        Ok(records) => records,
        Err(BicDbError::CollectionNotFound(_)) => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    records
        .into_iter()
        .map(|record| {
            let schema = serde_json::from_value::<TableSchema>(record.metadata)?;
            if requires_partition_index_catalog(&schema) {
                db.require_sql_partition_index_v1()?;
            }
            Ok(schema)
        })
        .collect()
}

pub(crate) fn list_schemas_shared(db: &BicDb) -> Result<std::sync::Arc<Vec<TableSchema>>> {
    check_sql_catalog_read(db, SCHEMA_COLLECTION, None)?;
    schema_catalog_snapshot_shared(db)
}

pub(crate) fn schema_catalog_snapshot_shared(
    db: &BicDb,
) -> Result<std::sync::Arc<Vec<TableSchema>>> {
    db.check_recovery_state()?;
    if let Some(schemas) = sql_schema_list_cache_get(db) {
        return Ok(schemas);
    }
    let schemas = std::sync::Arc::new(reconcile_partition_schemas(schema_catalog_snapshot_raw(
        db,
    )?));
    for schema in schemas.iter() {
        sql_schema_cache_set(db, &schema.name, Some(std::sync::Arc::new(schema.clone())));
    }
    sql_schema_list_cache_set(db, std::sync::Arc::clone(&schemas));
    Ok(schemas)
}

pub(crate) fn list_schemas(db: &BicDb) -> Result<Vec<TableSchema>> {
    Ok((*list_schemas_shared(db)?).clone())
}

pub fn ensure_primary_key_indexes(db: &mut BicDb) -> Result<()> {
    oracle::initialize_existing_database_profile(db)?;
    restore_missing_table_storage(db)?;
    for schema in list_schemas(db)? {
        let result = ensure_primary_key_index_for_schema(db, &schema);
        tolerate_on_empty_partitioned_parent(db, &schema, result)
            .or_else(|error| quarantine_at_open(db, &schema, error))?;
    }
    Ok(())
}

/// Plan missing executable constraint indexes for an installed embedded table.
///
/// This does not mutate storage: application activation must create the returned
/// indexes through its schema receipt so a later failure can compensate them.
/// Validate every existing name before returning any work; a conflicting index
/// must never be silently replaced or treated as enforcing the SQL constraint.
pub fn missing_embedded_table_constraint_indexes(
    db: &BicDb,
    table: &str,
) -> Result<Vec<IndexDefinition>> {
    let schema = load_schema(db, table)?.ok_or_else(|| {
        SqlError::InvalidSql(format!("embedded table `{table}` has no SQL schema"))
    })?;
    let definitions = primary_key_index_definition_for_schema(&schema)
        .into_iter()
        .chain(unique_constraint_index_definitions_for_schema(&schema));
    let existing = db.index_definitions();
    let mut missing = Vec::new();
    for definition in definitions {
        match existing
            .iter()
            .find(|index| index.name.eq_ignore_ascii_case(&definition.name))
        {
            Some(index) if unique_constraint_index_definition_matches(index, &definition) => {}
            Some(_) => {
                return Err(SqlError::InvalidSql(format!(
                    "index \"{}\" conflicts with an embedded table constraint",
                    definition.name
                )));
            }
            None => missing.push(definition),
        }
    }
    Ok(missing)
}

/// Backfill executable B-tree indexes for SQL UNIQUE constraints created by
/// older BicDB builds. PostgreSQL UNIQUE constraints are index-backed; keeping
/// them as catalog-only metadata forces every validation and ON CONFLICT probe
/// to materialize the complete relation.
/// Repairs a table whose catalog entry survived while its storage did not.
///
/// `DROP TABLE` of a partitioned table used to drop the parent's storage and then fail to remove
/// its catalog entry (its partitions still referenced it), committing that half. Every later
/// start then failed building the table's constraint indexes (`collection not found`), so the
/// whole database stayed closed. Such a table has no rows left to lose; recreate its empty storage
/// so the database opens, every other table (including its partitions) keeps its data, and the
/// table can be dropped again. Nothing is deleted here.
pub fn restore_missing_table_storage(db: &mut BicDb) -> Result<Vec<String>> {
    let mut restored = Vec::new();
    for schema in list_schemas(db)? {
        if schema.partitioning.is_none() || db.has_collection(&schema.name) {
            continue;
        }
        eprintln!(
            "BicDB: partitioned table {} had a catalog entry but no storage (an interrupted DROP \
             TABLE); recreated its empty storage so the database can open",
            schema.name
        );
        db.create_collection(&schema.name)?;
        restored.push(schema.name);
    }
    Ok(restored)
}

pub fn ensure_unique_constraint_indexes(db: &mut BicDb) -> Result<()> {
    restore_missing_table_storage(db)?;
    for schema in list_schemas(db)? {
        let result = ensure_unique_constraint_indexes_for_schema(db, &schema);
        tolerate_on_empty_partitioned_parent(db, &schema, result)
            .or_else(|error| quarantine_at_open(db, &schema, error))?;
    }
    Ok(())
}

/// At open, a table whose key or UNIQUE constraint index cannot be verified
/// must not keep the whole database closed. Its writes are refused instead
/// (it would otherwise accept rows its constraint forbids); every other
/// table opens normally and the problem is reported. Storage failures still
/// stop the open.
fn quarantine_at_open(db: &BicDb, schema: &TableSchema, error: SqlError) -> Result<()> {
    if matches!(&error, SqlError::BicDb(error) if error.is_durability_failure()) {
        return Err(error);
    }
    eprintln!(
        "BicDB: table {} opened read-only: a constraint index could not be verified: {error}",
        schema.name
    );
    let reason = error.to_string();
    db.quarantine_collection_writes(&schema.name, &reason);
    // A partitioned table's rows live in its partitions.
    if schema.partitioning.is_some() {
        for partition in crate::partition::physical_tables(db, schema).unwrap_or_default() {
            db.quarantine_collection_writes(&partition.name, &reason);
        }
    }
    Ok(())
}

/// At open, a constraint index that cannot be built for an empty partitioned parent (its storage
/// was restored above after the interrupted DROP TABLE, while another relation now holds an index
/// of that name) must not keep the whole database closed: the parent holds no rows to protect,
/// and its partitions keep their own indexes. Any other failure, or one on a table with rows,
/// still stops the open.
fn tolerate_on_empty_partitioned_parent(
    db: &BicDb,
    schema: &TableSchema,
    result: Result<()>,
) -> Result<()> {
    let Err(error) = result else {
        return Ok(());
    };
    if schema.partitioning.is_none()
        || !db.has_collection(&schema.name)
        || !db.scan_collection(&schema.name)?.is_empty()
    {
        return Err(error);
    }
    eprintln!(
        "BicDB: partitioned table {} (no rows): constraint index not rebuilt at open: {error}",
        schema.name
    );
    Ok(())
}

pub(crate) fn ensure_unique_constraint_indexes_for_schema(
    db: &mut BicDb,
    schema: &TableSchema,
) -> Result<()> {
    for definition in unique_constraint_index_definitions_for_schema(schema) {
        let existing = db
            .index_definitions()
            .into_iter()
            .find(|index| index.name.eq_ignore_ascii_case(&definition.name));
        if let Some(existing) = existing {
            if unique_constraint_index_definition_matches(&existing, &definition) {
                continue;
            }
            // A partition carries its parent's UNIQUE constraint under the parent's name, and
            // the parent's index of that name enforces it across the partitions. Treating the
            // partition's copy as a conflicting definition made every database holding a
            // partitioned table with a UNIQUE constraint fail to open again.
            if partition_ancestor_owns_index(db, schema, &existing.collection)
                && existing.unique
                && index_field_lists_match(&existing.fields, &definition.fields)
            {
                continue;
            }
            return Err(SqlError::InvalidSql(format!(
                "index \"{}\" already exists with a definition that does not match UNIQUE constraint \"{}\"",
                definition.name, definition.name
            )));
        }
        db.create_index(definition)?;
    }
    Ok(())
}

/// Whether `collection` is a partitioned table `schema` is (transitively) a
/// partition of. A partition of a partition carries its root's UNIQUE
/// constraint too; checking only the direct parent made a store holding a
/// two-level partition tree with a primary key fail to open again.
fn partition_ancestor_owns_index(db: &BicDb, schema: &TableSchema, collection: &str) -> bool {
    let mut link = schema
        .partition_of
        .as_ref()
        .map(|link| link.parent_table.clone());
    let mut seen = BTreeSet::new();
    while let Some(parent) = link {
        if parent.eq_ignore_ascii_case(collection) {
            return true;
        }
        if !seen.insert(parent.to_ascii_lowercase()) {
            return false;
        }
        link = load_schema_raw(db, &parent)
            .ok()
            .flatten()
            .and_then(|schema| schema.partition_of.map(|link| link.parent_table));
    }
    false
}

/// Compare every property that changes UNIQUE write enforcement.
pub(crate) fn unique_constraint_index_definition_matches(
    existing: &IndexDefinition,
    expected: &IndexDefinition,
) -> bool {
    existing
        .collection
        .eq_ignore_ascii_case(&expected.collection)
        && existing.unique == expected.unique
        && existing.nulls_not_distinct == expected.nulls_not_distinct
        && existing.kind == expected.kind
        && index_field_lists_match(&existing.fields, &expected.fields)
        && existing.predicate == expected.predicate
        && existing.exclusion == expected.exclusion
}

/// Reject collisions before publishing a constraint or modifying table data.
pub(crate) fn validate_unique_constraint_index_compatibility(
    db: &BicDb,
    schema: &TableSchema,
) -> Result<()> {
    let existing = index_definitions_shared(db);
    for expected in unique_constraint_index_definitions_for_schema(schema) {
        if existing.iter().any(|index| {
            index.name.eq_ignore_ascii_case(&expected.name)
                && !unique_constraint_index_definition_matches(index, &expected)
        }) {
            return Err(SqlError::InvalidSql(format!(
                "index \"{}\" already exists with a definition that does not match UNIQUE constraint \"{}\"",
                expected.name, expected.name
            )));
        }
    }
    Ok(())
}

/// SQL identifiers are not filesystem identifiers. Keep existing safe storage
/// names stable; encode other names using their namespace and complete spelling.
pub(crate) fn sql_index_storage_name(namespace: &str, name: &str) -> String {
    if !name.is_empty()
        && name.len() <= 255
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
    {
        return name.to_string();
    }
    use sha2::Digest;
    let identity = serde_json::to_vec(&(namespace, name)).expect("index identity is serializable");
    format!(
        "__bicdb_sql_index_{}",
        hex::encode(sha2::Sha256::digest(identity))
    )
}

pub(crate) fn unique_constraint_index_definitions_for_schema(
    schema: &TableSchema,
) -> Vec<IndexDefinition> {
    schema
        .constraints
        .iter()
        .filter_map(|constraint| {
            let (ConstraintSchema::Unique { name, columns, .. }
            | ConstraintSchema::UniqueWithNullPolicy { name, columns, .. }) = constraint
            else {
                return None;
            };
            if unique_constraint_is_primary_key(schema, name, columns) {
                return None;
            }
            let (nulls_not_distinct, predicate) = constraint
                .unique_null_policy()
                .index_options(schema, columns);
            Some(IndexDefinition {
                nulls_not_distinct,
                name: sql_index_storage_name(&schema.schema_name, name),
                collection: schema.name.clone(),
                fields: primary_key_index_fields_for_columns(columns),
                // A deferrable key may be duplicated until its check runs;
                // the SQL arbiter, not the storage index, then enforces it.
                unique: constraint.unique_deferral().is_none(),
                kind: IndexKind::BTree,
                predicate,
                exclusion: None,
            })
        })
        .collect()
}

pub(crate) fn ensure_primary_key_index_for_schema(
    db: &mut BicDb,
    schema: &TableSchema,
) -> Result<()> {
    let Some(definition) = primary_key_index_definition_for_schema(schema) else {
        return Ok(());
    };
    if let Some(existing) = executable_primary_key_index_for_schema(db, schema) {
        if existing.name.eq_ignore_ascii_case(&definition.name) {
            return Ok(());
        }
    }
    if db
        .index_definitions()
        .iter()
        .any(|index| index.name.eq_ignore_ascii_case(&definition.name))
    {
        return Err(SqlError::InvalidSql(format!(
            "index \"{}\" already exists with a definition that does not match primary key \"{}\"",
            definition.name,
            schema.primary_key_constraint_name()
        )));
    }
    db.create_index(definition)?;
    Ok(())
}

pub(crate) fn executable_primary_key_index_for_schema(
    db: &BicDb,
    schema: &TableSchema,
) -> Option<IndexDefinition> {
    let expected = primary_key_index_definition_for_schema(schema)?;
    index_definitions_shared(db)
        .iter()
        .find(|index| {
            index.name.eq_ignore_ascii_case(&expected.name)
                && unique_constraint_index_definition_matches(index, &expected)
        })
        .cloned()
}

/// The primary-key index when the planner may read it (see
/// `primary_key_index_is_unreadable`).
pub(crate) fn readable_primary_key_index_for_schema(
    db: &BicDb,
    schema: &TableSchema,
) -> Option<IndexDefinition> {
    if primary_key_index_is_unreadable(schema) {
        return None;
    }
    executable_primary_key_index_for_schema(db, schema)
}

/// A rename keeps the original table's index name. If that name is taken,
/// generate another without changing the retained index or its owner.
pub(crate) fn allocate_primary_key_name(
    db: &BicDb,
    namespace: &str,
    table: &str,
    constraints: &[ConstraintSchema],
) -> String {
    available_primary_key_names(db, namespace, table, constraints)
        .next()
        .expect("a finite index catalog cannot exhaust generated names")
}

pub(crate) fn allocate_partition_primary_key_name(
    db: &BicDb,
    namespace: &str,
    table: &str,
    constraints: &[ConstraintSchema],
) -> Result<String> {
    for name in available_primary_key_names(db, namespace, table, constraints) {
        if !relation_namespace_occupied(db, namespace, &catalog_display_name(&name))? {
            return Ok(name);
        }
    }
    unreachable!("a finite relation catalog cannot exhaust generated names")
}

fn available_primary_key_names<'a>(
    db: &BicDb,
    namespace: &'a str,
    table: &str,
    constraints: &'a [ConstraintSchema],
) -> impl Iterator<Item = String> + 'a {
    let preferred = default_primary_key_name(table);
    let indexes = index_definitions_shared(db);
    std::iter::once(preferred.clone())
        .chain((1..).map(move |suffix| format!("{preferred}{suffix}")))
        .filter(move |name| {
            let storage = sql_index_storage_name(namespace, name);
            !indexes
                .iter()
                .any(|index| index.name.eq_ignore_ascii_case(&storage))
                && !constraints.iter().any(|constraint| {
                    constraint_name(constraint).eq_ignore_ascii_case(&catalog_display_name(name))
                })
        })
}

pub(crate) fn primary_key_index_definition_for_schema(
    schema: &TableSchema,
) -> Option<IndexDefinition> {
    if schema.has_hidden_primary_key() {
        return None;
    }
    let columns = primary_key_columns_for_schema(schema);
    if columns.is_empty() {
        return None;
    }
    Some(IndexDefinition {
        nulls_not_distinct: false,
        name: sql_index_storage_name(&schema.schema_name, &schema.primary_key_constraint_name()),
        collection: schema.name.clone(),
        fields: primary_key_index_fields_for_columns(&columns),
        unique: true,
        kind: IndexKind::BTree,
        predicate: None,
        exclusion: None,
    })
}

pub(crate) fn list_table_catalog_summaries(db: &BicDb) -> Result<Vec<TableCatalogSummary>> {
    check_sql_catalog_read(db, SCHEMA_COLLECTION, None)?;
    let records = match db.scan_collection(SCHEMA_COLLECTION) {
        Ok(records) => records,
        Err(BicDbError::CollectionNotFound(_)) => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    records
        .into_iter()
        .map(table_catalog_summary_from_record)
        .collect()
}

pub(crate) fn table_catalog_summary_from_record(record: Record) -> Result<TableCatalogSummary> {
    let metadata = record.metadata.as_object().ok_or_else(|| {
        SqlError::InvalidSql("schema catalog record must contain an object".to_string())
    })?;
    let name = metadata
        .get("name")
        .and_then(JsonValue::as_str)
        .ok_or_else(|| {
            SqlError::InvalidSql("schema catalog record is missing table name".to_string())
        })?
        .to_string();
    let schema_name = metadata
        .get("schema_name")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
        .unwrap_or_else(default_schema_name);
    let partitioned = metadata
        .get("partitioning")
        .is_some_and(|value| !value.is_null());
    Ok(TableCatalogSummary {
        name,
        schema_name,
        partitioned,
    })
}

pub(crate) fn reconcile_partition_schema(db: &BicDb, schema: TableSchema) -> Result<TableSchema> {
    let Some(partition_of) = schema.partition_of.as_ref() else {
        return Ok(schema);
    };
    let Some(parent) = load_schema_raw(db, &partition_of.parent_table)? else {
        return Ok(schema);
    };
    Ok(schema_with_parent_inheritance(schema, &parent))
}

pub(crate) fn reconcile_partition_schemas(schemas: Vec<TableSchema>) -> Vec<TableSchema> {
    let by_name = schemas
        .iter()
        .map(|schema| (schema.name.to_ascii_lowercase(), schema.clone()))
        .collect::<BTreeMap<_, _>>();
    schemas
        .into_iter()
        .map(|schema| {
            let Some(partition_of) = schema.partition_of.as_ref() else {
                return schema;
            };
            by_name
                .get(&partition_of.parent_table.to_ascii_lowercase())
                .map(|parent| schema_with_parent_inheritance(schema.clone(), parent))
                .unwrap_or(schema)
        })
        .collect()
}

pub(crate) fn schema_with_parent_inheritance(
    mut schema: TableSchema,
    parent: &TableSchema,
) -> TableSchema {
    if schema.partition_of.is_some() {
        let current = schema
            .partition_of
            .as_ref()
            .is_some_and(|link| link.execution_version == Some(1));
        let parent_key = parent.primary_key_constraint_name();
        let parent_columns = primary_key_columns_for_schema(parent);
        let same_key = !parent.has_hidden_primary_key()
            && primary_key_columns_for_schema(&schema) == parent_columns;
        // A partition's PK index belongs to that partition. Old metadata
        // copied the parent's literal constraint name, causing startup to try
        // to reuse the parent's physical index for every child. Normalize the
        // v1 SQL view while preserving the exact legacy raw descriptor.
        if current
            && same_key
            && (schema.primary_key_name.is_none()
                || schema.primary_key_name.as_deref() == Some(parent_key.as_str()))
        {
            schema.primary_key_name = Some(default_primary_key_name(&schema.name));
        }
        // Current descriptors own their complete column definitions. Parent
        // DDL publishes explicit changes to the descendants; a read must not
        // erase local defaults, generated expressions or independent keys.
        if !current {
            schema.columns = parent.columns.clone();
        }
        let mut inherited = parent.clone();
        if current && same_key {
            let child_key = schema.primary_key_constraint_name();
            for constraint in schema
                .constraints
                .iter_mut()
                .chain(inherited.constraints.iter_mut())
            {
                if let ConstraintSchema::Unique { name, columns, .. }
                | ConstraintSchema::UniqueWithNullPolicy { name, columns, .. } = constraint
                {
                    if *name == parent_key && *columns == parent_columns {
                        *name = child_key.clone();
                    }
                }
            }
        }
        schema.constraints = merge_inherited_constraints(&inherited, &schema);
        // PostgreSQL policies belong to the relation named by the statement.
        // A direct child access retains that child's own policy state.
    }
    schema
}

pub(crate) fn merge_inherited_constraints(
    parent: &TableSchema,
    child: &TableSchema,
) -> Vec<ConstraintSchema> {
    let mut constraints = parent.constraints.clone();
    let inherited_names = constraints
        .iter()
        .map(|constraint| constraint_name(constraint).to_ascii_lowercase())
        .collect::<BTreeSet<_>>();
    constraints.extend(
        child
            .constraints
            .iter()
            .filter(|constraint| {
                !inherited_names.contains(&constraint_name(constraint).to_ascii_lowercase())
            })
            .cloned(),
    );
    constraints
}

/// (constraint name, referenced table) of each validated foreign key.
pub(crate) fn validated_foreign_key_targets(schema: &TableSchema) -> Vec<(String, String)> {
    schema
        .constraints
        .iter()
        .filter_map(|constraint| match constraint {
            ConstraintSchema::ForeignKey {
                name,
                foreign_table,
                validated: true,
                ..
            } => Some((name.clone(), foreign_table.clone())),
            _ => None,
        })
        .collect()
}

fn other_transactions_hold_row_locks(db: &BicDb) -> bool {
    let own = crate::statement_context::statement_transaction();
    db.row_lock_holders()
        .into_iter()
        .any(|holder| Some(holder.0) != own)
}

/// PostgreSQL takes SHARE ROW EXCLUSIVE on the referenced table when a
/// foreign key is created or validated, so it waits for every transaction
/// with uncommitted row changes there: validating the key against committed
/// rows while such a removal is pending would let it commit an orphan. DDL
/// here runs under the exclusive database guard and cannot wait for those
/// writers (they need the guard to commit), so it refuses instead.
///
/// Refuse (40001) while another transaction has uncommitted row changes in
/// any referenced table of `targets` (constraint name, referenced table):
/// validating rows against committed data now could pass rows that the
/// pending change orphans at its commit.
pub(crate) fn guard_foreign_key_targets(db: &BicDb, targets: &[(String, String)]) -> Result<()> {
    if targets.is_empty() || !other_transactions_hold_row_locks(db) {
        return Ok(());
    }
    let own = crate::statement_context::statement_transaction();
    for (name, parent) in targets {
        let (name, parent) = (name.clone(), parent.clone());
        let mut tables = vec![parent.clone()];
        if let Some(parent_schema) = load_schema(db, &parent)? {
            if parent_schema.partitioning.is_some() {
                for partition in crate::partition::physical_tables(db, &parent_schema)? {
                    if !tables.contains(&partition.name) {
                        tables.push(partition.name);
                    }
                }
            }
        }
        for table in &tables {
            let others = db
                .collection_row_lock_holders(table)
                .into_iter()
                .filter(|holder| Some(holder.0) != own)
                .count();
            if others > 0 {
                return Err(SqlError::BicDb(BicDbError::TransactionConflict(format!(
                    "could not add foreign key constraint \"{}\": referenced table \"{}\" has uncommitted row changes in another transaction",
                    catalog_display_name(&name),
                    catalog_display_name(&parent)
                ))));
            }
        }
    }
    Ok(())
}

fn requires_partition_index_catalog(schema: &TableSchema) -> bool {
    schema
        .partition_of
        .as_ref()
        .is_some_and(|link| link.primary_index_attached)
        || schema
            .indexes
            .iter()
            .any(|index| index.partition_only || !index.included_columns.is_empty())
}

pub(crate) fn prepare_schema_record(db: &mut BicDb, schema: &TableSchema) -> Result<Record> {
    if crate::citext::has_heap_columns(schema) {
        crate::citext::validate_heap_schema(db, schema)?;
        if !db.sql_citext_heap_v1_enabled()
            || (!schema.indexes.is_empty() && !db.sql_citext_btree_v1_enabled())
        {
            return Err(crate::citext::unsupported_heap_use());
        }
    }
    let mut schema = schema.clone();
    crate::session::partition_admission::prepare_partition_descriptor(db, &mut schema)?;
    let schema = &schema;
    require_user_relation_name(&schema.name)?;
    oracle::temporal_columns::prepare_save(db, schema)?;
    oracle::character_columns::prepare_save(db, schema)?;
    oracle::national_columns::prepare_save(db, schema)?;
    oracle::lob_columns::prepare_save(db, schema)?;
    oracle::prepare_foreign_key_save(db, schema)?;
    if requires_partition_index_catalog(schema) {
        db.enable_sql_partition_index_v1()?;
    }
    ensure_schema_collection(db)?;
    let metadata = serde_json::to_value(schema)?;
    if sql_profile_active() {
        sql_profile_schema_save(serde_json::to_vec(&metadata)?.len());
    }
    Ok(Record::new(&schema.name).with_metadata(metadata))
}
pub(crate) fn cache_saved_schema(db: &BicDb, schema: &TableSchema) {
    sql_schema_list_cache_invalidate(db);
    sql_schema_cache_set(db, &schema.name, Some(std::sync::Arc::new(schema.clone())));
}
pub(crate) fn save_schema(db: &mut BicDb, schema: &TableSchema) -> Result<()> {
    save_schema_with_catalog_changes(db, schema, Vec::new())
}

pub(crate) fn save_schema_with_catalog_changes(
    db: &mut BicDb,
    schema: &TableSchema,
    mut changes: Vec<(&'static str, String, Option<Record>)>,
) -> Result<()> {
    let record = prepare_schema_record(db, schema)?;
    let saved: TableSchema = serde_json::from_value(record.metadata.clone())?;
    changes.push((SCHEMA_COLLECTION, schema.name.clone(), Some(record)));
    crate::session::partition_admission::publish_catalog_changes(db, changes)?;
    cache_saved_schema(db, &saved);
    Ok(())
}

/// The default public namespace predates explicit catalog records. A dropped
/// record prevents a legacy empty catalog from resurrecting it on reopen.
fn initial_public_namespace() -> NamespaceSchema {
    NamespaceSchema {
        name: "public".into(),
        owner: BOOTSTRAP_ROLE_NAME.into(),
        dropped: false,
    }
}

pub(crate) fn list_namespaces(db: &BicDb) -> Result<Vec<NamespaceSchema>> {
    let records = match db.scan_collection(NAMESPACE_COLLECTION) {
        Ok(records) => records,
        Err(BicDbError::CollectionNotFound(_)) => Vec::new(),
        Err(error) => return Err(error.into()),
    };
    let mut namespaces = records
        .into_iter()
        .map(|record| {
            serde_json::from_value::<NamespaceSchema>(record.metadata).map_err(SqlError::from)
        })
        .collect::<Result<Vec<_>>>()?;
    if !namespaces.iter().any(|n| n.name == "public") {
        namespaces.push(initial_public_namespace());
    }
    namespaces.retain(|n| !n.dropped);
    Ok(namespaces)
}

pub(crate) fn load_namespace(db: &BicDb, namespace: &str) -> Result<Option<NamespaceSchema>> {
    let saved = match db.get(NAMESPACE_COLLECTION, namespace) {
        Ok(Some(record)) => Some(serde_json::from_value::<NamespaceSchema>(
            record.metadata.clone(),
        )?),
        Ok(None) | Err(BicDbError::CollectionNotFound(_)) => None,
        Err(error) => return Err(error.into()),
    };
    Ok(match saved {
        Some(namespace) => (!namespace.dropped).then_some(namespace),
        None if namespace == "public" => Some(initial_public_namespace()),
        None => None,
    })
}

pub(crate) fn save_namespace_if_missing(
    db: &mut BicDb,
    namespace: NamespaceSchema,
    if_not_exists: bool,
) -> Result<()> {
    ensure_namespace_collection(db)?;
    match load_namespace(db, &namespace.name)? {
        Some(_) if if_not_exists => Ok(()),
        Some(_) => Err(SqlError::InvalidSql(format!(
            "schema \"{}\" already exists",
            namespace.name
        ))),
        None => {
            if list_namespaces(db)?.iter().any(|existing| {
                existing.name != namespace.name
                    && namespace_oid(&existing.name) == namespace_oid(&namespace.name)
            }) {
                return Err(SqlError::InvalidSql(
                    "schema catalog OID collides with an existing namespace".into(),
                ));
            }

            db.insert(
                NAMESPACE_COLLECTION,
                Record::new(&namespace.name).with_metadata(serde_json::to_value(namespace)?),
            )?;
            Ok(())
        }
    }
}

pub(crate) fn save_namespace(db: &mut BicDb, namespace: NamespaceSchema) -> Result<()> {
    ensure_namespace_collection(db)?;
    db.insert(
        NAMESPACE_COLLECTION,
        Record::new(&namespace.name).with_metadata(serde_json::to_value(namespace)?),
    )?;
    Ok(())
}

pub(crate) fn namespace_owner(db: &BicDb, namespace: &str) -> Result<String> {
    Ok(load_namespace(db, namespace)?
        .map(|namespace| namespace.owner)
        .unwrap_or_else(current_role_name))
}

pub(crate) fn delete_namespace(db: &mut BicDb, namespace: &str) -> Result<bool> {
    if namespace == "public" {
        let Some(mut prior) = load_namespace(db, namespace)? else {
            return Ok(false);
        };
        prior.dropped = true;
        save_namespace(db, prior)?;
        return Ok(true);
    }
    match db.delete(NAMESPACE_COLLECTION, namespace) {
        Ok(existed) => Ok(existed),
        Err(BicDbError::CollectionNotFound(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn default_database_schema() -> DatabaseSchema {
    DatabaseSchema {
        name: "bicdb".to_string(),
        owner: current_role_name(),
        settings: BTreeMap::new(),
    }
}

pub(crate) fn list_databases(db: &BicDb) -> Result<Vec<DatabaseSchema>> {
    list_catalog_databases(db, None)
}

pub(crate) fn list_catalog_databases(
    db: &BicDb,
    tx: Option<&Transaction>,
) -> Result<Vec<DatabaseSchema>> {
    let mut databases = vec![default_database_schema()];
    let records = session_catalog_records(db, tx, DATABASE_COLLECTION)?;
    for record in records {
        let database = serde_json::from_value::<DatabaseSchema>(record.metadata)?;
        if let Some(existing) = databases
            .iter_mut()
            .find(|candidate| candidate.name.eq_ignore_ascii_case(&database.name))
        {
            *existing = database;
        } else {
            databases.push(database);
        }
    }
    databases.sort_by(|left, right| left.name.cmp(&right.name));
    Ok(databases)
}

pub(crate) fn database_exists(db: &BicDb, name: &str) -> Result<bool> {
    Ok(list_databases(db)?
        .iter()
        .any(|database| database.name.eq_ignore_ascii_case(name)))
}

pub(crate) fn ensure_database_exists(db: &BicDb, name: &str) -> Result<()> {
    if database_exists(db, name)? {
        return Ok(());
    }
    Err(SqlError::InvalidSql(format!(
        "database \"{name}\" does not exist"
    )))
}

pub(crate) fn save_database_if_missing(db: &mut BicDb, database: DatabaseSchema) -> Result<()> {
    if database_exists(db, &database.name)? {
        return Err(SqlError::InvalidSql(format!(
            "database \"{}\" already exists",
            database.name
        )));
    }
    save_database(db, database)
}

pub(crate) fn save_database_owner(db: &mut BicDb, name: &str, owner: &str) -> Result<()> {
    ensure_database_exists(db, name)?;
    save_database(
        db,
        DatabaseSchema {
            name: normalize_database_name(name),
            owner: normalize_role_name(owner),
            settings: database_settings(db, name)?,
        },
    )
}

/// Session defaults set with `ALTER DATABASE name SET ...` (empty when none).
pub(crate) fn database_settings(db: &BicDb, name: &str) -> Result<BTreeMap<String, String>> {
    let records = match db.scan_collection(DATABASE_COLLECTION) {
        Ok(records) => records,
        Err(BicDbError::CollectionNotFound(_)) => return Ok(BTreeMap::new()),
        Err(error) => return Err(error.into()),
    };
    for record in records {
        let database = serde_json::from_value::<DatabaseSchema>(record.metadata)?;
        if database.name.eq_ignore_ascii_case(name) {
            return Ok(database.settings);
        }
    }
    Ok(BTreeMap::new())
}

/// Removes a database from the catalog; false when it was not there.
pub(crate) fn delete_database(db: &mut BicDb, name: &str) -> Result<bool> {
    let name = normalize_database_name(name);
    match db.get(DATABASE_COLLECTION, &name) {
        Ok(Some(_)) => {}
        Ok(None) | Err(BicDbError::CollectionNotFound(_)) => return Ok(false),
        Err(error) => return Err(error.into()),
    }
    let mut updates = Vec::new();
    for mut role in list_roles(db)? {
        if role.database_settings.remove(&name).is_some() {
            updates.push(stored_role_record(role)?);
        }
    }
    if updates.is_empty() {
        return Ok(db.delete(DATABASE_COLLECTION, &name)?);
    }
    // Remove scoped defaults with the database so reuse of its name does
    // not give a newly created database the previous database's settings.
    let mut tx = db.begin_transaction()?;
    tx.batch_insert(ROLE_COLLECTION, updates)?;
    tx.delete(DATABASE_COLLECTION, &name)?;
    tx.commit()?;
    Ok(true)
}

pub(crate) fn save_database(db: &mut BicDb, database: DatabaseSchema) -> Result<()> {
    ensure_database_collection(db)?;
    db.insert(DATABASE_COLLECTION, stored_database_record(database)?)?;
    Ok(())
}

pub(crate) fn stored_database_record(database: DatabaseSchema) -> Result<Record> {
    Ok(Record::new(normalize_database_name(&database.name))
        .with_metadata(serde_json::to_value(database)?))
}

/// Copies shared settings for registered databases into a store before publication.
pub fn copy_cluster_database_defaults<'a>(
    source: &BicDb,
    target: &mut BicDb,
    databases: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Result<()> {
    let mut source_defaults = list_databases(source)?
        .into_iter()
        .filter(|database| !database.settings.is_empty())
        .map(|database| (database.name, database.settings))
        .collect::<BTreeMap<_, _>>();
    if source_defaults.is_empty() {
        return Ok(());
    }
    let mut target_databases = list_databases(target)?
        .into_iter()
        .map(|database| (database.name.clone(), database))
        .collect::<BTreeMap<_, _>>();
    for (name, owner) in databases {
        let Some(settings) = source_defaults.remove(name) else {
            continue;
        };
        let mut database = target_databases
            .remove(name)
            .unwrap_or_else(|| DatabaseSchema {
                name: name.to_string(),
                owner: owner.to_string(),
                settings: BTreeMap::new(),
            });
        database.settings = settings;
        save_database(target, database)?;
    }
    Ok(())
}

pub(crate) fn normalize_database_name(name: &str) -> String {
    name.trim_matches('"').to_ascii_lowercase()
}

pub(crate) fn list_extensions(db: &BicDb) -> Result<Vec<ExtensionSchema>> {
    let records = match db.scan_collection(EXTENSION_COLLECTION) {
        Ok(records) => records,
        Err(BicDbError::CollectionNotFound(_)) => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    records
        .into_iter()
        .map(|record| {
            serde_json::from_value::<ExtensionSchema>(record.metadata).map_err(SqlError::from)
        })
        .collect()
}

pub(crate) fn load_extension_schema(db: &BicDb, name: &str) -> Result<Option<ExtensionSchema>> {
    check_sql_catalog_read(db, EXTENSION_COLLECTION, Some(name))?;
    match db.get(EXTENSION_COLLECTION, name) {
        Ok(Some(record)) => Ok(Some(serde_json::from_value(record.metadata.clone())?)),
        Ok(None) | Err(BicDbError::CollectionNotFound(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn user_type_key(schema_name: &str, name: &str) -> String {
    serde_json::to_string(&(schema_name, name)).expect("user type identity is serializable")
}

pub(crate) fn list_user_types(db: &BicDb) -> Result<Vec<UserTypeSchema>> {
    check_sql_catalog_read(db, USER_TYPE_COLLECTION, None)?;
    user_type_catalog_snapshot_raw(db)
}

fn view_row_type_catalog_snapshot(db: &BicDb) -> Result<std::sync::Arc<RowTypeOidIndex>> {
    db.check_recovery_state()?;
    let key = db.instance_id();
    let generation = (
        db.collection_generation(VIEW_COLLECTION),
        db.collection_generation(NAMESPACE_COLLECTION),
    );
    let hit = VIEW_ROW_TYPE_OID_INDEX.with(|memo| {
        memo.borrow()
            .get(&key)
            .filter(|(cached, _)| *cached == generation)
            .map(|(_, index)| std::sync::Arc::clone(index))
    });
    if let Some(hit) = hit {
        return Ok(hit);
    }
    let schemas = list_views_uncached(db)?
        .into_iter()
        .map(|view| catalog_view_schema(db, view))
        .collect::<Result<Vec<_>>>()?;
    let index = std::sync::Arc::new(RowTypeOidIndex::new(schemas));
    VIEW_ROW_TYPE_OID_INDEX.with(|memo| {
        memo.borrow_mut()
            .insert(key, (generation, std::sync::Arc::clone(&index)));
    });
    Ok(index)
}

fn user_type_catalog_snapshot_raw(db: &BicDb) -> Result<Vec<UserTypeSchema>> {
    db.check_recovery_state()?;
    let records = match db.scan_collection(USER_TYPE_COLLECTION) {
        Ok(records) => records,
        Err(BicDbError::CollectionNotFound(_)) => Vec::new(),
        Err(error) => return Err(error.into()),
    };
    let mut types = records
        .into_iter()
        .map(|record| serde_json::from_value::<UserTypeSchema>(record.metadata).map_err(Into::into))
        .collect::<Result<Vec<_>>>()?;
    if let Some(member) =
        load_extension_schema(db, crate::citext::NAME)?.and_then(|extension| extension.citext_type)
    {
        types.push(member);
    }
    types.sort_by(|left, right| {
        (&left.schema_name, &left.name).cmp(&(&right.schema_name, &right.name))
    });
    Ok(types)
}

pub(crate) fn load_user_type(
    db: &BicDb,
    schema_name: &str,
    name: &str,
) -> Result<Option<UserTypeSchema>> {
    // Same identity as the stored key (`user_type_key`), served from the
    // generation-validated list instead of a point read + JSON decode per
    // lookup: routine expression evaluation asks for user types per row.
    check_sql_catalog_read(
        db,
        USER_TYPE_COLLECTION,
        Some(&user_type_key(schema_name, name)),
    )?;
    let types = user_type_catalog_snapshot(db)?;
    Ok(types
        .iter()
        .find(|user_type| user_type.schema_name == schema_name && user_type.name == name)
        .cloned())
}

/// Resolve type metadata carrying exact stored identifier spellings.
pub(crate) fn load_user_type_by_stored_spelling(
    db: &BicDb,
    name: &str,
) -> Result<Option<UserTypeSchema>> {
    if name.contains('"') {
        let Some((schema, name)) = stored_type_name_parts(name) else {
            return Ok(None);
        };
        return load_user_type(db, &schema, &name);
    }
    let (schema, name) = name.rsplit_once('.').unwrap_or(("public", name));
    load_user_type(db, schema, name)
}

pub(crate) fn load_user_type_column_by_name(
    db: &BicDb,
    pg_type: &str,
) -> Result<Option<UserTypeColumnSchema>> {
    let (name, array) = pg_type
        .strip_suffix("[]")
        .map(|name| (name, true))
        .unwrap_or((pg_type, false));
    Ok(load_user_type_by_stored_spelling(db, name)?.map(|user_type| user_type.column_type(array)))
}

/// Per-thread, generation-validated memos for the two catalog lookups the
/// pgwire result encoder performs PER RESULT COLUMN: "is this OID a table row
/// type?" and "is this OID a user-defined type?". Both used to re-scan and
/// re-deserialize their whole catalog on every call, outside any session
/// schema-cache scope, which made result encoding cost more than executing
/// the query (TPC-C on dev9 fell from ~418k to ~30k NOPM; 77% of CPU was
/// `list_schemas` under `row_description_with_db`).
struct RowTypeOidIndex {
    schemas: Vec<TableSchema>,
    row: rustc_hash::FxHashMap<i64, usize>,
    array: rustc_hash::FxHashMap<i64, usize>,
}

impl RowTypeOidIndex {
    fn new(schemas: Vec<TableSchema>) -> Self {
        let mut row = rustc_hash::FxHashMap::default();
        let mut array = rustc_hash::FxHashMap::default();
        for (position, schema) in schemas.iter().enumerate() {
            row.insert(schema.row_type_oid(), position);
            array.insert(schema.row_array_type_oid(), position);
        }
        Self {
            schemas,
            row,
            array,
        }
    }

    fn position(&self, oid: i64) -> Option<usize> {
        self.row.get(&oid).or_else(|| self.array.get(&oid)).copied()
    }
}

thread_local! {
    static ROW_TYPE_OID_INDEX: std::cell::RefCell<rustc_hash::FxHashMap<u64, (u64, std::sync::Arc<RowTypeOidIndex>)>> =
        std::cell::RefCell::new(rustc_hash::FxHashMap::default());
    static VIEW_ROW_TYPE_OID_INDEX: std::cell::RefCell<rustc_hash::FxHashMap<u64, ((u64, u64), std::sync::Arc<RowTypeOidIndex>)>> =
        std::cell::RefCell::new(rustc_hash::FxHashMap::default());
    static USER_TYPES_MEMO: std::cell::RefCell<rustc_hash::FxHashMap<u64, ((u64, u64), std::sync::Arc<Vec<UserTypeSchema>>)>> =
        std::cell::RefCell::new(rustc_hash::FxHashMap::default());
}

fn row_type_catalog_snapshot(db: &BicDb) -> Result<std::sync::Arc<RowTypeOidIndex>> {
    db.check_recovery_state()?;
    let key = db.instance_id();
    let generation = db.collection_generation(SCHEMA_COLLECTION);
    let hit = ROW_TYPE_OID_INDEX.with(|memo| {
        memo.borrow()
            .get(&key)
            .filter(|(cached, _)| *cached == generation)
            .map(|(_, index)| std::sync::Arc::clone(index))
    });
    if let Some(hit) = hit {
        return Ok(hit);
    }
    let index = std::sync::Arc::new(RowTypeOidIndex::new(
        (*schema_catalog_snapshot_shared(db)?).clone(),
    ));
    ROW_TYPE_OID_INDEX.with(|memo| {
        memo.borrow_mut()
            .insert(key, (generation, std::sync::Arc::clone(&index)));
    });
    Ok(index)
}

fn user_type_catalog_snapshot(db: &BicDb) -> Result<std::sync::Arc<Vec<UserTypeSchema>>> {
    db.check_recovery_state()?;
    let key = db.instance_id();
    let generation = (
        db.collection_generation(USER_TYPE_COLLECTION),
        db.collection_generation(EXTENSION_COLLECTION),
    );
    let hit = USER_TYPES_MEMO.with(|memo| {
        memo.borrow()
            .get(&key)
            .filter(|(cached, _)| *cached == generation)
            .map(|(_, types)| std::sync::Arc::clone(types))
    });
    if let Some(hit) = hit {
        return Ok(hit);
    }
    let types = std::sync::Arc::new(user_type_catalog_snapshot_raw(db)?);
    USER_TYPES_MEMO.with(|memo| {
        memo.borrow_mut()
            .insert(key, (generation, std::sync::Arc::clone(&types)));
    });
    Ok(types)
}

pub(crate) fn load_user_type_by_oid(db: &BicDb, oid: i64) -> Result<Option<UserTypeSchema>> {
    Ok(match catalog_oid(db, oid)? {
        Some(CatalogOid::User(types, position)) => Some(types[position].clone()),
        _ => None,
    })
}

// These variants retain their generation-validated storage; the selected
// record has already passed admission before the variant can be returned.
enum CatalogOid {
    User(std::sync::Arc<Vec<UserTypeSchema>>, usize),
    Row(std::sync::Arc<RowTypeOidIndex>, usize),
}

fn catalog_oid(db: &BicDb, oid: i64) -> Result<Option<CatalogOid>> {
    db.check_recovery_state()?;
    if i32::try_from(oid).ok().is_some_and(|oid| {
        crate::pg_types::pg_type_spec_by_oid(oid).is_some()
            || crate::pg_types::pg_array_element_spec_by_oid(oid).is_some()
    }) {
        // Built-in numeric OIDs are immutable. Name resolution still admits
        // user-defined names, including quoted names that resemble built-ins.
        return Ok(None);
    }
    let types = user_type_catalog_snapshot(db)?;
    if let Some(position) = types
        .iter()
        .position(|ty| ty.oid == oid || ty.array_oid == oid)
    {
        let ty = &types[position];
        check_sql_catalog_read(
            db,
            USER_TYPE_COLLECTION,
            Some(&user_type_key(&ty.schema_name, &ty.name)),
        )?;
        return Ok(Some(CatalogOid::User(types, position)));
    }
    let index = row_type_catalog_snapshot(db)?;
    if let Some(position) = index.position(oid) {
        check_sql_catalog_read(db, SCHEMA_COLLECTION, Some(&index.schemas[position].name))?;
        return Ok(Some(CatalogOid::Row(index, position)));
    }
    let views = view_row_type_catalog_snapshot(db)?;
    if let Some(position) = views.position(oid) {
        check_sql_catalog_read(db, VIEW_COLLECTION, Some(&views.schemas[position].name))?;
        return Ok(Some(CatalogOid::Row(views, position)));
    }
    // A miss cannot prove that pending catalog work does not own this OID.
    // Preserve conservative admission instead of treating refusal as unknown.
    check_sql_catalog_read(db, USER_TYPE_COLLECTION, None)?;
    check_sql_catalog_read(db, SCHEMA_COLLECTION, None)?;
    check_sql_catalog_read(db, VIEW_COLLECTION, None)?;
    Ok(None)
}

pub(crate) fn user_type_comment_by_oid(db: &BicDb, oid: i64) -> Result<Option<String>> {
    Ok(load_user_type_by_oid(db, oid)?.and_then(|user_type| {
        if user_type.oid == oid {
            user_type.comment
        } else {
            None
        }
    }))
}

pub(crate) fn table_row_type_schema(schema: &TableSchema) -> UserTypeSchema {
    let attributes = schema
        .columns
        .iter()
        .filter(|column| !column.hidden)
        .map(|column| CompositeAttributeSchema {
            name: column.name.clone(),
            pg_type: column.pg_type.clone(),
            user_type: column.user_type.clone(),
            collation: column.collation.clone(),
            type_modifier: column.type_modifier.clone(),
            array_ndims: column.array_ndims,
            dropped: false,
        })
        .collect();
    UserTypeSchema {
        name: schema.name.clone(),
        schema_name: schema.schema_name.clone(),
        owner: schema.owner.clone().unwrap_or_else(current_role_name),
        comment: None,
        acl_explicit: false,
        oid: schema.row_type_oid(),
        array_oid: schema.row_array_type_oid(),
        kind: UserTypeKind::Composite {
            relation_oid: 0,
            attributes,
        },
    }
}

pub(crate) fn table_row_type_column(schema: &TableSchema, array: bool) -> UserTypeColumnSchema {
    table_row_type_schema(schema).column_type(array)
}

/// Resolve a relation's type through its stored identity. A cached directory
/// hit admits only that schema row; a miss remains a catalog-wide observation.
pub(crate) fn relation_row_schema_by_type_name(
    db: &BicDb,
    schema_name: &str,
    name: &str,
) -> Result<Option<TableSchema>> {
    let schemas = schema_catalog_snapshot_shared(db)?;
    let matches = |schema: &TableSchema, equal: fn(&str, &str) -> bool| {
        let logical = crate::eval::rewrite_helpers::logical_relation_name(&schema.name);
        equal(&schema.schema_name, schema_name)
            && (equal(&schema.name, name)
                || logical
                    .as_deref()
                    .is_some_and(|logical| equal(logical, name)))
    };
    if let Some(schema) = schemas
        .iter()
        .find(|schema| matches(schema, |left, right| left == right))
    {
        check_sql_catalog_read(db, SCHEMA_COLLECTION, Some(&schema.name))?;
        return Ok(Some(schema.clone()));
    }
    let physical = relation_name_from_parts(&[schema_name.to_string(), name.to_string()])?;
    if let Some(view) = load_view(db, &physical)? {
        return catalog_view_schema(db, view).map(Some);
    }
    if let Some(schema) = schemas
        .iter()
        .find(|schema| matches(schema, str::eq_ignore_ascii_case))
    {
        check_sql_catalog_read(db, SCHEMA_COLLECTION, Some(&schema.name))?;
        return Ok(Some(schema.clone()));
    }
    check_sql_catalog_read(db, SCHEMA_COLLECTION, None)?;
    Ok(None)
}

/// Composite values and column descriptors may store a physical relation
/// name, optionally prefixed by the literal namespace. A namespace with dots
/// or quotes therefore cannot be recovered by tokenizing this representation.
pub(crate) fn stored_relation_row_type(
    db: &BicDb,
    name: &str,
) -> Result<Option<(std::sync::Arc<TableSchema>, bool)>> {
    let (name, array) = name
        .strip_suffix("[]")
        .map(|name| (name.trim(), true))
        .unwrap_or((name, false));
    let (namespace, physical) = match name.rsplit_once('.') {
        Some((namespace, physical)) => (Some(namespace), physical),
        None => (None, name),
    };
    if crate::eval::rewrite_helpers::logical_relation_name(physical).is_none() {
        return Ok(None);
    }
    let schema = if let Some(table) = load_schema_shared(db, physical)? {
        Some(table)
    } else if let Some(view) = load_view(db, physical)? {
        Some(std::sync::Arc::new(catalog_view_schema(db, view)?))
    } else {
        None
    };
    Ok(schema
        .filter(|schema| namespace.is_none_or(|namespace| namespace == schema.schema_name))
        .map(|schema| (schema, array)))
}

/// Split a stored scalar type spelling without folding either identifier.
fn stored_type_name_parts(type_name: &str) -> Option<(String, String)> {
    let parts = Tokenizer::new(&PostgreSqlDialect {}, type_name)
        .tokenize()
        .ok()?
        .into_iter()
        .filter(|token| !matches!(token, Token::Whitespace(_)))
        .collect::<Vec<_>>();
    match parts.as_slice() {
        [Token::Word(name)] => Some(("public".to_string(), name.value.clone())),
        [Token::Word(schema), Token::Period, Token::Word(name)] => {
            Some((schema.value.clone(), name.value.clone()))
        }
        _ => None,
    }
}

pub fn pg_user_type_oid_by_name(db: &BicDb, type_name: &str) -> Result<Option<i32>> {
    if let Some((schema, array)) = stored_relation_row_type(db, type_name.trim())? {
        return i32::try_from(if array {
            schema.row_array_type_oid()
        } else {
            schema.row_type_oid()
        })
        .map(Some)
        .map_err(|_| SqlError::numeric_value_out_of_range("table row type OID exceeds int4"));
    }
    let type_name = type_name.trim();
    let (type_name, array) = type_name
        .strip_suffix("[]")
        .map(|name| (name.trim(), true))
        .unwrap_or((type_name, false));
    let Some((schema_name, name)) = stored_type_name_parts(type_name) else {
        return Ok(None);
    };
    let oid = if let Some(user_type) = load_user_type(db, &schema_name, &name)? {
        if array {
            user_type.array_oid
        } else {
            user_type.oid
        }
    } else if let Some(schema) = relation_row_schema_by_type_name(db, &schema_name, &name)? {
        if array {
            schema.row_array_type_oid()
        } else {
            schema.row_type_oid()
        }
    } else {
        return Ok(None);
    };
    i32::try_from(oid)
        .map(Some)
        .map_err(|_| SqlError::numeric_value_out_of_range("user-defined type OID exceeds int4"))
}

pub fn pg_table_row_array_element_oid(db: &BicDb, oid: i32) -> Result<Option<i32>> {
    let Some(CatalogOid::Row(index, position)) = catalog_oid(db, i64::from(oid))? else {
        return Ok(None);
    };
    let schema = &index.schemas[position];
    if schema.row_array_type_oid() != i64::from(oid) {
        return Ok(None);
    }
    i32::try_from(schema.row_type_oid())
        .map(Some)
        .map_err(|_| SqlError::numeric_value_out_of_range("table row type OID exceeds int4"))
}

pub(crate) fn table_row_sql_name(schema: &TableSchema, array: bool) -> String {
    let display = crate::eval::rewrite_helpers::logical_relation_name(&schema.name)
        .unwrap_or_else(|| schema.name.clone());
    let name = if schema.schema_name == "public" {
        pg_quote_ident(&display)
    } else {
        format!(
            "{}.{}",
            pg_quote_ident(&schema.schema_name),
            pg_quote_ident(&display)
        )
    };
    if array {
        format!("{name}[]")
    } else {
        name
    }
}

pub(crate) fn relation_row_regtype_name(
    db: &BicDb,
    schema: &TableSchema,
    array: bool,
) -> Result<String> {
    let Some(path) = crate::search_path::active_path() else {
        return Ok(table_row_sql_name(schema, array));
    };
    let display = crate::eval::rewrite_helpers::logical_relation_name(&schema.name)
        .unwrap_or_else(|| schema.name.clone());
    let identifier = pg_quote_ident(&display);
    let suffix = if array { "[]" } else { "" };
    for namespace in path.iter() {
        if namespace == &schema.schema_name {
            return Ok(format!("{identifier}{suffix}"));
        }
        let physical = relation_name_from_parts(&[namespace.clone(), display.clone()])?;
        if load_schema_shared(db, &physical)?.is_some()
            || load_view(db, &physical)?.is_some()
            || load_user_type(db, namespace, &display)?.is_some()
        {
            break;
        }
    }
    Ok(format!(
        "{}.{identifier}{suffix}",
        pg_quote_ident(&schema.schema_name)
    ))
}

pub(crate) fn pg_table_row_regtype_name(db: &BicDb, oid: i64) -> Result<Option<String>> {
    if let Some(suffix) = match oid {
        crate::stat_activity::ROW_TYPE_OID => Some(""),
        crate::stat_activity::ARRAY_TYPE_OID => Some("[]"),
        _ => None,
    } {
        if !crate::stat_activity::catalog_identity_available(db)? {
            return Ok(None);
        }
        let name = format!("{}{suffix}", crate::stat_activity::NAME);
        return Ok(Some(
            if resolve_regtype_oid(db, &name)? == Some(oid as u32) {
                name
            } else {
                format!("pg_catalog.{name}")
            },
        ));
    }
    let Some(CatalogOid::Row(index, position)) = catalog_oid(db, oid)? else {
        return Ok(None);
    };
    let schema = &index.schemas[position];
    relation_row_regtype_name(db, schema, schema.row_array_type_oid() == oid).map(Some)
}

pub fn pg_is_table_row_type_oid(db: &BicDb, oid: i32) -> Result<bool> {
    Ok(match catalog_oid(db, i64::from(oid))? {
        Some(CatalogOid::Row(..)) => true,
        Some(CatalogOid::User(types, position)) => {
            let ty = &types[position];
            ty.oid == i64::from(oid) && matches!(ty.kind, UserTypeKind::Composite { .. })
        }
        None => false,
    })
}

pub fn pg_table_row_type_definition(
    db: &BicDb,
    oid: i32,
) -> Result<Option<(String, Vec<(String, String)>)>> {
    match catalog_oid(db, i64::from(oid))? {
        Some(CatalogOid::User(types, position)) => {
            let ty = &types[position];
            if ty.oid == i64::from(oid) {
                if let UserTypeKind::Composite { attributes, .. } = &ty.kind {
                    let name = if ty.schema_name.eq_ignore_ascii_case("public") {
                        ty.name.clone()
                    } else {
                        format!("{}.{}", ty.schema_name, ty.name)
                    };
                    return Ok(Some((
                        name,
                        attributes
                            .iter()
                            .filter(|a| !a.dropped)
                            .map(|a| (a.name.clone(), a.pg_type.clone()))
                            .collect(),
                    )));
                }
            }
        }
        Some(CatalogOid::Row(index, position)) => {
            let schema = &index.schemas[position];
            if schema.row_type_oid() == i64::from(oid) {
                return Ok(Some((
                    table_row_sql_name(schema, false),
                    schema
                        .columns
                        .iter()
                        .filter(|c| !c.hidden)
                        .map(|c| (c.name.clone(), c.pg_type.clone()))
                        .collect(),
                )));
            }
        }
        None => {}
    }
    Ok(None)
}

pub fn pg_user_type_array_element_oid(db: &BicDb, oid: i32) -> Result<Option<i32>> {
    let Some(user_type) = load_user_type_by_oid(db, i64::from(oid))? else {
        return Ok(None);
    };
    if user_type.array_oid != i64::from(oid) {
        return Ok(None);
    }
    i32::try_from(user_type.oid)
        .map(Some)
        .map_err(|_| SqlError::numeric_value_out_of_range("user-defined type OID exceeds int4"))
}

fn user_type_delimiter(kind: &UserTypeKind) -> char {
    match kind {
        UserTypeKind::Base { delimiter, .. } => *delimiter,
        UserTypeKind::Domain {
            base_user_type: Some(base),
            ..
        } => user_type_delimiter(&base.kind),
        _ => ',',
    }
}

pub fn pg_user_type_array_delimiter(db: &BicDb, oid: i32) -> Result<Option<char>> {
    let Some(user_type) = load_user_type_by_oid(db, i64::from(oid))? else {
        return Ok(None);
    };
    if user_type.array_oid != i64::from(oid) {
        return Ok(None);
    }
    Ok(Some(user_type_delimiter(&user_type.kind)))
}

pub fn pg_user_type_delimiter(db: &BicDb, oid: i32) -> Result<Option<char>> {
    let Some(user_type) = load_user_type_by_oid(db, i64::from(oid))? else {
        return Ok(None);
    };
    if user_type.oid != i64::from(oid) {
        return Ok(None);
    }
    Ok(Some(user_type_delimiter(&user_type.kind)))
}

pub(crate) fn pg_type_delimiter_with_db(db: &BicDb, type_name: &str) -> Result<char> {
    let (schema_name, name) = type_name
        .rsplit_once('.')
        .map(|(schema_name, name)| (schema_name.trim_matches('"'), name.trim_matches('"')))
        .unwrap_or(("public", type_name.trim_matches('"')));
    Ok(load_user_type(db, schema_name, name)?
        .map(|user_type| user_type_delimiter(&user_type.kind))
        .or_else(|| pg_type_delimiter(name))
        .unwrap_or(','))
}

/// Whether `role` administers the server.
///
/// Exposed for the wire layer, which must decide whether a session may see
/// other sessions' peer addresses and in-flight SQL. Mirrors the SQL
/// layer's own rule: the bootstrap role, or a role the catalog marks
/// superuser.
pub fn pg_role_is_superuser(db: &BicDb, role: &str) -> Result<bool> {
    if role.eq_ignore_ascii_case(BOOTSTRAP_ROLE_NAME) {
        return Ok(true);
    }
    Ok(load_role_schema(db, role)?.is_some_and(|schema| schema.superuser))
}

/// PostgreSQL's `has_privs_of_role(GetUserId(), role)` for a session: the
/// EFFECTIVE role (after `SET ROLE`) is a superuser, is `role`, or inherits
/// `role`'s privileges through memberships. The wire layer gates server-side
/// COPY on it (`pg_read_server_files`, `pg_write_server_files`,
/// `pg_execute_server_program`).
pub fn pg_session_has_privileges_of_role(
    db: &BicDb,
    session_gucs: &HashMap<String, String>,
    role: &str,
) -> Result<bool> {
    let current = current_user_from_gucs(session_gucs);
    if pg_role_is_superuser(db, &current)? {
        return Ok(true);
    }
    Ok(role_privilege_closure(db, &current)?.contains(&normalize_role_name(role)))
}

pub fn pg_is_user_type_oid(db: &BicDb, oid: i32) -> Result<bool> {
    Ok(load_user_type_by_oid(db, i64::from(oid))?.is_some())
}

/// A domain uses its base type's text representation, including domains over
/// arrays and over other domains. The logical result OID remains registered.
pub fn pg_domain_text_base_oid(db: &BicDb, oid: i32) -> Result<Option<i32>> {
    let Some(user_type) = load_user_type_by_oid(db, i64::from(oid))? else {
        return Ok(None);
    };
    if user_type.oid != i64::from(oid) {
        return Ok(None);
    }
    let UserTypeKind::Domain {
        base_type,
        base_user_type,
        ..
    } = user_type.kind
    else {
        return Ok(None);
    };
    let base_oid = base_user_type
        .as_deref()
        .map(UserTypeColumnSchema::type_oid)
        .unwrap_or_else(|| pg_type_oid(&base_type));
    i32::try_from(base_oid)
        .map(Some)
        .map_err(|_| SqlError::numeric_value_out_of_range("domain base type OID exceeds int4"))
}

pub fn pg_user_type_binary_base_oid(db: &BicDb, oid: i32) -> Result<Option<i32>> {
    let Some(user_type) = load_user_type_by_oid(db, i64::from(oid))? else {
        return Ok(None);
    };
    if user_type.array_oid == i64::from(oid) {
        return Ok(None);
    }
    let base_oid = match user_type.kind {
        UserTypeKind::Base {
            codec_type,
            receive: Some(_),
            send: Some(_),
            ..
        } => pg_type_oid(&codec_type),
        UserTypeKind::Domain {
            base_type,
            base_user_type,
            ..
        } => base_user_type
            .as_deref()
            .map(UserTypeColumnSchema::type_oid)
            .unwrap_or_else(|| pg_type_oid(&base_type)),
        _ => return Ok(None),
    };
    i32::try_from(base_oid)
        .map(Some)
        .map_err(|_| SqlError::numeric_value_out_of_range("domain base type OID exceeds int4"))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PgUserRangeTypeInfo {
    pub range_oid: i32,
    pub multirange_oid: i32,
    pub subtype_oid: i32,
    pub multirange: bool,
}

pub fn pg_user_range_type_info(db: &BicDb, oid: i32) -> Result<Option<PgUserRangeTypeInfo>> {
    let Some(user_type) = load_user_type_by_oid(db, i64::from(oid))? else {
        return Ok(None);
    };
    if user_type.array_oid == i64::from(oid) {
        return Ok(None);
    }
    let info = match user_type.kind {
        UserTypeKind::Range {
            value,
            multirange_oid,
            ..
        } => PgUserRangeTypeInfo {
            range_oid: i32::try_from(user_type.oid)
                .map_err(|_| SqlError::numeric_value_out_of_range("user range OID exceeds int4"))?,
            multirange_oid: i32::try_from(multirange_oid).map_err(|_| {
                SqlError::numeric_value_out_of_range("user multirange OID exceeds int4")
            })?,
            subtype_oid: i32::try_from(value.subtype_oid).map_err(|_| {
                SqlError::numeric_value_out_of_range("range subtype OID exceeds int4")
            })?,
            multirange: false,
        },
        UserTypeKind::Multirange {
            value, range_oid, ..
        } => PgUserRangeTypeInfo {
            range_oid: i32::try_from(range_oid)
                .map_err(|_| SqlError::numeric_value_out_of_range("user range OID exceeds int4"))?,
            multirange_oid: i32::try_from(user_type.oid).map_err(|_| {
                SqlError::numeric_value_out_of_range("user multirange OID exceeds int4")
            })?,
            subtype_oid: i32::try_from(value.subtype_oid).map_err(|_| {
                SqlError::numeric_value_out_of_range("range subtype OID exceeds int4")
            })?,
            multirange: true,
        },
        _ => return Ok(None),
    };
    Ok(Some(info))
}

pub fn pg_user_range_values(
    db: &BicDb,
    oid: i32,
    value: &SqlValue,
) -> Result<Option<Vec<PgRange>>> {
    let Some(user_type) = load_user_type_by_oid(db, i64::from(oid))? else {
        return Ok(None);
    };
    let column = user_type.column_type(false);
    let canonical = cast_value_to_user_type(value.clone(), &column)?;
    if matches!(canonical, SqlValue::Null) {
        return Ok(Some(Vec::new()));
    }
    let text = canonical.to_cell();
    match &user_type.kind {
        UserTypeKind::Range { value, .. } => PgRange::from_postgres_text_with_policy(
            &text,
            &column.formatted_name(),
            &value.subtype,
            value.canonical_discrete,
        )
        .map(|range| Some(vec![range]))
        .map_err(|error| SqlError::InvalidTextRepresentation(error.to_string())),
        UserTypeKind::Multirange { value, .. } => parse_pg_multirange_with_policy(
            &text,
            &column.formatted_name(),
            &value.subtype,
            value.canonical_discrete,
        )
        .map(Some)
        .map_err(|error| SqlError::InvalidTextRepresentation(error.to_string())),
        _ => Ok(None),
    }
}

pub(crate) fn save_user_type(db: &mut BicDb, user_type: &UserTypeSchema) -> Result<()> {
    crate::foreign_data::require_unclaimed_type_names(
        db,
        None,
        &user_type.schema_name,
        &user_type.name,
    )?;
    oracle::temporal_columns::prepare_user_type_save(db, user_type)?;
    oracle::collections::prepare_save(db, user_type)?;
    ensure_user_type_collection(db)?;
    db.insert(
        USER_TYPE_COLLECTION,
        Record::new(user_type_key(&user_type.schema_name, &user_type.name))
            .with_metadata(serde_json::to_value(user_type)?),
    )?;
    Ok(())
}

pub(crate) fn delete_user_type(db: &mut BicDb, schema_name: &str, name: &str) -> Result<bool> {
    match db.delete(USER_TYPE_COLLECTION, &user_type_key(schema_name, name)) {
        Ok(existed) => Ok(existed),
        Err(BicDbError::CollectionNotFound(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn allocate_user_type_oids(db: &mut BicDb, count: usize) -> Result<Vec<i64>> {
    ensure_user_type_oid_collection(db)?;
    let allocator = match db.get(USER_TYPE_OID_COLLECTION, "allocator")? {
        Some(record) => serde_json::from_value::<UserTypeOidAllocator>(record.metadata.clone())?,
        None => UserTypeOidAllocator {
            version: USER_TYPE_OID_ALLOCATOR_VERSION,
            next_oid: FIRST_USER_TYPE_OID,
        },
    };
    if allocator.version > USER_TYPE_OID_ALLOCATOR_VERSION {
        return Err(SqlError::InvalidSql(format!(
            "user type OID allocator version {} is newer than supported version {}",
            allocator.version, USER_TYPE_OID_ALLOCATOR_VERSION
        )));
    }
    let count = i64::try_from(count)
        .map_err(|_| SqlError::InvalidSql("too many user type OIDs requested".to_string()))?;
    if count == 0 {
        return Ok(Vec::new());
    }

    let occupied = occupied_user_type_oids(db)?;
    let first_oid = allocator.next_oid.max(FIRST_USER_TYPE_OID).max(
        occupied
            .range(FIRST_USER_TYPE_OID..USER_TYPE_OID_LIMIT)
            .next_back()
            .copied()
            .unwrap_or(0)
            + 1,
    );
    let end = first_oid
        .checked_add(count)
        .ok_or_else(|| SqlError::InvalidSql("user type OID space exhausted".to_string()))?;
    if end > USER_TYPE_OID_LIMIT {
        return Err(SqlError::InvalidSql(
            "user type OID space exhausted".to_string(),
        ));
    }
    let allocated = (first_oid..end).collect::<Vec<_>>();
    let mut records = allocated
        .iter()
        .map(|oid| {
            Ok(
                Record::new(format!("oid:{oid}")).with_metadata(serde_json::to_value(
                    UserTypeOidReservation {
                        version: USER_TYPE_OID_ALLOCATOR_VERSION,
                        oid: *oid,
                    },
                )?),
            )
        })
        .collect::<Result<Vec<_>>>()?;
    records.push(Record::new("allocator").with_metadata(serde_json::to_value(
        UserTypeOidAllocator {
            version: USER_TYPE_OID_ALLOCATOR_VERSION,
            next_oid: end,
        },
    )?));
    db.batch_insert(USER_TYPE_OID_COLLECTION, records)?;
    Ok(allocated)
}

fn occupied_user_type_oids(db: &BicDb) -> Result<BTreeSet<i64>> {
    let mut occupied = BTreeSet::new();
    for record in db.scan_collection(USER_TYPE_OID_COLLECTION)? {
        if record.id == "allocator" {
            continue;
        }
        let Some(key_oid) = record.id.strip_prefix("oid:") else {
            return Err(SqlError::InvalidSql(format!(
                "invalid user type OID reservation key {}",
                record.id
            )));
        };
        let key_oid = key_oid.parse::<i64>().map_err(|_| {
            SqlError::InvalidSql(format!(
                "invalid user type OID reservation key {}",
                record.id
            ))
        })?;
        let reservation =
            serde_json::from_value::<UserTypeOidReservation>(record.metadata.clone())?;
        if reservation.version > USER_TYPE_OID_ALLOCATOR_VERSION || reservation.oid != key_oid {
            return Err(SqlError::InvalidSql(format!(
                "invalid user type OID reservation metadata for {}",
                record.id
            )));
        }
        occupied.insert(key_oid);
    }
    for user_type in list_user_types(db)? {
        occupied.insert(user_type.oid);
        occupied.insert(user_type.array_oid);
        match user_type.kind {
            UserTypeKind::Enum { labels } => {
                occupied.extend(labels.into_iter().map(|label| label.oid));
            }
            UserTypeKind::Composite { relation_oid, .. } => {
                occupied.insert(relation_oid);
            }
            _ => {}
        }
    }
    for schema in relation_schemas(db)? {
        occupied.insert(schema.row_type_oid());
        occupied.insert(schema.row_array_type_oid());
    }
    Ok(occupied)
}

pub(crate) fn save_extension_if_missing(
    db: &mut BicDb,
    extension: ExtensionSchema,
    if_not_exists: bool,
) -> Result<()> {
    if extension.name.eq_ignore_ascii_case("plpgsql") {
        return if if_not_exists {
            Ok(())
        } else {
            Err(SqlError::InvalidSql(
                "extension \"plpgsql\" already exists".to_string(),
            ))
        };
    }
    ensure_extension_collection(db)?;
    match db.get(EXTENSION_COLLECTION, &extension.name)? {
        Some(_) if if_not_exists => Ok(()),
        Some(_) => Err(SqlError::InvalidSql(format!(
            "extension \"{}\" already exists",
            extension.name
        ))),
        None => {
            db.insert(
                EXTENSION_COLLECTION,
                Record::new(&extension.name).with_metadata(serde_json::to_value(extension)?),
            )?;
            Ok(())
        }
    }
}

pub(crate) fn delete_schema(db: &mut BicDb, table: &str) -> Result<()> {
    let result = if db.has_collection(SCHEMA_COLLECTION) {
        crate::session::partition_admission::publish_schema_change(db, table.to_string(), None)
    } else {
        Ok(())
    };
    if result.is_ok() {
        sql_schema_list_cache_invalidate(db);
        sql_schema_cache_set(db, table, None);
    }
    result
}

pub(crate) fn default_role_schema(name: &str) -> RoleSchema {
    RoleSchema {
        name: normalize_role_name(name),
        superuser: false,
        inherit: true,
        create_role: false,
        create_db: false,
        can_login: false,
        replication: false,
        bypass_rls: false,
        connection_limit: -1,
        password_set: false,
        valid_until: None,
        settings: BTreeMap::new(),
        database_settings: BTreeMap::new(),
        global_settings: BTreeMap::new(),
    }
}

pub(crate) fn current_role_schema() -> RoleSchema {
    RoleSchema {
        name: current_role_name(),
        can_login: true,
        ..default_role_schema("bicdb")
    }
}

pub(crate) fn create_role_record(
    db: &mut BicDb,
    role: RoleSchema,
    if_not_exists: bool,
) -> Result<()> {
    if role_exists(db, &role.name)? {
        if if_not_exists {
            return Ok(());
        }
        return Err(SqlError::DuplicateRole { name: role.name });
    }
    save_role_record(db, role)
}

pub(crate) fn stored_role_record(role: RoleSchema) -> Result<Record> {
    Ok(Record::new(&role.name).with_metadata(serde_json::to_value(role)?))
}

pub(crate) fn save_role_record(db: &mut BicDb, role: RoleSchema) -> Result<()> {
    ensure_role_collection(db)?;
    db.insert(ROLE_COLLECTION, stored_role_record(role)?)?;
    Ok(())
}

/// PostgreSQL's predefined roles (pg_authid.dat). They always exist, cannot
/// log in and hold nothing by themselves; granting one confers exactly what
/// PostgreSQL's privilege checks give its members (see
/// `predefined_role_grants_table_privilege`). A role BicDB attaches no
/// behaviour to grants nothing, which never exceeds PostgreSQL's access.
pub(crate) const PREDEFINED_ROLES: &[&str] = &[
    "pg_checkpoint",
    "pg_create_subscription",
    "pg_database_owner",
    "pg_execute_server_program",
    "pg_maintain",
    "pg_monitor",
    "pg_read_all_data",
    "pg_read_all_settings",
    "pg_read_all_stats",
    "pg_read_server_files",
    "pg_signal_autovacuum_worker",
    "pg_signal_backend",
    "pg_stat_scan_tables",
    "pg_use_reserved_connections",
    "pg_write_all_data",
    "pg_write_server_files",
];

pub(crate) fn is_predefined_role(name: &str) -> bool {
    PREDEFINED_ROLES.contains(&normalize_role_name(name).as_str())
}

/// Whether `name` is a PostgreSQL predefined role (`pg_read_all_data`, ...).
/// They cannot log in, so a connection naming one must be refused.
pub fn is_postgres_predefined_role(name: &str) -> bool {
    is_predefined_role(name)
}

/// PostgreSQL reserves the `pg_` prefix for predefined roles (42939).
pub(crate) fn ensure_unreserved_role_name(name: &str) -> Result<()> {
    if normalize_role_name(name).starts_with("pg_") {
        return Err(SqlError::RaisedException {
            sqlstate: "42939".into(),
            message: format!("role name \"{name}\" is reserved"),
            detail: Some("Role names starting with \"pg_\" are reserved.".into()),
        });
    }
    Ok(())
}

/// Table privileges PostgreSQL's pg_class_aclmask adds for predefined-role
/// members: SELECT for pg_read_all_data, INSERT/UPDATE/DELETE for
/// pg_write_all_data, MAINTAIN for pg_maintain. Nothing else (no TRUNCATE,
/// REFERENCES or TRIGGER, no row-security bypass).
pub(crate) fn predefined_role_grants_table_privilege(
    inherited: &BTreeSet<String>,
    privilege: &str,
) -> bool {
    match privilege.to_ascii_uppercase().as_str() {
        "SELECT" => inherited.contains("pg_read_all_data"),
        "INSERT" | "UPDATE" | "DELETE" => inherited.contains("pg_write_all_data"),
        "MAINTAIN" => inherited.contains("pg_maintain"),
        _ => false,
    }
}

pub(crate) fn role_exists(db: &BicDb, name: &str) -> Result<bool> {
    let name = normalize_role_name(name);
    if name == current_role_name() || is_predefined_role(&name) {
        return Ok(true);
    }
    match db.get(ROLE_COLLECTION, &name) {
        Ok(Some(_)) => Ok(true),
        Ok(None) | Err(BicDbError::CollectionNotFound(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn session_catalog_records(
    db: &BicDb,
    tx: Option<&Transaction>,
    name: &str,
) -> Result<Vec<Record>> {
    let records = match tx {
        Some(tx) => tx.scan_collection(name),
        None => db.scan_collection(name),
    };
    match records {
        Ok(records) => Ok(records),
        Err(BicDbError::CollectionNotFound(_)) => Ok(Vec::new()),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn list_roles(db: &BicDb) -> Result<Vec<RoleSchema>> {
    list_catalog_roles(db, None)
}

pub(crate) fn list_catalog_roles(db: &BicDb, tx: Option<&Transaction>) -> Result<Vec<RoleSchema>> {
    check_sql_catalog_read(db, ROLE_COLLECTION, None)?;
    let mut roles = vec![current_role_schema()];
    let records = session_catalog_records(db, tx, ROLE_COLLECTION)?;
    for record in records {
        let role = serde_json::from_value::<RoleSchema>(record.metadata)?;
        if let Some(existing) = roles
            .iter_mut()
            .find(|candidate| candidate.name.eq_ignore_ascii_case(&role.name))
        {
            existing.settings = role.settings;
            existing.database_settings = role.database_settings;
            existing.global_settings = role.global_settings;
        } else {
            roles.push(role);
        }
    }
    for name in PREDEFINED_ROLES {
        if !roles.iter().any(|candidate| candidate.name == *name) {
            roles.push(default_role_schema(name));
        }
    }
    roles.sort_by(|left, right| left.name.cmp(&right.name));
    Ok(roles)
}

pub(crate) fn ensure_known_role(roles: &[RoleSchema], name: &str) -> Result<()> {
    if roles
        .iter()
        .any(|role| role.name.eq_ignore_ascii_case(name))
    {
        return Ok(());
    }
    Err(SqlError::UndefinedRole {
        name: name.to_string(),
    })
}

pub(crate) fn save_role_membership(db: &mut BicDb, membership: &RoleMembership) -> Result<()> {
    ensure_role_membership_collection(db)?;
    db.insert(
        ROLE_MEMBERSHIP_COLLECTION,
        Record::new(role_membership_key(&membership.role, &membership.member))
            .with_metadata(serde_json::to_value(membership)?),
    )?;
    Ok(())
}

pub(crate) fn delete_role_membership(db: &mut BicDb, role: &str, member: &str) -> Result<()> {
    match db.delete(
        ROLE_MEMBERSHIP_COLLECTION,
        &role_membership_key(role, member),
    ) {
        Ok(_) | Err(BicDbError::CollectionNotFound(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn list_role_memberships(db: &BicDb) -> Result<Vec<RoleMembership>> {
    let records = match db.scan_collection(ROLE_MEMBERSHIP_COLLECTION) {
        Ok(records) => records,
        Err(BicDbError::CollectionNotFound(_)) => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    records
        .into_iter()
        .map(|record| serde_json::from_value::<RoleMembership>(record.metadata).map_err(Into::into))
        .collect()
}

/// Copies PostgreSQL's cluster-wide role catalog into a newly-created database.
/// Object ACLs remain database-local; only roles and role memberships are shared.
pub fn copy_cluster_role_catalog(source: &BicDb, target: &mut BicDb) -> Result<()> {
    ensure_role_collection(target)?;
    ensure_role_membership_collection(target)?;
    for role in list_roles(source)? {
        // Predefined roles exist in every database without a stored record.
        if role.name == current_role_name() {
            if !role.settings.is_empty()
                || !role.database_settings.is_empty()
                || !role.global_settings.is_empty()
            {
                save_role_record(target, role)?;
            } else {
                delete_role_record(target, &role.name)?;
            }
        } else if !is_predefined_role(&role.name) {
            if role_exists(target, &role.name)? {
                delete_role_record(target, &role.name)?;
            }
            create_role_record(target, role, false)?;
        }
    }
    for membership in list_role_memberships(target)? {
        delete_role_membership(target, &membership.role, &membership.member)?;
    }
    for membership in list_role_memberships(source)? {
        save_role_membership(target, &membership)?;
    }
    Ok(())
}

pub(crate) fn role_membership_key(role: &str, member: &str) -> String {
    format!(
        "{}:{}",
        normalize_role_name(role),
        normalize_role_name(member)
    )
}

pub(crate) fn save_privilege(db: &mut BicDb, grant: &PrivilegeGrant) -> Result<()> {
    ensure_privilege_collection(db)?;
    db.insert(
        PRIVILEGE_COLLECTION,
        Record::new(privilege_key(grant)).with_metadata(serde_json::to_value(grant)?),
    )?;
    Ok(())
}

pub(crate) fn delete_privilege(db: &mut BicDb, grant: &PrivilegeGrant) -> Result<()> {
    match db.delete(PRIVILEGE_COLLECTION, &privilege_key(grant)) {
        Ok(_) | Err(BicDbError::CollectionNotFound(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn list_privileges(db: &BicDb) -> Result<Vec<PrivilegeGrant>> {
    check_sql_catalog_read(db, PRIVILEGE_COLLECTION, None)?;
    let records = match db.scan_collection(PRIVILEGE_COLLECTION) {
        Ok(records) => records,
        Err(BicDbError::CollectionNotFound(_)) => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    records
        .into_iter()
        .map(|record| serde_json::from_value::<PrivilegeGrant>(record.metadata).map_err(Into::into))
        // Revoked-default markers are not grants; see `revoked_default_marker`.
        .filter(|grant| {
            grant.as_ref().map_or(true, |grant| {
                !grant.privilege.starts_with(REVOKED_DEFAULT_PREFIX)
            })
        })
        .collect()
}

pub(crate) fn privilege_exists(db: &BicDb, grant: &PrivilegeGrant) -> Result<bool> {
    match db.get(PRIVILEGE_COLLECTION, &privilege_key(grant)) {
        Ok(record) => Ok(record.is_some()),
        Err(BicDbError::CollectionNotFound(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

/// Privilege-name prefix of a revoked-default marker row.
const REVOKED_DEFAULT_PREFIX: &str = "revoked_default:";

/// Privileges PUBLIC holds without any stored grant, for compatibility with
/// every BicDB database created before CREATE was enforced (and with
/// PostgreSQL <= 14): CREATE on the `public` schema, and CREATE on a database
/// (which is what lets anyone run `CREATE SCHEMA`). PostgreSQL 15+ grants
/// neither by default; BicDB keeps them so upgrades do not break existing
/// applications, and an explicit `REVOKE ... FROM PUBLIC` records a marker
/// that takes the default away.
pub(crate) fn is_implicit_public_privilege(
    object_type: PrivilegeObjectType,
    object_name: &str,
    privilege: &str,
) -> bool {
    match object_type {
        PrivilegeObjectType::Schema => {
            (object_name.eq_ignore_ascii_case("public") && privilege.eq_ignore_ascii_case("CREATE"))
                || (matches!(object_name, "public" | "pg_catalog" | "information_schema")
                    && privilege.eq_ignore_ascii_case("USAGE"))
        }
        PrivilegeObjectType::Database => privilege.eq_ignore_ascii_case("CREATE"),
        _ => false,
    }
}

/// The durable "PUBLIC's implicit privilege was revoked" record. It lives in
/// the privilege catalog so that it shares the catalog's transactional undo,
/// and is filtered out of `list_privileges` because it is not a grant.
pub(crate) fn revoked_default_marker(
    object_type: PrivilegeObjectType,
    object_name: &str,
    privilege: &str,
) -> PrivilegeGrant {
    PrivilegeGrant {
        column: None,
        object_type,
        object_name: object_name.to_string(),
        grantee: "public".to_string(),
        privilege: format!("{REVOKED_DEFAULT_PREFIX}{}", privilege.to_ascii_uppercase()),
    }
}

fn public_holds_implicit_privilege(
    db: &BicDb,
    object_type: PrivilegeObjectType,
    object_name: &str,
    privilege: &str,
) -> Result<bool> {
    Ok(
        is_implicit_public_privilege(object_type, object_name, privilege)
            && !privilege_exists(
                db,
                &revoked_default_marker(object_type, object_name, privilege),
            )?,
    )
}

fn closure_holds_grant(
    db: &BicDb,
    closure: &BTreeSet<String>,
    object_type: PrivilegeObjectType,
    object_name: &str,
    privilege: &str,
) -> Result<bool> {
    if public_holds_implicit_privilege(db, object_type, object_name, privilege)? {
        return Ok(true);
    }
    Ok(list_privileges(db)?.into_iter().any(|grant| {
        grant.object_type == object_type
            && grant.column.is_none()
            && grant.object_name.eq_ignore_ascii_case(object_name)
            && grant.privilege.eq_ignore_ascii_case(privilege)
            && (grant.grantee.eq_ignore_ascii_case("public")
                || closure.contains(&normalize_role_name(&grant.grantee)))
    }))
}

pub(crate) fn role_can_use_schema(db: &BicDb, role: &str, schema: &str) -> Result<bool> {
    let role = normalize_role_name(role);
    if role_is_superuser(db, &role)? {
        return Ok(true);
    }
    let closure = role_privilege_closure(db, &role)?;
    if load_namespace(db, schema)?
        .is_some_and(|namespace| closure.contains(&normalize_role_name(&namespace.owner)))
    {
        return Ok(true);
    }
    closure_holds_grant(db, &closure, PrivilegeObjectType::Schema, schema, "USAGE")
}

fn role_is_superuser(db: &BicDb, role: &str) -> Result<bool> {
    Ok(role == BOOTSTRAP_ROLE_NAME
        || role_schema_shared(db, role)?.is_some_and(|role| role.superuser))
}

fn database_owner(db: &BicDb, database: &str) -> Result<String> {
    Ok(list_databases(db)?
        .into_iter()
        .find(|candidate| candidate.name.eq_ignore_ascii_case(database))
        .map(|candidate| candidate.owner)
        .unwrap_or_else(|| BOOTSTRAP_ROLE_NAME.to_string()))
}

/// CREATE on a database: what `CREATE SCHEMA` requires.
pub(crate) fn role_can_create_in_database(db: &BicDb, role: &str, database: &str) -> Result<bool> {
    let role = normalize_role_name(role);
    if role_is_superuser(db, &role)? {
        return Ok(true);
    }
    let closure = role_privilege_closure(db, &role)?;
    if closure.contains(&normalize_role_name(&database_owner(db, database)?)) {
        return Ok(true);
    }
    closure_holds_grant(
        db,
        &closure,
        PrivilegeObjectType::Database,
        &database.to_ascii_lowercase(),
        "CREATE",
    )
}

/// CREATE on a schema: what creating any object inside it requires.
///
/// Granted to superusers, holders of the schema's owner role, explicit
/// grantees (directly, through membership, or via PUBLIC), and PUBLIC's
/// implicit privilege on `public` unless it was revoked. As in PostgreSQL 15+
/// (where `public` belongs to `pg_database_owner`), the owner of `database`
/// may always create in `public`. `pg_catalog` and `information_schema` are
/// reserved for superusers. Returns `None` when the schema does not exist,
/// so the caller can apply the database-level CREATE that creating it needs.
pub(crate) fn role_can_create_in_schema(
    db: &BicDb,
    role: &str,
    schema: &str,
    database: Option<&str>,
) -> Result<Option<bool>> {
    let role = normalize_role_name(role);
    let schema = schema.to_string();
    if schema == "public" && load_namespace(db, &schema)?.is_none() {
        return Ok(None);
    }
    if role_is_superuser(db, &role)? {
        return Ok(Some(true));
    }
    if matches!(schema.as_str(), "pg_catalog" | "information_schema") {
        return Ok(Some(false));
    }
    let owner = match load_namespace(db, &schema)? {
        Some(namespace) => namespace.owner,
        None => return Ok(None),
    };
    let closure = role_privilege_closure(db, &role)?;
    if closure.contains(&normalize_role_name(&owner)) {
        return Ok(Some(true));
    }
    if let (true, Some(database)) = (schema == "public", database) {
        if closure.contains(&normalize_role_name(&database_owner(db, database)?)) {
            return Ok(Some(true));
        }
    }
    closure_holds_grant(db, &closure, PrivilegeObjectType::Schema, &schema, "CREATE").map(Some)
}

pub(crate) fn privilege_key(grant: &PrivilegeGrant) -> String {
    let key = format!(
        "{}:{}:{}:{}",
        privilege_object_type_name(grant.object_type),
        grant.object_name,
        grant.grantee,
        grant.privilege
    );
    match &grant.column {
        Some(column) => format!(
            "{key}:column:{}",
            serde_json::to_string(column).expect("string JSON")
        ),
        None => key,
    }
}

pub(crate) fn save_default_privilege(db: &mut BicDb, grant: &DefaultPrivilegeGrant) -> Result<()> {
    ensure_default_privilege_collection(db)?;
    db.insert(
        DEFAULT_PRIVILEGE_COLLECTION,
        Record::new(default_privilege_key(grant)).with_metadata(serde_json::to_value(grant)?),
    )?;
    Ok(())
}

pub(crate) fn delete_default_privilege(
    db: &mut BicDb,
    grant: &DefaultPrivilegeGrant,
) -> Result<()> {
    match db.delete(DEFAULT_PRIVILEGE_COLLECTION, &default_privilege_key(grant)) {
        Ok(_) | Err(BicDbError::CollectionNotFound(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn list_default_privileges(db: &BicDb) -> Result<Vec<DefaultPrivilegeGrant>> {
    let records = match db.scan_collection(DEFAULT_PRIVILEGE_COLLECTION) {
        Ok(records) => records,
        Err(BicDbError::CollectionNotFound(_)) => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    records
        .into_iter()
        .map(|record| {
            serde_json::from_value::<DefaultPrivilegeGrant>(record.metadata).map_err(Into::into)
        })
        .collect()
}

pub(crate) fn default_privilege_key(grant: &DefaultPrivilegeGrant) -> String {
    format!(
        "{}:{}:{}:{}:{}",
        grant.grantor,
        grant.schema_name,
        privilege_object_type_name(grant.object_type),
        grant.grantee,
        grant.privilege
    )
}

pub(crate) fn privilege_object_type_name(object_type: PrivilegeObjectType) -> &'static str {
    match object_type {
        PrivilegeObjectType::Database => "database",
        PrivilegeObjectType::Schema => "schema",
        PrivilegeObjectType::Table => "table",
        PrivilegeObjectType::Function => "function",
        PrivilegeObjectType::Sequence => "sequence",
        PrivilegeObjectType::Type => "type",
    }
}

pub(crate) fn normalize_role_name(name: &str) -> String {
    name.trim_matches('"').to_ascii_lowercase()
}

pub(crate) const BOOTSTRAP_ROLE_NAME: &str = "bicdb";

// Reserved session GUC keys mirroring PostgreSQL's identity GUCs.
pub(crate) const SESSION_AUTHORIZATION_GUC: &str = "session_authorization";
pub(crate) const CURRENT_ROLE_GUC: &str = "role";
// Connect-time identity recorded by the pgwire server; SET SESSION
// AUTHORIZATION permission checks and RESET restore against this value.
pub(crate) const INITIAL_SESSION_AUTHORIZATION_GUC: &str = "bicdb.initial_session_authorization";
// Internal channel for definer-view semantics: RLS bypass/policy-selection
// decisions are made as this role while expressions still evaluate with the
// session's identity, matching PostgreSQL's checkAsUser behavior. Reserved;
// not settable from SQL.
pub(crate) const SESSION_CLIENT_ADDRESS_GUC: &str = "bicdb.connection_client_address";
pub(crate) const SESSION_CLIENT_HOST_GUC: &str = "bicdb.connection_client_host";
pub(crate) const RLS_CHECK_AS_GUC: &str = "bicdb.rls_check_as";

pub(crate) fn rls_check_user_from_gucs(gucs: &HashMap<String, String>) -> String {
    gucs.get(RLS_CHECK_AS_GUC)
        .map(|user| normalize_role_name(user))
        .filter(|user| !user.is_empty())
        .unwrap_or_else(|| current_user_from_gucs(gucs))
}

/// Whether the session's EFFECTIVE SQL role is a superuser.
///
/// Used to build `BrokerCaller::Sql`. This is an authorization fact about a
/// known identity — deliberately not a proxy for "where did this call come
/// from", which the broker now receives explicitly.
pub(crate) fn session_role_is_superuser(
    db: &BicDb,
    session_gucs: &HashMap<String, String>,
) -> bool {
    let role = current_user_from_gucs(session_gucs);
    role == BOOTSTRAP_ROLE_NAME
        || role_schema_shared(db, &role)
            .ok()
            .flatten()
            .is_some_and(|role| role.superuser)
}

pub(crate) fn current_role_name() -> String {
    BOOTSTRAP_ROLE_NAME.to_string()
}

pub(crate) fn session_user_from_gucs(gucs: &HashMap<String, String>) -> String {
    gucs.get(SESSION_AUTHORIZATION_GUC)
        .map(|user| normalize_role_name(user))
        .filter(|user| !user.is_empty())
        .unwrap_or_else(current_role_name)
}

pub(crate) fn current_user_from_gucs(gucs: &HashMap<String, String>) -> String {
    gucs.get(CURRENT_ROLE_GUC)
        .map(|role| normalize_role_name(role))
        .filter(|role| !role.is_empty() && role != "none")
        .unwrap_or_else(|| session_user_from_gucs(gucs))
}

pub(crate) fn initial_session_user_from_gucs(gucs: &HashMap<String, String>) -> String {
    gucs.get(INITIAL_SESSION_AUTHORIZATION_GUC)
        .map(|user| normalize_role_name(user))
        .filter(|user| !user.is_empty())
        .unwrap_or_else(|| session_user_from_gucs(gucs))
}

thread_local! {
    // role name -> parsed role, validated by the role catalog generation.
    static ROLE_SCHEMA_MEMO: std::cell::RefCell<rustc_hash::FxHashMap<(u64, String), (u64, Option<std::sync::Arc<RoleSchema>>)>> =
        std::cell::RefCell::new(rustc_hash::FxHashMap::default());
    // (role, routine) -> EXECUTE decision, validated by every catalog it
    // derives from: roles, routines (ownership), privileges, memberships.
    static ROUTINE_EXECUTE_MEMO: std::cell::RefCell<rustc_hash::FxHashMap<(u64, String, String), ([u64; 4], bool)>> =
        std::cell::RefCell::new(rustc_hash::FxHashMap::default());
}

const AUTHZ_MEMO_MAX_ENTRIES: usize = 4096;

/// The parsed role record, shared. `load_role_schema` ran a catalog point
/// read plus a JSON deserialization on every privilege check — and the
/// routine EXECUTE gate runs one per stored-function call, so a TPC-C NEWORD
/// (about twenty DBMS_RANDOM calls) parsed the caller's role twenty times.
pub(crate) fn role_schema_shared(
    db: &BicDb,
    name: &str,
) -> Result<Option<std::sync::Arc<RoleSchema>>> {
    check_sql_catalog_read(db, ROLE_COLLECTION, None)?;
    let name = normalize_role_name(name);
    if is_predefined_role(&name) {
        return Ok(Some(std::sync::Arc::new(default_role_schema(&name))));
    }
    let generation = db.collection_generation(ROLE_COLLECTION);
    let key = (db.instance_id(), name);
    let hit = ROLE_SCHEMA_MEMO.with(|memo| {
        memo.borrow()
            .get(&key)
            .filter(|(cached, _)| *cached == generation)
            .map(|(_, role)| role.clone())
    });
    if let Some(hit) = hit {
        return Ok(hit);
    }
    let stored = match db.get(ROLE_COLLECTION, &key.1) {
        Ok(Some(record)) => Some(serde_json::from_value::<RoleSchema>(
            record.metadata.clone(),
        )?),
        Ok(None) | Err(BicDbError::CollectionNotFound(_)) => None,
        Err(error) => return Err(error.into()),
    };
    let loaded = if key.1 == current_role_name() {
        let mut role = current_role_schema();
        if let Some(stored) = stored {
            role.settings = stored.settings;
            role.database_settings = stored.database_settings;
            role.global_settings = stored.global_settings;
        }
        Some(std::sync::Arc::new(role))
    } else {
        stored.map(std::sync::Arc::new)
    };
    ROLE_SCHEMA_MEMO.with(|memo| {
        let mut memo = memo.borrow_mut();
        if memo.len() >= AUTHZ_MEMO_MAX_ENTRIES {
            memo.clear();
        }
        memo.insert(key, (generation, loaded.clone()));
    });
    Ok(loaded)
}

pub(crate) fn load_role_schema_in_transaction(
    tx: &Transaction,
    name: &str,
) -> Result<Option<RoleSchema>> {
    let name = normalize_role_name(name);
    if is_predefined_role(&name) {
        return Ok(Some(default_role_schema(&name)));
    }
    let stored = match tx.get(ROLE_COLLECTION, &name) {
        Ok(Some(record)) => Some(serde_json::from_value::<RoleSchema>(
            record.metadata.clone(),
        )?),
        Ok(None) | Err(BicDbError::CollectionNotFound(_)) => None,
        Err(error) => return Err(error.into()),
    };
    if name == current_role_name() {
        let mut role = current_role_schema();
        if let Some(stored) = stored {
            role.settings = stored.settings;
            role.database_settings = stored.database_settings;
            role.global_settings = stored.global_settings;
        }
        return Ok(Some(role));
    }
    Ok(stored)
}

pub(crate) fn load_role_schema(db: &BicDb, name: &str) -> Result<Option<RoleSchema>> {
    Ok(role_schema_shared(db, name)?.map(|role| (*role).clone()))
}

// The set of roles whose privileges `user` holds through membership,
// including `user` itself. Each edge's INHERIT option controls expansion;
// legacy membership metadata falls back to the member role's attribute.
pub(crate) fn role_privilege_closure(db: &BicDb, user: &str) -> Result<BTreeSet<String>> {
    let user = normalize_role_name(user);
    let mut closure = BTreeSet::new();
    closure.insert(user.clone());
    let memberships = list_role_memberships(db)?;
    if memberships.is_empty() {
        return Ok(closure);
    }
    let mut pending = vec![user];
    while let Some(member) = pending.pop() {
        let inherits = load_role_schema(db, &member)?.is_none_or(|role| role.inherit);
        for membership in &memberships {
            if membership.inherit_option.unwrap_or(inherits)
                && normalize_role_name(&membership.member) == member
            {
                let role = normalize_role_name(&membership.role);
                if closure.insert(role.clone()) {
                    pending.push(role);
                }
            }
        }
    }
    // pg_monitor is a member of these predefined roles in PostgreSQL.
    if closure.contains("pg_monitor") {
        for implied in [
            "pg_read_all_settings",
            "pg_read_all_stats",
            "pg_stat_scan_tables",
        ] {
            closure.insert(implied.to_string());
        }
    }
    Ok(closure)
}

// Roles `user` could SET ROLE to: every edge on the path must allow SET,
// independently of INHERIT.
pub(crate) fn settable_role_closure(db: &BicDb, user: &str) -> Result<BTreeSet<String>> {
    membership_closure(db, user, true)
}

fn membership_closure(db: &BicDb, user: &str, require_set: bool) -> Result<BTreeSet<String>> {
    let user = normalize_role_name(user);
    let mut closure = BTreeSet::new();
    closure.insert(user.clone());
    let memberships = list_role_memberships(db)?;
    let mut pending = vec![user];
    while let Some(member) = pending.pop() {
        for membership in &memberships {
            if (!require_set || membership.set_option)
                && normalize_role_name(&membership.member) == member
            {
                let role = normalize_role_name(&membership.role);
                if closure.insert(role.clone()) {
                    pending.push(role);
                }
            }
        }
    }
    Ok(closure)
}

pub(crate) fn privilege_names(
    privileges: &Privileges,
    objects: &GrantObjects,
) -> Result<Vec<String>> {
    let names = match privileges {
        Privileges::All { .. } => match objects {
            GrantObjects::Databases(_) => vec!["CONNECT", "CREATE", "TEMPORARY"],
            GrantObjects::Schemas(_) => vec!["CREATE", "USAGE"],
            GrantObjects::Tables(_) | GrantObjects::AllTablesInSchema { .. } => vec![
                "DELETE",
                "INSERT",
                "MAINTAIN",
                "REFERENCES",
                "SELECT",
                "TRIGGER",
                "TRUNCATE",
                "UPDATE",
            ],
            GrantObjects::Sequences(_) | GrantObjects::AllSequencesInSchema { .. } => {
                vec!["SELECT", "UPDATE", "USAGE"]
            }
            GrantObjects::Function { .. } | GrantObjects::AllFunctionsInSchema { .. } => {
                vec!["EXECUTE"]
            }
            other => {
                return Err(SqlError::Unsupported(format!(
                    "privileges on {other} are not supported"
                )));
            }
        },
        Privileges::Actions(actions) => actions
            .iter()
            .map(privilege_action_name)
            .collect::<Result<Vec<_>>>()?,
    };
    Ok(names.into_iter().map(str::to_string).collect())
}

pub(crate) fn privilege_action_name(action: &Action) -> Result<&'static str> {
    match action {
        Action::Connect => Ok("CONNECT"),
        Action::Create { obj_type: None } => Ok("CREATE"),
        Action::Delete => Ok("DELETE"),
        Action::Insert { columns: None } => Ok("INSERT"),
        Action::References { columns: None } => Ok("REFERENCES"),
        Action::Select { columns: None } => Ok("SELECT"),
        Action::Trigger => Ok("TRIGGER"),
        Action::Truncate => Ok("TRUNCATE"),
        Action::Update { columns: None } => Ok("UPDATE"),
        Action::Usage => Ok("USAGE"),
        Action::Temporary => Ok("TEMPORARY"),
        Action::Execute { obj_type: None } | Action::Exec { obj_type: None } => Ok("EXECUTE"),
        Action::Insert { columns: Some(_) }
        | Action::References { columns: Some(_) }
        | Action::Select { columns: Some(_) }
        | Action::Update { columns: Some(_) } => Err(SqlError::Unsupported(
            "column-level privileges are not supported".to_string(),
        )),
        other => Err(SqlError::Unsupported(format!(
            "privilege {other} is not supported"
        ))),
    }
}

pub(crate) fn grant_targets(
    db: &BicDb,
    objects: &GrantObjects,
) -> Result<Vec<(PrivilegeObjectType, String)>> {
    match objects {
        GrantObjects::Databases(databases) => databases
            .iter()
            .map(|database| {
                let name = normalize_object_name(&object_name(database)?);
                if !list_databases(db)?
                    .into_iter()
                    .any(|candidate| candidate.name.eq_ignore_ascii_case(&name))
                {
                    return Err(SqlError::InvalidSql(format!(
                        "database `{name}` does not exist"
                    )));
                }
                Ok((PrivilegeObjectType::Database, name))
            })
            .collect(),
        GrantObjects::Schemas(schemas) => schemas
            .iter()
            .map(|schema| {
                let name = schema_name(schema)?;
                if !is_known_schema(db, &name)? && load_namespace(db, &name)?.is_none() {
                    return Err(SqlError::InvalidCollection(name));
                }
                Ok((PrivilegeObjectType::Schema, name))
            })
            .collect(),
        GrantObjects::Tables(tables) => tables
            .iter()
            .filter_map(|table| {
                let name = match relation_name(table) {
                    Ok(name) => name,
                    Err(error) => return Some(Err(error)),
                };
                if oracle::storage_catalog::is_relation(&name) {
                    return Some(Ok((PrivilegeObjectType::Table, name)));
                }
                if !relation_exists(db, &name) {
                    // System catalog views are readable by every role, as in
                    // PostgreSQL where they are granted to PUBLIC; a grant on
                    // one changes nothing and must not fail a migration.
                    if is_virtual_table(&name) {
                        return None;
                    }
                    return Some(Err(SqlError::InvalidCollection(name)));
                }
                Some(Ok((
                    PrivilegeObjectType::Table,
                    resolve_session_relation_name_if_exists(db, &name),
                )))
            })
            .collect(),
        GrantObjects::AllTablesInSchema { schemas } => {
            for schema in schemas {
                let name = schema_name(schema)?;
                if !name.eq_ignore_ascii_case("public") {
                    return Err(SqlError::InvalidCollection(name));
                }
            }
            Ok(catalog_table_names(db)
                .into_iter()
                .map(|table| (PrivilegeObjectType::Table, table))
                .collect())
        }
        GrantObjects::Sequences(sequences) => sequences
            .iter()
            .map(|sequence| {
                let name = relation_name(sequence)?;
                if load_sequence(db, &name)?.is_none() {
                    return Err(SqlError::InvalidSql(format!(
                        "relation \"{name}\" does not exist"
                    )));
                }
                Ok((PrivilegeObjectType::Sequence, name))
            })
            .collect(),
        GrantObjects::AllSequencesInSchema { schemas } => {
            for schema in schemas {
                let name = schema_name(schema)?;
                if !name.eq_ignore_ascii_case("public") {
                    return Err(SqlError::InvalidCollection(name));
                }
            }
            Ok(list_sequences(db)?
                .into_iter()
                .map(|sequence| (PrivilegeObjectType::Sequence, sequence.name))
                .collect())
        }
        // Overload argument types are accepted but not used for resolution:
        // routines are keyed by bare name (see `routine_key`), so BicDB has
        // no overloading to disambiguate. `relation_name` must not be used
        // here — it hashes non-public schemas into a scoped relation key.
        GrantObjects::Function { name, .. } => {
            let (_, name) = routine_schema_and_name(&object_name(name)?);
            if load_routine(db, RoutineKind::Function, &name)?.is_none() {
                return Err(SqlError::InvalidSql(format!(
                    "function \"{name}\" does not exist"
                )));
            }
            Ok(vec![(PrivilegeObjectType::Function, name)])
        }
        GrantObjects::AllFunctionsInSchema { schemas } => {
            let mut names = Vec::new();
            for schema in schemas {
                let schema = schema_name(schema)?;
                if !is_known_schema(db, &schema)? && load_namespace(db, &schema)?.is_none() {
                    return Err(SqlError::InvalidCollection(schema));
                }
                names.push(schema);
            }
            Ok(list_routines(db)?
                .iter()
                .filter(|routine| routine.kind == RoutineKind::Function)
                .filter(|routine| {
                    let schema = routine_schema_name(routine);
                    names.iter().any(|name| name.eq_ignore_ascii_case(schema))
                })
                .map(|routine| (PrivilegeObjectType::Function, routine.name.clone()))
                .collect())
        }
        other => Err(SqlError::Unsupported(format!(
            "privileges on {other} are not supported"
        ))),
    }
}

pub(crate) fn relation_exists(db: &BicDb, name: &str) -> bool {
    resolve_relation_name_memoized(db, name).is_some()
}

pub(crate) fn resolve_session_relation_name(db: &BicDb, name: &str) -> Result<String> {
    resolve_relation_name_memoized(db, name)
        .ok_or_else(|| SqlError::InvalidCollection(name.to_string()))
}

pub(crate) fn resolve_session_relation_name_if_exists(db: &BicDb, name: &str) -> String {
    resolve_relation_name_memoized(db, name).unwrap_or_else(|| name.to_string())
}

/// PostgreSQL identifier folding happens while extracting an AST ObjectName.
/// Relation lookup is exact so a quoted mixed-case name remains distinct from
/// its unquoted, lowercase spelling.
///
/// Cold lookups probe only the requested collection/view and its supported
/// public-name alias. Entries use schema/view generations, collection count and
/// exact collection presence; a document-API drop/create with an unchanged count
/// must also invalidate positive and negative name results.
pub(crate) struct RelationNameMemoEntry {
    pub(crate) schema_generation: u64,
    pub(crate) view_generation: u64,
    pub(crate) foreign_generation: u64,
    pub(crate) collection_count: usize,
    pub(crate) direct_collection_present: bool,
    pub(crate) legacy_collection_present: bool,
    pub(crate) resolved: Option<String>,
}

thread_local! {
    pub(crate) static RELATION_NAME_MEMO: RefCell<FxHashMap<(u64, String), RelationNameMemoEntry>> =
        RefCell::new(FxHashMap::default());
}

pub(crate) const RELATION_NAME_MEMO_CAP: usize = 1024;

fn exact_view_name_exists(db: &BicDb, name: &str) -> bool {
    let Ok(Some(record)) = db.get(VIEW_COLLECTION, name) else {
        return false;
    };
    serde_json::from_value::<ViewSchema>(record.metadata.clone())
        .is_ok_and(|view| view.name == name)
}

pub(crate) fn resolve_relation_name_memoized(db: &BicDb, name: &str) -> Option<String> {
    // Instance IDs distinguish databases even when an allocation address and
    // every catalog generation are reused after closing another database.
    let db_key = db.instance_id();
    let schema_generation = db.collection_generation(SCHEMA_COLLECTION);
    let view_generation = db.collection_generation(VIEW_COLLECTION);
    let foreign_generation = db.collection_generation(crate::foreign_data::FOREIGN_DATA_COLLECTION);
    let collection_count = db.collection_count();
    let direct_collection_present = db.has_collection(name);
    let legacy = legacy_public_relation_name(name);
    let legacy_collection_present = legacy
        .as_deref()
        .is_some_and(|name| db.has_collection(name));
    let key = (db_key, name.to_string());
    let hit = RELATION_NAME_MEMO.with(|memo| {
        memo.borrow().get(&key).and_then(|entry| {
            (entry.schema_generation == schema_generation
                && entry.view_generation == view_generation
                && entry.foreign_generation == foreign_generation
                && entry.collection_count == collection_count
                && entry.direct_collection_present == direct_collection_present
                && entry.legacy_collection_present == legacy_collection_present)
                .then(|| entry.resolved.clone())
        })
    });
    if let Some(resolved) = hit {
        return resolved;
    }
    // Cold lookups must not deserialize every unrelated view body. Use the
    // same exact storage identities and internal-name exclusions as the full
    // catalog, then the existing public-name compatibility fallback.
    let resolved = if (direct_collection_present && !is_internal_sql_collection(name))
        || graph_virtual_table_names().contains(&name)
    {
        Some(name.to_string())
    } else if exact_view_name_exists(db, name)
        || crate::foreign_data::foreign_table(db, None, name).is_ok_and(|table| table.is_some())
    {
        Some(name.to_string())
    } else {
        legacy.filter(|legacy| {
            (legacy_collection_present && !is_internal_sql_collection(legacy))
                || graph_virtual_table_names().contains(&legacy.as_str())
                || exact_view_name_exists(db, legacy)
        })
    };
    RELATION_NAME_MEMO.with(|memo| {
        let mut memo = memo.borrow_mut();
        if memo.len() >= RELATION_NAME_MEMO_CAP {
            memo.clear();
        }
        memo.insert(
            key,
            RelationNameMemoEntry {
                schema_generation,
                view_generation,
                foreign_generation,
                collection_count,
                direct_collection_present,
                legacy_collection_present,
                resolved: resolved.clone(),
            },
        );
    });
    resolved
}

pub(crate) fn is_known_schema(db: &BicDb, name: &str) -> Result<bool> {
    Ok(matches!(name, "pg_catalog" | "information_schema")
        || name == "public" && load_namespace(db, name)?.is_some())
}

pub(crate) fn schema_name(name: &ObjectName) -> Result<String> {
    object_name(name)
}

pub(crate) fn grantee_role_name(grantee: &Grantee) -> Result<String> {
    match grantee.grantee_type {
        GranteesType::None | GranteesType::Role | GranteesType::User => {}
        GranteesType::Public => return Ok("public".to_string()),
        _ => {
            return Err(SqlError::Unsupported(format!(
                "grantee type {:?} is not supported",
                grantee.grantee_type
            )));
        }
    }
    let Some(name) = grantee.name.as_ref() else {
        return Err(SqlError::InvalidSql("missing grantee name".to_string()));
    };
    match name {
        GranteeName::ObjectName(name) => Ok(normalize_role_name(&object_name(name)?)),
        GranteeName::UserHost { user, .. } => Ok(normalize_role_name(&user.value)),
    }
}

pub(crate) fn role_oid(name: &str) -> i64 {
    if name == current_role_name() {
        return 10;
    }
    let mut hash = 30_000_i64;
    for byte in name.bytes() {
        hash = (hash * 31 + i64::from(byte)) % 1_000_000;
    }
    hash
}

pub(crate) fn schema_acl_value(db: &BicDb, schema: &str) -> Result<SqlValue> {
    let privileges = list_privileges(db)?;
    schema_acl_value_from_privileges(&privileges, schema)
}

pub(crate) fn schema_acl_value_from_privileges(
    privileges: &[PrivilegeGrant],
    schema: &str,
) -> Result<SqlValue> {
    acl_value(
        privileges
            .iter()
            .filter(|grant| {
                grant.object_type == PrivilegeObjectType::Schema && grant.object_name == schema
            })
            .cloned()
            .collect(),
    )
}

pub(crate) fn table_acl_value(db: &BicDb, table: &str) -> Result<SqlValue> {
    let privileges = list_privileges(db)?;
    table_acl_value_from_privileges(&privileges, table)
}

pub(crate) fn table_acl_value_from_privileges(
    privileges: &[PrivilegeGrant],
    table: &str,
) -> Result<SqlValue> {
    acl_value(
        privileges
            .iter()
            .filter(|grant| {
                grant.object_type == PrivilegeObjectType::Table
                    && grant.column.is_none()
                    && grant.object_name == table
            })
            .cloned()
            .collect(),
    )
}

pub(crate) fn user_type_privilege_name(schema_name: &str, name: &str) -> String {
    format!("{schema_name}.{name}")
}

pub(crate) fn type_acl_value_from_privileges(
    privileges: &[PrivilegeGrant],
    user_type: &UserTypeSchema,
) -> Result<SqlValue> {
    if !user_type.acl_explicit {
        return Ok(SqlValue::Null);
    }
    let object_name = user_type_privilege_name(&user_type.schema_name, &user_type.name);
    let grants = privileges
        .iter()
        .filter(|grant| {
            grant.object_type == PrivilegeObjectType::Type && grant.object_name == object_name
        })
        .cloned()
        .collect::<Vec<_>>();
    acl_value_with_grantor(grants, &user_type.owner)
}

pub(crate) fn acl_value(grants: Vec<PrivilegeGrant>) -> Result<SqlValue> {
    acl_value_with_grantor(grants, &current_role_name())
}

fn acl_role_name(name: &str) -> String {
    // ACL items use their own role-name syntax and allow SQL keywords unquoted.
    if name
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        name.to_string()
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    }
}

pub(crate) fn acl_value_with_grantor(
    grants: Vec<PrivilegeGrant>,
    grantor: &str,
) -> Result<SqlValue> {
    if grants.is_empty() {
        return Ok(SqlValue::Null);
    }
    let mut by_grantee = BTreeMap::<String, BTreeSet<String>>::new();
    for grant in grants {
        by_grantee
            .entry(grant.grantee)
            .or_default()
            .insert(privilege_acl_code(&grant.privilege).to_string());
    }
    let privilege_order = "arwdDxtmXUCTc";
    let grantor = acl_role_name(grantor);
    let entries = by_grantee.into_iter().map(|(grantee, privileges)| {
        let mut privileges = privileges.into_iter().collect::<Vec<_>>();
        privileges.sort_by_key(|privilege| {
            privilege_order
                .find(privilege.as_str())
                .unwrap_or(privilege_order.len())
        });
        let grantee = if grantee.eq_ignore_ascii_case("public") {
            String::new()
        } else {
            acl_role_name(&grantee)
        };
        format!("{grantee}={}/{grantor}", privileges.concat())
    });
    Ok(crate::foreign_data::text_array_value(entries))
}

pub(crate) fn privilege_acl_code(privilege: &str) -> &str {
    match privilege.to_ascii_uppercase().as_str() {
        "INSERT" => "a",
        "SELECT" => "r",
        "UPDATE" => "w",
        "DELETE" => "d",
        "TRUNCATE" => "D",
        "REFERENCES" => "x",
        "TRIGGER" => "t",
        "EXECUTE" => "X",
        "USAGE" => "U",
        "CREATE" => "C",
        "TEMPORARY" => "T",
        "CONNECT" => "c",
        "MAINTAIN" => "m",
        _ => privilege,
    }
}

pub(crate) fn information_schema_role_table_grants(
    db: &BicDb,
) -> Result<Vec<BTreeMap<String, SqlValue>>> {
    // PostgreSQL expands a relation's default ACL even when no GRANT has
    // been stored. Provisioning routines use these owner rows to preserve
    // privileges while dropping and recreating dependent views.
    let mut owners = BTreeMap::new();
    for schema in list_schemas_shared(db)?.iter() {
        owners.insert(
            schema.name.clone(),
            schema.owner.clone().unwrap_or_else(current_role_name),
        );
    }
    for view in list_views_shared(db)?
        .iter()
        .filter(|view| !view.materialized)
    {
        owners.insert(
            view.name.clone(),
            view.owner.clone().unwrap_or_else(current_role_name),
        );
    }
    let mut grants = BTreeMap::new();
    for (relation, owner) in &owners {
        for privilege in [
            "INSERT",
            "SELECT",
            "UPDATE",
            "DELETE",
            "TRUNCATE",
            "REFERENCES",
            "TRIGGER",
        ] {
            grants.insert(
                (relation.clone(), owner.clone(), privilege.to_string()),
                (owner.clone(), true),
            );
        }
    }
    for grant in list_privileges(db)?
        .into_iter()
        .filter(|grant| grant.object_type == PrivilegeObjectType::Table && grant.column.is_none())
    {
        let Some(owner) = owners.get(&grant.object_name) else {
            continue;
        };
        let grantee = if grant.grantee.eq_ignore_ascii_case("public") {
            "PUBLIC".to_string()
        } else {
            grant.grantee
        };
        // An explicit grant to the owner must not duplicate its default ACL.
        grants
            .entry((grant.object_name, grantee, grant.privilege))
            .or_insert_with(|| (owner.clone(), false));
    }
    grants
        .into_iter()
        .map(|((relation, grantee, privilege), (grantor, grantable))| {
            let hierarchy = if privilege == "SELECT" { "YES" } else { "NO" };
            Ok(virtual_row([
                ("grantor", SqlValue::String(grantor)),
                ("grantee", SqlValue::String(grantee)),
                ("table_catalog", crate::search_path::current_catalog_value()),
                (
                    "table_schema",
                    SqlValue::String(relation_catalog_namespace(db, &relation)?),
                ),
                (
                    "table_name",
                    SqlValue::String(catalog_display_name(&relation)),
                ),
                ("privilege_type", SqlValue::String(privilege)),
                (
                    "is_grantable",
                    SqlValue::String(if grantable { "YES" } else { "NO" }.to_string()),
                ),
                ("with_hierarchy", SqlValue::String(hierarchy.to_string())),
            ]))
        })
        .collect()
}

pub(crate) fn has_schema_privilege(db: &BicDb, args: &[SqlValue]) -> Result<bool> {
    let (role, schema, privilege) = match args {
        [schema, privilege] => (
            Some(current_role_name()),
            sql_value_text(schema),
            sql_value_text(privilege),
        ),
        [role, schema, privilege] => (
            sql_value_text(role),
            sql_value_text(schema),
            sql_value_text(privilege),
        ),
        _ => {
            return Err(SqlError::InvalidSql(
                "has_schema_privilege expects schema/privilege or role/schema/privilege"
                    .to_string(),
            ));
        }
    };
    let Some(schema) = schema.map(|value| value.to_ascii_lowercase()) else {
        return Ok(false);
    };
    let Some(privilege) = privilege.map(|value| value.to_ascii_uppercase()) else {
        return Ok(false);
    };
    let role = role.unwrap_or_else(current_role_name);
    if role == current_role_name() && is_known_schema(db, &schema)? {
        return Ok(true);
    }
    if privilege == "CREATE" {
        return Ok(role_can_create_in_schema(db, &role, &schema, None)?.unwrap_or(false));
    }
    Ok(list_privileges(db)?.into_iter().any(|grant| {
        grant.object_type == PrivilegeObjectType::Schema
            && grant.grantee.eq_ignore_ascii_case(&role)
            && grant.object_name.eq_ignore_ascii_case(&schema)
            && grant.privilege.eq_ignore_ascii_case(&privilege)
    }))
}

pub(crate) fn has_table_privilege(db: &BicDb, args: &[SqlValue]) -> Result<bool> {
    has_table_privilege_as(db, args, &current_role_name())
}

/// `has_table_privilege`, whose two-argument form answers for `current_user`.
pub(crate) fn has_table_privilege_as(
    db: &BicDb,
    args: &[SqlValue],
    current_user: &str,
) -> Result<bool> {
    let (role, table, privilege) = match args {
        [table, privilege] => (
            Some(current_user.to_string()),
            table_name_from_value(db, table),
            sql_value_text(privilege),
        ),
        [role, table, privilege] => (
            role_name_from_value(db, role)?,
            table_name_from_value(db, table),
            sql_value_text(privilege),
        ),
        _ => {
            return Err(SqlError::InvalidSql(
                "has_table_privilege expects table/privilege or role/table/privilege".to_string(),
            ));
        }
    };
    let Some(table) = table else {
        return Ok(false);
    };
    let Some(privilege) = privilege else {
        return Ok(false);
    };
    let privileges = privilege
        .split(',')
        .map(str::trim)
        .filter(|privilege| !privilege.is_empty())
        .collect::<Vec<_>>();
    if privileges.is_empty() {
        return Ok(false);
    }
    let role = role.unwrap_or_else(current_role_name);
    if let Some(catalog) = system_catalog_relation(db, &table) {
        // System catalogs are not SQL relations here; answer as PostgreSQL's
        // default catalog ACLs do: a superuser holds every privilege, PUBLIC
        // may SELECT from all but the catalogs that hold secrets.
        let superuser = role == BOOTSTRAP_ROLE_NAME
            || load_role_schema(db, &role)?.is_some_and(|role| role.superuser);
        return Ok(privileges.iter().any(|privilege| {
            superuser
                || (privilege.eq_ignore_ascii_case("SELECT")
                    && !matches!(
                        catalog.as_str(),
                        "pg_catalog.pg_authid"
                            | "pg_catalog.pg_shadow"
                            | "pg_catalog.pg_statistic"
                            | "pg_catalog.pg_statistic_ext_data"
                            | "pg_catalog.pg_user_mapping"
                            | "pg_catalog.pg_largeobject"
                            | "pg_catalog.pg_subscription"
                    ))
        }));
    }
    for privilege in privileges {
        if role_has_table_privilege(db, &role, &table, privilege)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The qualified name of the system catalog relation `table` names (an
/// unqualified name resolves through the implicit leading `pg_catalog`), or
/// `None` for a user relation.
fn system_catalog_relation(db: &BicDb, table: &str) -> Option<String> {
    let lower = table.trim().to_ascii_lowercase();
    let qualified = if lower.contains('.') {
        lower
    } else {
        format!("pg_catalog.{lower}")
    };
    let catalog_schema =
        qualified.starts_with("pg_catalog.") || qualified.starts_with("information_schema.");
    (catalog_schema && is_virtual_table(&qualified) && !relation_exists(db, &qualified))
        .then_some(qualified)
}

/// A relation given by name or by OID (`class.oid`, `policy.polrelid`), as
/// PostgreSQL's has_*_privilege functions accept both.
fn table_name_from_value(db: &BicDb, value: &SqlValue) -> Option<String> {
    match value {
        SqlValue::Null => None,
        SqlValue::Int(oid) => table_oids(db)
            .iter()
            .find(|(_, table_oid)| **table_oid == *oid)
            .map(|(name, _)| name.clone()),
        other => {
            let text = sql_value_text(other)?;
            // An unqualified name resolves through the search_path (the
            // temporary schema first), as regclass input does.
            if let (Ok(parts), Some(path)) = (
                sql_identifier_parts(&text),
                crate::search_path::active_path(),
            ) {
                if let [name] = parts.as_slice() {
                    for schema in path.iter() {
                        let Ok(physical) =
                            relation_name_from_parts(&[schema.clone(), name.clone()])
                        else {
                            continue;
                        };
                        if relation_exists(db, &physical) {
                            return Some(physical);
                        }
                    }
                }
            }
            Some(text)
        }
    }
}

pub(crate) fn has_function_privilege(db: &BicDb, args: &[SqlValue]) -> Result<bool> {
    let (role, function, privilege) = match args {
        [function, privilege] => (Some(current_role_name()), function, privilege),
        [role, function, privilege] => (role_name_from_value(db, role)?, function, privilege),
        _ => {
            return Err(SqlError::InvalidSql(
                "has_function_privilege expects function/privilege or role/function/privilege"
                    .to_string(),
            ));
        }
    };
    let Some(role) = role else {
        return Ok(false);
    };
    let Some(privilege) = sql_value_text(privilege) else {
        return Ok(false);
    };
    if !privilege.eq_ignore_ascii_case("EXECUTE") {
        return Err(SqlError::InvalidSql(format!(
            "unrecognized privilege type: {privilege}"
        )));
    }
    let routine = if let Some(oid) = sql_value_i64(function) {
        routine_for_oid(db, oid)?
    } else {
        let Some(identity) = sql_value_text(function) else {
            return Ok(false);
        };
        let name = normalize_object_name(identity.split('(').next().unwrap_or(&identity).trim());
        list_routines(db)?.into_iter().find(|routine| {
            routine.kind == RoutineKind::Function
                && normalize_object_name(&routine.name).eq_ignore_ascii_case(&name)
        })
    };
    let Some(routine) = routine.filter(|routine| routine.kind == RoutineKind::Function) else {
        return Ok(false);
    };
    if routine.owner().eq_ignore_ascii_case(&role) {
        return Ok(true);
    }
    role_can_execute_routine(db, &role, &routine.name)
}

pub(crate) fn has_type_privilege(
    db: &BicDb,
    args: &[SqlValue],
    current_user: &str,
) -> Result<bool> {
    let (role, type_name, privilege) = match args {
        [type_name, privilege] => (current_user.to_string(), type_name, privilege),
        [role, type_name, privilege] => (
            role_name_from_value(db, role)?.unwrap_or_default(),
            type_name,
            privilege,
        ),
        _ => {
            return Err(SqlError::InvalidSql(
                "has_type_privilege expects type/privilege or role/type/privilege".to_string(),
            ));
        }
    };
    let Some(privilege) = sql_value_text(privilege) else {
        return Ok(false);
    };
    if !privilege.eq_ignore_ascii_case("USAGE") {
        return Err(SqlError::InvalidSql(format!(
            "unrecognized privilege type: {privilege}"
        )));
    }
    let user_type = match type_name {
        SqlValue::Int(oid) => load_user_type_by_oid(db, *oid)?,
        _ => {
            let Some(type_name) = sql_value_text(type_name) else {
                return Ok(false);
            };
            let parts = sql_identifier_parts(&type_name)?;
            let (schema_name, name) = match parts.as_slice() {
                [name] => ("public", name.as_str()),
                [schema_name, name] => (schema_name.as_str(), name.as_str()),
                _ => return Ok(false),
            };
            load_user_type(db, &schema_name, &name)?
        }
    };
    let Some(user_type) = user_type else {
        return Ok(false);
    };
    role_can_use_user_type(db, &role, &user_type)
}

pub(crate) fn role_can_use_user_type(
    db: &BicDb,
    role: &str,
    user_type: &UserTypeSchema,
) -> Result<bool> {
    let role = normalize_role_name(role);
    if role == BOOTSTRAP_ROLE_NAME
        || load_role_schema(db, &role)?.is_some_and(|role| role.superuser)
        || user_type.owner.eq_ignore_ascii_case(&role)
    {
        return Ok(true);
    }
    if !user_type.acl_explicit {
        return Ok(true);
    }
    let inherited = role_privilege_closure(db, &role)?;
    if inherited.contains(&normalize_role_name(&user_type.owner)) {
        return Ok(true);
    }
    let object_name = user_type_privilege_name(&user_type.schema_name, &user_type.name);
    Ok(list_privileges(db)?.into_iter().any(|grant| {
        grant.object_type == PrivilegeObjectType::Type
            && grant.object_name == object_name
            && grant.privilege.eq_ignore_ascii_case("USAGE")
            && (grant.grantee.eq_ignore_ascii_case("public")
                || inherited.contains(&normalize_role_name(&grant.grantee)))
    }))
}

pub(crate) fn pg_has_role(db: &BicDb, args: &[SqlValue], current_user: &str) -> Result<bool> {
    let (user, role, privilege) = match args {
        [role, privilege] => (Some(current_user.to_string()), role, privilege),
        [user, role, privilege] => (role_name_from_value(db, user)?, role, privilege),
        _ => {
            return Err(SqlError::InvalidSql(
                "pg_has_role expects role/privilege or user/role/privilege".to_string(),
            ));
        }
    };
    let Some(user) = user else {
        return Ok(false);
    };
    let Some(role) = role_name_from_value(db, role)? else {
        return Ok(false);
    };
    let Some(privilege) = sql_value_text(privilege) else {
        return Ok(false);
    };
    if load_role_schema(db, &user)?.is_some_and(|role| role.superuser) {
        return Ok(true);
    }
    match privilege.to_ascii_uppercase().as_str() {
        "MEMBER" => Ok(membership_closure(db, &user, false)?.contains(&role)),
        "SET" => Ok(settable_role_closure(db, &user)?.contains(&role)),
        "USAGE" => Ok(role_privilege_closure(db, &user)?.contains(&role)),
        privilege => Err(SqlError::InvalidSql(format!(
            "unrecognized privilege type: {privilege}"
        ))),
    }
}

pub(crate) fn role_name_from_value(db: &BicDb, value: &SqlValue) -> Result<Option<String>> {
    if matches!(value, SqlValue::Null) {
        return Ok(None);
    }
    if let Some(oid) = sql_value_i64(value) {
        return Ok(list_roles(db)?
            .into_iter()
            .find(|role| role_oid(&role.name) == oid)
            .map(|role| normalize_role_name(&role.name)));
    }
    Ok(sql_value_text(value).map(|role| normalize_role_name(&role)))
}

/// Per-thread memo of `(role, table, privilege)` verdicts, validated against
/// every catalog the decision reads (roles, table schemas, views, grants,
/// memberships). Every INSERT/UPDATE/DELETE and every RETURNING clause asks
/// this per statement; uncached it resolves the relation, loads the role,
/// loads the schema and, for non-owners, scans every grant and membership.
pub(crate) fn role_has_table_privilege(
    db: &BicDb,
    role: &str,
    table: &str,
    privilege: &str,
) -> Result<bool> {
    let generations = [
        db.collection_generation(ROLE_COLLECTION),
        db.collection_generation(SCHEMA_COLLECTION),
        db.collection_generation(VIEW_COLLECTION),
        db.collection_generation(PRIVILEGE_COLLECTION),
        db.collection_generation(ROLE_MEMBERSHIP_COLLECTION),
    ];
    let key = (
        db.instance_id(),
        normalize_role_name(role),
        table.to_string(),
        privilege.to_ascii_uppercase(),
    );
    let hit = TABLE_PRIVILEGE_MEMO.with(|memo| {
        memo.borrow()
            .get(&key)
            .filter(|(cached, _)| *cached == generations)
            .map(|(_, allowed)| *allowed)
    });
    if let Some(hit) = hit {
        return Ok(hit);
    }
    let allowed = role_has_table_privilege_uncached(db, &key.1, table, privilege)?;
    TABLE_PRIVILEGE_MEMO.with(|memo| {
        let mut memo = memo.borrow_mut();
        if memo.len() >= AUTHZ_MEMO_MAX_ENTRIES {
            memo.clear();
        }
        memo.insert(key, (generations, allowed));
    });
    Ok(allowed)
}

thread_local! {
    static TABLE_PRIVILEGE_MEMO: std::cell::RefCell<rustc_hash::FxHashMap<(u64, String, String, String), ([u64; 5], bool)>> =
        std::cell::RefCell::new(rustc_hash::FxHashMap::default());
}

fn role_has_table_privilege_uncached(
    db: &BicDb,
    role: &str,
    table: &str,
    privilege: &str,
) -> Result<bool> {
    if oracle::invalid_routines::is_relation(table) {
        return Ok(privilege.eq_ignore_ascii_case("SELECT"));
    }
    if oracle::storage_catalog::is_relation(table) {
        return if privilege.eq_ignore_ascii_case("SELECT") {
            oracle::storage_catalog::can_select(db, &normalize_role_name(role))
        } else {
            Ok(false)
        };
    }
    let role = normalize_role_name(role);
    let table = if let Some(resolved) = resolve_relation_name_memoized(db, table) {
        resolved
    } else if crate::eval::rewrite_helpers::logical_relation_name(table).is_some() {
        // Already the physical name of a schema-isolated relation that does
        // not exist. Re-encoding it as a SQL identifier failed with the
        // reserved-prefix error instead of reporting the missing relation.
        table.to_string()
    } else {
        let parts = sql_identifier_parts(table)?;
        let name = relation_name_from_parts(&parts)?;
        resolve_session_relation_name_if_exists(db, &name)
    };
    // Native metadata has no SQL owner. Never let the legacy owner fallback
    // authorize a mutation of hidden or nonexistent collections.
    if is_internal_sql_collection(&table) || !relation_exists(db, &table) {
        return Ok(false);
    }
    if role == BOOTSTRAP_ROLE_NAME
        || load_role_schema(db, &role)?.is_some_and(|role| role.superuser)
    {
        return Ok(true);
    }
    let owner = if let Some(schema) = load_schema_shared(db, &table)? {
        schema.owner.clone()
    } else {
        load_view(db, &table)?.and_then(|view| view.owner)
    }
    .unwrap_or_else(current_role_name);
    if owner.eq_ignore_ascii_case(&role) {
        return Ok(true);
    }
    let inherited = role_privilege_closure(db, &role)?;
    if inherited.contains(&normalize_role_name(&owner)) {
        return Ok(true);
    }
    if predefined_role_grants_table_privilege(&inherited, privilege) {
        return Ok(true);
    }
    Ok(list_privileges(db)?.into_iter().any(|grant| {
        grant.object_type == PrivilegeObjectType::Table
            && grant.column.is_none()
            && grant.object_name == table
            && grant.privilege.eq_ignore_ascii_case(privilege)
            && (grant.grantee.eq_ignore_ascii_case("public")
                || inherited.contains(&normalize_role_name(&grant.grantee)))
    }))
}

/// EXECUTE decision for `(role, routine)`, memoized per thread and validated
/// against the generations of every catalog it reads. Before this, each
/// stored-function call re-read the role, re-read the routine (twice when
/// the name is not a function) and, for non-owners, re-scanned every grant
/// and membership.
pub(crate) fn role_can_execute_routine(db: &BicDb, role: &str, routine: &str) -> Result<bool> {
    let generations = [
        db.collection_generation(ROLE_COLLECTION),
        db.collection_generation(ROUTINE_COLLECTION),
        db.collection_generation(PRIVILEGE_COLLECTION),
        db.collection_generation(ROLE_MEMBERSHIP_COLLECTION),
    ];
    let key = (
        db.instance_id(),
        normalize_role_name(role),
        normalize_object_name(routine),
    );
    let hit = ROUTINE_EXECUTE_MEMO.with(|memo| {
        memo.borrow()
            .get(&key)
            .filter(|(cached, _)| *cached == generations)
            .map(|(_, allowed)| *allowed)
    });
    if let Some(hit) = hit {
        return Ok(hit);
    }
    let allowed = role_can_execute_routine_uncached(db, &key.1, routine)?;
    ROUTINE_EXECUTE_MEMO.with(|memo| {
        let mut memo = memo.borrow_mut();
        if memo.len() >= AUTHZ_MEMO_MAX_ENTRIES {
            memo.clear();
        }
        memo.insert(key, (generations, allowed));
    });
    Ok(allowed)
}

fn role_can_execute_routine_uncached(db: &BicDb, role: &str, routine: &str) -> Result<bool> {
    let role = normalize_role_name(role);
    if role == BOOTSTRAP_ROLE_NAME
        || role_schema_shared(db, &role)?.is_some_and(|role| role.superuser)
    {
        return Ok(true);
    }
    let routine_schema = match load_routine(db, RoutineKind::Function, routine)? {
        Some(routine) => Some(routine),
        None => load_routine(db, RoutineKind::Procedure, routine)?,
    };
    let inherited = role_privilege_closure(db, &role)?;
    if routine_schema
        .is_some_and(|routine| inherited.contains(&normalize_role_name(routine.owner())))
    {
        return Ok(true);
    }
    let routine = normalize_object_name(routine);
    Ok(list_privileges(db)?.into_iter().any(|grant| {
        grant.object_type == PrivilegeObjectType::Function
            && grant.object_name.eq_ignore_ascii_case(&routine)
            && grant.privilege.eq_ignore_ascii_case("EXECUTE")
            && (grant.grantee.eq_ignore_ascii_case("public")
                || inherited.contains(&normalize_role_name(&grant.grantee)))
    }))
}

pub(crate) fn role_can_use_sequence(
    db: &BicDb,
    role: &str,
    sequence: &SequenceSchema,
    privileges: &[&str],
) -> Result<bool> {
    let role = normalize_role_name(role);
    if role == BOOTSTRAP_ROLE_NAME
        || sequence.owner.eq_ignore_ascii_case(&role)
        || load_role_schema(db, &role)?.is_some_and(|role| role.superuser)
    {
        return Ok(true);
    }
    let inherited = role_privilege_closure(db, &role)?;
    if inherited.contains(&normalize_role_name(&sequence.owner)) {
        return Ok(true);
    }
    let sequence_name = &sequence.name;
    Ok(list_privileges(db)?.into_iter().any(|grant| {
        grant.object_type == PrivilegeObjectType::Sequence
            && grant.object_name == *sequence_name
            && privileges
                .iter()
                .any(|privilege| grant.privilege.eq_ignore_ascii_case(privilege))
            && (grant.grantee.eq_ignore_ascii_case("public")
                || inherited.contains(&normalize_role_name(&grant.grantee)))
    }))
}

pub(crate) fn apply_carrier_function_dependency_grants(
    db: &mut BicDb,
    runtime_role: &str,
) -> Result<()> {
    // A pass grants tables that reachable functions read or write, and those
    // grants make more policies, CHECK constraints, defaults and triggers
    // reachable (Carrier's helper for the outbox tables is reachable only
    // that way). Repeat until a pass grants nothing new; grants only ever
    // accumulate, so this terminates.
    let mut granted = list_privileges(db)?.len();
    loop {
        apply_carrier_function_dependency_grants_pass(db, runtime_role)?;
        let now = list_privileges(db)?.len();
        if now == granted {
            return Ok(());
        }
        granted = now;
    }
}

fn apply_carrier_function_dependency_grants_pass(db: &mut BicDb, runtime_role: &str) -> Result<()> {
    let runtime_role = normalize_role_name(runtime_role);
    let mut patterns = HashMap::<String, regex::Regex>::new();
    ensure_known_role(&list_roles(db)?, &runtime_role)?;
    let routines = list_routines(db)?;
    let schemas = list_schemas(db)?
        .into_iter()
        .filter(|schema| matches!(schema.schema_name.as_str(), "public" | "carrier_private"))
        .collect::<Vec<_>>();
    let views = list_views(db)?;

    let mut function_work = Vec::<(String, String)>::new();
    let mut function_seen = BTreeSet::<(String, String)>::new();
    for routine in &routines {
        if role_can_execute_routine(db, &runtime_role, &routine.name)? {
            enqueue_function_dependency(
                &mut function_work,
                &mut function_seen,
                &routine.name,
                &runtime_role,
            );
        }
    }

    for trigger in list_triggers(db)? {
        let privilege = match trigger.event.to_ascii_uppercase().as_str() {
            "INSERT" => "INSERT",
            "UPDATE" => "UPDATE",
            "DELETE" => "DELETE",
            _ => continue,
        };
        if role_has_table_privilege(db, &runtime_role, &trigger.table_name, privilege)? {
            enqueue_function_dependency(
                &mut function_work,
                &mut function_seen,
                &trigger.function_name,
                &runtime_role,
            );
        }
    }

    for schema in &schemas {
        let policy_is_reachable = ["SELECT", "INSERT", "UPDATE", "DELETE"]
            .into_iter()
            .map(|privilege| role_has_table_privilege(db, &runtime_role, &schema.name, privilege))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .any(|allowed| allowed);
        if !policy_is_reachable {
            continue;
        }
        for policy in &schema.policies {
            let source = format!(
                "{} {}",
                policy.using_expr.as_deref().unwrap_or_default(),
                policy.check_expr.as_deref().unwrap_or_default()
            );
            for routine in &routines {
                if sql_mentions_routine(&mut patterns, &source, &routine.name)? {
                    save_runtime_privilege(
                        db,
                        PrivilegeObjectType::Function,
                        &routine.name,
                        &runtime_role,
                        "EXECUTE",
                    )?;
                    enqueue_function_dependency(
                        &mut function_work,
                        &mut function_seen,
                        &routine.name,
                        &runtime_role,
                    );
                }
            }
        }
    }

    // Writes evaluate CHECK constraints, column defaults and generated
    // columns as the caller (PostgreSQL checks EXECUTE on the functions they
    // call). Mirrors Carrier's "writable relation" roots: for every table the
    // runtime role may INSERT or UPDATE, grant the routines those expressions
    // call and follow their own dependencies.
    for schema in &schemas {
        let writable = ["INSERT", "UPDATE"]
            .into_iter()
            .map(|privilege| role_has_table_privilege(db, &runtime_role, &schema.name, privilege))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .any(|allowed| allowed);
        if !writable {
            continue;
        }
        let mut sources = schema
            .constraints
            .iter()
            .filter_map(|constraint| match constraint {
                ConstraintSchema::Check { expression, .. } => Some(expression.clone()),
                _ => None,
            })
            .collect::<Vec<_>>();
        sources.extend(schema.columns.iter().flat_map(|column| {
            [column.default_expr.clone(), column.generated_expr.clone()]
                .into_iter()
                .flatten()
        }));
        for source in &sources {
            for routine in &routines {
                if sql_mentions_routine(&mut patterns, source, &routine.name)? {
                    save_runtime_privilege(
                        db,
                        PrivilegeObjectType::Schema,
                        routine_schema_name(routine),
                        &runtime_role,
                        "USAGE",
                    )?;
                    save_runtime_privilege(
                        db,
                        PrivilegeObjectType::Function,
                        &routine.name,
                        &runtime_role,
                        "EXECUTE",
                    )?;
                    enqueue_function_dependency(
                        &mut function_work,
                        &mut function_seen,
                        &routine.name,
                        &runtime_role,
                    );
                }
            }
        }
    }

    let mut relation_work = Vec::<(String, String, String)>::new();
    let mut relation_seen = BTreeSet::<(String, String, String)>::new();
    for view in &views {
        for privilege in ["SELECT", "INSERT", "UPDATE", "DELETE"] {
            if role_has_table_privilege(db, &runtime_role, &view.name, privilege)? {
                enqueue_relation_dependency(
                    &mut relation_work,
                    &mut relation_seen,
                    &view.name,
                    &runtime_role,
                    privilege,
                );
            }
        }
    }

    let mut function_cursor = 0;
    while function_cursor < function_work.len() {
        let (caller_name, caller_executor) = function_work[function_cursor].clone();
        function_cursor += 1;
        let Some(caller) = routines
            .iter()
            .find(|routine| routine.name.eq_ignore_ascii_case(&caller_name))
        else {
            continue;
        };
        if caller.language != "sql" && !routine_language_is_plpgsql(caller) {
            continue;
        }
        // Dependency analysis mirrors execution: a definer routine with no
        // recorded owner runs as the invoker, so its dependencies resolve
        // against the caller too.
        let dependency_executor = match (caller.security_definer, caller.definer_owner()) {
            (true, Some(owner)) => owner,
            _ => caller_executor.as_str(),
        };

        for candidate in &routines {
            if candidate.name.eq_ignore_ascii_case(&caller.name)
                || !sql_mentions_routine(&mut patterns, &caller.definition, &candidate.name)?
            {
                continue;
            }
            save_runtime_privilege(
                db,
                PrivilegeObjectType::Schema,
                routine_schema_name(candidate),
                dependency_executor,
                "USAGE",
            )?;
            save_runtime_privilege(
                db,
                PrivilegeObjectType::Function,
                &candidate.name,
                dependency_executor,
                "EXECUTE",
            )?;
            enqueue_function_dependency(
                &mut function_work,
                &mut function_seen,
                &candidate.name,
                dependency_executor,
            );
        }

        for schema in &schemas {
            for privilege in ["SELECT", "INSERT", "UPDATE", "DELETE"] {
                if !sql_mentions_relation_operation(
                    &mut patterns,
                    &caller.definition,
                    &schema.name,
                    privilege,
                )? {
                    continue;
                }
                save_runtime_privilege(
                    db,
                    PrivilegeObjectType::Schema,
                    &schema.schema_name,
                    dependency_executor,
                    "USAGE",
                )?;
                save_runtime_privilege(
                    db,
                    PrivilegeObjectType::Table,
                    &schema.name,
                    dependency_executor,
                    privilege,
                )?;
            }
        }
        for view in &views {
            for privilege in ["SELECT", "INSERT", "UPDATE", "DELETE"] {
                if !sql_mentions_relation_operation(
                    &mut patterns,
                    &caller.definition,
                    &view.name,
                    privilege,
                )? {
                    continue;
                }
                save_runtime_privilege(
                    db,
                    PrivilegeObjectType::Schema,
                    "public",
                    dependency_executor,
                    "USAGE",
                )?;
                save_runtime_privilege(
                    db,
                    PrivilegeObjectType::Table,
                    &view.name,
                    dependency_executor,
                    privilege,
                )?;
                enqueue_relation_dependency(
                    &mut relation_work,
                    &mut relation_seen,
                    &view.name,
                    dependency_executor,
                    privilege,
                );
            }
        }
    }

    let mut relation_cursor = 0;
    while relation_cursor < relation_work.len() {
        let (view_name, caller_executor, privilege) = relation_work[relation_cursor].clone();
        relation_cursor += 1;
        let Some(view) = views
            .iter()
            .find(|view| view.name.eq_ignore_ascii_case(&view_name))
        else {
            continue;
        };
        let dependency_executor = if view.security_invoker {
            caller_executor.as_str()
        } else {
            view.owner.as_deref().unwrap_or(BOOTSTRAP_ROLE_NAME)
        };
        for schema in &schemas {
            if sql_mentions_relation_operation(
                &mut patterns,
                &view.query_sql,
                &schema.name,
                &privilege,
            )? {
                save_runtime_privilege(
                    db,
                    PrivilegeObjectType::Schema,
                    &schema.schema_name,
                    dependency_executor,
                    "USAGE",
                )?;
                save_runtime_privilege(
                    db,
                    PrivilegeObjectType::Table,
                    &schema.name,
                    dependency_executor,
                    &privilege,
                )?;
            }
        }
        for candidate in &views {
            if candidate.name.eq_ignore_ascii_case(&view.name)
                || !sql_mentions_relation_operation(
                    &mut patterns,
                    &view.query_sql,
                    &candidate.name,
                    &privilege,
                )?
            {
                continue;
            }
            save_runtime_privilege(
                db,
                PrivilegeObjectType::Table,
                &candidate.name,
                dependency_executor,
                &privilege,
            )?;
            enqueue_relation_dependency(
                &mut relation_work,
                &mut relation_seen,
                &candidate.name,
                dependency_executor,
                &privilege,
            );
        }
    }
    Ok(())
}

fn enqueue_function_dependency(
    work: &mut Vec<(String, String)>,
    seen: &mut BTreeSet<(String, String)>,
    routine: &str,
    executor: &str,
) {
    let item = (
        normalize_object_name(routine),
        normalize_role_name(executor),
    );
    if seen.insert(item.clone()) {
        work.push(item);
    }
}

fn enqueue_relation_dependency(
    work: &mut Vec<(String, String, String)>,
    seen: &mut BTreeSet<(String, String, String)>,
    relation: &str,
    executor: &str,
    privilege: &str,
) {
    let item = (
        unqualified_relation(relation),
        normalize_role_name(executor),
        privilege.to_ascii_uppercase(),
    );
    if seen.insert(item.clone()) {
        work.push(item);
    }
}

fn save_runtime_privilege(
    db: &mut BicDb,
    object_type: PrivilegeObjectType,
    object_name: &str,
    grantee: &str,
    privilege: &str,
) -> Result<()> {
    save_privilege(
        db,
        &PrivilegeGrant {
            column: None,
            object_type,
            object_name: object_name
                .trim_matches('"')
                .rsplit('.')
                .next()
                .unwrap_or(object_name)
                .trim_matches('"')
                .to_string(),
            grantee: normalize_role_name(grantee),
            privilege: privilege.to_ascii_uppercase(),
        },
    )
}

pub(crate) fn routine_schema_name(routine: &RoutineSchema) -> &str {
    if !routine.schema.is_empty() {
        return &routine.schema;
    }
    // Records written before routines carried their schema: recover it from
    // the definition text as before.
    let lower = routine.definition.to_ascii_lowercase();
    if lower.contains("carrier_private.") {
        "carrier_private"
    } else {
        "public"
    }
}

/// Split a possibly schema-qualified routine name into its schema
/// (defaulting to `public`) and its bare name. Every routine store/lookup
/// path keys on the bare name, so the schema travels as data.
/// The schema and name a new routine is created under: an unqualified name
/// goes to the first schema on the session's search_path, as in PostgreSQL.
pub(crate) fn routine_creation_schema_and_name(name: &str) -> (String, String) {
    let (schema, bare) = routine_schema_and_name(name);
    if name.contains('.') {
        return (schema, bare);
    }
    match crate::search_path::active_path()
        .and_then(|path| crate::search_path::first_creation_schema(&path).cloned())
    {
        Some(first) => (first, bare),
        None => (schema, bare),
    }
}

pub(crate) fn routine_schema_and_name(name: &str) -> (String, String) {
    let bare = normalize_object_name(name);
    let schema = match name.rsplit_once('.') {
        Some((schema, _)) if !schema.is_empty() => normalize_object_name(schema),
        _ => "public".to_string(),
    };
    // `pg_temp.f` names a routine in the session's own temporary schema.
    let schema = match schema.as_str() {
        "pg_temp" => crate::search_path::active_temp_schema().unwrap_or(schema),
        _ => schema,
    };
    (schema, bare)
}

fn sql_mentions_routine(
    patterns: &mut HashMap<String, regex::Regex>,
    sql: &str,
    routine: &str,
) -> Result<bool> {
    let name = regex::escape(&unqualified_relation(routine));
    reviewed_dependency_regex(
        patterns,
        &format!(r"(^|[^[:alnum:]_$])((public|carrier_private)[.])?{name}[[:space:]]*[(]"),
        sql,
    )
}

fn sql_mentions_relation_operation(
    patterns: &mut HashMap<String, regex::Regex>,
    sql: &str,
    relation: &str,
    privilege: &str,
) -> Result<bool> {
    let relation = regex::escape(&unqualified_relation(relation));
    let prefix = match privilege.to_ascii_uppercase().as_str() {
        "SELECT" => r"(FROM|JOIN)[[:space:]]+(ONLY[[:space:]]+|LATERAL[[:space:]]+)*",
        "INSERT" => r"INSERT[[:space:]]+INTO[[:space:]]+(ONLY[[:space:]]+)*",
        "UPDATE" => r"UPDATE[[:space:]]+(ONLY[[:space:]]+)*",
        "DELETE" => r"DELETE[[:space:]]+FROM[[:space:]]+(ONLY[[:space:]]+)*",
        _ => return Ok(false),
    };
    reviewed_dependency_regex(
        patterns,
        &format!(
            r"(^|[^[:alnum:]_$]){prefix}((public|carrier_private)[.])?{relation}([^[:alnum:]_$]|$)"
        ),
        sql,
    )
}

// Keep compiled patterns only for this provisioning operation. The bound
// prevents large catalogs from creating an unbounded cache.
fn reviewed_dependency_regex(
    patterns: &mut HashMap<String, regex::Regex>,
    pattern: &str,
    sql: &str,
) -> Result<bool> {
    if let Some(compiled) = patterns.get(pattern) {
        return Ok(compiled.is_match(sql));
    }
    let compiled = RegexBuilder::new(pattern)
        .case_insensitive(true)
        .build()
        .map_err(|error| SqlError::InvalidSql(format!("invalid dependency pattern: {error}")))?;
    let matches = compiled.is_match(sql);
    if patterns.len() >= 4096 {
        patterns.clear();
    }
    patterns.insert(pattern.to_owned(), compiled);
    Ok(matches)
}

pub(crate) fn sql_value_text(value: &SqlValue) -> Option<String> {
    match value {
        SqlValue::String(value) => Some(value.clone()),
        SqlValue::Int(value) => Some(value.to_string()),
        _ => None,
    }
}

/// [`unqualified_relation`] for error messages: they name the SQL relation,
/// never its schema-isolated storage name (`__bicdb_s_<digest>_<hex>`).
/// PostgreSQL's `permission denied for <kind> <name>` message.
pub(crate) fn relation_permission_denied_message(db: &BicDb, name: &str) -> String {
    let kind = match load_view(db, name) {
        Ok(Some(view)) if view.materialized => "materialized view",
        Ok(Some(_)) => "view",
        _ => match load_sequence(db, name) {
            Ok(Some(_)) => "sequence",
            _ => "table",
        },
    };
    format!(
        "permission denied for {kind} {}",
        relation_name_for_message(name)
    )
}

pub(crate) fn relation_name_for_message(name: &str) -> String {
    match crate::eval::rewrite_helpers::logical_relation_name(name) {
        Some(logical) => unqualified_relation(&logical),
        None => unqualified_relation(name),
    }
}

pub(crate) fn unqualified_relation(name: &str) -> String {
    name.trim_matches('"')
        .rsplit('.')
        .next()
        .unwrap_or(name)
        .trim_matches('"')
        .to_ascii_lowercase()
}

pub(crate) fn load_view(db: &BicDb, view: &str) -> Result<Option<ViewSchema>> {
    check_sql_catalog_read(db, VIEW_COLLECTION, Some(view))?;
    match db.get(VIEW_COLLECTION, view) {
        Ok(Some(record)) => Ok(Some(serde_json::from_value(record.metadata.clone())?)),
        Ok(None) => match legacy_public_relation_name(view) {
            Some(legacy) => load_view(db, &legacy),
            None => Ok(None),
        },
        Err(BicDbError::CollectionNotFound(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

type ViewList = std::sync::Arc<Vec<ViewSchema>>;

thread_local! {
    // db -> (view catalog stamp, views). Every pg_class read listed the views
    // three times and decoded each stored definition again; on a catalog with
    // a few hundred views that was most of a driver metadata call.
    static VIEW_LIST_MEMO: std::cell::RefCell<rustc_hash::FxHashMap<u64, ((u64, usize), ViewList)>> =
        std::cell::RefCell::new(rustc_hash::FxHashMap::default());
}

/// The view definitions, decoded once per change of the view catalog.
pub(crate) fn list_views_shared(db: &BicDb) -> Result<ViewList> {
    check_sql_catalog_read(db, VIEW_COLLECTION, None)?;
    #[cfg(test)]
    VIEW_CATALOG_ENUMERATIONS.with(|count| count.set(count.get() + 1));
    let key = db.instance_id();
    let stamp = (
        db.collection_generation(VIEW_COLLECTION),
        db.collection_count(),
    );
    let hit = VIEW_LIST_MEMO.with(|memo| {
        memo.borrow()
            .get(&key)
            .filter(|(cached, _)| *cached == stamp)
            .map(|(_, views)| std::sync::Arc::clone(views))
    });
    if let Some(views) = hit {
        return Ok(views);
    }
    let views = std::sync::Arc::new(list_views_uncached(db)?);
    VIEW_LIST_MEMO.with(|memo| {
        let mut memo = memo.borrow_mut();
        if memo.len() >= 64 {
            memo.clear();
        }
        memo.insert(key, (stamp, std::sync::Arc::clone(&views)));
    });
    Ok(views)
}

pub(crate) fn list_views(db: &BicDb) -> Result<Vec<ViewSchema>> {
    Ok(list_views_shared(db)?.as_ref().clone())
}

fn list_views_uncached(db: &BicDb) -> Result<Vec<ViewSchema>> {
    let records = match db.scan_collection(VIEW_COLLECTION) {
        Ok(records) => records,
        Err(BicDbError::CollectionNotFound(_)) => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut views = records
        .into_iter()
        .map(|record| serde_json::from_value::<ViewSchema>(record.metadata).map_err(SqlError::from))
        .collect::<Result<Vec<_>>>()?;
    views.sort_by(|left, right| left.name.cmp(&right.name));
    Ok(views)
}

#[cfg(test)]
thread_local! {
    static VIEW_CATALOG_ENUMERATIONS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
mod point_relation_lookup_tests {
    use super::*;

    fn database(root: &std::path::Path) -> BicDb {
        BicDb::open_with_config(root, bicdb_core::DbConfig::default().with_fsync(false)).unwrap()
    }

    #[test]
    fn cold_point_lookups_do_not_enumerate_unrelated_view_definitions() {
        let root = tempfile::tempdir().unwrap();
        let mut db = database(root.path());
        {
            let mut sql = SqlSession::new(&mut db);
            for index in 0..16 {
                sql.execute(&format!("CREATE TABLE point_table_{index} (id INT)"))
                    .unwrap();
            }
            for index in 0..8 {
                sql.execute(&format!(
                    "CREATE VIEW point_view_{index} AS SELECT '{}' AS value",
                    "x".repeat(4096)
                ))
                .unwrap();
            }
        }
        RELATION_NAME_MEMO.with(|memo| memo.borrow_mut().clear());
        VIEW_CATALOG_ENUMERATIONS.with(|count| count.set(0));
        for index in 0..16 {
            let name = format!("point_table_{index}");
            assert_eq!(resolve_relation_name_memoized(&db, &name), Some(name));
        }
        assert_eq!(
            resolve_relation_name_memoized(&db, "point_view_3"),
            Some("point_view_3".into())
        );
        assert_eq!(
            resolve_relation_name_memoized(&db, "missing_relation"),
            None
        );
        assert_eq!(resolve_relation_name_memoized(&db, SCHEMA_COLLECTION), None);
        for graph in graph_virtual_table_names() {
            assert_eq!(
                resolve_relation_name_memoized(&db, graph),
                Some(graph.to_string())
            );
        }
        VIEW_CATALOG_ENUMERATIONS.with(|count| {
            assert_eq!(
                count.get(),
                0,
                "point existence resolution must not enumerate all view bodies"
            )
        });
    }

    #[test]
    fn raw_drop_create_with_the_same_collection_count_refreshes_cached_names() {
        let root = tempfile::tempdir().unwrap();
        let mut db = database(root.path());
        db.create_collection("old_raw").unwrap();
        assert_eq!(
            resolve_relation_name_memoized(&db, "old_raw"),
            Some("old_raw".into())
        );
        assert_eq!(resolve_relation_name_memoized(&db, "new_raw"), None);
        let count = db.collection_count();
        db.drop_collection("old_raw").unwrap();
        db.create_collection("new_raw").unwrap();
        assert_eq!(db.collection_count(), count);
        assert_eq!(resolve_relation_name_memoized(&db, "old_raw"), None);
        assert_eq!(
            resolve_relation_name_memoized(&db, "new_raw"),
            Some("new_raw".into())
        );
    }

    #[test]
    fn exact_quoted_names_namespaces_and_public_view_aliases_stay_distinct() {
        let root = tempfile::tempdir().unwrap();
        let mut db = database(root.path());
        {
            let mut sql = SqlSession::new(&mut db);
            sql.execute("CREATE SCHEMA \"Private.Q\"").unwrap();
            sql.execute("CREATE TABLE \"Private.Q\".\"T\"\"Name\" (id INT)")
                .unwrap();
            sql.execute("CREATE TABLE \"MixedName\" (id INT)").unwrap();
            sql.execute("CREATE VIEW \"Legacy.View\" AS SELECT 1 AS value")
                .unwrap();
        }
        let private = relation_name_from_parts(&["Private.Q".into(), "T\"Name".into()]).unwrap();
        assert_eq!(
            resolve_relation_name_memoized(&db, &private),
            Some(private.clone())
        );
        assert_eq!(
            resolve_relation_name_memoized(&db, "MixedName"),
            Some("MixedName".into())
        );
        assert_eq!(resolve_relation_name_memoized(&db, "mixedname"), None);
        let canonical = relation_name_from_parts(&["public".into(), "Legacy.View".into()]).unwrap();
        let mut legacy = load_view(&db, &canonical).unwrap().unwrap();
        legacy.name = "Legacy.View".into();
        save_view(&mut db, &legacy).unwrap();
        assert_eq!(
            resolve_relation_name_memoized(&db, &canonical),
            Some(canonical.clone())
        );
        delete_view(&mut db, &canonical).unwrap();
        assert_eq!(
            resolve_relation_name_memoized(&db, &canonical),
            Some("Legacy.View".into())
        );
    }

    #[test]
    fn transactional_view_drop_and_rollback_refresh_positive_and_negative_results() {
        let root = tempfile::tempdir().unwrap();
        let mut db = database(root.path());
        let mut sql = SqlSession::new(&mut db);
        sql.execute("CREATE VIEW point_rollback_view AS SELECT 1 AS value")
            .unwrap();
        assert_eq!(
            resolve_relation_name_memoized(sql.db_ref(), "point_rollback_view"),
            Some("point_rollback_view".into())
        );
        sql.execute("BEGIN; DROP VIEW point_rollback_view").unwrap();
        assert_eq!(
            resolve_relation_name_memoized(sql.db_ref(), "point_rollback_view"),
            None
        );
        sql.execute("ROLLBACK").unwrap();
        assert_eq!(
            resolve_relation_name_memoized(sql.db_ref(), "point_rollback_view"),
            Some("point_rollback_view".into())
        );
    }
}

/// Older view descriptors retained only a type spelling. Resolve custom OIDs
/// while the original relation is still present, so rename can retain its
/// identity rather than looking up a dropped spelling after publication.
pub(crate) fn hydrate_view_column_type(db: &BicDb, column: &mut ColumnSchema) -> Result<()> {
    if column.user_type.is_some() || pg_type_oid_by_name(&column.pg_type).is_some() {
        return Ok(());
    }
    let Some(oid) = pg_user_type_oid_by_name(db, &column.pg_type)? else {
        return Ok(());
    };
    if let Some(user_type) = load_user_type_by_oid(db, i64::from(oid))? {
        column.user_type = Some(user_type.column_type(user_type.array_oid == i64::from(oid)));
    } else if let Some(schema) = list_schemas(db)?.into_iter().find(|schema| {
        schema.row_type_oid() == i64::from(oid) || schema.row_array_type_oid() == i64::from(oid)
    }) {
        column.user_type = Some(table_row_type_column(
            &schema,
            schema.row_array_type_oid() == i64::from(oid),
        ));
    }
    Ok(())
}

fn reject_citext_columns(columns: &[ColumnSchema]) -> Result<()> {
    if columns.iter().any(|column| {
        column
            .user_type
            .as_ref()
            .is_some_and(|ty| crate::citext::is_member(&ty.kind))
    }) {
        return Err(crate::citext::unsupported());
    }
    Ok(())
}

pub(crate) fn save_view(db: &mut BicDb, view: &ViewSchema) -> Result<()> {
    crate::foreign_data::require_unclaimed_relation_name(db, None, &view.name)?;
    let view_namespace = relation_catalog_namespace(db, &view.name)?;
    crate::foreign_data::require_unclaimed_type_names(
        db,
        None,
        &view_namespace,
        &catalog_display_name(&view.name),
    )?;
    reject_citext_columns(&view.columns)?;
    if db.sql_citext_heap_v1_enabled()
        || view
            .query_sql
            .to_ascii_lowercase()
            .contains(crate::citext::NAME)
    {
        if let Ok(statements) = parse_statements(&view.query_sql) {
            if crate::citext::contains_member(db, &statements)? {
                return Err(crate::citext::unsupported());
            }
            if crate::citext::reads_heap(db, &statements)? {
                return Err(crate::citext::unsupported_heap_use());
            }
        }
    }
    require_user_relation_name(&view.name)?;
    oracle::prepare_hierarchy_save(db, &view.query_sql)?;
    ensure_view_collection(db)?;
    db.insert(
        VIEW_COLLECTION,
        Record::new(&view.name).with_metadata(serde_json::to_value(view)?),
    )?;
    Ok(())
}

pub(crate) fn delete_view(db: &mut BicDb, view: &str) -> Result<bool> {
    let existing = load_view(db, view)?.map(|view| view.name);
    let view = existing.as_deref().unwrap_or(view);
    match db.delete(VIEW_COLLECTION, view) {
        Ok(existed) => Ok(existed),
        Err(BicDbError::CollectionNotFound(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn routine_key(kind: RoutineKind, name: &str) -> String {
    let prefix = match kind {
        RoutineKind::Function => "f",
        RoutineKind::Procedure => "p",
    };
    format!("{prefix}:{}", normalize_object_name(name))
}

pub(crate) fn load_routine(
    db: &BicDb,
    kind: RoutineKind,
    name: &str,
) -> Result<Option<RoutineSchema>> {
    check_sql_catalog_read(db, ROUTINE_COLLECTION, Some(&routine_key(kind, name)))?;
    match db.get(ROUTINE_COLLECTION, &routine_key(kind, name)) {
        Ok(Some(record)) => {
            let routine = serde_json::from_value::<RoutineSchema>(record.metadata.clone())?
                .with_declared_metadata();
            oracle::invalid_routines::validate(db, &routine)?;
            Ok(Some(routine))
        }
        Ok(None) => Ok(None),
        Err(BicDbError::CollectionNotFound(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// A routine resolved once: its deserialized schema plus its compiled IR. Both
/// are shared (`Arc`) so callers clone cheaply.
#[derive(Clone)]
pub(crate) struct CachedRoutine {
    pub(crate) schema: Arc<RoutineSchema>,
    pub(crate) ir: Arc<RoutineIR>,
    pub(crate) compilation_scope: Option<RoutineCompilationScope>,
    /// The search_path its body was bound with (PostgreSQL profile).
    pub(crate) search_path: Option<Arc<[String]>>,
}

thread_local! {
    /// Caches the deserialized schema AND compiled IR per `(kind, lowercased
    /// name)`, tagged with the routine collection's generation so it is
    /// invalidated on any routine DDL (create/replace/drop). Without this, every
    /// stored procedure/function call re-fetched and re-deserialized the entire
    /// routine definition from JSON and re-hashed it to look up the IR — the
    /// dominant per-call allocation/hashing cost under procedure-heavy workloads
    /// (e.g. procedure-heavy workloads). Cached `None` records a confirmed absence so repeated calls
    /// to an undefined routine stay cheap.
    pub(crate) static ROUTINE_CACHE: RefCell<FxHashMap<String, RoutineCacheEntry>> =
        RefCell::new(FxHashMap::default());
}

/// Resolves a routine to its shared schema + compiled IR, caching the result and
/// invalidating it the moment the routine collection changes. Safe for any
/// workload; avoids a per-call JSON deserialize and definition re-hash.
pub(crate) fn resolve_routine_cached(
    db: &BicDb,
    kind: RoutineKind,
    name: &str,
) -> Result<Option<CachedRoutine>> {
    check_sql_catalog_read(db, ROUTINE_COLLECTION, None)?;
    let generation = db.collection_generation(ROUTINE_COLLECTION);
    let database_id = db.instance_id();
    // Borrow-key lookup: the cache is keyed by the lowercase name alone (one
    // entry holding both kinds), so the hot miss/hit path allocates nothing —
    // the old `(kind, name.to_ascii_lowercase())` tuple key paid a String per
    // probe, and this resolver runs last in the function-eval chain for every
    // builtin call.
    let lowered: Cow<'_, str> = if name.bytes().any(|b| b.is_ascii_uppercase()) {
        Cow::Owned(name.to_ascii_lowercase())
    } else {
        Cow::Borrowed(name)
    };
    if let Some(cached) = ROUTINE_CACHE.with(|cache| {
        cache.borrow().get(lowered.as_ref()).and_then(|entry| {
            if entry.generation != generation || entry.database_id != database_id {
                return None;
            }
            let cached = match kind {
                RoutineKind::Function => entry.function.clone(),
                RoutineKind::Procedure => entry.procedure.clone(),
            };
            if cached
                .as_ref()
                .and_then(|cached| cached.as_ref())
                .is_some_and(|routine| {
                    routine
                        .compilation_scope
                        .is_some_and(|scope| scope != routine_compilation_scope(db))
                        || routine.search_path != crate::search_path::active_path()
                })
            {
                return None;
            }
            cached
        })
    }) {
        if let Some(routine) = &cached {
            oracle::validate_routine_language(db, &routine.schema.language)?;
        }
        return Ok(cached);
    }
    let resolved = match load_routine(db, kind, name)? {
        Some(schema) => {
            oracle::validate_routine_language(db, &schema.language)?;
            let schema = Arc::new(schema);
            let ir = compile_cached_routine_ir_in_catalog(&schema, Some(db))?;
            let search_path = crate::search_path::active_path();
            let compilation_scope = (oracle::typed_preview_routine_language(&schema.language)
                || search_path.is_some())
            .then(|| routine_compilation_scope(db));
            Some(CachedRoutine {
                search_path,
                schema,
                ir,
                compilation_scope,
            })
        }
        None => None,
    };
    ROUTINE_CACHE.with(|cache| {
        let mut cache = cache.borrow_mut();
        let entry = cache
            .entry(lowered.into_owned())
            .or_insert_with(|| RoutineCacheEntry {
                generation,
                database_id,
                function: None,
                procedure: None,
            });
        if entry.generation != generation || entry.database_id != database_id {
            entry.generation = generation;
            entry.database_id = database_id;
            entry.function = None;
            entry.procedure = None;
        }
        match kind {
            RoutineKind::Function => entry.function = Some(resolved.clone()),
            RoutineKind::Procedure => entry.procedure = Some(resolved.clone()),
        }
    });
    Ok(resolved)
}

/// Per-name routine cache entry; `function`/`procedure` are `Some(resolution)`
/// once that kind has been looked up under `generation` (inner `None` = the
/// routine does not exist — negative results are cached too).
pub(crate) struct RoutineCacheEntry {
    pub(crate) generation: u64,
    pub(crate) database_id: u64,
    pub(crate) function: Option<Option<CachedRoutine>>,
    pub(crate) procedure: Option<Option<CachedRoutine>>,
}

// Keep field identities separate from scalar-variable type keys. A quoted
// field may contain dots or differ from another field only by letter case.
fn routine_record_field_type_prefix(target: &str) -> String {
    format!(
        "\0bicdb:record-field-type:{}:",
        serde_json::to_string(&normalized_object_name_ref(target).to_ascii_lowercase())
            .expect("identifier JSON")
    )
}

pub(crate) fn routine_record_field_type_key(target: &str, column: &str) -> String {
    format!(
        "{}{}",
        routine_record_field_type_prefix(target),
        serde_json::to_string(column).expect("column JSON")
    )
}

impl RoutineFrame {
    #[allow(dead_code)]
    pub(crate) fn new(params: &[RoutineParam], args: &[SqlValue]) -> Result<Self> {
        let symbol_names = routine_symbol_names_for_params(params);
        Self::new_with_symbols(params, args, &symbol_names)
    }

    pub(crate) fn new_with_symbols(
        params: &[RoutineParam],
        args: &[SqlValue],
        symbol_names: &[String],
    ) -> Result<Self> {
        let template = RoutineFrameTemplate::build(params, symbol_names);
        Self::from_template(&template, args)
    }

    /// A frame for one call, from the routine's shared template.
    pub(crate) fn from_template(
        template: &RoutineFrameTemplate,
        args: &[SqlValue],
    ) -> Result<Self> {
        let slot_count = template.slot_names.len();
        let mut frame = Self {
            last_sql_row_count: 0,
            oracle_statement_rollback: false,
            oracle_procedural_evaluation: false,
            active_exception: None,
            oracle_error_diagnostics: None,
            assignment_types: Arc::clone(&template.assignment_types),
            registered_assignment_types: FxHashMap::default(),
            oracle_dates: template.oracle_dates.clone(),
            values: Arc::new(BTreeMap::new()),
            slot_values: std::rc::Rc::new(vec![SqlValue::Null; slot_count]),
            slot_names: Arc::clone(&template.slot_names),
            slot_ids: Arc::clone(&template.slot_ids),
            values_dirty: false,
            dirty_slots: vec![false; slot_count],
            full_resync: true,
            positional: args.to_vec(),
            template_parameters: Arc::clone(&template.params),
            trigger_record_variables: false,
            alias_ids: FxHashMap::default(),
            alias_values: Vec::new(),
            output_names: Vec::new(),
            cursors: BTreeMap::new(),
            returned_set: None,
            context_label: None,
            lines: None,
            context_attached: false,
        };

        let mut input_idx = 0usize;
        for param in template.params.iter() {
            let value = match param.mode {
                RoutineArgMode::In | RoutineArgMode::InOut => {
                    let value = args
                        .get(input_idx)
                        .cloned()
                        .map(Ok)
                        .or_else(|| param.default_expr.as_ref().map(eval_constant_expr))
                        .unwrap_or_else(|| {
                            Err(SqlError::InvalidSql(format!(
                                "stored routine argument {} is missing",
                                input_idx + 1
                            )))
                        })?;
                    if input_idx >= frame.positional.len() {
                        frame.positional.push(value.clone());
                    }
                    input_idx += 1;
                    value
                }
                RoutineArgMode::Out => SqlValue::Null,
            };
            let value = if frame
                .oracle_dates
                .as_ref()
                .is_some_and(|dates| dates.contains(&param.positional_key))
            {
                let value = crate::pg_scalar_extra::oracle_date_coerce(value)?;
                if matches!(param.mode, RoutineArgMode::In | RoutineArgMode::InOut) {
                    frame.positional[input_idx - 1] = value.clone();
                }
                value
            } else {
                value
            };
            match &param.name {
                Some(name) => {
                    frame.set_known(&param.positional_key, value.clone());
                    frame.set(name, value);
                }
                None => frame.set_known(&param.positional_key, value),
            }
        }
        frame.output_names = template.output_names.clone();
        Ok(frame)
    }

    pub(crate) fn bind_registered_assignment_types(&mut self, db: &BicDb) -> Result<()> {
        self.registered_assignment_types.clear();
        for (name, schema) in self.assignment_types.iter() {
            if pg_type_oid_by_name(&schema.pg_type).is_some() {
                continue;
            }
            if let Some(user_type) = routine_user_type_column(db, &schema.pg_type)? {
                self.registered_assignment_types
                    .insert(name.clone(), user_type);
            }
        }
        Ok(())
    }

    /// A record loop variable's fields take the types of the query's
    /// columns (`rec.field` compares as its column's type, not as text).
    /// Field keys retain quoted identity separately from scalar variable names.
    pub(crate) fn set_record_field_types(
        &mut self,
        target: &str,
        columns: &[String],
        types: &[Option<String>],
    ) {
        let prefix = routine_record_field_type_prefix(target);
        let fields = columns
            .iter()
            .zip(types)
            .filter_map(|(column, pg_type)| {
                Some((
                    routine_record_field_type_key(target, column),
                    pg_type.as_ref()?.clone(),
                ))
            })
            .collect::<BTreeMap<_, _>>();
        let current = self
            .assignment_types
            .iter()
            .filter(|(name, _)| name.starts_with(&prefix))
            .map(|(name, kind)| (name.clone(), kind.pg_type.clone()))
            .collect::<BTreeMap<_, _>>();
        if current == fields {
            return;
        }
        let types = Arc::make_mut(&mut self.assignment_types);
        types.retain(|name, _| !name.starts_with(&prefix));
        for (key, pg_type) in fields {
            types.insert(
                key,
                RoutineTypeSchema {
                    pg_type,
                    type_modifier: None,
                },
            );
        }
    }

    pub(crate) fn clear_record_field_types(&mut self, target: &str) {
        let prefix = routine_record_field_type_prefix(target);
        if self
            .assignment_types
            .keys()
            .any(|name| name.starts_with(&prefix))
        {
            Arc::make_mut(&mut self.assignment_types).retain(|name, _| !name.starts_with(&prefix));
        }
    }

    /// A query FOR target can be a scalar, or a record receiving the whole row.
    /// Do not infer that distinction from the value: both start as NULL, and a
    /// JSON scalar may itself contain an object. Undeclared implicit loop records
    /// (including Oracle cursor records) retain the existing record behavior.
    pub(crate) fn query_loop_target_is_scalar(&self, name: &str) -> bool {
        fn is_row_type(kind: &UserTypeColumnSchema) -> bool {
            if kind.array {
                return false;
            }
            match &kind.kind {
                UserTypeKind::Composite { .. } => true,
                UserTypeKind::Domain { base_user_type, .. } => {
                    base_user_type.as_deref().is_some_and(is_row_type)
                }
                _ => false,
            }
        }
        let key = normalized_object_name_ref(name);
        if let Some(kind) = self.registered_assignment_types.get(key.as_ref()) {
            return !is_row_type(kind);
        }
        self.assignment_types
            .get(key.as_ref())
            .is_some_and(|schema| {
                !matches!(schema.pg_type.as_str(), "record" | "trigger" | "void")
                    && pg_type_oid_by_name(&schema.pg_type).is_some()
            })
    }

    pub(crate) fn query_loop_target_is_text(&self, name: &str) -> bool {
        let key = normalized_object_name_ref(name);
        let data_type = self
            .registered_assignment_types
            .get(key.as_ref())
            .map(UserTypeColumnSchema::information_schema_scalar_data_type)
            .or_else(|| {
                self.assignment_types
                    .get(key.as_ref())
                    .map(|schema| information_schema_builtin_data_type(&schema.pg_type))
            });
        matches!(
            data_type.as_deref(),
            Some("text" | "character varying" | "character" | "name")
        )
    }

    /// User-visible assignment checks the declared type before changing a slot.
    /// Internal values such as FOUND continue to use the raw frame setters.
    pub(crate) fn assign(&mut self, name: &str, value: SqlValue) -> Result<()> {
        if let Some((root, path)) = name.split_once('.') {
            let mut row = self.get(root);
            if matches!(&row, SqlValue::Json(json) if json.is_object()) {
                let SqlValue::Json(json) = &mut row else {
                    unreachable!()
                };
                let mut field = std::sync::Arc::make_mut(json);
                for part in path.split('.') {
                    let object = field.as_object_mut().ok_or_else(|| {
                        SqlError::InvalidSql(format!(
                            "routine assignment {name} traverses a non-record value"
                        ))
                    })?;
                    let key = object
                        .keys()
                        .find(|key| key.eq_ignore_ascii_case(part))
                        .cloned()
                        .ok_or_else(|| {
                            SqlError::InvalidSql(format!("record {root} has no field {part}"))
                        })?;
                    field = object.get_mut(&key).expect("existing field");
                }
                *field = sql_value_to_json(value);
                self.set(root, row);
                return Ok(());
            }
            if root.eq_ignore_ascii_case("new") || root.eq_ignore_ascii_case("old") {
                return Err(SqlError::InvalidSql(format!(
                    "routine assignment {name} requires a record"
                )));
            }
        }
        let key = normalized_object_name_ref(name);
        let value = if self
            .oracle_dates
            .as_ref()
            .is_some_and(|dates| dates.contains(key.as_ref()))
        {
            crate::pg_scalar_extra::oracle_date_coerce(value)?
        } else {
            value
        };
        let value = if let Some(user_type) = self.registered_assignment_types.get(key.as_ref()) {
            cast_value_to_user_type(value, user_type)?
        } else {
            match self.assignment_types.get(key.as_ref()) {
                Some(schema) => coerce_routine_assignment(value, schema)?,
                None => value,
            }
        };
        self.set(name, value);
        Ok(())
    }

    /// `set` for a key that is already normalized (template keys).
    fn set_known(&mut self, key: &str, value: SqlValue) {
        if let Some(id) = self.slot_ids.get(key).copied() {
            if let Some(slot) = std::rc::Rc::make_mut(&mut self.slot_values).get_mut(id.0) {
                *slot = value;
                if let Some(dirty) = self.dirty_slots.get_mut(id.0) {
                    *dirty = true;
                }
                self.values_dirty = true;
                return;
            }
        }
        self.set(key, value);
    }

    pub(crate) fn link_named_parameters(&mut self) {
        let parameters = Arc::clone(&self.template_parameters);
        for parameter in parameters.iter() {
            if let Some(name) = parameter.name.as_deref() {
                self.link_alias(name, &parameter.positional_key);
            }
        }
    }

    pub(crate) fn bind_parameter_alias(&mut self, name: &str, position: usize) -> Result<()> {
        let target = format!("${position}");
        if !self.slot_ids.contains_key(&target) {
            return Err(SqlError::data_exception_public(
                "42704",
                format!("variable \"{target}\" does not exist"),
                None,
            ));
        }
        self.link_alias(name, &target);
        Ok(())
    }

    fn link_alias(&mut self, name: &str, target: &str) {
        let id = if let Some(&id) = self.alias_ids.get(target) {
            id
        } else {
            let id = self.alias_values.len();
            self.alias_values.push(self.get(target));
            self.alias_ids.insert(target.to_owned(), id);
            id
        };
        self.alias_ids.insert(name.to_owned(), id);
        self.set_unaliased(name, self.alias_values[id].clone());
    }

    pub(crate) fn bind_trigger_record_alias(&mut self, name: &str, target: &str) -> Result<()> {
        if !self.trigger_record_variables || self.oracle_procedural_evaluation {
            return Err(SqlError::data_exception_public(
                "42704",
                format!("variable \"{target}\" does not exist"),
                None,
            ));
        }
        self.link_alias(name, target);
        let target_prefix = routine_record_field_type_prefix(target);
        let alias_prefix = routine_record_field_type_prefix(name);
        let field_types = self
            .assignment_types
            .iter()
            .filter_map(|(field, kind)| {
                Some((
                    format!("{alias_prefix}{}", field.strip_prefix(&target_prefix)?),
                    kind.clone(),
                ))
            })
            .collect::<Vec<_>>();
        Arc::make_mut(&mut self.assignment_types).extend(field_types);
        Ok(())
    }

    pub(crate) fn set(&mut self, name: &str, value: SqlValue) {
        let key = normalized_object_name_ref(name);
        if let Some(&id) = self.alias_ids.get(key.as_ref()) {
            self.alias_values[id] = value.clone();
            // Bound expression ids remain fixed. Mirror the value into each
            // visible name's slot so reads work through either name.
            let names: Vec<_> = self
                .alias_ids
                .iter()
                .filter(|(_, binding)| **binding == id)
                .map(|(name, _)| name.clone())
                .collect();
            for name in names {
                self.set_unaliased(&name, value.clone());
            }
        } else {
            self.set_unaliased(&key, value);
        }
    }

    pub(crate) fn set_unaliased(&mut self, key: &str, value: SqlValue) {
        // Inline slot write (not set_slot_by_key) so the hot path moves the
        // value instead of cloning it for a fallback that rarely runs.
        if let Some(id) = self.slot_ids.get(key).copied() {
            if let Some(slot) = std::rc::Rc::make_mut(&mut self.slot_values).get_mut(id.0) {
                *slot = value;
                if let Some(dirty) = self.dirty_slots.get_mut(id.0) {
                    *dirty = true;
                }
                self.values_dirty = true;
                return;
            }
        }
        self.sync_values();
        #[cfg(test)]
        SQL_ROUTINE_FRAME_MAP_SYNCS.with(|syncs| *syncs.borrow_mut() += 1);
        Arc::make_mut(&mut self.values).insert(key.to_owned(), value);
    }

    pub(crate) fn set_slot_by_key(&mut self, key: &str, value: SqlValue) -> bool {
        if let Some(id) = self.slot_ids.get(key).copied() {
            if let Some(slot) = std::rc::Rc::make_mut(&mut self.slot_values).get_mut(id.0) {
                *slot = value;
                if let Some(dirty) = self.dirty_slots.get_mut(id.0) {
                    *dirty = true;
                }
                return true;
            }
        }
        false
    }

    pub(crate) fn slot_values(&self) -> &[SqlValue] {
        &self.slot_values
    }

    /// The frame's slot layout and current values, shared with the engine for
    /// the duration of an embedded statement: bound expressions resolve
    /// routine variables to slot ids and read the values in place, instead
    /// of the per-statement snapshot of the string-keyed map.
    pub(crate) fn slot_binding(&self) -> crate::engine::RoutineSlotBinding {
        crate::engine::RoutineSlotBinding {
            oracle_procedural_evaluation: self.oracle_procedural_evaluation,
            ids: Arc::clone(&self.slot_ids),
            values: std::rc::Rc::clone(&self.slot_values),
            types: Arc::clone(&self.assignment_types),
        }
    }

    pub(crate) fn slot_value_by_key(&self, key: &str) -> Option<SqlValue> {
        let value = self
            .slot_ids
            .get(key)
            .and_then(|id| self.slot_values.get(id.0))
            .cloned();
        #[cfg(test)]
        if matches!(&value, Some(SqlValue::Json(json)) if json.is_array()) {
            SQL_ROUTINE_SLOT_ARRAY_CLONES.with(|clones| *clones.borrow_mut() += 1);
        }
        value
    }

    pub(crate) fn sync_values(&mut self) {
        if !self.values_dirty {
            return;
        }
        #[cfg(test)]
        SQL_ROUTINE_FRAME_MAP_SYNCS.with(|syncs| *syncs.borrow_mut() += 1);
        let values = Arc::make_mut(&mut self.values);
        if self.full_resync {
            // First materialization: populate every slot so the string-keyed
            // map mirrors the slots, then switch to incremental updates.
            for (key, value) in self.slot_names.iter().zip(self.slot_values.iter()) {
                values.insert(key.clone(), value.clone());
            }
            self.full_resync = false;
            for dirty in self.dirty_slots.iter_mut() {
                *dirty = false;
            }
        } else {
            for (id, dirty) in self.dirty_slots.iter_mut().enumerate() {
                if *dirty {
                    values.insert(self.slot_names[id].clone(), self.slot_values[id].clone());
                    *dirty = false;
                }
            }
        }
        self.values_dirty = false;
    }

    pub(crate) fn materialized_values(&mut self) -> Arc<BTreeMap<String, SqlValue>> {
        self.sync_values();
        if !self.oracle_statement_rollback {
            if let Some(error) = &self.active_exception {
                // PostgreSQL exposes these diagnostics only while a handler
                // runs. Keep them outside the persistent frame so nested
                // handlers restore the outer error and no value leaks out.
                let mut values = (*self.values).clone();
                values.insert("sqlstate".into(), SqlValue::String(error.sqlstate().into()));
                values.insert("sqlerrm".into(), SqlValue::String(error.to_string()));
                return Arc::new(values);
            }
        }
        self.values.clone()
    }

    pub(crate) fn collection_schema(
        &self,
        name: &str,
    ) -> Option<&oracle::collections::CollectionSchema> {
        let user_type = self
            .registered_assignment_types
            .get(normalized_object_name_ref(name).as_ref())?;
        if user_type.array {
            return None;
        }
        match &user_type.kind {
            UserTypeKind::Domain {
                oracle_collection, ..
            } => oracle_collection.as_ref(),
            _ => None,
        }
    }

    pub(crate) fn set_array_element(
        &mut self,
        name: &str,
        offset: usize,
        value: SqlValue,
    ) -> Result<()> {
        let key = normalized_object_name_ref(name);
        let value = if let Some(collection) = self.collection_schema(name) {
            if offset >= oracle::collections::count(&self.get(name))? {
                return Err(oracle::errors::database_error(
                    -6533,
                    "2202E",
                    "collection subscript is beyond count",
                ));
            }
            oracle::collections::assignment_element(value, collection)?
        } else {
            match self.assignment_types.get(key.as_ref()) {
                Some(schema) => {
                    let element_type = schema.pg_type.strip_suffix("[]").ok_or_else(|| {
                        SqlError::InvalidSql(format!(
                            "cannot assign array element on non-array routine variable {name}"
                        ))
                    })?;
                    let value = cast_value_to_pg_type_fast(value, element_type)?;
                    apply_pg_type_modifier_with_context(
                        value,
                        element_type,
                        schema.type_modifier.as_ref(),
                        false,
                    )?
                }
                None => value,
            }
        };
        if self.alias_ids.contains_key(key.as_ref()) {
            let mut array = self.get(name);
            routine_array_set_value(name, &mut array, offset, value)?;
            self.set(name, array);
            return Ok(());
        }
        if let Some(id) = self.slot_ids.get(key.as_ref()).copied() {
            if let Some(slot) = std::rc::Rc::make_mut(&mut self.slot_values).get_mut(id.0) {
                routine_array_set_value(name, slot, offset, value)?;
                self.values_dirty = true;
                if let Some(dirty) = self.dirty_slots.get_mut(id.0) {
                    *dirty = true;
                }
                return Ok(());
            }
        }
        self.sync_values();
        #[cfg(test)]
        SQL_ROUTINE_FRAME_MAP_SYNCS.with(|syncs| *syncs.borrow_mut() += 1);
        let values = Arc::make_mut(&mut self.values);
        let slot = values.entry(key.into_owned()).or_insert(SqlValue::Null);
        routine_array_set_value(name, slot, offset, value)?;
        Ok(())
    }

    pub(crate) fn get(&self, name: &str) -> SqlValue {
        let key = normalized_object_name_ref(name);
        self.slot_value_by_key(&key)
            .or_else(|| routine_var_from_name(&self.values, name))
            .unwrap_or(SqlValue::Null)
    }
}

impl RoutineFrameTemplate {
    pub(crate) fn build(params: &[RoutineParam], symbol_names: &[String]) -> Self {
        Self::build_with_declarations(params, symbol_names, &[])
    }

    pub(crate) fn build_with_declarations(
        params: &[RoutineParam],
        symbol_names: &[String],
        declarations: &[RoutineDecl],
    ) -> Self {
        let mut assignment_types = FxHashMap::default();
        let mut oracle_dates = FxHashSet::default();
        for param in params {
            if let Some(schema) = &param.type_schema {
                assignment_types.insert(format!("${}", param.index + 1), schema.clone());
                if let Some(name) = &param.name {
                    assignment_types.insert(normalize_object_name(name), schema.clone());
                }
            }
            if param.oracle_date {
                oracle_dates.insert(format!("${}", param.index + 1));
                if let Some(name) = &param.name {
                    oracle_dates.insert(normalize_object_name(name));
                }
            }
        }
        for declaration in declarations {
            match declaration {
                RoutineDecl::Variable {
                    name,
                    pg_type: Some(pg_type),
                    type_modifier,
                    oracle_date,
                    ..
                } => {
                    assignment_types.insert(
                        normalize_object_name(name),
                        RoutineTypeSchema {
                            pg_type: pg_type.clone(),
                            type_modifier: type_modifier.clone(),
                        },
                    );
                    if *oracle_date {
                        oracle_dates.insert(normalize_object_name(name));
                    }
                }
                RoutineDecl::Alias { name, position } => {
                    if let Some(schema) = assignment_types.get(&format!("${position}")).cloned() {
                        assignment_types.insert(normalize_object_name(name), schema);
                    }
                    if oracle_dates.contains(&format!("${position}")) {
                        oracle_dates.insert(normalize_object_name(name));
                    }
                }
                _ => {}
            }
        }
        let mut slot_ids = FxHashMap::default();
        let mut slot_names = Vec::new();
        for name in symbol_names
            .iter()
            .map(String::as_str)
            .chain(std::iter::once(ROUTINE_FOUND_VAR))
        {
            let key = normalize_object_name(name);
            if key.is_empty() || slot_ids.contains_key(&key) {
                continue;
            }
            slot_ids.insert(key.clone(), VarId(slot_names.len()));
            slot_names.push(key);
        }
        let mut output_names = Vec::new();
        let mut template_params = Vec::with_capacity(params.len());
        for param in params {
            if matches!(param.mode, RoutineArgMode::Out | RoutineArgMode::InOut) {
                let name = param
                    .name
                    .clone()
                    .unwrap_or_else(|| format!("arg{}", param.index + 1));
                output_names.push(normalize_object_name(&name));
            }
            template_params.push(RoutineFrameTemplateParam {
                positional_key: format!("${}", param.index + 1),
                name: param.name.clone(),
                mode: param.mode,
                default_expr: param.default_expr.clone(),
            });
        }
        Self {
            assignment_types: Arc::new(assignment_types),
            oracle_dates: if oracle_dates.is_empty() {
                None
            } else {
                Some(Arc::new(oracle_dates))
            },
            slot_names: Arc::new(slot_names),
            slot_ids: Arc::new(slot_ids),
            params: Arc::new(template_params),
            output_names,
        }
    }
}

/// PL/pgSQL assigns a string-category value to an integer variable through
/// the integer type's input function (an I/O conversion): text `'34.5'` is
/// invalid input, while numeric `34.5` rounds.
pub(crate) fn routine_string_source_assignment(
    frame: &RoutineFrame,
    target: &RoutineAssignmentTarget,
    source: &Expr,
    value: SqlValue,
) -> Result<SqlValue> {
    // Routines of the other dialect keep their own implicit conversions.
    if frame.oracle_procedural_evaluation || frame.oracle_statement_rollback {
        return Ok(value);
    }
    let RoutineAssignmentTarget::Variable(name) = target else {
        return Ok(value);
    };
    let Some(target_type) = frame
        .assignment_types
        .get(normalized_object_name_ref(name).as_ref())
        .map(|schema| schema.pg_type.as_str())
        .filter(|pg_type| matches!(*pg_type, "int2" | "int4" | "int8"))
    else {
        return Ok(value);
    };
    let source_type = routine_expr_source_type(frame, source);
    match string_source_cast_value(&value, source_type.as_deref(), target_type) {
        Some(result) => result,
        None => Ok(value),
    }
}

/// The type of a routine expression: a variable's declared type, else the
/// expression typer's answer.
fn routine_expr_source_type(frame: &RoutineFrame, expr: &Expr) -> Option<String> {
    match expr {
        Expr::Nested(inner) => routine_expr_source_type(frame, inner),
        Expr::Identifier(ident) => frame
            .assignment_types
            .get(normalized_object_name_ref(&ident.value).as_ref())
            .map(|schema| schema.pg_type.clone())
            .or_else(|| projected_expr_pg_type(expr, None)),
        _ if is_string_literal_expr(expr) => Some("unknown".to_string()),
        _ => projected_expr_pg_type(expr, None),
    }
}

pub(crate) fn coerce_routine_assignment(
    value: SqlValue,
    schema: &RoutineTypeSchema,
) -> Result<SqlValue> {
    if oracle::lobs::is_modifier(schema.type_modifier.as_ref()) {
        return oracle::lobs::coerce(value);
    }
    if matches!(schema.pg_type.as_str(), "record" | "trigger" | "void") {
        return Ok(value);
    }
    let value = cast_value_to_pg_type_fast(value, &schema.pg_type)?;
    apply_pg_type_modifier_with_context(
        value,
        &schema.pg_type,
        schema.type_modifier.as_ref(),
        false,
    )
}

pub(crate) fn routine_array_set_value(
    name: &str,
    slot: &mut SqlValue,
    offset: usize,
    value: SqlValue,
) -> Result<()> {
    let current = std::mem::replace(slot, SqlValue::Null);
    let mut array = match current {
        SqlValue::Null => Vec::new(),
        SqlValue::Json(json) if json.is_array() => match SqlValue::into_json_value(json) {
            JsonValue::Array(values) => values,
            _ => unreachable!("checked array"),
        },
        SqlValue::String(text) => {
            let Some(values) = pg_int_vector_values(&text) else {
                *slot = SqlValue::String(text);
                return Err(SqlError::InvalidSql(format!(
                    "cannot assign array element on non-array routine variable {name}"
                )));
            };
            values.into_iter().map(sql_value_to_json).collect()
        }
        other => {
            *slot = other;
            return Err(SqlError::InvalidSql(format!(
                "cannot assign array element on non-array routine variable {name}"
            )));
        }
    };
    if array.len() <= offset {
        array.resize(offset + 1, JsonValue::Null);
    }
    array[offset] = sql_value_to_json(value);
    *slot = SqlValue::Json(JsonValue::Array(array).into());
    Ok(())
}

/// The implicit plpgsql FOUND variable, kept as an ordinary frame variable so
/// `IF NOT FOUND` resolves through the same routine-variable lookup as any
/// declared name. Routine variables shadow columns inside a body, exactly as
/// they do in PostgreSQL.
pub(crate) const ROUTINE_FOUND_VAR: &str = "found";

/// FOUND semantics for a bare SQL statement inside a routine: rows returned,
/// or a command tag reporting at least one affected row ("UPDATE 2",
/// "INSERT 0 1", "DELETE 1"). `INSERT ... ON CONFLICT DO NOTHING` that skips
/// its row reports "INSERT 0 0" and therefore FOUND = false, which is what
/// posting-rule idempotency keys on.
pub(crate) fn sql_result_found(result: &SqlResult) -> bool {
    if !result.rows.is_empty() {
        return true;
    }
    result
        .command_tag
        .as_deref()
        .and_then(|tag| tag.rsplit(' ').next())
        .and_then(|count| count.parse::<i64>().ok())
        .is_some_and(|count| count > 0)
}

pub(crate) fn assign_routine_targets(
    frame: &mut RoutineFrame,
    targets: &[String],
    row: Option<&Vec<SqlValue>>,
) -> Result<()> {
    assign_routine_targets_with_columns(frame, targets, &[], &[], row.cloned())
}

/// Column-aware INTO assignment. A declared record, including a one-column
/// record, or one target receiving a multi-column row gets a JSON object keyed by
/// the result's column names, so `rowvar.field` afterwards resolves through
/// the same dotted-path lookup NEW/OLD use. Multiple targets stay positional
/// scalars, exactly as before.
pub(crate) fn assign_routine_targets_with_columns(
    frame: &mut RoutineFrame,
    targets: &[String],
    columns: &[String],
    types: &[Option<String>],
    row: Option<Vec<SqlValue>>,
) -> Result<()> {
    if row.is_none() && plpgsql_into_no_data_enabled() {
        return Err(SqlError::NoDataFound);
    }
    let declared_record = targets.len() == 1
        && frame
            .assignment_types
            .get(&normalize_object_name(&targets[0]))
            .is_some_and(|schema| schema.pg_type.eq_ignore_ascii_case("record"));
    if targets.len() == 1 && (columns.len() > 1 || (declared_record && !columns.is_empty())) {
        let value = match row.as_ref() {
            Some(row) => SqlValue::Json(
                JsonValue::Object(
                    columns
                        .iter()
                        .zip(row.iter())
                        .map(|(column, value)| {
                            (column.clone(), crate::jsonb::sql_value_to_json(value))
                        })
                        .collect(),
                )
                .into(),
            ),
            None => SqlValue::Null,
        };
        frame.assign(&targets[0], value)?;
        if !frame.oracle_procedural_evaluation {
            frame.set_record_field_types(&targets[0], columns, types);
        }
        return Ok(());
    }
    assign_routine_targets_owned_nullable(frame, targets, row)?;
    Ok(())
}

/// INTO consumes the SQL result, so move scalar and array values into the frame
/// rather than deep-cloning them immediately before their result row is dropped.
pub(crate) fn assign_routine_targets_owned_nullable(
    frame: &mut RoutineFrame,
    targets: &[String],
    row: Option<Vec<SqlValue>>,
) -> Result<()> {
    let mut values = row.into_iter().flatten();
    for target in targets {
        frame.assign(target, values.next().unwrap_or(SqlValue::Null))?;
    }
    Ok(())
}

pub(crate) fn assign_routine_targets_nullable(
    frame: &mut RoutineFrame,
    targets: &[String],
    row: Option<&Vec<SqlValue>>,
) -> Result<()> {
    for (idx, target) in targets.iter().enumerate() {
        let value = row
            .and_then(|row| row.get(idx))
            .cloned()
            .unwrap_or(SqlValue::Null);
        frame.assign(target, value)?;
    }
    Ok(())
}

pub(crate) fn delete_role_record(db: &mut BicDb, name: &str) -> Result<()> {
    match db.delete(ROLE_COLLECTION, &normalize_role_name(name)) {
        Ok(_) | Err(BicDbError::CollectionNotFound(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Maximum expression nesting depth accepted from a parsed statement, from
/// `BICDB_MAX_EXPRESSION_DEPTH` (default 500). A deeply nested expression —
/// e.g. `SELECT 1+1+1+…+1` with thousands of terms — parses iteratively into a
/// deep AST, but every later pass (the precedence-repair visitor, the recursive
/// evaluator, even the AST's own Drop) recurses over it and overflows the
/// thread stack, which aborts the WHOLE PROCESS. Any authenticated role could
/// crash the server with one query; this bound refuses it first.
pub(crate) fn max_expression_depth() -> usize {
    static LIMIT: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *LIMIT.get_or_init(|| {
        std::env::var("BICDB_MAX_EXPRESSION_DEPTH")
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
            .filter(|depth| *depth > 0)
            .unwrap_or(500)
    })
}

/// Maximum TOTAL expression nodes accepted across a parsed statement, from
/// `BICDB_MAX_EXPRESSION_NODES` (default 100_000). A flat-but-enormous
/// expression — a 500k-element `IN (...)` list or `ARRAY[...]` literal — is
/// shallow (so the depth guard passes) but drives O(n) planning/evaluation that
/// takes many seconds; this bounds the breadth as well.
pub(crate) fn max_sql_bytes() -> usize {
    static LIMIT: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *LIMIT.get_or_init(|| {
        std::env::var("BICDB_MAX_SQL_BYTES")
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
            .filter(|bytes| *bytes > 0)
            .unwrap_or(16 * 1024 * 1024)
    })
}

pub(crate) fn reject_oversized_sql(sql: &str) -> Result<()> {
    let limit = max_sql_bytes();
    if sql.len() > limit {
        return Err(SqlError::resource_limit(
            "54000",
            format!(
                "SQL statement is {} bytes, over the limit of {limit}; split it or raise                  BICDB_MAX_SQL_BYTES",
                sql.len()
            ),
        ));
    }
    Ok(())
}

pub(crate) fn max_expression_nodes() -> usize {
    static LIMIT: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *LIMIT.get_or_init(|| {
        std::env::var("BICDB_MAX_EXPRESSION_NODES")
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
            .filter(|nodes| *nodes > 0)
            .unwrap_or(100_000)
    })
}

/// Iteratively (heap stack — never recursively, which would itself overflow on
/// a hostile AST) verify that no expression in `statements` nests deeper than
/// the limit. Covers the arithmetic/boolean/cast/parenthesis chains that are the
/// stack-overflow vectors and descends through subqueries.
pub(crate) fn reject_deep_expressions(statements: &[Statement]) -> Result<()> {
    use sqlparser::ast::{Expr, Query, SetExpr};

    let limit = max_expression_depth();
    let node_limit = max_expression_nodes();
    let mut total_nodes: usize = 0;

    // Push every child expression of `expr` onto the DFS stack at depth+1, and
    // queue any nested subquery for its own expression scan.
    fn push_children<'a>(
        expr: &'a Expr,
        depth: usize,
        exprs: &mut Vec<(&'a Expr, usize)>,
        queries: &mut Vec<&'a Query>,
    ) {
        let mut child = |e: &'a Expr| exprs.push((e, depth + 1));
        match expr {
            Expr::BinaryOp { left, right, .. } => {
                child(left);
                child(right);
            }
            Expr::UnaryOp { expr, .. } | Expr::Nested(expr) | Expr::Collate { expr, .. } => {
                child(expr)
            }
            Expr::Cast { expr, .. } => child(expr),
            Expr::IsFalse(e)
            | Expr::IsNotFalse(e)
            | Expr::IsTrue(e)
            | Expr::IsNotTrue(e)
            | Expr::IsNull(e)
            | Expr::IsNotNull(e)
            | Expr::IsUnknown(e)
            | Expr::IsNotUnknown(e) => child(e),
            Expr::IsDistinctFrom(a, b) | Expr::IsNotDistinctFrom(a, b) => {
                child(a);
                child(b);
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                child(expr);
                child(low);
                child(high);
            }
            Expr::Like { expr, pattern, .. }
            | Expr::ILike { expr, pattern, .. }
            | Expr::SimilarTo { expr, pattern, .. } => {
                child(expr);
                child(pattern);
            }
            Expr::InList { expr, list, .. } => {
                child(expr);
                for item in list {
                    child(item);
                }
            }
            Expr::Tuple(items) => {
                for item in items {
                    child(item);
                }
            }
            Expr::Array(array) => {
                for item in &array.elem {
                    child(item);
                }
            }
            Expr::Function(function) => {
                if let sqlparser::ast::FunctionArguments::List(list) = &function.args {
                    for arg in &list.args {
                        let arg_expr = match arg {
                            sqlparser::ast::FunctionArg::Named { arg, .. }
                            | sqlparser::ast::FunctionArg::ExprNamed { arg, .. }
                            | sqlparser::ast::FunctionArg::Unnamed(arg) => arg,
                        };
                        if let sqlparser::ast::FunctionArgExpr::Expr(inner) = arg_expr {
                            child(inner);
                        }
                    }
                }
            }
            Expr::Subquery(query)
            | Expr::Exists {
                subquery: query, ..
            }
            | Expr::InSubquery {
                subquery: query, ..
            } => queries.push(query),
            _ => {}
        }
    }

    // Seed the query worklist from the top-level statements.
    let mut queries: Vec<&Query> = Vec::new();
    for statement in statements {
        match statement {
            Statement::Query(query) => queries.push(query),
            Statement::Insert(insert) => {
                if let Some(source) = &insert.source {
                    queries.push(source);
                }
            }
            _ => {}
        }
    }

    let mut scratch: Vec<(&Expr, usize)> = Vec::new();
    while let Some(query) = queries.pop() {
        // Only Select bodies carry the expression surface we bound; other set
        // expressions (UNION arms) are themselves Queries reached via recursion
        // through `SetExpr`, so unfold them iteratively too.
        let mut bodies: Vec<&SetExpr> = vec![query.body.as_ref()];
        while let Some(body) = bodies.pop() {
            let select = match body {
                SetExpr::Select(select) => select,
                SetExpr::Query(inner) => {
                    queries.push(inner);
                    continue;
                }
                SetExpr::SetOperation { left, right, .. } => {
                    bodies.push(left);
                    bodies.push(right);
                    continue;
                }
                _ => continue,
            };
            // Collect every root expression this Select exposes directly.
            let mut roots: Vec<&Expr> = Vec::new();
            for item in &select.projection {
                match item {
                    sqlparser::ast::SelectItem::UnnamedExpr(expr)
                    | sqlparser::ast::SelectItem::ExprWithAlias { expr, .. } => roots.push(expr),
                    _ => {}
                }
            }
            if let Some(selection) = &select.selection {
                roots.push(selection);
            }
            if let Some(having) = &select.having {
                roots.push(having);
            }
            if let sqlparser::ast::GroupByExpr::Expressions(exprs, _) = &select.group_by {
                roots.extend(exprs.iter());
            }
            for table in &select.from {
                for join in &table.joins {
                    if let sqlparser::ast::JoinOperator::Inner(
                        sqlparser::ast::JoinConstraint::On(on),
                    )
                    | sqlparser::ast::JoinOperator::LeftOuter(
                        sqlparser::ast::JoinConstraint::On(on),
                    )
                    | sqlparser::ast::JoinOperator::RightOuter(
                        sqlparser::ast::JoinConstraint::On(on),
                    )
                    | sqlparser::ast::JoinOperator::FullOuter(
                        sqlparser::ast::JoinConstraint::On(on),
                    ) = &join.join_operator
                    {
                        roots.push(on);
                    }
                }
            }

            // Bound each root expression's depth iteratively.
            for root in roots {
                scratch.clear();
                scratch.push((root, 1));
                while let Some((expr, depth)) = scratch.pop() {
                    total_nodes += 1;
                    if total_nodes > node_limit {
                        return Err(SqlError::resource_limit(
                            "54001",
                            format!(
                                "statement has more than {node_limit} expression nodes;                                  shorten the query (e.g. a smaller IN list or array) or                                  raise BICDB_MAX_EXPRESSION_NODES"
                            ),
                        ));
                    }
                    if depth > limit {
                        return Err(SqlError::resource_limit(
                            "54001",
                            format!(
                                "expression nests deeper than the limit of {limit}; simplify \
                                 the query or raise BICDB_MAX_EXPRESSION_DEPTH"
                            ),
                        ));
                    }
                    push_children(expr, depth, &mut scratch, &mut queries);
                }
            }
        }
    }
    Ok(())
}

/// Maximum parenthesis/bracket nesting accepted in raw SQL, from
/// `BICDB_MAX_PARSE_NESTING_DEPTH` (default 40). Some grammar shapes make
/// sqlparser parse in EXPONENTIAL time as nesting grows — a ~1.3 KB
/// `CAST(CAST(…CAST(1 AS INT)…))` at depth 50 hangs the parser for tens of
/// seconds (a per-connection CPU denial of service on a tiny input), and deep
/// nesting can also overflow the parser stack. This bound rejects such input
/// with a cheap O(len) pre-scan BEFORE `Parser::parse_sql` ever sees it.
pub(crate) fn max_parse_nesting_depth() -> usize {
    static LIMIT: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *LIMIT.get_or_init(|| {
        std::env::var("BICDB_MAX_PARSE_NESTING_DEPTH")
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
            .filter(|depth| *depth > 0)
            .unwrap_or(40)
    })
}

/// Cheap pre-parse guard: scan raw SQL for `(`/`[` nesting deeper than the
/// limit, ignoring parens inside string literals, quoted identifiers,
/// dollar-quoted strings, and comments. Runs before the parser so a
/// pathological nesting cannot make the parser hang or overflow.
pub(crate) fn reject_deep_parse_nesting(sql: &str) -> Result<()> {
    let limit = max_parse_nesting_depth();
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    let mut depth: usize = 0;
    while i < bytes.len() {
        let b = bytes[i];
        match b {
            b'\'' => {
                // single-quoted string; '' is an escaped quote
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                            i += 2;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
            }
            b'"' => {
                // quoted identifier; "" is an escaped quote
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'"' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                            i += 2;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
            }
            b'$' => {
                // dollar-quoted string: $tag$ ... $tag$
                let start = i;
                let mut j = i + 1;
                while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
                    j += 1;
                }
                if j < bytes.len() && bytes[j] == b'$' {
                    let tag = &bytes[start..=j]; // includes both $
                    let mut k = j + 1;
                    let mut closed = false;
                    while k + tag.len() <= bytes.len() {
                        if &bytes[k..k + tag.len()] == tag {
                            i = k + tag.len();
                            closed = true;
                            break;
                        }
                        k += 1;
                    }
                    if !closed {
                        i = bytes.len();
                    }
                    continue;
                }
            }
            b'-' if i + 1 < bytes.len() && bytes[i + 1] == b'-' => {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if i + 1 < bytes.len() && bytes[i + 1] == b'*' => {
                i += 2;
                while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                i += 2;
                continue;
            }
            b'(' | b'[' => {
                depth += 1;
                if depth > limit {
                    return Err(SqlError::resource_limit(
                        "54001",
                        format!(
                            "SQL nests parentheses/brackets deeper than the limit of {limit}; \
                             simplify the query or raise BICDB_MAX_PARSE_NESTING_DEPTH"
                        ),
                    ));
                }
            }
            b')' | b']' => {
                depth = depth.saturating_sub(1);
            }
            _ => {}
        }
        i += 1;
    }
    Ok(())
}

/// Maximum length of a user-supplied regular-expression pattern, from
/// `BICDB_MAX_REGEX_PATTERN_BYTES` (default 8192). Compiling a regex is roughly
/// linear in pattern length but with a large constant: a ~1 MiB pattern such as
/// `(a?)` repeated hundreds of thousands of times takes ~12 s to compile before
/// the engine even reports it invalid — a per-query CPU denial of service any
/// authenticated role can send through `~`, `~*`, or a jsonpath `like_regex`.
pub(crate) fn max_regex_pattern_bytes() -> usize {
    static LIMIT: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *LIMIT.get_or_init(|| {
        std::env::var("BICDB_MAX_REGEX_PATTERN_BYTES")
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
            .filter(|bytes| *bytes > 0)
            .unwrap_or(8192)
    })
}

/// Refuse a regex pattern longer than the limit before it reaches the regex
/// compiler. Callers must also cap compiled size via `RegexBuilder::size_limit`.
pub(crate) fn reject_oversized_regex(pattern: &str) -> Result<()> {
    let limit = max_regex_pattern_bytes();
    if pattern.len() > limit {
        return Err(SqlError::resource_limit(
            "54000",
            format!(
                "regular expression pattern is {} bytes, over the limit of {limit}; \
                 shorten it or raise BICDB_MAX_REGEX_PATTERN_BYTES",
                pattern.len()
            ),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod leading_keyword_tests {
    use super::{leading_keyword_bypasses_raw_probes, leading_sql_keyword};

    #[test]
    fn first_keyword_skips_whitespace_semicolons_and_comments() {
        assert_eq!(leading_sql_keyword("CALL neword(1, 2)"), Some("CALL"));
        assert_eq!(
            leading_sql_keyword("  ;; -- note\n /* c */ update t set a=1"),
            Some("update")
        );
        assert_eq!(leading_sql_keyword("/* unterminated"), None);
        assert_eq!(leading_sql_keyword("   "), None);
        assert_eq!(leading_sql_keyword("$1"), None);
        assert_eq!(leading_sql_keyword("pg_catalog.now()"), Some("pg_catalog"));
    }

    #[test]
    fn only_dml_and_call_bypass_the_raw_probes() {
        for sql in [
            "CALL p()",
            "insert into t values (1)",
            "UPDATE t SET a = 1",
            "delete from t",
        ] {
            assert!(leading_keyword_bypasses_raw_probes(sql), "{sql}");
        }
        for sql in [
            "SELECT 1",
            "CREATE TABLE t (a int)",
            "ANALYZE",
            "VACUUM",
            "RESET all",
            "COMMENT ON TABLE t IS 'x'",
            "DO $$ begin end $$",
            "GRANT SELECT ON t TO r",
            "MERGE MATERIALIZED AGGREGATE PROJECTION p",
            "WITH c AS (SELECT 1) INSERT INTO t SELECT * FROM c",
            "",
        ] {
            assert!(!leading_keyword_bypasses_raw_probes(sql), "{sql}");
        }
    }
}

/// Reserve both row-type identities durably. Catalog hashes can collide,
/// notably for quoted names differing only in case. Reservations survive DROP
/// and rollback, so old type identities cannot be reassigned to a new object.
pub(crate) fn reserve_relation_type_oids(
    db: &mut BicDb,
    namespace: &str,
    name: &str,
) -> Result<(i64, i64)> {
    ensure_user_type_oid_collection(db)?;
    let mut occupied = occupied_user_type_oids(db)?;
    let relation_oids = catalog_relation_oid_set(db)?;
    let namespace = legacy_namespace_oid(namespace);
    let preferred = [
        table_row_type_oid(namespace, name),
        table_row_array_type_oid(namespace, name),
    ];
    let mut allocated = Vec::new();
    for (index, base) in [1_100_000_000_i64, 1_300_000_000].into_iter().enumerate() {
        let mut oid = preferred[index];
        let mut attempts = 0;
        loop {
            let relation = i64::from((oid as u32) ^ 0x4000_0000);
            let relation_conflict = index == 0
                && (relation_oids.contains(&relation)
                    || relation_oids.contains(&primary_index_oid(relation)));
            if !occupied.contains(&oid) && !relation_conflict {
                break;
            }
            attempts += 1;
            if attempts >= 200_000_000 {
                return Err(SqlError::InvalidSql("row type OID space exhausted".into()));
            }
            oid = base + (oid - base + 1) % 200_000_000;
        }
        occupied.insert(oid);
        allocated.push(oid);
    }
    let records = allocated
        .iter()
        .map(|oid| {
            Ok(
                Record::new(format!("oid:{oid}")).with_metadata(serde_json::to_value(
                    UserTypeOidReservation {
                        version: USER_TYPE_OID_ALLOCATOR_VERSION,
                        oid: *oid,
                    },
                )?),
            )
        })
        .collect::<Result<Vec<_>>>()?;
    db.batch_insert(USER_TYPE_OID_COLLECTION, records)?;
    Ok((allocated[0], allocated[1]))
}

/// SQL relation names share one namespace even when their durable storage
/// uses separate catalogs. Index candidates carry their ordinary DDL key and
/// owning table; a concurrent owner carries its exact durable run instead.
pub(crate) enum RelationNamespaceOccupant {
    OtherRelation,
    Indexes(BTreeSet<(String, String)>),
    ConcurrentIndex(bicdb_core::PagedConcurrentSqlIndex),
}

pub(crate) fn relation_namespace_occupant(
    db: &BicDb,
    namespace: &str,
    logical: &str,
) -> Result<Option<RelationNamespaceOccupant>> {
    let temp_namespace = (namespace == "pg_temp")
        .then(crate::search_path::active_temp_schema)
        .flatten();
    let namespace = temp_namespace.as_deref().unwrap_or(match namespace {
        "" => "public",
        "pg_temp" => "pg_temp_",
        namespace => namespace,
    });
    let physical = relation_name_from_parts(&[namespace.into(), logical.into()])?;
    let ordinary_relation = load_schema(db, &physical)?.is_some()
        || load_view(db, &physical)?.is_some()
        || load_sequence(db, &physical)?.is_some()
        || (!is_internal_sql_collection(&physical) && db.has_collection(&physical))
        || crate::foreign_data::foreign_table(db, None, &physical)?.is_some();
    if let Some(index) = resolve_concurrent_sql_index(db, namespace, logical)? {
        if ordinary_relation {
            return Err(SqlError::InvalidSql(format!(
                "relation identity is ambiguous for \"{namespace}.{logical}\""
            )));
        }
        return Ok(Some(RelationNamespaceOccupant::ConcurrentIndex(index)));
    }
    // A relation in an earlier schema shadows every object of the same name
    // further down the path, even when that relation has a different kind.
    if ordinary_relation {
        return Ok(Some(RelationNamespaceOccupant::OtherRelation));
    }
    Ok(
        ordinary_index_names_in_namespace(db, namespace, logical, physical)?
            .map(RelationNamespaceOccupant::Indexes),
    )
}

pub(crate) fn ordinary_index_names_in_namespace(
    db: &BicDb,
    namespace: &str,
    logical: &str,
    physical: String,
) -> Result<Option<BTreeSet<(String, String)>>> {
    let schemas = list_schemas(db)?;
    let views = list_views(db)?;
    let definitions = db.index_definitions();
    // CREATE INDEX may store a qualified index under the encoded
    // relation identity. Keep that exact identity for the later
    // removal; comparing only the visible last identifier misses it.
    let identities = BTreeSet::from([logical.to_string(), physical]);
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
        let primary = schema.primary_key_constraint_name();
        // Generated primary keys of encoded tables retain the encoded table
        // and append the suffix. Encoding the whole SQL index name yields a
        // different key, so resolve this legacy form through its exact owner.
        let derived_primary_matches = primary != logical
            && catalog_display_name(&primary) == logical
            && primary
                .strip_prefix(&default_primary_key_name(&schema.name))
                .is_some_and(|suffix| suffix.bytes().all(|byte| byte.is_ascii_digit()));
        if (derived_primary_matches || identities.contains(&primary))
            && !primary_key_columns_for_schema(schema).is_empty()
        {
            candidates.insert((primary, schema.name.clone()));
        }
        for identity in &identities {
            let storage = sql_index_storage_name(namespace, identity);
            if schema.constraints.iter().any(|constraint| matches!(constraint,
                    ConstraintSchema::Unique { name, .. } | ConstraintSchema::UniqueWithNullPolicy { name, .. } | ConstraintSchema::Exclusion { name, .. } if name == identity))
                || schema.indexes.iter().any(|index| &index.name == identity)
                || definitions.iter().any(|index| index.name == storage && index.collection == schema.name)
            { candidates.insert((identity.clone(), schema.name.clone())); }
        }
    }
    for view in &views {
        if relation_catalog_namespace(db, &view.name)? == namespace {
            for identity in &identities {
                let storage = sql_index_storage_name(namespace, identity);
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
            if index.name == sql_index_storage_name(namespace, logical)
                && !schemas.iter().any(|schema| schema.name == index.collection)
                && !views.iter().any(|view| view.name == index.collection)
            {
                candidates.insert((logical.to_string(), index.collection.clone()));
            }
        }
    }
    Ok((!candidates.is_empty()).then_some(candidates))
}

pub(crate) fn relation_namespace_occupied(
    db: &BicDb,
    namespace: &str,
    physical_or_logical_name: &str,
) -> Result<bool> {
    let logical = logical_relation_name(physical_or_logical_name)
        .unwrap_or_else(|| physical_or_logical_name.to_owned());
    Ok(relation_namespace_occupant(db, namespace, &logical)?.is_some())
}

/// Resolve the SQL owner of a concurrent generation only when its descriptor
/// agrees with the current table OID, namespace, and Core storage identity.
pub(crate) fn resolve_concurrent_sql_index(
    db: &BicDb,
    namespace: &str,
    name: &str,
) -> Result<Option<bicdb_core::PagedConcurrentSqlIndex>> {
    let Some(index) = db.resolve_paged_concurrent_sql_index(namespace, name)? else {
        return Ok(None);
    };
    let schema = load_schema(db, &index.definition.collection)?;
    validate_concurrent_sql_index_identity(&index, schema.as_ref())?;
    Ok(Some(index))
}

pub(crate) fn validate_concurrent_sql_index_identity(
    index: &bicdb_core::PagedConcurrentSqlIndex,
    schema: Option<&TableSchema>,
) -> Result<()> {
    let namespace = &index.identity.schema_name;
    let name = &index.identity.index_name;
    if i64::from(index.identity.index_oid) != secondary_index_oid(namespace, name)
        || index.definition.name != sql_index_storage_name(namespace, name)
        || !schema.is_some_and(|schema| {
            let schema_name = if schema.schema_name.is_empty() {
                "public"
            } else {
                &schema.schema_name
            };
            schema.name == index.definition.collection
                && schema_name == namespace
                && table_relation_oid(schema) == i64::from(index.identity.table_oid)
        })
    {
        return Err(SqlError::InvalidSql(
            "concurrent index no longer matches its bound SQL relation identity".into(),
        ));
    }
    Ok(())
}

// Metadata only: allocating an identifier must not scan user table contents.
pub(crate) fn catalog_relation_oid_set(db: &BicDb) -> Result<BTreeSet<i64>> {
    let schemas = relation_schemas(db)?;
    let table_oids = table_oids(db);
    let mut occupied = table_oids.values().copied().collect::<BTreeSet<_>>();
    if db.has_collection(crate::foreign_data::FOREIGN_DATA_COLLECTION) {
        occupied.extend(
            crate::foreign_data::load_foreign_catalog(db, None)?
                .tables
                .iter()
                .map(|table| table.oid),
        );
    }
    occupied.extend(
        db.paged_concurrent_sql_index_oids()?
            .into_iter()
            .map(i64::from),
    );
    for schema in &schemas {
        if !primary_key_columns_for_schema(schema).is_empty() {
            if let Some(oid) = table_oids.get(&schema.name) {
                occupied.insert(primary_index_oid(*oid));
            }
        }
    }
    for index in catalog_indexes(&schemas, db) {
        occupied.insert(secondary_index_oid(&index.schema_name, &index.name));
    }
    for sequence in list_sequences(db)? {
        occupied.insert(sequence_oid(&sequence.name));
    }
    for user_type in list_user_types(db)? {
        if let UserTypeKind::Composite { relation_oid, .. } = user_type.kind {
            occupied.insert(relation_oid);
        }
    }
    Ok(occupied)
}
pub(crate) fn require_unused_relation_oid(db: &BicDb, oid: i64) -> Result<()> {
    if catalog_relation_oid_set(db)?.contains(&oid) {
        return Err(SqlError::InvalidSql(format!(
            "catalog relation OID {oid} collides with an existing object"
        )));
    }
    Ok(())
}

/// Native schema enforcement state, separate from PostgreSQL's declared
/// pg_constraint.conenforced flag (which trigger switches do not change).
pub(crate) fn referential_checks_enabled(db: &BicDb, args: &[SqlValue]) -> Result<SqlValue> {
    if args.len() != 1 {
        return Err(SqlError::InvalidSql(
            "bicdb_referential_checks_enabled requires a relation name".into(),
        ));
    }
    if matches!(args[0], SqlValue::Null) {
        return Ok(SqlValue::Null);
    }
    let text = args[0].to_cell();
    let mut parser = Parser::new(&PostgreSqlDialect {})
        .try_with_sql(&text)
        .map_err(|error| SqlError::InvalidSql(error.to_string()))?;
    let name = parser
        .parse_object_name(false)
        .map_err(|error| SqlError::InvalidSql(error.to_string()))?;
    if parser.peek_token().token != Token::EOF {
        return Err(SqlError::InvalidSql(
            "unexpected suffix in relation name".into(),
        ));
    }
    let relation = relation_name(&name)?;
    Ok(load_schema(db, &relation)?
        .map(|schema| SqlValue::Bool(!schema.referential_checks_disabled))
        .unwrap_or(SqlValue::Null))
}

#[cfg(test)]
mod referential_checks_tests {
    use super::*;
    fn run(db: &mut BicDb, profile: &str, sql: &str) -> SqlResult {
        let sql = if oracle::is_oracle_profile(profile) {
            oracle::lower_session_sql(db, sql, profile, None, "bicdb").unwrap()
        } else {
            sql.into()
        };
        SqlSession::new(db).execute(&sql).unwrap()
    }
    #[test]
    fn table_enforcement_state_is_distinct_from_declared_constraint_enforcement() {
        for profile in [oracle::POSTGRES_PROFILE, oracle::ORACLE_PREVIEW_PROFILE] {
            let root = tempfile::tempdir().unwrap();
            let mut db = BicDb::open(root.path()).unwrap();
            oracle::ensure_database_profile(&mut db, profile).unwrap();
            for sql in [
                r#"CREATE SCHEMA "Mixed.Schema""#,
                r#"CREATE TABLE "Mixed.Schema"."P"("ID" INTEGER PRIMARY KEY)"#,
                r#"CREATE TABLE "Mixed.Schema"."C"("ID" INTEGER PRIMARY KEY,"PID" INTEGER,CONSTRAINT "FK" FOREIGN KEY("PID") REFERENCES "Mixed.Schema"."P"("ID"))"#,
            ] {
                run(&mut db, profile, sql);
            }
            let query = r#"SELECT bicdb_referential_checks_enabled('"Mixed.Schema"."C"')"#;
            assert_eq!(
                run(&mut db, profile, query).rows,
                vec![vec![SqlValue::Bool(true)]]
            );
            run(
                &mut db,
                profile,
                r#"ALTER TABLE "Mixed.Schema"."C" DISABLE TRIGGER ALL"#,
            );
            assert_eq!(
                run(&mut db, profile, query).rows,
                vec![vec![SqlValue::Bool(false)]]
            );
            assert_eq!(
                run(
                    &mut db,
                    profile,
                    r#"SELECT "conenforced" FROM "pg_catalog"."pg_constraint" WHERE "conname"='FK'"#
                )
                .rows,
                vec![vec![SqlValue::Bool(true)]]
            );
            drop(db);
            let mut db = BicDb::open(root.path()).unwrap();
            oracle::ensure_database_profile(&mut db, profile).unwrap();
            assert_eq!(
                run(&mut db, profile, query).rows,
                vec![vec![SqlValue::Bool(false)]]
            );
            run(
                &mut db,
                profile,
                r#"ALTER TABLE "Mixed.Schema"."C" ENABLE TRIGGER ALL"#,
            );
            assert_eq!(
                run(&mut db, profile, query).rows,
                vec![vec![SqlValue::Bool(true)]]
            );
            assert_eq!(run(&mut db,profile,"SELECT bicdb_referential_checks_enabled(NULL),bicdb_referential_checks_enabled('missing')").rows,vec![vec![SqlValue::Null,SqlValue::Null]]);
        }
    }
}

/// Closed-store integrity audit for an explicitly signed application unique-scope
/// migration. Ordinary SQL execution never calls this and gains no new authority.
/// Natural/composite key FKs are deliberately unsupported, even when currently empty.
pub fn audit_application_unique_scope_references(
    db: &BicDb,
    relation: &str,
    primary: &str,
    tenant: &str,
    business: &[String],
) -> Result<()> {
    let targets = db.scan_collection_unchecked(relation)?;
    for child in list_schemas_raw(db)? {
        for constraint in &child.constraints {
            let ConstraintSchema::ForeignKey {
                columns,
                foreign_table,
                referred_columns,
                validated,
                ..
            } = constraint
            else {
                continue;
            };
            if foreign_table.rsplit('.').next() != relation.rsplit('.').next() {
                continue;
            }
            if !*validated
                || referred_columns.iter().any(|f| business.contains(f))
                || referred_columns != &vec![primary.to_string()]
                || columns.len() != 1
            {
                return Err(SqlError::InvalidSql(
                    "offline scope transition refuses unvalidated/natural/composite inbound SQL FK"
                        .into(),
                ));
            }
            if !child
                .columns
                .iter()
                .any(|c| c.name == tenant && !c.nullable)
                || child.referential_checks_disabled
            {
                return Err(SqlError::InvalidSql(
                    "inbound SQL reference lacks enforced tenant/check boundary".into(),
                ));
            }
            for row in db.scan_collection_unchecked(&child.name)? {
                let value = row.metadata.get(&columns[0]);
                if value.is_none_or(serde_json::Value::is_null) {
                    continue;
                }
                let id = value.and_then(serde_json::Value::as_str).ok_or_else(|| {
                    SqlError::InvalidSql("malformed inbound SQL ID reference".into())
                })?;
                let target = targets.iter().find(|r| r.id == id).ok_or_else(|| {
                    SqlError::InvalidSql("dangling inbound SQL ID reference".into())
                })?;
                if row.metadata.get(tenant).is_none()
                    || row.metadata.get(tenant) != target.metadata.get(tenant)
                {
                    return Err(SqlError::InvalidSql(
                        "foreign tenant inbound SQL ID reference".into(),
                    ));
                }
            }
        }
    }
    Ok(())
}

/// Read-only verification of the already-installed compiler restrictive RLS
/// boundary. Scope migration may neither create a tenant partition nor repair
/// a missing/weakened one under the guise of replacing an index.
pub fn audit_application_unique_scope_row_policy(
    db: &BicDb,
    relation: &str,
    expected: &EmbeddedTableRowPolicy,
) -> Result<()> {
    let schema = load_schema_raw(db, relation)?
        .ok_or_else(|| SqlError::InvalidSql("scope target has no embedded SQL schema".into()))?;
    if !schema.rls_enabled || !schema.rls_forced {
        return Err(SqlError::InvalidSql(
            "scope target does not already force SQL row security".into(),
        ));
    }
    for (suffix, command, using_expr, check_expr) in [
        (
            "select",
            PolicyCommand::Select,
            Some(expected.select_using.clone()),
            None,
        ),
        (
            "insert",
            PolicyCommand::Insert,
            None,
            Some(expected.insert_with_check.clone()),
        ),
        (
            "update",
            PolicyCommand::Update,
            Some(expected.update_using.clone()),
            Some(expected.update_with_check.clone()),
        ),
        (
            "delete",
            PolicyCommand::Delete,
            Some(expected.delete_using.clone()),
            None,
        ),
    ] {
        let name = format!("{EMBEDDED_POLICY_PREFIX}{suffix}");
        let guards = schema
            .policies
            .iter()
            .filter(|p| p.name == name)
            .collect::<Vec<_>>();
        let guard = embedded_policy_schema(&name, command, using_expr, check_expr, false);
        if guards.len() != 1 || serde_json::to_value(guards[0])? != serde_json::to_value(&guard)? {
            return Err(SqlError::InvalidSql(
                "scope target restrictive SQL tenant policy differs from signed contract".into(),
            ));
        }
    }
    Ok(())
}
