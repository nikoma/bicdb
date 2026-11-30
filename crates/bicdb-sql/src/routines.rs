//! PL/pgSQL routine interpreter support: routine expression binding, routine body parsing (IF/LOOP/cursor block matching), RoutineFrame variable handling, routine persistence, plus sequence load/save and notification helpers.
//!
//! Extracted verbatim from `lib.rs` (phase-1 mechanical module split).
//! Moved items were bumped to `pub(crate)` so existing call sites keep
//! resolving; `lib.rs` re-exports this module via `pub use routines::*;`.

// Glue import: bring every crate-root item (including the root's private
// imports and the other split modules' re-exports) into scope so the moved
// code compiles unchanged.
use crate::*;

#[cfg(test)]
mod attribute_tests;
#[cfg(test)]
mod keyword_tests;
pub(crate) mod nested_blocks;
mod node_ownership;
pub(crate) mod parameterized_cursors;
mod procedural_case;
#[cfg(test)]
mod quantified_tests;
#[cfg(test)]
mod query_loop_tests;
#[cfg(test)]
mod type_identity_tests;

pub(crate) fn routine_record_value(columns: &[String], row: &[SqlValue]) -> SqlValue {
    let values = columns
        .iter()
        .zip(row.iter())
        .map(|(column, value)| {
            let value = match value {
                // JSON has no NaN or infinity: keep them as the float's
                // text form rather than turning them into NULL.
                SqlValue::Float(float) if !float.is_finite() => {
                    JsonValue::String(SqlValue::Float(*float).to_cell())
                }
                value => sql_value_to_json(value.clone()),
            };
            (column.clone(), value)
        })
        .collect::<JsonMap<String, JsonValue>>();
    SqlValue::Json(JsonValue::Object(values).into())
}

pub(crate) fn routine_exception_matches(handler: &RoutineExceptionHandler, sqlstate: &str) -> bool {
    handler.conditions.iter().any(|condition| match condition {
        // OTHERS never traps query_canceled or assert_failure (PL/pgSQL's
        // exception_matches_conditions).
        RoutineExceptionCondition::Others => {
            !sqlstate.eq_ignore_ascii_case("57014") && !sqlstate.eq_ignore_ascii_case("P0004")
        }
        // A category condition (xx000) matches every SQLSTATE of its class.
        RoutineExceptionCondition::SqlState(state) => {
            state.eq_ignore_ascii_case(sqlstate)
                || (state.len() == 5
                    && state.ends_with("000")
                    && sqlstate.len() == 5
                    && state[..2].eq_ignore_ascii_case(&sqlstate[..2]))
        }
    })
}

pub(crate) fn routine_language_is_plpgsql(routine: &RoutineSchema) -> bool {
    let language = routine.language.trim().trim_matches('\'');
    language.eq_ignore_ascii_case("plpgsql")
        || oracle::preview_routine_language_version(language).is_some()
}

pub(crate) fn compile_routine_ir(routine: &RoutineSchema) -> Result<RoutineIR> {
    compile_routine_ir_in_catalog(routine, None)
}

fn compile_routine_ir_in_catalog(routine: &RoutineSchema, db: Option<&BicDb>) -> Result<RoutineIR> {
    oracle::invalid_routines::check_executable(routine)?;
    let _lobs = oracle::lobs::Scope::new(
        oracle::preview_routine_language_version(&routine.language).is_some_and(|v| v >= 29),
    );
    let _number_formats = oracle::number_formats::Scope::new(
        oracle::preview_routine_language_version(&routine.language)
            .is_some_and(|version| version >= 24),
    );
    let _context = oracle::session_context::Scope::new(
        oracle::preview_routine_language_version(&routine.language)
            .is_some_and(|version| version >= 22),
    );
    let _multisets = oracle::collections::multisets::Scope::new(
        oracle::preview_routine_language_version(&routine.language)
            .is_some_and(|version| version >= 21),
    );
    let _collections = oracle::collections::RoutineScope::new(
        oracle::preview_routine_language_version(&routine.language)
            .is_some_and(|version| version >= 19),
    );
    let _characters = oracle::routine_characters::Scope::new(
        oracle::preview_routine_language_version(&routine.language).is_some_and(|v| v >= 18),
    );
    let _national = oracle::national::Scope::new(
        oracle::preview_routine_language_version(&routine.language).is_some_and(|v| v >= 17),
    );
    let _grammar = oracle::syntax::Scope::new(
        oracle::preview_routine_language_version(&routine.language).is_some_and(|v| v >= 13),
    );
    if routine
        .language
        .trim()
        .trim_matches('\'')
        .eq_ignore_ascii_case("sql")
    {
        let params = parse_routine_params(&routine.args)?;
        let parsed = sql_function_body_statements(&routine.definition)?;
        let context_label = (!sql_function_is_inlinable(routine, &parsed))
            .then(|| Arc::from(format!("SQL function \"{}\"", routine.name)));
        let mut statements = Vec::with_capacity(parsed.len() * 2);
        for (index, statement) in parsed.into_iter().enumerate() {
            if context_label.is_some() {
                statements.push(RoutineStmt::Line(Arc::new(RoutineLine {
                    line: index as u32 + 1,
                    sql: None,
                })));
            }
            statements.push(RoutineStmt::Sql(statement));
        }
        if let (Some(db), Some(path)) = (db, crate::search_path::active_path()) {
            crate::search_path::bind_routine_parts(
                db,
                &mut [],
                &mut [],
                &mut statements,
                &mut [],
                &path,
            );
        }
        let lines = extract_routine_lines(&mut statements, &mut []);
        let symbol_names = routine_symbol_names(&params, &[], &statements, &[]);
        return Ok(RoutineIR {
            node_ownership: CompiledNodeOwnership::default(),
            params,
            symbol_names,
            declarations: Vec::new(),
            statements,
            exception_handlers: Vec::new(),
            oracle_date_return: false,
            oracle_procedural_evaluation: false,
            oracle_statement_rollback: false,
            oracle_error_diagnostics: None,
            oracle_autonomous: false,
            context_label,
            lines,
        });
    }
    if crate::user_aggregates::is_aggregate_routine(routine) {
        // An aggregate has no body: its calls fold through the transition
        // function (see user_aggregates).
        return aggregate_routine_ir(routine);
    }
    if !routine_language_is_plpgsql(routine) {
        return Err(SqlError::UnsupportedPlpgsqlFeature(format!(
            "stored routine {} uses unsupported language {}",
            routine.name, routine.language
        )));
    }
    let mut params = parse_routine_params(&routine.args)?;
    if let Some(index) = find_top_level_keyword(&routine.definition, "RETURNS") {
        let declaration = routine.definition[index + 7..].trim_start();
        if strip_prefix_ci(declaration, "TABLE").is_some() {
            for output in raw_parenthesized_args(declaration) {
                params.push(parse_routine_param(&format!("OUT {output}"), params.len())?);
            }
        }
    }
    let _dynamic = oracle::dynamic_sql::Scope::new(
        oracle::preview_routine_language_version(&routine.language).is_some_and(|v| v >= 16),
    );
    let body = plpgsql_body_from_definition(&routine.definition)?;
    let (body, oracle_autonomous) = oracle::autonomous::prepare_body(&body, &routine.language)?;
    let (mut declarations, mut statements, mut exception_handlers) = {
        let _dialect = PostgresDialectScope::new(
            oracle::preview_routine_language_version(&routine.language).is_none(),
        );
        parse_plpgsql_body(&body)?
    };
    if oracle::preview_routine_language_version(&routine.language).is_some_and(|v| v >= 25) {
        oracle::output::lower(&mut statements, &mut exception_handlers)?;
    }
    if oracle::lobs::enabled() {
        oracle::lobs::lower(&mut statements, &mut exception_handlers)?;
    }
    let oracle_error_diagnostics =
        if oracle::preview_routine_language_version(&routine.language).is_some_and(|v| v >= 14) {
            oracle::errors::lower(&mut statements, &mut exception_handlers)?;
            oracle::errors::prepare_diagnostics(
                &mut params,
                &mut declarations,
                &mut statements,
                &mut exception_handlers,
            )
        } else {
            None
        };
    parameterized_cursors::validate_capabilities(
        &routine.language,
        &declarations,
        &statements,
        &exception_handlers,
    )?;
    let oracle_date_return = if oracle::typed_preview_routine_language(&routine.language) {
        nested_blocks::prepare_declared_types(&mut statements, &mut exception_handlers)?;
        oracle::routine_arithmetic::prepare_declared_types(routine, &mut params, &mut declarations)?
    } else {
        false
    };
    if oracle::preview_routine_language_version(&routine.language).is_some() {
        oracle::routines::lower_datetime_trunc(
            &mut params,
            &mut declarations,
            &mut statements,
            &mut exception_handlers,
        );
    }
    if oracle::preview_routine_language_version(&routine.language)
        .is_some_and(|version| version >= 2)
    {
        oracle::routines::bind_function_namespace(
            db,
            routine,
            &mut params,
            &mut declarations,
            &mut statements,
            &mut exception_handlers,
        )?;
    }
    if oracle::typed_preview_routine_language(&routine.language) {
        oracle::routine_arithmetic::lower(
            db.ok_or_else(|| {
                SqlError::Unsupported(
                    "typed Oracle routine compilation requires catalog context".into(),
                )
            })?,
            oracle::lobs::returns_blob(routine)?,
            oracle::collections::routine_constructors_enabled().then_some(routine.schema.as_str()),
            oracle::preview_routine_language_version(&routine.language)
                .is_some_and(|version| version >= 23),
            oracle::preview_routine_language_version(&routine.language)
                .is_some_and(|version| version >= 20),
            oracle::preview_routine_language_version(&routine.language)
                .is_some_and(|version| version >= 4),
            oracle::preview_routine_language_version(&routine.language)
                .is_some_and(|version| version >= 7),
            oracle::preview_routine_language_version(&routine.language)
                .is_some_and(|version| version >= 8),
            oracle::preview_routine_language_version(&routine.language)
                .is_some_and(|version| version >= 9),
            oracle::preview_routine_language_version(&routine.language)
                .is_some_and(|version| version >= 28),
            oracle::preview_routine_language_version(&routine.language)
                .is_some_and(|version| version >= 10),
            oracle::preview_routine_language_version(&routine.language)
                .is_some_and(|version| version >= 11),
            oracle::preview_routine_language_version(&routine.language)
                .is_some_and(|version| version >= 27),
            &mut params,
            &mut declarations,
            &mut statements,
            &mut exception_handlers,
        )?;
    }
    // PostgreSQL resolves a routine body's unqualified relations through the
    // caller's search_path when it runs; the cache key carries that path.
    if oracle::preview_routine_language_version(&routine.language).is_none() {
        if let (Some(db), Some(path)) = (db, crate::search_path::active_path()) {
            crate::search_path::bind_routine_parts(
                db,
                &mut params,
                &mut declarations,
                &mut statements,
                &mut exception_handlers,
                &path,
            );
        }
    }
    // User-defined operators bind against the body's declared types.
    if oracle::preview_routine_language_version(&routine.language).is_none() {
        if let Some(db) = db {
            let path = crate::search_path::active_path();
            crate::pg_operators::bind_routine_operators(
                db,
                path.as_deref(),
                &mut params,
                &mut declarations,
                &mut statements,
                &mut exception_handlers,
            )?;
            crate::routine_calls::bind_routine_calls(
                db,
                &mut params,
                &mut declarations,
                &mut statements,
                &mut exception_handlers,
            )?;
        }
    }
    let symbol_names =
        routine_symbol_names(&params, &declarations, &statements, &exception_handlers);
    let user_functions = match db {
        Some(db) => crate::routine_overloads::user_function_names(db)?,
        None => Default::default(),
    };
    bind_routine_expressions(
        &params,
        oracle::preview_routine_language_version(&routine.language).is_none(),
        &symbol_names,
        &mut declarations,
        &mut statements,
        &mut exception_handlers,
        user_functions,
    );
    let lines = extract_routine_lines(&mut statements, &mut exception_handlers);
    Ok(RoutineIR {
        node_ownership: CompiledNodeOwnership::default(),
        params,
        symbol_names,
        declarations,
        statements,
        exception_handlers,
        oracle_date_return,
        oracle_procedural_evaluation: oracle::preview_routine_language_version(&routine.language)
            .is_some(),
        oracle_statement_rollback: oracle::preview_routine_language_version(&routine.language)
            .is_some_and(|version| version >= 6),
        oracle_error_diagnostics,
        oracle_autonomous,
        lines,
        context_label: oracle::preview_routine_language_version(&routine.language)
            .is_none()
            .then(|| plpgsql_context_label(routine)),
    })
}

/// `PL/pgSQL function name(argtypes)`, as PostgreSQL's error CONTEXT names
/// a function: input argument types by their SQL names.
pub(crate) fn plpgsql_context_label(routine: &RoutineSchema) -> Arc<str> {
    let types = parse_routine_params(&routine.args)
        .unwrap_or_default()
        .iter()
        .filter(|param| matches!(param.mode, RoutineArgMode::In | RoutineArgMode::InOut))
        .map(|param| {
            param
                .type_schema
                .as_ref()
                .map(|schema| {
                    i32::try_from(pg_type_oid(&schema.pg_type))
                        .ok()
                        .filter(|_| pg_type_oid_by_name(&schema.pg_type).is_some())
                        .and_then(|oid| pg_format_type(oid, -1))
                        .unwrap_or_else(|| schema.pg_type.clone())
                })
                .unwrap_or_default()
        })
        .collect::<Vec<_>>()
        .join(",");
    Arc::from(format!("PL/pgSQL function {}({types})", routine.name))
}

/// Whether PostgreSQL would inline calls of this SQL function into the
/// calling query (`SELECT expr`, nothing else), so its errors carry no
/// `SQL function` context.
fn sql_function_is_inlinable(routine: &RoutineSchema, statements: &[Statement]) -> bool {
    let [Statement::Query(query)] = statements else {
        return false;
    };
    if routine.returns_set || query.with.is_some() || query.order_by.is_some() {
        return false;
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    // The select-list expression's own kind; nested subqueries are rare
    // and walking the tree here would deepen cold compilation's stack.
    let aggregate_or_subquery = select.projection.iter().any(|item| {
        let (sqlparser::ast::SelectItem::UnnamedExpr(expr)
        | sqlparser::ast::SelectItem::ExprWithAlias { expr, .. }) = item
        else {
            return true;
        };
        matches!(
            expr,
            Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. }
        ) || matches!(expr, Expr::Function(function) if is_aggregate_function(function))
    });
    select.from.is_empty()
        && select.selection.is_none()
        && select.having.is_none()
        && select.projection.len() == 1
        && select.distinct.is_none()
        && !aggregate_or_subquery
        && matches!(&select.group_by, GroupByExpr::Expressions(exprs, _) if exprs.is_empty())
}

pub(crate) fn compile_cached_routine_ir(routine: &RoutineSchema) -> Result<Arc<RoutineIR>> {
    compile_cached_routine_ir_in_catalog(routine, None)
}

pub(crate) fn routine_compilation_scope(db: &BicDb) -> RoutineCompilationScope {
    (
        db.instance_id(),
        db.collection_generation(ROUTINE_COLLECTION),
        db.collection_generation(SCHEMA_COLLECTION),
        db.collection_generation(VIEW_COLLECTION),
        db.collection_generation(USER_TYPE_COLLECTION),
        db.index_generation(),
        db.collection_generation(crate::pg_operators::OPERATOR_COLLECTION),
    )
}

pub(crate) fn compile_cached_routine_ir_in_catalog(
    routine: &RoutineSchema,
    db: Option<&BicDb>,
) -> Result<Arc<RoutineIR>> {
    oracle::invalid_routines::check_executable(routine)?;
    let mut key = routine_ir_cache_key(routine);
    if let (Some(db), Some(path)) = (db, crate::search_path::active_path()) {
        // The bound body depends on the path and on which relations exist.
        key.search_path = Some(path);
        key.catalog_scope = Some(routine_compilation_scope(db));
    }
    if let Some(db) = db {
        // Operator binding depends on the operator catalog.
        if !crate::pg_operators::user_operators(db)?.is_empty() {
            key.catalog_scope = Some(routine_compilation_scope(db));
        }
    }
    if oracle::typed_preview_routine_language(&routine.language) {
        key.catalog_scope = Some(routine_compilation_scope(db.ok_or_else(|| {
            SqlError::Unsupported(
                "typed Oracle routine compilation requires catalog context".into(),
            )
        })?));
    }
    if let Some(cached) = ROUTINE_IR_CACHE.with(|cache| cache.borrow().get(&key).cloned()) {
        return Ok(cached);
    }
    let ir = Arc::new(compile_routine_ir_in_catalog(routine, db)?);
    ROUTINE_IR_CACHE.with(|cache| {
        cache.borrow_mut().insert(key, ir.clone());
    });
    Ok(ir)
}

pub(crate) fn routine_ir_cache_key(routine: &RoutineSchema) -> RoutineIrCacheKey {
    RoutineIrCacheKey {
        kind: routine.kind,
        name: routine.name.clone(),
        args: routine.args.clone(),
        return_type: routine.return_type.clone(),
        returns_set: routine.returns_set,
        language: routine.language.to_ascii_lowercase(),
        definition: routine.definition.clone(),
        catalog_scope: None,
        search_path: None,
    }
}

pub(crate) fn routine_symbol_names(
    params: &[RoutineParam],
    declarations: &[RoutineDecl],
    statements: &[RoutineStmt],
    handlers: &[RoutineExceptionHandler],
) -> Vec<String> {
    let mut names = routine_symbol_names_for_params(params);
    let mut seen = names.iter().cloned().collect::<BTreeSet<_>>();
    for declaration in declarations {
        collect_routine_decl_symbols(declaration, &mut names, &mut seen);
    }
    collect_routine_stmt_symbols(statements, &mut names, &mut seen);
    for handler in handlers {
        collect_routine_stmt_symbols(&handler.statements, &mut names, &mut seen);
    }
    names
}

pub(crate) fn routine_symbol_names_for_params(params: &[RoutineParam]) -> Vec<String> {
    let mut names = Vec::new();
    let mut seen = BTreeSet::new();
    for param in params {
        add_routine_symbol(&format!("${}", param.index + 1), &mut names, &mut seen);
        if let Some(name) = &param.name {
            add_routine_symbol(name, &mut names, &mut seen);
        }
    }
    names
}

pub(crate) fn collect_routine_decl_symbols(
    declaration: &RoutineDecl,
    names: &mut Vec<String>,
    seen: &mut BTreeSet<String>,
) {
    match declaration {
        RoutineDecl::Alias { name, .. } | RoutineDecl::Variable { name, .. } => {
            add_routine_symbol(name, names, seen);
        }
        RoutineDecl::TriggerRecordAlias { name, target } => {
            add_routine_symbol(name, names, seen);
            add_routine_symbol(target, names, seen);
        }
        RoutineDecl::Cursor { .. } => {}
    }
}

pub(crate) fn collect_routine_stmt_symbols(
    statements: &[RoutineStmt],
    names: &mut Vec<String>,
    seen: &mut BTreeSet<String>,
) {
    for statement in statements {
        match statement {
            RoutineStmt::Block {
                declarations,
                body,
                handlers,
            } => {
                for declaration in declarations {
                    collect_routine_decl_symbols(declaration, names, seen);
                }
                collect_routine_stmt_symbols(body, names, seen);
                for handler in handlers {
                    collect_routine_stmt_symbols(&handler.statements, names, seen);
                }
            }
            RoutineStmt::Assignment { target, .. } => {
                collect_routine_assignment_target_symbol(target, names, seen);
            }
            RoutineStmt::SelectInto { targets, .. } | RoutineStmt::SqlInto { targets, .. } => {
                for target in targets {
                    add_routine_symbol(target, names, seen);
                }
            }
            RoutineStmt::PostgresControl(control) => {
                for target in control.targets() {
                    add_routine_symbol(target, names, seen);
                }
            }
            RoutineStmt::Perform { .. } => {}
            RoutineStmt::If {
                then_body,
                else_body,
                ..
            } => {
                collect_routine_stmt_symbols(then_body, names, seen);
                collect_routine_stmt_symbols(else_body, names, seen);
            }
            RoutineStmt::Case {
                arms, else_body, ..
            } => {
                for arm in arms {
                    collect_routine_stmt_symbols(arm, names, seen);
                }
                if let Some(body) = else_body {
                    collect_routine_stmt_symbols(body, names, seen);
                }
            }
            RoutineStmt::ForLoop { iterator, body, .. } => {
                add_routine_symbol(iterator, names, seen);
                collect_routine_stmt_symbols(body, names, seen);
            }
            RoutineStmt::ForeachLoop { target, body, .. } => {
                add_routine_symbol(target, names, seen);
                collect_routine_stmt_symbols(body, names, seen);
            }
            RoutineStmt::QueryForLoop { target, body, .. }
            | RoutineStmt::CursorForLoop { target, body, .. }
            | RoutineStmt::DynamicQueryForLoop { target, body, .. } => {
                add_routine_symbol(target, names, seen);
                collect_routine_stmt_symbols(body, names, seen);
            }
            RoutineStmt::Loop { body } | RoutineStmt::WhileLoop { body, .. } => {
                collect_routine_stmt_symbols(body, names, seen);
            }
            RoutineStmt::FetchCursor { targets, .. } => {
                for target in targets {
                    add_routine_symbol(target, names, seen);
                }
            }
            RoutineStmt::ContinueLoop
            | RoutineStmt::ExitLoop
            | RoutineStmt::Null
            | RoutineStmt::Line(_)
            | RoutineStmt::OracleBuiltin { .. }
            | RoutineStmt::Rethrow
            | RoutineStmt::Sql(_)
            | RoutineStmt::DynamicExecute(_)
            | RoutineStmt::OracleDynamicExecute(_)
            | RoutineStmt::OpenCursor { .. }
            | RoutineStmt::CloseCursor { .. }
            | RoutineStmt::RaiseException { .. }
            | RoutineStmt::ReturnNext
            | RoutineStmt::ReturnQuery(_)
            | RoutineStmt::Return(_) => {}
        }
    }
}

pub(crate) fn collect_routine_assignment_target_symbol(
    target: &RoutineAssignmentTarget,
    names: &mut Vec<String>,
    seen: &mut BTreeSet<String>,
) {
    match target {
        RoutineAssignmentTarget::Variable(name) => {
            add_routine_symbol(name.split('.').next().unwrap_or(name), names, seen)
        }
        RoutineAssignmentTarget::ArrayElement { array_name, .. } => {
            add_routine_symbol(array_name, names, seen);
        }
    }
}

pub(crate) fn add_routine_symbol(name: &str, names: &mut Vec<String>, seen: &mut BTreeSet<String>) {
    let normalized = normalize_object_name(name);
    if !normalized.is_empty() && seen.insert(normalized.clone()) {
        names.push(normalized);
    }
}

pub(crate) fn bind_routine_expressions(
    params: &[RoutineParam],
    declared_types: bool,
    symbol_names: &[String],
    declarations: &mut [RoutineDecl],
    statements: &mut [RoutineStmt],
    handlers: &mut [RoutineExceptionHandler],
    user_functions: std::sync::Arc<FxHashSet<String>>,
) {
    let array_vars = declarations
        .iter()
        .filter_map(|declaration| match declaration {
            RoutineDecl::Variable {
                name,
                pg_type: Some(pg_type),
                ..
            } if pg_type.ends_with("[]") => Some(name.clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    let mut types = Vec::new();
    if declared_types {
        for param in params {
            if let Some(kind) = &param.type_schema {
                types.push((format!("${}", param.index + 1), kind.pg_type.clone()));
                if let Some(name) = &param.name {
                    types.push((name.clone(), kind.pg_type.clone()));
                }
            }
        }
        for declaration in declarations.iter() {
            match declaration {
                RoutineDecl::Variable {
                    name,
                    pg_type: Some(kind),
                    ..
                } => types.push((name.clone(), kind.clone())),
                RoutineDecl::Alias { name, position } => {
                    if let Some((_, kind)) =
                        types.iter().find(|(key, _)| key == &format!("${position}"))
                    {
                        types.push((name.clone(), kind.clone()));
                    }
                }
                _ => {}
            }
        }
    }
    let scope = BoundExprScope::new(&[], symbol_names)
        .with_array_vars(&array_vars)
        .with_var_types(&types)
        .with_user_functions(user_functions);
    for declaration in declarations {
        if let RoutineDecl::Variable {
            default_expr: Some(expr),
            ..
        } = declaration
        {
            expr.bind(&scope);
        }
    }
    bind_routine_statement_exprs(statements, &scope);
    for handler in handlers {
        bind_routine_statement_exprs(&mut handler.statements, &scope);
    }
}

pub(crate) fn bind_routine_statement_exprs(statements: &mut [RoutineStmt], scope: &BoundExprScope) {
    for statement in statements {
        match statement {
            RoutineStmt::Block {
                declarations,
                body,
                handlers,
            } => {
                let types = declarations
                    .iter()
                    .filter_map(|decl| match decl {
                        RoutineDecl::Variable {
                            name,
                            pg_type: Some(kind),
                            ..
                        } => Some((name.clone(), kind.clone())),
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                let mut local_scope = scope.clone().with_var_types(&types);
                for declaration in declarations.iter() {
                    let (name, kind) = match declaration {
                        RoutineDecl::Variable { name, pg_type, .. } => (name, pg_type.clone()),
                        RoutineDecl::Alias { name, position } => {
                            let kind = scope
                                .exact_vars
                                .get(&format!("${position}"))
                                .and_then(|id| scope.var_types.as_ref()?.get(id))
                                .cloned();
                            (name, kind)
                        }
                        RoutineDecl::TriggerRecordAlias { name, .. } => (name, None),
                        RoutineDecl::Cursor { .. } => continue,
                    };
                    if let Some(id) = local_scope.exact_vars.get(name).copied() {
                        Arc::make_mut(&mut local_scope.array_vars).remove(&id);
                        if let Some(kind) = kind {
                            if kind.ends_with("[]") {
                                Arc::make_mut(&mut local_scope.array_vars).insert(id);
                            }
                            let types = local_scope
                                .var_types
                                .get_or_insert_with(|| Arc::new(FxHashMap::default()));
                            Arc::make_mut(types).insert(id, kind);
                        }
                    }
                }
                for declaration in declarations {
                    if let RoutineDecl::Variable {
                        default_expr: Some(expr),
                        ..
                    } = declaration
                    {
                        expr.bind(&local_scope);
                    }
                }
                bind_routine_statement_exprs(body, &local_scope);
                for handler in handlers {
                    bind_routine_statement_exprs(&mut handler.statements, &local_scope);
                }
            }
            RoutineStmt::Assignment { target, expr } => {
                bind_routine_assignment_target_exprs(target, scope);
                expr.bind(scope);
            }
            RoutineStmt::If {
                condition,
                then_body,
                else_body,
            } => {
                condition.bind(scope);
                bind_routine_statement_exprs(then_body, scope);
                bind_routine_statement_exprs(else_body, scope);
            }
            RoutineStmt::Case {
                expression,
                arms,
                else_body,
            } => {
                expression.bind(scope);
                for arm in arms {
                    bind_routine_statement_exprs(arm, scope);
                }
                if let Some(body) = else_body {
                    bind_routine_statement_exprs(body, scope);
                }
            }
            RoutineStmt::ForLoop {
                lower, upper, body, ..
            } => {
                lower.bind(scope);
                upper.bind(scope);
                bind_routine_statement_exprs(body, scope);
            }
            RoutineStmt::ForeachLoop { array, body, .. } => {
                array.bind(scope);
                bind_routine_statement_exprs(body, scope);
            }
            RoutineStmt::DynamicQueryForLoop {
                query,
                parameters,
                body,
                ..
            } => {
                query.bind(scope);
                for parameter in parameters {
                    parameter.bind(scope);
                }
                bind_routine_statement_exprs(body, scope);
            }
            RoutineStmt::CursorForLoop {
                arguments, body, ..
            } => {
                for arg in arguments {
                    arg.expr.bind(scope);
                }
                bind_routine_statement_exprs(body, scope);
            }
            RoutineStmt::OpenCursor { arguments, .. } => {
                for arg in arguments {
                    arg.expr.bind(scope);
                }
            }
            RoutineStmt::QueryForLoop { body, .. } | RoutineStmt::Loop { body } => {
                bind_routine_statement_exprs(body, scope);
            }
            RoutineStmt::WhileLoop { condition, body } => {
                condition.bind(scope);
                bind_routine_statement_exprs(body, scope);
            }
            RoutineStmt::Return(Some(expr)) => expr.bind(scope),
            RoutineStmt::OracleBuiltin { arguments, .. } => {
                for argument in arguments {
                    argument.bind(scope);
                }
            }
            RoutineStmt::RaiseException {
                arguments, detail, ..
            } => {
                if let Some(detail) = detail {
                    detail.bind(scope);
                }
                for argument in arguments {
                    argument.bind(scope);
                }
            }
            RoutineStmt::ContinueLoop
            | RoutineStmt::Rethrow
            | RoutineStmt::ExitLoop
            | RoutineStmt::Null
            | RoutineStmt::Line(_)
            | RoutineStmt::SelectInto { .. }
            | RoutineStmt::Perform { .. }
            | RoutineStmt::Sql(_)
            | RoutineStmt::SqlInto { .. }
            | RoutineStmt::FetchCursor { .. }
            | RoutineStmt::CloseCursor { .. }
            | RoutineStmt::ReturnNext
            | RoutineStmt::ReturnQuery(_)
            | RoutineStmt::Return(None) => {}
            // Dynamic SQL is evaluated against the materialized routine frame at
            // execution time; binding it as a row expression loses routine vars.
            RoutineStmt::OracleDynamicExecute(dynamic) => {
                dynamic.command.bind(scope);
                for bind in &mut dynamic.using {
                    bind.bind(scope);
                }
            }
            RoutineStmt::PostgresControl(control) => {
                control.for_each_expr_mut(|expr| expr.bind(scope))
            }
            RoutineStmt::DynamicExecute(_) => {}
        }
    }
}

pub(crate) fn bind_routine_assignment_target_exprs(
    target: &mut RoutineAssignmentTarget,
    scope: &BoundExprScope,
) {
    if let RoutineAssignmentTarget::ArrayElement { index, .. } = target {
        index.bind(scope);
    }
}

pub(crate) fn hash_routine_args(args: &[String]) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    args.hash(&mut hasher);
    hasher.finish()
}

pub(crate) fn parse_routine_params(args: &[String]) -> Result<Vec<RoutineParam>> {
    args.iter()
        .enumerate()
        .map(|(index, arg)| parse_routine_param(arg, index))
        .collect()
}

/// Align CALL arguments with the complete declaration, including OUT slots.
/// Function input frames omit OUT values; SQL CALL still supplies their slots.
pub(crate) fn procedure_actual_arguments<'a>(
    function: &'a Function,
    params: &[RoutineParam],
    legacy_compact: bool,
) -> Result<Vec<Option<&'a Expr>>> {
    let FunctionArguments::List(list) = &function.args else {
        return Err(SqlError::InvalidSql(
            "CALL requires an argument list".into(),
        ));
    };
    let invalid = || {
        SqlError::data_exception(
            "42883",
            "procedure arguments do not match its declaration",
            None,
        )
    };
    if list.duplicate_treatment.is_some() || !list.clauses.is_empty() {
        return Err(invalid());
    }
    let mut actuals = vec![None; params.len()];
    let input_count = params
        .iter()
        .filter(|p| p.mode != RoutineArgMode::Out)
        .count();
    let compact = legacy_compact
        && input_count < params.len()
        && list.args.len() <= input_count
        && list
            .args
            .iter()
            .all(|arg| matches!(arg, FunctionArg::Unnamed(FunctionArgExpr::Expr(_))));
    if compact {
        let mut supplied = list.args.iter();
        for (param, actual) in params.iter().zip(&mut actuals) {
            if param.mode == RoutineArgMode::Out {
                continue;
            }
            *actual = match supplied.next() {
                Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(expr))) => Some(expr),
                None if param.default_expr.is_some() => None,
                _ => return Err(invalid()),
            };
        }
        return Ok(actuals);
    }
    let mut positional = 0;
    let mut named = false;
    for arg in &list.args {
        let (index, value) = match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) if !named => {
                let index = positional;
                positional += 1;
                (index, expr)
            }
            FunctionArg::Named {
                name,
                arg: FunctionArgExpr::Expr(expr),
                ..
            } => {
                named = true;
                let key = normalize_object_name(&ident_value(name));
                let index = params
                    .iter()
                    .position(|param| {
                        param
                            .name
                            .as_ref()
                            .is_some_and(|name| normalize_object_name(name) == key)
                    })
                    .ok_or_else(invalid)?;
                (index, expr)
            }
            FunctionArg::ExprNamed {
                name: Expr::Identifier(name),
                arg: FunctionArgExpr::Expr(expr),
                ..
            } => {
                named = true;
                let key = normalize_object_name(&ident_value(name));
                let index = params
                    .iter()
                    .position(|param| {
                        param
                            .name
                            .as_ref()
                            .is_some_and(|name| normalize_object_name(name) == key)
                    })
                    .ok_or_else(invalid)?;
                (index, expr)
            }
            _ => return Err(invalid()),
        };
        let target = actuals.get_mut(index).ok_or_else(invalid)?;
        if target.replace(value).is_some() {
            return Err(invalid());
        }
    }
    for (param, actual) in params.iter().zip(&actuals) {
        if actual.is_none() && (param.mode == RoutineArgMode::Out || param.default_expr.is_none()) {
            return Err(invalid());
        }
    }
    Ok(actuals)
}

/// The column name marking a `RETURN NEXT expression` compiled as `RETURN
/// QUERY SELECT expression`.
pub(crate) const RETURN_NEXT_EXPRESSION_COLUMN: &str = "bicdb$return_next";

/// The bodiless IR of an aggregate routine. Outlined so the compile path's
/// frame does not hold a second IR.
#[inline(never)]
fn aggregate_routine_ir(routine: &RoutineSchema) -> Result<RoutineIR> {
    let params = parse_routine_params(&routine.args)?;
    let symbol_names = routine_symbol_names(&params, &[], &[], &[]);
    Ok(RoutineIR {
        node_ownership: CompiledNodeOwnership::default(),
        params,
        symbol_names,
        declarations: Vec::new(),
        statements: Vec::new(),
        exception_handlers: Vec::new(),
        oracle_date_return: false,
        oracle_procedural_evaluation: false,
        oracle_statement_rollback: false,
        oracle_error_diagnostics: None,
        oracle_autonomous: false,
        // No body: nothing raises inside an aggregate routine itself.
        context_label: None,
        lines: RoutineLines::default(),
    })
}

/// `RETURN NEXT expression` as `RETURN QUERY SELECT expression`. Outlined:
/// the routine statement parser recurses per nested block, and the parsed
/// query must not sit in every one of its frames.
#[inline(never)]
fn return_next_expression(expression: &str) -> Result<RoutineStmt> {
    Ok(RoutineStmt::ReturnQuery(parse_single_query(&format!(
        "SELECT {} AS \"{RETURN_NEXT_EXPRESSION_COLUMN}\"",
        expression.trim()
    ))?))
}

pub(crate) fn parse_routine_param(arg: &str, index: usize) -> Result<RoutineParam> {
    // A VARIADIC parameter is an IN parameter of its array type; calls
    // collect their trailing arguments into it (see routine_calls).
    let arg = crate::routine_calls::routine_arg_without_variadic(arg);
    let default_expr = routine_arg_default_expr(arg)?;
    let arg = routine_arg_without_default(arg);
    let words = split_sql_words(&arg);
    if words.is_empty() {
        return Err(SqlError::InvalidSql("empty routine argument".to_string()));
    }

    let mut mode = RoutineArgMode::In;
    let mut name = None;
    if routine_mode_word(&words[0]).is_some() {
        let mut pos = 0usize;
        mode = routine_mode_word(&words[pos]).unwrap_or(RoutineArgMode::In);
        pos += 1;
        if mode == RoutineArgMode::In
            && words
                .get(pos)
                .is_some_and(|word| word.eq_ignore_ascii_case("OUT"))
        {
            mode = RoutineArgMode::InOut;
            pos += 1;
        }
        if pos + 1 < words.len() {
            name = Some(unquote_identifier_word(&words[pos]));
        }
    } else if words.len() >= 2 && routine_mode_word(&words[1]).is_some() {
        name = Some(unquote_identifier_word(&words[0]));
        mode = routine_mode_word(&words[1]).unwrap_or(RoutineArgMode::In);
        if mode == RoutineArgMode::In
            && words
                .get(2)
                .is_some_and(|word| word.eq_ignore_ascii_case("OUT"))
        {
            mode = RoutineArgMode::InOut;
        }
    } else if words.len() >= 2 && routine_arg_words_have_name(&words) {
        name = Some(unquote_identifier_word(&words[0]));
    }
    let details = raw_routine_argument_type_details(&arg).ok();
    let declared_date = details.as_ref().is_some_and(|(_, date)| *date);
    let type_schema = details.map(|(schema, _)| schema).map(|mut schema| {
        // PostgreSQL routine argument signatures discard type modifiers.
        schema.type_modifier = match schema.type_modifier {
            // This is logical provenance, not a PostgreSQL length/precision
            // modifier. Discarding it would turn BLOB IN/OUT parameters back
            // into ordinary bytea values during routine compilation.
            Some(PgTypeModifier::OracleBlobV1 | PgTypeModifier::OracleBlobV2) => {
                Some(PgTypeModifier::OracleBlobV1)
            }
            Some(PgTypeModifier::OracleNationalV1 { fixed, .. }) => {
                Some(PgTypeModifier::OracleNationalV1 {
                    fixed,
                    length: None,
                })
            }
            _ => None,
        };
        schema
    });
    Ok(RoutineParam {
        type_schema,
        name,
        mode,
        index,
        default_expr,
        declared_date,
        oracle_date: false,
    })
}

pub(crate) fn routine_arg_default_expr(arg: &str) -> Result<Option<Expr>> {
    let default = if let Some(index) = find_top_level_keyword(arg, "DEFAULT") {
        Some(&arg[index + "DEFAULT".len()..])
    } else if let Some(index) = find_top_level_operator(arg, "=") {
        Some(&arg[index + 1..])
    } else {
        None
    };
    default
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(parse_routine_expr)
        .transpose()
}

pub(crate) fn routine_arg_without_default(arg: &str) -> String {
    let default_idx = find_top_level_keyword(arg, "DEFAULT")
        .or_else(|| find_top_level_operator(arg, "="))
        .unwrap_or(arg.len());
    arg[..default_idx].trim().to_string()
}

pub(crate) fn routine_mode_word(word: &str) -> Option<RoutineArgMode> {
    match word.trim_matches('"').to_ascii_lowercase().as_str() {
        "in" => Some(RoutineArgMode::In),
        "out" => Some(RoutineArgMode::Out),
        "inout" => Some(RoutineArgMode::InOut),
        _ => None,
    }
}

pub(crate) fn is_likely_type_word(word: &str) -> bool {
    let lower = word
        .trim_matches('"')
        .trim_end_matches("[]")
        .split('(')
        .next()
        .unwrap_or(word)
        .to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "bigint"
            | "boolean"
            | "bool"
            | "date"
            | "decimal"
            | "double"
            | "float"
            | "integer"
            | "int"
            | "int2"
            | "int4"
            | "int8"
            | "json"
            | "jsonb"
            | "numeric"
            | "real"
            | "record"
            | "smallint"
            | "text"
            | "time"
            | "timestamp"
            | "timestamptz"
            | "uuid"
            | "varchar"
            | "void"
    )
}

pub(crate) fn split_sql_words(value: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut start = None;
    let mut in_double_quote = false;
    for (idx, ch) in value.char_indices() {
        if ch == '"' {
            in_double_quote = !in_double_quote;
            start.get_or_insert(idx);
            continue;
        }
        if ch.is_whitespace() && !in_double_quote {
            if let Some(word_start) = start.take() {
                words.push(value[word_start..idx].to_string());
            }
        } else {
            start.get_or_insert(idx);
        }
    }
    if let Some(word_start) = start {
        words.push(value[word_start..].to_string());
    }
    words
}

pub(crate) fn unquote_identifier_word(word: &str) -> String {
    word.trim().trim_matches('"').to_string()
}

pub(crate) fn plpgsql_body_from_definition(definition: &str) -> Result<String> {
    let Some(as_idx) = find_top_level_keyword(definition, "AS") else {
        return Err(SqlError::UnsupportedPlpgsqlFeature(
            "routine definition does not contain an AS body".to_string(),
        ));
    };
    let rest = definition[as_idx + "AS".len()..].trim_start();
    if let Some(delimiter) = dollar_quote_delimiter(rest) {
        let body_start = delimiter.len();
        let Some(body_end) = rest[body_start..].find(&delimiter) else {
            return Err(SqlError::InvalidSql(
                "unterminated routine dollar-quoted body".to_string(),
            ));
        };
        return Ok(rest[body_start..body_start + body_end].to_string());
    }
    if let Some(body) = parse_single_quoted_sql_string(rest)? {
        return Ok(body);
    }
    Err(SqlError::UnsupportedPlpgsqlFeature(
        "routine body must be single-quoted or dollar-quoted".to_string(),
    ))
}

fn sql_function_body_statements(definition: &str) -> Result<Vec<Statement>> {
    if find_top_level_keyword(definition, "RETURN").is_some()
        || !crate::sql_atomic_body::atomic_bodies(definition).is_empty()
    {
        let mut statements = parse_statements(definition)?;
        if let [Statement::CreateFunction(function)] = statements.as_mut_slice() {
            match function.function_body.take() {
                Some(CreateFunctionBody::Return(expression)) => {
                    return parse_statements(&format!(
                        "SELECT {}",
                        crate::sql_text::sql_text(&expression)
                    ));
                }
                Some(CreateFunctionBody::AsBeginEnd(block)) => return Ok(block.statements),
                _ => {}
            }
        }
    }
    let body = plpgsql_body_from_definition(definition)?;
    parse_statements(&body)
}

pub(crate) fn parse_single_quoted_sql_string(sql: &str) -> Result<Option<String>> {
    let Some(rest) = sql.strip_prefix('\'') else {
        return Ok(None);
    };
    let mut chars = rest.chars().peekable();
    let mut out = String::new();
    while let Some(ch) = chars.next() {
        if ch == '\'' {
            if chars.peek() == Some(&'\'') {
                out.push('\'');
                chars.next();
                continue;
            }
            return Ok(Some(out));
        }
        out.push(ch);
    }
    Err(SqlError::InvalidSql(
        "unterminated routine single-quoted body".to_string(),
    ))
}

thread_local! {
    /// The PL/pgSQL body being parsed: its address range and the offsets of
    /// its newlines, so statement slices map back to source lines.
    static BODY_LINES: std::cell::RefCell<Option<(usize, usize, Vec<usize>)>> =
        const { std::cell::RefCell::new(None) };
}

struct BodyLinesScope(Option<(usize, usize, Vec<usize>)>);

impl BodyLinesScope {
    fn enter(body: &str) -> Self {
        let newlines = body.match_indices('\n').map(|(at, _)| at).collect();
        let entry = Some((body.as_ptr() as usize, body.len(), newlines));
        Self(BODY_LINES.with(|lines| lines.replace(entry)))
    }
}

impl Drop for BodyLinesScope {
    fn drop(&mut self) {
        let previous = self.0.take();
        BODY_LINES.with(|lines| *lines.borrow_mut() = previous);
    }
}

/// The 1-based body line where `statement` (a slice of the body) starts.
fn body_line_of(statement: &str) -> Option<u32> {
    BODY_LINES.with(|lines| {
        let lines = lines.borrow();
        let (start, len, newlines) = lines.as_ref()?;
        let offset = (statement.as_ptr() as usize).checked_sub(*start)?;
        (offset < *len).then(|| newlines.partition_point(|&at| at < offset) as u32 + 1)
    })
}

/// Puts the line marker of the statement just parsed (the last one) before
/// it. Outlined so the recursive statement-list parser keeps its frame.
#[inline(never)]
fn insert_routine_line_marker(statements: &mut Vec<RoutineStmt>, line: u32, statement: &str) {
    let Some(parsed) = statements.last() else {
        return;
    };
    let marker = routine_line_marker(line, statement, parsed);
    statements.insert(statements.len() - 1, marker);
}

/// The line marker for `statement`, with the text PostgreSQL quotes as
/// `SQL statement "..."` for a statement it runs as a query.
fn routine_line_marker(line: u32, source: &str, parsed: &RoutineStmt) -> RoutineStmt {
    let sql = match parsed {
        RoutineStmt::Sql(_) => Some(source.to_string()),
        RoutineStmt::Perform { .. } => source
            .get(7..)
            .filter(|_| source[..7].eq_ignore_ascii_case("perform"))
            .map(|rest| format!("SELECT {}", rest.trim_start())),
        RoutineStmt::ReturnQuery(_) => {
            let upper = source.to_ascii_uppercase();
            upper
                .find("QUERY")
                .map(|at| source[at + 5..].trim_start().to_string())
        }
        _ => None,
    };
    RoutineStmt::Line(Arc::new(RoutineLine {
        line,
        sql: sql.map(Arc::from),
    }))
}

/// Removes the parser's line markers from a compiled body and returns each
/// statement's line keyed by the statement's final address. Call it once
/// the statement lists will no longer change.
pub(crate) fn extract_routine_lines(
    statements: &mut Vec<RoutineStmt>,
    handlers: &mut [RoutineExceptionHandler],
) -> RoutineLines {
    fn walk(statements: &mut Vec<RoutineStmt>, lines: &mut FxHashMap<usize, Arc<RoutineLine>>) {
        if !statements
            .iter()
            .any(|statement| matches!(statement, RoutineStmt::Line(_)))
        {
            for statement in statements.iter_mut() {
                walk_children(statement, lines);
            }
            return;
        }
        let mut pending = Vec::new();
        let mut kept = Vec::with_capacity(statements.len());
        let mut next = None;
        for statement in statements.drain(..) {
            match statement {
                RoutineStmt::Line(line) => next = Some(line),
                other => {
                    pending.push(next.take());
                    kept.push(other);
                }
            }
        }
        *statements = kept;
        for (statement, line) in statements.iter_mut().zip(pending) {
            if let Some(line) = line {
                lines.insert(statement as *const RoutineStmt as usize, line);
            }
            walk_children(statement, lines);
        }
    }
    fn walk_children(statement: &mut RoutineStmt, lines: &mut FxHashMap<usize, Arc<RoutineLine>>) {
        match statement {
            RoutineStmt::Block { body, handlers, .. } => {
                walk(body, lines);
                for handler in handlers {
                    walk(&mut handler.statements, lines);
                }
            }
            RoutineStmt::If {
                then_body,
                else_body,
                ..
            } => {
                walk(then_body, lines);
                walk(else_body, lines);
            }
            RoutineStmt::Case {
                arms, else_body, ..
            } => {
                for arm in arms {
                    walk(arm, lines);
                }
                if let Some(body) = else_body {
                    walk(body, lines);
                }
            }
            RoutineStmt::ForLoop { body, .. }
            | RoutineStmt::ForeachLoop { body, .. }
            | RoutineStmt::QueryForLoop { body, .. }
            | RoutineStmt::CursorForLoop { body, .. }
            | RoutineStmt::DynamicQueryForLoop { body, .. }
            | RoutineStmt::Loop { body }
            | RoutineStmt::WhileLoop { body, .. } => walk(body, lines),
            _ => {}
        }
    }
    let mut lines = FxHashMap::default();
    walk(statements, &mut lines);
    for handler in handlers {
        walk(&mut handler.statements, &mut lines);
    }
    RoutineLines((!lines.is_empty()).then(|| Arc::new(lines)))
}

pub(crate) fn parse_plpgsql_body(
    body: &str,
) -> Result<(
    Vec<RoutineDecl>,
    Vec<RoutineStmt>,
    Vec<RoutineExceptionHandler>,
)> {
    let _lines = postgres_dialect_forms().then(|| BodyLinesScope::enter(body));
    let (declarations, statements, exception_handlers) = parse_plpgsql_block(body)?;
    validate_routine_continue(&statements, false)?;
    for handler in &exception_handlers {
        validate_routine_continue(&handler.statements, false)?;
    }
    Ok((declarations, statements, exception_handlers))
}

fn strip_plpgsql_compiler_directives(mut body: &str) -> Result<&str> {
    loop {
        body = trim_leading_sql_comments_with_offset(body).0;
        let Some(option) = body.strip_prefix('#') else {
            return Ok(body);
        };
        let (line, remaining) = option.split_once('\n').unwrap_or((option, ""));
        let mut words = line.split_whitespace();
        let name = words.next().unwrap_or("");
        let mode = words.next().unwrap_or("");
        // Query expressions already resolve row columns before routine locals.
        // Consume the matching explicit mode before parsing DECLARE; otherwise
        // the header becomes a bogus declaration and loses the first local.
        if !name.eq_ignore_ascii_case("variable_conflict")
            || !mode.eq_ignore_ascii_case("use_column")
            || words.next().is_some()
        {
            return Err(SqlError::UnsupportedPlpgsqlFeature(format!(
                "compiler directive #{name} {mode} is not implemented; only #variable_conflict use_column is supported"
            )));
        }
        body = remaining;
    }
}

fn parse_plpgsql_block(
    body: &str,
) -> Result<(
    Vec<RoutineDecl>,
    Vec<RoutineStmt>,
    Vec<RoutineExceptionHandler>,
)> {
    let elsif = postgres_dialect_forms()
        .then(|| elseif_as_elsif(body))
        .flatten();
    let body = elsif.as_deref().unwrap_or(body);
    let body = strip_plpgsql_compiler_directives(trim_sql_statement(body))?;
    let Some(begin_idx) = find_top_level_keyword(body, "BEGIN") else {
        return Err(SqlError::UnsupportedPlpgsqlFeature(
            "routine body must contain a BEGIN block".to_string(),
        ));
    };
    let declarations_sql = body[..begin_idx]
        .trim()
        .strip_prefix("DECLARE")
        .or_else(|| body[..begin_idx].trim().strip_prefix("declare"))
        .unwrap_or(body[..begin_idx].trim())
        .trim();
    let block_sql = strip_plpgsql_final_end(&body[begin_idx + "BEGIN".len()..])?;
    let (block_sql, exception_handlers) = split_plpgsql_exception_block(block_sql)?;
    let declarations = split_sql_statements(declarations_sql)
        .into_iter()
        .filter(|decl| !decl.trim().is_empty())
        .map(|decl| parse_routine_decl(&decl))
        .collect::<Result<Vec<_>>>()?;
    let statements = parse_routine_statements(block_sql)?;
    Ok((declarations, statements, exception_handlers))
}

pub(crate) fn strip_plpgsql_final_end(value: &str) -> Result<&str> {
    let mut value = value.trim();
    value = value.strip_suffix(';').unwrap_or(value).trim_end();
    if value.len() >= 3 && value[value.len() - 3..].eq_ignore_ascii_case("END") {
        return Ok(value[..value.len() - 3].trim());
    }
    Err(SqlError::UnsupportedPlpgsqlFeature(
        "routine body must end with END".to_string(),
    ))
}

pub(crate) fn split_plpgsql_exception_block(
    block_sql: &str,
) -> Result<(&str, Vec<RoutineExceptionHandler>)> {
    let Some(exception_idx) = find_plpgsql_exception_clause(block_sql) else {
        return Ok((block_sql, Vec::new()));
    };
    let main_sql = block_sql[..exception_idx].trim();
    let handlers_sql = block_sql[exception_idx + "EXCEPTION".len()..].trim();
    Ok((main_sql, parse_routine_exception_handlers(handlers_sql)?))
}

pub(crate) fn find_plpgsql_exception_clause(block_sql: &str) -> Option<usize> {
    let mut depth = 0usize;
    for (start, _, event) in routine_boundaries(block_sql).ok()? {
        match event {
            RoutineBoundary::Begin
            | RoutineBoundary::If
            | RoutineBoundary::Loop
            | RoutineBoundary::Case => depth += 1,
            RoutineBoundary::End
            | RoutineBoundary::EndIf
            | RoutineBoundary::EndLoop
            | RoutineBoundary::EndCase => depth = depth.saturating_sub(1),
            RoutineBoundary::Exception if depth == 0 => return Some(start),
            _ => {}
        }
    }
    None
}

pub(crate) fn parse_routine_exception_handlers(sql: &str) -> Result<Vec<RoutineExceptionHandler>> {
    // EXCEPTION/WHEN boundaries may be separated by comments, just like other
    // SQL tokens. Preserve quoted values while handling nested block comments.
    let uncommented = sql_comments_as_whitespace(sql)?;
    let mut handlers = Vec::new();
    let mut rest = uncommented.trim();
    while !rest.is_empty() {
        let Some(after_when) = strip_prefix_ci(rest, "WHEN") else {
            return Err(SqlError::UnsupportedPlpgsqlFeature(
                "EXCEPTION blocks must contain WHEN handlers".to_string(),
            ));
        };
        let Some(then_idx) = find_top_level_keyword(after_when, "THEN") else {
            return Err(SqlError::InvalidSql(
                "EXCEPTION WHEN handler requires THEN".to_string(),
            ));
        };
        let conditions = parse_routine_exception_conditions(&after_when[..then_idx])?;
        let after_then = after_when[then_idx + "THEN".len()..].trim();
        let mut depth = 0usize;
        let next_when = routine_boundaries(after_then)?
            .into_iter()
            .find_map(|(start, _, kind)| {
                match kind {
                    RoutineBoundary::Begin
                    | RoutineBoundary::If
                    | RoutineBoundary::Loop
                    | RoutineBoundary::Case => depth += 1,
                    RoutineBoundary::End
                    | RoutineBoundary::EndIf
                    | RoutineBoundary::EndLoop
                    | RoutineBoundary::EndCase => depth = depth.saturating_sub(1),
                    RoutineBoundary::When if depth == 0 => return Some(start),
                    _ => {}
                }
                None
            });
        let (handler_sql, remaining) = if let Some(idx) = next_when {
            (&after_then[..idx], &after_then[idx..])
        } else {
            (after_then, "")
        };
        handlers.push(RoutineExceptionHandler {
            conditions,
            statements: parse_routine_statements(handler_sql)?,
        });
        rest = remaining.trim();
    }
    Ok(handlers)
}

pub(crate) fn parse_routine_exception_conditions(
    sql: &str,
) -> Result<Vec<RoutineExceptionCondition>> {
    let mut conditions = Vec::new();
    for condition in split_top_level_keyword(sql, "OR") {
        let condition = condition.trim();
        conditions.push(routine_exception_condition(condition)?);
        // A name PostgreSQL defines for several SQLSTATEs traps them all.
        let name = normalize_object_name(condition);
        for (_, state) in crate::pg_condition_names::PG_CONDITION_NAMES
            .iter()
            .filter(|(candidate, _)| *candidate == name)
            .skip(1)
        {
            conditions.push(RoutineExceptionCondition::SqlState((*state).to_string()));
        }
    }
    Ok(conditions)
}

pub(crate) fn routine_exception_condition(condition: &str) -> Result<RoutineExceptionCondition> {
    let normalized = normalize_object_name(condition);
    match normalized.as_str() {
        "others" => Ok(RoutineExceptionCondition::Others),
        "duplicate_object" => Ok(RoutineExceptionCondition::SqlState("42710".to_string())),
        "undefined_object" => Ok(RoutineExceptionCondition::SqlState("42704".into())),
        "undefined_table" => Ok(RoutineExceptionCondition::SqlState("42P01".into())),
        "undefined_column" => Ok(RoutineExceptionCondition::SqlState("42703".into())),
        "undefined_function" => Ok(RoutineExceptionCondition::SqlState("42883".into())),
        "invalid_schema_name" => Ok(RoutineExceptionCondition::SqlState("3F000".into())),
        "invalid_catalog_name" => Ok(RoutineExceptionCondition::SqlState("3D000".into())),
        "serialization_failure" => Ok(RoutineExceptionCondition::SqlState("40001".to_string())),
        "deadlock_detected" => Ok(RoutineExceptionCondition::SqlState("40P01".to_string())),
        "raise_exception" => Ok(RoutineExceptionCondition::SqlState("P0001".to_string())),
        "insufficient_privilege" => Ok(RoutineExceptionCondition::SqlState("42501".to_string())),
        "too_many_rows" => Ok(RoutineExceptionCondition::SqlState("P0003".to_string())),
        "no_data_found" => Ok(RoutineExceptionCondition::SqlState("P0002".to_string())),
        "case_not_found" => Ok(RoutineExceptionCondition::SqlState("20000".to_string())),
        "division_by_zero" | "zero_divide" => {
            Ok(RoutineExceptionCondition::SqlState("22012".into()))
        }
        "unique_violation" | "dup_val_on_index" => {
            Ok(RoutineExceptionCondition::SqlState("23505".into()))
        }
        name => {
            if let Some(value) = strip_prefix_ci(condition, "SQLSTATE") {
                let value = value.trim();
                if let Some(state) = parse_single_quoted_sql_string(value)? {
                    // PostgreSQL: five digits or upper-case letters, not 00000.
                    if state.len() != 5
                        || !state
                            .bytes()
                            .all(|byte| byte.is_ascii_digit() || byte.is_ascii_uppercase())
                        || state == "00000"
                    {
                        return Err(SqlError::data_exception(
                            "42601",
                            format!("invalid SQLSTATE code \"{state}\""),
                            None,
                        ));
                    }
                    return Ok(RoutineExceptionCondition::SqlState(state));
                }
            }
            if let Some((_, state)) = crate::pg_condition_names::PG_CONDITION_NAMES
                .iter()
                .find(|(candidate, _)| *candidate == name)
            {
                return Ok(RoutineExceptionCondition::SqlState((*state).to_string()));
            }
            if is_plain_condition_name(condition) {
                return Err(SqlError::undefined_object(format!(
                    "unrecognized exception condition \"{name}\""
                )));
            }
            Err(SqlError::UnsupportedPlpgsqlFeature(format!(
                "EXCEPTION condition {condition} is not implemented"
            )))
        }
    }
}

fn is_plain_condition_name(condition: &str) -> bool {
    let condition = condition.trim();
    !condition.is_empty()
        && condition
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

pub(crate) fn parse_routine_decl(declaration: &str) -> Result<RoutineDecl> {
    let declaration = declaration.trim();
    if declaration.is_empty() {
        return Err(SqlError::InvalidSql(
            "empty routine declaration".to_string(),
        ));
    }
    let (name, rest) = parse_leading_sql_identifier(declaration)?;
    let rest = rest.trim_start();
    if let Some(cursor_rest) = strip_prefix_ci(rest, "CURSOR") {
        let cursor_rest = cursor_rest.trim_start();
        let (params, cursor_rest) = parameterized_cursors::parse_parameters(cursor_rest)?;
        let Some(query_sql) = strip_prefix_ci(cursor_rest.trim_start(), "FOR") else {
            return Err(SqlError::UnsupportedPlpgsqlFeature(
                "cursor declarations must use CURSOR FOR query".to_string(),
            ));
        };
        return Ok(RoutineDecl::Cursor {
            name: normalize_object_name(&name),
            params,
            query: parse_single_query(query_sql.trim())?,
        });
    }
    if let Some(alias_rest) = strip_prefix_ci(rest, "ALIAS FOR ") {
        let target = alias_rest.trim();
        if target.eq_ignore_ascii_case("new") || target.eq_ignore_ascii_case("old") {
            return Ok(RoutineDecl::TriggerRecordAlias {
                name: normalize_object_name(&name),
                target: target.to_ascii_lowercase(),
            });
        }
        let position = parse_plpgsql_position(target)?;
        return Ok(RoutineDecl::Alias {
            name: normalize_object_name(&name),
            position,
        });
    }
    let assignment = find_top_level_operator(rest, ":=").map(|idx| (idx, idx + 2));
    let default = find_top_level_keyword(rest, "DEFAULT").map(|idx| (idx, idx + "DEFAULT".len()));
    let initializer = match (assignment, default) {
        (Some(left), Some(right)) => Some(if left.0 <= right.0 { left } else { right }),
        (left, right) => left.or(right),
    };
    let type_declaration = rest[..initializer.map_or(rest.len(), |(start, _)| start)].trim();
    let details = raw_routine_type_details(type_declaration);
    let details = if oracle::routine_characters::enabled() {
        Some(details?)
    } else {
        details.ok()
    };
    let declared_date = details.as_ref().is_some_and(|(_, date)| *date);
    let type_schema = details.map(|(schema, _)| schema);
    let pg_type = type_schema.as_ref().map(|schema| schema.pg_type.clone());
    let mut type_modifier = type_schema.and_then(|schema| schema.type_modifier);
    oracle::routine_characters::local_modifier(&mut type_modifier)?;
    oracle::national::local_modifier(&mut type_modifier)?;
    let default_expr = initializer
        .map(|(_, expr_start)| &rest[expr_start..])
        .map(|expr| parse_routine_expr(expr.trim()))
        .map(|result| result.map(RoutineExpr::unbound))
        .transpose()?;
    Ok(RoutineDecl::Variable {
        name: normalize_object_name(&name),
        source_name: name,
        pg_type,
        type_modifier,
        default_expr,
        declared_date,
        oracle_date: false,
    })
}

pub(crate) fn parse_plpgsql_position(value: &str) -> Result<usize> {
    let token = value.split_whitespace().next().ok_or_else(|| {
        SqlError::InvalidSql("ALIAS FOR requires a positional argument".to_string())
    })?;
    let number = token
        .trim_start_matches('$')
        .parse::<usize>()
        .map_err(|_| {
            SqlError::InvalidSql(format!("invalid routine positional argument {token}"))
        })?;
    if number == 0 {
        return Err(SqlError::InvalidSql(
            "routine positional arguments are 1-based".to_string(),
        ));
    }
    Ok(number)
}

pub(crate) fn parse_routine_statements(block: &str) -> Result<Vec<RoutineStmt>> {
    let mut statements = Vec::new();
    let mut rest = block.trim();
    while !rest.is_empty() {
        let (statement, consumed) = next_plpgsql_statement(rest)?;
        let statement = statement.trim().trim_end_matches(';').trim();
        if !statement.is_empty() {
            let line = body_line_of(statement);
            statements.push(parse_routine_statement(statement)?);
            if let Some(line) = line {
                insert_routine_line_marker(&mut statements, line, statement);
            }
        }
        rest = rest[consumed..].trim_start();
        rest = rest.strip_prefix(';').unwrap_or(rest).trim_start();
    }
    Ok(statements)
}

pub(crate) fn trim_leading_sql_comments_with_offset(mut value: &str) -> (&str, usize) {
    let mut consumed = 0usize;
    loop {
        let trimmed = value.trim_start();
        consumed += value.len() - trimmed.len();
        value = trimmed;
        if let Some(rest) = value.strip_prefix("--") {
            let Some(newline_idx) = rest.find('\n') else {
                return ("", consumed + value.len());
            };
            let line_len = "--".len() + newline_idx + 1;
            consumed += line_len;
            value = &value[line_len..];
            continue;
        }
        if let Some(rest) = value.strip_prefix("/*") {
            let Some(end_idx) = rest.find("*/") else {
                return (value, consumed);
            };
            let block_len = "/*".len() + end_idx + "*/".len();
            consumed += block_len;
            value = &value[block_len..];
            continue;
        }
        return (value, consumed);
    }
}

pub(crate) fn next_plpgsql_statement(value: &str) -> Result<(&str, usize)> {
    let original = value;
    let (value, leading_len) = trim_leading_sql_comments_with_offset(original);
    if value.is_empty() {
        return Ok(("", original.len()));
    }
    if starts_with_plpgsql_word(value, "BEGIN") || starts_with_plpgsql_word(value, "DECLARE") {
        let end = matching_routine_end(
            value,
            RoutineBoundary::Begin,
            RoutineBoundary::End,
            "block is missing END",
        )?;
        return Ok((&original[leading_len..leading_len + end], leading_len + end));
    }
    if value
        .get(..2)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("IF"))
        && value.get(2..).is_some_and(|tail| {
            tail.chars()
                .next()
                .is_none_or(|ch| ch.is_whitespace() || ch == '(')
        })
    {
        let end = matching_end_if(value)?;
        return Ok((&original[leading_len..leading_len + end], leading_len + end));
    }
    if starts_with_plpgsql_word(value, "CASE") {
        let end = plpgsql_case_statement(value)?.end;
        return Ok((&original[leading_len..leading_len + end], leading_len + end));
    }
    if value
        .get(..3)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("FOR"))
        && value.get(3..).is_some_and(|tail| {
            tail.chars()
                .next()
                .is_none_or(|ch| ch.is_whitespace() || ch == '(')
        })
    {
        let end = matching_end_loop(value)?;
        return Ok((&original[leading_len..leading_len + end], leading_len + end));
    }
    // `WHILE cond LOOP ... END LOOP` and a bare `LOOP ... END LOOP` are one statement each.
    let opens = |keyword: &str, extra: char| {
        value
            .get(..keyword.len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(keyword))
            && value.get(keyword.len()..).is_some_and(|tail| {
                tail.chars()
                    .next()
                    .is_none_or(|ch| ch.is_whitespace() || ch == extra)
            })
    };
    if opens("WHILE", '(') || opens("LOOP", ';') {
        let end = matching_end_loop(value)?;
        return Ok((&original[leading_len..leading_len + end], leading_len + end));
    }
    if value
        .get(..7)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("FOREACH"))
        && value.get(7..).is_some_and(|tail| {
            tail.chars()
                .next()
                .is_none_or(|ch| ch.is_whitespace() || ch == '(')
        })
    {
        let end = matching_end_loop(value)?;
        return Ok((&original[leading_len..leading_len + end], leading_len + end));
    }
    let end = find_top_level_statement_semicolon(value).unwrap_or(value.len());
    Ok((&original[leading_len..leading_len + end], leading_len + end))
}

// Control words count only at procedural statement boundaries. SQL DDL's
// IF [NOT] EXISTS and SELECT ... FOR UPDATE are not nested PL/pgSQL blocks.
#[derive(Clone, Copy, PartialEq, Eq)]
enum RoutineBoundary {
    Begin,
    End,
    Exception,
    If,
    EndIf,
    Loop,
    EndLoop,
    Case,
    EndCase,
    When,
    Then,
    Else,
    Elsif,
}

fn routine_boundaries(value: &str) -> Result<Vec<(usize, usize, RoutineBoundary)>> {
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, value)
        .tokenize_with_location()
        .map_err(|error| SqlError::InvalidSql(error.to_string()))?;
    let tokens = tokens
        .into_iter()
        .filter(|token| !matches!(token.token, Token::Whitespace(_)))
        .collect::<Vec<_>>();
    let mut lines = vec![0];
    for (index, byte) in value.bytes().enumerate() {
        if byte == b'\n' {
            lines.push(index + 1);
        }
    }
    let offset = |location: sqlparser::tokenizer::Location| {
        let line = lines[(location.line as usize).saturating_sub(1)];
        line + value[line..]
            .char_indices()
            .nth((location.column as usize).saturating_sub(1))
            .map_or(value.len() - line, |(index, _)| index)
    };
    let word = |index: usize| -> String {
        match tokens.get(index).map(|token| &token.token) {
            Some(Token::Word(word)) if word.quote_style.is_none() => {
                word.value.to_ascii_uppercase()
            }
            _ => String::new(),
        }
    };
    let mut events = Vec::new();
    let mut start = true;
    let mut loop_header = false;
    let mut case_depth = 0usize;
    let mut case_header = false;
    let mut index = 0;
    while index < tokens.len() {
        let current = word(index);
        // SQL CASE expressions have a bare END. Procedural CASE starts at a
        // statement boundary and ends with END CASE. Neither exposes its SQL
        // WHEN/ELSE keywords as procedural branch delimiters.
        if current == "CASE" && (case_depth > 0 || !start) {
            case_depth += 1;
        } else if case_depth > 0 {
            if current == "END" {
                case_depth -= 1;
            }
        } else {
            let next = word(index + 1);
            if current == "END" && matches!(next.as_str(), "IF" | "LOOP" | "CASE") {
                let kind = match next.as_str() {
                    "IF" => RoutineBoundary::EndIf,
                    "LOOP" => RoutineBoundary::EndLoop,
                    _ => RoutineBoundary::EndCase,
                };
                let begin = offset(tokens[index].span.start);
                index += 1;
                events.push((begin, offset(tokens[index].span.end), kind));
                start = false;
                index += 1;
                continue;
            }
            let event = if start && current == "BEGIN" {
                Some(RoutineBoundary::Begin)
            } else if current == "END" {
                Some(RoutineBoundary::End)
            } else if start && current == "EXCEPTION" {
                Some(RoutineBoundary::Exception)
            } else if start && current == "IF" {
                Some(RoutineBoundary::If)
            } else if start && current == "CASE" {
                case_header = true;
                Some(RoutineBoundary::Case)
            } else if current == "WHEN" && (start || case_header) {
                case_header = false;
                Some(RoutineBoundary::When)
            } else if current == "THEN" {
                Some(RoutineBoundary::Then)
            } else if start && matches!(current.as_str(), "FOR" | "FOREACH" | "WHILE") {
                loop_header = true;
                Some(RoutineBoundary::Loop)
            } else if start && current == "LOOP" {
                Some(RoutineBoundary::Loop)
            } else if start && current == "ELSIF" {
                Some(RoutineBoundary::Elsif)
            } else if start && current == "ELSE" {
                Some(RoutineBoundary::Else)
            } else {
                None
            };
            if let Some(kind) = event {
                events.push((
                    offset(tokens[index].span.start),
                    offset(tokens[index].span.end),
                    kind,
                ));
            }
            let starts_body = matches!(current.as_str(), "THEN" | "ELSE" | "BEGIN" | "EXCEPTION")
                || event == Some(RoutineBoundary::Case)
                || (current == "LOOP" && (loop_header || start));
            if current == "LOOP" && loop_header {
                loop_header = false;
            }
            start = starts_body || matches!(tokens[index].token, Token::SemiColon);
        }
        index += 1;
    }
    Ok(events)
}

pub(crate) fn matching_end_if(value: &str) -> Result<usize> {
    matching_routine_end(
        value,
        RoutineBoundary::If,
        RoutineBoundary::EndIf,
        "IF statement is missing END IF",
    )
}

pub(crate) fn matching_end_loop(value: &str) -> Result<usize> {
    matching_routine_end(
        value,
        RoutineBoundary::Loop,
        RoutineBoundary::EndLoop,
        "FOR loop is missing END LOOP",
    )
}

fn matching_routine_end(
    value: &str,
    open: RoutineBoundary,
    close: RoutineBoundary,
    error: &str,
) -> Result<usize> {
    let mut depth = 0usize;
    for (_, end, kind) in routine_boundaries(value)? {
        if kind == open {
            depth += 1;
        } else if kind == close {
            depth = depth.saturating_sub(1);
            if depth == 0 {
                return Ok(end);
            }
        }
    }
    Err(SqlError::UnsupportedPlpgsqlFeature(error.to_string()))
}

fn starts_escape_string(sql: &[u8]) -> bool {
    matches!(sql.get(..2), Some(b"E'" | b"e'"))
}

pub(crate) fn escape_string_end(sql: &[u8], start: usize) -> Option<usize> {
    if !starts_escape_string(&sql[start..]) || (start > 0 && is_sql_identifier_byte(sql[start - 1]))
    {
        return None;
    }
    let mut index = start + 2;
    while index < sql.len() {
        match sql[index] {
            b'\\' => index += 2,
            b'\'' if sql.get(index + 1) == Some(&b'\'') => index += 2,
            b'\'' => return Some(index + 1),
            _ => index += 1,
        }
    }
    Some(sql.len())
}

// These fragments are single lexical units even when they contain quotes,
// assignment operators, unmatched parentheses, or statement separators.
fn skip_routine_quoted_fragment(sql: &str, start: usize) -> Option<usize> {
    let bytes = sql.as_bytes();
    if let Some(end) = escape_string_end(bytes, start) {
        return Some(end);
    }
    if bytes.get(start..start + 2) == Some(b"--") {
        return Some(sql[start..].find('\n').map_or(sql.len(), |n| start + n + 1));
    }
    if bytes.get(start..start + 2) == Some(b"/*") {
        let mut at = start + 2;
        let mut depth = 1usize;
        while at < bytes.len() && depth > 0 {
            if bytes.get(at..at + 2) == Some(b"/*") {
                depth += 1;
                at += 2;
            } else if bytes.get(at..at + 2) == Some(b"*/") {
                depth -= 1;
                at += 2;
            } else {
                at += 1;
            }
        }
        return Some(at);
    }
    if bytes.get(start) == Some(&b'$') && (start == 0 || !is_sql_identifier_byte(bytes[start - 1]))
    {
        if let Some(delimiter) = dollar_quote_delimiter(&sql[start..]) {
            let content = start + delimiter.len();
            return Some(
                sql[content..]
                    .find(&delimiter)
                    .map_or(sql.len(), |n| content + n + delimiter.len()),
            );
        }
    }
    None
}

pub(crate) fn find_top_level_statement_semicolon(value: &str) -> Option<usize> {
    let bytes = value.as_bytes();
    let mut idx = 0usize;
    let mut depth = 0i32;
    let mut single_quoted = false;
    let mut double_quoted = false;
    while idx < bytes.len() {
        if single_quoted {
            if bytes[idx] == b'\'' {
                if bytes.get(idx + 1) == Some(&b'\'') {
                    idx += 2;
                    continue;
                }
                single_quoted = false;
            }
            idx += 1;
            continue;
        }
        if double_quoted {
            if bytes[idx] == b'"' {
                double_quoted = false;
            }
            idx += 1;
            continue;
        }
        if let Some(end) = skip_routine_quoted_fragment(value, idx) {
            idx = end;
            continue;
        }
        match bytes[idx] {
            b'\'' => single_quoted = true,
            b'"' => double_quoted = true,
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            b';' if depth == 0 => return Some(idx),
            _ => {}
        }
        idx += 1;
    }
    None
}

pub(crate) fn parse_routine_statement(statement: &str) -> Result<RoutineStmt> {
    let (statement, _) = trim_leading_sql_comments_with_offset(statement);
    let statement = statement.trim();
    if statement.is_empty() {
        return Err(SqlError::InvalidSql("empty routine statement".to_string()));
    }
    if let Some(control) = crate::postgres_control::parse(statement)? {
        return Ok(RoutineStmt::PostgresControl(Box::new(control)));
    }
    if starts_with_plpgsql_word(statement, "BEGIN")
        || starts_with_plpgsql_word(statement, "DECLARE")
    {
        let (declarations, body, handlers) = parse_plpgsql_block(statement)?;
        return Ok(RoutineStmt::Block {
            declarations,
            body,
            handlers,
        });
    }
    if keyword_matches_at(statement, "CASE", 0) {
        return procedural_case::parse(statement);
    }
    if keyword_matches_at(statement, "CONTINUE", 0) {
        let rest = statement["CONTINUE".len()..].trim();
        if rest.is_empty() {
            return Ok(RoutineStmt::ContinueLoop);
        }
        if keyword_matches_at(rest, "WHEN", 0) {
            return Ok(RoutineStmt::If {
                condition: RoutineExpr::unbound(parse_routine_expr(rest[4..].trim())?),
                then_body: vec![RoutineStmt::ContinueLoop],
                else_body: Vec::new(),
            });
        }
        return Err(SqlError::UnsupportedPlpgsqlFeature(
            "labeled CONTINUE is not implemented".into(),
        ));
    }
    if statement.eq_ignore_ascii_case("NULL") {
        return Ok(RoutineStmt::Null);
    }
    if statement
        .get(..2)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("IF"))
        && statement.get(2..).is_some_and(|tail| {
            tail.chars()
                .next()
                .is_none_or(|ch| ch.is_whitespace() || ch == '(')
        })
    {
        return parse_routine_if(statement);
    }
    if statement
        .get(..3)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("FOR"))
        && statement.get(3..).is_some_and(|tail| {
            tail.chars()
                .next()
                .is_none_or(|ch| ch.is_whitespace() || ch == '(')
        })
    {
        return parse_routine_for_loop(statement);
    }
    if statement
        .get(..7)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("FOREACH"))
        && statement.get(7..).is_some_and(|tail| {
            tail.chars()
                .next()
                .is_none_or(|ch| ch.is_whitespace() || ch == '(')
        })
    {
        return parse_routine_foreach_loop(statement);
    }
    if statement
        .get(..4)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("LOOP"))
        && statement.get(4..).is_some_and(|tail| {
            tail.chars()
                .next()
                .is_none_or(|ch| ch.is_whitespace() || ch == ';')
        })
    {
        return parse_routine_plain_loop(statement);
    }
    if statement
        .get(..5)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("WHILE"))
        && statement.get(5..).is_some_and(|tail| {
            tail.chars()
                .next()
                .is_none_or(|ch| ch.is_whitespace() || ch == '(')
        })
    {
        return parse_routine_while_loop(statement);
    }
    parse_simple_routine_statement(statement)
}

/// The non-compound routine statements. Outlined from
/// `parse_routine_statement`: nested blocks recurse through the compound
/// arms, and this function's large frame must not sit on every level.
#[inline(never)]
fn parse_simple_routine_statement(statement: &str) -> Result<RoutineStmt> {
    if keyword_matches_at(statement, "EXIT", 0) {
        let rest = statement["EXIT".len()..]
            .trim()
            .trim_end_matches(';')
            .trim();
        if rest.is_empty() {
            return Ok(RoutineStmt::ExitLoop);
        }
        if keyword_matches_at(rest, "WHEN", 0) {
            return Ok(RoutineStmt::If {
                condition: RoutineExpr::unbound(parse_routine_expr(rest[4..].trim())?),
                then_body: vec![RoutineStmt::ExitLoop],
                else_body: Vec::new(),
            });
        }
        return Err(SqlError::UnsupportedPlpgsqlFeature(
            "EXIT with a label is not implemented".to_string(),
        ));
    }
    if let Some(rest) = strip_routine_keyword(statement, "RAISE") {
        return parse_routine_raise(rest.trim());
    }
    // ASSERT condition [, message]: P0004 unless the condition is true
    // (NULL fails, as in PostgreSQL).
    if let Some(rest) = strip_routine_keyword(statement, "ASSERT") {
        let parts = split_top_level_commas_nested(rest.trim());
        let (condition, message) = match parts.as_slice() {
            [condition] => (
                condition.trim().to_string(),
                "'assertion failed'".to_string(),
            ),
            [condition, message] => (condition.trim().to_string(), message.trim().to_string()),
            _ => {
                return Err(SqlError::InvalidSql(
                    "ASSERT expects a condition and an optional message".into(),
                ))
            }
        };
        return parse_routine_if(&format!(
            "IF NOT COALESCE(({condition}), false) THEN RAISE EXCEPTION USING ERRCODE = 'P0004', MESSAGE = {message}; END IF"
        ));
    }
    if let Some(rest) = strip_routine_keyword(statement, "PERFORM") {
        // PERFORM expr is SELECT expr with the rows thrown away. It still sets
        // FOUND, which is how a trigger body asks "did the check function run
        // against a real row".
        return Ok(RoutineStmt::Perform {
            query: parse_single_query(&format!("SELECT {}", rest.trim()))?,
        });
    }
    // A stray clause keyword is syntax, while strings, comments, aliases and
    // longer routine identifiers containing the word are ordinary SQL text.
    if starts_with_plpgsql_word(statement, "EXCEPTION") {
        return Err(SqlError::UnsupportedPlpgsqlFeature(
            "EXCEPTION blocks are not implemented".into(),
        ));
    }
    if oracle::dynamic_sql::enabled() {
        if let Some(dynamic) = oracle::dynamic_sql::parse(statement)? {
            return Ok(RoutineStmt::OracleDynamicExecute(Box::new(dynamic)));
        }
    }
    if let Some(rest) = strip_routine_keyword(statement, "EXECUTE") {
        let rest = rest.trim();
        if rest.is_empty() {
            return Err(SqlError::InvalidSql(
                "dynamic EXECUTE requires a SQL expression".to_string(),
            ));
        }
        return Ok(RoutineStmt::DynamicExecute(RoutineExpr::unbound(
            parse_routine_expr(rest)?,
        )));
    }
    if let Some(rest) = strip_routine_keyword(statement, "RETURN") {
        let rest = rest.trim();
        if let Some(rest) = strip_routine_keyword(rest, "QUERY") {
            return Ok(RoutineStmt::ReturnQuery(parse_single_query(rest.trim())?));
        }
        if let Some(expression) = strip_routine_keyword(rest, "NEXT") {
            if expression.trim().is_empty() {
                return Ok(RoutineStmt::ReturnNext);
            }
            // `RETURN NEXT expression` appends the expression's value as
            // one row, as `RETURN QUERY SELECT expression` does.
            return return_next_expression(expression);
        }
        return Ok(RoutineStmt::Return(
            (!rest.is_empty())
                .then(|| parse_routine_expr(rest))
                .map(|result| result.map(RoutineExpr::unbound))
                .transpose()?,
        ));
    }
    if let Some(rest) = strip_routine_keyword(statement, "OPEN") {
        let (name, arguments) = parameterized_cursors::parse_call(rest.trim())?;
        return Ok(RoutineStmt::OpenCursor { name, arguments });
    }
    if let Some(rest) = strip_routine_keyword(statement, "FETCH") {
        return parse_routine_fetch(rest.trim());
    }
    if let Some(rest) = strip_routine_keyword(statement, "CLOSE") {
        let name = parse_single_routine_identifier(rest.trim(), "CLOSE")?;
        return Ok(RoutineStmt::CloseCursor { name });
    }
    if let Some(idx) = find_top_level_operator(statement, ":=") {
        let target = parse_routine_assignment_target(statement[..idx].trim())?;
        let expr = RoutineExpr::unbound(parse_routine_expr(statement[idx + 2..].trim())?);
        return Ok(RoutineStmt::Assignment { target, expr });
    }
    // PL/pgSQL also accepts `=` as the assignment operator.
    if let Some(idx) = postgres_dialect_forms()
        .then(|| plain_equals_assignment(statement))
        .flatten()
    {
        let target = parse_routine_assignment_target(statement[..idx].trim())?;
        let expr = RoutineExpr::unbound(parse_routine_expr(statement[idx + 1..].trim())?);
        return Ok(RoutineStmt::Assignment { target, expr });
    }
    if routine_query_statement(statement) {
        if let Some((sql, targets, strict)) = extract_query_into(statement)? {
            return Ok(RoutineStmt::SelectInto {
                query: parse_single_query(&sql)?,
                targets,
                strict,
            });
        }
    }
    if let Some((sql, targets)) = extract_returning_into(statement)? {
        return Ok(RoutineStmt::SqlInto {
            statement: parse_single_statement(&sql)?,
            targets,
        });
    }
    if is_raw_function_privilege_list(statement)?
        || crate::session::deferred_constraints::parse_constraint_command(statement)?.is_some()
    {
        // sqlparser has no AST for these PostgreSQL commands. Preserve only a
        // validated constant statement and dispatch through the normal session
        // executor with the same transaction and routine ownership checks.
        return Ok(RoutineStmt::DynamicExecute(RoutineExpr::unbound(
            Expr::Value(Value::SingleQuotedString(statement.to_string()).into()),
        )));
    }
    match parse_single_statement(statement) {
        Ok(statement) => Ok(RoutineStmt::Sql(statement)),
        Err(original) if oracle::collections::routine_constructors_enabled() => {
            if matches!(
                parse_routine_expr(statement),
                Ok(Expr::Identifier(_) | Expr::CompoundIdentifier(_))
            ) {
                return parse_single_statement(&format!("CALL {statement}()"))
                    .map(RoutineStmt::Sql);
            }
            Err(original)
        }
        Err(error) => Err(error),
    }
}

fn strip_routine_keyword<'a>(source: &'a str, keyword: &str) -> Option<&'a str> {
    let rest = strip_prefix_ci(source, keyword)?;
    rest.chars()
        .next()
        .is_none_or(|ch| {
            !sqlparser::dialect::Dialect::is_identifier_part(&PostgreSqlDialect {}, ch)
        })
        .then_some(rest)
}

fn parse_raise_string_literal(sql: &str) -> Result<Option<String>> {
    if starts_escape_string(sql.as_bytes()) {
        use sqlparser::tokenizer::{Token, Tokenizer};
        let tokens = Tokenizer::new(&PostgreSqlDialect {}, sql)
            .tokenize()
            .map_err(|error| SqlError::InvalidSql(error.to_string()))?;
        let mut tokens = tokens
            .into_iter()
            .filter(|token| !matches!(token, Token::Whitespace(_)));
        return Ok(match (tokens.next(), tokens.next()) {
            (Some(Token::EscapedStringLiteral(value)), None) => Some(value),
            _ => None,
        });
    }
    let Some(delimiter) = dollar_quote_delimiter(sql) else {
        return parse_single_quoted_sql_string(sql);
    };
    let rest = &sql[delimiter.len()..];
    let Some(end) = rest.find(&delimiter) else {
        return Err(SqlError::InvalidSql(
            "unterminated dollar-quoted RAISE string".into(),
        ));
    };
    if !rest[end + delimiter.len()..].trim().is_empty() {
        return Ok(None);
    }
    Ok(Some(rest[..end].to_string()))
}

pub(crate) fn parse_routine_raise(statement: &str) -> Result<RoutineStmt> {
    if statement.trim().is_empty() {
        return Ok(RoutineStmt::Rethrow);
    }
    // A RAISE with only options or a format string defaults to EXCEPTION.
    let head = statement.trim_start();
    if starts_with_plpgsql_word(statement, "USING")
        || head.starts_with('\'')
        || starts_escape_string(head.as_bytes())
        || dollar_quote_delimiter(head).is_some()
    {
        return parse_routine_raise(&format!("EXCEPTION {statement}"));
    }
    // Non-error levels report a message and continue, as NOTICE does.
    const ALL_LEVELS: [&str; 5] = ["NOTICE", "WARNING", "INFO", "LOG", "DEBUG"];
    let levels: &[&str] = if postgres_dialect_forms() {
        &ALL_LEVELS
    } else {
        &ALL_LEVELS[..1]
    };
    let message_levels = levels;
    // `RAISE condition_name USING ...`: the condition is the ERRCODE and its
    // name the default message, exactly as `RAISE EXCEPTION USING ERRCODE`.
    if !starts_with_plpgsql_word(statement, "EXCEPTION")
        && !message_levels
            .iter()
            .any(|level| starts_with_plpgsql_word(statement, level))
    {
        if let Some(using) = find_top_level_keyword(statement, "USING") {
            let head = statement[..using].trim();
            if is_plain_condition_name(head) {
                if let Ok(RoutineExceptionCondition::SqlState(_)) =
                    routine_exception_condition(head)
                {
                    let rest = statement[using + "USING".len()..].trim();
                    return parse_routine_raise(&format!(
                        "EXCEPTION USING errcode = '{}', {rest}",
                        normalize_object_name(head)
                    ));
                }
            }
        }
    }
    if !starts_with_plpgsql_word(statement, "EXCEPTION")
        && !message_levels
            .iter()
            .any(|level| starts_with_plpgsql_word(statement, level))
    {
        if let Ok(RoutineExceptionCondition::SqlState(sqlstate)) =
            routine_exception_condition(statement)
        {
            return Ok(RoutineStmt::RaiseException {
                notice: false,
                message: normalize_object_name(statement),
                arguments: Vec::new(),
                detail: None,
                sqlstate,
                error_fields: Box::default(),
            });
        }
    }
    let mut raised_level = None;
    let (notice, rest) = if let Some(rest) = message_levels.iter().find_map(|level| {
        let rest = strip_routine_keyword(statement, level)?;
        raised_level = Some(*level);
        Some(rest)
    }) {
        (true, rest)
    } else if let Some(rest) = strip_routine_keyword(statement, "EXCEPTION") {
        (false, rest)
    } else {
        return Err(SqlError::UnsupportedPlpgsqlFeature(
            "only RAISE EXCEPTION and NOTICE are implemented".to_string(),
        ));
    };
    let rest = rest.trim();
    let using_idx = find_top_level_keyword(rest, "USING");
    let (message_and_arguments, using_options) = using_idx
        .map(|idx| (&rest[..idx], Some(rest[idx + "USING".len()..].trim())))
        .unwrap_or((rest, None));
    let parts = split_top_level_commas_nested(message_and_arguments);
    let mut message = if message_and_arguments.trim().is_empty() {
        None
    } else {
        Some(parse_raise_string_literal(parts[0].trim())?.ok_or_else(|| {
            SqlError::UnsupportedPlpgsqlFeature(
                "RAISE EXCEPTION message must be a string literal".into(),
            )
        })?)
    };
    let mut arguments = parts
        .iter()
        .skip(1)
        .map(|argument| parse_routine_expr(argument.trim()).map(RoutineExpr::unbound))
        .collect::<Result<Vec<_>>>()?;
    let mut sqlstate = if notice { "00000" } else { "P0001" }.to_string();
    let mut detail = None;
    let mut default_message = None;
    let mut error_fields = RaiseErrorFields::default();
    let mut seen = std::collections::HashSet::new();
    if let Some(options) = using_options {
        for option in split_top_level_commas_nested(options) {
            let equals_idx = find_top_level_operator(&option, "=").ok_or_else(|| {
                SqlError::InvalidSql("RAISE EXCEPTION USING option requires =".into())
            })?;
            let name = normalize_object_name(option[..equals_idx].trim());
            if !seen.insert(name.clone()) {
                return Err(SqlError::InvalidSql(format!(
                    "duplicate RAISE EXCEPTION USING {name}"
                )));
            }
            let value = option[equals_idx + 1..].trim();
            if name == "detail" {
                detail = Some(RoutineExpr::unbound(parse_routine_expr(value)?));
                continue;
            }
            if name == "message" {
                if message.is_some() {
                    return Err(SqlError::InvalidSql(
                        "RAISE EXCEPTION message specified twice".into(),
                    ));
                }
                message = Some("%".into());
                arguments.push(RoutineExpr::unbound(parse_routine_expr(value)?));
                continue;
            }
            let parsed = parse_raise_string_literal(value)?.ok_or_else(|| {
                SqlError::UnsupportedPlpgsqlFeature(format!(
                    "RAISE EXCEPTION {name} must be a string literal"
                ))
            })?;
            match name.as_str() {
                "errcode" => {
                    sqlstate = if parsed.len() == 5
                        && parsed
                            .bytes()
                            .all(|byte| byte.is_ascii_digit() || byte.is_ascii_uppercase())
                    {
                        parsed.clone()
                    } else {
                        match routine_exception_condition(&parsed) {
                            Ok(RoutineExceptionCondition::SqlState(state))
                                if parsed == parsed.to_ascii_lowercase() =>
                            {
                                state
                            }
                            _ => {
                                return Err(SqlError::undefined_object(format!(
                                    "unrecognized exception condition \"{parsed}\""
                                )))
                            }
                        }
                    };
                    // Native USING ERRCODE keeps the condition's supplied name
                    // as its default message; numeric codes keep their code.
                    default_message = Some(parsed);
                }
                "constraint" => error_fields.constraint = Some(parsed),
                "table" => error_fields.table = Some(parsed),
                "column" => error_fields.column = Some(parsed),
                "hint" => error_fields.hint = Some(parsed),
                "schema" => error_fields.schema = Some(parsed),
                "datatype" => error_fields.datatype = Some(parsed),
                _ => {
                    return Err(SqlError::UnsupportedPlpgsqlFeature(format!(
                        "RAISE EXCEPTION USING {name} is not implemented"
                    )))
                }
            }
        }
    }
    let message = message
        .or_else(|| using_options.map(|_| default_message.unwrap_or_else(|| sqlstate.clone())))
        .ok_or_else(|| SqlError::InvalidSql("RAISE EXCEPTION requires a message".into()))?;
    if notice {
        let mut chars = message.chars().peekable();
        let mut placeholders = 0;
        while let Some(ch) = chars.next() {
            if ch == '%' {
                if chars.peek() == Some(&'%') {
                    chars.next();
                } else {
                    placeholders += 1;
                }
            }
        }
        if placeholders != arguments.len() {
            return Err(SqlError::InvalidSql(
                "RAISE NOTICE format parameters do not match its placeholders".into(),
            ));
        }
    }
    error_fields.severity = raised_level.filter(|level| *level != "NOTICE");
    Ok(RoutineStmt::RaiseException {
        notice,
        message,
        arguments,
        detail,
        sqlstate,
        error_fields: Box::new(error_fields),
    })
}

pub(crate) fn format_routine_raise_message(template: &str, arguments: &[SqlValue]) -> String {
    let mut result = String::with_capacity(template.len());
    let mut argument_index = 0usize;
    let mut chars = template.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch != '%' {
            result.push(ch);
            continue;
        }
        if chars.peek() == Some(&'%') {
            chars.next();
            result.push('%');
            continue;
        }
        if let Some(argument) = arguments.get(argument_index) {
            let text = match argument {
                SqlValue::Null => "<NULL>".to_string(),
                SqlValue::Bool(flag) => if *flag { "t" } else { "f" }.to_string(),
                value => sql_value_text(value)
                    .unwrap_or_else(|| sql_value_to_json(value.clone()).to_string()),
            };
            result.push_str(&text);
            argument_index += 1;
        } else {
            result.push('%');
        }
    }
    result
}

pub(crate) fn parse_routine_for_loop(statement: &str) -> Result<RoutineStmt> {
    let inner = strip_prefix_ci(statement.trim(), "FOR")
        .ok_or_else(|| SqlError::InvalidSql("FOR loop expected".to_string()))?
        .trim();
    let Some(in_idx) = find_top_level_keyword(inner, "IN") else {
        return Err(SqlError::InvalidSql("FOR loop requires IN".to_string()));
    };
    let iterator = normalize_object_name(inner[..in_idx].trim());
    if iterator.is_empty() {
        return Err(SqlError::InvalidSql(
            "FOR loop requires an iterator variable".to_string(),
        ));
    }
    let after_in = inner[in_idx + "IN".len()..].trim();
    let Some(loop_idx) = find_top_level_keyword(after_in, "LOOP") else {
        return Err(SqlError::InvalidSql("FOR loop requires LOOP".to_string()));
    };
    let mut range_sql = after_in[..loop_idx].trim();
    let reverse = match strip_routine_keyword(range_sql, "REVERSE") {
        Some(rest) => {
            range_sql = rest.trim();
            true
        }
        None => false,
    };
    let body = routine_loop_body(&after_in[loop_idx + "LOOP".len()..])?;
    if reverse && find_top_level_operator(range_sql, "..").is_none() {
        return Err(SqlError::InvalidSql(
            "REVERSE requires an integer FOR loop range".to_string(),
        ));
    }
    if let Some(range_idx) = find_top_level_operator(range_sql, "..") {
        let lower = parse_routine_expr(range_sql[..range_idx].trim())?;
        let upper = parse_routine_expr(range_sql[range_idx + 2..].trim())?;
        Ok(RoutineStmt::ForLoop {
            iterator,
            lower: RoutineExpr::unbound(lower),
            upper: RoutineExpr::unbound(upper),
            reverse,
            body,
        })
    } else if let Some(dynamic) =
        strip_routine_keyword(range_sql, "EXECUTE").filter(|_| postgres_dialect_forms())
    {
        let (query, parameters) = crate::postgres_control::parse_for_execute(dynamic)?;
        Ok(RoutineStmt::DynamicQueryForLoop {
            target: iterator,
            query,
            parameters,
            body,
        })
    } else {
        let tokens = Tokenizer::new(&PostgreSqlDialect {}, range_sql)
            .tokenize()
            .map_err(|error| SqlError::InvalidSql(error.to_string()))?
            .into_iter()
            .filter(|token| !matches!(token, Token::Whitespace(_)))
            .collect::<Vec<_>>();
        if matches!(tokens.as_slice(), [Token::Word(_)])
            || matches!(tokens.as_slice(), [Token::Word(word), Token::LParen, ..] if word.keyword != sqlparser::keywords::Keyword::SELECT)
        {
            let (cursor, arguments) = parameterized_cursors::parse_call(range_sql)?;
            return Ok(RoutineStmt::CursorForLoop {
                target: iterator,
                cursor,
                arguments,
                body,
            });
        }
        Ok(RoutineStmt::QueryForLoop {
            target: iterator,
            query: parse_single_query(range_sql)?,
            body,
        })
    }
}

pub(crate) fn parse_routine_foreach_loop(statement: &str) -> Result<RoutineStmt> {
    let inner = strip_prefix_ci(statement.trim(), "FOREACH")
        .ok_or_else(|| SqlError::InvalidSql("FOREACH loop expected".to_string()))?
        .trim();
    let Some(in_idx) = find_top_level_keyword(inner, "IN") else {
        return Err(SqlError::InvalidSql(
            "FOREACH loop requires IN ARRAY".to_string(),
        ));
    };
    let target_clause = inner[..in_idx].trim();
    let target_words = split_sql_words(target_clause);
    let (target, slice) = match target_words.as_slice() {
        [target] => (normalize_object_name(&unquote_identifier_word(target)), 0),
        [target, slice_keyword, slice] if slice_keyword.eq_ignore_ascii_case("SLICE") => {
            let slice = slice.parse::<usize>().map_err(|_| {
                SqlError::InvalidSql("FOREACH SLICE must be a nonnegative integer".to_string())
            })?;
            (
                normalize_object_name(&unquote_identifier_word(target)),
                slice,
            )
        }
        _ => {
            return Err(SqlError::InvalidSql(
                "FOREACH requires a target and optional SLICE count".to_string(),
            ));
        }
    };
    if target.is_empty() {
        return Err(SqlError::InvalidSql(
            "FOREACH loop requires a target variable".to_string(),
        ));
    }
    let after_in = inner[in_idx + "IN".len()..].trim();
    let after_array = strip_prefix_ci(after_in, "ARRAY")
        .ok_or_else(|| SqlError::InvalidSql("FOREACH loop requires IN ARRAY".to_string()))?
        .trim();
    let Some(loop_idx) = find_top_level_keyword(after_array, "LOOP") else {
        return Err(SqlError::InvalidSql(
            "FOREACH loop requires LOOP".to_string(),
        ));
    };
    let array = parse_routine_expr(after_array[..loop_idx].trim())?;
    let body = routine_loop_body(&after_array[loop_idx + "LOOP".len()..])?;
    Ok(RoutineStmt::ForeachLoop {
        target,
        slice,
        array: RoutineExpr::unbound(array),
        body,
    })
}

/// The statements between a loop's `LOOP` keyword and its closing `END LOOP`.
fn routine_loop_body(after_loop: &str) -> Result<Vec<RoutineStmt>> {
    let body = after_loop.trim().trim_end_matches(';').trim_end();
    let boundaries = routine_boundaries(body)?;
    let Some((start, end, RoutineBoundary::EndLoop)) = boundaries.last() else {
        return Err(SqlError::InvalidSql("LOOP requires END LOOP".into()));
    };
    let tail = Tokenizer::new(&PostgreSqlDialect {}, &body[*end..])
        .tokenize()
        .map_err(|e| SqlError::InvalidSql(e.to_string()))?;
    if tail.iter().any(|t| !matches!(t, Token::Whitespace(_))) {
        return Err(SqlError::UnsupportedPlpgsqlFeature(
            "loop end labels are not implemented".into(),
        ));
    }
    parse_routine_statements(body[..*start].trim())
}

pub(crate) fn parse_routine_plain_loop(statement: &str) -> Result<RoutineStmt> {
    let after = strip_prefix_ci(statement.trim(), "LOOP")
        .ok_or_else(|| SqlError::InvalidSql("LOOP expected".to_string()))?;
    Ok(RoutineStmt::Loop {
        body: routine_loop_body(after)?,
    })
}

pub(crate) fn parse_routine_while_loop(statement: &str) -> Result<RoutineStmt> {
    let inner = strip_prefix_ci(statement.trim(), "WHILE")
        .ok_or_else(|| SqlError::InvalidSql("WHILE loop expected".to_string()))?
        .trim();
    let Some(loop_idx) = find_top_level_keyword(inner, "LOOP") else {
        return Err(SqlError::InvalidSql("WHILE loop requires LOOP".to_string()));
    };
    Ok(RoutineStmt::WhileLoop {
        condition: RoutineExpr::unbound(parse_routine_expr(inner[..loop_idx].trim())?),
        body: routine_loop_body(&inner[loop_idx + "LOOP".len()..])?,
    })
}

pub(crate) fn parse_routine_fetch(rest: &str) -> Result<RoutineStmt> {
    let Some(into_idx) = find_top_level_keyword(rest, "INTO") else {
        return Err(SqlError::InvalidSql(
            "FETCH requires INTO targets".to_string(),
        ));
    };
    let name = parse_single_routine_identifier(rest[..into_idx].trim(), "FETCH")?;
    let targets = routine_target_names(rest[into_idx + "INTO".len()..].trim())?;
    Ok(RoutineStmt::FetchCursor { name, targets })
}

pub(crate) fn parse_routine_assignment_target(target: &str) -> Result<RoutineAssignmentTarget> {
    if !target.contains('[') {
        if oracle::collections::routine_constructors_enabled() {
            if let Expr::Function(function) = parse_routine_expr(target)? {
                if function.name.0.len() == 1 {
                    if let FunctionArguments::List(list) = &function.args {
                        if let [FunctionArg::Unnamed(FunctionArgExpr::Expr(index))] =
                            list.args.as_slice()
                        {
                            return Ok(RoutineAssignmentTarget::ArrayElement {
                                array_name: normalize_object_name(&object_name(&function.name)?),
                                index: RoutineExpr::unbound(index.clone()),
                            });
                        }
                    }
                }
                return Err(SqlError::UnsupportedPlpgsqlFeature(
                    "collection assignments require one subscript on a variable".into(),
                ));
            }
        }
        if let Expr::CompoundIdentifier(parts) = parse_routine_expr(target)? {
            return Ok(RoutineAssignmentTarget::Variable(
                parts
                    .iter()
                    .map(|part| normalize_object_name(&part.value))
                    .collect::<Vec<_>>()
                    .join("."),
            ));
        }
        return Ok(RoutineAssignmentTarget::Variable(normalize_object_name(
            target,
        )));
    }
    let expr = parse_routine_expr(target)?;
    let Expr::CompoundFieldAccess { root, access_chain } = expr else {
        return Err(SqlError::UnsupportedPlpgsqlFeature(format!(
            "routine assignment target {target} is not a supported array element"
        )));
    };
    let Expr::Identifier(ident) = root.as_ref() else {
        return Err(SqlError::UnsupportedPlpgsqlFeature(format!(
            "routine assignment target {target} must use a simple array variable"
        )));
    };
    let [AccessExpr::Subscript(Subscript::Index { index })] = access_chain.as_slice() else {
        return Err(SqlError::UnsupportedPlpgsqlFeature(format!(
            "routine assignment target {target} supports only single array indexes"
        )));
    };
    Ok(RoutineAssignmentTarget::ArrayElement {
        array_name: normalize_object_name(&ident.value),
        index: RoutineExpr::unbound(index.clone()),
    })
}

pub(crate) fn parse_single_routine_identifier(value: &str, statement: &str) -> Result<String> {
    let words = split_sql_words(value);
    let [name] = words.as_slice() else {
        return Err(SqlError::InvalidSql(format!(
            "{statement} requires exactly one cursor name"
        )));
    };
    Ok(normalize_object_name(&unquote_identifier_word(name)))
}

/// A PL/pgSQL condition is evaluated as `SELECT <condition>`, so it may
/// carry its own FROM/WHERE (`IF count(*) = 0 FROM t WHERE ... THEN`); such a
/// condition is the scalar subquery PostgreSQL runs.
fn parse_routine_condition(text: &str) -> Result<Expr> {
    let text = rewrite_postfix_null_tests(text);
    match parse_check_expression(&text) {
        Ok(expr) => Ok(expr),
        Err(error) => {
            if find_top_level_keyword(&text, "FROM").is_some() {
                if let Ok(expr) = parse_check_expression(&format!("(SELECT {text})")) {
                    return Ok(expr);
                }
            }
            Err(error)
        }
    }
}

pub(crate) fn parse_routine_if(statement: &str) -> Result<RoutineStmt> {
    let inner = statement
        .trim()
        .strip_prefix("IF")
        .or_else(|| statement.trim().strip_prefix("if"))
        .ok_or_else(|| SqlError::InvalidSql("IF statement expected".to_string()))?;
    let inner = inner.trim();
    let Some(then_idx) = find_top_level_keyword(inner, "THEN") else {
        return Err(SqlError::InvalidSql(
            "IF statement requires THEN".to_string(),
        ));
    };
    let condition = parse_routine_condition(strip_balanced_outer_parens(&inner[..then_idx]))?;
    let body = inner[then_idx + "THEN".len()..].trim();
    let body = body
        .strip_suffix("END IF")
        .or_else(|| body.strip_suffix("end if"))
        .ok_or_else(|| SqlError::InvalidSql("IF statement requires END IF".to_string()))?
        .trim();
    routine_if_from_condition_and_body(condition, body)
}

pub(crate) fn routine_if_from_condition_and_body(
    condition: Expr,
    body: &str,
) -> Result<RoutineStmt> {
    let (then_sql, else_body) = match find_plpgsql_if_branch(body)? {
        Some((idx, PlpgsqlIfBranch::Elsif)) => {
            let nested = parse_routine_elsif_clause(&body[idx + "ELSIF".len()..])?;
            (&body[..idx], vec![nested])
        }
        Some((idx, PlpgsqlIfBranch::Else)) => (
            &body[..idx],
            parse_routine_statements(&body[idx + "ELSE".len()..])?,
        ),
        None => (body, Vec::new()),
    };
    Ok(RoutineStmt::If {
        condition: RoutineExpr::unbound(condition),
        then_body: parse_routine_statements(then_sql)?,
        else_body,
    })
}

pub(crate) fn parse_routine_elsif_clause(statement: &str) -> Result<RoutineStmt> {
    let statement = statement.trim();
    let Some(then_idx) = find_top_level_keyword(statement, "THEN") else {
        return Err(SqlError::InvalidSql(
            "ELSIF statement requires THEN".to_string(),
        ));
    };
    let condition = parse_routine_condition(strip_balanced_outer_parens(&statement[..then_idx]))?;
    let body = statement[then_idx + "THEN".len()..].trim();
    routine_if_from_condition_and_body(condition, body)
}

pub(crate) fn find_plpgsql_if_branch(value: &str) -> Result<Option<(usize, PlpgsqlIfBranch)>> {
    let mut depth = 0usize;
    for (start, _, kind) in routine_boundaries(value)? {
        match kind {
            RoutineBoundary::Begin
            | RoutineBoundary::If
            | RoutineBoundary::Loop
            | RoutineBoundary::Case => depth += 1,
            RoutineBoundary::End
            | RoutineBoundary::EndIf
            | RoutineBoundary::EndLoop
            | RoutineBoundary::EndCase => depth = depth.saturating_sub(1),
            RoutineBoundary::Else if depth == 0 => return Ok(Some((start, PlpgsqlIfBranch::Else))),
            RoutineBoundary::Elsif if depth == 0 => {
                return Ok(Some((start, PlpgsqlIfBranch::Elsif)))
            }
            _ => {}
        }
    }
    Ok(None)
}

pub(crate) fn routine_query_statement(statement: &str) -> bool {
    let statement = statement.trim_start();
    statement
        .get(..6)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("SELECT"))
        && statement.get(6..).is_some_and(|tail| {
            tail.chars()
                .next()
                .is_none_or(|ch| ch.is_whitespace() || ch == '(')
        })
        || statement
            .get(..4)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("WITH"))
            && statement.get(4..).is_some_and(|tail| {
                tail.chars()
                    .next()
                    .is_none_or(|ch| ch.is_whitespace() || ch == '(')
            })
}

pub(crate) fn extract_query_into(statement: &str) -> Result<Option<(String, Vec<String>, bool)>> {
    let mut search_start = 0usize;
    while let Some(relative_idx) = find_top_level_keyword(&statement[search_start..], "INTO") {
        let into_idx = search_start + relative_idx;
        let after_into = &statement[into_idx + "INTO".len()..];
        let strict_tail = strip_sql_keywords(after_into, &["STRICT"]);
        let mut rest = strict_tail.unwrap_or(after_into);
        let mut targets = Vec::new();
        loop {
            let (target, after_target) = parse_leading_qualified_sql_identifier(
                crate::trim_leading_sql_comments_with_offset(rest).0,
            )?;
            targets.push(normalize_object_name(&target));
            rest = after_target;
            let next = crate::trim_leading_sql_comments_with_offset(rest)
                .0
                .trim_start();
            if let Some(after_comma) = next.strip_prefix(',') {
                rest = after_comma;
            } else {
                break;
            }
        }
        // PL/pgSQL also allows INTO immediately after SELECT, where the
        // result expressions follow the target list.
        let sql = format!("{} {}", statement[..into_idx].trim_end(), rest.trim_start(),)
            .trim()
            .to_string();
        if parse_single_query(&sql).is_ok() {
            return Ok(Some((sql, targets, strict_tail.is_some())));
        }
        search_start = into_idx + "INTO".len();
    }
    Ok(None)
}

pub(crate) fn extract_returning_into(statement: &str) -> Result<Option<(String, Vec<String>)>> {
    let Some(returning_idx) = find_top_level_keyword(statement, "RETURNING") else {
        return Ok(None);
    };
    let after_returning = &statement[returning_idx + "RETURNING".len()..];
    let Some(into_rel_idx) = find_top_level_keyword(after_returning, "INTO") else {
        return Ok(None);
    };
    let into_idx = returning_idx + "RETURNING".len() + into_rel_idx;
    let targets = routine_target_names(&statement[into_idx + "INTO".len()..])?;
    let sql = statement[..into_idx].trim_end().to_string();
    Ok(Some((sql, targets)))
}

pub(crate) fn routine_target_names(targets: &str) -> Result<Vec<String>> {
    let names = split_top_level_commas_nested(targets)
        .into_iter()
        .map(|target| normalize_object_name(target.trim()))
        .filter(|target| !target.is_empty())
        .collect::<Vec<_>>();
    if names.is_empty() {
        return Err(SqlError::InvalidSql(
            "INTO requires at least one target".to_string(),
        ));
    }
    Ok(names)
}

/// PostgreSQL's postfix `x ISNULL` / `x NOTNULL` (the parser knows only the
/// `IS [NOT] NULL` spelling). A word is rewritten only where it follows an
/// operand and is not a function call, outside quoted text.
fn rewrite_postfix_null_tests(expr: &str) -> std::borrow::Cow<'_, str> {
    let lower = expr.to_ascii_lowercase();
    if !lower.contains("isnull") && !lower.contains("notnull") {
        return std::borrow::Cow::Borrowed(expr);
    }
    let bytes = expr.as_bytes();
    let mut out = String::with_capacity(expr.len() + 8);
    let mut index = 0;
    let mut last_significant: Option<u8> = None;
    let is_word = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'$';
    while index < bytes.len() {
        let byte = bytes[index];
        if byte == b'\'' || byte == b'"' {
            let quote = byte;
            let start = index;
            index += 1;
            while index < bytes.len() {
                if bytes[index] == quote {
                    if bytes.get(index + 1) == Some(&quote) {
                        index += 2;
                        continue;
                    }
                    index += 1;
                    break;
                }
                index += 1;
            }
            out.push_str(&expr[start..index]);
            last_significant = Some(quote);
            continue;
        }
        if is_word(byte) {
            let start = index;
            while index < bytes.len() && is_word(bytes[index]) {
                index += 1;
            }
            let word = &expr[start..index];
            let follows_operand = last_significant.is_some_and(|previous| {
                is_word(previous) || matches!(previous, b')' | b'\'' | b'"' | b']')
            });
            let next = expr[index..].trim_start().as_bytes().first().copied();
            let replacement = if follows_operand && next != Some(b'(') {
                if word.eq_ignore_ascii_case("isnull") {
                    Some("IS NULL")
                } else if word.eq_ignore_ascii_case("notnull") {
                    Some("IS NOT NULL")
                } else {
                    None
                }
            } else {
                None
            };
            match replacement {
                Some(text) => out.push_str(text),
                None => out.push_str(word),
            }
            last_significant = Some(bytes[index - 1]);
            continue;
        }
        let ch = expr[index..].chars().next().unwrap();
        out.push(ch);
        if !ch.is_whitespace() {
            last_significant = Some(byte);
        }
        index += ch.len_utf8();
    }
    std::borrow::Cow::Owned(out)
}

pub(crate) fn parse_routine_expr(expr: &str) -> Result<Expr> {
    let expr = rewrite_postfix_null_tests(expr);
    let expr = expr.as_ref();
    let sql = format!("SELECT {expr}");
    let statements = parse_statements(&sql)?
        .into_iter()
        .map(|statement| {
            // Procedural expressions need the same named-argument mapping as
            // query/DML expressions. Otherwise make_interval(days => n) loses
            // its argument in scalar dispatch and silently becomes zero.
            order_by_ordinal::rewrite_dml_call_forms(&statement).unwrap_or(statement)
        })
        .collect::<Vec<_>>();
    let [Statement::Query(query)] = statements.as_slice() else {
        return Err(SqlError::InvalidSql(format!(
            "invalid routine expression {expr}"
        )));
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Err(SqlError::InvalidSql(format!(
            "invalid routine expression {expr}"
        )));
    };
    let [item] = select.projection.as_slice() else {
        return Err(SqlError::InvalidSql(format!(
            "invalid routine expression {expr}"
        )));
    };
    let (expr, _) = select_item_expr_and_alias(item)?;
    Ok(expr.clone())
}

pub(crate) fn parse_single_query(sql: &str) -> Result<Query> {
    let statement = parse_single_statement(sql)?;
    let Statement::Query(query) = statement else {
        return Err(SqlError::InvalidSql(format!(
            "expected SELECT statement, got {sql}"
        )));
    };
    Ok(*query)
}

pub(crate) fn parse_single_statement(sql: &str) -> Result<Statement> {
    let statements = parse_statements(sql)?;
    let [statement] = statements.as_slice() else {
        return Err(SqlError::InvalidSql(format!(
            "expected one SQL statement, got {}",
            statements.len()
        )));
    };
    Ok(statement.clone())
}

pub(crate) fn first_top_level_keyword_index(sql: &str, keywords: &[&str]) -> Option<usize> {
    keywords
        .iter()
        .filter_map(|keyword| find_top_level_keyword(sql, keyword))
        .min()
}

pub(crate) fn split_top_level_keyword(sql: &str, keyword: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut rest = sql.trim();
    while let Some(idx) = find_top_level_keyword(rest, keyword) {
        parts.push(rest[..idx].trim().to_string());
        rest = rest[idx + keyword.len()..].trim();
    }
    if !rest.is_empty() {
        parts.push(rest.to_string());
    }
    parts
}

thread_local! {
    /// Set while a PostgreSQL-dialect body (LANGUAGE plpgsql, DO) is parsed:
    /// `=` assignment and the non-error RAISE levels are PL/pgSQL forms that
    /// the Oracle-compatible routine languages do not accept.
    static POSTGRES_DIALECT_FORMS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Enables PL/pgSQL-only statement forms while a body is parsed.
pub(crate) struct PostgresDialectScope(bool);

impl PostgresDialectScope {
    pub(crate) fn new(enabled: bool) -> Self {
        Self(POSTGRES_DIALECT_FORMS.with(|forms| forms.replace(enabled)))
    }
}

impl Drop for PostgresDialectScope {
    fn drop(&mut self) {
        POSTGRES_DIALECT_FORMS.with(|forms| forms.set(self.0));
    }
}

fn postgres_dialect_forms() -> bool {
    POSTGRES_DIALECT_FORMS.with(std::cell::Cell::get)
}

/// `body` with the keyword `ELSEIF`, which PL/pgSQL accepts as a spelling of
/// `ELSIF`, written as `ELSIF`; `None` when there is none. Strings, quoted
/// identifiers and comments are left alone.
fn elseif_as_elsif(body: &str) -> Option<String> {
    if !body.to_ascii_uppercase().contains("ELSEIF") {
        return None;
    }
    let tokens = sqlparser::tokenizer::Tokenizer::new(&PostgreSqlDialect {}, body)
        .tokenize_with_location()
        .ok()?;
    let mut line_starts = vec![0usize];
    line_starts.extend(body.match_indices('\n').map(|(index, _)| index + 1));
    let mut edits = Vec::new();
    for token in &tokens {
        let sqlparser::tokenizer::Token::Word(word) = &token.token else {
            continue;
        };
        if word.quote_style.is_some() || !word.value.eq_ignore_ascii_case("ELSEIF") {
            continue;
        }
        let line_start = *line_starts.get(
            usize::try_from(token.span.start.line)
                .ok()?
                .checked_sub(1)?,
        )?;
        let column = usize::try_from(token.span.start.column)
            .ok()?
            .checked_sub(1)?;
        let start = body[line_start..]
            .char_indices()
            .nth(column)
            .map(|(index, _)| line_start + index)?;
        edits.push(start);
    }
    let mut out = body.to_string();
    for start in edits.into_iter().rev() {
        if !out[start..].get(..6)?.eq_ignore_ascii_case("ELSEIF") {
            return None;
        }
        out.replace_range(start..start + 6, "ELSIF");
    }
    Some(out)
}

/// `target = expr` where the target is a variable, field or array element:
/// the position of that `=`.
fn plain_equals_assignment(statement: &str) -> Option<usize> {
    let idx = statement.find('=')?;
    let (left, right) = (&statement[..idx], &statement[idx + 1..]);
    if left.ends_with(['<', '>', '!', ':', '=']) || right.starts_with(['=', '>']) {
        return None;
    }
    let left = left.trim();
    let (path, index) = match left.find('[') {
        Some(open) if left.ends_with(']') => (&left[..open], Some(&left[open..])),
        Some(_) => return None,
        None => (left, None),
    };
    let _ = index;
    let identifier = |part: &str| {
        let mut chars = part.chars();
        chars
            .next()
            .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
            && chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '$')
    };
    (!path.is_empty() && path.split('.').all(identifier)).then_some(idx)
}

pub(crate) fn find_top_level_operator(sql: &str, operator: &str) -> Option<usize> {
    let bytes = sql.as_bytes();
    let mut idx = 0usize;
    let mut depth = 0i32;
    let mut single_quoted = false;
    let mut double_quoted = false;
    while idx < bytes.len() {
        if single_quoted {
            if bytes[idx] == b'\'' {
                if bytes.get(idx + 1) == Some(&b'\'') {
                    idx += 2;
                    continue;
                }
                single_quoted = false;
            }
            idx += 1;
            continue;
        }
        if double_quoted {
            if bytes[idx] == b'"' {
                double_quoted = false;
            }
            idx += 1;
            continue;
        }
        if let Some(end) = skip_routine_quoted_fragment(sql, idx) {
            idx = end;
            continue;
        }
        match bytes[idx] {
            b'\'' => single_quoted = true,
            b'"' => double_quoted = true,
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            _ if depth == 0 && bytes[idx..].starts_with(operator.as_bytes()) => return Some(idx),
            _ => {}
        }
        idx += 1;
    }
    None
}

pub(crate) fn list_routines(db: &BicDb) -> Result<Vec<RoutineSchema>> {
    check_sql_catalog_read(db, ROUTINE_COLLECTION, None)?;
    let records = match db.scan_collection(ROUTINE_COLLECTION) {
        Ok(records) => records,
        Err(BicDbError::CollectionNotFound(_)) => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut routines = records
        .into_iter()
        .map(|record| {
            serde_json::from_value::<RoutineSchema>(record.metadata)
                .map(RoutineSchema::with_declared_metadata)
                .map_err(SqlError::from)
        })
        .collect::<Result<Vec<_>>>()?;
    for routine in &routines {
        oracle::invalid_routines::validate(db, routine)?;
    }
    routines.sort_by(|left, right| left.name.cmp(&right.name));
    Ok(routines)
}

pub(crate) fn save_routine(db: &mut BicDb, routine: &RoutineSchema) -> Result<()> {
    for name in routine
        .arg_types
        .iter()
        .map(|arg| arg.pg_type.as_str())
        .chain(std::iter::once(routine.return_type.as_str()))
    {
        if !name.to_ascii_lowercase().contains(crate::citext::NAME) {
            continue;
        }
        if let Some(oid) = resolve_regtype_oid(db, name)? {
            if load_user_type_by_oid(db, i64::from(oid))?
                .is_some_and(|ty| crate::citext::is_member(&ty.kind))
            {
                return Err(crate::citext::unsupported());
            }
        }
    }
    if routine.oracle_invalid.is_some() {
        db.enable_oracle_invalid_routines_v1()?;
    }
    oracle::invalid_routines::validate(db, routine)?;
    if oracle::preview_routine_language_version(&routine.language).is_some() {
        let body = plpgsql_body_from_definition(&routine.definition)?;
        oracle::prepare_hierarchy_save(db, &body)?;
    }
    ensure_routine_collection(db)?;
    let mut metadata = serde_json::to_value(routine)?;
    metadata["catalog_oid"] = serde_json::json!(catalog_routine_oid(routine));
    db.insert(
        ROUTINE_COLLECTION,
        Record::new(routine_storage_key(routine)).with_metadata(metadata),
    )?;
    Ok(())
}

/// Deletes exactly this routine (one overload of its name).
pub(crate) fn delete_routine_schema(db: &mut BicDb, routine: &RoutineSchema) -> Result<bool> {
    match db.delete(ROUTINE_COLLECTION, &routine_storage_key(routine)) {
        Ok(existed) => Ok(existed),
        Err(BicDbError::CollectionNotFound(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn delete_routine(db: &mut BicDb, kind: RoutineKind, name: &str) -> Result<bool> {
    match db.delete(ROUTINE_COLLECTION, &routine_key(kind, name)) {
        Ok(existed) => Ok(existed),
        Err(BicDbError::CollectionNotFound(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn trigger_key(table: &str, name: &str) -> String {
    format!(
        "{}:{}",
        normalize_object_name(table),
        normalize_object_name(name)
    )
}

pub(crate) fn load_trigger(db: &BicDb, table: &str, name: &str) -> Result<Option<TriggerSchema>> {
    match db.get(TRIGGER_COLLECTION, &trigger_key(table, name)) {
        Ok(Some(record)) => Ok(Some(serde_json::from_value(record.metadata.clone())?)),
        Ok(None) | Err(BicDbError::CollectionNotFound(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn find_trigger(
    db: &BicDb,
    name: &str,
    table_name: Option<&str>,
) -> Result<Option<TriggerSchema>> {
    if let Some(table_name) = table_name {
        return load_trigger(db, table_name, name);
    }
    Ok(list_triggers(db)?
        .into_iter()
        .find(|trigger| trigger.name.eq_ignore_ascii_case(name)))
}

pub(crate) fn list_triggers(db: &BicDb) -> Result<Vec<TriggerSchema>> {
    let records = match db.scan_collection(TRIGGER_COLLECTION) {
        Ok(records) => records,
        Err(BicDbError::CollectionNotFound(_)) => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut triggers = records
        .into_iter()
        .map(|record| {
            serde_json::from_value::<TriggerSchema>(record.metadata).map_err(SqlError::from)
        })
        .collect::<Result<Vec<_>>>()?;
    triggers.sort_by(|left, right| {
        left.table_name
            .cmp(&right.table_name)
            .then(left.name.cmp(&right.name))
    });
    Ok(triggers)
}

pub(crate) fn save_trigger(db: &mut BicDb, trigger: &TriggerSchema) -> Result<()> {
    ensure_trigger_collection(db)?;
    let id = trigger_key(&trigger.table_name, &trigger.name);
    crate::session::partition_admission::publish_catalog_changes(
        db,
        vec![(
            TRIGGER_COLLECTION,
            id.clone(),
            Some(Record::new(id).with_metadata(serde_json::to_value(trigger)?)),
        )],
    )?;
    Ok(())
}

pub(crate) fn save_trigger_if_missing(
    db: &mut BicDb,
    trigger: TriggerSchema,
    or_replace: bool,
) -> Result<()> {
    let exists = load_trigger(db, &trigger.table_name, &trigger.name)?.is_some();
    if exists && !or_replace {
        return Err(SqlError::InvalidSql(format!(
            "trigger \"{}\" for relation \"{}\" already exists",
            trigger.name, trigger.table_name
        )));
    }
    save_trigger(db, &trigger)
}

pub(crate) fn delete_trigger(db: &mut BicDb, name: &str, table_name: Option<&str>) -> Result<bool> {
    if let Some(table_name) = table_name {
        if !db.has_collection(TRIGGER_COLLECTION) {
            return Ok(false);
        }
        let id = trigger_key(table_name, name);
        let existed = db.get(TRIGGER_COLLECTION, &id)?.is_some();
        // Still stage a missing delete, so Native grant checks remain in force.
        crate::session::partition_admission::publish_catalog_changes(
            db,
            vec![(TRIGGER_COLLECTION, id, None)],
        )?;
        return Ok(existed);
    }
    for trigger in list_triggers(db)? {
        if trigger.name.eq_ignore_ascii_case(name) {
            return delete_trigger(db, name, Some(&trigger.table_name));
        }
    }
    Ok(false)
}

pub(crate) fn list_notifications(db: &BicDb) -> Result<Vec<NotificationRecord>> {
    let records = match db.scan_collection(NOTIFICATION_COLLECTION) {
        Ok(records) => records,
        Err(BicDbError::CollectionNotFound(_)) => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut notifications = records
        .into_iter()
        .map(|record| {
            serde_json::from_value::<NotificationRecord>(record.metadata).map_err(SqlError::from)
        })
        .collect::<Result<Vec<_>>>()?;
    notifications.sort_by_key(|notification| notification.id);
    Ok(notifications)
}

pub(crate) fn next_notification_id(db: &BicDb) -> Result<i64> {
    Ok(list_notifications(db)?
        .into_iter()
        .map(|notification| notification.id)
        .max()
        .unwrap_or(0)
        + 1)
}

pub(crate) fn save_notification(db: &mut BicDb, notification: NotificationRecord) -> Result<()> {
    ensure_notification_collection(db)?;
    db.insert(
        NOTIFICATION_COLLECTION,
        Record::new(notification.id.to_string()).with_metadata(serde_json::to_value(notification)?),
    )?;
    Ok(())
}

pub(crate) fn load_sequence(db: &BicDb, sequence: &str) -> Result<Option<SequenceSchema>> {
    match db.get(SEQUENCE_COLLECTION, sequence) {
        Ok(Some(record)) => Ok(Some(serde_json::from_value(record.metadata.clone())?)),
        Ok(None) => Ok(None),
        Err(BicDbError::CollectionNotFound(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn load_sequence_required(db: &BicDb, sequence: &str) -> Result<SequenceSchema> {
    load_sequence(db, sequence)?
        .ok_or_else(|| SqlError::InvalidSql(format!("relation \"{sequence}\" does not exist")))
}

pub(crate) fn advance_sequence(sequence: &mut SequenceSchema) -> Result<i64> {
    let value = if sequence.is_called {
        sequence
            .last_value
            .checked_add(sequence.increment_by)
            .ok_or_else(|| {
                SqlError::sequence_generator_limit(format!(
                    "nextval: reached {} value of sequence \"{}\" ({})",
                    if sequence.increment_by >= 0 {
                        "maximum"
                    } else {
                        "minimum"
                    },
                    sequence.name,
                    if sequence.increment_by >= 0 {
                        sequence.max_value
                    } else {
                        sequence.min_value
                    }
                ))
            })?
    } else {
        sequence.last_value
    };
    if value > sequence.max_value || value < sequence.min_value {
        if sequence.cycle {
            sequence.last_value = if sequence.increment_by >= 0 {
                sequence.min_value
            } else {
                sequence.max_value
            };
        } else {
            return Err(SqlError::sequence_generator_limit(format!(
                "nextval: reached {} value of sequence \"{}\" ({})",
                if sequence.increment_by >= 0 {
                    "maximum"
                } else {
                    "minimum"
                },
                sequence.name,
                if sequence.increment_by >= 0 {
                    sequence.max_value
                } else {
                    sequence.min_value
                }
            )));
        }
    } else {
        sequence.last_value = value;
    }
    sequence.is_called = true;
    Ok(sequence.last_value)
}

pub(crate) fn list_sequences(db: &BicDb) -> Result<Vec<SequenceSchema>> {
    let records = match db.scan_collection(SEQUENCE_COLLECTION) {
        Ok(records) => records,
        Err(BicDbError::CollectionNotFound(_)) => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut sequences = records
        .into_iter()
        .map(|record| {
            serde_json::from_value::<SequenceSchema>(record.metadata).map_err(SqlError::from)
        })
        .collect::<Result<Vec<_>>>()?;
    sequences.sort_by(|left, right| left.name.cmp(&right.name));
    Ok(sequences)
}

pub(crate) fn save_sequence(db: &mut BicDb, sequence: &SequenceSchema) -> Result<()> {
    ensure_sequence_collection(db)?;
    db.insert(
        SEQUENCE_COLLECTION,
        Record::new(sequence.name.clone()).with_metadata(serde_json::to_value(sequence)?),
    )?;
    Ok(())
}

pub(crate) fn create_sequence_if_missing(
    db: &mut BicDb,
    sequence: SequenceSchema,
    if_not_exists: bool,
) -> Result<()> {
    require_user_relation_name(&sequence.name)?;
    if load_sequence(db, &sequence.name)?.is_some() {
        if if_not_exists {
            return Ok(());
        }
        return Err(SqlError::InvalidSql(format!(
            "relation \"{}\" already exists",
            sequence.name
        )));
    }
    if relation_exists(db, &sequence.name) {
        return Err(SqlError::InvalidSql(format!(
            "relation {} already exists",
            sequence.name
        )));
    }
    require_unused_relation_oid(db, sequence_oid(&sequence.name))?;
    save_sequence(db, &sequence)
}

pub(crate) fn delete_sequence(db: &mut BicDb, sequence: &str) -> Result<bool> {
    match db.delete(SEQUENCE_COLLECTION, sequence) {
        Ok(existed) => Ok(existed),
        Err(BicDbError::CollectionNotFound(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn alter_table_add_column(
    mut rows: DdlRows<'_>,
    table: &str,
    schema: &mut TableSchema,
    column_def: &ColumnDef,
    if_not_exists: bool,
    expression_default: Option<SqlValue>,
) -> Result<()> {
    let db = &*rows.db;
    let mut column = column_schema_from_def(db, column_def)?;
    if schema.column(&column.name).is_some() {
        if if_not_exists {
            return Ok(());
        }
        return Err(SqlError::InvalidSql(format!(
            "column \"{}\" of relation \"{}\" already exists",
            column.name, table
        )));
    }
    let stored_default = column_default_value(column_def)?;
    column.default_value = stored_default.clone();
    // Existing rows take the default; an expression default the caller has
    // already evaluated (a cast to a catalog type) fills them too.
    let default = stored_default.or(expression_default);
    let column_name = column.name.clone();
    let column_nullable = column.nullable;
    let mut unique_definition = column_def.clone();
    unique_definition
        .options
        .retain(|option| matches!(option.option, ColumnOption::Unique(_)));
    let unique_constraints = column_constraints_from_def(
        table,
        &unique_definition,
        &column,
        oracle::default_unique_null_policy(db)?,
    )?;
    let added_unique = !unique_constraints.is_empty();
    let mut updated_schema = schema.clone();
    updated_schema.add_column(column);
    if !column_nullable {
        for record in rows.visible(table)? {
            if matches!(
                default.clone().unwrap_or_else(|| record_column_value(
                    &record,
                    &updated_schema,
                    &column_name
                )),
                SqlValue::Null
            ) {
                return Err(constraint_violation(
                    "23502",
                    format!(
                        "column \"{}\" of relation \"{}\" contains null values",
                        column_name, table
                    ),
                    Some(table.to_string()),
                    Some(column_name.clone()),
                    Some(not_null_constraint_name(table, &column_name)),
                ));
            }
        }
    }
    if !unique_constraints.is_empty() {
        let mut candidates = rows.visible(table)?;
        if let Some(default) = default.as_ref() {
            for record in &mut candidates {
                set_record_column(record, Some(&updated_schema), &column_name, default.clone())?;
            }
        }
        for constraint in &unique_constraints {
            if table_constraint_name_exists(&updated_schema, constraint_name(constraint)) {
                return Err(SqlError::duplicate_constraint(
                    table,
                    constraint_name(constraint),
                ));
            }
            validate_constraint_columns(db, table, &updated_schema, constraint)?;
            let (ConstraintSchema::Unique { name, columns, .. }
            | ConstraintSchema::UniqueWithNullPolicy { name, columns, .. }) = constraint
            else {
                unreachable!("unique column constraints");
            };
            validate_unique_key_records(
                table,
                &updated_schema,
                name,
                columns,
                &candidates,
                false,
                constraint.unique_null_policy(),
            )?;
        }
        updated_schema.constraints.extend(unique_constraints);
        validate_unique_constraint_index_compatibility(db, &updated_schema)?;
    }
    if let Some(default) = default {
        rows.rewrite(table, |record| {
            let mut record = record.clone();
            set_record_column(
                &mut record,
                Some(&updated_schema),
                &column_name,
                default.clone(),
            )?;
            Ok(Some(record))
        })?;
    }
    if added_unique {
        ensure_unique_constraint_indexes_for_schema(rows.db, &updated_schema)?;
    }
    *schema = updated_schema;
    save_schema(rows.db, schema)
}

pub(crate) fn drop_column_index(schema: &TableSchema, column: &str) -> Option<usize> {
    schema
        .columns
        .iter()
        .position(|candidate| candidate.name.eq_ignore_ascii_case(column))
}

pub(crate) fn alter_table_drop_column(
    mut rows: DdlRows<'_>,
    table: &str,
    schema: &mut TableSchema,
    column: &str,
    if_exists: bool,
    dependent_statistics: &[Record],
) -> Result<()> {
    let Some(idx) = drop_column_index(schema, column) else {
        if if_exists {
            crate::statement_context::report_notice(
                None,
                "00000",
                format!(
                    "column \"{column}\" of relation \"{}\" does not exist, skipping",
                    relation_name_for_message(table)
                ),
            );
            return Ok(());
        }
        return Err(SqlError::InvalidSql(format!(
            "column \"{column}\" of relation \"{table}\" does not exist"
        )));
    };
    let actual = schema.columns[idx].name.clone();
    let drops_primary_key = schema.columns[idx].primary_key;
    schema
        .virtual_generated_columns
        .retain(|candidate| candidate != &actual);
    if drops_primary_key {
        ensure_primary_key_unreferenced(rows.db, table, schema, &actual)?;
    }
    let previous_primary_key_index = drops_primary_key
        .then(|| primary_key_index_definition_for_schema(schema))
        .flatten();
    schema.columns.remove(idx);
    if drops_primary_key {
        // PostgreSQL drops the primary key with any of its columns. The
        // rows are re-keyed under the hidden row identity a table without a
        // primary key uses.
        let primary_key_name = schema.primary_key_constraint_name();
        schema
            .constraints
            .retain(|constraint| constraint_name(constraint) != primary_key_name);
        for column in &mut schema.columns {
            column.primary_key = false;
        }
        schema.primary_key_name = None;
        schema.implicit_primary_key_name = None;
        schema.columns.push(synthetic_primary_key_column());
    }
    schema.constraints.retain(|constraint| match constraint {
        ConstraintSchema::Unique { columns, .. }
        | ConstraintSchema::UniqueWithNullPolicy { columns, .. }
        | ConstraintSchema::ForeignKey { columns, .. } => !columns
            .iter()
            .any(|candidate| candidate.eq_ignore_ascii_case(&actual)),
        ConstraintSchema::Check { expression, .. } => !expression
            .split(|ch: char| !ch.is_alphanumeric() && ch != '_')
            .any(|token| token.eq_ignore_ascii_case(&actual)),
        ConstraintSchema::Exclusion {
            equal_columns,
            range,
            predicate,
            ..
        } => {
            !equal_columns
                .iter()
                .any(|candidate| candidate.eq_ignore_ascii_case(&actual))
                && !range.as_ref().is_some_and(|range| {
                    range.start_column.eq_ignore_ascii_case(&actual)
                        || range.end_column.eq_ignore_ascii_case(&actual)
                })
                && !predicate.as_ref().is_some_and(|expression| {
                    expression
                        .split(|ch: char| !ch.is_alphanumeric() && ch != '_')
                        .any(|token| token.eq_ignore_ascii_case(&actual))
                })
        }
    });
    schema.indexes.retain(|index| {
        if index.partition_only {
            return !crate::ddl_alter::index_references_column(index, &actual);
        }
        !index
            .expression
            .split(',')
            .map(|part| part.trim().trim_matches('"'))
            .any(|candidate| candidate.eq_ignore_ascii_case(&actual))
    });
    if drops_primary_key {
        if let Some(index) = previous_primary_key_index {
            if rows
                .db
                .index_definitions()
                .iter()
                .any(|existing| existing.name.eq_ignore_ascii_case(&index.name))
            {
                rows.db.drop_index(&index.name)?;
            }
        }
        // Rows as the open transaction sees them; a row it has modified
        // cannot change identity under it (`remove_replaced` refuses).
        let records = rows.visible(table)?;
        let mut rekeyed = Vec::with_capacity(records.len());
        for mut record in records {
            let old_id = record.id.clone();
            remove_record_column(&mut record, &actual);
            let fields = record_fields_for_schema(&record, schema);
            rekeyed.push((old_id, record_from_fields(table, Some(schema), fields)?));
        }
        for (old_id, _) in &rekeyed {
            rows.remove_replaced(table, old_id)?;
        }
        for (_, record) in rekeyed {
            rows.store(table, record)?;
        }
    } else {
        rows.rewrite(table, |record| {
            let mut record = record.clone();
            remove_record_column(&mut record, &actual);
            Ok(Some(record))
        })?;
    }
    let changes = dependent_statistics
        .iter()
        .map(|record| (crate::stats_ext::STATS_COLLECTION, record.id.clone(), None))
        .collect();
    save_schema_with_catalog_changes(rows.db, schema, changes)
}

/// A primary key that another table's foreign key references cannot be
/// dropped with its column (PostgreSQL requires CASCADE, which would drop the
/// referencing constraints; that form is not supported here).
fn ensure_primary_key_unreferenced(
    db: &BicDb,
    table: &str,
    schema: &TableSchema,
    column: &str,
) -> Result<()> {
    let primary_key_columns = primary_key_columns_for_schema(schema);
    for other in list_schemas(db)? {
        for constraint in &other.constraints {
            let ConstraintSchema::ForeignKey {
                foreign_table,
                referred_columns,
                ..
            } = constraint
            else {
                continue;
            };
            if foreign_table.eq_ignore_ascii_case(table)
                && referred_columns.len() == primary_key_columns.len()
                && referred_columns.iter().all(|referred| {
                    primary_key_columns
                        .iter()
                        .any(|key| key.eq_ignore_ascii_case(referred))
                })
            {
                return Err(SqlError::RaisedException {
                    sqlstate: "2BP01".into(),
                    message: format!(
                        "cannot drop column {column} of table {table} because other objects depend on it"
                    ),
                    detail: None,
                });
            }
        }
    }
    Ok(())
}

pub(crate) fn synthetic_primary_key_column() -> ColumnSchema {
    ColumnSchema {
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
        comment: None,
        attributes: Default::default(),
    }
}

pub(crate) fn alter_table_rename_column(
    db: &mut BicDb,
    table: &str,
    schema: &mut TableSchema,
    old_column: &str,
    new_column: &str,
    updated_statistics: Vec<Record>,
) -> Result<()> {
    if schema.column(new_column).is_some() {
        return Err(SqlError::InvalidSql(format!(
            "column \"{new_column}\" of relation \"{table}\" already exists"
        )));
    }
    let Some(idx) = drop_column_index(schema, old_column) else {
        return Err(SqlError::InvalidSql(format!(
            "column \"{old_column}\" of relation \"{table}\" does not exist"
        )));
    };
    if schema.columns[idx].primary_key {
        return Err(SqlError::Unsupported(
            "ALTER TABLE RENAME COLUMN for primary key columns is not supported".to_string(),
        ));
    }
    crate::stats_ext::require_stats_records_reader(db, &updated_statistics)?;
    let old_actual = schema.columns[idx].name.clone();
    for column in &mut schema.virtual_generated_columns {
        if *column == schema.columns[idx].name {
            *column = new_column.to_string();
        }
    }
    schema.columns[idx].name = new_column.to_string();
    rename_column_references(schema, &old_actual, new_column);
    for mut record in db.scan_collection(table)? {
        rename_record_column(&mut record, &old_actual, new_column);
        db.insert(table, record)?;
    }
    let changes = updated_statistics
        .into_iter()
        .map(|record| {
            (
                crate::stats_ext::STATS_COLLECTION,
                record.id.clone(),
                Some(record),
            )
        })
        .collect();
    save_schema_with_catalog_changes(db, schema, changes)
}

pub(crate) fn alter_table_rename_table(
    db: &mut BicDb,
    old_table: &str,
    new_table: &str,
    schema: &mut TableSchema,
    track_undo: bool,
) -> Result<Option<DdlUndo>> {
    require_user_relation_name(new_table)?;
    if user_collection_names(db)
        .iter()
        .any(|name| name.eq_ignore_ascii_case(new_table))
    {
        return Err(SqlError::InvalidSql(format!(
            "relation \"{new_table}\" already exists"
        )));
    }
    let primary_key_name = schema
        .primary_key_column()
        .map(|_| schema.primary_key_constraint_name());
    // Outside a transaction block the rename is catalog-only: rows, indexes
    // and flashback history stay where they are. Inside one, the copy path
    // below provides the undo image; it is also the fallback when the
    // storage layer cannot rename this collection in place.
    if !track_undo {
        match db.rename_collection(old_table, new_table) {
            Ok(()) => {
                let sequences = list_sequences(db)?
                    .into_iter()
                    .filter(|sequence| sequence.owned_by_table.as_deref() == Some(old_table))
                    .collect::<Vec<_>>();
                delete_schema(db, old_table)?;
                schema.name = new_table.to_string();
                if schema.primary_key_name.is_none() {
                    schema.primary_key_name = primary_key_name;
                    schema.implicit_primary_key_name = None;
                }
                for mut sequence in sequences {
                    sequence.owned_by_table = Some(new_table.to_string());
                    save_sequence(db, &sequence)?;
                }
                save_schema(db, schema)?;
                sql_index_definitions_cache_clear();
                return Ok(None);
            }
            Err(BicDbError::Unsupported(_)) => {}
            Err(error) => return Err(error.into()),
        }
    }
    let records = db.scan_collection(old_table)?;
    let indexes = db
        .index_definitions()
        .into_iter()
        .filter(|index| index.collection.eq_ignore_ascii_case(old_table))
        .collect::<Vec<_>>();
    let sequences = list_sequences(db)?
        .into_iter()
        .filter(|sequence| sequence.owned_by_table.as_deref() == Some(old_table))
        .collect::<Vec<_>>();
    let undo = track_undo.then(|| DdlUndo::RestoreRenamedTable {
        old_table: old_table.to_string(),
        new_table: new_table.to_string(),
        records: records.clone(),
        indexes: indexes.clone(),
        schema: schema.clone(),
        sequences: sequences.clone(),
    });

    let result = (|| -> Result<()> {
        db.create_collection(new_table)?;
        db.batch_insert(new_table, records)?;
        db.drop_collection(old_table)?;
        for index in &indexes {
            db.create_index(IndexDefinition {
                nulls_not_distinct: false,
                name: index.name.clone(),
                collection: new_table.to_string(),
                fields: index.fields.clone(),
                unique: index.unique,
                kind: index.kind.clone(),
                predicate: None,
                exclusion: None,
            })?;
        }
        delete_schema(db, old_table)?;
        schema.name = new_table.to_string();
        if schema.primary_key_name.is_none() {
            schema.primary_key_name = primary_key_name;
            schema.implicit_primary_key_name = None;
        }
        for sequence in &sequences {
            let mut sequence = sequence.clone();
            sequence.owned_by_table = Some(new_table.to_string());
            save_sequence(db, &sequence)?;
        }
        save_schema(db, schema)
    })();

    if let Err(error) = result {
        if let Some(undo) = undo.clone() {
            apply_rename_table_undo(db, undo)?;
        }
        return Err(error);
    }

    Ok(undo)
}

pub(crate) fn restore_table_state(
    db: &mut BicDb,
    table: &str,
    schema: &TableSchema,
    records: Vec<Record>,
    dependent_statistics: Vec<Record>,
) -> Result<()> {
    crate::stats_ext::require_stats_records_reader(db, &dependent_statistics)?;
    let restore_ids = records
        .iter()
        .map(|record| record.id.clone())
        .collect::<BTreeSet<_>>();
    for record in db.scan_collection(table)? {
        if !restore_ids.contains(&record.id) {
            db.delete(table, &record.id)?;
        }
    }
    for record in records {
        db.insert(table, record)?;
    }
    let changes = dependent_statistics
        .into_iter()
        .map(|record| {
            (
                crate::stats_ext::STATS_COLLECTION,
                record.id.clone(),
                Some(record),
            )
        })
        .collect();
    save_schema_with_catalog_changes(db, schema, changes)
}

fn validate_routine_continue(statements: &[RoutineStmt], in_loop: bool) -> Result<()> {
    for statement in statements {
        match statement {
            RoutineStmt::Block { body, handlers, .. } => {
                validate_routine_continue(body, in_loop)?;
                for handler in handlers {
                    validate_routine_continue(&handler.statements, in_loop)?;
                }
            }
            RoutineStmt::ContinueLoop if !in_loop => {
                return Err(SqlError::InvalidSql(
                    "CONTINUE cannot be used outside a loop".into(),
                ))
            }
            RoutineStmt::ExitLoop if !in_loop => {
                return Err(SqlError::InvalidSql(
                    "EXIT cannot be used outside a loop".into(),
                ))
            }
            RoutineStmt::If {
                then_body,
                else_body,
                ..
            } => {
                validate_routine_continue(then_body, in_loop)?;
                validate_routine_continue(else_body, in_loop)?;
            }
            RoutineStmt::Case {
                arms, else_body, ..
            } => {
                for arm in arms {
                    validate_routine_continue(arm, in_loop)?;
                }
                if let Some(body) = else_body {
                    validate_routine_continue(body, in_loop)?;
                }
            }
            RoutineStmt::ForLoop { body, .. }
            | RoutineStmt::ForeachLoop { body, .. }
            | RoutineStmt::QueryForLoop { body, .. }
            | RoutineStmt::CursorForLoop { body, .. }
            | RoutineStmt::DynamicQueryForLoop { body, .. }
            | RoutineStmt::Loop { body }
            | RoutineStmt::WhileLoop { body, .. } => validate_routine_continue(body, true)?,
            _ => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod cursor_loop_tests {
    use super::*;

    #[test]
    fn bound_cursor_loops_rebind_parameters_close_and_support_loop_control() {
        let root = tempfile::tempdir().unwrap();
        let mut db = BicDb::open(root.path()).unwrap();
        let mut session = SqlSession::new(&mut db);
        session.execute("CREATE TABLE cursor_values(k INT PRIMARY KEY,bucket INT,n INT); INSERT INTO cursor_values VALUES(1,1,1),(2,1,2),(3,1,3),(4,1,4),(5,2,8)").unwrap();
        session
            .execute(
                r#"CREATE FUNCTION cursor_control(p_bucket INT) RETURNS INT LANGUAGE plpgsql AS $$
            DECLARE c CURSOR FOR SELECT n FROM cursor_values WHERE bucket=p_bucket ORDER BY k;
                    total INT := 0; first_value INT;
            BEGIN
                FOR r IN c LOOP
                    IF r.n=2 THEN CONTINUE; END IF;
                    total:=total+r.n;
                    EXIT WHEN r.n>=3;
                END LOOP;
                OPEN c; FETCH c INTO first_value; CLOSE c;
                RETURN total*10+coalesce(first_value,0);
            END$$"#,
            )
            .unwrap();
        for (bucket, expected) in [(1, 41), (2, 88), (3, 0), (1, 41)] {
            let rows = session
                .execute(&format!("SELECT cursor_control({bucket})"))
                .unwrap();
            assert_eq!(rows.rows[0][0], SqlValue::Int(expected));
        }
        session
            .execute(
                r#"CREATE FUNCTION cursor_found(p_bucket INT) RETURNS BOOLEAN LANGUAGE plpgsql AS $$
            DECLARE c CURSOR FOR SELECT n FROM cursor_values WHERE bucket=p_bucket;
            BEGIN FOR r IN c LOOP NULL; END LOOP; RETURN found; END$$"#,
            )
            .unwrap();
        for (bucket, expected) in [(1, true), (3, false), (2, true)] {
            assert_eq!(
                session
                    .execute(&format!("SELECT cursor_found({bucket})"))
                    .unwrap()
                    .rows[0][0],
                SqlValue::Bool(expected)
            );
        }
    }

    #[test]
    fn cursor_loop_errors_close_owned_cursors_and_preserve_prior_opens() {
        let root = tempfile::tempdir().unwrap();
        let mut db = BicDb::open(root.path()).unwrap();
        let mut session = SqlSession::new(&mut db);
        session
            .execute("CREATE TABLE cursor_values(n INT); INSERT INTO cursor_values VALUES(7),(9)")
            .unwrap();
        session
            .execute(
                r#"CREATE FUNCTION cursor_error_recovery() RETURNS INT LANGUAGE plpgsql AS $$
            DECLARE c CURSOR FOR SELECT n FROM cursor_values ORDER BY n; v INT; z INT;
            BEGIN
                FOR r IN c LOOP z:=1/(r.n-r.n); END LOOP;
                RETURN 0;
            EXCEPTION WHEN SQLSTATE '22012' THEN
                OPEN c; FETCH c INTO v; CLOSE c; RETURN v;
            END$$"#,
            )
            .unwrap();
        session
            .execute(
                r#"CREATE FUNCTION cursor_prior_open() RETURNS INT LANGUAGE plpgsql AS $$
            DECLARE c CURSOR FOR SELECT n FROM cursor_values ORDER BY n; v INT;
            BEGIN OPEN c; FOR r IN c LOOP NULL; END LOOP; RETURN 0;
            EXCEPTION WHEN SQLSTATE '42P03' THEN FETCH c INTO v; CLOSE c; RETURN v;
            END$$"#,
            )
            .unwrap();
        for function in ["cursor_error_recovery", "cursor_prior_open"] {
            for _ in 0..2 {
                assert_eq!(
                    session
                        .execute(&format!("SELECT {function}()"))
                        .unwrap()
                        .rows[0][0],
                    SqlValue::Int(7)
                );
            }
        }
    }

    #[test]
    fn nested_bound_cursors_resolve_outer_record_parameters() {
        let root = tempfile::tempdir().unwrap();
        let mut db = BicDb::open(root.path()).unwrap();
        let mut session = SqlSession::new(&mut db);
        session.execute("CREATE TABLE cursor_values(bucket INT,n INT); INSERT INTO cursor_values VALUES(1,2),(1,3),(2,5)").unwrap();
        session.execute(r#"CREATE FUNCTION nested_cursors() RETURNS INT LANGUAGE plpgsql AS $$
            DECLARE parents CURSOR FOR SELECT DISTINCT bucket FROM cursor_values ORDER BY bucket;
                    children CURSOR FOR SELECT n FROM cursor_values WHERE bucket=r.bucket ORDER BY n;
                    total INT:=0;
            BEGIN
                FOR r IN parents LOOP
                    FOR child IN children LOOP total:=total+r.bucket*child.n; END LOOP;
                END LOOP;
                RETURN total;
            END$$"#).unwrap();
        for _ in 0..2 {
            assert_eq!(
                session.execute("SELECT nested_cursors()").unwrap().rows[0][0],
                SqlValue::Int(15)
            );
        }
    }

    #[test]
    fn quoted_cursor_parameters_resolve_after_row_columns() {
        let root = tempfile::tempdir().unwrap();
        let mut db = BicDb::open(root.path()).unwrap();
        let mut session = SqlSession::new(&mut db);
        session.execute("CREATE TABLE cursor_values(bucket INT,n INT); INSERT INTO cursor_values VALUES(1,5),(2,9)").unwrap();
        session
            .execute(
                r#"CREATE FUNCTION quoted_cursor("P_BUCKET" INT) RETURNS INT LANGUAGE plpgsql AS $$
            DECLARE c CURSOR FOR SELECT n FROM cursor_values WHERE bucket="P_BUCKET";
                    total INT:=0;
            BEGIN FOR r IN c LOOP total:=total+r.n; END LOOP; RETURN total; END$$"#,
            )
            .unwrap();
        session
            .execute(
                r#"CREATE FUNCTION quoted_column("BUCKET" INT) RETURNS INT LANGUAGE plpgsql AS $$
            DECLARE c CURSOR FOR SELECT n FROM cursor_values WHERE "bucket"=1;
                    total INT:=0;
            BEGIN FOR r IN c LOOP total:=total+r.n; END LOOP; RETURN total; END$$"#,
            )
            .unwrap();
        for (query, expected) in [
            ("SELECT quoted_cursor(1)", 5),
            ("SELECT quoted_cursor(2)", 9),
            ("SELECT quoted_column(2)", 5),
        ] {
            assert_eq!(
                session.execute(query).unwrap().rows[0][0],
                SqlValue::Int(expected)
            );
        }
    }
}

#[cfg(test)]
mod temporal_type_tests {
    use crate::*;

    #[test]
    fn postgres_routines_preserve_declared_calendar_and_temporal_operator_types() {
        let directory = tempfile::tempdir().unwrap();
        let mut db = BicDb::open(directory.path()).unwrap();
        let mut session = SqlSession::new(&mut db);
        for ddl in [
            "CREATE FUNCTION native_month(p_stamp TIMESTAMP,p_step INTERVAL) RETURNS TIMESTAMP LANGUAGE plpgsql AS $$BEGIN RETURN p_stamp+p_step; END$$",
            "CREATE FUNCTION native_local(p_stamp TIMESTAMP) RETURNS TIMESTAMP LANGUAGE plpgsql AS $$DECLARE p ALIAS FOR $1; shifted TIMESTAMP:=p+INTERVAL '1 month'; step INTERVAL:=INTERVAL '1 day'; BEGIN RETURN shifted+step; END$$",
            "CREATE FUNCTION native_date_shift(p_day DATE,p_days INT) RETURNS DATE LANGUAGE plpgsql AS $$BEGIN RETURN p_day+p_days; END$$",
            "CREATE FUNCTION native_date_month(p_day DATE,p_step INTERVAL) RETURNS TIMESTAMP LANGUAGE plpgsql AS $$BEGIN RETURN p_day+p_step; END$$",
            "CREATE FUNCTION native_interval_literal() RETURNS INTERVAL LANGUAGE plpgsql AS $$BEGIN RETURN INTERVAL '1 month'; END$$",
            "CREATE FUNCTION native_delta(p_left TIMESTAMP,p_right TIMESTAMP) RETURNS INTERVAL LANGUAGE plpgsql AS $$BEGIN RETURN p_left-p_right; END$$",
        ] {session.execute(ddl).unwrap();}
        for (sql,expected) in [
            ("SELECT native_month(TIMESTAMP '2024-02-29 12:34:56.9',INTERVAL '1 month')","2024-03-29 12:34:56.9"),
            ("SELECT native_local(TIMESTAMP '2024-02-29 12:34:56.9')","2024-03-30 12:34:56.9"),
            ("SELECT native_date_shift(DATE '2024-02-29',1)","2024-03-01"),
            ("SELECT native_date_month(DATE '2024-02-29',INTERVAL '1 month')","2024-03-29 00:00:00"),
            ("SELECT native_delta(TIMESTAMP '2024-03-01 00:00:01.123456',TIMESTAMP '2024-03-01 00:00:00.123455')","00:00:01.000001"),
        ] {assert_eq!(session.execute(sql).unwrap().rows[0][0].to_cell(),expected,"{sql}");}
        for sql in [
            "SELECT native_month(NULL,INTERVAL '1 month')",
            "SELECT native_month(TIMESTAMP '2024-02-29 12:34:56.9',NULL)",
        ] {
            assert_eq!(session.execute(sql).unwrap().rows[0][0], SqlValue::Null);
        }
        let default_interval =
            session.execute("SELECT INTERVAL '1 month'").unwrap().rows[0][0].clone();
        assert_eq!(
            session
                .execute("SELECT native_interval_literal()")
                .unwrap()
                .rows[0][0],
            default_interval
        );
        session.execute("SET intervalstyle=iso_8601").unwrap();
        assert_eq!(
            session
                .execute("SELECT native_interval_literal()")
                .unwrap()
                .rows[0][0]
                .to_cell(),
            "P1M"
        );
        session.execute("RESET intervalstyle").unwrap();
        session.execute("DO $$DECLARE stamp TIMESTAMP:=TIMESTAMP '2024-02-29 12:34:56.9'; shifted TIMESTAMP:=stamp+INTERVAL '1 month'; BEGIN IF shifted<>TIMESTAMP '2024-03-29 12:34:56.9' THEN RAISE EXCEPTION 'native temporal type was lost'; END IF; END$$").unwrap();
    }
}

fn starts_with_plpgsql_word(value: &str, word: &str) -> bool {
    value
        .get(..word.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(word))
        && value[word.len()..]
            .chars()
            .next()
            .is_none_or(|ch| ch.is_whitespace() || ch == '(')
}

/// Byte ranges of a PL/pgSQL CASE statement (`value` starts with CASE).
struct PlpgsqlCaseStatement {
    /// The simple-CASE operand, empty for a searched CASE.
    operand: std::ops::Range<usize>,
    /// (WHEN condition, THEN body) per clause.
    clauses: Vec<(std::ops::Range<usize>, std::ops::Range<usize>)>,
    else_body: Option<std::ops::Range<usize>>,
    /// Offset just past END CASE.
    end: usize,
}

/// Splits a CASE statement at its own WHEN / THEN / ELSE / END CASE, skipping
/// the keywords of nested CASE expressions and statements, IF and LOOP blocks
/// and BEGIN ... EXCEPTION WHEN blocks.
fn plpgsql_case_statement(value: &str) -> Result<PlpgsqlCaseStatement> {
    #[derive(PartialEq)]
    enum Block {
        Case,
        If,
        Loop,
        Begin,
    }
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, value)
        .tokenize_with_location()
        .map_err(|error| SqlError::InvalidSql(error.to_string()))?
        .into_iter()
        .filter(|token| !matches!(token.token, Token::Whitespace(_)))
        .collect::<Vec<_>>();
    let mut lines = vec![0];
    for (index, byte) in value.bytes().enumerate() {
        if byte == b'\n' {
            lines.push(index + 1);
        }
    }
    let offset = |location: sqlparser::tokenizer::Location| {
        let line = lines[(location.line as usize).saturating_sub(1)];
        line + value[line..]
            .char_indices()
            .nth((location.column as usize).saturating_sub(1))
            .map_or(value.len() - line, |(index, _)| index)
    };
    let word = |index: usize| -> String {
        match tokens.get(index).map(|token| &token.token) {
            Some(Token::Word(word)) if word.quote_style.is_none() => {
                word.value.to_ascii_uppercase()
            }
            _ => String::new(),
        }
    };
    if word(0) != "CASE" {
        return Err(SqlError::InvalidSql("CASE statement expected".to_string()));
    }
    let start_of = |index: usize| offset(tokens[index].span.start);
    let end_of = |index: usize| offset(tokens[index].span.end);
    let mut stack: Vec<Block> = Vec::new();
    let mut operand_end = None;
    let mut clauses = Vec::new();
    let mut when_start: Option<usize> = None;
    let mut body_start: Option<(std::ops::Range<usize>, usize)> = None;
    let mut else_start: Option<usize> = None;
    let mut start = false;
    let mut loop_header = false;
    let mut index = 1;
    let close_body = |clauses: &mut Vec<_>,
                      body_start: &mut Option<(std::ops::Range<usize>, usize)>,
                      at: usize| {
        if let Some((condition, body)) = body_start.take() {
            clauses.push((condition, body..at));
        }
    };
    while index < tokens.len() {
        let current = word(index);
        if stack.is_empty() {
            match current.as_str() {
                "WHEN" => {
                    if operand_end.is_none() {
                        operand_end = Some(start_of(index));
                    }
                    close_body(&mut clauses, &mut body_start, start_of(index));
                    when_start = Some(end_of(index));
                    index += 1;
                    start = false;
                    continue;
                }
                "THEN" if when_start.is_some() => {
                    let condition = when_start.take().unwrap()..start_of(index);
                    body_start = Some((condition, end_of(index)));
                    index += 1;
                    start = true;
                    continue;
                }
                "ELSE" if when_start.is_none() && body_start.is_some() => {
                    close_body(&mut clauses, &mut body_start, start_of(index));
                    else_start = Some(end_of(index));
                    index += 1;
                    start = true;
                    continue;
                }
                "END" if word(index + 1) == "CASE" => {
                    let at = start_of(index);
                    close_body(&mut clauses, &mut body_start, at);
                    if clauses.is_empty() {
                        return Err(SqlError::InvalidSql(
                            "CASE statement requires at least one WHEN".to_string(),
                        ));
                    }
                    return Ok(PlpgsqlCaseStatement {
                        operand: end_of(0)..operand_end.unwrap_or(end_of(0)),
                        clauses,
                        else_body: else_start.map(|begin| begin..at),
                        end: end_of(index + 1),
                    });
                }
                _ => {}
            }
        }
        match current.as_str() {
            "CASE" => stack.push(Block::Case),
            "END" => {
                let next = word(index + 1);
                match next.as_str() {
                    "CASE" | "IF" | "LOOP" => {
                        stack.pop();
                        index += 1;
                    }
                    _ => {
                        stack.pop();
                    }
                }
            }
            "IF" if start => stack.push(Block::If),
            "FOR" | "FOREACH" | "WHILE" if start => {
                loop_header = true;
                stack.push(Block::Loop);
            }
            "LOOP" if start && !loop_header => stack.push(Block::Loop),
            "BEGIN" if start => stack.push(Block::Begin),
            _ => {}
        }
        let starts_body = matches!(current.as_str(), "THEN" | "ELSE" | "BEGIN" | "LOOP");
        if current == "LOOP" {
            loop_header = false;
        }
        start = starts_body || matches!(tokens[index].token, Token::SemiColon);
        index += 1;
    }
    Err(SqlError::InvalidSql(
        "CASE statement is missing END CASE".to_string(),
    ))
}

#[cfg(test)]
mod return_keyword_tests {
    use super::*;

    #[test]
    fn return_keywords_end_at_identifier_boundaries() {
        for source in [
            "RETURN nextval('return_seq')",
            "RETURN next_value()",
            "RETURN next$function()",
            "RETURN nexté()",
            "RETURN query_value()",
            "RETURN query_to_xml('SELECT 1',true,false,'')",
        ] {
            assert!(
                matches!(
                    parse_routine_statement(source).unwrap(),
                    RoutineStmt::Return(Some(_))
                ),
                "{source}"
            );
        }
        assert!(matches!(
            parse_routine_statement("RETURN\nQUERY SELECT 1").unwrap(),
            RoutineStmt::ReturnQuery(_)
        ));
        assert!(matches!(
            parse_routine_statement("RETURN NEXT 1"),
            Ok(RoutineStmt::ReturnQuery(_))
        ));
    }
}
