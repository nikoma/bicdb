//! PostgreSQL function notation for the two operator OID types.
//!
//! The catalog types can be called like a function without a pg_proc row.
//! An exact routine takes precedence. Otherwise PostgreSQL considers an
//! unknown literal, a relabel cast, or an explicit I/O cast before it
//! considers functions that require a coercion of their arguments.
use crate::*;
use sqlparser::ast::{CastKind, FunctionArg, FunctionArgExpr, FunctionArguments};
use std::ops::ControlFlow;

fn identifier_is(identifier: &Ident, expected: &str) -> bool {
    if identifier.quote_style.is_some() {
        identifier.value == expected
    } else {
        identifier.value.eq_ignore_ascii_case(expected)
    }
}

fn target_name(function: &Function) -> Option<(&'static str, bool)> {
    let (name, qualified) = match function.name.0.as_slice() {
        [name] => (name.as_ident()?, false),
        [schema, name]
            if schema
                .as_ident()
                .is_some_and(|ident| identifier_is(ident, "pg_catalog")) =>
        {
            (name.as_ident()?, true)
        }
        _ => return None,
    };
    ["regoper", "regoperator"]
        .into_iter()
        .find(|target| identifier_is(name, target))
        .map(|target| (target, qualified))
}

fn argument(function: &Function) -> Option<&Expr> {
    let FunctionArguments::List(args) = &function.args else {
        return None;
    };
    if !matches!(function.parameters, FunctionArguments::None)
        || args.duplicate_treatment.is_some()
        || !args.clauses.is_empty()
        || function.filter.is_some()
        || function.null_treatment.is_some()
        || function.over.is_some()
        || !function.within_group.is_empty()
    {
        return None;
    }
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(arg))] = args.args.as_slice() else {
        return None;
    };
    Some(arg)
}

fn unknown_literal(expr: &Expr) -> Option<&ValueWithSpan> {
    let Expr::Value(value) = unwrap_nested_expr(expr) else {
        return None;
    };
    matches!(
        value.value,
        Value::Null
            | Value::SingleQuotedString(_)
            | Value::DollarQuotedString(_)
            | Value::EscapedStringLiteral(_)
            | Value::UnicodeStringLiteral(_)
    )
    .then_some(value)
}

fn nominal_input_type(routine: &RoutineSchema) -> Result<Option<(String, bool)>> {
    let inputs = crate::routine_overloads::declared_inputs(routine)?;
    let Some((argument, _)) = inputs.first() else {
        return Ok(None);
    };
    let variadic = routine
        .args
        .iter()
        .any(|arg| crate::routine_calls::routine_arg_is_variadic(arg));
    let required_tail = &inputs[1..inputs.len() - usize::from(variadic && inputs.len() > 1)];
    if required_tail.iter().any(|(_, default)| !default) {
        return Ok(None);
    }
    if variadic && inputs.len() == 1 {
        return Ok(argument
            .as_deref()
            .and_then(|kind| kind.strip_suffix("[]"))
            .map(|kind| (kind.to_string(), true)));
    }
    Ok(argument.clone().map(|kind| (kind, false)))
}

fn resolve_cast_call(
    db: &BicDb,
    function: &Function,
    target: &str,
    qualified: bool,
    source: Option<&str>,
    literal: Option<&ValueWithSpan>,
) -> Result<bool> {
    let path = if qualified {
        vec!["pg_catalog".to_string()]
    } else {
        crate::pg_operators::operator_catalog_search_path()
    };
    let mut visible_routine = false;
    let mut hidden_exact = false;
    let mut exact_ranks = Vec::new();
    for routine in crate::routine_overloads::routines_named(db, RoutineKind::Function, target)? {
        let Some((declared, variadic)) = nominal_input_type(&routine)? else {
            continue;
        };
        let position = path
            .iter()
            .position(|schema| schema == routine_schema_name(&routine));
        visible_routine |= position.is_some();
        // Preserve exact routine candidates, including defaulted and
        // expanded variadic inputs, for the normal routine binder.
        if let Some(source) = source {
            if source == declared
                || pg_type_oid_by_name(source)
                    .is_some_and(|oid| Some(oid) == pg_type_oid_by_name(&declared))
            {
                match position {
                    Some(position) => exact_ranks.push((position, variadic)),
                    None => hidden_exact = true,
                }
            }
        }
    }
    if exact_ranks.len() == 1 && !hidden_exact {
        return Ok(false);
    }
    if exact_ranks.len() > 1 {
        exact_ranks.sort_unstable();
        if exact_ranks[0] == exact_ranks[1] {
            let name = object_name(&function.name)?;
            let source = source.expect("matching routines have a known argument type");
            return Err(SqlError::coded(
                "42725",
                format!("function {name}({}) is not unique", argument_type_name(source)),
                None,
                Some("Could not choose a best candidate function. You might need to add explicit type casts.".into()),
            ));
        }
        // Stored routines are indexed by bare name. The common call path
        // cannot restore the selected namespace after matching defaulted
        // and variadic signatures, so do not let it choose a different one.
        return Err(SqlError::Unsupported(
            "operator type notation with competing exact routines in different search positions"
                .into(),
        ));
    }
    for schema in path.iter().take_while(|schema| *schema != "pg_catalog") {
        let name = format!("{}.{target}", pg_quote_ident(schema));
        if pg_user_type_oid_by_name(db, &name)?.is_some() {
            // An authored type is outside this native coercion rule.
            return Ok(false);
        }
    }
    if let Some(value) = literal {
        // Coercing an unknown Const calls the type's input function during
        // parse analysis. Typed text stays an expression until execution.
        resolve_oid_alias_value(db, target, literal_to_value(value)?)?;
        return Ok(true);
    }
    let Some(source) = source else {
        return Ok(false);
    };
    let base = common_type_base_name(db, source)?;
    let allowed = base == target
        || crate::pg_casts::pg_cast_cost(&base, target, crate::pg_casts::PgCastContext::Explicit)
            .is_some_and(|cost| matches!(cost, 0 | 2));
    if allowed || visible_routine {
        return Ok(allowed);
    }
    let name = object_name(&function.name)?;
    Err(SqlError::coded(
        "42883",
        format!("function {name}({}) does not exist", argument_type_name(source)),
        None,
        Some("No function matches the given name and argument types. You might need to add explicit type casts.".into()),
    ))
}

fn argument_type_name(source: &str) -> &str {
    pg_type_oid_by_name(source)
        .and_then(pg_type_name_by_oid)
        .unwrap_or(source)
}

fn projected_call_label(expr: &Expr) -> Option<&'static str> {
    match expr {
        Expr::Function(function) => target_name(function).map(|(name, _)| name),
        Expr::Nested(expr) | Expr::Cast { expr, .. } => projected_call_label(expr),
        _ => None,
    }
}

struct SelectScope {
    env: Vec<RelationColumns>,
    labels: Vec<Option<&'static str>>,
}

struct CastCalls<'a, 'db> {
    engine: &'a SqlEngine<'db>,
    selects: Vec<SelectScope>,
    with_depth: usize,
    changed: bool,
}

impl sqlparser::ast::VisitorMut for CastCalls<'_, '_> {
    type Break = Box<SqlError>;

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.with_depth += usize::from(query.with.is_some());
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.with_depth -= usize::from(query.with.is_some());
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<Self::Break> {
        // A CTE name can hide a stored relation. Before materialization this
        // visitor does not own the CTE's type frame, so only bind calls that
        // have a type independent of their input columns.
        let env = if self.with_depth == 0 {
            self.engine
                .from_relation_columns(&select.from)
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        self.selects.push(SelectScope {
            env,
            labels: select
                .projection
                .iter()
                .map(|item| match item {
                    SelectItem::UnnamedExpr(expr) => projected_call_label(expr),
                    _ => None,
                })
                .collect(),
        });
        ControlFlow::Continue(())
    }

    fn post_visit_select(&mut self, select: &mut Select) -> ControlFlow<Self::Break> {
        let scope = self.selects.pop().expect("SELECT scope");
        for (item, label) in select.projection.iter_mut().zip(scope.labels) {
            if let (SelectItem::UnnamedExpr(expr), Some(label)) = (&*item, label) {
                if projected_call_label(expr).is_none() {
                    *item = SelectItem::ExprWithAlias {
                        expr: expr.clone(),
                        alias: Ident::new(label),
                    };
                }
            }
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        let Expr::Function(function) = expr else {
            return ControlFlow::Continue(());
        };
        let Some((target, qualified)) = target_name(function) else {
            return ControlFlow::Continue(());
        };
        let Some(argument) = argument(function) else {
            return ControlFlow::Continue(());
        };
        let env = self
            .selects
            .last()
            .map_or(&[][..], |scope| scope.env.as_slice());
        let source = self.engine.infer_env_expr_type(argument, env);
        let literal = unknown_literal(argument);
        match resolve_cast_call(
            self.engine.db_ref(),
            function,
            target,
            qualified,
            source.as_deref(),
            literal,
        ) {
            Ok(false) => {}
            Ok(true) => {
                *expr = Expr::Cast {
                    kind: CastKind::DoubleColon,
                    expr: Box::new(argument.clone()),
                    data_type: DataType::Custom(
                        ObjectName::from(vec![Ident::new("pg_catalog"), Ident::new(target)]),
                        Vec::new(),
                    ),
                    array: false,
                    format: None,
                };
                self.changed = true;
            }
            Err(error) => return ControlFlow::Break(Box::new(error)),
        }
        ControlFlow::Continue(())
    }
}

fn mentions_cast_call(query: &Query) -> bool {
    sqlparser::ast::visit_expressions(query, |expr| match expr {
        Expr::Function(function)
            if target_name(function).is_some() && argument(function).is_some() =>
        {
            ControlFlow::Break(())
        }
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

pub(crate) fn bind_query(engine: &SqlEngine<'_>, query: &Query) -> Result<Option<Box<Query>>> {
    if !mentions_cast_call(query) {
        return Ok(None);
    }
    bind_mentions(engine, query)
}

fn bind_mentions(engine: &SqlEngine<'_>, query: &Query) -> Result<Option<Box<Query>>> {
    if oracle::is_oracle_database(engine.db_ref())? {
        return Ok(None);
    }
    let mut query = Box::new(query.clone());
    let mut binder = CastCalls {
        engine,
        selects: Vec::new(),
        with_depth: 0,
        changed: false,
    };
    if let ControlFlow::Break(error) = sqlparser::ast::VisitMut::visit(query.as_mut(), &mut binder)
    {
        return Err(*error);
    }
    Ok(binder.changed.then_some(query))
}

pub(crate) fn bind_describe_query(
    engine: &SqlEngine<'_>,
    query: &Query,
    session: Option<(&HashMap<String, String>, Option<&str>)>,
) -> Result<Option<Box<Query>>> {
    if !mentions_cast_call(query) {
        return Ok(None);
    }
    let Some((gucs, temp)) = session else {
        return bind_mentions(engine, query);
    };
    let path = crate::search_path::binding_path_with_temp(engine.db_ref(), gucs, temp)?;
    let _catalog = crate::search_path::CatalogScope::enter(gucs);
    let _temp = crate::search_path::TempSchemaScope::enter(temp);
    let _path = crate::search_path::PathScope::enter(path);
    bind_mentions(engine, query)
}
