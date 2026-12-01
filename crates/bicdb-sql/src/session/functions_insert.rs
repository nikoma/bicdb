//! Split out of the parent module to keep files digestible; behavior
//! unchanged — a separate `impl` block on the same type.
use super::*;

#[cfg(test)]
thread_local! {
    pub(crate) static SQL_STORED_INSERT_HITS: std::cell::RefCell<usize> = const { std::cell::RefCell::new(0) };
}

type ConflictRow = (
    Option<Record>,
    u64,
    Option<bicdb_core::ReadCommittedRowReservation>,
);

#[derive(Clone, Copy)]
enum ConflictDoNothingTarget<'a> {
    All,
    Columns(&'a ConflictIndexInference),
    Exclusion(&'a str),
}

fn create_function_leakproof_option(
    statement: &str,
    declaration_start: usize,
) -> Result<Option<(String, bool)>> {
    let rest = &statement[declaration_start..];
    let (_, arguments) = parse_leading_qualified_sql_identifier(rest)?;
    let arguments = arguments.trim_start();
    if !arguments.starts_with('(') {
        return Ok(None);
    }
    let Some(close) = find_matching_paren_nested(arguments, 0) else {
        return Ok(None);
    };
    let options = &arguments[close + 1..];
    let end = ["RETURN", "BEGIN"]
        .iter()
        .filter_map(|word| find_top_level_keyword(options, word))
        .min()
        .unwrap_or(options.len());
    let header = &options[..end];
    let Some(flag) = find_top_level_keyword(header, "LEAKPROOF") else {
        return Ok(None);
    };
    let flag_end = flag + "LEAKPROOF".len();
    if find_top_level_keyword(&header[flag_end..], "LEAKPROOF").is_some() {
        return Err(SqlError::data_exception_public(
            "42601",
            "conflicting or redundant options",
            None,
        ));
    }
    let prefix = &header[..flag];
    let not = find_top_level_keyword(prefix, "NOT").filter(|not| {
        Tokenizer::new(&PostgreSqlDialect {}, &prefix[not + "NOT".len()..])
            .tokenize()
            .is_ok_and(|tokens| {
                tokens
                    .into_iter()
                    .all(|token| matches!(token, Token::Whitespace(_)))
            })
    });
    let flag_start = not.unwrap_or(flag);
    let absolute_start = statement.len() - options.len();
    Ok(Some((
        format!(
            "{} {}",
            &statement[..absolute_start + flag_start],
            &options[flag_end..]
        ),
        not.is_none(),
    )))
}

impl<'db> SqlSession<'db> {
    pub(super) fn routine_language_name(&self, language: Option<&Ident>) -> Result<String> {
        let name = language.map_or_else(|| "sql".to_string(), ident_value);
        if name.bytes().any(|byte| byte.is_ascii_uppercase())
            && oracle::is_oracle_database(self.db_ref())?
        {
            return Ok(name.to_ascii_lowercase());
        }
        Ok(name)
    }

    pub(super) fn ensure_routine_language_supported(&self, language: &str) -> Result<()> {
        if matches!(language, "sql" | "plpgsql")
            || oracle::preview_routine_language_version(language).is_some()
        {
            return Ok(());
        }
        if matches!(language, "c" | "internal") || oracle::is_oracle_database(self.db_ref())? {
            return Err(SqlError::Unsupported(format!(
                "procedural language {language} is not supported"
            )));
        }
        Err(SqlError::data_exception_public(
            "42704",
            format!("language \"{language}\" does not exist"),
            None,
        ))
    }

    pub(crate) fn execute_raw_create_function(&mut self, sql: &str) -> Result<Option<SqlResult>> {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let lower = trimmed.to_ascii_lowercase();
        let prefix = if lower.starts_with("create function ") {
            "create function "
        } else if lower.starts_with("create or replace function ") {
            "create or replace function "
        } else {
            return Ok(None);
        };
        let option = if lower.contains("leakproof") {
            create_function_leakproof_option(trimmed, prefix.len())?
        } else {
            None
        };
        let leakproof = option.as_ref().is_some_and(|(_, leakproof)| *leakproof);
        self.require_leakproof_privilege(leakproof)?;
        let trimmed = option.as_ref().map_or(trimmed, |(sql, _)| sql.as_str());
        let lower = trimmed.to_ascii_lowercase();

        let atomic = !crate::sql_atomic_body::atomic_bodies(trimmed).is_empty();
        let return_start = find_top_level_keyword(trimmed, "RETURN");
        if atomic || return_start.is_some() {
            if !atomic
                && return_start
                    .is_some_and(|start| find_top_level_keyword(&trimmed[..start], "AS").is_some())
            {
                return Err(SqlError::data_exception_public(
                    "42P13",
                    "duplicate function body specified",
                    None,
                ));
            }
            if option.is_some() {
                let statements = parse_statements(trimmed)?;
                let [Statement::CreateFunction(function)] = statements.as_slice() else {
                    return Err(SqlError::InvalidSql("expected CREATE FUNCTION".to_string()));
                };
                return self
                    .execute_create_function_with_leakproof(function, leakproof)
                    .map(Some);
            }
            return Ok(None);
        }
        let rest = trimmed[prefix.len()..].trim_start();
        let name_end = rest
            .find(|ch: char| ch == '(' || ch.is_whitespace())
            .ok_or_else(|| SqlError::InvalidSql("CREATE FUNCTION requires a name".to_string()))?;
        let (raw_function_schema, name) = routine_creation_schema_and_name(&rest[..name_end]);
        let (return_type, returns_set) = raw_routine_return_type(trimmed)?;
        let language = raw_routine_language(trimmed)?;
        let language = self.routine_language_name(language.as_ref())?;
        self.ensure_routine_language_supported(&language)?;
        let _lobs = oracle::lobs::Scope::new(
            oracle::preview_routine_language_version(&language).is_some_and(|v| v >= 29),
        );
        let args = raw_parenthesized_args(rest);
        let arg_types = raw_routine_argument_type_schemas(&args)?;
        let return_type_schema = raw_routine_type_schema(&return_type)?;
        let return_type_declaration = return_type_schema.formatted();
        let (input_types, mut output_types) = raw_routine_argument_directions(&args, &arg_types);
        if lower.contains(" returns ") {
            output_types.push(return_type_schema.clone());
        }
        let trigger_return = matches!(return_type.as_str(), "trigger" | "event_trigger")
            .then_some(return_type.as_str());
        validate_routine_pseudo_types(
            &input_types,
            &output_types,
            arg_types.len(),
            trigger_return,
            &language,
        )?;
        let owner = current_user_from_gucs(&self.session_gucs);
        self.save_session_routine_if_missing(
            RoutineSchema {
                oracle_invalid: None,
                name,
                schema: raw_function_schema,
                kind: RoutineKind::Function,
                args,
                arg_types,
                return_type: return_type_schema.pg_type,
                return_type_modifier: return_type_schema.type_modifier,
                return_type_declaration: Some(return_type_declaration),
                returns_set,
                language,
                definition: trimmed.to_string(),
                internal_symbol: None,
                owner: Some(owner),
                security_definer: routine_definition_is_security_definer(trimmed),
                leakproof,
                overload: None,
                catalog_oid: None,
            },
            false,
            prefix.contains("replace"),
        )?;
        Ok(Some(SqlResult::command("CREATE FUNCTION")))
    }

    fn require_leakproof_privilege(&self, leakproof: bool) -> Result<()> {
        if leakproof {
            let role = current_user_from_gucs(&self.session_gucs);
            if role != BOOTSTRAP_ROLE_NAME
                && !load_role_schema(self.db_ref(), &role)?.is_some_and(|role| role.superuser)
            {
                return Err(SqlError::data_exception_public(
                    "42501",
                    "only superuser can define a leakproof function",
                    None,
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn execute_alter_function(
        &mut self,
        alter_function: &AlterFunction,
    ) -> Result<SqlResult> {
        if alter_function.kind != AlterFunctionKind::Function {
            return Err(SqlError::Unsupported(
                "ALTER AGGREGATE is not supported".to_string(),
            ));
        }

        self.execute_alter_routine(alter_function, RoutineKind::Function)
    }

    pub(crate) fn execute_alter_routine(
        &mut self,
        alter_function: &AlterFunction,
        kind: RoutineKind,
    ) -> Result<SqlResult> {
        let object = match kind {
            RoutineKind::Function => "function",
            RoutineKind::Procedure => "procedure",
        };
        // Routines are stored under their normalized qualified name
        // separately from the schema-isolated relation encoding. Resolve the
        // namespace and input signature before changing any metadata.
        let name = normalize_object_name(&object_name(&alter_function.function.name)?);
        let Some(mut routine) = self.owned_routine_for_ddl(
            kind,
            &alter_function.function.name,
            alter_function.function.args.as_deref(),
            "alter it",
        )?
        else {
            return Err(SqlError::undefined_function(format!(
                "{object} \"{name}\" does not exist"
            )));
        };

        match &alter_function.operation {
            AlterFunctionOperation::OwnerTo(owner) => {
                let current_user = current_user_from_gucs(&self.session_gucs);
                // The bootstrap role is superuser by construction, the same
                // reading every other privilege check applies; it has no
                // stored role schema to look up.
                let superuser = current_user == BOOTSTRAP_ROLE_NAME
                    || load_role_schema(self.db_ref(), &current_user)?
                        .is_some_and(|role| role.superuser);
                if !routine.owner().eq_ignore_ascii_case(&current_user) && !superuser {
                    return Err(SqlError::BicDb(BicDbError::Authorization(format!(
                        "must be owner of {object} {name}"
                    ))));
                }
                let owner = match owner {
                    Owner::Ident(owner) => normalize_role_name(&ident_value(owner)),
                    Owner::CurrentRole | Owner::CurrentUser => current_user.clone(),
                    Owner::SessionUser => session_user_from_gucs(&self.session_gucs),
                };
                ensure_known_role(&list_roles(self.db_ref())?, &owner)?;
                if !superuser
                    && !settable_role_closure(self.db_ref(), &current_user)?.contains(&owner)
                {
                    return Err(SqlError::BicDb(BicDbError::Authorization(format!(
                        "permission denied to change {object} owner to \"{owner}\""
                    ))));
                }
                routine.owner = Some(owner);
                self.save_session_routine(&routine)?;
                Ok(SqlResult::command(format!(
                    "ALTER {}",
                    object.to_ascii_uppercase()
                )))
            }
            AlterFunctionOperation::Actions { actions, .. }
                if actions
                    .iter()
                    .all(|action| matches!(action, AlterFunctionAction::Reset(_))) =>
            {
                Ok(SqlResult::command(format!(
                    "ALTER {}",
                    object.to_ascii_uppercase()
                )))
            }
            AlterFunctionOperation::RenameTo { new_name } => {
                let new_name = normalize_object_name(&ident_value(new_name));
                let signature = routine
                    .arg_types
                    .iter()
                    .map(|kind| kind.pg_type.clone())
                    .collect::<Vec<_>>();
                if routines_named(self.db_ref(), kind, &new_name)?
                    .iter()
                    .any(|other| {
                        other
                            .arg_types
                            .iter()
                            .map(|kind| kind.pg_type.clone())
                            .collect::<Vec<_>>()
                            == signature
                    })
                {
                    return Err(SqlError::data_exception_public(
                        "42723",
                        format!(
                            "{object} {new_name}({}) already exists in schema \"{}\"",
                            signature
                                .iter()
                                .map(|pg_type| common_type_display(pg_type))
                                .collect::<Vec<_>>()
                                .join(", "),
                            routine_schema_name(&routine)
                        ),
                        None,
                    ));
                }
                let mut renamed = routine.clone();
                renamed.name = new_name;
                renamed.overload = None;
                renamed.catalog_oid = routine.catalog_oid;
                self.delete_session_routine(&routine)?;
                self.save_session_routine(&renamed)?;
                Ok(SqlResult::command(format!(
                    "ALTER {}",
                    object.to_ascii_uppercase()
                )))
            }
            AlterFunctionOperation::Actions { actions, .. } => {
                // Characteristics live in the stored CREATE statement, which
                // volatility, strictness and the catalogs read back.
                let Ok(mut statements) = crate::table_queries::parse(&routine.definition) else {
                    return Err(SqlError::Unsupported(format!(
                        "ALTER {object} actions are not supported for this {object}'s definition"
                    )));
                };
                let Some(Statement::CreateFunction(create)) = statements.first_mut() else {
                    return Err(SqlError::Unsupported(format!(
                        "ALTER {object} actions are not supported for this {object}'s definition"
                    )));
                };
                for action in actions {
                    match action {
                        AlterFunctionAction::CalledOnNull(value) => {
                            create.called_on_null = Some(value.clone())
                        }
                        AlterFunctionAction::Behavior(value) => {
                            create.behavior = Some(value.clone())
                        }
                        AlterFunctionAction::Security { security, .. } => {
                            routine.security_definer =
                                matches!(security, FunctionSecurity::Definer);
                            create.security = Some(security.clone());
                        }
                        AlterFunctionAction::Parallel(value) => {
                            create.parallel = Some(value.clone())
                        }
                        AlterFunctionAction::Leakproof(leakproof) => {
                            self.require_leakproof_privilege(*leakproof)?;
                            routine.leakproof = *leakproof;
                        }
                        // Planner hints with no effect on results.
                        AlterFunctionAction::Cost(_)
                        | AlterFunctionAction::Rows(_)
                        | AlterFunctionAction::Support(_)
                        | AlterFunctionAction::Reset(_) => {}
                        // A SET clause changes settings while the function
                        // runs; accepting it without that would be wrong.
                        AlterFunctionAction::Set(_) => {
                            return Err(SqlError::Unsupported(format!(
                                "ALTER {object} SET configuration parameter is not supported"
                            )));
                        }
                    }
                }
                routine.definition = statements[0].to_string();
                self.save_session_routine(&routine)?;
                Ok(SqlResult::command(format!(
                    "ALTER {}",
                    object.to_ascii_uppercase()
                )))
            }
            operation => Err(SqlError::Unsupported(format!(
                "ALTER {object} {operation} is not supported"
            ))),
        }
    }

    pub(crate) fn execute_create_procedure(
        &mut self,
        or_alter: bool,
        name: &ObjectName,
        params: Option<&Vec<ProcedureParam>>,
        language: Option<&Ident>,
        body: &ConditionalStatements,
    ) -> Result<SqlResult> {
        if or_alter {
            return Err(SqlError::Unsupported(
                "CREATE OR ALTER PROCEDURE is not supported".to_string(),
            ));
        }
        let language = self.routine_language_name(language)?;
        self.ensure_routine_language_supported(&language)?;
        let _lobs = oracle::lobs::Scope::new(
            oracle::preview_routine_language_version(&language).is_some_and(|v| v >= 29),
        );
        let arg_types = procedure_argument_type_schemas(params)?;
        validate_routine_pseudo_types(&arg_types, &[], arg_types.len(), None, &language)?;
        let (procedure_schema, procedure_name) =
            routine_creation_schema_and_name(&object_name(name)?);
        let routine = RoutineSchema {
            oracle_invalid: None,
            name: procedure_name,
            schema: procedure_schema,
            kind: RoutineKind::Procedure,
            args: params
                .map(|params| params.iter().map(crate::sql_text::sql_text).collect())
                .unwrap_or_default(),
            arg_types,
            return_type: "void".to_string(),
            return_type_modifier: None,
            return_type_declaration: Some("void".to_string()),
            returns_set: false,
            language,
            definition: format!(
                "CREATE PROCEDURE {} {}",
                crate::sql_text::sql_text(name),
                crate::sql_text::sql_text(body)
            ),
            internal_symbol: None,
            owner: Some(current_user_from_gucs(&self.session_gucs)),
            security_definer: false,
            leakproof: false,
            overload: None,
            catalog_oid: None,
        };
        self.save_session_routine_if_missing(routine, false, false)?;
        Ok(SqlResult::command("CREATE PROCEDURE"))
    }

    pub(crate) fn execute_raw_create_procedure(&mut self, sql: &str) -> Result<Option<SqlResult>> {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let lower = trimmed.to_ascii_lowercase();
        let prefix = if lower.starts_with("create procedure ") {
            "create procedure "
        } else if lower.starts_with("create or replace procedure ") {
            "create or replace procedure "
        } else {
            return Ok(None);
        };
        let rest = trimmed[prefix.len()..].trim_start();
        let header = oracle::procedures::header(trimmed)?
            .ok_or_else(|| SqlError::InvalidSql("CREATE PROCEDURE requires a header".into()))?;
        let raw_procedure_schema = relation_schema_name(&header.name);
        let name = normalize_object_name(&object_name(&header.name)?);
        let language = raw_routine_language(trimmed)?;
        let language = self.routine_language_name(language.as_ref())?;
        self.ensure_routine_language_supported(&language)?;
        let _lobs = oracle::lobs::Scope::new(
            oracle::preview_routine_language_version(&language).is_some_and(|v| v >= 29),
        );
        let args = raw_parenthesized_args(rest);
        let arg_types = raw_routine_argument_type_schemas(&args)?;
        let (input_types, output_types) = raw_routine_argument_directions(&args, &arg_types);
        validate_routine_pseudo_types(
            &input_types,
            &output_types,
            arg_types.len(),
            None,
            &language,
        )?;
        let owner = current_user_from_gucs(&self.session_gucs);
        self.save_session_routine_if_missing(
            RoutineSchema {
                oracle_invalid: None,
                name,
                schema: raw_procedure_schema,
                kind: RoutineKind::Procedure,
                args,
                arg_types,
                return_type: "void".to_string(),
                return_type_modifier: None,
                return_type_declaration: Some("void".to_string()),
                returns_set: false,
                language,
                definition: trimmed.to_string(),
                internal_symbol: None,
                owner: Some(owner),
                security_definer: routine_definition_is_security_definer(trimmed),
                leakproof: false,
                overload: None,
                catalog_oid: None,
            },
            false,
            prefix.contains("replace"),
        )?;
        Ok(Some(SqlResult::command("CREATE PROCEDURE")))
    }

    /// Resolve CALL's output columns without evaluating any argument or
    /// executing the procedure. A void CALL has no row description.
    pub fn describe_postgres_call(
        &self,
        sql: &str,
        temp_schema: Option<&str>,
    ) -> Result<Option<SqlResult>> {
        if !leading_sql_keyword(sql).is_some_and(|word| word.eq_ignore_ascii_case("call")) {
            return Ok(None);
        }
        let statements = parse_statements(sql)?;
        let [Statement::Call(function)] = statements.as_slice() else {
            return Ok(None);
        };
        let _path =
            crate::search_path::PathScope::enter(crate::search_path::binding_path_with_temp(
                self.db_ref(),
                &self.session_gucs,
                temp_schema,
            )?);
        let (_, routine) = self.resolve_called_procedure(function)?;
        procedure_actual_arguments(function, &routine.ir.params, true)?;
        let (columns, types) = routine
            .ir
            .params
            .iter()
            .filter(|param| matches!(param.mode, RoutineArgMode::Out | RoutineArgMode::InOut))
            .map(|param| {
                let name = param
                    .name
                    .clone()
                    .unwrap_or_else(|| format!("arg{}", param.index + 1));
                (
                    normalize_object_name(&name),
                    param.type_schema.as_ref().map(|ty| ty.pg_type.clone()),
                )
            })
            .unzip();
        Ok(Some(SqlResult::empty(columns).with_column_types(types)))
    }

    fn resolve_called_procedure(&self, function: &Function) -> Result<(String, CachedRoutine)> {
        let name = object_name(&function.name)?.to_ascii_lowercase();
        let routine = resolve_routine_cached(self.db_ref(), RoutineKind::Procedure, &name)?
            .ok_or_else(|| SqlError::InvalidSql(format!("procedure \"{name}\" does not exist")))?;
        if object_name_parts(&function.name).len() > 1
            && relation_schema_name(&function.name) != routine.schema.schema
        {
            return Err(SqlError::data_exception(
                "42883",
                "procedure does not exist in the requested schema",
                None,
            ));
        }
        self.ensure_routine_execute_privilege(&name)?;
        Ok((name, routine))
    }

    pub(crate) fn execute_call(&mut self, function: &Function) -> Result<SqlResult> {
        if let Some(result) = self.execute_output_call(function)? {
            return Ok(result);
        }
        let (name, routine) = self.resolve_called_procedure(function)?;
        // Evaluate the arguments in place: `function_args` deep-clones every
        // argument expression (TPC-C's NEW_ORDER call carries eleven, one a
        // nested cast) only for them to be evaluated once and dropped.
        // A cached CALL (or an outer routine) owns its argument nodes. Keep
        // that scope while evaluating them; the callee's IR owns only its own
        // body/defaults. Unowned CALL nodes remain uncached.
        let args = {
            let _types =
                if crate::eval::can_memoize_routine_node(function as *const Function as usize) {
                    None
                } else {
                    Some(self.enter_routine_expr_type_scope(&routine.ir))
                };
            let has_outputs = routine
                .ir
                .params
                .iter()
                .any(|p| p.mode == RoutineArgMode::Out);
            let named = !matches!(&function.args, FunctionArguments::List(list)
                if list.args.iter().all(|arg| matches!(arg,FunctionArg::Unnamed(FunctionArgExpr::Expr(_)))));
            if has_outputs || named {
                let actuals = procedure_actual_arguments(
                    function,
                    &routine.ir.params,
                    oracle::preview_routine_language_version(&routine.schema.language).is_none(),
                )?;
                routine
                    .ir
                    .params
                    .iter()
                    .zip(actuals)
                    .filter(|(p, _)| p.mode != RoutineArgMode::Out)
                    .map(|(param, expr)| match expr {
                        Some(expr) => self.eval_session_expr(expr),
                        None if routine.ir.oracle_autonomous
                            && crate::statement_context::describing() =>
                        {
                            Ok(SqlValue::Null)
                        }
                        None if routine.ir.oracle_autonomous => self.eval_session_expr(
                            param.default_expr.as_ref().expect("validated default"),
                        ),
                        None if oracle::preview_routine_language_version(
                            &routine.schema.language,
                        )
                        .is_some() =>
                        {
                            eval_constant_expr(
                                param.default_expr.as_ref().expect("validated default"),
                            )
                        }
                        None => self.eval_routine_default_expr(
                            param.default_expr.as_ref().expect("validated default"),
                        ),
                    })
                    .collect::<Result<Vec<_>>>()?
            } else {
                if let FunctionArguments::List(list) = &function.args {
                    if list.args.len() > routine.ir.params.len()
                        || routine
                            .ir
                            .params
                            .iter()
                            .skip(list.args.len())
                            .any(|p| p.default_expr.is_none())
                    {
                        return Err(SqlError::data_exception(
                            "42883",
                            "procedure arguments do not match its declaration",
                            None,
                        ));
                    }
                }
                match unnamed_function_arg_exprs(function) {
                    Some(exprs) => exprs
                        .map(|arg| self.eval_session_expr(arg))
                        .collect::<Result<Vec<_>>>()?,
                    None => function_arg_list(function)
                        .iter()
                        .map(|arg| self.eval_session_expr(arg))
                        .collect::<Result<Vec<_>>>()?,
                }
            }
        };

        let args = self.complete_routine_default_args(&routine, &args)?;
        if routine.schema.security_definer {
            return self.execute_with_routine_security(&routine.schema, |session| {
                session.execute_plpgsql_procedure(&routine.ir, &args)
            });
        }

        // Adaptive execution engine (Slice 1): observe-only. When disabled this
        // is a single relaxed atomic load and the original call path is taken
        // verbatim. When enabled, record per-signature hotness and run any
        // registered specialized module in shadow against the interpreter's
        // result. The interpreter remains authoritative.
        if adaptive::enabled() && !routine.ir.oracle_autonomous {
            let schema_gen = self.db_ref().collection_generation(SCHEMA_COLLECTION);
            let routine_gen = self.db_ref().collection_generation(ROUTINE_COLLECTION);
            let sig = adaptive::routine_signature(&name, &args);

            // WASM-authoritative whole-proc execution (Slice C). Gated by
            // `BICDB_AEE_WASM`; engaged only for procedures whose control flow +
            // expressions fully lower (integer subset) and whose args are all
            // integers. Embedded SQL re-enters this very session (preserving the
            // live transaction) via the host. Anything unsupported -> `None`/
            // run error -> the interpreter below runs unchanged.
            #[cfg(feature = "adaptive-procs")]
            if adaptive::lower::wasm_procs_enabled()
                && adaptive::lower::proc_is_all_integer(&routine.schema.args)
            {
                if let Some(int_args) = adaptive::lower::all_int_args(&args) {
                    if let Some(compiled) = adaptive::lower::get_or_build(sig, &routine.ir) {
                        // Mirror execute_plpgsql_procedure's atomicity: a write
                        // proc with no active transaction runs in an auto-
                        // transaction (commit on success / rollback on error).
                        let needs_auto_tx = self.tx.is_none()
                            && (routine_declarations_may_write(&routine.ir.declarations)
                                || routine_block_may_write(&routine.ir.statements)
                                || routine_handlers_may_write(&routine.ir.exception_handlers));
                        let column_types = routine
                            .ir
                            .params
                            .iter()
                            .filter(|param| {
                                matches!(param.mode, RoutineArgMode::Out | RoutineArgMode::InOut)
                            })
                            .map(|param| param.type_schema.as_ref().map(|ty| ty.pg_type.clone()))
                            .collect();
                        let result = if needs_auto_tx {
                            self.run_wasm_procedure_in_auto_transaction(&int_args, &compiled)
                        } else {
                            self.run_wasm_procedure(&int_args, &compiled)
                        };
                        return result.map(|row| row.with_column_types(column_types));
                    }
                }
            }

            let start = Instant::now();
            let result = self.execute_plpgsql_procedure(&routine.ir, &args);
            let latency_ns = start.elapsed().as_nanos() as u64;
            if let Ok(ref produced) = result {
                let rows = produced.rows.len() as u64;
                let argc = args.len();
                let label_name = name.clone();
                adaptive::record(sig, latency_ns, rows, || {
                    format!("proc:{label_name}/{argc}")
                });
                adaptive::verify_shadow(sig, produced, &args, schema_gen, routine_gen);
            }
            return result;
        }

        self.execute_plpgsql_procedure(&routine.ir, &args)
    }

    pub(crate) fn execute_raw_create_trigger(&mut self, sql: &str) -> Result<Option<SqlResult>> {
        let Some((mut trigger, or_replace)) = parse_raw_create_trigger(sql)? else {
            return Ok(None);
        };
        // The trigger's table binds through search_path (a temporary table
        // first); the statement text itself is left unbound.
        // A schema-qualified table arrives as its storage key (schema
        // isolated, `__bicdb_s_...`), which is already bound.
        if !trigger.table_name.contains('.') && !trigger.table_name.starts_with("__bicdb_s_") {
            let mut bound =
                ObjectName::from(vec![Ident::with_quote('"', trigger.table_name.clone())]);
            crate::search_path::bind_raw_relation(self.db_ref(), &mut bound);
            trigger.table_name = relation_name(&bound)?;
        }
        if load_schema(self.db_ref(), &trigger.table_name)?.is_none()
            && load_view(self.db_ref(), &trigger.table_name)?.is_none()
            && user_collection_names(self.db_ref())
                .iter()
                .all(|name| !name.eq_ignore_ascii_case(&trigger.table_name))
        {
            return Err(SqlError::InvalidCollection(trigger.table_name));
        }
        self.validate_view_trigger(&trigger)?;
        // A trigger runs its function with the TABLE OWNER's data flowing
        // through NEW/OLD, so attaching one to a table is a privilege on that
        // table, not on the trigger. Without this, any authenticated role
        // could attach a capturing function to another tenant's table and
        // exfiltrate every row the owner later writes.
        self.require_table_ownership(&trigger.table_name, "create a trigger on it")?;
        trigger.function_name =
            self.bind_trigger_function(&trigger.function_name, &trigger.for_each)?;
        self.create_session_trigger_if_missing(trigger, or_replace)?;
        Ok(Some(SqlResult::command("CREATE TRIGGER")))
    }

    pub(crate) fn execute_create_trigger(
        &mut self,
        create_trigger: &CreateTrigger,
    ) -> Result<SqlResult> {
        if create_trigger.temporary {
            return Err(SqlError::Unsupported(
                "temporary triggers are not supported".to_string(),
            ));
        }
        if create_trigger.or_alter {
            return Err(SqlError::Unsupported(
                "CREATE OR ALTER TRIGGER is not supported".to_string(),
            ));
        }
        // The statement text is not bound through search_path (its body binds
        // when it fires); its table is, so a temporary table is found first.
        let mut bound_table = create_trigger.table_name.clone();
        crate::search_path::bind_raw_relation(self.db_ref(), &mut bound_table);
        let table_name = relation_name(&bound_table)?;
        if load_schema(self.db_ref(), &table_name)?.is_none()
            && load_view(self.db_ref(), &table_name)?.is_none()
            && user_collection_names(self.db_ref())
                .iter()
                .all(|name| !name.eq_ignore_ascii_case(&table_name))
        {
            return Err(SqlError::InvalidCollection(table_name));
        }
        self.require_table_ownership(&table_name, "create a trigger on it")?;
        let exec_body = create_trigger.exec_body.as_ref().ok_or_else(|| {
            SqlError::Unsupported("trigger statement bodies are not supported".to_string())
        })?;
        let authored_function_name = object_name(&exec_body.func_desc.name)?;
        // DEFERRABLE INITIALLY DEFERRED constraint triggers queue on the
        // transaction and fire at COMMIT; everything else fires in-statement.
        let initially_deferred = create_trigger.is_constraint
            && create_trigger
                .characteristics
                .as_ref()
                .is_some_and(|characteristics| {
                    characteristics.deferrable.unwrap_or(false)
                        && matches!(
                            characteristics.initially,
                            Some(sqlparser::ast::DeferrableInitial::Deferred)
                        )
                });
        let mut for_each = trigger_for_each_name(create_trigger);
        if create_trigger.is_constraint && create_trigger.trigger_object.is_none() {
            // PostgreSQL: constraint triggers default to FOR EACH ROW.
            for_each = "row".to_string();
        }
        let function_name = self.bind_trigger_function(&authored_function_name, &for_each)?;
        let definition = crate::sql_text::sql_text(create_trigger);
        let arguments = parse_raw_create_trigger(&definition)?
            .map(|(trigger, _)| trigger.arguments)
            .unwrap_or_default();
        let trigger = TriggerSchema {
            name: relation_name(&create_trigger.name)?,
            table_name,
            function_name,
            partition_parent: None,
            arguments,
            definition,
            event: trigger_event_name(create_trigger),
            timing: trigger_timing_name(create_trigger),
            for_each,
            enabled: true,
            enabled_mode: TriggerEnabledMode::Origin,
            is_constraint: create_trigger.is_constraint,
            initially_deferred,
        };
        self.validate_view_trigger(&trigger)?;
        self.create_session_trigger_if_missing(trigger, create_trigger.or_replace)?;
        Ok(SqlResult::command("CREATE TRIGGER"))
    }

    fn bind_trigger_function(&self, authored: &str, for_each: &str) -> Result<String> {
        let (_, name) = routine_schema_and_name(authored);
        let builtin = crate::fts::update_trigger_oid(authored).is_some();
        let routine = if builtin && authored.starts_with("pg_catalog.") {
            None
        } else {
            load_routine(self.db_ref(), RoutineKind::Function, authored)?
        };
        if let Some(function) = routine {
            if function.return_type != "trigger" {
                return Err(SqlError::InvalidSql(format!(
                    "function \"{name}\" must return trigger",
                )));
            }
            self.require_trigger_function_execute(authored)?;
            return Ok(authored.to_string());
        }
        if builtin {
            if !for_each.eq_ignore_ascii_case("row") {
                return Err(SqlError::data_exception_public(
                    "XX000",
                    "tsvector_update_trigger: must be fired for row",
                    None,
                ));
            }
            return Ok(format!("pg_catalog.{name}"));
        }
        Err(SqlError::InvalidSql(format!(
            "function \"{authored}\" does not exist",
        )))
    }

    fn owned_routine_for_ddl(
        &self,
        kind: RoutineKind,
        name_ast: &ObjectName,
        signature: Option<&[sqlparser::ast::OperateFunctionArg]>,
        action: &str,
    ) -> Result<Option<RoutineSchema>> {
        let (schema, name) = routine_schema_and_name(&object_name(name_ast)?);
        let in_schema = |routine: &RoutineSchema| {
            let schema = if oracle::preview_routine_language_version(&routine.language)
                .is_some_and(|version| version >= 2)
            {
                relation_schema_name(name_ast)
            } else {
                schema.clone()
            };
            name_ast.0.len() == 1 || routine_schema_name(routine) == schema
        };
        let candidates = routines_named(self.db_ref(), kind, &name)?
            .into_iter()
            .filter(|routine| in_schema(routine))
            .collect::<Vec<_>>();
        let routine = match signature {
            // DDL naming one signature acts on that overload only. Identity
            // uses input argument types, not parameter names, defaults, OUT
            // slots or typmods.
            Some(signature) => {
                let requested = requested_input_signature(signature)?;
                let mut found = None;
                for candidate in candidates {
                    if routine_input_signature(&candidate)? == requested {
                        found = Some(candidate);
                        break;
                    }
                }
                found
            }
            None => candidates.into_iter().next(),
        };
        if let Some(routine) = &routine {
            let object = match kind {
                RoutineKind::Function => "function",
                RoutineKind::Procedure => "procedure",
            };
            self.require_object_ownership(routine.owner(), &format!("{object} {name}"), action)?;
        }
        Ok(routine)
    }

    pub(crate) fn execute_drop_function(
        &mut self,
        drop_function: &DropFunction,
    ) -> Result<SqlResult> {
        let cascade = matches!(
            drop_function.drop_behavior,
            Some(sqlparser::ast::DropBehavior::Cascade)
        );
        // Resolve every requested function before checking dependencies or
        // mutating any catalog. PostgreSQL reports a missing later function
        // without deleting an earlier function or disarming its triggers.
        let mut requested = Vec::new();
        for desc in &drop_function.func_desc {
            // Match CREATE's routine keys; table relation encoding is separate.
            let name = normalize_object_name(&object_name(&desc.name)?);
            let Some(routine) = self.owned_routine_for_ddl(
                RoutineKind::Function,
                &desc.name,
                desc.args.as_deref(),
                "drop it",
            )?
            else {
                if drop_function.if_exists {
                    crate::statement_context::report_notice(
                        None,
                        "00000",
                        format!(
                            "function {} does not exist, skipping",
                            routine_signature_for_notice(desc)
                        ),
                    );
                    continue;
                }
                return Err(SqlError::undefined_function(format!(
                    "function \"{desc}\" does not exist"
                )));
            };
            requested.push((name, routine));
        }
        let mut prepared = Vec::new();
        for (name, routine) in requested {
            let dependents = list_user_types(self.db_ref())?
                .into_iter()
                .filter(|user_type| base_type_uses_routine(user_type, &name))
                .collect::<Vec<_>>();
            if let Some(dependent) = dependents.first().filter(|_| !cascade) {
                return Err(SqlError::dependent_objects_still_exist(format!(
                    "cannot drop function {name} because type {}.{} depends on it",
                    dependent.schema_name, dependent.name
                )));
            }
            let operators = self.routine_operators(&routine)?;
            if let Some(operator) = operators.first().filter(|_| !cascade) {
                return Err(SqlError::dependent_objects_still_exist(format!(
                    "cannot drop function {name} because other objects depend on it \
                     (operator {} depends on function {name})",
                    operator.id.display()
                )));
            }
            let triggers = self.routine_trigger_dependencies(&routine)?;
            if !cascade && !triggers.is_empty() {
                return Err(SqlError::dependent_objects_still_exist(format!(
                    "cannot drop function {name} because triggers depend on it"
                )));
            }
            prepared.push((routine, dependents, operators, triggers));
        }
        if prepared
            .iter()
            .any(|(_, _, _, triggers)| !triggers.is_empty())
            && prepared
                .iter()
                .all(|(_, types, operators, _)| types.is_empty() && operators.is_empty())
        {
            let mut routines = Vec::new();
            let mut triggers = Vec::new();
            for (routine, _, _, dependent_triggers) in prepared {
                routines.push(routine);
                triggers.extend(dependent_triggers);
            }
            self.drop_routines_with_trigger_dependencies(&routines, &triggers)?;
            return Ok(SqlResult::command("DROP FUNCTION"));
        }
        for (routine, dependents, operators, triggers) in prepared {
            if cascade && !operators.is_empty() {
                let ids = operators
                    .iter()
                    .map(|operator| operator.id.clone())
                    .collect::<Vec<_>>();
                self.drop_operators(&ids)?;
            }
            if cascade {
                let mut dropped = BTreeSet::new();
                for dependent in dependents {
                    self.drop_user_type_definition(&dependent, true, &mut dropped)?;
                }
            }
            // CASCADE can already have removed the function with its type.
            if triggers.is_empty() {
                self.delete_session_routine(&routine)?;
            } else {
                self.drop_routines_with_trigger_dependencies(
                    std::slice::from_ref(&routine),
                    &triggers,
                )?;
            }
        }
        Ok(SqlResult::command("DROP FUNCTION"))
    }

    pub(crate) fn execute_drop_procedure(
        &mut self,
        if_exists: bool,
        proc_desc: &[FunctionDesc],
    ) -> Result<SqlResult> {
        for desc in proc_desc {
            let name = normalize_object_name(&object_name(&desc.name)?);
            let existed = match self.owned_routine_for_ddl(
                RoutineKind::Procedure,
                &desc.name,
                None,
                "drop it",
            )? {
                Some(routine) => self.delete_session_routine(&routine)?,
                None => false,
            };
            if !existed && !if_exists {
                return Err(SqlError::InvalidSql(format!(
                    "procedure \"{name}\" does not exist"
                )));
            }
            if !existed {
                crate::statement_context::report_notice(
                    None,
                    "00000",
                    format!(
                        "procedure {} does not exist, skipping",
                        routine_signature_for_notice(desc)
                    ),
                );
            }
        }
        Ok(SqlResult::command("DROP PROCEDURE"))
    }

    pub(crate) fn execute_drop_trigger(&mut self, drop_trigger: &DropTrigger) -> Result<SqlResult> {
        let name = relation_name(&drop_trigger.trigger_name)?;
        let table_name = drop_trigger
            .table_name
            .as_ref()
            .map(relation_name)
            .transpose()?;
        // Dropping a trigger is likewise an ownership privilege on the table
        // it guards: an unprivileged role must not be able to disarm another
        // tenant's audit or integrity triggers.
        for owned_table in self.trigger_tables_for_drop(&name, table_name.as_deref())? {
            self.require_table_ownership(&owned_table, "drop a trigger on it")?;
        }
        let existed = self.delete_session_trigger(&name, table_name.as_deref())?;
        if !existed && !drop_trigger.if_exists {
            return Err(SqlError::InvalidSql(format!(
                "trigger \"{name}\" does not exist"
            )));
        }
        if !existed {
            let message = match &table_name {
                Some(table) => format!(
                    "trigger \"{name}\" for relation \"{}\" does not exist, skipping",
                    relation_name_for_message(table)
                ),
                None => format!("trigger \"{name}\" does not exist, skipping"),
            };
            crate::statement_context::report_notice(None, "00000", message);
        }
        Ok(SqlResult::command("DROP TRIGGER"))
    }

    /// EXECUTE authority on the function a trigger fires. Trigger bodies run
    /// with the writing session's data in NEW/OLD; binding one requires the
    /// same right as calling it directly.
    pub(crate) fn require_trigger_function_execute(&self, function_name: &str) -> Result<()> {
        let role = current_user_from_gucs(&self.session_gucs);
        if role_can_execute_routine(self.db_ref(), &role, function_name)? {
            return Ok(());
        }
        Err(SqlError::BicDb(BicDbError::Authorization(format!(
            "permission denied for function {function_name}"
        ))))
    }

    /// Tables whose triggers a DROP TRIGGER would remove. When the statement
    /// names a table, that table alone; otherwise every table carrying a
    /// trigger of that name (the name-only form the engine also accepts).
    fn trigger_tables_for_drop(&self, name: &str, table: Option<&str>) -> Result<Vec<String>> {
        if let Some(table) = table {
            return Ok(vec![table.to_string()]);
        }
        Ok(list_triggers(self.db_ref())?
            .into_iter()
            .filter(|trigger| trigger.name.eq_ignore_ascii_case(name))
            .map(|trigger| trigger.table_name)
            .collect())
    }

    pub(crate) fn execute_insert(&mut self, insert: &Insert) -> Result<SqlResult> {
        self.execute_insert_with_ctes(insert, BTreeMap::new())
    }

    pub(crate) fn execute_insert_with_ctes(
        &mut self,
        insert: &Insert,
        ctes: BTreeMap<String, CteResult>,
    ) -> Result<SqlResult> {
        self.execute_insert_with_view_visibility(insert, ctes, &[])
    }

    pub(super) fn execute_insert_with_view_visibility(
        &mut self,
        insert: &Insert,
        ctes: BTreeMap<String, CteResult>,
        view_visibility: &[(String, Expr)],
    ) -> Result<SqlResult> {
        let TableObject::TableName(table_name) = &insert.table else {
            return Err(SqlError::Unsupported(
                "INSERT supports only table names".to_string(),
            ));
        };
        let table =
            resolve_session_relation_name_if_exists(self.db_ref(), &relation_name(table_name)?);
        let preauthorized = self.take_view_target_preauthorization(&table);
        // Consumed here, before the source or any trigger can run another INSERT.
        let overriding_system_value = super::insert_overriding::take_system_value(&table);
        require_dml_target_exists(self.db_ref(), &table)?;
        if matches!(
            &insert.on,
            Some(OnInsert::OnConflict(conflict))
                if conflict.conflict_target.is_none()
                    && matches!(conflict.action, OnConflictAction::DoUpdate(_))
        ) && !oracle::is_oracle_database(self.db_ref())?
        {
            return Err(SqlError::coded(
                "42601",
                "ON CONFLICT DO UPDATE requires inference specification or constraint name",
                None,
                Some("For example, ON CONFLICT (column_name).".to_string()),
            ));
        }
        // Without the table privilege, column INSERT grants are checked once
        // the target columns are known.
        let mut insert_columns_need_grants = false;
        if !preauthorized && self.require_table_privilege(&table, "INSERT").is_err() {
            if load_view(self.db_ref(), &table)?.is_some()
                || insert.source.is_none()
                || crate::column_privileges::role_column_grants(
                    self.db_ref(),
                    &current_user_from_gucs(&self.session_gucs),
                    &table,
                    "INSERT",
                )?
                .is_empty()
            {
                return Err(SqlError::BicDb(BicDbError::Authorization(
                    relation_permission_denied_message(self.db_ref(), &table),
                )));
            }
            insert_columns_need_grants = true;
        }
        validate_comparison_signatures(
            &self.sql_engine_with_ctes(ctes.clone()),
            ComparisonStatement::Insert(insert),
        )?;
        if let (Some(returning), false) = (&insert.returning, preauthorized) {
            let mut names = crate::column_privileges::ReferencedNames::default();
            names.add_items(returning);
            self.require_select_on_names(&table, &names, &[])?;
        }
        let has_indirection = super::insert_targets::has_insert_indirection(insert);
        if has_indirection {
            crate::query_rules::check_insert_indirection_rules(self.db_ref(), [table.as_str()])?;
        }
        if let Some(view) = load_view(self.db_ref(), &table)? {
            let triggers = self.instead_of_triggers(&view.name, "insert")?;
            if !triggers.is_empty() {
                if has_indirection {
                    if !ctes.is_empty() {
                        return Err(SqlError::Unsupported(
                            "INSERT indirection through INSTEAD OF triggers with a CTE is unsupported"
                                .into(),
                        ));
                    }
                    let lowered =
                        super::legacy_insert_targets::lower(self.db_ref(), &table, insert)?;
                    return self.execute_instead_of_insert(&lowered, view, triggers, ctes);
                }
                return self.execute_instead_of_insert(insert, view, triggers, ctes);
            }
            return self.execute_insert_into_view(insert, view, ctes);
        }
        let slice_insert =
            if has_indirection && ctes.is_empty() && oracle::is_oracle_database(self.db_ref())? {
                super::legacy_insert_targets::lower_values_slices(self.db_ref(), &table, insert)?
            } else {
                None
            };
        let insert = slice_insert.as_ref().unwrap_or(insert);
        let schema = load_schema_shared(self.db_ref(), &table)?;
        if let Some(schema) = schema.as_deref() {
            if crate::citext::has_heap_columns(schema) {
                crate::citext::validate_heap_insert(insert, ctes.is_empty())?;
                crate::citext::validate_index_writes(self.db_ref(), schema)?;
            }
            super::conflict_scope::validate_conflict_references(insert, &table, schema)?;
        }
        let mut inference = None;
        if let (Some(schema), Some(OnInsert::OnConflict(conflict))) =
            (schema.as_deref(), &insert.on)
        {
            let target = conflict.conflict_target.as_ref();
            if let Some(target) =
                target.filter(|target| crate::conflict_inference::is_index_inference(target))
            {
                let (inferred, read_columns) = crate::conflict_inference::resolve_index_inference(
                    schema,
                    target,
                    insert.table_alias.as_ref().map(|alias| &alias.alias),
                )?;
                if !preauthorized {
                    self.require_column_privilege(&table, "SELECT", &read_columns)?;
                }
                if self
                    .memoized_unique_arbiters(&table, schema, &inferred)
                    .is_empty()
                {
                    return Err(crate::conflict_inference::no_conflict_arbiter());
                }
                inference = Some(inferred);
            } else if let Some(ConflictTarget::OnConstraint(name)) = target {
                let target = relation_name(name)?;
                for constraint in &schema.constraints {
                    let ConstraintSchema::Exclusion {
                        name,
                        equal_columns,
                        range,
                        ..
                    } = constraint
                    else {
                        continue;
                    };
                    if name != &target {
                        continue;
                    }
                    let columns = match range {
                        // An expression arbiter marks the whole row as read.
                        Some(range) if range.range_column.is_none() => schema
                            .columns
                            .iter()
                            .filter(|column| !column.hidden)
                            .map(|column| column.name.clone())
                            .collect(),
                        _ => exclusion_constraint_columns(equal_columns, range),
                    };
                    self.require_column_privilege(&table, "SELECT", &columns)?;
                    break;
                }
            }
        }
        let indirection = if has_indirection && slice_insert.is_none() {
            let schema = schema.as_deref().ok_or_else(|| {
                SqlError::Unsupported("INSERT indirection requires a typed relation".into())
            })?;
            super::insert_targets::InsertTargets::bind(&table, schema, insert)?
        } else {
            None
        };
        let mut columns = if let Some(indirection) = &indirection {
            indirection.columns.clone()
        } else {
            insert
                .columns
                .iter()
                .map(object_name)
                .collect::<Result<Vec<_>>>()?
                .into_iter()
                .map(|name| name.rsplit('.').next().unwrap_or(&name).to_string())
                .collect::<Vec<_>>()
        };
        // Rows built through the insert template carry their cast values:
        // the local constraints are checked on those instead of decoding the
        // freshly encoded row, unless a BEFORE trigger may have changed it.
        let mut prechecked: Option<(Rc<InsertValuesTemplate>, Vec<Vec<Option<SqlValue>>>)> = None;
        let mut records = if let Some(indirection) = &indirection {
            let source = insert.source.as_ref().ok_or_else(|| {
                SqlError::InvalidSql("INSERT DEFAULT VALUES does not accept a column list".into())
            })?;
            let schema = schema.as_deref().expect("indirection requires a schema");
            if insert_columns_need_grants {
                self.require_column_privilege(&table, "INSERT", &columns)?;
            }
            if let Some(width) = self.insert_source_width(source, &ctes)? {
                indirection.check_width(width)?;
            }
            validate_generated_always_insert(
                self.db_ref(),
                schema,
                &indirection.source_columns(),
                source,
                overriding_system_value,
            )?;
            self.records_from_partial_insert_source(&table, schema, indirection, source, ctes)?
        } else if insert.source.is_none() {
            if !columns.is_empty() {
                return Err(SqlError::InvalidSql(
                    "INSERT DEFAULT VALUES does not accept a column list".to_string(),
                ));
            }
            self.records_from_insert_default_values(&table, schema.as_deref())?
        } else {
            let source = insert.source.as_ref().expect("checked source above");
            if columns.is_empty() {
                let Some(schema) = schema.as_deref() else {
                    return Err(SqlError::Unsupported(
                        "INSERT without a column list requires a table schema".to_string(),
                    ));
                };
                columns = implicit_insert_columns(self.db_ref(), schema, source)?;
            }
            // PostgreSQL: without a column list the values fill the leading
            // columns and the rest take their defaults; a list must match.
            if let Some(width) = self.insert_source_width(source, &ctes)? {
                if width > columns.len() {
                    return Err(insert_width_error(
                        "INSERT has more expressions than target columns",
                    ));
                }
                if width < columns.len() {
                    if !insert.columns.is_empty() {
                        return Err(insert_width_error(
                            "INSERT has more target columns than expressions",
                        ));
                    }
                    columns.truncate(width);
                }
            }
            if insert_columns_need_grants {
                self.require_column_privilege(&table, "INSERT", &columns)?;
            }
            if let Some(schema) = schema.as_deref() {
                for column in &columns {
                    ensure_schema_column(&table, schema, column)?;
                }
                validate_integer_text_literals(schema, &columns, source)?;
                validate_generated_always_insert(
                    self.db_ref(),
                    schema,
                    &columns,
                    source,
                    overriding_system_value,
                )?;
            }
            // Stored-form INSERT (typed resident rows phase 3): the template
            // renders the row's JSON text directly and the row is buffered in
            // its resident form; nothing here builds a Value tree.
            if let (SetExpr::Values(values), Some(schema)) = (source.body.as_ref(), schema.as_ref())
            {
                if source.with.is_none()
                    && ctes.is_empty()
                    && !document_xml_insert(schema, &columns)
                {
                    if let Some(result) =
                        self.try_execute_insert_stored(insert, &table, schema, &columns, values)?
                    {
                        return Ok(result);
                    }
                }
            }
            // INSERT ... SELECT: the SELECT's rows through the same stored form
            // (the template built for the column list, no expressions);
            // eligibility and the template are settled before the query runs.
            if let (SetExpr::Select(_), Some(schema)) = (source.body.as_ref(), schema.as_ref()) {
                if ctes.is_empty()
                    && !document_xml_insert(schema, &columns)
                    && self.stored_insert_eligible(insert, &table, schema)?
                {
                    if let Some(template) =
                        self.stored_insert_rows_template(schema, &columns, source)
                    {
                        let result = self.execute_query(source)?;
                        return self.insert_stored_rows(
                            &table,
                            schema,
                            &columns,
                            &template,
                            result.rows,
                        );
                    }
                }
            }
            let templated = match (source.body.as_ref(), schema.as_ref()) {
                (SetExpr::Values(values), Some(schema))
                    if source.with.is_none() && ctes.is_empty() =>
                {
                    self.records_from_insert_values_template(&table, schema, &columns, values)?
                }
                _ => None,
            };
            match templated {
                Some((records, template, cells)) => {
                    prechecked = Some((template, cells));
                    records
                }
                None => self.records_from_insert_source_with_ctes(
                    &table,
                    schema.as_deref(),
                    &columns,
                    source,
                    ctes,
                )?,
            }
        };
        if let Some(parent) = schema
            .as_deref()
            .filter(|schema| schema.partitioning.is_some())
        {
            if let Some(on_insert) = &insert.on {
                return self.execute_insert_on_conflict(
                    &table,
                    Some(parent),
                    records,
                    on_insert,
                    inference.as_ref(),
                    insert.table_alias.as_ref().map(|alias| &alias.alias),
                    insert.returning.as_deref(),
                    preauthorized,
                    view_visibility,
                );
            }
            return self.execute_partition_insert(parent, records, insert);
        }
        // BEFORE INSERT row triggers run before conflict arbitration and
        // constraint validation, on the exact rows about to be written.
        let triggered;
        (records, triggered) =
            self.apply_before_insert_row_triggers_reporting(&table, schema.as_deref(), records)?;
        if let Some(schema) = schema.as_deref() {
            self.materialize_generated_columns(&table, schema, &mut records)?;
        }
        if triggered {
            prechecked = None;
        }
        let count = records.len();

        if let Some(on_insert) = &insert.on {
            return self.execute_insert_on_conflict(
                &table,
                schema.as_deref(),
                records,
                on_insert,
                inference.as_ref(),
                insert.table_alias.as_ref().map(|alias| &alias.alias),
                insert.returning.as_deref(),
                preauthorized,
                view_visibility,
            );
        }
        // PostgreSQL checks a new row against the row policies before its
        // constraints and unique keys, so a key the writer may not insert is
        // refused with 42501 rather than revealed by a duplicate-key error.
        // Rows ahead of the first refused one keep their own constraint
        // errors, as in PostgreSQL's row-at-a-time order.
        let rls_violation = self.first_rls_write_violation(
            &table,
            schema.as_deref(),
            PolicyAction::Insert,
            insert_reads_target(insert),
            &records,
        )?;
        let checked = match &rls_violation {
            Some((index, _)) => &records[..*index],
            None => &records[..],
        };
        if let Some(schema) = schema.as_deref() {
            match prechecked
                .as_ref()
                .filter(|(_, cells)| cells.len() == records.len())
            {
                Some((template, cells)) => {
                    let check_engine = self.sql_engine();
                    for (record, cells) in checked.iter().zip(cells) {
                        template.check_row(&table, record, cells, Some(&check_engine))?;
                    }
                    validate_records_for_write_prechecked(
                        self.db_ref(),
                        self.tx.as_ref(),
                        &table,
                        schema,
                        checked,
                        false,
                    )?;
                }
                None => validate_records_for_write(
                    self.db_ref(),
                    self.tx.as_ref(),
                    &table,
                    schema,
                    checked,
                    false,
                    Some(&self.sql_engine()),
                )?,
            }
        }
        if let Some((_, error)) = rls_violation {
            return Err(error);
        }
        self.insert_session_new_records(&table, schema.as_deref(), records.clone())?;
        self.fire_after_insert_triggers(&table, schema.as_deref(), &records)?;
        self.insert_result(
            &table,
            schema.as_deref(),
            insert.returning.as_deref(),
            &records,
            count,
        )
    }

    /// Whether an INSERT into `table` may take the stored-form path (see
    /// `try_execute_insert_stored`); independent of the source rows.
    fn stored_insert_eligible(
        &self,
        insert: &Insert,
        table: &str,
        schema: &Arc<TableSchema>,
    ) -> Result<bool> {
        if oracle::lob_storage::has_columns(schema)
            || schema.partitioning.is_some()
            || schema.partition_of.is_some()
            || !stored_update::enabled()
            || self.tx.is_none()
            || insert.on.is_some()
            || insert.returning.is_some()
            || schema.rls_enabled
            || !schema.constraints.iter().all(|constraint| {
                matches!(
                    constraint,
                    ConstraintSchema::Unique { .. } | ConstraintSchema::UniqueWithNullPolicy { .. }
                )
            })
            || schema
                .columns
                .iter()
                .any(|column| column.generated_expr.is_some())
        {
            return Ok(false);
        }
        let arbiters = unique_arbiters_for_table(self.db_ref(), table, schema);
        let primary_key_only = match arbiters.as_slice() {
            [] => true,
            [arbiter] => {
                primary_key_columns_for_unique_arbiter(schema, arbiter).is_some()
                    && !primary_key_requires_typed_identity(schema)
            }
            _ => false,
        };
        if !primary_key_only {
            return Ok(false);
        }
        if self.db_ref().collection_policy(table)?.is_some()
            || self
                .db_ref()
                .mutation_policy(table)?
                .is_some_and(|policy| policy.grants_required)
            || index_definitions_shared(self.db_ref()).iter().any(|index| {
                index.collection == table
                    && matches!(
                        index.kind,
                        IndexKind::FullText | IndexKind::Jsonb | IndexKind::Array
                    )
            })
            || self.has_row_triggers(table, "before", "insert")?
            || self.has_row_triggers(table, "after", "insert")?
            || self.has_extension_database_event_bindings(table, DatabaseOperation::Insert)?
        {
            return Ok(false);
        }
        Ok(true)
    }

    /// The rows template for an INSERT ... SELECT, kept per IR node of the
    /// source query; `None` when the table or column list declines it.
    fn stored_insert_rows_template(
        &self,
        schema: &Arc<TableSchema>,
        columns: &[String],
        source: &Query,
    ) -> Option<Rc<InsertValuesTemplate>> {
        let key = self
            .sql_engine()
            .ir_plan_node_key(source as *const Query as usize)?;
        match sql_insert_plan_node_cache_get(key) {
            Some(Some(template)) if Arc::ptr_eq(&template.schema, schema) => Some(template),
            Some(None) => None,
            _ => {
                let built = InsertValuesTemplate::build_for_rows(schema, columns).map(Rc::new);
                sql_insert_plan_node_cache_set(key, built.clone());
                built
            }
        }
    }

    /// Already-evaluated rows (INSERT ... SELECT) through the stored form:
    /// build, NOT NULL, primary-key probe, buffer.
    fn insert_stored_rows(
        &mut self,
        table: &str,
        schema: &Arc<TableSchema>,
        columns: &[String],
        template: &InsertValuesTemplate,
        rows: Vec<Vec<SqlValue>>,
    ) -> Result<SqlResult> {
        let mut built = Vec::with_capacity(rows.len());
        for (idx, row) in rows.into_iter().enumerate() {
            if idx % 1024 == 0 {
                self.cancellation.check()?;
            }
            if row.len() != columns.len() {
                return Err(SqlError::InvalidSql(format!(
                    "INSERT expected {} values, got {}",
                    columns.len(),
                    row.len()
                )));
            }
            built.push(template.build_stored(table, row)?);
        }
        self.write_stored_insert_rows(table, schema, template, built)
    }

    /// NOT NULL, the primary-key probe and the buffered write for built
    /// stored rows (shared by the VALUES and SELECT stored paths).
    fn write_stored_insert_rows(
        &mut self,
        table: &str,
        schema: &Arc<TableSchema>,
        template: &InsertValuesTemplate,
        rows: Vec<(String, String, Vec<Option<SqlValue>>)>,
    ) -> Result<SqlResult> {
        let arbiters = unique_arbiters_for_table(self.db_ref(), table, schema);
        for (_, _, cells) in &rows {
            template.check_cells_not_null(table, cells)?;
        }
        if let [arbiter] = arbiters.as_slice() {
            let mut seen = BTreeSet::new();
            for (id, _, cells) in &rows {
                if !seen.insert(id.as_str()) {
                    return Err(unique_cells_violation(schema, arbiter, cells));
                }
                sql_profile_index_lookup();
            }
            if let Some(tx) = self.tx.as_ref() {
                let existing = tx.contains_for_integrity_check(
                    table,
                    rows.iter().map(|(id, _, _)| id.as_str()),
                )?;
                if let Some(((_, _, cells), _)) =
                    rows.iter().zip(existing).find(|(_, exists)| *exists)
                {
                    return Err(unique_cells_violation(schema, arbiter, cells));
                }
            } else {
                for (id, _, cells) in &rows {
                    if self.db_ref().get_unchecked(table, id)?.is_some() {
                        return Err(unique_cells_violation(schema, arbiter, cells));
                    }
                }
            }
        }
        let count = rows.len();
        let stored = rows
            .into_iter()
            .map(|(id, text, _)| {
                Ok((
                    Arc::new(
                        bicdb_core::StoredRecord::from_parts(id, text).map_err(SqlError::from)?,
                    ),
                    0u64,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        // With a primary-key arbiter the preceding absence check and commit's
        // atomic unique-key claim make statement-time row locks redundant.
        self.insert_session_stored_records(table, stored, arbiters.len() == 1)?;
        #[cfg(test)]
        SQL_STORED_INSERT_HITS.with(|hits| *hits.borrow_mut() += 1);
        Ok(SqlResult::command(format!("INSERT 0 {count}")))
    }

    /// INSERT ... VALUES written in the stored form, for the simple shape: a
    /// transaction; no ON CONFLICT or RETURNING; a table with only unique
    /// constraints whose sole unique arbiter is the primary key (or none),
    /// no generated columns, RLS, protection policy, full-text/JSONB/array
    /// projections, INSERT row triggers or extension bindings; and a row the
    /// insert template models. `None` (before any write) runs the generic path.
    fn try_execute_insert_stored(
        &mut self,
        insert: &Insert,
        table: &str,
        schema: &Arc<TableSchema>,
        columns: &[String],
        values: &sqlparser::ast::Values,
    ) -> Result<Option<SqlResult>> {
        if !self.stored_insert_eligible(insert, table, schema)? {
            return Ok(None);
        }
        let Some(key) = self
            .sql_engine()
            .ir_plan_node_key(values as *const sqlparser::ast::Values as usize)
        else {
            return Ok(None);
        };
        let template = match sql_insert_plan_node_cache_get(key) {
            Some(Some(template)) if Arc::ptr_eq(&template.schema, schema) => Some(template),
            Some(None) => None,
            _ => {
                let (scope, _) = self.sql_engine().bound_row_context(&[]);
                let built =
                    InsertValuesTemplate::build(schema, columns, values, &scope).map(Rc::new);
                sql_insert_plan_node_cache_set(key, built.clone());
                built
            }
        };
        let Some(template) = template else {
            return Ok(None);
        };
        let var_values = self.sql_engine().bound_row_context(&[]).1.var_values;
        let mut rows = Vec::with_capacity(values.rows.len());
        for (idx, (row, bound_row)) in values.rows.iter().zip(&template.rows).enumerate() {
            if idx % 1024 == 0 {
                self.cancellation.check()?;
            }
            let mut evaluated = Vec::with_capacity(row.len());
            for (expr, bound) in row.iter().zip(bound_row) {
                evaluated.push(match bound {
                    Some(bound) => bound.eval(&BoundExprFrame {
                        db: self.db_ref(),
                        columns: BoundExprColumns::Values(&[]),
                        vars: &var_values,
                        user_calls: &[],
                    })?,
                    None => self.eval_session_expr(expr)?,
                });
            }
            let (id, text, cells) = template.build_stored(table, evaluated)?;
            rows.push((id, text, cells));
        }
        self.write_stored_insert_rows(table, schema, &template, rows)
            .map(Some)
    }

    /// Routine-owned `INSERT ... VALUES` through the per-IR-node template
    /// (`InsertValuesTemplate`): `None` when the statement or the table
    /// declines it and the generic path runs. The cast column values of every
    /// row come back with the records for the caller's local-constraint check.
    #[allow(clippy::type_complexity)]
    /// `privilege` on each of `columns` of `table`, table-wide or by column
    /// grants; PostgreSQL's 42501 otherwise.
    pub(crate) fn require_column_privilege(
        &self,
        table: &str,
        privilege: &str,
        columns: &[String],
    ) -> Result<()> {
        let role = current_user_from_gucs(&self.session_gucs);
        if crate::column_privileges::role_may_use_columns(
            self.db_ref(),
            &role,
            table,
            privilege,
            columns,
        )? {
            return Ok(());
        }
        Err(SqlError::BicDb(BicDbError::Authorization(
            relation_permission_denied_message(self.db_ref(), table),
        )))
    }

    /// SELECT on the columns of `table` a statement's expressions name.
    pub(crate) fn require_select_on_names(
        &self,
        table: &str,
        names: &crate::column_privileges::ReferencedNames,
        aliases: &[String],
    ) -> Result<()> {
        let mut aliases = aliases.to_vec();
        aliases.push(table.rsplit('.').next().unwrap_or(table).to_string());
        let columns = crate::column_privileges::relation_columns(self.db_ref(), table)?;
        let required = names.required_columns(&columns, &aliases);
        self.require_column_privilege(table, "SELECT", &required)
    }

    /// An explicit SELECT projection can be checked before a leading WITH
    /// materializes any source row. Defer unresolved targets to normal binding.
    pub(super) fn preflight_leading_cte_insert_indirection_width(
        &self,
        insert: &Insert,
    ) -> Result<()> {
        if !super::insert_targets::has_insert_indirection(insert) {
            return Ok(());
        }
        let Some(width) = insert
            .source
            .as_deref()
            .and_then(explicit_insert_select_width)
        else {
            return Ok(());
        };
        if width == insert.columns.len() {
            return Ok(());
        }
        let TableObject::TableName(table_name) = &insert.table else {
            return Ok(());
        };
        let table =
            resolve_session_relation_name_if_exists(self.db_ref(), &relation_name(table_name)?);
        if self.require_table_privilege(&table, "INSERT").is_err() {
            return Ok(());
        }
        let Some(schema) = load_schema_shared(self.db_ref(), &table)? else {
            return Ok(());
        };
        if let Ok(Some(indirection)) =
            super::insert_targets::InsertTargets::bind(&table, &schema, insert)
        {
            indirection.check_width(width)?;
        }
        Ok(())
    }

    /// The number of values each source row supplies, when evident before
    /// the source runs.
    fn insert_source_width(
        &self,
        source: &Query,
        ctes: &BTreeMap<String, CteResult>,
    ) -> Result<Option<usize>> {
        match source.body.as_ref() {
            SetExpr::Values(values) => {
                let Some(first) = values.rows.first() else {
                    return Ok(None);
                };
                if values.rows.iter().any(|row| row.len() != first.len()) {
                    return Err(insert_width_error(
                        "VALUES lists must all be the same length",
                    ));
                }
                Ok(Some(first.len()))
            }
            _ => {
                if let Some(width) = explicit_insert_select_width(source) {
                    return Ok(Some(width));
                }
                Ok(self
                    .sql_engine_with_ctes(ctes.clone())
                    .query_describe_output_columns(source)
                    .map(|columns| columns.len()))
            }
        }
    }

    pub(crate) fn records_from_insert_values_template(
        &mut self,
        table: &str,
        schema: &Arc<TableSchema>,
        columns: &[String],
        values: &sqlparser::ast::Values,
    ) -> Result<
        Option<(
            Vec<Record>,
            Rc<InsertValuesTemplate>,
            Vec<Vec<Option<SqlValue>>>,
        )>,
    > {
        if !ir_insert_plan::enabled() || document_xml_insert(schema, columns) {
            return Ok(None);
        }
        let Some(key) = self
            .sql_engine()
            .ir_plan_node_key(values as *const sqlparser::ast::Values as usize)
        else {
            return Ok(None);
        };
        let template = match sql_insert_plan_node_cache_get(key) {
            Some(Some(template)) if Arc::ptr_eq(&template.schema, schema) => Some(template),
            Some(None) => None,
            _ => {
                let (scope, _) = self.sql_engine().bound_row_context(&[]);
                let built =
                    InsertValuesTemplate::build(schema, columns, values, &scope).map(Rc::new);
                sql_insert_plan_node_cache_set(key, built.clone());
                built
            }
        };
        let Some(template) = template else {
            return Ok(None);
        };
        let var_values = self.sql_engine().bound_row_context(&[]).1.var_values;
        let mut records = Vec::with_capacity(values.rows.len());
        let mut cells = Vec::with_capacity(values.rows.len());
        for (idx, (row, bound_row)) in values.rows.iter().zip(&template.rows).enumerate() {
            if idx % 1024 == 0 {
                self.cancellation.check()?;
            }
            let mut evaluated = Vec::with_capacity(row.len());
            for (expr, bound) in row.iter().zip(bound_row) {
                evaluated.push(match bound {
                    Some(bound) => bound.eval(&BoundExprFrame {
                        db: self.db_ref(),
                        columns: BoundExprColumns::Values(&[]),
                        vars: &var_values,
                        user_calls: &[],
                    })?,
                    None => self.eval_session_expr(expr)?,
                });
            }
            let (record, row_cells) = template.build_record(table, evaluated)?;
            records.push(record);
            cells.push(row_cells);
        }
        Ok(Some((records, template, cells)))
    }

    pub(crate) fn records_from_insert_default_values(
        &mut self,
        table: &str,
        schema: Option<&TableSchema>,
    ) -> Result<Vec<Record>> {
        let defaults = self.bulk_missing_insert_defaults(schema, &[], 1)?;
        let mut fields = BTreeMap::new();
        self.apply_bulk_insert_defaults(schema, &defaults, 0, &mut fields)?;
        Ok(vec![record_from_insert_fields_with_db(
            self.db_ref(),
            table,
            schema,
            fields,
        )?])
    }

    fn records_from_partial_insert_source(
        &mut self,
        table: &str,
        schema: &TableSchema,
        indirection: &super::insert_targets::InsertTargets,
        source: &Query,
        ctes: BTreeMap<String, CteResult>,
    ) -> Result<Vec<Record>> {
        let postgres = !oracle::is_oracle_database(self.db_ref())?;
        if let SetExpr::Values(values) = source.body.as_ref() {
            for row in &values.rows {
                for (target, expr) in indirection.targets.iter().zip(row.iter()) {
                    if expr_is_default(expr) {
                        target.check_default()?;
                    } else if postgres && !is_string_literal_expr(expr) {
                        let source_type = projected_expr_pg_type_with_db(self.db_ref(), expr);
                        target.validate_subscript_source(source_type.as_deref())?;
                    }
                }
            }
            if source.with.is_none() && ctes.is_empty() {
                let mut records = Vec::with_capacity(values.rows.len());
                for row in &values.rows {
                    self.cancellation.check()?;
                    indirection.check_width(row.len())?;
                    let mut evaluated = Vec::with_capacity(row.len());
                    for (target, expr) in indirection.targets.iter().zip(row.iter()) {
                        let value = if expr_is_default(expr) {
                            self.default_value_for_column(Some(schema), &target.value_type.name)?
                                .unwrap_or(SqlValue::Null)
                        } else {
                            let value = self.eval_session_expr(expr)?;
                            let source_type = (!is_string_literal_expr(expr))
                                .then(|| projected_expr_pg_type(expr, None))
                                .flatten();
                            partial_xml_assignment(
                                &target.value_type,
                                source_type.as_deref(),
                                value,
                            )?
                        };
                        evaluated.push(value);
                    }
                    let projected = indirection.project(self, evaluated)?;
                    records.extend(self.records_from_insert_result(
                        table,
                        Some(schema),
                        &indirection.columns,
                        vec![projected],
                    )?);
                }
                return Ok(records);
            }
            if values
                .rows
                .iter()
                .any(|row| row.iter().any(expr_is_default))
            {
                return Err(SqlError::Unsupported(
                    "DEFAULT in INSERT VALUES with a common table expression is unsupported".into(),
                ));
            }
        }
        let result = if ctes.is_empty() {
            self.execute_query(source)?
        } else {
            self.sql_engine_with_ctes(ctes).execute_query(source)?
        };
        indirection.check_width(result.columns.len())?;
        if postgres && !matches!(source.body.as_ref(), SetExpr::Values(_)) {
            for (index, (source_type, target)) in result
                .column_types
                .iter()
                .zip(&indirection.targets)
                .enumerate()
            {
                if !select_output_is_unknown_literal(source, index) {
                    target.validate_subscript_source(source_type.as_deref())?;
                }
            }
        }
        let mut projected = Vec::with_capacity(result.rows.len());
        for row in result.rows {
            self.cancellation.check()?;
            indirection.check_width(row.len())?;
            let values = row
                .into_iter()
                .zip(&indirection.targets)
                .enumerate()
                .map(|(index, (value, target))| {
                    let source_type = if select_output_is_unknown_literal(source, index) {
                        None
                    } else {
                        result.column_types.get(index).and_then(Option::as_deref)
                    };
                    partial_xml_assignment(&target.value_type, source_type, value)
                })
                .collect::<Result<Vec<_>>>()?;
            projected.push(indirection.project(self, values)?);
        }
        self.records_from_insert_result(table, Some(schema), &indirection.columns, projected)
    }

    pub(crate) fn records_from_insert_source_with_ctes(
        &mut self,
        table: &str,
        schema: Option<&TableSchema>,
        columns: &[String],
        source: &Query,
        ctes: BTreeMap<String, CteResult>,
    ) -> Result<Vec<Record>> {
        if let SetExpr::Values(values) = source.body.as_ref() {
            if source.with.is_some() || !ctes.is_empty() {
                return Err(SqlError::Unsupported(
                    "CTEs feeding INSERT VALUES are not supported".to_string(),
                ));
            }
            return self.records_from_insert_values(table, schema, columns, values);
        }

        if matches!(
            source.body.as_ref(),
            SetExpr::Select(_) | SetExpr::SetOperation { .. } | SetExpr::Query(_)
        ) {
            let mut result = if ctes.is_empty() {
                self.execute_query(source)?
            } else {
                self.sql_engine_with_ctes(ctes).execute_query(source)?
            };
            if let Some(schema) = schema.filter(|schema| document_xml_insert(schema, columns)) {
                let mut xml_columns = Vec::new();
                for (index, name) in columns.iter().enumerate() {
                    let Some(column) = schema.column(name).filter(|column| column.pg_type == "xml")
                    else {
                        continue;
                    };
                    let source_type = if select_output_is_unknown_literal(source, index) {
                        None
                    } else {
                        result.column_types.get(index).and_then(Option::as_deref)
                    };
                    crate::xml::xml_assignment_value(column, source_type, SqlValue::Null)?;
                    xml_columns.push((index, column, source_type));
                }
                for row in &mut result.rows {
                    for &(index, column, source_type) in &xml_columns {
                        if let Some(value) = row.get_mut(index) {
                            *value = crate::xml::xml_assignment_value(
                                column,
                                source_type,
                                std::mem::replace(value, SqlValue::Null),
                            )?;
                        }
                    }
                }
            }
            return self.records_from_insert_result(table, schema, columns, result.rows);
        }

        Err(SqlError::Unsupported(
            "INSERT supports only VALUES or SELECT source".to_string(),
        ))
    }

    pub(crate) fn records_from_insert_values(
        &mut self,
        table: &str,
        schema: Option<&TableSchema>,
        columns: &[String],
        values: &sqlparser::ast::Values,
    ) -> Result<Vec<Record>> {
        let defaults = self.bulk_missing_insert_defaults(schema, columns, values.rows.len())?;
        let mut records = Vec::new();
        for (idx, row) in values.rows.iter().enumerate() {
            if idx % 1024 == 0 {
                self.cancellation.check()?;
            }
            if row.len() != columns.len() {
                return Err(SqlError::InvalidSql(format!(
                    "INSERT expected {} values, got {}",
                    columns.len(),
                    row.len()
                )));
            }
            let mut fields = BTreeMap::new();
            for (column, expr) in columns.iter().zip(row.iter()) {
                let value = if expr_is_default(expr) {
                    self.default_value_for_column(schema, column)?
                        .unwrap_or(SqlValue::Null)
                } else {
                    let value = self.eval_session_expr(expr)?;
                    if let Some(column) =
                        schema
                            .and_then(|schema| schema.column(column))
                            .filter(|column| {
                                column.pg_type == "xml" && crate::xml::xml_input_is_document()
                            })
                    {
                        let source = if is_string_literal_expr(expr) {
                            None
                        } else {
                            projected_expr_pg_type(expr, None)
                        };
                        crate::xml::xml_assignment_value(column, source.as_deref(), value)?
                    } else {
                        value
                    }
                };
                fields.insert(column.clone(), value);
            }
            self.apply_bulk_insert_defaults(schema, &defaults, idx, &mut fields)?;
            records.push(record_from_insert_fields_with_db(
                self.db_ref(),
                table,
                schema,
                fields,
            )?);
        }
        Ok(records)
    }

    pub(crate) fn records_from_insert_result(
        &mut self,
        table: &str,
        schema: Option<&TableSchema>,
        columns: &[String],
        rows: Vec<Vec<SqlValue>>,
    ) -> Result<Vec<Record>> {
        let defaults = self.bulk_missing_insert_defaults(schema, columns, rows.len())?;
        let mut records = Vec::new();
        for (idx, row) in rows.into_iter().enumerate() {
            if idx % 1024 == 0 {
                self.cancellation.check()?;
            }
            if row.len() != columns.len() {
                return Err(SqlError::InvalidSql(format!(
                    "INSERT expected {} values, got {}",
                    columns.len(),
                    row.len()
                )));
            }
            let mut fields = BTreeMap::new();
            for (column, value) in columns.iter().zip(row) {
                fields.insert(column.clone(), value);
            }
            self.apply_bulk_insert_defaults(schema, &defaults, idx, &mut fields)?;
            records.push(record_from_insert_fields_with_db(
                self.db_ref(),
                table,
                schema,
                fields,
            )?);
        }
        Ok(records)
    }

    pub(crate) fn bulk_missing_insert_defaults(
        &mut self,
        schema: Option<&TableSchema>,
        insert_columns: &[String],
        row_count: usize,
    ) -> Result<Vec<BulkInsertDefault>> {
        let Some(schema) = schema else {
            return Ok(Vec::new());
        };
        let mut defaults = Vec::new();
        for column in &schema.columns {
            if insert_columns.iter().any(|name| name == &column.name) {
                continue;
            }
            if let Some(sequence) = column.default_sequence.as_ref() {
                defaults.push(BulkInsertDefault {
                    column: column.name.clone(),
                    values: BulkInsertDefaultValues::Sequence(self.nextvals(sequence, row_count)?),
                });
            } else if let Some(value) = column.default_value.clone() {
                defaults.push(BulkInsertDefault {
                    column: column.name.clone(),
                    values: BulkInsertDefaultValues::Static(value),
                });
            } else if let Some(expr) = column.effective_default_expr() {
                defaults.push(BulkInsertDefault {
                    column: column.name.clone(),
                    values: BulkInsertDefaultValues::Expr {
                        expr: Self::parse_default_expr(&expr)?,
                        pg_type: column.pg_type.clone(),
                    },
                });
            }
        }
        Ok(defaults)
    }

    pub(crate) fn apply_bulk_insert_defaults(
        &mut self,
        schema: Option<&TableSchema>,
        defaults: &[BulkInsertDefault],
        row_idx: usize,
        fields: &mut BTreeMap<String, SqlValue>,
    ) -> Result<()> {
        if defaults.is_empty() {
            self.fill_missing_insert_defaults(schema, fields)?;
            return Ok(());
        }
        for default in defaults {
            if fields.keys().any(|name| name == &default.column) {
                continue;
            }
            let value = match &default.values {
                BulkInsertDefaultValues::Sequence(values) => {
                    values.get(row_idx).copied().map(SqlValue::Int)
                }
                BulkInsertDefaultValues::Static(value) => Some(value.clone()),
                BulkInsertDefaultValues::Expr { expr, pg_type } => {
                    Some(self.eval_parsed_default_expr(expr, pg_type)?)
                }
            };
            if let Some(value) = value {
                fields.insert(default.column.clone(), value);
            }
        }
        Ok(())
    }

    pub(crate) fn fill_missing_insert_defaults(
        &mut self,
        schema: Option<&TableSchema>,
        fields: &mut BTreeMap<String, SqlValue>,
    ) -> Result<()> {
        let Some(schema) = schema else {
            return Ok(());
        };
        for column in &schema.columns {
            if fields.keys().any(|name| name == &column.name) {
                continue;
            }
            if let Some(value) = self.default_value_for_column(Some(schema), &column.name)? {
                fields.insert(column.name.clone(), value);
            }
        }
        Ok(())
    }

    fn prepare_conflict_row_assignments(
        &self,
        table: &str,
        schema: &TableSchema,
        update: &sqlparser::ast::DoUpdate,
        preauthorized: bool,
    ) -> Result<Vec<Assignment>> {
        let mut target_columns = BTreeSet::new();
        let mut reads = crate::column_privileges::ReferencedNames::default();
        let mut expanded = Vec::with_capacity(update.assignments.len());
        if let Some(selection) = &update.selection {
            reads.add_expr(selection);
        }
        for assignment in &update.assignments {
            reads.add_expr(&assignment.value);
            let names = super::row_assignments::assignment_columns(&assignment.target);
            for name in names {
                let column = relation_name(name)?;
                ensure_schema_column(table, schema, &column)?;
                if !target_columns.insert(column.clone()) {
                    return Err(SqlError::data_exception(
                        "42601",
                        format!("multiple assignments to same column \"{column}\""),
                        None,
                    ));
                }
            }
            if !matches!(assignment.target, AssignmentTarget::Tuple(_)) {
                expanded.push(assignment.clone());
                continue;
            }
            let values = match unwrap_nested_expr(&assignment.value) {
                Expr::Tuple(values) => values.iter().collect::<Vec<_>>(),
                Expr::Function(function) if is_row_constructor(function) => {
                    unnamed_function_arg_exprs(function)
                        .into_iter()
                        .flatten()
                        .collect()
                }
                Expr::Subquery(query) => {
                    if let Some(width) = self.insert_source_width(query, &BTreeMap::new())? {
                        check_conflict_assignment_width(names.len(), width)?;
                    }
                    for name in names {
                        check_conflict_generated_assignment(schema, name, None)?;
                    }
                    expanded.push(assignment.clone());
                    continue;
                }
                _ => return Err(SqlError::data_exception(
                    "0A000",
                    "source for a multiple-column UPDATE item must be a sub-SELECT or ROW() expression",
                    None,
                )),
            };
            check_conflict_assignment_width(names.len(), values.len())?;
            for (name, value) in names.iter().zip(values) {
                check_conflict_generated_assignment(schema, name, Some(value))?;
                expanded.push(Assignment {
                    target: AssignmentTarget::ColumnName(name.clone()),
                    value: value.clone(),
                });
            }
        }
        if !preauthorized {
            self.require_select_on_names(table, &reads, &["excluded".to_string()])?;
        }
        Ok(expanded)
    }

    fn execute_insert_on_conflict(
        &mut self,
        table: &str,
        schema: Option<&TableSchema>,
        records: Vec<Record>,
        on_insert: &OnInsert,
        inference: Option<&ConflictIndexInference>,
        insert_alias: Option<&Ident>,
        returning: Option<&[SelectItem]>,
        preauthorized: bool,
        view_visibility: &[(String, Expr)],
    ) -> Result<SqlResult> {
        let OnInsert::OnConflict(on_conflict) = on_insert else {
            return Err(SqlError::Unsupported(
                "INSERT ON DUPLICATE KEY UPDATE is not supported".to_string(),
            ));
        };
        let returning_alias = insert_alias.map(ident_value);
        let returning_alias = returning_alias.as_deref().unwrap_or(table);
        // An arbiter reads the target relation (PostgreSQL requires SELECT
        // rights for it), so the SELECT policies join the new-row checks.
        let select_required = on_conflict.conflict_target.is_some()
            || matches!(on_conflict.action, OnConflictAction::DoUpdate(_))
            || returning.is_some_and(select_items_reference_stored_columns);
        // ON CONFLICT ON CONSTRAINT naming an exclusion constraint or a temporal key.
        let named_constraint = match on_conflict.conflict_target.as_ref() {
            Some(target @ ConflictTarget::OnConstraint(name))
                if !crate::conflict_inference::is_index_inference(target) =>
            {
                Some(relation_name(name)?)
            }
            _ => None,
        };
        if let (Some(target), Some(schema)) = (named_constraint.as_ref(), schema) {
            if schema.constraints.iter().any(|constraint| {
                matches!(constraint, ConstraintSchema::Exclusion { name, .. } if name == target)
            }) {
                if matches!(on_conflict.action, OnConflictAction::DoUpdate(_)) {
                    return Err(SqlError::data_exception(
                        "42809",
                        "ON CONFLICT DO UPDATE not supported with exclusion constraints",
                        None,
                    ));
                }
                if schema.partitioning.is_some() {
                    return Err(SqlError::Unsupported(
                        "ON CONFLICT targeting an exclusion constraint on a partitioned table"
                            .to_string(),
                    ));
                }
                return self.execute_insert_on_conflict_do_nothing(
                    table,
                    Some(schema),
                    records,
                    ConflictDoNothingTarget::Exclusion(target),
                    returning,
                    returning_alias,
                    select_required,
                );
            }
        }
        let any_arbiter = on_conflict.conflict_target.is_none()
            && matches!(on_conflict.action, OnConflictAction::DoNothing);
        let fallback_inference;
        let inference = if any_arbiter {
            None
        } else if let Some(inference) = inference {
            Some(inference)
        } else {
            fallback_inference = ConflictIndexInference {
                columns: conflict_target_columns(
                    table,
                    schema,
                    on_conflict.conflict_target.as_ref(),
                )?,
                keys: Vec::new(),
                predicate: None,
            };
            Some(&fallback_inference)
        };
        if let Some(schema) = schema.filter(|_| !records.is_empty()) {
            self.reject_deferrable_conflict_arbiters(table, schema, inference)?;
        }

        let access_table = table;
        let access_schema = schema;
        let partition_parent = schema.filter(|schema| schema.partitioning.is_some());
        if partition_parent.is_none() && matches!(on_conflict.action, OnConflictAction::DoNothing) {
            let target = inference.map_or(
                ConflictDoNothingTarget::All,
                ConflictDoNothingTarget::Columns,
            );
            return self.execute_insert_on_conflict_do_nothing(
                table,
                schema,
                records,
                target,
                returning,
                returning_alias,
                select_required,
            );
        }
        let expanded_assignments = match (&on_conflict.action, schema) {
            (OnConflictAction::DoUpdate(update), Some(schema))
                if update
                    .assignments
                    .iter()
                    .any(|assignment| matches!(assignment.target, AssignmentTarget::Tuple(_))) =>
            {
                Some(self.prepare_conflict_row_assignments(table, schema, update, preauthorized)?)
            }
            _ => None,
        };
        let mut update_assignments = &[][..];
        let assignments = if let OnConflictAction::DoUpdate(update) = &on_conflict.action {
            if !preauthorized {
                self.require_update_privileges(table, &update.assignments)?;
            }
            update_assignments = expanded_assignments
                .as_deref()
                .unwrap_or(&update.assignments);
            super::row_assignments::default_assignment_order(update_assignments, schema)
        } else {
            None
        };
        let target_alias = insert_alias.map_or_else(|| catalog_display_name(table), ident_value);
        let whole_rows = match &on_conflict.action {
            OnConflictAction::DoUpdate(update) => {
                conflict_whole_row_references(update, &target_alias)
            }
            OnConflictAction::DoNothing => ConflictWholeRows::default(),
        };
        let mut affected_records = Vec::new();
        let mut affected_identities = BTreeSet::new();
        let mut partition_after_events = Vec::new();
        let mut inserted_records = Vec::new();

        for (idx, record) in records.into_iter().enumerate() {
            if idx % 1024 == 0 {
                self.cancellation.check()?;
            }
            let record = if let Some(parent) = partition_parent {
                let (mut surviving, _) =
                    self.before_partition_insert_triggers(parent, vec![record])?;
                let Some(record) = surviving.pop() else {
                    continue;
                };
                record
            } else {
                record
            };
            let destination = partition_parent
                .map(|parent| partition::route_record(self.db_ref(), parent, &record))
                .transpose()?;
            let table = destination
                .as_ref()
                .map(|schema| schema.name.as_str())
                .unwrap_or(access_table);
            let schema = destination.as_ref().or(access_schema);
            // The proposed row passes the INSERT checks before arbitration,
            // whichever path it then takes.
            self.enforce_rls_write_checks(
                access_table,
                access_schema,
                PolicyAction::Insert,
                select_required,
                std::slice::from_ref(&record),
            )?;
            if partition_parent.is_some()
                && matches!(on_conflict.action, OnConflictAction::DoNothing)
            {
                let retained = if let Some(inference) = inference {
                    self.non_conflicting_insert_records(
                        table,
                        schema,
                        vec![record.clone()],
                        inference,
                    )?
                } else {
                    self.non_conflicting_insert_records_all_unique(
                        table,
                        schema,
                        vec![record.clone()],
                    )?
                };
                if retained.is_empty() {
                    continue;
                }
                let target = destination
                    .as_ref()
                    .expect("partition insert has destination");
                validate_records_for_write(
                    self.db_ref(),
                    self.read_tx(),
                    table,
                    target,
                    &retained,
                    false,
                    Some(&self.sql_engine()),
                )
                .map_err(|error| self.arbiter_race_as_conflict(table, schema, inference, error))?;
                self.insert_session_new_records(table, schema, retained.clone())
                    .map_err(|error| {
                        self.arbiter_race_as_conflict(table, schema, inference, error)
                    })?;
                for row in retained {
                    partition_after_events.push((target.clone(), None, row.clone()));
                    affected_records.push(row);
                }
                continue;
            }
            let (existing, conflict_snapshot, conflict_reservation) = self
                .conflict_record_for_upsert(
                    table,
                    schema,
                    &record,
                    inference.expect("DO UPDATE has an arbiter target"),
                )?;
            if let Some(existing) = existing {
                if let Some(tx) = records::postgres_fixed_snapshot(self.db_ref(), self.tx.as_ref())?
                {
                    let context = self.security_context.as_ref();
                    let locked = if self.exclusive {
                        tx.try_lock_visible_record(context, table, &existing.id)?
                    } else {
                        tx.lock_visible_record_cancellable(
                            context,
                            table,
                            &existing.id,
                            &self.cancellation,
                        )?
                    };
                    if !locked {
                        return Err(BicDbError::TransactionConflict(format!(
                            "cannot lock conflict tuple in {table}"
                        ))
                        .into());
                    }
                }
                match &on_conflict.action {
                    OnConflictAction::DoNothing => {}
                    OnConflictAction::DoUpdate(update) => {
                        let Some(schema) = schema else {
                            return Err(SqlError::Unsupported(
                                "ON CONFLICT DO UPDATE requires a table schema".to_string(),
                            ));
                        };
                        let row_schema = access_schema.unwrap_or(schema);
                        let mut old_row = row_from_record(
                            access_table,
                            &target_alias,
                            Some(row_schema),
                            &existing,
                        )?;
                        if preauthorized {
                            self.enforce_rls_conflict_check(access_table, row_schema, &existing)?;
                        }
                        // Check visibility before evaluating the user's action
                        // against a conflicting row hidden by the view.
                        for (view, selection) in view_visibility.iter().rev() {
                            if !self
                                .row_engine()
                                .eval_row_truth(&old_row, selection)?
                                .unwrap_or(false)
                            {
                                return Err(SqlError::data_exception(
                                    "55000",
                                    format!(
                                        "conflicting row is not visible through view \"{view}\""
                                    ),
                                    None,
                                ));
                            }
                        }
                        let mut excluded_row =
                            row_from_record("excluded", "excluded", Some(row_schema), &record)?;
                        if whole_rows.target {
                            insert_upsert_whole_row(&mut old_row, &target_alias, row_schema);
                        }
                        if whole_rows.excluded {
                            insert_upsert_whole_row(&mut excluded_row, "excluded", row_schema);
                        }
                        let update_row = merge_rows(&old_row, &excluded_row);
                        if let Some(selection) = &update.selection {
                            if !self
                                .row_engine()
                                .eval_row_truth(&update_row, selection)?
                                .unwrap_or(false)
                            {
                                continue;
                            }
                        }
                        if !preauthorized {
                            self.enforce_rls_conflict_check(access_table, row_schema, &existing)?;
                        }

                        let mut updated = existing.clone();
                        let mut assigned_columns = Vec::with_capacity(update_assignments.len());
                        for index in 0..update_assignments.len() {
                            let assignment = match assignments.as_ref() {
                                Some(ordered) => ordered[index],
                                None => &update_assignments[index],
                            };
                            let names =
                                super::row_assignments::assignment_columns(&assignment.target);
                            let mut source_values =
                                if matches!(assignment.target, AssignmentTarget::Tuple(_)) {
                                    let Expr::Subquery(query) =
                                        unwrap_nested_expr(&assignment.value)
                                    else {
                                        unreachable!(
                                            "row constructors were expanded before execution"
                                        );
                                    };
                                    let result = self
                                        .row_engine()
                                        .execute_correlated_query(&update_row, query)?;
                                    Some(
                                        conflict_assignment_query_values(result, names.len())?
                                            .into_iter(),
                                    )
                                } else {
                                    None
                                };
                            for column_name in names {
                                let column = relation_name(column_name)?;
                                ensure_schema_column(table, schema, &column)?;
                                if schema
                                    .column(&column)
                                    .is_some_and(|column| column.generated_expr.is_some())
                                {
                                    if expr_is_default(&assignment.value) {
                                        continue;
                                    }
                                    return Err(SqlError::generated_always_violation(format!(
                                        "column \"{column}\" can only be updated to DEFAULT"
                                    )));
                                }
                                assigned_columns.push(column.clone());
                                let value = if let Some(values) = source_values.as_mut() {
                                    values.next().expect("subquery row width was validated")
                                } else if expr_is_default(&assignment.value) {
                                    self.default_value_for_column(
                                        access_schema.or(Some(schema)),
                                        &column,
                                    )?
                                    .unwrap_or(SqlValue::Null)
                                } else {
                                    let value = self
                                        .row_engine()
                                        .eval_row_value(&update_row, &assignment.value)?;
                                    if schema
                                        .column(&column)
                                        .is_some_and(|column| column.pg_type == "oid")
                                    {
                                        explicit_oid_cast(
                                            value.clone(),
                                            &assignment.value,
                                            Some(schema),
                                        )
                                        .transpose()?
                                        .unwrap_or(value)
                                    } else {
                                        value
                                    }
                                };
                                let value = resolve_oid_alias_column_value(
                                    self.db_ref(),
                                    schema,
                                    &column,
                                    value,
                                )?;
                                if let Some(parent) = partition_parent {
                                    set_partition_update_column(
                                        &mut updated,
                                        Some(parent),
                                        &column,
                                        value,
                                    )?;
                                } else {
                                    set_record_column(&mut updated, Some(schema), &column, value)?;
                                }
                            }
                        }
                        // ON CONFLICT DO UPDATE takes the update path, so
                        // BEFORE/AFTER UPDATE row triggers apply — the same
                        // guards a plain UPDATE of the row would run.
                        let Some(mut updated) = self
                            .apply_before_update_row_triggers_with_identity(
                                table,
                                Some(schema),
                                &existing,
                                updated,
                                partition_parent,
                                Some(&assigned_columns),
                            )?
                        else {
                            continue;
                        };
                        self.materialize_generated_columns(
                            table,
                            schema,
                            std::slice::from_mut(&mut updated),
                        )?;
                        if let Some(parent) = partition_parent {
                            self.refresh_partition_update_identity(parent, &mut updated)?;
                        }
                        // The updated row: UPDATE WITH CHECK and SELECT USING,
                        // before its constraints (PostgreSQL's order).
                        self.enforce_rls_write_checks(
                            access_table,
                            access_schema.or(Some(schema)),
                            PolicyAction::Update,
                            true,
                            std::slice::from_ref(&updated),
                        )?;
                        if partition_parent.is_some() {
                            if let Err(error) =
                                partition::validate_record(self.db_ref(), schema, &updated)
                            {
                                if error.sqlstate() == "23514" {
                                    return Err(SqlError::Unsupported("ON CONFLICT DO UPDATE cannot move a conflicting row to another partition".into()));
                                }
                                return Err(error);
                            }
                        }
                        if !affected_identities.insert((table.to_string(), existing.id.clone())) {
                            return Err(SqlError::data_exception(
                                "21000",
                                "ON CONFLICT DO UPDATE command cannot affect row a second time",
                                None,
                            ));
                        }
                        let move_schema = partition_parent
                            .or_else(|| schema.has_generated_primary_key().then_some(schema));
                        if move_schema.is_none() || updated.id == existing.id {
                            validate_records_for_write(
                                self.db_ref(),
                                self.read_tx(),
                                table,
                                schema,
                                std::slice::from_ref(&updated),
                                true,
                                Some(&self.sql_engine()),
                            )?;
                        }
                        if let Some(parent) = move_schema.filter(|_| updated.id != existing.id) {
                            self.update_partition_records(
                                parent,
                                &[(existing.clone(), updated.clone())],
                                &[Some(table.to_string())],
                                &[conflict_snapshot],
                                &assigned_columns,
                            )?;
                        } else if let Some(reservation) = conflict_reservation {
                            self.insert_reserved_session_record(
                                table,
                                reservation,
                                updated.clone(),
                                &assigned_columns,
                            )?;
                        } else {
                            self.insert_session_records_with_statement_snapshots(
                                table,
                                std::iter::once((updated.clone(), conflict_snapshot)),
                            )?;
                        }
                        self.apply_foreign_key_parent_update(table, schema, &existing, &updated)?;
                        if partition_parent.is_some() {
                            partition_after_events.push((
                                schema.clone(),
                                Some(existing.clone()),
                                updated.clone(),
                            ));
                        } else {
                            self.fire_after_row_triggers(
                                table,
                                Some(schema),
                                "update",
                                std::iter::once((Some(&existing), Some(&updated))),
                            )?;
                        }
                        affected_identities.insert((table.to_string(), updated.id.clone()));
                        affected_records.push(updated);
                    }
                }
                continue;
            }

            if let Some(schema) = schema {
                validate_records_for_write(
                    self.db_ref(),
                    self.tx.as_ref(),
                    table,
                    schema,
                    std::slice::from_ref(&record),
                    false,
                    Some(&self.sql_engine()),
                )
                .map_err(|error| {
                    self.arbiter_race_as_conflict(table, Some(schema), inference, error)
                })?;
            }
            let inserted = match conflict_reservation {
                Some(reservation) => {
                    self.insert_reserved_session_record(table, reservation, record.clone(), &[])
                }
                None => self.insert_session_new_records(table, schema, vec![record.clone()]),
            };
            if let Err(error) = inserted {
                return Err(self.arbiter_race_as_conflict(table, schema, inference, error));
            }
            affected_identities.insert((table.to_string(), record.id.clone()));
            if let Some(target) = destination {
                partition_after_events.push((target, None, record.clone()));
            } else {
                inserted_records.push(record.clone());
            }
            affected_records.push(record);
        }

        for (target, before, record) in partition_after_events {
            if let Some(before) = before {
                self.fire_after_row_triggers(
                    &target.name,
                    Some(&target),
                    "update",
                    std::iter::once((Some(&before), Some(&record))),
                )?;
            } else {
                self.fire_after_insert_triggers(
                    &target.name,
                    Some(&target),
                    std::slice::from_ref(&record),
                )?;
            }
        }
        self.fire_after_insert_triggers(table, schema, &inserted_records)?;
        self.insert_result_with_alias(
            table,
            returning_alias,
            schema,
            returning,
            &affected_records,
            affected_records.len(),
        )
    }

    /// Resolve every inferred arbiter in catalog order. When one of the
    /// read-committed probes reserves an absent proposed row, keep the
    /// reservation for INSERT while continuing to look for a conflict.
    fn conflict_record_for_upsert(
        &mut self,
        table: &str,
        schema: Option<&TableSchema>,
        record: &Record,
        inference: &ConflictIndexInference,
    ) -> Result<ConflictRow> {
        let Some(schema) = schema else {
            return Ok((None, 0, None));
        };
        let arbiters = self.memoized_unique_arbiters(table, schema, inference);
        if arbiters.is_empty() {
            return Ok((
                self.scan_conflict_record_by_columns(table, schema, record, &inference.columns)?,
                0,
                None,
            ));
        }

        let mut absence = (None, 0, None);
        for arbiter in arbiters.iter() {
            if let Some(found) =
                self.read_committed_arbiter_conflict(table, schema, record, arbiter)?
            {
                if found.0.is_some() {
                    return Ok(found);
                }
                if absence.2.is_none() {
                    absence = found;
                }
            } else if let Some(existing) =
                self.find_conflict_record(table, schema, record, arbiter)?
            {
                return Ok((Some(existing), 0, None));
            }
        }
        Ok(absence)
    }

    /// Recheck only the arbiter row; other relations retain the statement's
    /// original snapshot. Fixed-snapshot isolation keeps its existing conflict.
    fn read_committed_arbiter_conflict(
        &mut self,
        table: &str,
        schema: &TableSchema,
        record: &Record,
        arbiter: &UniqueConflictArbiter,
    ) -> Result<Option<ConflictRow>> {
        if !self
            .tx
            .as_ref()
            .is_some_and(|tx| tx.isolation() == bicdb_core::TransactionIsolation::ReadCommitted)
        {
            return Ok(None);
        }
        if unique_key_values(record, schema, &arbiter.key)
            .iter()
            .any(|value| matches!(value, SqlValue::Json(_)))
        {
            return self.read_committed_json_arbiter_conflict(table, schema, record, arbiter);
        }
        if self.signed_mutation_grant(table).is_some() {
            return self.read_committed_signed_arbiter_conflict(table, schema, record, arbiter);
        }
        let columns = primary_key_columns_for_unique_arbiter(schema, arbiter);
        let Some(columns) = columns.filter(|_| !primary_key_requires_typed_identity(schema)) else {
            return self
                .read_committed_index_conflict(table, schema, record, arbiter)
                .map(|found| found.map(|(row, snapshot)| (row, snapshot, None)));
        };
        let key = record_column_values(record, schema, &columns);
        let id = record_id_from_column_values(table, schema, &columns, &key)?;
        let exclusive = self.exclusive;
        let tx = self.tx.as_mut().expect("checked transaction");
        let refreshed = if exclusive {
            tx.read_committed_update_record_nowait(table, &id)?
        } else {
            tx.read_committed_update_record(table, &id)?
        };
        let Some((latest, snapshot)) = refreshed else {
            return Ok(None);
        };
        // Apply the same native read policy as ordinary conflict lookup. The
        // row reservation pins this current committed version while SQL RLS,
        // trigger and constraint checks decide the update path below.
        let latest = if latest.is_some() {
            match self.security_context.as_ref() {
                Some(context) => self.db_ref().get_with_context(context, table, &id)?,
                None => self.db_ref().get(table, &id)?,
            }
            .map(|record| record.as_ref().clone())
        } else {
            None
        };
        Ok(Some((latest, snapshot, None)))
    }

    fn read_committed_json_arbiter_conflict(
        &mut self,
        table: &str,
        schema: &TableSchema,
        record: &Record,
        arbiter: &records::UniqueConflictArbiter,
    ) -> Result<
        Option<(
            Option<Record>,
            u64,
            Option<bicdb_core::ReadCommittedRowReservation>,
        )>,
    > {
        let Some(key) = records::canonical_unique_reservation_key(schema, arbiter, record)? else {
            return Ok(None);
        };
        let scope = records::unique_arbiter_reservation_scope(table, arbiter)?;
        let cancellation = self.blocking_row_wait_token();
        let tx = self.tx.as_ref().expect("RC transaction");
        match &cancellation {
            Some(token) => tx.reserve_integrity_key_cancellable(&scope, &key, token)?,
            None => tx.reserve_integrity_key(&scope, &key)?,
        }
        let values = unique_key_values(record, schema, &arbiter.key);
        let signed = self.signed_mutation_grant(table).is_some();
        let mut visited = std::collections::HashSet::new();
        if let Some(index) = &arbiter.index_name {
            let tx = self.tx.as_ref().expect("RC transaction");
            match &cancellation {
                Some(token) => tx.reserve_unique_index_record_cancellable(index, record, token)?,
                None => tx.reserve_unique_index_record(index, record)?,
            }
            // The physical key often already has the canonical representation;
            // try it before the existing JSON semantic scan fallback.
            let index_values = unique_key_index_values(schema, &arbiter.key, &values)?;
            for id in self.db_ref().lookup_index_exact(index, &index_values)? {
                visited.insert(id.clone());
                let found = if signed {
                    self.read_committed_signed_matching_row(
                        table,
                        schema,
                        arbiter,
                        &values,
                        &id,
                        cancellation.as_ref(),
                    )?
                } else {
                    self.read_committed_matching_arbiter_row(table, schema, arbiter, &values, &id)?
                        .map(|(row, snapshot)| (row, snapshot, None))
                };
                if found.is_some() {
                    return Ok(found);
                }
            }
        }
        // SQL JSON uniqueness already reserves this exact canonical scope
        // before checking current committed state. Reuse that contract rather
        // than refreshing unrelated relations or trusting JSON spelling/order.
        for candidate in records::current_integrity_records(self.db_ref(), self.tx.as_ref(), table)?
        {
            self.cancellation.check()?;
            if visited.contains(&candidate.id)
                || !arbiter.applies_to(&candidate)?
                || !records::unique_key_values_not_distinct(
                    schema,
                    &arbiter.key,
                    &unique_key_values(&candidate, schema, &arbiter.key),
                    &values,
                )?
            {
                continue;
            }
            let found = if signed {
                self.read_committed_signed_matching_row(
                    table,
                    schema,
                    arbiter,
                    &values,
                    &candidate.id,
                    cancellation.as_ref(),
                )?
            } else {
                self.read_committed_matching_arbiter_row(
                    table,
                    schema,
                    arbiter,
                    &values,
                    &candidate.id,
                )?
                .map(|(row, snapshot)| (row, snapshot, None))
            };
            if found.is_some() {
                return Ok(found);
            }
        }
        let exclusive = self.exclusive;
        let tx = self.tx.as_mut().expect("RC transaction");
        if signed {
            let token =
                tx.reserve_authorized_read_committed_row(table, &record.id, cancellation.as_ref())?;
            Ok(Some((None, 0, Some(token))))
        } else {
            let latest = if exclusive {
                tx.read_committed_update_record_nowait(table, &record.id)?
            } else {
                tx.read_committed_update_record(table, &record.id)?
            };
            Ok(Some((
                None,
                latest.map_or(0, |(_, snapshot)| snapshot),
                None,
            )))
        }
    }

    fn read_committed_signed_arbiter_conflict(
        &mut self,
        table: &str,
        schema: &TableSchema,
        record: &Record,
        arbiter: &records::UniqueConflictArbiter,
    ) -> Result<
        Option<(
            Option<Record>,
            u64,
            Option<bicdb_core::ReadCommittedRowReservation>,
        )>,
    > {
        let cancellation = self.blocking_row_wait_token();
        let columns = primary_key_columns_for_unique_arbiter(schema, arbiter);
        if let Some(columns) = columns.filter(|_| !primary_key_requires_typed_identity(schema)) {
            let values = record_column_values(record, schema, &columns);
            let id = record_id_from_column_values(table, schema, &columns, &values)?;
            let tx = self.tx.as_mut().expect("RC transaction");
            let token =
                tx.reserve_authorized_read_committed_row(table, &id, cancellation.as_ref())?;
            let row = tx
                .read_authorized_reserved_row(&token)?
                .map(|record| record.as_ref().clone());
            return Ok(Some((row, 0, Some(token))));
        }
        let Some(index) = arbiter.index_name.as_deref() else {
            return Ok(None);
        };
        let values = unique_key_values(record, schema, &arbiter.key);
        if arbiter.skips_null_key(&values)
            || !arbiter.applies_to(record)?
            || values
                .iter()
                .any(|value| matches!(value, SqlValue::Json(_)))
        {
            return Ok(None);
        }
        let tx = self.tx.as_ref().expect("RC transaction");
        match &cancellation {
            Some(token) => tx.reserve_unique_index_record_cancellable(index, record, token)?,
            None => tx.reserve_unique_index_record(index, record)?,
        }
        let index_values = unique_key_index_values(schema, &arbiter.key, &values)?;
        let mut candidates = self.db_ref().lookup_index_exact(index, &index_values)?;
        candidates.sort_unstable();
        candidates.dedup();
        let mut visited = std::collections::HashSet::new();
        for id in candidates {
            visited.insert(id.clone());
            if let Some(found) = self.read_committed_signed_matching_row(
                table,
                schema,
                arbiter,
                &values,
                &id,
                cancellation.as_ref(),
            )? {
                return Ok(Some(found));
            }
        }
        for id in self
            .tx
            .as_ref()
            .expect("RC transaction")
            .pending_record_ids_for_collection(table)
        {
            if !visited.contains(&id) {
                if let Some(found) = self.read_committed_signed_matching_row(
                    table,
                    schema,
                    arbiter,
                    &values,
                    &id,
                    cancellation.as_ref(),
                )? {
                    return Ok(Some(found));
                }
            }
        }
        let tx = self.tx.as_mut().expect("RC transaction");
        let token =
            tx.reserve_authorized_read_committed_row(table, &record.id, cancellation.as_ref())?;
        Ok(Some((None, 0, Some(token))))
    }

    fn read_committed_signed_matching_row(
        &mut self,
        table: &str,
        schema: &TableSchema,
        arbiter: &records::UniqueConflictArbiter,
        values: &[SqlValue],
        id: &str,
        cancellation: Option<&bicdb_core::CancellationToken>,
    ) -> Result<
        Option<(
            Option<Record>,
            u64,
            Option<bicdb_core::ReadCommittedRowReservation>,
        )>,
    > {
        self.cancellation.check()?;
        let tx = self.tx.as_mut().expect("RC transaction");
        let token = tx.reserve_authorized_read_committed_row(table, id, cancellation)?;
        let row = tx.read_authorized_reserved_row(&token)?;
        let Some(row) = row else { return Ok(None) };
        if arbiter.applies_to(&row)?
            && records::unique_key_values_not_distinct(
                schema,
                &arbiter.key,
                &unique_key_values(&row, schema, &arbiter.key),
                values,
            )?
        {
            Ok(Some((Some(row.as_ref().clone()), 0, Some(token))))
        } else {
            Ok(None)
        }
    }

    fn read_committed_index_conflict(
        &mut self,
        table: &str,
        schema: &TableSchema,
        record: &Record,
        arbiter: &records::UniqueConflictArbiter,
    ) -> Result<Option<(Option<Record>, u64)>> {
        let Some(index) = arbiter.index_name.as_deref() else {
            return Ok(None);
        };
        let values = unique_key_values(record, schema, &arbiter.key);
        if arbiter.skips_null_key(&values) || !arbiter.applies_to(record)? {
            return Ok(None);
        }
        // JSON SQL canonical equality has a separate semantic reservation;
        // retain its existing retry contract until that key bridge is proven.
        if values
            .iter()
            .any(|value| matches!(value, SqlValue::Json(_)))
        {
            return Ok(None);
        }
        let tx = self.tx.as_ref().expect("checked RC transaction");
        if self.exclusive {
            tx.reserve_unique_index_record(index, record)?;
        } else {
            tx.reserve_unique_index_record_cancellable(index, record, &self.cancellation)?;
        }
        // Native and SQL writers announce the same physical key before
        // buffering. Once acquired, the committed index is current for this
        // arbiter; unrelated relations retain the original statement snapshot.
        let index_values = unique_key_index_values(schema, &arbiter.key, &values)?;
        let mut candidates = self.db_ref().lookup_index_exact(index, &index_values)?;
        candidates.sort_unstable();
        candidates.dedup();
        let committed: std::collections::HashSet<_> = candidates.iter().cloned().collect();
        for id in &candidates {
            if let Some(found) =
                self.read_committed_matching_arbiter_row(table, schema, arbiter, &values, id)?
            {
                return Ok(Some(found));
            }
        }
        for id in self
            .tx
            .as_ref()
            .expect("RC transaction")
            .pending_record_ids_for_collection(table)
        {
            if !committed.contains(&id) {
                if let Some(found) =
                    self.read_committed_matching_arbiter_row(table, schema, arbiter, &values, &id)?
                {
                    return Ok(Some(found));
                }
            }
        }
        // A deleted/moved candidate does not authorize overwriting its old
        // identity. Pin the proposed ID and retain its absence/version boundary.
        let exclusive = self.exclusive;
        let tx = self.tx.as_mut().expect("RC transaction");
        let latest = if exclusive {
            tx.read_committed_update_record_nowait(table, &record.id)?
        } else {
            tx.read_committed_update_record(table, &record.id)?
        };
        Ok(Some((None, latest.map_or(0, |(_, snapshot)| snapshot))))
    }

    fn read_committed_matching_arbiter_row(
        &mut self,
        table: &str,
        schema: &TableSchema,
        arbiter: &records::UniqueConflictArbiter,
        values: &[SqlValue],
        id: &str,
    ) -> Result<Option<(Option<Record>, u64)>> {
        self.cancellation.check()?;
        let exclusive = self.exclusive;
        let tx = self.tx.as_mut().expect("RC transaction");
        let refreshed = if exclusive {
            tx.read_committed_update_record_nowait(table, id)?
        } else {
            tx.read_committed_update_record(table, id)?
        };
        let (existing, snapshot) = match refreshed {
            Some((Some(_), snapshot)) => {
                let current = match self.security_context.as_ref() {
                    Some(context) => self.db_ref().get_with_context(context, table, id)?,
                    None => self.db_ref().get(table, id)?,
                };
                (current.map(|record| record.as_ref().clone()), snapshot)
            }
            Some((None, snapshot)) => (None, snapshot),
            None => (self.conflict_record_by_id(table, id)?, 0),
        };
        let Some(existing) = existing else {
            return Ok(None);
        };
        if arbiter.applies_to(&existing)?
            && records::unique_key_values_not_distinct(
                schema,
                &arbiter.key,
                &unique_key_values(&existing, schema, &arbiter.key),
                values,
            )?
        {
            Ok(Some((Some(existing), snapshot)))
        } else {
            Ok(None)
        }
    }

    /// An upsert that found no conflicting row under its snapshot can still
    /// meet one when it inserts: the index already holds a key that another
    /// transaction committed after the snapshot was taken. That is not a
    /// unique violation of this statement. Its conflict action applies once
    /// that row is visible, so report a serialization conflict instead. An
    /// autocommit statement is then re-run under a fresh snapshot. Inside a
    /// transaction the client receives 40001 and retries. A violation of any
    /// other unique index stays a 23505 unique violation.
    fn arbiter_race_as_conflict(
        &self,
        table: &str,
        schema: Option<&TableSchema>,
        inference: Option<&ConflictIndexInference>,
        error: SqlError,
    ) -> SqlError {
        let Some(schema) = schema else {
            return error;
        };
        let violated = match &error {
            SqlError::ConstraintViolation {
                sqlstate: "23505",
                constraint: Some(name),
                ..
            } => name.clone(),
            SqlError::BicDb(BicDbError::UniqueIndexConflict { index }) => index.clone(),
            _ => return error,
        };
        let matches_violation = |arbiter: &records::UniqueConflictArbiter| {
            arbiter.name == violated || arbiter.index_name.as_deref() == Some(violated.as_str())
        };
        let arbiter = match inference {
            Some(inference) => self
                .memoized_unique_arbiters(table, schema, inference)
                .iter()
                .find(|arbiter| matches_violation(arbiter))
                .cloned(),
            None => {
                // Untargeted DO NOTHING accepts any of this table's unique
                // arbiters. A fixed snapshot cannot silently ignore a tuple
                // that became committed after its earlier arbiter probe.
                if !matches!(
                    records::postgres_fixed_snapshot(self.db_ref(), self.tx.as_ref()),
                    Ok(Some(_))
                ) {
                    return error;
                }
                unique_arbiters_for_table(self.db_ref(), table, schema)
                    .iter()
                    .find(|arbiter| matches_violation(arbiter))
                    .cloned()
            }
        };
        let Some(arbiter) = arbiter else {
            return error;
        };
        SqlError::BicDb(BicDbError::TransactionConflict(format!(
            "{table}: another transaction inserted the conflict key `{}` after this \
             statement's snapshot",
            arbiter.name
        )))
    }

    fn execute_insert_on_conflict_do_nothing(
        &mut self,
        table: &str,
        schema: Option<&TableSchema>,
        records: Vec<Record>,
        target: ConflictDoNothingTarget<'_>,
        returning: Option<&[SelectItem]>,
        returning_alias: &str,
        select_required: bool,
    ) -> Result<SqlResult> {
        let filter = |session: &Self, rows: Vec<Record>| match target {
            ConflictDoNothingTarget::All => {
                session.non_conflicting_insert_records_all_unique(table, schema, rows)
            }
            ConflictDoNothingTarget::Columns(columns) => {
                session.non_conflicting_insert_records(table, schema, rows, columns)
            }
            ConflictDoNothingTarget::Exclusion(name) => session.non_conflicting_exclusion_records(
                table,
                schema.expect("an exclusion arbiter belongs to a table schema"),
                Some(name),
                rows,
            ),
        };
        self.enforce_rls_before_do_nothing(table, schema, &records, select_required, filter)?;
        let inserted_records = filter(self, records)?;
        let map_error = |session: &Self, error| match target {
            ConflictDoNothingTarget::All => {
                session.arbiter_race_as_conflict(table, schema, None, error)
            }
            ConflictDoNothingTarget::Columns(columns) => {
                session.arbiter_race_as_conflict(table, schema, Some(columns), error)
            }
            ConflictDoNothingTarget::Exclusion(_) => error,
        };
        if let Some(schema) = schema {
            validate_records_for_write(
                self.db_ref(),
                self.tx.as_ref(),
                table,
                schema,
                &inserted_records,
                false,
                Some(&self.sql_engine()),
            )
            .map_err(|error| map_error(self, error))?;
        }
        self.insert_session_new_records(table, schema, inserted_records.clone())
            .map_err(|error| map_error(self, error))?;
        self.fire_after_insert_triggers(table, schema, &inserted_records)?;
        self.insert_result_with_alias(
            table,
            returning_alias,
            schema,
            returning,
            &inserted_records,
            inserted_records.len(),
        )
    }

    /// PostgreSQL checks an ON CONFLICT arbiter immediately, which a
    /// DEFERRABLE unique constraint cannot promise. Without a conflict
    /// target every unique constraint of the table is an arbiter.
    fn reject_deferrable_conflict_arbiters(
        &self,
        table: &str,
        schema: &TableSchema,
        inference: Option<&ConflictIndexInference>,
    ) -> Result<()> {
        if !schema
            .constraints
            .iter()
            .any(|constraint| constraint.unique_deferral().is_some())
        {
            return Ok(());
        }
        let deferrable_arbiter = inference.is_none_or(|inference| {
            self.memoized_unique_arbiters(table, schema, inference)
                .iter()
                .any(|arbiter| arbiter.deferral.is_some())
        });
        if deferrable_arbiter {
            return Err(SqlError::object_not_in_prerequisite_state(
                "ON CONFLICT does not support deferrable unique constraints/exclusion constraints as arbiters",
            ));
        }
        Ok(())
    }

    /// `ON CONFLICT DO NOTHING`: every proposed row, conflicting or not,
    /// passes the INSERT checks before arbitration (PostgreSQL's order), so
    /// a conflict on a row the writer cannot see never turns a refused row
    /// into a silent no-op. Rows ahead of the first refused one report their
    /// own constraint errors first.
    fn enforce_rls_before_do_nothing(
        &self,
        table: &str,
        schema: Option<&TableSchema>,
        records: &[Record],
        select_required: bool,
        non_conflicting: impl Fn(&Self, Vec<Record>) -> Result<Vec<Record>>,
    ) -> Result<()> {
        let Some((index, error)) = self.first_rls_write_violation(
            table,
            schema,
            PolicyAction::Insert,
            select_required,
            records,
        )?
        else {
            return Ok(());
        };
        if let Some(schema) = schema {
            let earlier = non_conflicting(self, records[..index].to_vec())?;
            validate_records_for_write(
                self.db_ref(),
                self.tx.as_ref(),
                table,
                schema,
                &earlier,
                false,
                Some(&self.sql_engine()),
            )?;
        }
        Err(error)
    }

    fn non_conflicting_insert_records(
        &self,
        table: &str,
        schema: Option<&TableSchema>,
        records: Vec<Record>,
        inference: &ConflictIndexInference,
    ) -> Result<Vec<Record>> {
        let Some(schema) = schema else {
            return Ok(records);
        };
        let arbiters = self.memoized_unique_arbiters(table, schema, inference);
        match arbiters.as_slice() {
            [] => {
                let existing_records =
                    self.scan_session_records_for_action(table, PolicyAction::Update)?;
                sql_profile_full_scan();
                non_conflicting_records_from_scan(
                    schema,
                    &UniqueConflictArbiter {
                        null_policy: UniqueNullPolicy::Distinct,
                        name: inference.columns.join("_"),
                        key: UniqueKey::Columns(inference.columns.clone()),
                        index_name: None,
                        predicate: None,
                        deferral: None,
                    },
                    records,
                    &existing_records,
                    None,
                )
            }
            [arbiter] => non_conflicting_records(
                self.db_ref(),
                self.tx.as_ref(),
                table,
                schema,
                arbiter,
                records,
            ),
            arbiters => self.non_conflicting_inferred_records(table, schema, arbiters, records),
        }
    }

    /// An input row can occupy keys in several arbiters. Enter a row's keys
    /// into the batch only when all arbiters accept that row.
    fn non_conflicting_inferred_records(
        &self,
        table: &str,
        schema: &TableSchema,
        arbiters: &[UniqueConflictArbiter],
        records: Vec<Record>,
    ) -> Result<Vec<Record>> {
        let mut seen: Vec<BTreeSet<Vec<String>>> = vec![BTreeSet::new(); arbiters.len()];
        let mut kept = Vec::with_capacity(records.len());
        'records: for record in records {
            self.cancellation.check()?;
            let mut keys = Vec::new();
            for (index, arbiter) in arbiters.iter().enumerate() {
                let values = unique_key_values(&record, schema, &arbiter.key);
                if arbiter.skips_null_key(&values) || !arbiter.applies_to(&record)? {
                    continue;
                }
                let key = typed_unique_key_label(schema, &arbiter.key, &values)?;
                if seen[index].contains(&key)
                    || non_conflicting_records(
                        self.db_ref(),
                        self.tx.as_ref(),
                        table,
                        schema,
                        arbiter,
                        vec![record.clone()],
                    )?
                    .is_empty()
                {
                    continue 'records;
                }
                keys.push((index, key));
            }
            for (index, key) in keys {
                seen[index].insert(key);
            }
            kept.push(record);
        }
        Ok(kept)
    }

    pub(crate) fn non_conflicting_insert_records_all_unique(
        &self,
        table: &str,
        schema: Option<&TableSchema>,
        mut records: Vec<Record>,
    ) -> Result<Vec<Record>> {
        let Some(schema) = schema else {
            return Ok(records);
        };
        for arbiter in unique_arbiters_for_table(self.db_ref(), table, schema).iter() {
            records = non_conflicting_records(
                self.db_ref(),
                self.tx.as_ref(),
                table,
                schema,
                &arbiter,
                records,
            )?;
            if records.is_empty() {
                break;
            }
        }
        // ON CONFLICT DO NOTHING without a target arbitrates exclusion constraints (and
        // temporal keys) too.
        self.non_conflicting_exclusion_records(table, schema, None, records)
    }

    /// `records` without those that conflict, under the exclusion constraints of `schema`
    /// (only `only`, when given), with a current row or an earlier kept one.
    pub(crate) fn non_conflicting_exclusion_records(
        &self,
        table: &str,
        schema: &TableSchema,
        only: Option<&str>,
        records: Vec<Record>,
    ) -> Result<Vec<Record>> {
        let constraints = schema
            .constraints
            .iter()
            .filter_map(|constraint| match constraint {
                ConstraintSchema::Exclusion {
                    name,
                    equal_columns,
                    range,
                    predicate,
                    ..
                } if only.is_none_or(|only| name == only) => {
                    Some((name, equal_columns, range, predicate))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        if constraints.is_empty() || records.is_empty() {
            return Ok(records);
        }
        let mut compiled = Vec::with_capacity(constraints.len());
        for (name, equal_columns, range, predicate) in constraints {
            reserve_exclusion_keys(
                self.tx.as_ref(),
                table,
                schema,
                name,
                equal_columns,
                &records,
            )?;
            compiled.push((
                equal_columns,
                range,
                crate::records::exclusion_predicate_expr(predicate)?,
            ));
        }
        let existing = current_integrity_records(self.db_ref(), self.tx.as_ref(), table)?;
        let fixed_snapshot = records::postgres_fixed_snapshot(self.db_ref(), self.tx.as_ref())?;
        let mut kept: Vec<Record> = Vec::with_capacity(records.len());
        'records: for record in records {
            for (equal_columns, range, predicate) in &compiled {
                let candidates = existing
                    .iter()
                    .map(|other| (other, fixed_snapshot))
                    .chain(kept.iter().map(|other| (other, None)));
                for (other, snapshot) in candidates {
                    if crate::records::exclusion_record_pair_conflicts(
                        schema,
                        equal_columns,
                        range,
                        predicate.as_ref(),
                        &record,
                        other,
                    )? {
                        if let Some(tx) = snapshot {
                            tx.require_conflict_tuple_in_snapshot(table, &other.id)?;
                        }
                        continue 'records;
                    }
                }
            }
            kept.push(record);
        }
        Ok(kept)
    }

    fn find_conflict_record(
        &self,
        table: &str,
        schema: &TableSchema,
        record: &Record,
        arbiter: &UniqueConflictArbiter,
    ) -> Result<Option<Record>> {
        let key_values = unique_key_values(record, schema, &arbiter.key);
        if arbiter.skips_null_key(&key_values) || !arbiter.applies_to(record)? {
            return Ok(None);
        }
        let matches_arbiter = |existing: &Record| -> Result<bool> {
            Ok(arbiter.applies_to(existing)?
                && records::unique_key_values_not_distinct(
                    schema,
                    &arbiter.key,
                    &unique_key_values(existing, schema, &arbiter.key),
                    &key_values,
                )?)
        };
        let fixed = records::postgres_fixed_snapshot(self.db_ref(), self.tx.as_ref())?;
        let mut typed_primary_key = false;
        if let Some(columns) = primary_key_columns_for_unique_arbiter(schema, arbiter) {
            typed_primary_key = primary_key_requires_typed_identity(schema);
            if !typed_primary_key {
                sql_profile_index_lookup();
                // Conflict targets may list a composite constraint in a
                // different order. Row identity uses authoritative PK order.
                let primary_values = record_column_values(record, schema, &columns);
                let record_id =
                    record_id_from_column_values(table, schema, &columns, &primary_values)?;
                if let Some(tx) = fixed {
                    if tx
                        .overlay_pending_write(
                            table,
                            &record_id,
                            self.db_ref().get_unchecked(table, &record_id)?,
                        )
                        .is_none()
                    {
                        return Ok(None);
                    }
                    tx.require_conflict_tuple_in_snapshot(table, &record_id)?;
                }
                return self.conflict_record_by_id(table, &record_id);
            }
        }

        let contains_json = key_values
            .iter()
            .any(|value| matches!(value, SqlValue::Json(_)));
        if let Some(tx) =
            fixed.filter(|_| typed_primary_key || contains_json || arbiter.index_name.is_none())
        {
            let key_label = typed_unique_key_label(schema, &arbiter.key, &key_values)?;
            let live = current_integrity_records(self.db_ref(), Some(tx), table)?;
            for candidate in arbiter.covered(&live)? {
                let values = unique_key_values(candidate, schema, &arbiter.key);
                if !arbiter.skips_null_key(&values)
                    && typed_unique_key_label(schema, &arbiter.key, &values)? == key_label
                {
                    tx.require_conflict_tuple_in_snapshot(table, &candidate.id)?;
                    return self.conflict_record_by_id(table, &candidate.id);
                }
            }
            return Ok(None);
        }
        if let Some(index_name) = arbiter.index_name.as_ref().filter(|_| !contains_json) {
            sql_profile_index_lookup();
            let index_values = unique_key_index_values(schema, &arbiter.key, &key_values)?;
            let mut candidate_ids = self
                .db_ref()
                .lookup_index_exact(index_name, &index_values)
                .map_err(SqlError::from)?;

            // Executable indexes contain committed state, so try those
            // candidates FIRST and re-verify each through the transaction
            // view (which applies pending writes, so a row this
            // transaction deleted or re-keyed correctly fails to match).
            //
            // Only when no committed candidate matches do we consult the
            // transaction's pending delta, which covers the remaining
            // cases: this transaction inserted a matching key, or changed
            // some row's key INTO this one. Read-your-writes is preserved.
            //
            // Merging the delta unconditionally (the previous shape) cost
            // a linear scan of the transaction's whole write set plus a
            // full Record clone — payload JSON included — per candidate,
            // per input row. In a multi-row upsert every processed row
            // appends a write, so a batch degraded to O(batch^2) clones,
            // and a long-lived transaction made it O(batch x rows): the
            // conflict-heavy bulk upsert that stalled past its 30s write
            // timeout on a large collection.
            candidate_ids.sort();
            candidate_ids.dedup();
            for candidate_id in &candidate_ids {
                self.cancellation.check()?;
                if let Some(existing) = self.conflict_record_by_id(table, candidate_id)? {
                    if matches_arbiter(&existing)? {
                        return Ok(Some(existing));
                    }
                }
            }

            if let Some(tx) = self.tx.as_ref() {
                let committed: std::collections::HashSet<&String> = candidate_ids.iter().collect();
                for candidate_id in tx.pending_record_ids_for_collection(table) {
                    if committed.contains(&candidate_id) {
                        continue;
                    }
                    self.cancellation.check()?;
                    if let Some(existing) = self.conflict_record_by_id(table, &candidate_id)? {
                        if matches_arbiter(&existing)? {
                            return Ok(Some(existing));
                        }
                    }
                }
            }
            return Ok(None);
        }

        self.scan_conflict_record_matching(table, matches_arbiter)
    }

    fn scan_conflict_record_by_columns(
        &self,
        table: &str,
        schema: &TableSchema,
        record: &Record,
        columns: &[String],
    ) -> Result<Option<Record>> {
        let key = record_column_values(record, schema, columns);
        if unique_key_has_null(&key) {
            return Ok(None);
        }
        self.scan_conflict_record_matching(table, |existing| {
            Ok(record_column_values(existing, schema, columns) == key)
        })
    }

    fn scan_conflict_record_matching(
        &self,
        table: &str,
        matches: impl Fn(&Record) -> Result<bool>,
    ) -> Result<Option<Record>> {
        // Conflict detection is index-level and independent of RLS, like
        // PostgreSQL: a policy-hidden conflicting row must surface here so
        // DO UPDATE can raise the USING-expression violation instead of a
        // duplicate-key error.
        let records = match self.security_context.as_ref() {
            Some(ctx) => match self.tx.as_ref() {
                Some(tx) => tx
                    .scan_collection_with_context(ctx, table)
                    .map_err(SqlError::from),
                None => self
                    .db_ref()
                    .scan_collection_with_context(ctx, table)
                    .map_err(SqlError::from),
            },
            None => match self.tx.as_ref() {
                Some(tx) => tx.scan_collection(table).map_err(SqlError::from),
                None => self.db_ref().scan_collection(table).map_err(SqlError::from),
            },
        }?;
        for existing in records {
            if matches(&existing)? {
                return Ok(Some(existing));
            }
        }
        Ok(None)
    }

    /// Resolve the same target once for early validation and all input rows.
    fn memoized_unique_arbiters(
        &self,
        table: &str,
        schema: &TableSchema,
        inference: &ConflictIndexInference,
    ) -> Arc<Vec<UniqueConflictArbiter>> {
        if let Some((memo_table, memo_inference, arbiters)) =
            self.conflict_arbiter_memo.borrow().as_ref()
        {
            if memo_table == table && memo_inference == inference {
                return Arc::clone(arbiters);
            }
        }
        let arbiters = Arc::new(unique_arbiters_for_inference(
            self.db_ref(),
            table,
            schema,
            inference,
        ));
        *self.conflict_arbiter_memo.borrow_mut() =
            Some((table.to_string(), inference.clone(), Arc::clone(&arbiters)));
        arbiters
    }

    pub(crate) fn conflict_record_by_id(
        &self,
        table: &str,
        record_id: &str,
    ) -> Result<Option<Record>> {
        let existing = match self.security_context.as_ref() {
            Some(ctx) => match self.tx.as_ref() {
                Some(tx) => tx
                    .get_with_context(ctx, table, record_id)
                    .map_err(SqlError::from),
                None => self
                    .db_ref()
                    .get_with_context(ctx, table, record_id)
                    .map_err(SqlError::from),
            },
            None => match self.tx.as_ref() {
                Some(tx) => tx.get(table, record_id).map_err(SqlError::from),
                None => self.db_ref().get(table, record_id).map_err(SqlError::from),
            },
        }?;
        Ok(existing.map(|record| record.as_ref().clone()))
    }

    pub(crate) fn insert_result(
        &self,
        table: &str,
        schema: Option<&TableSchema>,
        returning: Option<&[SelectItem]>,
        records: &[Record],
        count: usize,
    ) -> Result<SqlResult> {
        self.insert_result_with_alias(table, table, schema, returning, records, count)
    }

    fn insert_result_with_alias(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        returning: Option<&[SelectItem]>,
        records: &[Record],
        count: usize,
    ) -> Result<SqlResult> {
        if let Some(returning) = returning {
            return self
                .project_returning_records_with_alias(table, alias, schema, returning, records);
        }
        Ok(SqlResult::command(format!("INSERT 0 {count}")))
    }

    pub(crate) fn project_returning_records(
        &self,
        table: &str,
        schema: Option<&TableSchema>,
        returning: &[SelectItem],
        records: &[Record],
    ) -> Result<SqlResult> {
        self.project_returning_records_with_alias(table, table, schema, returning, records)
    }

    pub(crate) fn project_returning_records_with_alias(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        returning: &[SelectItem],
        records: &[Record],
    ) -> Result<SqlResult> {
        if let Some(result) =
            self.project_direct_returning_records(table, alias, schema, returning, records)?
        {
            return Ok(result);
        }
        let wants_tableoid = returning_mentions_tableoid(returning);
        let rows = records
            .iter()
            .map(|record| {
                let mut row = row_from_record(table, alias, schema, record)?;
                if wants_tableoid {
                    if let Some(schema) = schema {
                        // The relation holding the row: for a partitioned
                        // target, the leaf it was routed to.
                        let holder = if schema.partitioning.is_some() {
                            partition::route_record(self.db_ref(), schema, record)?
                        } else {
                            schema.clone()
                        };
                        insert_row_value(
                            &mut row,
                            table,
                            alias,
                            "tableoid",
                            SqlValue::Int(table_relation_oid(&holder)),
                        );
                    }
                }
                Ok(row)
            })
            .collect::<Result<Vec<_>>>()?;
        let wildcard_columns = FieldRef::wildcard(schema)
            .into_iter()
            .map(|field| field.name())
            .collect::<Vec<_>>();
        let result =
            self.row_engine()
                .project_sql_row_select(returning, &rows, &wildcard_columns)?;
        Ok(result
            .with_column_types(returning_projection_column_types(returning, schema))
            .with_column_metadata(returning_projection_column_metadata(
                self.db_ref(),
                table,
                returning,
                schema,
            )))
    }

    pub(crate) fn dml_returning_wildcard_columns(
        &self,
        projection: &[SelectItem],
        target_alias: &str,
        target_columns: &[String],
        sources: &[TableWithJoins],
        source_columns: &[String],
        ctes: &BTreeMap<String, CteResult>,
    ) -> Result<Vec<String>> {
        if !projection
            .iter()
            .any(|item| matches!(item, SelectItem::Wildcard(_)))
            || oracle::is_oracle_database(self.db_ref())?
        {
            return Ok(target_columns.to_vec());
        }
        let mut columns = target_columns
            .iter()
            .filter(|column| {
                column
                    .rsplit_once('.')
                    .is_some_and(|(relation, _)| relation == target_alias)
            })
            .cloned()
            .collect::<Vec<_>>();
        columns.extend(
            self.sql_engine_with_ctes(ctes.clone())
                .logical_wildcard_columns(sources, source_columns)?
                .into_iter()
                .filter(|column| !is_postgres_system_column(column)),
        );
        Ok(columns)
    }

    pub(crate) fn type_joined_dml_returning(
        &self,
        result: SqlResult,
        projection: &[SelectItem],
        target: &TableWithJoins,
        sources: &[TableWithJoins],
        ctes: &BTreeMap<String, CteResult>,
    ) -> SqlResult {
        let mut from = Vec::with_capacity(sources.len() + 1);
        from.push(target.clone());
        from.extend_from_slice(sources);
        let engine = self.sql_engine_with_ctes(ctes.clone());
        match engine.describe_relation_projection(&from, projection, false) {
            Some(columns) if columns.len() == result.columns.len() => result.with_column_types(
                columns
                    .into_iter()
                    .map(|(_, value_type)| value_type)
                    .collect(),
            ),
            _ => result,
        }
    }

    pub(crate) fn project_joined_dml_returning(
        &self,
        table: &str,
        schema: Option<&TableSchema>,
        returning: &[SelectItem],
        rows: &[SlotRow],
        row_columns: &[String],
        target_columns: &[String],
    ) -> Result<SqlResult> {
        Ok(self
            .row_engine()
            .project_slot_row_select_with_wildcard(returning, rows, row_columns, target_columns)?
            .with_column_types(returning_projection_column_types(returning, schema))
            .with_column_metadata(returning_projection_column_metadata(
                self.db_ref(),
                table,
                returning,
                schema,
            )))
    }

    pub(crate) fn project_direct_returning_records(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        returning: &[SelectItem],
        records: &[Record],
    ) -> Result<Option<SqlResult>> {
        let Some(schema) = schema else {
            return Ok(None);
        };
        let mut columns = Vec::with_capacity(returning.len());
        let mut expressions = Vec::with_capacity(returning.len());
        for item in returning {
            let (expr, alias_name) = match item {
                SelectItem::UnnamedExpr(expr) => (expr, None),
                SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias.value.clone())),
                _ => return Ok(None),
            };
            columns.push(alias_name.unwrap_or_else(|| row_expr_column_name(expr)));
            expressions.push(expr);
        }

        let mut rows = Vec::with_capacity(records.len());
        for (idx, record) in records.iter().enumerate() {
            if idx % 1024 == 0 {
                self.cancellation.check()?;
            }
            let mut row = Vec::with_capacity(expressions.len());
            for expr in &expressions {
                let value = match self.eval_target_record_expr(table, alias, schema, record, expr) {
                    Ok(Some(value)) => value,
                    Ok(None) | Err(SqlError::Unsupported(_)) => return Ok(None),
                    Err(error) => return Err(error),
                };
                row.push(value);
            }
            rows.push(row);
        }
        let result = SqlResult::new(columns, rows);
        Ok(Some(
            with_projection_column_types(result, returning, Some(schema)).with_column_metadata(
                returning_projection_column_metadata(self.db_ref(), table, returning, Some(schema)),
            ),
        ))
    }

    pub(crate) fn eval_target_record_expr(
        &self,
        table: &str,
        alias: &str,
        schema: &TableSchema,
        record: &Record,
        expr: &Expr,
    ) -> Result<Option<SqlValue>> {
        let column_value = |name: &str| {
            if schema
                .column(name)
                .is_some_and(oracle::lob_storage::is_column)
            {
                oracle::lob_storage::read(record, table, name)
            } else {
                Ok(record_column_value(record, schema, name))
            }
        };
        match expr {
            Expr::Identifier(ident) => {
                if table_has_field(Some(schema), &ident.value) {
                    return Ok(Some(column_value(&ident.value)?));
                }
                // RETURNING tableoid names the relation that holds the row:
                // for a partitioned target, the leaf it was routed to.
                if ident.value.eq_ignore_ascii_case("tableoid")
                    && routine_var_from_ident(&self.routine_vars, ident).is_none()
                {
                    let holder = if schema.partitioning.is_some() {
                        partition::route_record(self.db_ref(), schema, record)?
                    } else {
                        schema.clone()
                    };
                    return Ok(Some(SqlValue::Int(table_relation_oid(&holder))));
                }
                Ok(Some(
                    routine_var_from_ident(&self.routine_vars, ident).unwrap_or(SqlValue::Null),
                ))
            }
            Expr::CompoundIdentifier(idents) => {
                let parts = idents
                    .iter()
                    .map(|ident| ident.value.clone())
                    .collect::<Vec<_>>();
                if let Some((field, _)) =
                    target_record_field_from_parts(table, alias, Some(schema), &parts)
                {
                    return Ok(Some(column_value(&field)?));
                }
                Ok(Some(
                    routine_var_from_parts(&self.routine_vars, &parts)?.unwrap_or(SqlValue::Null),
                ))
            }
            Expr::Value(value) => Ok(Some(
                routine_var_from_value(&self.routine_vars, value)
                    .map(Ok)
                    .unwrap_or_else(|| literal_to_value(value))?,
            )),
            Expr::TypedString(value) => {
                Ok(Some(typed_string_to_value_with_db(self.db_ref(), value)?))
            }
            Expr::BinaryOp { left, op, right }
                if matches!(op, BinaryOperator::Arrow | BinaryOperator::LongArrow) =>
            {
                let Some(base) =
                    self.eval_target_record_expr(table, alias, schema, record, left)?
                else {
                    return Ok(None);
                };
                let Some(path) =
                    self.eval_target_record_expr(table, alias, schema, record, right)?
                else {
                    return Ok(None);
                };
                Ok(Some(eval_json_operator_value(base, op, path)?))
            }
            Expr::BinaryOp {
                left: left_expr,
                op,
                right: right_expr,
            } => {
                let Some(left) =
                    self.eval_target_record_expr(table, alias, schema, record, left_expr)?
                else {
                    return Ok(None);
                };
                let Some(right) =
                    self.eval_target_record_expr(table, alias, schema, record, right_expr)?
                else {
                    return Ok(None);
                };
                let left_type = projected_expr_pg_type_with_db(self.db_ref(), left_expr)
                    .or_else(|| projected_expr_pg_type(left_expr, Some(schema)));
                let right_type = projected_expr_pg_type_with_db(self.db_ref(), right_expr)
                    .or_else(|| projected_expr_pg_type(right_expr, Some(schema)));
                if let Some(value) = eval_range_binary_value_with_db(
                    self.db_ref(),
                    left.clone(),
                    op,
                    right.clone(),
                    left_type.as_deref(),
                    right_type.as_deref(),
                )? {
                    Ok(Some(value))
                } else {
                    Ok(Some(eval_binary_expr_value(
                        left_expr,
                        op,
                        right_expr,
                        left,
                        right,
                        Some(schema),
                    )?))
                }
            }
            Expr::JsonAccess { value, path } => {
                let Some(base) =
                    self.eval_target_record_expr(table, alias, schema, record, value)?
                else {
                    return Ok(None);
                };
                Ok(Some(json_extract_path_value(
                    &base,
                    &json_access_path(path)?,
                    false,
                )))
            }
            Expr::Cast {
                expr, data_type, ..
            } => {
                if let Some(source) = regtype_text_cast_source(expr, data_type)? {
                    let Some(value) =
                        self.eval_target_record_expr(table, alias, schema, record, source)?
                    else {
                        return Ok(None);
                    };
                    return regtype_text_value(self.db_ref(), value).map(Some);
                }
                if let Some(source) = regclass_text_cast_source(expr, data_type)? {
                    let Some(value) =
                        self.eval_target_record_expr(table, alias, schema, record, source)?
                    else {
                        return Ok(None);
                    };
                    return regclass_text_value(self.db_ref(), value).map(Some);
                }
                let Some(value) =
                    self.eval_target_record_expr(table, alias, schema, record, expr)?
                else {
                    return Ok(None);
                };
                Ok(Some(cast_expr_value_with_db(
                    self.db_ref(),
                    value,
                    expr,
                    data_type,
                    Some(schema),
                )?))
            }
            Expr::Position { expr, r#in } => {
                let needle_expr = expr;
                let haystack_expr = r#in;
                let Some(expr) =
                    self.eval_target_record_expr(table, alias, schema, record, needle_expr)?
                else {
                    return Ok(None);
                };
                let Some(r#in) =
                    self.eval_target_record_expr(table, alias, schema, record, haystack_expr)?
                else {
                    return Ok(None);
                };
                Ok(Some(eval_position_typed_value(
                    expr,
                    r#in,
                    [
                        projected_expr_pg_type(needle_expr, Some(schema)).as_deref(),
                        projected_expr_pg_type(haystack_expr, Some(schema)).as_deref(),
                    ],
                )?))
            }
            Expr::Substring {
                expr,
                substring_from,
                substring_for,
                shorthand,
                ..
            } => eval_substring_expr(
                expr,
                substring_from.as_deref(),
                substring_for.as_deref(),
                |expr| {
                    self.eval_target_record_expr(table, alias, schema, record, expr)?
                        .ok_or_else(|| {
                            SqlError::Unsupported(format!(
                                "unsupported target-record expression {expr}"
                            ))
                        })
                },
                projected_expr_pg_type(expr, Some(schema)).as_deref() == Some("bytea"),
                *shorthand
                    && matches!(
                        projected_expr_pg_type(expr, Some(schema)).as_deref(),
                        Some("bit" | "varbit")
                    ),
            )
            .map(Some),
            Expr::Overlay {
                expr,
                overlay_what,
                overlay_from,
                overlay_for,
            } => eval_overlay_expr(
                expr,
                overlay_what,
                overlay_from,
                overlay_for.as_deref(),
                |expr| {
                    self.eval_target_record_expr(table, alias, schema, record, expr)?
                        .ok_or_else(|| {
                            SqlError::Unsupported(format!(
                                "unsupported target-record expression {expr}"
                            ))
                        })
                },
                projected_expr_pg_type(expr, Some(schema)).as_deref() == Some("bytea"),
            )
            .map(Some),
            Expr::Extract { field, expr, .. } => {
                let Some(value) =
                    self.eval_target_record_expr(table, alias, schema, record, expr)?
                else {
                    return Ok(None);
                };
                eval_extract_value(field, value).map(Some)
            }
            Expr::Function(function) => {
                self.eval_target_record_function_value(table, alias, schema, record, function)
            }
            Expr::Trim {
                trim_where,
                trim_what,
                expr,
                trim_characters,
            } => eval_trim_expr(
                trim_where.as_ref(),
                trim_what.as_deref(),
                expr,
                trim_characters.as_deref(),
                |expr| {
                    self.eval_target_record_expr(table, alias, schema, record, expr)?
                        .ok_or_else(|| {
                            SqlError::Unsupported(format!(
                                "unsupported target-record expression {expr}"
                            ))
                        })
                },
            )
            .map(Some),
            Expr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => self.eval_target_record_case(
                table,
                alias,
                schema,
                record,
                operand.as_deref(),
                conditions,
                else_result.as_deref(),
            ),
            Expr::Like { .. }
            | Expr::ILike { .. }
            | Expr::InList { .. }
            | Expr::Between { .. }
            | Expr::AnyOp { .. }
            | Expr::AllOp { .. } => {
                let row = row_from_record(table, alias, Some(schema), record)?;
                self.row_engine()
                    .eval_row_truth(&row, expr)
                    .map(|value| Some(value.map(SqlValue::Bool).unwrap_or(SqlValue::Null)))
            }
            Expr::Array(array) => {
                let values = array
                    .elem
                    .iter()
                    .map(|expr| {
                        self.eval_target_record_expr(table, alias, schema, record, expr)?
                            .ok_or_else(|| {
                                SqlError::Unsupported(format!(
                                    "unsupported target-record expression {expr}"
                                ))
                            })
                    })
                    .collect::<Result<Vec<_>>>()?;
                sql_array_value(values).map(Some)
            }
            Expr::CompoundFieldAccess { root, access_chain } => eval_access_chain_expr(
                root,
                access_chain,
                projected_expr_pg_type(root, Some(schema)).as_deref(),
                |expr| {
                    self.eval_target_record_expr(table, alias, schema, record, expr)?
                        .ok_or_else(|| {
                            SqlError::Unsupported(format!(
                                "unsupported target-record expression {expr}"
                            ))
                        })
                },
            )
            .map(Some),
            Expr::Interval(interval) => interval_literal_value(interval, |expr| {
                self.eval_target_record_expr(table, alias, schema, record, expr)?
                    .ok_or_else(|| {
                        SqlError::Unsupported(format!(
                            "unsupported target-record expression {expr}"
                        ))
                    })
            })
            .map(Some),
            Expr::Nested(expr) => self.eval_target_record_expr(table, alias, schema, record, expr),
            Expr::Collate { expr, .. } => {
                self.eval_target_record_expr(table, alias, schema, record, expr)
            }
            Expr::UnaryOp { op, expr } if op.to_string() == "-" => {
                let Some(value) =
                    self.eval_target_record_expr(table, alias, schema, record, expr)?
                else {
                    return Ok(None);
                };
                eval_unary_minus_expr_value(expr, value, Some(schema)).map(Some)
            }
            Expr::UnaryOp { op, expr } if op.to_string() == "+" => {
                self.eval_target_record_expr(table, alias, schema, record, expr)
            }
            Expr::UnaryOp { op, expr } if is_builtin_prefix_operator(op) => {
                let Some(value) =
                    self.eval_target_record_expr(table, alias, schema, record, expr)?
                else {
                    return Ok(None);
                };
                eval_unary_bit_not_expr_value(op, expr, value, Some(schema)).map(Some)
            }
            _ => Ok(None),
        }
    }

    pub(crate) fn materialize_generated_columns(
        &self,
        table: &str,
        schema: &TableSchema,
        records: &mut [Record],
    ) -> Result<()> {
        let generated = schema
            .columns
            .iter()
            .filter_map(|column| {
                column
                    .generated_expr
                    .as_deref()
                    .map(|expression| Ok((column, Self::parse_default_expr(expression)?)))
            })
            .collect::<Result<Vec<_>>>()?;
        for record in records {
            for (column, expression) in &generated {
                let value = self
                    .eval_target_record_expr(table, table, schema, record, expression)?
                    .ok_or_else(|| {
                        SqlError::Unsupported(format!(
                            "unsupported generated column expression {expression}"
                        ))
                    })?;
                let value = cast_value_to_column_type(value, column)?;
                if matches!(value, SqlValue::Null)
                    && primary_key_columns_for_schema(schema).contains(&column.name)
                {
                    return Err(constraint_violation(
                        "23502",
                        format!(
                            "null value in column \"{}\" violates not-null constraint",
                            column.name
                        ),
                        Some(schema.name.clone()),
                        Some(column.name.clone()),
                        Some(not_null_constraint_name(&schema.name, &column.name)),
                    ));
                }
                set_generated_record_column(record, schema, &column.name, value)?;
            }
            if schema.has_generated_primary_key() {
                self.refresh_partition_update_identity(schema, record)?;
            }
        }
        Ok(())
    }

    pub(crate) fn eval_target_record_function_value(
        &self,
        table: &str,
        alias: &str,
        schema: &TableSchema,
        record: &Record,
        function: &Function,
    ) -> Result<Option<SqlValue>> {
        if is_current_catalog_keyword(function) {
            return Ok(Some(SqlValue::String(current_database_from_gucs(
                &self.session_gucs,
            ))));
        }
        let name = object_name(&function.name)?.to_ascii_lowercase();
        if matches!(name.as_str(), "coalesce" | "pg_catalog.coalesce") {
            let arguments = function_arg_list(function);
            let types = arguments
                .iter()
                .map(|argument| projected_expr_pg_type(argument, Some(schema)))
                .collect::<Vec<_>>();
            let common_type = select_common_pg_type(self.db_ref(), &types, "COALESCE")?;
            for argument in arguments.iter() {
                let Some(value) =
                    self.eval_target_record_expr(table, alias, schema, record, argument)?
                else {
                    return Ok(None);
                };
                if !matches!(value, SqlValue::Null) {
                    return coerce_common_json_value(value, Some(&common_type)).map(Some);
                }
            }
            return Ok(Some(SqlValue::Null));
        }
        let arg_exprs = function_arg_list(function);
        let args = arg_exprs
            .iter()
            .map(|arg| {
                self.eval_target_record_expr(table, alias, schema, record, arg)?
                    .ok_or_else(|| {
                        SqlError::Unsupported(format!("unsupported target-record expression {arg}"))
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        let arg_types = arg_exprs
            .iter()
            .map(|arg| projected_expr_pg_type(arg, Some(schema)))
            .collect::<Vec<_>>();
        if let Some(value) = eval_network_function_value(&name, &args, &arg_types)?
            .or(eval_user_range_function_value_for(
                self.db_ref(),
                function,
                &name,
                &args,
                &arg_types,
            )?)
            .or(eval_range_function_value(&name, &args, &arg_types)?)
        {
            return Ok(Some(value));
        }
        if let Some(value) = eval_session_function_value(&name, &args, &self.session_gucs)? {
            return Ok(Some(value));
        }
        if let Some(value) = eval_privilege_function_value(
            self.db_ref(),
            self.read_tx(),
            &name,
            &args,
            &self.session_gucs,
        )? {
            return Ok(Some(value));
        }
        if let Some(value) = eval_fts_function_value(&name, &args, Some(&arg_types))? {
            return Ok(Some(value));
        }
        if let Some(value) = eval_db_catalog_function_value_with_engine(
            self.db_ref(),
            &name,
            &args,
            self.tx.as_ref().map(Transaction::visibility_watermark),
            Some(&self.session_gucs),
            Some(&self.sql_engine()),
        )? {
            return Ok(Some(value));
        }
        if let Some(value) = eval_broker_function_value(
            self.db_ref(),
            &name,
            &args,
            BrokerCaller::Sql {
                context: self.security_context.as_ref(),
                superuser: session_role_is_superuser(self.db_ref(), &self.session_gucs),
            },
            self.tx.as_ref(),
        )? {
            return Ok(Some(value));
        }
        if let Some(value) = eval_json_function_call_value(function, &args, &arg_types)? {
            return Ok(Some(value));
        }
        if let Some(value) = eval_catalog_function_value(&name, &args) {
            return Ok(Some(value));
        }
        if let Some(value) = eval_compatibility_function_value_with_db(
            self.db_ref(),
            &name,
            &args,
            Some(&arg_types),
        )? {
            return Ok(Some(value));
        }
        if let Some(value) = eval_spatial_function_value(&name, &args, &arg_types)? {
            return Ok(Some(value));
        }
        eval_builtin_function_value(function).map(Some)
    }

    pub(crate) fn eval_target_record_case(
        &self,
        table: &str,
        alias: &str,
        schema: &TableSchema,
        record: &Record,
        operand: Option<&Expr>,
        conditions: &[sqlparser::ast::CaseWhen],
        else_result: Option<&Expr>,
    ) -> Result<Option<SqlValue>> {
        let operand_value = operand
            .map(|expr| self.eval_target_record_expr(table, alias, schema, record, expr))
            .transpose()?
            .flatten();
        for condition in conditions {
            let Some(condition_value) =
                self.eval_target_record_expr(table, alias, schema, record, &condition.condition)?
            else {
                return Ok(None);
            };
            let matched = if let Some(operand_value) = &operand_value {
                simple_case_values_equal(
                    operand_value,
                    &condition_value,
                    operand
                        .and_then(|expr| projected_expr_pg_type(expr, Some(schema)))
                        .as_deref(),
                    projected_expr_pg_type(&condition.condition, Some(schema)).as_deref(),
                )?
            } else {
                sql_value_truth(condition_value)?.unwrap_or(false)
            };
            if matched {
                return self.eval_target_record_expr(
                    table,
                    alias,
                    schema,
                    record,
                    &condition.result,
                );
            }
        }
        else_result
            .map(|expr| self.eval_target_record_expr(table, alias, schema, record, expr))
            .unwrap_or(Ok(Some(SqlValue::Null)))
    }

    pub(crate) fn row_engine(&self) -> SqlEngine<'_> {
        self.sql_engine()
    }
}

/// Whether an INSERT reads its target relation, so PostgreSQL requires
/// SELECT rights and adds the SELECT policies to the new-row checks: a
/// `RETURNING` that reads the row, or an `ON CONFLICT` arbiter (a conflict
/// target or constraint; `DO UPDATE` always has one). `RETURNING 1` and an
/// arbiter-less `ON CONFLICT DO NOTHING` read nothing.
/// PostgreSQL resolves a DML target before checking privileges on it: a
/// missing relation is 42P01, not a permission failure.
pub(crate) fn require_dml_target_exists(db: &BicDb, table: &str) -> Result<()> {
    if crate::foreign_data::foreign_table(db, None, table)?.is_some() {
        return Err(SqlError::Unsupported(
            "foreign table writes are not supported".into(),
        ));
    }
    if relation_exists(db, table)
        || load_view(db, table)?.is_some()
        || load_schema(db, table)?.is_some()
        || is_virtual_table(table)
    {
        return Ok(());
    }
    Err(SqlError::InvalidCollection(table.to_string()))
}

#[derive(Default)]
struct ConflictWholeRows {
    target: bool,
    excluded: bool,
}

fn conflict_whole_row_references(
    update: &sqlparser::ast::DoUpdate,
    target_alias: &str,
) -> ConflictWholeRows {
    let mut names = ConflictWholeRows::default();
    let _ = sqlparser::ast::visit_expressions(update, |expr| {
        if let Expr::QualifiedWildcard(relation, _) = expr {
            let alias = relation_default_alias(relation);
            names.excluded |= alias == "excluded";
            names.target |= alias == target_alias;
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
    names
}

fn insert_upsert_whole_row(row: &mut SqlRow, alias: &str, schema: &TableSchema) {
    let fields = schema
        .columns
        .iter()
        .filter(|column| !column.hidden)
        .map(|column| SqlCompositeField {
            name: column.name.clone(),
            pg_type: column.pg_type.clone(),
            value: row.get(&column.name).cloned().unwrap_or(SqlValue::Null),
        })
        .collect();
    row.insert(
        compound_row_value_key(alias),
        SqlValue::Composite(SqlComposite {
            type_name: schema.name.clone(),
            type_oid: u32::try_from(schema.row_type_oid()).ok(),
            fields,
        }),
    );
}

/// PostgreSQL VALUES targets follow visible column order, including each
/// generated slot that may be filled by DEFAULT. Preserve the target order
/// used by other source forms and by the Oracle profile.
pub(super) fn implicit_insert_columns(
    db: &BicDb,
    schema: &TableSchema,
    source: &Query,
) -> Result<Vec<String>> {
    let include_generated = matches!(source.body.as_ref(), SetExpr::Values(_))
        && schema
            .columns
            .iter()
            .any(|column| column.generated_expr.is_some())
        && !oracle::is_oracle_database(db)?;
    Ok(schema
        .columns
        .iter()
        .filter(|column| !column.hidden && (include_generated || column.generated_expr.is_none()))
        .map(|column| column.name.clone())
        .collect())
}

fn partial_xml_assignment(
    column: &ColumnSchema,
    source: Option<&str>,
    value: SqlValue,
) -> Result<SqlValue> {
    if column.pg_type == "xml" && crate::xml::xml_input_is_document() {
        crate::xml::xml_assignment_value(column, source, value)
    } else {
        Ok(value)
    }
}

fn explicit_insert_select_width(source: &Query) -> Option<usize> {
    let SetExpr::Select(select) = source.body.as_ref() else {
        return None;
    };
    select
        .projection
        .iter()
        .all(|item| {
            matches!(
                item,
                SelectItem::UnnamedExpr(_) | SelectItem::ExprWithAlias { .. }
            )
        })
        .then_some(select.projection.len())
}

pub(super) fn insert_width_error(message: &str) -> SqlError {
    SqlError::RaisedException {
        sqlstate: "42601".to_string(),
        message: message.to_string(),
        detail: None,
    }
}

pub(crate) fn insert_reads_target(insert: &Insert) -> bool {
    insert
        .returning
        .as_deref()
        .is_some_and(select_items_reference_stored_columns)
        || matches!(
            &insert.on,
            Some(OnInsert::OnConflict(on_conflict))
                if on_conflict.conflict_target.is_some()
                    || matches!(on_conflict.action, OnConflictAction::DoUpdate(_))
        )
}

/// `name(pg_catalog.int4, text)` of a routine named in DROP, as PostgreSQL
/// prints a routine it skips: SQL keyword types are qualified by their
/// catalog names; other types are printed as written.
pub(crate) fn routine_signature_for_notice(desc: &FunctionDesc) -> String {
    use sqlparser::ast::{DataType, TimezoneInfo};
    let args = desc
        .args
        .iter()
        .flatten()
        .filter(|arg| !matches!(arg.mode, Some(sqlparser::ast::ArgMode::Out)))
        .map(|arg| match &arg.data_type {
            DataType::Int(_) | DataType::Integer(_) => "pg_catalog.int4".to_string(),
            DataType::BigInt(_) => "pg_catalog.int8".to_string(),
            DataType::SmallInt(_) => "pg_catalog.int2".to_string(),
            DataType::Real => "pg_catalog.float4".to_string(),
            DataType::DoublePrecision => "pg_catalog.float8".to_string(),
            DataType::Boolean => "pg_catalog.bool".to_string(),
            DataType::Numeric(_) | DataType::Decimal(_) => "pg_catalog.numeric".to_string(),
            DataType::Varchar(_) | DataType::CharacterVarying(_) => {
                "pg_catalog.varchar".to_string()
            }
            DataType::Char(_) | DataType::Character(_) => "pg_catalog.bpchar".to_string(),
            DataType::Timestamp(_, TimezoneInfo::WithTimeZone) => {
                "pg_catalog.timestamptz".to_string()
            }
            DataType::Timestamp(_, _) => "pg_catalog.timestamp".to_string(),
            DataType::Interval { .. } => "pg_catalog.interval".to_string(),
            other => other.to_string().to_ascii_lowercase(),
        })
        .collect::<Vec<_>>();
    format!(
        "{}({})",
        normalize_object_name(&desc.name.to_string()),
        args.join(", ")
    )
}

fn returning_mentions_tableoid(returning: &[SelectItem]) -> bool {
    use std::ops::ControlFlow;
    returning.iter().any(|item| {
        let expr = match item {
            SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => expr,
            _ => return false,
        };
        sqlparser::ast::visit_expressions(expr, |expr| match expr {
            Expr::Identifier(ident) if ident.value.eq_ignore_ascii_case("tableoid") => {
                ControlFlow::Break(())
            }
            Expr::CompoundIdentifier(idents)
                if idents
                    .last()
                    .is_some_and(|ident| ident.value.eq_ignore_ascii_case("tableoid")) =>
            {
                ControlFlow::Break(())
            }
            _ => ControlFlow::Continue(()),
        })
        .is_break()
    })
}

/// A string literal assigned to an integer column is read by the column
/// type's input function: `'34.5'` is invalid input, not 35.
pub(crate) fn validate_integer_text_literals(
    schema: &TableSchema,
    columns: &[String],
    source: &Query,
) -> Result<()> {
    let SetExpr::Values(values) = source.body.as_ref() else {
        return Ok(());
    };
    let targets = columns
        .iter()
        .map(|column| {
            schema
                .column(column)
                .filter(|column| column.user_type.is_none())
                .map(|column| column.pg_type.as_str())
                .filter(|pg_type| matches!(*pg_type, "int2" | "int4" | "int8"))
        })
        .collect::<Vec<_>>();
    if targets.iter().all(Option::is_none) {
        return Ok(());
    }
    for row in &values.rows {
        for ((expr, target), column) in row.iter().zip(&targets).zip(columns) {
            let Some(pg_type) = target else {
                continue;
            };
            if !is_string_literal_expr(expr) {
                continue;
            }
            if let SqlValue::String(text) = eval_constant_expr(expr)? {
                // PostgreSQL's message; the table and column ride along as
                // the error's fields, as for other assignment errors.
                pg_integer_input(&text, pg_type).map_err(|error| {
                    if error.sqlstate() == "22P02" {
                        SqlError::TypeMismatch {
                            table: catalog_display_name(&schema.name),
                            column: column.clone(),
                            expected: (*pg_type).to_string(),
                            message: error.to_string(),
                        }
                    } else {
                        error
                    }
                })?;
            }
        }
    }
    Ok(())
}

fn document_xml_insert(schema: &TableSchema, columns: &[String]) -> bool {
    crate::xml::xml_input_is_document()
        && columns.iter().any(|column| {
            schema
                .column(column)
                .is_some_and(|column| column.pg_type == "xml")
        })
}

fn select_output_is_unknown_literal(source: &Query, index: usize) -> bool {
    let SetExpr::Select(select) = source.body.as_ref() else {
        return false;
    };
    matches!(select.projection.get(index),
        Some(SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. })
            if is_string_literal_expr(expr))
}

fn check_conflict_assignment_width(columns: usize, values: usize) -> Result<()> {
    if columns == values {
        return Ok(());
    }
    Err(SqlError::data_exception(
        "42601",
        "number of columns does not match number of values",
        None,
    ))
}

fn check_conflict_generated_assignment(
    schema: &TableSchema,
    name: &ObjectName,
    value: Option<&Expr>,
) -> Result<()> {
    if value.is_some_and(expr_is_default) {
        return Ok(());
    }
    let column = relation_name(name)?;
    if schema
        .column(&column)
        .is_some_and(|column| column.generated_expr.is_some())
    {
        return Err(SqlError::with_detail(
            SqlError::generated_always_violation(format!(
                "column \"{column}\" can only be updated to DEFAULT"
            )),
            format!("Column \"{column}\" is a generated column."),
        ));
    }
    Ok(())
}

fn conflict_assignment_query_values(result: SqlResult, columns: usize) -> Result<Vec<SqlValue>> {
    check_conflict_assignment_width(columns, result.columns.len())?;
    let mut rows = result.rows.into_iter();
    let first = rows.next().unwrap_or_else(|| vec![SqlValue::Null; columns]);
    if rows.next().is_some() {
        return Err(SqlError::data_exception(
            "21000",
            "more than one row returned by a subquery used as an expression",
            None,
        ));
    }
    Ok(first)
}
