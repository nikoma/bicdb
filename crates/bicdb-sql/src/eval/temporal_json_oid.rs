//! Split out of the parent module to keep files digestible; behavior
//! unchanged. Items are re-exported from the parent via `pub(crate) use`.
use super::*;
#[allow(unused_imports)]
use crate::*;

pub(crate) fn oid_alias_proc_arg_types(row: &BTreeMap<String, SqlValue>) -> Vec<String> {
    let oid = row.get("oid").and_then(sql_value_i64).unwrap_or_default();
    if let Some(types) = builtin_proc_arg_types(oid) {
        return types.iter().map(|value| (*value).to_string()).collect();
    }
    row.get("proargtypes")
        .map(SqlValue::to_cell)
        .unwrap_or_default()
        .split_whitespace()
        .filter_map(|oid| oid.parse::<i64>().ok())
        .filter_map(pg_type_name_from_oid)
        .map(str::to_string)
        .collect()
}

pub(crate) fn resolve_regprocedure_oid(
    db: &BicDb,
    pg_type: &str,
    value: &str,
) -> Result<Option<u32>> {
    let (name, signature) = split_alias_signature(value);
    if pg_type == "regprocedure" && signature.is_none() {
        return Ok(None);
    }
    let (schema, name) = alias_schema_and_name(name);
    let requested_namespace = schema.as_ref().map(|schema| namespace_oid(schema));
    let rows = crate::catalog_rows::pg_proc_rows_shared(db)?;
    let mut matches = rows
        .iter()
        .filter(|row| {
            row.get("proname")
                .is_some_and(|candidate| candidate.to_cell() == name)
        })
        .filter(|row| {
            requested_namespace.is_none_or(|namespace| {
                row.get("pronamespace").and_then(sql_value_i64) == Some(namespace)
            })
        })
        .filter(|row| {
            signature.as_ref().is_none_or(|types| {
                let actual = oid_alias_proc_arg_types(row)
                    .into_iter()
                    .map(|name| pg_type_regtype_name(&name).unwrap_or(name))
                    .collect::<Vec<_>>();
                actual == *types
            })
        })
        .filter_map(|row| row.get("oid").and_then(sql_value_i64))
        .filter_map(|oid| u32::try_from(oid).ok());
    let first = matches.next();
    if first.is_some() && matches.next().is_some() {
        return Ok(None);
    }
    Ok(first)
}

pub(crate) fn resolve_regprocedure_name(
    db: &BicDb,
    pg_type: &str,
    oid: i64,
) -> Result<Option<String>> {
    let rows = crate::catalog_rows::pg_proc_rows_shared(db)?;
    let row = rows
        .iter()
        .find(|row| row.get("oid").and_then(sql_value_i64) == Some(oid));
    let Some(row) = row else {
        return Ok(None);
    };
    let name = row
        .get("proname")
        .map(SqlValue::to_cell)
        .unwrap_or_default();
    let namespace = row
        .get("pronamespace")
        .and_then(sql_value_i64)
        .map(|oid| resolve_regnamespace_name(db, oid))
        .transpose()?
        .flatten();
    let name = match namespace.as_deref() {
        Some(schema) if !matches!(schema, "public" | "pg_catalog") => {
            format!("{}.{}", pg_quote_ident(schema), pg_quote_ident(&name))
        }
        _ => pg_quote_ident(&name),
    };
    if pg_type == "regproc" {
        return Ok(Some(name));
    }
    let args = oid_alias_proc_arg_types(&row).join(",");
    Ok(Some(format!("{name}({args})")))
}

pub(crate) fn split_alias_signature(value: &str) -> (&str, Option<Vec<String>>) {
    let value = value.trim();
    let Some(open) = value.find('(') else {
        return (value, None);
    };
    let Some(args) = value.strip_suffix(')').map(|value| &value[open + 1..]) else {
        return (value, None);
    };
    let types = if args.trim().is_empty() {
        Vec::new()
    } else {
        args.split(',')
            .map(|name| pg_type_regtype_name(name).unwrap_or_else(|| name.trim().to_owned()))
            .collect::<Vec<_>>()
    };
    (&value[..open], Some(types))
}

pub(crate) fn resolve_regoperator_oid(pg_type: &str, value: &str) -> Result<Option<u32>> {
    let (name, signature) = split_alias_signature(value);
    if pg_type == "regoperator" && signature.is_none() {
        return Ok(None);
    }
    let (schema, name) = alias_schema_and_name(name);
    if !alias_schema_is(schema.as_deref(), "pg_catalog") {
        return Ok(None);
    }
    let mut matches = REGOPERATOR_OBJECTS
        .iter()
        .filter(|(_, candidate, left, right)| {
            *candidate == name
                && signature.as_ref().is_none_or(|types| {
                    types.as_slice() == [(*left).to_string(), (*right).to_string()]
                })
        });
    let first = matches.next().map(|value| value.0);
    if first.is_some() && matches.next().is_some() {
        return Ok(None);
    }
    Ok(first)
}

pub(crate) fn resolve_regoperator_name(pg_type: &str, oid: i64) -> Option<String> {
    let (_, name, left, right) = REGOPERATOR_OBJECTS
        .iter()
        .find(|(candidate, _, _, _)| i64::from(*candidate) == oid)?;
    Some(if pg_type == "regoper" {
        (*name).to_string()
    } else {
        format!("{name}({left},{right})")
    })
}

pub(crate) fn undefined_oid_alias(pg_type: &str, value: &str) -> SqlError {
    let (state, object) = match pg_type {
        "regclass" => ("42P01", "relation"),
        "regnamespace" => ("3F000", "schema"),
        "regproc" | "regprocedure" => ("42883", "function"),
        "regoper" | "regoperator" => ("42883", "operator"),
        "regrole" => ("42704", "role"),
        "regcollation" => ("42704", "collation"),
        "regconfig" => ("42704", "text search configuration"),
        "regdictionary" => ("42704", "text search dictionary"),
        _ => ("42704", "type"),
    };
    SqlError::data_exception(
        state,
        format!("{object} \"{value}\" does not exist"),
        (!matches!(pg_type, "regconfig" | "regdictionary")).then(|| value.to_string()),
    )
}

pub(crate) fn regtype_text_value(db: &BicDb, value: SqlValue) -> Result<SqlValue> {
    if matches!(value, SqlValue::Null) {
        return Ok(SqlValue::Null);
    }
    let value_text = value.to_cell();
    let oid = match sql_value_i64(&value).or_else(|| value_text.parse::<i64>().ok()) {
        Some(oid) => Some(oid),
        None => resolve_regtype_oid(db, &value_text)?.map(i64::from),
    };
    let Some(oid) = oid else {
        return Err(SqlError::InvalidSql(format!(
            "cannot cast {} to regtype text",
            value.to_cell()
        )));
    };
    let formatted = eval_db_catalog_function_value(
        db,
        "format_type",
        &[SqlValue::Int(oid), SqlValue::Int(-1)],
        None,
        None,
    )?
    .unwrap_or_else(|| SqlValue::String(oid.to_string()));
    if formatted == SqlValue::String("???".to_string()) {
        Ok(SqlValue::String(oid.to_string()))
    } else {
        Ok(formatted)
    }
}

pub(crate) fn regclass_text_cast_source<'a>(
    expr: &'a Expr,
    data_type: &DataType,
) -> Result<Option<&'a Expr>> {
    let Ok((pg_type, _)) = pg_type_from_data_type(data_type) else {
        return Ok(None);
    };
    if !matches!(pg_type.as_str(), "text" | "varchar") {
        return Ok(None);
    }
    let Expr::Cast {
        expr, data_type, ..
    } = expr
    else {
        return Ok(None);
    };
    if matches!(data_type, DataType::Regclass) {
        Ok(Some(expr))
    } else {
        Ok(None)
    }
}

pub(crate) fn regtype_text_cast_source<'a>(
    expr: &'a Expr,
    data_type: &DataType,
) -> Result<Option<&'a Expr>> {
    let Ok((pg_type, _)) = pg_type_from_data_type(data_type) else {
        return Ok(None);
    };
    if !matches!(pg_type.as_str(), "text" | "varchar" | "bpchar" | "name") {
        return Ok(None);
    }
    let Expr::Cast {
        expr, data_type, ..
    } = expr
    else {
        return Ok(None);
    };
    Ok(pg_type_from_data_type(data_type)
        .is_ok_and(|(pg_type, _)| pg_type == "regtype")
        .then_some(expr))
}

pub(crate) fn regclass_text_value(db: &BicDb, value: SqlValue) -> Result<SqlValue> {
    if matches!(value, SqlValue::Null) {
        return Ok(SqlValue::Null);
    }
    if let Some(oid) = sql_value_i64(&value) {
        return Ok(resolve_regclass_name(db, oid)?
            .map(SqlValue::String)
            .unwrap_or_else(|| SqlValue::String(oid.to_string())));
    }
    if let SqlValue::String(name) = value {
        if let Some(oid) = resolve_regclass_oid(db, &name)? {
            return Ok(resolve_regclass_name(db, oid)?
                .map(SqlValue::String)
                .unwrap_or_else(|| SqlValue::String(regclass_relation_name(&name))));
        }
        return Ok(SqlValue::String(regclass_relation_name(&name)));
    }
    Err(SqlError::InvalidSql(format!(
        "cannot cast {} to regclass",
        value.to_cell()
    )))
}

pub(crate) fn resolve_regclass_oid(db: &BicDb, name: &str) -> Result<Option<i64>> {
    let Ok(parts) = sql_identifier_parts(name) else {
        return Ok(None);
    };
    if matches!(parts.as_slice(), [relation] if relation == crate::stat_activity::NAME) {
        let path = crate::search_path::active_path();
        let schema = crate::search_path::activity_reference_schema(db, path.as_deref());
        return resolve_regclass_oid(
            db,
            &format!("{}.{}", pg_quote_ident(&schema), crate::stat_activity::NAME),
        );
    }
    if matches!(
        parts.as_slice(),
        [schema, relation] if schema == "pg_catalog" && relation == crate::stat_activity::NAME
    ) && crate::stat_activity::catalog_identity_available(db)?
    {
        return Ok(Some(crate::stat_activity::RELATION_OID));
    }
    if parts.len() == 1 || parts.first().is_some_and(|schema| schema == "pg_catalog") {
        if let Some(oid) = parts
            .last()
            .and_then(|name| virtual_catalog_table_oid(name))
        {
            return Ok(Some(oid));
        }
    }
    if parts.len() == 1 {
        if let Some(path) = crate::search_path::active_path() {
            for schema in path.iter() {
                let physical = relation_name_from_parts(&[schema.clone(), parts[0].clone()])?;
                if let Some(oid) = resolve_regclass_physical_oid(db, &physical, schema, &parts[0])?
                {
                    return Ok(Some(oid));
                }
            }
            // An explicit path must not silently fall back to public.
            return Ok(None);
        }
    }
    let Ok(physical) = relation_name_from_parts(&parts) else {
        return Ok(None);
    };
    let (namespace, logical_name): (&str, &str) = match parts.as_slice() {
        [name] => ("public", name),
        [schema, name] => (schema, name),
        _ => relation_schema_and_name(&physical),
    };
    // Physical relation lookup already maps pg_temp to the session schema.
    // Catalog lookup (for generated sequences and indexes) needs that same
    // namespace to match the object's catalog row.
    let temporary_namespace = (namespace == "pg_temp")
        .then(crate::search_path::active_temp_schema)
        .flatten();
    resolve_regclass_physical_oid(
        db,
        &physical,
        temporary_namespace.as_deref().unwrap_or(namespace),
        logical_name,
    )
}

fn resolve_regclass_physical_oid(
    db: &BicDb,
    physical: &str,
    namespace: &str,
    logical_name: &str,
) -> Result<Option<i64>> {
    // Resolve exact metadata before any directory cache. Known relations must
    // neither observe unrelated schema rows nor reuse an OID through another
    // owner's pending rename. Reservation failures remain retryable errors.
    if let Some(table) = crate::foreign_data::foreign_table(db, None, physical)? {
        return Ok(Some(table.oid));
    }
    if let Some(sequence) = load_sequence(db, physical)? {
        return Ok(Some(sequence_oid(&sequence.name)));
    }
    if let Some(schema) = load_schema_shared(db, physical)? {
        return Ok(Some(table_relation_oid(&schema)));
    }
    if let Some(view) = load_view(db, physical)? {
        return Ok(Some(named_relation_oid(&view.name)));
    }
    if (db.has_collection(physical) && !is_internal_sql_collection(physical))
        || graph_virtual_table_names().contains(&physical)
    {
        return Ok(Some(named_relation_oid(physical)));
    }
    // Indexes and generated sequences can carry a storage name different
    // from the SQL name shown in pg_class.
    Ok(pg_class_rows(db)?.into_iter().find_map(|row| {
        (matches!(
            virtual_cell(&row, "relkind").to_cell().as_str(),
            "i" | "I" | "S"
        ) && virtual_cell(&row, "relname").to_cell() == logical_name
            && sql_value_i64(&virtual_cell(&row, "relnamespace")) == Some(namespace_oid(namespace)))
        .then(|| sql_value_i64(&virtual_cell(&row, "oid")))
        .flatten()
    }))
}

pub(crate) fn resolve_regclass_name(db: &BicDb, oid: i64) -> Result<Option<String>> {
    if oid == crate::stat_activity::RELATION_OID {
        if !crate::stat_activity::catalog_identity_available(db)? {
            return Ok(None);
        }
        return Ok(Some(
            if resolve_regclass_oid(db, crate::stat_activity::NAME)? == Some(oid) {
                crate::stat_activity::NAME
            } else {
                crate::stat_activity::QUALIFIED_NAME
            }
            .into(),
        ));
    }
    if let Some(name) = virtual_catalog_name_for_oid(oid) {
        return Ok(Some(name.into()));
    }
    let foreign = crate::foreign_data::load_foreign_catalog(db, None)?;
    if let Some(table) = foreign.tables.iter().find(|table| table.oid == oid) {
        let name = pg_quote_ident(&catalog_display_name(&table.name));
        return Ok(Some(if resolve_regclass_oid(db, &name)? == Some(oid) {
            name
        } else {
            format!("{}.{}", pg_quote_ident(&table.schema), name)
        }));
    }
    if let Some(schema) = list_schemas(db)?
        .into_iter()
        .find(|schema| table_relation_oid(schema) == oid)
    {
        return Ok(Some(regclass_text_for_schema(&schema)));
    }
    if let Some((name, _)) = table_oids(db)
        .iter()
        .find(|(_, candidate)| **candidate == oid)
    {
        if name == crate::stat_activity::QUALIFIED_NAME {
            return Ok(Some(name.clone()));
        }
        let namespace = relation_catalog_namespace(db, name)?;
        let logical = pg_quote_ident(&catalog_display_name(name));
        return Ok(Some(if regclass_namespace_visible(&namespace) {
            logical
        } else {
            format!("{}.{}", pg_quote_ident(&namespace), logical)
        }));
    }
    if let Some(sequence) = list_sequences(db)?
        .into_iter()
        .find(|sequence| sequence_oid(&sequence.name) == oid)
    {
        let namespace = sequence_catalog_namespace(db, &sequence.name)?;
        let logical = pg_quote_ident(&sequence_catalog_name(&sequence.name));
        // Use the unqualified spelling only if it resolves back to this
        // exact sequence. A same-named relation earlier in the path wins.
        return Ok(Some(if resolve_regclass_oid(db, &logical)? == Some(oid) {
            logical
        } else {
            format!("{}.{}", pg_quote_ident(&namespace), logical)
        }));
    }
    // Indexes are relations too (pg_inherits rows of partition indexes,
    // indexrelid::regclass).
    for schema in list_schemas(db)? {
        for index in &schema.indexes {
            if secondary_index_oid(&schema.schema_name, &index.name) == oid {
                let logical = pg_quote_ident(&index.name);
                return Ok(Some(
                    if schema.schema_name.is_empty() || schema.schema_name == "public" {
                        logical
                    } else {
                        format!("{}.{}", pg_quote_ident(&schema.schema_name), logical)
                    },
                ));
            }
        }
    }
    Ok(None)
}

pub(crate) fn virtual_catalog_name_for_oid(oid: i64) -> Option<&'static str> {
    match oid {
        1213 => Some("pg_tablespace"),
        826 => Some("pg_default_acl"),
        1247 => Some("pg_type"),
        1249 => Some("pg_attribute"),
        PG_PROC_CATALOG_OID => Some("pg_proc"),
        PG_CLASS_CATALOG_OID => Some("pg_class"),
        1260 => Some("pg_authid"),
        1262 => Some("pg_database"),
        1417 => Some("pg_foreign_server"),
        1418 => Some("pg_user_mapping"),
        2328 => Some("pg_foreign_data_wrapper"),
        2601 => Some("pg_am"),
        2602 => Some("pg_amop"),
        2603 => Some("pg_amproc"),
        2604 => Some("pg_attrdef"),
        2605 => Some("pg_cast"),
        PG_CONSTRAINT_CATALOG_OID => Some("pg_constraint"),
        2607 => Some("pg_conversion"),
        2608 => Some("pg_depend"),
        2964 => Some("pg_db_role_setting"),
        2609 => Some("pg_description"),
        2610 => Some("pg_index"),
        2611 => Some("pg_inherits"),
        2995 => Some("pg_largeobject_metadata"),
        PG_LANGUAGE_CATALOG_OID => Some("pg_language"),
        2615 => Some("pg_namespace"),
        2616 => Some("pg_opclass"),
        2617 => Some("pg_operator"),
        2618 => Some("pg_rewrite"),
        2620 => Some("pg_trigger"),
        2753 => Some("pg_opfamily"),
        PG_EXTENSION_CATALOG_OID => Some("pg_extension"),
        3118 => Some("pg_foreign_table"),
        3256 => Some("pg_policy"),
        3350 => Some("pg_partitioned_table"),
        3381 => Some("pg_statistic_ext"),
        3394 => Some("pg_init_privs"),
        3429 => Some("pg_statistic_ext_data"),
        3456 => Some("pg_collation"),
        3466 => Some("pg_event_trigger"),
        3501 => Some("pg_enum"),
        3541 => Some("pg_range"),
        3576 => Some("pg_transform"),
        3592 => Some("pg_shseclabel"),
        3596 => Some("pg_seclabel"),
        3600 => Some("pg_ts_dict"),
        3601 => Some("pg_ts_parser"),
        3602 => Some("pg_ts_config"),
        3603 => Some("pg_ts_config_map"),
        3764 => Some("pg_ts_template"),
        6100 => Some("pg_subscription"),
        6102 => Some("pg_subscription_rel"),
        6104 => Some("pg_publication"),
        6106 => Some("pg_publication_rel"),
        6237 => Some("pg_publication_namespace"),
        2224 => Some("pg_sequence"),
        _ => None,
    }
}

pub(crate) fn regclass_relation_name(name: &str) -> String {
    let last_part = name.trim().rsplit('.').next().unwrap_or(name).trim();
    if last_part.len() >= 2 && last_part.starts_with('"') && last_part.ends_with('"') {
        last_part[1..last_part.len() - 1].replace("\"\"", "\"")
    } else {
        last_part.to_string()
    }
}

/// Cheap identity case outside the large cast implementation, whose stable
/// control-flow graph can keep using existing profile-guided training data.
#[inline]
pub(crate) fn cast_value_to_pg_type_fast(value: SqlValue, pg_type: &str) -> Result<SqlValue> {
    if pg_type == "numeric" {
        if let SqlValue::String(text) = &value {
            if bicdb_core::canonical_numeric_parts(text).is_some_and(|(_, whole, fraction)| {
                whole.len() <= crate::typed_value::PG_NUMERIC_MAX_INTEGER_DIGITS as usize
                    && fraction.len()
                        <= crate::typed_value::PG_NUMERIC_MAX_FRACTIONAL_DIGITS as usize
            }) {
                return Ok(value);
            }
        }
    }
    cast_value_to_pg_type(value, pg_type)
}

pub(crate) fn cast_value_to_pg_type(value: SqlValue, pg_type: &str) -> Result<SqlValue> {
    if matches!(value, SqlValue::Null) {
        return Ok(SqlValue::Null);
    }
    if let Some(element_type) = pg_type.strip_suffix("[]") {
        return cast_value_to_array(value, element_type);
    }
    if let Some(byte) = pg_internal_char_byte(&value) {
        match pg_type {
            "char" => return Ok(pg_internal_char_value(byte)),
            "int4" => return Ok(SqlValue::Int(i64::from(byte as i8))),
            "text" | "varchar" | "bpchar" | "name" => {
                return cast_value_to_pg_type(
                    SqlValue::String(pg_internal_char_text(byte)),
                    pg_type,
                );
            }
            _ => {}
        }
    }
    match pg_type {
        "record" => match value {
            value @ SqlValue::Composite(_) => Ok(value),
            _ => Err(SqlError::data_exception_public(
                "0A000",
                "input of anonymous composite types is not implemented",
                None,
            )),
        },
        "oid" => match value {
            SqlValue::Int(value) if value < 0 => i32::try_from(value)
                .map(|value| SqlValue::Int(i64::from(value as u32)))
                .map_err(|_| SqlError::numeric_value_out_of_range("OID out of range")),
            SqlValue::Int(value) => u32::try_from(value)
                .map(|value| SqlValue::Int(i64::from(value)))
                .map_err(|_| SqlError::numeric_value_out_of_range("OID out of range")),
            SqlValue::String(value) => parse_pg_oid(&value)
                .map(|value| SqlValue::Int(i64::from(value)))
                .map_err(|error| match error {
                    PgOidParseError::InvalidSyntax => {
                        SqlError::invalid_text_representation("oid", format!("\"{value}\""))
                    }
                    PgOidParseError::OutOfRange => SqlError::numeric_value_out_of_range(format!(
                        "value \"{value}\" is out of range for type oid"
                    )),
                }),
            SqlValue::Float(_) => Err(SqlError::cannot_coerce("cannot cast type numeric to oid")),
            other => Err(SqlError::InvalidSql(format!(
                "cannot cast {} to oid",
                other.to_cell()
            ))),
        },
        pg_type if is_oid_alias_type(pg_type) => match value {
            SqlValue::Int(value) => Ok(SqlValue::Int(value)),
            SqlValue::String(value) => value
                .parse::<u32>()
                .ok()
                .or_else(|| resolve_builtin_oid_alias(pg_type, &value))
                .map(|oid| SqlValue::Int(i64::from(oid)))
                .ok_or_else(|| undefined_oid_alias(pg_type, &value)),
            other => Err(SqlError::InvalidSql(format!(
                "cannot cast {} to {pg_type}",
                other.to_cell()
            ))),
        },
        "bool" => {
            match value {
                SqlValue::Bool(value) => Ok(SqlValue::Bool(value)),
                SqlValue::String(value) => parse_pg_bool_text(&value)
                    .map(SqlValue::Bool)
                    .ok_or_else(|| {
                        SqlError::InvalidTextRepresentation(format!(
                            "invalid input syntax for type boolean: \"{value}\""
                        ))
                    }),
                other => Err(SqlError::InvalidSql(format!(
                    "cannot cast {} to bool",
                    other.to_cell()
                ))),
            }
        }
        "int2" | "int4" | "int8" => {
            // Text in integer-literal form goes through the type's input
            // function, which names the value when it is out of range.
            let integer_literal_text = match &value {
                SqlValue::String(text) if is_integer_literal_text(text) => Some(text.clone()),
                _ => None,
            };
            // A numeric NaN or infinity has no integer value.
            if let SqlValue::String(text) = &value {
                let special = text.trim().to_ascii_lowercase();
                let special = special.trim_start_matches(['+', '-']);
                if matches!(special, "nan" | "infinity" | "inf") {
                    return Err(SqlError::data_exception_public(
                        "0A000",
                        format!(
                            "cannot convert {} to {}",
                            if special == "nan" { "NaN" } else { "infinity" },
                            pg_integer_type_name(pg_type)
                        ),
                        None,
                    ));
                }
            }
            // Integer input syntax (surrounding whitespace, 0x/0o/0b, digit
            // separators) is never a numeric value's text.
            if let SqlValue::String(text) = &value {
                if !is_valid_numeric_text(text) {
                    if let Ok(parsed) = pg_integer_input(text, pg_type) {
                        return Ok(SqlValue::Int(parsed));
                    }
                }
            }
            // jsonb to an integer type goes through numeric.
            let value = match value {
                SqlValue::Json(json) => {
                    if !matches!(json.as_ref(), JsonValue::Number(_)) {
                        return Err(SqlError::data_exception(
                            "22023",
                            format!(
                                "cannot cast jsonb {} to type {}",
                                jsonb_kind_name(&json),
                                pg_integer_type_name(pg_type)
                            ),
                            None,
                        ));
                    }
                    return cast_value_to_pg_type(
                        cast_value_to_numeric(SqlValue::Json(json))?,
                        pg_type,
                    );
                }
                SqlValue::Int(value) => Ok(value),
                SqlValue::Float(value) => float_to_i64_rounded(value),
                SqlValue::String(value) if is_valid_numeric_text(&value) => {
                    parse_decimal(&value).and_then(decimal_to_i64_rounded)
                }
                SqlValue::String(value) => Err(SqlError::InvalidTextRepresentation(format!(
                    "invalid input syntax for type {}: \"{value}\"",
                    pg_integer_type_name(pg_type)
                ))),
                other => Err(SqlError::InvalidSql(format!(
                    "cannot cast {} to integer",
                    other.to_cell()
                ))),
            }
            .map_err(|error| match (error, integer_literal_text.as_deref()) {
                (SqlError::InvalidSql(message), Some(text)) if message.contains("out of range") => {
                    SqlError::numeric_value_out_of_range(format!(
                        "value \"{text}\" is out of range for type {}",
                        pg_integer_type_name(pg_type)
                    ))
                }
                (SqlError::InvalidSql(message), None) if message.contains("out of range") => {
                    integer_out_of_range(pg_type)
                }
                (error, _) => error,
            })?;
            enforce_integer_range(value, pg_type)
                .map(SqlValue::Int)
                .map_err(|error| match integer_literal_text.as_deref() {
                    Some(text) => SqlError::numeric_value_out_of_range(format!(
                        "value \"{text}\" is out of range for type {}",
                        pg_integer_type_name(pg_type)
                    )),
                    None => error,
                })
        }
        "float4" | "float8" => cast_value_to_float(value, pg_type),
        "numeric" => cast_value_to_numeric(value),
        "money" => {
            let money_text_input = matches!(value, SqlValue::String(_));
            let text = match value {
                SqlValue::Int(value) => value.to_string(),
                SqlValue::Float(value) => canonical_float_decimal(value)?,
                SqlValue::String(value) => value,
                other => {
                    return Err(SqlError::InvalidTextRepresentation(format!(
                        "cannot cast {} to money",
                        other.to_cell()
                    )));
                }
            };
            crate::pg_money_cents_from_text(&text)
                .map(crate::pg_money_text_from_cents)
                .map(SqlValue::String)
                .map_err(|error| match error {
                    PgCanonicalValueError::NumericOverflow if money_text_input => {
                        SqlError::numeric_value_out_of_range(format!(
                            "value \"{text}\" is out of range for type money"
                        ))
                    }
                    PgCanonicalValueError::NumericOverflow => SqlError::money_out_of_range(),
                    _ => SqlError::InvalidTextRepresentation(format!(
                        "invalid input syntax for type money: \"{text}\""
                    )),
                })
        }
        "json" => match value {
            SqlValue::PgGeometric(value) => {
                cast_value_to_pg_type(SqlValue::String(value.to_postgres_text()), pg_type)
            }
            SqlValue::JsonText(value) => Ok(SqlValue::JsonText(value)),
            SqlValue::Json(value) => Ok(SqlValue::JsonText(PgJsonText::from_value(
                SqlValue::into_json_value(value),
            ))),
            SqlValue::Geometry(value) => Ok(SqlValue::JsonText(PgJsonText::from_value(
                value.to_geojson_value(),
            ))),
            SqlValue::String(value) => PgJsonText::parse(value.clone())
                .map(SqlValue::JsonText)
                .map_err(|_| {
                    super::json_input_errors::json_input_error_or(
                        &value,
                        false,
                        SqlError::invalid_text_representation(
                            "json",
                            format!("invalid input syntax for type json: \"{value}\""),
                        ),
                    )
                }),
            other => Ok(SqlValue::JsonText(PgJsonText::from_value(
                sql_value_to_json(other),
            ))),
        },
        "jsonb" => {
            let value = match value {
                SqlValue::PgGeometric(value) => {
                    return cast_value_to_pg_type(
                        SqlValue::String(value.to_postgres_text()),
                        pg_type,
                    );
                }
                SqlValue::JsonText(value) => {
                    require_jsonb_unicode_escapes(value.raw())?;
                    if value.has_invalid_unicode_escape() {
                        return Err(SqlError::invalid_text_representation(
                            "jsonb",
                            "invalid input syntax for type jsonb: unsupported Unicode escape sequence",
                        ));
                    }
                    value.parsed
                }
                SqlValue::Json(value) => SqlValue::into_json_value(value),
                SqlValue::Geometry(value) => value.to_geojson_value(),
                SqlValue::String(value) => {
                    require_jsonb_unicode_escapes(&value)?;
                    serde_json::from_str(&value).map_err(|_| {
                        super::json_input_errors::json_input_error_or(
                            &value,
                            true,
                            SqlError::invalid_text_representation(
                                "jsonb",
                                format!("invalid input syntax for type jsonb: \"{value}\""),
                            ),
                        )
                    })?
                }
                other => sql_value_to_json(other),
            };
            validate_jsonb_numeric_range(&value)?;
            Ok(SqlValue::json(value))
        }
        "char" => {
            if let Some(byte) = pg_internal_char_byte(&value) {
                return Ok(pg_internal_char_value(byte));
            }
            let byte = match value {
                SqlValue::Int(value) => i8::try_from(value)
                    .map(|value| value as u8)
                    .map_err(|_| SqlError::numeric_value_out_of_range("\"char\" out of range"))?,
                SqlValue::String(value) => {
                    if value.contains('\0') {
                        return Err(SqlError::data_exception(
                            "22021",
                            "invalid byte sequence for encoding \"UTF8\": 0x00",
                            Some("char".to_string()),
                        ));
                    }
                    match value.as_bytes() {
                        [b'\\', first @ b'0'..=b'7', second @ b'0'..=b'7', third @ b'0'..=b'7'] => {
                            let digit = |byte: u8| u16::from(byte - b'0');
                            ((digit(*first) << 6) | (digit(*second) << 3) | digit(*third)) as u8
                        }
                        bytes => bytes.first().copied().unwrap_or(0),
                    }
                }
                other => {
                    return Err(SqlError::cannot_coerce(format!(
                        "cannot cast {} to \"char\"",
                        other.to_cell()
                    )));
                }
            };
            Ok(pg_internal_char_value(byte))
        }
        "vector" => Ok(SqlValue::Json(
            vector_json(&sql_value_to_vector(&value)?).into(),
        )),
        "bytea" => match value {
            SqlValue::Json(json) if json.is_array() => json
                .as_array()
                .expect("checked array")
                .iter()
                .map(|value| value.as_u64().and_then(|value| u8::try_from(value).ok()))
                .collect::<Option<Vec<_>>>()
                .map(|bytes| SqlValue::String(format_bytea_hex(&bytes)))
                .ok_or_else(|| {
                    SqlError::InvalidTextRepresentation(
                        "invalid byte value in bytea array".to_string(),
                    )
                }),
            value => {
                let text = value.to_cell();
                parse_bytea_text(&text)
                    .map(|bytes| SqlValue::String(format_bytea_hex(&bytes)))
                    .map_err(|error| match error {
                        // byteain's hex decoder messages.
                        PgCanonicalValueError::InvalidByteaHex => {
                            let digits = text.get(2..).unwrap_or_default();
                            match digits
                                .chars()
                                .find(|c| !c.is_ascii_hexdigit() && !c.is_ascii_whitespace())
                            {
                                Some(c) => SqlError::invalid_parameter_value(format!(
                                    "invalid hexadecimal digit: \"{c}\""
                                )),
                                None => SqlError::invalid_parameter_value(
                                    "invalid hexadecimal data: odd number of digits",
                                ),
                            }
                        }
                        _ => SqlError::InvalidTextRepresentation(
                            "invalid input syntax for type bytea".to_string(),
                        ),
                    })
            }
        },
        "bit" | "varbit" => {
            let text = value.to_cell();
            PgBitString::from_postgres_text(&text)
                .map(|bits| SqlValue::String(bits.to_bit_text()))
                .map_err(|_| bit_input_error(pg_type, &text))
        }
        "interval" => match value {
            SqlValue::String(value) => PgInterval::from_postgres_text(&value)
                .map(|interval| SqlValue::String(render_interval(interval)))
                .map_err(|error| postgres_interval_input_error(&value, error)),
            other => Err(SqlError::Unsupported(format!(
                "cast from {} to interval is not supported",
                other.to_cell()
            ))),
        },
        "pg_lsn" => {
            parse_pg_lsn_input(&value.to_cell()).map(|lsn| SqlValue::String(format_pg_lsn(lsn)))
        }
        "cidr" | "inet" | "macaddr" | "macaddr8" | "point" | "line" | "lseg" | "box" | "path"
        | "polygon" | "circle" | "int4range" | "numrange" | "tsrange" | "tstzrange"
        | "daterange" | "int8range" | "int4multirange" | "nummultirange" | "tsmultirange"
        | "tstzmultirange" | "datemultirange" | "int8multirange" | "pg_snapshot"
        | "txid_snapshot" | "xid" | "xid8" | "cid" | "tid" => {
            let text = if let SqlValue::PgGeometric(geometry) = &value {
                if geometry.pg_type() == pg_type {
                    return Ok(value);
                }
                geometry.to_postgres_roundtrip_text()
            } else {
                value.to_cell()
            };
            if is_builtin_multirange_type(pg_type) {
                pg_multirange_literal_check(pg_type, &text)?;
            }
            if let Some(element) = builtin_range_element_type(pg_type) {
                if let Some((lower, upper)) = pg_range_literal_bounds(pg_type, &text)? {
                    if matches!(element, "int4" | "int8") {
                        for bound in [lower, upper].into_iter().flatten() {
                            pg_integer_input(&bound, element)?;
                        }
                    }
                }
            }
            parse_pg_canonical_special(pg_type, &text)
                .and_then(|value| {
                    value.ok_or_else(|| PgCanonicalValueError::InvalidSpecialValue {
                        pg_type: pg_type.to_string(),
                        value: text.clone(),
                    })
                })
                .map(|value| match value {
                    PgCanonicalValue::Network(network) => {
                        SqlValue::String(network.to_postgres_text())
                    }
                    PgCanonicalValue::MacAddress(address) => {
                        SqlValue::String(address.to_postgres_text())
                    }
                    PgCanonicalValue::Geometric(geometry) => geometric_sql_value(geometry),
                    PgCanonicalValue::Range(range) => {
                        SqlValue::String(render_range_for_session(&range, pg_type))
                    }
                    PgCanonicalValue::Multirange(ranges) => {
                        SqlValue::String(render_multirange_for_session(&ranges, pg_type))
                    }
                    PgCanonicalValue::TransactionId32(value)
                    | PgCanonicalValue::CommandId(value) => SqlValue::Int(i64::from(value)),
                    PgCanonicalValue::TransactionId64(value) => SqlValue::String(value.to_string()),
                    PgCanonicalValue::TupleId(value) => SqlValue::String(value.to_postgres_text()),
                    PgCanonicalValue::Snapshot(snapshot) => {
                        SqlValue::String(snapshot.to_postgres_text())
                    }
                    _ => SqlValue::String(text.trim().to_string()),
                })
                .map_err(|error| {
                    // A well-formed address with bits beyond the netmask.
                    if pg_type == "cidr"
                        && parse_pg_canonical_special("inet", &text)
                            .is_ok_and(|value| value.is_some())
                    {
                        return SqlError::with_detail(
                            SqlError::InvalidTextRepresentation(format!(
                                "invalid cidr value: \"{text}\""
                            )),
                            "Value has bits set to right of mask.",
                        );
                    }
                    if matches!(pg_type, "xid" | "xid8" | "cid")
                        && transaction_id_overflows(pg_type, &text)
                    {
                        return SqlError::numeric_value_out_of_range(format!(
                            "value \"{text}\" is out of range for type {pg_type}"
                        ));
                    }
                    postgres_range_input_error(pg_type, &text, error)
                })
        }
        "int2vector" | "oidvector" => {
            let text = value.to_cell();
            let canonical = crate::type_codec::canonical_catalog_vector(pg_type, &text)?;
            let PgCanonicalValue::Array(array) = canonical else {
                unreachable!("catalog vectors use canonical array storage")
            };
            Ok(SqlValue::String(
                array
                    .elements
                    .iter()
                    .map(|element| match element {
                        PgCanonicalValue::Int2(value) => value.to_string(),
                        PgCanonicalValue::Oid(value) => value.to_string(),
                        _ => unreachable!("catalog vector element type was validated"),
                    })
                    .collect::<Vec<_>>()
                    .join(" "),
            ))
        }
        "name" => {
            let SqlValue::String(value) = text_value_without_nul(value.to_cell(), pg_type)? else {
                unreachable!("text coercion always returns a string")
            };
            Ok(SqlValue::String(clip_postgres_name(value)))
        }
        "text" | "varchar" | "bpchar" | "refcursor" => {
            let text = match &value {
                SqlValue::Json(value) if pg_type == "text" => postgres_jsonb_text(value),
                _ => value.to_cell(),
            };
            text_value_without_nul(text, pg_type)
        }
        "xml" => {
            let text = value.to_cell();
            text_value_without_nul(crate::normalize_xml(&text)?, pg_type)
        }
        "jsonpath" => {
            let text = value.to_cell();
            let text = crate::normalize_jsonpath(&text).map_err(|error| {
                // PostgreSQL's scanner and grammar errors pass through.
                let message = error.to_string();
                if message.contains("of jsonpath input")
                    || message.contains("invalid input syntax for type jsonpath\nDETAIL")
                    || message.contains("unsupported Unicode escape sequence")
                {
                    error
                } else {
                    SqlError::InvalidTextRepresentation(format!(
                        "invalid input syntax for type jsonpath: \"{text}\""
                    ))
                }
            })?;
            text_value_without_nul(text, pg_type)
        }
        "date" => {
            let text = value.to_cell();
            PgDate::from_postgres_text(&text)
                .map(|date| SqlValue::String(date.to_iso_text()))
                .map_err(|error| postgres_date_input_error(&text, error))
        }
        "time" => {
            let text = value.to_cell();
            PgTime::from_postgres_text(&text)
                .or_else(|error| time_after_date_prefix(&text).ok_or(error))
                .map(|time| SqlValue::String(time.to_iso_text()))
                .map_err(|error| postgres_time_input_error(&text, error))
        }
        "timetz" => {
            let text = value.to_cell();
            PgTimeTz::from_postgres_text(&text, current_timezone_offset_seconds())
                .map(|time| SqlValue::String(time.to_iso_text()))
                .map_err(|error| postgres_timetz_input_error(&text, error))
        }
        "timestamp" => {
            let text = value.to_cell();
            PgTimestamp::from_postgres_text(&text, false)
                .map(|timestamp| SqlValue::String(timestamp.to_iso_text(false)))
                .map_err(|error| postgres_timestamp_input_error(&text, error))
        }
        "timestamptz" => {
            let text = value.to_cell();
            parse_timestamptz(&text)
                .map(|timestamp| SqlValue::String(render_timestamptz(timestamp)))
                .map_err(|error| postgres_timestamptz_input_error(&text, error))
        }
        "uuid" => {
            let text = value.to_cell();
            parse_postgres_uuid(&text)
                .map(format_postgres_uuid)
                .map(SqlValue::String)
                .map_err(|_| SqlError::invalid_text_representation("uuid", format!("\"{text}\"")))
        }
        "tsvector" => PgTsVector::from_postgres_text(&value.to_cell())
            .map(|vector| SqlValue::String(vector.to_postgres_text())),
        "tsquery" => PgTsQuery::from_postgres_text(&value.to_cell()).map(SqlValue::TsQuery),
        other => Err(SqlError::Unsupported(format!(
            "cast to {other} is not supported"
        ))),
    }
}

pub(crate) fn oid_value(value: &SqlValue) -> Result<u32> {
    let value = sql_value_i64(value)
        .ok_or_else(|| SqlError::invalid_text_representation("oid", value.to_cell()))?;
    u32::try_from(value).map_err(|_| SqlError::numeric_value_out_of_range("OID out of range"))
}

pub(crate) fn postgres_time_input_error(value: &str, error: PgCanonicalValueError) -> SqlError {
    if matches!(&error, PgCanonicalValueError::InvalidTimezoneOffset(_)) {
        return SqlError::data_exception(
            "22009",
            format!("time zone displacement out of range: \"{value}\""),
            Some("time".to_string()),
        );
    }
    let message = match &error {
        PgCanonicalValueError::TemporalOverflow(_)
        | PgCanonicalValueError::TemporalFieldOverflow(_)
        | PgCanonicalValueError::InvalidTime(_) => {
            format!("date/time field value out of range: \"{value}\"")
        }
        _ => format!("invalid input syntax for type time: \"{value}\""),
    };
    match error {
        PgCanonicalValueError::TemporalOverflow(_)
        | PgCanonicalValueError::TemporalFieldOverflow(_)
        | PgCanonicalValueError::InvalidTime(_) => {
            SqlError::data_exception("22008", message, Some("time".to_string()))
        }
        _ => SqlError::invalid_datetime_format(message),
    }
}

pub(crate) fn postgres_timetz_input_error(value: &str, error: PgCanonicalValueError) -> SqlError {
    if matches!(&error, PgCanonicalValueError::InvalidTimezoneOffset(_)) {
        return SqlError::data_exception(
            "22009",
            format!("time zone displacement out of range: \"{value}\""),
            Some("timetz".to_string()),
        );
    }
    let message = match &error {
        PgCanonicalValueError::TemporalOverflow(_)
        | PgCanonicalValueError::TemporalFieldOverflow(_)
        | PgCanonicalValueError::InvalidTime(_) => {
            format!("date/time field value out of range: \"{value}\"")
        }
        _ => format!("invalid input syntax for type time with time zone: \"{value}\""),
    };
    match error {
        PgCanonicalValueError::TemporalOverflow(_)
        | PgCanonicalValueError::TemporalFieldOverflow(_)
        | PgCanonicalValueError::InvalidTime(_) => {
            SqlError::data_exception("22008", message, Some("timetz".to_string()))
        }
        _ => SqlError::invalid_datetime_format(message),
    }
}

/// The input errors every date/time type shares: an unknown zone name, and
/// a month/day overflow with PostgreSQL's DateStyle hint.
fn shared_datetime_input_error(value: &str, error: &PgCanonicalValueError) -> Option<SqlError> {
    match error {
        PgCanonicalValueError::InvalidTemporal { kind: "timezone", value: zone } => Some(
            SqlError::invalid_parameter_value(format!("time zone \"{zone}\" not recognized")),
        ),
        PgCanonicalValueError::TemporalFieldOverflow(kind) if kind.ends_with("/md") => {
            Some(SqlError::data_exception(
                "22008",
                format!(
                    "date/time field value out of range: \"{value}\"\nHINT:  Perhaps you need a different \"DateStyle\" setting."
                ),
                None,
            ))
        }
        _ => None,
    }
}

pub(crate) fn postgres_timestamp_input_error(
    value: &str,
    error: PgCanonicalValueError,
) -> SqlError {
    if let Some(error) = shared_datetime_input_error(value, &error) {
        return error;
    }
    if let Some(timezone) = unknown_timestamp_timezone(value) {
        return SqlError::invalid_parameter_value(format!(
            "time zone \"{}\" not recognized",
            timezone.to_ascii_lowercase()
        ));
    }
    let message = match &error {
        PgCanonicalValueError::TemporalOverflow(_)
        | PgCanonicalValueError::TemporalFieldOverflow(_)
        | PgCanonicalValueError::InvalidTime(_) => {
            format!("date/time field value out of range: \"{value}\"")
        }
        _ => format!("invalid input syntax for type timestamp: \"{value}\""),
    };
    match error {
        PgCanonicalValueError::TemporalOverflow(_)
        | PgCanonicalValueError::TemporalFieldOverflow(_)
        | PgCanonicalValueError::InvalidTime(_) => {
            SqlError::data_exception("22008", message, Some("timestamp".to_string()))
        }
        _ => SqlError::invalid_datetime_format(message),
    }
}

pub(crate) fn postgres_timestamptz_input_error(
    value: &str,
    error: PgCanonicalValueError,
) -> SqlError {
    if let Some(error) = shared_datetime_input_error(value, &error) {
        return error;
    }
    if let Some(timezone) = unknown_timestamp_timezone(value) {
        return SqlError::invalid_parameter_value(format!(
            "time zone \"{}\" not recognized",
            timezone.to_ascii_lowercase()
        ));
    }
    let message = match &error {
        PgCanonicalValueError::TemporalOverflow(_)
        | PgCanonicalValueError::TemporalFieldOverflow(_)
        | PgCanonicalValueError::InvalidTime(_) => {
            format!("date/time field value out of range: \"{value}\"")
        }
        PgCanonicalValueError::InvalidTimezoneOffset(_) => {
            format!("time zone displacement out of range: \"{value}\"")
        }
        _ => format!("invalid input syntax for type timestamp with time zone: \"{value}\""),
    };
    match error {
        PgCanonicalValueError::InvalidTimezoneOffset(_) => {
            SqlError::data_exception("22009", message, Some("timestamptz".to_string()))
        }
        PgCanonicalValueError::TemporalOverflow(_)
        | PgCanonicalValueError::TemporalFieldOverflow(_)
        | PgCanonicalValueError::InvalidTime(_) => {
            SqlError::data_exception("22008", message, Some("timestamptz".to_string()))
        }
        _ => SqlError::invalid_datetime_format(message),
    }
}

pub(crate) fn postgres_interval_input_error(value: &str, error: PgCanonicalValueError) -> SqlError {
    match error {
        PgCanonicalValueError::IntervalOutOfRange => {
            SqlError::data_exception("22008", "interval out of range", None)
        }
        PgCanonicalValueError::TemporalOverflow(_)
        | PgCanonicalValueError::TemporalFieldOverflow(_) => SqlError::data_exception(
            "22015",
            format!("interval field value out of range: \"{value}\""),
            None,
        ),
        _ => SqlError::invalid_datetime_format(format!(
            "invalid input syntax for type interval: \"{value}\""
        )),
    }
}

pub(crate) fn parse_postgres_interval_with_typmod(
    input: &str,
    fields: Option<&str>,
    precision: Option<u8>,
) -> Result<PgInterval> {
    PgInterval::from_postgres_text_with_field_range(input, fields)
        .map_err(|error| postgres_interval_input_error(input, error))?
        .with_typmod(fields, precision)
        .map_err(|error| match error {
            PgCanonicalValueError::TemporalOverflow("interval") => {
                SqlError::data_exception("22008", "interval out of range", None)
            }
            _ => postgres_interval_input_error(input, error),
        })
}

pub(crate) fn unknown_timestamp_timezone(value: &str) -> Option<&str> {
    let (timestamp, candidate) = value.trim().rsplit_once(char::is_whitespace)?;
    // A plain word that is no known abbreviation is a syntax error in
    // PostgreSQL; only zone-name shapes report an unrecognized zone.
    if !candidate
        .chars()
        .any(|character| character.is_ascii_alphabetic() || character == '/')
        || candidate
            .chars()
            .all(|character| character.is_ascii_alphabetic())
        || validate_timezone_name(candidate)
        || PgTimestamp::from_postgres_text(timestamp.trim_end(), false).is_err()
    {
        return None;
    }
    Some(candidate)
}

pub(crate) fn postgres_date_input_error(value: &str, error: PgCanonicalValueError) -> SqlError {
    if let Some(error) = shared_datetime_input_error(value, &error) {
        return error;
    }
    let message = match &error {
        PgCanonicalValueError::TemporalOverflow(_) => format!("date out of range: \"{value}\""),
        PgCanonicalValueError::TemporalFieldOverflow(_) => {
            format!("date/time field value out of range: \"{value}\"")
        }
        _ => format!("invalid input syntax for type date: \"{value}\""),
    };
    match error {
        PgCanonicalValueError::TemporalOverflow(_)
        | PgCanonicalValueError::TemporalFieldOverflow(_) => {
            SqlError::data_exception("22008", message, Some("date".to_string()))
        }
        _ => SqlError::invalid_datetime_format(message),
    }
}

pub(crate) fn postgres_range_input_error(
    pg_type: &str,
    value: &str,
    error: PgCanonicalValueError,
) -> SqlError {
    match error {
        PgCanonicalValueError::InvalidRangeBounds => SqlError::data_exception(
            "22000",
            "range lower bound must be less than or equal to range upper bound",
            Some(pg_type.to_string()),
        ),
        PgCanonicalValueError::RangeCanonicalOverflow(kind) => SqlError::data_exception(
            "22003",
            format!("{kind} out of range"),
            Some(pg_type.to_string()),
        ),
        PgCanonicalValueError::MacAddressOctetOutOfRange => SqlError::numeric_value_out_of_range(
            format!("invalid octet value in \"macaddr\" value: \"{value}\""),
        ),
        PgCanonicalValueError::FloatOverflow(value) => SqlError::numeric_value_out_of_range(
            format!("\"{value}\" is out of range for type double precision"),
        ),
        PgCanonicalValueError::NumericOverflow => SqlError::numeric_value_out_of_range(format!(
            "value \"{value}\" is out of range for type {pg_type}"
        )),
        PgCanonicalValueError::TemporalOverflow(_) => SqlError::data_exception(
            "22008",
            format!("date out of range: \"{value}\""),
            Some(pg_type.to_string()),
        ),
        PgCanonicalValueError::InvalidLineSpecification(_) => {
            SqlError::data_exception("22P02", error.to_string(), Some(pg_type.to_string()))
        }
        _ => SqlError::invalid_text_representation(pg_type, format!("\"{value}\"")),
    }
}

pub(crate) fn clip_postgres_name(mut value: String) -> String {
    const MAX_NAME_BYTES: usize = 63;
    if value.len() <= MAX_NAME_BYTES {
        return value;
    }
    let mut end = MAX_NAME_BYTES;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    value.truncate(end);
    value
}

pub(crate) fn text_value_without_nul(value: String, pg_type: &str) -> Result<SqlValue> {
    if value.contains('\0') {
        return Err(SqlError::data_exception(
            "22021",
            "invalid byte sequence for encoding \"UTF8\": 0x00",
            Some(pg_type.to_string()),
        ));
    }
    Ok(SqlValue::String(value))
}

pub(crate) fn cast_value_to_float(value: SqlValue, pg_type: &str) -> Result<SqlValue> {
    let value = match value {
        SqlValue::Int(value) => value as f64,
        SqlValue::Float(value) => value,
        SqlValue::String(value) => parse_postgres_float_input(&value, pg_type)?,
        other => {
            return Err(SqlError::InvalidSql(format!(
                "cannot cast {} to float",
                other.to_cell()
            )));
        }
    };
    if pg_type == "float4" && value.is_finite() {
        let rounded = value as f32;
        // float8 to float4 (float84) reports the arithmetic range error.
        if rounded.is_infinite() {
            return Err(float_arithmetic_out_of_range("overflow"));
        }
        if value != 0.0 && rounded == 0.0 {
            return Err(float_arithmetic_out_of_range("underflow"));
        }
        Ok(SqlValue::Float(f64::from(rounded)))
    } else {
        Ok(SqlValue::Float(value))
    }
}

pub(crate) fn parse_postgres_float_input(value: &str, pg_type: &str) -> Result<f64> {
    let trimmed = value.trim();
    let lowered = trimmed.to_ascii_lowercase();
    let special = match lowered.as_str() {
        "nan" => Some(f64::NAN),
        "infinity" | "+infinity" | "inf" | "+inf" => Some(f64::INFINITY),
        "-infinity" | "-inf" => Some(f64::NEG_INFINITY),
        _ => None,
    };
    if let Some(value) = special {
        return Ok(value);
    }
    // PostgreSQL's messages quote the input as given, spaces included.
    let parsed = trimmed
        .parse::<f64>()
        .map_err(|_| SqlError::DataException {
            sqlstate: "22P02",
            message: format!(
                "invalid input syntax for type {}: \"{value}\"",
                float_type_name(pg_type)
            ),
            data_type: Some(pg_type.to_string()),
        })?;
    if parsed.is_infinite() || parsed == 0.0 && float_input_has_nonzero_digit(trimmed) {
        return Err(float_input_out_of_range(pg_type, value));
    }
    if pg_type == "float4" {
        let rounded = parsed as f32;
        if rounded.is_infinite() || parsed != 0.0 && rounded == 0.0 {
            return Err(float_input_out_of_range(pg_type, value));
        }
    }
    Ok(parsed)
}

pub(crate) fn float_input_has_nonzero_digit(value: &str) -> bool {
    value
        .split_once(['e', 'E'])
        .map(|(mantissa, _)| mantissa)
        .unwrap_or(value)
        .bytes()
        .any(|byte| matches!(byte, b'1'..=b'9'))
}

pub(crate) fn float_type_name(pg_type: &str) -> &'static str {
    if pg_type == "float4" {
        "real"
    } else {
        "double precision"
    }
}

pub(crate) fn float_input_out_of_range(pg_type: &str, value: &str) -> SqlError {
    SqlError::DataException {
        sqlstate: "22003",
        message: format!(
            "\"{value}\" is out of range for type {}",
            float_type_name(pg_type)
        ),
        data_type: Some(pg_type.to_string()),
    }
}

pub(crate) fn integer_out_of_range(pg_type: &str) -> SqlError {
    let (data_type, message) = match pg_type {
        "int2" | "smallint" => ("smallint", "smallint out of range"),
        "int4" | "int" | "integer" => ("integer", "integer out of range"),
        _ => ("bigint", "bigint out of range"),
    };
    SqlError::DataException {
        sqlstate: "22003",
        message: message.to_string(),
        data_type: Some(data_type.to_string()),
    }
}

pub(crate) fn enforce_integer_range(value: i64, pg_type: &str) -> Result<i64> {
    let in_range = match pg_type {
        "int2" | "smallint" => i16::try_from(value).is_ok(),
        "int4" | "int" | "integer" => i32::try_from(value).is_ok(),
        "int8" | "bigint" => true,
        _ => return Ok(value),
    };
    if in_range {
        Ok(value)
    } else {
        Err(integer_out_of_range(pg_type))
    }
}

pub(crate) fn validate_integer_result_types(result: SqlResult) -> Result<SqlResult> {
    for (index, pg_type) in result.column_types.iter().enumerate() {
        let Some(pg_type) = pg_type.as_deref() else {
            continue;
        };
        if !matches!(
            pg_type,
            "int2" | "smallint" | "int4" | "int" | "integer" | "int8" | "bigint"
        ) {
            continue;
        }
        for row in &result.rows {
            let Some(SqlValue::Int(value)) = row.get(index) else {
                continue;
            };
            enforce_integer_range(*value, pg_type)?;
        }
    }
    Ok(result)
}

pub(crate) fn enforce_integer_value_type(
    value: SqlValue,
    pg_type: Option<&str>,
) -> Result<SqlValue> {
    if let (SqlValue::Int(value), Some(pg_type)) = (&value, pg_type) {
        enforce_integer_range(*value, pg_type)?;
    }
    Ok(value)
}

pub(crate) fn cast_value_to_array(value: SqlValue, element_type: &str) -> Result<SqlValue> {
    cast_value_to_array_with_delimiter(
        value,
        element_type,
        pg_type_delimiter(element_type).unwrap_or(','),
    )
}

pub(crate) fn cast_value_to_array_with_delimiter(
    value: SqlValue,
    element_type: &str,
    delimiter: char,
) -> Result<SqlValue> {
    let value = match value {
        SqlValue::Json(json) => Ok(SqlValue::into_json_value(json)),
        other => Err(other),
    };
    let (value, lower_bounds) = match value {
        Ok(value @ JsonValue::Array(_)) => (value, None),
        Ok(JsonValue::Object(mut object)) => {
            let input = object
                .remove("$bicdb_array_input")
                .and_then(|value| value.as_object().cloned())
                .ok_or_else(|| {
                    SqlError::InvalidTextRepresentation(format!(
                        "cannot cast JSON object to {element_type}[]"
                    ))
                })?;
            let lower_bounds = input
                .get("lower_bounds")
                .cloned()
                .and_then(|value| serde_json::from_value::<Vec<i32>>(value).ok())
                .ok_or_else(|| invalid_array_text("internal array lower bounds"))?;
            let value = input
                .get("value")
                .cloned()
                .filter(JsonValue::is_array)
                .ok_or_else(|| invalid_array_text("internal array value"))?;
            (value, Some(lower_bounds))
        }
        Err(SqlValue::String(value)) => {
            let parsed = parse_pg_array_value_with_delimiter(&value, delimiter)?;
            (parsed.value, parsed.lower_bounds)
        }
        other => {
            let other = match other {
                Ok(json) => SqlValue::json(json),
                Err(value) => value,
            };
            return Err(SqlError::InvalidTextRepresentation(format!(
                "cannot cast {} to {element_type}[]",
                other.to_cell()
            )));
        }
    };
    let casted = cast_array_json(value, element_type)?;
    if let Some(lower_bounds) = lower_bounds {
        return Ok(SqlValue::json(
            serde_json::json!({
                "$bicdb_array_input": {
                    "lower_bounds": lower_bounds,
                    "value": casted,
                }
            })
            .into(),
        ));
    }
    Ok(SqlValue::Json(casted.into()))
}

pub(crate) fn parse_array_literal(value: &str) -> Result<Vec<JsonValue>> {
    match parse_pg_array_value(value)?.value {
        JsonValue::Array(values) => Ok(values),
        _ => unreachable!("array parser always returns an array"),
    }
}

pub(crate) struct ParsedPgArray {
    pub(crate) value: JsonValue,
    pub(crate) lower_bounds: Option<Vec<i32>>,
}

pub(crate) fn parse_pg_array_value(value: &str) -> Result<ParsedPgArray> {
    parse_pg_array_value_with_delimiter(value, ',')
}

pub(crate) fn parse_pg_array_value_with_delimiter(
    value: &str,
    delimiter: char,
) -> Result<ParsedPgArray> {
    if !delimiter.is_ascii() || matches!(delimiter, '{' | '}' | '"' | '\\') {
        return Err(SqlError::InvalidSql(
            "array delimiter must be a safe single-byte character".to_string(),
        ));
    }
    let trimmed = value.trim();
    if trimmed.starts_with('[') && !trimmed.contains('=') {
        let parsed: JsonValue = serde_json::from_str(trimmed).map_err(|error| {
            SqlError::InvalidTextRepresentation(format!(
                "invalid input syntax for array: \"{value}\": {error}"
            ))
        })?;
        return match parsed {
            value @ JsonValue::Array(_) => Ok(ParsedPgArray {
                value,
                lower_bounds: None,
            }),
            _ => Err(SqlError::InvalidTextRepresentation(format!(
                "invalid input syntax for array: \"{value}\""
            ))),
        };
    }
    let (literal, lower_bounds, declared_lengths) = parse_array_dimensions(trimmed, value)?;
    let mut parser = PgArrayLiteralParser::new(literal, value, delimiter as u8);
    let parsed = parser.parse_array()?;
    parser.finish()?;
    let actual = array_json_dimensions(&parsed).ok_or_else(|| invalid_array_text(value))?;
    if actual.len() > 6 {
        return Err(SqlError::data_exception(
            "54000",
            "number of array dimensions exceeds the maximum allowed (6)",
            None,
        ));
    }
    if let Some(declared_lengths) = declared_lengths {
        if actual != declared_lengths {
            return Err(SqlError::InvalidTextRepresentation(format!(
                "array dimensions {:?} do not match array contents {:?}",
                declared_lengths, actual
            )));
        }
    }
    Ok(ParsedPgArray {
        value: parsed,
        lower_bounds,
    })
}

pub(crate) fn cast_array_json(value: JsonValue, element_type: &str) -> Result<JsonValue> {
    if element_type == "vector" {
        return cast_vector_array_json(value);
    }
    match value {
        JsonValue::Array(values) => values
            .into_iter()
            .map(|value| cast_array_json(value, element_type))
            .collect::<Result<Vec<_>>>()
            .map(JsonValue::Array),
        JsonValue::Null => Ok(JsonValue::Null),
        value if element_type == "record" && pg_composite_from_array_json(&value).is_some() => {
            Ok(value)
        }
        value => {
            cast_value_to_pg_type(json_to_sql_value(&value), element_type).map(sql_value_to_json)
        }
    }
}

pub(crate) fn cast_vector_array_json(value: JsonValue) -> Result<JsonValue> {
    match value {
        JsonValue::Array(values)
            if !values.is_empty() && values.iter().all(JsonValue::is_number) =>
        {
            let vector = sql_value_to_vector(&SqlValue::Json(JsonValue::Array(values).into()))?;
            Ok(JsonValue::String(vector_json(&vector).to_string()))
        }
        JsonValue::Array(values) => values
            .into_iter()
            .map(cast_vector_array_json)
            .collect::<Result<Vec<_>>>()
            .map(JsonValue::Array),
        JsonValue::Null => Ok(JsonValue::Null),
        value => {
            let vector = sql_value_to_vector(&json_to_sql_value(&value))?;
            Ok(JsonValue::String(vector_json(&vector).to_string()))
        }
    }
}

pub(crate) fn parse_array_dimensions<'a>(
    mut value: &'a str,
    original: &str,
) -> Result<(&'a str, Option<Vec<i32>>, Option<Vec<usize>>)> {
    if !value.starts_with('[') {
        return Ok((value, None, None));
    }
    let mut lower_bounds = Vec::new();
    let mut lengths = Vec::new();
    while value.starts_with('[') {
        let end = value
            .find(']')
            .ok_or_else(|| invalid_array_text(original))?;
        let dimension = &value[1..end];
        let (lower, upper) = dimension
            .split_once(':')
            .ok_or_else(|| invalid_array_text(original))?;
        let lower = lower
            .parse::<i32>()
            .map_err(|_| invalid_array_text(original))?;
        let upper = upper
            .parse::<i32>()
            .map_err(|_| invalid_array_text(original))?;
        if upper < lower {
            return Err(SqlError::data_exception(
                "2202E",
                "upper bound cannot be less than lower bound",
                None,
            ));
        }
        if upper == i32::MAX {
            return Err(SqlError::data_exception(
                "54000",
                format!("array upper bound is too large: {upper}"),
                None,
            ));
        }
        let length = usize::try_from(i64::from(upper) - i64::from(lower) + 1)
            .map_err(|_| invalid_array_text(original))?;
        lower_bounds.push(lower);
        lengths.push(length);
        value = &value[end + 1..];
    }
    value = value
        .strip_prefix('=')
        .ok_or_else(|| invalid_array_text(original))?;
    Ok((value, Some(lower_bounds), Some(lengths)))
}

pub(crate) fn array_json_dimensions(value: &JsonValue) -> Option<Vec<usize>> {
    let JsonValue::Array(values) = value else {
        return Some(Vec::new());
    };
    if values.is_empty() {
        return Some(Vec::new());
    }
    let child = array_json_dimensions(&values[0])?;
    if values
        .iter()
        .skip(1)
        .any(|value| array_json_dimensions(value).as_ref() != Some(&child))
    {
        return None;
    }
    let mut dimensions = Vec::with_capacity(child.len() + 1);
    dimensions.push(values.len());
    dimensions.extend(child);
    Some(dimensions)
}

pub(crate) fn invalid_array_text(value: &str) -> SqlError {
    SqlError::InvalidTextRepresentation(format!("invalid input syntax for array: \"{value}\""))
}

pub(crate) struct PgArrayLiteralParser<'a> {
    value: &'a str,
    original: &'a str,
    position: usize,
    delimiter: u8,
}

impl<'a> PgArrayLiteralParser<'a> {
    pub(crate) fn new(value: &'a str, original: &'a str, delimiter: u8) -> Self {
        Self {
            value,
            original,
            position: 0,
            delimiter,
        }
    }

    pub(crate) fn parse_array(&mut self) -> Result<JsonValue> {
        if self.next() != Some(b'{') {
            return Err(invalid_array_text(self.original));
        }
        let mut values = Vec::new();
        self.skip_whitespace();
        if self.peek() == Some(b'}') {
            self.position += 1;
            return Ok(JsonValue::Array(values));
        }
        loop {
            self.skip_whitespace();
            let value = if self.peek() == Some(b'{') {
                self.parse_array()?
            } else {
                self.parse_element()?
            };
            values.push(value);
            self.skip_whitespace();
            match self.next() {
                Some(delimiter) if delimiter == self.delimiter => {}
                Some(b'}') => break,
                _ => return Err(invalid_array_text(self.original)),
            }
        }
        Ok(JsonValue::Array(values))
    }

    pub(crate) fn parse_element(&mut self) -> Result<JsonValue> {
        if self.peek() == Some(b'"') {
            self.position += 1;
            let mut output = Vec::new();
            loop {
                match self.next() {
                    Some(b'"') => {
                        return String::from_utf8(output)
                            .map(JsonValue::String)
                            .map_err(|_| invalid_array_text(self.original));
                    }
                    Some(b'\\') => output.push(
                        self.next()
                            .ok_or_else(|| invalid_array_text(self.original))?,
                    ),
                    Some(byte) => output.push(byte),
                    None => return Err(invalid_array_text(self.original)),
                }
            }
        }
        let start = self.position;
        while self
            .peek()
            .is_some_and(|byte| byte != self.delimiter && byte != b'}')
        {
            self.position += 1;
        }
        let token = self.value[start..self.position].trim();
        if token.is_empty() {
            return Err(invalid_array_text(self.original));
        }
        if token.eq_ignore_ascii_case("null") {
            Ok(JsonValue::Null)
        } else {
            Ok(JsonValue::String(token.to_string()))
        }
    }

    pub(crate) fn finish(&self) -> Result<()> {
        if self.position == self.value.len() {
            Ok(())
        } else {
            Err(invalid_array_text(self.original))
        }
    }

    pub(crate) fn peek(&self) -> Option<u8> {
        self.value.as_bytes().get(self.position).copied()
    }

    pub(crate) fn next(&mut self) -> Option<u8> {
        let byte = self.peek()?;
        self.position += 1;
        Some(byte)
    }

    pub(crate) fn skip_whitespace(&mut self) {
        while self.peek().is_some_and(|byte| byte.is_ascii_whitespace()) {
            self.position += 1;
        }
    }
}

pub(crate) fn is_valid_numeric_text(value: &str) -> bool {
    matches!(
        PgNumeric::from_postgres_text(value),
        Ok(PgNumeric::Finite { .. })
    )
}

pub(crate) fn select_expr_column_name(expr: &Expr) -> String {
    match expr {
        Expr::Identifier(ident)
            if ident.quote_style.is_none()
                && ident.value.eq_ignore_ascii_case("current_catalog") =>
        {
            "current_catalog".to_string()
        }
        Expr::Identifier(ident) => ident.value.clone(),
        Expr::CompoundFieldAccess { access_chain, .. } => access_chain
            .last()
            .and_then(|access| match access {
                AccessExpr::Dot(Expr::Identifier(ident)) => Some(ident.value.clone()),
                _ => None,
            })
            .unwrap_or_else(|| "?column?".to_string()),
        Expr::TypedString(value) => typed_literal_column_name(&value.data_type),
        Expr::Array(_) => "array".to_string(),
        // PostgreSQL names these by the function they call.
        Expr::AtTimeZone { .. } => "timezone".to_string(),
        Expr::Extract { .. } => "extract".to_string(),
        Expr::BinaryOp {
            op: sqlparser::ast::BinaryOperator::Overlaps,
            ..
        } => "overlaps".to_string(),
        Expr::Function(function)
            if object_name(&function.name).is_ok_and(|name| {
                name.eq_ignore_ascii_case("bicdb_is_json")
                    || name
                        .to_ascii_lowercase()
                        .starts_with("bicdb_json_array_query_")
            }) =>
        {
            if object_name(&function.name).is_ok_and(|name| {
                name.to_ascii_lowercase()
                    .starts_with("bicdb_json_array_query_")
            }) {
                "json_array".to_string()
            } else {
                "?column?".to_string()
            }
        }
        Expr::Function(function) if is_current_catalog_keyword(function) => {
            "current_catalog".into()
        }
        Expr::Function(function) => postgres_function_column_name(function),
        Expr::Cast {
            expr, data_type, ..
        } => {
            let inner = select_expr_column_name(expr);
            if inner == "?column?" || cast_originates_from_literal(expr) {
                typed_literal_column_name(data_type)
            } else {
                inner
            }
        }
        other => postgres_other_column_name(other),
    }
}

/// PostgreSQL's output name (FigureColname) for expressions the specific
/// rules above do not name: `case`, `exists`, `row`, a scalar subquery's
/// column, the SQL-syntax functions, and `?column?` for operators and
/// literals.
pub(crate) fn postgres_other_column_name(expr: &Expr) -> String {
    postgres_figure_column_name(expr)
        .map(|(name, _)| name)
        .unwrap_or_else(|| "?column?".to_string())
}

/// (name, strength): 2 for a real name, 1 for a fallback word such as a
/// cast's type name or `case`.
pub(crate) fn postgres_figure_column_name(expr: &Expr) -> Option<(String, u8)> {
    match expr {
        Expr::Identifier(ident) => Some((ident.value.clone(), 2)),
        Expr::CompoundIdentifier(parts) => parts.last().map(|part| (part.value.clone(), 2)),
        Expr::Nested(inner) | Expr::Collate { expr: inner, .. } => {
            postgres_figure_column_name(inner)
        }
        Expr::Cast {
            expr, data_type, ..
        } => match postgres_figure_column_name(expr) {
            Some((name, 2)) if !cast_originates_from_literal(expr) => Some((name, 2)),
            _ => Some((typed_literal_column_name(data_type), 1)),
        },
        Expr::TypedString(value) => Some((typed_literal_column_name(&value.data_type), 1)),
        Expr::Function(_) | Expr::Array(_) | Expr::CompoundFieldAccess { .. } => {
            let name = select_expr_column_name(expr);
            (name != "?column?").then_some((name, 2))
        }
        Expr::Case { else_result, .. } => {
            match else_result.as_deref().and_then(postgres_figure_column_name) {
                Some((name, 2)) => Some((name, 2)),
                _ => Some(("case".to_string(), 1)),
            }
        }
        Expr::Exists { .. } => Some(("exists".to_string(), 2)),
        Expr::Subquery(query) => postgres_output_names(query)
            .and_then(|names| names.into_iter().next())
            .filter(|name| name != "?column?")
            .map(|name| (name, 2)),
        Expr::Tuple(_) => Some(("row".to_string(), 2)),
        Expr::Interval(_) => Some(("interval".to_string(), 1)),
        Expr::Extract { .. } => Some(("extract".to_string(), 2)),
        Expr::Substring { shorthand, .. } => Some((
            if *shorthand { "substr" } else { "substring" }.to_string(),
            2,
        )),
        Expr::Position { .. } => Some(("position".to_string(), 2)),
        Expr::Overlay { .. } => Some(("overlay".to_string(), 2)),
        Expr::Trim { .. } => Some(("btrim".to_string(), 2)),
        Expr::Ceil { .. } => Some(("ceil".to_string(), 2)),
        Expr::Floor { .. } => Some(("floor".to_string(), 2)),
        Expr::AtTimeZone { .. } => Some(("timezone".to_string(), 2)),
        _ => None,
    }
}

/// PostgreSQL's names for a select list's output columns, when the list has
/// no wildcards.
pub(crate) fn postgres_output_names(query: &Query) -> Option<Vec<String>> {
    let mut body = query.body.as_ref();
    loop {
        match body {
            SetExpr::Query(inner) => body = inner.body.as_ref(),
            SetExpr::SetOperation { left, .. } => body = left.as_ref(),
            _ => break,
        }
    }
    let SetExpr::Select(select) = body else {
        return None;
    };
    select
        .projection
        .iter()
        .map(|item| match item {
            SelectItem::ExprWithAlias { alias, .. } => Some(alias.value.clone()),
            SelectItem::UnnamedExpr(expr) => Some(postgres_other_column_name(expr)),
            _ => None,
        })
        .collect()
}

pub(crate) fn row_expr_column_name(expr: &Expr) -> String {
    match expr {
        // Match SELECT without FROM: a literal's value is never its SQL name.
        // In particular, dots inside text must not become binding qualifiers.
        Expr::Value(_) => "?column?".to_string(),
        Expr::Identifier(ident) => ident.value.clone(),
        Expr::CompoundIdentifier(idents) => idents
            .last()
            .map(|ident| ident.value.clone())
            .unwrap_or_else(|| "?column?".to_string()),
        Expr::CompoundFieldAccess { access_chain, .. } => access_chain
            .last()
            .and_then(|access| match access {
                AccessExpr::Dot(Expr::Identifier(ident)) => Some(ident.value.clone()),
                _ => None,
            })
            .unwrap_or_else(|| "?column?".to_string()),
        Expr::Function(function)
            if object_name(&function.name).is_ok_and(|name| {
                name.eq_ignore_ascii_case("bicdb_is_json")
                    || name
                        .to_ascii_lowercase()
                        .starts_with("bicdb_json_array_query_")
            }) =>
        {
            if object_name(&function.name).is_ok_and(|name| {
                name.to_ascii_lowercase()
                    .starts_with("bicdb_json_array_query_")
            }) {
                "json_array".to_string()
            } else {
                "?column?".to_string()
            }
        }
        Expr::TypedString(value) => typed_literal_column_name(&value.data_type),
        Expr::Array(_) => "array".to_string(),
        // PostgreSQL names these by the function they call.
        Expr::AtTimeZone { .. } => "timezone".to_string(),
        Expr::Extract { .. } => "extract".to_string(),
        Expr::BinaryOp {
            op: sqlparser::ast::BinaryOperator::Overlaps,
            ..
        } => "overlaps".to_string(),
        Expr::Function(function) => postgres_function_column_name(function),
        Expr::Cast {
            expr, data_type, ..
        } => {
            let inner = row_expr_column_name(expr);
            if inner == "?column?" || cast_originates_from_literal(expr) {
                typed_literal_column_name(data_type)
            } else {
                inner
            }
        }
        Expr::Nested(expr) => row_expr_column_name(expr),
        // Oracle names an unaliased expression by its text.
        other if crate::oracle::simple_case::enabled() => other.to_string(),
        other => postgres_other_column_name(other),
    }
}

pub(crate) fn cast_originates_from_literal(expr: &Expr) -> bool {
    match expr {
        Expr::Value(_) | Expr::TypedString(_) => true,
        Expr::Cast { expr, .. } | Expr::Nested(expr) | Expr::UnaryOp { expr, .. } => {
            cast_originates_from_literal(expr)
        }
        _ => false,
    }
}

pub(crate) fn typed_literal_column_name(data_type: &DataType) -> String {
    pg_type_from_data_type(data_type)
        .map(|(pg_type, _)| pg_type.trim_end_matches("[]").to_string())
        .unwrap_or_else(|_| {
            data_type
                .to_string()
                .trim_end_matches("[]")
                .rsplit('.')
                .next()
                .unwrap_or("?column?")
                .trim_matches('"')
                .to_string()
        })
}

fn postgres_function_column_name(function: &Function) -> String {
    let Ok(name) = object_name(&function.name) else {
        return "?column?".into();
    };
    // The VARIADIC compatibility rewrite stores the original function name as
    // the wrapper's first argument.
    if name == "bicdb_variadic_call" {
        if let FunctionArguments::List(list) = &function.args {
            if let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(value)))) =
                list.args.first()
            {
                if let Value::SingleQuotedString(target) = &value.value {
                    return postgres_xml_function_column_name(target);
                }
            }
        }
    }
    postgres_xml_function_column_name(&name)
}

pub(crate) fn postgres_xml_function_column_name(name: &str) -> String {
    match name
        .rsplit('.')
        .next()
        .unwrap_or(name)
        .to_ascii_lowercase()
        .as_str()
    {
        "bicdb_xmlparse_content" | "bicdb_xmlparse_document" => "xmlparse".to_string(),
        "bicdb_xmlserialize_content" | "bicdb_xmlserialize_document" => "xmlserialize".to_string(),
        "bicdb_xmlexists" => "xmlexists".to_string(),
        "bicdb_xml_is_document" | "bicdb_xml_is_not_document" => "?column?".to_string(),
        "bicdb_xmlelement" => "xmlelement".to_string(),
        "bicdb_xmlpi" => "xmlpi".to_string(),
        "bicdb_xmlroot" => "xmlroot".to_string(),
        "bicdb_json_value" => "json_value".to_string(),
        "bicdb_json_query" => "json_query".to_string(),
        "bicdb_json_exists" => "json_exists".to_string(),
        other => other.to_string(),
    }
}

pub(crate) fn sql_value_to_json_ref(value: &SqlValue) -> JsonValue {
    match value {
        SqlValue::OracleLob(value) => JsonValue::String(value.to_cell()),
        SqlValue::Null => JsonValue::Null,
        SqlValue::Bool(value) => JsonValue::Bool(*value),
        SqlValue::Int(value) => JsonValue::from(*value),
        SqlValue::Float(value) => JsonValue::from(*value),
        SqlValue::String(value) => {
            serde_json::from_str(value).unwrap_or_else(|_| JsonValue::String(value.clone()))
        }
        SqlValue::TsQuery(value) => JsonValue::String(value.to_postgres_text()),
        SqlValue::JsonText(value) => value.parsed().clone(),
        SqlValue::Json(value) => (**value).clone(),
        SqlValue::Geometry(value) => value.to_geojson_value(),
        SqlValue::PgGeometric(value) => JsonValue::String(value.to_postgres_text()),
        SqlValue::Composite(value) => JsonValue::Object(
            value
                .fields
                .iter()
                .map(|field| (field.name.clone(), sql_value_to_json_ref(&field.value)))
                .collect(),
        ),
    }
}

pub(crate) fn json_contains(left: &JsonValue, right: &JsonValue) -> Result<bool> {
    Ok(match (left, right) {
        (JsonValue::Object(left), JsonValue::Object(right)) => right.iter().all(|(key, value)| {
            left.get(key)
                .is_some_and(|left_value| json_contains_nested(left_value, value))
        }),
        (JsonValue::Array(left), JsonValue::Array(right)) => right.iter().all(|right_value| {
            left.iter().any(|left_value| match right_value {
                JsonValue::Array(_) | JsonValue::Object(_) => {
                    json_contains(left_value, right_value).unwrap_or(false)
                }
                _ => json_values_equal(left_value, right_value),
            })
        }),
        // PostgreSQL's one structural exception: an array can contain a
        // primitive scalar, but only when that scalar is a direct element.
        (JsonValue::Array(left), right) if !right.is_array() && !right.is_object() => left
            .iter()
            .any(|left_value| json_values_equal(left_value, right)),
        _ => json_values_equal(left, right),
    })
}

pub(crate) fn json_contains_nested(left: &JsonValue, right: &JsonValue) -> bool {
    match (left, right) {
        (JsonValue::Object(_), JsonValue::Object(_))
        | (JsonValue::Array(_), JsonValue::Array(_)) => json_contains(left, right).unwrap_or(false),
        _ => json_values_equal(left, right),
    }
}

pub(crate) fn json_values_equal(left: &JsonValue, right: &JsonValue) -> bool {
    match (left, right) {
        (JsonValue::Number(left), JsonValue::Number(right)) => {
            canonical_json_number(left) == canonical_json_number(right)
        }
        (JsonValue::Array(left), JsonValue::Array(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right)
                    .all(|(left, right)| json_values_equal(left, right))
        }
        (JsonValue::Object(left), JsonValue::Object(right)) => {
            left.len() == right.len()
                && left.iter().all(|(key, left)| {
                    right
                        .get(key)
                        .is_some_and(|right| json_values_equal(left, right))
                })
        }
        _ => left == right,
    }
}

pub(crate) fn jsonb_value_ordering(left: &JsonValue, right: &JsonValue) -> Ordering {
    pub(crate) fn scalar_rank(value: &JsonValue) -> Option<u8> {
        match value {
            JsonValue::Null => Some(0),
            JsonValue::String(_) => Some(1),
            JsonValue::Number(_) => Some(2),
            JsonValue::Bool(_) => Some(3),
            JsonValue::Array(_) | JsonValue::Object(_) => None,
        }
    }

    pub(crate) fn number_ordering(
        left: &serde_json::Number,
        right: &serde_json::Number,
    ) -> Ordering {
        let (left_negative, left_digits, left_exponent) = canonical_json_number(left);
        let (right_negative, right_digits, right_exponent) = canonical_json_number(right);
        if left_digits == "0" || right_digits == "0" {
            return match (left_digits == "0", right_digits == "0") {
                (true, true) => Ordering::Equal,
                (true, false) => {
                    if right_negative {
                        Ordering::Greater
                    } else {
                        Ordering::Less
                    }
                }
                (false, true) => {
                    if left_negative {
                        Ordering::Less
                    } else {
                        Ordering::Greater
                    }
                }
                (false, false) => unreachable!(),
            };
        }
        if left_negative != right_negative {
            return if left_negative {
                Ordering::Less
            } else {
                Ordering::Greater
            };
        }

        let left_order = SignedDecimalInteger::parse(&left_exponent).add(
            SignedDecimalInteger::from_offset(false, left_digits.len().saturating_sub(1)),
        );
        let right_order = SignedDecimalInteger::parse(&right_exponent).add(
            SignedDecimalInteger::from_offset(false, right_digits.len().saturating_sub(1)),
        );
        let magnitude = left_order.cmp(&right_order).then_with(|| {
            let width = left_digits.len().max(right_digits.len());
            left_digits
                .bytes()
                .chain(std::iter::repeat(b'0'))
                .take(width)
                .cmp(
                    right_digits
                        .bytes()
                        .chain(std::iter::repeat(b'0'))
                        .take(width),
                )
        });
        if left_negative {
            magnitude.reverse()
        } else {
            magnitude
        }
    }

    pub(crate) fn object_entries(
        value: &serde_json::Map<String, JsonValue>,
    ) -> Vec<(&str, &JsonValue)> {
        let mut entries = value
            .iter()
            .map(|(key, value)| (key.as_str(), value))
            .collect::<Vec<_>>();
        entries.sort_unstable_by(|(left, _), (right, _)| {
            left.len()
                .cmp(&right.len())
                .then_with(|| left.as_bytes().cmp(right.as_bytes()))
        });
        entries
    }

    match (left, right) {
        (JsonValue::Array(left), JsonValue::Array(right)) => {
            left.len().cmp(&right.len()).then_with(|| {
                left.iter()
                    .zip(right)
                    .map(|(left, right)| jsonb_value_ordering(left, right))
                    .find(|ordering| *ordering != Ordering::Equal)
                    .unwrap_or(Ordering::Equal)
            })
        }
        (JsonValue::Object(left), JsonValue::Object(right)) => {
            left.len().cmp(&right.len()).then_with(|| {
                object_entries(left)
                    .into_iter()
                    .zip(object_entries(right))
                    .find_map(|((left_key, left_value), (right_key, right_value))| {
                        let ordering = left_key
                            .as_bytes()
                            .cmp(right_key.as_bytes())
                            .then_with(|| jsonb_value_ordering(left_value, right_value));
                        (ordering != Ordering::Equal).then_some(ordering)
                    })
                    .unwrap_or(Ordering::Equal)
            })
        }
        (JsonValue::Object(_), _) => Ordering::Greater,
        (_, JsonValue::Object(_)) => Ordering::Less,
        (JsonValue::Array(left), _) => {
            if left.is_empty() {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (_, JsonValue::Array(right)) => {
            if right.is_empty() {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (JsonValue::String(left), JsonValue::String(right)) => {
            left.as_bytes().cmp(right.as_bytes())
        }
        (JsonValue::Number(left), JsonValue::Number(right)) => number_ordering(left, right),
        (JsonValue::Bool(left), JsonValue::Bool(right)) => left.cmp(right),
        (JsonValue::Null, JsonValue::Null) => Ordering::Equal,
        (left, right) => scalar_rank(left).cmp(&scalar_rank(right)),
    }
}

pub(crate) fn canonical_json_value_key(value: &JsonValue) -> String {
    pub(crate) fn append(value: &JsonValue, output: &mut String) {
        match value {
            JsonValue::Null => output.push('n'),
            JsonValue::Bool(value) => output.push_str(if *value { "b1" } else { "b0" }),
            JsonValue::Number(value) => {
                let (negative, digits, exponent) = canonical_json_number(value);
                output.push('d');
                output.push(if negative { '-' } else { '+' });
                output.push_str(&digits.len().to_string());
                output.push(':');
                output.push_str(&digits);
                output.push(':');
                output.push_str(&exponent.to_string());
            }
            JsonValue::String(value) => {
                output.push('s');
                output.push_str(&value.len().to_string());
                output.push(':');
                output.push_str(value);
            }
            JsonValue::Array(values) => {
                output.push('a');
                output.push_str(&values.len().to_string());
                output.push('[');
                for value in values {
                    append(value, output);
                }
                output.push(']');
            }
            JsonValue::Object(values) => {
                output.push('o');
                output.push_str(&values.len().to_string());
                output.push('{');
                let mut entries = values.iter().collect::<Vec<_>>();
                entries.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
                for (key, value) in entries {
                    output.push_str(&key.len().to_string());
                    output.push(':');
                    output.push_str(key);
                    append(value, output);
                }
                output.push('}');
            }
        }
    }

    let mut output = String::new();
    append(value, &mut output);
    output
}

/// A deterministic, valid JSON representation for JSONB values used in
/// reversible storage identities. Numeric spellings that PostgreSQL JSONB
/// considers equal produce the same text, including below nested containers.
pub(crate) fn canonical_jsonb_identity_text(value: &JsonValue) -> String {
    pub(crate) fn append(value: &JsonValue, output: &mut String) {
        match value {
            JsonValue::Null => output.push_str("null"),
            JsonValue::Bool(value) => output.push_str(if *value { "true" } else { "false" }),
            JsonValue::Number(value) => {
                let (negative, digits, exponent) = canonical_json_number(value);
                if negative {
                    output.push('-');
                }
                output.push_str(&digits);
                if exponent != "0" {
                    output.push('e');
                    output.push_str(&exponent);
                }
            }
            JsonValue::String(value) => output.push_str(
                &serde_json::to_string(value).expect("serializing a JSON string cannot fail"),
            ),
            JsonValue::Array(values) => {
                output.push('[');
                for (index, value) in values.iter().enumerate() {
                    if index != 0 {
                        output.push(',');
                    }
                    append(value, output);
                }
                output.push(']');
            }
            JsonValue::Object(values) => {
                let mut entries = values.iter().collect::<Vec<_>>();
                entries.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
                output.push('{');
                for (index, (key, value)) in entries.into_iter().enumerate() {
                    if index != 0 {
                        output.push(',');
                    }
                    output.push_str(
                        &serde_json::to_string(key)
                            .expect("serializing a JSON object key cannot fail"),
                    );
                    output.push(':');
                    append(value, output);
                }
                output.push('}');
            }
        }
    }

    let mut output = String::new();
    append(value, &mut output);
    output
}

pub(crate) const JSONB_NUMERIC_MAX_INTEGER_DIGITS: i64 = 131_072;
pub(crate) const JSONB_NUMERIC_MAX_FRACTIONAL_DIGITS: i64 = 16_383;
// PostgreSQL's numeric parser rejects exponents outside PG_INT32_MAX / 2
// before inspecting whether the mantissa is zero.
pub(crate) const JSONB_NUMERIC_MAX_EXPONENT: i64 = 1_073_741_823;

fn require_jsonb_unicode_escapes(input: &str) -> Result<()> {
    // JSON text can preserve an escaped zero. JSONB decodes it into text,
    // which PostgreSQL cannot represent. The lexer distinguishes a real
    // escape from a literal backslash and preserves the input diagnostics.
    if input.contains(r"\u0000") {
        if let Some(error) = super::json_input_errors::pg_json_input_error(input, true) {
            return Err(error);
        }
    }
    Ok(())
}

pub(crate) fn validate_jsonb_numeric_range(value: &JsonValue) -> Result<()> {
    match value {
        JsonValue::Number(number) => validate_jsonb_number(number),
        JsonValue::Array(values) => values.iter().try_for_each(validate_jsonb_numeric_range),
        JsonValue::Object(values) => values.values().try_for_each(validate_jsonb_numeric_range),
        JsonValue::Null | JsonValue::Bool(_) | JsonValue::String(_) => Ok(()),
    }
}

pub(crate) fn validate_jsonb_number(number: &serde_json::Number) -> Result<()> {
    let rendered = number.to_string();
    let unsigned = rendered.strip_prefix('-').unwrap_or(&rendered);
    let (mantissa, exponent) = unsigned
        .split_once(['e', 'E'])
        .map(|(mantissa, exponent)| (mantissa, parse_jsonb_exponent(exponent)))
        .unwrap_or((unsigned, Ok(0)));
    let exponent = exponent?;
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let whole_len = i64::try_from(whole.len()).map_err(|_| jsonb_numeric_range_error())?;
    let fraction_len = i64::try_from(fraction.len()).map_err(|_| jsonb_numeric_range_error())?;

    let display_scale = fraction_len
        .checked_sub(exponent)
        .ok_or_else(jsonb_numeric_range_error)?
        .max(0);
    if display_scale > JSONB_NUMERIC_MAX_FRACTIONAL_DIGITS {
        return Err(jsonb_numeric_range_error());
    }

    let first_nonzero = whole
        .bytes()
        .chain(fraction.bytes())
        .position(|digit| digit != b'0');
    if let Some(first_nonzero) = first_nonzero {
        let decimal_position = whole_len
            .checked_add(exponent)
            .ok_or_else(jsonb_numeric_range_error)?;
        let first_nonzero =
            i64::try_from(first_nonzero).map_err(|_| jsonb_numeric_range_error())?;
        let integer_digits = decimal_position
            .checked_sub(first_nonzero)
            .ok_or_else(jsonb_numeric_range_error)?
            .max(0);
        if integer_digits > JSONB_NUMERIC_MAX_INTEGER_DIGITS {
            return Err(jsonb_numeric_range_error());
        }
    }

    Ok(())
}

pub(crate) fn parse_jsonb_exponent(exponent: &str) -> Result<i64> {
    let (negative, digits) = exponent
        .strip_prefix('-')
        .map(|digits| (true, digits))
        .or_else(|| exponent.strip_prefix('+').map(|digits| (false, digits)))
        .unwrap_or((false, exponent));
    let mut magnitude = 0_i64;
    for digit in digits.bytes() {
        let digit = i64::from(digit - b'0');
        magnitude = magnitude
            .checked_mul(10)
            .and_then(|value| value.checked_add(digit))
            .filter(|value| *value <= JSONB_NUMERIC_MAX_EXPONENT)
            .ok_or_else(jsonb_numeric_range_error)?;
    }
    Ok(if negative { -magnitude } else { magnitude })
}

pub(crate) fn jsonb_numeric_range_error() -> SqlError {
    SqlError::ConstraintViolation {
        sqlstate: "22003",
        message: "value overflows numeric format".to_string(),
        schema: None,
        oracle_code: None,
        unique_origin: None,
        table: None,
        column: None,
        constraint: None,
        detail: None,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SignedDecimalInteger {
    negative: bool,
    magnitude: String,
}

impl SignedDecimalInteger {
    pub(crate) fn parse(value: &str) -> Self {
        let (negative, magnitude) = value
            .strip_prefix('-')
            .map(|magnitude| (true, magnitude))
            .or_else(|| value.strip_prefix('+').map(|magnitude| (false, magnitude)))
            .unwrap_or((false, value));
        Self::normalized(negative, magnitude.to_string())
    }

    pub(crate) fn from_offset(negative: bool, magnitude: usize) -> Self {
        Self::normalized(negative, magnitude.to_string())
    }

    pub(crate) fn normalized(negative: bool, magnitude: String) -> Self {
        let magnitude = magnitude.trim_start_matches('0');
        if magnitude.is_empty() {
            Self {
                negative: false,
                magnitude: "0".to_string(),
            }
        } else {
            Self {
                negative,
                magnitude: magnitude.to_string(),
            }
        }
    }

    pub(crate) fn add(self, other: Self) -> Self {
        if self.negative == other.negative {
            return Self::normalized(
                self.negative,
                add_decimal_magnitudes(&self.magnitude, &other.magnitude),
            );
        }
        match compare_decimal_magnitudes(&self.magnitude, &other.magnitude) {
            Ordering::Greater => Self::normalized(
                self.negative,
                subtract_decimal_magnitudes(&self.magnitude, &other.magnitude),
            ),
            Ordering::Less => Self::normalized(
                other.negative,
                subtract_decimal_magnitudes(&other.magnitude, &self.magnitude),
            ),
            Ordering::Equal => Self::normalized(false, "0".to_string()),
        }
    }

    pub(crate) fn cmp(&self, other: &Self) -> Ordering {
        match (self.negative, other.negative) {
            (true, false) => Ordering::Less,
            (false, true) => Ordering::Greater,
            (false, false) => compare_decimal_magnitudes(&self.magnitude, &other.magnitude),
            (true, true) => compare_decimal_magnitudes(&self.magnitude, &other.magnitude).reverse(),
        }
    }

    pub(crate) fn render(self) -> String {
        if self.negative {
            format!("-{}", self.magnitude)
        } else {
            self.magnitude
        }
    }
}

pub(crate) fn compare_decimal_magnitudes(left: &str, right: &str) -> Ordering {
    left.len()
        .cmp(&right.len())
        .then_with(|| left.as_bytes().cmp(right.as_bytes()))
}

pub(crate) fn add_decimal_magnitudes(left: &str, right: &str) -> String {
    let mut left = left.bytes().rev();
    let mut right = right.bytes().rev();
    let mut output = Vec::with_capacity(left.len().max(right.len()).saturating_add(1));
    let mut carry = 0_u8;
    loop {
        let left = left.next().map(|digit| digit - b'0');
        let right = right.next().map(|digit| digit - b'0');
        if left.is_none() && right.is_none() {
            break;
        }
        let sum = left.unwrap_or(0) + right.unwrap_or(0) + carry;
        output.push(b'0' + sum % 10);
        carry = sum / 10;
    }
    if carry != 0 {
        output.push(b'0' + carry);
    }
    output.reverse();
    String::from_utf8(output).expect("decimal arithmetic emits ASCII digits")
}

pub(crate) fn subtract_decimal_magnitudes(larger: &str, smaller: &str) -> String {
    debug_assert!(compare_decimal_magnitudes(larger, smaller) != Ordering::Less);
    let mut smaller = smaller.bytes().rev();
    let mut borrow = 0_i8;
    let mut output = Vec::with_capacity(larger.len());
    for digit in larger.bytes().rev() {
        let mut digit = (digit - b'0') as i8 - borrow;
        let subtract = smaller
            .next()
            .map(|digit| (digit - b'0') as i8)
            .unwrap_or(0);
        if digit < subtract {
            digit += 10;
            borrow = 1;
        } else {
            borrow = 0;
        }
        output.push(b'0' + (digit - subtract) as u8);
    }
    while output.len() > 1 && output.last() == Some(&b'0') {
        output.pop();
    }
    output.reverse();
    String::from_utf8(output).expect("decimal arithmetic emits ASCII digits")
}

pub(crate) fn canonical_json_number(number: &serde_json::Number) -> (bool, String, String) {
    let rendered = number.to_string();
    let (mantissa, exponent) = rendered.split_once(['e', 'E']).unwrap_or((&rendered, "0"));
    let negative = mantissa.starts_with('-');
    let unsigned = mantissa.strip_prefix(['+', '-']).unwrap_or(mantissa);
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    let mut digits = format!("{whole}{fraction}")
        .trim_start_matches('0')
        .to_string();
    if digits.is_empty() {
        return (false, "0".to_string(), "0".to_string());
    }
    let trailing_zeros = digits
        .bytes()
        .rev()
        .take_while(|digit| *digit == b'0')
        .count();
    digits.truncate(digits.len() - trailing_zeros);
    let exponent_offset = if trailing_zeros >= fraction.len() {
        SignedDecimalInteger::from_offset(false, trailing_zeros - fraction.len())
    } else {
        SignedDecimalInteger::from_offset(true, fraction.len() - trailing_zeros)
    };
    let exponent = SignedDecimalInteger::parse(exponent)
        .add(exponent_offset)
        .render();
    (negative, digits, exponent)
}

#[cfg(test)]
mod jsonb_numeric_tests {
    use super::*;

    pub(crate) fn number(value: &str) -> serde_json::Number {
        serde_json::from_str::<JsonValue>(value)
            .unwrap()
            .as_number()
            .unwrap()
            .clone()
    }

    #[test]
    pub(crate) fn canonical_number_keeps_oversized_exponents_distinct() {
        let huge = number("1e999999999999999999999999");
        let ordinary = number("1");
        assert_ne!(
            canonical_json_number(&huge),
            canonical_json_number(&ordinary)
        );
    }

    #[test]
    pub(crate) fn canonical_number_adjusts_arbitrary_signed_exponents_without_overflow() {
        assert_eq!(
            canonical_json_number(&number("1.20e999999999999999999999999")),
            canonical_json_number(&number("12e999999999999999999999998"))
        );
        assert_eq!(
            canonical_json_number(&number("1e-999999999999999999999999")),
            canonical_json_number(&number("10e-1000000000000000000000000"))
        );
    }
}

pub(crate) fn sql_json_path<'a>(value: &'a SqlValue, path: &[String]) -> Option<&'a JsonValue> {
    match value {
        SqlValue::JsonText(value) => json_path(value.parsed(), path),
        SqlValue::Json(value) => json_path(value, path),
        _ => None,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum JsonPathElement {
    Key(String),
    Index(i64),
    Text(String),
}

impl JsonPathElement {
    pub(crate) fn label(&self) -> String {
        match self {
            Self::Key(key) => key.clone(),
            Self::Index(index) => index.to_string(),
            Self::Text(value) => value.clone(),
        }
    }
}

pub(crate) fn json_operator_path(expr: &Expr) -> Result<Vec<JsonPathElement>> {
    json_operator_path_value(eval_constant_expr(expr)?)
}

pub(crate) fn json_operator_path_value(value: SqlValue) -> Result<Vec<JsonPathElement>> {
    match value {
        SqlValue::String(value) => Ok(vec![JsonPathElement::Key(value)]),
        SqlValue::Int(value) => Ok(vec![JsonPathElement::Index(value)]),
        other => Err(SqlError::Unsupported(format!(
            "unsupported JSON path expression {}",
            other.to_cell()
        ))),
    }
}

pub(crate) fn json_access_path(path: &sqlparser::ast::JsonPath) -> Result<Vec<JsonPathElement>> {
    path.path
        .iter()
        .map(|part| match part {
            sqlparser::ast::JsonPathElem::Dot { key, .. } => Ok(JsonPathElement::Key(key.clone())),
            sqlparser::ast::JsonPathElem::Bracket { key }
            | sqlparser::ast::JsonPathElem::ColonBracket { key } => {
                let mut elements = json_operator_path(key)?;
                elements
                    .pop()
                    .ok_or_else(|| SqlError::Unsupported("empty JSON path expression".to_string()))
            }
        })
        .collect()
}

pub(crate) fn sql_json_lookup_path<'a>(
    value: &'a SqlValue,
    path: &[JsonPathElement],
) -> Option<&'a JsonValue> {
    match value {
        SqlValue::JsonText(value) => json_lookup_path(value.parsed(), path),
        SqlValue::Json(value) => json_lookup_path(value, path),
        _ => None,
    }
}

pub(crate) fn json_lookup_path<'a>(
    value: &'a JsonValue,
    path: &[JsonPathElement],
) -> Option<&'a JsonValue> {
    let mut current = value;
    for element in path {
        current = match element {
            JsonPathElement::Key(key) => current.as_object()?.get(key)?,
            JsonPathElement::Index(index) => {
                let values = current.as_array()?;
                values.get(json_array_index(values.len(), *index)?)?
            }
            JsonPathElement::Text(value) => match current {
                JsonValue::Object(values) => values.get(value)?,
                JsonValue::Array(values) => {
                    let index = value.parse::<i64>().ok()?;
                    values.get(json_array_index(values.len(), index)?)?
                }
                _ => return None,
            },
        };
    }
    Some(current)
}

pub(crate) fn json_array_index(len: usize, index: i64) -> Option<usize> {
    if index >= 0 {
        usize::try_from(index).ok().filter(|index| *index < len)
    } else {
        i64::try_from(len)
            .ok()?
            .checked_add(index)
            .and_then(|index| usize::try_from(index).ok())
            .filter(|index| *index < len)
    }
}

pub(crate) fn json_extract_path_value(
    value: &SqlValue,
    path: &[JsonPathElement],
    as_text: bool,
) -> SqlValue {
    if let SqlValue::JsonText(value) = value {
        return crate::jsonb::json_text_path_result(value, path, as_text).unwrap_or(SqlValue::Null);
    }
    let Some(value) = sql_json_lookup_path(value, path) else {
        return SqlValue::Null;
    };
    if !as_text {
        return SqlValue::Json(value.clone().into());
    }
    match value {
        JsonValue::Null => SqlValue::Null,
        JsonValue::String(value) => SqlValue::String(value.clone()),
        other => SqlValue::String(postgres_jsonb_text(other)),
    }
}

pub(crate) fn eval_json_operator_value(
    left: SqlValue,
    op: &BinaryOperator,
    right: SqlValue,
) -> Result<SqlValue> {
    if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
        return Ok(SqlValue::Null);
    }
    reject_invalid_json_unicode(&left)?;
    let path = json_operator_path_value(right)?;
    Ok(json_extract_path_value(
        &left,
        &path,
        matches!(op, BinaryOperator::LongArrow),
    ))
}

pub(crate) fn eval_json_hash_operator_value(
    left: SqlValue,
    op: &BinaryOperator,
    right: SqlValue,
) -> Result<SqlValue> {
    if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
        return Ok(SqlValue::Null);
    }
    reject_invalid_json_unicode(&left)?;
    let path = json_text_array_path(&right)?;
    if path.iter().any(Option::is_none) {
        return Ok(SqlValue::Null);
    }
    let path = path
        .into_iter()
        .flatten()
        .map(JsonPathElement::Text)
        .collect::<Vec<_>>();
    Ok(json_extract_path_value(
        &left,
        &path,
        matches!(op, BinaryOperator::HashLongArrow),
    ))
}

pub(crate) fn reject_invalid_json_unicode(value: &SqlValue) -> Result<()> {
    if matches!(value, SqlValue::JsonText(value) if value.has_invalid_unicode_escape()) {
        return Err(SqlError::ConstraintViolation {
            sqlstate: "22P02",
            message: "invalid input syntax for type json: unsupported Unicode escape sequence"
                .to_string(),
            schema: None,
            oracle_code: None,
            unique_origin: None,
            table: None,
            column: None,
            constraint: None,
            detail: None,
        });
    }
    Ok(())
}

pub(crate) fn eval_json_existence_value(
    left: SqlValue,
    op: &BinaryOperator,
    right: SqlValue,
) -> Result<SqlValue> {
    if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
        return Ok(SqlValue::Null);
    }
    let SqlValue::Json(value) = left else {
        return Err(SqlError::InvalidSql(
            "JSON existence operator requires a jsonb left operand".to_string(),
        ));
    };
    let exists = |key: &str| match &*value {
        JsonValue::Object(values) => values.contains_key(key),
        JsonValue::Array(values) => values
            .iter()
            .any(|value| value.as_str().is_some_and(|value| value == key)),
        JsonValue::String(value) => value == key,
        _ => false,
    };
    let result = match op {
        BinaryOperator::Question => match right {
            SqlValue::String(key) => exists(&key),
            _ => {
                return Err(SqlError::InvalidSql(
                    "jsonb ? operator requires a text right operand".to_string(),
                ));
            }
        },
        BinaryOperator::QuestionAnd | BinaryOperator::QuestionPipe => {
            let keys = json_text_array_path(&right)?;
            if matches!(op, BinaryOperator::QuestionAnd) {
                keys.iter().flatten().all(|key| exists(key))
            } else {
                keys.iter().any(|key| key.as_deref().is_some_and(&exists))
            }
        }
        _ => unreachable!("existence evaluator called for non-existence operator"),
    };
    Ok(SqlValue::Bool(result))
}

pub(crate) fn eval_json_delete_value(left: SqlValue, right: SqlValue) -> Result<SqlValue> {
    if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
        return Ok(SqlValue::Null);
    }
    let SqlValue::Json(value) = left else {
        return Err(SqlError::InvalidSql(
            "jsonb deletion requires a jsonb left operand".to_string(),
        ));
    };
    let mut value = SqlValue::into_json_value(value);
    let right_keys = match &right {
        SqlValue::Json(json) => json.as_array().cloned(),
        _ => None,
    };
    match (&mut value, right, right_keys) {
        (JsonValue::Object(values), _, Some(keys)) => {
            for key in keys {
                match key {
                    JsonValue::Null => {}
                    JsonValue::String(key) => {
                        values.remove(&key);
                    }
                    _ => {
                        return Err(SqlError::InvalidSql(
                            "jsonb deletion key array must contain only text".to_string(),
                        ));
                    }
                }
            }
        }
        (JsonValue::Array(values), _, Some(keys)) => {
            let mut removals = Vec::new();
            for key in keys {
                match key {
                    JsonValue::Null => {}
                    JsonValue::String(key) => removals.push(key),
                    _ => {
                        return Err(SqlError::InvalidSql(
                            "jsonb deletion key array must contain only text".to_string(),
                        ));
                    }
                }
            }
            values.retain(|value| {
                !value
                    .as_str()
                    .is_some_and(|value| removals.iter().any(|key| key == value))
            });
        }
        (JsonValue::Object(values), SqlValue::String(key), _) => {
            values.remove(&key);
        }
        (JsonValue::Array(values), SqlValue::String(item), _) => {
            values.retain(|value| value.as_str() != Some(&item));
        }
        (JsonValue::Array(values), SqlValue::Int(index), _) => {
            if let Some(index) = json_array_index(values.len(), index) {
                values.remove(index);
            }
        }
        (JsonValue::Object(_), SqlValue::Int(_), _) => {
            return Err(SqlError::InvalidSql(
                "cannot delete from object using integer index".to_string(),
            ));
        }
        (JsonValue::Object(_) | JsonValue::Array(_), _, _) => {
            return Err(SqlError::InvalidSql(
                "jsonb deletion requires text or integer on the right".to_string(),
            ));
        }
        _ => {
            return Err(SqlError::InvalidSql(
                "cannot delete from scalar".to_string(),
            ));
        }
    }
    Ok(SqlValue::json(value))
}

pub(crate) fn eval_json_delete_path_value(left: SqlValue, right: SqlValue) -> Result<SqlValue> {
    if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
        return Ok(SqlValue::Null);
    }
    let SqlValue::Json(mut value) = left else {
        return Err(SqlError::InvalidSql(
            "jsonb path deletion requires a jsonb left operand".to_string(),
        ));
    };
    let path = json_text_array_path(&right)?;
    if !path.is_empty() {
        delete_json_path(std::sync::Arc::make_mut(&mut value), &path, 0)?;
    }
    Ok(SqlValue::Json(value))
}

pub(crate) fn delete_json_path(
    value: &mut JsonValue,
    path: &[Option<String>],
    level: usize,
) -> Result<()> {
    let Some(element) = path[level].as_deref() else {
        // PostgreSQL treats a null first element as an unmatched path. A null
        // reached after traversing an existing container is an error.
        if level == 0 {
            return Ok(());
        }
        return Err(SqlError::ConstraintViolation {
            sqlstate: "22004",
            message: format!("path element at position {} is null", level + 1),
            schema: None,
            oracle_code: None,
            unique_origin: None,
            table: None,
            column: None,
            constraint: None,
            detail: None,
        });
    };
    let last = level + 1 == path.len();
    match value {
        JsonValue::Object(values) => {
            if last {
                values.remove(element);
            } else if let Some(next) = values.get_mut(element) {
                delete_json_path(next, path, level + 1)?;
            }
        }
        JsonValue::Array(values) => {
            if values.is_empty() {
                return Ok(());
            }
            let index = element.parse::<i64>().map_err(|_| {
                SqlError::InvalidTextRepresentation(format!(
                    "path element at position {} is not an integer: \"{element}\"",
                    level + 1
                ))
            })?;
            if let Some(index) = json_array_index(values.len(), index) {
                if last {
                    values.remove(index);
                } else {
                    delete_json_path(&mut values[index], path, level + 1)?;
                }
            }
        }
        _ if level == 0 => {
            return Err(SqlError::InvalidSql(
                "cannot delete path in scalar".to_string(),
            ));
        }
        _ => {}
    }
    Ok(())
}

pub(crate) fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs() as i64)
        .unwrap_or_default()
}

/// Microseconds since the Unix epoch: `now()` and `clock_timestamp()` carry
/// PostgreSQL's microsecond precision.
pub(crate) fn unix_now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_micros() as i64)
        .unwrap_or_default()
}

pub(crate) fn pg_timestamp_from_unix_micros(micros: i64) -> PgTimestamp {
    PgTimestamp::Finite(micros - 946_684_800_000_000)
}

/// The transaction (or statement) start time in Unix microseconds.
pub(crate) fn transaction_timestamp_micros() -> i64 {
    SQL_TEMPORAL_CONTEXT
        .with(|slot| {
            slot.borrow()
                .as_ref()
                .map(|context| context.transaction_timestamp_micros)
        })
        .unwrap_or_else(unix_now_micros)
}

/// The transaction start time as local PostgreSQL-epoch microseconds in the
/// session time zone: the base of the special inputs `now`, `today`,
/// `tomorrow` and `yesterday`.
pub(crate) fn special_local_now_micros() -> i64 {
    let utc = transaction_timestamp_micros() - 946_684_800_000_000;
    let offset = timezone_offset_at_timestamp(&current_timezone_name(), PgTimestamp::Finite(utc))
        .unwrap_or(0);
    utc + i64::from(offset) * 1_000_000
}

/// Seconds east of UTC of the PostgreSQL default time zone abbreviations.
pub(crate) fn timezone_abbreviation_offset(name: &str) -> Option<i32> {
    let hours = |hours: i32, minutes: i32| Some(hours * 3_600 + hours.signum() * minutes * 60);
    match name.to_ascii_uppercase().as_str() {
        "UTC" | "UT" | "GMT" | "Z" | "ZULU" | "WET" | "GMT0" => Some(0),
        "EST" => hours(-5, 0),
        "EDT" => hours(-4, 0),
        "CST" => hours(-6, 0),
        "CDT" => hours(-5, 0),
        "MST" => hours(-7, 0),
        "MDT" => hours(-6, 0),
        "PST" => hours(-8, 0),
        "PDT" => hours(-7, 0),
        "AKST" => hours(-9, 0),
        "AKDT" => hours(-8, 0),
        "HST" => hours(-10, 0),
        "AST" => hours(-4, 0),
        "ADT" => hours(-3, 0),
        "NST" => hours(-3, 30),
        "NDT" => hours(-2, 30),
        "WEST" | "BST" | "CET" | "MET" => hours(1, 0),
        "CEST" | "MEST" | "EET" | "IST" => hours(2, 0),
        "EEST" | "MSK" | "EAT" => hours(3, 0),
        "AWST" | "SGT" | "HKT" | "WST" => hours(8, 0),
        "JST" | "KST" => hours(9, 0),
        "ACST" => hours(9, 30),
        "AEST" => hours(10, 0),
        "ACDT" => hours(10, 30),
        "AEDT" => hours(11, 0),
        "NZST" => hours(12, 0),
        "NZDT" => hours(13, 0),
        "MMT" => hours(6, 30),
        _ => None,
    }
}

/// A time zone abbreviation that is not also a zone name, or a POSIX zone
/// without daylight rules (`GMT+8`, `UTC-3`, `<+05>-5`).
fn abbreviation_only_offset(name: &str) -> Option<i32> {
    if name.parse::<Tz>().is_ok() {
        return None;
    }
    timezone_abbreviation_offset(name).or_else(|| posix_timezone(name).map(|(_, offset)| offset))
}

/// A POSIX time zone without daylight rules: `STD offset`, where STD is
/// three or more letters or `<...>`, and a positive offset is west of UTC.
/// Returns the abbreviation and the offset in seconds east of UTC.
pub(crate) fn posix_timezone(name: &str) -> Option<(String, i32)> {
    let name = name.trim();
    let (abbreviation, rest) = if let Some(quoted) = name.strip_prefix('<') {
        let end = quoted.find('>')?;
        (quoted[..end].to_string(), &quoted[end + 1..])
    } else {
        let letters = name.bytes().take_while(u8::is_ascii_alphabetic).count();
        if letters < 3 {
            return None;
        }
        (name[..letters].to_string(), &name[letters..])
    };
    if rest.is_empty() || abbreviation.is_empty() {
        return None;
    }
    let (sign, digits) = match rest.as_bytes()[0] {
        b'+' => (1, &rest[1..]),
        b'-' => (-1, &rest[1..]),
        _ => (1, rest),
    };
    let mut fields = digits.split(':');
    let hours = fields.next()?;
    if hours.is_empty() || hours.len() > 2 || !hours.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let field = |value: Option<&str>| -> Option<i32> {
        match value {
            None => Some(0),
            Some(text) if text.len() == 2 && text.bytes().all(|b| b.is_ascii_digit()) => {
                text.parse().ok()
            }
            _ => None,
        }
    };
    let hours = hours.parse::<i32>().ok()?;
    let minutes = field(fields.next())?;
    let seconds = field(fields.next())?;
    if fields.next().is_some() || hours > 24 || minutes > 59 || seconds > 59 {
        return None;
    }
    Some((
        abbreviation,
        -sign * (hours * 3_600 + minutes * 60 + seconds),
    ))
}

#[derive(Clone, Debug)]
pub(crate) struct SqlTemporalContext {
    transaction_timestamp_micros: i64,
    output: TemporalOutput,
}

thread_local! {
    static SQL_TEMPORAL_CONTEXT: RefCell<Option<SqlTemporalContext>> = const { RefCell::new(None) };
}

pub(crate) struct SqlTemporalScope {
    previous: Option<SqlTemporalContext>,
}

impl SqlTemporalScope {
    pub(crate) fn new(
        transaction_timestamp_micros: i64,
        timezone: impl Into<String>,
        interval_style: impl Into<String>,
    ) -> Self {
        let context = SqlTemporalContext {
            transaction_timestamp_micros,
            output: TemporalOutput {
                style: crate::datestyle_output::DateStyle::Iso,
                order: crate::datestyle_output::DateOrder::Mdy,
                timezone: timezone.into(),
                interval_style: interval_style.into(),
            },
        };
        let previous = SQL_TEMPORAL_CONTEXT.with(|slot| slot.replace(Some(context)));
        Self { previous }
    }

    /// The DateStyle for input and output in this scope.
    pub(crate) fn with_datestyle(self, datestyle: Option<&str>) -> Self {
        if let Some(datestyle) = datestyle {
            let (style, order) = crate::datestyle_output::parse_datestyle(datestyle);
            SQL_TEMPORAL_CONTEXT.with(|slot| {
                if let Some(context) = slot.borrow_mut().as_mut() {
                    context.output.style = style;
                    context.output.order = order;
                }
            });
        }
        self
    }
}

/// The DateStyle field order of the running statement (MDY outside one).
pub(crate) fn current_date_order() -> crate::datetime_input::DateOrder {
    let order = SQL_TEMPORAL_CONTEXT
        .with(|slot| slot.borrow().as_ref().map(|context| context.output.order));
    match order {
        Some(crate::datestyle_output::DateOrder::Dmy) => crate::datetime_input::DateOrder::Dmy,
        Some(crate::datestyle_output::DateOrder::Ymd) => crate::datetime_input::DateOrder::Ymd,
        _ => crate::datetime_input::DateOrder::Mdy,
    }
}

pub(crate) fn render_statement_temporal_output(oid: i32, text: &str) -> Option<String> {
    SQL_TEMPORAL_CONTEXT.with(|slot| slot.borrow().as_ref()?.output.render(oid, text))
}

/// The offset (seconds east) of a time zone abbreviation or a POSIX zone
/// without daylight rules, ignoring case.
pub(crate) fn posix_or_abbreviation_offset(name: &str) -> Option<i32> {
    timezone_abbreviation_offset(name).or_else(|| posix_timezone(name).map(|(_, offset)| offset))
}

impl Drop for SqlTemporalScope {
    fn drop(&mut self) {
        SQL_TEMPORAL_CONTEXT.with(|slot| {
            slot.replace(self.previous.take());
        });
    }
}

pub(crate) fn validate_timezone_name(timezone: &str) -> bool {
    timezone.eq_ignore_ascii_case("UTC")
        || timezone.eq_ignore_ascii_case("GMT")
        || timezone.eq_ignore_ascii_case("Etc/UTC")
        || timezone.parse::<Tz>().is_ok()
        || parse_fixed_timezone_offset(timezone).is_some()
        || timezone_abbreviation_offset(timezone).is_some()
        || posix_timezone(timezone).is_some()
        || crate::posix_tz::parse(timezone).is_some()
}

pub(crate) fn timestamp_calendar_timezone(zone: Option<&SqlValue>) -> Result<String> {
    let Some(zone) = zone else {
        return Ok(current_timezone_name());
    };
    let name = zone.to_cell();
    if validate_timezone_name(&name) {
        return Ok(name);
    }
    // The timezone lookup accepts case-insensitive IANA names. Use the
    // canonical name with both the UTC and local-offset routines.
    chrono_tz::TZ_VARIANTS
        .iter()
        .find(|zone| zone.name().eq_ignore_ascii_case(&name))
        .map(|zone| zone.name().to_string())
        .ok_or_else(|| {
            SqlError::invalid_parameter_value(format!("time zone \"{name}\" not recognized"))
        })
}

pub(crate) fn parse_fixed_timezone_offset(timezone: &str) -> Option<i32> {
    let timezone = timezone.trim();
    let sign = match timezone.as_bytes().first()? {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let body = &timezone[1..];
    let (hours, minutes) = body
        .split_once(':')
        .map(|(hours, minutes)| (hours, minutes))
        .unwrap_or((body, "0"));
    let hours = hours.parse::<i32>().ok()?;
    let minutes = minutes.parse::<i32>().ok()?;
    if hours > 15 || minutes > 59 {
        return None;
    }
    // PostgreSQL interprets numeric session zone names using POSIX signs:
    // +02 means two hours west of UTC, unlike an ISO timestamp suffix.
    Some(-sign * (hours * 3_600 + minutes * 60))
}

pub(crate) fn timestamp_and_timezone() -> (i64, String) {
    SQL_TEMPORAL_CONTEXT
        .with(|slot| {
            slot.borrow().as_ref().map(|context| {
                (
                    context.transaction_timestamp_micros.div_euclid(1_000_000),
                    context.output.timezone.clone(),
                )
            })
        })
        .unwrap_or_else(|| (unix_now(), "UTC".to_string()))
}

pub(crate) fn current_timezone_offset_seconds() -> i32 {
    let (seconds, timezone) = timestamp_and_timezone();
    let Some(timestamp) = DateTime::<Utc>::from_timestamp(seconds, 0) else {
        return 0;
    };
    if timezone.eq_ignore_ascii_case("UTC")
        || timezone.eq_ignore_ascii_case("GMT")
        || timezone.eq_ignore_ascii_case("Etc/UTC")
    {
        0
    } else if let Some(offset) = abbreviation_only_offset(&timezone) {
        offset
    } else if let Ok(timezone) = timezone.parse::<Tz>() {
        timestamp
            .with_timezone(&timezone)
            .offset()
            .fix()
            .local_minus_utc()
    } else {
        parse_fixed_timezone_offset(&timezone).unwrap_or(0)
    }
}

pub(crate) fn current_timezone_name() -> String {
    timestamp_and_timezone().1
}

pub(crate) fn current_interval_style() -> String {
    SQL_TEMPORAL_CONTEXT
        .with(|slot| {
            slot.borrow()
                .as_ref()
                .map(|context| context.output.interval_style.clone())
        })
        .unwrap_or_else(|| "postgres".to_string())
}

pub(crate) fn render_interval(interval: PgInterval) -> String {
    interval.to_style_text(&current_interval_style())
}

pub(crate) fn pg_timestamp_from_unix_seconds(seconds: i64) -> PgTimestamp {
    PgTimestamp::Finite((seconds - 946_684_800) * 1_000_000)
}

pub(crate) fn timezone_offset_at_timestamp(timezone: &str, timestamp: PgTimestamp) -> Option<i32> {
    let micros = timestamp.finite_micros()?;
    let unix_micros = micros.checked_add(946_684_800_000_000)?;
    let seconds = unix_micros.div_euclid(1_000_000);
    let subsecond_micros = unix_micros.rem_euclid(1_000_000) as u32;
    let utc = DateTime::<Utc>::from_timestamp(seconds, subsecond_micros * 1_000)?;
    if timezone.eq_ignore_ascii_case("UTC")
        || timezone.eq_ignore_ascii_case("GMT")
        || timezone.eq_ignore_ascii_case("Etc/UTC")
    {
        Some(0)
    } else if let Some(offset) = abbreviation_only_offset(timezone) {
        Some(offset)
    } else if let Ok(timezone) = timezone.parse::<Tz>() {
        Some(
            timezone
                .offset_from_utc_datetime(&utc.naive_utc())
                .fix()
                .local_minus_utc(),
        )
    } else if let Some(zone) = crate::posix_tz::parse(timezone) {
        Some(zone.at_utc(unix_micros.div_euclid(1_000_000)).0)
    } else {
        parse_fixed_timezone_offset(timezone)
    }
}

pub(crate) fn format_timezone_offset(offset: i32) -> String {
    let sign = if offset < 0 { '-' } else { '+' };
    let magnitude = offset.unsigned_abs();
    let hours = magnitude / 3_600;
    let minutes = magnitude % 3_600 / 60;
    let seconds = magnitude % 60;
    if minutes == 0 && seconds == 0 {
        format!("{sign}{hours:02}")
    } else if seconds == 0 {
        format!("{sign}{hours:02}:{minutes:02}")
    } else {
        format!("{sign}{hours:02}:{minutes:02}:{seconds:02}")
    }
}

pub(crate) fn render_timestamptz_in_zone(timestamp: PgTimestamp, timezone: &str) -> String {
    let Some(micros) = timestamp.finite_micros() else {
        return timestamp.to_iso_text(false);
    };
    let offset = timezone_offset_at_timestamp(timezone, timestamp).unwrap_or(0);
    let local = PgTimestamp::Finite(
        micros
            .checked_add(i64::from(offset) * 1_000_000)
            .unwrap_or(micros),
    )
    .to_iso_text(false);
    let suffix = format_timezone_offset(offset);
    if let Some(local) = local.strip_suffix(" BC") {
        format!("{local}{suffix} BC")
    } else {
        format!("{local}{suffix}")
    }
}

pub(crate) fn render_timestamptz(timestamp: PgTimestamp) -> String {
    render_timestamptz_in_zone(timestamp, &current_timezone_name())
}

pub(crate) fn local_timestamp_offset_seconds(local: PgTimestamp, timezone: &str) -> Option<i32> {
    if timezone.eq_ignore_ascii_case("UTC")
        || timezone.eq_ignore_ascii_case("GMT")
        || timezone.eq_ignore_ascii_case("Etc/UTC")
    {
        return Some(0);
    }
    if let Some(offset) = parse_fixed_timezone_offset(timezone) {
        return Some(offset);
    }
    if let Some(offset) = abbreviation_only_offset(timezone) {
        return Some(offset);
    }
    let timezone = match timezone.parse::<Tz>() {
        Ok(timezone) => timezone,
        Err(_) => {
            let zone = crate::posix_tz::parse(timezone)?;
            let unix_seconds = local
                .finite_micros()?
                .div_euclid(1_000_000)
                .checked_add(946_684_800)?;
            return Some(zone.offset_for_local(unix_seconds));
        }
    };
    let (year, month, day, hour, minute, second, micros) = local.components()?;
    let naive = NaiveDate::from_ymd_opt(year, month, day)?
        .and_hms_micro_opt(hour, minute, second, micros)?;
    match timezone.from_local_datetime(&naive) {
        LocalResult::Single(value) => Some(value.offset().fix().local_minus_utc()),
        LocalResult::Ambiguous(first, second) => {
            let chosen = if first.with_timezone(&Utc) > second.with_timezone(&Utc) {
                first
            } else {
                second
            };
            Some(chosen.offset().fix().local_minus_utc())
        }
        LocalResult::None => {
            let before = naive - ChronoDuration::hours(3);
            match timezone.from_local_datetime(&before) {
                LocalResult::Single(value) => Some(value.offset().fix().local_minus_utc()),
                LocalResult::Ambiguous(first, _) => Some(first.offset().fix().local_minus_utc()),
                LocalResult::None => None,
            }
        }
    }
}

pub(crate) fn split_named_timestamp_zone(value: &str) -> (&str, Option<&str>) {
    let trimmed = value.trim();
    let upper = trimmed.to_ascii_uppercase();
    let era_len = if upper.ends_with(" BC") || upper.ends_with(" AD") {
        3
    } else {
        0
    };
    let without_era = trimmed[..trimmed.len() - era_len].trim_end();
    let Some((timestamp, zone)) = without_era.rsplit_once(char::is_whitespace) else {
        return (trimmed, None);
    };
    let named = zone.eq_ignore_ascii_case("UTC")
        || zone.eq_ignore_ascii_case("GMT")
        || zone.eq_ignore_ascii_case("Etc/UTC")
        || zone.parse::<Tz>().is_ok()
        || timezone_abbreviation_offset(zone).is_some()
        || posix_timezone(zone).is_some();
    if !named {
        return (trimmed, None);
    }
    let timestamp = timestamp.trim_end();
    if era_len == 0 {
        (timestamp, Some(zone))
    } else {
        // Era-bearing named-zone inputs are rare and remain handled by the
        // canonical parser's fixed-offset path.
        (trimmed, None)
    }
}

pub(crate) fn timestamp_has_iso_offset(value: &str) -> bool {
    let value = value.trim();
    let tail = value
        .find(|ch: char| matches!(ch, 'T' | 't') || ch.is_whitespace())
        .map(|index| &value[index + 1..])
        .unwrap_or("");
    let mut parts = tail.split_whitespace();
    let time = parts.next().unwrap_or("");
    // PostgreSQL also accepts a numeric zone separated from the clock by
    // whitespace. Do not treat hyphens within named zones as numeric offsets.
    let separated_offset = parts.next().is_some_and(|zone| {
        zone.eq_ignore_ascii_case("z")
            || (zone.starts_with(['+', '-'])
                && zone.as_bytes().get(1).is_some_and(u8::is_ascii_digit))
    });
    time.ends_with('Z')
        || time.ends_with('z')
        || separated_offset
        || time
            .char_indices()
            .any(|(index, ch)| index > 0 && matches!(ch, '+' | '-'))
}

pub(crate) fn parse_timestamptz_in_zone(
    value: &str,
    default_timezone: &str,
) -> std::result::Result<PgTimestamp, PgCanonicalValueError> {
    let lower = value.trim().to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "epoch" | "infinity" | "+infinity" | "-infinity" | "now"
    ) {
        return PgTimestamp::from_postgres_text(value, true);
    }
    if !matches!(lower.as_str(), "today" | "tomorrow" | "yesterday")
        && !crate::datetime_input::is_plain_iso_timestamp(value.trim())
    {
        return crate::datetime_input::decode_timestamp(value.trim(), true, default_timezone);
    }
    if timestamp_has_iso_offset(value) {
        return PgTimestamp::from_postgres_text(value, true);
    }
    let (timestamp, named_timezone) = split_named_timestamp_zone(value);
    let timezone = named_timezone.unwrap_or(default_timezone);
    let local = PgTimestamp::from_postgres_text(timestamp, false)?;
    let Some(local_micros) = local.finite_micros() else {
        return Ok(local);
    };
    let offset = local_timestamp_offset_seconds(local, timezone).ok_or_else(|| {
        PgCanonicalValueError::InvalidTemporal {
            kind: "timestamptz",
            value: value.to_string(),
        }
    })?;
    local_micros
        .checked_sub(i64::from(offset) * 1_000_000)
        .map(PgTimestamp::Finite)
        .ok_or(PgCanonicalValueError::TemporalOverflow("timestamptz"))
}

pub(crate) fn parse_timestamptz(
    value: &str,
) -> std::result::Result<PgTimestamp, PgCanonicalValueError> {
    parse_timestamptz_in_zone(value, &current_timezone_name())
}

/// The source type of `timestamp AT TIME ZONE zone`: an untyped string
/// literal is `unknown` (resolved as timestamptz, as PostgreSQL does).
pub(crate) fn at_time_zone_source_type(timestamp: &Expr, typed: Option<String>) -> Option<String> {
    match timestamp {
        Expr::Value(value)
            if matches!(value.value, sqlparser::ast::Value::SingleQuotedString(_)) =>
        {
            Some("unknown".to_string())
        }
        _ => typed,
    }
}

pub(crate) fn eval_at_time_zone_value(
    value: SqlValue,
    zone: SqlValue,
    source_type: Option<&str>,
) -> Result<SqlValue> {
    if matches!(value, SqlValue::Null) || matches!(zone, SqlValue::Null) {
        return Ok(SqlValue::Null);
    }
    let zone = zone.to_cell();
    if !validate_timezone_name(&zone) {
        return Err(SqlError::invalid_parameter_value(format!(
            "time zone \"{zone}\" not recognized"
        )));
    }
    let value = value.to_cell();
    let source_is_timestamptz = source_type == Some("timestamptz")
        || source_type == Some("unknown")
        || (source_type.is_none() && timestamp_has_iso_offset(&value));
    if source_is_timestamptz {
        let timestamp = parse_timestamptz(&value)
            .map_err(|error| postgres_timestamptz_input_error(&value, error))?;
        let Some(micros) = timestamp.finite_micros() else {
            return Ok(SqlValue::String(timestamp.to_iso_text(false)));
        };
        let offset = timezone_offset_at_timestamp(&zone, timestamp).ok_or_else(|| {
            SqlError::invalid_parameter_value(format!("time zone \"{zone}\" not recognized"))
        })?;
        let local = micros
            .checked_add(i64::from(offset) * 1_000_000)
            .map(PgTimestamp::Finite)
            .ok_or_else(|| {
                SqlError::data_exception(
                    "22008",
                    "timestamp out of range",
                    Some("timestamp".to_string()),
                )
            })?;
        return Ok(SqlValue::String(local.to_iso_text(false)));
    }
    let timestamp = parse_timestamptz_in_zone(&value, &zone)
        .map_err(|error| postgres_timestamptz_input_error(&value, error))?;
    Ok(SqlValue::String(render_timestamptz(timestamp)))
}

pub(crate) fn unix_now_timestamp_string() -> String {
    render_timestamptz(pg_timestamp_from_unix_micros(unix_now_micros()))
}

pub(crate) fn transaction_timestamp_string() -> String {
    render_timestamptz(pg_timestamp_from_unix_micros(transaction_timestamp_micros()))
}

pub(crate) fn unix_now_date_string() -> String {
    let (seconds, timezone) = timestamp_and_timezone();
    unix_seconds_to_date_in_timezone(seconds, &timezone)
        .unwrap_or_else(|| unix_seconds_to_date_in_timezone(seconds, "UTC").unwrap())
}

pub(crate) fn unix_seconds_to_date_in_timezone(seconds: i64, timezone: &str) -> Option<String> {
    let timestamp = DateTime::<Utc>::from_timestamp(seconds, 0)?;
    let date = if timezone.eq_ignore_ascii_case("UTC")
        || timezone.eq_ignore_ascii_case("GMT")
        || timezone.eq_ignore_ascii_case("Etc/UTC")
    {
        timestamp.date_naive()
    } else if let Ok(timezone) = timezone.parse::<Tz>() {
        timestamp.with_timezone(&timezone).date_naive()
    } else {
        let offset = FixedOffset::east_opt(parse_fixed_timezone_offset(timezone)?)?;
        timestamp.with_timezone(&offset).date_naive()
    };
    Some(date.format("%Y-%m-%d").to_string())
}

pub(crate) fn unix_seconds_to_utc_timestamp(seconds: i64) -> String {
    let days = seconds.div_euclid(86_400);
    let seconds_of_day = seconds.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    let hour = seconds_of_day / 3_600;
    let minute = (seconds_of_day % 3_600) / 60;
    let second = seconds_of_day % 60;
    format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}")
}

pub(crate) fn sql_random_value() -> f64 {
    crate::pg_random::unit()
}

/// Epoch-day count for a date-only text (`2026-08-22`). `None` for anything
/// carrying a time component, so timestamp subtraction still yields an
/// interval.
fn date_only_epoch_days(text: &str) -> Option<i32> {
    let text = text.trim();
    if text.contains(':') || text.contains(' ') || text.contains('T') {
        return None;
    }
    PgDate::from_postgres_text(text)
        .ok()
        .and_then(|date| date.epoch_days())
}

fn add_calendar_interval_text(
    left: &str,
    op: &BinaryOperator,
    right: &str,
) -> Result<Option<SqlValue>> {
    let interval = |text: &str| PgInterval::from_postgres_text(text).ok();
    let temporal = |text: &str| parse_temporal_seconds(text).is_some() && interval(text).is_none();
    let typed = |interval: PgInterval, timestamp: &str| {
        interval.months != 0 || timestamp_has_iso_offset(timestamp)
    };
    let (timestamp, interval_on_right) = match op {
        BinaryOperator::Plus | BinaryOperator::Minus
            if temporal(left) && interval(right).is_some_and(|i| typed(i, left)) =>
        {
            (left, true)
        }
        BinaryOperator::Plus
            if temporal(right) && interval(left).is_some_and(|i| typed(i, right)) =>
        {
            (right, false)
        }
        _ => return Ok(None),
    };
    let pg_type = if timestamp_has_iso_offset(timestamp) {
        "timestamptz"
    } else {
        "timestamp"
    };
    let (left_type, right_type) = if interval_on_right {
        (pg_type, "interval")
    } else {
        ("interval", pg_type)
    };
    let (left, right) = (
        SqlValue::String(left.to_string()),
        SqlValue::String(right.to_string()),
    );
    if pg_type == "timestamptz" {
        eval_typed_timestamptz_arithmetic(&left, op, &right, Some(left_type), Some(right_type))
    } else {
        eval_typed_timestamp_arithmetic(&left, op, &right, Some(left_type), Some(right_type))
    }
}

pub(crate) fn eval_date_interval_arithmetic(
    left: &SqlValue,
    op: &BinaryOperator,
    right: &SqlValue,
) -> Result<Option<SqlValue>> {
    let (SqlValue::String(left), SqlValue::String(right)) = (left, right) else {
        return Ok(None);
    };
    if let (Ok(left_interval), Ok(right_interval)) = (
        PgInterval::from_postgres_text(left),
        PgInterval::from_postgres_text(right),
    ) {
        let result = match op {
            BinaryOperator::Plus => left_interval.checked_add(right_interval),
            BinaryOperator::Minus => left_interval.checked_sub(right_interval),
            _ => return Ok(None),
        }
        .map_err(|error| postgres_interval_input_error(left, error))?;
        return Ok(Some(SqlValue::String(render_interval(result))));
    }
    // An interval computed at run time (`interval '1' month * n`) reaches
    // here as text. With a month part, or against a timestamp with a time
    // zone, it adds as the typed arithmetic does: on the calendar, and in
    // the session time zone across daylight-saving changes.
    if let Some(value) = add_calendar_interval_text(left, op, right)? {
        return Ok(Some(value));
    }
    let left_interval = parse_interval_seconds(left);
    let right_interval = parse_interval_seconds(right);
    let left_temporal = parse_temporal_seconds(left);
    let right_temporal = parse_temporal_seconds(right);
    match (left_interval, right_interval, op) {
        (None, None, BinaryOperator::Minus)
            if left_temporal.is_some() && right_temporal.is_some() =>
        {
            // date - date is an integer day count in PostgreSQL; only
            // timestamp subtraction yields an interval. A date-only text on
            // both sides therefore returns Int, so casts like
            // `(d1 - d2)::BIGINT` keep working when the operands reach this
            // untyped fallback.
            if let (Some(left_days), Some(right_days)) =
                (date_only_epoch_days(left), date_only_epoch_days(right))
            {
                return Ok(Some(SqlValue::Int(i64::from(left_days - right_days))));
            }
            // Timestamps keep their microseconds and PostgreSQL's interval
            // form (`now() - at` over bound columns reaches this fallback).
            let pg_type = if timestamp_has_iso_offset(left) || timestamp_has_iso_offset(right) {
                "timestamptz"
            } else {
                "timestamp"
            };
            let (left_value, right_value) = (
                SqlValue::String(left.clone()),
                SqlValue::String(right.clone()),
            );
            let exact = if pg_type == "timestamptz" {
                eval_typed_timestamptz_arithmetic(
                    &left_value,
                    op,
                    &right_value,
                    Some(pg_type),
                    Some(pg_type),
                )
            } else {
                eval_typed_timestamp_arithmetic(
                    &left_value,
                    op,
                    &right_value,
                    Some(pg_type),
                    Some(pg_type),
                )
            };
            if let Ok(Some(value)) = exact {
                return Ok(Some(value));
            }
            Ok(Some(SqlValue::String(format_interval_seconds(
                left_temporal.expect("guard checked temporal value")
                    - right_temporal.expect("guard checked temporal value"),
            ))))
        }
        (None, None, BinaryOperator::Minus)
            if is_valid_numeric_text(left) && is_valid_numeric_text(right) =>
        {
            let left = left.trim().parse::<i64>().map_err(|error| {
                SqlError::InvalidSql(format!("cannot subtract timestamp {left}: {error}"))
            })?;
            let right = right.trim().parse::<i64>().map_err(|error| {
                SqlError::InvalidSql(format!("cannot subtract timestamp {right}: {error}"))
            })?;
            Ok(Some(SqlValue::String(format_interval_seconds(
                left - right,
            ))))
        }
        (None, None, BinaryOperator::Minus) => {
            match (temporal_epoch_seconds(left), temporal_epoch_seconds(right)) {
                (Some(left), Some(right)) => Ok(Some(SqlValue::String(format_interval_seconds(
                    left - right,
                )))),
                _ => Ok(None),
            }
        }
        (None, Some(seconds), BinaryOperator::Plus) => {
            Ok(Some(add_interval_to_value(left, seconds)?))
        }
        (None, Some(seconds), BinaryOperator::Minus) => {
            Ok(Some(add_interval_to_value(left, -seconds)?))
        }
        (Some(seconds), None, BinaryOperator::Plus) => {
            Ok(Some(add_interval_to_value(right, seconds)?))
        }
        (Some(left), Some(right), BinaryOperator::Plus) => Ok(Some(SqlValue::String(
            format_interval_seconds(left + right),
        ))),
        (Some(left), Some(right), BinaryOperator::Minus) => Ok(Some(SqlValue::String(
            format_interval_seconds(left - right),
        ))),
        _ => Ok(None),
    }
}

pub(crate) fn parse_temporal_seconds(value: &str) -> Option<i64> {
    let trimmed = value.trim();
    let (year, month, day) = parse_date_prefix(trimmed)?;
    let day_seconds = parse_time_prefix(trimmed)
        .map(|(hour, minute, second)| hour as i64 * 3_600 + minute as i64 * 60 + second as i64)
        .unwrap_or(0);
    Some(days_from_civil(year, month, day) * 86_400 + day_seconds)
}

pub(crate) fn eval_extract_value(field: &DateTimeField, value: SqlValue) -> Result<SqlValue> {
    if matches!(value, SqlValue::Null) {
        return Ok(SqlValue::Null);
    }
    let field_name = field.to_string().to_ascii_lowercase();
    let text = value.to_cell();
    if let Ok(interval) = PgInterval::from_postgres_text(&text) {
        return interval
            .extract_field(&field_name)
            .map(SqlValue::String)
            .ok_or_else(|| {
                SqlError::Unsupported(format!("EXTRACT({field} FROM interval) is not supported"))
            });
    }
    if matches!(field, DateTimeField::Epoch) && timestamp_has_iso_offset(&text) {
        let timestamp = parse_timestamptz(&text)
            .map_err(|error| postgres_timestamptz_input_error(&text, error))?;
        return timestamp
            .extract_field(&field_name)
            .map(SqlValue::String)
            .ok_or_else(|| {
                SqlError::Unsupported(
                    "EXTRACT(EPOCH FROM timestamptz) is not supported".to_string(),
                )
            });
    }
    if let Ok(timestamp) = PgTimestamp::from_postgres_text(&text, false) {
        return timestamp
            .extract_field(&field_name)
            .map(SqlValue::String)
            .ok_or_else(|| {
                SqlError::Unsupported(format!("EXTRACT({field} FROM timestamp) is not supported"))
            });
    }
    match field {
        DateTimeField::Epoch => {
            if let Some(seconds) = parse_interval_seconds(&value.to_cell()) {
                return Ok(SqlValue::Int(seconds));
            }
            if is_valid_numeric_text(&value.to_cell()) {
                return value
                    .to_cell()
                    .parse::<f64>()
                    .map(SqlValue::Float)
                    .map_err(|error| {
                        SqlError::InvalidSql(format!(
                            "cannot extract epoch from {}: {error}",
                            value.to_cell()
                        ))
                    });
            }
            Err(SqlError::Unsupported(format!(
                "EXTRACT(EPOCH FROM {}) is not supported",
                value.to_cell()
            )))
        }
        other => Err(SqlError::Unsupported(format!(
            "EXTRACT({other} FROM ...) is not supported"
        ))),
    }
}

pub(crate) fn interval_literal_value<F>(interval: &Interval, mut eval: F) -> Result<SqlValue>
where
    F: FnMut(&Expr) -> Result<SqlValue>,
{
    let value = eval(&interval.value)?.to_cell();
    let fields = interval.leading_field.as_ref().map(|leading| {
        interval.last_field.as_ref().map_or_else(
            || leading.to_string().to_ascii_uppercase(),
            |last| format!("{} TO {}", leading, last).to_ascii_uppercase(),
        )
    });
    let precision = interval.fractional_seconds_precision.or_else(|| {
        (interval.leading_field.is_none()
            || matches!(interval.leading_field, Some(DateTimeField::Second)))
        .then_some(interval.leading_precision)
        .flatten()
    });
    if precision.is_some_and(|precision| precision > 6) {
        return Err(SqlError::invalid_parameter_value(
            "interval precision must be between 0 and 6",
        ));
    }
    parse_postgres_interval_with_typmod(
        &value,
        fields.as_deref(),
        precision.map(|value| value as u8),
    )
    .map(|value| SqlValue::String(render_interval(value)))
}

pub(crate) fn add_interval_to_value(value: &str, seconds: i64) -> Result<SqlValue> {
    if is_valid_numeric_text(value) {
        let base = value.trim().parse::<i64>().map_err(|error| {
            SqlError::InvalidSql(format!(
                "cannot add interval to numeric timestamp {value}: {error}"
            ))
        })?;
        return Ok(SqlValue::String((base + seconds).to_string()));
    }
    add_seconds_to_temporal(value, seconds)
}

pub(crate) fn parse_interval_seconds(value: &str) -> Option<i64> {
    let mut parts = value.split_whitespace().collect::<Vec<_>>();
    if parts.is_empty() {
        return None;
    }
    if parts.len() == 1 && parts[0].contains(':') {
        return parse_hms(parts[0]);
    }
    let mut total = 0_i64;
    while !parts.is_empty() {
        if parts.len() < 2 {
            return None;
        }
        let amount = parts.remove(0).parse::<i64>().ok()?;
        let unit = parts.remove(0).trim_end_matches('s').to_ascii_lowercase();
        let seconds = match unit.as_str() {
            "day" => 86_400,
            "hour" => 3_600,
            "minute" | "min" => 60,
            "second" | "sec" => 1,
            _ => return None,
        };
        total = total.checked_add(amount.checked_mul(seconds)?)?;
    }
    Some(total)
}

pub(crate) fn parse_hms(value: &str) -> Option<i64> {
    let parts = value.split(':').collect::<Vec<_>>();
    if !(2..=3).contains(&parts.len()) {
        return None;
    }
    let hours = parts[0].parse::<i64>().ok()?;
    let minutes = parts[1].parse::<i64>().ok()?;
    let seconds = parts
        .get(2)
        .and_then(|part| part.split('.').next())
        .unwrap_or("0")
        .parse::<i64>()
        .ok()?;
    Some(hours * 3_600 + minutes * 60 + seconds)
}

pub(crate) fn format_interval_seconds(seconds: i64) -> String {
    if seconds % 86_400 == 0 {
        format!("{} days", seconds / 86_400)
    } else {
        format!("{seconds} seconds")
    }
}

pub(crate) fn add_seconds_to_temporal(value: &str, seconds: i64) -> Result<SqlValue> {
    let trimmed = value.trim();
    let Some((year, month, day)) = parse_date_prefix(trimmed) else {
        return Err(SqlError::InvalidSql(format!(
            "cannot add interval to non-date/time value {value}"
        )));
    };
    let day_seconds = parse_time_prefix(trimmed)
        .map(|(hour, minute, second)| hour as i64 * 3_600 + minute as i64 * 60 + second as i64)
        .unwrap_or(0);
    let total_seconds = days_from_civil(year, month, day) * 86_400 + day_seconds + seconds;
    let mut days = total_seconds.div_euclid(86_400);
    let mut seconds_of_day = total_seconds.rem_euclid(86_400);
    if seconds_of_day < 0 {
        days -= 1;
        seconds_of_day += 86_400;
    }
    let (year, month, day) = civil_from_days(days);
    if trimmed.len() <= 10 {
        Ok(SqlValue::String(format!("{year:04}-{month:02}-{day:02}")))
    } else {
        let hour = seconds_of_day / 3_600;
        let minute = (seconds_of_day % 3_600) / 60;
        let second = seconds_of_day % 60;
        Ok(SqlValue::String(format!(
            "{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}"
        )))
    }
}

pub(crate) fn temporal_epoch_seconds(value: &str) -> Option<i64> {
    let trimmed = value.trim();
    let (year, month, day) = parse_date_prefix(trimmed)?;
    let day_seconds = parse_time_prefix(trimmed)
        .map(|(hour, minute, second)| hour as i64 * 3_600 + minute as i64 * 60 + second as i64)
        .unwrap_or(0);
    Some(days_from_civil(year, month, day) * 86_400 + day_seconds)
}

pub(crate) fn parse_date_prefix(value: &str) -> Option<(i32, u32, u32)> {
    let date = value.get(..10)?;
    let mut parts = date.split('-');
    let year = parts.next()?.parse::<i32>().ok()?;
    let month = parts.next()?.parse::<u32>().ok()?;
    let day = parts.next()?.parse::<u32>().ok()?;
    (1..=12).contains(&month).then_some(())?;
    (1..=31).contains(&day).then_some(())?;
    Some((year, month, day))
}

pub(crate) fn parse_time_prefix(value: &str) -> Option<(u32, u32, u32)> {
    let time = value.split_once(' ')?.1;
    let time = time.split(['+', '-']).next().unwrap_or(time);
    let parts = time.split(':').collect::<Vec<_>>();
    if parts.len() < 2 {
        return None;
    }
    let hour = parts[0].parse::<u32>().ok()?;
    let minute = parts[1].parse::<u32>().ok()?;
    let second = parts
        .get(2)
        .and_then(|part| part.split('.').next())
        .unwrap_or("0")
        .parse::<u32>()
        .ok()?;
    Some((hour, minute, second))
}

pub(crate) fn days_from_civil(year: i32, month: u32, day: u32) -> i64 {
    // i64 throughout: a year near the i32 limits (e.g. from out-of-range input that is then
    // range-checked) overflowed `era * 146_097` in i32 and panicked.
    let year = i64::from(year) - i64::from(month <= 2);
    let era = (if year >= 0 { year } else { year - 399 }) / 400;
    let yoe = year - era * 400;
    let month = i64::from(month);
    let doy = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Calendar date of a day number. Total for every `i64`: day numbers far outside any date
/// range (e.g. from an infinite or huge float) used to overflow `i32` here and panic; the year
/// now saturates, and callers apply PostgreSQL's range checks to the result.
pub(crate) fn civil_from_days(days: i64) -> (i32, u32, u32) {
    let days = days.saturating_add(719_468);
    let era = (if days >= 0 {
        days
    } else {
        days.saturating_sub(146_096)
    }) / 146_097;
    let doe = days - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe.saturating_add(era.saturating_mul(400));
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = mp + if mp < 10 { 3 } else { -9 };
    let year = year.saturating_add(i64::from(month <= 2));
    (
        year.clamp(i64::from(i32::MIN), i64::from(i32::MAX)) as i32,
        month as u32,
        day as u32,
    )
}

pub(crate) fn negate_numeric_value(value: SqlValue) -> Result<SqlValue> {
    match value {
        SqlValue::Null => Ok(SqlValue::Null),
        SqlValue::Int(value) => value
            .checked_neg()
            .map(SqlValue::Int)
            .ok_or_else(|| integer_out_of_range("int8")),
        SqlValue::Float(value) => Ok(SqlValue::Float(-value)),
        SqlValue::String(value) if is_valid_numeric_text(&value) => {
            Ok(SqlValue::String(parse_decimal(&value)?.neg().format()))
        }
        other => Err(SqlError::InvalidSql(format!(
            "cannot apply unary minus to {}",
            other.to_cell()
        ))),
    }
}

pub(crate) fn eval_unary_minus_expr_value(
    expr: &Expr,
    value: SqlValue,
    schema: Option<&TableSchema>,
) -> Result<SqlValue> {
    let pg_type = projected_expr_pg_type(expr, schema);
    eval_unary_minus_typed_value(value, pg_type.as_deref())
}

pub(crate) fn eval_unary_minus_typed_value(
    value: SqlValue,
    pg_type: Option<&str>,
) -> Result<SqlValue> {
    if matches!(pg_type, Some("money")) {
        return Err(SqlError::undefined_function(
            "operator does not exist: - money",
        ));
    }
    if matches!(value, SqlValue::Null) {
        return Ok(SqlValue::Null);
    }
    if matches!(pg_type, Some("interval")) {
        let text = value.to_cell();
        return PgInterval::from_rendered_postgres_text(&text)
            .and_then(PgInterval::checked_neg)
            .map(|interval| SqlValue::String(render_interval(interval)))
            .map_err(|error| postgres_interval_input_error(&text, error));
    }
    if matches!(pg_type, Some("numeric")) {
        return pg_numeric_from_sql_value(value)
            .map(negate_pg_numeric)
            .map(|value| SqlValue::String(value.to_decimal_text()));
    }
    let value =
        negate_numeric_value(value).map_err(|error| remap_integer_overflow(error, pg_type))?;
    enforce_integer_value_type(value, pg_type)
}

pub(crate) fn eval_unary_plus_expr_value(
    expr: &Expr,
    value: SqlValue,
    schema: Option<&TableSchema>,
) -> Result<SqlValue> {
    let pg_type = projected_expr_pg_type(expr, schema);
    eval_unary_plus_typed_value(value, pg_type.as_deref())
}

pub(crate) fn eval_unary_plus_typed_value(
    value: SqlValue,
    pg_type: Option<&str>,
) -> Result<SqlValue> {
    if matches!(pg_type, Some("money")) {
        return Err(SqlError::undefined_function(
            "operator does not exist: + money",
        ));
    }
    Ok(value)
}

pub(crate) fn tsquery_from_sql_value(value: &SqlValue) -> Result<PgTsQuery> {
    match value {
        SqlValue::TsQuery(query) => Ok(query.clone()),
        _ => PgTsQuery::from_postgres_text(&value.to_cell()),
    }
}

pub(crate) fn is_builtin_range_type(pg_type: &str) -> bool {
    matches!(
        pg_type,
        "int4range" | "int8range" | "numrange" | "daterange" | "tsrange" | "tstzrange"
    )
}

pub(crate) fn is_builtin_multirange_type(pg_type: &str) -> bool {
    matches!(
        pg_type,
        "int4multirange"
            | "int8multirange"
            | "nummultirange"
            | "datemultirange"
            | "tsmultirange"
            | "tstzmultirange"
    )
}

pub(crate) fn range_subtype_name(range_type: &str) -> Option<&'static str> {
    match range_type {
        "int4range" => Some("int4"),
        "int8range" => Some("int8"),
        "numrange" => Some("numeric"),
        "daterange" => Some("date"),
        "tsrange" => Some("timestamp"),
        "tstzrange" => Some("timestamptz"),
        _ => None,
    }
}

pub(crate) fn range_type_from_multirange(multirange_type: &str) -> Option<&'static str> {
    match multirange_type {
        "int4multirange" => Some("int4range"),
        "int8multirange" => Some("int8range"),
        "nummultirange" => Some("numrange"),
        "datemultirange" => Some("daterange"),
        "tsmultirange" => Some("tsrange"),
        "tstzmultirange" => Some("tstzrange"),
        _ => None,
    }
}

pub(crate) fn range_family(pg_type: &str) -> Option<(&'static str, &'static str)> {
    match pg_type {
        "int4range" | "int4multirange" => Some(("int4range", "int4multirange")),
        "int8range" | "int8multirange" => Some(("int8range", "int8multirange")),
        "numrange" | "nummultirange" => Some(("numrange", "nummultirange")),
        "daterange" | "datemultirange" => Some(("daterange", "datemultirange")),
        "tsrange" | "tsmultirange" => Some(("tsrange", "tsmultirange")),
        "tstzrange" | "tstzmultirange" => Some(("tstzrange", "tstzmultirange")),
        _ => None,
    }
}

pub(crate) fn range_from_sql_value(value: &SqlValue, range_type: &str) -> Result<Option<PgRange>> {
    if matches!(value, SqlValue::Null) {
        return Ok(None);
    }
    let text = value.to_cell();
    parse_pg_canonical_special(range_type, &text)
        .and_then(|value| {
            value.ok_or_else(|| PgCanonicalValueError::InvalidSpecialValue {
                pg_type: range_type.to_string(),
                value: text.clone(),
            })
        })
        .and_then(|value| match value {
            PgCanonicalValue::Range(range) => Ok(range),
            _ => Err(PgCanonicalValueError::InvalidSpecialValue {
                pg_type: range_type.to_string(),
                value: text.clone(),
            }),
        })
        .map(Some)
        .map_err(|error| postgres_range_input_error(range_type, &text, error))
}

pub(crate) fn multirange_from_sql_value(
    value: &SqlValue,
    multirange_type: &str,
) -> Result<Option<Vec<PgRange>>> {
    if matches!(value, SqlValue::Null) {
        return Ok(None);
    }
    let text = value.to_cell();
    parse_pg_canonical_special(multirange_type, &text)
        .and_then(|value| {
            value.ok_or_else(|| PgCanonicalValueError::InvalidSpecialValue {
                pg_type: multirange_type.to_string(),
                value: text.clone(),
            })
        })
        .and_then(|value| match value {
            PgCanonicalValue::Multirange(ranges) => Ok(ranges),
            _ => Err(PgCanonicalValueError::InvalidSpecialValue {
                pg_type: multirange_type.to_string(),
                value: text.clone(),
            }),
        })
        .map(Some)
        .map_err(|error| postgres_range_input_error(multirange_type, &text, error))
}

pub(crate) fn canonical_range_scalar_value(value: &PgCanonicalValue) -> SqlValue {
    match value {
        PgCanonicalValue::Int4(value) => SqlValue::Int(i64::from(*value)),
        PgCanonicalValue::Int8(value) => SqlValue::Int(*value),
        PgCanonicalValue::Numeric(value) => SqlValue::String(value.to_decimal_text()),
        PgCanonicalValue::Date(value) => SqlValue::String(value.to_iso_text()),
        PgCanonicalValue::Timestamp(value) => SqlValue::String(value.to_iso_text(false)),
        PgCanonicalValue::TimestampTz(value) => SqlValue::String(render_timestamptz(*value)),
        PgCanonicalValue::Int2(value) => SqlValue::Int(i64::from(*value)),
        PgCanonicalValue::Float4(value) => SqlValue::Float(f64::from(value.to_value())),
        PgCanonicalValue::Float8(value) => SqlValue::Float(value.to_value()),
        PgCanonicalValue::Text(value) => SqlValue::String(value.clone()),
        PgCanonicalValue::Time(value) => SqlValue::String(value.to_iso_text()),
        PgCanonicalValue::TimeTz(value) => SqlValue::String(value.to_iso_text()),
        PgCanonicalValue::Interval(value) => SqlValue::String(value.to_postgres_text()),
        _ => SqlValue::Null,
    }
}

#[cfg(test)]
mod numeric_identity_cast_tests {
    use super::*;

    #[test]
    fn canonical_numeric_cast_reuses_owned_text() {
        for text in ["0", "0.00", "12.50", "-0.05", "-12345678901234567890.0010"] {
            let input = text.to_string();
            let allocation = input.as_ptr();
            let SqlValue::String(output) =
                cast_value_to_pg_type_fast(SqlValue::String(input), "numeric").unwrap()
            else {
                panic!("numeric cast must retain its string representation");
            };
            assert_eq!(output, text);
            assert_eq!(
                output.as_ptr(),
                allocation,
                "identity cast must not rebuild {text}"
            );
        }
    }

    #[test]
    fn numeric_cast_matches_full_parser_including_range_limits() {
        let mut inputs = [
            "0",
            "0.00",
            "-0",
            "-0.00",
            "+0012.50",
            "12.",
            ".5",
            "1e3",
            "-1.20e-3",
            " 12.50 ",
            "NaN",
            "INF",
            "-Infinity",
            "",
            "1.2.3",
            "１２",
            "1_000",
            "1e1000000",
            "1e-1000000",
        ]
        .map(str::to_string)
        .to_vec();
        for integer in -100..=100 {
            for fraction in ["", ".0", ".0001", ".1200", ".999999999999999999"] {
                inputs.push(format!("{integer}{fraction}"));
            }
        }
        for digits in [131_072, 131_073] {
            inputs.push("9".repeat(digits));
        }
        for digits in [16_383, 16_384] {
            inputs.push(format!("0.{}", "0".repeat(digits)));
            inputs.push(format!("-0.{}1", "0".repeat(digits - 1)));
        }
        for input in inputs {
            let expected = PgNumeric::from_postgres_text(&input);
            let actual = cast_value_to_pg_type_fast(SqlValue::String(input.clone()), "numeric");
            match expected {
                Ok(expected) => assert_eq!(
                    actual.unwrap(),
                    SqlValue::String(expected.to_decimal_text())
                ),
                Err(PgCanonicalValueError::NumericOverflow) => {
                    assert_eq!(actual.unwrap_err().sqlstate(), "22003");
                }
                Err(_) => assert_eq!(actual.unwrap_err().sqlstate(), "22P02"),
            }
        }
    }
}

/// PostgreSQL's time input ignores a leading date, so `'2026-10-14 10:29:59'::time` and
/// `timestamp::time` give `10:29:59`. A timestamptz is rendered in the session zone first, so its
/// trailing offset is dropped as well.
fn time_after_date_prefix(text: &str) -> Option<PgTime> {
    let text = text.trim();
    let (date, rest) = text.split_once([' ', 'T'])?;
    PgDate::from_postgres_text(date).ok()?;
    let rest = rest.trim();
    PgTime::from_postgres_text(rest).ok().or_else(|| {
        let cut = rest.rfind(['+', '-'])?;
        PgTime::from_postgres_text(&rest[..cut]).ok()
    })
}

/// The jsonb type name PostgreSQL's jsonb casts report.
fn jsonb_kind_name(value: &JsonValue) -> &'static str {
    match value {
        JsonValue::Null => "null",
        JsonValue::Bool(_) => "boolean",
        JsonValue::String(_) => "string",
        JsonValue::Array(_) => "array",
        JsonValue::Object(_) => "object",
        JsonValue::Number(_) => "numeric",
    }
}

#[inline(never)]
fn cast_value_to_numeric(value: SqlValue) -> Result<SqlValue> {
    match value {
        SqlValue::Json(value) => {
            if let JsonValue::Number(number) = value.as_ref() {
                // Preserve arbitrary-precision JSON numbers instead of
                // rounding clinical thresholds through f64.
                parse_numeric_value(&number.to_string())
            } else {
                let kind = jsonb_kind_name(&value);
                Err(SqlError::data_exception(
                    "22023",
                    format!("cannot cast jsonb {kind} to type numeric"),
                    None,
                ))
            }
        }
        SqlValue::Int(value) => Ok(SqlValue::String(value.to_string())),
        SqlValue::String(value) => parse_numeric_value(&value),
        SqlValue::Float(value) => Ok(SqlValue::String(if value.is_nan() {
            "NaN".to_string()
        } else if value == f64::INFINITY {
            "Infinity".to_string()
        } else if value == f64::NEG_INFINITY {
            "-Infinity".to_string()
        } else {
            canonical_float_decimal(value)?
        })),
        other => Err(SqlError::InvalidTextRepresentation(format!(
            "cannot cast {} to numeric",
            other.to_cell()
        ))),
    }
}

fn parse_numeric_value(value: &str) -> Result<SqlValue> {
    PgNumeric::from_postgres_text(value)
        .map(|value| SqlValue::String(value.to_decimal_text()))
        .map_err(|error| match error {
            PgCanonicalValueError::NumericOverflow => {
                SqlError::numeric_value_out_of_range("value overflows numeric format")
            }
            _ => SqlError::InvalidTextRepresentation(format!(
                "invalid input syntax for type numeric: \"{value}\""
            )),
        })
}

/// Text an integer type's input function reads: optional sign and digits.
fn is_integer_literal_text(text: &str) -> bool {
    let digits = text.trim();
    let digits = digits.strip_prefix(['+', '-']).unwrap_or(digits);
    !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
}

fn pg_integer_type_name(pg_type: &str) -> &'static str {
    match pg_type {
        "int2" => "smallint",
        "int8" => "bigint",
        _ => "integer",
    }
}

/// `bit_in`'s message for an invalid digit: the first character that is not
/// a binary (or, after an `x` prefix, hexadecimal) digit.
pub(crate) fn bit_input_error(pg_type: &str, text: &str) -> SqlError {
    let (hex, digits) = match text.chars().next() {
        Some('x' | 'X') => (true, &text[1..]),
        Some('b' | 'B') => (false, &text[1..]),
        _ => (false, text),
    };
    let invalid = digits.chars().find(|c| {
        if hex {
            !c.is_ascii_hexdigit()
        } else {
            !matches!(c, '0' | '1')
        }
    });
    match invalid {
        Some(c) => SqlError::data_exception_public(
            "22P02",
            format!(
                "\"{c}\" is not a valid {} digit",
                if hex { "hexadecimal" } else { "binary" }
            ),
            None,
        ),
        None => SqlError::InvalidTextRepresentation(format!(
            "invalid input syntax for type {pg_type}: \"{text}\""
        )),
    }
}

/// The integer types' input function (`int2in`, `int4in`, `int8in`):
/// surrounding whitespace, an optional sign, then decimal digits or a
/// `0x`/`0o`/`0b` prefix, with single underscores between digits or after a prefix. Text in any
/// other form (`34.5`, `1e3`) is invalid input, never rounded.
pub(crate) fn pg_integer_input(text: &str, pg_type: &str) -> Result<i64> {
    let invalid = || {
        SqlError::InvalidTextRepresentation(format!(
            "invalid input syntax for type {}: \"{text}\"",
            pg_integer_type_name(pg_type)
        ))
    };
    let out_of_range = || {
        SqlError::numeric_value_out_of_range(format!(
            "value \"{text}\" is out of range for type {}",
            pg_integer_type_name(pg_type)
        ))
    };
    let is_space = |c: char| matches!(c, ' ' | '\t' | '\n' | '\r' | '\x0b' | '\x0c');
    let body = text.trim_matches(is_space);
    let (negative, body) = match body.as_bytes().first() {
        Some(b'-') => (true, &body[1..]),
        Some(b'+') => (false, &body[1..]),
        _ => (false, body),
    };
    let (radix, digits) = match body.get(..2).map(str::to_ascii_lowercase).as_deref() {
        Some("0x") => (16, &body[2..]),
        Some("0o") => (8, &body[2..]),
        Some("0b") => (2, &body[2..]),
        _ => (10, body),
    };
    let digits = if radix == 10 {
        digits
    } else {
        digits.strip_prefix('_').unwrap_or(digits)
    };
    if digits.is_empty()
        || digits.starts_with('_')
        || digits.ends_with('_')
        || digits.contains("__")
    {
        return Err(invalid());
    }
    let mut magnitude: u128 = 0;
    for c in digits.chars() {
        if c == '_' {
            continue;
        }
        let digit = c.to_digit(radix).ok_or_else(invalid)?;
        magnitude = magnitude
            .checked_mul(u128::from(radix))
            .and_then(|value| value.checked_add(u128::from(digit)))
            .ok_or_else(out_of_range)?;
    }
    let value = if negative {
        0i128.checked_sub(i128::try_from(magnitude).map_err(|_| out_of_range())?)
    } else {
        i128::try_from(magnitude).ok()
    }
    .ok_or_else(out_of_range)?;
    let (min, max) = match pg_type {
        "int2" => (i128::from(i16::MIN), i128::from(i16::MAX)),
        "int4" => (i128::from(i32::MIN), i128::from(i32::MAX)),
        _ => (i128::from(i64::MIN), i128::from(i64::MAX)),
    };
    if value < min || value > max {
        return Err(out_of_range());
    }
    Ok(value as i64)
}

/// Text read by a type's input function: integer targets go through
/// [`pg_integer_input`]; `None` for other targets (their conversion already
/// is the input function).
/// Whether values of `pg_type` reach another type through PostgreSQL's I/O
/// conversion (the string category): a cast reads their text with the
/// target type's input function instead of converting a number.
pub(crate) fn is_string_category_source(pg_type: &str) -> bool {
    matches!(pg_type, "text" | "varchar" | "bpchar" | "name" | "unknown")
}

/// The cast of `value`, of type `source`, to `target` when `source` is a
/// string-category type and `target` an integer type: the input function.
/// `None` when the general cast applies.
pub(crate) fn string_source_cast_value(
    value: &SqlValue,
    source: Option<&str>,
    target: &str,
) -> Option<Result<SqlValue>> {
    if !source.is_some_and(is_string_category_source) {
        return None;
    }
    text_input_integer_value(value, target)
}

pub(crate) fn text_input_integer_value(
    value: &SqlValue,
    pg_type: &str,
) -> Option<Result<SqlValue>> {
    match (value, pg_type) {
        (SqlValue::String(text), "int2" | "int4" | "int8") => {
            Some(pg_integer_input(text, pg_type).map(SqlValue::Int))
        }
        _ => None,
    }
}

fn builtin_range_element_type(pg_type: &str) -> Option<&'static str> {
    Some(match pg_type {
        "int4range" => "int4",
        "int8range" => "int8",
        "numrange" => "numeric",
        "tsrange" => "timestamp",
        "tstzrange" => "timestamptz",
        "daterange" => "date",
        _ => return None,
    })
}

/// `multirange_in`'s syntax check, with PostgreSQL's DETAIL for each
/// malformation; each range it contains gets [`pg_range_literal_bounds`]'s
/// check as it closes, in input order.
pub(crate) fn pg_multirange_literal_check(pg_type: &str, text: &str) -> Result<()> {
    let malformed = |detail: &str| {
        SqlError::with_detail(
            SqlError::InvalidTextRepresentation(format!(
                "malformed multirange literal: \"{text}\""
            )),
            detail,
        )
    };
    #[derive(Clone, Copy, PartialEq)]
    enum State {
        BeforeRange,
        InRange,
        InRangeEscaped,
        InRangeQuoted,
        InRangeQuotedEscaped,
        AfterRange,
        Finished,
    }
    let bytes = text.as_bytes();
    let mut at = 0;
    while at < bytes.len() && bytes[at].is_ascii_whitespace() {
        at += 1;
    }
    if bytes.get(at) != Some(&b'{') {
        return Err(malformed("Missing left brace."));
    }
    at += 1;
    let mut state = State::BeforeRange;
    let mut ranges_seen = 0;
    let mut range_start = 0;
    let range_type = range_type_from_multirange(pg_type).unwrap_or(pg_type);
    while state != State::Finished {
        let Some(&ch) = bytes.get(at) else {
            return Err(malformed("Unexpected end of input."));
        };
        if ch.is_ascii_whitespace() {
            at += 1;
            continue;
        }
        match state {
            State::BeforeRange => {
                if ch == b'[' || ch == b'(' {
                    range_start = at;
                    state = State::InRange;
                } else if ch == b'}' && ranges_seen == 0 {
                    state = State::Finished;
                } else if bytes[at..].len() >= 5 && bytes[at..at + 5].eq_ignore_ascii_case(b"empty")
                {
                    ranges_seen += 1;
                    at += 4;
                    state = State::AfterRange;
                } else {
                    return Err(malformed("Expected range start."));
                }
            }
            State::InRange => {
                if ch == b']' || ch == b')' {
                    pg_range_literal_bounds(range_type, &text[range_start..=at])?;
                    ranges_seen += 1;
                    state = State::AfterRange;
                } else if ch == b'"' {
                    state = State::InRangeQuoted;
                } else if ch == b'\\' {
                    state = State::InRangeEscaped;
                }
            }
            State::InRangeEscaped => state = State::InRange,
            State::InRangeQuoted => {
                if ch == b'"' {
                    if bytes.get(at + 1) == Some(&b'"') {
                        at += 1;
                    } else {
                        state = State::InRange;
                    }
                } else if ch == b'\\' {
                    state = State::InRangeQuotedEscaped;
                }
            }
            State::InRangeQuotedEscaped => state = State::InRangeQuoted,
            State::AfterRange => {
                if ch == b',' {
                    state = State::BeforeRange;
                } else if ch == b'}' {
                    state = State::Finished;
                } else {
                    return Err(malformed("Expected comma or end of multirange."));
                }
            }
            State::Finished => {}
        }
        at += 1;
    }
    if bytes[at..].iter().any(|byte| !byte.is_ascii_whitespace()) {
        return Err(malformed("Junk after closing right brace."));
    }
    Ok(())
}

/// `range_parse`'s syntax check: `empty`, or `[`/`(`, lower, `,`, upper,
/// `]`/`)`, with PostgreSQL's DETAIL for each malformation. Returns the
/// unquoted bounds (`None` for an omitted, infinite bound), `None` for
/// `empty`.
pub(crate) fn pg_range_literal_bounds(
    pg_type: &str,
    text: &str,
) -> Result<Option<(Option<String>, Option<String>)>> {
    let malformed = |detail: &str| {
        SqlError::with_detail(
            SqlError::InvalidTextRepresentation(format!("malformed range literal: \"{text}\"")),
            detail,
        )
    };
    let _ = pg_type;
    let chars = text.chars().collect::<Vec<_>>();
    let mut at = 0;
    let skip_space = |at: &mut usize| {
        while *at < chars.len() && chars[*at].is_whitespace() {
            *at += 1;
        }
    };
    skip_space(&mut at);
    let rest = chars[at..].iter().collect::<String>();
    if rest.len() >= 5 && rest[..5].eq_ignore_ascii_case("empty") {
        let mut after = at + 5;
        skip_space(&mut after);
        if after != chars.len() {
            return Err(malformed("Junk after \"empty\" key word."));
        }
        return Ok(None);
    }
    if !matches!(chars.get(at), Some('[' | '(')) {
        return Err(malformed("Missing left parenthesis or bracket."));
    }
    at += 1;
    // One bound: quoted segments and backslash escapes are literal text.
    let read_bound = |at: &mut usize, closers: &[char]| -> Result<(Option<String>, char)> {
        let mut value = String::new();
        let mut any = false;
        let mut quoted = false;
        loop {
            let Some(&c) = chars.get(*at) else {
                return Err(malformed("Unexpected end of input."));
            };
            *at += 1;
            if quoted {
                match c {
                    '"' if chars.get(*at) == Some(&'"') => {
                        value.push('"');
                        *at += 1;
                    }
                    '"' => quoted = false,
                    '\\' => {
                        let Some(&next) = chars.get(*at) else {
                            return Err(malformed("Unexpected end of input."));
                        };
                        value.push(next);
                        *at += 1;
                    }
                    other => value.push(other),
                }
                continue;
            }
            match c {
                '"' => {
                    quoted = true;
                    any = true;
                }
                '\\' => {
                    let Some(&next) = chars.get(*at) else {
                        return Err(malformed("Unexpected end of input."));
                    };
                    value.push(next);
                    *at += 1;
                    any = true;
                }
                c if closers.contains(&c) => {
                    return Ok(((any || !value.is_empty()).then_some(value), c));
                }
                c => {
                    value.push(c);
                    any = true;
                }
            }
        }
    };
    let (lower, separator) = read_bound(&mut at, &[',', ']', ')'])?;
    if separator != ',' {
        return Err(malformed("Missing comma after lower bound."));
    }
    let (upper, closer) = read_bound(&mut at, &[',', ']', ')'])?;
    if closer == ',' {
        return Err(malformed("Too many commas."));
    }
    skip_space(&mut at);
    if at != chars.len() {
        return Err(malformed("Junk after right parenthesis or bracket."));
    }
    Ok(Some((lower, upper)))
}

/// Unsigned integer text (decimal, `0x` hex or leading-zero octal, as
/// `strtoul` with base 0 reads it) too large for a transaction id type.
fn transaction_id_overflows(pg_type: &str, text: &str) -> bool {
    let digits = text.trim();
    let (radix, digits) = if let Some(hex) = digits
        .strip_prefix("0x")
        .or_else(|| digits.strip_prefix("0X"))
    {
        (16, hex)
    } else if digits.len() > 1 && digits.starts_with('0') {
        (8, &digits[1..])
    } else {
        (10, digits)
    };
    if digits.is_empty() || !digits.chars().all(|c| c.is_digit(radix)) {
        return false;
    }
    let limit = if pg_type == "xid8" {
        u128::from(u64::MAX)
    } else {
        u128::from(u32::MAX)
    };
    match u128::from_str_radix(digits, radix) {
        Ok(value) => value > limit,
        Err(_) => true,
    }
}
