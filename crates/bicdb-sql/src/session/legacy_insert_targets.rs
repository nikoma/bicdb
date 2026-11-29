//! Shallow VALUES lowering shared by rule and INSTEAD OF INSERT consumers,
//! which bind NEW to whole columns, and existing array slice assignments.

use super::*;
use crate::parse_compat_postfix::{parse_insert_target, split_insert_target, InsertTargetPart};

enum Target {
    Whole,
    Element {
        suffix: String,
        pg_type: String,
    },
    Field {
        field: String,
        pg_type: String,
        attributes: Vec<String>,
    },
}

pub(super) fn lower_values_slices(
    db: &BicDb,
    table: &str,
    insert: &Insert,
) -> Result<Option<Insert>> {
    if !insert.source.as_ref().is_some_and(|source| {
        source.with.is_none() && matches!(source.body.as_ref(), SetExpr::Values(_))
    }) {
        return Ok(None);
    }
    for name in &insert.columns {
        let name = object_name_parts(name).pop().unwrap_or_default();
        if parse_insert_target(&name)?.is_some_and(|(_, path)| {
            path.iter()
                .any(|part| matches!(part, InsertTargetPart::Slice { .. }))
        }) {
            return lower(db, table, insert).map(Some);
        }
    }
    Ok(None)
}

pub(crate) fn lower(db: &BicDb, table: &str, insert: &Insert) -> Result<Insert> {
    let unsupported = || {
        SqlError::Unsupported(
            "INSERT indirection with rules or INSTEAD OF triggers requires shallow VALUES targets"
                .into(),
        )
    };
    let mut insert = insert.clone();
    let source = insert.source.as_mut().ok_or_else(unsupported)?;
    let SetExpr::Values(values) = source.body.as_mut() else {
        return Err(unsupported());
    };
    if source.with.is_some() {
        return Err(unsupported());
    }
    let schema = load_schema_shared(db, table)?;
    let view = load_view(db, table)?;
    let mut columns: Vec<String> = Vec::new();
    let mut partial: Vec<bool> = Vec::new();
    let mut targets = Vec::with_capacity(insert.columns.len());
    for name in &insert.columns {
        let name = object_name_parts(name).pop().unwrap_or_default();
        let parsed = parse_insert_target(&name)?;
        let (base, path) = parsed
            .as_ref()
            .map_or((name.as_str(), &[][..]), |(base, path)| {
                (base.as_str(), path.as_slice())
            });
        let column = schema
            .as_deref()
            .and_then(|schema| schema.column(base))
            .filter(|column| !column.hidden);
        let view_column = view
            .as_ref()
            .and_then(|view| view.columns.iter().find(|column| column.name == base));
        let contents = column
            .or(view_column)
            .ok_or_else(|| SqlError::UndefinedColumn {
                table: table.to_string(),
                column: base.to_string(),
            })?;
        let actual = super::insert_targets::structural_type(contents);
        let slot = if let Some(slot) = columns.iter().position(|name| name == base) {
            if path.is_empty() || !partial[slot] {
                return Err(SqlError::data_exception_public(
                    "42701",
                    format!("column \"{base}\" specified more than once"),
                    None,
                ));
            }
            slot
        } else {
            let slot = columns.len();
            columns.push(base.to_string());
            partial.push(!path.is_empty());
            slot
        };
        let has_array_slice = path
            .iter()
            .any(|part| matches!(part, InsertTargetPart::Slice { .. }))
            && path.iter().all(|part| {
                matches!(
                    part,
                    InsertTargetPart::Index(_) | InsertTargetPart::Slice { .. }
                )
            });
        let target = match path {
            [] => Target::Whole,
            [InsertTargetPart::Index(_) | InsertTargetPart::Slice { .. }, ..]
                if (actual.pg_type.ends_with("[]") && (path.len() == 1 || has_array_slice))
                    || (actual.pg_type == "jsonb"
                        && path
                            .iter()
                            .all(|part| matches!(part, InsertTargetPart::Index(_)))) =>
            {
                let (_, suffix) = split_insert_target(&name)?.ok_or_else(unsupported)?;
                Target::Element {
                    suffix: suffix.to_string(),
                    pg_type: contents.pg_type.clone(),
                }
            }
            [InsertTargetPart::Field(field)] => {
                let ty = column
                    .and_then(|column| column.user_type.as_ref())
                    .filter(|ty| !ty.array)
                    .ok_or_else(unsupported)?;
                let UserTypeKind::Composite { attributes, .. } = &ty.kind else {
                    return Err(unsupported());
                };
                let attributes = attributes
                    .iter()
                    .filter(|attribute| !attribute.dropped)
                    .map(|attribute| attribute.name.clone())
                    .collect::<Vec<_>>();
                if !attributes.contains(field) {
                    return Err(SqlError::UndefinedColumn {
                        table: ty.formatted_name(),
                        column: field.clone(),
                    });
                }
                Target::Field {
                    field: field.clone(),
                    pg_type: ty.formatted_name(),
                    attributes,
                }
            }
            _ => return Err(unsupported()),
        };
        targets.push((slot, target));
    }

    for row in &mut values.rows {
        if row.len() != targets.len() {
            return Err(super::functions_insert::insert_width_error(
                if row.len() < targets.len() {
                    "INSERT has more target columns than expressions"
                } else {
                    "INSERT has more expressions than target columns"
                },
            ));
        }
        let mut built: Vec<Option<String>> = vec![None; columns.len()];
        for ((slot, target), value) in targets.iter().zip(row.iter()) {
            let previous = &mut built[*slot];
            if expr_is_default(value) && !matches!(target, Target::Whole) {
                return Err(SqlError::Unsupported(
                    match target {
                        Target::Element { .. } => "cannot set an array element to DEFAULT",
                        Target::Field { .. } => "cannot set a subfield to DEFAULT",
                        Target::Whole => unreachable!("whole-column DEFAULT is accepted"),
                    }
                    .into(),
                ));
            }
            let value = value.to_string();
            let next = match target {
                Target::Whole => value,
                Target::Element { suffix, pg_type } => {
                    let lhs = Ident::with_quote('"', columns[*slot].clone());
                    let start = previous
                        .take()
                        .unwrap_or_else(|| format!("CAST(NULL AS {pg_type})"));
                    let update = rewrite_update_array_assignments(&format!(
                        "UPDATE bicdb_target SET {lhs}{suffix} = ({value})"
                    ))
                    .ok_or_else(unsupported)?;
                    let marker = format!("bicdb_array_assign({lhs},");
                    let (_, tail) = update.split_once(&marker).ok_or_else(unsupported)?;
                    format!("bicdb_array_assign({start},{tail}")
                }
                Target::Field {
                    field,
                    pg_type,
                    attributes,
                } => {
                    let items = attributes
                        .iter()
                        .map(|name| {
                            if name == field {
                                return value.clone();
                            }
                            match previous {
                                Some(previous) => {
                                    let name = Ident::with_quote('"', name.clone());
                                    format!("({previous}).{name}")
                                }
                                None => "NULL".to_string(),
                            }
                        })
                        .collect::<Vec<_>>();
                    format!("CAST(ROW({}) AS {pg_type})", items.join(", "))
                }
            };
            *previous = Some(next);
        }
        row.content = built
            .iter()
            .map(|value| parse_routine_expr(value.as_deref().expect("column has a target")))
            .collect::<Result<_>>()?;
    }
    insert.columns = columns
        .into_iter()
        .map(|name| ObjectName::from(vec![Ident::with_quote('"', name)]))
        .collect();
    Ok(insert)
}
