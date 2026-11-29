//! Typed indirection targets for INSERT. The source is evaluated by the
//! ordinary executor. Only the resulting values are applied to the targets.

use super::*;
use crate::parse_compat_postfix::{parse_insert_target, InsertTargetPart, INSERT_TARGET_PREFIX};

pub(crate) struct InsertTargets {
    pub(crate) columns: Vec<String>,
    pub(crate) targets: Vec<InsertTarget>,
}

pub(crate) struct InsertTarget {
    slot: usize,
    pub(crate) value_type: ColumnSchema,
    path: Vec<AssignmentStep>,
}

struct AssignmentStep {
    column: ColumnSchema,
    kind: AssignmentKind,
}

enum AssignmentKind {
    Field {
        position: usize,
        attributes: Vec<CompositeAttributeSchema>,
    },
    Index(Expr),
    JsonbKeys(Vec<Expr>),
}

impl InsertTarget {
    pub(super) fn check_default(&self) -> Result<()> {
        let message = match self.path.first().map(|step| &step.kind) {
            Some(AssignmentKind::Field { .. }) => "cannot set a subfield to DEFAULT",
            Some(AssignmentKind::Index(_) | AssignmentKind::JsonbKeys(_)) => {
                "cannot set an array element to DEFAULT"
            }
            None => return Ok(()),
        };
        Err(SqlError::Unsupported(message.into()))
    }
}

pub(crate) fn has_insert_indirection(insert: &Insert) -> bool {
    insert.columns.iter().any(|name| {
        name.0
            .last()
            .and_then(|part| part.as_ident())
            .is_some_and(|ident| ident.value.starts_with(INSERT_TARGET_PREFIX))
    })
}

impl InsertTargets {
    pub(crate) fn bind(table: &str, schema: &TableSchema, insert: &Insert) -> Result<Option<Self>> {
        if !has_insert_indirection(insert) {
            return Ok(None);
        }
        let mut columns = Vec::new();
        let mut partial: Vec<bool> = Vec::new();
        let mut targets = Vec::new();
        for name in &insert.columns {
            let name = object_name_parts(name).pop().unwrap_or_default();
            let (base, parts) = parse_insert_target(&name)?.unwrap_or((name, Vec::new()));
            let Some(column) = schema.column(&base).filter(|column| !column.hidden) else {
                return Err(SqlError::data_exception_public(
                    "42703",
                    format!("column \"{base}\" of relation \"{table}\" does not exist"),
                    None,
                ));
            };
            let is_partial = !parts.is_empty();
            let slot = if let Some(index) = columns.iter().position(|name| name == &base) {
                if !is_partial || !partial[index] {
                    return Err(SqlError::data_exception_public(
                        "42701",
                        format!("column \"{base}\" specified more than once"),
                        None,
                    ));
                }
                index
            } else {
                let position = columns.len();
                columns.push(base);
                partial.push(is_partial);
                position
            };
            let mut value_type = column.clone();
            let mut path = Vec::new();
            let mut parts = parts.into_iter().peekable();
            while let Some(part) = parts.next() {
                let actual = structural_type(&value_type);
                let (kind, child) = match part {
                    InsertTargetPart::Field(field) => {
                        let Some(ty) = actual.user_type.as_ref().filter(|ty| !ty.array) else {
                            return Err(not_composite(&actual.pg_type));
                        };
                        let UserTypeKind::Composite { attributes, .. } = &ty.kind else {
                            return Err(not_composite(&actual.pg_type));
                        };
                        let attributes = attributes
                            .iter()
                            .filter(|attribute| !attribute.dropped)
                            .cloned()
                            .collect::<Vec<_>>();
                        let position = attributes
                            .iter()
                            .position(|attribute| attribute.name == field)
                            .ok_or_else(|| {
                                SqlError::data_exception_public(
                                    "42703",
                                    format!(
                                        "cannot assign to field \"{field}\" of column \"{}\" because there is no such column in data type {}",
                                        value_type.name,
                                        ty.formatted_name()
                                    ),
                                    None,
                                )
                            })?;
                        let attribute = &attributes[position];
                        let mut child = text_column_schema(attribute.name.clone());
                        child.pg_type = attribute.pg_type.clone();
                        child.user_type = attribute.user_type.clone();
                        child.type_modifier = attribute.type_modifier.clone();
                        (
                            AssignmentKind::Field {
                                position,
                                attributes,
                            },
                            child,
                        )
                    }
                    InsertTargetPart::Slice => {
                        return Err(SqlError::Unsupported(
                            "INSERT array slice targets require shallow VALUES assignment".into(),
                        ));
                    }
                    InsertTargetPart::Index(index) if actual.pg_type == "jsonb" => {
                        let mut keys = vec![index];
                        while let Some(InsertTargetPart::Index(index)) =
                            parts.next_if(|part| matches!(part, InsertTargetPart::Index(_)))
                        {
                            keys.push(index);
                        }
                        (AssignmentKind::JsonbKeys(keys), actual)
                    }
                    InsertTargetPart::Index(index) => {
                        if matches!(parts.peek(), Some(InsertTargetPart::Index(_))) {
                            return Err(SqlError::Unsupported(
                                "multidimensional INSERT subscripts are unsupported".into(),
                            ));
                        }
                        let mut child = text_column_schema(value_type.name.clone());
                        child.type_modifier = actual.type_modifier.clone();
                        if let Some(ty) = actual.user_type.as_ref().filter(|ty| ty.array) {
                            let mut element = ty.clone();
                            element.array = false;
                            child.pg_type = element.formatted_name();
                            child.user_type = Some(element);
                        } else {
                            child.pg_type = actual
                                .pg_type
                                .strip_suffix("[]")
                                .ok_or_else(|| {
                                    SqlError::data_exception_public(
                                        "42804",
                                        format!("cannot subscript type {}", actual.pg_type),
                                        None,
                                    )
                                })?
                                .to_string();
                        }
                        (AssignmentKind::Index(index), child)
                    }
                };
                path.push(AssignmentStep {
                    column: value_type,
                    kind,
                });
                value_type = child;
            }
            targets.push(InsertTarget {
                slot,
                path,
                value_type,
            });
        }
        Ok(Some(Self { columns, targets }))
    }

    pub(crate) fn source_columns(&self) -> Vec<String> {
        self.targets
            .iter()
            .map(|target| self.columns[target.slot].clone())
            .collect()
    }

    pub(super) fn check_width(&self, width: usize) -> Result<()> {
        if width != self.targets.len() {
            return Err(super::functions_insert::insert_width_error(
                if width < self.targets.len() {
                    "INSERT has more target columns than expressions"
                } else {
                    "INSERT has more expressions than target columns"
                },
            ));
        }
        Ok(())
    }

    pub(super) fn project(
        &self,
        session: &mut SqlSession<'_>,
        values: Vec<SqlValue>,
    ) -> Result<Vec<SqlValue>> {
        self.check_width(values.len())?;
        let mut columns = vec![SqlValue::Null; self.columns.len()];
        for (target, value) in self.targets.iter().zip(values) {
            let slot = &mut columns[target.slot];
            *slot = if target.path.is_empty() {
                value
            } else {
                let value = cast_value_to_column_type(value, &target.value_type)?;
                assign(
                    session,
                    std::mem::replace(slot, SqlValue::Null),
                    &target.path,
                    value,
                    true,
                )?
            };
        }
        Ok(columns)
    }
}

pub(super) fn structural_type(column: &ColumnSchema) -> ColumnSchema {
    let mut result = column.clone();
    while let Some(UserTypeKind::Domain {
        base_type,
        base_user_type,
        type_modifier,
        ..
    }) = result
        .user_type
        .as_ref()
        .filter(|ty| !ty.array)
        .map(|ty| &ty.kind)
    {
        result.pg_type = base_type.clone();
        result.type_modifier = type_modifier.clone();
        result.user_type = base_user_type.as_deref().cloned();
    }
    result
}

fn not_composite(pg_type: &str) -> SqlError {
    SqlError::data_exception_public("42804", format!("type {pg_type} is not composite"), None)
}

fn assign(
    session: &mut SqlSession<'_>,
    current: SqlValue,
    path: &[AssignmentStep],
    value: SqlValue,
    root: bool,
) -> Result<SqlValue> {
    let Some((step, rest)) = path.split_first() else {
        return Ok(value);
    };
    let updated = match &step.kind {
        AssignmentKind::Field {
            position,
            attributes,
        } => {
            let mut composite = match current {
                SqlValue::Null => SqlComposite {
                    type_oid: None,
                    type_name: "record".into(),
                    fields: attributes
                        .iter()
                        .map(|attribute| SqlCompositeField {
                            name: attribute.name.clone(),
                            pg_type: attribute.pg_type.clone(),
                            value: SqlValue::Null,
                        })
                        .collect(),
                },
                SqlValue::Composite(composite) => composite,
                SqlValue::Json(json) => pg_composite_from_array_json(&json)
                    .ok_or_else(|| not_composite(&step.column.pg_type))?,
                current => {
                    match cast_value_to_column_type(current, &structural_type(&step.column))? {
                        SqlValue::Composite(composite) => composite,
                        _ => return Err(not_composite(&step.column.pg_type)),
                    }
                }
            };
            let field = composite
                .fields
                .get_mut(*position)
                .ok_or_else(|| not_composite(&step.column.pg_type))?;
            field.value = assign(
                session,
                std::mem::replace(&mut field.value, SqlValue::Null),
                rest,
                value,
                false,
            )?;
            SqlValue::Composite(composite)
        }
        AssignmentKind::JsonbKeys(keys) => {
            let keys = keys
                .iter()
                .map(|key| session.eval_session_expr(key))
                .collect::<Result<Vec<_>>>()?;
            eval_jsonb_subscript_assign(&current, &keys, &value)?
        }
        AssignmentKind::Index(index) => {
            let index = session.eval_session_expr(index)?;
            let index = sql_value_i64(&index).ok_or_else(|| {
                SqlError::data_exception_public(
                    "2202E",
                    "array subscript must not be null or noninteger",
                    None,
                )
            })?;
            i32::try_from(index).map_err(|_| {
                SqlError::numeric_value_out_of_range("array subscript is out of range")
            })?;
            let (mut values, lower) = match array_json_parts(&current, "INSERT array assignment")? {
                Some((values, bounds)) if bounds.len() <= 1 => (
                    values
                        .as_array()
                        .expect("array_json_parts validated the array")
                        .clone(),
                    bounds.first().copied().map(i64::from).unwrap_or(index),
                ),
                Some(_) => {
                    return Err(SqlError::Unsupported(
                        "multidimensional INSERT array assignment is unsupported".into(),
                    ))
                }
                None => (Vec::new(), index),
            };
            let new_lower = if values.is_empty() {
                index
            } else {
                lower.min(index)
            };
            let new_upper = index.max(lower + values.len() as i64 - 1);
            let span = checked_array_expansion_span(new_lower, new_upper)?;
            let mut replacement = vec![JsonValue::Null; span];
            for (offset, value) in values.drain(..).enumerate() {
                replacement[(lower - new_lower) as usize + offset] = value;
            }
            let slot = &mut replacement[(index - new_lower) as usize];
            let previous = json_to_sql_value(&std::mem::replace(slot, JsonValue::Null));
            *slot = composite_array_element_json(assign(session, previous, rest, value, false)?);
            array_json_value_with_lower_bounds(
                JsonValue::Array(replacement),
                vec![new_lower as i32],
            )
        }
    };
    // A domain on the base column is checked after the whole INSERT row is
    // assembled. A nested domain receives one assignment at each traversal.
    if !root
        && step
            .column
            .user_type
            .as_ref()
            .is_some_and(|ty| !ty.array && matches!(ty.kind, UserTypeKind::Domain { .. }))
    {
        cast_value_to_column_type(updated, &step.column)
    } else {
        Ok(updated)
    }
}
