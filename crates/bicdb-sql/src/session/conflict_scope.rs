//! The proposed row is visible as EXCLUDED in DO UPDATE expressions and its
//! WHERE clause. It has no system columns and is outside RETURNING's scope.
//! An explicit target alias also controls how those expressions name the
//! existing row.
use super::*;
use sqlparser::ast::{SelectItemQualifiedWildcardKind, Visit, Visitor};
use std::ops::ControlFlow;

pub(super) fn validate_conflict_references(
    insert: &Insert,
    table: &str,
    schema: &TableSchema,
) -> Result<()> {
    let Some(OnInsert::OnConflict(conflict)) = &insert.on else {
        return Ok(());
    };
    let target_alias = insert.table_alias.as_ref().map_or_else(
        || catalog_display_name(table),
        |alias| ident_value(&alias.alias),
    );
    let target_is_excluded = target_alias == "excluded";
    let mut scope = ConflictScope {
        aliased_target: insert.table_alias.as_ref().map(|_| AliasedTarget {
            relation: catalog_display_name(table),
            alias: target_alias,
        }),
        schema,
        target_is_excluded,
        has_update: matches!(conflict.action, OnConflictAction::DoUpdate(_)),
        returning: false,
        local_qualifiers: Vec::new(),
    };

    if let OnConflictAction::DoUpdate(update) = &conflict.action {
        for assignment in &update.assignments {
            scope.walk(&assignment.value)?;
        }
        if let Some(selection) = &update.selection {
            scope.walk(selection)?;
        }
    }
    if let Some(items) = &insert.returning {
        scope.returning = true;
        for item in items {
            if let Some(error) = scope.item_error(item) {
                return Err(error);
            }
            scope.walk(item)?;
        }
    }
    Ok(())
}

struct AliasedTarget {
    relation: String,
    alias: String,
}

struct ConflictScope<'a> {
    aliased_target: Option<AliasedTarget>,
    schema: &'a TableSchema,
    target_is_excluded: bool,
    has_update: bool,
    returning: bool,
    local_qualifiers: Vec<BTreeSet<String>>,
}

impl ConflictScope<'_> {
    fn walk(&mut self, value: &impl Visit) -> Result<()> {
        match value.visit(self) {
            ControlFlow::Continue(()) => Ok(()),
            ControlFlow::Break(error) => Err(*error),
        }
    }

    fn has_local_binding(&self, qualifier: &str) -> bool {
        self.local_qualifiers
            .iter()
            .any(|scope| scope.contains(qualifier))
    }

    fn hidden_target_error(&self, namespace: Option<&Ident>, relation: &Ident) -> Option<SqlError> {
        let target = self.aliased_target.as_ref()?;
        let relation = ident_value(relation);
        if relation != target.relation
            || self.has_local_binding(&relation)
            || namespace.is_some_and(|namespace| ident_value(namespace) != self.schema.schema_name)
            || namespace.is_none()
                && (relation == target.alias || relation == "excluded" && !self.returning)
        {
            return None;
        }
        let message = format!("invalid reference to FROM-clause entry for table \"{relation}\"");
        if target.alias == target.relation {
            let detail = format!(
                "There is an entry for table \"{relation}\", but it cannot be referenced from this part of the query."
            );
            return Some(SqlError::coded("42P01", message, Some(detail), None));
        }
        let hint = format!(
            "Perhaps you meant to reference the table alias \"{}\".",
            target.alias
        );
        Some(SqlError::coded("42P01", message, None, Some(hint)))
    }

    fn wildcard_error(&self, name: &ObjectName) -> Option<SqlError> {
        let hidden =
            match name.0.as_slice() {
                [relation] => relation
                    .as_ident()
                    .and_then(|relation| self.hidden_target_error(None, relation)),
                [namespace, relation] => namespace.as_ident().zip(relation.as_ident()).and_then(
                    |(namespace, relation)| self.hidden_target_error(Some(namespace), relation),
                ),
                _ => None,
            };
        hidden.or_else(|| {
            if excluded_qualifier(name) {
                self.qualified_error(None)
            } else {
                None
            }
        })
    }

    fn item_error(&self, item: &SelectItem) -> Option<SqlError> {
        if let SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(name), _) =
            item
        {
            return self.wildcard_error(name);
        }
        None
    }

    fn qualified_error(&self, column: Option<&Ident>) -> Option<SqlError> {
        if self.has_local_binding("excluded") || self.returning && self.target_is_excluded {
            return None;
        }
        if self.returning {
            if self.has_update {
                return Some(SqlError::coded(
                    "42P01",
                    "invalid reference to FROM-clause entry for table \"excluded\"",
                    Some("There is an entry for table \"excluded\", but it cannot be referenced from this part of the query.".to_string()),
                    None,
                ));
            }
            return Some(SqlError::data_exception(
                "42P01",
                "missing FROM-clause entry for table \"excluded\"",
                None,
            ));
        }
        if self.target_is_excluded {
            return Some(ambiguous_excluded());
        }
        let name = ident_value(column?);
        self.schema
            .column(&name)
            .is_none_or(|column| column.hidden)
            .then(|| {
                SqlError::data_exception(
                    "42703",
                    format!(
                        "column excluded.{} does not exist",
                        pg_partition_key_identifier(&name)
                    ),
                    None,
                )
            })
    }
}

impl Visitor for ConflictScope<'_> {
    type Break = Box<SqlError>;

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<Self::Break> {
        self.local_qualifiers
            .push(super::updatable_views::select_qualifiers(select));
        if let Some(error) = select
            .projection
            .iter()
            .find_map(|item| self.item_error(item))
        {
            return ControlFlow::Break(Box::new(error));
        }
        ControlFlow::Continue(())
    }

    fn post_visit_select(&mut self, _: &Select) -> ControlFlow<Self::Break> {
        self.local_qualifiers.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        let error = match expr {
            Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
                let hidden = match parts.as_slice() {
                    [relation, _] => self.hidden_target_error(None, relation),
                    [namespace, relation, _] => self.hidden_target_error(Some(namespace), relation),
                    _ => None,
                };
                hidden.or_else(|| {
                    if ident_value(&parts[0]) == "excluded" {
                        self.qualified_error(parts.get(1))
                    } else {
                        None
                    }
                })
            }
            Expr::QualifiedWildcard(name, _) => self.wildcard_error(name),
            Expr::Function(function) => match &function.args {
                FunctionArguments::List(args) if self.aliased_target.is_some() => {
                    args.args.iter().find_map(|arg| match arg {
                        FunctionArg::Unnamed(FunctionArgExpr::QualifiedWildcard(name))
                        | FunctionArg::Named {
                            arg: FunctionArgExpr::QualifiedWildcard(name),
                            ..
                        }
                        | FunctionArg::ExprNamed {
                            arg: FunctionArgExpr::QualifiedWildcard(name),
                            ..
                        } => self.wildcard_error(name),
                        _ => None,
                    })
                }
                _ => None,
            },
            Expr::Identifier(name) if self.local_qualifiers.is_empty() => {
                let name = ident_value(name);
                let hidden = self.aliased_target.as_ref().is_some_and(|target| {
                    name == target.relation
                        && name != target.alias
                        && (name != "excluded" || self.returning)
                });
                if (name == "excluded" || hidden) && self.schema.column(&name).is_some() {
                    None
                } else if (name == "excluded" && self.returning && !self.target_is_excluded)
                    || hidden
                {
                    Some(SqlError::data_exception(
                        "42703",
                        format!("column \"{name}\" does not exist"),
                        None,
                    ))
                } else if name == "excluded" && self.target_is_excluded && !self.returning {
                    Some(ambiguous_excluded())
                } else {
                    None
                }
            }
            _ => None,
        };
        match error {
            Some(error) => ControlFlow::Break(Box::new(error)),
            None => ControlFlow::Continue(()),
        }
    }
}

fn excluded_qualifier(name: &ObjectName) -> bool {
    matches!(name.0.as_slice(), [part]
        if part.as_ident().is_some_and(|ident| ident_value(ident) == "excluded"))
}

fn ambiguous_excluded() -> SqlError {
    SqlError::data_exception("42P09", "table reference \"excluded\" is ambiguous", None)
}
