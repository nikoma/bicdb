//! PostgreSQL OLD and NEW wildcards in a plain UPDATE RETURNING list.
use crate::{ident_value, object_name_parts, Result, SqlError};
use sqlparser::ast::{
    SelectItem, SelectItemQualifiedWildcardKind, TableFactor, Update, WildcardAdditionalOptions,
};

#[derive(Clone, Copy)]
pub(crate) enum UpdateRowImage {
    Before,
    After,
}

fn wildcard_qualifier(item: &SelectItem) -> Option<String> {
    let SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(name), _) = item
    else {
        return None;
    };
    let parts = object_name_parts(name);
    let [identifier] = parts.as_slice() else {
        return None;
    };
    Some(identifier.clone())
}

fn plain_wildcard(options: &WildcardAdditionalOptions) -> bool {
    options.opt_ilike.is_none()
        && options.opt_exclude.is_none()
        && options.opt_except.is_none()
        && options.opt_replace.is_none()
        && options.opt_rename.is_none()
        && options.opt_alias.is_none()
}

pub(crate) fn update_row_images(
    update: &Update,
    postgres: impl FnOnce() -> Result<bool>,
) -> Result<Option<Vec<UpdateRowImage>>> {
    if update.from.is_some() || !update.table.joins.is_empty() {
        return Ok(None);
    }
    let Some(items) = &update.returning else {
        return Ok(None);
    };
    let TableFactor::Table { name, alias, .. } = &update.table.relation else {
        return Ok(None);
    };
    let parts = object_name_parts(name);
    let target = alias
        .as_ref()
        .map(|alias| ident_value(&alias.name))
        .or_else(|| parts.last().cloned());
    let image = |qualifier: &str| match qualifier {
        relation if target.as_deref() == Some(relation) => None,
        "old" => Some(UpdateRowImage::Before),
        "new" => Some(UpdateRowImage::After),
        _ => None,
    };
    if !items.iter().any(|item| {
        wildcard_qualifier(item)
            .as_deref()
            .and_then(image)
            .is_some()
    }) || !postgres()?
    {
        return Ok(None);
    }
    if alias
        .as_ref()
        .is_some_and(|alias| !alias.columns.is_empty())
    {
        return Err(SqlError::Unsupported(
            "UPDATE RETURNING row image wildcards require the target's declared column names"
                .into(),
        ));
    }
    let images = items
        .iter()
        .map(|item| {
            match item {
                SelectItem::Wildcard(options) if plain_wildcard(options) => {
                    return Ok(UpdateRowImage::After);
                }
                SelectItem::QualifiedWildcard(_, options) if plain_wildcard(options) => {
                    if let Some(qualifier) = wildcard_qualifier(item) {
                        if target.as_deref() == Some(qualifier.as_str()) {
                            return Ok(UpdateRowImage::After);
                        }
                        if let Some(image) = image(&qualifier) {
                            return Ok(image);
                        }
                        return Err(SqlError::data_exception_public(
                            "42P01",
                            format!("missing FROM-clause entry for table \"{qualifier}\""),
                            None,
                        ));
                    }
                }
                _ => {}
            }
            Err(SqlError::Unsupported(
                "UPDATE RETURNING row image wildcards require a wildcard-only projection".into(),
            ))
        })
        .collect::<Result<_>>()?;
    Ok(Some(images))
}

/// Read-only metadata query for the row images of one UPDATE. Every image
/// exposes the same target columns, so Describe needs only the target schema.
#[doc(hidden)]
pub fn postgres_update_row_images_describe_sql(update: &Update) -> Result<Option<String>> {
    Ok(update_row_images(update, || Ok(true))?.map(|images| {
        let items = images.iter().map(|_| "*").collect::<Vec<_>>().join(", ");
        format!("SELECT {items} FROM {} LIMIT 0", update.table)
    }))
}
