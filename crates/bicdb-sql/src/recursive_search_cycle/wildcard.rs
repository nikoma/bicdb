//! Bind the plain table wildcards of a recursive graph traversal before the
//! ordinary SEARCH/CYCLE lowering adds positional columns.
use super::*;
use sqlparser::ast::{TableAlias, Visit, Visitor, WildcardAdditionalOptions};

fn unsupported() -> SqlError {
    SqlError::Unsupported("SEARCH or CYCLE requires explicit recursive projections".into())
}

pub(super) fn restore(
    db: &BicDb,
    query: &mut Query,
    clauses: &BTreeMap<String, Clauses>,
) -> Result<bool> {
    let Some(With {
        recursive: true,
        cte_tables,
        ..
    }) = query.with.as_ref()
    else {
        return Ok(false);
    };
    let [cte] = cte_tables.as_slice() else {
        return Ok(false);
    };
    let Some(clauses) = clauses.get(&cte.alias.name.value) else {
        return Ok(false);
    };
    let SetExpr::SetOperation {
        op: SetOperator::Union,
        right,
        ..
    } = cte.query.body.as_ref()
    else {
        return Ok(false);
    };
    if !matches!(right.as_ref(), SetExpr::Select(select)
        if matches!(select.projection.as_slice(), [SelectItem::QualifiedWildcard(..)]))
        || !matches!(query.body.as_ref(), SetExpr::Select(select) if select.into.is_none())
        || oracle::is_oracle_database(db)?
    {
        return Ok(false);
    }

    // Give the existing search_path binder the actual recursive name. The
    // string binder cannot parse the original SEARCH/CYCLE suffix, and would
    // otherwise mistake a recursive reference for a same-named base table.
    query.with.as_mut().expect("recursive WITH").cte_tables[0]
        .alias
        .name = clauses.name.clone();
    let path = crate::search_path::active_path();
    if let Some(path) = path.as_deref() {
        crate::search_path::bind_node(db, query, path);
    }
    let cte = &query.with.as_ref().expect("recursive WITH").cte_tables[0];
    let outer_alias = direct_outer_alias(query, cte)?;
    let columns = bind_arms(db, cte, path.as_deref())?;
    if let Some(alias) = outer_alias {
        let names = columns.iter().map(ident_value).collect::<Vec<_>>();
        crate::select_exec::table_alias_columns(
            &ident_value(&cte.alias.name),
            &ident_value(&alias.name),
            &alias.columns,
            &names,
        )?;
    }
    let cte = &mut query.with.as_mut().expect("recursive WITH").cte_tables[0];
    expand(cte, clauses, true, Some(columns))?;
    Ok(true)
}

fn direct_outer_alias<'a>(query: &'a Query, cte: &Cte) -> Result<Option<&'a TableAlias>> {
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Err(unsupported());
    };
    let [TableWithJoins { relation, joins }] = select.from.as_slice() else {
        return Err(unsupported());
    };
    let (name, alias) = ordinary_relation(relation)?;
    if !joins.is_empty() || object_name_parts(name).as_slice() != [ident_value(&cte.alias.name)] {
        return Err(unsupported());
    }

    // PostgreSQL excludes generated SEARCH/CYCLE fields from wildcard
    // expansion in nested references to this CTE. The transformed ordinary
    // CTE exposes them to all its readers, so only admit the direct reference.
    struct NestedQuery<'q> {
        allowed: [&'q Query; 2],
    }

    impl Visitor for NestedQuery<'_> {
        type Break = ();

        fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
            if self
                .allowed
                .iter()
                .any(|allowed| std::ptr::eq(*allowed, query))
            {
                ControlFlow::Continue(())
            } else {
                ControlFlow::Break(())
            }
        }
    }

    if Visit::visit(
        query,
        &mut NestedQuery {
            allowed: [query, cte.query.as_ref()],
        },
    )
    .is_break()
    {
        return Err(unsupported());
    }
    Ok(alias)
}

fn bind_arms(db: &BicDb, cte: &Cte, path: Option<&[String]>) -> Result<Vec<Ident>> {
    let SetExpr::SetOperation { left, right, .. } = cte.query.body.as_ref() else {
        return Err(unsupported());
    };
    let (SetExpr::Select(anchor), SetExpr::Select(recursive)) = (left.as_ref(), right.as_ref())
    else {
        return Err(unsupported());
    };
    let [TableWithJoins {
        relation: anchor_table,
        joins,
    }] = anchor.from.as_slice()
    else {
        return Err(unsupported());
    };
    let [SelectItem::QualifiedWildcard(recursive_qualifier, recursive_options)] =
        recursive.projection.as_slice()
    else {
        return Err(unsupported());
    };
    if !joins.is_empty() || !plain_wildcard(recursive_options) || cte.query.with.is_some() {
        return Err(unsupported());
    }
    if anchor.into.is_some() || recursive.into.is_some() {
        return Err(unsupported());
    }

    let (anchor_name, anchor_alias) = plain_relation(anchor_table)?;
    match anchor.projection.as_slice() {
        [SelectItem::Wildcard(options)] if plain_wildcard(options) => {}
        [SelectItem::QualifiedWildcard(qualifier, options)] if plain_wildcard(options) => {
            require_qualifier(qualifier, &anchor_alias)?;
        }
        _ => return Err(unsupported()),
    }

    let recursive_tables = match recursive.from.as_slice() {
        [TableWithJoins {
            relation: first,
            joins: first_joins,
        }, TableWithJoins {
            relation: second,
            joins: second_joins,
        }] if first_joins.is_empty() && second_joins.is_empty() => [first, second],
        [TableWithJoins { relation, joins }]
            if matches!(joins.as_slice(), [join] if matches!(join.join_operator,
                JoinOperator::Join(JoinConstraint::On(_))
                    | JoinOperator::Inner(JoinConstraint::On(_))
                    | JoinOperator::CrossJoin(JoinConstraint::None))) =>
        {
            [relation, &joins[0].relation]
        }
        _ => return Err(unsupported()),
    };
    let (first_name, first_alias) = plain_relation(recursive_tables[0])?;
    let (second_name, second_alias) = plain_relation(recursive_tables[1])?;
    if first_alias == second_alias {
        return Err(SqlError::data_exception_public(
            "42712",
            format!("table name \"{first_alias}\" specified more than once"),
            None,
        ));
    }
    let self_reference =
        |name: &ObjectName| object_name_parts(name).as_slice() == [ident_value(&cte.alias.name)];
    if self_reference(anchor_name) {
        return Err(unsupported());
    }
    let (source_name, source_alias) =
        match (self_reference(first_name), self_reference(second_name)) {
            (true, false) => (second_name, second_alias),
            (false, true) => (first_name, first_alias),
            _ => return Err(unsupported()),
        };
    require_qualifier(recursive_qualifier, &source_alias)?;

    let anchor_schema = base_schema(db, anchor_name, path)?;
    let recursive_schema = base_schema(db, source_name, path)?;
    let visible_names = anchor_schema
        .columns
        .iter()
        .filter(|column| !column.hidden)
        .map(|column| column.name.clone())
        .collect::<Vec<_>>();
    let aliases = crate::select_exec::cte_columns(
        &ident_value(&cte.alias.name),
        &cte.alias.columns,
        &visible_names,
    )?;
    if visible_names.len()
        != recursive_schema
            .columns
            .iter()
            .filter(|column| !column.hidden)
            .count()
    {
        return Err(SqlError::data_exception_public(
            "42601",
            "each UNION query must have the same number of columns",
            None,
        ));
    }
    // A scan of the same bound table supplies the same positional types,
    // typmods and collations. Other UNION coercions belong in the general
    // recursive binding path.
    if visible_names.is_empty() || anchor_schema.name != recursive_schema.name {
        return Err(unsupported());
    }
    Ok(aliases
        .into_iter()
        .map(|name| Ident::with_quote('"', name))
        .collect())
}

fn plain_wildcard(options: &WildcardAdditionalOptions) -> bool {
    options.opt_ilike.is_none()
        && options.opt_exclude.is_none()
        && options.opt_except.is_none()
        && options.opt_replace.is_none()
        && options.opt_rename.is_none()
        && options.opt_alias.is_none()
}

fn require_qualifier(
    qualifier: &SelectItemQualifiedWildcardKind,
    source_alias: &str,
) -> Result<()> {
    let SelectItemQualifiedWildcardKind::ObjectName(qualifier) = qualifier else {
        return Err(unsupported());
    };
    let parts = object_name_parts(qualifier);
    let [alias] = parts.as_slice() else {
        return Err(unsupported());
    };
    if alias != source_alias {
        return Err(SqlError::data_exception_public(
            "42P01",
            format!("missing FROM-clause entry for table \"{alias}\""),
            None,
        ));
    }
    Ok(())
}

fn plain_relation(factor: &TableFactor) -> Result<(&ObjectName, String)> {
    let (name, alias) = ordinary_relation(factor)?;
    if alias.is_some_and(|alias| !alias.columns.is_empty()) {
        return Err(unsupported());
    }
    let alias = alias
        .map(|alias| ident_value(&alias.name))
        .or_else(|| object_name_parts(name).pop())
        .ok_or_else(unsupported)?;
    Ok((name, alias))
}

fn ordinary_relation(factor: &TableFactor) -> Result<(&ObjectName, Option<&TableAlias>)> {
    let TableFactor::Table {
        name,
        alias,
        args: None,
        version: None,
        with_ordinality: false,
        with_hints,
        partitions,
        json_path: None,
        sample: None,
        index_hints,
    } = factor
    else {
        return Err(unsupported());
    };
    if !with_hints.is_empty()
        || !partitions.is_empty()
        || !index_hints.is_empty()
        || alias.as_ref().is_some_and(|alias| alias.at.is_some())
    {
        return Err(unsupported());
    }
    Ok((name, alias.as_ref()))
}

fn base_schema(db: &BicDb, name: &ObjectName, path: Option<&[String]>) -> Result<Arc<TableSchema>> {
    let relation = relation_name(name)?;
    if name.0.len() == 1 && path.is_some_and(|path| path.iter().all(|schema| schema != "public")) {
        return Err(SqlError::InvalidCollection(relation));
    }
    let actual = resolve_session_relation_name(db, &relation)?;
    let schema = load_schema_shared(db, &actual)?.ok_or_else(unsupported)?;
    if schema.partitioning.is_some()
        || schema.partition_of.is_some()
        || !schema.inherits.is_empty()
        || !schema.inheritance_children.is_empty()
    {
        return Err(unsupported());
    }
    Ok(schema)
}
