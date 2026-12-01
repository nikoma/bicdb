//! Split out of the parent module to keep files digestible; behavior
//! unchanged — a separate `impl` block on the same type.
use super::*;
#[allow(unused_imports)]
use crate::*;
use bicdb_core::VisibleRow;

impl<'db> SqlEngine<'db> {
    pub(crate) fn predicate_references_only_table_or_outer(
        &self,
        expr: &Expr,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
    ) -> Result<bool> {
        let Some(references) = canonical_predicate_column_references(expr) else {
            return Ok(false);
        };
        let mut saw_table_reference = false;
        for reference in references {
            if target_record_field_from_parts(table, alias, schema, &reference).is_some() {
                saw_table_reference = true;
                continue;
            }
            if self
                .outer_row
                .as_ref()
                .is_some_and(|row| row.value_from_parts(&reference).is_some())
            {
                continue;
            }
            return Ok(false);
        }
        Ok(saw_table_reference)
    }

    pub(crate) fn plan_row_join_order(
        &self,
        from: &TableWithJoins,
        selection: Option<&Expr>,
    ) -> Result<(TableFactor, Vec<Join>)> {
        // Join ordering is a pure reordering of the statement's own AST nodes:
        // a stale entry can only cost performance, never correctness, so the
        // memo needs no catalog invalidation — only key equality. Routine IR
        // re-executes the same embedded statements millions of times per run
        // in procedure-heavy workloads, and the greedy cross-join planner re-walks the WHERE clause
        // and index catalog per relation per pass, which dominated profiles at
        // ~8% before this memo.
        if let Some(plan) = join_plan_memo_get(from, selection) {
            return Ok(plan);
        }
        let plan = self.plan_row_join_order_uncached(from, selection)?;
        join_plan_memo_insert(from, selection, &plan);
        Ok(plan)
    }

    pub(crate) fn plan_row_join_order_uncached(
        &self,
        from: &TableWithJoins,
        selection: Option<&Expr>,
    ) -> Result<(TableFactor, Vec<Join>)> {
        if let Some(plan) = self.plan_cross_join_order(from, selection)? {
            return Ok(plan);
        }
        if let Some(plan) = self.plan_inner_join_chain_order(from, selection)? {
            return Ok(plan);
        }
        if from.joins.len() != 1 || !is_reorderable_inner_join(&from.joins[0]) {
            return Ok((from.relation.clone(), from.joins.clone()));
        }
        if json_set_returning_call(&from.relation)?.is_some()
            || json_set_returning_call(&from.joins[0].relation)?.is_some()
        {
            return Ok((from.relation.clone(), from.joins.clone()));
        }

        let left_rows = self.estimated_table_factor_rows(&from.relation)?;
        let right_rows = self.estimated_table_factor_rows(&from.joins[0].relation)?;
        if right_rows < left_rows {
            let mut join = from.joins[0].clone();
            join.relation = from.relation.clone();
            return Ok((from.joins[0].relation.clone(), vec![join]));
        }
        Ok((from.relation.clone(), from.joins.clone()))
    }

    /// `outer.col` references in `selection` that a correlated subquery reads
    /// from its enclosing row (never a relation of this FROM): constants for
    /// one execution, so they bind index lookups like literals do.
    fn outer_columns_named_in(
        &self,
        selection: &Expr,
        relations: &[TableFactor],
    ) -> Result<BTreeSet<String>> {
        use sqlparser::ast::{Visit, Visitor};
        use std::ops::ControlFlow;
        let mut available = BTreeSet::new();
        let Some(outer) = self.outer_row.as_ref() else {
            return Ok(available);
        };
        let mut local = Vec::new();
        for relation in relations {
            if let TableFactor::Table { name, alias, .. } = relation {
                let table = relation_name(name)?;
                local.push(
                    table
                        .rsplit('.')
                        .next()
                        .unwrap_or(&table)
                        .to_ascii_lowercase(),
                );
                if let Some(alias) = alias {
                    local.push(alias.name.value.to_ascii_lowercase());
                }
            }
        }
        struct Qualified(Vec<Vec<String>>);
        impl Visitor for Qualified {
            type Break = ();
            fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
                if let Expr::CompoundIdentifier(parts) = expr {
                    if parts.len() == 2 {
                        self.0
                            .push(parts.iter().map(|part| part.value.clone()).collect());
                    }
                }
                ControlFlow::Continue(())
            }
        }
        let mut qualified = Qualified(Vec::new());
        let _ = selection.visit(&mut qualified);
        for parts in qualified.0 {
            if local.contains(&parts[0].to_ascii_lowercase()) {
                continue;
            }
            if outer.value_from_parts(&parts).is_some() {
                available.insert(format!("{}.{}", parts[0], parts[1]));
            }
        }
        Ok(available)
    }

    /// `a JOIN b ON .. JOIN c ON .. WHERE ..` (inner joins of plain tables):
    /// order the tables as the comma-join planner would, from the combined
    /// WHERE and ON terms, so an index-bound later table (`mp.space_id = $1`)
    /// drives the join instead of a full scan of the first one. Each ON term
    /// moves to the first join where every table it names is available.
    pub(crate) fn plan_inner_join_chain_order(
        &self,
        from: &TableWithJoins,
        selection: Option<&Expr>,
    ) -> Result<Option<(TableFactor, Vec<Join>)>> {
        if from.joins.is_empty() {
            return Ok(None);
        }
        let mut on_terms = Vec::new();
        for join in &from.joins {
            match &join.join_operator {
                JoinOperator::Join(JoinConstraint::On(on))
                | JoinOperator::Inner(JoinConstraint::On(on)) => {
                    on_terms.extend(and_terms(on).into_iter().cloned())
                }
                _ => return Ok(None),
            }
        }
        let mut relations = Vec::with_capacity(from.joins.len() + 1);
        relations.push(from.relation.clone());
        relations.extend(from.joins.iter().map(|join| join.relation.clone()));
        if !relations.iter().all(simple_reorderable_table_factor) {
            return Ok(None);
        }
        let and = |left: Expr, right: Expr| Expr::BinaryOp {
            left: Box::new(left),
            op: BinaryOperator::And,
            right: Box::new(right),
        };
        let combined = selection
            .into_iter()
            .cloned()
            .chain(on_terms.iter().cloned())
            .reduce(and)
            .expect("joins have ON terms");
        let as_cross = TableWithJoins {
            relation: from.relation.clone(),
            joins: relations[1..]
                .iter()
                .map(|relation| Join {
                    relation: relation.clone(),
                    global: false,
                    join_operator: JoinOperator::CrossJoin(JoinConstraint::None),
                })
                .collect(),
        };
        let Some((first, rest)) = self.plan_cross_join_order(&as_cross, Some(&combined))? else {
            return Ok(None);
        };
        let mut order = Vec::with_capacity(relations.len());
        order.push(first);
        order.extend(rest.into_iter().map(|join| join.relation));
        if order == relations {
            return Ok(None);
        }
        let mut names = Vec::with_capacity(order.len());
        for relation in &order {
            let TableFactor::Table { name, alias, .. } = relation else {
                return Ok(None);
            };
            let table = relation_name(name)?;
            let alias_name = alias
                .as_ref()
                .map(|alias| alias.name.value.clone())
                .unwrap_or_else(|| table.rsplit('.').next().unwrap_or(&table).to_string());
            let table = resolve_session_relation_name_if_exists(self.db_ref(), &table);
            let schema = load_schema_shared(self.db_ref(), &table)?;
            // Relations without a stored schema (catalogs, views, CTEs) are
            // recognised in a term by their qualified column names.
            let columns = match schema {
                Some(_) => None,
                None => match self.row_set_columns_from_table_factor_without_rows(relation) {
                    Ok(Some(columns)) => Some(columns.into_iter().collect::<BTreeSet<_>>()),
                    _ => return Ok(None),
                },
            };
            names.push((table, alias_name, schema, columns));
        }
        let mut join_terms: Vec<Vec<Expr>> = vec![Vec::new(); order.len()];
        for term in on_terms {
            let references = qualified_predicate_references(&term);
            let mut position = 1;
            for (index, (table, alias, schema, columns)) in names.iter().enumerate().skip(1) {
                let referenced = match columns {
                    None => self.expr_references_table(&term, table, alias, schema.as_deref())?,
                    // A term that cannot be attributed by name must not be
                    // moved ahead of the relation it may read.
                    Some(columns) => match &references {
                        Some(references) => references
                            .iter()
                            .any(|reference| qualified_reference_in(reference, columns)),
                        None => return Ok(None),
                    },
                };
                if referenced {
                    position = index;
                }
            }
            join_terms[position].push(term);
        }
        let mut order = order.into_iter();
        let first = order.next().expect("at least two relations");
        let joins = order
            .zip(join_terms.into_iter().skip(1))
            .map(|(relation, terms)| Join {
                relation,
                global: false,
                join_operator: JoinOperator::Inner(match terms.into_iter().reduce(and) {
                    Some(on) => JoinConstraint::On(on),
                    None => JoinConstraint::None,
                }),
            })
            .collect::<Vec<_>>();
        Ok(Some((first, joins)))
    }

    pub(crate) fn plan_cross_join_order(
        &self,
        from: &TableWithJoins,
        selection: Option<&Expr>,
    ) -> Result<Option<(TableFactor, Vec<Join>)>> {
        // (memoized by plan_row_join_order)
        let Some(selection) = selection else {
            return Ok(None);
        };
        if from.joins.is_empty()
            || !from.joins.iter().all(|join| {
                matches!(
                    join.join_operator,
                    JoinOperator::CrossJoin(JoinConstraint::None)
                )
            })
        {
            return Ok(None);
        }
        let mut remaining = Vec::with_capacity(from.joins.len() + 1);
        remaining.push(from.relation.clone());
        remaining.extend(from.joins.iter().map(|join| join.relation.clone()));
        if !remaining
            .iter()
            .all(|relation| cross_join_reorderable_table_factor(relation))
        {
            return Ok(None);
        }
        // A movable table function must also describe its columns up front;
        // one that cannot keeps the statement in its written order.
        for relation in &remaining {
            if !simple_reorderable_table_factor(relation)
                && !matches!(
                    self.row_set_columns_from_table_factor_without_rows(relation),
                    Ok(Some(_))
                )
            {
                return Ok(None);
            }
        }
        let initial_available_columns = self.outer_columns_named_in(selection, &remaining)?;
        let has_bound_start = remaining.iter().try_fold(false, |found, relation| {
            let bound_terms = self.bound_where_term_count_for_relation(
                selection,
                relation,
                &initial_available_columns,
            )?;
            let index_bound_fields = self.usable_index_bound_count_for_relation(
                selection,
                relation,
                &initial_available_columns,
            )?;
            Ok::<bool, SqlError>(found || bound_terms > 0 || index_bound_fields > 0)
        })?;
        if !has_bound_start {
            return Ok(None);
        }

        let mut available_columns = initial_available_columns;
        let mut ordered = Vec::with_capacity(remaining.len());
        while !remaining.is_empty() {
            let mut best_idx = 0usize;
            let mut best_index_bound_fields = 0usize;
            let mut best_bound_terms = 0usize;
            let mut best_rows = usize::MAX;
            for (idx, relation) in remaining.iter().enumerate() {
                let index_bound_fields = self.usable_index_bound_count_for_relation(
                    selection,
                    relation,
                    &available_columns,
                )?;
                let bound_terms = self.bound_where_term_count_for_relation(
                    selection,
                    relation,
                    &available_columns,
                )?;
                let estimated_rows = self.estimated_table_factor_rows(relation)?;
                if sql_trace_flags().plan {
                    eprintln!(
                        "bicdb_trace_plan join_candidate relation={} index_bound_fields={} bound_terms={} estimated_rows={}",
                        table_factor_trace_name(relation),
                        index_bound_fields,
                        bound_terms,
                        estimated_rows
                    );
                }
                if index_bound_fields > best_index_bound_fields
                    || (index_bound_fields == best_index_bound_fields
                        && (bound_terms > best_bound_terms
                            || (bound_terms == best_bound_terms && estimated_rows < best_rows)))
                {
                    best_idx = idx;
                    best_index_bound_fields = index_bound_fields;
                    best_bound_terms = bound_terms;
                    best_rows = estimated_rows;
                }
            }
            let relation = remaining.remove(best_idx);
            if sql_trace_flags().plan {
                eprintln!(
                    "bicdb_trace_plan join_select position={} relation={} index_bound_fields={} bound_terms={} estimated_rows={}",
                    ordered.len(),
                    table_factor_trace_name(&relation),
                    best_index_bound_fields,
                    best_bound_terms,
                    best_rows
                );
            }
            if let Some(columns) = self.row_set_columns_from_table_factor_without_rows(&relation)? {
                available_columns.extend(available_join_columns(&columns));
            }
            ordered.push(relation);
        }

        let relation = ordered.remove(0);
        let joins = ordered
            .into_iter()
            .map(|relation| Join {
                relation,
                global: false,
                join_operator: JoinOperator::CrossJoin(JoinConstraint::None),
            })
            .collect();
        Ok(Some((relation, joins)))
    }

    pub(crate) fn bound_where_term_count_for_relation(
        &self,
        selection: &Expr,
        relation: &TableFactor,
        available_columns: &BTreeSet<String>,
    ) -> Result<usize> {
        let TableFactor::Table {
            name,
            alias,
            args: None,
            ..
        } = relation
        else {
            return self.bound_where_term_count_by_column_names(
                selection,
                relation,
                available_columns,
            );
        };
        let table = relation_name(name)?;
        let alias_name = alias
            .as_ref()
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| table.rsplit('.').next().unwrap_or(&table).to_string());
        let table = resolve_session_relation_name_if_exists(self.db_ref(), &table);
        let schema = load_schema_shared(self.db_ref(), &table)?;
        if schema.is_none() {
            return self.bound_where_term_count_by_column_names(
                selection,
                relation,
                available_columns,
            );
        }
        let mut count = 0usize;
        for term in and_terms(selection) {
            let Expr::BinaryOp {
                op: BinaryOperator::Eq,
                ..
            } = unwrap_nested_expr(term)
            else {
                continue;
            };
            if self.where_term_applies_to_right_table(
                term,
                &table,
                &alias_name,
                schema.as_deref(),
                available_columns,
            )? {
                count += 1;
            }
        }
        Ok(count)
    }

    /// [`Self::bound_where_term_count_for_relation`] for a relation without
    /// a stored schema (catalog relation, view, CTE, table function): the
    /// equality conjuncts that read this relation's columns and otherwise
    /// only columns already available, all by qualified name. Without it
    /// such relations never looked bound, so comma joins over them kept
    /// their textual order however disconnected it was.
    fn bound_where_term_count_by_column_names(
        &self,
        selection: &Expr,
        relation: &TableFactor,
        available_columns: &BTreeSet<String>,
    ) -> Result<usize> {
        if !matches!(relation, TableFactor::Table { .. }) {
            return Ok(0);
        }
        let Ok(Some(columns)) = self.row_set_columns_from_table_factor_without_rows(relation)
        else {
            return Ok(0);
        };
        let columns = columns.into_iter().collect::<BTreeSet<_>>();
        let mut count = 0usize;
        for term in and_terms(selection) {
            if !matches!(
                unwrap_nested_expr(term),
                Expr::BinaryOp {
                    op: BinaryOperator::Eq,
                    ..
                }
            ) {
                continue;
            }
            let Some(references) = qualified_predicate_references(term) else {
                continue;
            };
            let mut reads_relation = false;
            let all_available = references.iter().all(|reference| {
                let own = qualified_reference_in(reference, &columns);
                reads_relation |= own;
                own || qualified_reference_in(reference, available_columns)
            });
            if all_available && reads_relation {
                count += 1;
            }
        }
        Ok(count)
    }

    pub(crate) fn usable_index_bound_count_for_relation(
        &self,
        selection: &Expr,
        relation: &TableFactor,
        available_columns: &BTreeSet<String>,
    ) -> Result<usize> {
        let TableFactor::Table {
            name,
            alias,
            args: None,
            ..
        } = relation
        else {
            return Ok(0);
        };
        let table = relation_name(name)?;
        let alias_name = alias
            .as_ref()
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| table.rsplit('.').next().unwrap_or(&table).to_string());
        let table = resolve_session_relation_name_if_exists(self.db_ref(), &table);
        let schema = load_schema_shared(self.db_ref(), &table)?;
        let mut best = 0usize;
        if let Some(schema) = schema.as_deref() {
            let primary_key_fields = primary_key_columns_for_schema(schema)
                .into_iter()
                .map(|column| IndexField::MetadataPath(vec![column]))
                .collect::<Vec<_>>();
            best = best.max(self.usable_index_field_prefix_count(
                selection,
                &table,
                &alias_name,
                Some(schema),
                &primary_key_fields,
                available_columns,
                true,
            )?);
        }
        for index in sql_index_definitions_for_collection(self.db_ref(), &table) {
            if index.kind != IndexKind::BTree {
                continue;
            }
            best = best.max(self.usable_index_field_prefix_count(
                selection,
                &table,
                &alias_name,
                schema.as_deref(),
                &index.fields,
                available_columns,
                true,
            )?);
        }
        Ok(best)
    }

    pub(crate) fn usable_index_field_prefix_count(
        &self,
        selection: &Expr,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        fields: &[IndexField],
        available_columns: &BTreeSet<String>,
        allow_range_bound: bool,
    ) -> Result<usize> {
        let mut bound_fields = 0usize;
        for field in fields {
            if self.index_field_has_available_bound(
                selection,
                table,
                alias,
                schema,
                field,
                available_columns,
                IndexBoundMatch::Equality,
            )? {
                bound_fields += 1;
                continue;
            }
            if allow_range_bound
                && self.index_field_has_available_bound(
                    selection,
                    table,
                    alias,
                    schema,
                    field,
                    available_columns,
                    IndexBoundMatch::Range,
                )?
            {
                bound_fields += 1;
            }
            break;
        }
        Ok(bound_fields)
    }

    pub(crate) fn index_field_has_available_bound(
        &self,
        selection: &Expr,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        field: &IndexField,
        available_columns: &BTreeSet<String>,
        bound_match: IndexBoundMatch,
    ) -> Result<bool> {
        for term in and_terms(selection) {
            let Expr::BinaryOp { left, op, right } = term else {
                continue;
            };
            if !bound_match.matches(op) {
                continue;
            }
            if self.expr_matches_table_index_field(left, table, alias, schema, field)?
                && !self.expr_references_table(right, table, alias, schema)?
                && self.expr_is_available_from_join_inputs(
                    right,
                    table,
                    alias,
                    schema,
                    available_columns,
                )?
            {
                return Ok(true);
            }
            if self.expr_matches_table_index_field(right, table, alias, schema, field)?
                && !self.expr_references_table(left, table, alias, schema)?
                && self.expr_is_available_from_join_inputs(
                    left,
                    table,
                    alias,
                    schema,
                    available_columns,
                )?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(crate) fn estimated_table_factor_rows(&self, relation: &TableFactor) -> Result<usize> {
        if json_set_returning_call(relation)?.is_some() {
            // The cardinality depends on the argument and may be correlated.
            // Keep it above ordinary table estimates so join planning preserves
            // the function's position after its input relation.
            return Ok(usize::MAX / 2);
        }
        if let TableFactor::NestedJoin {
            table_with_joins, ..
        } = relation
        {
            let left_rows = self.estimated_table_factor_rows(&table_with_joins.relation)?;
            let join_rows = table_with_joins
                .joins
                .iter()
                .map(|join| self.estimated_table_factor_rows(&join.relation))
                .collect::<Result<Vec<_>>>()?;
            return Ok(join_rows
                .into_iter()
                .fold(left_rows, |estimate, rows| estimate.min(rows)));
        }
        if matches!(relation, TableFactor::Derived { .. }) {
            return Ok(usize::MAX / 2);
        }
        if let TableFactor::UNNEST { array_exprs, .. } = relation {
            return self.estimate_unnest_rows(array_exprs);
        }
        let TableFactor::Table { name, args, .. } = relation else {
            return Ok(usize::MAX);
        };
        let table = relation_name(name)?;
        if let Some(args) = args {
            if is_generate_series_table_function(&table) {
                return match estimate_generate_series_rows(args) {
                    // Routine variables and correlated inputs resolve at
                    // execution. Do not evaluate dynamic/volatile expressions
                    // during cardinality estimation.
                    Err(SqlError::Unsupported(_)) => Ok(usize::MAX / 2),
                    result => result,
                };
            }
            if is_one_row_catalog_table_function(&table) {
                validate_zero_arg_table_function(&table, args)?;
                return Ok(1);
            }
            if is_scalar_text_search_table_function(&table)
                || crate::routine_calls::parse_ident_function(&table)
            {
                return Ok(1);
            }
            return Ok(usize::MAX / 2);
        }
        let table = resolve_session_relation_name_if_exists(self.db_ref(), &table);
        if let Some(stats) = self.db_ref().table_statistics(&table) {
            return Ok(stats.row_count);
        }
        if self.cte(&table).is_some() || load_view(self.db_ref(), &table)?.is_some() {
            return Ok(usize::MAX / 2);
        }
        if is_virtual_table(&table) || load_sequence(self.db_ref(), &table)?.is_some() {
            return Ok(1);
        }
        // Join ordering only compares magnitudes, so it takes the cheap
        // planner estimate. The exact count is a visibility-checked walk of
        // every row of a lazy server-paged table (every table after a reopen),
        // and the join-order memo is keyed by the statement's literals, so each
        // new key value paid a full walk of the larger relation before a
        // single key lookup ran.
        self.cancellation.check()?;
        Ok(self.db_ref().estimated_record_count(&table)?)
    }

    pub(crate) fn row_set_from_table_factor_with_selection(
        &self,
        relation: &TableFactor,
        selection: Option<&Expr>,
        needed_columns: Option<&ReferencedColumns>,
        single_relation: bool,
    ) -> Result<RowSet> {
        if let TableFactor::Table {
            name,
            alias: Some(alias),
            args: None,
            ..
        } = relation
        {
            if !alias.columns.is_empty() {
                let table = relation_name(name)?;
                if self.cte(&table).is_none() && load_view(self.db_ref(), &table)?.is_none() {
                    return self.read_relation_with_column_aliases(relation, &table, alias);
                }
            }
        }
        let rows = self.row_set_from_table_factor_with_selection_inner(
            relation,
            selection,
            needed_columns,
            single_relation,
        )?;
        if matches!(
            relation,
            TableFactor::UNNEST { .. }
                | TableFactor::Function { .. }
                | TableFactor::Table { args: Some(_), .. }
        ) && flashback::flashback_base_factor(relation).is_none()
        {
            let mut env = Vec::new();
            if self.collect_relation_columns(relation, &mut env).is_some() {
                for source in env {
                    let (columns, types): (Vec<_>, Vec<_>) = source.columns.into_iter().unzip();
                    crate::slot_types::register_columns(&source.alias, &columns, &types);
                }
            }
        }
        Ok(rows)
    }

    fn read_relation_with_column_aliases(
        &self,
        relation: &TableFactor,
        table: &str,
        alias: &TableAlias,
    ) -> Result<RowSet> {
        let Some((columns, schema)) = self.relation_table_columns(table, &[]) else {
            resolve_session_relation_name(self.db_ref(), table)?;
            return Err(SqlError::Unsupported(
                "column aliases require a relation with declared columns".into(),
            ));
        };
        let qualifier = &alias.name.value;
        let (old_names, types): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
        let new_names = table_alias_columns(table, qualifier, &alias.columns, &old_names)?;
        let collations = if let Some(RelationRowSchema::Table(schema)) = schema {
            old_names
                .iter()
                .map(|name| schema.column(name)?.collation.clone())
                .collect()
        } else {
            Vec::new()
        };
        // A predicate or projection over the new names cannot be pushed into
        // a scan keyed on the original schema names.
        let RowSet { rows, columns } =
            self.row_set_from_table_factor_with_selection_inner(relation, None, None, false)?;
        let prefix = format!("{qualifier}.");
        let mut output = Vec::new();
        let mut keep = vec![false; columns.len()];
        for (slot, source) in columns.iter().enumerate() {
            if let Some(name) = source.strip_prefix(&prefix) {
                let name = if let Some(index) = old_names.iter().position(|old| old == name) {
                    &new_names[index]
                } else if name == super::row_locks::HEAP_LOCK_IDENTITY
                    || (POSTGRES_SYSTEM_COLUMNS.contains(&name)
                        && !new_names.iter().any(|column| column == name))
                {
                    name
                } else {
                    continue;
                };
                output.push(format!("{prefix}{name}"));
                keep[slot] = true;
            }
        }
        crate::slot_types::register_columns_with_collations(
            qualifier,
            &new_names,
            &types,
            &collations,
        );
        let rows = if output.len() == columns.len() {
            rows
        } else {
            rows.into_iter()
                .map(|row| {
                    row.into_iter()
                        .zip(&keep)
                        .filter_map(|(value, keep)| keep.then_some(value))
                        .collect()
                })
                .collect()
        };
        Ok(RowSet {
            columns: output,
            rows,
        })
    }

    fn row_set_from_table_factor_with_selection_inner(
        &self,
        relation: &TableFactor,
        selection: Option<&Expr>,
        needed_columns: Option<&ReferencedColumns>,
        single_relation: bool,
    ) -> Result<RowSet> {
        if let Some(call) = json_set_returning_call(relation)? {
            return self.json_set_function_row_set(&call);
        }
        if let TableFactor::Function {
            name,
            alias,
            args,
            with_ordinality,
            ..
        } = relation
        {
            let table = normalize_object_name(&object_name(name)?);
            let arguments = TableFunctionArgs {
                args: args.clone(),
                settings: None,
            };
            if table == crate::routine_srf_projection::ZIP_FUNCTION && !*with_ordinality {
                return self.set_returning_zip_row_set(&table, alias.as_ref(), &arguments);
            }
            if let Some(rows) = self.text_search_catalog_row_set(
                &table,
                alias.as_ref(),
                &arguments,
                *with_ordinality,
            )? {
                return Ok(rows);
            }
            if let Some(rows) = self.stored_routine_table_function_row_set(
                &table,
                alias.as_ref(),
                &arguments,
                *with_ordinality,
            )? {
                return Ok(rows);
            }
        }
        if let TableFactor::NestedJoin {
            table_with_joins,
            alias,
        } = relation
        {
            if alias.is_some() {
                return Err(SqlError::Unsupported(
                    "aliases on nested joins are not supported".to_string(),
                ));
            }
            return self.row_set_from_table_with_joins(table_with_joins);
        }
        if let TableFactor::Derived {
            lateral,
            subquery,
            alias,
            ..
        } = relation
        {
            if *lateral {
                return Err(SqlError::Unsupported(
                    "LATERAL derived tables are not supported".to_string(),
                ));
            }
            let alias_name = alias
                .as_ref()
                .map(|alias| alias.name.value.clone())
                .unwrap_or_else(|| "subquery".to_string());
            let result = self.execute_query(subquery)?;
            let columns = table_alias_columns(
                &alias_name,
                &alias_name,
                alias
                    .as_ref()
                    .map(|alias| alias.columns.as_slice())
                    .unwrap_or(&[]),
                &result.columns,
            )?;
            crate::slot_types::register_derived_columns(
                &alias_name,
                &columns,
                &result.column_types,
            );
            let rows = result
                .rows
                .iter()
                .enumerate()
                .map(|(idx, row)| {
                    if idx % 1024 == 0 {
                        self.check_cancellation()?;
                    }
                    Ok(slot_row_from_values(&columns, row))
                })
                .collect::<Result<Vec<_>>>()?;
            sql_profile_sql_rows_materialized(&rows);
            return Ok(RowSet {
                rows,
                columns: aliased_row_output_columns(&alias_name, &columns),
            });
        }
        if let TableFactor::UNNEST {
            alias,
            array_exprs,
            with_offset,
            with_offset_alias,
            with_ordinality,
        } = relation
        {
            return self.unnest_row_set(
                alias.as_ref(),
                array_exprs,
                *with_offset,
                with_offset_alias.as_ref(),
                *with_ordinality,
            );
        }
        let TableFactor::Table {
            name,
            alias,
            args,
            with_ordinality,
            ..
        } = relation
        else {
            return Err(SqlError::Unsupported(
                "joins and grouped queries support only table references".to_string(),
            ));
        };
        // A TableFactor carrying arguments is a function reference, not a
        // relation reference. Routine catalog names remain logically schema
        // qualified; relation_name() would instead encode a non-public schema
        // as an internal __bicdb_s_* collection name.
        if let Some(request) = args
            .as_ref()
            .map(flashback::flashback_request)
            .transpose()?
            .flatten()
        {
            return self.flashback_row_set(name, alias.as_ref(), request, selection);
        }
        let table = if args.is_some() {
            normalize_object_name(&object_name(name)?)
        } else {
            relation_name(name)?
        };
        let table_alias = alias.as_ref();
        let alias_name = table_alias
            .as_ref()
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| relation_default_alias(name));

        if let Some(args) = args {
            if is_generate_series_table_function(&table) {
                return self.generate_series_row_set(&table, table_alias, args, *with_ordinality);
            }
            if is_generate_subscripts_table_function(&table) {
                return self.generate_subscripts_row_set(
                    &table,
                    table_alias,
                    args,
                    *with_ordinality,
                );
            }
            if is_pg_input_error_info_function(&table) {
                return self.pg_input_error_info_row_set(
                    &table,
                    table_alias,
                    args,
                    *with_ordinality,
                );
            }
            if crate::foreign_data::is_options_to_table_function(&table) {
                return self.pg_options_to_table_row_set(
                    &table,
                    table_alias,
                    args,
                    *with_ordinality,
                );
            }
            if is_regexp_split_to_table_function(&table) || is_regexp_matches_table_function(&table)
            {
                return self.regexp_split_to_table_row_set(
                    &table,
                    table_alias,
                    args,
                    *with_ordinality,
                );
            }
            if is_one_row_catalog_table_function(&table) {
                return self.catalog_table_function_row_set(
                    &table,
                    table_alias,
                    args,
                    *with_ordinality,
                );
            }
            if let Some(row_set) =
                self.partition_info_row_set(&table, table_alias, args, *with_ordinality)?
            {
                return Ok(row_set);
            }
            if (is_scalar_text_search_table_function(&table) && !*with_ordinality)
                || crate::routine_calls::parse_ident_function(&table)
            {
                return self.scalar_builtin_row_set(&table, table_alias, args, *with_ordinality);
            }
            if let Some(row_set) =
                self.text_search_catalog_row_set(&table, table_alias, args, *with_ordinality)?
            {
                return Ok(row_set);
            }
            if table == crate::routine_srf_projection::ZIP_FUNCTION && !*with_ordinality {
                return self.set_returning_zip_row_set(&table, table_alias, args);
            }
            if let Some(row_set) = self.stored_routine_table_function_row_set(
                &table,
                table_alias,
                args,
                *with_ordinality,
            )? {
                return Ok(row_set);
            }
            if let Some(error) = crate::session::event_trigger_function_error(
                table.strip_prefix("pg_catalog.").unwrap_or(&table),
            ) {
                return Err(error);
            }
            return Err(SqlError::Unsupported(format!(
                "table function {table} is not supported"
            )));
        }

        if let Some(cte) = self.cte(&table) {
            let columns = table_alias_columns(
                &table,
                &alias_name,
                table_alias
                    .map(|alias| alias.columns.as_slice())
                    .unwrap_or(&[]),
                &cte.columns,
            )?;
            crate::slot_types::register_cte(&alias_name, &columns, cte);
            let rows = cte
                .rows
                .iter()
                .enumerate()
                .map(|(idx, row)| {
                    if idx % 1024 == 0 {
                        self.check_cancellation()?;
                    }
                    Ok(slot_row_from_values(&columns, row))
                })
                .collect::<Result<Vec<_>>>()?;
            sql_profile_sql_rows_materialized(&rows);
            let output_columns = aliased_row_output_columns(&alias_name, &columns);
            return Ok(RowSet {
                rows,
                columns: output_columns,
            });
        }

        if let Some(view) = load_view(self.db_ref(), &table)? {
            self.require_relation_privilege(&table, "SELECT")?;
            let cte = self.materialize_view_with_selection(
                &view,
                &alias_name,
                selection,
                table_alias,
                single_relation,
            )?;
            let columns = table_alias_columns(
                &table,
                &alias_name,
                table_alias
                    .map(|alias| alias.columns.as_slice())
                    .unwrap_or(&[]),
                &cte.columns,
            )?;
            let row_schema = Arc::new(catalog_view_schema(self.db_ref(), view)?);
            crate::slot_types::register_view(&alias_name, &columns, &cte, row_schema);
            let rows = cte
                .rows
                .iter()
                .enumerate()
                .map(|(idx, row)| {
                    if idx % 1024 == 0 {
                        self.check_cancellation()?;
                    }
                    Ok(slot_row_from_values(&columns, row))
                })
                .collect::<Result<Vec<_>>>()?;
            sql_profile_sql_rows_materialized(&rows);
            let output_columns = aliased_row_output_columns(&alias_name, &columns);
            return Ok(RowSet {
                rows,
                columns: output_columns,
            });
        }

        if is_bound_virtual_table(self.db_ref(), &table) {
            let source_rows =
                self.session_virtual_rows_with_selection(&table, &alias_name, selection)?;
            let mut source_columns = virtual_table_columns(&table).unwrap_or_else(|| {
                let mut columns = source_rows
                    .iter()
                    .flat_map(|row| row.keys().cloned())
                    .collect::<std::collections::BTreeSet<_>>();
                if virtual_catalog_table_oid(&table).is_some() {
                    columns.insert("tableoid".to_string());
                }
                columns.into_iter().collect()
            });
            add_virtual_tableoid_column(&table, &mut source_columns);
            // Row-aware pg_get_function_* helpers read these catalog fields
            // implicitly. Preserve them when their SQL argument only names oid.
            let helper_columns = needed_columns
                .filter(|_| table.strip_prefix("pg_catalog.").unwrap_or(&table) == "pg_proc")
                .map(|needed| {
                    let mut needed = needed.clone();
                    needed
                        .all
                        .extend(["proname", "prorettype", "proretset"].map(str::to_string));
                    needed
                });
            retain_referenced_columns(
                &mut source_columns,
                helper_columns.as_ref().or(needed_columns),
                &table,
                &alias_name,
                Clone::clone,
            );
            if table_alias.is_none_or(|alias| alias.columns.is_empty()) {
                if let Some(declared) = virtual_table_column_types(&table) {
                    let types = source_columns
                        .iter()
                        .map(|name| {
                            declared
                                .iter()
                                .find(|(column, _)| column == name)
                                .and_then(|(_, pg_type)| pg_type.clone())
                        })
                        .collect::<Vec<_>>();
                    if types.iter().any(|pg_type| {
                        pg_type
                            .as_deref()
                            .and_then(catalog_vector_element_type)
                            .is_some()
                    }) {
                        crate::slot_types::register_columns(&alias_name, &source_columns, &types);
                    }
                }
            }
            let columns = source_columns
                .iter()
                .map(|column| format!("{alias_name}.{column}"))
                .collect::<Vec<_>>();
            let rows = source_rows
                .into_iter()
                .enumerate()
                .map(|(idx, source)| {
                    if idx % 1024 == 0 {
                        self.check_cancellation()?;
                    }
                    Ok(source_columns
                        .iter()
                        .map(|column| virtual_cell(&source, column))
                        .collect::<Vec<_>>())
                })
                .collect::<Result<Vec<_>>>()?;
            sql_profile_sql_rows_materialized(&rows);
            return Ok(RowSet { rows, columns });
        }

        if let Some(sequence) = load_sequence(self.db_ref(), &table)? {
            let role = current_user_from_gucs(&self.session_gucs);
            if !role_can_use_sequence(self.db_ref(), &role, &sequence, &["SELECT"])? {
                return Err(SqlError::BicDb(BicDbError::Authorization(format!(
                    "permission denied for sequence {}",
                    sequence.name
                ))));
            }
            let source = virtual_row([
                ("last_value", SqlValue::Int(sequence.last_value)),
                ("log_cnt", SqlValue::Int(0)),
                ("is_called", SqlValue::Bool(sequence.is_called)),
            ]);
            let source_columns = vec![
                "last_value".to_string(),
                "log_cnt".to_string(),
                "is_called".to_string(),
            ];
            let columns = source_columns
                .iter()
                .map(|column| format!("{alias_name}.{column}"))
                .collect::<Vec<_>>();
            let rows = vec![source_columns
                .iter()
                .map(|column| virtual_cell(&source, column))
                .collect::<Vec<_>>()];
            sql_profile_sql_rows_materialized(&rows);
            return Ok(RowSet { rows, columns });
        }

        let table = resolve_session_relation_name(self.db_ref(), &table)?;
        self.require_relation_privilege(&table, "SELECT")?;
        if let Some(schema) = load_schema_shared(self.db_ref(), &table)? {
            if table_alias.is_none_or(|alias| alias.columns.is_empty()) {
                crate::slot_types::register_table(&alias_name, &schema);
                if alias_name != table {
                    crate::slot_types::register_table(&table, &schema);
                }
            }
            if schema.has_descendant_tables() {
                return self.partition_row_set(
                    &table,
                    &alias_name,
                    &schema,
                    needed_columns,
                    selection.filter(|_| single_relation),
                );
            }
        }

        if self.heap_lock_identity {
            if let Some(schema) = load_schema_shared(self.db_ref(), &table)?.as_deref() {
                if primary_key_columns_for_schema(schema).is_empty() {
                    return self.heap_lock_row_set(
                        &table,
                        &alias_name,
                        schema,
                        selection,
                        needed_columns,
                    );
                }
            }
        }

        // Cell-row path: schema table, no RLS filter/policy, and the selection
        // resolves through an index — read each visible row's cells straight
        // from its resident JSON text (no `Value` tree, nothing cached), one
        // row at a time falling back to the `Record` form where a field cannot
        // be read from cells.
        if cell_rows_enabled() {
            if let Some(schema) = load_schema_shared(self.db_ref(), &table)?.as_deref() {
                if let Some(row_set) = self.cell_row_set_for_selection(
                    &table,
                    &alias_name,
                    schema,
                    selection,
                    needed_columns,
                )? {
                    return Ok(row_set);
                }
            }
        }

        // Typed-row fast path: schema table, rowid-eligible session state, no
        // RLS, and the selection resolves to rowid locators — build the slot
        // rows straight from each resident record's cached flat cells, never
        // materializing the metadata `Value` tree. Any record whose cells
        // cannot represent a field falls back to the `Record` form alone.
        if typed_rows_enabled() && self.rowid_fast_path_eligible(&table) {
            let schema = load_schema_shared(self.db_ref(), &table)?;
            if schema
                .as_ref()
                .is_some_and(|schema| !schema.rls_enabled && !schema.rls_forced)
            {
                if let Some(RecordLocators::Rowids(rowids)) = self
                    .indexed_record_locators_for_table_selection(
                        &table,
                        &alias_name,
                        schema.as_deref(),
                        selection,
                    )?
                {
                    let stored = match (self.security_context.as_ref(), self.tx) {
                        (Some(ctx), Some(tx)) => tx
                            .get_stored_by_rowids_with_context(ctx, &table, &rowids)
                            .map_err(SqlError::from)?,
                        (None, Some(tx)) => tx
                            .get_stored_by_rowids(&table, &rowids)
                            .map_err(SqlError::from)?,
                        (_, None) => self
                            .db_ref()
                            .get_stored_by_rowids(&table, &rowids)
                            .map_err(SqlError::from)?,
                    };
                    let mut fields = FieldRef::wildcard(schema.as_deref());
                    if stored
                        .iter()
                        .flatten()
                        .any(|record| record.geometry.is_some())
                        && !fields
                            .iter()
                            .any(|field| field.name().eq_ignore_ascii_case("geometry"))
                    {
                        fields.push(FieldRef::Geometry);
                    }
                    retain_referenced_fields(&mut fields, needed_columns, &table, &alias_name);
                    let mut columns = row_output_columns_from_fields(&table, &alias_name, &fields);
                    columns.extend(postgres_system_output_columns(&table, &alias_name));
                    let duplicate = alias_name != table;
                    // Metadata keys serialize in sorted order (serde_json's
                    // BTreeMap-backed Map), so a field's cell INDEX is stable
                    // across a table's records: resolve once from the first
                    // row, then use direct indexing with a cheap key check per
                    // row (falling back to the scanning resolver on mismatch).
                    // The per-row O(fields x cells) case-insensitive scans were
                    // what regressed the first typed-rows attempt.
                    let record_ids = stored
                        .iter()
                        .flatten()
                        .map(|entry| entry.id.clone())
                        .collect::<Vec<_>>();
                    let system_metadata =
                        self.postgres_system_metadata_batch(&table, &record_ids)?;
                    let mut cell_plan: Option<Vec<Option<usize>>> = None;
                    let mut rows = Vec::with_capacity(stored.len());
                    for (idx, (entry, metadata)) in stored
                        .into_iter()
                        .flatten()
                        .zip(system_metadata)
                        .enumerate()
                    {
                        if idx % 1024 == 0 {
                            self.check_cancellation()?;
                        }
                        let row = entry.typed_row().and_then(|cells| {
                            let plan = cell_plan.get_or_insert_with(|| {
                                fields
                                    .iter()
                                    .map(|field| {
                                        let name = match field {
                                            FieldRef::PrimaryKey { name, .. } => name.as_str(),
                                            FieldRef::Column(name)
                                            | FieldRef::JsonColumn(name)
                                            | FieldRef::TypedColumn { name, .. } => name.as_str(),
                                            _ => return None,
                                        };
                                        cells
                                            .iter()
                                            .position(|(key, _)| key.as_ref() == name)
                                            .or_else(|| {
                                                cells.iter().position(|(key, _)| {
                                                    key.eq_ignore_ascii_case(name)
                                                })
                                            })
                                    })
                                    .collect()
                            });
                            let mut row =
                                Vec::with_capacity(fields.len() * if duplicate { 2 } else { 1 });
                            for (field, planned) in fields.iter().zip(plan.iter()) {
                                let fast = planned.and_then(|cell_idx| {
                                    let name = match field {
                                        FieldRef::PrimaryKey { name, .. } => name.as_str(),
                                        FieldRef::Column(name)
                                        | FieldRef::JsonColumn(name)
                                        | FieldRef::TypedColumn { name, .. } => name.as_str(),
                                        _ => return None,
                                    };
                                    cells.get(cell_idx).and_then(|(key, cell)| {
                                        (key.as_ref() == name).then_some(cell)
                                    })
                                });
                                match fast {
                                    Some(cell) => match if matches!(field, FieldRef::JsonColumn(_))
                                        || matches!(
                                            field,
                                            FieldRef::PrimaryKey { pg_type, .. }
                                                if is_json_pg_type(pg_type)
                                        ) {
                                        typed_json_cell_to_sql_value(cell)
                                    } else {
                                        typed_cell_to_sql_value(cell)
                                    } {
                                        Some(SqlValue::Json(json)) => {
                                            if let FieldRef::TypedColumn { pg_type, .. } = field {
                                                row.push(storage_json_to_sql_value(&json, pg_type));
                                            } else {
                                                row.push(SqlValue::Json(json));
                                            }
                                        }
                                        Some(value) => row.push(value),
                                        None => return None,
                                    },
                                    None => match field.value_from_stored(&entry, &cells) {
                                        Some(Ok(value)) => row.push(value),
                                        Some(Err(_)) | None => return None,
                                    },
                                }
                            }
                            Some(row)
                        });
                        let mut row = match row {
                            Some(row) => row,
                            None => {
                                // Fallback: materialize this record only.
                                let record = entry.to_record().map_err(SqlError::from)?;
                                let mut row = Vec::with_capacity(
                                    fields.len() * if duplicate { 2 } else { 1 },
                                );
                                for field in &fields {
                                    row.push(field.value(&record)?);
                                }
                                row
                            }
                        };
                        if duplicate {
                            for idx in 0..fields.len() {
                                row.push(row[idx].clone());
                            }
                        }
                        row.extend(self.postgres_system_values(
                            &table,
                            &alias_name,
                            schema.as_deref(),
                            metadata,
                        ));
                        rows.push(row);
                    }
                    sql_profile_sql_rows_materialized(&rows);
                    return Ok(RowSet { rows, columns });
                }
            }
        }

        let source_records = if let Some(records) = self.indexed_records_for_table_selection(
            &table,
            &alias_name,
            load_schema_shared(self.db_ref(), &table)?.as_deref(),
            selection,
        )? {
            records
        } else {
            sql_profile_full_scan();
            let records = self.scan_records(&table)?;
            if crate::plan_diagnostics::active() {
                crate::plan_diagnostics::record_rows_fetched(records.len());
            }
            records
        };
        sql_profile_records_materialized(&source_records);
        let schema = load_schema_shared(self.db_ref(), &table)?;
        let mut fields = row_fields_for_records(schema.as_deref(), &source_records);
        retain_referenced_fields(&mut fields, needed_columns, &table, &alias_name);
        let mut columns = row_output_columns_from_fields(&table, &alias_name, &fields);
        columns.extend(postgres_system_output_columns(&table, &alias_name));
        let record_ids = source_records
            .iter()
            .map(|record| record.id.clone())
            .collect::<Vec<_>>();
        let system_metadata = self.postgres_system_metadata_batch(&table, &record_ids)?;
        let mut rows = Vec::with_capacity(source_records.len());
        for (idx, (record, metadata)) in source_records.iter().zip(system_metadata).enumerate() {
            if idx % 1024 == 0 {
                self.check_cancellation()?;
            }
            let mut row = slot_row_from_record_fields(&table, &alias_name, &fields, record)?;
            row.extend(self.postgres_system_values(
                &table,
                &alias_name,
                schema.as_deref(),
                metadata,
            ));
            rows.push(row);
        }
        Ok(RowSet { rows, columns })
    }

    /// Integer restrictions on an unaliased outer partitioned table can
    /// remove rows before a correlated anti query scans its inner partitions.
    /// Keep the original WHERE and leave potentially throwing rows in place.
    pub(super) fn filter_partitioned_anti_query_outer_rows(
        &self,
        select: &Select,
        query: &Query,
        row_set: &mut RowSet,
    ) -> Result<()> {
        if self.outer_row.is_some()
            || self.security_context.is_some()
            || self.heap_lock_identity
            || query.with.is_some()
            || !query.locks.is_empty()
            || row_set.rows.is_empty()
        {
            return Ok(());
        }
        let Some(selection) = select.selection.as_ref() else {
            return Ok(());
        };
        let terms = and_terms(selection);
        let [Expr::Exists {
            subquery,
            negated: true,
        }, filters @ ..] = terms.as_slice()
        else {
            return Ok(());
        };
        if filters.is_empty() || oracle::is_oracle_database(self.db_ref())? {
            return Ok(());
        }

        let partitioned_source = |select: &Select| -> Option<(String, TableSchema)> {
            let [TableWithJoins {
                relation:
                    TableFactor::Table {
                        name,
                        alias: None,
                        args: None,
                        sample: None,
                        version: None,
                        partitions,
                        with_hints,
                        with_ordinality: false,
                        json_path: None,
                        index_hints,
                    },
                joins,
            }] = select.from.as_slice()
            else {
                return None;
            };
            if !joins.is_empty()
                || !partitions.is_empty()
                || !with_hints.is_empty()
                || !index_hints.is_empty()
            {
                return None;
            }
            let source = relation_name(name).ok()?;
            if self.cte(&source).is_some() {
                return None;
            }
            let table = resolve_session_relation_name_if_exists(self.db_ref(), &source);
            let schema = load_schema(self.db_ref(), &table).ok()??;
            if schema.partitioning.is_none()
                || !schema.inheritance_children.is_empty()
                || schema.rls_enabled
                || !schema.policies.is_empty()
            {
                return None;
            }
            Some((relation_default_alias(name), schema))
        };
        let Some((outer_alias, outer)) = partitioned_source(select) else {
            return Ok(());
        };
        let SetExpr::Select(inner_select) = subquery.body.as_ref() else {
            return Ok(());
        };
        let Some((inner_alias, inner)) = partitioned_source(inner_select) else {
            return Ok(());
        };
        if inner_alias.eq_ignore_ascii_case(&outer_alias)
            || subquery.with.is_some()
            || subquery.order_by.is_some()
            || subquery.limit_clause.is_some()
            || subquery.fetch.is_some()
            || !subquery.locks.is_empty()
            || inner_select.top.is_some()
            || inner_select.exclude.is_some()
            || inner_select.prewhere.is_some()
            || inner_select.qualify.is_some()
            || inner_select.value_table_mode.is_some()
            || inner_select.select_modifiers.is_some()
            || !inner_select.lateral_views.is_empty()
            || !inner_select.connect_by.is_empty()
            || !inner_select.named_window.is_empty()
            || !inner_select.cluster_by.is_empty()
            || !inner_select.distribute_by.is_empty()
            || !inner_select.sort_by.is_empty()
            || !inner_select.optimizer_hints.is_empty()
            || inner_select.distinct.is_some()
            || inner_select.having.is_some()
            || !matches!(&inner_select.group_by, GroupByExpr::Expressions(groups, modifiers)
                if groups.is_empty() && modifiers.is_empty())
            || !matches!(inner_select.projection.as_slice(), [SelectItem::UnnamedExpr(value)]
                if partition_probe_int_literal(value) == Some(1))
            // SqlEngine's direct query entry can bypass the session operator
            // binder. Leave operator resolution to the original executor
            // whenever user operators exist.
            || !crate::pg_operators::user_operators(self.db_ref())
                .is_ok_and(|operators| operators.is_empty())
            || !super::exists_probe::probe_query_safe(self.db_ref(), query)
            || self.require_from_relations_readable(subquery).is_err()
        {
            return Ok(());
        }

        let slot = |column: &str| {
            let qualified = format!("{outer_alias}.{column}");
            row_set.columns.iter().position(|name| name == &qualified)
        };
        let Some(filters) = filters
            .iter()
            .map(|expr| {
                let Expr::BinaryOp { left, op, right } = expr else {
                    return None;
                };
                let Expr::Identifier(identifier) = left.as_ref() else {
                    return None;
                };
                if !matches!(op, BinaryOperator::Eq | BinaryOperator::Lt) {
                    return None;
                }
                let column = ident_value(identifier);
                partition_probe_int_column(&outer, &column)?;
                Some((
                    slot(&column)?,
                    *op == BinaryOperator::Eq,
                    partition_probe_int_literal(right)?,
                ))
            })
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(());
        };
        let Some(inner_filter) = inner_select.selection.as_ref() else {
            return Ok(());
        };
        // Prove and collect every arithmetic operation in the inner filter.
        // The ordinary executor still evaluates it for any row on which it
        // could overflow. Qualified references cannot silently bind elsewhere.
        let aliases = [(&outer_alias, &outer), (&inner_alias, &inner)];
        let mut additions = Vec::new();
        if !partition_probe_safe_inner_filter(inner_filter, &aliases, &mut additions) {
            return Ok(());
        }
        let Some(additions) = additions
            .into_iter()
            .map(|(name, value)| Some((slot(&name)?, value)))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(());
        };

        if !partition::physical_tables(self.db_ref(), &inner).is_ok_and(|sources| {
            sources.iter().all(|schema| {
                schema.inheritance_children.is_empty()
                    && matches!(self.db_ref().collection_has_policy(&schema.name), Ok(false))
            })
        }) {
            return Ok(());
        }

        let mut kept = Vec::new();
        for (index, row) in row_set.rows.drain(..).enumerate() {
            if index % 1024 == 0 {
                self.check_cancellation()?;
            }
            let certainly_false = filters.iter().any(|&(slot, equality, expected)| {
                matches!(row.get(slot), Some(SqlValue::Int(actual))
                    if i32::try_from(*actual).is_ok() &&
                        if equality { *actual != i64::from(expected) }
                        else { *actual >= i64::from(expected) })
            });
            let arithmetic_is_safe = additions.iter().all(|&(slot, addend)| match row.get(slot) {
                Some(SqlValue::Null) => true,
                Some(SqlValue::Int(value)) => i32::try_from(*value)
                    .ok()
                    .and_then(|value| value.checked_add(addend))
                    .is_some(),
                _ => false,
            });
            if !certainly_false || !arithmetic_is_safe {
                kept.push(row);
            }
        }
        row_set.rows = kept;
        Ok(())
    }

    fn partition_row_set(
        &self,
        table: &str,
        alias: &str,
        schema: &TableSchema,
        needed_columns: Option<&ReferencedColumns>,
        selection: Option<&Expr>,
    ) -> Result<RowSet> {
        let mut fields = FieldRef::wildcard(Some(schema));
        retain_referenced_fields(&mut fields, needed_columns, table, alias);
        let mut columns = row_output_columns_from_fields(table, alias, &fields);
        columns.extend(postgres_system_output_columns(table, alias));
        if self.heap_lock_identity && primary_key_columns_for_schema(schema).is_empty() {
            columns.push(format!("{alias}.{}", super::row_locks::HEAP_LOCK_IDENTITY));
        }
        let prefix =
            self.leading_partition_correlation(table, alias, schema, &fields, &columns, selection);
        #[cfg(test)]
        if self.outer_row.is_some() {
            PARTITION_CORRELATED_SCANS.with(|scans| scans.set(scans.get() + 1));
        }
        let mut rows = Vec::new();
        for physical in partition::physical_tables(self.db_ref(), schema)? {
            self.check_cancellation()?;
            // Keep Native context admission on every physical source. SQL
            // grants and SQL row policies apply to the accessed parent; a
            // direct child query independently uses that child's own policy.
            let mut records = Vec::new();
            let different_keys =
                primary_key_columns_for_schema(&physical) != primary_key_columns_for_schema(schema);
            for (position, record) in self
                .scan_raw_records(&physical.name)?
                .into_iter()
                .enumerate()
            {
                if prefix.is_some() && position % 1024 == 0 {
                    self.check_cancellation()?;
                }
                let record = if different_keys {
                    let mut record = (*record).clone();
                    partition::materialize_primary_key_fields(&physical, &mut record)?;
                    Arc::new(record)
                } else {
                    record
                };
                if rls_allows_record_with_schema(
                    self,
                    table,
                    PolicyAction::Select,
                    &record,
                    Some(schema),
                )? {
                    if let Some((field, local_type, outer_value)) = prefix {
                        // NULL equality is UNKNOWN; a following conjunct can
                        // still raise an error. Only a proven FALSE skips it.
                        let local = field
                            .value(&record)
                            .and_then(|value| enforce_integer_value_type(value, Some(local_type)));
                        if matches!(local, Ok(SqlValue::Int(value)) if value != outer_value) {
                            #[cfg(test)]
                            PARTITION_CORRELATION_REJECTED_ROWS
                                .with(|rows| rows.set(rows.get() + 1));
                            continue;
                        }
                    }
                    records.push(record);
                }
            }
            let ids = records
                .iter()
                .map(|record| record.id.clone())
                .collect::<Vec<_>>();
            let metadata = self.postgres_system_metadata_batch(&physical.name, &ids)?;
            for (record, metadata) in records.into_iter().zip(metadata) {
                self.check_cancellation()?;
                let mut row = slot_row_from_record_fields(table, alias, &fields, &record)?;
                let system = self.postgres_system_values(
                    &physical.name,
                    &physical.name,
                    Some(&physical),
                    metadata,
                );
                row.extend(system.iter().cloned());
                if table != alias {
                    row.extend(system);
                }
                if self.heap_lock_identity && primary_key_columns_for_schema(schema).is_empty() {
                    row.push(SqlValue::String(record.id.clone()));
                }
                rows.push(row);
            }
        }
        sql_profile_sql_rows_materialized(&rows);
        Ok(RowSet { rows, columns })
    }

    /// Drop only rows whose first WHERE conjunct is already known false.
    /// Physical source admission and the original SQL filter remain in place.
    fn leading_partition_correlation<'a>(
        &self,
        table: &str,
        alias: &str,
        schema: &TableSchema,
        fields: &'a [FieldRef],
        columns: &[String],
        selection: Option<&Expr>,
    ) -> Option<(&'a FieldRef, &'a str, i64)> {
        let outer = self.outer_row.as_ref()?;
        let integer = |kind: &str| matches!(pg_type_oid_by_name(kind), Some(20 | 21 | 23));
        if schema.partitioning.is_none()
            || schema.rls_enabled
            || !schema.policies.is_empty()
            || oracle::simple_case::enabled()
            || !fields.iter().all(|field| {
                matches!(field, FieldRef::TypedColumn { pg_type, .. } | FieldRef::PrimaryKey { pg_type, .. } if integer(pg_type))
            })
        {
            return None;
        }
        let terms = and_terms(selection?);
        let (first, rest) = terms.split_first()?;
        let Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } = first
        else {
            return None;
        };
        let Expr::CompoundIdentifier(local) = unwrap_nested_expr(left) else {
            return None;
        };
        let Expr::CompoundIdentifier(correlated) = unwrap_nested_expr(right) else {
            return None;
        };
        let ([local_alias, local_name], [outer_alias, outer_name]) =
            (local.as_slice(), correlated.as_slice())
        else {
            return None;
        };
        let local_name = ident_value(local_name);
        let outer_alias = ident_value(outer_alias);
        let outer_name = ident_value(outer_name);
        if [alias, &local_name, &outer_alias, &outer_name]
            .iter()
            .any(|part| part.contains('.'))
            || ident_value(local_alias) != alias
            || outer_alias.eq_ignore_ascii_case(alias)
            || outer_alias.eq_ignore_ascii_case(table)
        {
            return None;
        }
        let column = schema.column(&local_name)?;
        if column.name != local_name || column.hidden || column.user_type.is_some() {
            return None;
        }
        let field = fields.iter().find(|field| field.name() == local_name)?;
        let (FieldRef::TypedColumn {
            pg_type: local_type,
            ..
        }
        | FieldRef::PrimaryKey {
            pg_type: local_type,
            ..
        }) = field
        else {
            return None;
        };
        let key = format!("{outer_alias}.{outer_name}");
        if columns
            .iter()
            .any(|column| column.eq_ignore_ascii_case(&key))
            || !outer.columns().iter().any(|column| column == &key)
        {
            return None;
        }
        let outer_type = row_columns_expr_pg_type(
            self.db_ref(),
            right,
            outer.columns().iter().map(String::as_str),
        )
        .filter(|kind| integer(kind))?;
        if !rest.is_empty() {
            let columns = columns.iter().cloned().collect::<BTreeSet<_>>();
            // The join materializer can independently evaluate qualified
            // local filters before WHERE. Keep that path, including its
            // errors, whenever any of the later conjuncts could run there.
            if rest
                .iter()
                .any(|term| predicate_references_only_columns(term, &columns))
            {
                return None;
            }
        }
        // The regular outer lookup also marks the subquery as correlated for
        // the statement memo, including when this prefilter rejects all rows.
        let value = outer.value_from_parts(&[outer_alias, outer_name])?;
        let SqlValue::Int(value) = enforce_integer_value_type(value, Some(&outer_type)).ok()?
        else {
            return None;
        };
        Some((field, local_type, value))
    }

    // The record ids come from rows this statement just materialized, so the
    // materialized variants apply: they stamp system columns without the
    // per-row page-store presence probe that dominates row output on lazy
    // paged collections.
    pub(crate) fn postgres_system_metadata_batch(
        &self,
        table: &str,
        record_ids: &[String],
    ) -> Result<Vec<Option<RecordSystemMetadata>>> {
        match self.tx {
            Some(tx) => tx
                .record_system_metadata_batch_for_materialized(table, record_ids)
                .map_err(Into::into),
            None => self
                .db_ref()
                .record_system_metadata_batch_for_materialized(table, record_ids)
                .map_err(Into::into),
        }
    }

    pub(crate) fn postgres_system_values(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        metadata: Option<RecordSystemMetadata>,
    ) -> Vec<SqlValue> {
        let tableoid = schema
            .map(table_relation_oid)
            .unwrap_or_else(|| named_relation_oid(table));
        let values = match metadata {
            Some(metadata) => vec![
                SqlValue::Int(tableoid),
                SqlValue::Int(i64::from(metadata.xmin.0 as u32)),
                SqlValue::Int(i64::from(metadata.xmax.map_or(0, |xmax| xmax.0 as u32))),
                SqlValue::Int(0),
                SqlValue::Int(0),
                SqlValue::String(
                    PgTupleId {
                        block: metadata.tid_block,
                        offset: metadata.tid_offset,
                    }
                    .to_postgres_text(),
                ),
            ],
            None => vec![
                SqlValue::Int(tableoid),
                SqlValue::Int(0),
                SqlValue::Int(0),
                SqlValue::Int(0),
                SqlValue::Int(0),
                SqlValue::String("(0,0)".to_string()),
            ],
        };
        if alias == table {
            return values;
        }
        let mut duplicated = values.clone();
        duplicated.extend(values);
        duplicated
    }

    /// Authorize a routing call, then evaluate it.
    ///
    /// `shortest_path`/`route_distance`/`optimize_route` take a graph NAME and
    /// scan `{graph}_nodes` and `{graph}_edges` through the raw store, so the
    /// tables they read never appear in the query and no relation gate ever
    /// fired: an unprivileged role could read node ids, coordinates and the
    /// graph topology out of tables `SELECT` denies it. The sibling
    /// `travel_time`/`bicdb_*` functions were gated by the earlier
    /// prefix-based check; these three were missed because they carry no
    /// prefix and dispatch through a different evaluator.
    ///
    /// Gated on SELECT over the two backing collections rather than on
    /// superuser, so legitimate graph users keep working.
    pub(crate) fn eval_routing_function_value_authorized(
        &self,
        name: &str,
        args: &[SqlValue],
    ) -> Result<Option<SqlValue>> {
        if let Some(graph) = routing_function_graph(name, args) {
            // Authorize only the backing collections that EXIST. A relation
            // that is not there holds no data to leak, and demanding a
            // privilege on it denies calls that never read it —
            // `optimize_route` orders its stops geometrically and succeeds on
            // a graph with no stored nodes or edges. This also matters because
            // `role_has_table_privilege` answers `relation_exists` for a
            // superuser, so an unconditional check refuses even the bootstrap
            // role on a missing collection. Same convention as
            // `require_table_ownership`: a nonexistent relation is the
            // caller's error to report, not an authorization decision.
            for collection in [format!("{graph}_nodes"), format!("{graph}_edges")] {
                if relation_exists(self.db_ref(), &collection) {
                    self.require_relation_privilege(&collection, "SELECT")?;
                }
            }
        }
        eval_routing_function_value(self.db_ref(), name, args)
    }

    pub(crate) fn require_relation_privilege(&self, table: &str, privilege: &str) -> Result<()> {
        let role = rls_check_user_from_gucs(&self.session_gucs);
        if role_has_table_privilege(self.db_ref(), &role, table, privilege)? {
            return Ok(());
        }
        // A query admitted through column grants reads its relation here.
        if privilege.eq_ignore_ascii_case("SELECT")
            && crate::column_privileges::allowed(&role, table)
        {
            return Ok(());
        }
        // A relation that does not exist is reported as such, not as a
        // privilege failure.
        let exists = self
            .db_ref()
            .collections()
            .iter()
            .any(|meta| meta.name == table)
            || load_view(self.db_ref(), table)?.is_some();
        if !exists {
            return Err(SqlError::BicDb(BicDbError::CollectionNotFound(
                relation_name_for_message(table),
            )));
        }
        Err(SqlError::BicDb(BicDbError::Authorization(
            relation_permission_denied_message(self.db_ref(), table),
        )))
    }

    pub(crate) fn indexed_records_for_table_selection(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        selection: Option<&Expr>,
    ) -> Result<Option<Vec<Arc<Record>>>> {
        if schema.is_some_and(|schema| schema.has_descendant_tables()) {
            return Ok(None);
        }
        let policy_selection =
            self.rls_index_candidate_selection(table, alias, schema, selection, true)?;
        let selection = policy_selection.as_ref().or(selection);
        if let Some(records) =
            self.btree_indexed_records_for_table_selection(table, alias, schema, selection)?
        {
            return Ok(Some(records));
        }
        self.non_btree_index_records(table, alias, schema, selection)
    }

    /// Non-B-tree index access (GIN jsonb/array, GiST geometric, spatial) for
    /// the row-set executor once the B-tree locator declined.
    /// Without this the row-set path scanned the whole table even though the
    /// planner (and EXPLAIN) chose the index. The caller re-applies the full
    /// WHERE, so each candidate only needs to be a superset, which is the same
    /// contract the planner's execution of these plans relies on.
    fn non_btree_index_records(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        selection: Option<&Expr>,
    ) -> Result<Option<Vec<Arc<Record>>>> {
        if self
            .tx
            .is_some_and(|tx| tx.isolation() != bicdb_core::TransactionIsolation::ReadCommitted)
        {
            // These postings describe current records only. The heap path
            // can see older versions and records the relation predicate.
            return Ok(None);
        }
        let Some(selection) = selection else {
            return Ok(None);
        };
        let indexes = sql_index_definitions_for_collection(self.db_ref(), table);
        if indexes.iter().all(|index| index.kind == IndexKind::BTree) {
            return Ok(None);
        }
        let record = |kind: &'static str, index: &str, rows: usize| {
            if crate::plan_diagnostics::active() {
                let signature = crate::plan_diagnostics::PlanSignature {
                    kind,
                    index: Some(index.to_string()),
                    prefix_len: 0,
                };
                crate::plan_diagnostics::record_decision_for(
                    "row-set-index",
                    table,
                    vec![signature.clone()],
                    &signature,
                    Some(rows),
                );
            }
        };
        let mut candidates = Vec::new();
        self.add_spatial_index_candidates(selection, &indexes, &mut candidates)?;
        if let Some(schema) = schema {
            self.add_geometric_index_candidates(
                table,
                alias,
                schema,
                selection,
                &indexes,
                &mut candidates,
            )?;
        }
        if let Some(plan) = candidates.into_iter().min_by(|left, right| {
            left.estimated_cost
                .partial_cmp(&right.estimated_cost)
                .unwrap_or(std::cmp::Ordering::Equal)
        }) {
            let signature = crate::plan_diagnostics::signature_of(&plan.kind);
            let records = self.load_records_for_plan(table, &plan)?;
            record(
                signature.kind,
                signature.index.as_deref().unwrap_or_default(),
                records.len(),
            );
            return Ok(Some(records));
        }
        // The GIN helpers decline on their own when the table has pending
        // writes in this transaction (their candidate sets are committed-only).
        for (kind, found) in [
            (
                "ArrayIndexScan",
                self.array_index_candidate(table, alias, schema, selection)?,
            ),
            (
                "JsonbIndexScan",
                self.jsonb_index_candidate(table, alias, schema, selection)?,
            ),
        ] {
            let Some((index_name, candidate)) = found else {
                continue;
            };
            if self.tx.is_some_and(|tx| tx.has_pending_writes(table)) {
                return Ok(None);
            }
            let ids = if kind == "ArrayIndexScan" {
                self.array_candidate_ids(&index_name, &candidate)?
            } else {
                self.jsonb_candidate_ids(&index_name, &candidate)?
            };
            let records = self.records_for_ids_with_schema(
                table,
                &ids.into_iter().collect::<Vec<_>>(),
                schema,
            )?;
            record(kind, &index_name, records.len());
            return Ok(Some(records));
        }
        // Pgwire executes ordinary SELECTs inside a transaction, so the
        // transaction-free FTS fast paths cannot serve them. Use the same
        // conservative candidate superset as the planner, then let the caller
        // recheck the complete predicate (including phrases and tenant filters).
        // Pending writes and fixed snapshots require the exact scan: current
        // postings need not contain a transaction's historical term values.
        if self.tx.is_none_or(|tx| {
            tx.isolation() == bicdb_core::TransactionIsolation::ReadCommitted
                && !tx.has_pending_writes(table)
        }) {
            if let Some((index, candidate)) =
                self.full_text_index_candidate(table, alias, schema, selection)?
            {
                if self.db_ref().full_text_index_is_ready(&index)? {
                    // Do not catch budget/cancellation errors and fall back
                    // to a broader scan. Only an unready index declines.
                    let ids = self.full_text_candidate_ids(&index, &candidate)?;
                    sql_profile_index_lookup();
                    let records = self.records_for_ids_with_schema(
                        table,
                        &ids.into_iter().collect::<Vec<_>>(),
                        schema,
                    )?;
                    record("FullTextIndexScan", &index, records.len());
                    return Ok(Some(records));
                }
            }
        }
        Ok(None)
    }

    fn btree_indexed_records_for_table_selection(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        selection: Option<&Expr>,
    ) -> Result<Option<Vec<Arc<Record>>>> {
        // Fast path: when no security context is active and the open transaction has
        // no buffered writes for this table, index lookups and record fetches can stay
        // in RowId space (Copy u64) end-to-end — no String record-id clone, no pk
        // re-resolution. This is the common read shape and where the PG-gap win lands.
        if self.rowid_fast_path_eligible(table) {
            let Some(locators) =
                self.indexed_record_locators_for_table_selection(table, alias, schema, selection)?
            else {
                return Ok(None);
            };
            sql_profile_index_lookup();
            return match locators {
                RecordLocators::Pks(pks) => self
                    .records_for_pks_with_schema(table, &pks, schema)
                    .map(Some),
                RecordLocators::Rowids(rowids) => {
                    // RowIds follow insertion order; the id path and table
                    // scans yield record-id order. Keep one order so rows
                    // that tie under ORDER BY do not depend on the access
                    // path the planner picked.
                    let mut records =
                        self.records_for_rowids_with_schema(table, &rowids, schema)?;
                    if !records.is_sorted_by(|left, right| left.id <= right.id) {
                        records.sort_unstable_by(|left, right| left.id.cmp(&right.id));
                    }
                    Ok(Some(records))
                }
            };
        }
        let Some(ids) =
            self.indexed_record_ids_for_table_selection(table, alias, schema, selection)?
        else {
            return Ok(None);
        };
        sql_profile_index_lookup();
        self.records_for_ids_with_schema(table, &ids, schema)
            .map(Some)
    }

    /// Whether the RowId read fast path can serve this table for the current session
    /// state. Requires no security context (the rowid fetch bypasses the secure
    /// `get_with_context` path) and, if a transaction is open, no buffered writes for
    /// the table (so the committed index + snapshot record reads are authoritative —
    /// no pending-candidate merge needed).
    pub(crate) fn rowid_fast_path_eligible(&self, table: &str) -> bool {
        if !rowid_fast_path_enabled() {
            return false;
        }
        if self.security_context.is_some() {
            return false;
        }
        match self.tx {
            None => true,
            Some(tx) => !tx.has_pending_writes(table),
        }
    }

    /// Twin of [`Self::indexed_record_ids_for_table_selection`] for the fast path.
    /// Primary-key matches stay as pk Strings; secondary-index matches stay as rowids.
    /// Content-hash statement plans for locator analysis
    /// (`BICDB_LOCATOR_PLANS=1`). The analysis walks the WHERE AST once per
    /// pk column and 1-3 times per catalog index per EXECUTION to locate
    /// which equality/range terms bind which fields; the located expressions
    /// depend only on statement structure + catalogs, so they are derived
    /// once and cached by content hash (full-equality verified on hit —
    /// pointer keys proved unsound). Execution evaluates the cached
    /// expressions and reproduces the existing candidate/tie-break logic
    /// exactly, so behavior is identical to the ungated path.
    pub(crate) fn locator_strategy_for_table_selection(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        selection: &Expr,
    ) -> Result<Option<RecordLocators>> {
        // NULL equality depends on the current outer row (for example, a
        // correlated VALUES expression), so it must never enter the
        // statement-structure memo below.
        if self.selection_has_null_equality_for_table(table, alias, schema, selection)?
            || selection_has_false_term(selection)
        {
            return Ok(Some(RecordLocators::Rowids(Vec::new())));
        }
        if let Some(schema) = schema {
            if let Some(ids) = self.primary_key_list_record_ids(table, alias, schema, selection)? {
                crate::plan_diagnostics::record_route_decision(
                    table,
                    crate::plan_diagnostics::PlanSignature {
                        kind: "PrimaryKeyInLookup",
                        index: None,
                        prefix_len: ids.len(),
                    },
                    Vec::new(),
                    ids.len(),
                );
                return Ok(Some(RecordLocators::Pks(ids)));
            }
        }
        if let Some(ids) = self.composite_text_in_record_ids(table, alias, schema, selection)? {
            return Ok(Some(RecordLocators::Pks(ids)));
        }
        let strategy = self.locator_strategy_cached(table, alias, schema, selection)?;
        let located = self.execute_locator_strategy(table, alias, schema, selection, &strategy)?;
        if located.is_some() {
            return Ok(located);
        }
        if let Some((index, pks)) = self.secondary_in_list_record_ids(table, schema, selection)? {
            crate::plan_diagnostics::record_route_decision(
                table,
                crate::plan_diagnostics::PlanSignature {
                    kind: "IndexInLookup",
                    index: Some(index),
                    prefix_len: 1,
                },
                Vec::new(),
                pks.len(),
            );
            return Ok(Some(RecordLocators::Pks(pks)));
        }
        self.or_union_locators(table, alias, schema, selection)
    }

    /// A conjunct `col IN (a, b, ...)` of constants on the leading column of
    /// a B-tree index: the union of one index lookup per value, instead of a
    /// full scan re-evaluating the list on every row. The caller still applies
    /// the whole WHERE to the rows found.
    fn secondary_in_list_record_ids(
        &self,
        table: &str,
        schema: Option<&TableSchema>,
        selection: &Expr,
    ) -> Result<Option<(String, Vec<String>)>> {
        const MAX_IN_LIST_LOOKUPS: usize = 1024;
        if self.tx.is_some_and(|tx| tx.has_pending_writes(table)) {
            return Ok(None);
        }
        for index in sql_index_definitions_for_collection(self.db_ref(), table) {
            if index.kind != IndexKind::BTree || is_unusable_typed_primary_key_index(schema, &index)
            {
                continue;
            }
            let Some(field @ IndexField::MetadataPath(_)) = index.fields.first() else {
                continue;
            };
            let Some(values) = in_list_values(selection, field, MAX_IN_LIST_LOOKUPS)? else {
                continue;
            };
            let mut ids = BTreeSet::new();
            for value in values {
                let value = match schema {
                    Some(schema) => typed_index_predicate_value(schema, field, value)?,
                    None => value,
                };
                ids.extend(
                    self.lookup_index_cached(&index.name, std::slice::from_ref(&value))?
                        .iter()
                        .cloned(),
                );
            }
            return Ok(Some((index.name.clone(), ids.into_iter().collect())));
        }
        Ok(None)
    }

    /// A conjunct `a OR b OR ..` whose every branch narrows the table by key
    /// or index (`c.space_id = $1 OR c.id IN (SELECT course_id FROM ..)`):
    /// the union of the branches' rows, instead of a full scan per call. The
    /// caller still applies the whole WHERE to the rows found.
    fn or_union_locators(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        selection: &Expr,
    ) -> Result<Option<RecordLocators>> {
        fn disjuncts<'e>(expr: &'e Expr, out: &mut Vec<&'e Expr>) {
            match unwrap_nested_expr(expr) {
                Expr::BinaryOp {
                    left,
                    op: BinaryOperator::Or,
                    right,
                } => {
                    disjuncts(left, out);
                    disjuncts(right, out);
                }
                other => out.push(other),
            }
        }
        let Some(schema) = schema else {
            return Ok(None);
        };
        if self.tx.is_some_and(|tx| tx.has_pending_writes(table)) {
            return Ok(None);
        }
        let key = primary_key_columns_for_schema(schema);
        for term in and_terms(selection) {
            // `pk = ANY(ARRAY[...])` with a constant array: point lookups.
            if let (
                [column],
                Expr::AnyOp {
                    left,
                    compare_op: BinaryOperator::Eq,
                    right,
                    ..
                },
            ) = (key.as_slice(), unwrap_nested_expr(term))
            {
                if self.expr_matches_table_column(left, table, alias, Some(schema), column)? {
                    if let Ok(JsonValue::Array(elements)) =
                        eval_constant_expr(right).and_then(|value| match value {
                            SqlValue::Json(json) => Ok(SqlValue::into_json_value(json)),
                            _ => Err(SqlError::InvalidSql("not an array".into())),
                        })
                    {
                        let mut rowids = Vec::with_capacity(elements.len());
                        let mut usable = true;
                        for element in elements {
                            let value = match element {
                                JsonValue::Null => continue,
                                JsonValue::String(text) => SqlValue::String(text),
                                JsonValue::Number(number) => match number.as_i64() {
                                    Some(value) => SqlValue::Int(value),
                                    None => {
                                        usable = false;
                                        break;
                                    }
                                },
                                _ => {
                                    usable = false;
                                    break;
                                }
                            };
                            let pk = record_id_from_column_values(table, schema, &key, &[value])?;
                            if let Some(rowid) = self.db_ref().rowid_for(table, &pk)? {
                                rowids.push(rowid);
                            }
                        }
                        if usable {
                            rowids.sort_unstable();
                            rowids.dedup();
                            crate::plan_diagnostics::record_route_decision(
                                table,
                                crate::plan_diagnostics::PlanSignature {
                                    kind: "PrimaryKeyInLookup",
                                    index: None,
                                    prefix_len: rowids.len(),
                                },
                                Vec::new(),
                                rowids.len(),
                            );
                            return Ok(Some(RecordLocators::Rowids(rowids)));
                        }
                    }
                }
            }
            let mut branches = Vec::new();
            disjuncts(term, &mut branches);
            if branches.len() < 2 || branches.len() > 16 {
                continue;
            }
            let mut rowids = Vec::new();
            let mut covered = true;
            let tracing = crate::plan_diagnostics::active();
            let mut parts = Vec::new();
            for branch in branches {
                // Under diagnostics each branch's own decisions are captured
                // and summarized as one part of the union below.
                let found = if tracing {
                    let (found, decisions) = crate::plan_diagnostics::capture(|| {
                        self.branch_rowids(table, alias, schema, branch)
                    });
                    // A key IN (subquery) branch decides nothing itself;
                    // the decisions captured are the subquery's own.
                    let subquery = matches!(branch, Expr::InSubquery { negated: false, .. });
                    parts.push(
                        crate::plan_diagnostics::executed_signature(&decisions)
                            .filter(|_| !subquery)
                            .unwrap_or(crate::plan_diagnostics::PlanSignature {
                                kind: "PrimaryKeyInSubquery",
                                index: None,
                                prefix_len: 0,
                            }),
                    );
                    found?
                } else {
                    self.branch_rowids(table, alias, schema, branch)?
                };
                match found {
                    Some(found) => rowids.extend(found),
                    None => {
                        covered = false;
                        break;
                    }
                }
            }
            if covered {
                rowids.sort_unstable();
                rowids.dedup();
                crate::plan_diagnostics::record_route_decision(
                    table,
                    crate::plan_diagnostics::PlanSignature {
                        kind: "BitmapOr",
                        index: None,
                        prefix_len: parts.len(),
                    },
                    parts,
                    rowids.len(),
                );
                return Ok(Some(RecordLocators::Rowids(rowids)));
            }
        }
        Ok(None)
    }

    fn branch_rowids(
        &self,
        table: &str,
        alias: &str,
        schema: &TableSchema,
        branch: &Expr,
    ) -> Result<Option<Vec<RowId>>> {
        let pks = if let Expr::InSubquery {
            expr,
            subquery,
            negated: false,
        } = branch
        {
            let key = primary_key_columns_for_schema(schema);
            let [column] = key.as_slice() else {
                return Ok(None);
            };
            if !self.expr_matches_table_column(expr, table, alias, Some(schema), column)?
                || !subquery_is_independent_of(self.db_ref(), subquery, table, alias, schema)
            {
                return Ok(None);
            }
            let Ok(result) = self.execute_query(subquery) else {
                return Ok(None);
            };
            if result.columns.len() != 1 {
                return Ok(None);
            }
            let field = IndexField::MetadataPath(vec![column.clone()]);
            if !index_probe_type_is_exact(
                index_field_pg_type(Some(schema), &field),
                result.column_types.first().cloned().flatten(),
            ) {
                return Ok(None);
            }
            let mut pks = Vec::with_capacity(result.rows.len());
            for row in result.rows {
                let Some(value) = row.into_iter().next() else {
                    continue;
                };
                if matches!(value, SqlValue::Null) {
                    continue;
                }
                let Ok(pk) = record_id_from_column_values(table, schema, &key, &[value]) else {
                    return Ok(None);
                };
                pks.push(pk);
            }
            pks
        } else {
            match self.locator_strategy_for_table_selection(table, alias, Some(schema), branch)? {
                Some(RecordLocators::Rowids(rowids)) => return Ok(Some(rowids)),
                Some(RecordLocators::Pks(pks)) => pks,
                None => return Ok(None),
            }
        };
        let mut rowids = Vec::with_capacity(pks.len());
        for pk in pks {
            if let Some(rowid) = self.db_ref().rowid_for(table, &pk)? {
                rowids.push(rowid);
            }
        }
        Ok(Some(rowids))
    }

    /// The statement's locator strategy: by routine IR node when the
    /// statement is IR-owned (no hash, no content verify per execution), else
    /// by the content-keyed statement memo.
    fn locator_strategy_cached(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        selection: &Expr,
    ) -> Result<Rc<LocatorStrategy>> {
        let node_key = self.ir_plan_node_key(selection as *const Expr as usize);
        let index_generation = self.db_ref().index_generation();
        if let Some(key) = node_key {
            if let Some(strategy) = crate::engine::locator_strategy_node_get(key, index_generation)
            {
                return Ok(strategy);
            }
        }
        let strategy = locator_strategy_memo(self.db_ref(), selection, table, alias, || {
            self.derive_locator_strategy(table, alias, schema, selection)
        })?;
        if let Some(key) = node_key {
            crate::engine::locator_strategy_node_set(key, index_generation, Rc::clone(&strategy));
        }
        Ok(strategy)
    }

    pub(crate) fn derive_locator_strategy(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        selection: &Expr,
    ) -> Result<LocatorStrategy> {
        #[cfg(test)]
        SQL_LOCATOR_STRATEGY_DERIVATIONS.with(|calls| *calls.borrow_mut() += 1);
        let pk_exprs = match schema {
            Some(schema) => {
                let pk_columns = primary_key_columns_for_schema(schema);
                pk_columns
                    .iter()
                    .map(|column| {
                        Ok(self
                            .dynamic_equality_value_expr(
                                selection,
                                table,
                                alias,
                                Some(schema),
                                column,
                            )?
                            .cloned())
                    })
                    .collect::<Result<Vec<Option<Expr>>>>()?
            }
            None => Vec::new(),
        };
        let mut indexes = Vec::new();
        let mut has_non_btree_indexes = false;
        for index in sql_index_definitions_for_collection(self.db_ref(), table) {
            if index.kind != IndexKind::BTree {
                has_non_btree_indexes = true;
                continue;
            }
            if is_unusable_typed_primary_key_index(schema, &index) {
                continue;
            }
            let mut prefix_exprs = Vec::new();
            for field in &index.fields {
                let expr = self
                    .dynamic_equality_field_expr(selection, table, alias, schema, field)?
                    .cloned()
                    .or_else(|| {
                        let IndexValue::String(value) =
                            super::records_plan::folded_text_equality_prefix(
                                self, schema?, selection, table, alias, field,
                            )?
                        else {
                            return None;
                        };
                        Some(Expr::Value(Value::SingleQuotedString(value).into()))
                    });
                let Some(expr) = expr else {
                    break;
                };
                prefix_exprs.push(expr);
            }
            let mut range_bounds = Vec::new();
            let mut filters = Vec::new();
            // Only ordered access methods can answer a range: a hash index
            // (stored physically as an ordered tree) serves equality only,
            // as in PostgreSQL and as the cost-based planner already treats it.
            let ordered = schema.is_none_or(|schema| index_supports_ordering(schema, &index.name));
            if let Some(field) = index.fields.get(prefix_exprs.len()).filter(|_| ordered) {
                range_bounds =
                    self.dynamic_range_bound_exprs(selection, table, alias, schema, field)?;
                if !range_bounds.is_empty() {
                    for (idx, filter_field) in
                        index.fields.iter().enumerate().skip(prefix_exprs.len() + 1)
                    {
                        if let Some(expr) = self.dynamic_equality_field_expr(
                            selection,
                            table,
                            alias,
                            schema,
                            filter_field,
                        )? {
                            filters.push((idx, expr.clone()));
                        }
                    }
                }
            }
            if prefix_exprs.is_empty() && range_bounds.is_empty() {
                continue;
            }
            indexes.push(LocatorIndexPlan {
                name: index.name.clone(),
                fields: index.fields.clone(),
                prefix_exprs,
                range_bounds,
                filters,
                definition: index,
            });
        }
        Ok(LocatorStrategy {
            pk_exprs,
            indexes,
            has_non_btree_indexes,
        })
    }

    /// How many leading pk columns the pk path would match for `selection`
    /// (`usize::MAX` = exact), without running any index probe. Mirrors the
    /// decisions of `primary_key_record_locators_for_table_selection`: exact,
    /// else a range on the column after the bound prefix, else the prefix.
    fn primary_key_locator_matched_columns(
        &self,
        table: &str,
        alias: &str,
        schema: &TableSchema,
        selection: &Expr,
    ) -> Result<Option<usize>> {
        let access = self.primary_key_access_for_selection(table, alias, schema, selection)?;
        if matches!(
            access,
            Some(PrimaryKeyAccess::Exact { .. } | PrimaryKeyAccess::Never)
        ) {
            return Ok(Some(usize::MAX));
        }
        if self.security_context.is_none() {
            let primary_key_columns = primary_key_columns_for_schema(schema);
            let mut prefix_len = 0usize;
            for column in &primary_key_columns {
                if self
                    .dynamic_equality_sql_value(selection, table, alias, Some(schema), column)?
                    .is_none()
                {
                    break;
                }
                prefix_len += 1;
            }
            if let Some(range_column) = primary_key_columns.get(prefix_len) {
                if prefix_len == 0 && primary_key_record_id_orders_like_values(schema) {
                    // A range over a key whose record ids sort like it is a
                    // record-id range (see
                    // `primary_key_range_record_ids_for_table_selection`).
                    let field = IndexField::MetadataPath(vec![range_column.clone()]);
                    if self
                        .dynamic_range_bounds(selection, table, alias, Some(schema), &field)?
                        .is_some()
                    {
                        return Ok(Some(1));
                    }
                }
                if !primary_key_requires_typed_identity(schema)
                    && readable_primary_key_index_for_schema(self.db_ref(), schema).is_some()
                {
                    let field = IndexField::MetadataPath(vec![range_column.clone()]);
                    if self
                        .dynamic_range_bounds(selection, table, alias, Some(schema), &field)?
                        .is_some()
                    {
                        return Ok(Some(prefix_len + 1));
                    }
                }
            }
        }
        Ok(match access {
            Some(PrimaryKeyAccess::Prefix {
                matched_columns, ..
            }) => {
                if self.security_context.is_some() {
                    None
                } else {
                    Some(matched_columns)
                }
            }
            _ => None,
        })
    }

    pub(crate) fn execute_locator_strategy(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        selection: &Expr,
        strategy: &LocatorStrategy,
    ) -> Result<Option<RecordLocators>> {
        // Plan first, probe later: every candidate's matched-column count is
        // known without touching an index. Only the candidates tied at the
        // maximum are executed (in the original order, fewest rowids wins the
        // tie), so a pk PREFIX that a longer secondary index beats no longer
        // collects its whole prefix — TPC-C's customer-by-last-name and
        // orders-by-customer lookups paid a 3,000-rowid pk scan per call for a
        // result the secondary index answered with a handful of rows.
        struct SecondaryCandidate<'a> {
            plan: &'a LocatorIndexPlan,
            prefix: Vec<IndexValue>,
            range: Option<(Option<IndexValue>, Option<IndexValue>, bool)>,
        }
        let decision_started = crate::plan_diagnostics::active().then(std::time::Instant::now);
        let mut pk_matched: Option<usize> = None;
        // Executed early only when the pre-check says the pk is exact (the
        // common point-lookup case): its result is then final.
        let mut pk_result: Option<(usize, RecordLocators)> = None;
        if let Some(schema) = schema {
            pk_matched =
                self.primary_key_locator_matched_columns(table, alias, schema, selection)?;
            if pk_matched == Some(usize::MAX) {
                match self.primary_key_record_locators_for_table_selection(
                    table, alias, schema, selection,
                )? {
                    Some((matched_columns, locators)) => {
                        if matched_columns == usize::MAX {
                            crate::plan_diagnostics::record_route_decision(
                                table,
                                crate::plan_diagnostics::PlanSignature {
                                    kind: "PrimaryKeyLocator",
                                    index: None,
                                    prefix_len: primary_key_columns_for_schema(schema).len(),
                                },
                                Vec::new(),
                                locators.len(),
                            );
                            return Ok(Some(locators));
                        }
                        // The pre-check disagreed with the full analysis:
                        // keep this result and compete it below.
                        pk_matched = Some(matched_columns);
                        pk_result = Some((matched_columns, locators));
                    }
                    None => pk_matched = None,
                }
            }
        }
        let mut candidates: Vec<(usize, SecondaryCandidate<'_>)> = Vec::new();
        'plans: for plan in &strategy.indexes {
            let mut prefix = Vec::with_capacity(plan.prefix_exprs.len());
            let mut prefix_complete = true;
            for (field_idx, expr) in plan.prefix_exprs.iter().enumerate() {
                if !self.expr_is_bound_without_table_row(expr)? {
                    continue 'plans;
                }
                if !self.index_probe_expr_is_exact(schema, plan.fields.get(field_idx), expr) {
                    continue 'plans;
                }
                let value = self.eval_dynamic_bound_expr(expr)?;
                // An unjoined input currently evaluates to NULL. It cannot
                // narrow this table to an index's NULL keys: defer the
                // equality to the joined row, just as primary-key planning
                // does. A genuinely bound NULL is handled by the earlier
                // NULL-equality shortcut.
                if matches!(value, SqlValue::Null) {
                    if self.scalar_null_index_probe_is_empty(expr) {
                        return Ok(Some(RecordLocators::Rowids(Vec::new())));
                    }
                    prefix_complete = false;
                    break;
                }
                if !case_mapped_probe_value_is_text(plan.fields.get(field_idx), &value) {
                    continue 'plans;
                }
                match index_value_from_sql(value) {
                    Ok(value) => {
                        let value = if let (Some(schema), Some(field)) =
                            (schema, plan.fields.get(field_idx))
                        {
                            typed_index_predicate_value(schema, field, value)?
                        } else {
                            value
                        };
                        prefix.push(value);
                    }
                    Err(_) => {
                        prefix_complete = false;
                        break;
                    }
                }
            }
            if !prefix_complete {
                continue;
            }
            if !plan.range_bounds.is_empty() {
                let mut lower = None;
                let mut upper = None;
                let mut has_null_bound = false;
                let range_field = plan.fields.get(prefix.len());
                for (op, expr) in &plan.range_bounds {
                    if !self.expr_is_bound_without_table_row(expr)? {
                        continue 'plans;
                    }
                    if !self.index_probe_expr_is_exact(schema, range_field, expr) {
                        continue 'plans;
                    }
                    let value = index_value_from_sql(self.eval_dynamic_bound_expr(expr)?)?;
                    let value = if let (Some(schema), Some(field)) = (schema, range_field) {
                        typed_index_predicate_value(schema, field, value)?
                    } else {
                        value
                    };
                    if let (Some(schema), Some(field)) = (schema, range_field) {
                        if !index_range_probe_is_compatible(schema, field, &value) {
                            continue 'plans;
                        }
                    }
                    update_dynamic_range_bound(
                        op.clone(),
                        sql_value_from_index_value(&value),
                        &mut lower,
                        &mut upper,
                        &mut has_null_bound,
                    )?;
                }
                let matched_columns = prefix.len() + 1;
                candidates.push((
                    matched_columns,
                    SecondaryCandidate {
                        plan,
                        prefix,
                        range: Some((lower, upper, has_null_bound)),
                    },
                ));
                continue;
            }
            if !prefix.is_empty() {
                candidates.push((
                    prefix.len(),
                    SecondaryCandidate {
                        plan,
                        prefix,
                        range: None,
                    },
                ));
            }
        }
        // Opt-in research diagnostics (inert unless an embedding caller
        // installed a scope): trace the rule-based choice, or force one legal
        // alternative. Forcing a full scan declines to locate, so the caller
        // scans and re-applies the whole WHERE, exactly as when no index
        // matches.
        let diagnostics = crate::plan_diagnostics::active();
        let signature_of = |matched: usize, candidate: &SecondaryCandidate<'_>| {
            crate::plan_diagnostics::PlanSignature {
                kind: if candidate.range.is_some() {
                    "IndexRange"
                } else {
                    "IndexLookup"
                },
                index: Some(candidate.plan.name.clone()),
                prefix_len: matched,
            }
        };
        let traced_signatures = diagnostics.then(|| {
            let mut signatures = candidates
                .iter()
                .map(|(matched, candidate)| signature_of(*matched, candidate))
                .collect::<Vec<_>>();
            if let Some(pk) = pk_matched {
                signatures.push(crate::plan_diagnostics::PlanSignature {
                    kind: "PrimaryKeyLocator",
                    index: None,
                    prefix_len: pk,
                });
            }
            signatures.push(crate::plan_diagnostics::PlanSignature::full_scan());
            signatures
        });
        let mut forced_applied = false;
        if let Some(signatures) = &traced_signatures {
            if let Some(forced) = crate::plan_diagnostics::forced_signature()
                .filter(|forced| signatures.contains(forced))
            {
                if forced.kind == "FullScan" {
                    crate::plan_diagnostics::record_locator_decision(
                        table,
                        signatures.clone(),
                        &forced,
                        true,
                        None,
                    );
                    return Ok(None);
                }
                if let Some(position) = candidates
                    .iter()
                    .position(|(matched, candidate)| signature_of(*matched, candidate) == forced)
                {
                    forced_applied = true;
                    let (matched, candidate) = candidates.swap_remove(position);
                    // Re-enter the selection below with only the forced
                    // candidate and no primary-key competitor.
                    candidates = vec![(matched, candidate)];
                    pk_matched = None;
                    pk_result = None;
                }
            }
        }
        // Internal, default-off statistics-guided hybrid (see
        // `locator_hybrid_ratio`): the rule discards candidates with fewer
        // matched columns WITHOUT probing them; with ANALYZE statistics, one
        // of those is NOMINATED when its estimated rows are `ratio` times
        // smaller than the best tied winner's. Estimates only nominate: the
        // nominee is probed alongside the tied winners and the smallest exact
        // row-id count wins. Composite estimates ignore the bound values, so
        // they cannot tell an unselective long prefix from a selective one;
        // the exact probes can.
        let mut hybrid_override = false;
        let mut nominated: Option<usize> = None;
        if !forced_applied {
            if let (Some(ratio), Some(stats)) = (
                locator_hybrid_ratio(),
                self.db_ref().table_statistics(table),
            ) {
                let estimate = |candidate: &SecondaryCandidate<'_>| -> Option<usize> {
                    match &candidate.range {
                        None => estimate_index_lookup_rows(
                            &candidate.plan.definition,
                            &candidate.prefix,
                            Some(stats),
                        ),
                        Some((lower, upper, _)) if candidate.prefix.is_empty() => {
                            estimate_index_range_rows(
                                candidate.plan.fields.first()?,
                                lower.as_ref(),
                                upper.as_ref(),
                                Some(stats),
                            )
                        }
                        Some(_) => None,
                    }
                };
                let top = candidates.iter().map(|(matched, _)| *matched).max();
                if let Some(top) = top.filter(|top| pk_matched.is_none_or(|pk| pk < *top)) {
                    let tied_best = candidates
                        .iter()
                        .filter(|(matched, _)| *matched == top)
                        .filter_map(|(_, candidate)| estimate(candidate))
                        .min();
                    let shorter_best = candidates
                        .iter()
                        .enumerate()
                        .filter(|(_, (matched, _))| *matched < top)
                        .filter_map(|(position, (_, candidate))| {
                            estimate(candidate).map(|rows| (rows, position))
                        })
                        .min();
                    if let (Some(tied), Some((rows, position))) = (tied_best, shorter_best) {
                        if (rows as f64) * ratio <= tied as f64 {
                            nominated = Some(position);
                        }
                    }
                }
            }
        }
        let max_matched = candidates
            .iter()
            .map(|(matched, _)| *matched)
            .chain(pk_matched)
            .max();
        let Some(max_matched) = max_matched else {
            if let Some(signatures) = traced_signatures {
                crate::plan_diagnostics::record_locator_decision(
                    table,
                    signatures,
                    &crate::plan_diagnostics::PlanSignature::full_scan(),
                    false,
                    None,
                );
            }
            return Ok(None);
        };
        let forced_index = traced_signatures.is_some()
            && candidates.len() == 1
            && crate::plan_diagnostics::forced_signature()
                .is_some_and(|forced| signature_of(candidates[0].0, &candidates[0].1) == forced);
        let mut best_signature: Option<crate::plan_diagnostics::PlanSignature> = None;
        let mut total_probe_micros = 0u64;
        let mut best_probe_micros = 0u64;
        let mut best: Option<(usize, RecordLocators)> = None;
        if let (Some(schema), Some(pk)) = (schema, pk_matched) {
            if pk >= max_matched {
                match pk_result.take() {
                    Some(result) => best = Some(result),
                    None => {
                        if let Some((matched_columns, locators)) = self
                            .primary_key_record_locators_for_table_selection(
                                table, alias, schema, selection,
                            )?
                        {
                            if matched_columns == usize::MAX {
                                crate::plan_diagnostics::record_route_decision(
                                    table,
                                    crate::plan_diagnostics::PlanSignature {
                                        kind: "PrimaryKeyLocator",
                                        index: None,
                                        prefix_len: primary_key_columns_for_schema(schema).len(),
                                    },
                                    Vec::new(),
                                    locators.len(),
                                );
                                return Ok(Some(locators));
                            }
                            best = Some((matched_columns, locators));
                        }
                    }
                }
                if best.is_some() {
                    best_signature = Some(crate::plan_diagnostics::PlanSignature {
                        kind: "PrimaryKeyLocator",
                        index: None,
                        prefix_len: pk,
                    });
                }
            }
        }
        for (position, (matched_columns, candidate)) in candidates.into_iter().enumerate() {
            let is_nominee = nominated == Some(position);
            if matched_columns < max_matched && !is_nominee {
                continue;
            }
            let candidate_signature = traced_signatures
                .as_ref()
                .map(|_| signature_of(matched_columns, &candidate));
            let probe_started = decision_started.map(|_| std::time::Instant::now());
            let rowids = match candidate.range {
                Some((lower, upper, has_null_bound)) => {
                    if has_null_bound {
                        Vec::new()
                    } else {
                        let mut filters = Vec::with_capacity(candidate.plan.filters.len());
                        for (idx, expr) in &candidate.plan.filters {
                            if !self.expr_is_bound_without_table_row(expr)? {
                                continue;
                            }
                            if !self.index_probe_expr_is_exact(
                                schema,
                                candidate.plan.fields.get(*idx),
                                expr,
                            ) {
                                continue;
                            }
                            let value = self.eval_dynamic_bound_expr(expr)?;
                            if matches!(value, SqlValue::Null) {
                                continue;
                            }
                            if let Ok(mut value) = index_value_from_sql(value) {
                                if let (Some(schema), Some(field)) =
                                    (schema, candidate.plan.fields.get(*idx))
                                {
                                    value = typed_index_predicate_value(schema, field, value)?;
                                }
                                filters.push((*idx, value));
                            }
                        }
                        self.range_index_rowids_for_snapshot(
                            &candidate.plan.name,
                            candidate.prefix.as_slice(),
                            lower.as_ref(),
                            upper.as_ref(),
                            filters.as_slice(),
                        )?
                    }
                }
                None => self
                    .lookup_index_rowids_cached(&candidate.plan.name, candidate.prefix.as_slice())?
                    .to_vec(),
            };
            let replace = best.as_ref().is_none_or(|(best_prefix_len, best_loc)| {
                if nominated.is_some() {
                    rowids.len() < best_loc.len()
                } else {
                    matched_columns > *best_prefix_len
                        || (matched_columns == *best_prefix_len && rowids.len() < best_loc.len())
                }
            });
            let probe_micros = probe_started
                .map(|started| started.elapsed().as_micros() as u64)
                .unwrap_or(0);
            total_probe_micros += probe_micros;
            if replace {
                best = Some((matched_columns, RecordLocators::Rowids(rowids)));
                best_signature = candidate_signature;
                best_probe_micros = probe_micros;
                hybrid_override = is_nominee;
            }
        }
        if let Some(signatures) = traced_signatures {
            let chosen =
                best_signature.unwrap_or_else(crate::plan_diagnostics::PlanSignature::full_scan);
            crate::plan_diagnostics::record_locator_decision(
                table,
                signatures,
                &chosen,
                forced_index,
                best.as_ref().map(|(_, locators)| locators.len()),
            );
            crate::plan_diagnostics::annotate_last_decision(|decision| {
                decision.decision_micros =
                    decision_started.map(|started| started.elapsed().as_micros() as u64);
                decision.wasted_probe_micros =
                    Some(total_probe_micros.saturating_sub(best_probe_micros));
                decision.hybrid_nominated = nominated.is_some();
                decision.hybrid_override = hybrid_override;
            });
        }
        Ok(best.map(|(_, locators)| locators))
    }

    /// Locate-only twin of [`Self::dynamic_equality_value`].
    pub(crate) fn dynamic_equality_field_expr<'sel>(
        &self,
        selection: &'sel Expr,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        field: &IndexField,
    ) -> Result<Option<&'sel Expr>> {
        for term in and_terms(selection) {
            let Expr::BinaryOp {
                left,
                op: BinaryOperator::Eq,
                right,
            } = term
            else {
                continue;
            };
            if self.expr_matches_table_index_field(left, table, alias, schema, field)? {
                if self.expr_references_table(right, table, alias, schema)? {
                    continue;
                }
                return Ok(Some(right));
            }
            if self.expr_matches_table_index_field(right, table, alias, schema, field)? {
                if self.expr_references_table(left, table, alias, schema)? {
                    continue;
                }
                return Ok(Some(left));
            }
        }
        Ok(None)
    }

    /// Locate-only twin of [`Self::dynamic_range_bounds`]: the (normalized
    /// operator, value expression) pairs binding `field`. Left/right operand
    /// order is normalized here so execution applies operators verbatim.
    pub(crate) fn dynamic_range_bound_exprs(
        &self,
        selection: &Expr,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        field: &IndexField,
    ) -> Result<Vec<(BinaryOperator, Expr)>> {
        let mut bounds = Vec::new();
        for term in and_terms(selection) {
            // `x BETWEEN low AND high` is exactly `x >= low AND x <= high`
            // (NOT BETWEEN is not a range). The caller re-applies the whole
            // WHERE, so the probe only needs to be a superset.
            if let Expr::Between {
                expr,
                negated: false,
                low,
                high,
            } = term
            {
                if self.expr_matches_table_index_field(expr, table, alias, schema, field)?
                    && !self.expr_references_table(low, table, alias, schema)?
                    && !self.expr_references_table(high, table, alias, schema)?
                {
                    bounds.push((BinaryOperator::GtEq, (**low).clone()));
                    bounds.push((BinaryOperator::LtEq, (**high).clone()));
                }
                continue;
            }
            let Expr::BinaryOp { left, op, right } = term else {
                continue;
            };
            if !matches!(
                op,
                BinaryOperator::Gt
                    | BinaryOperator::GtEq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
            ) {
                continue;
            }
            if self.expr_matches_table_index_field(left, table, alias, schema, field)? {
                if self.expr_references_table(right, table, alias, schema)? {
                    continue;
                }
                bounds.push((op.clone(), (**right).clone()));
                continue;
            }
            if self.expr_matches_table_index_field(right, table, alias, schema, field)? {
                if self.expr_references_table(left, table, alias, schema)? {
                    continue;
                }
                bounds.push((reverse_comparison(op), (**left).clone()));
            }
        }
        Ok(bounds)
    }

    /// Deterministic contradiction proof for the row-set executor's WHERE
    /// (see `predicate_contradiction`): a proven-unsatisfiable conjunction is
    /// answered with no rows, exactly like a literal `FALSE` conjunct.
    fn selection_contradiction_proven(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        selection: &Expr,
    ) -> bool {
        let Some(schema) = schema else {
            return false;
        };
        if crate::plan_diagnostics::contradiction_detection_disabled()
            || !self.selection_is_contradictory(alias, schema, selection)
        {
            return false;
        }
        if crate::plan_diagnostics::active() {
            crate::plan_diagnostics::record_locator_contradiction(table);
        }
        true
    }

    fn citext_index_record_ids(
        &self,
        table: &str,
        schema: &TableSchema,
        selection: &Expr,
    ) -> Result<Option<Vec<String>>> {
        let Some((index, key)) = crate::citext::index_probe(self.db_ref(), schema, selection)?
        else {
            return Ok(None);
        };
        let ids = self.lookup_index_cached(&index, &[key])?;
        let ids = self.record_ids_with_pending_candidates(table, ids);
        crate::plan_diagnostics::record_route_decision(
            table,
            crate::plan_diagnostics::PlanSignature {
                kind: "IndexLookup",
                index: Some(index),
                prefix_len: 1,
            },
            Vec::new(),
            ids.len(),
        );
        Ok(Some(ids.to_vec()))
    }

    pub(crate) fn indexed_record_locators_for_table_selection(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        selection: Option<&Expr>,
    ) -> Result<Option<RecordLocators>> {
        if schema.is_some_and(|schema| schema.has_descendant_tables()) {
            return Ok(None);
        }
        let Some(selection) = selection else {
            return Ok(None);
        };
        if let Some(schema) = schema {
            if let Some(ids) = self.citext_index_record_ids(table, schema, selection)? {
                return Ok(Some(RecordLocators::Pks(ids)));
            }
        }
        if self.selection_contradiction_proven(table, alias, schema, selection) {
            return Ok(Some(RecordLocators::Rowids(Vec::new())));
        }
        if let Some(schema) = schema.filter(|_| {
            !self
                .tx
                .is_some_and(|tx| tx.isolation() != bicdb_core::TransactionIsolation::ReadCommitted)
        }) {
            if let Some((index_name, candidate)) =
                self.trigram_index_candidate(table, alias, schema, selection)?
            {
                if self.tx.is_none_or(|tx| !tx.has_pending_writes(table)) {
                    let pks: Vec<String> = self
                        .array_candidate_ids(&index_name, &candidate)?
                        .into_iter()
                        .collect();
                    crate::plan_diagnostics::record_route_decision(
                        table,
                        crate::plan_diagnostics::PlanSignature {
                            kind: "TrigramIndexScan",
                            index: Some(index_name),
                            prefix_len: 0,
                        },
                        Vec::new(),
                        pks.len(),
                    );
                    return Ok(Some(RecordLocators::Pks(pks)));
                }
            }
        }
        #[cfg(test)]
        SQL_INDEXED_SELECTION_PLAN_CALLS.with(|calls| *calls.borrow_mut() += 1);
        if locator_plans_enabled() {
            return self.locator_strategy_for_table_selection(table, alias, schema, selection);
        }
        if self.selection_has_null_equality_for_table(table, alias, schema, selection)? {
            return Ok(Some(RecordLocators::Rowids(Vec::new())));
        }
        let mut best: Option<(usize, RecordLocators)> = None;
        if let Some(schema) = schema {
            if let Some((matched_columns, locators)) = self
                .primary_key_record_locators_for_table_selection(table, alias, schema, selection)?
            {
                if matched_columns == usize::MAX {
                    crate::plan_diagnostics::record_route_decision(
                        table,
                        crate::plan_diagnostics::PlanSignature {
                            kind: "PrimaryKeyLocator",
                            index: None,
                            prefix_len: primary_key_columns_for_schema(schema).len(),
                        },
                        Vec::new(),
                        locators.len(),
                    );
                    return Ok(Some(locators));
                }
                best = Some((matched_columns, locators));
            }
        }
        for index in sql_index_definitions_for_collection(self.db_ref(), table) {
            if index.kind != IndexKind::BTree || is_unusable_typed_primary_key_index(schema, &index)
            {
                continue;
            }
            sql_profile_index_catalog_entry_considered();
            let mut prefix = Vec::new();
            for field in &index.fields {
                let Some(value) =
                    self.dynamic_equality_value(selection, table, alias, schema, field)?
                else {
                    break;
                };
                prefix.push(value);
            }
            if let Some(field) = index.fields.get(prefix.len()).filter(|_| {
                schema.is_none_or(|schema| index_supports_ordering(schema, &index.name))
            }) {
                if let Some((lower, upper, has_null_bound)) =
                    self.dynamic_range_bounds(selection, table, alias, schema, field)?
                {
                    let matched_columns = prefix.len() + 1;
                    let rowids = if has_null_bound {
                        Vec::new()
                    } else {
                        let filters = self.dynamic_equality_filters_for_index_fields(
                            selection,
                            table,
                            alias,
                            schema,
                            &index.fields,
                            prefix.len() + 1,
                        )?;
                        self.range_index_rowids_for_snapshot(
                            &index.name,
                            prefix.as_slice(),
                            lower.as_ref(),
                            upper.as_ref(),
                            filters.as_slice(),
                        )?
                    };
                    let replace = best.as_ref().is_none_or(|(best_prefix_len, best_loc)| {
                        matched_columns > *best_prefix_len
                            || (matched_columns == *best_prefix_len
                                && rowids.len() < best_loc.len())
                    });
                    if replace {
                        best = Some((matched_columns, RecordLocators::Rowids(rowids)));
                    }
                    continue;
                }
            }
            if !prefix.is_empty() {
                let rowids = self
                    .lookup_index_rowids_cached(&index.name, prefix.as_slice())?
                    .to_vec();
                let replace = best.as_ref().is_none_or(|(best_prefix_len, best_loc)| {
                    prefix.len() > *best_prefix_len
                        || (prefix.len() == *best_prefix_len && rowids.len() < best_loc.len())
                });
                if replace {
                    best = Some((prefix.len(), RecordLocators::Rowids(rowids)));
                }
            }
        }
        let Some((_, locators)) = best else {
            return Ok(None);
        };
        Ok(Some(locators))
    }

    /// RowId-native twin of [`Self::records_for_ids_with_schema`]: fetch by physical
    /// locator under one collection read lock and apply row-level security.
    pub(crate) fn records_for_rowids_with_schema(
        &self,
        collection: &str,
        rowids: &[RowId],
        schema: Option<&TableSchema>,
    ) -> Result<Vec<Arc<Record>>> {
        #[cfg(test)]
        SQL_RECORDS_FOR_IDS_CALLS.with(|calls| *calls.borrow_mut() += 1);
        self.check_cancellation()?;
        let fetched = match (self.security_context.as_ref(), self.tx) {
            (Some(ctx), Some(tx)) => tx
                .get_records_by_rowids_with_context(ctx, collection, rowids)
                .map_err(SqlError::from)?,
            (None, Some(tx)) => tx
                .get_records_by_rowids(collection, rowids)
                .map_err(SqlError::from)?,
            (_, None) => self
                .db_ref()
                .get_records_by_rowids(collection, rowids)
                .map_err(SqlError::from)?,
        };
        self.filter_fetched_records(collection, fetched, schema)
    }

    /// Primary-key twin of [`Self::records_for_rowids_with_schema`].
    pub(crate) fn records_for_pks_with_schema(
        &self,
        collection: &str,
        pks: &[String],
        schema: Option<&TableSchema>,
    ) -> Result<Vec<Arc<Record>>> {
        #[cfg(test)]
        SQL_RECORDS_FOR_IDS_CALLS.with(|calls| *calls.borrow_mut() += 1);
        self.check_cancellation()?;
        let fetched = match (self.security_context.as_ref(), self.tx) {
            (Some(ctx), Some(tx)) => tx
                .get_records_by_pks_with_context(ctx, collection, pks)
                .map_err(SqlError::from)?,
            (None, Some(tx)) => tx
                .get_records_by_pks(collection, pks)
                .map_err(SqlError::from)?,
            (_, None) => self
                .db_ref()
                .get_records_by_pks(collection, pks)
                .map_err(SqlError::from)?,
        };
        self.filter_fetched_records(collection, fetched, schema)
    }

    pub(crate) fn filter_fetched_records(
        &self,
        collection: &str,
        fetched: Vec<Option<Arc<Record>>>,
        schema: Option<&TableSchema>,
    ) -> Result<Vec<Arc<Record>>> {
        let mut records = Vec::with_capacity(fetched.len());
        for record in fetched.into_iter().flatten() {
            if rls_allows_record_with_schema(
                self,
                collection,
                PolicyAction::Select,
                &record,
                schema,
            )? {
                records.push(record);
            }
        }
        Ok(records)
    }

    pub(crate) fn indexed_record_ids_for_table_selection(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        selection: Option<&Expr>,
    ) -> Result<Option<Vec<String>>> {
        if schema.is_some_and(|schema| schema.has_descendant_tables()) {
            return Ok(None);
        }
        let Some(selection) = selection else {
            return Ok(None);
        };
        if let Some(schema) = schema {
            if let Some(ids) = self.citext_index_record_ids(table, schema, selection)? {
                return Ok(Some(ids));
            }
        }
        #[cfg(test)]
        SQL_INDEXED_SELECTION_PLAN_CALLS.with(|calls| *calls.borrow_mut() += 1);
        if self.selection_contradiction_proven(table, alias, schema, selection)
            || self.selection_has_null_equality_for_table(table, alias, schema, selection)?
        {
            return Ok(Some(Vec::new()));
        }
        if let Some(ids) = self.composite_text_in_record_ids(table, alias, schema, selection)? {
            return Ok(Some(ids));
        }
        // The record-id path serves statements with pending writes on the
        // table (every routine SELECT after an UPDATE of the same table) and
        // every UPDATE/DELETE: it re-derived the index analysis per
        // execution. The memoized strategy the locator path already uses
        // fixes the B-tree candidates once per statement.
        let strategy = if locator_plans_enabled() {
            Some(self.locator_strategy_cached(table, alias, schema, selection)?)
        } else {
            None
        };
        if strategy
            .as_ref()
            .is_none_or(|strategy| strategy.has_non_btree_indexes)
        {
            if let Some(ids) = self.array_index_record_ids(table, alias, schema, selection)? {
                return Ok(Some(ids));
            }
            if let Some(ids) = self.jsonb_index_record_ids(table, alias, schema, selection)? {
                return Ok(Some(ids));
            }
            if let Some(ids) = self.full_text_index_record_ids(table, alias, schema, selection)? {
                return Ok(Some(ids));
            }
        }
        let mut best: Option<(usize, Vec<String>)> = None;
        if let Some(schema) = schema {
            if let Some((matched_columns, ids)) =
                self.primary_key_record_ids_for_table_selection(table, alias, schema, selection)?
            {
                if matched_columns == usize::MAX {
                    crate::plan_diagnostics::record_route_decision(
                        table,
                        crate::plan_diagnostics::PlanSignature {
                            kind: "PrimaryKeyLocator",
                            index: None,
                            prefix_len: primary_key_columns_for_schema(schema).len(),
                        },
                        Vec::new(),
                        ids.len(),
                    );
                    return Ok(Some(ids));
                }
                best = Some((matched_columns, ids));
            }
        }
        if let Some(strategy) = strategy {
            return self.record_ids_from_index_plans(table, schema, &strategy, best);
        }
        for index in sql_index_definitions_for_collection(self.db_ref(), table) {
            if index.kind != IndexKind::BTree || is_unusable_typed_primary_key_index(schema, &index)
            {
                continue;
            }
            sql_profile_index_catalog_entry_considered();
            let mut prefix = Vec::new();
            for field in &index.fields {
                let Some(value) =
                    self.dynamic_equality_value(selection, table, alias, schema, field)?
                else {
                    break;
                };
                prefix.push(value);
            }
            if let Some(field) = index.fields.get(prefix.len()).filter(|_| {
                schema.is_none_or(|schema| index_supports_ordering(schema, &index.name))
            }) {
                if let Some((lower, upper, has_null_bound)) =
                    self.dynamic_range_bounds(selection, table, alias, schema, field)?
                {
                    let matched_columns = prefix.len() + 1;
                    let ids = if has_null_bound {
                        Vec::new()
                    } else {
                        let filters = self.dynamic_equality_filters_for_index_fields(
                            selection,
                            table,
                            alias,
                            schema,
                            &index.fields,
                            prefix.len() + 1,
                        )?;
                        let ids = self.range_index_pks_for_snapshot(
                            &index.name,
                            prefix.as_slice(),
                            lower.as_ref(),
                            upper.as_ref(),
                            filters.as_slice(),
                        )?;
                        self.record_ids_with_pending_index_range_candidates(
                            table,
                            &index,
                            prefix.as_slice(),
                            lower.as_ref(),
                            upper.as_ref(),
                            filters.as_slice(),
                            Rc::from(ids),
                        )?
                        .to_vec()
                    };
                    let replace = best.as_ref().is_none_or(|(best_prefix_len, best_ids)| {
                        matched_columns > *best_prefix_len
                            || (matched_columns == *best_prefix_len && ids.len() < best_ids.len())
                    });
                    if replace {
                        best = Some((matched_columns, ids));
                    }
                    continue;
                }
            }
            if !prefix.is_empty() {
                let ids = self
                    .record_ids_with_pending_index_lookup_candidates(
                        table,
                        &index,
                        prefix.as_slice(),
                        self.lookup_index_cached(&index.name, prefix.as_slice())?,
                    )?
                    .to_vec();
                let replace = best.as_ref().is_none_or(|(best_prefix_len, best_ids)| {
                    prefix.len() > *best_prefix_len
                        || (prefix.len() == *best_prefix_len && ids.len() < best_ids.len())
                });
                if replace {
                    best = Some((prefix.len(), ids));
                }
            }
        }
        let Some((_, ids)) = best else {
            return Ok(None);
        };
        Ok(Some(ids))
    }

    /// The B-tree half of `indexed_record_ids_for_table_selection` over a
    /// memoized strategy: the same candidates, values, probes (with this
    /// transaction's pending writes merged) and tie-break as the derived
    /// walk, evaluating the strategy's expressions instead of re-walking the
    /// WHERE clause per index field.
    fn record_ids_from_index_plans(
        &self,
        table: &str,
        schema: Option<&TableSchema>,
        strategy: &LocatorStrategy,
        mut best: Option<(usize, Vec<String>)>,
    ) -> Result<Option<Vec<String>>> {
        // Opt-in research diagnostics: value-free trace of this chooser.
        let diagnostics = crate::plan_diagnostics::active();
        let mut traced: Vec<crate::plan_diagnostics::PlanSignature> = Vec::new();
        let mut best_signature =
            best.as_ref()
                .map(|(matched, _)| crate::plan_diagnostics::PlanSignature {
                    kind: "PrimaryKeyLocator",
                    index: None,
                    prefix_len: *matched,
                });
        if let Some(signature) = &best_signature {
            traced.push(signature.clone());
        }
        'plans: for plan in &strategy.indexes {
            sql_profile_index_catalog_entry_considered();
            let mut prefix = Vec::with_capacity(plan.prefix_exprs.len());
            for (field_idx, expr) in plan.prefix_exprs.iter().enumerate() {
                if !self.expr_is_bound_without_table_row(expr)? {
                    continue 'plans;
                }
                if !self.index_probe_expr_is_exact(schema, plan.fields.get(field_idx), expr) {
                    continue 'plans;
                }
                let value = self.eval_dynamic_bound_expr(expr)?;
                if matches!(value, SqlValue::Null) {
                    if self.scalar_null_index_probe_is_empty(expr) {
                        return Ok(Some(Vec::new()));
                    }
                    continue 'plans;
                }
                if !case_mapped_probe_value_is_text(plan.fields.get(field_idx), &value) {
                    continue 'plans;
                }
                let value = index_value_from_sql(value)?;
                let value = match (schema, plan.fields.get(field_idx)) {
                    (Some(schema), Some(field)) => {
                        typed_index_predicate_value(schema, field, value)?
                    }
                    _ => value,
                };
                prefix.push(value);
            }
            if !plan.range_bounds.is_empty() {
                let mut lower = None;
                let mut upper = None;
                let mut has_null_bound = false;
                let range_field = plan.fields.get(prefix.len());
                for (op, expr) in &plan.range_bounds {
                    if !self.expr_is_bound_without_table_row(expr)? {
                        continue 'plans;
                    }
                    if !self.index_probe_expr_is_exact(schema, range_field, expr) {
                        continue 'plans;
                    }
                    let value = index_value_from_sql(self.eval_dynamic_bound_expr(expr)?)?;
                    let value = match (schema, range_field) {
                        (Some(schema), Some(field)) => {
                            typed_index_predicate_value(schema, field, value)?
                        }
                        _ => value,
                    };
                    if let (Some(schema), Some(field)) = (schema, range_field) {
                        if !index_range_probe_is_compatible(schema, field, &value) {
                            continue 'plans;
                        }
                    }
                    update_dynamic_range_bound(
                        op.clone(),
                        sql_value_from_index_value(&value),
                        &mut lower,
                        &mut upper,
                        &mut has_null_bound,
                    )?;
                }
                let matched_columns = prefix.len() + 1;
                let ids = if has_null_bound {
                    Vec::new()
                } else {
                    let mut filters = Vec::with_capacity(plan.filters.len());
                    for (idx, expr) in &plan.filters {
                        if !self.expr_is_bound_without_table_row(expr)? {
                            continue;
                        }
                        if !self.index_probe_expr_is_exact(schema, plan.fields.get(*idx), expr) {
                            continue;
                        }
                        let value = self.eval_dynamic_bound_expr(expr)?;
                        if matches!(value, SqlValue::Null) {
                            continue;
                        }
                        let value = index_value_from_sql(value)?;
                        let value = match (schema, plan.fields.get(*idx)) {
                            (Some(schema), Some(field)) => {
                                typed_index_predicate_value(schema, field, value)?
                            }
                            _ => value,
                        };
                        filters.push((*idx, value));
                    }
                    let ids = self.range_index_pks_for_snapshot(
                        &plan.name,
                        prefix.as_slice(),
                        lower.as_ref(),
                        upper.as_ref(),
                        filters.as_slice(),
                    )?;
                    self.record_ids_with_pending_index_range_candidates(
                        table,
                        &plan.definition,
                        prefix.as_slice(),
                        lower.as_ref(),
                        upper.as_ref(),
                        filters.as_slice(),
                        Rc::from(ids),
                    )?
                    .to_vec()
                };
                let signature = diagnostics.then(|| crate::plan_diagnostics::PlanSignature {
                    kind: "IndexRange",
                    index: Some(plan.name.clone()),
                    prefix_len: matched_columns,
                });
                let replace = best.as_ref().is_none_or(|(best_prefix_len, best_ids)| {
                    matched_columns > *best_prefix_len
                        || (matched_columns == *best_prefix_len && ids.len() < best_ids.len())
                });
                if let Some(signature) = signature {
                    traced.push(signature.clone());
                    if replace {
                        best_signature = Some(signature);
                    }
                }
                if replace {
                    best = Some((matched_columns, ids));
                }
                continue;
            }
            if !prefix.is_empty() {
                let ids = self
                    .record_ids_with_pending_index_lookup_candidates(
                        table,
                        &plan.definition,
                        prefix.as_slice(),
                        self.lookup_index_cached(&plan.name, prefix.as_slice())?,
                    )?
                    .to_vec();
                let signature = diagnostics.then(|| crate::plan_diagnostics::PlanSignature {
                    kind: "IndexLookup",
                    index: Some(plan.name.clone()),
                    prefix_len: prefix.len(),
                });
                let replace = best.as_ref().is_none_or(|(best_prefix_len, best_ids)| {
                    prefix.len() > *best_prefix_len
                        || (prefix.len() == *best_prefix_len && ids.len() < best_ids.len())
                });
                if let Some(signature) = signature {
                    traced.push(signature.clone());
                    if replace {
                        best_signature = Some(signature);
                    }
                }
                if replace {
                    best = Some((prefix.len(), ids));
                }
            }
        }
        if diagnostics {
            traced.push(crate::plan_diagnostics::PlanSignature::full_scan());
            let chosen =
                best_signature.unwrap_or_else(crate::plan_diagnostics::PlanSignature::full_scan);
            crate::plan_diagnostics::record_decision_for(
                "pending-writes",
                table,
                traced,
                &chosen,
                best.as_ref().map(|(_, ids)| ids.len()),
            );
        }
        Ok(best.map(|(_, ids)| ids))
    }

    /// Literal/parameter IN on the final column of a complete text key.
    /// This stays deliberately narrower than general IN expression evaluation:
    /// volatile functions, unbound values, historical snapshots and pending
    /// writes retain the existing executor and its visibility rules.
    fn composite_text_in_record_ids(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        selection: &Expr,
    ) -> Result<Option<Vec<String>>> {
        fn literal_probe(expr: &Expr) -> bool {
            match expr {
                Expr::Value(_) => true,
                Expr::TypedString(value) => {
                    matches!(value.data_type, sqlparser::ast::DataType::Text)
                }
                Expr::Nested(expr) => literal_probe(expr),
                Expr::Cast {
                    expr, data_type, ..
                } if matches!(data_type, sqlparser::ast::DataType::Text) => literal_probe(expr),
                _ => false,
            }
        }
        if crate::plan_diagnostics::forced_signature().is_some()
            || self.tx.is_some_and(|tx| {
                tx.isolation() != bicdb_core::TransactionIsolation::ReadCommitted
                    || tx.has_pending_writes(table)
            })
        {
            return Ok(None);
        }
        'indexes: for index in sql_index_definitions_for_collection(self.db_ref(), table) {
            if index.kind != IndexKind::BTree
                || index.fields.len() < 2
                || index.fields.iter().any(|field| {
                    !matches!(field, IndexField::MetadataPath(parts) if parts.len()==1)
                        || !index_field_pg_type(schema, field)
                            .is_some_and(|ty| ty.eq_ignore_ascii_case("text"))
                })
            {
                continue;
            }
            let last = index.fields.last().unwrap();
            let mut choices = None;
            for term in and_terms(selection) {
                if let Expr::InList {
                    expr,
                    list,
                    negated: false,
                } = term
                {
                    if list.len() <= 1024
                        && self.expr_matches_table_index_field(expr, table, alias, schema, last)?
                        && list.iter().all(literal_probe)
                    {
                        choices = Some(list);
                        break;
                    }
                }
            }
            let Some(choices) = choices else { continue };
            let mut prefix = Vec::new();
            for field in &index.fields[..index.fields.len() - 1] {
                let Some(expr) =
                    self.dynamic_equality_field_expr(selection, table, alias, schema, field)?
                else {
                    continue 'indexes;
                };
                if !literal_probe(expr)
                    || !self.expr_is_bound_without_table_row(expr)?
                    || !self.index_probe_expr_is_exact(schema, Some(field), expr)
                {
                    continue 'indexes;
                }
                let value = self.eval_dynamic_bound_expr(expr)?;
                match value {
                    SqlValue::Null => return Ok(Some(Vec::new())),
                    SqlValue::String(_) => {}
                    _ => continue 'indexes,
                }
                let value = index_value_from_sql(value)?;
                prefix.push(if let Some(schema) = schema {
                    typed_index_predicate_value(schema, field, value)?
                } else {
                    value
                });
            }
            let mut probes = Vec::new();
            for expr in choices {
                if !self.expr_is_bound_without_table_row(expr)?
                    || !self.index_probe_expr_is_exact(schema, Some(last), expr)
                {
                    continue 'indexes;
                }
                let value = self.eval_dynamic_bound_expr(expr)?;
                match value {
                    SqlValue::Null => continue,
                    SqlValue::String(_) => {}
                    _ => continue 'indexes,
                }
                let value = index_value_from_sql(value)?;
                probes.push(if let Some(schema) = schema {
                    typed_index_predicate_value(schema, last, value)?
                } else {
                    value
                });
            }
            let mut ids = BTreeSet::new();
            for (position, value) in probes.into_iter().enumerate() {
                if position % 64 == 0 {
                    self.check_cancellation()?;
                }
                prefix.push(value);
                ids.extend(self.db_ref().lookup_index(&index.name, &prefix)?);
                prefix.pop();
            }
            if crate::plan_diagnostics::active() {
                let signature = crate::plan_diagnostics::PlanSignature {
                    kind: "IndexLookup",
                    index: Some(index.name.clone()),
                    prefix_len: index.fields.len(),
                };
                crate::plan_diagnostics::record_decision_for(
                    "composite-text-in",
                    table,
                    vec![signature.clone()],
                    &signature,
                    Some(ids.len()),
                );
            }
            return Ok(Some(ids.into_iter().collect()));
        }
        Ok(None)
    }

    pub(crate) fn full_text_index_record_ids(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        selection: &Expr,
    ) -> Result<Option<Vec<String>>> {
        if self.tx.is_some_and(|tx| tx.has_pending_writes(table)) {
            return Ok(None);
        }
        let Some((index_name, candidate)) =
            self.full_text_index_candidate(table, alias, schema, selection)?
        else {
            return Ok(None);
        };
        let ids = self.full_text_candidate_ids(&index_name, &candidate)?;
        sql_profile_index_lookup();
        Ok(Some(ids.into_iter().collect()))
    }

    pub(crate) fn array_index_record_ids(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        selection: &Expr,
    ) -> Result<Option<Vec<String>>> {
        if self.tx.is_some_and(|tx| tx.has_pending_writes(table)) {
            return Ok(None);
        }
        let Some((index_name, candidate)) =
            self.array_index_candidate(table, alias, schema, selection)?
        else {
            return Ok(None);
        };
        let ids = self.array_candidate_ids(&index_name, &candidate)?;
        sql_profile_index_lookup();
        Ok(Some(ids.into_iter().collect()))
    }

    pub(crate) fn jsonb_index_record_ids(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        selection: &Expr,
    ) -> Result<Option<Vec<String>>> {
        if self.tx.is_some_and(|tx| tx.has_pending_writes(table)) {
            return Ok(None);
        }
        let Some((index_name, candidate)) =
            self.jsonb_index_candidate(table, alias, schema, selection)?
        else {
            return Ok(None);
        };
        let ids = self.jsonb_candidate_ids(&index_name, &candidate)?;
        sql_profile_index_lookup();
        Ok(Some(ids.into_iter().collect()))
    }

    pub(crate) fn jsonb_index_candidate(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        selection: &Expr,
    ) -> Result<Option<(String, JsonbIndexCandidate)>> {
        let Some(schema) = schema else {
            return Ok(None);
        };
        let definitions = sql_index_definitions_for_collection(self.db_ref(), table);
        for term in and_terms(selection) {
            let Expr::BinaryOp { left, op, right } = term else {
                continue;
            };
            if !matches!(
                op,
                BinaryOperator::AtArrow
                    | BinaryOperator::AtQuestion
                    | BinaryOperator::AtAt
                    | BinaryOperator::Question
                    | BinaryOperator::QuestionAnd
                    | BinaryOperator::QuestionPipe
            ) || projected_expr_pg_type(left, Some(schema)).as_deref() != Some("jsonb")
                || !self.expr_references_table(left, table, alias, Some(schema))?
                || self.expr_references_table(right, table, alias, Some(schema))?
                || !self.expr_is_bound_without_table_row(right)?
            {
                continue;
            }
            let Some(index_schema) = schema.indexes.iter().find(|index| {
                !index.metadata_only
                    && index.access_method == "gin"
                    && full_text_index_expression_matches(&index.expression, left)
            }) else {
                continue;
            };
            if !definitions.iter().any(|definition| {
                definition.kind == IndexKind::Jsonb
                    && definition.name.eq_ignore_ascii_case(&index_schema.name)
            }) {
                continue;
            }
            let value = self.eval_dynamic_bound_expr(right)?;
            let candidate = match op {
                BinaryOperator::AtArrow => {
                    let terms = jsonb_index_terms(&value)?;
                    if terms.is_empty() {
                        continue;
                    }
                    JsonbIndexCandidate::All(terms)
                }
                BinaryOperator::Question => {
                    let SqlValue::String(key) = value else {
                        continue;
                    };
                    JsonbIndexCandidate::All(vec![jsonb_index_key_token(&key)])
                }
                BinaryOperator::QuestionAnd | BinaryOperator::QuestionPipe => {
                    let terms = json_text_array_path(&value)?
                        .into_iter()
                        .flatten()
                        .map(|key| jsonb_index_key_token(&key))
                        .collect::<Vec<_>>();
                    if terms.is_empty() {
                        if matches!(op, BinaryOperator::QuestionPipe) {
                            return Ok(Some((
                                index_schema.name.clone(),
                                JsonbIndexCandidate::Any(Vec::new()),
                            )));
                        }
                        continue;
                    }
                    if matches!(op, BinaryOperator::QuestionAnd) {
                        JsonbIndexCandidate::All(terms)
                    } else {
                        JsonbIndexCandidate::Any(terms)
                    }
                }
                BinaryOperator::AtQuestion | BinaryOperator::AtAt => {
                    let terms = jsonpath_index_terms(&value)?;
                    if terms.is_empty() {
                        continue;
                    }
                    JsonbIndexCandidate::All(terms)
                }
                _ => unreachable!(),
            };
            return Ok(Some((index_schema.name.clone(), candidate)));
        }
        Ok(None)
    }

    pub(crate) fn array_index_candidate(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        selection: &Expr,
    ) -> Result<Option<(String, JsonbIndexCandidate)>> {
        let Some(schema) = schema else {
            return Ok(None);
        };
        if let Some(candidate) = self.trigram_index_candidate(table, alias, schema, selection)? {
            return Ok(Some(candidate));
        }
        let definitions = sql_index_definitions_for_collection(self.db_ref(), table);
        for term in and_terms(selection) {
            let Expr::BinaryOp { left, op, right } = term else {
                continue;
            };
            if !matches!(op, BinaryOperator::AtArrow | BinaryOperator::PGOverlap)
                || !projected_expr_pg_type(left, Some(schema))
                    .is_some_and(|pg_type| pg_type.ends_with("[]"))
                || !self.expr_references_table(left, table, alias, Some(schema))?
                || self.expr_references_table(right, table, alias, Some(schema))?
                || !self.expr_is_bound_without_table_row(right)?
            {
                continue;
            }
            let Some(index_schema) = schema.indexes.iter().find(|index| {
                !index.metadata_only
                    && index.access_method == "gin"
                    && full_text_index_expression_matches(&index.expression, left)
            }) else {
                continue;
            };
            if !definitions.iter().any(|definition| {
                definition.kind == IndexKind::Array
                    && definition.name.eq_ignore_ascii_case(&index_schema.name)
            }) {
                continue;
            }
            let value = self.eval_dynamic_bound_expr(right)?;
            if matches!(value, SqlValue::Null) {
                return Ok(Some((
                    index_schema.name.clone(),
                    JsonbIndexCandidate::Any(Vec::new()),
                )));
            }
            let terms = array_index_terms(&value)?;
            if terms.is_empty() && matches!(op, BinaryOperator::AtArrow) {
                continue;
            }
            let candidate = if matches!(op, BinaryOperator::AtArrow) {
                JsonbIndexCandidate::All(terms)
            } else {
                JsonbIndexCandidate::Any(terms)
            };
            return Ok(Some((index_schema.name.clone(), candidate)));
        }
        Ok(None)
    }

    pub(crate) fn jsonb_candidate_ids(
        &self,
        index_name: &str,
        candidate: &JsonbIndexCandidate,
    ) -> Result<BTreeSet<String>> {
        let (terms, require_all) = match candidate {
            JsonbIndexCandidate::All(terms) => (terms, true),
            JsonbIndexCandidate::Any(terms) => (terms, false),
        };
        let mut result: Option<BTreeSet<String>> = None;
        for term in terms {
            let ids = self
                .db_ref()
                .lookup_jsonb_term(index_name, term)?
                .into_iter()
                .collect::<BTreeSet<_>>();
            result = Some(match result {
                None => ids,
                Some(result) if require_all => result.intersection(&ids).cloned().collect(),
                Some(result) => result.union(&ids).cloned().collect(),
            });
        }
        Ok(result.unwrap_or_default())
    }

    pub(crate) fn array_candidate_ids(
        &self,
        index_name: &str,
        candidate: &JsonbIndexCandidate,
    ) -> Result<BTreeSet<String>> {
        let (terms, require_all) = match candidate {
            JsonbIndexCandidate::All(terms) => (terms, true),
            JsonbIndexCandidate::Any(terms) => (terms, false),
        };
        let mut result: Option<BTreeSet<String>> = None;
        for term in terms {
            let ids = self
                .db_ref()
                .lookup_array_term(index_name, term)?
                .into_iter()
                .collect::<BTreeSet<_>>();
            result = Some(match result {
                None => ids,
                Some(result) if require_all => result.intersection(&ids).cloned().collect(),
                Some(result) => result.union(&ids).cloned().collect(),
            });
        }
        Ok(result.unwrap_or_default())
    }

    pub(crate) fn full_text_index_candidate(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        selection: &Expr,
    ) -> Result<Option<(String, FtsIndexCandidate)>> {
        let Some(schema) = schema else {
            return Ok(None);
        };
        let definitions = sql_index_definitions_for_collection(self.db_ref(), table);
        for term in and_terms(selection) {
            let Expr::BinaryOp {
                left,
                op: BinaryOperator::AtAt,
                right,
            } = term
            else {
                continue;
            };
            let (vector_expr, query_expr) = if projected_expr_pg_type(left, Some(schema)).as_deref()
                == Some("tsvector")
            {
                (left.as_ref(), right.as_ref())
            } else if projected_expr_pg_type(right, Some(schema)).as_deref() == Some("tsvector") {
                (right.as_ref(), left.as_ref())
            } else {
                continue;
            };
            if !self.expr_references_table(vector_expr, table, alias, Some(schema))?
                || self.expr_references_table(query_expr, table, alias, Some(schema))?
                || !self.expr_is_bound_without_table_row(query_expr)?
            {
                continue;
            }
            let Some(index_schema) = schema.indexes.iter().find(|index| {
                !index.metadata_only
                    && matches!(index.access_method.as_str(), "gin" | "gist")
                    && full_text_index_expression_matches(&index.expression, vector_expr)
            }) else {
                continue;
            };
            if !definitions.iter().any(|definition| {
                definition.kind == IndexKind::FullText
                    && definition.name.eq_ignore_ascii_case(&index_schema.name)
            }) {
                continue;
            }
            let query = tsquery_from_sql_value(&self.eval_dynamic_bound_expr(query_expr)?)?;
            let Some(candidate) = query.index_candidate() else {
                continue;
            };
            return Ok(Some((index_schema.name.clone(), candidate)));
        }
        Ok(None)
    }

    pub(crate) fn full_text_candidate_ids(
        &self,
        index_name: &str,
        candidate: &FtsIndexCandidate,
    ) -> Result<BTreeSet<String>> {
        let mut budget =
            bicdb_core::FtsQueryBudget::new(self.fts_limits, self.cancellation.child());
        self.full_text_candidate_ids_budgeted(index_name, candidate, &mut budget)
    }

    pub(crate) fn full_text_candidate_ids_budgeted(
        &self,
        index_name: &str,
        candidate: &FtsIndexCandidate,
        budget: &mut bicdb_core::FtsQueryBudget,
    ) -> Result<BTreeSet<String>> {
        match candidate {
            FtsIndexCandidate::Term { text, prefix } => {
                let postings = self
                    .db_ref()
                    .lookup_full_text_term_budgeted(index_name, text, *prefix, budget)
                    .map_err(SqlError::from)?;
                Ok(postings.into_iter().collect())
            }
            FtsIndexCandidate::And(left, right) => {
                let left = self.full_text_candidate_ids_budgeted(index_name, left, budget)?;
                let right = self.full_text_candidate_ids_budgeted(index_name, right, budget)?;
                Ok(left.intersection(&right).cloned().collect())
            }
            FtsIndexCandidate::Or(left, right) => {
                let left = self.full_text_candidate_ids_budgeted(index_name, left, budget)?;
                let right = self.full_text_candidate_ids_budgeted(index_name, right, budget)?;
                Ok(left.union(&right).cloned().collect())
            }
        }
    }

    pub(crate) fn selection_has_null_equality_for_table(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        selection: &Expr,
    ) -> Result<bool> {
        // The structural half — which AND terms compare a column of this
        // table with something that does not read its row — is fixed per
        // statement node (the schema generation is part of the key). Only the
        // binding check and the NULL test, which depend on the routine
        // variables and the outer row, run per call.
        let key = self.ir_plan_node_key(selection as *const Expr as usize);
        let candidates = match key.and_then(|key| null_equality_candidates_get(key, table, alias)) {
            Some(candidates) => candidates,
            None => {
                let candidates =
                    Rc::new(self.null_equality_candidates(table, alias, schema, selection)?);
                if let Some(key) = key {
                    null_equality_candidates_set(key, table, alias, Rc::clone(&candidates));
                }
                candidates
            }
        };
        for &(index, field_on_left) in candidates.iter() {
            let Some(Expr::BinaryOp { left, right, .. }) = nth_and_term(selection, index) else {
                continue;
            };
            let bound = if field_on_left { right } else { left };
            // This early shortcut must not execute a scalar query in addition
            // to the actual lookup. Its NULL result is handled by that lookup.
            if !lookup_expression_has_effects(bound)
                && self.expr_is_bound_without_table_row(bound)?
                && matches!(self.eval_dynamic_bound_expr(bound)?, SqlValue::Null)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// `(and-term index, column on the left)` for every equality term of
    /// `selection` that compares a column of `table` with an expression not
    /// referencing that table — the per-call NULL test's candidates.
    fn null_equality_candidates(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        selection: &Expr,
    ) -> Result<Vec<(usize, bool)>> {
        let mut candidates = Vec::new();
        for (index, term) in and_terms(selection).into_iter().enumerate() {
            let Expr::BinaryOp {
                left,
                op: BinaryOperator::Eq,
                right,
            } = term
            else {
                continue;
            };
            if normalize_table_field_expr(left, table, alias, schema).is_some()
                && !self.expr_references_table(right, table, alias, schema)?
            {
                candidates.push((index, true));
            }
            if normalize_table_field_expr(right, table, alias, schema).is_some()
                && !self.expr_references_table(left, table, alias, schema)?
            {
                candidates.push((index, false));
            }
        }
        Ok(candidates)
    }

    /// [`referenced_column_names`] memoized per IR-owned query node (it reads
    /// identifiers only, which literal rebinding never touches).
    pub(crate) fn referenced_column_names_cached(
        &self,
        select: &Select,
        query: &Query,
    ) -> Option<Rc<ReferencedColumns>> {
        let Some(key) = self.ir_plan_node_key(query as *const Query as usize) else {
            return referenced_column_names(select, query).map(Rc::new);
        };
        if let Some(cached) =
            REFERENCED_COLUMNS_NODES.with(|cache| cache.borrow().get(&key).cloned())
        {
            return cached;
        }
        let computed = referenced_column_names(select, query).map(Rc::new);
        REFERENCED_COLUMNS_NODES.with(|cache| {
            let mut cache = cache.borrow_mut();
            if cache.len() >= STATEMENT_NODE_MEMO_MAX {
                cache.clear();
            }
            cache.insert(key, computed.clone());
        });
        computed
    }

    /// An index probe must preserve the comparison's whole matching set,
    /// whether the operand is a literal, routine expression or outer column.
    pub(crate) fn index_probe_expr_is_exact(
        &self,
        schema: Option<&TableSchema>,
        field: Option<&IndexField>,
        expr: &Expr,
    ) -> bool {
        let Some(field) = field else {
            return true;
        };
        let columns = self
            .outer_row
            .as_ref()
            .map(|row| row.columns().iter().map(String::as_str))
            .into_iter()
            .flatten();
        let probe_type = row_columns_expr_pg_type(self.db_ref(), expr, columns);
        index_probe_type_is_exact(index_field_pg_type(schema, field), probe_type)
    }

    /// The locator already evaluated this independently bound key expression.
    /// A pure scalar query returning SQL NULL cannot match an equality key.
    /// Keep the deferred path for outer-row bindings: join inputs may still be
    /// placeholders. Do not execute the query again to establish this proof.
    fn scalar_null_index_probe_is_empty(&self, expr: &Expr) -> bool {
        self.outer_row.is_none()
            && matches!(
                unwrap_nested_expr(expr),
                Expr::Subquery(query)
                    if super::row_eval::subquery_is_memoizable(self.db_ref(), query)
            )
    }

    pub(crate) fn expr_is_bound_without_table_row(&self, expr: &Expr) -> Result<bool> {
        Ok(match expr {
            Expr::Subquery(query) => self.query_is_bound_without_table_row(query)?,
            Expr::Value(_) | Expr::TypedString(_) | Expr::Interval(_) => true,
            Expr::Identifier(ident) => {
                routine_var_from_ident(&self.routine_vars, ident).is_some()
                    || self.outer_row.as_ref().is_some_and(|row| {
                        row.value_from_parts(std::slice::from_ref(&ident.value))
                            .is_some()
                    })
            }
            Expr::CompoundIdentifier(idents) => {
                let parts = idents
                    .iter()
                    .map(|ident| ident.value.clone())
                    .collect::<Vec<_>>();
                routine_var_from_parts(&self.routine_vars, &parts)?.is_some()
                    || self
                        .outer_row
                        .as_ref()
                        .is_some_and(|row| row.value_from_parts(&parts).is_some())
            }
            Expr::Nested(expr)
            | Expr::Cast { expr, .. }
            | Expr::UnaryOp { expr, .. }
            | Expr::IsNull(expr)
            | Expr::IsNotNull(expr)
            | Expr::IsTrue(expr)
            | Expr::IsNotTrue(expr)
            | Expr::IsFalse(expr)
            | Expr::IsNotFalse(expr)
            | Expr::IsUnknown(expr)
            | Expr::IsNotUnknown(expr)
            | Expr::Collate { expr, .. } => self.expr_is_bound_without_table_row(expr)?,
            Expr::BinaryOp { left, right, .. }
            | Expr::AnyOp { left, right, .. }
            | Expr::AllOp { left, right, .. } => {
                self.expr_is_bound_without_table_row(left)?
                    && self.expr_is_bound_without_table_row(right)?
            }
            Expr::InList { expr, list, .. } => {
                self.expr_is_bound_without_table_row(expr)?
                    && list
                        .iter()
                        .all(|item| self.expr_is_bound_without_table_row(item).unwrap_or(false))
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                self.expr_is_bound_without_table_row(expr)?
                    && self.expr_is_bound_without_table_row(low)?
                    && self.expr_is_bound_without_table_row(high)?
            }
            Expr::Function(function) => function_args(function)
                .iter()
                .all(|arg| self.expr_is_bound_without_table_row(arg).unwrap_or(false)),
            Expr::Array(array) => array
                .elem
                .iter()
                .all(|item| self.expr_is_bound_without_table_row(item).unwrap_or(false)),
            Expr::Position { expr, r#in } => {
                self.expr_is_bound_without_table_row(expr)?
                    && self.expr_is_bound_without_table_row(r#in)?
            }
            Expr::Extract { expr, .. } => self.expr_is_bound_without_table_row(expr)?,
            Expr::Trim {
                expr,
                trim_what,
                trim_characters,
                ..
            } => {
                self.expr_is_bound_without_table_row(expr)?
                    && trim_what.as_ref().is_none_or(|expr| {
                        self.expr_is_bound_without_table_row(expr).unwrap_or(false)
                    })
                    && trim_characters.as_ref().is_none_or(|exprs| {
                        exprs
                            .iter()
                            .all(|expr| self.expr_is_bound_without_table_row(expr).unwrap_or(false))
                    })
            }
            Expr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                operand
                    .as_ref()
                    .is_none_or(|expr| self.expr_is_bound_without_table_row(expr).unwrap_or(false))
                    && conditions.iter().all(|condition| {
                        self.expr_is_bound_without_table_row(&condition.condition)
                            .unwrap_or(false)
                            && self
                                .expr_is_bound_without_table_row(&condition.result)
                                .unwrap_or(false)
                    })
                    && else_result.as_ref().is_none_or(|expr| {
                        self.expr_is_bound_without_table_row(expr).unwrap_or(false)
                    })
            }
            _ => false,
        })
    }

    /// A scalar query can supply a lookup key before the target row exists
    /// when every column resolves inside the query or to an available outer
    /// binding. More complex scopes retain their residual predicate instead.
    fn query_is_bound_without_table_row(&self, query: &Query) -> Result<bool> {
        use sqlparser::ast::{Visit, Visitor};
        use std::ops::ControlFlow;

        let SetExpr::Select(select) = query.body.as_ref() else {
            return Ok(false);
        };
        if query.with.is_some() {
            return Ok(false);
        }
        let mut local = Vec::new();
        for from in &select.from {
            for relation in
                std::iter::once(&from.relation).chain(from.joins.iter().map(|join| &join.relation))
            {
                let TableFactor::Table {
                    name,
                    alias,
                    args: None,
                    ..
                } = relation
                else {
                    return Ok(false);
                };
                if alias
                    .as_ref()
                    .is_some_and(|alias| !alias.columns.is_empty())
                {
                    return Ok(false);
                }
                let name = relation_name(name)?;
                if self.cte(&name).is_some() {
                    return Ok(false);
                }
                let table = resolve_session_relation_name_if_exists(self.db_ref(), &name);
                let Some(schema) = load_schema_shared(self.db_ref(), &table)? else {
                    return Ok(false);
                };
                let alias = alias
                    .as_ref()
                    .map(|alias| alias.name.value.clone())
                    .unwrap_or_else(|| name.rsplit('.').next().unwrap_or(&name).to_string());
                local.push((table, alias, schema));
            }
        }
        #[derive(Default)]
        struct References {
            queries: usize,
            columns: Vec<Expr>,
        }
        impl Visitor for References {
            type Break = ();
            fn pre_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
                self.queries += 1;
                // A nested scope needs its own name resolution proof.
                if self.queries > 1 {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                }
            }
            fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
                if matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
                    self.columns.push(expr.clone());
                }
                ControlFlow::Continue(())
            }
        }
        let mut references = References::default();
        if query.visit(&mut references).is_break() {
            return Ok(false);
        }
        for reference in &references.columns {
            if local.iter().any(|(table, alias, schema)| {
                normalize_table_field_expr(reference, table, alias, Some(schema)).is_some()
            }) {
                continue;
            }
            if let Expr::CompoundIdentifier(parts) = reference {
                if parts.len() >= 2
                    && local.iter().any(|(table, alias, _)| {
                        let qualifier = &parts[parts.len() - 2].value;
                        qualifier.eq_ignore_ascii_case(table)
                            || qualifier.eq_ignore_ascii_case(alias)
                    })
                {
                    // A local relation shadows an identically named outer one.
                    return Ok(false);
                }
            }
            if !self.expr_is_bound_without_table_row(reference)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Expand a bounded constant IN list through the ordinary exact-key
    /// planner. Typed identities, privileges and pending-row reads retain the
    /// same paths as individual equality lookups; the caller still filters
    /// every fetched row using the complete original predicate.
    fn primary_key_list_record_ids(
        &self,
        table: &str,
        alias: &str,
        schema: &TableSchema,
        selection: &Expr,
    ) -> Result<Option<Vec<String>>> {
        let primary = primary_key_columns_for_schema(schema);
        let [column] = primary.as_slice() else {
            return Ok(None);
        };
        for term in and_terms(selection) {
            let Expr::InList {
                expr,
                list,
                negated: false,
            } = unwrap_nested_expr(term)
            else {
                continue;
            };
            if list.is_empty()
                || list.len() > 256
                || !self.expr_matches_table_column(expr, table, alias, Some(schema), column)?
            {
                continue;
            }
            // A mixed or nonconstant list belongs to the ordinary evaluator.
            if list.iter().any(|value| eval_constant_expr(value).is_err()) {
                continue;
            }
            let mut ids = Vec::new();
            for value in list {
                if matches!(eval_constant_expr(value)?, SqlValue::Null) {
                    continue;
                }
                let equality = Expr::BinaryOp {
                    left: expr.clone(),
                    op: BinaryOperator::Eq,
                    right: Box::new(value.clone()),
                };
                let Some((_, found)) = self
                    .primary_key_record_ids_for_table_selection(table, alias, schema, &equality)?
                else {
                    return Ok(None);
                };
                ids.extend(found);
            }
            ids.sort_unstable();
            ids.dedup();
            return Ok(Some(ids));
        }
        Ok(None)
    }

    pub(crate) fn primary_key_record_ids_for_table_selection(
        &self,
        table: &str,
        alias: &str,
        schema: &TableSchema,
        selection: &Expr,
    ) -> Result<Option<(usize, Vec<String>)>> {
        if let Some(ids) = self.primary_key_list_record_ids(table, alias, schema, selection)? {
            return Ok(Some((usize::MAX, ids)));
        }
        let access = self.primary_key_access_for_selection(table, alias, schema, selection)?;
        if matches!(access, Some(PrimaryKeyAccess::Never)) {
            return Ok(Some((usize::MAX, Vec::new())));
        }
        if let Some(PrimaryKeyAccess::Exact { record_id, values }) = access.as_ref() {
            // A canonical label is definitive, so the id is the locator
            // exactly as for an untyped key: the visible-row fetch resolves
            // it (or finds nothing). Probing it first decoded the whole
            // record only to drop it, once per key lookup.
            if primary_key_requires_typed_identity(schema)
                && !primary_key_label_is_canonical(schema)
            {
                // Locator planning: probes id existence only; the rows those
                // ids resolve to are fetched through the policy-filtered
                // record paths.
                if self.primary_key_record_id_exists_unchecked(table, record_id)? {
                    return Ok(Some((usize::MAX, vec![record_id.clone()])));
                }
                return Ok(Some((
                    usize::MAX,
                    self.primary_key_prefix_record_ids(table, schema, values, record_id)?
                        .to_vec(),
                )));
            }
            return Ok(Some((usize::MAX, vec![record_id.clone()])));
        }
        if let Some(candidate) =
            self.primary_key_range_record_ids_for_table_selection(table, alias, schema, selection)?
        {
            return Ok(Some(candidate));
        }
        let Some(access) = access else {
            return Ok(None);
        };
        match access {
            PrimaryKeyAccess::Never => Ok(Some((usize::MAX, Vec::new()))),
            PrimaryKeyAccess::Exact { record_id, .. } => Ok(Some((usize::MAX, vec![record_id]))),
            PrimaryKeyAccess::Prefix {
                prefix,
                prefix_values,
                matched_columns,
            } => {
                if self.security_context.is_some() {
                    return Ok(None);
                }
                Ok(Some((
                    matched_columns,
                    self.primary_key_prefix_record_ids(table, schema, &prefix_values, &prefix)?
                        .to_vec(),
                )))
            }
        }
    }

    /// Fast-path twin of [`Self::primary_key_record_ids_for_table_selection`]:
    /// the PREFIX case (partial pk equality, e.g. `WHERE w_id=? AND d_id=?`)
    /// resolves through the pk index in RowId space with no String pk
    /// materialization and no pending-candidate merge — callers guarantee
    /// `rowid_fast_path_eligible` (no security context, no buffered writes for
    /// the table). Exact matches and pk ranges keep the String forms.
    pub(crate) fn primary_key_record_locators_for_table_selection(
        &self,
        table: &str,
        alias: &str,
        schema: &TableSchema,
        selection: &Expr,
    ) -> Result<Option<(usize, RecordLocators)>> {
        if let Some(ids) = self.primary_key_list_record_ids(table, alias, schema, selection)? {
            return Ok(Some((usize::MAX, RecordLocators::Pks(ids))));
        }
        let access = self.primary_key_access_for_selection(table, alias, schema, selection)?;
        if matches!(access, Some(PrimaryKeyAccess::Never)) {
            return Ok(Some((usize::MAX, RecordLocators::Pks(Vec::new()))));
        }
        if let Some(PrimaryKeyAccess::Exact { record_id, values }) = access.as_ref() {
            // Canonical labels: see `primary_key_record_ids_for_table_selection`.
            if primary_key_requires_typed_identity(schema)
                && !primary_key_label_is_canonical(schema)
            {
                // Locator planning: probes id existence only; the rows those
                // ids resolve to are fetched through the policy-filtered
                // record paths.
                if self.primary_key_record_id_exists_unchecked(table, record_id)? {
                    return Ok(Some((
                        usize::MAX,
                        RecordLocators::Pks(vec![record_id.clone()]),
                    )));
                }
                return Ok(Some((
                    usize::MAX,
                    RecordLocators::Pks(
                        self.primary_key_prefix_record_ids(table, schema, values, record_id)?
                            .to_vec(),
                    ),
                )));
            }
            return Ok(Some((
                usize::MAX,
                RecordLocators::Pks(vec![record_id.clone()]),
            )));
        }
        if let Some((matched_columns, ids)) =
            self.primary_key_range_record_ids_for_table_selection(table, alias, schema, selection)?
        {
            return Ok(Some((matched_columns, RecordLocators::Pks(ids))));
        }
        let Some(access) = access else {
            return Ok(None);
        };
        match access {
            PrimaryKeyAccess::Never => Ok(Some((usize::MAX, RecordLocators::Pks(Vec::new())))),
            PrimaryKeyAccess::Exact { record_id, .. } => {
                Ok(Some((usize::MAX, RecordLocators::Pks(vec![record_id]))))
            }
            PrimaryKeyAccess::Prefix {
                prefix,
                prefix_values,
                matched_columns,
            } => {
                if self.security_context.is_some() {
                    return Ok(None);
                }
                if !primary_key_requires_typed_identity(schema) {
                    if let Some(index) =
                        readable_primary_key_index_for_schema(self.db_ref(), schema)
                    {
                        let index_prefix = prefix_values
                            .iter()
                            .cloned()
                            .map(index_value_from_sql)
                            .collect::<Result<Vec<_>>>()?;
                        if !index_prefix.is_empty() {
                            let rowids = self
                                .lookup_index_rowids_cached(&index.name, index_prefix.as_slice())?;
                            return Ok(Some((
                                matched_columns,
                                RecordLocators::Rowids(rowids.to_vec()),
                            )));
                        }
                    }
                }
                Ok(Some((
                    matched_columns,
                    RecordLocators::Pks(
                        self.primary_key_prefix_record_ids(table, schema, &prefix_values, &prefix)?
                            .to_vec(),
                    ),
                )))
            }
        }
    }

    pub(crate) fn exact_primary_key_selection_covers_predicate(
        &self,
        table: &str,
        alias: &str,
        schema: &TableSchema,
        selection: &Expr,
    ) -> Result<bool> {
        let primary_key_columns = primary_key_columns_for_schema(schema);
        if primary_key_columns.is_empty() {
            return Ok(false);
        }
        let mut matched_columns = BTreeSet::new();
        for term in and_terms(selection) {
            let Expr::BinaryOp {
                left,
                op: BinaryOperator::Eq,
                right,
            } = term
            else {
                return Ok(false);
            };
            let matched = if let Some(idx) =
                self.primary_key_expr_index(left, table, alias, Some(schema), &primary_key_columns)?
            {
                // Coverage requires the same binding and type-exactness proof
                // used by primary_key_access_for_selection. A mixed timestamp
                // comparison may bind only the preceding numeric key prefix;
                // those candidates must still evaluate this equality.
                let field = IndexField::MetadataPath(vec![primary_key_columns[idx].clone()]);
                if self.expr_references_table(right, table, alias, Some(schema))?
                    || !self.expr_is_bound_without_table_row(right)?
                    || !self.index_probe_expr_is_exact(Some(schema), Some(&field), right)
                    || expr_contains_volatile_function(right)
                {
                    return Ok(false);
                }
                Some(idx)
            } else if let Some(idx) = self.primary_key_expr_index(
                right,
                table,
                alias,
                Some(schema),
                &primary_key_columns,
            )? {
                let field = IndexField::MetadataPath(vec![primary_key_columns[idx].clone()]);
                if self.expr_references_table(left, table, alias, Some(schema))?
                    || !self.expr_is_bound_without_table_row(left)?
                    || !self.index_probe_expr_is_exact(Some(schema), Some(&field), left)
                    || expr_contains_volatile_function(left)
                {
                    return Ok(false);
                }
                Some(idx)
            } else {
                None
            };
            let Some(idx) = matched else {
                return Ok(false);
            };
            // The lookup binds one value per column. Additional equalities
            // still need checking, even when they name that same key column.
            if !matched_columns.insert(idx) {
                return Ok(false);
            }
        }
        Ok(matched_columns.len() == primary_key_columns.len())
    }

    pub(crate) fn primary_key_range_record_ids_for_table_selection(
        &self,
        table: &str,
        alias: &str,
        schema: &TableSchema,
        selection: &Expr,
    ) -> Result<Option<(usize, Vec<String>)>> {
        if self.security_context.is_some() {
            return Ok(None);
        }
        let primary_key_columns = primary_key_columns_for_schema(schema);
        if primary_key_columns.is_empty() {
            return Ok(None);
        }
        let mut bound_values = Vec::with_capacity(primary_key_columns.len());
        for column in &primary_key_columns {
            bound_values.push(self.dynamic_equality_sql_value(
                selection,
                table,
                alias,
                Some(schema),
                column,
            )?);
        }
        if bound_values
            .iter()
            .flatten()
            .any(|value| matches!(value, SqlValue::Null))
        {
            return Ok(Some((usize::MAX, Vec::new())));
        }
        let prefix_values = bound_values
            .into_iter()
            .take_while(Option::is_some)
            .map(Option::unwrap)
            .collect::<Vec<_>>();
        let range_idx = prefix_values.len();
        let Some(range_column) = primary_key_columns.get(range_idx) else {
            return Ok(None);
        };
        let field = IndexField::MetadataPath(vec![range_column.clone()]);
        if !primary_key_index_is_unreadable(schema) {
            if let Some(index) = readable_primary_key_index_for_schema(self.db_ref(), schema) {
                let Some((lower, upper, has_null_bound)) =
                    self.dynamic_range_bounds(selection, table, alias, Some(schema), &field)?
                else {
                    return Ok(None);
                };
                if has_null_bound {
                    return Ok(Some((range_idx + 1, Vec::new())));
                }
                let prefix = prefix_values
                    .iter()
                    .cloned()
                    .map(index_value_from_sql)
                    .collect::<Result<Vec<_>>>()?;
                let primary_key_fields = primary_key_index_fields_for_columns(&primary_key_columns);
                let filters = self.dynamic_equality_filters_for_index_fields(
                    selection,
                    table,
                    alias,
                    Some(schema),
                    &primary_key_fields,
                    range_idx + 1,
                )?;
                let ids = self.range_index_pks_for_snapshot(
                    &index.name,
                    prefix.as_slice(),
                    lower.as_ref(),
                    upper.as_ref(),
                    filters.as_slice(),
                )?;
                let ids = self
                    .record_ids_with_pending_index_range_candidates(
                        table,
                        &index,
                        prefix.as_slice(),
                        lower.as_ref(),
                        upper.as_ref(),
                        filters.as_slice(),
                        Rc::from(ids),
                    )?
                    .to_vec();
                if sql_trace_flags().plan {
                    eprintln!(
                        "bicdb_trace_plan primary_key_range source=btree table={} index={} matched_columns={} ids={}",
                        table,
                        index.name,
                        range_idx + 1,
                        ids.len()
                    );
                }
                return Ok(Some((range_idx + 1, ids)));
            }
        }
        if range_idx == 0 && primary_key_record_id_orders_like_values(schema) {
            // The key lives only in the record id (its `_pkey` index is
            // unreadable), but the ids are order-preserving labels: the
            // range bounds, put through the same typed label as the ids, are
            // an id range read from one seek. The fallback below enumerates
            // every id and fetches every row — on a reopened server-paged
            // table that walks the whole heap for a 20-row range. Bounds are
            // inclusive and ids may be stale keys; callers resolve each row
            // and re-apply the predicate, as for any index range.
            let Some((lower, upper, has_null_bound)) =
                self.dynamic_range_bounds(selection, table, alias, Some(schema), &field)?
            else {
                return Ok(None);
            };
            if has_null_bound {
                return Ok(Some((1, Vec::new())));
            }
            fn label_bound(bound: &Option<IndexValue>) -> Option<std::ops::Bound<&str>> {
                match bound {
                    None => Some(std::ops::Bound::Unbounded),
                    Some(IndexValue::String(label)) => {
                        Some(std::ops::Bound::Included(label.as_str()))
                    }
                    Some(_) => None,
                }
            }
            if let (Some(lower), Some(upper)) = (label_bound(&lower), label_bound(&upper)) {
                let (ids, _) =
                    self.record_key_candidates_in_range(table, lower, upper, false, usize::MAX)?;
                if sql_trace_flags().plan {
                    eprintln!(
                        "bicdb_trace_plan primary_key_range source=record_id_range table={} ids={}",
                        table,
                        ids.len()
                    );
                }
                return Ok(Some((1, ids)));
            }
            // Not a typed label: the bound cannot be compared with the ids.
            return Ok(None);
        }
        let Some((lower, upper, has_null_bound)) =
            self.dynamic_sql_range_bounds(selection, table, alias, Some(schema), &field)?
        else {
            return Ok(None);
        };
        if has_null_bound {
            return Ok(Some((range_idx + 1, Vec::new())));
        }
        let id_prefix = if prefix_values.is_empty() {
            String::new()
        } else {
            composite_record_id_prefix_from_values(schema, &primary_key_columns, &prefix_values)?
        };
        let ids = self.primary_key_prefix_record_ids(table, schema, &prefix_values, &id_prefix)?;
        let mut matched_ids = Vec::new();
        for id in ids.iter() {
            let Some(values) =
                self.primary_key_values_for_record_id(table, schema, &primary_key_columns, id)?
            else {
                return Ok(None);
            };
            if !primary_key_values_match_prefix(
                schema,
                &primary_key_columns,
                &values,
                &prefix_values,
            )? {
                continue;
            }
            let value = values.get(range_idx).cloned().unwrap_or(SqlValue::Null);
            if primary_key_value_outside_range(
                schema
                    .column(&primary_key_columns[range_idx])
                    .ok_or_else(|| SqlError::Unsupported("missing primary key column".into()))?,
                &value,
                lower.as_ref(),
                upper.as_ref(),
            )? {
                continue;
            }
            matched_ids.push(id.clone());
        }
        if sql_trace_flags().plan {
            eprintln!(
                "bicdb_trace_plan primary_key_range source=record_ids table={} matched_columns={} ids={}",
                table,
                range_idx + 1,
                matched_ids.len()
            );
        }
        Ok(Some((range_idx + 1, matched_ids)))
    }

    pub(crate) fn dynamic_equality_value(
        &self,
        selection: &Expr,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        field: &IndexField,
    ) -> Result<Option<IndexValue>> {
        for term in and_terms(selection) {
            let Expr::BinaryOp {
                left,
                op: BinaryOperator::Eq,
                right,
            } = term
            else {
                continue;
            };
            if self.expr_matches_table_index_field(left, table, alias, schema, field)? {
                if self.expr_references_table(right, table, alias, schema)?
                    || !self.expr_is_bound_without_table_row(right)?
                    || !self.index_probe_expr_is_exact(schema, Some(field), right)
                {
                    continue;
                }
                let value = self.eval_dynamic_bound_expr(right)?;
                if matches!(value, SqlValue::Null)
                    || !case_mapped_probe_value_is_text(Some(field), &value)
                {
                    continue;
                }
                let value = index_value_from_sql(value)?;
                let value = if let Some(schema) = schema {
                    typed_index_predicate_value(schema, field, value)?
                } else {
                    value
                };
                return Ok(Some(value));
            }
            if self.expr_matches_table_index_field(right, table, alias, schema, field)? {
                if self.expr_references_table(left, table, alias, schema)?
                    || !self.expr_is_bound_without_table_row(left)?
                    || !self.index_probe_expr_is_exact(schema, Some(field), left)
                {
                    continue;
                }
                let value = self.eval_dynamic_bound_expr(left)?;
                if matches!(value, SqlValue::Null)
                    || !case_mapped_probe_value_is_text(Some(field), &value)
                {
                    continue;
                }
                let value = index_value_from_sql(value)?;
                let value = if let Some(schema) = schema {
                    typed_index_predicate_value(schema, field, value)?
                } else {
                    value
                };
                return Ok(Some(value));
            }
        }
        Ok(schema.and_then(|schema| {
            super::records_plan::folded_text_equality_prefix(
                self, schema, selection, table, alias, field,
            )
        }))
    }

    pub(crate) fn dynamic_range_bounds(
        &self,
        selection: &Expr,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        field: &IndexField,
    ) -> Result<Option<(Option<IndexValue>, Option<IndexValue>, bool)>> {
        let mut lower = None;
        let mut upper = None;
        let mut matched = false;
        let mut has_null_bound = false;
        // One source of range terms (comparisons and BETWEEN, operands
        // normalized so the column is on the left) for both the located and
        // the evaluated planners.
        for (op, expr) in self.dynamic_range_bound_exprs(selection, table, alias, schema, field)? {
            if !self.expr_is_bound_without_table_row(&expr)?
                || !self.index_probe_expr_is_exact(schema, Some(field), &expr)
            {
                continue;
            }
            let value = self.eval_dynamic_bound_expr(&expr)?;
            let value = if let Some(schema) = schema {
                let value =
                    typed_index_predicate_value(schema, field, index_value_from_sql(value)?)?;
                if !index_range_probe_is_compatible(schema, field, &value) {
                    return Ok(None);
                }
                sql_value_from_index_value(&value)
            } else {
                value
            };
            update_dynamic_range_bound(op, value, &mut lower, &mut upper, &mut has_null_bound)?;
            matched = true;
        }
        Ok(matched.then_some((lower, upper, has_null_bound)))
    }

    pub(crate) fn dynamic_equality_filters_for_index_fields(
        &self,
        selection: &Expr,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        fields: &[IndexField],
        start_idx: usize,
    ) -> Result<Vec<(usize, IndexValue)>> {
        let mut filters = Vec::new();
        for (idx, field) in fields.iter().enumerate().skip(start_idx) {
            let Some(value) =
                self.dynamic_equality_value(selection, table, alias, schema, field)?
            else {
                continue;
            };
            filters.push((idx, value));
        }
        Ok(filters)
    }

    pub(crate) fn dynamic_sql_range_bounds(
        &self,
        selection: &Expr,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        field: &IndexField,
    ) -> Result<Option<(Option<SqlValue>, Option<SqlValue>, bool)>> {
        let mut lower = None;
        let mut upper = None;
        let mut matched = false;
        let mut has_null_bound = false;
        for term in and_terms(selection) {
            let Expr::BinaryOp { left, op, right } = term else {
                continue;
            };
            if !matches!(
                op,
                BinaryOperator::Gt
                    | BinaryOperator::GtEq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
            ) {
                continue;
            }
            if self.expr_matches_table_index_field(left, table, alias, schema, field)? {
                if self.expr_references_table(right, table, alias, schema)?
                    || !self.expr_is_bound_without_table_row(right)?
                    || !self.index_probe_expr_is_exact(schema, Some(field), right)
                {
                    continue;
                }
                let value = self.eval_dynamic_bound_expr(right)?;
                if let Some(schema) = schema {
                    if !index_range_probe_is_compatible(
                        schema,
                        field,
                        &index_value_from_sql(value.clone())?,
                    ) {
                        return Ok(None);
                    }
                }
                update_dynamic_sql_range_bound(
                    op.clone(),
                    value,
                    &mut lower,
                    &mut upper,
                    &mut has_null_bound,
                );
                matched = true;
                continue;
            }
            if self.expr_matches_table_index_field(right, table, alias, schema, field)? {
                if self.expr_references_table(left, table, alias, schema)?
                    || !self.expr_is_bound_without_table_row(left)?
                    || !self.index_probe_expr_is_exact(schema, Some(field), left)
                {
                    continue;
                }
                let value = self.eval_dynamic_bound_expr(left)?;
                if let Some(schema) = schema {
                    if !index_range_probe_is_compatible(
                        schema,
                        field,
                        &index_value_from_sql(value.clone())?,
                    ) {
                        return Ok(None);
                    }
                }
                update_dynamic_sql_range_bound(
                    reverse_comparison(op),
                    value,
                    &mut lower,
                    &mut upper,
                    &mut has_null_bound,
                );
                matched = true;
            }
        }
        Ok(matched.then_some((lower, upper, has_null_bound)))
    }

    pub(crate) fn dynamic_equality_sql_value(
        &self,
        selection: &Expr,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        column: &str,
    ) -> Result<Option<SqlValue>> {
        match self.dynamic_equality_value_expr(selection, table, alias, schema, column)? {
            // A column of another join input is not a constant until its row
            // is available. Evaluating it in an empty row can produce NULL;
            // the primary-key range path would then incorrectly prove that
            // the whole selection has no candidates.
            Some(expr) if self.expr_is_bound_without_table_row(expr)? => {
                let field = IndexField::MetadataPath(vec![column.to_string()]);
                if !self.index_probe_expr_is_exact(schema, Some(&field), expr) {
                    return Ok(None);
                }
                self.eval_dynamic_bound_expr(expr).map(Some)
            }
            Some(_) | None => Ok(None),
        }
    }

    /// Locate-only half of [`Self::dynamic_equality_sql_value`]: find the
    /// value expression bound to `column` by an equality term, without
    /// evaluating it. The location depends only on the statement structure,
    /// so per-statement plans cache it and re-evaluate only the expression.
    /// Structural half of [`Self::dynamic_equality_value_expr`]: the index
    /// of the first AND term that equates `column` with an expression not
    /// referencing the table, and whether the column sits on the left. A
    /// pure function of the statement structure and the schema, so
    /// per-statement plans memoize it and re-evaluate only the expression.
    pub(crate) fn dynamic_equality_term_plan(
        &self,
        selection: &Expr,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        column: &str,
    ) -> Result<Option<(usize, bool)>> {
        for (term_idx, term) in and_terms(selection).into_iter().enumerate() {
            let Expr::BinaryOp {
                left,
                op: BinaryOperator::Eq,
                right,
            } = term
            else {
                continue;
            };
            if self.expr_matches_table_column(left, table, alias, schema, column)? {
                if self.expr_references_table(right, table, alias, schema)? {
                    continue;
                }
                return Ok(Some((term_idx, true)));
            }
            if self.expr_matches_table_column(right, table, alias, schema, column)? {
                if self.expr_references_table(left, table, alias, schema)? {
                    continue;
                }
                return Ok(Some((term_idx, false)));
            }
        }
        Ok(None)
    }

    pub(crate) fn dynamic_equality_value_expr<'sel>(
        &self,
        selection: &'sel Expr,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        column: &str,
    ) -> Result<Option<&'sel Expr>> {
        for term in and_terms(selection) {
            let Expr::BinaryOp {
                left,
                op: BinaryOperator::Eq,
                right,
            } = term
            else {
                continue;
            };
            if self.expr_matches_table_column(left, table, alias, schema, column)? {
                if self.expr_references_table(right, table, alias, schema)? {
                    continue;
                }
                return Ok(Some(right));
            }
            if self.expr_matches_table_column(right, table, alias, schema, column)? {
                if self.expr_references_table(left, table, alias, schema)? {
                    continue;
                }
                return Ok(Some(left));
            }
        }
        Ok(None)
    }

    pub(crate) fn expr_matches_table_index_field(
        &self,
        expr: &Expr,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        field: &IndexField,
    ) -> Result<bool> {
        let Some(normalized) = normalize_table_lookup_field_expr(expr, table, alias, schema) else {
            return Ok(false);
        };
        match schema {
            Some(schema) => index_field_from_expr_for_schema(schema, &normalized),
            None => index_field_from_expr(&normalized),
        }
        .map(|candidate| match schema {
            // Declared column names are canonical here; preserve quoted case
            // distinctions through compound and expression index keys too.
            Some(_) => candidate == *field,
            None => index_field_matches(&candidate, field),
        })
    }

    pub(crate) fn expr_matches_table_column(
        &self,
        expr: &Expr,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        column: &str,
    ) -> Result<bool> {
        let Some(normalized) = normalize_table_lookup_field_expr(expr, table, alias, schema) else {
            return Ok(false);
        };
        Ok(match normalized {
            // The normalized identifier already folds unquoted names. Quoted
            // case-distinct columns must not borrow another column's index proof.
            Expr::Identifier(ident) => ident.value == column,
            _ => false,
        })
    }

    pub(crate) fn expr_references_table(
        &self,
        expr: &Expr,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
    ) -> Result<bool> {
        if normalize_table_field_expr(expr, table, alias, schema).is_some() {
            return Ok(true);
        }
        Ok(match expr {
            Expr::Nested(expr)
            | Expr::Cast { expr, .. }
            | Expr::IsNull(expr)
            | Expr::IsNotNull(expr)
            | Expr::IsTrue(expr)
            | Expr::IsNotTrue(expr)
            | Expr::IsFalse(expr)
            | Expr::IsNotFalse(expr)
            | Expr::IsUnknown(expr)
            | Expr::IsNotUnknown(expr) => self.expr_references_table(expr, table, alias, schema)?,
            Expr::BinaryOp { left, right, .. } => {
                self.expr_references_table(left, table, alias, schema)?
                    || self.expr_references_table(right, table, alias, schema)?
            }
            Expr::UnaryOp { expr, .. } => self.expr_references_table(expr, table, alias, schema)?,
            Expr::InList { expr, list, .. } => {
                if self.expr_references_table(expr, table, alias, schema)? {
                    return Ok(true);
                }
                for item in list {
                    if self.expr_references_table(item, table, alias, schema)? {
                        return Ok(true);
                    }
                }
                false
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                self.expr_references_table(expr, table, alias, schema)?
                    || self.expr_references_table(low, table, alias, schema)?
                    || self.expr_references_table(high, table, alias, schema)?
            }
            Expr::Function(function) => {
                for arg in function_args(function) {
                    if self.expr_references_table(&arg, table, alias, schema)? {
                        return Ok(true);
                    }
                }
                false
            }
            Expr::Array(array) => {
                for arg in &array.elem {
                    if self.expr_references_table(arg, table, alias, schema)? {
                        return Ok(true);
                    }
                }
                false
            }
            _ => false,
        })
    }

    pub(crate) fn eval_dynamic_bound_expr(&self, expr: &Expr) -> Result<SqlValue> {
        if let Some(outer_row) = &self.outer_row {
            let (_scope, context) = self.bound_row_context(outer_row.columns());
            return self.eval_slot_row_value(outer_row.values_for(expr), &context, expr);
        }
        self.eval_row_value(&SqlRow::default(), expr)
    }

    pub(crate) fn json_set_function_row_set(&self, call: &JsonSetReturningCall) -> Result<RowSet> {
        if !call.function.accepts_argument_count(call.args.len()) {
            return Err(json_set_function_argument_count_error(
                call.function,
                call.args.len(),
            ));
        }
        if matches!(
            call.function,
            JsonSetReturningFunction::JsonbPathQuery | JsonSetReturningFunction::JsonbPathQueryTz
        ) {
            let arguments = call
                .args
                .iter()
                .map(|argument| self.eval_dynamic_bound_expr(argument))
                .collect::<Result<Vec<_>>>()?;
            let values = eval_jsonpath_query_values(call.function.name(), &arguments)?;
            return self.json_set_function_row_set_from_values(
                call,
                values.into_iter().map(|value| vec![value]).collect(),
            );
        }
        let base = (call.function.json_argument_index() == 1)
            .then(|| self.eval_dynamic_bound_expr(&call.args[0]))
            .transpose()?;
        let value =
            self.eval_dynamic_bound_expr(&call.args[call.function.json_argument_index()])?;
        let flag = call
            .args
            .get(2)
            .map(|expr| self.eval_dynamic_bound_expr(expr))
            .transpose()?;
        validate_json_populate_legacy_flag(call, flag.as_ref())?;
        self.json_set_function_row_set_from_value(call, base, value)
    }

    pub(crate) fn json_set_function_row_set_from_value(
        &self,
        call: &JsonSetReturningCall,
        base: Option<SqlValue>,
        value: SqlValue,
    ) -> Result<RowSet> {
        let value = coerce_unknown_json_literal(call, value)?;
        let values = if call.function.returns_record() {
            json_record_function_rows(call, base, value)?
        } else {
            json_set_function_rows(call.function, value)?
        };
        self.json_set_function_row_set_from_values(call, values)
    }

    pub(crate) fn json_set_function_row_set_from_values(
        &self,
        call: &JsonSetReturningCall,
        values: Vec<Vec<SqlValue>>,
    ) -> Result<RowSet> {
        let (alias_name, columns) = json_set_function_columns(call)?;
        let mut rows = Vec::with_capacity(values.len());
        for (idx, mut source) in values.into_iter().enumerate() {
            if idx % 1024 == 0 {
                self.check_cancellation()?;
            }
            if call.with_ordinality {
                source.push(SqlValue::Int(idx as i64 + 1));
            }
            rows.push(slot_row_from_values(&columns, &source));
        }
        sql_profile_sql_rows_materialized(&rows);
        Ok(RowSet {
            rows,
            columns: aliased_row_output_columns(&alias_name, &columns),
        })
    }

    pub(crate) fn generate_series_row_set(
        &self,
        table: &str,
        table_alias: Option<&TableAlias>,
        args: &TableFunctionArgs,
        with_ordinality: bool,
    ) -> Result<RowSet> {
        let alias_name = table_alias
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| table.rsplit('.').next().unwrap_or(table).to_string());
        let columns = generate_series_column_names(table_alias, &alias_name, with_ordinality)?;
        let materialize = |index: usize, value| {
            if with_ordinality {
                vec![value, SqlValue::Int(index as i64 + 1)]
            } else {
                vec![value]
            }
        };
        let expressions = table_function_expr_args(args)?;
        let values = expressions
            .iter()
            .map(|expr| self.eval_dynamic_bound_expr(expr))
            .collect::<Result<Vec<_>>>()?;
        let types = expressions
            .iter()
            .map(|expr| self.infer_env_expr_type(expr, &[]))
            .collect::<Vec<_>>();
        let check = |count| {
            if count % 1024 == 0 {
                self.check_cancellation()?;
            }
            Ok(())
        };
        validate_zoned_generate_series_types(&types)?;
        let series =
            match GenerateSeriesKind::resolve(&types, values.first().unwrap_or(&SqlValue::Null)) {
                GenerateSeriesKind::Numeric => {
                    Some(generate_series_numeric_values(&values, check)?)
                }
                kind @ (GenerateSeriesKind::Timestamp | GenerateSeriesKind::Timestamptz)
                    if matches!(values.len(), 3 | 4) =>
                {
                    Some(generate_series_timestamp_values(kind, &values, check)?)
                }
                _ => None,
            };
        if let Some(series) = series {
            let rows = series
                .into_iter()
                .enumerate()
                .map(|(index, value)| materialize(index, value))
                .collect::<Vec<_>>();
            sql_profile_sql_rows_materialized(&rows);
            return Ok(RowSet {
                rows,
                columns: aliased_row_output_columns(&alias_name, &columns),
            });
        }
        let Some((start, _stop, step, row_count)) = generate_series_value_bounds(&values)? else {
            let output_columns = aliased_row_output_columns(&alias_name, &columns);
            return Ok(RowSet {
                rows: Vec::new(),
                columns: output_columns,
            });
        };
        let mut rows = Vec::new();
        rows.try_reserve(row_count).map_err(|_| {
            SqlError::Unsupported(format!(
                "generate_series result has {row_count} rows and cannot be materialized"
            ))
        })?;
        let mut value = start;
        for idx in 0..row_count {
            if idx % 1024 == 0 {
                self.check_cancellation()?;
            }
            rows.push(materialize(idx, SqlValue::Int(value)));
            if idx + 1 < row_count {
                value = value.checked_add(step).ok_or_else(|| {
                    SqlError::InvalidSql("generate_series integer overflow".to_string())
                })?;
            }
        }
        sql_profile_sql_rows_materialized(&rows);
        let output_columns = aliased_row_output_columns(&alias_name, &columns);
        Ok(RowSet {
            rows,
            columns: output_columns,
        })
    }

    pub(crate) fn generate_subscripts_row_set(
        &self,
        table: &str,
        table_alias: Option<&TableAlias>,
        args: &TableFunctionArgs,
        with_ordinality: bool,
    ) -> Result<RowSet> {
        let alias_name = table_alias
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| "generate_subscripts".to_string());
        let mut source_columns = vec!["generate_subscripts".to_string()];
        if with_ordinality {
            source_columns.push("ordinality".to_string());
        }
        let source_columns =
            table_function_source_columns_for_alias(table_alias, &alias_name, source_columns);
        let columns = table_alias_columns(
            table,
            &alias_name,
            table_alias
                .map(|alias| alias.columns.as_slice())
                .unwrap_or(&[]),
            &source_columns,
        )?;
        let arguments = table_function_expr_args(args)?
            .iter()
            .map(|expr| self.eval_select_constant_expr(expr))
            .collect::<Result<Vec<_>>>()?;
        let values = array_projection_set_values(
            ArrayProjectionSetReturningFunction::GenerateSubscripts,
            arguments,
        )?;
        let mut rows = Vec::with_capacity(values.len());
        for (index, value) in values.into_iter().enumerate() {
            if index % 1024 == 0 {
                self.check_cancellation()?;
            }
            let mut source = vec![value];
            if with_ordinality {
                source.push(SqlValue::Int(index as i64 + 1));
            }
            rows.push(slot_row_from_values(&columns, &source));
        }
        sql_profile_sql_rows_materialized(&rows);
        Ok(RowSet {
            rows,
            columns: aliased_row_output_columns(&alias_name, &columns),
        })
    }

    /// `pg_partition_tree(rel)` and `pg_partition_ancestors(rel)`.
    pub(crate) fn partition_info_row_set(
        &self,
        table: &str,
        table_alias: Option<&TableAlias>,
        args: &TableFunctionArgs,
        with_ordinality: bool,
    ) -> Result<Option<RowSet>> {
        let name = table.to_ascii_lowercase();
        let name = name.strip_prefix("pg_catalog.").unwrap_or(&name);
        if !matches!(name, "pg_partition_tree" | "pg_partition_ancestors") {
            return Ok(None);
        }
        let values = table_function_expr_args(args)?
            .iter()
            .map(|expr| self.eval_select_constant_expr(expr))
            .collect::<Result<Vec<_>>>()?;
        let Some((function_columns, values)) =
            crate::partition_info::table_function(self.db_ref(), name, &values)?
        else {
            return Ok(None);
        };
        let alias_name = table_alias
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| name.to_string());
        let mut source_columns =
            table_function_source_columns_for_alias(table_alias, &alias_name, function_columns);
        if with_ordinality {
            source_columns.push("ordinality".to_string());
        }
        let columns = table_alias_columns(
            table,
            &alias_name,
            table_alias
                .map(|alias| alias.columns.as_slice())
                .unwrap_or(&[]),
            &source_columns,
        )?;
        let rows = values
            .into_iter()
            .enumerate()
            .map(|(index, mut source)| {
                if with_ordinality {
                    source.push(SqlValue::Int(index as i64 + 1));
                }
                slot_row_from_values(&columns, &source)
            })
            .collect::<Vec<_>>();
        Ok(Some(RowSet {
            rows,
            columns: aliased_row_output_columns(&alias_name, &columns),
        }))
    }

    /// PostgreSQL text search catalog functions in FROM.
    pub(crate) fn text_search_catalog_row_set(
        &self,
        table: &str,
        table_alias: Option<&TableAlias>,
        args: &TableFunctionArgs,
        with_ordinality: bool,
    ) -> Result<Option<RowSet>> {
        let function = table.strip_prefix("pg_catalog.").unwrap_or(table);
        let function = function.to_ascii_lowercase();
        let Some(definition) = text_search_catalog_function_columns(&function) else {
            return Ok(None);
        };
        let mut source_columns = definition
            .iter()
            .map(|(name, _)| name.to_string())
            .collect::<Vec<_>>();
        let values = table_function_expr_args(args)?
            .iter()
            .map(|expr| self.eval_select_constant_expr(expr))
            .collect::<Result<Vec<_>>>()?;
        let mut rows = match (function.as_str(), values.as_slice()) {
            ("ts_parse", [parser, document]) => {
                if values.iter().any(|value| matches!(value, SqlValue::Null)) {
                    Vec::new()
                } else {
                    crate::fts::parser::resolve(self.db_ref(), parser)?;
                    crate::fts::parser::tokens(&document.to_cell())
                        .into_iter()
                        .map(|(kind, fragment)| {
                            vec![
                                SqlValue::Int(i64::from(kind)),
                                SqlValue::String(fragment.to_owned()),
                            ]
                        })
                        .collect()
                }
            }
            ("ts_debug", [document]) => {
                if matches!(document, SqlValue::Null) {
                    Vec::new()
                } else {
                    let config = crate::fts::default_text_search_config_setting(&self.session_gucs);
                    crate::fts::debug_rows(self.db_ref(), &config, &document.to_cell())?
                }
            }
            ("ts_debug", [config, document]) => {
                if values.iter().any(|value| matches!(value, SqlValue::Null)) {
                    Vec::new()
                } else {
                    crate::fts::debug_rows(self.db_ref(), &config.to_cell(), &document.to_cell())?
                }
            }
            ("ts_token_type", [parser]) => {
                if matches!(parser, SqlValue::Null) {
                    Vec::new()
                } else {
                    crate::fts::parser::resolve(self.db_ref(), parser)?;
                    crate::fts::DEFAULT_PARSER_TOKEN_TYPES
                        .iter()
                        .enumerate()
                        .map(|(index, (alias, description))| {
                            vec![
                                SqlValue::Int(index as i64 + 1),
                                SqlValue::String((*alias).to_string()),
                                SqlValue::String((*description).to_string()),
                            ]
                        })
                        .collect()
                }
            }
            ("ts_stat", [query] | [query, _]) => {
                if values.iter().any(|value| matches!(value, SqlValue::Null)) {
                    Vec::new()
                } else {
                    let weights = values.get(1).map(SqlValue::to_cell);
                    self.text_search_stat_rows(&query.to_cell(), weights.as_deref())?
                }
            }
            _ => {
                return Err(SqlError::undefined_function(format!(
                    "function {function} does not accept {} arguments",
                    values.len(),
                )));
            }
        };
        if with_ordinality {
            for (index, row) in rows.iter_mut().enumerate() {
                row.push(SqlValue::Int(index as i64 + 1));
            }
            source_columns.push("ordinality".into());
        }
        let alias_name = table_alias
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| function.clone());
        let columns = table_alias_columns(
            table,
            &alias_name,
            table_alias
                .map(|alias| alias.columns.as_slice())
                .unwrap_or(&[]),
            &source_columns,
        )?;
        register_text_search_function_types(&alias_name, &columns, definition, with_ordinality);
        let rows = rows
            .iter()
            .map(|row| slot_row_from_values(&columns, row))
            .collect::<Vec<_>>();
        Ok(Some(RowSet {
            rows,
            columns: aliased_row_output_columns(&alias_name, &columns),
        }))
    }

    fn text_search_stat_rows(
        &self,
        sql: &str,
        weights: Option<&str>,
    ) -> Result<Vec<Vec<SqlValue>>> {
        let mut engine = self
            .inherit_transaction(SqlEngine::with_ctes_and_context(
                self.db_ref(),
                self.settings,
                BTreeMap::new(),
                self.security_context.clone(),
                self.session_gucs.clone(),
            ))
            .with_cancellation(self.cancellation.clone());
        // A SQL string runs with the caller's authorization and snapshot, in
        // its own name scope even when the function appears in a lateral join.
        engine.outer_row = None;
        let result = engine.execute(sql)?;
        let result_type = result.column_types.first().cloned().flatten().or_else(|| {
            let statements = parse_statements(sql).ok()?;
            let [Statement::Query(query)] = statements.as_slice() else {
                return None;
            };
            engine
                .query_describe_output_columns(query)?
                .into_iter()
                .next()?
                .1
        });
        let is_vector = match result_type.as_deref() {
            Some(pg_type) => common_type_base_name(self.db_ref(), pg_type)? == "tsvector",
            None => false,
        };
        if result.columns.len() != 1 || !is_vector {
            return Err(SqlError::data_exception_public(
                "22023",
                "ts_stat query must return one tsvector column",
                None,
            ));
        }
        let vectors = result
            .rows
            .into_iter()
            .filter_map(|row| row.into_iter().next())
            .collect::<Vec<_>>();
        Ok(crate::fts::ts_stat_rows(&vectors, weights)?
            .into_iter()
            .map(|(word, ndoc, nentry)| {
                vec![
                    SqlValue::String(word),
                    SqlValue::Int(ndoc),
                    SqlValue::Int(nentry),
                ]
            })
            .collect())
    }

    /// A scalar function in FROM produces one row, even for a NULL result.
    fn scalar_builtin_row_set(
        &self,
        table: &str,
        table_alias: Option<&TableAlias>,
        args: &TableFunctionArgs,
        with_ordinality: bool,
    ) -> Result<RowSet> {
        let function = table
            .rsplit('.')
            .next()
            .unwrap_or(table)
            .to_ascii_lowercase();
        let alias_name = table_alias
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| function.clone());
        let mut source_columns = table_function_source_columns_for_alias(
            table_alias,
            &alias_name,
            vec![function.clone()],
        );
        if with_ordinality {
            source_columns.push("ordinality".to_string());
        }
        let columns = table_alias_columns(
            table,
            &alias_name,
            table_alias
                .map(|alias| alias.columns.as_slice())
                .unwrap_or(&[]),
            &source_columns,
        )?;
        let values = table_function_expr_args(args)?
            .iter()
            .map(|expr| self.eval_select_constant_expr(expr))
            .collect::<Result<Vec<_>>>()?;
        let value = if crate::routine_calls::parse_ident_function(table) {
            crate::pg_number_input::eval_pg_number_input(table, &values)?
        } else {
            crate::fts::eval_fts_function_value(&function, &values, None)?
        };
        let mut row = vec![value.ok_or_else(|| {
            SqlError::Unsupported(format!("table function {table} is not supported"))
        })?];
        if with_ordinality {
            row.push(SqlValue::Int(1));
        }
        let rows = vec![slot_row_from_values(&columns, &row)];
        Ok(RowSet {
            rows,
            columns: aliased_row_output_columns(&alias_name, &columns),
        })
    }

    pub(crate) fn regexp_split_to_table_row_set(
        &self,
        table: &str,
        table_alias: Option<&TableAlias>,
        args: &TableFunctionArgs,
        with_ordinality: bool,
    ) -> Result<RowSet> {
        let alias_name = table_alias
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| table.rsplit('.').next().unwrap_or(table).to_string());
        let mut source_columns = table_function_source_columns_for_alias(
            table_alias,
            &alias_name,
            vec![table
                .rsplit('.')
                .next()
                .unwrap_or(table)
                .to_ascii_lowercase()],
        );
        if with_ordinality {
            source_columns.push("ordinality".to_string());
        }
        let columns = table_alias_columns(
            table,
            &alias_name,
            table_alias
                .map(|alias| alias.columns.as_slice())
                .unwrap_or(&[]),
            &source_columns,
        )?;
        let values = table_function_expr_args(args)?
            .iter()
            .map(|expr| self.eval_select_constant_expr(expr))
            .collect::<Result<Vec<_>>>()?;
        let split_values = if is_regexp_matches_table_function(table) {
            regexp_matches_values(&values)?
        } else {
            regexp_split_to_table_values(&values)?
        };
        let mut rows = Vec::with_capacity(split_values.len());
        for (idx, value) in split_values.into_iter().enumerate() {
            if idx % 1024 == 0 {
                self.check_cancellation()?;
            }
            let mut source = vec![value];
            if with_ordinality {
                source.push(SqlValue::Int(idx as i64 + 1));
            }
            rows.push(slot_row_from_values(&columns, &source));
        }
        sql_profile_sql_rows_materialized(&rows);
        Ok(RowSet {
            rows,
            columns: aliased_row_output_columns(&alias_name, &columns),
        })
    }

    pub(crate) fn pg_input_error_info_row_set(
        &self,
        table: &str,
        table_alias: Option<&TableAlias>,
        args: &TableFunctionArgs,
        with_ordinality: bool,
    ) -> Result<RowSet> {
        let alias_name = table_alias
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| table.rsplit('.').next().unwrap_or(table).to_string());
        let mut source_columns = PG_INPUT_ERROR_INFO_COLUMNS
            .iter()
            .map(|column| column.to_string())
            .collect::<Vec<_>>();
        if with_ordinality {
            source_columns.push("ordinality".to_string());
        }
        let columns = table_alias_columns(
            table,
            &alias_name,
            table_alias
                .map(|alias| alias.columns.as_slice())
                .unwrap_or(&[]),
            &source_columns,
        )?;
        let values = table_function_expr_args(args)?
            .iter()
            .map(|expr| self.eval_select_constant_expr(expr))
            .collect::<Result<Vec<_>>>()?;
        let mut source = eval_pg_input_error_info_row(Some(self.db_ref()), &values)?;
        if with_ordinality {
            source.push(SqlValue::Int(1));
        }
        let rows = vec![slot_row_from_values(&columns, &source)];
        sql_profile_sql_rows_materialized(&rows);
        Ok(RowSet {
            rows,
            columns: aliased_row_output_columns(&alias_name, &columns),
        })
    }

    /// `pg_options_to_table(options)`: one `option_name`, `option_value`
    /// row per `name=value` element of an option array.
    pub(crate) fn pg_options_to_table_row_set(
        &self,
        table: &str,
        table_alias: Option<&TableAlias>,
        args: &TableFunctionArgs,
        with_ordinality: bool,
    ) -> Result<RowSet> {
        let alias_name = table_alias
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| table.rsplit('.').next().unwrap_or(table).to_string());
        let mut source_columns = crate::foreign_data::OPTIONS_TO_TABLE_COLUMNS
            .iter()
            .map(|column| column.to_string())
            .collect::<Vec<_>>();
        if with_ordinality {
            source_columns.push("ordinality".to_string());
        }
        let columns = table_alias_columns(
            table,
            &alias_name,
            table_alias
                .map(|alias| alias.columns.as_slice())
                .unwrap_or(&[]),
            &source_columns,
        )?;
        let values = table_function_expr_args(args)?
            .iter()
            .map(|expr| self.eval_select_constant_expr(expr))
            .collect::<Result<Vec<_>>>()?;
        let [options] = values.as_slice() else {
            return Err(SqlError::undefined_function(format!(
                "function pg_options_to_table expects one argument, got {}",
                values.len()
            )));
        };
        let rows = crate::foreign_data::options_to_table(options)?
            .into_iter()
            .enumerate()
            .map(|(index, (name, value))| {
                let mut source = vec![
                    SqlValue::String(name),
                    value.map_or(SqlValue::Null, SqlValue::String),
                ];
                if with_ordinality {
                    source.push(SqlValue::Int(index as i64 + 1));
                }
                slot_row_from_values(&columns, &source)
            })
            .collect::<Vec<_>>();
        sql_profile_sql_rows_materialized(&rows);
        Ok(RowSet {
            rows,
            columns: aliased_row_output_columns(&alias_name, &columns),
        })
    }

    pub(crate) fn unnest_row_set(
        &self,
        table_alias: Option<&TableAlias>,
        array_exprs: &[Expr],
        with_offset: bool,
        with_offset_alias: Option<&Ident>,
        with_ordinality: bool,
    ) -> Result<RowSet> {
        if array_exprs.is_empty() {
            return Err(SqlError::InvalidSql(
                "UNNEST expects at least one array argument".to_string(),
            ));
        }
        let alias_name = table_alias
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| "unnest".to_string());
        let source_columns = table_function_source_columns_for_alias(
            table_alias,
            &alias_name,
            unnest_source_columns(
                array_exprs.len(),
                with_offset,
                with_offset_alias,
                with_ordinality,
            ),
        );
        let columns = table_alias_columns(
            "unnest",
            &alias_name,
            table_alias
                .map(|alias| alias.columns.as_slice())
                .unwrap_or(&[]),
            &source_columns,
        )?;
        let value_sets = array_exprs
            .iter()
            .map(|expr| {
                self.eval_select_constant_expr(expr)
                    .and_then(unnest_values_from_sql)
            })
            .collect::<Result<Vec<_>>>()?;
        let row_count = value_sets.iter().map(Vec::len).max().unwrap_or_default();
        let mut rows = Vec::with_capacity(row_count);
        for idx in 0..row_count {
            if idx % 1024 == 0 {
                self.check_cancellation()?;
            }
            let mut values = value_sets
                .iter()
                .map(|values| values.get(idx).cloned().unwrap_or(SqlValue::Null))
                .collect::<Vec<_>>();
            if with_offset {
                values.push(SqlValue::Int(idx as i64));
            }
            if with_ordinality {
                values.push(SqlValue::Int(idx as i64 + 1));
            }
            rows.push(slot_row_from_values(&columns, &values));
        }
        sql_profile_sql_rows_materialized(&rows);
        Ok(RowSet {
            rows,
            columns: aliased_row_output_columns(&alias_name, &columns),
        })
    }

    pub(crate) fn catalog_table_function_row_set(
        &self,
        table: &str,
        table_alias: Option<&TableAlias>,
        args: &TableFunctionArgs,
        with_ordinality: bool,
    ) -> Result<RowSet> {
        if with_ordinality {
            return Err(SqlError::Unsupported(format!(
                "{table} WITH ORDINALITY is not supported"
            )));
        }
        validate_zero_arg_table_function(table, args)?;
        let alias_name = table_alias
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| table.rsplit('.').next().unwrap_or(table).to_string());
        let source_rows = if oracle::storage_catalog::is_relation(table) {
            self.storage_free_space_rows()?
        } else if oracle::invalid_routines::is_relation(table) {
            oracle::invalid_routines::rows(
                self.db_ref(),
                table,
                &current_user_from_gucs(&self.session_gucs),
            )?
        } else {
            self.filter_virtual_rows_for_role(table, virtual_rows(self.db_ref(), self.tx, table)?)?
        };
        let mut source_columns = virtual_table_columns(table).unwrap_or_else(|| {
            source_rows
                .iter()
                .flat_map(|row| row.keys().cloned())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect()
        });
        add_virtual_tableoid_column(table, &mut source_columns);
        let columns = table_alias_columns(
            table,
            &alias_name,
            table_alias
                .map(|alias| alias.columns.as_slice())
                .unwrap_or(&[]),
            &source_columns,
        )?;
        let rows = source_rows
            .iter()
            .enumerate()
            .map(|(idx, row)| {
                if idx % 1024 == 0 {
                    self.check_cancellation()?;
                }
                let values = source_columns
                    .iter()
                    .map(|column| virtual_cell(row, column))
                    .collect::<Vec<_>>();
                Ok(slot_row_from_values(&columns, &values))
            })
            .collect::<Result<Vec<_>>>()?;
        sql_profile_sql_rows_materialized(&rows);
        Ok(RowSet {
            rows,
            columns: aliased_row_output_columns(&alias_name, &columns),
        })
    }

    pub(crate) fn stored_routine_table_function_row_set(
        &self,
        table: &str,
        table_alias: Option<&TableAlias>,
        args: &TableFunctionArgs,
        with_ordinality: bool,
    ) -> Result<Option<RowSet>> {
        let call_args = table_function_expr_args(args)?;
        let Some(mut result) = self.stored_routine_table_function_result(table, &call_args)? else {
            return Ok(None);
        };
        let builtin_columns = crate::routine_srf_projection::builtin_table_columns(table);
        if builtin_columns.is_some_and(|columns| columns.len() == 1) {
            let alias_name = table_alias
                .map(|alias| alias.name.value.clone())
                .unwrap_or_else(|| crate::runtime::LISTENING_CHANNELS.to_string());
            result.columns =
                table_function_source_columns_for_alias(table_alias, &alias_name, result.columns);
        }
        if with_ordinality {
            // WITH ORDINALITY numbers the function's rows from 1 in a last
            // bigint column named `ordinality`.
            for (index, row) in result.rows.iter_mut().enumerate() {
                row.push(SqlValue::Int(index as i64 + 1));
            }
            result.columns.push("ordinality".to_string());
            if builtin_columns.is_some() {
                result.column_types.push(Some("int8".to_string()));
            }
        }
        let alias_name = table_alias
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| table.rsplit('.').next().unwrap_or(table).to_string());
        self.routine_result_row_set(table, table_alias, alias_name, result)
            .map(Some)
    }

    /// The select-list form of several set-returning calls (see
    /// `routine_srf_projection`): the calls advance in lockstep, a call that
    /// has run out gives NULL, until every call has run out. Column `i` is
    /// call `i`'s value: its one column, the selected field, or the whole row.
    pub(crate) fn set_returning_zip_row_set(
        &self,
        table: &str,
        table_alias: Option<&TableAlias>,
        args: &TableFunctionArgs,
    ) -> Result<RowSet> {
        let mut columns = Vec::new();
        let mut types = Vec::new();
        for argument in table_function_expr_args(args)? {
            let (function, field) =
                crate::routine_srf_projection::zip_call(&argument).ok_or_else(|| {
                    SqlError::Unsupported("set-returning select-list call".to_string())
                })?;
            let name = object_name(&function.name)?;
            let call_args = crate::routine_srf_projection::zip_call_args(function);
            let builtin = crate::routine_srf_projection::builtin_table_columns(&name);
            let field_name = field.map(ident_value);
            let projected_type = builtin.and_then(|columns| match field_name.as_deref() {
                Some(field_name) => columns.iter().find_map(|(column, kind)| {
                    (*column == field_name).then(|| (*kind).to_string())
                }),
                None if columns.len() == 1 => Some(columns[0].1.to_string()),
                None => Some("record".to_string()),
            });
            types.push(projected_type);
            let plpgsql = builtin.is_none()
                && resolve_routine_cached(self.db_ref(), RoutineKind::Function, &name)?
                    .is_some_and(|routine| !routine.schema.language.eq_ignore_ascii_case("sql"));
            let result = match (plpgsql, self.routine_host) {
                // PL/pgSQL runs in the owning session (privileges, security
                // definer and transaction are the session's).
                (true, Some(host)) => {
                    let values = call_args
                        .iter()
                        .map(|argument| self.eval_select_constant_expr(argument))
                        .collect::<Result<Vec<_>>>()?;
                    host.call_set_function(self, &name, &values)?
                }
                _ => self
                    .stored_routine_table_function_result(&name, &call_args)?
                    .ok_or_else(|| {
                        SqlError::undefined_function(format!("function {name} does not exist"))
                    })?,
            };
            let values = match field {
                Some(field) => {
                    let index = result
                        .columns
                        .iter()
                        .position(|column| match field_name.as_deref() {
                            Some(field_name) if builtin.is_some() => column == field_name,
                            _ => column.eq_ignore_ascii_case(&field.value),
                        })
                        .ok_or_else(|| SqlError::UndefinedColumn {
                            table: name.clone(),
                            column: field.value.clone(),
                        })?;
                    result
                        .rows
                        .into_iter()
                        .map(|mut row| row.swap_remove(index))
                        .collect::<Vec<_>>()
                }
                None if result.columns.len() == 1
                    && !crate::routine_srf_projection::returns_row(self.db_ref(), &name)? =>
                {
                    result
                        .rows
                        .into_iter()
                        .map(|mut row| row.swap_remove(0))
                        .collect()
                }
                None => {
                    let types = crate::routine_srf_projection::row_field_types(
                        self.db_ref(),
                        &name,
                        result.columns.len(),
                    )?;
                    result
                        .rows
                        .into_iter()
                        .map(|row| crate::eval::anonymous_record_value(row, types.clone()))
                        .collect()
                }
            };
            columns.push(values);
        }
        let count = columns.iter().map(Vec::len).max().unwrap_or(0);
        let rows = (0..count)
            .map(|index| {
                columns
                    .iter()
                    .map(|values| values.get(index).cloned().unwrap_or(SqlValue::Null))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let names = (0..columns.len())
            .map(crate::routine_srf_projection::zip_column)
            .collect::<Vec<_>>();
        let result = SqlResult::new(names, rows).with_column_types(types);
        let alias_name = table_alias
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| table.to_string());
        self.routine_result_row_set(table, table_alias, alias_name, result)
    }

    fn routine_result_row_set(
        &self,
        table: &str,
        table_alias: Option<&TableAlias>,
        alias_name: String,
        result: SqlResult,
    ) -> Result<RowSet> {
        let columns = table_alias_columns(
            table,
            &alias_name,
            table_alias
                .map(|alias| alias.columns.as_slice())
                .unwrap_or(&[]),
            &result.columns,
        )?;
        if result.column_types.iter().any(Option::is_some)
            && (table == crate::routine_srf_projection::ZIP_FUNCTION
                || crate::routine_srf_projection::builtin_table_columns(table).is_some())
        {
            crate::slot_types::register_columns(&alias_name, &columns, &result.column_types);
        }
        let rows = result
            .rows
            .iter()
            .enumerate()
            .map(|(index, row)| {
                if index % 1024 == 0 {
                    self.check_cancellation()?;
                }
                Ok(slot_row_from_values(&columns, row))
            })
            .collect::<Result<Vec<_>>>()?;
        sql_profile_sql_rows_materialized(&rows);
        Ok(RowSet {
            rows,
            columns: aliased_row_output_columns(&alias_name, &columns),
        })
    }

    /// Runs a set-returning SQL function for a FROM item: its rows, with the
    /// declared output column names.
    fn stored_routine_table_function_result(
        &self,
        table: &str,
        call_args: &[Expr],
    ) -> Result<Option<SqlResult>> {
        if call_args.is_empty() {
            if let Some(columns) = crate::routine_srf_projection::builtin_table_columns(table) {
                let rows = if crate::pg_keywords::is_function(table) {
                    crate::pg_keywords::rows()
                } else {
                    self.runtime
                        .as_ref()
                        .map(|runtime| runtime.listening_channels())
                        .unwrap_or_default()
                        .into_iter()
                        .map(|channel| vec![SqlValue::String(channel)])
                        .collect()
                };
                let names = columns.iter().map(|(name, _)| (*name).into()).collect();
                let types = columns
                    .iter()
                    .map(|(_, kind)| Some((*kind).into()))
                    .collect();
                return Ok(Some(SqlResult::new(names, rows).with_column_types(types)));
            }
        }
        let Some(routine) = resolve_routine_cached(self.db_ref(), RoutineKind::Function, table)?
        else {
            return Ok(None);
        };
        if !routine.schema.returns_set
            && !routine
                .ir
                .params
                .iter()
                .any(|param| matches!(param.mode, RoutineArgMode::Out | RoutineArgMode::InOut))
        {
            return Err(SqlError::UnsupportedPlpgsqlFeature(format!(
                "stored routine {} is not set-returning",
                routine.schema.name
            )));
        }
        if !routine.schema.language.eq_ignore_ascii_case("sql") {
            // A PL/pgSQL function with OUT parameters returns one row: run it
            // as a scalar call (the session interpreter applies EXECUTE and
            // SECURITY DEFINER) and expand its record.
            if let (false, Some(host)) = (routine.schema.returns_set, self.routine_host) {
                let arguments = call_args
                    .iter()
                    .map(|argument| self.eval_select_constant_expr(argument))
                    .collect::<Result<Vec<_>>>()?;
                let arg_types = vec![None; arguments.len()];
                let value = host.call_function(self, table, &arguments, &arg_types)?;
                let outputs = crate::routine_calls::routine_output_params(&routine.ir.params);
                let (names, values): (Vec<String>, Vec<SqlValue>) = match value {
                    SqlValue::Composite(record) => record
                        .fields
                        .into_iter()
                        .map(|field| (field.name, field.value))
                        .unzip(),
                    SqlValue::Null if outputs.len() > 1 => outputs
                        .iter()
                        .enumerate()
                        .map(|(position, param)| {
                            (
                                param
                                    .name
                                    .as_deref()
                                    .map(normalize_object_name)
                                    .unwrap_or_else(|| format!("column{}", position + 1)),
                                SqlValue::Null,
                            )
                        })
                        .unzip(),
                    scalar => (
                        vec![outputs
                            .first()
                            .and_then(|param| param.name.as_deref())
                            .map(normalize_object_name)
                            .unwrap_or_else(|| {
                                table.rsplit('.').next().unwrap_or(table).to_string()
                            })],
                        vec![scalar],
                    ),
                };
                let mut result = SqlResult::empty(names);
                result.rows.push(values);
                return Ok(Some(result));
            }
            return Err(SqlError::UnsupportedPlpgsqlFeature(format!(
                "set-returning {} routine {} is not implemented",
                routine.schema.language, routine.schema.name
            )));
        }
        let role = current_user_from_gucs(&self.session_gucs);
        if !role_can_execute_routine(self.db_ref(), &role, table)? {
            return Err(SqlError::BicDb(BicDbError::Authorization(format!(
                "permission denied for function {}",
                normalize_object_name(table)
            ))));
        }
        let arguments = call_args
            .iter()
            .map(|argument| self.eval_select_constant_expr(argument))
            .collect::<Result<Vec<_>>>()?;
        let mut frame = RoutineFrame::new_with_symbols(
            &routine.ir.params,
            &arguments,
            &routine.ir.symbol_names,
        )?;
        frame.context_label = routine.ir.context_label.clone();
        frame.lines = routine.ir.lines.0.clone();
        let mut session_gucs = (*self.session_gucs).clone();
        if routine.schema.security_definer {
            // No recorded owner -> invoker semantics, never a superuser.
            if let Some(owner) = routine.schema.definer_owner() {
                session_gucs.insert(CURRENT_ROLE_GUC.to_string(), owner.to_string());
            }
        }
        let routine_engine = self.inherit_transaction(
            SqlEngine::new_with_settings_and_context(
                self.db_ref(),
                self.settings,
                self.security_context.clone(),
            )
            .with_session_gucs(Arc::new(session_gucs))
            // Only declared arguments cross into a SQL function body.
            .with_outer_slot_row(OuterSlotRow::from_slot(&[], &[]))
            .with_shared_routine_vars(frame.materialized_values())
            .with_routine_slots(Some(frame.slot_binding()))
            .with_cancellation(self.cancellation.clone()),
        );
        let mut result = None;
        for statement in &routine.ir.statements {
            let RoutineStmt::Sql(Statement::Query(query)) = statement else {
                return Err(SqlError::UnsupportedPlpgsqlFeature(format!(
                    "SQL function {} contains a non-query statement",
                    routine.schema.name
                )));
            };
            result = Some(routine_engine.execute_query(query)?);
        }
        let mut result = result.unwrap_or_else(|| SqlResult::new(Vec::new(), Vec::new()));
        // The relation's columns are the declared `RETURNS TABLE` columns, by
        // position; the body's own select-list names (`coalesce`, `p`) never
        // leak out. Otherwise `SELECT x FROM f()` read a missing column.
        if let Some(declared) =
            super::materialize::declared_table_function_columns(self.db_ref(), table)
        {
            if declared.len() == result.columns.len() {
                result.columns = declared.into_iter().map(|(name, _)| name).collect();
            }
        }
        if !routine.schema.returns_set {
            result.rows.truncate(1);
            if result.rows.is_empty() {
                result.rows.push(vec![SqlValue::Null; result.columns.len()]);
            }
        }
        Ok(Some(result))
    }

    pub(crate) fn apply_row_join(
        &self,
        mut left: RowSet,
        join: &Join,
        selection: Option<&Expr>,
        prior_inner_selection: Option<&Expr>,
        needed_columns: Option<&ReferencedColumns>,
    ) -> Result<RowSet> {
        let (kind, constraint) = match &join.join_operator {
            JoinOperator::Join(constraint)
            | JoinOperator::Inner(constraint)
            | JoinOperator::CrossJoin(constraint) => (RowJoinKind::Inner, constraint),
            JoinOperator::Left(constraint) | JoinOperator::LeftOuter(constraint) => {
                (RowJoinKind::Left, constraint)
            }
            JoinOperator::Right(constraint) | JoinOperator::RightOuter(constraint) => {
                (RowJoinKind::Right, constraint)
            }
            JoinOperator::FullOuter(constraint) => (RowJoinKind::FullOuter, constraint),
            other => {
                return Err(SqlError::Unsupported(format!(
                    "join type {other:?} is not supported"
                )));
            }
        };
        // A constraint derived from column names alone carries no key type,
        // so it may only drive a hash join over integer keys (below).
        let mut constraint_derived_by_name = false;
        let derived_constraint =
            if matches!(kind, RowJoinKind::Inner) && matches!(constraint, JoinConstraint::None) {
                match self.derive_where_join_constraint(&left, &join.relation, selection)? {
                    Some(derived) => Some(derived),
                    None => {
                        let derived = match selection {
                            Some(selection) => self.derive_where_join_constraint_from_columns(
                                &left,
                                &join.relation,
                                selection,
                            )?,
                            None => None,
                        };
                        constraint_derived_by_name = derived.is_some();
                        derived
                    }
                }
            } else {
                None
            };
        let effective_constraint = derived_constraint.as_ref().unwrap_or(constraint);
        if matches!(kind, RowJoinKind::Inner | RowJoinKind::Left) {
            // `t CROSS JOIN LATERAL unnest(t.arr) r(x)` / `t, unnest(t.arr) r(x)`: PostgreSQL table
            // functions are implicitly lateral, so the arrays are evaluated per left row.
            if let Some(call) = lateral_unnest_call(&join.relation)? {
                return self.apply_lateral_unnest_join(left, &call, kind, effective_constraint);
            }
            if let Some(call) = json_set_returning_call(&join.relation)? {
                if call.permits_correlation {
                    return self.apply_lateral_json_set_function_join(
                        left,
                        &call,
                        kind,
                        effective_constraint,
                    );
                }
            }
            let stored_call = match &join.relation {
                TableFactor::Table {
                    name,
                    alias,
                    args: Some(args),
                    with_ordinality,
                    ..
                } => Some((name, alias.as_ref(), &args.args, *with_ordinality)),
                TableFactor::Function {
                    name,
                    alias,
                    args,
                    with_ordinality,
                    ..
                } => Some((name, alias.as_ref(), args, *with_ordinality)),
                _ => None,
            };
            if let Some((name, alias, args, with_ordinality)) = stored_call {
                let table = normalize_object_name(&object_name(name)?);
                // The select-list SRF source checks EXECUTE per call it runs.
                let zip = table == crate::routine_srf_projection::ZIP_FUNCTION;
                let builtin = text_search_catalog_function_columns(&table).is_some()
                    || crate::routine_srf_projection::builtin_table_columns(&table).is_some();
                if builtin
                    || zip
                    || resolve_routine_cached(self.db_ref(), RoutineKind::Function, &table)?
                        .is_some()
                {
                    if with_ordinality && !builtin {
                        return Err(SqlError::Unsupported(format!(
                            "{table} WITH ORDINALITY is not supported"
                        )));
                    }
                    let role = current_user_from_gucs(&self.session_gucs);
                    // Check even an empty left input; Describe must not execute
                    // the body, and an empty relation cannot bypass EXECUTE.
                    if zip {
                        // Like PostgreSQL, check every call's EXECUTE before any row.
                        for argument in args {
                            let FunctionArg::Unnamed(FunctionArgExpr::Expr(argument)) = argument
                            else {
                                continue;
                            };
                            if let Some((function, _)) =
                                crate::routine_srf_projection::zip_call(argument)
                            {
                                let called = normalize_object_name(&object_name(&function.name)?);
                                if crate::routine_srf_projection::builtin_table_columns(&called)
                                    .is_none()
                                    && !role_can_execute_routine(self.db_ref(), &role, &called)?
                                {
                                    return Err(SqlError::BicDb(BicDbError::Authorization(
                                        format!("permission denied for function {called}"),
                                    )));
                                }
                            }
                        }
                    }
                    if !builtin && !zip && !role_can_execute_routine(self.db_ref(), &role, &table)?
                    {
                        return Err(SqlError::BicDb(BicDbError::Authorization(format!(
                            "permission denied for function {table}"
                        ))));
                    }
                    // Serialize only authored AST arguments, never row values.
                    // Parse once per join, then reuse the existing correlated
                    // query executor to bind each prior row before the call.
                    let ordinality = if with_ordinality {
                        " WITH ORDINALITY"
                    } else {
                        ""
                    };
                    let sql = format!(
                        "SELECT * FROM {name}({}){ordinality}",
                        args.iter()
                            .map(crate::sql_text::sql_text)
                            .collect::<Vec<_>>()
                            .join(",")
                    );
                    let mut statements = Parser::parse_sql(&PostgreSqlDialect {}, &sql)
                        .map_err(|error| SqlError::InvalidSql(error.to_string()))?;
                    let Statement::Query(query) = statements.remove(0) else {
                        unreachable!("authored table-function SELECT")
                    };
                    if let SetExpr::Select(select) = query.body.as_ref() {
                        self.row_set_columns_from_table_factor_without_rows(
                            &select.from[0].relation,
                        )?;
                    }
                    let fallback_alias = TableAlias {
                        explicit: false,
                        name: Ident::new(relation_default_alias(name)),
                        columns: Vec::new(),
                        at: None,
                    };
                    let bound_alias = alias.unwrap_or(&fallback_alias);
                    if let Some(definition) = text_search_catalog_function_columns(&table) {
                        let source_names = definition
                            .iter()
                            .map(|(name, _)| name.to_string())
                            .chain(with_ordinality.then_some("ordinality".to_string()))
                            .collect::<Vec<_>>();
                        let columns = table_alias_columns(
                            &table,
                            &bound_alias.name.value,
                            &bound_alias.columns,
                            &source_names,
                        )?;
                        register_text_search_function_types(
                            &bound_alias.name.value,
                            &columns,
                            definition,
                            with_ordinality,
                        );
                    }
                    return self.apply_lateral_derived_table_join(
                        left,
                        &query,
                        Some(bound_alias),
                        kind,
                        effective_constraint,
                    );
                }
            }
            if let TableFactor::Derived {
                lateral: true,
                subquery,
                alias,
                ..
            } = &join.relation
            {
                return self.apply_lateral_derived_table_join(
                    left,
                    subquery,
                    alias.as_ref(),
                    kind,
                    effective_constraint,
                );
            }
        }
        if left.rows.is_empty() && matches!(kind, RowJoinKind::Inner | RowJoinKind::Left) {
            if let Some(right_columns) =
                self.row_set_columns_from_table_factor_without_rows(&join.relation)?
            {
                let columns = merge_row_set_columns(left.columns, right_columns);
                sql_profile_join_rows::<SlotRow>(&[], 0);
                return Ok(RowSet {
                    rows: Vec::new(),
                    columns,
                });
            }
        }
        let right_seed_selection = if matches!(kind, RowJoinKind::Inner) {
            prior_inner_selection.or(selection)
        } else {
            None
        };
        // `a JOIN b ON <keys> WHERE b.pk = $1`: the indexed join probes b by
        // the join keys alone, fetching and decoding every b row per left row
        // before WHERE filters them. When WHERE pins b to one primary key,
        // the selection-driven lookup below reads just that row.
        let selection_pins_right = matches!(kind, RowJoinKind::Inner)
            && match right_seed_selection {
                Some(selection) => self.selection_pins_primary_key(&join.relation, selection)?,
                None => false,
            };
        if matches!(kind, RowJoinKind::Inner | RowJoinKind::Left)
            && !selection_pins_right
            && !has_relation_column_aliases(&join.relation)
        {
            if let Some(row_set) = self.apply_indexed_right_table_join(
                &mut left,
                &join.relation,
                kind,
                effective_constraint,
                right_seed_selection,
                needed_columns,
            )? {
                crate::plan_diagnostics::record_join_method(
                    || join.relation.to_string(),
                    "IndexNestedLoop",
                );
                return Ok(row_set);
            }
        }
        // The indexed path has already consumed the join predicate. Construct
        // the cloned combined AST only when the scan fallback actually needs it.
        let combined_inner_selection = matches!(kind, RowJoinKind::Inner)
            .then(|| selection_with_join_constraint(right_seed_selection, effective_constraint))
            .flatten();
        let mut right = self.row_set_from_table_factor_with_selection(
            &join.relation,
            combined_inner_selection.as_ref().or(right_seed_selection),
            needed_columns,
            false,
        )?;
        if matches!(kind, RowJoinKind::Inner) {
            self.apply_pushable_base_predicates(&mut right, selection)?;
        }
        if let Some(row_set) =
            self.apply_spatial_tree_join(&left, &right, kind, effective_constraint)?
        {
            crate::plan_diagnostics::record_join_method(
                || join.relation.to_string(),
                "SpatialJoin",
            );
            return Ok(row_set);
        }
        if let (RowJoinKind::Inner | RowJoinKind::Left, Some((left_key, right_key))) = (
            kind,
            equi_join_key_exprs(effective_constraint, &left.columns, &right.columns),
        ) {
            let mut right_type_env = Vec::new();
            let right_key_type = self
                .collect_relation_columns(&join.relation, &mut right_type_env)
                .and_then(|_| self.infer_env_expr_type(right_key.as_ref(), &right_type_env));
            // The existing single-equality path has its typed key contract.
            // For a newly extracted conjunct, only plain integer columns are
            // admitted: textual/numeric/boolean coercions can compare equal
            // while producing different untyped labels. Keep those shapes on
            // the ordinary evaluator until their common key type is known.
            let simple_equality = !constraint_derived_by_name
                && matches!(
                    effective_constraint,
                    JoinConstraint::On(expr)
                        if matches!(unwrap_nested_expr(expr), Expr::BinaryOp { op: BinaryOperator::Eq, .. })
                );
            // Both keys hash under one type: the type PostgreSQL compares
            // them in. Keys of different types whose comparison is not a
            // plain cast of both sides (CHAR against text) are left to the
            // nested loop, which compares each pair by its types.
            let left_key_type = self.infer_slot_row_expr_type(&left.columns, left_key.as_ref());
            let key_types = match (left_key_type.as_deref(), right_key_type.as_deref()) {
                (Some(left_type), Some(right_type)) if left_type != right_type => {
                    hash_join_common_key_type(left_type, right_type)
                        .map(|common| (common, left_key_type.clone(), right_key_type.clone()))
                }
                _ => right_key_type
                    .clone()
                    .map(|right_type| (right_type, None, None))
                    .or(Some((String::new(), None, None))),
            };
            if let Some((key_type, left_cast_from, right_cast_from)) = key_types.filter(|_| {
                simple_equality
                    || (self.join_key_values_are_integers(left_key.as_ref(), &left)
                        && self.join_key_values_are_integers(right_key.as_ref(), &right))
            }) {
                crate::plan_diagnostics::record_join_method(
                    || join.relation.to_string(),
                    "HashJoin",
                );
                return self.apply_inner_hash_join(
                    left,
                    right,
                    effective_constraint,
                    left_key.as_ref(),
                    right_key.as_ref(),
                    HashJoinKeyTypes {
                        key: (!key_type.is_empty()).then_some(key_type.as_str()),
                        left_cast_from: left_cast_from.as_deref(),
                        right_cast_from: right_cast_from.as_deref(),
                    },
                    kind,
                );
            }
        }
        crate::plan_diagnostics::record_join_method(|| join.relation.to_string(), "NestedLoop");
        let candidate_pairs = left.rows.len().saturating_mul(right.rows.len());
        let pair_ceiling = max_nested_join_pairs();
        if pair_ceiling != 0 && candidate_pairs > pair_ceiling {
            return Err(SqlError::Unsupported(format!(
                "join would enumerate {candidate_pairs} row pairs, exceeding the                  nested-loop limit of {pair_ceiling} (add a join condition, or raise                  BICDB_MAX_NESTED_JOIN_PAIRS)"
            )));
        }

        let mut rows = Vec::new();
        let mut matched_right = vec![false; right.rows.len()];
        let null_left = null_slot_row_for_columns(&left.columns);
        let null_right = null_slot_row_for_columns(&right.columns);
        let prepared =
            self.prepare_join_constraint(&left.columns, &right.columns, effective_constraint);

        for (left_idx, left_row) in left.rows.iter().enumerate() {
            if left_idx % 128 == 0 {
                self.check_cancellation()?;
            }
            let mut matched_left = false;
            for (right_idx, right_row) in right.rows.iter().enumerate() {
                if right_idx % 1024 == 0 {
                    self.check_cancellation()?;
                }
                if self.prepared_join_constraint_matches(
                    &prepared,
                    left_row,
                    &left.columns,
                    right_row,
                    &right.columns,
                    effective_constraint,
                )? {
                    matched_left = true;
                    matched_right[right_idx] = true;
                    rows.push(materialize_join_row(
                        left_row,
                        &left.columns,
                        right_row,
                        &right.columns,
                    )?);
                }
            }
            if !matched_left && matches!(kind, RowJoinKind::Left | RowJoinKind::FullOuter) {
                rows.push(materialize_join_row(
                    left_row,
                    &left.columns,
                    &null_right,
                    &right.columns,
                )?);
            }
        }

        if matches!(kind, RowJoinKind::Right | RowJoinKind::FullOuter) {
            for (right_idx, right_row) in right.rows.iter().enumerate() {
                if right_idx % 1024 == 0 {
                    self.check_cancellation()?;
                }
                if !matched_right[right_idx] {
                    rows.push(materialize_join_row(
                        &null_left,
                        &left.columns,
                        right_row,
                        &right.columns,
                    )?);
                }
            }
        }

        let mut columns = left.columns;
        for column in right.columns {
            if !columns.iter().any(|existing| existing == &column) {
                columns.push(column);
            }
        }
        sql_profile_join_rows(&rows, candidate_pairs);
        Ok(RowSet { rows, columns })
    }

    /// Whether `selection` fixes every primary-key column of the plain table
    /// `relation` to a value (an exact single-row lookup).
    pub(crate) fn selection_pins_primary_key(
        &self,
        relation: &TableFactor,
        selection: &Expr,
    ) -> Result<bool> {
        let TableFactor::Table {
            name,
            alias,
            args: None,
            ..
        } = relation
        else {
            return Ok(false);
        };
        let table = relation_name(name)?;
        let alias_name = alias
            .as_ref()
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| table.rsplit('.').next().unwrap_or(&table).to_string());
        let Some(schema) = load_schema(self.db_ref(), &table)? else {
            return Ok(false);
        };
        Ok(matches!(
            self.primary_key_access_for_selection(&table, &alias_name, &schema, selection)?,
            Some(PrimaryKeyAccess::Exact { .. })
        ))
    }

    pub(crate) fn apply_lateral_unnest_join(
        &self,
        left: RowSet,
        call: &LateralUnnestCall,
        kind: RowJoinKind,
        constraint: &JoinConstraint,
    ) -> Result<RowSet> {
        if call.args.is_empty() {
            return Err(SqlError::InvalidSql(
                "UNNEST expects at least one array argument".to_string(),
            ));
        }
        let function_name = if call.generate_subscripts {
            "generate_subscripts"
        } else {
            "unnest"
        };
        let alias = call.alias.as_ref();
        let alias_name = alias
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| function_name.to_string());
        let source_columns = table_function_source_columns_for_alias(
            alias,
            &alias_name,
            if call.generate_subscripts {
                let mut columns = vec![function_name.to_string()];
                if call.with_ordinality {
                    columns.push("ordinality".to_string());
                }
                columns
            } else {
                unnest_source_columns(call.args.len(), false, None, call.with_ordinality)
            },
        );
        let columns = table_alias_columns(
            function_name,
            &alias_name,
            alias.map(|alias| alias.columns.as_slice()).unwrap_or(&[]),
            &source_columns,
        )?;
        let right_columns = aliased_row_output_columns(&alias_name, &columns);
        let null_right = null_slot_row_for_columns(&right_columns);
        let (scope, context) = self.bound_row_context(&left.columns);
        let bound_args = call
            .args
            .iter()
            .map(|arg| scope.bind(arg))
            .collect::<Vec<_>>();
        let mut rows = Vec::new();
        let mut candidate_pairs = 0usize;
        for (left_idx, left_row) in left.rows.iter().enumerate() {
            if left_idx % 128 == 0 {
                self.check_cancellation()?;
            }
            let mut arguments = Vec::with_capacity(call.args.len());
            for (arg, bound) in call.args.iter().zip(&bound_args) {
                let value = match bound {
                    Some(bound) => bound.eval(&BoundExprFrame {
                        user_calls: &[],
                        db: self.db_ref(),
                        columns: BoundExprColumns::Values(left_row),
                        vars: &context.var_values,
                    })?,
                    None => self.eval_slot_row_value(left_row, &context, arg)?,
                };
                arguments.push(value);
            }
            let value_sets = if call.generate_subscripts {
                vec![array_projection_set_values(
                    ArrayProjectionSetReturningFunction::GenerateSubscripts,
                    arguments,
                )?]
            } else {
                arguments
                    .into_iter()
                    .map(unnest_values_from_sql)
                    .collect::<Result<Vec<_>>>()?
            };
            let count = value_sets.iter().map(Vec::len).max().unwrap_or_default();
            candidate_pairs = candidate_pairs.saturating_add(count);
            let mut matched_left = false;
            for idx in 0..count {
                let mut values = value_sets
                    .iter()
                    .map(|values| values.get(idx).cloned().unwrap_or(SqlValue::Null))
                    .collect::<Vec<_>>();
                if call.with_ordinality {
                    values.push(SqlValue::Int(idx as i64 + 1));
                }
                let right_row = slot_row_from_values(&columns, &values);
                if self.join_constraint_matches(
                    left_row,
                    &left.columns,
                    &right_row,
                    &right_columns,
                    constraint,
                )? {
                    matched_left = true;
                    rows.push(materialize_join_row(
                        left_row,
                        &left.columns,
                        &right_row,
                        &right_columns,
                    )?);
                }
            }
            if !matched_left && matches!(kind, RowJoinKind::Left) {
                rows.push(materialize_join_row(
                    left_row,
                    &left.columns,
                    &null_right,
                    &right_columns,
                )?);
            }
        }
        let columns = merge_row_set_columns(left.columns, right_columns);
        sql_profile_join_rows(&rows, candidate_pairs);
        Ok(RowSet { rows, columns })
    }

    pub(crate) fn apply_lateral_json_set_function_join(
        &self,
        left: RowSet,
        call: &JsonSetReturningCall,
        kind: RowJoinKind,
        constraint: &JoinConstraint,
    ) -> Result<RowSet> {
        if !call.function.accepts_argument_count(call.args.len()) {
            return Err(json_set_function_argument_count_error(
                call.function,
                call.args.len(),
            ));
        }
        let (alias_name, source_columns) = json_set_function_columns(call)?;
        let right_columns = aliased_row_output_columns(&alias_name, &source_columns);
        let null_right = null_slot_row_for_columns(&right_columns);
        let (scope, context) = self.bound_row_context(&left.columns);
        let bound_args = call
            .args
            .iter()
            .map(|arg| scope.bind(arg))
            .collect::<Vec<_>>();
        let mut rows = Vec::new();
        let mut candidate_pairs = 0usize;

        for (left_idx, left_row) in left.rows.iter().enumerate() {
            if left_idx % 128 == 0 {
                self.check_cancellation()?;
            }
            let mut arguments = Vec::with_capacity(call.args.len());
            for (arg, bound) in call.args.iter().zip(&bound_args) {
                arguments.push(match bound {
                    Some(bound) => bound.eval(&BoundExprFrame {
                        user_calls: &[],
                        db: self.db_ref(),
                        columns: BoundExprColumns::Values(left_row),
                        vars: &context.var_values,
                    })?,
                    None => self.eval_slot_row_value(left_row, &context, arg)?,
                });
            }
            if matches!(
                call.function,
                JsonSetReturningFunction::JsonbPathQuery
                    | JsonSetReturningFunction::JsonbPathQueryTz
            ) {
                let values = eval_jsonpath_query_values(call.function.name(), &arguments)?;
                let right = self.json_set_function_row_set_from_values(
                    call,
                    values.into_iter().map(|value| vec![value]).collect(),
                )?;
                candidate_pairs = candidate_pairs.saturating_add(right.rows.len());
                let mut matched_left = false;
                for right_row in &right.rows {
                    if self.join_constraint_matches(
                        left_row,
                        &left.columns,
                        right_row,
                        &right_columns,
                        constraint,
                    )? {
                        matched_left = true;
                        rows.push(materialize_join_row(
                            left_row,
                            &left.columns,
                            right_row,
                            &right_columns,
                        )?);
                    }
                }
                if !matched_left && matches!(kind, RowJoinKind::Left) {
                    rows.push(materialize_join_row(
                        left_row,
                        &left.columns,
                        &null_right,
                        &right_columns,
                    )?);
                }
                continue;
            }
            let json_index = call.function.json_argument_index();
            validate_json_populate_legacy_flag(call, arguments.get(2))?;
            let base = (json_index == 1).then(|| arguments[0].clone());
            let right = self.json_set_function_row_set_from_value(
                call,
                base,
                arguments[json_index].clone(),
            )?;
            candidate_pairs = candidate_pairs.saturating_add(right.rows.len());
            let mut matched_left = false;
            for (right_idx, right_row) in right.rows.iter().enumerate() {
                if right_idx % 1024 == 0 {
                    self.check_cancellation()?;
                }
                if self.join_constraint_matches(
                    left_row,
                    &left.columns,
                    right_row,
                    &right_columns,
                    constraint,
                )? {
                    matched_left = true;
                    rows.push(materialize_join_row(
                        left_row,
                        &left.columns,
                        right_row,
                        &right_columns,
                    )?);
                }
            }
            if !matched_left && matches!(kind, RowJoinKind::Left) {
                rows.push(materialize_join_row(
                    left_row,
                    &left.columns,
                    &null_right,
                    &right_columns,
                )?);
            }
        }

        let columns = merge_row_set_columns(left.columns, right_columns);
        sql_profile_join_rows(&rows, candidate_pairs);
        Ok(RowSet { rows, columns })
    }

    pub(crate) fn apply_lateral_derived_table_join(
        &self,
        left: RowSet,
        subquery: &Query,
        alias: Option<&TableAlias>,
        kind: RowJoinKind,
        constraint: &JoinConstraint,
    ) -> Result<RowSet> {
        debug_assert!(matches!(kind, RowJoinKind::Inner | RowJoinKind::Left));
        let alias_name = alias
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| "subquery".to_string());
        let alias_columns = alias.map(|alias| alias.columns.as_slice()).unwrap_or(&[]);
        let mut right_columns = self
            .set_expr_output_columns(subquery.body.as_ref())
            .map(|columns| {
                columns
                    .into_iter()
                    .map(|(name, _)| name)
                    .collect::<Vec<_>>()
            })
            .map(|columns| {
                table_alias_columns(&alias_name, &alias_name, alias_columns, &columns)
                    .map(|columns| aliased_row_output_columns(&alias_name, &columns))
            })
            .transpose()?;

        let hoisted = self.hoist_lateral_inner(&left.columns, subquery, &alias_name, constraint)?;
        let mut rows = Vec::new();
        let mut candidate_pairs = 0usize;
        for (left_idx, left_row) in left.rows.iter().enumerate() {
            if left_idx % 128 == 0 {
                self.check_cancellation()?;
            }
            let result = match &hoisted {
                Some(hoisted) => {
                    let matches = hoisted.candidates(left_row.get(hoisted.left_key));
                    let cte = CteResult::new(
                        LATERAL_INNER_CTE.to_string(),
                        hoisted.columns.clone(),
                        matches,
                    )
                    .with_column_types(hoisted.column_types.clone());
                    self.run_query_with_outer_extension_and_cte(
                        &left.columns,
                        left_row,
                        None,
                        &hoisted.query,
                        Some(cte),
                    )?
                }
                None => {
                    self.run_query_with_outer_extension(&left.columns, left_row, None, subquery)?
                }
            };
            let source_columns =
                table_alias_columns(&alias_name, &alias_name, alias_columns, &result.columns)?;
            let actual_right_columns = aliased_row_output_columns(&alias_name, &source_columns);
            if let Some(columns) = &right_columns {
                if columns != &actual_right_columns {
                    return Err(SqlError::InvalidSql(
                        "LATERAL derived table returned inconsistent columns".to_string(),
                    ));
                }
            } else {
                right_columns = Some(actual_right_columns);
            }
            let right_columns_ref = right_columns
                .as_ref()
                .expect("actual lateral result defines columns");
            let null_right = null_slot_row_for_columns(right_columns_ref);
            let mut matched_left = false;
            candidate_pairs = candidate_pairs.saturating_add(result.rows.len());
            for (right_idx, right_row) in result.rows.iter().enumerate() {
                if right_idx % 1024 == 0 {
                    self.check_cancellation()?;
                }
                let right_row = slot_row_from_values(&source_columns, right_row);
                if self.join_constraint_matches(
                    left_row,
                    &left.columns,
                    &right_row,
                    right_columns_ref,
                    constraint,
                )? {
                    matched_left = true;
                    rows.push(materialize_join_row(
                        left_row,
                        &left.columns,
                        &right_row,
                        right_columns_ref,
                    )?);
                }
            }
            if !matched_left && matches!(kind, RowJoinKind::Left) {
                rows.push(materialize_join_row(
                    left_row,
                    &left.columns,
                    &null_right,
                    right_columns_ref,
                )?);
            }
        }

        let columns = merge_row_set_columns(left.columns, right_columns.unwrap_or_default());
        sql_profile_join_rows(&rows, candidate_pairs);
        Ok(RowSet { rows, columns })
    }

    /// A LATERAL derived table whose only outer references are in its select list, joined on
    /// `outer_column = alias.inner_output` where that output is an inner-only expression:
    /// PostgreSQL effectively joins the inner relation once. Read the inner rows (with their
    /// filter) once, index them by the join key, and per outer row run the original select list
    /// over just the matching inner rows. The single inner read runs as this statement's user, so
    /// authorization is unchanged; any shape or error outside this narrow form keeps the
    /// per-row execution.
    fn hoist_lateral_inner(
        &self,
        left_columns: &[String],
        subquery: &Query,
        alias_name: &str,
        constraint: &JoinConstraint,
    ) -> Result<Option<HoistedLateral>> {
        if subquery.with.is_some()
            || subquery.limit_clause.is_some()
            || subquery.fetch.is_some()
            || subquery.order_by.is_some()
            || !subquery.locks.is_empty()
        {
            return Ok(None);
        }
        let SetExpr::Select(select) = subquery.body.as_ref() else {
            return Ok(None);
        };
        if select.from.len() != 1
            || !select.from[0].joins.is_empty()
            || select.distinct.is_some()
            || select.having.is_some()
            || select.qualify.is_some()
            || !select.named_window.is_empty()
            || !matches!(&select.group_by, GroupByExpr::Expressions(keys, modifiers) if keys.is_empty() && modifiers.is_empty())
        {
            return Ok(None);
        }
        // No aggregate, window, set-returning or volatile call and no subquery in the select
        // list: each output row is a function of one inner row and the outer row.
        let mut items = Vec::new();
        for item in &select.projection {
            let (expr, name) = match item {
                SelectItem::ExprWithAlias { expr, alias } => (expr, ident_value(alias)),
                SelectItem::UnnamedExpr(expr @ Expr::Identifier(ident)) => {
                    (expr, ident_value(ident))
                }
                SelectItem::UnnamedExpr(expr @ Expr::CompoundIdentifier(parts)) => {
                    (expr, parts.last().map(ident_value).unwrap_or_default())
                }
                _ => return Ok(None),
            };
            let mut plain = true;
            let _ = sqlparser::ast::visit_expressions(expr, |inner| {
                if matches!(
                    inner,
                    Expr::Function(_)
                        | Expr::Subquery(_)
                        | Expr::Exists { .. }
                        | Expr::InSubquery { .. }
                ) {
                    plain = false;
                    return std::ops::ControlFlow::Break(());
                }
                std::ops::ControlFlow::Continue(())
            });
            if !plain {
                return Ok(None);
            }
            items.push((expr.clone(), name));
        }
        let TableFactor::Table {
            name: table_name,
            alias: table_alias,
            args: None,
            with_ordinality: false,
            ..
        } = &select.from[0].relation
        else {
            return Ok(None);
        };
        // The join key: `<outer column> = alias.<output>` (either side).
        let JoinConstraint::On(on) = constraint else {
            return Ok(None);
        };
        let Expr::BinaryOp {
            left: a,
            op: BinaryOperator::Eq,
            right: b,
        } = unwrap_nested_expr(on)
        else {
            return Ok(None);
        };
        let output_of = |expr: &Expr| -> Option<usize> {
            let name = match unwrap_nested_expr(expr) {
                Expr::CompoundIdentifier(parts) if parts.len() == 2 => (ident_value(&parts[0])
                    == alias_name.to_ascii_lowercase()
                    || parts[0].value == alias_name)
                    .then(|| ident_value(&parts[1]))?,
                _ => return None,
            };
            let mut found = items
                .iter()
                .enumerate()
                .filter(|(_, (_, item))| *item == name);
            let (index, _) = found.next()?;
            found.next().is_none().then_some(index)
        };
        let (left_key, output) = match (
            row_set_column_index(left_columns, unwrap_nested_expr(a)),
            output_of(b),
            row_set_column_index(left_columns, unwrap_nested_expr(b)),
            output_of(a),
        ) {
            (Some(left_key), Some(output), _, _) | (_, _, Some(left_key), Some(output)) => {
                (left_key, output)
            }
            _ => return Ok(None),
        };
        // One read of the inner side: its filter, the key expression, and every column. An
        // outer reference in the filter or key makes this fail, and the per-row path stays.
        let qualifier = table_alias
            .as_ref()
            .map(|alias| alias.name.clone())
            .unwrap_or_else(|| {
                Ident::new(
                    object_name_parts(table_name)
                        .last()
                        .cloned()
                        .unwrap_or_default(),
                )
            });
        // The filter and the key must refer only to the inner relation: every column qualified
        // by its name/alias or an unqualified column of its table, and no subquery. (Name
        // resolution alone is not a safe test: an outer `l.ten` must never be read as an inner
        // column.)
        let resolved =
            resolve_session_relation_name_if_exists(self.db_ref(), &relation_name(table_name)?);
        let Some(inner_schema) = load_schema(self.db_ref(), &resolved)? else {
            return Ok(None);
        };
        let inner_name = ident_value(&qualifier);
        let inner_only = |expr: &Expr| {
            let mut ok = true;
            let _ = sqlparser::ast::visit_expressions(expr, |part| {
                let good = match part {
                    Expr::Identifier(ident) => inner_schema.column(&ident_value(ident)).is_some(),
                    Expr::CompoundIdentifier(parts) => {
                        parts.len() == 2
                            && ident_value(&parts[0]) == inner_name
                            && inner_schema.column(&ident_value(&parts[1])).is_some()
                    }
                    Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => false,
                    _ => true,
                };
                if !good {
                    ok = false;
                    return std::ops::ControlFlow::Break(());
                }
                std::ops::ControlFlow::Continue(())
            });
            ok
        };
        if !inner_only(&items[output].0)
            || select
                .selection
                .as_ref()
                .is_some_and(|filter| !inner_only(filter))
        {
            return Ok(None);
        }
        let mut base = subquery.clone();
        if let SetExpr::Select(base_select) = base.body.as_mut() {
            base_select.projection = vec![
                SelectItem::ExprWithAlias {
                    expr: items[output].0.clone(),
                    alias: Ident::new(LATERAL_KEY_COLUMN),
                },
                SelectItem::QualifiedWildcard(
                    sqlparser::ast::SelectItemQualifiedWildcardKind::ObjectName(ObjectName::from(
                        vec![qualifier.clone()],
                    )),
                    sqlparser::ast::WildcardAdditionalOptions::default(),
                ),
            ];
        }
        let base_result = match self.execute_query(&base) {
            Ok(result) => result,
            Err(error) => {
                if error.is_query_interruption() || error.is_resource_limit() {
                    return Err(error);
                }
                return Ok(None);
            }
        };
        if base_result.columns.len() < 2 || base_result.rows.len() > MAX_HOISTED_LATERAL_ROWS {
            return Ok(None);
        }
        let mut by_key: std::collections::HashMap<i64, Vec<usize>> =
            std::collections::HashMap::new();
        for (index, row) in base_result.rows.iter().enumerate() {
            match row.first() {
                Some(SqlValue::Int(key)) => by_key.entry(*key).or_default().push(index),
                Some(SqlValue::Null) => {}
                // Only integer keys are indexed exactly; anything else stays per row.
                _ => return Ok(None),
            }
        }
        let columns = base_result.columns[1..].to_vec();
        let column_types = base_result
            .column_types
            .get(1..)
            .map(<[Option<String>]>::to_vec)
            .unwrap_or_default();
        let rows = base_result
            .rows
            .into_iter()
            .map(|mut row| {
                row.remove(0);
                row
            })
            .collect();
        // Per outer row: the original select list over the matching inner rows, which already
        // passed the filter.
        let mut query = subquery.clone();
        if let SetExpr::Select(select) = query.body.as_mut() {
            select.selection = None;
            select.from[0].relation = TableFactor::Table {
                name: ObjectName::from(vec![Ident::new(LATERAL_INNER_CTE)]),
                alias: Some(TableAlias {
                    explicit: true,
                    name: qualifier,
                    columns: Vec::new(),
                    at: None,
                }),
                args: None,
                with_hints: Vec::new(),
                version: None,
                with_ordinality: false,
                partitions: Vec::new(),
                json_path: None,
                sample: None,
                index_hints: Vec::new(),
            };
        }
        Ok(Some(HoistedLateral {
            left_key,
            columns,
            column_types,
            rows,
            by_key,
            query,
        }))
    }

    pub(crate) fn derive_where_join_constraint(
        &self,
        left: &RowSet,
        right_relation: &TableFactor,
        selection: Option<&Expr>,
    ) -> Result<Option<JoinConstraint>> {
        let Some(selection) = selection else {
            return Ok(None);
        };
        let TableFactor::Table {
            name,
            alias,
            args: None,
            ..
        } = right_relation
        else {
            return Ok(None);
        };
        let table = relation_name(name)?;
        if self.cte(&table).is_some()
            || is_virtual_table(&table)
            || load_view(self.db_ref(), &table)?.is_some()
            || load_sequence(self.db_ref(), &table)?.is_some()
        {
            return Ok(None);
        }
        let alias_name = alias
            .as_ref()
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| table.rsplit('.').next().unwrap_or(&table).to_string());
        let table = resolve_session_relation_name(self.db_ref(), &table)?;
        let schema = load_schema(self.db_ref(), &table)?;
        let available_columns = available_join_columns(&left.columns);
        let mut derived = None;
        for term in and_terms(selection) {
            if !self.where_term_applies_to_right_table(
                term,
                &table,
                &alias_name,
                schema.as_ref(),
                &available_columns,
            )? {
                continue;
            }
            derived = Some(match derived {
                Some(existing) => and_expr(existing, term.clone()),
                None => term.clone(),
            });
        }
        Ok(derived.map(JoinConstraint::On))
    }

    /// [`Self::derive_where_join_constraint`] for a right relation without a
    /// stored `TableSchema` — catalog relations, views, CTEs and table
    /// functions. Its columns are known by name, so a WHERE conjunct joins
    /// it when every column it reads is a qualified reference to the left
    /// input or to this relation, and it reads both. Without this, a comma
    /// join over such relations was a full Cartesian product filtered only
    /// after the last join (driver foreign-key metadata over pg_class,
    /// pg_attribute and pg_constraint exceeded the nested-loop ceiling on
    /// any real catalog). Inner joins only: the conjunct still filters the
    /// final rows, so applying it early cannot change the result.
    pub(crate) fn derive_where_join_constraint_from_columns(
        &self,
        left: &RowSet,
        right_relation: &TableFactor,
        selection: &Expr,
    ) -> Result<Option<JoinConstraint>> {
        let TableFactor::Table { name, args, .. } = right_relation else {
            return Ok(None);
        };
        // Stored tables keep their schema-typed derivation alone.
        if args.is_none() {
            let table = relation_name(name)?;
            if self.cte(&table).is_none()
                && load_schema_shared(
                    self.db_ref(),
                    &resolve_session_relation_name_if_exists(self.db_ref(), &table),
                )?
                .is_some()
            {
                return Ok(None);
            }
        }
        // Relations that cannot name their columns before materializing
        // simply keep the WHERE-only evaluation they had.
        let Ok(Some(right_columns)) =
            self.row_set_columns_from_table_factor_without_rows(right_relation)
        else {
            return Ok(None);
        };
        let right_columns = right_columns.into_iter().collect::<BTreeSet<_>>();
        let left_columns = left.columns.iter().cloned().collect::<BTreeSet<_>>();
        let mut derived = None;
        for term in and_terms(selection) {
            let Some(references) = qualified_predicate_references(term) else {
                continue;
            };
            let (mut reads_left, mut reads_right) = (false, false);
            let all_available = references.iter().all(|reference| {
                let on_left = qualified_reference_in(reference, &left_columns);
                let on_right = qualified_reference_in(reference, &right_columns);
                reads_left |= on_left;
                reads_right |= on_right;
                on_left || on_right
            });
            if !all_available || !reads_left || !reads_right {
                continue;
            }
            derived = Some(match derived {
                Some(existing) => and_expr(existing, term.clone()),
                None => term.clone(),
            });
        }
        Ok(derived.map(JoinConstraint::On))
    }

    pub(crate) fn where_term_applies_to_right_table(
        &self,
        term: &Expr,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        available_columns: &BTreeSet<String>,
    ) -> Result<bool> {
        if !self.expr_references_table(term, table, alias, schema)? {
            return Ok(false);
        }
        self.expr_is_available_from_join_inputs(term, table, alias, schema, available_columns)
    }

    pub(crate) fn expr_is_available_from_join_inputs(
        &self,
        expr: &Expr,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        available_columns: &BTreeSet<String>,
    ) -> Result<bool> {
        Ok(match expr {
            Expr::Value(_) | Expr::TypedString(_) | Expr::Interval(_) => true,
            Expr::Identifier(ident) => {
                normalize_table_field_expr(expr, table, alias, schema).is_some()
                    || routine_var_from_ident(&self.routine_vars, ident).is_some()
                    || join_column_reference_available(
                        std::slice::from_ref(&ident.value),
                        available_columns,
                    )
            }
            Expr::CompoundIdentifier(idents) => {
                let parts = idents
                    .iter()
                    .map(|ident| ident.value.clone())
                    .collect::<Vec<_>>();
                normalize_table_field_expr(expr, table, alias, schema).is_some()
                    || routine_var_from_parts(&self.routine_vars, &parts)?.is_some()
                    || join_column_reference_available(&parts, available_columns)
            }
            Expr::Nested(expr)
            | Expr::Cast { expr, .. }
            | Expr::UnaryOp { expr, .. }
            | Expr::IsNull(expr)
            | Expr::IsNotNull(expr)
            | Expr::IsTrue(expr)
            | Expr::IsNotTrue(expr)
            | Expr::IsFalse(expr)
            | Expr::IsNotFalse(expr)
            | Expr::IsUnknown(expr)
            | Expr::IsNotUnknown(expr)
            | Expr::Collate { expr, .. } => self.expr_is_available_from_join_inputs(
                expr,
                table,
                alias,
                schema,
                available_columns,
            )?,
            Expr::BinaryOp { left, right, .. }
            | Expr::AnyOp { left, right, .. }
            | Expr::AllOp { left, right, .. } => {
                self.expr_is_available_from_join_inputs(
                    left,
                    table,
                    alias,
                    schema,
                    available_columns,
                )? && self.expr_is_available_from_join_inputs(
                    right,
                    table,
                    alias,
                    schema,
                    available_columns,
                )?
            }
            Expr::Function(function) => self.exprs_are_available_from_join_inputs(
                &function_args(function),
                table,
                alias,
                schema,
                available_columns,
            )?,
            Expr::Array(array) => self.exprs_are_available_from_join_inputs(
                &array.elem,
                table,
                alias,
                schema,
                available_columns,
            )?,
            Expr::Position { expr, r#in } => {
                self.expr_is_available_from_join_inputs(
                    expr,
                    table,
                    alias,
                    schema,
                    available_columns,
                )? && self.expr_is_available_from_join_inputs(
                    r#in,
                    table,
                    alias,
                    schema,
                    available_columns,
                )?
            }
            Expr::Extract { expr, .. } => self.expr_is_available_from_join_inputs(
                expr,
                table,
                alias,
                schema,
                available_columns,
            )?,
            _ => false,
        })
    }

    pub(crate) fn exprs_are_available_from_join_inputs(
        &self,
        exprs: &[Expr],
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        available_columns: &BTreeSet<String>,
    ) -> Result<bool> {
        for expr in exprs {
            if !self.expr_is_available_from_join_inputs(
                expr,
                table,
                alias,
                schema,
                available_columns,
            )? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(crate) fn row_set_columns_from_table_factor_without_rows(
        &self,
        relation: &TableFactor,
    ) -> Result<Option<Vec<String>>> {
        if let Some(call) = json_set_returning_call(relation)? {
            let (alias_name, columns) = json_set_function_columns(&call)?;
            return Ok(Some(aliased_row_output_columns(&alias_name, &columns)));
        }
        if let TableFactor::UNNEST {
            alias,
            array_exprs,
            with_offset,
            with_offset_alias,
            with_ordinality,
        } = relation
        {
            if array_exprs.is_empty() {
                return Err(SqlError::InvalidSql(
                    "UNNEST expects at least one array argument".to_string(),
                ));
            }
            let alias_name = alias
                .as_ref()
                .map(|alias| alias.name.value.clone())
                .unwrap_or_else(|| "unnest".to_string());
            let source_columns = unnest_source_columns(
                array_exprs.len(),
                *with_offset,
                with_offset_alias.as_ref(),
                *with_ordinality,
            );
            let columns = table_alias_columns(
                "unnest",
                &alias_name,
                alias
                    .as_ref()
                    .map(|alias| alias.columns.as_slice())
                    .unwrap_or(&[]),
                &source_columns,
            )?;
            return Ok(Some(aliased_row_output_columns(&alias_name, &columns)));
        }

        let TableFactor::Table {
            name,
            alias,
            args,
            with_ordinality,
            ..
        } = relation
        else {
            return Ok(None);
        };
        // Keep schema-qualified function names in their logical catalog form.
        // Physical schema isolation applies to relations, never routines.
        if args
            .as_ref()
            .map(flashback::flashback_request)
            .transpose()?
            .flatten()
            .is_some()
        {
            // Historical columns depend on the rows; callers fall back to them.
            return Ok(None);
        }
        let table = if args.is_some() {
            normalize_object_name(&object_name(name)?)
        } else {
            relation_name(name)?
        };
        let table_alias = alias.as_ref();
        let alias_name = table_alias
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| table.rsplit('.').next().unwrap_or(&table).to_string());

        if let Some(args) = args {
            if is_generate_series_table_function(&table) {
                let columns =
                    generate_series_column_names(table_alias, &alias_name, *with_ordinality)?;
                return Ok(Some(aliased_row_output_columns(&alias_name, &columns)));
            }
            if crate::foreign_data::is_options_to_table_function(&table) {
                let mut source_columns = crate::foreign_data::OPTIONS_TO_TABLE_COLUMNS
                    .iter()
                    .map(|column| column.to_string())
                    .collect::<Vec<_>>();
                if *with_ordinality {
                    source_columns.push("ordinality".to_string());
                }
                let columns = table_alias_columns(
                    &table,
                    &alias_name,
                    table_alias
                        .map(|alias| alias.columns.as_slice())
                        .unwrap_or(&[]),
                    &source_columns,
                )?;
                return Ok(Some(aliased_row_output_columns(&alias_name, &columns)));
            }
            if is_pg_input_error_info_function(&table) {
                let mut source_columns = PG_INPUT_ERROR_INFO_COLUMNS
                    .iter()
                    .map(|column| column.to_string())
                    .collect::<Vec<_>>();
                if *with_ordinality {
                    source_columns.push("ordinality".to_string());
                }
                let columns = table_alias_columns(
                    &table,
                    &alias_name,
                    table_alias
                        .map(|alias| alias.columns.as_slice())
                        .unwrap_or(&[]),
                    &source_columns,
                )?;
                return Ok(Some(aliased_row_output_columns(&alias_name, &columns)));
            }
            if is_regexp_split_to_table_function(&table)
                || is_regexp_matches_table_function(&table)
                || is_generate_subscripts_table_function(&table)
                || is_scalar_text_search_table_function(&table)
                || crate::routine_calls::parse_ident_function(&table)
            {
                let mut source_columns = table_function_source_columns_for_alias(
                    table_alias,
                    &alias_name,
                    vec![table
                        .rsplit('.')
                        .next()
                        .unwrap_or(&table)
                        .to_ascii_lowercase()],
                );
                if *with_ordinality {
                    source_columns.push("ordinality".to_string());
                }
                let columns = table_alias_columns(
                    &table,
                    &alias_name,
                    table_alias
                        .map(|alias| alias.columns.as_slice())
                        .unwrap_or(&[]),
                    &source_columns,
                )?;
                return Ok(Some(aliased_row_output_columns(&alias_name, &columns)));
            }
            if table == crate::routine_srf_projection::ZIP_FUNCTION {
                let source_columns = (0..table_function_expr_args(args)?.len())
                    .map(crate::routine_srf_projection::zip_column)
                    .collect::<Vec<_>>();
                let columns = table_alias_columns(
                    &table,
                    &alias_name,
                    table_alias
                        .map(|alias| alias.columns.as_slice())
                        .unwrap_or(&[]),
                    &source_columns,
                )?;
                return Ok(Some(aliased_row_output_columns(&alias_name, &columns)));
            }
            if let Some(definition) = text_search_catalog_function_columns(&table) {
                let mut source_columns = definition
                    .iter()
                    .map(|(name, _)| name.to_string())
                    .collect::<Vec<_>>();
                if *with_ordinality {
                    source_columns.push("ordinality".to_string());
                }
                let columns = table_alias_columns(
                    &table,
                    &alias_name,
                    table_alias
                        .map(|alias| alias.columns.as_slice())
                        .unwrap_or(&[]),
                    &source_columns,
                )?;
                return Ok(Some(aliased_row_output_columns(&alias_name, &columns)));
            }
            if is_one_row_catalog_table_function(&table) {
                if *with_ordinality {
                    return Err(SqlError::Unsupported(format!(
                        "{table} WITH ORDINALITY is not supported"
                    )));
                }
                validate_zero_arg_table_function(&table, args)?;
                if let Some(source_columns) = virtual_table_columns(&table) {
                    let columns = table_alias_columns(
                        &table,
                        &alias_name,
                        table_alias
                            .map(|alias| alias.columns.as_slice())
                            .unwrap_or(&[]),
                        &source_columns,
                    )?;
                    return Ok(Some(aliased_row_output_columns(&alias_name, &columns)));
                }
                return Ok(None);
            }
            if let Some(routine) =
                resolve_routine_cached(self.db_ref(), RoutineKind::Function, &table)?
            {
                if !routine.schema.returns_set
                    && !routine.ir.params.iter().any(|param| {
                        matches!(param.mode, RoutineArgMode::Out | RoutineArgMode::InOut)
                    })
                {
                    return Err(SqlError::UnsupportedPlpgsqlFeature(format!(
                        "stored routine {} is not set-returning",
                        routine.schema.name
                    )));
                }
                if !routine.schema.language.eq_ignore_ascii_case("sql")
                    && (routine.schema.returns_set || self.routine_host.is_none())
                {
                    return Err(SqlError::UnsupportedPlpgsqlFeature(format!(
                        "set-returning {} routine {} is not implemented",
                        routine.schema.language, routine.schema.name
                    )));
                }
                let declared =
                    super::materialize::declared_table_function_columns(self.db_ref(), &table);
                let source_columns = if let Some(declared) = declared {
                    declared.into_iter().map(|(name, _)| name).collect()
                } else if routine.schema.return_type.eq_ignore_ascii_case("record") {
                    table_alias
                        .map(|alias| {
                            alias
                                .columns
                                .iter()
                                .map(|column| column.name.value.clone())
                                .collect::<Vec<_>>()
                        })
                        .filter(|columns| !columns.is_empty())
                        .unwrap_or_else(|| vec![alias_name.clone()])
                } else {
                    vec![table.rsplit('.').next().unwrap_or(&table).to_string()]
                };
                let columns = table_alias_columns(
                    &table,
                    &alias_name,
                    table_alias
                        .map(|alias| alias.columns.as_slice())
                        .unwrap_or(&[]),
                    &source_columns,
                )?;
                return Ok(Some(aliased_row_output_columns(&alias_name, &columns)));
            }
            let lower = table.to_ascii_lowercase();
            let partition_columns = match lower.strip_prefix("pg_catalog.").unwrap_or(&lower) {
                "pg_partition_tree" => Some(vec![
                    "relid".to_string(),
                    "parentrelid".to_string(),
                    "isleaf".to_string(),
                    "level".to_string(),
                ]),
                "pg_partition_ancestors" => Some(vec!["relid".to_string()]),
                _ => None,
            };
            if let Some(function_columns) = partition_columns {
                let source_columns = table_function_source_columns_for_alias(
                    table_alias,
                    &alias_name,
                    function_columns,
                );
                let columns = table_alias_columns(
                    &table,
                    &alias_name,
                    table_alias
                        .map(|alias| alias.columns.as_slice())
                        .unwrap_or(&[]),
                    &source_columns,
                )?;
                return Ok(Some(aliased_row_output_columns(&alias_name, &columns)));
            }
            if let Some(error) = crate::session::event_trigger_function_error(
                table.strip_prefix("pg_catalog.").unwrap_or(&table),
            ) {
                return Err(error);
            }
            return Err(SqlError::Unsupported(format!(
                "table function {table} is not supported"
            )));
        }

        if let Some(cte) = self.cte(&table) {
            let columns = table_alias_columns(
                &table,
                &alias_name,
                table_alias
                    .map(|alias| alias.columns.as_slice())
                    .unwrap_or(&[]),
                &cte.columns,
            )?;
            return Ok(Some(aliased_row_output_columns(&alias_name, &columns)));
        }

        if let Some(view) = load_view(self.db_ref(), &table)? {
            let source_columns = catalog_view_columns(&view)
                .into_iter()
                .map(|column| column.name)
                .collect::<Vec<_>>();
            let columns = table_alias_columns(
                &table,
                &alias_name,
                table_alias
                    .map(|alias| alias.columns.as_slice())
                    .unwrap_or(&[]),
                &source_columns,
            )?;
            return Ok(Some(aliased_row_output_columns(&alias_name, &columns)));
        }

        if is_bound_virtual_table(self.db_ref(), &table) {
            let Some(source_columns) = virtual_table_columns_for_empty_join(&table) else {
                return Ok(None);
            };
            let columns = table_alias_columns(
                &table,
                &alias_name,
                table_alias
                    .map(|alias| alias.columns.as_slice())
                    .unwrap_or(&[]),
                &source_columns,
            )?;
            return Ok(Some(aliased_row_output_columns(&alias_name, &columns)));
        }

        if load_sequence(self.db_ref(), &table)?.is_some() {
            let source_columns = vec![
                "last_value".to_string(),
                "log_cnt".to_string(),
                "is_called".to_string(),
            ];
            let columns = table_alias_columns(
                &table,
                &alias_name,
                table_alias
                    .map(|alias| alias.columns.as_slice())
                    .unwrap_or(&[]),
                &source_columns,
            )?;
            return Ok(Some(aliased_row_output_columns(&alias_name, &columns)));
        }

        let table = resolve_session_relation_name(self.db_ref(), &table)?;

        let schema = load_schema_shared(self.db_ref(), &table)?;
        if let Some(alias) = table_alias.filter(|alias| !alias.columns.is_empty()) {
            let fields = FieldRef::wildcard(schema.as_deref());
            let visible = fields
                .iter()
                .map(|field| field.name().to_string())
                .collect::<Vec<_>>();
            let columns = table_alias_columns(&table, &alias_name, &alias.columns, &visible)?;
            return Ok(Some(aliased_row_output_columns(&alias_name, &columns)));
        }
        Ok(Some(row_output_columns(
            &table,
            &alias_name,
            schema.as_deref(),
        )))
    }

    pub(crate) fn estimate_unnest_rows(&self, array_exprs: &[Expr]) -> Result<usize> {
        if array_exprs.iter().any(expr_contains_volatile_function) {
            return Ok(usize::MAX / 2);
        }
        let mut estimate = 0;
        for expr in array_exprs {
            match self
                .eval_select_constant_expr(expr)
                .and_then(unnest_values_from_sql)
            {
                Ok(values) => estimate = estimate.max(values.len()),
                Err(SqlError::Unsupported(_)) => return Ok(usize::MAX / 2),
                Err(error) => return Err(error),
            }
        }
        Ok(estimate)
    }

    /// Whether a join key is an integer (or NULL) on every row of its side.
    /// Integer keys hash exactly, so a hash join over them finds every pair
    /// the nested loop would; the full constraint is still checked for each
    /// candidate. A key computed from columns (`con.conkey[pos.n]`) counts
    /// when its values are integers; a key that fails to evaluate on some row
    /// is left to the nested loop, which reports that error in its own order.
    pub(crate) fn join_key_values_are_integers(&self, key: &Expr, set: &RowSet) -> bool {
        let is_integer = |value: &SqlValue| matches!(value, SqlValue::Int(_) | SqlValue::Null);
        let parts = match unwrap_nested_expr(key) {
            Expr::Identifier(ident) => Some(vec![ident.value.clone()]),
            Expr::CompoundIdentifier(parts) => {
                Some(parts.iter().map(|ident| ident.value.clone()).collect())
            }
            _ => None,
        };
        if let Some(parts) = parts {
            return set
                .rows
                .iter()
                .all(|row| is_integer(&slot_row_value_from_parts(&set.columns, row, &parts)));
        }
        let (scope, context) = self.bound_row_context(&set.columns);
        let bound = scope.bind(key);
        set.rows.iter().all(|row| {
            let value = match &bound {
                Some(bound) => bound.eval(&BoundExprFrame {
                    user_calls: &[],
                    db: self.db_ref(),
                    columns: BoundExprColumns::Values(row),
                    vars: &context.var_values,
                }),
                None => self.eval_slot_row_value(row, &context, key),
            };
            value.is_ok_and(|value| is_integer(&value))
        })
    }

    pub(crate) fn apply_inner_hash_join(
        &self,
        left: RowSet,
        right: RowSet,
        constraint: &JoinConstraint,
        left_key: &Expr,
        right_key: &Expr,
        key_types: HashJoinKeyTypes<'_>,
        kind: RowJoinKind,
    ) -> Result<RowSet> {
        let pg_type = key_types.key;
        // LEFT JOIN: a left row without a match keeps one NULL-extended row.
        let null_right =
            matches!(kind, RowJoinKind::Left).then(|| null_slot_row_for_columns(&right.columns));
        let mut right_by_key = BTreeMap::<String, Vec<usize>>::new();
        let (right_scope, right_context) = self.bound_row_context(&right.columns);
        let right_key_bound = right_scope.bind(right_key);
        for (right_idx, right_row) in right.rows.iter().enumerate() {
            if right_idx % 1024 == 0 {
                self.check_cancellation()?;
            }
            let value = match &right_key_bound {
                Some(bound) => bound.eval(&BoundExprFrame {
                    user_calls: &[],
                    db: self.db_ref(),
                    columns: BoundExprColumns::Values(right_row),
                    vars: &right_context.var_values,
                })?,
                None => self.eval_slot_row_value(right_row, &right_context, right_key)?,
            };
            let value = key_types.cast(value, key_types.right_cast_from)?;
            let key = match (pg_type, value) {
                (_, SqlValue::Null) => None,
                (Some(pg_type), value) => {
                    Some(pg_typed_index_label_for_db(self.db_ref(), pg_type, &value)?)
                }
                (None, value) => join_key_value(value),
            };
            if let Some(key) = key {
                right_by_key.entry(key).or_default().push(right_idx);
            }
        }

        let mut rows = Vec::new();
        let mut candidate_pairs = 0_usize;
        let prepared = self.prepare_join_constraint(&left.columns, &right.columns, constraint);
        let (left_scope, left_context) = self.bound_row_context(&left.columns);
        let left_key_bound = left_scope.bind(left_key);
        for (left_idx, left_row) in left.rows.iter().enumerate() {
            if left_idx % 128 == 0 {
                self.check_cancellation()?;
            }
            let value = match &left_key_bound {
                Some(bound) => bound.eval(&BoundExprFrame {
                    user_calls: &[],
                    db: self.db_ref(),
                    columns: BoundExprColumns::Values(left_row),
                    vars: &left_context.var_values,
                })?,
                None => self.eval_slot_row_value(left_row, &left_context, left_key)?,
            };
            let value = key_types.cast(value, key_types.left_cast_from)?;
            let key = match (pg_type, value) {
                (_, SqlValue::Null) => None,
                (Some(pg_type), value) => {
                    Some(pg_typed_index_label_for_db(self.db_ref(), pg_type, &value)?)
                }
                (None, value) => join_key_value(value),
            };
            let matches = key
                .and_then(|key| right_by_key.get(&key))
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            candidate_pairs = candidate_pairs.saturating_add(matches.len());
            let mut matched_left = false;
            for right_idx in matches {
                let right_row = &right.rows[*right_idx];
                let typed_equality_is_complete = pg_type.is_some()
                    && matches!(
                        constraint,
                        JoinConstraint::On(Expr::BinaryOp {
                            op: BinaryOperator::Eq,
                            ..
                        })
                    );
                if typed_equality_is_complete
                    || self.prepared_join_constraint_matches(
                        &prepared,
                        left_row,
                        &left.columns,
                        right_row,
                        &right.columns,
                        constraint,
                    )?
                {
                    matched_left = true;
                    rows.push(materialize_join_row(
                        left_row,
                        &left.columns,
                        right_row,
                        &right.columns,
                    )?);
                }
            }
            if let (false, Some(null_right)) = (matched_left, null_right.as_ref()) {
                rows.push(materialize_join_row(
                    left_row,
                    &left.columns,
                    null_right,
                    &right.columns,
                )?);
            }
        }

        let mut columns = left.columns;
        for column in right.columns {
            if !columns.iter().any(|existing| existing == &column) {
                columns.push(column);
            }
        }
        sql_profile_join_rows(&rows, candidate_pairs);
        Ok(RowSet { rows, columns })
    }

    pub(crate) fn prepare_dynamic_record_lookup(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        selection: &Expr,
        available_columns: &[String],
    ) -> Result<Option<PreparedDynamicRecordLookup>> {
        let (scope, context) = self.bound_row_context(available_columns);
        // Typed primary keys can have legacy physical record IDs. The regular
        // PK path performs the compatibility scan; the prepared point path
        // intentionally falls back rather than probing only the new identity.
        if let Some(schema) = schema.filter(|schema| !primary_key_requires_typed_identity(schema)) {
            let primary_key_columns = primary_key_columns_for_schema(schema);
            if !primary_key_columns.is_empty() {
                let primary_key_fields = primary_key_columns
                    .iter()
                    .cloned()
                    .map(|column| IndexField::MetadataPath(vec![column]))
                    .collect::<Vec<_>>();
                if let Some(values) = self.prepare_dynamic_index_prefix(
                    selection,
                    table,
                    alias,
                    Some(schema),
                    &primary_key_fields,
                    &scope,
                )? {
                    if values.len() == primary_key_columns.len() {
                        let covered_terms = lookup_covered_terms(&values);
                        return Ok(Some(PreparedDynamicRecordLookup::PrimaryKeyExact {
                            schema: schema.clone(),
                            columns: primary_key_columns,
                            values,
                            covered_terms,
                            context,
                        }));
                    }
                }
            }
        }

        let primary_key_index_name = schema.map(TableSchema::primary_key_constraint_name);
        let mut best: Option<PreparedDynamicRecordLookup> = None;
        for index in sql_index_definitions_for_collection(self.db_ref(), table)
            .into_iter()
            .filter(|index| {
                index.kind == IndexKind::BTree
                    && primary_key_index_name
                        .as_ref()
                        .is_none_or(|name| !index.name.eq_ignore_ascii_case(name))
            })
        {
            let Some(prefix) = self.prepare_dynamic_index_prefix(
                selection,
                table,
                alias,
                schema,
                &index.fields,
                &scope,
            )?
            else {
                continue;
            };
            if prefix.is_empty() {
                continue;
            }
            if let Some(next_field) = index.fields.get(prefix.len()) {
                if self.dynamic_range_bound_expr_available(
                    selection, table, alias, schema, next_field, &scope,
                )? {
                    continue;
                }
            }
            let replace = best
                .as_ref()
                .is_none_or(|existing| prefix.len() > existing.prefix_len());
            if replace {
                let covered_terms = lookup_covered_terms(&prefix);
                best = Some(PreparedDynamicRecordLookup::IndexPrefix {
                    schema: schema.cloned(),
                    index,
                    prefix,
                    covered_terms,
                    context: context.clone(),
                });
            }
        }
        Ok(best)
    }

    pub(crate) fn prepare_dynamic_index_prefix(
        &self,
        selection: &Expr,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        fields: &[IndexField],
        scope: &BoundExprScope,
    ) -> Result<Option<Vec<PreparedDynamicBoundExpr>>> {
        let mut prefix = Vec::new();
        for field in fields {
            // A join probe evaluates its bound per outer row and treats the
            // result as the answer, without the text check single-table
            // probes make (`case_mapped_probe_value_is_text`). Keep
            // `upper(col)`/`lower(col)` keys out of join probes.
            if matches!(
                field,
                IndexField::Upper(_)
                    | IndexField::Lower(_)
                    | IndexField::OracleUpperV1(_)
                    | IndexField::OracleUpperNationalV1(_)
                    | IndexField::OracleLowerV1(_)
                    | IndexField::OracleLowerNationalV1(_)
            ) {
                break;
            }
            let Some(bound) =
                self.dynamic_equality_bound_expr(selection, table, alias, schema, field, scope)?
            else {
                break;
            };
            prefix.push(bound);
        }
        Ok((!prefix.is_empty()).then_some(prefix))
    }

    pub(crate) fn dynamic_equality_bound_expr(
        &self,
        selection: &Expr,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        field: &IndexField,
        scope: &BoundExprScope,
    ) -> Result<Option<PreparedDynamicBoundExpr>> {
        for (term_idx, term) in and_terms(selection).into_iter().enumerate() {
            let Expr::BinaryOp {
                left,
                op: BinaryOperator::Eq,
                right,
            } = term
            else {
                continue;
            };
            if self.expr_matches_table_index_field(left, table, alias, schema, field)?
                && !self.expr_references_table(right, table, alias, schema)?
                && index_probe_type_is_exact(
                    index_field_pg_type(schema, field),
                    scope.known_expr_type(right),
                )
            {
                if let Some(bound) = scope.bind(right) {
                    return Ok(Some(PreparedDynamicBoundExpr {
                        expr: bound,
                        term_idx,
                    }));
                }
            }
            if self.expr_matches_table_index_field(right, table, alias, schema, field)?
                && !self.expr_references_table(left, table, alias, schema)?
                && index_probe_type_is_exact(
                    index_field_pg_type(schema, field),
                    scope.known_expr_type(left),
                )
            {
                if let Some(bound) = scope.bind(left) {
                    return Ok(Some(PreparedDynamicBoundExpr {
                        expr: bound,
                        term_idx,
                    }));
                }
            }
        }
        Ok(None)
    }

    pub(crate) fn dynamic_range_bound_expr_available(
        &self,
        selection: &Expr,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        field: &IndexField,
        scope: &BoundExprScope,
    ) -> Result<bool> {
        for term in and_terms(selection) {
            let Expr::BinaryOp { left, op, right } = term else {
                continue;
            };
            if !matches!(
                op,
                BinaryOperator::Gt
                    | BinaryOperator::GtEq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
            ) {
                continue;
            }
            if self.expr_matches_table_index_field(left, table, alias, schema, field)?
                && !self.expr_references_table(right, table, alias, schema)?
                && scope.bind(right).is_some()
            {
                return Ok(true);
            }
            if self.expr_matches_table_index_field(right, table, alias, schema, field)?
                && !self.expr_references_table(left, table, alias, schema)?
                && scope.bind(left).is_some()
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(crate) fn prepared_dynamic_record_ids(
        &self,
        table: &str,
        lookup: &PreparedDynamicRecordLookup,
        row: &SlotRow,
    ) -> Result<Rc<[String]>> {
        match lookup {
            PreparedDynamicRecordLookup::PrimaryKeyExact { .. } => Ok(Rc::from(
                self.prepared_dynamic_primary_key_record_id(table, lookup, row)?
                    .into_iter()
                    .collect::<Vec<String>>(),
            )),
            PreparedDynamicRecordLookup::IndexPrefix {
                schema,
                index,
                prefix,
                context,
                ..
            } => {
                let mut values = Vec::with_capacity(prefix.len());
                for expr in prefix {
                    let value = expr.expr.eval(&BoundExprFrame {
                        user_calls: &[],
                        db: self.db_ref(),
                        columns: BoundExprColumns::Values(row),
                        vars: &context.var_values,
                    })?;
                    if matches!(value, SqlValue::Null) {
                        return Ok(Rc::from(Vec::<String>::new()));
                    }
                    values.push(value);
                }
                // Prepared join probes need the same typed encoding as
                // ordinary predicates and index writes. Raw numeric/date
                // strings do not match their canonical typed index labels.
                let prefix = values
                    .into_iter()
                    .zip(&index.fields)
                    .map(|(value, field)| {
                        let value = index_value_from_sql(value)?;
                        match schema {
                            Some(schema) => typed_index_predicate_value(schema, field, value),
                            None => Ok(value),
                        }
                    })
                    .collect::<Result<Vec<_>>>()?;
                if sql_trace_flags().plan {
                    eprintln!(
                        "bicdb_trace_plan prepared_index_lookup table={} index={} prefix={:?}",
                        table, index.name, prefix
                    );
                }
                let ids = self.lookup_index_cached(&index.name, prefix.as_slice())?;
                self.record_ids_with_pending_index_lookup_candidates(
                    table,
                    index,
                    prefix.as_slice(),
                    ids,
                )
            }
        }
    }

    pub(crate) fn prepared_dynamic_primary_key_record_id(
        &self,
        table: &str,
        lookup: &PreparedDynamicRecordLookup,
        row: &SlotRow,
    ) -> Result<Option<String>> {
        let PreparedDynamicRecordLookup::PrimaryKeyExact {
            schema,
            columns,
            values,
            context,
            ..
        } = lookup
        else {
            return Ok(None);
        };
        let mut sql_values = Vec::with_capacity(values.len());
        for expr in values {
            let value = expr.expr.eval(&BoundExprFrame {
                user_calls: &[],
                db: self.db_ref(),
                columns: BoundExprColumns::Values(row),
                vars: &context.var_values,
            })?;
            if matches!(value, SqlValue::Null) {
                return Ok(None);
            }
            sql_values.push(value);
        }
        let record_id = record_id_from_column_values(table, schema, columns, &sql_values)?;
        if sql_trace_flags().plan {
            eprintln!(
                "bicdb_trace_plan prepared_primary_key_lookup table={} matched_columns=all",
                table
            );
        }
        Ok(Some(record_id))
    }

    /// Bound-plan cache fast path for single-table full-primary-key point
    /// lookups (`SELECT cols FROM t WHERE pk = <expr> [AND ...]`). Returns
    /// `Some(result)` only when the cached/prepared lookup reproduces the fused
    /// `execute_row_query` path exactly; otherwise returns `None` so the caller
    /// falls through to the unchanged path. Only ever called when the
    /// `BICDB_PLAN_CACHE` gate is on.
    ///
    /// Scope (deliberately narrow — every excluded shape falls back to the
    /// fused oracle, never to a guessed result):
    /// * single table, no joins, no correlated outer row;
    /// * none of DISTINCT/TOP/INTO/LATERAL/PREWHERE/CLUSTER/DISTRIBUTE/SORT/
    ///   HAVING/WINDOW/QUALIFY/VALUE-TABLE/CONNECT BY, no GROUP BY, no aggregates;
    /// * a real user table with a schema (not a CTE/view/virtual/sequence);
    /// * the predicate is exactly the conjunction of equalities binding every
    ///   primary-key column (`PrimaryKeyExact` covering all AND-terms). Secondary
    ///   / composite *index* prefixes are intentionally excluded: their validity
    ///   would depend on the index catalog, which (unlike the table schema) does
    ///   not bump `SCHEMA_COLLECTION`'s generation, so they cannot be safely
    ///   invalidated here.
    pub(crate) fn try_cached_point_lookup_select(
        &self,
        from: &TableWithJoins,
        select: &Select,
        query: &Query,
    ) -> Result<Option<SqlResult>> {
        // Cheap AST shape gate. These rejections are not cached (the checks are
        // trivial) and simply fall through to the existing path.
        if !from.joins.is_empty()
            || self.outer_row.is_some()
            || select.distinct.is_some()
            || select.top.is_some()
            || select.into.is_some()
            || select.exclude.is_some()
            || select.select_modifiers.is_some()
            || !select.optimizer_hints.is_empty()
            || !matches!(select.flavor, SelectFlavor::Standard)
            || !select.lateral_views.is_empty()
            || select.prewhere.is_some()
            || !select.cluster_by.is_empty()
            || !select.distribute_by.is_empty()
            || !select.sort_by.is_empty()
            || select.having.is_some()
            || !select.named_window.is_empty()
            || select.qualify.is_some()
            || select.value_table_mode.is_some()
            || !select.connect_by.is_empty()
            || has_group_by(select)?
            || has_aggregates(&select.projection)
        {
            return Ok(None);
        }
        let Some(selection) = select.selection.as_ref() else {
            return Ok(None);
        };
        let TableFactor::Table {
            name,
            alias,
            args: None,
            ..
        } = &from.relation
        else {
            return Ok(None);
        };

        let db = self.db_ref();

        // Routine-IR-owned node: the plan is keyed by the node itself. The
        // IR fixes both the statement text and the variable name shape, and
        // the generation covers recompiles and DDL.
        if ir_plan_cache::enabled()
            && self.ir_owned_statement
            && self.ctes.is_empty()
            && crate::eval::can_memoize_routine_node(query as *const Query as usize)
        {
            if let Some((generation, ir)) = self.routine_ir.and(crate::eval::expr_type_scope()) {
                let key = (
                    db.instance_id(),
                    generation,
                    ir,
                    query as *const Query as usize,
                );
                if let Some(entry) = sql_plan_node_cache_get(key) {
                    return match entry.plan.as_ref() {
                        Some(template) => self
                            .execute_cached_point_lookup(template, select, query)
                            .map(Some),
                        None => Ok(None),
                    };
                }
                let entry =
                    self.build_point_lookup_entry(name, alias.as_ref(), selection, select, query)?;
                let result = match entry.plan.as_ref() {
                    Some(template) => {
                        Some(self.execute_cached_point_lookup(template, select, query)?)
                    }
                    None => None,
                };
                sql_plan_node_cache_set(key, entry);
                return Ok(result);
            }
        }
        if !plan_cache::enabled() {
            return Ok(None);
        }
        let sql = crate::sql_text::sql_key(query);

        // Cache probe, validated against the current schema generation (handled in
        // `sql_plan_cache_get`) and the current routine-variable name shape.
        if let Some(entry) = sql_plan_cache_get(db, &sql) {
            if self.routine_var_names_match(&entry.var_names) {
                return match entry.plan.as_ref() {
                    Some(template) => self
                        .execute_cached_point_lookup(template, select, query)
                        .map(Some),
                    None => Ok(None),
                };
            }
        }

        // Miss (or stale var shape): plan once, classify, cache the verdict.
        let entry =
            self.build_point_lookup_entry(name, alias.as_ref(), selection, select, query)?;
        let result = match entry.plan.as_ref() {
            Some(template) => Some(self.execute_cached_point_lookup(template, select, query)?),
            None => None,
        };
        sql_plan_cache_set(db, &sql, entry);
        Ok(result)
    }

    /// Whether the current routine variables present the same ordered raw-name
    /// list a cached plan was built against (so its `VarId`s still bind to the
    /// same variables). Compared by raw name in `BTreeMap` order, which is exactly
    /// what determines the `VarId` assignment.
    pub(crate) fn routine_var_names_match(&self, names: &[String]) -> bool {
        self.routine_vars.len() == names.len()
            && self
                .routine_vars
                .keys()
                .zip(names)
                .all(|(key, name)| key == name)
    }

    /// The IR-node key for a routine-owned statement node (`None` when the
    /// statement is not IR-owned, a CTE is in scope, or no routine runs).
    pub(crate) fn ir_plan_node_key(&self, node: usize) -> Option<(u64, u64, usize, usize)> {
        if !(self.ir_owned_statement
            && self.ctes.is_empty()
            && crate::eval::can_memoize_routine_node(node))
        {
            return None;
        }
        self.routine_ir?;
        let (generation, ir) = crate::eval::expr_type_scope()?;
        let db = self.db_ref();
        Some((db.instance_id(), generation, ir, node))
    }

    /// The UPDATE analogue of `build_point_lookup_entry`: `Some` only when the
    /// WHERE is exactly a full primary-key equality the prepared lookup
    /// covers with no residual term, so the located row set is the fused
    /// path's and the per-row predicate re-check is redundant.
    pub(crate) fn build_update_point_template(
        &self,
        table: &str,
        alias: &str,
        schema: &TableSchema,
        selection: &Expr,
        outer_columns: &[String],
    ) -> Result<Option<UpdatePointTemplate>> {
        let prepared = self.prepare_dynamic_record_lookup(
            table,
            alias,
            Some(schema),
            selection,
            outer_columns,
        )?;
        let Some(PreparedDynamicRecordLookup::PrimaryKeyExact {
            columns,
            values,
            covered_terms,
            ..
        }) = prepared
        else {
            return Ok(None);
        };
        if covered_terms.len() != and_terms(selection).len() {
            return Ok(None);
        }
        Ok(Some(UpdatePointTemplate {
            pk_columns: columns,
            key_exprs: values.into_iter().map(|value| value.expr).collect(),
            outer_columns: outer_columns.to_vec(),
        }))
    }

    /// The record id an UPDATE point template addresses with this call's
    /// variable values; `None` when a key value is NULL (matches no row).
    pub(crate) fn update_point_record_id(
        &self,
        template: &UpdatePointTemplate,
        table: &str,
        schema: &TableSchema,
    ) -> Result<Option<String>> {
        let empty_row: SlotRow = Vec::new();
        self.update_point_record_id_for_row(template, table, schema, &empty_row)
    }

    /// `update_point_record_id` with an outer (FROM) row supplying the column
    /// references; the caller has checked the row's layout is the template's.
    pub(crate) fn update_point_record_id_for_row(
        &self,
        template: &UpdatePointTemplate,
        table: &str,
        schema: &TableSchema,
        outer_row: &SlotRow,
    ) -> Result<Option<String>> {
        let (_, context) = self.bound_row_context(&template.outer_columns);
        let mut key_values = Vec::with_capacity(template.key_exprs.len());
        for expr in &template.key_exprs {
            let value = expr.eval(&BoundExprFrame {
                user_calls: &[],
                db: self.db_ref(),
                columns: BoundExprColumns::Values(outer_row),
                vars: &context.var_values,
            })?;
            if matches!(value, SqlValue::Null) {
                return Ok(None);
            }
            key_values.push(value);
        }
        record_id_from_column_values(table, schema, &template.pk_columns, &key_values).map(Some)
    }

    /// Plan and classify a single-table point lookup for the bound-plan cache.
    /// Returns a `CachedPointLookup` whose `plan` is `Some` only for the exact
    /// full-primary-key shape the fused path reproduces, else `None`.
    pub(crate) fn build_point_lookup_entry(
        &self,
        name: &ObjectName,
        alias: Option<&TableAlias>,
        selection: &Expr,
        select: &Select,
        query: &Query,
    ) -> Result<CachedPointLookup> {
        let var_names: Rc<[String]> = self.routine_vars.keys().cloned().collect::<Vec<_>>().into();
        let not_cacheable = CachedPointLookup {
            var_names: var_names.clone(),
            plan: None,
        };

        let collection = relation_name(name)?;
        // Relation kinds the fused single-table path handles specially: defer to
        // it (a CTE may even shadow a real table of the same name).
        if self.cte(&collection).is_some()
            || is_virtual_table(&collection)
            || load_view(self.db_ref(), &collection)?.is_some()
            || load_sequence(self.db_ref(), &collection)?.is_some()
        {
            return Ok(not_cacheable);
        }
        // Mirror `execute_row_query`'s encrypted-predicate rejection so error
        // behavior is identical for the shapes we take over.
        self.reject_encrypted_predicates(&collection, Some(selection))?;

        let alias_name = alias
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| {
                collection
                    .rsplit('.')
                    .next()
                    .unwrap_or(&collection)
                    .to_string()
            });
        let table = resolve_session_relation_name(self.db_ref(), &collection)?;
        let Some(schema) = load_schema(self.db_ref(), &table)? else {
            return Ok(not_cacheable);
        };

        // Plan with no outer-row columns available: the predicate's value side may
        // reference only routine variables / literals (correlated/outer-row cases
        // were already excluded above). A non-bindable side yields `None` here and
        // falls back.
        let prepared =
            self.prepare_dynamic_record_lookup(&table, &alias_name, Some(&schema), selection, &[])?;
        let Some(PreparedDynamicRecordLookup::PrimaryKeyExact {
            columns,
            values,
            covered_terms,
            ..
        }) = prepared
        else {
            return Ok(not_cacheable);
        };
        // The primary-key equalities must cover the WHOLE predicate, so the single
        // fetched record is exactly the fused path's result set (no residual
        // predicate the prepared lookup would not apply). `covered_terms` are
        // distinct indices in `0..len`, so an equal count means full coverage.
        if covered_terms.len() != and_terms(selection).len() {
            return Ok(not_cacheable);
        }

        // Convert only the referenced fields (fixed per plan: the statement
        // node or text is the key); the column list comes from the same list
        // so slots and names align.
        let mut fields = FieldRef::wildcard(Some(&schema));
        let needed_columns = referenced_column_names(select, query);
        retain_referenced_fields(&mut fields, needed_columns.as_ref(), &table, &alias_name);
        let output_columns = row_output_columns_from_fields(&table, &alias_name, &fields);
        let template = PointLookupTemplate {
            table,
            alias: alias_name,
            pk_columns: columns,
            key_exprs: values.into_iter().map(|value| value.expr).collect(),
            schema,
            fields,
            output_columns,
        };
        Ok(CachedPointLookup {
            var_names,
            plan: Some(Rc::new(template)),
        })
    }

    /// Execute a cached point-lookup plan with this call's variable values,
    /// reproducing the fused `execute_row_query` tail (fetch -> materialize ->
    /// filter -> order -> limit -> project) exactly.
    /// Statement-level eligibility for the cell-row read path on `table`:
    /// enabled, no RLS filter for `action`, and no collection policy while a
    /// security context is active (policies filter and project parsed records).
    pub(crate) fn cell_rows_eligible(
        &self,
        table: &str,
        schema: &TableSchema,
        action: PolicyAction,
    ) -> Result<bool> {
        if !cell_rows_enabled() {
            return Ok(false);
        }
        if self.security_context.is_some() && self.db_ref().collection_has_policy(table)? {
            return Ok(false);
        }
        Ok(matches!(
            prepare_rls_with_schema(
                self.db_ref(),
                table,
                action,
                Some(schema),
                &self.session_gucs,
                self.security_context.as_ref(),
                false,
            )?,
            PreparedRls::Allow
        ))
    }

    /// Visible rows by primary key without parsing their JSON (pending writes
    /// overlaid), transactional or not.
    pub(crate) fn visible_rows_for_pks(
        &self,
        table: &str,
        pks: &[String],
    ) -> Result<Vec<Option<VisibleRow>>> {
        match self.tx {
            Some(tx) => tx.get_stored_by_pks(table, pks).map_err(SqlError::from),
            None => pks
                .iter()
                .map(|pk| self.db_ref().get_stored(table, pk).map_err(SqlError::from))
                .collect(),
        }
    }

    /// Slot rows for visible rows: from borrowed cells when every field can be
    /// read that way, through the `Record` form for that row otherwise. Also
    /// returns the ids of the present rows, in order (for system columns).
    pub(crate) fn slot_rows_from_visible(
        &self,
        table: &str,
        alias: &str,
        fields: &[FieldRef],
        visible: &[Option<VisibleRow>],
        collect_ids: bool,
    ) -> Result<(Vec<SlotRow>, Vec<String>)> {
        let mut rows = Vec::with_capacity(visible.len());
        let mut ids = Vec::with_capacity(if collect_ids { visible.len() } else { 0 });
        let mut cells: bicdb_core::CellRow<'_> = Vec::with_capacity(32);
        let mut plan: Option<CellPlan> = None;
        for (idx, row) in visible.iter().enumerate() {
            if idx % 1024 == 0 {
                self.check_cancellation()?;
            }
            let Some(row) = row else {
                continue;
            };
            if collect_ids {
                ids.push(row.id().to_string());
            }
            #[cfg(test)]
            SQL_SLOT_ROW_FIELDS.with(|count| *count.borrow_mut() += fields.len());
            let slot = match row {
                VisibleRow::Stored(stored) => {
                    let fast = if stored.cells_into(&mut cells) {
                        slot_row_from_cells(table, alias, fields, stored, &cells, &mut plan)
                    } else {
                        None
                    };
                    match fast {
                        Some(slot) => {
                            #[cfg(test)]
                            SQL_CELL_ROWS_FAST.with(|calls| *calls.borrow_mut() += 1);
                            slot
                        }
                        None => {
                            #[cfg(test)]
                            SQL_CELL_ROWS_FALLBACK.with(|calls| *calls.borrow_mut() += 1);
                            let record = stored.to_record().map_err(SqlError::from)?;
                            slot_row_from_record_fields(table, alias, fields, &record)?
                        }
                    }
                }
                VisibleRow::Pending(record) => {
                    #[cfg(test)]
                    SQL_CELL_ROWS_FALLBACK.with(|calls| *calls.borrow_mut() += 1);
                    slot_row_from_record_fields(table, alias, fields, record)?
                }
            };
            rows.push(slot);
        }
        Ok((rows, ids))
    }

    /// The index-located row set of `table` for `selection` through the cell
    /// path; `None` when the statement does not qualify or needs a full scan.
    fn cell_row_set_for_selection(
        &self,
        table: &str,
        alias: &str,
        schema: &TableSchema,
        selection: Option<&Expr>,
        needed_columns: Option<&ReferencedColumns>,
    ) -> Result<Option<RowSet>> {
        if !self.cell_rows_eligible(table, schema, PolicyAction::Select)? {
            return Ok(None);
        }
        let has_pending = self.tx.is_some_and(|tx| tx.has_pending_writes(table));
        let visible: Vec<Option<VisibleRow>> = if has_pending {
            // Pending writes: the id resolver merges this transaction's own
            // candidates; the pk fetch overlays them per key.
            let Some(ids) =
                self.indexed_record_ids_for_table_selection(table, alias, Some(schema), selection)?
            else {
                return Ok(None);
            };
            sql_profile_index_lookup();
            self.visible_rows_for_pks(table, &ids)?
        } else {
            let Some(locators) = self.indexed_record_locators_for_table_selection(
                table,
                alias,
                Some(schema),
                selection,
            )?
            else {
                return Ok(None);
            };
            sql_profile_index_lookup();
            match locators {
                RecordLocators::Pks(pks) => self.visible_rows_for_pks(table, &pks)?,
                RecordLocators::Rowids(rowids) => {
                    let stored = match self.tx {
                        Some(tx) => tx.get_stored_by_rowids(table, &rowids),
                        None => self.db_ref().get_stored_by_rowids(table, &rowids),
                    }
                    .map_err(SqlError::from)?;
                    let mut visible = stored
                        .into_iter()
                        .map(|stored| stored.map(VisibleRow::Stored))
                        .collect::<Vec<_>>();
                    // Same record-id order as the pk path and table scans; see
                    // `indexed_records_for_table_selection`.
                    fn id(row: &Option<VisibleRow>) -> Option<&str> {
                        row.as_ref().map(VisibleRow::id)
                    }
                    if !visible.is_sorted_by(|left, right| id(left) <= id(right)) {
                        visible.sort_by(|left, right| id(left).cmp(&id(right)));
                    }
                    visible
                }
            }
        };
        let mut fields = FieldRef::wildcard(Some(schema));
        retain_referenced_fields(&mut fields, needed_columns, table, alias);
        let mut columns = row_output_columns_from_fields(table, alias, &fields);
        columns.extend(postgres_system_output_columns(table, alias));
        let (mut rows, ids) = self.slot_rows_from_visible(table, alias, &fields, &visible, true)?;
        let system_metadata = self.postgres_system_metadata_batch(table, &ids)?;
        for (row, metadata) in rows.iter_mut().zip(system_metadata) {
            row.extend(self.postgres_system_values(table, alias, Some(schema), metadata));
        }
        sql_profile_sql_rows_materialized(&rows);
        Ok(Some(RowSet { rows, columns }))
    }

    /// Routine-owned two-relation SELECT through the per-IR-node point-join
    /// template: `None` when the shape or the tables decline it (the generic
    /// join path runs). `from` is the normalized single `TableWithJoins`.
    pub(crate) fn try_cached_point_join_select(
        &self,
        from: &TableWithJoins,
        select: &Select,
        query: &Query,
    ) -> Result<Option<SqlResult>> {
        if from.joins.len() != 1
            || self.outer_row.is_some()
            || select.distinct.is_some()
            || select.top.is_some()
            || select.into.is_some()
            || select.exclude.is_some()
            || select.select_modifiers.is_some()
            || !select.optimizer_hints.is_empty()
            || !matches!(select.flavor, SelectFlavor::Standard)
            || !select.lateral_views.is_empty()
            || select.prewhere.is_some()
            || !select.cluster_by.is_empty()
            || !select.distribute_by.is_empty()
            || !select.sort_by.is_empty()
            || select.having.is_some()
            || !select.named_window.is_empty()
            || select.qualify.is_some()
            || select.value_table_mode.is_some()
            || !select.connect_by.is_empty()
            || has_group_by(select)?
            || has_aggregates(&select.projection)
        {
            return Ok(None);
        }
        let Some(key) = self.ir_plan_node_key(query as *const Query as usize) else {
            return Ok(None);
        };
        let template = match sql_join_plan_node_cache_get(key) {
            Some(entry) => entry,
            None => {
                let built = self
                    .build_point_join_template(from, select, query)?
                    .map(Rc::new);
                sql_join_plan_node_cache_set(key, built.clone());
                built
            }
        };
        match template {
            Some(template) => self
                .execute_cached_point_join(&template, select, query)
                .map(Some),
            None => Ok(None),
        }
    }

    /// The rows of one point-lookup template for this call: key expressions
    /// evaluated over `outer_row` (the left row of a point join, empty for a
    /// single-table lookup) and the routine variables, then the visible row
    /// as a slot row over the template's fields. Zero or one row.
    pub(crate) fn point_lookup_rows(
        &self,
        template: &PointLookupTemplate,
        outer_row: &SlotRow,
        var_values: &[SqlValue],
    ) -> Result<Vec<SlotRow>> {
        let mut key_values = Vec::with_capacity(template.key_exprs.len());
        let mut any_null = false;
        for expr in &template.key_exprs {
            let value = expr.eval(&BoundExprFrame {
                user_calls: &[],
                db: self.db_ref(),
                columns: BoundExprColumns::Values(outer_row),
                vars: var_values,
            })?;
            if matches!(value, SqlValue::Null) {
                // A NULL key matches no row (the fused PK path returns 0 rows too).
                any_null = true;
                break;
            }
            key_values.push(value);
        }
        let ids: Vec<String> = if any_null {
            Vec::new()
        } else {
            vec![record_id_from_column_values(
                &template.table,
                &template.schema,
                &template.pk_columns,
                &key_values,
            )?]
        };
        // Mirror the fused `indexed_records_for_table_selection` profiling signal
        // so introspection/tests observe an index lookup, not a full scan.
        sql_profile_index_lookup();
        crate::plan_diagnostics::record_route_decision(
            &template.table,
            crate::plan_diagnostics::PlanSignature {
                kind: "PrimaryKeyLookup",
                index: None,
                prefix_len: template.pk_columns.len(),
            },
            Vec::new(),
            ids.len(),
        );
        let fields = &template.fields;
        if self.cell_rows_eligible(&template.table, &template.schema, PolicyAction::Select)? {
            // Cell path: the visible row without its JSON parsed, cells
            // borrowed from the text, slot row built directly.
            let visible = self.visible_rows_for_pks(&template.table, &ids)?;
            let (rows, _) = self.slot_rows_from_visible(
                &template.table,
                &template.alias,
                fields,
                &visible,
                false,
            )?;
            sql_profile_sql_rows_materialized(&rows);
            Ok(rows)
        } else {
            let records =
                self.records_for_ids_with_schema(&template.table, &ids, Some(&template.schema))?;
            sql_profile_records_materialized(&records);
            let mut rows = Vec::with_capacity(records.len());
            for (idx, record) in records.iter().enumerate() {
                if idx % 1024 == 0 {
                    self.check_cancellation()?;
                }
                rows.push(slot_row_from_record_fields(
                    &template.table,
                    &template.alias,
                    fields,
                    record,
                )?);
            }
            Ok(rows)
        }
    }

    /// One relation of a point join as a lookup template, or `None` when the
    /// relation is not a plain table or the terms do not pin its whole
    /// primary key (given `available_columns`, the left row's layout).
    fn point_join_relation_template(
        &self,
        relation: &TableFactor,
        combined: &Expr,
        available_columns: &[String],
        select: &Select,
        query: &Query,
    ) -> Result<Option<(PointLookupTemplate, BTreeSet<usize>)>> {
        let TableFactor::Table {
            name,
            alias,
            args: None,
            ..
        } = relation
        else {
            return Ok(None);
        };
        let collection = relation_name(name)?;
        if self.cte(&collection).is_some()
            || is_virtual_table(&collection)
            || load_view(self.db_ref(), &collection)?.is_some()
            || load_sequence(self.db_ref(), &collection)?.is_some()
        {
            return Ok(None);
        }
        self.reject_encrypted_predicates(&collection, Some(combined))?;
        let alias_name = alias
            .as_ref()
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| {
                collection
                    .rsplit('.')
                    .next()
                    .unwrap_or(&collection)
                    .to_string()
            });
        let table = resolve_session_relation_name(self.db_ref(), &collection)?;
        let Some(schema) = load_schema(self.db_ref(), &table)? else {
            return Ok(None);
        };
        let prepared = self.prepare_dynamic_record_lookup(
            &table,
            &alias_name,
            Some(&schema),
            combined,
            available_columns,
        )?;
        let Some(PreparedDynamicRecordLookup::PrimaryKeyExact {
            columns,
            values,
            covered_terms,
            ..
        }) = prepared
        else {
            return Ok(None);
        };
        let mut fields = FieldRef::wildcard(Some(&schema));
        let needed_columns = referenced_column_names(select, query);
        retain_referenced_fields(&mut fields, needed_columns.as_ref(), &table, &alias_name);
        let output_columns = row_output_columns_from_fields(&table, &alias_name, &fields);
        Ok(Some((
            PointLookupTemplate {
                table,
                alias: alias_name,
                pk_columns: columns,
                key_exprs: values.into_iter().map(|value| value.expr).collect(),
                schema,
                fields,
                output_columns,
            },
            covered_terms,
        )))
    }

    /// Plan a two-relation inner join (comma or JOIN ... ON) as two point
    /// lookups: `Some` only when, in one of the two orders, the first
    /// relation's primary key is pinned by the routine variables and the
    /// second's by the variables and the first row, and the two lookups
    /// together consume every WHERE/ON term (no residual predicate).
    pub(crate) fn build_point_join_template(
        &self,
        from: &TableWithJoins,
        select: &Select,
        query: &Query,
    ) -> Result<Option<PointJoinTemplate>> {
        let [join] = from.joins.as_slice() else {
            return Ok(None);
        };
        let on_terms = match &join.join_operator {
            JoinOperator::Join(constraint)
            | JoinOperator::Inner(constraint)
            | JoinOperator::CrossJoin(constraint) => match constraint {
                JoinConstraint::None => None,
                JoinConstraint::On(expr) => Some(expr),
                JoinConstraint::Using(_) | JoinConstraint::Natural => return Ok(None),
            },
            _ => return Ok(None),
        };
        let combined = match (select.selection.as_ref(), on_terms) {
            (Some(selection), Some(on)) => and_expr(selection.clone(), on.clone()),
            (Some(selection), None) => selection.clone(),
            (None, Some(on)) => on.clone(),
            (None, None) => return Ok(None),
        };
        let term_count = and_terms(&combined).len();
        let relations = [&from.relation, &join.relation];
        for (first, second) in [(0usize, 1usize), (1, 0)] {
            let Some((left, left_terms)) =
                self.point_join_relation_template(relations[first], &combined, &[], select, query)?
            else {
                continue;
            };
            let Some((right, right_terms)) = self.point_join_relation_template(
                relations[second],
                &combined,
                &left.output_columns,
                select,
                query,
            )?
            else {
                continue;
            };
            if left.alias == right.alias {
                return Ok(None);
            }
            let covered = left_terms.union(&right_terms).count();
            if covered != term_count {
                continue;
            }
            let output_columns =
                merge_row_set_columns(left.output_columns.clone(), right.output_columns.clone());
            return Ok(Some(PointJoinTemplate {
                left,
                right,
                output_columns,
            }));
        }
        Ok(None)
    }

    /// Execute a point-join template: the left lookup from the variables,
    /// the right lookup from the variables and the left row, one merged row
    /// (or none), then the fused tail (order -> limit -> project -> type).
    /// Every WHERE/ON term is a key equality one of the lookups applied, so
    /// there is no predicate left to re-check on the merged row.
    pub(crate) fn execute_cached_point_join(
        &self,
        template: &PointJoinTemplate,
        select: &Select,
        query: &Query,
    ) -> Result<SqlResult> {
        let budget = crate::join_budget::QueryScope::enter();
        budget.finish(self.execute_cached_point_join_unscoped(template, select, query))
    }

    fn execute_cached_point_join_unscoped(
        &self,
        template: &PointJoinTemplate,
        select: &Select,
        query: &Query,
    ) -> Result<SqlResult> {
        self.check_cancellation()?;
        let (_, context) = self.bound_row_context(&[]);
        let empty_row: SlotRow = Vec::new();
        let left_rows = self.point_lookup_rows(&template.left, &empty_row, &context.var_values)?;
        let mut rows = Vec::with_capacity(1);
        if let Some(left_row) = left_rows.first() {
            let right_rows =
                self.point_lookup_rows(&template.right, left_row, &context.var_values)?;
            if let Some(right_row) = right_rows.first() {
                rows.push(materialize_join_row(
                    left_row,
                    &template.left.output_columns,
                    right_row,
                    &template.right.output_columns,
                )?);
            }
        }
        sql_profile_join_rows(&rows, rows.len());
        self.check_cancellation()?;
        let resolved_order_by =
            resolve_order_by_projection_aliases(query.order_by.as_ref(), &select.projection);
        self.apply_row_order_by(
            &mut rows,
            resolved_order_by.as_ref(),
            &template.output_columns,
            &[],
            order_by_keep_bound(query)?,
        )?;
        self.check_cancellation()?;
        apply_row_limit(&mut rows, query)?;
        let result =
            self.project_row_select(&select.projection, &rows, &template.output_columns)?;
        self.typed_row_result(result, select, None)
    }

    pub(crate) fn execute_cached_point_lookup(
        &self,
        template: &PointLookupTemplate,
        select: &Select,
        query: &Query,
    ) -> Result<SqlResult> {
        self.check_cancellation()?;
        // Fresh routine-variable values for this call; the plan is value-
        // independent (variables are referenced by `VarId`).
        let (_, context) = self.bound_row_context(&[]);
        let empty_row: SlotRow = Vec::new();
        let mut rows = self.point_lookup_rows(template, &empty_row, &context.var_values)?;
        if let Some(selection) = &select.selection {
            rows = self.filter_bound_row_predicate(rows, &template.output_columns, selection)?;
        }
        self.check_cancellation()?;
        let resolved_order_by =
            resolve_order_by_projection_aliases(query.order_by.as_ref(), &select.projection);
        self.apply_row_order_by(
            &mut rows,
            resolved_order_by.as_ref(),
            &template.output_columns,
            &[],
            order_by_keep_bound(query)?,
        )?;
        self.check_cancellation()?;
        apply_row_limit(&mut rows, query)?;
        let result =
            self.project_row_select(&select.projection, &rows, &template.output_columns)?;
        // The fused path types its result (column types + metadata, integer
        // and money checks) before returning; routine FOR loops read the
        // types (regclass rendering) and the wire layer the metadata.
        self.typed_row_result(result, select, Some(&template.schema))
    }
}

type StatementNodeKey = (u64, u64, usize, usize);

const STATEMENT_NODE_MEMO_MAX: usize = 4096;

thread_local! {
    static REFERENCED_COLUMNS_NODES: RefCell<FxHashMap<StatementNodeKey, Option<Rc<ReferencedColumns>>>> =
        RefCell::new(FxHashMap::default());
    static NULL_EQUALITY_NODES: RefCell<FxHashMap<StatementNodeKey, Vec<(String, String, Rc<Vec<(usize, bool)>>)>>> =
        RefCell::new(FxHashMap::default());
}

/// Per pk column: the equality term that binds it, or `None`.
pub(crate) type PrimaryKeyTermPlan = Rc<Vec<Option<(usize, bool)>>>;

thread_local! {
    static PRIMARY_KEY_TERM_PLANS: RefCell<FxHashMap<StatementNodeKey, Vec<(String, String, PrimaryKeyTermPlan)>>> =
        RefCell::new(FxHashMap::default());
}

pub(crate) fn primary_key_term_plan_get(
    key: StatementNodeKey,
    table: &str,
    alias: &str,
) -> Option<PrimaryKeyTermPlan> {
    PRIMARY_KEY_TERM_PLANS.with(|cache| {
        cache.borrow().get(&key).and_then(|entries| {
            entries
                .iter()
                .find(|(t, a, _)| t == table && a == alias)
                .map(|(_, _, plan)| Rc::clone(plan))
        })
    })
}

pub(crate) fn primary_key_term_plan_set(
    key: StatementNodeKey,
    table: &str,
    alias: &str,
    plan: PrimaryKeyTermPlan,
) {
    PRIMARY_KEY_TERM_PLANS.with(|cache| {
        let mut cache = cache.borrow_mut();
        if cache.len() >= STATEMENT_NODE_MEMO_MAX {
            cache.clear();
        }
        cache
            .entry(key)
            .or_default()
            .push((table.to_string(), alias.to_string(), plan));
    });
}

fn null_equality_candidates_get(
    key: StatementNodeKey,
    table: &str,
    alias: &str,
) -> Option<Rc<Vec<(usize, bool)>>> {
    NULL_EQUALITY_NODES.with(|cache| {
        cache.borrow().get(&key).and_then(|entries| {
            entries
                .iter()
                .find(|(t, a, _)| t == table && a == alias)
                .map(|(_, _, candidates)| Rc::clone(candidates))
        })
    })
}

fn null_equality_candidates_set(
    key: StatementNodeKey,
    table: &str,
    alias: &str,
    candidates: Rc<Vec<(usize, bool)>>,
) {
    NULL_EQUALITY_NODES.with(|cache| {
        let mut cache = cache.borrow_mut();
        if cache.len() >= STATEMENT_NODE_MEMO_MAX {
            cache.clear();
        }
        cache
            .entry(key)
            .or_default()
            .push((table.to_string(), alias.to_string(), candidates));
    });
}

/// The `index`-th term of `expr`'s top-level AND chain, in
/// [`and_terms`] order, without materializing the list.
pub(crate) fn nth_and_term(expr: &Expr, index: usize) -> Option<&Expr> {
    fn walk<'a>(expr: &'a Expr, remaining: &mut usize) -> Option<&'a Expr> {
        match expr {
            Expr::BinaryOp {
                left,
                op: BinaryOperator::And,
                right,
            } => walk(left, remaining).or_else(|| walk(right, remaining)),
            Expr::Nested(inner) => walk(inner, remaining),
            term => {
                if *remaining == 0 {
                    Some(term)
                } else {
                    *remaining -= 1;
                    None
                }
            }
        }
    }
    let mut remaining = index;
    walk(expr, &mut remaining)
}

#[cfg(test)]
mod key_predicate_coverage_tests {
    use super::*;

    fn duplicate_key_terms(profile: &str) {
        for delete in [false, true] {
            for conflict in [false, true] {
                for explicit_transaction in [false, true] {
                    let directory = tempfile::tempdir().unwrap();
                    let mut db = BicDb::open(directory.path()).unwrap();
                    oracle::ensure_database_profile(&mut db, profile).unwrap();
                    for sql in [
                        "CREATE TABLE key_terms(a INTEGER,b INTEGER,status VARCHAR(12),PRIMARY KEY(a,b))",
                        "INSERT INTO key_terms VALUES(1,1,'done'),(1,2,'done'),(2,1,'done')",
                    ] {
                        let sql = if oracle::is_oracle_profile(profile) {
                            oracle::lower_session_sql(&db, sql, profile, None, "bicdb").unwrap()
                        } else { sql.to_string() };
                        SqlSession::new(&mut db).execute(&sql).unwrap();
                    }
                    let lower = |sql: &str| {
                        if oracle::is_oracle_profile(profile) {
                            oracle::lower_session_sql(&db, sql, profile, None, "bicdb").unwrap()
                        } else {
                            sql.to_string()
                        }
                    };
                    let verb = if delete { "DELETE" } else { "UPDATE" };
                    let operation = if delete {
                        "DELETE FROM key_terms"
                    } else {
                        "UPDATE key_terms SET status='changed'"
                    };
                    let other = if conflict { 2 } else { 1 };
                    let mutation = lower(&format!("{operation} WHERE a=1 AND b=1 AND b={other}"));
                    let select = lower("SELECT a,b,status FROM key_terms ORDER BY a,b");
                    let original = vec![
                        vec!["1".to_string(), "1".to_string(), "done".to_string()],
                        vec!["1".to_string(), "2".to_string(), "done".to_string()],
                        vec!["2".to_string(), "1".to_string(), "done".to_string()],
                    ];
                    let mut expected = original.clone();
                    if !conflict {
                        if delete {
                            expected.remove(0);
                        } else {
                            expected[0][2] = "changed".into();
                        }
                    }
                    let mut session = SqlSession::new(&mut db);
                    if explicit_transaction {
                        session.execute("BEGIN").unwrap();
                    }
                    let result = session.execute(&mutation).unwrap();
                    let expected_tag = format!("{verb} {}", usize::from(!conflict));
                    assert_eq!(
                        result.command_tag.as_deref(),
                        Some(expected_tag.as_str()),
                        "{profile}: {mutation}"
                    );
                    let rows = |session: &mut SqlSession<'_>| {
                        session
                            .execute(&select)
                            .unwrap()
                            .rows
                            .iter()
                            .map(|row| row.iter().map(SqlValue::to_cell).collect::<Vec<_>>())
                            .collect::<Vec<_>>()
                    };
                    assert_eq!(rows(&mut session), expected, "{profile}: {mutation}");
                    if explicit_transaction {
                        session.execute("ROLLBACK").unwrap();
                        assert_eq!(rows(&mut session), original, "{profile}: caller rollback");
                    }
                }
            }
        }
    }

    #[test]
    fn postgres_duplicate_primary_key_terms_retain_residual_predicates() {
        duplicate_key_terms(oracle::POSTGRES_PROFILE);
    }

    #[test]
    fn oracle_duplicate_primary_key_terms_retain_residual_predicates() {
        duplicate_key_terms(oracle::ORACLE_PREVIEW_PROFILE);
    }
}

#[cfg(test)]
mod statement_scan_memo_tests {
    use super::*;

    #[test]
    fn nth_and_term_walks_exactly_like_and_terms() {
        let dialect = sqlparser::dialect::PostgreSqlDialect {};
        for sql in [
            "a = 1",
            "a = 1 AND b = $1",
            "(a = 1 AND (b = 2 OR c = 3)) AND (d = NULL) AND NOT e",
            "w_id = p_w_id AND d_id = p_d_id AND c_id = p_c_id",
            "((a = 1))",
        ] {
            let expr = sqlparser::parser::Parser::new(&dialect)
                .try_with_sql(sql)
                .unwrap()
                .parse_expr()
                .unwrap();
            let terms = and_terms(&expr);
            for (index, term) in terms.iter().enumerate() {
                assert!(
                    std::ptr::eq(nth_and_term(&expr, index).unwrap(), *term),
                    "{sql}: term {index}"
                );
            }
            assert!(
                nth_and_term(&expr, terms.len()).is_none(),
                "{sql}: past the end"
            );
        }
    }
}

/// An untyped string literal passed as the JSON argument is json/jsonb input:
/// PostgreSQL resolves an unknown-typed literal to the parameter's type.
fn coerce_unknown_json_literal(call: &JsonSetReturningCall, value: SqlValue) -> Result<SqlValue> {
    let SqlValue::String(text) = &value else {
        return Ok(value);
    };
    let Some(Expr::Value(literal)) = call.args.get(call.function.json_argument_index()) else {
        return Ok(value);
    };
    if !matches!(
        literal.value,
        Value::SingleQuotedString(_)
            | Value::EscapedStringLiteral(_)
            | Value::DollarQuotedString(_)
    ) {
        return Ok(value);
    }
    let parsed = PgJsonText::parse(text.clone())
        .map_err(|error| json_set_function_type_error(call.function, error.to_string()))?;
    Ok(if call.function.accepts_json_text() {
        SqlValue::JsonText(parsed)
    } else {
        SqlValue::Json(parsed.parsed().clone().into())
    })
}

/// Whether `subquery` can run on its own: it names neither `alias`/`table`
/// nor, unqualified, a column of `table` that none of its own tables has.
fn subquery_is_independent_of(
    db: &BicDb,
    subquery: &Query,
    table: &str,
    alias: &str,
    schema: &TableSchema,
) -> bool {
    use sqlparser::ast::{Visit, Visitor};
    use std::ops::ControlFlow;
    #[derive(Default)]
    struct Names {
        relations: Vec<ObjectName>,
        qualifiers: Vec<String>,
        unqualified: Vec<String>,
    }
    impl Visitor for Names {
        type Break = ();
        fn pre_visit_relation(&mut self, relation: &ObjectName) -> ControlFlow<()> {
            self.relations.push(relation.clone());
            ControlFlow::Continue(())
        }
        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            match expr {
                Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
                    self.qualifiers.push(parts[parts.len() - 2].value.clone())
                }
                Expr::Identifier(ident) => self.unqualified.push(ident.value.clone()),
                _ => {}
            }
            ControlFlow::Continue(())
        }
    }
    let mut names = Names::default();
    let _ = subquery.visit(&mut names);
    if names.qualifiers.iter().any(|qualifier| {
        qualifier.eq_ignore_ascii_case(alias) || qualifier.eq_ignore_ascii_case(table)
    }) {
        return false;
    }
    let mut inner = Vec::new();
    for relation in &names.relations {
        let Ok(name) = relation_name(relation) else {
            return false;
        };
        let name = resolve_session_relation_name_if_exists(db, &name);
        if name.eq_ignore_ascii_case(table) {
            return false;
        }
        match load_schema_shared(db, &name) {
            Ok(Some(schema)) => inner.push(schema),
            _ => return false,
        }
    }
    names.unqualified.iter().all(|column| {
        schema.column(column).is_none() || inner.iter().any(|inner| inner.column(column).is_some())
    })
}

/// A literal FALSE or a false comparison of integer literals: no row can
/// match, so neither data nor policy InitPlans need to be read.
pub(crate) fn selection_has_false_term(selection: &Expr) -> bool {
    and_terms(selection).into_iter().any(|term| {
        let term = unwrap_nested_expr(term);
        if matches!(term, Expr::Value(value) if matches!(value.value, Value::Boolean(false))) {
            return true;
        }
        // Extend the existing literal-FALSE shortcut to context-independent
        // integer comparisons such as 1=0. Never evaluate calls, casts, column
        // reads or context-sensitive constants while proving an empty input.
        let Expr::BinaryOp { left, op, right } = term else { return false; };
        if !matches!(op, BinaryOperator::Eq | BinaryOperator::NotEq | BinaryOperator::Lt
            | BinaryOperator::LtEq | BinaryOperator::Gt | BinaryOperator::GtEq) { return false; }
        let integer = |expr: &Expr| matches!(unwrap_nested_expr(expr),
            Expr::Value(value) if matches!(&value.value, Value::Number(text, _) if text.parse::<i64>().is_ok()));
        integer(left) && integer(right)
            && eval_constant_expr(term).is_ok_and(|value| matches!(value, SqlValue::Bool(false)))
    })
}

/// The single type an equi-join hashes both keys under, and the declared
/// types of keys whose values must be cast to it first.
#[derive(Clone, Copy)]
pub(crate) struct HashJoinKeyTypes<'a> {
    pub(crate) key: Option<&'a str>,
    pub(crate) left_cast_from: Option<&'a str>,
    pub(crate) right_cast_from: Option<&'a str>,
}

impl HashJoinKeyTypes<'_> {
    fn cast(&self, value: SqlValue, from: Option<&str>) -> Result<SqlValue> {
        match (self.key, from) {
            (Some(key), Some(from)) if key != from && !matches!(value, SqlValue::Null) => {
                cast_value_to_pg_type(value, key)
            }
            _ => Ok(value),
        }
    }
}

/// The type PostgreSQL compares two equi-join keys of different declared
/// types in, when that comparison is both keys cast to one type (so equal
/// keys hash equally under it): integers as int8, NUMERIC with integers as
/// numeric, any float as float8, date/timestamp/timestamptz as the wider.
/// `None` = no such type (the nested loop compares each pair).
pub(crate) fn hash_join_common_key_type(left: &str, right: &str) -> Option<String> {
    Some(match pg_comparison_kind(left, right)? {
        PgComparisonKind::Integer => "int8".to_string(),
        PgComparisonKind::Numeric => "numeric".to_string(),
        PgComparisonKind::Float => "float8".to_string(),
        PgComparisonKind::Temporal => {
            let rank = |pg_type: &str| match pg_type {
                "date" => 0,
                "timestamp" => 1,
                _ => 2,
            };
            if rank(left) >= rank(right) {
                left
            } else {
                right
            }
            .to_string()
        }
        _ => return None,
    })
}

/// The declared type of a plain-column index field.
fn index_field_pg_type(schema: Option<&TableSchema>, field: &IndexField) -> Option<String> {
    let IndexField::MetadataPath(path) = field else {
        return None;
    };
    let [column] = path.as_slice() else {
        return None;
    };
    schema?.column(column).map(|column| column.pg_type.clone())
}

/// Whether probing an index on a `column_type` key with a value of
/// `probe_type` finds exactly the rows `column = probe` selects. The probe
/// value is cast to the key type; that is exact only when the cast loses
/// nothing (a date probing a timestamp index, an int4 probing an int8
/// one). A timestamp probing a date index would match every timestamp of
/// that day, a numeric probing an integer index its rounded value. Unknown
/// types keep the existing probe.
pub(crate) fn index_probe_type_is_exact(
    column_type: Option<String>,
    probe_type: Option<String>,
) -> bool {
    let (Some(column_type), Some(probe_type)) = (column_type, probe_type) else {
        return true;
    };
    if column_type == probe_type {
        return true;
    }
    let int_rank = |pg_type: &str| match pg_type {
        "int2" => Some(0),
        "int4" => Some(1),
        "int8" => Some(2),
        _ => None,
    };
    match (column_type.as_str(), probe_type.as_str()) {
        (column, probe) if int_rank(column).is_some() && int_rank(probe).is_some() => {
            int_rank(probe) <= int_rank(column)
        }
        ("numeric", probe) => int_rank(probe).is_some(),
        ("float8", probe) => int_rank(probe).is_some() || probe == "float4",
        ("timestamp", "date") | ("timestamptz", "date" | "timestamp") => true,
        ("text", "varchar") | ("varchar", "text") => true,
        _ => false,
    }
}

#[cfg(test)]
mod composite_timestamp_prefix_residual_tests {
    use super::*;

    #[test]
    fn mixed_timestamp_key_predicate_filters_prefix_candidates_for_every_mutation_path() {
        for mode in [
            bicdb_core::StorageMode::EmbeddedMemory,
            bicdb_core::StorageMode::ServerPaged,
        ] {
            for kind in ["update", "update_from", "delete", "delete_using"] {
                for reverse in [false, true] {
                    for pending in [false, true] {
                        let root = tempfile::tempdir().unwrap();
                        let mut db = BicDb::open_with_config(
                            root.path(),
                            bicdb_core::DbConfig::default()
                                .with_fsync(false)
                                .with_storage_mode(mode.clone()),
                        )
                        .unwrap();
                        let mut session = SqlSession::new(&mut db);
                        session.execute("SET timezone='UTC'").unwrap();
                        session.execute("CREATE TABLE prefix_rows(asi numeric(10,0) NOT NULL,locator numeric(10,0) NOT NULL,product numeric(10,0) NOT NULL,policy timestamp without time zone NOT NULL,qty numeric NOT NULL,PRIMARY KEY(product,locator,asi,policy))").unwrap();
                        session.execute("INSERT INTO prefix_rows VALUES(0,101,137,TIMESTAMP '2003-01-22 00:00:00',50),(0,101,137,TIMESTAMP '2026-11-10 00:00:00',7)").unwrap();
                        if pending {
                            session.execute("BEGIN").unwrap();
                            session.execute("UPDATE prefix_rows SET qty=qty+1").unwrap();
                        }
                        let bound = "to_timestamp('2003-01-22 00:00:00','YYYY-MM-DD HH24:MI:SS')";
                        let date = if reverse {
                            format!("{bound}=t.policy")
                        } else {
                            format!("t.policy={bound}")
                        };
                        let predicate =
                            format!("t.asi=0 AND t.locator=101 AND t.product=137 AND {date}");
                        let mutation = match kind {
                            "update" => format!("UPDATE prefix_rows AS t SET qty=99 WHERE {predicate}"),
                            "update_from" => format!("UPDATE prefix_rows AS t SET qty=99 FROM (SELECT 1 AS n) AS source WHERE {predicate}"),
                            "delete" => format!("DELETE FROM prefix_rows AS t WHERE {predicate}"),
                            "delete_using" => format!("DELETE FROM prefix_rows AS t USING (SELECT 1 AS n) AS source WHERE {predicate}"),
                            _ => unreachable!(),
                        };
                        let label = format!("{mode:?} {kind} reverse={reverse} pending={pending}");
                        let result = session
                            .execute(&mutation)
                            .unwrap_or_else(|error| panic!("{label}: {error}"));
                        let expected_tag = if kind.starts_with("update") {
                            "UPDATE 1"
                        } else {
                            "DELETE 1"
                        };
                        assert_eq!(result.command_tag.as_deref(), Some(expected_tag), "{label}");
                        let rows = |session: &mut SqlSession<'_>| {
                            session.execute("SELECT policy::text,qty::text FROM prefix_rows ORDER BY policy").unwrap().rows.iter().map(|row| row.iter().map(SqlValue::to_cell).collect::<Vec<_>>()).collect::<Vec<_>>()
                        };
                        let mut expected = vec![vec![
                            "2026-11-10 00:00:00".to_string(),
                            if pending { "8" } else { "7" }.to_string(),
                        ]];
                        if kind.starts_with("update") {
                            expected.insert(0, vec!["2003-01-22 00:00:00".into(), "99".into()]);
                        }
                        assert_eq!(
                            rows(&mut session),
                            expected,
                            "{label}: untouched prefix neighbor"
                        );
                        if pending {
                            session.execute("ROLLBACK").unwrap();
                            assert_eq!(
                                rows(&mut session),
                                vec![
                                    vec!["2003-01-22 00:00:00".to_string(), "50".to_string()],
                                    vec!["2026-11-10 00:00:00".to_string(), "7".to_string()]
                                ],
                                "{label}: rollback"
                            );
                        }
                    }
                }
            }
        }
    }
}

const LATERAL_INNER_CTE: &str = "__bicdb_lateral_inner";
const LATERAL_KEY_COLUMN: &str = "__bicdb_lateral_key";
const MAX_HOISTED_LATERAL_ROWS: usize = 2_000_000;

pub(crate) struct HoistedLateral {
    left_key: usize,
    columns: Vec<String>,
    column_types: Vec<Option<String>>,
    rows: Vec<Vec<SqlValue>>,
    by_key: std::collections::HashMap<i64, Vec<usize>>,
    query: Query,
}

impl HoistedLateral {
    /// Inner rows whose key may equal the outer value. Integer outer values use the index; any
    /// other value gets every inner row and the join constraint decides, as before.
    fn candidates(&self, outer: Option<&SqlValue>) -> Vec<Vec<SqlValue>> {
        match outer {
            Some(SqlValue::Int(key)) => self
                .by_key
                .get(key)
                .map(|indexes| {
                    indexes
                        .iter()
                        .map(|index| self.rows[*index].clone())
                        .collect()
                })
                .unwrap_or_default(),
            Some(SqlValue::Null) | None => Vec::new(),
            Some(_) => self.rows.clone(),
        }
    }
}

fn register_text_search_function_types(
    alias: &str,
    columns: &[String],
    definition: &[(&str, &str)],
    with_ordinality: bool,
) {
    let types = definition
        .iter()
        .map(|(_, pg_type)| Some(pg_type.to_string()))
        .chain(with_ordinality.then_some(Some("int8".to_string())))
        .collect::<Vec<_>>();
    crate::slot_types::register_columns(alias, columns, &types);
}

pub(super) fn text_search_catalog_function_columns(
    table: &str,
) -> Option<&'static [(&'static str, &'static str)]> {
    match table.strip_prefix("pg_catalog.").unwrap_or(table) {
        "ts_parse" => Some(&[("tokid", "int4"), ("token", "text")]),
        "ts_token_type" => Some(&[
            ("tokid", "int4"),
            ("alias", "text"),
            ("description", "text"),
        ]),
        "ts_stat" => Some(&[("word", "text"), ("ndoc", "int4"), ("nentry", "int4")]),
        "ts_debug" => Some(&[
            ("alias", "text"),
            ("description", "text"),
            ("token", "text"),
            ("dictionaries", "regdictionary[]"),
            ("dictionary", "regdictionary"),
            ("lexemes", "text[]"),
        ]),
        _ => None,
    }
}

fn partition_probe_int_column(schema: &TableSchema, name: &str) -> Option<()> {
    let column = schema.column(name)?;
    (column.name == name
        && !column.hidden
        && column.user_type.is_none()
        && pg_type_oid_by_name(&column.pg_type) == Some(23))
    .then_some(())
}

fn partition_probe_int_literal(expr: &Expr) -> Option<i32> {
    match unwrap_nested_expr(expr) {
        Expr::Value(value) => match &value.value {
            Value::Number(value, false) => value.parse().ok(),
            _ => None,
        },
        _ => None,
    }
}

fn partition_probe_safe_inner_filter(
    expr: &Expr,
    aliases: &[(&String, &TableSchema); 2],
    additions: &mut Vec<(String, i32)>,
) -> bool {
    let column = |expr: &Expr| {
        let Expr::CompoundIdentifier(parts) = unwrap_nested_expr(expr) else {
            return None;
        };
        let [alias, name] = parts.as_slice() else {
            return None;
        };
        let (alias, name) = (ident_value(alias), ident_value(name));
        let role = aliases
            .iter()
            .position(|(known, _)| known.as_str() == alias)?;
        partition_probe_int_column(aliases[role].1, &name)?;
        Some((role, name))
    };
    let Expr::BinaryOp { left, op, right } = unwrap_nested_expr(expr) else {
        return false;
    };
    match op {
        BinaryOperator::And | BinaryOperator::Or => {
            partition_probe_safe_inner_filter(left, aliases, additions)
                && partition_probe_safe_inner_filter(right, aliases, additions)
        }
        BinaryOperator::Eq if matches!(column(left), Some((1, _))) => {
            if column(right).is_some() || partition_probe_int_literal(right).is_some() {
                return true;
            }
            let Expr::BinaryOp {
                left,
                op: BinaryOperator::Plus,
                right,
            } = unwrap_nested_expr(right)
            else {
                return false;
            };
            let (Some((0, column)), Some(literal)) =
                (column(left), partition_probe_int_literal(right))
            else {
                return false;
            };
            additions.push((column, literal));
            true
        }
        _ => false,
    }
}

#[cfg(test)]
thread_local! {
    static PARTITION_CORRELATION_REJECTED_ROWS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static PARTITION_CORRELATED_SCANS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
mod partition_correlation_tests {
    use super::*;
    use bicdb_core::DbConfig;

    fn set_up(session: &mut SqlSession<'_>) {
        for sql in [
            "CREATE TEMP TABLE probe_outer (a int, b int, c int) PARTITION BY RANGE(a)",
            "CREATE TEMP TABLE probe_outer_1 PARTITION OF probe_outer FOR VALUES FROM (1) TO (4)",
            "CREATE TEMP TABLE probe_inner (a int, b int, c int) PARTITION BY RANGE(a)",
            "CREATE TEMP TABLE probe_inner_1 PARTITION OF probe_inner FOR VALUES FROM (1) TO (4)",
            "CREATE TEMP TABLE probe_inner_default PARTITION OF probe_inner DEFAULT",
        ] {
            session.execute(sql).unwrap();
        }
    }

    fn rejected() -> usize {
        PARTITION_CORRELATION_REJECTED_ROWS.with(|rows| rows.replace(0))
    }

    #[test]
    fn partitioned_not_exists_discards_only_definitely_false_correlated_prefix_rows() {
        let dir = tempfile::tempdir().unwrap();
        let mut db =
            BicDb::open_with_config(dir.path(), DbConfig::default().with_fsync(false)).unwrap();
        let mut session = SqlSession::new(&mut db);
        set_up(&mut session);
        session
            .execute("INSERT INTO probe_outer VALUES (2,91,91), (1,91,91)")
            .unwrap();
        session
            .execute("INSERT INTO probe_inner VALUES (1,92,92), (3,99,99), (2,100,100), (NULL,5,0)")
            .unwrap();
        session.execute("CREATE INDEX ON probe_inner (b)").unwrap();
        session.execute("CREATE INDEX ON probe_inner (c)").unwrap();

        rejected();
        let result = session.execute(
            "SELECT * FROM probe_outer
             WHERE NOT EXISTS (SELECT 1 FROM probe_inner
               WHERE probe_inner.a=probe_outer.a AND (probe_inner.b=probe_outer.b+1 OR probe_inner.c=99))
               AND a<20 AND c=91"
        ).unwrap();
        assert_eq!(
            result.rows,
            [vec![SqlValue::Int(2), SqlValue::Int(91), SqlValue::Int(91)]]
        );
        assert!(
            rejected() >= 4,
            "inner copies with a definitely false prefix can be eliminated"
        );
    }

    #[test]
    fn stock_partitioned_not_exists_probes_only_qualifying_outer_rows() {
        let dir = tempfile::tempdir().unwrap();
        let mut db =
            BicDb::open_with_config(dir.path(), DbConfig::default().with_fsync(false)).unwrap();
        let mut session = SqlSession::new(&mut db);
        for sql in [
            "create temp table prtx1 (a integer, b integer, c integer) partition by range (a)",
            "create temp table prtx1_1 partition of prtx1 for values from (1) to (11)",
            "create temp table prtx1_2 partition of prtx1 for values from (11) to (21)",
            "create temp table prtx1_3 partition of prtx1 for values from (21) to (31)",
            "create temp table prtx2 (a integer, b integer, c integer) partition by range (a)",
            "create temp table prtx2_1 partition of prtx2 for values from (1) to (11)",
            "create temp table prtx2_2 partition of prtx2 for values from (11) to (21)",
            "create temp table prtx2_3 partition of prtx2 for values from (21) to (31)",
            "insert into prtx1 select 1 + i%30, i, i from generate_series(1,1000) i",
            "insert into prtx2 select 1 + i%30, i, i from generate_series(1,500) i, generate_series(1,10) j",
            "create index on prtx2 (b)",
            "create index on prtx2 (c)",
            "analyze prtx1",
            "analyze prtx2",
        ] {
            session.execute(sql).unwrap();
        }
        const QUERY: &str = "select * from prtx1
            where not exists (select 1 from prtx2
                              where prtx2.a=prtx1.a and (prtx2.b=prtx1.b+1 or prtx2.c=99))
              and a<20 and c=91";

        PARTITION_CORRELATED_SCANS.with(|scans| scans.set(0));
        let result = session.execute(QUERY).unwrap();
        assert_eq!(
            result.rows,
            [vec![SqlValue::Int(2), SqlValue::Int(91), SqlValue::Int(91)]]
        );
        assert_eq!(PARTITION_CORRELATED_SCANS.with(|scans| scans.get()), 1);

        // The inner predicate can still throw on a row rejected by the outer
        // filters. Leave that row to the original executor.
        session
            .execute("insert into prtx1 values (2, 2147483647, 0)")
            .unwrap();
        assert_eq!(session.execute(QUERY).unwrap_err().sqlstate(), "22003");
    }

    #[test]
    fn partitioned_anti_query_does_not_change_ambiguous_where_names() {
        let dir = tempfile::tempdir().unwrap();
        let mut db =
            BicDb::open_with_config(dir.path(), DbConfig::default().with_fsync(false)).unwrap();
        let mut session = SqlSession::new(&mut db);
        set_up(&mut session);
        session
            .execute("INSERT INTO probe_outer VALUES (2,91,91)")
            .unwrap();
        session
            .execute("INSERT INTO probe_inner VALUES (1,92,92)")
            .unwrap();
        let ambiguous = "select * from probe_outer cross join probe_inner
            where not exists (select 1 from probe_inner i where i.a = probe_outer.a)
              and a<20";
        assert_eq!(session.execute(ambiguous).unwrap_err().sqlstate(), "42702");
    }

    #[test]
    fn partitioned_exists_retains_null_and_error_order_and_permissions() {
        let dir = tempfile::tempdir().unwrap();
        let mut db =
            BicDb::open_with_config(dir.path(), DbConfig::default().with_fsync(false)).unwrap();
        let mut session = SqlSession::new(&mut db);
        set_up(&mut session);
        session
            .execute("INSERT INTO probe_outer VALUES (1, 2147483647, 91)")
            .unwrap();
        session
            .execute("INSERT INTO probe_inner VALUES (2, 0, 0)")
            .unwrap();
        let leading = "SELECT * FROM probe_outer o WHERE NOT EXISTS
             (SELECT 1 FROM probe_inner i WHERE i.a=o.a AND (i.b=o.b+1 OR i.c=99))";
        let reordered = "SELECT * FROM probe_outer o WHERE NOT EXISTS
             (SELECT 1 FROM probe_inner i WHERE (i.b=o.b+1 OR i.c=99) AND i.a=o.a)";
        let independent_local = "SELECT * FROM probe_outer o WHERE NOT EXISTS
             (SELECT 1 FROM probe_inner i WHERE i.a=o.a AND i.b/(i.c-i.c)=0)";

        rejected();
        assert_eq!(session.execute(leading).unwrap().rows.len(), 1);
        assert_eq!(rejected(), 1);
        assert_eq!(session.execute(reordered).unwrap_err().sqlstate(), "22003");
        assert_eq!(rejected(), 0);
        assert_eq!(
            session.execute(independent_local).unwrap_err().sqlstate(),
            "22012"
        );
        assert_eq!(rejected(), 0);

        session
            .execute("INSERT INTO probe_inner VALUES (NULL,0,0)")
            .unwrap();
        assert_eq!(session.execute(leading).unwrap_err().sqlstate(), "22003");
        rejected();

        session
            .execute("CREATE ROLE partition_probe_limited")
            .unwrap();
        session
            .execute("GRANT SELECT ON probe_outer TO partition_probe_limited")
            .unwrap();
        session.execute("SET ROLE partition_probe_limited").unwrap();
        assert_eq!(session.execute(leading).unwrap_err().sqlstate(), "42501");
        assert_eq!(rejected(), 0);
    }
}
