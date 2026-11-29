//! Split out of the parent module to keep files digestible; behavior
//! unchanged — a separate `impl` block on the same type.
use super::*;
use crate::engine::predicates_locators::{
    nth_and_term, primary_key_term_plan_get, primary_key_term_plan_set,
};
#[allow(unused_imports)]
use crate::*;

/// The least string greater than every string that starts with `prefix`
/// (exclusive upper bound of the prefix's id range), or `None` when the last
/// character is not ASCII. Composite-key prefixes end in `,`.
fn record_id_prefix_successor(prefix: &str) -> Option<String> {
    let mut end = prefix.to_string();
    let last = end.pop()?;
    if !last.is_ascii() || last == '\x7f' {
        return None;
    }
    end.push((last as u8 + 1) as char);
    Some(end)
}

impl<'db> SqlEngine<'db> {
    pub(crate) fn execute_set_query(&self, query: &Query) -> Result<SqlResult> {
        let mut result = self.execute_set_expr(query.body.as_ref())?;
        if matches!(query.body.as_ref(), SetExpr::SetOperation { .. }) {
            validate_set_order_by(&result, query.order_by.as_ref())?;
        }
        self.apply_result_order_by(
            &mut result,
            query.order_by.as_ref(),
            order_by_keep_bound(query)?,
        )?;
        apply_row_limit(&mut result.rows, query)?;
        Ok(result)
    }

    pub(crate) fn execute_set_expr(&self, expr: &SetExpr) -> Result<SqlResult> {
        match expr {
            SetExpr::Select(select) => {
                let query = query_from_body(SetExpr::Select(select.clone()));
                self.execute_query(&query)
            }
            SetExpr::Query(query) => self.execute_query(query),
            SetExpr::Values(values) => self.execute_values(values),
            SetExpr::SetOperation {
                left,
                op,
                set_quantifier,
                right,
            } => {
                let left_expr = left;
                let right_expr = right;
                let mut left = self.execute_set_expr(left_expr)?;
                let mut right = self.execute_set_expr(right_expr)?;
                // A branch executed without result metadata (a SELECT without
                // FROM) is described statically, so its literals take part in
                // type resolution.
                for (branch, expr) in [(&mut left, left_expr), (&mut right, right_expr)] {
                    if branch.column_types.len() != branch.columns.len() {
                        let described = self.set_expr_output_columns(expr);
                        branch.column_types =
                            (0..branch.columns.len())
                                .map(|index| {
                                    branch.column_types.get(index).cloned().flatten().or_else(
                                        || {
                                            described
                                                .as_ref()
                                                .and_then(|columns| columns.get(index))
                                                .and_then(|(_, pg_type)| pg_type.clone())
                                        },
                                    )
                                })
                                .collect();
                    }
                }
                let column_types = left
                    .column_types
                    .iter()
                    .zip(&right.column_types)
                    .map(|(left, right)| {
                        // Two untyped branches stay untyped: resolving them to
                        // text here made a third uuid branch fail to match.
                        if left.is_none() && right.is_none() {
                            return Ok(None);
                        }
                        select_common_pg_type(
                            self.db_ref(),
                            &[left.clone(), right.clone()],
                            &op.to_string(),
                        )
                        .map(Some)
                    })
                    .collect::<Result<Vec<_>>>()?;
                // Each branch's values become the common type before rows are
                // compared or returned: a date branch of a timestamp column is
                // a timestamp, and an untyped literal must be valid input of
                // the resolved type.
                let left = coerce_set_branch(left, &column_types)?;
                let right = coerce_set_branch(right, &column_types)?;
                let mut result = combine_set_results(left, *op, *set_quantifier, right)?;
                result.column_types = column_types;
                Ok(result)
            }
            other => Err(SqlError::Unsupported(format!(
                "unsupported set query expression {other}"
            ))),
        }
    }

    pub(crate) fn execute_values(&self, values: &sqlparser::ast::Values) -> Result<SqlResult> {
        let width = values.rows.first().map(|row| row.len()).unwrap_or_default();
        let columns = (1..=width)
            .map(|index| format!("column{index}"))
            .collect::<Vec<_>>();
        let column_types = (0..width)
            .map(|column| {
                let types = values
                    .rows
                    .iter()
                    .map(|row| {
                        row.get(column)
                            .and_then(|expr| projected_expr_pg_type_with_db(self.db_ref(), expr))
                    })
                    .collect::<Vec<_>>();
                select_common_pg_type(self.db_ref(), &types, "VALUES").map(Some)
            })
            .collect::<Result<Vec<_>>>()?;
        let mut rows = Vec::with_capacity(values.rows.len());
        for (index, row) in values.rows.iter().enumerate() {
            if index % 1024 == 0 {
                self.check_cancellation()?;
            }
            if row.len() != width {
                return Err(SqlError::InvalidSql(
                    "VALUES lists must all be the same length".to_string(),
                ));
            }
            rows.push(
                row.iter()
                    .zip(&column_types)
                    .map(|(expr, target)| {
                        let value = self.eval_select_constant_expr(expr)?;
                        let Some(target) = target.as_deref() else {
                            return Ok(value);
                        };
                        if matches!(value, SqlValue::Null)
                            || oracle::simple_case::enabled()
                            || pg_type_spec(target.strip_suffix("[]").unwrap_or(target)).is_none()
                        {
                            return Ok(value);
                        }
                        let source = projected_expr_pg_type_with_db(self.db_ref(), expr);
                        if source.as_deref() == Some(target) {
                            return Ok(value);
                        }
                        if target == "xml" {
                            return crate::xml::xml_input_value(value);
                        }
                        let value = match (source.as_deref(), target, value) {
                            (
                                Some("bpchar"),
                                "text" | "varchar" | "name",
                                SqlValue::String(text),
                            ) => SqlValue::String(text.trim_end_matches(' ').to_string()),
                            (_, _, value) => value,
                        };
                        cast_value_to_pg_type(value, target)
                    })
                    .collect::<Result<Vec<_>>>()?,
            );
        }
        Ok(SqlResult::new(columns, rows).with_column_types(column_types))
    }

    /// `keep`: when `Some(k)`, only the k best-ranked rows are needed (a
    /// constant LIMIT+OFFSET follows) — the sort selects the top k in O(n)
    /// and ranks only those, instead of sorting the full input.
    pub(crate) fn apply_result_order_by(
        &self,
        result: &mut SqlResult,
        order_by: Option<&OrderBy>,
        keep: Option<usize>,
    ) -> Result<()> {
        self.check_cancellation()?;
        let Some(order_by) = order_by else {
            return Ok(());
        };
        let OrderByKind::Expressions(expressions) = &order_by.kind else {
            return Err(SqlError::Unsupported(
                "ORDER BY ALL is not supported".to_string(),
            ));
        };
        if expressions.is_empty() {
            return Ok(());
        }
        // `ORDER BY n` names the n-th output column.
        let positions = expressions
            .iter()
            .map(|order| output_position(&order.expr, result.columns.len()))
            .collect::<Result<Vec<_>>>()?;
        let mut rows = result
            .rows
            .drain(..)
            .map(|values| result_row_map(&result.columns, &values).map(|row| (row, values)))
            .collect::<Result<Vec<_>>>()?;
        let order_types = expressions
            .iter()
            .zip(&positions)
            .map(|(order, position)| {
                if let Some(index) = position {
                    return result.column_types.get(*index).cloned().flatten();
                }
                let column = match &order.expr {
                    Expr::Identifier(identifier) => Some(identifier.value.as_str()),
                    Expr::CompoundIdentifier(parts) => parts.last().map(|part| part.value.as_str()),
                    _ => None,
                };
                column
                    .and_then(|column| {
                        result
                            .columns
                            .iter()
                            .position(|candidate| candidate.eq_ignore_ascii_case(column))
                    })
                    .and_then(|index| result.column_types.get(index).cloned().flatten())
                    .or_else(|| projected_expr_pg_type(&order.expr, None))
            })
            .collect::<Vec<_>>();
        if let Some(pg_type) = order_types
            .iter()
            .find_map(|pg_type| type_without_comparison_operators(pg_type.as_deref()))
        {
            return Err(SqlError::undefined_function(format!(
                "could not identify an ordering operator for type {pg_type}"
            )));
        }
        let mut keyed_rows = rows
            .drain(..)
            .map(|(row, values)| {
                let keys = expressions
                    .iter()
                    .enumerate()
                    .map(|(index, order)| {
                        let pg_type = order_types.get(index).and_then(Option::as_deref);
                        let value = match positions[index] {
                            Some(column) => values.get(column).cloned().unwrap_or(SqlValue::Null),
                            None => match self.eval_row_value(&row, &order.expr) {
                                Ok(value) => enforce_integer_value_type(value, pg_type)?,
                                Err(
                                    error @ (SqlError::DataException { .. }
                                    | SqlError::Detailed { .. }),
                                ) => return Err(error),
                                Err(_) => SqlValue::Null,
                            },
                        };
                        let typed_key = pg_type
                            .filter(|_| !matches!(value, SqlValue::Null))
                            .map(|pg_type| {
                                pg_typed_index_key_for_db(self.db_ref(), pg_type, &value)
                            })
                            .transpose()?;
                        Ok((value, typed_key))
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok((keys, values))
            })
            .collect::<Result<Vec<_>>>()?;
        let compare =
            |(left, _): &(Vec<(SqlValue, Option<Vec<u8>>)>, Vec<SqlValue>),
             (right, _): &(Vec<(SqlValue, Option<Vec<u8>>)>, Vec<SqlValue>)| {
                expressions
                    .iter()
                    .zip(left.iter().zip(right))
                    .zip(&order_types)
                    .map(|((order, (left, right)), pg_type)| {
                        typed_order_expr_value_ordering(
                            &order.expr,
                            &left.0,
                            left.1.as_deref(),
                            &right.0,
                            right.1.as_deref(),
                            pg_type.as_deref(),
                            &order.options,
                        )
                    })
                    .find(|ordering| *ordering != Ordering::Equal)
                    .unwrap_or(Ordering::Equal)
            };
        match keep {
            // Top-K with original-index tiebreak: bit-identical to the stable
            // full sort + truncate it replaces (see apply_row_order_by).
            Some(keep) if keep < keyed_rows.len() => {
                if keep == 0 {
                    keyed_rows.clear();
                } else {
                    let mut indexed: Vec<(
                        usize,
                        (Vec<(SqlValue, Option<Vec<u8>>)>, Vec<SqlValue>),
                    )> = keyed_rows.into_iter().enumerate().collect();
                    let indexed_compare = |left: &(
                        usize,
                        (Vec<(SqlValue, Option<Vec<u8>>)>, Vec<SqlValue>),
                    ),
                                           right: &(
                        usize,
                        (Vec<(SqlValue, Option<Vec<u8>>)>, Vec<SqlValue>),
                    )| {
                        compare(&left.1, &right.1).then(left.0.cmp(&right.0))
                    };
                    indexed.select_nth_unstable_by(keep - 1, indexed_compare);
                    indexed.truncate(keep);
                    indexed.sort_by(indexed_compare);
                    keyed_rows = indexed.into_iter().map(|(_, entry)| entry).collect();
                }
            }
            _ => keyed_rows.sort_by(compare),
        }
        result.rows = keyed_rows.into_iter().map(|(_, values)| values).collect();
        self.check_cancellation()?;
        Ok(())
    }

    pub(crate) fn execute_query_with_ctes(&self, query: &Query, with: &With) -> Result<SqlResult> {
        if with.recursive {
            return self.execute_query_with_recursive_ctes(query, with);
        }
        match query.body.as_ref() {
            SetExpr::Insert(_) => {
                return Err(SqlError::Unsupported(
                    "CTEs feeding INSERT are not supported".to_string(),
                ));
            }
            SetExpr::Update(_) => {
                return Err(SqlError::Unsupported(
                    "CTEs feeding UPDATE are not supported".to_string(),
                ));
            }
            _ => {}
        }

        let mut ctes = self.ctes.clone();
        for cte in &with.cte_tables {
            let name = cte.alias.name.value.clone();
            let key = cte_key(&name);
            let engine = self
                .inherit_transaction(SqlEngine::with_ctes_and_context(
                    self.db_ref(),
                    self.settings,
                    ctes.clone(),
                    self.security_context.clone(),
                    self.session_gucs.clone(),
                ))
                .with_shared_routine_vars(self.routine_vars.clone())
                .with_cancellation(self.cancellation.clone());
            let result = engine.execute_query(&cte.query)?;
            let columns = cte_columns(&name, &cte.alias.columns, &result.columns)?;
            let column_types = result.column_types.clone();
            ctes.insert(
                key,
                CteResult::new(name, columns, result.rows).with_column_types(column_types),
            );
        }

        let mut body = query.clone();
        body.with = None;
        self.inherit_transaction(SqlEngine::with_ctes_and_context(
            self.db_ref(),
            self.settings,
            ctes,
            self.security_context.clone(),
            self.session_gucs.clone(),
        ))
        .with_shared_routine_vars(self.routine_vars.clone())
        .with_cancellation(self.cancellation.clone())
        .execute_query(&body)
    }

    pub(crate) fn execute_query_with_recursive_ctes(
        &self,
        query: &Query,
        with: &With,
    ) -> Result<SqlResult> {
        match query.body.as_ref() {
            SetExpr::Insert(_) => {
                return Err(SqlError::Unsupported(
                    "CTEs feeding INSERT are not supported".to_string(),
                ));
            }
            SetExpr::Update(_) => {
                return Err(SqlError::Unsupported(
                    "CTEs feeding UPDATE are not supported".to_string(),
                ));
            }
            _ => {}
        }

        let mut ctes = self.ctes.clone();
        let demand = recursive_cte_row_demand(query);
        for cte in &with.cte_tables {
            let row_demand = demand
                .as_ref()
                .filter(|(name, _)| cte_key(name) == cte_key(&cte.alias.name.value))
                .map(|(_, rows)| *rows);
            let result = self.materialize_recursive_cte_bounded(cte, &ctes, row_demand)?;
            ctes.insert(cte_key(&result.name), result);
        }

        let mut body = query.clone();
        body.with = None;
        self.inherit_transaction(SqlEngine::with_ctes_and_context(
            self.db_ref(),
            self.settings,
            ctes,
            self.security_context.clone(),
            self.session_gucs.clone(),
        ))
        .with_shared_routine_vars(self.routine_vars.clone())
        .with_cancellation(self.cancellation.clone())
        .execute_query(&body)
    }

    pub(crate) fn materialize_recursive_cte(
        &self,
        cte: &sqlparser::ast::Cte,
        outer_ctes: &BTreeMap<String, CteResult>,
    ) -> Result<CteResult> {
        self.materialize_recursive_cte_bounded(cte, outer_ctes, None)
    }

    /// `row_demand`: the consumer reads at most this many rows of the CTE, in production order
    /// (`SELECT * FROM cte LIMIT n`), so the recursion may stop once it has produced them, as
    /// PostgreSQL's incremental worktable does. Whatever the demand, the materialized rows are
    /// bounded (BICDB_MAX_CTE_MATERIALIZED_BYTES): a recursion that never ends used to grow
    /// until the server process was killed for memory.
    pub(crate) fn materialize_recursive_cte_bounded(
        &self,
        cte: &sqlparser::ast::Cte,
        outer_ctes: &BTreeMap<String, CteResult>,
        row_demand: Option<usize>,
    ) -> Result<CteResult> {
        let name = cte.alias.name.value.clone();
        let key = cte_key(&name);
        // Under WITH RECURSIVE only a CTE that references its own name is
        // recursive (PostgreSQL rule). A sibling UNION ALL that does not was
        // iterated anyway: its branches produced the same rows every round
        // until the iteration limit.
        let self_referencing = cte_references_own_name(&cte.query, &name);
        let SetExpr::SetOperation {
            left,
            op: SetOperator::Union,
            set_quantifier,
            right,
        } = cte.query.body.as_ref()
        else {
            let engine = self
                .inherit_transaction(SqlEngine::with_ctes_and_context(
                    self.db_ref(),
                    self.settings,
                    outer_ctes.clone(),
                    self.security_context.clone(),
                    self.session_gucs.clone(),
                ))
                .with_shared_routine_vars(self.routine_vars.clone())
                .with_cancellation(self.cancellation.clone());
            // A consumer that reads only `row_demand` rows lets a plain CTE body stop early too
            // (its body may hold a recursion of its own).
            let limited = row_demand.and_then(|demand| {
                limit_recursive_term(&SetExpr::Query(cte.query.clone()), demand).and_then(
                    |limited| match limited {
                        SetExpr::Query(query) => Some(query),
                        _ => None,
                    },
                )
            });
            let result = engine.execute_query(limited.as_deref().unwrap_or(&cte.query))?;
            let columns = cte_columns(&name, &cte.alias.columns, &result.columns)?;
            return Ok(
                CteResult::new(name, columns, result.rows).with_column_types(result.column_types)
            );
        };
        if !self_referencing {
            let engine = self
                .inherit_transaction(SqlEngine::with_ctes_and_context(
                    self.db_ref(),
                    self.settings,
                    outer_ctes.clone(),
                    self.security_context.clone(),
                    self.session_gucs.clone(),
                ))
                .with_shared_routine_vars(self.routine_vars.clone())
                .with_cancellation(self.cancellation.clone());
            // A consumer that reads only `row_demand` rows lets a plain CTE body stop early too
            // (its body may hold a recursion of its own).
            let limited = row_demand.and_then(|demand| {
                limit_recursive_term(&SetExpr::Query(cte.query.clone()), demand).and_then(
                    |limited| match limited {
                        SetExpr::Query(query) => Some(query),
                        _ => None,
                    },
                )
            });
            let result = engine.execute_query(limited.as_deref().unwrap_or(&cte.query))?;
            let columns = cte_columns(&name, &cte.alias.columns, &result.columns)?;
            return Ok(
                CteResult::new(name, columns, result.rows).with_column_types(result.column_types)
            );
        }
        match set_quantifier {
            SetQuantifier::None | SetQuantifier::Distinct | SetQuantifier::All => {}
            _ => {
                return Err(SqlError::Unsupported(format!(
                    "recursive UNION {set_quantifier} is not supported"
                )));
            }
        }

        let anchor_engine = self
            .inherit_transaction(SqlEngine::with_ctes_and_context(
                self.db_ref(),
                self.settings,
                outer_ctes.clone(),
                self.security_context.clone(),
                self.session_gucs.clone(),
            ))
            .with_shared_routine_vars(self.routine_vars.clone())
            .with_cancellation(self.cancellation.clone());
        let anchor = anchor_engine.execute_set_expr(left)?;
        let columns = cte_columns(&name, &cte.alias.columns, &anchor.columns)?;
        let column_types = anchor.column_types;
        let mut rows = anchor.rows;
        let mut working_rows = rows.clone();
        let distinct = !matches!(set_quantifier, SetQuantifier::All);
        let mut materialized_bytes = sql_rows_memory_estimate(&rows);
        charge_recursive_cte(&name, materialized_bytes)?;
        if distinct {
            reject_unhashable_recursive_union(&column_types)?;
        }

        for iteration in 0..MAX_RECURSIVE_CTE_ITERATIONS {
            self.check_cancellation()?;
            if working_rows.is_empty() || row_demand.is_some_and(|demand| rows.len() >= demand) {
                break;
            }
            let mut ctes = outer_ctes.clone();
            ctes.insert(
                key.clone(),
                CteResult::new(name.clone(), columns.clone(), working_rows.clone())
                    .with_column_types(column_types.clone()),
            );
            let recursive_engine = self
                .inherit_transaction(SqlEngine::with_ctes_and_context(
                    self.db_ref(),
                    self.settings,
                    ctes,
                    self.security_context.clone(),
                    self.session_gucs.clone(),
                ))
                .with_shared_routine_vars(self.routine_vars.clone())
                .with_cancellation(self.cancellation.clone());
            // Under a row demand, a recursive term that is itself a query (e.g. one with its own
            // WITH RECURSIVE) needs only the rows still missing: pass the demand down as a LIMIT
            // so a nested recursion stops too. Only for UNION ALL, whose rows are kept in
            // production order without deduplication.
            let limited_right = row_demand
                .filter(|_| !distinct)
                .and_then(|demand| limit_recursive_term(right, demand.saturating_sub(rows.len())));
            let recursive =
                recursive_engine.execute_set_expr(limited_right.as_ref().unwrap_or(right))?;
            if recursive.columns.len() != columns.len() {
                return Err(SqlError::InvalidSql(format!(
                    "recursive CTE \"{name}\" returned {} columns, expected {}",
                    recursive.columns.len(),
                    columns.len()
                )));
            }
            let mut next_rows = recursive.rows;
            if distinct {
                let mut retained = Vec::new();
                for row in next_rows {
                    let mut duplicate = false;
                    for candidate in &rows {
                        if sql_rows_not_distinct_typed(candidate, &row, &column_types)? {
                            duplicate = true;
                            break;
                        }
                    }
                    if !duplicate {
                        retained.push(row);
                    }
                }
                next_rows = deduplicate_sql_rows_typed(retained, &column_types)?;
            }
            if next_rows.is_empty() {
                break;
            }
            // Retained twice: the accumulated result and the next iteration's working table.
            materialized_bytes =
                materialized_bytes.saturating_add(2 * sql_rows_memory_estimate(&next_rows));
            charge_recursive_cte(&name, materialized_bytes)?;
            rows.extend(next_rows.clone());
            working_rows = next_rows;
            if iteration + 1 == MAX_RECURSIVE_CTE_ITERATIONS {
                return Err(SqlError::Unsupported(format!(
                    "recursive CTE \"{name}\" exceeded {MAX_RECURSIVE_CTE_ITERATIONS} iterations"
                )));
            }
        }

        if let Some(demand) = row_demand {
            rows.truncate(demand);
        }
        Ok(CteResult::new(name, columns, rows).with_column_types(column_types))
    }

    pub(crate) fn cte(&self, name: &str) -> Option<&CteResult> {
        self.ctes.get(&cte_key(name))
    }

    pub(crate) fn get_record(&self, collection: &str, id: &str) -> Result<Option<Arc<Record>>> {
        let schema = load_schema_shared(self.db_ref(), collection)?;
        self.get_record_with_schema(collection, id, schema.as_deref())
    }

    pub(crate) fn raw_record_cache_key(&self, collection: &str, id: &str) -> RecordLookupCacheKey {
        RecordLookupCacheKey {
            collection: collection.to_string(),
            id: id.to_string(),
            tx_write_len: self.tx.map(Transaction::write_len),
        }
    }

    pub(crate) fn get_raw_record_cached(
        &self,
        collection: &str,
        id: &str,
    ) -> Result<Option<Arc<Record>>> {
        let key = self.raw_record_cache_key(collection, id);
        if let Some(record) = self.record_lookup_cache.borrow().get(&key).cloned() {
            return Ok(record);
        }
        #[cfg(test)]
        SQL_RECORD_STORAGE_GET_CALLS.with(|calls| *calls.borrow_mut() += 1);
        let record = match self.security_context.as_ref() {
            Some(ctx) => match self.tx {
                Some(tx) => tx
                    .get_with_context(ctx, collection, id)
                    .map_err(SqlError::from),
                None => self
                    .db_ref()
                    .get_with_context(ctx, collection, id)
                    .map_err(SqlError::from),
            },
            None => match self.tx {
                Some(tx) => tx.get(collection, id).map_err(SqlError::from),
                None => self.db_ref().get(collection, id).map_err(SqlError::from),
            },
        }?;
        self.record_lookup_cache
            .borrow_mut()
            .insert(key, record.clone());
        Ok(record)
    }

    pub(crate) fn get_record_with_schema(
        &self,
        collection: &str,
        id: &str,
        schema: Option<&TableSchema>,
    ) -> Result<Option<Arc<Record>>> {
        let record = self.get_raw_record_cached(collection, id)?;
        let Some(record) = record else {
            return Ok(None);
        };
        if rls_allows_record_with_schema(self, collection, PolicyAction::Select, &record, schema)? {
            Ok(Some(record))
        } else {
            Ok(None)
        }
    }

    pub(crate) fn scan_raw_records(&self, collection: &str) -> Result<Vec<Arc<Record>>> {
        let records = match self.security_context.as_ref() {
            Some(ctx) => match self.tx {
                Some(tx) => tx
                    .scan_collection_with_context(ctx, collection)
                    .map_err(SqlError::from),
                None => self
                    .db_ref()
                    .scan_collection_with_context(ctx, collection)
                    .map_err(SqlError::from),
            },
            None => match self.tx {
                Some(tx) => tx.scan_collection(collection).map_err(SqlError::from),
                None => self
                    .db_ref()
                    .scan_collection(collection)
                    .map_err(SqlError::from),
            },
        }?;
        Ok(records.into_iter().map(Arc::new).collect())
    }

    pub(crate) fn scan_records(&self, collection: &str) -> Result<Vec<Arc<Record>>> {
        let records = self.scan_raw_records(collection)?;
        if self
            .security_context
            .as_ref()
            .is_some_and(|ctx| ctx.bypass_policy.is_some())
        {
            return Ok(records);
        }
        let schema = load_schema(self.db_ref(), collection)?;
        if schema.as_ref().is_none_or(|schema| !schema.rls_enabled) {
            return Ok(records);
        }
        let mut filtered = Vec::with_capacity(records.len());
        for record in records {
            if rls_allows_record_with_schema(
                self,
                collection,
                PolicyAction::Select,
                &record,
                schema.as_ref(),
            )? {
                filtered.push(record);
            }
        }
        Ok(filtered)
    }

    pub(crate) fn record_ids_with_pending_candidates(
        &self,
        collection: &str,
        ids: Rc<[String]>,
    ) -> Rc<[String]> {
        let Some(tx) = self.tx else {
            return ids;
        };
        let pending_ids = tx.pending_record_ids_for_collection(collection);
        if pending_ids.is_empty() {
            return ids;
        }
        #[cfg(test)]
        SQL_PENDING_ID_MERGES.with(|merges| *merges.borrow_mut() += 1);
        let mut merged = ids.iter().cloned().collect::<BTreeSet<String>>();
        merged.extend(pending_ids);
        Rc::from(merged.into_iter().collect::<Vec<String>>())
    }

    pub(crate) fn record_ids_with_filtered_pending_candidates<F>(
        &self,
        collection: &str,
        ids: Rc<[String]>,
        mut predicate: F,
    ) -> Result<Rc<[String]>>
    where
        F: FnMut(&Record) -> Result<bool>,
    {
        let Some(tx) = self.tx else {
            return Ok(ids);
        };
        let pending_ids = tx.pending_record_ids_for_collection(collection);
        if pending_ids.is_empty() {
            return Ok(ids);
        }
        #[cfg(test)]
        SQL_PENDING_ID_MERGES.with(|merges| *merges.borrow_mut() += 1);
        let mut merged = ids.iter().cloned().collect::<BTreeSet<String>>();
        for id in pending_ids {
            merged.remove(&id);
            if let Some(record) = tx
                .get_for_integrity_check(collection, &id)
                .map_err(SqlError::from)?
            {
                if predicate(&record)? {
                    merged.insert(id);
                }
            }
        }
        Ok(Rc::from(merged.into_iter().collect::<Vec<String>>()))
    }

    pub(crate) fn record_ids_with_pending_index_lookup_candidates(
        &self,
        collection: &str,
        index: &IndexDefinition,
        prefix: &[IndexValue],
        ids: Rc<[String]>,
    ) -> Result<Rc<[String]>> {
        self.record_ids_with_filtered_pending_candidates(collection, ids, |record| {
            let key = index.key_for_record(record);
            Ok(key.starts_with(prefix))
        })
    }

    fn reconcile_snapshot_index<T: Ord>(
        &self,
        candidates: &mut Vec<T>,
        name: &str,
        prefix: &[IndexValue],
        bounds: Option<(Option<&IndexValue>, Option<&IndexValue>)>,
        filters: &[(usize, IndexValue)],
        locator: impl Fn(String, RowId) -> T,
    ) -> Result<()> {
        let Some(tx) = self.tx else {
            return Ok(());
        };
        let changes =
            tx.postgres_snapshot_index_changes(name, prefix, bounds, filters, &self.cancellation)?;
        if !changes.is_empty() {
            let by_locator: BTreeMap<T, bool> = changes
                .into_iter()
                .map(|(id, rowid, matches)| (locator(id, rowid), matches))
                .collect();
            candidates.retain(|key| by_locator.get(key).copied().unwrap_or(true));
            candidates.extend(
                by_locator
                    .into_iter()
                    .filter_map(|(key, matches)| matches.then_some(key)),
            );
            candidates.sort_unstable();
            candidates.dedup();
        }
        Ok(())
    }

    pub(crate) fn range_index_rowids_for_snapshot(
        &self,
        name: &str,
        prefix: &[IndexValue],
        lower: Option<&IndexValue>,
        upper: Option<&IndexValue>,
        filters: &[(usize, IndexValue)],
    ) -> Result<Vec<RowId>> {
        if let Some(tx) = self.tx {
            tx.observe_postgres_index_range(name, prefix, lower, upper)?;
        }
        let mut rows = self
            .db_ref()
            .range_index_with_prefix_filters_rowids(name, prefix, lower, upper, filters)?;
        self.reconcile_snapshot_index(
            &mut rows,
            name,
            prefix,
            Some((lower, upper)),
            filters,
            |_, rowid| rowid,
        )?;
        Ok(rows)
    }

    pub(crate) fn range_index_pks_for_snapshot(
        &self,
        name: &str,
        prefix: &[IndexValue],
        lower: Option<&IndexValue>,
        upper: Option<&IndexValue>,
        filters: &[(usize, IndexValue)],
    ) -> Result<Vec<String>> {
        if let Some(tx) = self.tx {
            tx.observe_postgres_index_range(name, prefix, lower, upper)?;
        }
        let mut rows = self
            .db_ref()
            .range_index_with_prefix_filters(name, prefix, lower, upper, filters)?;
        self.reconcile_snapshot_index(
            &mut rows,
            name,
            prefix,
            Some((lower, upper)),
            filters,
            |id, _| id,
        )?;
        Ok(rows)
    }

    pub(crate) fn single_field_range_index_for_snapshot(
        &self,
        name: &str,
        lower: Option<&IndexValue>,
        upper: Option<&IndexValue>,
    ) -> Result<Vec<String>> {
        if let Some(tx) = self.tx {
            tx.observe_postgres_index_range(name, &[], lower, upper)?;
        }
        let mut rows = self.db_ref().range_index(name, lower, upper)?;
        self.reconcile_snapshot_index(&mut rows, name, &[], Some((lower, upper)), &[], |id, _| id)?;
        Ok(rows)
    }

    pub(crate) fn lookup_index_rowids_cached(
        &self,
        index_name: &str,
        prefix: &[IndexValue],
    ) -> Result<Rc<[RowId]>> {
        if let Some(tx) = self.tx {
            tx.observe_postgres_index_prefix(index_name, prefix)?;
        }
        if let Some(rowids) = self
            .rowid_index_lookup_cache
            .borrow()
            .get(index_name)
            .and_then(|per_index| per_index.get(prefix))
            .cloned()
        {
            return Ok(rowids);
        }
        #[cfg(test)]
        SQL_INDEX_STORAGE_LOOKUP_CALLS.with(|calls| *calls.borrow_mut() += 1);
        let mut rowids = self.db_ref().lookup_index_rowids(index_name, prefix)?;
        self.reconcile_snapshot_index(&mut rowids, index_name, prefix, None, &[], |_, rowid| {
            rowid
        })?;
        let rowids: Rc<[RowId]> = Rc::from(rowids);
        self.rowid_index_lookup_cache
            .borrow_mut()
            .entry(index_name.to_string())
            .or_default()
            .insert(prefix.to_vec(), Rc::clone(&rowids));
        Ok(rowids)
    }

    pub(crate) fn lookup_index_cached(
        &self,
        index_name: &str,
        prefix: &[IndexValue],
    ) -> Result<Rc<[String]>> {
        if let Some(tx) = self.tx {
            tx.observe_postgres_index_prefix(index_name, prefix)?;
        }
        if let Some(ids) = self
            .index_lookup_cache
            .borrow()
            .get(index_name)
            .and_then(|per_index| per_index.get(prefix))
            .cloned()
        {
            return Ok(ids);
        }
        #[cfg(test)]
        SQL_INDEX_STORAGE_LOOKUP_CALLS.with(|calls| *calls.borrow_mut() += 1);
        let mut ids = self.db_ref().lookup_index(index_name, prefix)?;
        self.reconcile_snapshot_index(&mut ids, index_name, prefix, None, &[], |id, _| id)?;
        let ids: Rc<[String]> = Rc::from(ids);
        self.index_lookup_cache
            .borrow_mut()
            .entry(index_name.to_string())
            .or_default()
            .insert(prefix.to_vec(), Rc::clone(&ids));
        Ok(ids)
    }

    pub(crate) fn record_ids_with_pending_index_range_candidates(
        &self,
        collection: &str,
        index: &IndexDefinition,
        prefix: &[IndexValue],
        lower: Option<&IndexValue>,
        upper: Option<&IndexValue>,
        filters: &[(usize, IndexValue)],
        ids: Rc<[String]>,
    ) -> Result<Rc<[String]>> {
        self.record_ids_with_filtered_pending_candidates(collection, ids, |record| {
            let key = index.key_for_record(record);
            Ok(index_key_matches_prefix_range_and_filters(
                &key, prefix, lower, upper, filters,
            ))
        })
    }

    pub(crate) fn index_definition_for_scan(
        &self,
        collection: &str,
        index_name: &str,
    ) -> Option<IndexDefinition> {
        sql_index_definitions_for_collection(self.db_ref(), collection)
            .into_iter()
            .find(|index| index.name == index_name || index.name.eq_ignore_ascii_case(index_name))
    }

    /// Whether an exact typed record id names a row this statement can see,
    /// including rows written earlier in the enclosing transaction. A miss
    /// falls back to a full typed-identity scan, so probing only committed
    /// state turned every lookup of a same-transaction row into a table scan
    /// (once per outer row under a correlated subquery).
    pub(crate) fn primary_key_record_id_exists_unchecked(
        &self,
        table: &str,
        record_id: &str,
    ) -> Result<bool> {
        #[cfg(test)]
        SQL_PRIMARY_KEY_EXISTENCE_PROBES.with(|calls| *calls.borrow_mut() += 1);
        if self.db_ref().get_unchecked(table, record_id)?.is_some() {
            return Ok(true);
        }
        match self.tx {
            Some(tx) => Ok(tx
                .get_visible_record_unchecked(table, record_id)
                .map_err(SqlError::from)?
                .is_some()),
            None => Ok(false),
        }
    }

    pub(crate) fn scan_record_ids_with_prefix(
        &self,
        collection: &str,
        prefix: &str,
    ) -> Result<Vec<String>> {
        match (self.security_context.as_ref(), self.tx) {
            (None, Some(tx)) => tx
                .scan_collection_record_ids_with_prefix_unchecked(collection, prefix)
                .map_err(SqlError::from),
            _ => self
                .db_ref()
                .scan_collection_record_ids_with_prefix_unchecked(collection, prefix)
                .map_err(SqlError::from),
        }
    }

    /// Record-id candidates of `collection` within `(lower, upper)` in id
    /// order, read from one seek of the id key space; see
    /// [`bicdb_core::Transaction::scan_collection_record_key_candidates_in_range_unchecked`].
    /// Locator planning only: every id resolves through the visible-row path.
    pub(crate) fn record_key_candidates_in_range(
        &self,
        collection: &str,
        lower: std::ops::Bound<&str>,
        upper: std::ops::Bound<&str>,
        descending: bool,
        limit: usize,
    ) -> Result<(Vec<String>, bool)> {
        match self.tx {
            Some(tx) => tx.scan_collection_record_key_candidates_in_range_unchecked(
                collection, lower, upper, descending, limit,
            ),
            None => self
                .db_ref()
                .scan_collection_record_key_candidates_in_range_unchecked(
                    collection, lower, upper, descending, limit,
                ),
        }
        .map_err(SqlError::from)
    }

    pub(crate) fn load_ann_records_if_enabled(
        &self,
        collection: &str,
        select: &Select,
        query: &Query,
    ) -> Result<Option<Vec<Record>>> {
        if self.settings.vector_search != VectorSearchMode::Ann
            || select.selection.is_some()
            || has_aggregates(&select.projection)
            || !self.db_ref().has_vector_index(collection)
        {
            return Ok(None);
        }
        let Some((vector_order, limit)) = ann_vector_order(query)? else {
            return Ok(None);
        };
        let Some(metric) = vector_order.metric.vector_metric() else {
            return Ok(None);
        };
        if self.security_context.is_some() {
            return Ok(None);
        }
        if load_schema(self.db_ref(), collection)?.is_some_and(|schema| schema.rls_enabled) {
            return Ok(None);
        }
        self.check_cancellation()?;
        let results = self.db_ref().search_vector_ann_with_metric_cancellable(
            collection,
            &vector_order.query,
            limit,
            self.settings.ef_search,
            metric,
            &self.cancellation,
        )?;
        self.check_cancellation()?;
        let records = results
            .into_iter()
            .map(|result| result.record)
            .collect::<Vec<_>>();
        sql_profile_index_lookup();
        sql_profile_records_materialized(&records);
        Ok(Some(records))
    }

    pub(crate) fn try_single_table_indexed_extreme_aggregate(
        &self,
        from: &TableWithJoins,
        select: &Select,
    ) -> Result<Option<SqlResult>> {
        let TableFactor::Table {
            name,
            alias,
            args: None,
            ..
        } = &from.relation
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
        let collection = resolve_session_relation_name(self.db_ref(), &collection)?;
        let schema = load_schema_shared(self.db_ref(), &collection)?;
        self.execute_indexed_extreme_aggregate(&collection, &alias_name, select, schema.as_deref())
    }

    pub(crate) fn execute_indexed_extreme_aggregate(
        &self,
        collection: &str,
        alias: &str,
        select: &Select,
        schema: Option<&TableSchema>,
    ) -> Result<Option<SqlResult>> {
        let Some(schema) = schema else {
            return Ok(None);
        };
        if self.security_context.is_some() || schema.rls_enabled {
            return Ok(None);
        }
        let [item] = select.projection.as_slice() else {
            return Ok(None);
        };
        let (expr, alias_name) = match item {
            SelectItem::UnnamedExpr(expr) => (expr, None),
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias.value.clone())),
            _ => return Ok(None),
        };
        let Ok((aggregate, cast)) = aggregate_from_expr(expr, Some(schema)) else {
            return Ok(None);
        };
        if cast.is_some() {
            return Ok(None);
        }
        let (field, greatest) = match &aggregate {
            Aggregate::Min(field, _) => (field, false),
            Aggregate::Max(field, _) => (field, true),
            _ => return Ok(None),
        };
        let Some(column) = primary_key_column_for_field(schema, collection, alias, field) else {
            return Ok(None);
        };
        let primary_key_columns = primary_key_columns_for_schema(schema);
        let Some(extreme_idx) = primary_key_columns
            .iter()
            .position(|candidate| candidate.eq_ignore_ascii_case(&column))
        else {
            return Ok(None);
        };
        let Some(bindings) = self.primary_key_equality_bindings(
            select.selection.as_ref(),
            collection,
            alias,
            schema,
            &primary_key_columns,
        )?
        else {
            return Ok(None);
        };
        if bindings
            .iter()
            .take(extreme_idx)
            .any(|binding| binding.is_none())
        {
            return Ok(None);
        }
        if bindings[extreme_idx].is_some() {
            return Ok(None);
        }

        // This fast path reads real data, so it needs the same SELECT
        // privilege every other read path takes. It sits BEFORE the check
        // at the ordinary dispatch site, so without this an unprivileged
        // role could read min/max of any table's primary key — and with a
        // composite key, bind the leading columns and use it as an
        // existence and range oracle over another tenant's records. The
        // sibling call site of this same function is already after the
        // gate; only this one was not.
        self.require_relation_privilege(collection, "SELECT")?;

        let prefix_values = bindings
            .iter()
            .take(extreme_idx)
            .flatten()
            .cloned()
            .collect::<Vec<_>>();
        let committed_primary_key_extreme_is_safe = self.tx.is_none_or(|tx| {
            tx.write_len() == 0 && tx.isolation() == bicdb_core::TransactionIsolation::ReadCommitted
        });
        if committed_primary_key_extreme_is_safe && !primary_key_requires_typed_identity(schema) {
            if let Some(index) = readable_primary_key_index_for_schema(self.db_ref(), schema) {
                let prefix = prefix_values
                    .iter()
                    .cloned()
                    .map(index_value_from_sql)
                    .collect::<Result<Vec<_>>>()?;
                let filters = bindings
                    .iter()
                    .enumerate()
                    .skip(extreme_idx + 1)
                    .filter_map(|(idx, value)| value.clone().map(|value| (idx, value)))
                    .map(|(idx, value)| Ok((idx, index_value_from_sql(value)?)))
                    .collect::<Result<Vec<_>>>()?;
                sql_profile_index_lookup();
                if let Some(best) = self
                    .db_ref()
                    .lookup_index_extreme_with_filters(
                        &index.name,
                        prefix.as_slice(),
                        greatest,
                        filters.as_slice(),
                    )?
                    .and_then(|(key, _)| key.get(extreme_idx).map(sql_value_from_index_value))
                {
                    if !matches!(best, SqlValue::Null) {
                        let column_name = alias_name.unwrap_or_else(|| aggregate.column_name());
                        let column_types = vec![aggregate_result_pg_type(&aggregate, Some(schema))];
                        return Ok(Some(
                            SqlResult::new(vec![column_name], vec![vec![best]])
                                .with_column_types(column_types),
                        ));
                    }
                }
            }
        }
        sql_profile_index_lookup();
        if extreme_idx == 0 && primary_key_record_id_orders_like_values(schema) {
            // The key lives only in the record id, and those ids sort like the
            // key: the extreme is the first visible id from that end. The
            // fallback below enumerates and fetches every row, which on a
            // reopened server-paged table is a walk of the whole heap.
            const EXTREME_CANDIDATE_BATCH: usize = 64;
            let mut resume_after: Option<String> = None;
            let mut best = SqlValue::Null;
            'candidates: loop {
                self.check_cancellation()?;
                let past = match resume_after.as_deref() {
                    Some(id) => std::ops::Bound::Excluded(id),
                    None => std::ops::Bound::Unbounded,
                };
                let (lower, upper) = if greatest {
                    (std::ops::Bound::Unbounded, past)
                } else {
                    (past, std::ops::Bound::Unbounded)
                };
                let (ids, complete) = self.record_key_candidates_in_range(
                    collection,
                    lower,
                    upper,
                    greatest,
                    EXTREME_CANDIDATE_BATCH,
                )?;
                for id in &ids {
                    // Resolves visibility: a deleted or invisible key is skipped.
                    let Some(values) = self.primary_key_values_for_record_id(
                        collection,
                        schema,
                        &primary_key_columns,
                        id,
                    )?
                    else {
                        continue;
                    };
                    if let Some(value) = values
                        .into_iter()
                        .next()
                        .filter(|value| !matches!(value, SqlValue::Null))
                    {
                        best = value;
                        break 'candidates;
                    }
                }
                match ids.last() {
                    Some(last) if !complete => resume_after = Some(last.clone()),
                    _ => break,
                }
            }
            let column_name = alias_name.unwrap_or_else(|| aggregate.column_name());
            let column_types = vec![aggregate_result_pg_type(&aggregate, Some(schema))];
            return Ok(Some(
                SqlResult::new(vec![column_name], vec![vec![best]]).with_column_types(column_types),
            ));
        }
        let id_prefix = if prefix_values.is_empty() {
            String::new()
        } else {
            composite_record_id_prefix_from_values(schema, &primary_key_columns, &prefix_values)?
        };
        let ids =
            self.primary_key_prefix_record_ids(collection, schema, &prefix_values, &id_prefix)?;
        let mut best = SqlValue::Null;
        for id in ids.iter() {
            let Some(values) = self.primary_key_values_for_record_id(
                collection,
                schema,
                &primary_key_columns,
                id,
            )?
            else {
                return Ok(None);
            };
            if !primary_key_values_match_bindings(schema, &primary_key_columns, &values, &bindings)?
            {
                continue;
            }
            let value = values.get(extreme_idx).cloned().unwrap_or(SqlValue::Null);
            if matches!(value, SqlValue::Null) {
                continue;
            }
            if matches!(best, SqlValue::Null) {
                best = value;
                continue;
            }
            let column = schema
                .column(&primary_key_columns[extreme_idx])
                .ok_or_else(|| SqlError::Unsupported("missing primary key column".into()))?;
            let ordering = column_typed_compare(column, &value, &best)?;
            if ordering
                == if greatest {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            {
                best = value;
            }
        }
        let column_name = alias_name.unwrap_or_else(|| aggregate.column_name());
        let column_types = vec![aggregate_result_pg_type(&aggregate, Some(schema))];
        Ok(Some(
            SqlResult::new(vec![column_name], vec![vec![best]]).with_column_types(column_types),
        ))
    }

    /// Typed record identities are storage locators, not SQL literals. Read
    /// their logical values through the same decoder used by row projection.
    pub(crate) fn primary_key_values_for_record_id(
        &self,
        table: &str,
        schema: &TableSchema,
        columns: &[String],
        id: &str,
    ) -> Result<Option<Vec<SqlValue>>> {
        if primary_key_requires_typed_identity(schema) {
            return Ok(self
                .get_raw_record_cached(table, id)?
                .map(|record| record_column_values(&record, schema, columns)));
        }
        primary_key_values_from_record_id(schema, columns, id)
    }

    pub(crate) fn primary_key_equality_bindings(
        &self,
        selection: Option<&Expr>,
        table: &str,
        alias: &str,
        schema: &TableSchema,
        primary_key_columns: &[String],
    ) -> Result<Option<Vec<Option<SqlValue>>>> {
        let mut bindings = vec![None; primary_key_columns.len()];
        let Some(selection) = selection else {
            return Ok(Some(bindings));
        };
        for term in and_terms(selection) {
            let Expr::BinaryOp {
                left,
                op: BinaryOperator::Eq,
                right,
            } = term
            else {
                return Ok(None);
            };
            let binding = if let Some(idx) =
                self.primary_key_expr_index(left, table, alias, Some(schema), primary_key_columns)?
            {
                if self.expr_references_table(right, table, alias, Some(schema))? {
                    return Ok(None);
                }
                Some((idx, self.eval_dynamic_bound_expr(right)?))
            } else if let Some(idx) =
                self.primary_key_expr_index(right, table, alias, Some(schema), primary_key_columns)?
            {
                if self.expr_references_table(left, table, alias, Some(schema))? {
                    return Ok(None);
                }
                Some((idx, self.eval_dynamic_bound_expr(left)?))
            } else {
                None
            };
            let Some((idx, value)) = binding else {
                return Ok(None);
            };
            if bindings[idx]
                .as_ref()
                .is_some_and(|existing| !values_equal(existing, &value))
            {
                return Ok(None);
            }
            bindings[idx] = Some(value);
        }
        Ok(Some(bindings))
    }

    pub(crate) fn primary_key_prefix_record_ids(
        &self,
        table: &str,
        schema: &TableSchema,
        prefix_values: &[SqlValue],
        record_id_prefix: &str,
    ) -> Result<Rc<[String]>> {
        if self.security_context.is_none() && !primary_key_requires_typed_identity(schema) {
            if let Some(index) = readable_primary_key_index_for_schema(self.db_ref(), schema) {
                let prefix = prefix_values
                    .iter()
                    .cloned()
                    .map(index_value_from_sql)
                    .collect::<Result<Vec<_>>>()?;
                if !prefix.is_empty() {
                    let ids = self
                        .db_ref()
                        .lookup_index(&index.name, prefix.as_slice())
                        .map_err(SqlError::from)?;
                    return self.record_ids_with_pending_index_lookup_candidates(
                        table,
                        &index,
                        prefix.as_slice(),
                        Rc::from(ids),
                    );
                }
            }
        }
        sql_profile_record_id_prefix_scan();
        let typed_prefix = primary_key_prefix_requires_typed_identity(schema, prefix_values.len());
        // A typed key prefix (e.g. the NUMERIC leading column of a composite
        // key) used to scan every record id of the table and parse every
        // record to compare the prefix: one table walk per lookup, and per
        // outer row under a correlated subquery. When the prefix columns have
        // canonical labels, equal values encode to the same leading record-id
        // cells, so the physical prefix (computed the way record ids are,
        // after the column cast) already holds every candidate; the typed
        // comparison below still re-checks each of them.
        let canonical_prefix = typed_prefix
            .then(|| self.canonical_typed_record_id_prefix(schema, prefix_values))
            .flatten();
        let physical_prefix = match (&canonical_prefix, typed_prefix) {
            (Some(prefix), _) => prefix.as_str(),
            (None, true) => "",
            (None, false) => record_id_prefix,
        };
        // The canonical prefix is a contiguous record-id range, read as keys
        // from one seek. The prefix id scan still walks (and, in server-paged
        // storage, deserializes) every row of the table to filter by id; the
        // range candidates are a superset (deleted keys may appear) and every
        // one is resolved and re-checked below.
        let ids = match canonical_prefix
            .as_deref()
            .and_then(|prefix| record_id_prefix_successor(prefix).map(|end| (prefix, end)))
        {
            Some((prefix, end)) => {
                self.record_key_candidates_in_range(
                    table,
                    std::ops::Bound::Included(prefix),
                    std::ops::Bound::Excluded(end.as_str()),
                    false,
                    usize::MAX,
                )?
                .0
            }
            None => self.scan_record_ids_with_prefix(table, physical_prefix)?,
        };
        if !typed_prefix {
            return Ok(Rc::from(ids));
        }

        let primary_key_columns = primary_key_columns_for_schema(schema);
        let prefix_columns = &primary_key_columns[..prefix_values.len()];
        let mut matched = Vec::new();
        for id in ids {
            // Locator planning: the ids that match resolve to rows only
            // through the policy-filtered record paths.
            let Some(record) = self.get_raw_record_cached(table, &id)? else {
                continue;
            };
            let values = record_column_values(&record, schema, prefix_columns);
            if typed_column_values_not_distinct(schema, prefix_columns, &values, prefix_values)? {
                matched.push(id);
            }
        }
        Ok(Rc::from(matched))
    }

    /// The physical record-id prefix shared by every row whose leading key
    /// columns equal `prefix_values`, or `None` when it is not definitive (a
    /// non-canonical label, a NULL, a value that does not cast to the column
    /// type) and the caller must keep the full-table fallback.
    fn canonical_typed_record_id_prefix(
        &self,
        schema: &TableSchema,
        prefix_values: &[SqlValue],
    ) -> Option<String> {
        let primary_key_columns = primary_key_columns_for_schema(schema);
        // A full key is an exact lookup, not a prefix; a one-column record
        // id is a bare cell with no composite framing to prefix.
        if schema.has_hidden_primary_key()
            || prefix_values.is_empty()
            || primary_key_columns.len() < 2
            || prefix_values.len() >= primary_key_columns.len()
            || !primary_key_prefix_label_is_canonical(schema, prefix_values.len())
        {
            return None;
        }
        let mut cast = Vec::with_capacity(prefix_values.len());
        for (column, value) in primary_key_columns.iter().zip(prefix_values) {
            if matches!(value, SqlValue::Null) {
                return None;
            }
            let column_schema = schema.column(column)?;
            cast.push(cast_value_to_column_type(value.clone(), column_schema).ok()?);
        }
        composite_record_id_prefix_from_values(schema, &primary_key_columns, &cast).ok()
    }

    pub(crate) fn primary_key_expr_index(
        &self,
        expr: &Expr,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        primary_key_columns: &[String],
    ) -> Result<Option<usize>> {
        let Some(Expr::Identifier(ident)) =
            normalize_table_lookup_field_expr(expr, table, alias, schema)
        else {
            return Ok(None);
        };
        Ok(primary_key_columns
            .iter()
            .position(|column| column == &ident.value))
    }

    /// Require SELECT on every base table an EXPLAIN'd query references, so
    /// EXPLAIN (and EXPLAIN ANALYZE) cannot leak plan shape, row estimates, or
    /// actual counts for a relation the role has no privilege to read.
    pub(crate) fn require_explained_relations_readable(&self, select: &Select) -> Result<()> {
        for from in &select.from {
            for factor in
                std::iter::once(&from.relation).chain(from.joins.iter().map(|join| &join.relation))
            {
                if let TableFactor::Table { name, .. } = factor {
                    let collection = relation_name(name)?;
                    if !is_virtual_table(&collection) {
                        self.require_relation_privilege(&collection, "SELECT")?;
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) fn execute_explain(
        &self,
        statement: &Statement,
        analyze: bool,
    ) -> Result<SqlResult> {
        let Statement::Query(query) = statement else {
            return Err(SqlError::Unsupported(
                "EXPLAIN supports only SELECT statements".to_string(),
            ));
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            return Err(SqlError::Unsupported(
                "EXPLAIN supports only simple SELECT statements".to_string(),
            ));
        };
        // EXPLAIN requires the underlying statement's privileges, exactly as
        // PostgreSQL does. Without this, the plan shape and `EstimatedRows`
        // are an existence/cardinality oracle on a table the role cannot read,
        // and `EXPLAIN ANALYZE` goes further — it executes the query and
        // reports `ActualRows`, a real matching-row count. Gate every base
        // table in the FROM (relation and joins) up front; virtual/system
        // tables carry their own gates and are checked when scanned.
        self.require_explained_relations_readable(select)?;
        if select.from.is_empty() {
            return Ok(SqlResult::new(
                vec!["QUERY PLAN".to_string()],
                vec![vec![SqlValue::String("Result".to_string())]],
            ));
        }
        if select.from.len() != 1 {
            return Err(SqlError::Unsupported(
                "EXPLAIN supports one FROM collection".to_string(),
            ));
        }
        if !select.from[0].joins.is_empty() {
            let lines = self.explain_row_join(select, analyze)?;
            return Ok(SqlResult::new(
                vec!["QUERY PLAN".to_string()],
                lines
                    .into_iter()
                    .map(|line| vec![SqlValue::String(line)])
                    .collect(),
            ));
        }
        let TableFactor::Table { name, alias, .. } = &select.from[0].relation else {
            return Err(SqlError::Unsupported(
                "EXPLAIN supports table SELECT statements".to_string(),
            ));
        };
        if !analyze {
            if let Some(plan) = self.index_only_count_plan(&select.from[0], select, query)? {
                return Ok(SqlResult::new(
                    vec!["QUERY PLAN".to_string()],
                    vec![
                        vec![SqlValue::String(format!("IndexOnlyScan {}", plan.index))],
                        vec![SqlValue::String(format!(
                            "PrefixKeys {}",
                            plan.prefix.len()
                        ))],
                    ],
                ));
            }
        }
        let collection = relation_name(name)?;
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
        let plan = if is_virtual_table(&collection) {
            QueryPlan::full_scan()
        } else {
            self.plan_query(&collection, &alias_name, select, query)?
        };
        let planner_lines = plan.explain_lines();
        if analyze {
            // Execute the statement exactly as a client would and describe
            // the access path that execution recorded.
            let started = Instant::now();
            let (result, decisions) =
                crate::plan_diagnostics::capture(|| self.execute_query(query));
            let elapsed = started.elapsed();
            let result = result?;
            let executed = ExecutedAccess::from_decisions(&decisions);
            let mut lines = explain_access_lines(&plan, planner_lines, executed.as_ref());
            // Rows fetched are counted before the row policies filter them:
            // for a reader under a policy that count would reveal how many
            // rows it may not see (another tenant's matching rows). It is
            // omitted whenever any table the statement read is policy
            // filtered for this session; ActualRows is post-policy.
            let fetched = decisions
                .iter()
                .rev()
                .find(|decision| decision.chooser != "planner" || decision.rows_fetched.is_some())
                .and_then(|decision| decision.rows_fetched);
            if let Some(fetched) = fetched {
                if !self.any_policy_filtered_read(&decisions)? {
                    lines.push(format!("ActualRowsFetched {fetched}"));
                }
            }
            lines.push(format!("ActualRows {}", result.rows.len()));
            lines.push(format!(
                "ActualTimeMs {:.3}",
                elapsed.as_secs_f64() * 1000.0
            ));
            return Ok(SqlResult::new(
                vec!["QUERY PLAN".to_string()],
                lines
                    .into_iter()
                    .map(|line| vec![SqlValue::String(line)])
                    .collect(),
            ));
        }
        let executed = if is_virtual_table(&collection) {
            None
        } else {
            self.predicted_executed_access(
                &select.from[0],
                select,
                query,
                &collection,
                &alias_name,
            )?
        };
        let lines = explain_access_lines(&plan, planner_lines, executed.as_ref());
        Ok(SqlResult::new(
            vec!["QUERY PLAN".to_string()],
            lines
                .into_iter()
                .map(|line| vec![SqlValue::String(line)])
                .collect(),
        ))
    }

    pub(crate) fn explain_row_join(&self, select: &Select, analyze: bool) -> Result<Vec<String>> {
        let (relation, joins) =
            self.plan_row_join_order(&select.from[0], select.selection.as_ref())?;
        let mut order = vec![table_factor_explain_name(&relation)?];
        order.extend(
            joins
                .iter()
                .map(|join| table_factor_explain_name(&join.relation))
                .collect::<Result<Vec<_>>>()?,
        );
        let estimated_rows = order
            .iter()
            .filter_map(|name| {
                self.db_ref()
                    .table_statistics(name)
                    .map(|stats| stats.row_count)
            })
            .min()
            .unwrap_or(0);
        let mut lines = vec![
            "NestedLoopJoin".to_string(),
            format!("JoinOrder {}", order.join(" -> ")),
            format!("EstimatedRows {estimated_rows}"),
            format!(
                "Cost {:.3}",
                estimated_rows as f64 + order.len() as f64 * 20.0
            ),
        ];
        if analyze {
            let started = Instant::now();
            let row_set = self.row_set_from_table_with_joins(&select.from[0])?;
            lines.push(format!("ActualRows {}", row_set.rows.len()));
            lines.push(format!(
                "ActualTimeMs {:.3}",
                started.elapsed().as_secs_f64() * 1000.0
            ));
        }
        Ok(lines)
    }

    pub(crate) fn plan_query(
        &self,
        collection: &str,
        alias: &str,
        select: &Select,
        query: &Query,
    ) -> Result<QueryPlan> {
        let planning_started = crate::plan_diagnostics::active().then(std::time::Instant::now);
        let stats = self.db_ref().table_statistics(collection);
        // Row-count estimate for costing. Without ANALYZE stats (the common case —
        // e.g. some external workloads never run ANALYZE), fall back to the collection's cheap
        // O(shards) live record count, NOT a full table scan: the old
        // `scan_records().len()` materialized every row on EVERY query, so query
        // cost grew linearly with table size — an in-run decay on every SELECT
        // against a growing table (orders/order_line/history). Only if even the
        // cheap count is unavailable (e.g. a virtual/system table) do we scan.
        let total_rows = stats.map(|stats| stats.row_count).unwrap_or_else(|| {
            self.db_ref()
                .estimated_record_count(collection)
                .or_else(|_| self.scan_records(collection).map(|records| records.len()))
                .unwrap_or(0)
        });
        let schema = load_schema(self.db_ref(), collection)?;
        let full_scan_rows = match (&select.selection, schema.as_ref(), stats) {
            (Some(selection), Some(schema), Some(stats)) => self
                .estimate_range_predicate_rows(collection, alias, schema, selection, stats)?
                .unwrap_or(total_rows),
            (Some(selection), Some(schema), None) => self
                .estimate_network_default_predicate_rows(
                    collection, alias, schema, selection, total_rows,
                )?
                .unwrap_or(total_rows),
            _ => total_rows,
        };
        let mut full_scan = QueryPlan::full_scan_with_estimate(full_scan_rows);
        full_scan.estimated_cost = total_rows as f64;
        let mut candidates = vec![full_scan];

        let mut contradiction = false;
        if let Some(selection) = &select.selection {
            contradiction = !crate::plan_diagnostics::contradiction_detection_disabled()
                && schema.as_ref().is_some_and(|schema| {
                    self.selection_is_contradictory(alias, schema, selection)
                });
            if contradiction
                || crate::engine::predicates_locators::selection_has_false_term(selection)
            {
                candidates.push(QueryPlan {
                    kind: PlanKind::PrimaryKeyInLookup {
                        record_ids: Vec::new(),
                    },
                    estimated_rows: 0,
                    estimated_cost: 0.0,
                });
            }
            if let Some(IndexValue::String(record_id)) = equality_value(selection, &IndexField::Id)?
            {
                candidates.push(QueryPlan {
                    kind: PlanKind::PrimaryKeyLookup { record_id },
                    estimated_rows: 1,
                    estimated_cost: 0.5,
                });
            }
            if let Some(schema) = schema.as_ref() {
                if let Some(candidate) =
                    self.primary_key_in_list_candidate(collection, alias, schema, selection)?
                {
                    candidates.push(candidate);
                }
            }
            if let Some(schema) = schema.as_ref() {
                if let Some(candidate) = self.primary_key_filter_candidate(
                    collection, alias, schema, selection, total_rows,
                )? {
                    candidates.push(candidate);
                }
            }
            if let Some(schema) = schema.as_ref() {
                if let Some(candidate) = self
                    .primary_key_record_id_range_candidate(collection, alias, schema, selection)?
                {
                    candidates.push(candidate);
                }
            }
        }

        let unusable_primary_key_index = schema
            .as_ref()
            .filter(|schema| primary_key_index_is_unreadable(schema))
            .map(TableSchema::primary_key_constraint_name);
        let indexes = sql_index_definitions_for_collection(self.db_ref(), collection)
            .into_iter()
            .filter(|index| {
                unusable_primary_key_index
                    .as_ref()
                    .is_none_or(|name| !index.name.eq_ignore_ascii_case(name))
            })
            .collect::<Vec<_>>();

        if let Some(selection) = self.rls_index_candidate_selection(
            collection,
            alias,
            schema.as_ref(),
            select.selection.as_ref(),
            false,
        )? {
            // Existing structural locator planning retains expressions. Never
            // execute policy InitPlans merely to EXPLAIN or cost an index key.
            let strategy =
                self.derive_locator_strategy(collection, alias, schema.as_ref(), &selection)?;
            for index in strategy
                .indexes
                .iter()
                .filter(|index| !index.prefix_exprs.is_empty())
            {
                let estimated_rows = total_rows
                    .saturating_div(10usize.saturating_pow(index.prefix_exprs.len() as u32))
                    .max(1)
                    .min(total_rows);
                candidates.push(QueryPlan {
                    kind: PlanKind::DeferredIndexLookup {
                        index_name: index.name.clone(),
                        prefix_exprs: index.prefix_exprs.clone(),
                    },
                    estimated_rows,
                    estimated_cost: if stats.is_some() {
                        20.0 + estimated_rows as f64 * 2.0
                    } else {
                        1.0 + estimated_rows as f64 * 0.10
                    },
                });
            }
        }
        if let Some(selection) = &select.selection {
            if let Some(schema) = schema.as_ref() {
                if let Some((index_name, key)) =
                    crate::citext::index_probe(self.db_ref(), schema, selection)?
                {
                    candidates.push(QueryPlan {
                        kind: PlanKind::IndexLookup {
                            index_name,
                            prefix: vec![key],
                        },
                        estimated_rows: total_rows.min(1),
                        estimated_cost: 1.1,
                    });
                }
            }
            self.add_index_filter_candidates(
                collection,
                alias,
                selection,
                &indexes,
                stats,
                total_rows,
                &mut candidates,
            )?;
            self.add_spatial_index_candidates(selection, &indexes, &mut candidates)?;
            if let Some(schema) = schema.as_ref() {
                self.add_geometric_index_candidates(
                    collection,
                    alias,
                    schema,
                    selection,
                    &indexes,
                    &mut candidates,
                )?;
            }
            if self.tx.is_none_or(|tx| tx.write_len() == 0) {
                if let Some((index_name, candidate)) =
                    self.array_index_candidate(collection, alias, schema.as_ref(), selection)?
                {
                    let estimated_rows = self.array_candidate_ids(&index_name, &candidate)?.len();
                    candidates.push(QueryPlan {
                        kind: PlanKind::ArrayIndexScan {
                            index_name,
                            candidate,
                        },
                        estimated_rows,
                        estimated_cost: 1.0 + estimated_rows as f64 * 0.05,
                    });
                }
                if let Some((index_name, candidate)) =
                    self.jsonb_index_candidate(collection, alias, schema.as_ref(), selection)?
                {
                    let estimated_rows = self.jsonb_candidate_ids(&index_name, &candidate)?.len();
                    candidates.push(QueryPlan {
                        kind: PlanKind::JsonbIndexScan {
                            index_name,
                            candidate,
                        },
                        estimated_rows,
                        estimated_cost: 1.0 + estimated_rows as f64 * 0.05,
                    });
                }
                if let Some((index_name, candidate)) =
                    self.full_text_index_candidate(collection, alias, schema.as_ref(), selection)?
                {
                    let ids =
                        std::rc::Rc::new(self.full_text_candidate_ids(&index_name, &candidate)?);
                    let estimated_rows = ids.len();
                    candidates.push(QueryPlan {
                        kind: PlanKind::FullTextIndexScan { index_name, ids },
                        estimated_rows,
                        estimated_cost: 1.0 + estimated_rows as f64 * 0.05,
                    });
                }
            }
        }

        if let Some(schema) = schema.as_ref() {
            self.add_geometric_knn_index_candidate(
                collection,
                alias,
                schema,
                select,
                query,
                &indexes,
                total_rows,
                &mut candidates,
            )?;
        }

        let ordered_index_is_transaction_safe = self.tx.is_none_or(|tx| tx.write_len() == 0);
        if ordered_index_is_transaction_safe {
            if let Some((field, descending)) = first_order_field(query)? {
                if let Some(index) = indexes.iter().find(|index| {
                    index.kind == IndexKind::BTree
                        && index.fields.len() == 1
                        && index_field_matches(&index.fields[0], &field)
                        && schema
                            .as_ref()
                            .is_none_or(|schema| index_supports_ordering(schema, &index.name))
                        && (index_order_keeps_null_placement(
                            schema.as_ref(),
                            index,
                            0,
                            descending,
                            query,
                        ) || index.kind == IndexKind::BTree)
                }) {
                    let limit = limit_for_plan(query)?;
                    let estimated_rows = limit.unwrap_or(total_rows).min(total_rows);
                    let nulls_first = (!index_order_keeps_null_placement(
                        schema.as_ref(),
                        index,
                        0,
                        descending,
                        query,
                    ))
                    .then(|| requested_nulls_first(query, descending));
                    candidates.push(QueryPlan {
                        kind: PlanKind::OrderedIndexScan {
                            index_name: index.name.clone(),
                            descending,
                            limit,
                            nulls_first,
                        },
                        estimated_rows,
                        estimated_cost: 1.0 + estimated_rows as f64 * 0.25,
                    });
                }
            }
            if let Some(selection) = &select.selection {
                let ordered_indexes = indexes
                    .iter()
                    .filter(|index| {
                        index.kind == IndexKind::BTree
                            && schema
                                .as_ref()
                                .is_none_or(|schema| index_supports_ordering(schema, &index.name))
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                self.add_prefix_ordered_index_candidate(
                    selection,
                    query,
                    &ordered_indexes,
                    &mut candidates,
                )?;
            }
        }

        candidates.sort_by(|left, right| {
            left.estimated_cost
                .partial_cmp(&right.estimated_cost)
                .unwrap_or(Ordering::Equal)
                .then_with(|| left.estimated_rows.cmp(&right.estimated_rows))
        });
        if crate::plan_diagnostics::active() {
            let chosen = crate::plan_diagnostics::choose_and_record(
                collection,
                total_rows,
                stats.is_some(),
                contradiction,
                &candidates,
            );
            crate::plan_diagnostics::annotate_last_decision(|decision| {
                decision.decision_micros =
                    planning_started.map(|started| started.elapsed().as_micros() as u64);
            });
            return Ok(candidates
                .into_iter()
                .nth(chosen)
                .unwrap_or_else(QueryPlan::full_scan));
        }
        Ok(candidates
            .into_iter()
            .next()
            .unwrap_or_else(QueryPlan::full_scan))
    }

    /// Deterministic contradiction proof for a single-table WHERE clause; see
    /// `predicate_contradiction` for the soundness rules.
    pub(crate) fn selection_is_contradictory(
        &self,
        alias: &str,
        schema: &TableSchema,
        selection: &Expr,
    ) -> bool {
        use crate::predicate_contradiction::{
            conjunction_is_unsatisfiable, literal_constant, ColumnRef, ConstValue, NumberConst,
        };
        let column = |mut expr: &Expr| -> Option<ColumnRef> {
            while let Expr::Nested(inner) = expr {
                expr = inner;
            }
            let ident = match expr {
                Expr::Identifier(ident) => ident,
                Expr::CompoundIdentifier(parts) => match parts.as_slice() {
                    [qualifier, ident]
                        if (qualifier.quote_style.is_none()
                            && qualifier.value.eq_ignore_ascii_case(alias))
                            || qualifier.value == alias =>
                    {
                        ident
                    }
                    _ => return None,
                },
                _ => return None,
            };
            let mut matches = schema.columns.iter().filter(|column| {
                !column.hidden
                    && if ident.quote_style.is_some() {
                        column.name == ident.value
                    } else {
                        column.name.eq_ignore_ascii_case(&ident.value)
                    }
            });
            let column = matches.next()?;
            if matches.next().is_some() {
                return None;
            }
            contradiction_domain(column).map(|domain| ColumnRef {
                key: column.name.clone(),
                domain,
            })
        };
        let routine_vars = &self.routine_vars;
        let parameter = |name: &str| -> Option<ConstValue> {
            match routine_var_from_name(routine_vars, name)? {
                SqlValue::Null => Some(ConstValue::Null),
                SqlValue::Int(value) => Some(ConstValue::Number(NumberConst::from_i64(value))),
                SqlValue::Float(value) => NumberConst::from_f64(value).map(ConstValue::Number),
                _ => None,
            }
        };
        let constant = |expr: &Expr| literal_constant(expr, &parameter);
        conjunction_is_unsatisfiable(selection, &column, &constant)
    }

    pub(crate) fn estimate_range_predicate_rows(
        &self,
        table: &str,
        alias: &str,
        schema: &TableSchema,
        selection: &Expr,
        stats: &TableStatistics,
    ) -> Result<Option<usize>> {
        let mut estimate = None::<usize>;
        for term in and_terms(selection) {
            let Expr::BinaryOp { left, op, right } = term else {
                continue;
            };
            if matches!(
                op.to_string().as_str(),
                "=" | "<>" | "<" | "<=" | ">" | ">=" | "<<" | "<<=" | ">>" | ">>=" | "&&"
            ) {
                for column in schema
                    .columns
                    .iter()
                    .filter(|column| matches!(column.pg_type.as_str(), "inet" | "cidr"))
                {
                    let field = IndexField::MetadataPath(vec![column.name.clone()]);
                    let Some(column_stats) = table_column_stats(stats, &field) else {
                        continue;
                    };
                    let Some(network_stats) = column_stats.network.as_ref() else {
                        continue;
                    };
                    if network_stats.samples.is_empty() {
                        estimate = Some(0);
                        continue;
                    }
                    let (bound, effective_op) = if self.expr_matches_table_column(
                        left,
                        table,
                        alias,
                        Some(schema),
                        &column.name,
                    )? {
                        (right.as_ref(), op.clone())
                    } else if self.expr_matches_table_column(
                        right,
                        table,
                        alias,
                        Some(schema),
                        &column.name,
                    )? {
                        let Some(reversed) = reverse_network_statistics_operator(op) else {
                            continue;
                        };
                        (left.as_ref(), reversed)
                    } else {
                        continue;
                    };
                    if self.expr_references_table(bound, table, alias, Some(schema))?
                        || !self.expr_is_bound_without_table_row(bound)?
                    {
                        continue;
                    }
                    let bound_value = self.eval_dynamic_bound_expr(bound)?;
                    let bound_type = projected_expr_pg_type(bound, Some(schema))
                        .unwrap_or_else(|| column.pg_type.clone());
                    if let Some(selectivity) = network_histogram_selectivity(
                        &network_stats.samples,
                        &bound_value,
                        &effective_op,
                        &column.pg_type,
                        &bound_type,
                    )? {
                        let non_null = column_stats
                            .row_count
                            .saturating_sub(column_stats.null_count);
                        let rows = (selectivity * non_null as f64).round() as usize;
                        estimate = Some(estimate.map_or(rows, |current| current.min(rows)));
                        continue;
                    }
                    let mut matched = 0usize;
                    for sample in &network_stats.samples {
                        let sample = SqlValue::String(sample.clone());
                        let matches = if let Some(value) = eval_network_binary_value(
                            &sample,
                            &effective_op,
                            &bound_value,
                            Some(&column.pg_type),
                            Some(&bound_type),
                        )? {
                            matches!(value, SqlValue::Bool(true))
                        } else {
                            let ordering = pg_typed_compare("inet", &sample, &bound_value)?;
                            comparison_from_ordering(&effective_op, ordering)
                        };
                        matched += usize::from(matches);
                    }
                    let non_null = column_stats
                        .row_count
                        .saturating_sub(column_stats.null_count);
                    let sampled = network_stats.samples.len();
                    let rows = matched
                        .saturating_mul(non_null)
                        .saturating_add(sampled / 2)
                        .saturating_div(sampled);
                    estimate = Some(estimate.map_or(rows, |current| current.min(rows)));
                }
            }
            if !matches!(
                op,
                BinaryOperator::Eq
                    | BinaryOperator::NotEq
                    | BinaryOperator::AtArrow
                    | BinaryOperator::ArrowAt
                    | BinaryOperator::PGOverlap
                    | BinaryOperator::PGBitwiseShiftLeft
                    | BinaryOperator::PGBitwiseShiftRight
                    | BinaryOperator::AndLt
                    | BinaryOperator::AndGt
            ) && !matches!(op, BinaryOperator::Custom(operator) if operator == "-|-" )
            {
                continue;
            }
            for column in schema.columns.iter().filter(|column| {
                is_builtin_range_type(&column.pg_type)
                    || is_builtin_multirange_type(&column.pg_type)
            }) {
                let field = IndexField::MetadataPath(vec![column.name.clone()]);
                let Some(column_stats) = table_column_stats(stats, &field) else {
                    continue;
                };
                let Some(range_stats) = column_stats.range.as_ref() else {
                    continue;
                };
                if range_stats.samples.is_empty() {
                    estimate = Some(0);
                    continue;
                }
                let (bound, effective_op) = if self.expr_matches_table_column(
                    left,
                    table,
                    alias,
                    Some(schema),
                    &column.name,
                )? {
                    (right.as_ref(), op.clone())
                } else if self.expr_matches_table_column(
                    right,
                    table,
                    alias,
                    Some(schema),
                    &column.name,
                )? {
                    let Some(reversed) = reverse_range_statistics_operator(op) else {
                        continue;
                    };
                    (left.as_ref(), reversed)
                } else {
                    continue;
                };
                if self.expr_references_table(bound, table, alias, Some(schema))?
                    || !self.expr_is_bound_without_table_row(bound)?
                {
                    continue;
                }
                let bound_value = self.eval_dynamic_bound_expr(bound)?;
                let bound_type = projected_expr_pg_type(bound, Some(schema));
                let mut matched = 0usize;
                for sample in &range_stats.samples {
                    if matches!(
                        eval_range_binary_value_with_db(
                            self.db_ref(),
                            SqlValue::String(sample.clone()),
                            &effective_op,
                            bound_value.clone(),
                            Some(&column.pg_type),
                            bound_type.as_deref(),
                        )?,
                        Some(SqlValue::Bool(true))
                    ) {
                        matched += 1;
                    }
                }
                let non_null = column_stats
                    .row_count
                    .saturating_sub(column_stats.null_count);
                let sampled = range_stats.samples.len();
                let rows = matched
                    .saturating_mul(non_null)
                    .saturating_add(sampled / 2)
                    .saturating_div(sampled);
                estimate = Some(estimate.map_or(rows, |current| current.min(rows)));
            }
        }
        Ok(estimate)
    }

    pub(crate) fn estimate_network_default_predicate_rows(
        &self,
        table: &str,
        alias: &str,
        schema: &TableSchema,
        selection: &Expr,
        total_rows: usize,
    ) -> Result<Option<usize>> {
        let mut estimate = None;
        for term in and_terms(selection) {
            let Expr::BinaryOp { left, op, right } = term else {
                continue;
            };
            let Some(selectivity) = network_default_selectivity(op) else {
                continue;
            };
            for column in schema
                .columns
                .iter()
                .filter(|column| matches!(column.pg_type.as_str(), "inet" | "cidr"))
            {
                let bound = if self.expr_matches_table_column(
                    left,
                    table,
                    alias,
                    Some(schema),
                    &column.name,
                )? {
                    right.as_ref()
                } else if self.expr_matches_table_column(
                    right,
                    table,
                    alias,
                    Some(schema),
                    &column.name,
                )? {
                    left.as_ref()
                } else {
                    continue;
                };
                if self.expr_references_table(bound, table, alias, Some(schema))?
                    || !self.expr_is_bound_without_table_row(bound)?
                {
                    continue;
                }
                let rows = ((total_rows as f64 * selectivity).round() as usize).max(1);
                estimate = Some(estimate.map_or(rows, |current: usize| current.min(rows)));
            }
        }
        Ok(estimate)
    }

    pub(crate) fn add_index_filter_candidates(
        &self,
        collection: &str,
        alias: &str,
        selection: &Expr,
        indexes: &[IndexDefinition],
        stats: Option<&TableStatistics>,
        total_rows: usize,
        candidates: &mut Vec<QueryPlan>,
    ) -> Result<()> {
        // Below this many rows an exact index probe for cardinality estimation is
        // cheap; above it, estimate instead of scanning (a per-query full prefix
        // scan during planning is the in-run decay on growing tables). ANALYZE
        // stats, when present, are always preferred over both.
        const SMALL_TABLE_EXACT_PROBE_ROWS: usize = 4096;
        let schema = load_schema(self.db_ref(), collection)?;
        for index in indexes
            .iter()
            .filter(|index| index.kind == IndexKind::BTree)
        {
            let mut prefix = Vec::new();
            for field in &index.fields {
                let value = if matches!(
                    field,
                    IndexField::TimestampDay(_)
                        | IndexField::Upper(_)
                        | IndexField::OracleUpperV1(_)
                        | IndexField::OracleUpperNationalV1(_)
                        | IndexField::OracleLowerV1(_)
                        | IndexField::OracleLowerNationalV1(_)
                        | IndexField::Lower(_)
                ) {
                    // The static path needs the same schema-aware expression
                    // identity as dynamic joins and the row locator: the
                    // syntactic `equality_value` erases CAST and COLLATE and
                    // reads `t.col` as a nested path, so it neither proves a
                    // `upper(CAST(col AS varchar(3)))` key nor finds
                    // `upper(t.col)`. Do not execute arbitrary functions to
                    // obtain a planning-time bound.
                    match self
                        .dynamic_equality_field_expr(
                            selection,
                            collection,
                            alias,
                            schema.as_ref(),
                            field,
                        )?
                        .and_then(|bound| eval_constant_expr(bound).ok())
                        .filter(|value| case_mapped_probe_value_is_text(Some(field), value))
                    {
                        Some(value) => Some(index_value_from_sql(value)?),
                        None => schema.as_ref().and_then(|schema| {
                            folded_text_equality_prefix(
                                self, schema, selection, collection, alias, field,
                            )
                        }),
                    }
                } else {
                    equality_value(selection, field)?.or_else(|| {
                        schema.as_ref().and_then(|schema| {
                            folded_text_equality_prefix(
                                self, schema, selection, collection, alias, field,
                            )
                        })
                    })
                };
                let Some(mut value) = value else {
                    break;
                };
                if let Some(schema) = schema.as_ref() {
                    value = typed_index_predicate_value(schema, field, value)?;
                }
                prefix.push(value);
            }
            if prefix.is_empty() {
                // `col IN (a, b, ...)` on the index's leading column: one
                // prefix lookup per value instead of a full scan.
                const MAX_IN_LIST_LOOKUPS: usize = 1024;
                let Some(field @ IndexField::MetadataPath(_)) = index.fields.first() else {
                    continue;
                };
                let Some(values) = in_list_values(selection, field, MAX_IN_LIST_LOOKUPS)? else {
                    continue;
                };
                let mut keys = Vec::with_capacity(values.len());
                for value in values {
                    let value = match schema.as_ref() {
                        Some(schema) => typed_index_predicate_value(schema, field, value)?,
                        None => value,
                    };
                    if !keys.contains(&value) {
                        keys.push(value);
                    }
                }
                let estimated_rows = keys
                    .iter()
                    .map(|key| {
                        let prefix = std::slice::from_ref(key);
                        estimate_index_lookup_rows(index, prefix, stats).unwrap_or_else(|| {
                            if total_rows <= SMALL_TABLE_EXACT_PROBE_ROWS {
                                self.db_ref()
                                    .lookup_index(&index.name, prefix)
                                    .map(|ids| ids.len())
                                    .unwrap_or(total_rows)
                            } else {
                                (total_rows / 10).max(1)
                            }
                        })
                    })
                    .sum::<usize>()
                    .min(total_rows);
                candidates.push(QueryPlan {
                    kind: PlanKind::IndexInLookup {
                        index_name: index.name.clone(),
                        keys,
                    },
                    estimated_rows,
                    estimated_cost: if stats.is_some() {
                        20.0 + estimated_rows as f64 * 2.0
                    } else {
                        1.0 + estimated_rows as f64 * 0.10
                    },
                });
                continue;
            }
            if !prefix.is_empty() {
                let estimated_rows = estimate_index_lookup_rows(index, &prefix, stats)
                    .unwrap_or_else(|| {
                        if total_rows <= SMALL_TABLE_EXACT_PROBE_ROWS {
                            // Small table: an exact probe is cheap and its accurate
                            // cardinality lets the planner pick the more selective
                            // index.
                            self.db_ref()
                                .lookup_index(&index.name, prefix.as_slice())
                                .map(|ids| ids.len())
                                .unwrap_or(total_rows)
                        } else {
                            // Large table, no ANALYZE stats: estimate (each equality
                            // field ~10x selectivity) rather than probe. Probing here
                            // is a full prefix scan, so doing it per plan made
                            // planning O(prefix matches) on every query — the in-run
                            // decay on growing tables.
                            total_rows
                                .saturating_div(10usize.saturating_pow(prefix.len() as u32))
                                .max(1)
                        }
                    })
                    .min(total_rows);
                candidates.push(QueryPlan {
                    kind: PlanKind::IndexLookup {
                        index_name: index.name.clone(),
                        prefix,
                    },
                    estimated_rows,
                    estimated_cost: if stats.is_some() {
                        20.0 + estimated_rows as f64 * 2.0
                    } else {
                        1.0 + estimated_rows as f64 * 0.10
                    },
                });
            }
        }

        for index in indexes
            .iter()
            .filter(|index| index.kind == IndexKind::BTree)
        {
            if schema
                .as_ref()
                .is_some_and(|schema| !index_supports_ordering(schema, &index.name))
            {
                continue;
            }
            let [field] = index.fields.as_slice() else {
                continue;
            };
            let bounds = if matches!(
                field,
                IndexField::TimestampDay(_)
                    | IndexField::Upper(_)
                    | IndexField::OracleUpperV1(_)
                    | IndexField::OracleUpperNationalV1(_)
                    | IndexField::OracleLowerV1(_)
                    | IndexField::OracleLowerNationalV1(_)
                    | IndexField::Lower(_)
            ) {
                let mut lower = None;
                let mut upper = None;
                for (operator, expression) in self.dynamic_range_bound_exprs(
                    selection,
                    collection,
                    alias,
                    schema.as_ref(),
                    field,
                )? {
                    let Ok(value) = eval_constant_expr(&expression) else {
                        continue;
                    };
                    if matches!(value, SqlValue::Null)
                        || !case_mapped_probe_value_is_text(Some(field), &value)
                    {
                        continue;
                    }
                    let value = index_value_from_sql(value)?;
                    match operator {
                        BinaryOperator::Gt | BinaryOperator::GtEq => lower = Some(value),
                        BinaryOperator::Lt | BinaryOperator::LtEq => upper = Some(value),
                        _ => {}
                    }
                }
                (lower.is_some() || upper.is_some()).then_some((lower, upper))
            } else {
                range_bounds(selection, field)?
            };
            let Some((mut lower, mut upper)) = bounds else {
                continue;
            };
            if let Some(schema) = schema.as_ref() {
                lower = lower
                    .map(|value| typed_index_predicate_value(schema, field, value))
                    .transpose()?;
                upper = upper
                    .map(|value| typed_index_predicate_value(schema, field, value))
                    .transpose()?;
            }
            let estimated_rows =
                estimate_index_range_rows(field, lower.as_ref(), upper.as_ref(), stats)
                    .unwrap_or_else(|| {
                        if total_rows <= SMALL_TABLE_EXACT_PROBE_ROWS {
                            self.db_ref()
                                .range_index(&index.name, lower.as_ref(), upper.as_ref())
                                .map(|ids| ids.len())
                                .unwrap_or(total_rows)
                        } else {
                            // Large table: assume a range selects ~1/3 of rows
                            // rather than probing (`range_index` is a full range
                            // scan — the same planning-time decay as the prefix
                            // case above).
                            (total_rows / 3).max(1)
                        }
                    })
                    .min(total_rows);
            candidates.push(QueryPlan {
                kind: PlanKind::IndexRange {
                    index_name: index.name.clone(),
                    lower,
                    upper,
                },
                estimated_rows,
                estimated_cost: if stats.is_some() {
                    20.0 + estimated_rows as f64 * 2.0
                } else {
                    1.0 + estimated_rows as f64 * 0.25
                },
            });
        }
        Ok(())
    }

    /// Candidate for `WHERE <equality prefix> ORDER BY <next index field> LIMIT k`:
    /// returns only the first `k` ids in key order, instead of `IndexLookup`'s
    /// fetch-all-prefix-matches-then-sort. Drives a "latest order per
    /// customer" read, whose cost otherwise grows linearly with a customer's
    /// accumulated orders (the in-run decay). Gated so the WHERE is EXACTLY the
    /// equality prefix (every AND term an equality on a leading index field) — then
    /// the downstream re-filter removes nothing and the bounded result is exact.
    pub(crate) fn add_prefix_ordered_index_candidate(
        &self,
        selection: &Expr,
        query: &Query,
        indexes: &[IndexDefinition],
        candidates: &mut Vec<QueryPlan>,
    ) -> Result<()> {
        if let Some((index_name, prefix, descending, limit)) =
            match_prefix_ordered_index(selection, query, indexes)?
        {
            let keeps_nulls = indexes
                .iter()
                .find(|index| index.name == index_name)
                .is_some_and(|index| {
                    let schema = load_schema(self.db_ref(), &index.collection).ok().flatten();
                    index_order_keeps_null_placement(
                        schema.as_ref(),
                        index,
                        prefix.len(),
                        descending,
                        query,
                    )
                });
            if !keeps_nulls {
                return Ok(());
            }
            candidates.push(QueryPlan {
                kind: PlanKind::IndexPrefixOrderedScan {
                    index_name,
                    prefix,
                    descending,
                    limit,
                },
                estimated_rows: limit,
                // Cheaper than IndexLookup (which is `~prefix_match_count`): this
                // reads at most `limit` entries from a single shard.
                estimated_cost: 0.5 + limit as f64 * 0.25,
            });
        }
        Ok(())
    }

    /// Row-path equivalent of [`PlanKind::IndexPrefixOrderedScan`]: when the
    /// row-evaluator SELECT (`execute_row_query`) is a single-table `WHERE
    /// <equality prefix> ORDER BY <next index field> LIMIT k`, fetch only the first
    /// `k` records via a bounded index scan instead of materializing every
    /// prefix match and sorting. Returns the bounded `RowSet`; the caller's normal
    /// filter/order/limit/projection tail then runs over just those rows. `None`
    /// (fall back to the full materialization) unless the shape matches exactly.
    ///
    /// Most real queries take the row path (any `AND`/comparison WHERE forces it),
    /// so without this the "customer's latest order" read cost grew linearly with a
    /// customer's accumulated orders — the dominant in-run workload decay.
    pub(crate) fn try_bounded_ordered_index_row_set(
        &self,
        from: &TableWithJoins,
        select: &Select,
        query: &Query,
    ) -> Result<Option<RowSet>> {
        let Some(bounded) = self.bounded_ordered_index_plan(from, select, query)? else {
            return Ok(None);
        };
        let ids = if self
            .tx
            .is_some_and(|tx| tx.isolation() != bicdb_core::TransactionIsolation::ReadCommitted)
        {
            // Apply the limit after the caller's snapshot-aware row sort.
            // A limited live cursor can miss both the old winner and rows
            // displaced by a key that the snapshot cannot see.
            self.lookup_index_cached(&bounded.index_name, &bounded.prefix)?
        } else {
            match bounded.nulls_first {
                None => Rc::from(self.db_ref().prefix_ordered_index_records(
                    &bounded.index_name,
                    bounded.prefix.as_slice(),
                    bounded.descending,
                    bounded.limit,
                )?),
                Some(nulls_first) => {
                    // ORDER BY's NULL placement, each key range read with a
                    // seek and bounded by the limit (resident and paged
                    // B-trees alike).
                    match self.db_ref().prefix_ordered_index_records_nulls(
                        &bounded.index_name,
                        bounded.prefix.as_slice(),
                        bounded.descending,
                        nulls_first,
                        bounded.limit,
                    )? {
                        Some(ids) => Rc::from(ids),
                        // Only B-trees reach this path and every B-tree
                        // answers; anything else declines to the ordinary
                        // sort path rather than failing the statement.
                        None => {
                            debug_assert!(false, "bounded ordered read on a non-B-tree index");
                            return Ok(None);
                        }
                    }
                }
            }
        };
        let records =
            self.records_for_ids_with_schema(&bounded.collection, &ids, bounded.schema.as_ref())?;
        if crate::plan_diagnostics::active() {
            let signature = bounded.signature();
            crate::plan_diagnostics::record_decision_for(
                "bounded-ordered",
                &bounded.collection,
                vec![signature.clone()],
                &signature,
                Some(records.len()),
            );
        }
        let collection = bounded.collection;
        let schema = bounded.schema;
        let alias_name = bounded.alias;
        let fields = row_fields_for_records(schema.as_ref(), &records);
        let columns = row_output_columns_from_fields(&collection, &alias_name, &fields);
        let mut rows = Vec::with_capacity(records.len());
        for record in &records {
            rows.push(slot_row_from_record_fields(
                &collection,
                &alias_name,
                &fields,
                record,
            )?);
        }
        Ok(Some(RowSet { rows, columns }))
    }

    /// The bounded `WHERE <equality prefix> ORDER BY <next field> LIMIT k`
    /// index plan the row path executes, if this statement qualifies. Shared
    /// by execution and EXPLAIN so the two cannot disagree on eligibility.
    pub(crate) fn bounded_ordered_index_plan(
        &self,
        from: &TableWithJoins,
        select: &Select,
        query: &Query,
    ) -> Result<Option<BoundedOrderedIndexPlan>> {
        if !from.joins.is_empty()
            || select.distinct.is_some()
            || has_group_by(select)?
            || has_aggregates(&select.projection)
        {
            return Ok(None);
        }
        let TableFactor::Table {
            name,
            alias,
            args: None,
            ..
        } = &from.relation
        else {
            return Ok(None);
        };
        let Some(selection) = select.selection.as_ref() else {
            return Ok(None);
        };
        // Bounded committed-index reads are only safe with no pending writes (the
        // tx's own uncommitted rows are invisible to the index).
        if !self.tx.is_none_or(|tx| tx.write_len() == 0) {
            return Ok(None);
        }
        let collection = relation_name(name)?;
        if self.cte(&collection).is_some()
            || is_virtual_table(&collection)
            || load_view(self.db_ref(), &collection)?.is_some()
            || load_sequence(self.db_ref(), &collection)?.is_some()
        {
            return Ok(None);
        }
        let collection = resolve_session_relation_name(self.db_ref(), &collection)?;
        let schema = load_schema(self.db_ref(), &collection)?;
        let indexes = sql_index_definitions_for_collection(self.db_ref(), &collection)
            .into_iter()
            .filter(|index| {
                index.kind == IndexKind::BTree
                    && schema
                        .as_ref()
                        .is_none_or(|schema| index_supports_ordering(schema, &index.name))
            })
            .collect::<Vec<_>>();
        let Some((index_name, prefix, descending, limit)) =
            match_prefix_ordered_index(selection, query, &indexes)?
        else {
            return Ok(None);
        };
        // Where the index's NULL placement is not the statement's, the read
        // takes the NULL-keyed rows separately and puts them where ORDER BY
        // asks (see `try_bounded_ordered_index_row_set`).
        let ordered_index = indexes.iter().find(|index| index.name == index_name);
        let nulls_first = if ordered_index.is_some_and(|index| {
            index_order_keeps_null_placement(
                schema.as_ref(),
                index,
                prefix.len(),
                descending,
                query,
            )
        }) {
            None
        } else {
            Some(requested_nulls_first(query, descending))
        };
        let alias = alias
            .as_ref()
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| {
                collection
                    .rsplit('.')
                    .next()
                    .unwrap_or(&collection)
                    .to_string()
            });
        Ok(Some(BoundedOrderedIndexPlan {
            collection,
            alias,
            schema,
            index_name,
            prefix,
            descending,
            limit,
            nulls_first,
        }))
    }

    /// The access path a single-table SELECT will execute, as the chooser of
    /// the route that runs it decides: the bounded ordered row path, the
    /// pending-writes record-id chooser, or the row-set index locator.
    /// `None` when it cannot be determined without executing (EXPLAIN then
    /// keeps the planner's description).
    pub(crate) fn predicted_executed_access(
        &self,
        from: &TableWithJoins,
        select: &Select,
        query: &Query,
        collection: &str,
        alias: &str,
    ) -> Result<Option<ExecutedAccess>> {
        // Paged storage: a full-scan plan may be answered by a streaming
        // route before any index chooser runs.
        if self.db_ref().record_batch_streaming_possible(collection)
            && self.select_would_stream(from, select, query)
        {
            return Ok(Some(ExecutedAccess {
                chooser: "streaming",
                signature: crate::plan_diagnostics::PlanSignature::full_scan(),
                parts: Vec::new(),
            }));
        }
        if let Some(bounded) = self.bounded_ordered_index_plan(from, select, query)? {
            return Ok(Some(ExecutedAccess {
                chooser: "bounded-ordered",
                signature: bounded.signature(),
                parts: Vec::new(),
            }));
        }
        let Some(selection) = select.selection.as_ref() else {
            return Ok(None);
        };
        let schema = load_schema(self.db_ref(), collection)?;
        let pending = self.tx.is_some_and(|tx| tx.has_pending_writes(collection));
        let (located, decisions) = crate::plan_diagnostics::capture(|| {
            if pending {
                self.indexed_record_ids_for_table_selection(
                    collection,
                    alias,
                    schema.as_ref(),
                    Some(selection),
                )
                .map(|ids| ids.is_some())
            } else {
                self.indexed_record_locators_for_table_selection(
                    collection,
                    alias,
                    schema.as_ref(),
                    Some(selection),
                )
                .map(|locators| locators.is_some())
            }
        });
        let located = located?;
        // A decline hands the statement to the next route (which may use the
        // planner's non-B-tree index plans), so only a positive choice or a
        // contradiction proof is authoritative here.
        if !located {
            return Ok(None);
        }
        Ok(ExecutedAccess::from_decisions(&decisions)
            .filter(|executed| executed.signature.kind != "FullScan"))
    }

    pub(crate) fn primary_key_filter_candidate(
        &self,
        table: &str,
        alias: &str,
        schema: &TableSchema,
        selection: &Expr,
        total_rows: usize,
    ) -> Result<Option<QueryPlan>> {
        let Some(access) =
            self.primary_key_access_for_selection(table, alias, schema, selection)?
        else {
            return Ok(None);
        };
        Ok(Some(match access {
            PrimaryKeyAccess::Never => QueryPlan {
                kind: PlanKind::PrimaryKeyInLookup {
                    record_ids: Vec::new(),
                },
                estimated_rows: 0,
                estimated_cost: 0.0,
            },
            PrimaryKeyAccess::Exact { record_id, values } => {
                if primary_key_requires_typed_identity(schema) {
                    QueryPlan {
                        kind: PlanKind::PrimaryKeyPrefixLookup {
                            prefix: record_id,
                            prefix_values: values,
                        },
                        estimated_rows: 1,
                        estimated_cost: 0.5,
                    }
                } else {
                    QueryPlan {
                        kind: PlanKind::PrimaryKeyLookup { record_id },
                        estimated_rows: 1,
                        estimated_cost: 0.5,
                    }
                }
            }
            PrimaryKeyAccess::Prefix {
                prefix,
                prefix_values,
                matched_columns,
            } => {
                if self.security_context.is_some() {
                    return Ok(None);
                }
                let estimated_rows = total_rows
                    .saturating_div(10usize.saturating_pow(matched_columns as u32))
                    .max(1)
                    .min(total_rows.max(1));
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
                            return Ok(Some(QueryPlan {
                                kind: PlanKind::IndexLookup {
                                    index_name: index.name.clone(),
                                    prefix: index_prefix,
                                },
                                estimated_rows,
                                estimated_cost: 0.75 + estimated_rows as f64 * 0.10,
                            }));
                        }
                    }
                }
                QueryPlan {
                    kind: PlanKind::PrimaryKeyPrefixLookup {
                        prefix,
                        prefix_values,
                    },
                    estimated_rows,
                    estimated_cost: 1.0 + estimated_rows as f64 * 0.25,
                }
            }
        }))
    }

    /// A range over a single primary key whose record ids sort like its
    /// values (`primary_key_record_id_orders_like_values`), as the record ids
    /// in that range. Such a key's `_pkey` index is unreadable, so no index
    /// candidate covers the range and the planner fell back to a full scan
    /// (which on a reopened server-paged table walks the whole heap). The ids
    /// come from one seek of the id key space; the predicate is re-applied to
    /// the rows they resolve to.
    pub(crate) fn primary_key_record_id_range_candidate(
        &self,
        table: &str,
        alias: &str,
        schema: &TableSchema,
        selection: &Expr,
    ) -> Result<Option<QueryPlan>> {
        if self.security_context.is_some() || !primary_key_record_id_orders_like_values(schema) {
            return Ok(None);
        }
        let Some((_, record_ids)) =
            self.primary_key_range_record_ids_for_table_selection(table, alias, schema, selection)?
        else {
            return Ok(None);
        };
        let estimated_rows = record_ids.len();
        Ok(Some(QueryPlan {
            kind: PlanKind::PrimaryKeyInLookup { record_ids },
            estimated_rows,
            estimated_cost: 1.0 + estimated_rows as f64 * 0.25,
        }))
    }

    /// A non-negated `pk IN (constant list)` conjunct over a single-column,
    /// untyped primary key becomes one point lookup per literal — the
    /// production alternative was a full scan re-evaluating the list against
    /// every row (observed at 295k rows per search). Typed identities,
    /// composite keys, dynamic elements and NOT IN all decline to the
    /// ordinary planner.
    pub(crate) fn primary_key_in_list_candidate(
        &self,
        table: &str,
        alias: &str,
        schema: &TableSchema,
        selection: &Expr,
    ) -> Result<Option<QueryPlan>> {
        const MAX_IN_LIST_LOOKUPS: usize = 16_384;
        if primary_key_requires_typed_identity(schema) {
            return Ok(None);
        }
        let columns = primary_key_columns_for_schema(schema);
        let [column] = columns.as_slice() else {
            return Ok(None);
        };
        for term in and_terms(selection) {
            // `pk = ANY(ARRAY[...])`: the same point lookups as `pk IN (...)`.
            if let Expr::AnyOp {
                left,
                compare_op: BinaryOperator::Eq,
                right,
                ..
            } = term
            {
                if !self.expr_matches_table_column(left, table, alias, Some(schema), column)? {
                    continue;
                }
                let Ok(JsonValue::Array(elements)) =
                    eval_constant_expr(right).and_then(|value| match value {
                        SqlValue::Json(json) => Ok(SqlValue::into_json_value(json)),
                        _ => Err(SqlError::InvalidSql("not an array".into())),
                    })
                else {
                    continue;
                };
                if elements.len() > MAX_IN_LIST_LOOKUPS {
                    continue;
                }
                let mut record_ids = Vec::with_capacity(elements.len());
                for element in elements {
                    let value = match element {
                        JsonValue::Null => continue,
                        JsonValue::String(text) => SqlValue::String(text),
                        JsonValue::Number(number) => match number.as_i64() {
                            Some(value) => SqlValue::Int(value),
                            None => return Ok(None),
                        },
                        _ => return Ok(None),
                    };
                    record_ids.push(record_id_from_column_values(
                        table,
                        schema,
                        &columns,
                        &[value],
                    )?);
                }
                record_ids.sort_unstable();
                record_ids.dedup();
                let estimated_rows = record_ids.len();
                return Ok(Some(QueryPlan {
                    kind: PlanKind::PrimaryKeyInLookup { record_ids },
                    estimated_rows,
                    estimated_cost: 0.5 * estimated_rows as f64,
                }));
            }
            let Expr::InList {
                expr,
                list,
                negated: false,
            } = term
            else {
                continue;
            };
            if !self.expr_matches_table_column(expr, table, alias, Some(schema), column)? {
                continue;
            }
            if list.is_empty() || list.len() > MAX_IN_LIST_LOOKUPS {
                continue;
            }
            let mut record_ids = Vec::with_capacity(list.len());
            let mut constant = true;
            for element in list {
                let field = IndexField::MetadataPath(vec![column.clone()]);
                if !self.index_probe_expr_is_exact(Some(schema), Some(&field), element) {
                    constant = false;
                    break;
                }
                match eval_constant_expr(element) {
                    Ok(value) if !matches!(value, SqlValue::Null) => {
                        record_ids.push(record_id_from_column_values(
                            table,
                            schema,
                            &columns,
                            &[value],
                        )?);
                    }
                    _ => {
                        constant = false;
                        break;
                    }
                }
            }
            if !constant {
                continue;
            }
            record_ids.sort_unstable();
            record_ids.dedup();
            let estimated_rows = record_ids.len();
            return Ok(Some(QueryPlan {
                kind: PlanKind::PrimaryKeyInLookup { record_ids },
                estimated_rows,
                estimated_cost: 0.5 * estimated_rows as f64,
            }));
        }
        Ok(None)
    }

    pub(crate) fn primary_key_access_for_selection(
        &self,
        table: &str,
        alias: &str,
        schema: &TableSchema,
        selection: &Expr,
    ) -> Result<Option<PrimaryKeyAccess>> {
        let primary_key_columns = primary_key_columns_for_schema(schema);
        if primary_key_columns.is_empty() {
            return Ok(None);
        }
        // Which AND term binds each pk column is fixed per statement node
        // (the schema generation is part of the key); only the bound
        // expressions are evaluated per call. This used to walk every term
        // for every pk column on every execution.
        let node_key = self.ir_plan_node_key(selection as *const Expr as usize);
        let plan = match node_key.and_then(|key| primary_key_term_plan_get(key, table, alias)) {
            Some(plan) => plan,
            None => {
                let mut plan = Vec::with_capacity(primary_key_columns.len());
                for column in &primary_key_columns {
                    plan.push(self.dynamic_equality_term_plan(
                        selection,
                        table,
                        alias,
                        Some(schema),
                        column,
                    )?);
                }
                let plan = Rc::new(plan);
                if let Some(key) = node_key {
                    primary_key_term_plan_set(key, table, alias, Rc::clone(&plan));
                }
                plan
            }
        };
        let mut bound_values = Vec::with_capacity(primary_key_columns.len());
        for (column, entry) in primary_key_columns.iter().zip(plan.iter()) {
            let field = IndexField::MetadataPath(vec![column.clone()]);
            let value = match entry {
                Some((term_idx, field_on_left)) => match nth_and_term(selection, *term_idx) {
                    Some(Expr::BinaryOp { left, right, .. }) => {
                        let bound = if *field_on_left { right } else { left };
                        if self.expr_is_bound_without_table_row(bound)?
                            && self.index_probe_expr_is_exact(Some(schema), Some(&field), bound)
                        {
                            Some(self.eval_dynamic_bound_expr(bound)?)
                        } else {
                            None
                        }
                    }
                    _ => None,
                },
                None => None,
            };
            bound_values.push(value);
        }
        // `pk = NULL` is never TRUE. Declining here sent the statement to a
        // full scan that evaluated the NULL comparison against every row; a
        // literal NULL was caught earlier, but a scalar subquery that finds
        // no row is only evaluated here.
        if bound_values
            .iter()
            .flatten()
            .any(|value| matches!(value, SqlValue::Null))
        {
            return Ok(Some(PrimaryKeyAccess::Never));
        }
        if bound_values.iter().all(Option::is_some) {
            let values = bound_values
                .into_iter()
                .map(Option::unwrap)
                .collect::<Vec<_>>();
            let record_id =
                record_id_from_column_values(table, schema, &primary_key_columns, &values)?;
            return Ok(Some(PrimaryKeyAccess::Exact { record_id, values }));
        }

        if primary_key_columns.len() <= 1 {
            return Ok(None);
        }
        let prefix_values = bound_values
            .into_iter()
            .take_while(Option::is_some)
            .map(Option::unwrap)
            .collect::<Vec<_>>();
        if prefix_values.is_empty() {
            return Ok(None);
        }
        let matched_columns = prefix_values.len();
        Ok(Some(PrimaryKeyAccess::Prefix {
            prefix: composite_record_id_prefix_from_values(
                schema,
                &primary_key_columns,
                &prefix_values,
            )?,
            prefix_values,
            matched_columns,
        }))
    }

    pub(crate) fn reject_encrypted_predicates(
        &self,
        collection: &str,
        selection: Option<&Expr>,
    ) -> Result<()> {
        let Some(selection) = selection else {
            return Ok(());
        };
        let policy = match self.db_ref().collection_policy(collection) {
            Ok(policy) => policy,
            Err(BicDbError::CollectionNotFound(_)) => return Ok(()),
            Err(error) => return Err(SqlError::from(error)),
        };
        let Some(policy) = policy else {
            return Ok(());
        };
        for path in expression_metadata_paths(selection) {
            if policy
                .columns
                .iter()
                .any(|(field, security)| security.encrypted && path.len() == 1 && path[0] == *field)
            {
                return Err(SqlError::BicDb(BicDbError::Authorization(format!(
                    "encrypted field `{}` cannot be filtered directly; use an approved blind-index lookup",
                    path.join(".")
                ))));
            }
        }
        Ok(())
    }

    pub(crate) fn add_spatial_index_candidates(
        &self,
        selection: &Expr,
        indexes: &[IndexDefinition],
        candidates: &mut Vec<QueryPlan>,
    ) -> Result<()> {
        for index in indexes
            .iter()
            .filter(|index| index.kind == IndexKind::Spatial)
        {
            let [field] = index.fields.as_slice() else {
                continue;
            };
            let Some(predicate) = spatial_index_predicate(selection, field)? else {
                continue;
            };
            let estimated_rows = match &predicate {
                SpatialIndexPredicate::DWithin { lon, lat, meters } => self
                    .db_ref()
                    .spatial_radius_index(&index.name, *lon, *lat, *meters)?
                    .len(),
                SpatialIndexPredicate::IntersectsEnvelope {
                    min_lon,
                    min_lat,
                    max_lon,
                    max_lat,
                } => self
                    .db_ref()
                    .spatial_intersects_index(&index.name, *min_lon, *min_lat, *max_lon, *max_lat)?
                    .len(),
            };
            candidates.push(QueryPlan {
                kind: PlanKind::SpatialIndexScan {
                    index_name: index.name.clone(),
                    predicate,
                },
                estimated_rows,
                estimated_cost: 1.0 + estimated_rows as f64 * 0.05,
            });
        }
        Ok(())
    }

    pub(crate) fn add_geometric_index_candidates(
        &self,
        table: &str,
        alias: &str,
        schema: &TableSchema,
        selection: &Expr,
        indexes: &[IndexDefinition],
        candidates: &mut Vec<QueryPlan>,
    ) -> Result<()> {
        for definition in indexes.iter().filter(|definition| {
            definition.kind == IndexKind::Spatial
                && definition.fields.first().is_some_and(|field| {
                    matches!(field, IndexField::MetadataPath(path) if path.first().is_some_and(|name| name.starts_with(EXACT_GEOMETRIC_PROJECTION_PREFIX)))
                })
        }) {
            let Some((index, position)) = schema.indexes.iter().find_map(|index| {
                index
                    .internal_index_names
                    .iter()
                    .position(|name| name.eq_ignore_ascii_case(&definition.name))
                    .map(|position| (index, position))
            })
            else {
                continue;
            };
            let Some(source_expression_text) = index
                .source_expressions
                .get(position)
                .map(String::as_str)
            else {
                continue;
            };
            let source_expression = parse_routine_expr(source_expression_text)?;
            let Some(indexed_type) = stored_geometric_index_column_type(&source_expression, schema)
            else {
                continue;
            };
            for term in and_terms(selection) {
                let Expr::BinaryOp { left, op, right } = term else {
                    continue;
                };
                let operator = op.to_string();
                let (bound, operator) =
                    if full_text_index_expression_matches(source_expression_text, left) {
                    (right.as_ref(), operator)
                } else if full_text_index_expression_matches(source_expression_text, right) {
                    let Some(operator) = reverse_geometric_index_operator(&operator) else {
                        continue;
                    };
                    (left.as_ref(), operator.to_string())
                } else {
                    continue;
                };
                if !self.expr_references_table(
                    &source_expression,
                    table,
                    alias,
                    Some(schema),
                )? || self.expr_references_table(bound, table, alias, Some(schema))?
                    || !self.expr_is_bound_without_table_row(bound)?
                {
                    continue;
                }
                let other_type = projected_expr_pg_type(bound, Some(schema))
                    .unwrap_or_else(|| indexed_type.to_owned());
                if !geometric_index_operator_supported(
                    &index.access_method,
                    indexed_type,
                    &operator,
                    &other_type,
                ) {
                    continue;
                }
                let value = self.eval_dynamic_bound_expr(bound)?;
                let Some(bounds) = geometric_index_bounds(&value, &other_type)? else {
                    continue;
                };
                let Some(envelope) = geometric_candidate_envelope(&operator, bounds) else {
                    continue;
                };
                let estimated_rows = self
                    .db_ref()
                    .spatial_intersects_index(
                        &definition.name,
                        envelope[0],
                        envelope[1],
                        envelope[2],
                        envelope[3],
                    )?
                    .len();
                candidates.push(QueryPlan {
                    kind: PlanKind::GeometricIndexScan {
                        index_name: definition.name.clone(),
                        display_name: index.name.clone(),
                        operator,
                        envelope,
                    },
                    estimated_rows,
                    estimated_cost: 1.0 + estimated_rows as f64 * 0.05,
                });
                break;
            }
        }
        Ok(())
    }
}

/// An exact text equality implies equality of its case-converted index key.
/// This is only a candidate bound: the original WHERE expression must still
/// filter rows, since distinct strings can have the same converted key.
pub(super) fn folded_text_equality_prefix(
    engine: &SqlEngine<'_>,
    schema: &TableSchema,
    selection: &Expr,
    table: &str,
    alias: &str,
    field: &IndexField,
) -> Option<IndexValue> {
    let (inner, mapping): (&IndexField, fn(&str) -> String) = match field {
        IndexField::Upper(inner) => (inner.as_ref(), bicdb_core::index_key_upper),
        IndexField::OracleUpperV1(inner) => (inner.as_ref(), bicdb_core::oracle_simple_upper_v1),
        IndexField::OracleUpperNationalV1(inner) => {
            (inner.as_ref(), bicdb_core::oracle_simple_national_upper_v1)
        }
        IndexField::Lower(inner) => (inner.as_ref(), bicdb_core::index_key_lower),
        IndexField::OracleLowerV1(inner) => (inner.as_ref(), bicdb_core::oracle_simple_lower_v1),
        IndexField::OracleLowerNationalV1(inner) => {
            (inner.as_ref(), bicdb_core::oracle_simple_national_lower_v1)
        }
        _ => return None,
    };
    let IndexField::MetadataPath(path) = inner else {
        return None;
    };
    let [name] = path.as_slice() else {
        return None;
    };
    // Padded characters, user-defined equality, and locale collations need
    // their own implication proof. Do not infer raw string bounds for them.
    if !case_mapped_text_column_is_exact(schema.column(name)?) {
        return None;
    }
    fn unnest(mut expr: &Expr) -> &Expr {
        while let Expr::Nested(inner) = expr {
            expr = inner;
        }
        expr
    }
    let value = and_terms(selection).into_iter().find_map(|term| {
        let Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } = unnest(term)
        else {
            return None;
        };
        for (column_expr, bound) in [(left, right), (right, left)] {
            let column_expr = unnest(column_expr);
            // The older index-field parser erases CAST and COLLATE. That is
            // not an implication proof: CAST(label AS varchar(2))='ab' can
            // match 'abc', and a query-level collation can change equality.
            if !matches!(
                column_expr,
                Expr::Identifier(_) | Expr::CompoundIdentifier(_)
            ) || !engine
                .expr_matches_table_index_field(column_expr, table, alias, Some(schema), inner)
                .ok()?
            {
                continue;
            }
            let Expr::Value(bound) = unnest(bound) else {
                continue;
            };
            if let Value::SingleQuotedString(value) = &bound.value {
                return Some(value.clone());
            }
        }
        None
    })?;
    // The durable core key extractor itself, so the bound is the key of
    // every row whose text equals `value` (see `bicdb_core::index_key_upper`).
    Some(IndexValue::String(mapping(&value)))
}

/// Collect, iteratively (never recursively — a hostile query can nest deeply),
/// every CTE name and every FROM/join TableFactor::Table reference in a query
/// tree. Used by the centralized relation-authorization pass so that no
/// physical execution path can read a base table the caller was never
/// authorized for — the invariant broken by the indexed-equi-join fast path.
fn collect_query_relations(
    root: &sqlparser::ast::Query,
    cte_names: &mut rustc_hash::FxHashSet<String>,
    table_refs: &mut Vec<(String, bool)>,
) {
    use sqlparser::ast::{Query, SetExpr, TableFactor};

    fn visit_factor<'a>(
        factor: &'a TableFactor,
        table_refs: &mut Vec<(String, bool)>,
        queries: &mut Vec<&'a Query>,
    ) {
        match factor {
            TableFactor::Table { name, args, .. } => {
                if let Some(last) = name.0.last() {
                    table_refs.push((last.to_string(), args.is_some()));
                }
            }
            TableFactor::Derived { subquery, .. } => queries.push(subquery),
            TableFactor::NestedJoin {
                table_with_joins, ..
            } => {
                visit_factor(&table_with_joins.relation, table_refs, queries);
                for join in &table_with_joins.joins {
                    visit_factor(&join.relation, table_refs, queries);
                }
            }
            _ => {}
        }
    }

    let mut queries: Vec<&Query> = vec![root];
    while let Some(query) = queries.pop() {
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                cte_names.insert(cte.alias.name.value.clone());
                queries.push(&cte.query);
            }
        }
        let mut bodies: Vec<&SetExpr> = vec![query.body.as_ref()];
        while let Some(body) = bodies.pop() {
            match body {
                SetExpr::Select(select) => {
                    for from in &select.from {
                        visit_factor(&from.relation, table_refs, &mut queries);
                        for join in &from.joins {
                            visit_factor(&join.relation, table_refs, &mut queries);
                        }
                    }
                }
                SetExpr::Query(inner) => queries.push(inner),
                SetExpr::SetOperation { left, right, .. } => {
                    bodies.push(left);
                    bodies.push(right);
                }
                _ => {}
            }
        }
    }
}

impl SqlEngine<'_> {
    /// Whether the session reads any table of `decisions` through a row
    /// policy filter (not the owner, not superuser/BYPASSRLS, RLS enabled).
    /// Fails closed: a table whose policies cannot be prepared counts as
    /// filtered.
    fn any_policy_filtered_read(
        &self,
        decisions: &[crate::plan_diagnostics::DecisionTrace],
    ) -> Result<bool> {
        for decision in decisions {
            if is_virtual_table(&decision.collection) {
                continue;
            }
            let schema = match load_schema_shared(self.db_ref(), &decision.collection) {
                Ok(schema) => schema,
                Err(_) => return Ok(true),
            };
            let prepared = prepare_rls_with_schema(
                self.db_ref(),
                &decision.collection,
                PolicyAction::Select,
                schema.as_deref(),
                &self.session_gucs,
                self.security_context.as_ref(),
                false,
            );
            if !matches!(prepared, Ok(PreparedRls::Allow)) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Authorize SELECT on every base table a query reads, BEFORE any physical
    /// path is chosen — a plan referencing an unauthorized base table cannot
    /// execute. Defense in depth alongside the per-path gates; the per-path
    /// checks remain for views, CTEs, table functions, and virtual tables,
    /// which this pass deliberately skips (they are gated where they resolve).
    pub(crate) fn authorize_read_relations(&self, query: &sqlparser::ast::Query) -> Result<()> {
        let mut cte_names = rustc_hash::FxHashSet::default();
        let mut table_refs = Vec::new();
        collect_query_relations(query, &mut cte_names, &mut table_refs);
        for (name, has_args) in table_refs {
            if has_args || cte_names.contains(&name) || is_virtual_table(&name) {
                continue;
            }
            let resolved = resolve_session_relation_name(self.db_ref(), &name)
                .unwrap_or_else(|_| name.clone());
            // Only real BASE TABLES here; views/functions/absent names are left
            // to the paths that resolve them (and this pass must not overreach).
            if load_schema(self.db_ref(), &resolved)?.is_some() {
                self.require_relation_privilege(&resolved, "SELECT")?;
            }
        }
        Ok(())
    }
}

/// Whether a CTE body reads a relation with the CTE's own (unqualified) name.
fn cte_references_own_name(query: &Query, name: &str) -> bool {
    use sqlparser::ast::visit_relations;
    use std::ops::ControlFlow;
    visit_relations(query, |relation| {
        let parts = &relation.0;
        let own = parts.len() == 1
            && parts[0]
                .as_ident()
                .is_some_and(|ident| ident.value.eq_ignore_ascii_case(name));
        if own {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
    .is_break()
}

/// Comparison domain for contradiction detection: plain numeric columns only.
fn contradiction_domain(
    column: &ColumnSchema,
) -> Option<crate::predicate_contradiction::NumericDomain> {
    use crate::predicate_contradiction::NumericDomain;
    if column.user_type.is_some() || column.array_ndims != 0 {
        return None;
    }
    Some(match column.pg_type.to_ascii_lowercase().as_str() {
        "int2" | "smallint" => NumericDomain::Integer(16),
        "int4" | "int" | "integer" => NumericDomain::Integer(32),
        "int8" | "bigint" => NumericDomain::Integer(64),
        "numeric" | "decimal" if column.type_modifier.is_none() => NumericDomain::Exact,
        "float8" | "double precision" => NumericDomain::Float,
        _ => return None,
    })
}

/// A bounded ordered index read the row path will execute.
pub(crate) struct BoundedOrderedIndexPlan {
    collection: String,
    alias: String,
    schema: Option<TableSchema>,
    index_name: String,
    prefix: Vec<IndexValue>,
    descending: bool,
    limit: usize,
    /// `Some(nulls_first)` when the index orders NULLs where the statement
    /// does not: the NULL-keyed rows are read separately and placed first
    /// or last.
    nulls_first: Option<bool>,
}

impl BoundedOrderedIndexPlan {
    /// The index read and whether it is read backward.
    pub(crate) fn index_and_direction(&self) -> (String, bool) {
        (self.index_name.clone(), self.descending)
    }

    fn signature(&self) -> crate::plan_diagnostics::PlanSignature {
        crate::plan_diagnostics::PlanSignature {
            kind: "IndexPrefixOrderedScan",
            index: Some(self.index_name.clone()),
            prefix_len: self.prefix.len(),
        }
    }
}

/// The access path an execution route chose (value-free).
pub(crate) struct ExecutedAccess {
    pub(crate) chooser: &'static str,
    pub(crate) signature: crate::plan_diagnostics::PlanSignature,
    /// The branch access paths of a combining route (`BitmapOr`).
    pub(crate) parts: Vec<crate::plan_diagnostics::PlanSignature>,
}

impl ExecutedAccess {
    /// The executing decision in a captured trace: a contradiction proof, the
    /// last rule-based (non-planner) decision, else the planner decision that
    /// fetched rows.
    fn from_decisions(decisions: &[crate::plan_diagnostics::DecisionTrace]) -> Option<Self> {
        if let Some(decision) = decisions
            .iter()
            .rev()
            .find(|decision| decision.contradiction)
        {
            return Some(Self {
                chooser: decision.chooser,
                signature: crate::plan_diagnostics::PlanSignature {
                    kind: "Contradiction",
                    index: None,
                    prefix_len: 0,
                },
                parts: Vec::new(),
            });
        }
        // The route that fetched rows executed. A rule-based chooser that
        // declined (no index matched) hands the statement to the next route,
        // so it only decides when nothing fetched rows: the scan.
        // Join and subplan method records describe other plan nodes.
        let access = |decision: &&crate::plan_diagnostics::DecisionTrace| {
            !matches!(decision.chooser, "join" | "subplan")
        };
        let decision = decisions
            .iter()
            .rev()
            .filter(access)
            .find(|decision| decision.rows_fetched.is_some())
            .or_else(|| {
                decisions
                    .iter()
                    .rev()
                    .filter(access)
                    .find(|decision| decision.chooser != "planner")
            })?;
        Some(Self {
            chooser: decision.chooser,
            signature: decision.candidates.get(decision.chosen)?.signature.clone(),
            parts: decision.parts.clone(),
        })
    }
}

/// EXPLAIN lines for a single-table access. When the executing route agrees
/// with the cost-based planner the planner's description is kept verbatim;
/// otherwise the executed access path leads and the planner's choice is shown
/// on a `PlannerChoice` line.
fn explain_access_lines(
    plan: &QueryPlan,
    planner_lines: Vec<String>,
    executed: Option<&ExecutedAccess>,
) -> Vec<String> {
    let Some(executed) = executed else {
        return planner_lines;
    };
    let planned = crate::plan_diagnostics::signature_of(&plan.kind);
    let signature = &executed.signature;
    let agrees = match (planned.kind, signature.kind) {
        ("PrimaryKeyInLookup", "Contradiction") => planned.prefix_len == 0,
        ("IndexRange", "IndexRange") => {
            planned.index == signature.index && signature.prefix_len == 1
        }
        (left, right) => {
            left == right
                && planned.index == signature.index
                && (left != "IndexLookup" || planned.prefix_len == signature.prefix_len)
        }
    };
    if agrees {
        return planner_lines;
    }
    let mut lines = match signature.kind {
        "FullScan" => vec!["FullScan".to_string()],
        "Contradiction" => vec!["Empty (contradictory WHERE)".to_string()],
        "IndexLookup" => vec![
            format!("IndexScan {}", signature.index.as_deref().unwrap_or("?")),
            format!("PrefixKeys {}", signature.prefix_len),
        ],
        "IndexRange" => vec![
            format!(
                "IndexRangeScan {}",
                signature.index.as_deref().unwrap_or("?")
            ),
            format!("MatchedColumns {}", signature.prefix_len),
        ],
        "IndexPrefixOrderedScan" => vec![
            format!(
                "IndexPrefixOrderedScan {}",
                signature.index.as_deref().unwrap_or("?")
            ),
            format!("PrefixKeys {}", signature.prefix_len),
        ],
        "PrimaryKeyLocator" => vec![format!(
            "PrimaryKeyLookup MatchedColumns {}",
            signature.prefix_len
        )],
        "IndexInLookup" | "TrigramIndexScan" => vec![format!(
            "{} {}",
            signature.kind,
            signature.index.as_deref().unwrap_or("?")
        )],
        "BitmapOr" => vec![format!(
            "BitmapOr {}",
            executed
                .parts
                .iter()
                .map(crate::plan_diagnostics::PlanSignature::label)
                .collect::<Vec<_>>()
                .join(" ")
        )],
        other => vec![other.to_string()],
    };
    lines.push(format!(
        "AccessChooser {}",
        match executed.chooser {
            "locator" => "index-locator",
            other => other,
        }
    ));
    lines.push(format!(
        "PlannerChoice {} EstimatedRows {} Cost {:.3}",
        planner_lines.first().map(String::as_str).unwrap_or("?"),
        plan.estimated_rows,
        plan.estimated_cost
    ));
    lines
}

/// Converts one set-operation branch to the operation's column types. Typed
/// columns of another type are cast; untyped (unknown literal) text is read
/// as the resolved type. Only built-in result types are converted.
fn coerce_set_branch(mut branch: SqlResult, column_types: &[Option<String>]) -> Result<SqlResult> {
    let mut casts = Vec::new();
    for (index, common) in column_types.iter().enumerate() {
        let Some(common) = common else {
            continue;
        };
        let builtin = pg_type_spec(common.strip_suffix("[]").unwrap_or(common)).is_some();
        let branch_type = branch.column_types.get(index).cloned().flatten();
        if !builtin || branch_type.as_deref() == Some(common.as_str()) {
            continue;
        }
        if matches!(common.as_str(), "text" | "varchar" | "bpchar" | "name")
            && branch_type.is_none()
        {
            continue;
        }
        casts.push((index, common.clone(), branch_type.is_none()));
    }
    if !casts.is_empty() {
        for row in &mut branch.rows {
            for (index, common, untyped) in &casts {
                let Some(value) = row.get_mut(*index) else {
                    continue;
                };
                if matches!(value, SqlValue::Null)
                    || (*untyped && !matches!(value, SqlValue::String(_)))
                {
                    continue;
                }
                let original = std::mem::replace(value, SqlValue::Null);
                *value = cast_value_to_pg_type(original, common)?;
            }
        }
    }
    // character(n) to text, varchar or name drops the trailing blanks the
    // fixed width added, as PostgreSQL's bpchar casts do.
    for (index, common) in column_types.iter().enumerate() {
        let from_bpchar =
            branch.column_types.get(index).cloned().flatten().as_deref() == Some("bpchar");
        if from_bpchar && matches!(common.as_deref(), Some("text" | "varchar" | "name")) {
            for row in &mut branch.rows {
                if let Some(SqlValue::String(text)) = row.get_mut(index) {
                    let trimmed = text.trim_end_matches(' ').len();
                    text.truncate(trimmed);
                }
            }
        }
    }
    branch.column_types = column_types.to_vec();
    Ok(branch)
}

/// The output column an `ORDER BY` integer constant names (zero-based).
fn output_position(expr: &Expr, width: usize) -> Result<Option<usize>> {
    let Expr::Value(value) = expr else {
        return Ok(None);
    };
    let Value::Number(number, _) = &value.value else {
        return Ok(None);
    };
    match number.parse::<usize>() {
        Ok(position) if (1..=width).contains(&position) => Ok(Some(position - 1)),
        _ => Err(SqlError::data_exception_public(
            "42P10",
            format!("ORDER BY position {number} is not in select list"),
            None,
        )),
    }
}

/// A set operation's ORDER BY may name result columns only, by name or
/// position, as in PostgreSQL.
fn validate_set_order_by(result: &SqlResult, order_by: Option<&OrderBy>) -> Result<()> {
    let Some(OrderBy {
        kind: OrderByKind::Expressions(expressions),
        ..
    }) = order_by
    else {
        return Ok(());
    };
    for order in expressions {
        match &order.expr {
            Expr::Value(_) => {
                output_position(&order.expr, result.columns.len())?;
            }
            Expr::Identifier(ident) => {
                if !result
                    .columns
                    .iter()
                    .any(|column| column.eq_ignore_ascii_case(&ident.value))
                {
                    return Err(SqlError::data_exception_public(
                        "42703",
                        format!("column \"{}\" does not exist", ident.value),
                        None,
                    ));
                }
            }
            _ => {
                return Err(SqlError::data_exception_public(
                    "0A000",
                    "invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
                    None,
                ));
            }
        }
    }
    Ok(())
}

/// PostgreSQL implements a recursive `UNION` (without ALL) by hashing, and refuses it when a
/// column type has no hash support (`bit`, `varbit`, geometric types, `json`, `xml`, ...). BicDB
/// iterated such a query; when its rows never repeat (`n || '10'::varbit`) it never terminated.
fn reject_unhashable_recursive_union(column_types: &[Option<String>]) -> Result<()> {
    // Input types of PostgreSQL 18.4's default hash operator classes (pg_opclasses.tsv, am 405).
    // Plus the types that hash through a binary-compatible class (varchar, cidr, reg*) and
    // `unknown`, which a recursive CTE resolves to text.
    const HASHABLE: &[i32] = &[
        2277, 1042, 18, 1082, 700, 701, 869, 21, 23, 20, 1186, 829, 774, 19, 1700, 26, 30, 2249,
        25, 1083, 1184, 1266, 1114, 16, 17, 28, 5069, 29, 27, 1033, 2950, 3220, 3500, 3831, 4537,
        3802, 1043, 650, 705, 24, 2202, 2203, 2204, 2205, 2206, 3734, 3769, 4089, 4096, 4191,
    ];
    let unhashable = |name: &str| {
        let name = name.trim();
        if name.ends_with("[]") || name.starts_with('_') {
            return false; // arrays hash when their elements do; checked by PostgreSQL at run time
        }
        pg_type_oid_by_name(name).is_some_and(|oid| !HASHABLE.contains(&oid))
    };
    if column_types.iter().flatten().any(|name| unhashable(name)) {
        return Err(SqlError::RaisedException {
            sqlstate: "0A000".to_string(),
            message: "could not implement recursive UNION".to_string(),
            detail: Some("All column datatypes must be hashable.".to_string()),
        });
    }
    Ok(())
}

fn max_cte_materialized_bytes() -> usize {
    static LIMIT: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *LIMIT.get_or_init(|| {
        match std::env::var("BICDB_MAX_CTE_MATERIALIZED_BYTES")
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
        {
            Some(0) => usize::MAX,
            Some(limit) => limit,
            None => 512 * 1024 * 1024,
        }
    })
}

/// Fails the statement with 53200 before a recursive CTE's rows outgrow their bound, and charges
/// them to the statement's query memory budget.
fn charge_recursive_cte(name: &str, bytes: usize) -> Result<()> {
    let limit = bicdb_core::query_budget::limit(max_cte_materialized_bytes());
    if bytes > limit {
        return Err(SqlError::RaisedException {
            sqlstate: "53200".to_string(),
            message: "out of memory".to_string(),
            detail: Some(format!(
                "Recursive query \"{name}\" materialized more than {limit} bytes \
                 (BICDB_MAX_CTE_MATERIALIZED_BYTES)."
            )),
        });
    }
    bicdb_core::query_budget::observe(bytes);
    bicdb_core::query_budget::check().map_err(Into::into)
}

/// `SELECT * FROM cte [LIMIT n [OFFSET m]]` reads at most n + m rows of `cte` in production
/// order: the only consumer shape for which stopping the recursion early cannot change a result.
fn recursive_cte_row_demand(query: &Query) -> Option<(String, usize)> {
    let constant = |expr: &Expr| match expr {
        Expr::Value(value) => match &value.value {
            Value::Number(text, _) => text.parse::<usize>().ok(),
            _ => None,
        },
        _ => None,
    };
    let (limit, offset) = match query.limit_clause.as_ref()? {
        sqlparser::ast::LimitClause::LimitOffset {
            limit: Some(limit),
            offset,
            limit_by,
        } if limit_by.is_empty() => (
            constant(limit)?,
            match offset {
                Some(offset) => constant(&offset.value)?,
                None => 0,
            },
        ),
        _ => return None,
    };
    if query.order_by.is_some() || query.fetch.is_some() || !query.locks.is_empty() {
        return None;
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    let plain = select.distinct.is_none()
        && select.selection.is_none()
        && select.having.is_none()
        && select.qualify.is_none()
        && select.named_window.is_empty()
        && matches!(&select.group_by, GroupByExpr::Expressions(keys, modifiers) if keys.is_empty() && modifiers.is_empty())
        && matches!(select.projection.as_slice(), [SelectItem::Wildcard(_)])
        && select.from.len() == 1
        && select.from[0].joins.is_empty();
    if !plain {
        return None;
    }
    let TableFactor::Table {
        name, args: None, ..
    } = &select.from[0].relation
    else {
        return None;
    };
    let [sqlparser::ast::ObjectNamePart::Identifier(ident)] = name.0.as_slice() else {
        return None;
    };
    Some((ident.value.clone(), limit.saturating_add(offset)))
}

/// `(query)` as the recursive term, with `LIMIT remaining` added when it has no ORDER BY, LIMIT,
/// OFFSET or FETCH of its own.
fn limit_recursive_term(term: &SetExpr, remaining: usize) -> Option<SetExpr> {
    let SetExpr::Query(query) = term else {
        return None;
    };
    if query.order_by.is_some() || query.limit_clause.is_some() || query.fetch.is_some() {
        return None;
    }
    let mut limited = query.as_ref().clone();
    // `a UNION ALL (b)` under LIMIT n needs at most n rows of each branch, in order; pass the
    // limit into parenthesized branches so a recursion inside one stops as well.
    limit_union_all_branches(limited.body.as_mut(), remaining);
    limited.limit_clause = Some(sqlparser::ast::LimitClause::LimitOffset {
        limit: Some(Expr::Value(
            Value::Number(remaining.to_string(), false).into(),
        )),
        offset: None,
        limit_by: Vec::new(),
    });
    Some(SetExpr::Query(Box::new(limited)))
}

fn limit_union_all_branches(body: &mut SetExpr, remaining: usize) {
    let SetExpr::SetOperation {
        op: SetOperator::Union,
        set_quantifier: SetQuantifier::All,
        left,
        right,
    } = body
    else {
        return;
    };
    for side in [left.as_mut(), right.as_mut()] {
        match side {
            SetExpr::Query(_) => {
                if let Some(limited) = limit_recursive_term(side, remaining) {
                    *side = limited;
                }
            }
            SetExpr::SetOperation { .. } => limit_union_all_branches(side, remaining),
            _ => {}
        }
    }
}

/// Whether reading `index` in key order (backward when `descending`)
/// yields the NULL placement the statement's first ORDER BY key asks for.
/// Index keys order NULL below every value, so an index read gives NULLS
/// FIRST ascending and NULLS LAST descending: the opposite of ORDER BY's
/// defaults. Without an explicit matching `NULLS FIRST`/`NULLS LAST`, the
/// ordering column (the index field at `position`) must be NOT NULL.
pub(crate) fn index_order_keeps_null_placement(
    schema: Option<&TableSchema>,
    index: &IndexDefinition,
    position: usize,
    descending: bool,
    query: &Query,
) -> bool {
    let index_nulls_first = !descending;
    let requested_nulls_first = match query.order_by.as_ref().map(|order_by| &order_by.kind) {
        Some(OrderByKind::Expressions(items)) => items
            .first()
            .and_then(|item| item.options.nulls_first)
            .unwrap_or(descending),
        _ => descending,
    };
    if requested_nulls_first == index_nulls_first {
        return true;
    }
    let Some(IndexField::MetadataPath(path)) = index.fields.get(position) else {
        return false;
    };
    let [column] = path.as_slice() else {
        return false;
    };
    schema.is_some_and(|schema| {
        schema
            .columns
            .iter()
            .find(|candidate| &candidate.name == column)
            .is_some_and(|candidate| candidate.proven_not_null())
    })
}

/// The NULL placement the first ORDER BY key asks for: explicit `NULLS
/// FIRST`/`NULLS LAST`, else PostgreSQL's default (first when descending).
pub(crate) fn requested_nulls_first(query: &Query, descending: bool) -> bool {
    match query.order_by.as_ref().map(|order_by| &order_by.kind) {
        Some(OrderByKind::Expressions(items)) => items
            .first()
            .and_then(|item| item.options.nulls_first)
            .unwrap_or(descending),
        _ => descending,
    }
}
