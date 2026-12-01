//! Split out of the parent module to keep files digestible; behavior
//! unchanged. Methods live in a separate `impl` block on the same type.
use super::*;
#[allow(unused_imports)]
use crate::*;

fn is_boolean_spine(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Nested(_)
            | Expr::UnaryOp {
                op: UnaryOperator::Not,
                ..
            }
            | Expr::BinaryOp {
                op: BinaryOperator::And | BinaryOperator::Or,
                ..
            }
    )
}

/// Boolean policy trees can contain long role lists and redundant parentheses.
/// Keep their traversal off the native call stack while preserving left-to-right
/// short-circuiting and SQL's three-valued truth tables. Leaves retain their
/// ordinary evaluator, including its privilege checks, types and effects.
fn eval_boolean_spine(
    expr: &Expr,
    mut leaf: impl FnMut(&Expr) -> Result<Option<bool>>,
) -> Result<Option<bool>> {
    enum Frame<'a> {
        Eval(&'a Expr),
        AndRight(&'a Expr),
        OrRight(&'a Expr),
        And(Option<bool>),
        Or(Option<bool>),
        Not,
    }
    let mut frames: smallvec::SmallVec<[Frame<'_>; 16]> = smallvec::SmallVec::new();
    frames.push(Frame::Eval(expr));
    let mut value = None;
    while let Some(frame) = frames.pop() {
        match frame {
            Frame::Eval(expr) => match expr {
                Expr::Nested(inner) => frames.push(Frame::Eval(inner)),
                Expr::UnaryOp {
                    op: UnaryOperator::Not,
                    expr,
                } => {
                    frames.push(Frame::Not);
                    frames.push(Frame::Eval(expr));
                }
                Expr::BinaryOp {
                    left,
                    op: BinaryOperator::And,
                    right,
                } => {
                    frames.push(Frame::AndRight(right));
                    frames.push(Frame::Eval(left));
                }
                Expr::BinaryOp {
                    left,
                    op: BinaryOperator::Or,
                    right,
                } => {
                    frames.push(Frame::OrRight(right));
                    frames.push(Frame::Eval(left));
                }
                _ => value = leaf(expr)?,
            },
            Frame::AndRight(right) if value != Some(false) => {
                frames.push(Frame::And(value));
                frames.push(Frame::Eval(right));
            }
            Frame::OrRight(right) if value != Some(true) => {
                frames.push(Frame::Or(value));
                frames.push(Frame::Eval(right));
            }
            Frame::AndRight(_) | Frame::OrRight(_) => {}
            Frame::And(left) => value = sql_and(left, value),
            Frame::Or(left) => value = sql_or(left, value),
            Frame::Not => value = sql_not(value),
        }
    }
    Ok(value)
}

fn qualified_session_keyword_column_parts(
    function: &Function,
    normalized_name: &str,
) -> Option<Vec<String>> {
    if !matches!(function.args, sqlparser::ast::FunctionArguments::None) {
        return None;
    }
    let parts = normalized_name
        .split('.')
        .map(str::to_string)
        .collect::<Vec<_>>();
    if parts.len() < 2
        || !matches!(
            parts.last().map(String::as_str),
            Some("current_catalog" | "current_user" | "current_role" | "session_user" | "user")
        )
    {
        return None;
    }
    Some(parts)
}

impl<'db> SqlEngine<'db> {
    /// `row_columns_expr_pg_type` for a row-context expression, memoized per
    /// routine IR node when this engine runs a statement embedded in a
    /// routine. Predicate evaluation asked for both operand types on EVERY
    /// row; the answer depends only on the node and its statement's column
    /// set, both fixed for the life of the IR. Ad-hoc statements (no IR) keep
    /// the direct computation.
    pub(crate) fn row_expr_pg_type(
        &self,
        expr: &Expr,
        context: &BoundRowContext,
    ) -> std::rc::Rc<Option<String>> {
        let scope = crate::eval::expr_type_scope()
            .filter(|_| self.routine_ir.is_some() && crate::eval::can_memoize_routine_expr(expr));
        let Some((generation, ir)) = scope else {
            return std::rc::Rc::new(
                self.row_user_function_type(expr, context.column_keys().iter().map(String::as_str))
                    .or_else(|| {
                        row_columns_expr_pg_type(
                            self.db_ref(),
                            expr,
                            context.column_keys().iter().map(String::as_str),
                        )
                    }),
            );
        };
        let key = (generation, ir, expr as *const Expr as usize);
        if let Some(hit) = ROW_EXPR_TYPE_MEMO.with(|memo| memo.borrow().get(&key).cloned()) {
            return hit;
        }
        let computed = std::rc::Rc::new(
            self.row_user_function_type(expr, context.column_keys().iter().map(String::as_str))
                .or_else(|| {
                    row_columns_expr_pg_type(
                        self.db_ref(),
                        expr,
                        context.column_keys().iter().map(String::as_str),
                    )
                }),
        );
        ROW_EXPR_TYPE_MEMO.with(|memo| {
            let mut memo = memo.borrow_mut();
            if memo.len() >= ROW_EXPR_TYPE_MEMO_MAX {
                memo.clear();
            }
            memo.insert(key, std::rc::Rc::clone(&computed));
        });
        computed
    }
}

impl<'db> SqlEngine<'db> {
    /// The type of a slot-row expression: memoized per IR node when the
    /// caller vouched the expression is IR-owned (`memo_operand_types`, see
    /// `execute_update_with_ctes`), inferred directly otherwise.
    pub(crate) fn scoped_slot_row_expr_type(
        &self,
        context: &BoundRowContext,
        expr: &Expr,
    ) -> Option<String> {
        if self.memo_operand_types {
            (*self.row_expr_pg_type(expr, context)).clone()
        } else {
            self.infer_slot_row_expr_type(context.row_lookup.columns(), expr)
        }
    }
}

const ROW_EXPR_TYPE_MEMO_MAX: usize = 65_536;

thread_local! {
    /// CASE nodes whose branch types were already checked for a common type
    /// (keyed like `ROW_EXPR_TYPE_MEMO`, on the WHEN list's address). The
    /// check's only output is the error, so a validated node stays valid for
    /// the catalog generation.
    static CASE_VALIDATED_MEMO: std::cell::RefCell<rustc_hash::FxHashSet<(u64, usize, usize)>> =
        std::cell::RefCell::new(rustc_hash::FxHashSet::default());
}

thread_local! {
    static ROW_EXPR_TYPE_MEMO: std::cell::RefCell<
        rustc_hash::FxHashMap<(u64, usize, usize), std::rc::Rc<Option<String>>>,
    > = std::cell::RefCell::new(rustc_hash::FxHashMap::default());
}

impl<'db> SqlEngine<'db> {
    pub(crate) fn eval_row_predicate(&self, row: &SqlRow, expr: &Expr) -> Result<bool> {
        Ok(self.eval_row_truth(row, expr)?.unwrap_or(false))
    }

    /// An operand's type from the FROM environment, else (a column of an
    /// enclosing query's relation, say) as the executing query registered
    /// that relation. An unknown operand is not an unknown literal: it
    /// must not take the other operand's type.
    fn env_or_registered_expr_type<'c>(
        &self,
        expr: &Expr,
        env: &[RelationColumns],
        columns: impl Iterator<Item = &'c str>,
    ) -> Option<String> {
        self.infer_env_expr_type(expr, env).or_else(|| {
            let subscript = matches!(unwrap_nested_expr(expr), Expr::CompoundFieldAccess { .. });
            if !subscript
                && !matches!(
                    unwrap_nested_expr(expr),
                    Expr::Identifier(_) | Expr::CompoundIdentifier(_)
                )
            {
                return None;
            }
            let mut keys = columns.map(str::to_string).collect::<Vec<_>>();
            if let Some(outer) = self.outer_row.as_ref() {
                keys.extend(outer.columns().iter().cloned());
            }
            let pg_type =
                row_columns_expr_pg_type(self.db_ref(), expr, keys.iter().map(String::as_str));
            // Of subscripts, only a geometric one (`p[0]` is float8) is typed
            // here; arrays keep the comparison's own resolution.
            if subscript
                && !pg_type
                    .as_deref()
                    .is_some_and(|pg_type| matches!(pg_type, "float8" | "point"))
            {
                return None;
            }
            pg_type
        })
    }

    pub(crate) fn eval_row_truth_typed(
        &self,
        row: &SqlRow,
        expr: &Expr,
        env: &[RelationColumns],
    ) -> Result<Option<bool>> {
        match expr {
            Expr::Nested(inner) => self.eval_row_truth_typed(row, inner, env),
            Expr::UnaryOp {
                op: UnaryOperator::Not,
                expr,
            } => Ok(self.eval_row_truth_typed(row, expr, env)?.map(|v| !v)),
            Expr::Exists { .. } => {
                let columns: Vec<String> = row.keys().cloned().collect();
                let values = row.values().cloned().collect();
                let (_scope, context) = self.bound_row_context(&columns);
                self.eval_slot_row_truth_typed(&values, &context, expr, env)
            }

            Expr::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let mut eval = |operand: &Expr| self.eval_row_value(row, operand);
                if let Some(truth) = eval_tuple_between_truth(expr, low, high, *negated, &mut eval)?
                {
                    return Ok(truth);
                }
                let types = [expr.as_ref(), low.as_ref(), high.as_ref()].map(|operand| {
                    self.infer_env_expr_type(operand, env).or_else(|| {
                        row_columns_expr_pg_type(
                            self.db_ref(),
                            operand,
                            row.keys().map(String::as_str),
                        )
                    })
                });
                eval_between_expr_truth(
                    [expr, low, high],
                    *negated,
                    None,
                    Some(types),
                    false,
                    |operand| self.eval_row_value(row, operand),
                )
            }
            Expr::BinaryOp { left, op, right } if *op == BinaryOperator::And => {
                let left = self.eval_row_truth_typed(row, left, env)?;
                if matches!(left, Some(false)) {
                    return Ok(Some(false));
                }
                Ok(sql_and(left, self.eval_row_truth_typed(row, right, env)?))
            }
            Expr::BinaryOp { left, op, right } if *op == BinaryOperator::Or => {
                let left = self.eval_row_truth_typed(row, left, env)?;
                if matches!(left, Some(true)) {
                    return Ok(Some(true));
                }
                Ok(sql_or(left, self.eval_row_truth_typed(row, right, env)?))
            }
            Expr::BinaryOp { left, op, right }
                if matches!(op, BinaryOperator::AtAt | BinaryOperator::AtQuestion) =>
            {
                let left_value = self.eval_row_value(row, left)?;
                let right_value = self.eval_row_value(row, right)?;
                let left_type = resolved_text_search_operand_type(
                    self.infer_env_expr_type(left, env).or_else(|| {
                        row_columns_expr_pg_type(
                            self.db_ref(),
                            left,
                            row.keys().map(String::as_str),
                        )
                    }),
                    left,
                    &left_value,
                );
                let right_type = resolved_text_search_operand_type(
                    self.infer_env_expr_type(right, env).or_else(|| {
                        row_columns_expr_pg_type(
                            self.db_ref(),
                            right,
                            row.keys().map(String::as_str),
                        )
                    }),
                    right,
                    &right_value,
                );
                eval_match_operator_value(
                    op,
                    left_value,
                    right_value,
                    left_type.as_deref(),
                    right_type.as_deref(),
                )
            }
            Expr::BinaryOp { left, op, right }
                if matches!(
                    op,
                    BinaryOperator::Eq
                        | BinaryOperator::NotEq
                        | BinaryOperator::Gt
                        | BinaryOperator::GtEq
                        | BinaryOperator::Lt
                        | BinaryOperator::LtEq
                ) =>
            {
                let left_type =
                    self.env_or_registered_expr_type(left, env, row.keys().map(String::as_str));
                let right_type =
                    self.env_or_registered_expr_type(right, env, row.keys().map(String::as_str));
                let [left_type, right_type] = money_comparison_operand_types(
                    left,
                    right,
                    [left_type.as_deref(), right_type.as_deref()],
                );
                reject_comparison_for_db(
                    self.db_ref(),
                    left_type.as_deref(),
                    op,
                    right_type.as_deref(),
                )?;
                let collation = self.slot_comparison_collation(
                    left,
                    right,
                    row.keys(),
                    [left_type.as_deref(), right_type.as_deref()],
                )?;
                let pg_type = if matches!(left_type.as_deref(), Some("inet" | "cidr"))
                    && matches!(right_type.as_deref(), Some("inet" | "cidr"))
                {
                    Some("inet".to_string())
                } else if left_type
                    .as_deref()
                    .is_some_and(|t| is_numeric_pg_type(t) || matches!(t, "float4" | "float8"))
                    && right_type
                        .as_deref()
                        .is_some_and(|t| is_numeric_pg_type(t) || matches!(t, "float4" | "float8"))
                {
                    numeric_combine_pg_type(left_type.as_deref(), right_type.as_deref())
                } else {
                    left_type.or(right_type).map(str::to_owned)
                };
                // character = text resolves to text = text in PostgreSQL: the
                // character side loses its trailing padding, the text side
                // keeps its spaces.
                let character_text =
                    bpchar_text_comparison(left_type.as_deref(), right_type.as_deref());
                let pg_type = if character_text.is_some() {
                    Some("text".to_string())
                } else {
                    pg_type
                };
                let Some(pg_type) = pg_type else {
                    return self.eval_row_truth(row, expr);
                };
                let mut left = enforce_integer_value_type(
                    self.eval_row_value(row, left)?,
                    left_type.as_deref(),
                )?;
                let mut right = enforce_integer_value_type(
                    self.eval_row_value(row, right)?,
                    right_type.as_deref(),
                )?;
                match character_text {
                    Some(CharacterSide::Left) => left = bpchar_as_text(left),
                    Some(CharacterSide::Right) => right = bpchar_as_text(right),
                    None => {}
                }
                if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
                    return Ok(None);
                }
                if let Some(truth) =
                    compare_values_with_collation(collation.as_deref(), &left, op, &right)
                {
                    return Ok(truth);
                }
                if let Some(truth) = compare_values_by_pg_types(
                    left_type.as_deref(),
                    right_type.as_deref(),
                    &left,
                    op,
                    &right,
                )? {
                    return Ok(truth);
                }
                if let Some(truth) = compare_temporal_values(
                    left_type.as_deref(),
                    right_type.as_deref(),
                    &left,
                    op,
                    &right,
                )? {
                    return Ok(truth);
                }
                let ordering = pg_typed_compare_for_db(self.db_ref(), &pg_type, &left, &right)?;
                Ok(Some(match op {
                    BinaryOperator::Eq => ordering == Ordering::Equal,
                    BinaryOperator::NotEq => ordering != Ordering::Equal,
                    BinaryOperator::Gt => ordering == Ordering::Greater,
                    BinaryOperator::GtEq => ordering != Ordering::Less,
                    BinaryOperator::Lt => ordering == Ordering::Less,
                    BinaryOperator::LtEq => ordering != Ordering::Greater,
                    _ => unreachable!(),
                }))
            }
            _ => self.eval_row_truth(row, expr),
        }
    }

    pub(crate) fn eval_slot_row_predicate(
        &self,
        row: &SlotRow,
        context: &BoundRowContext,
        expr: &Expr,
    ) -> Result<bool> {
        Ok(self
            .eval_slot_row_truth(row, context, expr)?
            .unwrap_or(false))
    }

    pub(crate) fn filter_row_predicate_typed(
        &self,
        rows: Vec<SlotRow>,
        columns: &[String],
        expr: &Expr,
        env: &[RelationColumns],
    ) -> Result<Vec<SlotRow>> {
        let (_scope, context) = self.bound_row_context(columns);
        let mut filtered = Vec::new();
        for (index, row) in rows.into_iter().enumerate() {
            if index % 1024 == 0 {
                self.check_cancellation()?;
            }
            if self
                .eval_slot_row_truth_typed(&row, &context, expr, env)?
                .unwrap_or(false)
            {
                filtered.push(row);
            }
        }
        Ok(filtered)
    }

    pub(crate) fn eval_slot_row_truth_typed(
        &self,
        row: &SlotRow,
        context: &BoundRowContext,
        expr: &Expr,
        env: &[RelationColumns],
    ) -> Result<Option<bool>> {
        match expr {
            Expr::Nested(inner) => self.eval_slot_row_truth_typed(row, context, inner, env),
            Expr::UnaryOp {
                op: UnaryOperator::Not,
                expr,
            } => Ok(self
                .eval_slot_row_truth_typed(row, context, expr, env)?
                .map(|v| !v)),
            Expr::Exists { subquery, negated } => {
                if let Some(exists) = self.hashed_exists_truth(row, context, subquery)? {
                    return Ok(Some(exists != *negated));
                }
                let mut split = self.split_exists_outer_filter(subquery)?;
                if let Some((gate, _)) = &split {
                    // A gate this level cannot evaluate (e.g. it refers further out) leaves the
                    // subquery as written; the ordinary path then reports any real error.
                    match self.eval_slot_row_truth_typed(row, context, gate, env) {
                        Ok(Some(true)) => {}
                        Ok(_) => return Ok(Some(*negated)),
                        Err(_) => {
                            self.check_cancellation()?;
                            split = None;
                        }
                    }
                }
                let subquery = split.as_ref().map_or(subquery.as_ref(), |(_, rest)| rest);
                let candidate = self.exists_candidate_query(row, context, subquery, env)?;
                let exists = if let Some(candidate) = candidate {
                    match candidate {
                        ExistsCandidate::Absent => false,
                        ExistsCandidate::Present => true,
                        ExistsCandidate::Query(candidate) => !self
                            .run_slot_subquery(row, context, &candidate, None)?
                            .rows
                            .is_empty(),
                    }
                } else {
                    !self
                        .execute_correlated_slot_query(row, context, subquery)?
                        .rows
                        .is_empty()
                };
                Ok(Some(if *negated { !exists } else { exists }))
            }

            Expr::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let mut eval = |operand: &Expr| self.eval_slot_row_value(row, context, operand);
                if let Some(truth) = eval_tuple_between_truth(expr, low, high, *negated, &mut eval)?
                {
                    return Ok(truth);
                }
                let types = [expr.as_ref(), low.as_ref(), high.as_ref()].map(|operand| {
                    self.infer_env_expr_type(operand, env)
                        .or_else(|| (*self.row_expr_pg_type(operand, context)).clone())
                });
                eval_between_expr_truth(
                    [expr, low, high],
                    *negated,
                    None,
                    Some(types),
                    false,
                    |operand| self.eval_slot_row_value(row, context, operand),
                )
            }
            Expr::BinaryOp { left, op, right } if *op == BinaryOperator::And => {
                let left = self.eval_slot_row_truth_typed(row, context, left, env)?;
                if matches!(left, Some(false)) {
                    return Ok(Some(false));
                }
                Ok(sql_and(
                    left,
                    self.eval_slot_row_truth_typed(row, context, right, env)?,
                ))
            }
            Expr::BinaryOp { left, op, right } if *op == BinaryOperator::Or => {
                let left = self.eval_slot_row_truth_typed(row, context, left, env)?;
                if matches!(left, Some(true)) {
                    return Ok(Some(true));
                }
                Ok(sql_or(
                    left,
                    self.eval_slot_row_truth_typed(row, context, right, env)?,
                ))
            }
            Expr::BinaryOp { left, op, right }
                if matches!(op, BinaryOperator::AtAt | BinaryOperator::AtQuestion) =>
            {
                let left_value = self.eval_slot_row_value(row, context, left)?;
                let right_value = self.eval_slot_row_value(row, context, right)?;
                let left_type = resolved_text_search_operand_type(
                    self.infer_env_expr_type(left, env)
                        .or_else(|| (*self.row_expr_pg_type(left, context)).clone()),
                    left,
                    &left_value,
                );
                let right_type = resolved_text_search_operand_type(
                    self.infer_env_expr_type(right, env)
                        .or_else(|| (*self.row_expr_pg_type(right, context)).clone()),
                    right,
                    &right_value,
                );
                eval_match_operator_value(
                    op,
                    left_value,
                    right_value,
                    left_type.as_deref(),
                    right_type.as_deref(),
                )
            }
            Expr::BinaryOp { left, op, right }
                if matches!(
                    op,
                    BinaryOperator::Eq
                        | BinaryOperator::NotEq
                        | BinaryOperator::Gt
                        | BinaryOperator::GtEq
                        | BinaryOperator::Lt
                        | BinaryOperator::LtEq
                ) =>
            {
                let left_type = self.env_or_registered_expr_type(
                    left,
                    env,
                    context.column_keys().iter().map(String::as_str),
                );
                let right_type = self.env_or_registered_expr_type(
                    right,
                    env,
                    context.column_keys().iter().map(String::as_str),
                );
                let [left_type, right_type] = money_comparison_operand_types(
                    left,
                    right,
                    [left_type.as_deref(), right_type.as_deref()],
                );
                reject_comparison_for_db(
                    self.db_ref(),
                    left_type.as_deref(),
                    op,
                    right_type.as_deref(),
                )?;
                let collation = self.slot_comparison_collation(
                    left,
                    right,
                    context.column_keys().iter(),
                    [left_type.as_deref(), right_type.as_deref()],
                )?;
                let pg_type = if matches!(left_type.as_deref(), Some("inet" | "cidr"))
                    && matches!(right_type.as_deref(), Some("inet" | "cidr"))
                {
                    Some("inet".to_string())
                } else if left_type
                    .as_deref()
                    .is_some_and(|t| is_numeric_pg_type(t) || matches!(t, "float4" | "float8"))
                    && right_type
                        .as_deref()
                        .is_some_and(|t| is_numeric_pg_type(t) || matches!(t, "float4" | "float8"))
                {
                    numeric_combine_pg_type(left_type.as_deref(), right_type.as_deref())
                } else {
                    left_type.or(right_type).map(str::to_owned)
                };
                let Some(pg_type) = pg_type else {
                    return self.eval_slot_row_truth(row, context, expr);
                };
                let left = enforce_integer_value_type(
                    self.eval_slot_row_value(row, context, left)?,
                    left_type.as_deref(),
                )?;
                let right = enforce_integer_value_type(
                    self.eval_slot_row_value(row, context, right)?,
                    right_type.as_deref(),
                )?;
                if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
                    return Ok(None);
                }
                if let Some(truth) =
                    compare_values_with_collation(collation.as_deref(), &left, op, &right)
                {
                    return Ok(truth);
                }
                if let Some(truth) = compare_values_by_pg_types(
                    left_type.as_deref(),
                    right_type.as_deref(),
                    &left,
                    op,
                    &right,
                )? {
                    return Ok(truth);
                }
                if let Some(truth) = compare_temporal_values(
                    left_type.as_deref(),
                    right_type.as_deref(),
                    &left,
                    op,
                    &right,
                )? {
                    return Ok(truth);
                }
                let ordering = pg_typed_compare_for_db(self.db_ref(), &pg_type, &left, &right)?;
                Ok(Some(match op {
                    BinaryOperator::Eq => ordering == Ordering::Equal,
                    BinaryOperator::NotEq => ordering != Ordering::Equal,
                    BinaryOperator::Gt => ordering == Ordering::Greater,
                    BinaryOperator::GtEq => ordering != Ordering::Less,
                    BinaryOperator::Lt => ordering == Ordering::Less,
                    BinaryOperator::LtEq => ordering != Ordering::Greater,
                    _ => unreachable!(),
                }))
            }
            _ => self.eval_slot_row_truth(row, context, expr),
        }
    }

    pub(crate) fn eval_slot_row_truth(
        &self,
        row: &SlotRow,
        context: &BoundRowContext,
        expr: &Expr,
    ) -> Result<Option<bool>> {
        if is_boolean_spine(expr) {
            return eval_boolean_spine(expr, |leaf| self.eval_slot_row_truth(row, context, leaf));
        }
        match expr {
            Expr::BinaryOp { left, op, right } => match op {
                BinaryOperator::Eq
                | BinaryOperator::NotEq
                | BinaryOperator::Gt
                | BinaryOperator::GtEq
                | BinaryOperator::Lt
                | BinaryOperator::LtEq => {
                    let mut eval = |expr: &Expr| self.eval_slot_row_value(row, context, expr);
                    if let Some(truth) = eval_tuple_comparison(left, op, right, &mut eval)? {
                        return Ok(truth);
                    }
                    let left_type = self.row_expr_pg_type(left, context);
                    let right_type = self.row_expr_pg_type(right, context);
                    let [left_type, right_type] = money_comparison_operand_types(
                        left,
                        right,
                        [left_type.as_deref(), right_type.as_deref()],
                    );
                    reject_comparison_for_db(
                        self.db_ref(),
                        left_type.as_deref(),
                        op,
                        right_type.as_deref(),
                    )?;
                    let collation = self.slot_comparison_collation(
                        left,
                        right,
                        context.column_keys().iter(),
                        [left_type.as_deref(), right_type.as_deref()],
                    )?;
                    let left = enforce_integer_value_type(
                        self.eval_slot_row_value(row, context, left)?,
                        left_type.as_deref(),
                    )?;
                    let right = enforce_integer_value_type(
                        self.eval_slot_row_value(row, context, right)?,
                        right_type.as_deref(),
                    )?;
                    if let Some(truth) =
                        compare_values_with_collation(collation.as_deref(), &left, op, &right)
                    {
                        return Ok(truth);
                    }
                    if let Some(truth) = compare_values_by_pg_types(
                        left_type.as_deref(),
                        right_type.as_deref(),
                        &left,
                        op,
                        &right,
                    )? {
                        return Ok(truth);
                    }
                    if let Some(truth) = compare_temporal_values(
                        left_type.as_deref(),
                        right_type.as_deref(),
                        &left,
                        op,
                        &right,
                    )? {
                        return Ok(truth);
                    }
                    if matches!(left_type.as_deref(), Some("inet" | "cidr"))
                        && matches!(right_type.as_deref(), Some("inet" | "cidr"))
                    {
                        if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
                            return Ok(None);
                        }
                        return Ok(Some(comparison_from_ordering(
                            op,
                            pg_typed_compare("inet", &left, &right)?,
                        )));
                    }
                    if left_type == right_type
                        && matches!(left_type.as_deref(), Some("macaddr" | "macaddr8"))
                    {
                        if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
                            return Ok(None);
                        }
                        return Ok(Some(comparison_from_ordering(
                            op,
                            pg_typed_compare(left_type.as_deref().unwrap(), &left, &right)?,
                        )));
                    }
                    if left_type.as_deref() == Some("pg_lsn") && left_type == right_type {
                        if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
                            return Ok(None);
                        }
                        return Ok(Some(comparison_from_ordering(
                            op,
                            pg_typed_compare("pg_lsn", &left, &right)?,
                        )));
                    }
                    compare_values_with_types(
                        left_type.as_deref(),
                        right_type.as_deref(),
                        &left,
                        op,
                        &right,
                    )
                }
                BinaryOperator::PGLikeMatch
                | BinaryOperator::PGILikeMatch
                | BinaryOperator::PGNotLikeMatch
                | BinaryOperator::PGNotILikeMatch
                | BinaryOperator::PGRegexMatch
                | BinaryOperator::PGRegexIMatch
                | BinaryOperator::PGRegexNotMatch
                | BinaryOperator::PGRegexNotIMatch => {
                    let left = self.eval_slot_row_value(row, context, left)?;
                    let right = self.eval_slot_row_value(row, context, right)?;
                    eval_pg_pattern_operator(&left, op, &right)
                }
                BinaryOperator::AtArrow | BinaryOperator::ArrowAt => {
                    let left_type = self.row_expr_pg_type(left, context);
                    let right_type = self.row_expr_pg_type(right, context);
                    reject_unsupported_geometric_binary(
                        op,
                        left_type.as_deref(),
                        right_type.as_deref(),
                    )?;
                    let left = self.eval_slot_row_value(row, context, left)?;
                    let right = self.eval_slot_row_value(row, context, right)?;
                    if let Some(value) = eval_geometric_binary_value(
                        &left,
                        op,
                        &right,
                        left_type.as_deref(),
                        right_type.as_deref(),
                    )? {
                        return sql_value_truth(value);
                    }
                    if let Some(value) = eval_range_binary_value_with_db(
                        self.db_ref(),
                        left.clone(),
                        op,
                        right.clone(),
                        left_type.as_deref(),
                        right_type.as_deref(),
                    )? {
                        return sql_value_truth(value);
                    }
                    eval_containment_truth(left, op, right)
                }
                _ if {
                    let left_type = self.row_expr_pg_type(left, context);
                    let right_type = self.row_expr_pg_type(right, context);
                    geometric_binary_result_pg_type(op, left_type.as_deref(), right_type.as_deref())
                        .as_deref()
                        == Some("bool")
                } =>
                {
                    let left_type = self.row_expr_pg_type(left, context);
                    let right_type = self.row_expr_pg_type(right, context);
                    eval_geometric_binary_value(
                        &self.eval_slot_row_value(row, context, left)?,
                        op,
                        &self.eval_slot_row_value(row, context, right)?,
                        left_type.as_deref(),
                        right_type.as_deref(),
                    )?
                    .ok_or_else(|| {
                        SqlError::Unsupported(format!("unsupported WHERE operator {op}"))
                    })
                    .and_then(sql_value_truth)
                }
                _ if {
                    let left_type = self.row_expr_pg_type(left, context);
                    let right_type = self.row_expr_pg_type(right, context);
                    network_binary_result_pg_type(op, left_type.as_deref(), right_type.as_deref())
                        .as_deref()
                        == Some("bool")
                } =>
                {
                    let left_type = self.row_expr_pg_type(left, context);
                    let right_type = self.row_expr_pg_type(right, context);
                    eval_network_binary_value(
                        &self.eval_slot_row_value(row, context, left)?,
                        op,
                        &self.eval_slot_row_value(row, context, right)?,
                        left_type.as_deref(),
                        right_type.as_deref(),
                    )?
                    .ok_or_else(|| {
                        SqlError::Unsupported(format!("unsupported WHERE operator {op}"))
                    })
                    .and_then(sql_value_truth)
                }
                _ if is_range_set_operator(op) => {
                    let left_value = self.eval_slot_row_value(row, context, left)?;
                    let right_value = self.eval_slot_row_value(row, context, right)?;
                    let left_type = self.row_expr_pg_type(left, context);
                    let right_type = self.row_expr_pg_type(right, context);
                    if let Some(value) = eval_range_binary_value_with_db(
                        self.db_ref(),
                        left_value.clone(),
                        op,
                        right_value.clone(),
                        left_type.as_deref(),
                        right_type.as_deref(),
                    )? {
                        return sql_value_truth(value);
                    }
                    if let Some(value) = eval_array_binary_value(
                        &left_value,
                        op,
                        &right_value,
                        left_type.as_deref(),
                        right_type.as_deref(),
                    )? {
                        return sql_value_truth(value);
                    }
                    Err(SqlError::Unsupported(format!(
                        "unsupported WHERE operator {op}"
                    )))
                }
                BinaryOperator::AtAt | BinaryOperator::AtQuestion => {
                    let left_value = self.eval_slot_row_value(row, context, left)?;
                    let right_value = self.eval_slot_row_value(row, context, right)?;
                    let left_type = resolved_text_search_operand_type(
                        (*self.row_expr_pg_type(left, context)).clone(),
                        left,
                        &left_value,
                    );
                    let right_type = resolved_text_search_operand_type(
                        (*self.row_expr_pg_type(right, context)).clone(),
                        right,
                        &right_value,
                    );
                    eval_match_operator_value(
                        op,
                        left_value,
                        right_value,
                        left_type.as_deref(),
                        right_type.as_deref(),
                    )
                }
                BinaryOperator::Question
                | BinaryOperator::QuestionAnd
                | BinaryOperator::QuestionPipe => eval_json_existence_value(
                    self.eval_slot_row_value(row, context, left)?,
                    op,
                    self.eval_slot_row_value(row, context, right)?,
                )
                .and_then(sql_value_truth),
                _ => Err(SqlError::Unsupported(format!(
                    "unsupported WHERE operator {op}"
                ))),
            },
            Expr::InList {
                expr,
                list,
                negated,
            } => {
                let mut eval = |expr: &Expr| self.eval_slot_row_value(row, context, expr);
                if let Some(truth) = eval_tuple_in_list_truth(expr, list, *negated, &mut eval)? {
                    return Ok(truth);
                }
                let value = self.eval_slot_row_value(row, context, expr)?;
                let candidates = list
                    .iter()
                    .map(|candidate| self.eval_slot_row_value(row, context, candidate))
                    .collect::<Result<Vec<_>>>()?;
                let value_type = self.row_expr_pg_type(expr, context);
                let mut matched = false;
                for (candidate_expr, candidate) in list.iter().zip(&candidates) {
                    if simple_case_values_equal(
                        &value,
                        candidate,
                        value_type.as_deref(),
                        self.row_expr_pg_type(candidate_expr, context).as_deref(),
                    )? {
                        matched = true;
                        break;
                    }
                }
                if matched {
                    Ok(Some(!*negated))
                } else if matches!(value, SqlValue::Null)
                    || candidates
                        .iter()
                        .any(|candidate| matches!(candidate, SqlValue::Null))
                {
                    Ok(None)
                } else {
                    Ok(Some(*negated))
                }
            }
            Expr::InSubquery {
                expr,
                subquery,
                negated,
            } => {
                if let Some(truth) = self
                    .eval_slot_row_tuple_in_subquery_truth(row, context, expr, subquery, *negated)?
                {
                    return Ok(truth);
                }
                let value = self.eval_slot_row_value(row, context, expr)?;
                let result = self.execute_correlated_slot_query(row, context, subquery)?;
                if result.columns.len() != 1 {
                    return Err(SqlError::InvalidSql(
                        "IN subquery must return one column".to_string(),
                    ));
                }
                let values = || {
                    result
                        .rows
                        .iter()
                        .map(|row| row.first().unwrap_or(&SqlValue::Null))
                };
                // `x IN (SELECT y ...)` is `x = ANY`: each candidate compares
                // under the two operands' types (a date against timestamps).
                let value_type = self.row_expr_pg_type(expr, context);
                let candidate_type = result.column_types.first().cloned().flatten();
                reject_comparison_for_db(
                    self.db_ref(),
                    value_type.as_deref(),
                    &BinaryOperator::Eq,
                    candidate_type.as_deref(),
                )?;
                let plain = typed_equality_uses_plain_values(
                    value_type.as_deref(),
                    candidate_type.as_deref(),
                );
                // An uncorrelated result is probed through its hash table
                // (a hashed SubPlan) instead of scanned per row.
                if plain {
                    if let Some(truth) = self
                        .subquery_memo
                        .hashed_values(
                            self.db_ref(),
                            subquery,
                            context.row_lookup.columns(),
                            &result,
                        )
                        .and_then(|hashed| hashed.in_truth(&value, *negated))
                    {
                        return Ok(truth);
                    }
                }
                if result.rows.is_empty() {
                    // `x IN (empty)` is false and `x NOT IN (empty)` true,
                    // even for a NULL `x`.
                    return Ok(Some(*negated));
                }
                let mut matched =
                    plain && values().any(|candidate| values_equal(&value, candidate));
                if !plain {
                    for candidate in values() {
                        if simple_case_values_equal(
                            &value,
                            candidate,
                            value_type.as_deref(),
                            candidate_type.as_deref(),
                        )? {
                            matched = true;
                            break;
                        }
                    }
                }
                if matched {
                    Ok(Some(!*negated))
                } else if matches!(value, SqlValue::Null)
                    || values().any(|candidate| matches!(candidate, SqlValue::Null))
                {
                    Ok(None)
                } else {
                    Ok(Some(*negated))
                }
            }
            Expr::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let mut eval = |expr: &Expr| self.eval_slot_row_value(row, context, expr);
                if let Some(truth) = eval_tuple_between_truth(expr, low, high, *negated, &mut eval)?
                {
                    return Ok(truth);
                }
                eval_between_expr_truth(
                    [expr, low, high],
                    *negated,
                    None,
                    Some(
                        [expr.as_ref(), low.as_ref(), high.as_ref()]
                            .map(|operand| (*self.row_expr_pg_type(operand, context)).clone()),
                    ),
                    false,
                    |operand| self.eval_slot_row_value(row, context, operand),
                )
            }
            Expr::AnyOp {
                left,
                compare_op,
                right,
                ..
            }
            | Expr::AllOp {
                left,
                compare_op,
                right,
            } => {
                let all = matches!(expr, Expr::AllOp { .. });
                let left = self.eval_slot_row_value(row, context, left)?;
                if let Some(query) = quantified_subquery(right) {
                    let result = self.execute_correlated_slot_query(row, context, query)?;
                    return eval_quantified_subquery_truth(&left, compare_op, &result, all);
                }
                eval_quantified_truth(
                    left,
                    compare_op,
                    self.eval_slot_row_value(row, context, right)?,
                    all,
                )
            }
            Expr::IsNull(expr) => Ok(Some(value_is_null_predicate(
                &self.eval_slot_row_value(row, context, expr)?,
            ))),
            Expr::IsNotNull(expr) => Ok(Some(value_is_not_null_predicate(
                &self.eval_slot_row_value(row, context, expr)?,
            ))),
            Expr::IsDistinctFrom(left, right) => {
                let mut eval = |expr: &Expr| self.eval_slot_row_value(row, context, expr);
                if let Some(not_distinct) = eval_tuple_not_distinct(left, right, &mut eval)? {
                    return Ok(Some(!not_distinct));
                }
                Ok(Some(!values_not_distinct(
                    &self.eval_slot_row_value(row, context, left)?,
                    &self.eval_slot_row_value(row, context, right)?,
                )))
            }
            Expr::IsNotDistinctFrom(left, right) => {
                let mut eval = |expr: &Expr| self.eval_slot_row_value(row, context, expr);
                if let Some(not_distinct) = eval_tuple_not_distinct(left, right, &mut eval)? {
                    return Ok(Some(not_distinct));
                }
                Ok(Some(values_not_distinct(
                    &self.eval_slot_row_value(row, context, left)?,
                    &self.eval_slot_row_value(row, context, right)?,
                )))
            }
            Expr::Like {
                negated,
                any,
                expr,
                pattern,
                escape_char,
            } => {
                if *any {
                    return Err(SqlError::Unsupported(
                        "LIKE ANY is not supported".to_string(),
                    ));
                }
                eval_like_values(
                    self.eval_slot_row_value(row, context, expr)?,
                    self.eval_slot_row_value(row, context, pattern)?,
                    *negated,
                    false,
                    escape_char.as_ref(),
                )
            }
            Expr::ILike {
                negated,
                any,
                expr,
                pattern,
                escape_char,
            } => {
                if *any {
                    return Err(SqlError::Unsupported(
                        "ILIKE ANY is not supported".to_string(),
                    ));
                }
                eval_like_values(
                    self.eval_slot_row_value(row, context, expr)?,
                    self.eval_slot_row_value(row, context, pattern)?,
                    *negated,
                    true,
                    escape_char.as_ref(),
                )
            }
            Expr::SimilarTo { .. } => Err(SqlError::Unsupported(
                "SIMILAR TO is not supported".to_string(),
            )),
            Expr::IsTrue(expr) => Ok(Some(matches!(
                self.eval_slot_row_truth(row, context, expr)?,
                Some(true)
            ))),
            Expr::IsNotTrue(expr) => Ok(Some(!matches!(
                self.eval_slot_row_truth(row, context, expr)?,
                Some(true)
            ))),
            Expr::IsFalse(expr) => Ok(Some(matches!(
                self.eval_slot_row_truth(row, context, expr)?,
                Some(false)
            ))),
            Expr::IsNotFalse(expr) => Ok(Some(!matches!(
                self.eval_slot_row_truth(row, context, expr)?,
                Some(false)
            ))),
            Expr::IsUnknown(expr) => Ok(Some(
                self.eval_slot_row_truth(row, context, expr)?.is_none(),
            )),
            Expr::IsNotUnknown(expr) => Ok(Some(
                self.eval_slot_row_truth(row, context, expr)?.is_some(),
            )),
            Expr::Exists { subquery, negated } => {
                if let Some(exists) = self.hashed_exists_truth(row, context, subquery)? {
                    return Ok(Some(exists != *negated));
                }
                let mut split = self.split_exists_outer_filter(subquery)?;
                if let Some((gate, _)) = &split {
                    // A gate this level cannot evaluate (e.g. it refers further out) leaves the
                    // subquery as written; the ordinary path then reports any real error.
                    match self.eval_slot_row_truth(row, context, gate) {
                        Ok(Some(true)) => {}
                        Ok(_) => return Ok(Some(*negated)),
                        Err(_) => {
                            self.check_cancellation()?;
                            split = None;
                        }
                    }
                }
                let subquery = split.as_ref().map_or(subquery.as_ref(), |(_, rest)| rest);
                let exists = if let Some(candidate) =
                    self.exists_candidate_query(row, context, subquery, &[])?
                {
                    match candidate {
                        ExistsCandidate::Absent => false,
                        ExistsCandidate::Present => true,
                        ExistsCandidate::Query(candidate) => !self
                            .run_slot_subquery(row, context, &candidate, None)?
                            .rows
                            .is_empty(),
                    }
                } else {
                    !self
                        .execute_correlated_slot_query(row, context, subquery)?
                        .rows
                        .is_empty()
                };
                Ok(Some(if *negated { !exists } else { exists }))
            }
            Expr::Subquery(query) => {
                sql_value_truth(self.execute_correlated_slot_scalar_subquery(row, context, query)?)
            }
            Expr::Value(_) | Expr::TypedString(_) => {
                sql_value_truth(self.eval_slot_row_value(row, context, expr)?)
            }
            Expr::Identifier(_)
            | Expr::CompoundIdentifier(_)
            | Expr::Case { .. }
            | Expr::Cast { .. } => match self.eval_slot_row_value(row, context, expr)? {
                SqlValue::Bool(value) => Ok(Some(value)),
                SqlValue::Null => Ok(None),
                other => Err(SqlError::Unsupported(format!(
                    "WHERE expression {expr} returned non-boolean {}",
                    other.to_cell()
                ))),
            },
            Expr::Function(function) => {
                match self.eval_slot_row_function_value(row, context, function)? {
                    SqlValue::Bool(value) => Ok(Some(value)),
                    SqlValue::Null => Ok(None),
                    other => Err(SqlError::Unsupported(format!(
                        "WHERE function {} returned non-boolean {}",
                        function.name,
                        other.to_cell()
                    ))),
                }
            }
            Expr::UnaryOp { op, .. } if is_geometric_unary_operator(op) => {
                sql_value_truth(self.eval_slot_row_value(row, context, expr)?)
            }
            other => Err(SqlError::Unsupported(format!(
                "unsupported WHERE expression {other}"
            ))),
        }
    }

    // CURRENT_USER / CURRENT_ROLE / SESSION_USER are reserved keywords, so
    // like PostgreSQL they resolve to the session identity, never to columns.
    pub(crate) fn session_identity_value(&self, name: &str) -> Option<SqlValue> {
        match name.to_ascii_lowercase().as_str() {
            "current_catalog" | "current_database" => Some(SqlValue::String(
                current_database_from_gucs(&self.session_gucs),
            )),
            "current_user" | "current_role" => {
                Some(SqlValue::String(current_user_from_gucs(&self.session_gucs)))
            }
            "session_user" => Some(SqlValue::String(session_user_from_gucs(&self.session_gucs))),
            _ => None,
        }
    }

    /// Subscripts and field selection: geometric subscripts by the root's
    /// type, otherwise arrays, jsonb and composites. Kept out of the
    /// recursive evaluators' frames.
    #[inline(never)]
    fn eval_slot_access_chain(
        &self,
        row: &SlotRow,
        context: &BoundRowContext,
        root: &Expr,
        access_chain: &[sqlparser::ast::AccessExpr],
    ) -> Result<SqlValue> {
        if let Some((column, subscripts)) =
            crate::geometric::qualified_access_root(root, access_chain)
        {
            let column_type = self.row_expr_pg_type(&column, context);
            if let Some(value) = crate::geometric::eval_geometric_access_chain(
                column_type.as_deref(),
                &column,
                subscripts,
                |expr| self.eval_slot_row_value(row, context, expr),
            ) {
                return value;
            }
        }
        let root_type = self.row_expr_pg_type(root, context);
        eval_access_chain_expr(root, access_chain, root_type.as_deref(), |expr| {
            self.eval_slot_row_value(row, context, expr)
        })
    }

    /// A prefix operator (`~`, `!!`, geometric `@@`, `#`, `?|`, ...) over a
    /// row value, typed by the row's columns. Kept out of the recursive
    /// evaluator's frame.
    #[inline(never)]
    fn eval_slot_unary_operator(
        &self,
        row: &SlotRow,
        context: &BoundRowContext,
        op: &UnaryOperator,
        expr: &Expr,
    ) -> Result<SqlValue> {
        let value = self.eval_slot_row_value(row, context, expr)?;
        let known_type = self.infer_slot_row_expr_type(context.row_lookup.columns(), expr);
        eval_unary_bit_not_expr_value_typed(op, expr, value, None, known_type)
    }

    /// [`Self::eval_slot_unary_operator`] over a named-column row.
    #[inline(never)]
    fn eval_row_unary_operator(
        &self,
        row: &SqlRow,
        op: &UnaryOperator,
        expr: &Expr,
    ) -> Result<SqlValue> {
        let value = self.eval_row_value(row, expr)?;
        let known_type = self.infer_sql_row_expr_type(row, expr);
        eval_unary_bit_not_expr_value_typed(op, expr, value, None, known_type)
    }

    /// [`Self::cast_row_value`] over a slot row.
    #[inline(never)]
    fn cast_slot_row_value(
        &self,
        context: &BoundRowContext,
        value: SqlValue,
        expr: &Expr,
        data_type: &DataType,
    ) -> Result<SqlValue> {
        let (scope, _) = self.bound_row_context(context.column_keys());
        // An integer target reads a string source with the integer input
        // function; a geometric source casts through its conversion function.
        let needs_source_type = pg_type_from_data_type(data_type).is_ok_and(|(pg_type, _)| {
            matches!(pg_type.as_str(), "int2" | "int4" | "int8")
                || (pg_type == "xml" && crate::xml::xml_input_is_document())
        });
        let source_type = scope.known_expr_type(expr).or_else(|| {
            self.infer_slot_row_expr_type(context.row_lookup.columns(), expr)
                .filter(|pg_type| {
                    needs_source_type
                        || is_geometric_type(Some(pg_type))
                        || catalog_vector_element_type(pg_type).is_some()
                })
        });
        cast_expr_value_with_db_and_source_type(
            self.db_ref(),
            value,
            expr,
            data_type,
            None,
            source_type,
        )
    }

    /// A cast of a value computed from `row`: the row's column types name the
    /// source type (a geometric column casts through its conversion
    /// function). Kept out of the recursive evaluator's frame.
    #[inline(never)]
    fn cast_row_value(
        &self,
        row: &SqlRow,
        value: SqlValue,
        expr: &Expr,
        data_type: &DataType,
    ) -> Result<SqlValue> {
        let columns = row.keys().cloned().collect::<Vec<_>>();
        let (scope, _) = self.bound_row_context(&columns);
        // An integer target reads a string source with the integer input
        // function; a geometric source casts through its conversion function.
        let needs_source_type = pg_type_from_data_type(data_type).is_ok_and(|(pg_type, _)| {
            matches!(pg_type.as_str(), "int2" | "int4" | "int8")
                || (pg_type == "xml" && crate::xml::xml_input_is_document())
        });
        let source_type = scope.known_expr_type(expr).or_else(|| {
            self.infer_sql_row_expr_type(row, expr).filter(|pg_type| {
                needs_source_type
                    || is_geometric_type(Some(pg_type))
                    || catalog_vector_element_type(pg_type).is_some()
            })
        });
        cast_expr_value_with_db_and_source_type(
            self.db_ref(),
            value,
            expr,
            data_type,
            None,
            source_type,
        )
    }

    /// [`Self::eval_slot_access_chain`] over a named-column row.
    #[inline(never)]
    fn eval_row_access_chain(
        &self,
        row: &SqlRow,
        root: &Expr,
        access_chain: &[sqlparser::ast::AccessExpr],
    ) -> Result<SqlValue> {
        if let Some((column, subscripts)) =
            crate::geometric::qualified_access_root(root, access_chain)
        {
            let column_type =
                row_columns_expr_pg_type(self.db_ref(), &column, row.keys().map(String::as_str));
            if let Some(value) = crate::geometric::eval_geometric_access_chain(
                column_type.as_deref(),
                &column,
                subscripts,
                |expr| self.eval_row_value(row, expr),
            ) {
                return value;
            }
        }
        let root_type =
            row_columns_expr_pg_type(self.db_ref(), root, row.keys().map(String::as_str));
        eval_access_chain_expr(root, access_chain, root_type.as_deref(), |expr| {
            self.eval_row_value(row, expr)
        })
    }

    pub(crate) fn eval_slot_row_value(
        &self,
        row: &SlotRow,
        context: &BoundRowContext,
        expr: &Expr,
    ) -> Result<SqlValue> {
        match expr {
            Expr::Identifier(ident) => {
                if ident.value.eq_ignore_ascii_case("current_date") {
                    return Ok(SqlValue::String(unix_now_date_string()));
                }
                if ident.value.eq_ignore_ascii_case("current_schema") {
                    return Ok(crate::search_path::current_schema_value());
                }
                if ident.quote_style.is_none() {
                    if let Some(value) = self.session_identity_value(&ident.value) {
                        return Ok(value);
                    }
                }
                if let Some(value) = context
                    .row_lookup
                    .value_from_parts(row, &[ident_value(ident)])
                {
                    return Ok(value);
                }
                if ident.quote_style.is_some() && ident.value.contains('.') {
                    if let Some(value) = crate::slot_types::quoted_dotted_column_slot(
                        context.row_lookup.columns().iter().map(String::as_str),
                        &ident.value,
                    )
                    .and_then(|index| row.get(index))
                    {
                        return Ok(value.clone());
                    }
                }
                let source = crate::slot_types::current_row_schema(&ident.value);
                if source.is_none() {
                    if let Some(value) = context
                        .row_lookup
                        .scalar_value_for_relation_alias(row, &ident.value)
                    {
                        return Ok(value);
                    }
                }
                if let Some(value) = context
                    .row_lookup
                    .composite_value_for_relation_alias(row, &ident.value)
                {
                    return Ok(hydrate_relation_composite(self.db_ref(), source, value));
                }
                if let Some(value) = routine_var_from_ident(&self.routine_vars, ident) {
                    return Ok(value);
                }
                if let Some(outer_row) = &self.outer_row {
                    if let Some(value) = outer_row.value_from_parts(&[ident_value(ident)]) {
                        return Ok(value);
                    }
                    if let Some(value) = outer_row.scalar_value_for_relation_alias(&ident.value) {
                        return Ok(value);
                    }
                }
                Ok(SqlValue::Null)
            }
            Expr::Value(value) => routine_var_from_value(&self.routine_vars, value)
                .map(Ok)
                .unwrap_or_else(|| literal_to_value(value)),
            Expr::TypedString(value) => typed_string_to_value_with_db(self.db_ref(), value),
            Expr::CompoundIdentifier(idents) => {
                let parts = idents.iter().map(ident_value).collect::<Vec<_>>();
                if let Some(value) = context.row_lookup.qualified_value_from_parts(row, &parts) {
                    return Ok(value);
                }
                if let Some(outer_row) = &self.outer_row {
                    if let Some(value) = outer_row.value_from_parts(&parts) {
                        return Ok(value);
                    }
                }
                if let Some(value) = routine_var_from_parts(&self.routine_vars, &parts)? {
                    return Ok(value);
                }
                Ok(SqlValue::Null)
            }
            Expr::BinaryOp { left, op, right }
                if matches!(op, BinaryOperator::Arrow | BinaryOperator::LongArrow) =>
            {
                let base = self.eval_slot_row_value(row, context, left)?;
                let path = self.eval_slot_row_value(row, context, right)?;
                eval_json_operator_value(base, op, path)
            }
            Expr::BinaryOp {
                op: BinaryOperator::And | BinaryOperator::Or,
                ..
            } => Ok(self
                .eval_slot_row_truth(row, context, expr)?
                .map(SqlValue::Bool)
                .unwrap_or(SqlValue::Null)),
            Expr::BinaryOp { left, op, right } => {
                let left_value = self.eval_slot_row_value(row, context, left)?;
                let right_value = self.eval_slot_row_value(row, context, right)?;
                // NOT memoized by node address: this arm also evaluates
                // predicates derived per execution (pushed/residual join
                // terms), whose nodes are fresh allocations each time — an
                // address-keyed memo can hand a later, different expression
                // at the same address the wrong operand type.
                // Memoized per IR node only when the caller vouches the
                // expression is IR-owned (never for per-execution derived
                // predicates); otherwise inferred directly.
                let left_type = self.scoped_slot_row_expr_type(context, left);
                let right_type = self.scoped_slot_row_expr_type(context, right);
                if matches!(
                    op,
                    BinaryOperator::Eq
                        | BinaryOperator::NotEq
                        | BinaryOperator::Lt
                        | BinaryOperator::LtEq
                        | BinaryOperator::Gt
                        | BinaryOperator::GtEq
                ) {
                    reject_comparison_for_db(
                        self.db_ref(),
                        left_type.as_deref(),
                        op,
                        right_type.as_deref(),
                    )?;
                    let collation = self.slot_comparison_collation(
                        left,
                        right,
                        context.column_keys().iter(),
                        [left_type.as_deref(), right_type.as_deref()],
                    )?;
                    if let Some(truth) = compare_values_with_collation(
                        collation.as_deref(),
                        &left_value,
                        op,
                        &right_value,
                    ) {
                        return Ok(truth.map(SqlValue::Bool).unwrap_or(SqlValue::Null));
                    }
                }
                if let Some(value) = eval_range_binary_value_with_db(
                    self.db_ref(),
                    left_value.clone(),
                    op,
                    right_value.clone(),
                    left_type.as_deref(),
                    right_type.as_deref(),
                )? {
                    Ok(value)
                } else {
                    // The row knows its column types; without them
                    // `timestamptz_column + interval` fell back to untyped
                    // whole-second arithmetic and lost sub-second precision and
                    // the time zone.
                    let mut types = binary_expr_types(left, op, right, None);
                    if left_type.is_some() {
                        types.left = left_type.clone();
                    }
                    if right_type.is_some() {
                        types.right = right_type.clone();
                    }
                    types.result = projected_binary_expr_pg_type_with_types(
                        left,
                        op,
                        right,
                        None,
                        types.left.clone(),
                        types.right.clone(),
                    );
                    eval_binary_expr_value_typed(
                        left,
                        op,
                        right,
                        left_value,
                        right_value,
                        None,
                        &types,
                    )
                }
            }
            Expr::JsonAccess { value, path } => {
                let base = self.eval_slot_row_value(row, context, value)?;
                Ok(json_extract_path_value(
                    &base,
                    &json_access_path(path)?,
                    false,
                ))
            }
            Expr::Cast {
                expr, data_type, ..
            } => {
                if let Some(source) = regtype_text_cast_source(expr, data_type)? {
                    let value = self.eval_slot_row_value(row, context, source)?;
                    return regtype_text_value(self.db_ref(), value);
                }
                if let Some(source) = regclass_text_cast_source(expr, data_type)? {
                    let value = self.eval_slot_row_value(row, context, source)?;
                    return regclass_text_value(self.db_ref(), value);
                }
                let value = self.eval_slot_row_value(row, context, expr)?;
                if pg_type_from_data_type(data_type).is_ok_and(|(pg_type, _)| {
                    matches!(pg_type.as_str(), "text" | "varchar" | "bpchar" | "name")
                }) {
                    let source_type = self
                        .infer_slot_row_expr_type(context.row_lookup.columns(), expr)
                        .or_else(|| projected_expr_pg_type_with_db(self.db_ref(), expr));
                    if source_type.as_deref() == Some("bpchar") {
                        return Ok(match value {
                            SqlValue::String(value) => {
                                SqlValue::String(value.trim_end_matches(' ').to_string())
                            }
                            value => value,
                        });
                    }
                    if source_type.as_deref().is_some_and(is_oid_alias_type) {
                        return oid_alias_text_value(
                            self.db_ref(),
                            source_type.as_deref().expect("alias source type checked"),
                            &value,
                        );
                    }
                    if let Some((element, delimiter)) =
                        array_text_output_with_db(self.db_ref(), source_type.as_deref())?
                    {
                        if matches!(value, SqlValue::Null) {
                            return Ok(SqlValue::Null);
                        }
                        return postgres_array_cast_text_value_of(&element, &value, delimiter)
                            .map(SqlValue::String);
                    }
                }
                self.cast_slot_row_value(context, value, expr, data_type)
            }
            Expr::Position { expr, r#in } => eval_position_typed_value(
                self.eval_slot_row_value(row, context, expr)?,
                self.eval_slot_row_value(row, context, r#in)?,
                [
                    self.infer_slot_row_expr_type(context.row_lookup.columns(), expr)
                        .as_deref(),
                    self.infer_slot_row_expr_type(context.row_lookup.columns(), r#in)
                        .as_deref(),
                ],
            ),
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
                |expr| self.eval_slot_row_value(row, context, expr),
                self.scoped_slot_row_expr_type(context, expr).as_deref() == Some("bytea"),
                *shorthand
                    && matches!(
                        self.scoped_slot_row_expr_type(context, expr).as_deref(),
                        Some("bit" | "varbit")
                    ),
            ),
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
                |expr| self.eval_slot_row_value(row, context, expr),
                self.infer_slot_row_expr_type(context.row_lookup.columns(), expr)
                    .as_deref()
                    == Some("bytea"),
            ),
            Expr::Extract { field, expr, .. } => {
                eval_extract_value(field, self.eval_slot_row_value(row, context, expr)?)
            }
            Expr::Function(function)
                if function.over.is_none() && is_aggregate_function(function) =>
            {
                if let Some(value) = context
                    .row_lookup
                    .value_for_key(row, &group_aggregate_column_name(function))
                {
                    return Ok(value.clone());
                }
                self.eval_slot_row_function_value(row, context, function)
            }
            Expr::Function(function) if function.over.is_some() => context
                .row_lookup
                .value_for_key(row, &window_column_name(function))
                .cloned()
                .ok_or_else(|| {
                    SqlError::InvalidSql(format!(
                        "window function {} was not evaluated",
                        function.name
                    ))
                }),
            Expr::Function(function) => self.eval_slot_row_function_value(row, context, function),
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
                |expr| self.eval_slot_row_value(row, context, expr),
            ),
            Expr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => self.eval_slot_row_case(
                row,
                context,
                operand.as_deref(),
                conditions,
                else_result.as_deref(),
            ),
            Expr::Like { .. }
            | Expr::ILike { .. }
            | Expr::InList { .. }
            | Expr::InSubquery { .. }
            | Expr::Between { .. }
            | Expr::AnyOp { .. }
            | Expr::AllOp { .. }
            | Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::IsDistinctFrom(_, _)
            | Expr::IsNotDistinctFrom(_, _)
            | Expr::IsTrue(_)
            | Expr::IsNotTrue(_)
            | Expr::IsFalse(_)
            | Expr::IsNotFalse(_)
            | Expr::IsUnknown(_)
            | Expr::IsNotUnknown(_)
            | Expr::Exists { .. } => self
                .eval_slot_row_truth(row, context, expr)
                .map(|value| value.map(SqlValue::Bool).unwrap_or(SqlValue::Null)),
            Expr::Array(array) => sql_array_value({
                let types = array
                    .elem
                    .iter()
                    .map(|expr| self.infer_slot_row_expr_type(context.row_lookup.columns(), expr))
                    .collect::<Vec<_>>();
                select_common_pg_type(self.db_ref(), &types, "ARRAY")?;
                array
                    .elem
                    .iter()
                    .map(|expr| self.eval_slot_row_value(row, context, expr))
                    .collect::<Result<Vec<_>>>()?
            }),
            Expr::Tuple(exprs) => Ok(anonymous_record_value(
                exprs
                    .iter()
                    .map(|expr| self.eval_slot_row_value(row, context, expr))
                    .collect::<Result<Vec<_>>>()?,
                exprs
                    .iter()
                    .map(|expr| projected_expr_pg_type_with_db(self.db_ref(), expr))
                    .collect(),
            )),
            Expr::CompoundFieldAccess { root, access_chain } => {
                self.eval_slot_access_chain(row, context, root, access_chain)
            }
            Expr::Interval(interval) => interval_literal_value(interval, |expr| {
                self.eval_slot_row_value(row, context, expr)
            }),
            Expr::AtTimeZone {
                timestamp,
                time_zone,
            } => eval_at_time_zone_value(
                self.eval_slot_row_value(row, context, timestamp)?,
                self.eval_slot_row_value(row, context, time_zone)?,
                crate::eval::at_time_zone_source_type(
                    timestamp,
                    projected_expr_pg_type_with_db(self.db_ref(), timestamp),
                )
                .as_deref(),
            ),
            Expr::Subquery(query) => {
                self.execute_correlated_slot_scalar_subquery(row, context, query)
            }
            Expr::Nested(expr) => self.eval_slot_row_value(row, context, expr),
            Expr::Collate { expr, .. } => self.eval_slot_row_value(row, context, expr),
            Expr::UnaryOp { op, expr } if op.to_string().eq_ignore_ascii_case("NOT") => self
                .eval_slot_row_truth(row, context, expr)
                .map(sql_not)
                .map(|value| value.map(SqlValue::Bool).unwrap_or(SqlValue::Null)),
            Expr::UnaryOp { op, expr } if op.to_string() == "-" => eval_unary_minus_typed_value(
                self.eval_slot_row_value(row, context, expr)?,
                self.scoped_slot_row_expr_type(context, expr).as_deref(),
            ),
            Expr::UnaryOp { op, expr } if op.to_string() == "+" => eval_unary_plus_expr_value(
                expr,
                self.eval_slot_row_value(row, context, expr)?,
                None,
            ),
            Expr::UnaryOp { op, expr } if is_builtin_prefix_operator(op) => {
                self.eval_slot_unary_operator(row, context, op, expr)
            }
            other => Err(SqlError::Unsupported(format!(
                "unsupported value expression {other}"
            ))),
        }
    }

    pub(crate) fn eval_slot_row_case(
        &self,
        row: &SlotRow,
        context: &BoundRowContext,
        operand: Option<&Expr>,
        conditions: &[sqlparser::ast::CaseWhen],
        else_result: Option<&Expr>,
    ) -> Result<SqlValue> {
        // The branch-type check only produces an error; for IR-owned CASE
        // nodes it is done once per catalog generation.
        let validated_key = if self.memo_operand_types
            && crate::eval::can_memoize_routine_node(conditions.as_ptr() as usize)
        {
            self.routine_ir
                .and(crate::eval::expr_type_scope())
                .map(|(generation, ir)| (generation, ir, conditions.as_ptr() as usize))
        } else {
            None
        };
        let already_validated = validated_key
            .is_some_and(|key| CASE_VALIDATED_MEMO.with(|memo| memo.borrow().contains(&key)));
        if !already_validated {
            let mut branch_types = Vec::with_capacity(conditions.len() + 1);
            branch_types.push(else_result.and_then(|result| {
                self.infer_slot_row_expr_type(context.row_lookup.columns(), result)
            }));
            branch_types.extend(conditions.iter().map(|condition| {
                self.infer_slot_row_expr_type(context.row_lookup.columns(), &condition.result)
            }));
            select_common_pg_type(self.db_ref(), &branch_types, "CASE")?;
            if let Some(key) = validated_key {
                CASE_VALIDATED_MEMO.with(|memo| {
                    let mut memo = memo.borrow_mut();
                    if memo.len() >= ROW_EXPR_TYPE_MEMO_MAX {
                        memo.clear();
                    }
                    memo.insert(key);
                });
            }
        }
        let operand_value = operand
            .map(|expr| self.eval_slot_row_value(row, context, expr))
            .transpose()?;
        for condition in conditions {
            let matched = if let Some(operand_value) = &operand_value {
                simple_case_expr_values_equal(
                    self.db_ref(),
                    operand.expect("simple CASE operand"),
                    &condition.condition,
                    operand_value.clone(),
                    self.eval_slot_row_value(row, context, &condition.condition)?,
                    operand.and_then(|expr| self.scoped_slot_row_expr_type(context, expr)),
                    self.scoped_slot_row_expr_type(context, &condition.condition),
                )?
            } else {
                self.eval_slot_row_truth(row, context, &condition.condition)?
                    .unwrap_or(false)
            };
            if matched {
                return self.eval_slot_row_value(row, context, &condition.result);
            }
        }
        else_result
            .map(|expr| self.eval_slot_row_value(row, context, expr))
            .unwrap_or(Ok(SqlValue::Null))
    }

    pub(crate) fn eval_slot_row_function_value(
        &self,
        row: &SlotRow,
        context: &BoundRowContext,
        function: &Function,
    ) -> Result<SqlValue> {
        if is_current_catalog_keyword(function) {
            return Ok(SqlValue::String(current_database_from_gucs(
                &self.session_gucs,
            )));
        }
        if function.over.is_some() {
            return context
                .row_lookup
                .value_for_key(row, &window_column_name(function))
                .cloned()
                .ok_or_else(|| {
                    SqlError::InvalidSql(format!(
                        "window function {} was not evaluated",
                        function.name
                    ))
                });
        }
        let name = object_name(&function.name)?.to_ascii_lowercase();
        if let Some(parts) = qualified_session_keyword_column_parts(function, &name) {
            if let Some(value) = context.row_lookup.qualified_value_from_parts(row, &parts) {
                return Ok(value);
            }
            if let Some(outer_row) = &self.outer_row {
                if let Some(value) = outer_row.value_from_parts(&parts) {
                    return Ok(value);
                }
            }
            return Ok(SqlValue::Null);
        }
        if let (Some(query), true) = (array_subquery(function), name == "array") {
            return Ok(array_value(
                self.execute_correlated_slot_subquery_values(row, context, query)?,
            ));
        }
        if let Some(value) = eval_populate_record_call(self.db_ref(), function, |expr| {
            self.eval_slot_row_value(row, context, expr)
        })? {
            return Ok(value);
        }
        let bare_name = name.strip_prefix("pg_catalog.").unwrap_or(&name);
        if matches!(name.as_str(), "coalesce" | "pg_catalog.coalesce") {
            // Type memos in a routine are keyed by stable IR node addresses.
            // Cloning arguments here lets freed temporary nodes reuse an
            // address and inherit another call's type on the next cursor OPEN.
            let arg_exprs = function_arg_list(function);
            let arg_types = arg_exprs
                .iter()
                .map(|arg| self.infer_slot_row_expr_type(context.row_lookup.columns(), arg))
                .collect::<Vec<_>>();
            let common_type = select_common_pg_type(self.db_ref(), &arg_types, "COALESCE")?;
            for arg in arg_exprs.iter() {
                let value = self.eval_slot_row_value(row, context, arg)?;
                if !matches!(value, SqlValue::Null) {
                    return coerce_common_json_value(value, Some(&common_type));
                }
            }
            return Ok(SqlValue::Null);
        }
        let arg_exprs = function_arg_list(function);
        if let Some((alias, binary)) = whole_row_json_function_alias(&name, &arg_exprs) {
            let pretty = if arg_exprs.len() == 2 {
                match self.eval_slot_row_value(row, context, arg_exprs.get(1).unwrap())? {
                    SqlValue::Null => return Ok(SqlValue::Null),
                    SqlValue::Bool(pretty) => pretty,
                    _ => {
                        return Err(SqlError::Unsupported(
                            "row_to_json pretty argument must be boolean".to_string(),
                        ));
                    }
                }
            } else {
                false
            };
            if let Some(value) =
                whole_slot_row_json_value(alias, context.row_lookup.columns(), row, binary, pretty)?
            {
                return Ok(value);
            }
        }
        if matches!(
            name.as_str(),
            "pg_get_indexdef" | "pg_catalog.pg_get_indexdef"
        ) {
            if let Some(arg) = arg_exprs.first() {
                let indexrelid = self.eval_slot_row_value(row, context, arg)?;
                if let Some(definition) =
                    pg_indexdef_from_slot_row(&context.row_lookup, row, arg, &indexrelid)
                {
                    return Ok(SqlValue::String(definition));
                }
            }
        }
        let args = arg_exprs
            .iter()
            .map(|arg| self.eval_slot_row_value(row, context, arg))
            .collect::<Result<Vec<_>>>()?;
        let arg_types = arg_exprs
            .iter()
            .map(|arg| self.infer_slot_row_expr_type(context.row_lookup.columns(), arg))
            .collect::<Vec<_>>();
        if matches!(bare_name, "nullif" | "greatest" | "least" | "ifnull") {
            select_common_pg_type(self.db_ref(), &arg_types, &bare_name.to_ascii_uppercase())?;
        }
        if is_row_constructor(function) {
            return Ok(anonymous_record_value(args, arg_types));
        }
        if matches!(name.as_str(), "pg_typeof" | "pg_catalog.pg_typeof") {
            return pg_typeof_result_with_db(
                self.db_ref(),
                arg_types.first().and_then(Option::as_ref),
                args.first(),
            );
        }
        if crate::routine_overloads::user_function_takes_builtin_call(
            self.db_ref(),
            &self.session_gucs,
            &name,
            &arg_types,
            &args,
        )? {
            if let Some(value) = self.eval_stored_sql_function_value(&name, &args, &arg_types)? {
                return Ok(value);
            }
        }
        if let Some(value) = eval_integer_float8_call(function, &name, &args, &arg_types)? {
            return Ok(value);
        }
        if self.sequence_values.is_some() && is_sequence_function_name(&name) {
            return SqlSession::for_row_routine_call(self).eval_sequence_values(&name, &args);
        }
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
            return Ok(value);
        }
        if matches!(
            name.as_str(),
            "pg_get_function_arguments"
                | "pg_catalog.pg_get_function_arguments"
                | "pg_get_function_identity_arguments"
                | "pg_catalog.pg_get_function_identity_arguments"
                | "pg_get_function_result"
                | "pg_catalog.pg_get_function_result"
                | "pg_get_function_sqlbody"
                | "pg_catalog.pg_get_function_sqlbody"
        ) {
            let row_map = slot_row_to_sql_row(context.row_lookup.columns(), row);
            if let Some(value) =
                eval_pg_proc_row_function_value(self.db_ref(), &row_map, &name, &args)?
            {
                return Ok(value);
            }
        }
        if let Some(value) = self.eval_runtime_function_value(&name, &args)? {
            return Ok(value);
        }
        if let Some(value) = eval_session_function_value(&name, &args, &self.session_gucs)? {
            return Ok(value);
        }
        if let Some(value) =
            eval_privilege_function_value(self.db_ref(), self.tx, &name, &args, &self.session_gucs)?
        {
            return Ok(value);
        }
        if let Some(value) = eval_db_catalog_function_value_with_engine(
            self.db_ref(),
            &name,
            &args,
            self.tx.map(Transaction::visibility_watermark),
            Some(&self.session_gucs),
            Some(self),
        )? {
            return Ok(value);
        }
        if let Some(value) = eval_broker_function_value(
            self.db_ref(),
            &name,
            &args,
            BrokerCaller::Sql {
                context: self.security_context.as_ref(),
                superuser: session_role_is_superuser(self.db_ref(), &self.session_gucs),
            },
            self.tx,
        )? {
            return Ok(value);
        }
        if let Some(value) = eval_json_function_call_value(function, &args, &arg_types)? {
            return Ok(value);
        }
        if let Some(value) = crate::eval_xml_function_value(&name, &args, Some(&arg_types))? {
            return Ok(value);
        }
        if let Some(value) = eval_catalog_function_value(&name, &args) {
            return Ok(value);
        }
        if let Some(value) = eval_fts_function_value(&name, &args, Some(&arg_types))? {
            return Ok(value);
        }
        if let Some(value) = eval_compatibility_function_value_with_db(
            self.db_ref(),
            &name,
            &args,
            Some(&arg_types),
        )? {
            return Ok(value);
        }
        if let Some(value) = self.eval_routing_function_value_authorized(&name, &args)? {
            return Ok(value);
        }
        if let Some(value) = eval_spatial_function_value(&name, &args, &arg_types)? {
            return Ok(value);
        }
        if let Some(value) = self.eval_stored_sql_function_value(&name, &args, &arg_types)? {
            return Ok(value);
        }
        execute_builtin_function_with_engine(
            function,
            Some(self.db_ref()),
            self.security_context.as_ref(),
            self.tx,
            Some(&self.session_gucs),
            Some(self),
        )
        .and_then(|result| {
            first_result_value(result).ok_or_else(|| {
                SqlError::Unsupported(format!(
                    "function {} is not supported without FROM",
                    function.name
                ))
            })
        })
        // A missing function is 42883, as PostgreSQL reports it.
        .map_err(|error| match error {
            SqlError::Unsupported(_) => {
                undefined_function_error(self.db_ref(), function, &arg_types).unwrap_or(error)
            }
            other => other,
        })
    }

    pub(crate) fn execute_correlated_slot_scalar_subquery(
        &self,
        row: &SlotRow,
        context: &BoundRowContext,
        query: &Query,
    ) -> Result<SqlValue> {
        sql_profile_scalar_subquery();
        let started = Instant::now();
        let result = self.execute_correlated_slot_query(row, context, query);
        sql_profile_scalar_subquery_elapsed(started);
        let result = result?;
        scalar_subquery_value(self.db_ref(), Rc::unwrap_or_clone(result))
    }

    /// Runs a subquery of a row expression for one row. A subquery whose run
    /// never reads the outer row is uncorrelated: its result is kept for the
    /// rest of the statement instead of being recomputed for every row.
    pub(crate) fn execute_correlated_slot_query(
        &self,
        row: &SlotRow,
        context: &BoundRowContext,
        query: &Query,
    ) -> Result<Rc<SqlResult>> {
        let columns = context.row_lookup.columns();
        match self.subquery_memo.lookup(query, columns) {
            MemoLookup::Inactive | MemoLookup::Correlated => {
                return self
                    .run_slot_subquery(row, context, query, None)
                    .map(Rc::new);
            }
            MemoLookup::Hit(result) => return Ok(result),
            MemoLookup::Miss => {}
        }
        if !subquery_is_memoizable(self.db_ref(), query) {
            self.subquery_memo.store(query, columns, None);
            return self
                .run_slot_subquery(row, context, query, None)
                .map(Rc::new);
        }
        let probe = Rc::new(std::cell::Cell::new(false));
        let result = Rc::new(self.run_slot_subquery(row, context, query, Some(probe.clone()))?);
        let correlated = probe.get();
        self.subquery_memo
            .store(query, columns, (!correlated).then(|| result.clone()));
        Ok(result)
    }

    /// `EXISTS (query)` for this row through the statement's hash semi-join
    /// key table (see [`hashed_exists_plan`]), or `None` to evaluate the
    /// subquery as written.
    fn hashed_exists_truth(
        &self,
        row: &SlotRow,
        context: &BoundRowContext,
        query: &Query,
    ) -> Result<Option<bool>> {
        if self.outer_row.is_some() {
            // Inside another correlated subquery the outer value may come
            // from further out; keep the per-row path.
            return Ok(None);
        }
        let hashed = self
            .subquery_memo
            .hashed_exists(self.db_ref(), query, |plan| {
                // A keys query that fails (a privilege, an error in a term)
                // leaves the subquery to the per-row path, which reports it as
                // the original would.
                match self.execute_query(&plan.keys_query) {
                    Ok(result) => HashedValues::build(&result),
                    Err(_) => None,
                }
            });
        let Some((plan, keys)) = hashed else {
            self.check_cancellation()?;
            return Ok(None);
        };
        let outer_type = self.row_expr_pg_type(&plan.outer, context);
        if !typed_equality_uses_plain_values(outer_type.as_deref(), Some(plan.inner_type.as_str()))
        {
            return Ok(None);
        }
        let Ok(value) = self.eval_slot_row_value(row, context, &plan.outer) else {
            self.check_cancellation()?;
            return Ok(None);
        };
        // `k = NULL` is never true: no inner row matches a NULL.
        if matches!(value, SqlValue::Null) {
            return Ok(Some(false));
        }
        Ok(keys
            .in_truth(&value, false)
            .map(|truth| truth == Some(true)))
    }

    /// The record-row twin of the slot path's hashed `IN (subquery)`: an
    /// uncorrelated one-column subquery runs once per statement and is probed
    /// through its hash table.
    fn hashed_row_in_truth(
        &self,
        row: &SqlRow,
        expr: &Expr,
        value: &SqlValue,
        query: &Query,
        negated: bool,
    ) -> Result<Option<Option<bool>>> {
        let Some(column_type) = hashed_in_subquery_column_type(self.db_ref(), query) else {
            return Ok(None);
        };
        let value_type =
            row_columns_expr_pg_type(self.db_ref(), expr, row.keys().map(String::as_str));
        if !typed_equality_uses_plain_values(value_type.as_deref(), Some(column_type.as_str())) {
            return Ok(None);
        }
        let result = match self.subquery_memo.lookup(query, &[]) {
            MemoLookup::Hit(result) => result,
            MemoLookup::Miss => {
                // Every column reference is the subquery's own table: it reads
                // no outer row, so one run answers every row.
                let result = Rc::new(self.execute_query(query)?);
                self.subquery_memo.store(query, &[], Some(result.clone()));
                result
            }
            MemoLookup::Inactive | MemoLookup::Correlated => return Ok(None),
        };
        if result.columns.len() != 1 {
            return Ok(None);
        }
        Ok(self
            .subquery_memo
            .hashed_values(self.db_ref(), query, &[], &result)
            .and_then(|hashed| hashed.in_truth(value, negated)))
    }

    /// The record-row twin of [`Self::hashed_exists_truth`].
    fn hashed_row_exists_truth(&self, row: &SqlRow, query: &Query) -> Result<Option<bool>> {
        if self.outer_row.is_some() {
            return Ok(None);
        }
        let hashed = self
            .subquery_memo
            .hashed_exists(self.db_ref(), query, |plan| {
                match self.execute_query(&plan.keys_query) {
                    Ok(result) => HashedValues::build(&result),
                    Err(_) => None,
                }
            });
        let Some((plan, keys)) = hashed else {
            self.check_cancellation()?;
            return Ok(None);
        };
        let outer_type =
            row_columns_expr_pg_type(self.db_ref(), &plan.outer, row.keys().map(String::as_str));
        if !typed_equality_uses_plain_values(outer_type.as_deref(), Some(plan.inner_type.as_str()))
        {
            return Ok(None);
        }
        let Ok(value) = self.eval_row_value(row, &plan.outer) else {
            self.check_cancellation()?;
            return Ok(None);
        };
        if matches!(value, SqlValue::Null) {
            return Ok(Some(false));
        }
        Ok(keys
            .in_truth(&value, false)
            .map(|truth| truth == Some(true)))
    }

    fn run_slot_subquery(
        &self,
        row: &SlotRow,
        context: &BoundRowContext,
        query: &Query,
        probe: Option<Rc<std::cell::Cell<bool>>>,
    ) -> Result<SqlResult> {
        self.run_query_with_outer_extension(context.row_lookup.columns(), row, probe, query)
    }

    /// Runs `query` as a correlated subquery whose outer row is this engine's
    /// outer row followed by `row` (named by `columns`), reusing the previous
    /// extension's copy of the outer row (see `take_outer_extension`).
    pub(crate) fn run_query_with_outer_extension(
        &self,
        columns: &[String],
        row: &[SqlValue],
        probe: Option<Rc<std::cell::Cell<bool>>>,
        query: &Query,
    ) -> Result<SqlResult> {
        self.run_query_with_outer_extension_and_cte(columns, row, probe, query, None)
    }

    /// As [`Self::run_query_with_outer_extension`], with one extra statement-local CTE visible
    /// to `query` (a hoisted LATERAL inner side).
    pub(crate) fn run_query_with_outer_extension_and_cte(
        &self,
        columns: &[String],
        row: &[SqlValue],
        probe: Option<Rc<std::cell::Cell<bool>>>,
        query: &Query,
        extra_cte: Option<CteResult>,
    ) -> Result<SqlResult> {
        let mut ctes = self.ctes.clone();
        if let Some(cte) = extra_cte {
            ctes.insert(cte_key(&cte.name), cte);
        }
        let (mut outer_row, novel) = self.take_outer_extension(columns, row);
        let base_probes = outer_row.probe_count();
        if let Some(probe) = probe {
            outer_row = outer_row.with_read_probe(probe);
        }
        // The child's outer row is set before `inherit_transaction`, which
        // otherwise deep-copies this engine's outer row into the child only
        // for it to be replaced.
        let mut engine = self
            .inherit_transaction(
                SqlEngine::with_ctes_and_context(
                    self.db_ref(),
                    self.settings,
                    ctes,
                    self.security_context.clone(),
                    self.session_gucs.clone(),
                )
                .with_outer_slot_row(outer_row),
            )
            .with_shared_routine_vars(self.routine_vars.clone())
            .with_cancellation(self.cancellation.clone());
        let result = engine.execute_query(query);
        if let (Some(novel), Some(mut used)) = (novel, engine.outer_row.take()) {
            used.truncate_probes(base_probes);
            *self.outer_extension_cache.borrow_mut() = Some(OuterExtensionCache {
                parent: self
                    .outer_row
                    .as_ref()
                    .map(|parent| parent as *const OuterSlotRow as usize),
                parent_len: self.outer_row.as_ref().map_or(0, OuterSlotRow::value_count),
                columns: columns.to_vec(),
                novel,
                row: used,
            });
        }
        result
    }

    /// The outer row for a correlated subquery: this engine's outer row
    /// followed by `row`. A wide outer row (the Hub's app manifests carry
    /// megabytes of JSON) used to be copied for every inner row of a
    /// correlated EXISTS; the previous extension is reused when built from
    /// the same parent and column layout, and only `row`'s slots are refilled.
    /// The second value is set when the result may be cached afterwards.
    fn take_outer_extension(
        &self,
        columns: &[String],
        row: &[SqlValue],
    ) -> (OuterSlotRow, Option<std::rc::Rc<[usize]>>) {
        let parent = self.outer_row.as_ref();
        let identity = parent.map(|parent| parent as *const OuterSlotRow as usize);
        let parent_len = parent.map_or(0, OuterSlotRow::value_count);
        if let Some(mut cached) = self.outer_extension_cache.borrow_mut().take() {
            if cached.parent == identity
                && cached.parent_len == parent_len
                && cached.columns.as_slice() == columns
            {
                cached
                    .row
                    .refill_extension(cached.parent_len, &cached.novel, row);
                return (cached.row, Some(cached.novel));
            }
        }
        if let Some(parent) = parent {
            let novel = merge_novel_right_ordinals(parent.columns(), columns);
            (parent.extend(columns, row), Some(novel))
        } else {
            // Top-level correlated predicates have no prior outer row. They
            // still share a column layout across input rows: reuse its lookup
            // and refill every value rather than rebuilding aliases per row.
            let novel: Rc<[usize]> = (0..columns.len()).collect::<Vec<_>>().into();
            (OuterSlotRow::from_slot(columns, row), Some(novel))
        }
    }

    pub(crate) fn execute_correlated_slot_subquery_values(
        &self,
        row: &SlotRow,
        context: &BoundRowContext,
        query: &Query,
    ) -> Result<Vec<SqlValue>> {
        let result = self.execute_correlated_slot_query(row, context, query)?;
        subquery_values(Rc::unwrap_or_clone(result))
    }

    pub(crate) fn eval_slot_row_tuple_in_subquery_truth(
        &self,
        row: &SlotRow,
        context: &BoundRowContext,
        expr: &Expr,
        subquery: &Query,
        negated: bool,
    ) -> Result<Option<Option<bool>>> {
        let mut eval = |expr: &Expr| self.eval_slot_row_value(row, context, expr);
        let Some(value) = eval_tuple_values(expr, &mut eval)? else {
            return Ok(None);
        };
        let result = self.execute_correlated_slot_query(row, context, subquery)?;
        if result.columns.len() != value.len() {
            return Err(row_value_length_error());
        }
        Ok(Some(eval_tuple_in_rows_truth(
            &value,
            result.rows.iter(),
            negated,
        )?))
    }

    /// The type of an operand of a predicate over `table`'s records and an
    /// outer row: a reference to an outer relation takes that relation's
    /// column type, never the inner table's same-named column.
    fn record_outer_operand_type(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        outer_row: &OuterSlotRow,
        expr: &Expr,
    ) -> Option<String> {
        if let Expr::CompoundIdentifier(parts) = unwrap_nested_expr(expr) {
            if parts.len() >= 2 {
                let names = parts.iter().map(ident_value).collect::<Vec<_>>();
                let inner = target_record_field_from_parts(table, alias, schema, &names).is_some();
                if !inner {
                    return row_columns_expr_pg_type(
                        self.db_ref(),
                        expr,
                        outer_row.columns().iter().map(String::as_str),
                    );
                }
            }
        }
        projected_expr_pg_type(expr, schema)
    }

    pub(crate) fn eval_record_outer_predicate(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        record: &Record,
        outer_row: &OuterSlotRow,
        expr: &Expr,
    ) -> Result<Option<bool>> {
        match expr {
            Expr::BinaryOp { left, op, right } => match op {
                BinaryOperator::And => {
                    let left = self.eval_record_outer_predicate(
                        table, alias, schema, record, outer_row, left,
                    )?;
                    if matches!(left, Some(false)) {
                        return Ok(Some(false));
                    }
                    let Some(left) = left else {
                        return Ok(None);
                    };
                    Ok(sql_and(
                        Some(left),
                        self.eval_record_outer_predicate(
                            table, alias, schema, record, outer_row, right,
                        )?,
                    ))
                }
                BinaryOperator::Or => {
                    let left = self.eval_record_outer_predicate(
                        table, alias, schema, record, outer_row, left,
                    )?;
                    if matches!(left, Some(true)) {
                        return Ok(Some(true));
                    }
                    let Some(left) = left else {
                        return Ok(None);
                    };
                    Ok(sql_or(
                        Some(left),
                        self.eval_record_outer_predicate(
                            table, alias, schema, record, outer_row, right,
                        )?,
                    ))
                }
                BinaryOperator::Eq
                | BinaryOperator::NotEq
                | BinaryOperator::Gt
                | BinaryOperator::GtEq
                | BinaryOperator::Lt
                | BinaryOperator::LtEq => {
                    let left_type =
                        self.record_outer_operand_type(table, alias, schema, outer_row, left);
                    let right_type =
                        self.record_outer_operand_type(table, alias, schema, outer_row, right);
                    let [left_type, right_type] = money_comparison_operand_types(
                        left,
                        right,
                        [left_type.as_deref(), right_type.as_deref()],
                    );
                    reject_comparison_for_db(
                        self.db_ref(),
                        left_type.as_deref(),
                        op,
                        right_type.as_deref(),
                    )?;
                    let collation = comparison_collation(left, right, None)?;
                    let Some(left) = self
                        .eval_record_outer_value(table, alias, schema, record, outer_row, left)?
                    else {
                        return Ok(None);
                    };
                    let Some(right) = self
                        .eval_record_outer_value(table, alias, schema, record, outer_row, right)?
                    else {
                        return Ok(None);
                    };
                    if let Some(truth) =
                        compare_values_with_collation(collation.as_deref(), &left, op, &right)
                    {
                        return Ok(truth);
                    }
                    if let Some(truth) = compare_values_by_pg_types(
                        left_type.as_deref(),
                        right_type.as_deref(),
                        &left,
                        op,
                        &right,
                    )? {
                        return Ok(truth);
                    }
                    if let Some(truth) = compare_temporal_values(
                        left_type.as_deref(),
                        right_type.as_deref(),
                        &left,
                        op,
                        &right,
                    )? {
                        return Ok(truth);
                    }
                    if left_type.as_deref() == Some("pg_lsn") && left_type == right_type {
                        return Ok(Some(comparison_from_ordering(
                            op,
                            pg_typed_compare("pg_lsn", &left, &right)?,
                        )));
                    }
                    compare_values_with_types(
                        left_type.as_deref(),
                        right_type.as_deref(),
                        &left,
                        op,
                        &right,
                    )
                }
                _ => {
                    let Some(value) = self
                        .eval_record_outer_value(table, alias, schema, record, outer_row, expr)?
                    else {
                        return Ok(None);
                    };
                    sql_value_truth(value)
                }
            },
            Expr::IsNull(expr) => self
                .eval_record_outer_value(table, alias, schema, record, outer_row, expr)
                .map(|value| value.map(|value| value_is_null_predicate(&value))),
            Expr::IsNotNull(expr) => self
                .eval_record_outer_value(table, alias, schema, record, outer_row, expr)
                .map(|value| value.map(|value| value_is_not_null_predicate(&value))),
            Expr::Nested(expr) | Expr::Collate { expr, .. } => {
                self.eval_record_outer_predicate(table, alias, schema, record, outer_row, expr)
            }
            Expr::UnaryOp { op, expr } if op.to_string().eq_ignore_ascii_case("NOT") => self
                .eval_record_outer_predicate(table, alias, schema, record, outer_row, expr)
                .map(sql_not),
            _ => {
                let Some(value) =
                    self.eval_record_outer_value(table, alias, schema, record, outer_row, expr)?
                else {
                    return Ok(None);
                };
                sql_value_truth(value)
            }
        }
    }

    pub(crate) fn eval_record_outer_value(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        record: &Record,
        outer_row: &OuterSlotRow,
        expr: &Expr,
    ) -> Result<Option<SqlValue>> {
        match expr {
            Expr::Identifier(ident) => {
                let parts = [ident_value(ident)];
                if let Some(value) =
                    self.record_outer_target_value(table, alias, schema, record, &parts)
                {
                    return Ok(Some(value));
                }
                if let Some(value) = outer_row.value_from_parts(&parts) {
                    return Ok(Some(value));
                }
                if let Some(value) = outer_row.scalar_value_for_relation_alias(&ident.value) {
                    return Ok(Some(value));
                }
                Ok(routine_var_from_ident(&self.routine_vars, ident).or(Some(SqlValue::Null)))
            }
            Expr::CompoundIdentifier(idents) => {
                let parts = idents.iter().map(ident_value).collect::<Vec<_>>();
                if let Some(value) =
                    self.record_outer_target_value(table, alias, schema, record, &parts)
                {
                    return Ok(Some(value));
                }
                if let Some(value) = outer_row.value_from_parts(&parts) {
                    return Ok(Some(value));
                }
                routine_var_from_parts(&self.routine_vars, &parts)
            }
            Expr::Value(value) => routine_var_from_value(&self.routine_vars, value)
                .map(Some)
                .map(Ok)
                .unwrap_or_else(|| literal_to_value(value).map(Some)),
            Expr::TypedString(value) => {
                typed_string_to_value_with_db(self.db_ref(), value).map(Some)
            }
            Expr::BinaryOp {
                op: BinaryOperator::And | BinaryOperator::Or,
                ..
            } => self
                .eval_record_outer_predicate(table, alias, schema, record, outer_row, expr)
                .map(|value| value.map(SqlValue::Bool).unwrap_or(SqlValue::Null))
                .map(Some),
            Expr::BinaryOp {
                left: left_expr,
                op,
                right: right_expr,
            } => {
                let Some(left) = self
                    .eval_record_outer_value(table, alias, schema, record, outer_row, left_expr)?
                else {
                    return Ok(None);
                };
                let Some(right) = self
                    .eval_record_outer_value(table, alias, schema, record, outer_row, right_expr)?
                else {
                    return Ok(None);
                };
                eval_binary_expr_value(left_expr, op, right_expr, left, right, schema).map(Some)
            }
            Expr::Cast {
                expr, data_type, ..
            } => {
                let Some(value) =
                    self.eval_record_outer_value(table, alias, schema, record, outer_row, expr)?
                else {
                    return Ok(None);
                };
                cast_expr_value_with_db(self.db_ref(), value, expr, data_type, schema).map(Some)
            }
            Expr::Nested(expr) | Expr::Collate { expr, .. } => {
                self.eval_record_outer_value(table, alias, schema, record, outer_row, expr)
            }
            Expr::UnaryOp { op, expr } if op.to_string() == "-" => {
                let Some(value) =
                    self.eval_record_outer_value(table, alias, schema, record, outer_row, expr)?
                else {
                    return Ok(None);
                };
                eval_unary_minus_expr_value(expr, value, schema).map(Some)
            }
            Expr::UnaryOp { op, expr } if op.to_string() == "+" => {
                let Some(value) =
                    self.eval_record_outer_value(table, alias, schema, record, outer_row, expr)?
                else {
                    return Ok(None);
                };
                eval_unary_plus_expr_value(expr, value, schema).map(Some)
            }
            Expr::UnaryOp { op, expr } if is_builtin_prefix_operator(op) => {
                let Some(value) =
                    self.eval_record_outer_value(table, alias, schema, record, outer_row, expr)?
                else {
                    return Ok(None);
                };
                eval_unary_bit_not_expr_value(op, expr, value, schema).map(Some)
            }
            _ => Ok(None),
        }
    }

    pub(crate) fn record_outer_target_value(
        &self,
        table: &str,
        alias: &str,
        schema: Option<&TableSchema>,
        record: &Record,
        parts: &[String],
    ) -> Option<SqlValue> {
        let schema = schema?;
        let (field, _) = target_record_field_from_parts(table, alias, Some(schema), parts)?;
        Some(record_column_value(record, schema, &field))
    }

    pub(crate) fn eval_row_truth(&self, row: &SqlRow, expr: &Expr) -> Result<Option<bool>> {
        if is_boolean_spine(expr) {
            return eval_boolean_spine(expr, |leaf| self.eval_row_truth(row, leaf));
        }
        match expr {
            Expr::BinaryOp { left, op, right } => match op {
                BinaryOperator::Eq
                | BinaryOperator::NotEq
                | BinaryOperator::Gt
                | BinaryOperator::GtEq
                | BinaryOperator::Lt
                | BinaryOperator::LtEq => {
                    let mut eval = |expr: &Expr| self.eval_row_value(row, expr);
                    if let Some(truth) = eval_tuple_comparison(left, op, right, &mut eval)? {
                        return Ok(truth);
                    }
                    let left_type = row_columns_expr_pg_type(
                        self.db_ref(),
                        left,
                        row.keys().map(String::as_str),
                    );
                    let right_type = row_columns_expr_pg_type(
                        self.db_ref(),
                        right,
                        row.keys().map(String::as_str),
                    );
                    let [left_type, right_type] = money_comparison_operand_types(
                        left,
                        right,
                        [left_type.as_deref(), right_type.as_deref()],
                    );
                    reject_comparison_for_db(
                        self.db_ref(),
                        left_type.as_deref(),
                        op,
                        right_type.as_deref(),
                    )?;
                    let collation = self.slot_comparison_collation(
                        left,
                        right,
                        row.keys(),
                        [left_type.as_deref(), right_type.as_deref()],
                    )?;
                    let left = enforce_integer_value_type(
                        self.eval_row_value(row, left)?,
                        left_type.as_deref(),
                    )?;
                    let right = enforce_integer_value_type(
                        self.eval_row_value(row, right)?,
                        right_type.as_deref(),
                    )?;
                    if let Some(truth) =
                        compare_values_with_collation(collation.as_deref(), &left, op, &right)
                    {
                        return Ok(truth);
                    }
                    if let Some(truth) = compare_values_by_pg_types(
                        left_type.as_deref(),
                        right_type.as_deref(),
                        &left,
                        op,
                        &right,
                    )? {
                        return Ok(truth);
                    }
                    if let Some(truth) = compare_temporal_values(
                        left_type.as_deref(),
                        right_type.as_deref(),
                        &left,
                        op,
                        &right,
                    )? {
                        return Ok(truth);
                    }
                    if matches!(left_type.as_deref(), Some("inet" | "cidr"))
                        && matches!(right_type.as_deref(), Some("inet" | "cidr"))
                    {
                        if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
                            return Ok(None);
                        }
                        return Ok(Some(comparison_from_ordering(
                            op,
                            pg_typed_compare("inet", &left, &right)?,
                        )));
                    }
                    if left_type == right_type
                        && matches!(left_type.as_deref(), Some("macaddr" | "macaddr8"))
                    {
                        if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
                            return Ok(None);
                        }
                        return Ok(Some(comparison_from_ordering(
                            op,
                            pg_typed_compare(left_type.as_deref().unwrap(), &left, &right)?,
                        )));
                    }
                    if left_type.as_deref() == Some("pg_lsn") && left_type == right_type {
                        if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
                            return Ok(None);
                        }
                        return Ok(Some(comparison_from_ordering(
                            op,
                            pg_typed_compare("pg_lsn", &left, &right)?,
                        )));
                    }
                    compare_values_with_types(
                        left_type.as_deref(),
                        right_type.as_deref(),
                        &left,
                        op,
                        &right,
                    )
                }
                BinaryOperator::PGLikeMatch
                | BinaryOperator::PGILikeMatch
                | BinaryOperator::PGNotLikeMatch
                | BinaryOperator::PGNotILikeMatch
                | BinaryOperator::PGRegexMatch
                | BinaryOperator::PGRegexIMatch
                | BinaryOperator::PGRegexNotMatch
                | BinaryOperator::PGRegexNotIMatch => {
                    let left = self.eval_row_value(row, left)?;
                    let right = self.eval_row_value(row, right)?;
                    eval_pg_pattern_operator(&left, op, &right)
                }
                BinaryOperator::AtArrow | BinaryOperator::ArrowAt => {
                    let left_type = row_columns_expr_pg_type(
                        self.db_ref(),
                        left,
                        row.keys().map(String::as_str),
                    );
                    let right_type = row_columns_expr_pg_type(
                        self.db_ref(),
                        right,
                        row.keys().map(String::as_str),
                    );
                    reject_unsupported_geometric_binary(
                        op,
                        left_type.as_deref(),
                        right_type.as_deref(),
                    )?;
                    let left = self.eval_row_value(row, left)?;
                    let right = self.eval_row_value(row, right)?;
                    if let Some(value) = eval_geometric_binary_value(
                        &left,
                        op,
                        &right,
                        left_type.as_deref(),
                        right_type.as_deref(),
                    )? {
                        return sql_value_truth(value);
                    }
                    if let Some(value) = eval_range_binary_value_with_db(
                        self.db_ref(),
                        left.clone(),
                        op,
                        right.clone(),
                        left_type.as_deref(),
                        right_type.as_deref(),
                    )? {
                        return sql_value_truth(value);
                    }
                    eval_containment_truth(left, op, right)
                }
                _ if {
                    let left_type = row_columns_expr_pg_type(
                        self.db_ref(),
                        left,
                        row.keys().map(String::as_str),
                    );
                    let right_type = row_columns_expr_pg_type(
                        self.db_ref(),
                        right,
                        row.keys().map(String::as_str),
                    );
                    geometric_binary_result_pg_type(op, left_type.as_deref(), right_type.as_deref())
                        .as_deref()
                        == Some("bool")
                } =>
                {
                    let left_type = row_columns_expr_pg_type(
                        self.db_ref(),
                        left,
                        row.keys().map(String::as_str),
                    );
                    let right_type = row_columns_expr_pg_type(
                        self.db_ref(),
                        right,
                        row.keys().map(String::as_str),
                    );
                    eval_geometric_binary_value(
                        &self.eval_row_value(row, left)?,
                        op,
                        &self.eval_row_value(row, right)?,
                        left_type.as_deref(),
                        right_type.as_deref(),
                    )?
                    .ok_or_else(|| {
                        SqlError::Unsupported(format!("unsupported WHERE operator {op}"))
                    })
                    .and_then(sql_value_truth)
                }
                _ if {
                    let left_type = row_columns_expr_pg_type(
                        self.db_ref(),
                        left,
                        row.keys().map(String::as_str),
                    );
                    let right_type = row_columns_expr_pg_type(
                        self.db_ref(),
                        right,
                        row.keys().map(String::as_str),
                    );
                    network_binary_result_pg_type(op, left_type.as_deref(), right_type.as_deref())
                        .as_deref()
                        == Some("bool")
                } =>
                {
                    let left_type = row_columns_expr_pg_type(
                        self.db_ref(),
                        left,
                        row.keys().map(String::as_str),
                    );
                    let right_type = row_columns_expr_pg_type(
                        self.db_ref(),
                        right,
                        row.keys().map(String::as_str),
                    );
                    eval_network_binary_value(
                        &self.eval_row_value(row, left)?,
                        op,
                        &self.eval_row_value(row, right)?,
                        left_type.as_deref(),
                        right_type.as_deref(),
                    )?
                    .ok_or_else(|| {
                        SqlError::Unsupported(format!("unsupported WHERE operator {op}"))
                    })
                    .and_then(sql_value_truth)
                }
                _ if is_range_set_operator(op) => {
                    let left_value = self.eval_row_value(row, left)?;
                    let right_value = self.eval_row_value(row, right)?;
                    let left_type = row_columns_expr_pg_type(
                        self.db_ref(),
                        left,
                        row.keys().map(String::as_str),
                    );
                    let right_type = row_columns_expr_pg_type(
                        self.db_ref(),
                        right,
                        row.keys().map(String::as_str),
                    );
                    if let Some(value) = eval_range_binary_value_with_db(
                        self.db_ref(),
                        left_value.clone(),
                        op,
                        right_value.clone(),
                        left_type.as_deref(),
                        right_type.as_deref(),
                    )? {
                        return sql_value_truth(value);
                    }
                    if let Some(value) = eval_array_binary_value(
                        &left_value,
                        op,
                        &right_value,
                        left_type.as_deref(),
                        right_type.as_deref(),
                    )? {
                        return sql_value_truth(value);
                    }
                    Err(SqlError::Unsupported(format!(
                        "unsupported WHERE operator {op}"
                    )))
                }
                BinaryOperator::AtAt | BinaryOperator::AtQuestion => {
                    let left_value = self.eval_row_value(row, left)?;
                    let right_value = self.eval_row_value(row, right)?;
                    let left_type = resolved_text_search_operand_type(
                        row_columns_expr_pg_type(
                            self.db_ref(),
                            left,
                            row.keys().map(String::as_str),
                        ),
                        left,
                        &left_value,
                    );
                    let right_type = resolved_text_search_operand_type(
                        row_columns_expr_pg_type(
                            self.db_ref(),
                            right,
                            row.keys().map(String::as_str),
                        ),
                        right,
                        &right_value,
                    );
                    eval_match_operator_value(
                        op,
                        left_value,
                        right_value,
                        left_type.as_deref(),
                        right_type.as_deref(),
                    )
                }
                BinaryOperator::Question
                | BinaryOperator::QuestionAnd
                | BinaryOperator::QuestionPipe => eval_json_existence_value(
                    self.eval_row_value(row, left)?,
                    op,
                    self.eval_row_value(row, right)?,
                )
                .and_then(sql_value_truth),
                _ => Err(SqlError::Unsupported(format!(
                    "unsupported WHERE operator {op}"
                ))),
            },
            Expr::InList {
                expr,
                list,
                negated,
            } => {
                let mut eval = |expr: &Expr| self.eval_row_value(row, expr);
                if let Some(truth) = eval_tuple_in_list_truth(expr, list, *negated, &mut eval)? {
                    return Ok(truth);
                }
                let value = self.eval_row_value(row, expr)?;
                let value_type =
                    row_columns_expr_pg_type(self.db_ref(), expr, row.keys().map(String::as_str));
                let mut matched = false;
                for candidate_expr in list {
                    let candidate = self.eval_row_value(row, candidate_expr)?;
                    let candidate_type = row_columns_expr_pg_type(
                        self.db_ref(),
                        candidate_expr,
                        row.keys().map(String::as_str),
                    );
                    if simple_case_values_equal(
                        &value,
                        &candidate,
                        value_type.as_deref(),
                        candidate_type.as_deref(),
                    )? {
                        matched = true;
                        break;
                    }
                }
                if matched {
                    Ok(Some(!*negated))
                } else if matches!(value, SqlValue::Null)
                    || list
                        .iter()
                        .map(|candidate| self.eval_row_value(row, candidate))
                        .collect::<Result<Vec<_>>>()?
                        .iter()
                        .any(|candidate| matches!(candidate, SqlValue::Null))
                {
                    Ok(None)
                } else {
                    Ok(Some(*negated))
                }
            }
            Expr::InSubquery {
                expr,
                subquery,
                negated,
            } => {
                if let Some(truth) =
                    self.eval_row_tuple_in_subquery_truth(row, expr, subquery, *negated)?
                {
                    return Ok(truth);
                }
                let value = self.eval_row_value(row, expr)?;
                if let Some(truth) =
                    self.hashed_row_in_truth(row, expr, &value, subquery, *negated)?
                {
                    return Ok(truth);
                }
                let result = self.execute_correlated_query(row, subquery)?;
                let candidate_type = result.column_types.first().cloned().flatten();
                let values = subquery_values(result)?;
                let value_type =
                    row_columns_expr_pg_type(self.db_ref(), expr, row.keys().map(String::as_str));
                reject_comparison_for_db(
                    self.db_ref(),
                    value_type.as_deref(),
                    &BinaryOperator::Eq,
                    candidate_type.as_deref(),
                )?;
                let plain = typed_equality_uses_plain_values(
                    value_type.as_deref(),
                    candidate_type.as_deref(),
                );
                if values.is_empty() {
                    // `x IN (empty)` is false and `x NOT IN (empty)` true,
                    // even for a NULL `x`.
                    return Ok(Some(*negated));
                }
                let mut matched = plain
                    && values
                        .iter()
                        .any(|candidate| values_equal(&value, candidate));
                if !plain {
                    for candidate in values.iter() {
                        if simple_case_values_equal(
                            &value,
                            candidate,
                            value_type.as_deref(),
                            candidate_type.as_deref(),
                        )? {
                            matched = true;
                            break;
                        }
                    }
                }
                if matched {
                    Ok(Some(!*negated))
                } else if matches!(value, SqlValue::Null)
                    || values
                        .iter()
                        .any(|candidate| matches!(candidate, SqlValue::Null))
                {
                    Ok(None)
                } else {
                    Ok(Some(*negated))
                }
            }
            Expr::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let mut eval = |expr: &Expr| self.eval_row_value(row, expr);
                if let Some(truth) = eval_tuple_between_truth(expr, low, high, *negated, &mut eval)?
                {
                    return Ok(truth);
                }
                eval_between_expr_truth(
                    [expr, low, high],
                    *negated,
                    None,
                    Some([expr.as_ref(), low.as_ref(), high.as_ref()].map(|operand| {
                        row_columns_expr_pg_type(
                            self.db_ref(),
                            operand,
                            row.keys().map(String::as_str),
                        )
                    })),
                    false,
                    |operand| self.eval_row_value(row, operand),
                )
            }
            Expr::AnyOp {
                left,
                compare_op,
                right,
                ..
            }
            | Expr::AllOp {
                left,
                compare_op,
                right,
            } => {
                let all = matches!(expr, Expr::AllOp { .. });
                let left = self.eval_row_value(row, left)?;
                if let Some(query) = quantified_subquery(right) {
                    let result = self.execute_correlated_query(row, query)?;
                    return eval_quantified_subquery_truth(&left, compare_op, &result, all);
                }
                eval_quantified_truth(left, compare_op, self.eval_row_value(row, right)?, all)
            }
            Expr::IsNull(expr) => Ok(Some(value_is_null_predicate(
                &self.eval_row_value(row, expr)?,
            ))),
            Expr::IsNotNull(expr) => Ok(Some(value_is_not_null_predicate(
                &self.eval_row_value(row, expr)?,
            ))),
            Expr::IsDistinctFrom(left, right) => {
                let mut eval = |expr: &Expr| self.eval_row_value(row, expr);
                if let Some(not_distinct) = eval_tuple_not_distinct(left, right, &mut eval)? {
                    return Ok(Some(!not_distinct));
                }
                Ok(Some(!values_not_distinct(
                    &self.eval_row_value(row, left)?,
                    &self.eval_row_value(row, right)?,
                )))
            }
            Expr::IsNotDistinctFrom(left, right) => {
                let mut eval = |expr: &Expr| self.eval_row_value(row, expr);
                if let Some(not_distinct) = eval_tuple_not_distinct(left, right, &mut eval)? {
                    return Ok(Some(not_distinct));
                }
                Ok(Some(values_not_distinct(
                    &self.eval_row_value(row, left)?,
                    &self.eval_row_value(row, right)?,
                )))
            }
            Expr::Like {
                negated,
                any,
                expr,
                pattern,
                escape_char,
            } => {
                if *any {
                    return Err(SqlError::Unsupported(
                        "LIKE ANY is not supported".to_string(),
                    ));
                }
                eval_like_values(
                    self.eval_row_value(row, expr)?,
                    self.eval_row_value(row, pattern)?,
                    *negated,
                    false,
                    escape_char.as_ref(),
                )
            }
            Expr::ILike {
                negated,
                any,
                expr,
                pattern,
                escape_char,
            } => {
                if *any {
                    return Err(SqlError::Unsupported(
                        "ILIKE ANY is not supported".to_string(),
                    ));
                }
                eval_like_values(
                    self.eval_row_value(row, expr)?,
                    self.eval_row_value(row, pattern)?,
                    *negated,
                    true,
                    escape_char.as_ref(),
                )
            }
            Expr::SimilarTo { .. } => Err(SqlError::Unsupported(
                "SIMILAR TO is not supported".to_string(),
            )),
            Expr::IsTrue(expr) => Ok(Some(matches!(self.eval_row_truth(row, expr)?, Some(true)))),
            Expr::IsNotTrue(expr) => {
                Ok(Some(!matches!(self.eval_row_truth(row, expr)?, Some(true))))
            }
            Expr::IsFalse(expr) => Ok(Some(matches!(self.eval_row_truth(row, expr)?, Some(false)))),
            Expr::IsNotFalse(expr) => Ok(Some(!matches!(
                self.eval_row_truth(row, expr)?,
                Some(false)
            ))),
            Expr::IsUnknown(expr) => Ok(Some(self.eval_row_truth(row, expr)?.is_none())),
            Expr::IsNotUnknown(expr) => Ok(Some(self.eval_row_truth(row, expr)?.is_some())),
            Expr::Exists { subquery, negated } => {
                if let Some(exists) = self.hashed_row_exists_truth(row, subquery)? {
                    return Ok(Some(exists != *negated));
                }
                let exists = !self
                    .execute_correlated_query(row, subquery)?
                    .rows
                    .is_empty();
                Ok(Some(if *negated { !exists } else { exists }))
            }
            Expr::Subquery(query) => {
                sql_value_truth(self.execute_correlated_scalar_subquery(row, query)?)
            }
            Expr::Identifier(_)
            | Expr::CompoundIdentifier(_)
            | Expr::Case { .. }
            | Expr::Cast { .. } => match self.eval_row_value(row, expr)? {
                SqlValue::Bool(value) => Ok(Some(value)),
                SqlValue::Null => Ok(None),
                other => Err(SqlError::Unsupported(format!(
                    "WHERE expression {expr} returned non-boolean {}",
                    other.to_cell()
                ))),
            },
            Expr::Function(function) => match self.eval_row_function_value(row, function)? {
                SqlValue::Bool(value) => Ok(Some(value)),
                SqlValue::Null => Ok(None),
                other => Err(SqlError::Unsupported(format!(
                    "WHERE function {} returned non-boolean {}",
                    function.name,
                    other.to_cell()
                ))),
            },
            Expr::Value(_) | Expr::TypedString(_) => {
                sql_value_truth(self.eval_row_value(row, expr)?)
            }
            Expr::UnaryOp { op, .. } if is_geometric_unary_operator(op) => {
                sql_value_truth(self.eval_row_value(row, expr)?)
            }
            other => Err(SqlError::Unsupported(format!(
                "unsupported WHERE expression {other}"
            ))),
        }
    }

    pub(crate) fn eval_row_value(&self, row: &SqlRow, expr: &Expr) -> Result<SqlValue> {
        match expr {
            Expr::Identifier(ident) => {
                if ident.value.eq_ignore_ascii_case("current_date") {
                    return Ok(SqlValue::String(unix_now_date_string()));
                }
                if ident.value.eq_ignore_ascii_case("current_schema") {
                    return Ok(crate::search_path::current_schema_value());
                }
                if ident.quote_style.is_none() {
                    if let Some(value) = self.session_identity_value(&ident.value) {
                        return Ok(value);
                    }
                }
                if let Some(value) =
                    row_value_from_parts_opt(row, std::slice::from_ref(&ident.value))
                {
                    return Ok(value);
                }
                if ident.quote_style.is_some() && ident.value.contains('.') {
                    if let Some(value) = crate::slot_types::quoted_dotted_column_slot(
                        row.keys().map(String::as_str),
                        &ident.value,
                    )
                    .and_then(|index| row.values().nth(index))
                    {
                        return Ok(value.clone());
                    }
                }
                let source = crate::slot_types::current_row_schema(&ident.value);
                if source.is_none() {
                    if let Some(value) = scalar_sql_row_value_for_relation_alias(row, &ident.value)
                    {
                        return Ok(value);
                    }
                }
                if let Some(value) = composite_sql_row_value_for_relation_alias(row, &ident.value) {
                    return Ok(hydrate_relation_composite(self.db_ref(), source, value));
                }
                if let Some(outer_row) = &self.outer_row {
                    if let Some(value) = outer_row.value_from_parts(&[ident_value(ident)]) {
                        return Ok(value);
                    }
                    if let Some(value) = outer_row.scalar_value_for_relation_alias(&ident.value) {
                        return Ok(value);
                    }
                }
                Ok(routine_var_from_ident(&self.routine_vars, ident).unwrap_or(SqlValue::Null))
            }
            Expr::QualifiedWildcard(relation, _) => row
                .get(&compound_row_value_key(&relation_default_alias(relation)))
                .cloned()
                .ok_or_else(|| {
                    SqlError::Unsupported(format!("unsupported value expression {expr}"))
                }),
            Expr::Value(value) => routine_var_from_value(&self.routine_vars, value)
                .map(Ok)
                .unwrap_or_else(|| literal_to_value(value)),
            Expr::TypedString(value) => typed_string_to_value_with_db(self.db_ref(), value),
            Expr::CompoundIdentifier(idents) => {
                let parts = idents.iter().map(ident_value).collect::<Vec<_>>();
                if let Some(value) = row_value_from_parts_opt(row, &parts) {
                    return Ok(value);
                }
                if let Some(outer_row) = &self.outer_row {
                    if let Some(value) = outer_row.value_from_parts(&parts) {
                        return Ok(value);
                    }
                }
                if let Some(value) = routine_var_from_parts(&self.routine_vars, &parts)? {
                    return Ok(value);
                }
                Ok(SqlValue::Null)
            }
            Expr::BinaryOp { left, op, right }
                if matches!(op, BinaryOperator::Arrow | BinaryOperator::LongArrow) =>
            {
                let base = self.eval_row_value(row, left)?;
                let path = self.eval_row_value(row, right)?;
                eval_json_operator_value(base, op, path)
            }
            Expr::BinaryOp {
                op: BinaryOperator::And | BinaryOperator::Or,
                ..
            } => Ok(self
                .eval_row_truth(row, expr)?
                .map(SqlValue::Bool)
                .unwrap_or(SqlValue::Null)),
            Expr::BinaryOp { left, op, right } => {
                let left_value = self.eval_row_value(row, left)?;
                let right_value = self.eval_row_value(row, right)?;
                let left_type = self.infer_sql_row_expr_type(row, left);
                let right_type = self.infer_sql_row_expr_type(row, right);
                if matches!(
                    op,
                    BinaryOperator::Eq
                        | BinaryOperator::NotEq
                        | BinaryOperator::Lt
                        | BinaryOperator::LtEq
                        | BinaryOperator::Gt
                        | BinaryOperator::GtEq
                ) {
                    reject_comparison_for_db(
                        self.db_ref(),
                        left_type.as_deref(),
                        op,
                        right_type.as_deref(),
                    )?;
                }
                if let Some(value) = eval_range_binary_value_with_db(
                    self.db_ref(),
                    left_value.clone(),
                    op,
                    right_value.clone(),
                    left_type.as_deref(),
                    right_type.as_deref(),
                )? {
                    Ok(value)
                } else {
                    // The row knows its column types; without them
                    // `timestamptz_column + interval` fell back to untyped
                    // whole-second arithmetic and lost sub-second precision and
                    // the time zone.
                    let mut types = binary_expr_types(left, op, right, None);
                    if left_type.is_some() {
                        types.left = left_type.clone();
                    }
                    if right_type.is_some() {
                        types.right = right_type.clone();
                    }
                    types.result = projected_binary_expr_pg_type_with_types(
                        left,
                        op,
                        right,
                        None,
                        types.left.clone(),
                        types.right.clone(),
                    );
                    eval_binary_expr_value_typed(
                        left,
                        op,
                        right,
                        left_value,
                        right_value,
                        None,
                        &types,
                    )
                }
            }
            Expr::JsonAccess { value, path } => {
                let base = self.eval_row_value(row, value)?;
                Ok(json_extract_path_value(
                    &base,
                    &json_access_path(path)?,
                    false,
                ))
            }
            Expr::Cast {
                expr, data_type, ..
            } => {
                if let Some(source) = regtype_text_cast_source(expr, data_type)? {
                    let value = self.eval_row_value(row, source)?;
                    return regtype_text_value(self.db_ref(), value);
                }
                if let Some(source) = regclass_text_cast_source(expr, data_type)? {
                    let value = self.eval_row_value(row, source)?;
                    return regclass_text_value(self.db_ref(), value);
                }
                let value = self.eval_row_value(row, expr)?;
                if pg_type_from_data_type(data_type).is_ok_and(|(pg_type, _)| {
                    matches!(pg_type.as_str(), "text" | "varchar" | "bpchar" | "name")
                }) {
                    let source_type = self
                        .infer_sql_row_expr_type(row, expr)
                        .or_else(|| projected_expr_pg_type_with_db(self.db_ref(), expr));
                    if source_type.as_deref() == Some("bpchar") {
                        return Ok(match value {
                            SqlValue::String(value) => {
                                SqlValue::String(value.trim_end_matches(' ').to_string())
                            }
                            value => value,
                        });
                    }
                    if source_type.as_deref().is_some_and(is_oid_alias_type) {
                        return oid_alias_text_value(
                            self.db_ref(),
                            source_type.as_deref().expect("alias source type checked"),
                            &value,
                        );
                    }
                    if let Some((element, delimiter)) =
                        array_text_output_with_db(self.db_ref(), source_type.as_deref())?
                    {
                        if matches!(value, SqlValue::Null) {
                            return Ok(SqlValue::Null);
                        }
                        return postgres_array_cast_text_value_of(&element, &value, delimiter)
                            .map(SqlValue::String);
                    }
                }
                self.cast_row_value(row, value, expr, data_type)
            }
            Expr::Position { expr, r#in } => eval_position_typed_value(
                self.eval_row_value(row, expr)?,
                self.eval_row_value(row, r#in)?,
                [
                    self.infer_sql_row_expr_type(row, expr).as_deref(),
                    self.infer_sql_row_expr_type(row, r#in).as_deref(),
                ],
            ),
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
                |expr| self.eval_row_value(row, expr),
                projected_expr_pg_type_with_db(self.db_ref(), expr).as_deref() == Some("bytea"),
                *shorthand
                    && matches!(
                        projected_expr_pg_type_with_db(self.db_ref(), expr).as_deref(),
                        Some("bit" | "varbit")
                    ),
            ),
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
                |expr| self.eval_row_value(row, expr),
                projected_expr_pg_type_with_db(self.db_ref(), expr).as_deref() == Some("bytea"),
            ),
            Expr::Extract { field, expr, .. } => {
                eval_extract_value(field, self.eval_row_value(row, expr)?)
            }
            Expr::Function(function) => self.eval_row_function_value(row, function),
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
                |expr| self.eval_row_value(row, expr),
            ),
            Expr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => self.eval_row_case(row, operand.as_deref(), conditions, else_result.as_deref()),
            Expr::Like { .. }
            | Expr::ILike { .. }
            | Expr::InList { .. }
            | Expr::Between { .. }
            | Expr::AnyOp { .. }
            | Expr::AllOp { .. }
            | Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::IsTrue(_)
            | Expr::IsNotTrue(_)
            | Expr::IsFalse(_)
            | Expr::IsNotFalse(_)
            | Expr::IsUnknown(_)
            | Expr::IsNotUnknown(_) => self
                .eval_row_truth(row, expr)
                .map(|value| value.map(SqlValue::Bool).unwrap_or(SqlValue::Null)),
            Expr::Array(array) => sql_array_value(
                array
                    .elem
                    .iter()
                    .map(|expr| self.eval_row_value(row, expr))
                    .collect::<Result<Vec<_>>>()?,
            ),
            Expr::Tuple(exprs) => Ok(anonymous_record_value(
                exprs
                    .iter()
                    .map(|expr| self.eval_row_value(row, expr))
                    .collect::<Result<Vec<_>>>()?,
                exprs
                    .iter()
                    .map(|expr| projected_expr_pg_type_with_db(self.db_ref(), expr))
                    .collect(),
            )),
            Expr::CompoundFieldAccess { root, access_chain } => {
                self.eval_row_access_chain(row, root, access_chain)
            }
            Expr::Interval(interval) => {
                interval_literal_value(interval, |expr| self.eval_row_value(row, expr))
            }
            Expr::AtTimeZone {
                timestamp,
                time_zone,
            } => eval_at_time_zone_value(
                self.eval_row_value(row, timestamp)?,
                self.eval_row_value(row, time_zone)?,
                crate::eval::at_time_zone_source_type(
                    timestamp,
                    projected_expr_pg_type_with_db(self.db_ref(), timestamp),
                )
                .as_deref(),
            ),
            Expr::InSubquery { .. } | Expr::Exists { .. } => self
                .eval_row_truth(row, expr)
                .map(|value| value.map(SqlValue::Bool).unwrap_or(SqlValue::Null)),
            Expr::Subquery(query) => self.execute_correlated_scalar_subquery(row, query),
            Expr::Nested(expr) => self.eval_row_value(row, expr),
            Expr::Collate { expr, collation } => {
                normalize_column_collation(collation)?;
                self.eval_row_value(row, expr)
            }
            Expr::UnaryOp { op, expr } if op.to_string().eq_ignore_ascii_case("NOT") => self
                .eval_row_truth(row, expr)
                .map(sql_not)
                .map(|value| value.map(SqlValue::Bool).unwrap_or(SqlValue::Null)),
            Expr::UnaryOp { op, expr } if op.to_string() == "-" => eval_unary_minus_typed_value(
                self.eval_row_value(row, expr)?,
                self.infer_sql_row_expr_type(row, expr).as_deref(),
            ),
            Expr::UnaryOp { op, expr } if op.to_string() == "+" => {
                eval_unary_plus_expr_value(expr, self.eval_row_value(row, expr)?, None)
            }
            Expr::UnaryOp { op, expr } if is_builtin_prefix_operator(op) => {
                self.eval_row_unary_operator(row, op, expr)
            }
            other => Err(SqlError::Unsupported(format!(
                "unsupported value expression {other}"
            ))),
        }
    }

    pub(crate) fn eval_row_case(
        &self,
        row: &SqlRow,
        operand: Option<&Expr>,
        conditions: &[sqlparser::ast::CaseWhen],
        else_result: Option<&Expr>,
    ) -> Result<SqlValue> {
        let operand_value = operand
            .map(|expr| self.eval_row_value(row, expr))
            .transpose()?;
        for condition in conditions {
            let matched = if let Some(operand_value) = &operand_value {
                simple_case_expr_values_equal(
                    self.db_ref(),
                    operand.expect("simple CASE operand"),
                    &condition.condition,
                    operand_value.clone(),
                    self.eval_row_value(row, &condition.condition)?,
                    operand.and_then(|expr| self.infer_sql_row_expr_type(row, expr)),
                    self.infer_sql_row_expr_type(row, &condition.condition),
                )?
            } else {
                self.eval_row_truth(row, &condition.condition)?
                    .unwrap_or(false)
            };
            if matched {
                return self.eval_row_value(row, &condition.result);
            }
        }
        else_result
            .map(|expr| self.eval_row_value(row, expr))
            .unwrap_or(Ok(SqlValue::Null))
    }

    pub(crate) fn eval_row_function_value(
        &self,
        row: &SqlRow,
        function: &Function,
    ) -> Result<SqlValue> {
        if is_current_catalog_keyword(function) {
            return Ok(SqlValue::String(current_database_from_gucs(
                &self.session_gucs,
            )));
        }
        let name = object_name(&function.name)?.to_ascii_lowercase();
        if let Some(parts) = qualified_session_keyword_column_parts(function, &name) {
            if let Some(value) = row_value_from_parts_opt(row, &parts) {
                return Ok(value);
            }
            if let Some(outer_row) = &self.outer_row {
                if let Some(value) = outer_row.value_from_parts(&parts) {
                    return Ok(value);
                }
            }
            return Ok(SqlValue::Null);
        }
        if let (Some(query), true) = (array_subquery(function), name == "array") {
            return Ok(array_value(
                self.execute_correlated_subquery_values(row, query)?,
            ));
        }
        if let Some(value) = eval_populate_record_call(self.db_ref(), function, |expr| {
            self.eval_row_value(row, expr)
        })? {
            return Ok(value);
        }
        if matches!(name.as_str(), "coalesce" | "pg_catalog.coalesce") {
            let arguments = function_arg_list(function);
            let types = arguments
                .iter()
                .map(|arg| self.infer_sql_row_expr_type(row, arg))
                .collect::<Vec<_>>();
            let common_type = select_common_pg_type(self.db_ref(), &types, "COALESCE")?;
            for arg in arguments.iter() {
                let value = self.eval_row_value(row, arg)?;
                if !matches!(value, SqlValue::Null) {
                    return coerce_common_json_value(value, Some(&common_type));
                }
            }
            return Ok(SqlValue::Null);
        }
        let arg_exprs = function_arg_list(function);
        if let Some((alias, binary)) = whole_row_json_function_alias(&name, &arg_exprs) {
            let pretty = if arg_exprs.len() == 2 {
                match self.eval_row_value(row, arg_exprs.get(1).unwrap())? {
                    SqlValue::Null => return Ok(SqlValue::Null),
                    SqlValue::Bool(pretty) => pretty,
                    _ => {
                        return Err(SqlError::Unsupported(
                            "row_to_json pretty argument must be boolean".to_string(),
                        ));
                    }
                }
            } else {
                false
            };
            if let Some(value) = whole_sql_row_json_value(alias, row, binary, pretty)? {
                return Ok(value);
            }
        }
        if matches!(
            name.as_str(),
            "pg_get_indexdef" | "pg_catalog.pg_get_indexdef"
        ) {
            if let Some(arg) = arg_exprs.first() {
                let indexrelid = self.eval_row_value(row, arg)?;
                if let Some(definition) = pg_indexdef_from_row(row, arg, &indexrelid) {
                    return Ok(SqlValue::String(definition));
                }
            }
        }
        let args = arg_exprs
            .iter()
            .map(|arg| self.eval_row_value(row, arg))
            .collect::<Result<Vec<_>>>()?;
        let arg_types = arg_exprs
            .iter()
            .map(|arg| self.infer_sql_row_expr_type(row, arg))
            .collect::<Vec<_>>();
        if is_row_constructor(function) {
            return Ok(anonymous_record_value(args, arg_types));
        }
        if matches!(name.as_str(), "pg_typeof" | "pg_catalog.pg_typeof") {
            return pg_typeof_result_with_db(
                self.db_ref(),
                arg_types.first().and_then(Option::as_ref),
                args.first(),
            );
        }
        if crate::routine_overloads::user_function_takes_builtin_call(
            self.db_ref(),
            &self.session_gucs,
            &name,
            &arg_types,
            &args,
        )? {
            if let Some(value) = self.eval_stored_sql_function_value(&name, &args, &arg_types)? {
                return Ok(value);
            }
        }
        if let Some(value) = eval_integer_float8_call(function, &name, &args, &arg_types)? {
            return Ok(value);
        }
        if self.sequence_values.is_some() && is_sequence_function_name(&name) {
            return SqlSession::for_row_routine_call(self).eval_sequence_values(&name, &args);
        }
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
            return Ok(value);
        }
        if let Some(value) = eval_pg_proc_row_function_value(self.db_ref(), row, &name, &args)? {
            return Ok(value);
        }
        if let Some(value) = self.eval_runtime_function_value(&name, &args)? {
            return Ok(value);
        }
        if let Some(value) = eval_session_function_value(&name, &args, &self.session_gucs)? {
            return Ok(value);
        }
        if let Some(value) =
            eval_privilege_function_value(self.db_ref(), self.tx, &name, &args, &self.session_gucs)?
        {
            return Ok(value);
        }
        if let Some(value) = eval_db_catalog_function_value_with_engine(
            self.db_ref(),
            &name,
            &args,
            self.tx.map(Transaction::visibility_watermark),
            Some(&self.session_gucs),
            Some(self),
        )? {
            return Ok(value);
        }
        if let Some(value) = eval_broker_function_value(
            self.db_ref(),
            &name,
            &args,
            BrokerCaller::Sql {
                context: self.security_context.as_ref(),
                superuser: session_role_is_superuser(self.db_ref(), &self.session_gucs),
            },
            self.tx,
        )? {
            return Ok(value);
        }
        if let Some(value) = eval_json_function_call_value(function, &args, &arg_types)? {
            return Ok(value);
        }
        if let Some(value) = crate::eval_xml_function_value(&name, &args, Some(&arg_types))? {
            return Ok(value);
        }
        if let Some(value) = eval_catalog_function_value(&name, &args) {
            return Ok(value);
        }
        if let Some(value) = eval_fts_function_value(&name, &args, Some(&arg_types))? {
            return Ok(value);
        }
        if let Some(value) = eval_compatibility_function_value_with_db(
            self.db_ref(),
            &name,
            &args,
            Some(&arg_types),
        )? {
            return Ok(value);
        }
        if let Some(value) = self.eval_routing_function_value_authorized(&name, &args)? {
            return Ok(value);
        }
        if let Some(value) = eval_spatial_function_value(&name, &args, &arg_types)? {
            return Ok(value);
        }
        if let Some(value) = self.eval_stored_sql_function_value(&name, &args, &arg_types)? {
            return Ok(value);
        }
        execute_builtin_function_with_engine(
            function,
            Some(self.db_ref()),
            self.security_context.as_ref(),
            self.tx,
            Some(&self.session_gucs),
            Some(self),
        )
        .and_then(|result| {
            first_result_value(result).ok_or_else(|| {
                SqlError::Unsupported(format!(
                    "function {} is not supported without FROM",
                    function.name
                ))
            })
        })
        // A missing function is 42883, as PostgreSQL reports it.
        .map_err(|error| match error {
            SqlError::Unsupported(_) => {
                undefined_function_error(self.db_ref(), function, &arg_types).unwrap_or(error)
            }
            other => other,
        })
    }

    pub(crate) fn eval_stored_sql_function_value(
        &self,
        name: &str,
        args: &[SqlValue],
        arg_types: &[Option<String>],
    ) -> Result<Option<SqlValue>> {
        if crate::user_aggregates::is_fold_call(args) {
            let role = current_user_from_gucs(&self.session_gucs);
            if !role_can_execute_routine(self.db_ref(), &role, name)? {
                return Err(SqlError::BicDb(BicDbError::Authorization(format!(
                    "permission denied for aggregate {}",
                    normalize_object_name(name)
                ))));
            }
            let plan = crate::user_aggregates::fold_plan(self.db_ref(), name, args)?;
            let mut call = |function: &str, values: &[SqlValue], types: &[Option<String>]| {
                self.eval_stored_sql_function_value(function, values, types)
            };
            return crate::user_aggregates::run_fold(&plan, args, &mut call).map(Some);
        }
        let Some(routine) =
            resolve_routine_for_call(self.db_ref(), RoutineKind::Function, name, arg_types, args)?
        else {
            return Ok(None);
        };
        if crate::user_aggregates::is_aggregate_routine(&routine.schema) {
            return Err(crate::user_aggregates::unbound_aggregate_call(name));
        }
        if !routine.schema.language.eq_ignore_ascii_case("sql") {
            // PL/pgSQL runs in the session's interpreter; the host applies the
            // EXECUTE privilege check and SECURITY DEFINER itself.
            return match self.routine_host {
                Some(host) => host.call_function(self, name, args, arg_types).map(Some),
                None => Ok(None),
            };
        }
        let role = current_user_from_gucs(&self.session_gucs);
        if !role_can_execute_routine(self.db_ref(), &role, name)? {
            return Err(SqlError::BicDb(BicDbError::Authorization(format!(
                "permission denied for function {}",
                normalize_object_name(name)
            ))));
        }
        if routine.schema.returns_set {
            return Err(SqlError::UnsupportedPlpgsqlFeature(format!(
                "set-returning stored routine {} is not implemented",
                routine.schema.name
            )));
        }
        let mut frame =
            RoutineFrame::new_with_symbols(&routine.ir.params, args, &routine.ir.symbol_names)?;
        frame.context_label = routine.ir.context_label.clone();
        frame.lines = routine.ir.lines.0.clone();
        let mut session_gucs = (*self.session_gucs).clone();
        if routine.schema.security_definer {
            // No recorded owner -> invoker semantics. Leaving the caller's
            // role in place can never grant more than the caller already has.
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
        let outputs = crate::routine_calls::routine_output_params(&routine.ir.params);
        if outputs.len() > 1 {
            return match result.and_then(|result| result.rows.into_iter().next()) {
                Some(row) => crate::routine_calls::output_record_value(&outputs, row).map(Some),
                None => Ok(Some(SqlValue::Null)),
            };
        }
        let value = result
            .and_then(|result| result.rows.into_iter().next())
            .and_then(|row| row.into_iter().next())
            .unwrap_or(SqlValue::Null);
        cast_routine_return_value(self.db_ref(), value, &routine.schema).map(Some)
    }

    /// `txid_current()`, `pg_current_xact_id()` and
    /// `pg_current_xact_id_if_assigned()` of the engine's transaction.
    #[inline(never)]
    fn eval_runtime_transaction_id(
        &self,
        bare_name: &str,
        args: &[SqlValue],
    ) -> Result<Option<SqlValue>> {
        if !args.is_empty() {
            return Err(SqlError::InvalidSql(format!(
                "{bare_name} expects no arguments, got {}",
                args.len()
            )));
        }
        if bare_name == "pg_current_xact_id_if_assigned" {
            return Ok(Some(self.tx.map_or(SqlValue::Null, |transaction| {
                crate::pg_float_text_functions::xact_id_if_assigned(transaction.id().0)
            })));
        }
        Ok(self.tx.map(|transaction| {
            crate::pg_float_text_functions::note_assigned_xact(transaction.id().0);
            SqlValue::Int(transaction.id().0 as i64)
        }))
    }

    pub(crate) fn eval_runtime_function_value(
        &self,
        name: &str,
        args: &[SqlValue],
    ) -> Result<Option<SqlValue>> {
        let bare_name = name.strip_prefix("pg_catalog.").unwrap_or(name);
        if matches!(
            bare_name,
            "txid_current" | "pg_current_xact_id" | "pg_current_xact_id_if_assigned"
        ) {
            return self.eval_runtime_transaction_id(bare_name, args);
        }
        if bare_name == "pg_terminate_backend" {
            return self.terminate_backend_value(args).map(Some);
        }
        let Some(runtime) = &self.runtime else {
            return Ok(None);
        };
        if bare_name == "pg_backend_pid" {
            if !args.is_empty() {
                return Err(SqlError::InvalidSql(format!(
                    "pg_backend_pid expects no arguments, got {}",
                    args.len()
                )));
            }
            return Ok(Some(SqlValue::Int(i64::from(runtime.backend_pid()))));
        }
        let outcome = runtime.execute_advisory_lock(bare_name, args, &self.cancellation)?;
        if let Some(notice) = outcome.as_ref().and_then(|outcome| {
            crate::runtime::postgres_advisory_unlock_warning(
                bare_name,
                outcome,
                self.session_gucs
                    .get("client_min_messages")
                    .map(String::as_str),
            )
        }) {
            let postgres = match self.session_gucs.get("bicdb.sql_profile") {
                Some(profile) => !crate::oracle::is_oracle_profile(profile),
                None => matches!(crate::oracle::is_oracle_database(self.db_ref()), Ok(false)),
            };
            if postgres {
                let _ = crate::statement_context::note_notice(notice);
            }
        }
        Ok(outcome)
    }

    fn terminate_backend_value(&self, args: &[SqlValue]) -> Result<SqlValue> {
        let [pid, timeout @ ..] = args else {
            return Err(SqlError::undefined_function(
                "function pg_terminate_backend() does not exist",
            ));
        };
        if timeout.len() > 1 {
            return Err(SqlError::undefined_function(
                "pg_terminate_backend expects a PID and an optional timeout",
            ));
        }
        if args.iter().any(|arg| matches!(arg, SqlValue::Null)) {
            return Ok(SqlValue::Null);
        }
        let SqlValue::Int(pid) = pid else {
            return Err(SqlError::undefined_function(
                "pg_terminate_backend expects an integer PID",
            ));
        };
        let pid = i32::try_from(*pid)
            .map_err(|_| SqlError::data_exception_public("22003", "integer out of range", None))?;
        if let Some(timeout) = timeout.first() {
            match timeout {
                SqlValue::Int(0) => {}
                SqlValue::Int(timeout) if *timeout < 0 => {
                    return Err(SqlError::data_exception_public(
                        "22003",
                        "\"timeout\" must not be negative",
                        None,
                    ));
                }
                SqlValue::Int(_) => {
                    return Err(SqlError::Unsupported(
                        "pg_terminate_backend supports immediate termination only".into(),
                    ));
                }
                _ => {
                    return Err(SqlError::undefined_function(
                        "pg_terminate_backend expects an integer timeout",
                    ))
                }
            }
        }
        let Some(runtime) = &self.runtime else {
            return Err(SqlError::Unsupported(
                "pg_terminate_backend requires a live server session".into(),
            ));
        };
        let db = self.db_ref();
        let caller = current_user_from_gucs(&self.session_gucs);
        let superuser = pg_role_is_superuser(db, &caller)?;
        let terminated = runtime.terminate_backend(pid, &mut |target, cross_database| {
            if cross_database && caller != BOOTSTRAP_ROLE_NAME {
                return Err(SqlError::coded(
                    "42501",
                    "permission denied to terminate process",
                    Some("Cross-database termination requires the bootstrap SQL role.".into()),
                    None,
                ));
            }
            if superuser {
                return Ok(());
            }
            let detail = if pg_role_is_superuser(db, target)?
                || (!is_predefined_role(target) && load_role_schema(db, target)?.is_none())
            {
                "Only roles with the SUPERUSER attribute may terminate processes of roles with the SUPERUSER attribute."
            } else {
                let roles = role_privilege_closure(db, &caller)?;
                if roles.contains(&normalize_role_name(target)) || roles.contains("pg_signal_backend") {
                    return Ok(());
                }
                "Only roles with privileges of the role whose process is being terminated or with privileges of the \"pg_signal_backend\" role may terminate this process."
            };
            Err(SqlError::coded(
                "42501",
                "permission denied to terminate process",
                Some(detail.into()),
                None,
            ))
        })?;
        if !terminated {
            crate::statement_context::report_notice(
                Some("WARNING"),
                "01000",
                format!("PID {pid} is not a PostgreSQL backend process"),
            );
        }
        Ok(SqlValue::Bool(terminated))
    }

    pub(crate) fn infer_sql_row_expr_type(&self, row: &SqlRow, expr: &Expr) -> Option<String> {
        self.row_user_function_type(expr, row.keys().map(String::as_str))
            .or_else(|| {
                row_columns_expr_pg_type(self.db_ref(), expr, row.keys().map(String::as_str))
            })
            .or_else(|| {
                self.routine_slots.as_ref()?;
                let columns = row.keys().cloned().collect::<Vec<_>>();
                let (scope, _) = self.bound_row_context(&columns);
                scope.known_expr_type(expr)
            })
    }

    pub(crate) fn infer_slot_row_expr_type(
        &self,
        columns: &[String],
        expr: &Expr,
    ) -> Option<String> {
        self.row_user_function_type(expr, columns.iter().map(String::as_str))
            .or_else(|| {
                row_columns_expr_pg_type(self.db_ref(), expr, columns.iter().map(String::as_str))
            })
            .or_else(|| {
                self.routine_slots.as_ref()?;
                // The binder preserves column precedence and ambiguity. A
                // same-named argument must not capture a local row column.
                let (scope, _) = self.bound_row_context(columns);
                scope.known_expr_type(expr)
            })
    }

    fn row_user_function_type<'c>(
        &self,
        expr: &Expr,
        columns: impl Iterator<Item = &'c str> + Clone,
    ) -> Option<String> {
        let Expr::Function(function) = unwrap_nested_expr(expr) else {
            return None;
        };
        if let Some(data_type) =
            crate::user_aggregates::folded_result_type(self.db_ref(), function, &mut |arg| {
                row_columns_expr_pg_type(self.db_ref(), arg, columns.clone())
            })
        {
            return Some(data_type);
        }
        let name = object_name(&function.name).ok()?.to_ascii_lowercase();
        if !crate::routine_overloads::user_function_names(self.db_ref())
            .ok()?
            .contains(&name)
        {
            return None;
        }
        let types = function_arg_list(function)
            .iter()
            .map(|arg| {
                let inferred = self
                    .row_user_function_type(arg, columns.clone())
                    .or_else(|| row_columns_expr_pg_type(self.db_ref(), arg, columns.clone()));
                crate::routine_overloads::routine_argument_type_hint(arg, inferred)
            })
            .collect::<Vec<_>>();
        crate::routine_overloads::user_function_result_type(
            self.db_ref(),
            &self.session_gucs,
            &name,
            &types,
        )
    }

    pub(crate) fn execute_scalar_subquery(&self, query: &Query) -> Result<SqlValue> {
        sql_profile_scalar_subquery();
        let started = Instant::now();
        let result = self.execute_query(query);
        sql_profile_scalar_subquery_elapsed(started);
        let result = result?;
        scalar_subquery_value(self.db_ref(), result)
    }

    pub(crate) fn execute_correlated_scalar_subquery(
        &self,
        row: &SqlRow,
        query: &Query,
    ) -> Result<SqlValue> {
        sql_profile_scalar_subquery();
        let started = Instant::now();
        let result = self.execute_correlated_query(row, query);
        sql_profile_scalar_subquery_elapsed(started);
        let result = result?;
        scalar_subquery_value(self.db_ref(), result)
    }

    pub(crate) fn execute_correlated_query(
        &self,
        row: &SqlRow,
        query: &Query,
    ) -> Result<SqlResult> {
        // Same layout as `OuterSlotRow::from_sql_row`: columns sorted by name.
        let mut columns = row.keys().cloned().collect::<Vec<_>>();
        columns.sort();
        let values = columns
            .iter()
            .map(|column| row.get(column).cloned().unwrap_or(SqlValue::Null))
            .collect::<Vec<_>>();
        self.run_query_with_outer_extension(&columns, &values, None, query)
    }

    pub(crate) fn execute_correlated_subquery_values(
        &self,
        row: &SqlRow,
        query: &Query,
    ) -> Result<Vec<SqlValue>> {
        let result = self.execute_correlated_query(row, query)?;
        subquery_values(result)
    }

    pub(crate) fn eval_row_tuple_in_subquery_truth(
        &self,
        row: &SqlRow,
        expr: &Expr,
        subquery: &Query,
        negated: bool,
    ) -> Result<Option<Option<bool>>> {
        let mut eval = |expr: &Expr| self.eval_row_value(row, expr);
        let Some(value) = eval_tuple_values(expr, &mut eval)? else {
            return Ok(None);
        };
        let result = self.execute_correlated_query(row, subquery)?;
        if result.columns.len() != value.len() {
            return Err(row_value_length_error());
        }
        Ok(Some(eval_tuple_in_rows_truth(
            &value,
            result.rows,
            negated,
        )?))
    }
}

/// `ARRAY(SELECT ...)` parses as a function named ARRAY whose argument is a query.
fn array_subquery(function: &Function) -> Option<&Query> {
    match &function.args {
        FunctionArguments::Subquery(query) => Some(query),
        _ => None,
    }
}

/// The subquery of `x op ANY (SELECT ...)` / `ALL (SELECT ...)`.
fn quantified_subquery(right: &Expr) -> Option<&Query> {
    match right {
        Expr::Subquery(query) => Some(query),
        Expr::Nested(inner) => quantified_subquery(inner),
        _ => None,
    }
}

fn eval_quantified_subquery_truth(
    left: &SqlValue,
    op: &BinaryOperator,
    result: &SqlResult,
    all: bool,
) -> Result<Option<bool>> {
    if result.columns.len() != 1 {
        return Err(SqlError::InvalidSql(
            "subquery has too many columns".to_string(),
        ));
    }
    eval_quantified_values_truth(
        left,
        op,
        result
            .rows
            .iter()
            .map(|row| row.first().unwrap_or(&SqlValue::Null)),
        all,
    )
}

/// Per-engine memo of uncorrelated row-expression subquery results. Entries
/// live only while a query or DML predicate scope on the engine is running,
/// so a result never outlives the statement that computed it. Entries are keyed by
/// the subquery's address and the outer row's column layout (which decides how
/// names resolve); a cached result is also checked against a copy of the
/// subquery, so a reused address can never return another query's result.
#[derive(Debug, Default)]
pub(crate) struct SubqueryMemo {
    depth: std::cell::Cell<usize>,
    entries: RefCell<Vec<SubqueryMemoEntry>>,
    /// Correlated `EXISTS` subqueries answered as a hash semi-join: the
    /// inner keys of one statement, built on first use (`None` inside when
    /// building declined).
    exists: RefCell<Vec<HashedExistsEntry>>,
}

#[derive(Debug)]
struct HashedExistsEntry {
    address: usize,
    query: Box<Query>,
    /// `None`: not eligible (remembered so the analysis runs once).
    plan: Option<Rc<HashedExists>>,
    keys: Option<Option<Rc<HashedValues>>>,
}

/// `EXISTS (SELECT <constants> FROM t WHERE t.k = outer AND <terms on t>)`
/// as a hash semi-join: the keys `t.k` of the rows that pass the terms on
/// `t` are read once per statement into a hash table, and each outer row
/// probes it with its value of `outer`. The same analysis drives execution
/// and EXPLAIN.
#[derive(Debug, Clone)]
pub(crate) struct HashedExists {
    /// The outer expression of the correlation equality.
    pub(crate) outer: Expr,
    /// The inner key column and its declared type.
    pub(crate) inner_column: String,
    pub(crate) inner_type: String,
    /// `SELECT k FROM t [WHERE <terms on t>]`.
    pub(crate) keys_query: Query,
}

#[derive(Debug)]
struct SubqueryMemoEntry {
    address: usize,
    columns: Vec<String>,
    /// `None`: correlated or not memoizable; run the subquery for every row.
    cached: Option<(Box<Query>, Rc<SqlResult>)>,
    /// The cached result's first column as a hash set, for `x IN (..)`
    /// membership: built on first use; `Some(None)` when its values cannot
    /// be hashed exactly (membership then scans the values).
    hashed: Option<Option<Rc<HashedValues>>>,
}

/// One uncorrelated `IN (subquery)` result as a hash table: a hashed
/// SubPlan. Only values whose equality is exactly structural are hashed
/// (all integers, all text, or all booleans), so a lookup decides exactly
/// what scanning the values with `values_equal` decides.
#[derive(Debug)]
pub(crate) struct HashedValues {
    keys: std::collections::HashSet<HashedKey>,
    has_null: bool,
    rows: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum HashedKey {
    Int(i64),
    Text(String),
    Bool(bool),
}

impl HashedKey {
    fn of(value: &SqlValue) -> Option<Self> {
        match value {
            SqlValue::Int(value) => Some(Self::Int(*value)),
            SqlValue::String(value) => Some(Self::Text(value.clone())),
            SqlValue::Bool(value) => Some(Self::Bool(*value)),
            _ => None,
        }
    }

    fn same_family(&self, other: &Self) -> bool {
        std::mem::discriminant(self) == std::mem::discriminant(other)
    }
}

impl HashedValues {
    /// The hash table of a one-column result, or `None` when a value is
    /// not exactly hashable or the values mix families.
    fn build(result: &SqlResult) -> Option<Self> {
        const MAX_HASHED_ROWS: usize = 4_000_000;
        if result.columns.len() != 1 || result.rows.len() > MAX_HASHED_ROWS {
            return None;
        }
        let mut keys = std::collections::HashSet::with_capacity(result.rows.len());
        let mut family: Option<HashedKey> = None;
        let mut has_null = false;
        for row in &result.rows {
            let value = row.first().unwrap_or(&SqlValue::Null);
            if matches!(value, SqlValue::Null) {
                has_null = true;
                continue;
            }
            let key = HashedKey::of(value)?;
            if family
                .as_ref()
                .is_some_and(|family| !family.same_family(&key))
            {
                return None;
            }
            if family.is_none() {
                family = Some(key.clone());
            }
            keys.insert(key);
        }
        Some(Self {
            keys,
            has_null,
            rows: result.rows.len(),
        })
    }

    /// `value [NOT] IN (values)` under SQL's three-valued logic, or `None`
    /// when `value` is not of the hashed family (the caller scans).
    pub(crate) fn in_truth(&self, value: &SqlValue, negated: bool) -> Option<Option<bool>> {
        if self.rows == 0 {
            return Some(Some(negated));
        }
        if matches!(value, SqlValue::Null) {
            return Some(None);
        }
        let key = HashedKey::of(value)?;
        if self
            .keys
            .iter()
            .next()
            .is_some_and(|family| !family.same_family(&key))
        {
            return None;
        }
        if self.keys.contains(&key) {
            Some(Some(!negated))
        } else if self.has_null {
            Some(None)
        } else {
            Some(Some(negated))
        }
    }
}

enum MemoLookup {
    Inactive,
    Miss,
    Correlated,
    Hit(Rc<SqlResult>),
}

/// Bounds the memo; past it, further subqueries simply run per row.
const SUBQUERY_MEMO_MAX_ENTRIES: usize = 64;

pub(crate) struct SubqueryMemoScope<'a>(&'a SubqueryMemo);

impl Drop for SubqueryMemoScope<'_> {
    fn drop(&mut self) {
        self.0.leave();
    }
}

impl SubqueryMemo {
    pub(crate) fn scope(&self) -> SubqueryMemoScope<'_> {
        self.enter();
        SubqueryMemoScope(self)
    }

    pub(crate) fn enter(&self) {
        self.depth.set(self.depth.get() + 1);
    }

    pub(crate) fn leave(&self) {
        let depth = self.depth.get().saturating_sub(1);
        self.depth.set(depth);
        if depth == 0 {
            self.entries.borrow_mut().clear();
            self.exists.borrow_mut().clear();
        }
    }

    fn lookup(&self, query: &Query, columns: &[String]) -> MemoLookup {
        if self.depth.get() == 0 {
            return MemoLookup::Inactive;
        }
        let address = query as *const Query as usize;
        let mut entries = self.entries.borrow_mut();
        let Some(index) = entries
            .iter()
            .position(|entry| entry.address == address && entry.columns == columns)
        else {
            return if entries.len() >= SUBQUERY_MEMO_MAX_ENTRIES {
                MemoLookup::Correlated
            } else {
                MemoLookup::Miss
            };
        };
        match &entries[index].cached {
            None => MemoLookup::Correlated,
            Some((cached, result)) if cached.as_ref() == query => MemoLookup::Hit(result.clone()),
            Some(_) => {
                entries.swap_remove(index);
                MemoLookup::Miss
            }
        }
    }

    fn store(&self, query: &Query, columns: &[String], result: Option<Rc<SqlResult>>) {
        if self.depth.get() == 0 {
            return;
        }
        let mut entries = self.entries.borrow_mut();
        if entries.len() >= SUBQUERY_MEMO_MAX_ENTRIES {
            return;
        }
        entries.push(SubqueryMemoEntry {
            address: query as *const Query as usize,
            columns: columns.to_vec(),
            cached: result.map(|result| (Box::new(query.clone()), result)),
            hashed: None,
        });
    }

    /// The hash semi-join plan of a correlated `EXISTS` subquery and its
    /// key table, built once per statement with `build` (which runs the
    /// keys query). `None` when the subquery is not eligible, the memo is
    /// inactive, or building declined.
    pub(crate) fn hashed_exists(
        &self,
        db: &BicDb,
        query: &Query,
        build: impl FnOnce(&HashedExists) -> Option<HashedValues>,
    ) -> Option<(Rc<HashedExists>, Rc<HashedValues>)> {
        if self.depth.get() == 0 {
            return None;
        }
        let address = query as *const Query as usize;
        let position = {
            let entries = self.exists.borrow();
            entries
                .iter()
                .position(|entry| entry.address == address && entry.query.as_ref() == query)
        };
        let position = match position {
            Some(position) => position,
            None => {
                let plan = hashed_exists_plan(db, query).map(Rc::new);
                let mut entries = self.exists.borrow_mut();
                if entries.len() >= SUBQUERY_MEMO_MAX_ENTRIES {
                    return None;
                }
                entries.push(HashedExistsEntry {
                    address,
                    query: Box::new(query.clone()),
                    plan,
                    keys: None,
                });
                entries.len() - 1
            }
        };
        let (plan, built) = {
            let entries = self.exists.borrow();
            let entry = &entries[position];
            (entry.plan.clone()?, entry.keys.clone())
        };
        let keys = match built {
            Some(keys) => keys,
            None => {
                // The keys query runs outside the borrow: it executes SQL.
                let keys = build(&plan).map(Rc::new);
                if keys.is_some() {
                    crate::plan_diagnostics::record_node_method(
                        "subplan",
                        || "subquery".to_string(),
                        "HashedExists",
                    );
                }
                if let Some(entry) = self.exists.borrow_mut().get_mut(position) {
                    entry.keys = Some(keys.clone());
                }
                keys
            }
        };
        Some((plan, keys?))
    }

    /// The hash table of `result` when it is this statement's memoized
    /// (uncorrelated) result of `query`; built once, on first use.
    pub(crate) fn hashed_values(
        &self,
        db: &BicDb,
        query: &Query,
        columns: &[String],
        result: &Rc<SqlResult>,
    ) -> Option<Rc<HashedValues>> {
        if self.depth.get() == 0 {
            return None;
        }
        let address = query as *const Query as usize;
        let mut entries = self.entries.borrow_mut();
        let entry = entries.iter_mut().find(|entry| {
            entry.address == address
                && entry.columns == columns
                && entry
                    .cached
                    .as_ref()
                    .is_some_and(|(cached, cached_result)| {
                        Rc::ptr_eq(cached_result, result) && cached.as_ref() == query
                    })
        })?;
        entry
            .hashed
            .get_or_insert_with(|| {
                let hashed = hashed_in_subquery_column_type(db, query)
                    .and_then(|_| HashedValues::build(result))
                    .map(Rc::new);
                if hashed.is_some() {
                    crate::plan_diagnostics::record_node_method(
                        "subplan",
                        || "subquery".to_string(),
                        "HashedSubPlan",
                    );
                }
                hashed
            })
            .clone()
    }
}

/// Builtins whose result can differ between calls in one statement, or that
/// act on session state; a subquery calling one runs for every row.
fn function_is_volatile(name: &str) -> bool {
    let bare = name.rsplit('.').next().unwrap_or(name).to_ascii_lowercase();
    matches!(
        bare.as_str(),
        "random"
            | "random_normal"
            | "setseed"
            | "nextval"
            | "setval"
            | "currval"
            | "lastval"
            | "query_to_xml"
            | "query_to_xml_and_xmlschema"
            | "query_to_xmlschema"
            | "cursor_to_xml"
            | "cursor_to_xmlschema"
            | "clock_timestamp"
            | "bicdb_oracle_current_sqlcode"
            | "bicdb_oracle_current_sqlerrm"
            | "timeofday"
            | "gen_random_uuid"
            | "gen_random_bytes"
            | "gen_salt"
            | "uuid_generate_v1"
            | "uuid_generate_v1mc"
            | "uuid_generate_v4"
            | "uuidv4"
            | "uuidv7"
            | "set_config"
            | "pg_notify"
            | "pg_export_snapshot"
            | "pg_terminate_backend"
            | "txid_current"
            | "pg_current_xact_id"
    ) || bare.starts_with("pg_sleep")
        || bare.starts_with("pg_advisory")
        || bare.starts_with("pg_try_advisory")
        || bare.starts_with("dblink")
}

/// Whether a subquery's result may be kept once it is shown not to read the
/// outer row: it takes no row locks and calls no volatile builtin and no
/// user-defined function (which may be volatile or write).
/// The type of the one column an `IN (subquery)` returns, when that
/// subquery is answered through a hash table (a hashed SubPlan): a
/// memoizable `SELECT col FROM table [WHERE ...]` over one base table whose
/// every column reference is that table's own (so it is uncorrelated and
/// runs once per statement), returning an integer, text, boolean or uuid
/// column. The same decision drives execution and EXPLAIN.
pub(crate) fn hashed_in_subquery_column_type(db: &BicDb, query: &Query) -> Option<String> {
    use sqlparser::ast::{Visit, Visitor};
    use std::ops::ControlFlow;
    if query.with.is_some()
        || query.limit_clause.is_some()
        || query.fetch.is_some()
        || query.order_by.is_some()
        || !query.locks.is_empty()
    {
        return None;
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    let [from] = select.from.as_slice() else {
        return None;
    };
    if !from.joins.is_empty()
        || select.having.is_some()
        || select.qualify.is_some()
        || select.distinct.is_some()
        || !select.named_window.is_empty()
        || !matches!(&select.group_by, GroupByExpr::Expressions(keys, modifiers) if keys.is_empty() && modifiers.is_empty())
    {
        return None;
    }
    let TableFactor::Table {
        name,
        alias,
        args: None,
        ..
    } = &from.relation
    else {
        return None;
    };
    let relation = relation_name(name).ok()?;
    if is_virtual_table(&relation) || load_view(db, &relation).ok()?.is_some() {
        return None;
    }
    let schema =
        load_schema(db, &resolve_session_relation_name_if_exists(db, &relation)).ok()??;
    let qualifier = alias
        .as_ref()
        .map(|alias| ident_value(&alias.name))
        .unwrap_or_else(|| relation_default_alias(name));
    let [SelectItem::UnnamedExpr(item) | SelectItem::ExprWithAlias { expr: item, .. }] =
        select.projection.as_slice()
    else {
        return None;
    };
    let column_of = |expr: &Expr| -> Option<String> {
        match expr {
            Expr::Identifier(ident) => Some(ident_value(ident)),
            Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
                (ident_value(&parts[0]) == qualifier).then(|| ident_value(&parts[1]))
            }
            _ => None,
        }
    };
    let column = column_of(item)?;
    let pg_type = schema
        .columns
        .iter()
        .find(|candidate| candidate.name == column && !candidate.hidden)
        .filter(|candidate| candidate.user_type.is_none() && candidate.array_ndims == 0)
        .map(|candidate| candidate.pg_type.to_ascii_lowercase())?;
    if !matches!(
        pg_type.as_str(),
        "int2"
            | "int4"
            | "int8"
            | "smallint"
            | "integer"
            | "int"
            | "bigint"
            | "text"
            | "varchar"
            | "bool"
            | "boolean"
            | "uuid"
    ) {
        return None;
    }
    // Every column reference must be this table's own: then the subquery
    // reads no outer row. Nested subqueries are left to the per-row path.
    struct Local<'a> {
        qualifier: &'a str,
        columns: Vec<&'a str>,
    }
    impl Visitor for Local<'_> {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            match expr {
                Expr::Identifier(ident) if !self.columns.contains(&ident_value(ident).as_str()) => {
                    ControlFlow::Break(())
                }
                Expr::CompoundIdentifier(parts)
                    if parts.len() != 2
                        || ident_value(&parts[0]) != self.qualifier
                        || !self.columns.contains(&ident_value(&parts[1]).as_str()) =>
                {
                    ControlFlow::Break(())
                }
                Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => {
                    ControlFlow::Break(())
                }
                _ => ControlFlow::Continue(()),
            }
        }
    }
    let mut local = Local {
        qualifier: &qualifier,
        columns: schema
            .columns
            .iter()
            .filter(|column| !column.hidden)
            .map(|column| column.name.as_str())
            .collect(),
    };
    if select.projection.visit(&mut local).is_break()
        || select
            .selection
            .as_ref()
            .is_some_and(|selection| selection.visit(&mut local).is_break())
        || !subquery_is_memoizable(db, query)
    {
        return None;
    }
    Some(pg_type)
}

/// The hash semi-join plan of `EXISTS (subquery)`, when the subquery is
/// `SELECT <constants> FROM t WHERE t.k = <outer column> AND <terms on t>`:
/// one base table, no grouping, aggregates, ordering, limits or locks, a
/// constant select list (so no column privilege is skipped), and terms that
/// read only `t` and call no volatile function. Its key column must hash
/// exactly (integer, text, boolean or uuid).
pub(crate) fn hashed_exists_plan(db: &BicDb, query: &Query) -> Option<HashedExists> {
    use sqlparser::ast::{Visit, Visitor};
    use std::ops::ControlFlow;
    if query.with.is_some()
        || query.limit_clause.is_some()
        || query.fetch.is_some()
        || query.order_by.is_some()
        || !query.locks.is_empty()
    {
        return None;
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    let [from] = select.from.as_slice() else {
        return None;
    };
    if !from.joins.is_empty()
        || select.having.is_some()
        || select.qualify.is_some()
        || select.distinct.is_some()
        || !select.named_window.is_empty()
        || !matches!(&select.group_by, GroupByExpr::Expressions(keys, modifiers) if keys.is_empty() && modifiers.is_empty())
        || select.projection.is_empty()
        || !select.projection.iter().all(|item| {
            matches!(
                item,
                SelectItem::UnnamedExpr(Expr::Value(_))
                    | SelectItem::ExprWithAlias {
                        expr: Expr::Value(_),
                        ..
                    }
            )
        })
    {
        return None;
    }
    let TableFactor::Table {
        name,
        alias,
        args: None,
        ..
    } = &from.relation
    else {
        return None;
    };
    let relation = relation_name(name).ok()?;
    if is_virtual_table(&relation) || load_view(db, &relation).ok()?.is_some() {
        return None;
    }
    let schema =
        load_schema(db, &resolve_session_relation_name_if_exists(db, &relation)).ok()??;
    if schema.has_descendant_tables() {
        return None;
    }
    let qualifier = alias
        .as_ref()
        .map(|alias| ident_value(&alias.name))
        .unwrap_or_else(|| relation_default_alias(name));
    let columns = schema
        .columns
        .iter()
        .filter(|column| !column.hidden)
        .map(|column| column.name.as_str())
        .collect::<Vec<_>>();
    let inner_column = |expr: &Expr| -> Option<String> {
        match expr {
            Expr::Identifier(ident) => {
                let column = ident_value(ident);
                columns.contains(&column.as_str()).then_some(column)
            }
            Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
                let column = ident_value(&parts[1]);
                (ident_value(&parts[0]) == qualifier && columns.contains(&column.as_str()))
                    .then_some(column)
            }
            _ => None,
        }
    };
    // A column of an enclosing query: qualified by a name that is not the
    // inner table's, or unqualified and not one of its columns.
    let outer_column = |expr: &Expr| -> bool {
        match expr {
            Expr::Identifier(ident) => !columns.contains(&ident_value(ident).as_str()),
            Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
                ident_value(&parts[0]) != qualifier
            }
            _ => false,
        }
    };
    struct Local<'a> {
        qualifier: &'a str,
        columns: &'a [&'a str],
    }
    impl Visitor for Local<'_> {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            match expr {
                Expr::Identifier(ident) if !self.columns.contains(&ident_value(ident).as_str()) => {
                    ControlFlow::Break(())
                }
                Expr::CompoundIdentifier(parts)
                    if parts.len() != 2
                        || ident_value(&parts[0]) != self.qualifier
                        || !self.columns.contains(&ident_value(&parts[1]).as_str()) =>
                {
                    ControlFlow::Break(())
                }
                Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => {
                    ControlFlow::Break(())
                }
                _ => ControlFlow::Continue(()),
            }
        }
    }
    let selection = select.selection.as_ref()?;
    let mut terms = Vec::new();
    and_terms_owned(selection, &mut terms);
    let mut correlation: Option<(String, Expr)> = None;
    let mut rest = Vec::new();
    for term in terms {
        if let Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } = unwrap_nested_expr(&term)
        {
            let pair = match (inner_column(left), inner_column(right)) {
                (Some(column), None) if outer_column(right) => Some((column, (**right).clone())),
                (None, Some(column)) if outer_column(left) => Some((column, (**left).clone())),
                _ => None,
            };
            if let Some(pair) = pair {
                if correlation.is_some() {
                    return None;
                }
                correlation = Some(pair);
                continue;
            }
        }
        let mut local = Local {
            qualifier: &qualifier,
            columns: &columns,
        };
        if term.visit(&mut local).is_break() {
            return None;
        }
        rest.push(term);
    }
    let (inner_column, outer) = correlation?;
    let inner_type = schema
        .columns
        .iter()
        .find(|column| column.name == inner_column)
        .filter(|column| column.user_type.is_none() && column.array_ndims == 0)
        .map(|column| column.pg_type.to_ascii_lowercase())?;
    if !matches!(
        inner_type.as_str(),
        "int2"
            | "int4"
            | "int8"
            | "smallint"
            | "integer"
            | "int"
            | "bigint"
            | "text"
            | "varchar"
            | "bool"
            | "boolean"
            | "uuid"
    ) {
        return None;
    }
    if !subquery_is_memoizable(db, query) {
        return None;
    }
    let mut keys_query = query.clone();
    if let SetExpr::Select(keys) = keys_query.body.as_mut() {
        keys.projection = vec![SelectItem::UnnamedExpr(Expr::CompoundIdentifier(vec![
            Ident::with_quote('"', qualifier.clone()),
            Ident::with_quote('"', inner_column.clone()),
        ]))];
        keys.selection = rest.into_iter().reduce(|left, right| Expr::BinaryOp {
            left: Box::new(Expr::Nested(Box::new(left))),
            op: BinaryOperator::And,
            right: Box::new(Expr::Nested(Box::new(right))),
        });
    }
    Some(HashedExists {
        outer,
        inner_column,
        inner_type,
        keys_query,
    })
}

fn and_terms_owned(expr: &Expr, out: &mut Vec<Expr>) {
    match expr {
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            and_terms_owned(left, out);
            and_terms_owned(right, out);
        }
        Expr::Nested(inner)
            if matches!(
                inner.as_ref(),
                Expr::BinaryOp {
                    op: BinaryOperator::And,
                    ..
                }
            ) =>
        {
            and_terms_owned(inner, out)
        }
        other => out.push(other.clone()),
    }
}

pub(super) fn subquery_is_memoizable(db: &BicDb, query: &Query) -> bool {
    use sqlparser::ast::{TableFactor, Visit, Visitor};
    use std::ops::ControlFlow;

    struct Check<'a> {
        db: &'a BicDb,
    }
    impl Check<'_> {
        fn function(&self, name: &ObjectName) -> ControlFlow<()> {
            let Ok(name) = object_name(name) else {
                return ControlFlow::Break(());
            };
            if function_is_volatile(&name)
                || !matches!(
                    load_routine(self.db, RoutineKind::Function, &name),
                    Ok(None)
                )
            {
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
    }
    impl Visitor for Check<'_> {
        type Break = ();
        fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
            if query.locks.is_empty()
                && matches!(
                    query.body.as_ref(),
                    SetExpr::Select(_)
                        | SetExpr::Values(_)
                        | SetExpr::Query(_)
                        | SetExpr::SetOperation { .. }
                )
            {
                ControlFlow::Continue(())
            } else {
                // A nested data-modifying CTE is not a read-only init plan.
                ControlFlow::Break(())
            }
        }
        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            match expr {
                Expr::Function(function) => self.function(&function.name),
                _ => ControlFlow::Continue(()),
            }
        }
        fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
            match factor {
                TableFactor::Table {
                    name,
                    args: Some(_),
                    ..
                }
                | TableFactor::Function { name, .. } => self.function(name),
                TableFactor::TableFunction { .. } => ControlFlow::Break(()),
                TableFactor::Table {
                    name, args: None, ..
                } => {
                    let Ok(name) = relation_name(name) else {
                        return ControlFlow::Break(());
                    };
                    let resolved = resolve_session_relation_name_if_exists(self.db, &name);
                    // View bodies may hide volatile or writing functions.
                    // Decline until their full expanded plan is proved safe.
                    if matches!(load_view(self.db, &resolved), Ok(None)) {
                        ControlFlow::Continue(())
                    } else {
                        ControlFlow::Break(())
                    }
                }
                _ => ControlFlow::Continue(()),
            }
        }
    }
    query.visit(&mut Check { db }).is_continue()
}

#[cfg(test)]
mod memo_eligibility_tests {
    use super::*;

    #[test]
    fn row_subquery_memo_declines_hidden_effects_and_modifying_ctes() {
        let root = tempfile::tempdir().unwrap();
        let mut db = BicDb::open(root.path()).unwrap();
        {
            let mut session = SqlSession::new(&mut db);
            session
                .execute("CREATE TABLE memo_source(id INTEGER)")
                .unwrap();
            session.execute("CREATE SEQUENCE memo_sequence").unwrap();
            session
                .execute("CREATE VIEW memo_view AS SELECT nextval('memo_sequence') AS n")
                .unwrap();
        }
        for (source, expected) in [
            ("SELECT MAX(id) FROM memo_source", true),
            ("SELECT nextval('memo_sequence')", false),
            ("SELECT n FROM memo_view", false),
            ("SELECT id FROM memo_source FOR UPDATE", false),
            (
                "WITH changed AS (DELETE FROM memo_source RETURNING id) SELECT id FROM changed",
                false,
            ),
        ] {
            let statements = Parser::parse_sql(&PostgreSqlDialect {}, source).unwrap();
            let Statement::Query(query) = &statements[0] else {
                panic!("expected query")
            };
            assert_eq!(subquery_is_memoizable(&db, query), expected, "{source}");
        }
    }
}

pub(crate) enum CharacterSide {
    Left,
    Right,
}

/// Which operand of a comparison is `character(n)` when the other is
/// `text`/`varchar`: PostgreSQL then compares as text, the character value
/// cast to text (trailing spaces removed).
pub(crate) fn bpchar_text_comparison(
    left: Option<&str>,
    right: Option<&str>,
) -> Option<CharacterSide> {
    let text = |pg_type: Option<&str>| matches!(pg_type, Some("text" | "varchar"));
    match (left, right) {
        (Some("bpchar"), right) if text(right) => Some(CharacterSide::Left),
        (left, Some("bpchar")) if text(left) => Some(CharacterSide::Right),
        _ => None,
    }
}

pub(crate) fn bpchar_as_text(value: SqlValue) -> SqlValue {
    match value {
        SqlValue::String(text) => SqlValue::String(text.trim_end_matches(' ').to_string()),
        other => other,
    }
}
