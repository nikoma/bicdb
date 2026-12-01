//! Split out of the parent module to keep files digestible; behavior
//! unchanged. Items are re-exported from the parent via `pub(crate) use`.
use super::*;
#[allow(unused_imports)]
use crate::*;

pub(crate) fn oid_comparison_value(
    value: &SqlValue,
    value_type: Option<&str>,
    other_type: Option<&str>,
) -> Result<SqlValue> {
    let oid = match value_type {
        Some("oid" | "regclass") => oid_value(value)?,
        Some("int2" | "int4") => {
            let value = sql_value_i64(value).ok_or_else(|| {
                SqlError::undefined_function("OID comparison requires an integer operand")
            })?;
            i32::try_from(value)
                .map_err(|_| SqlError::numeric_value_out_of_range("OID out of range"))?
                as u32
        }
        Some("int8") => u32::try_from(sql_value_i64(value).ok_or_else(|| {
            SqlError::undefined_function("OID comparison requires an integer operand")
        })?)
        .map_err(|_| SqlError::numeric_value_out_of_range("OID out of range"))?,
        None if other_type == Some("oid") => match value {
            SqlValue::String(value) => parse_pg_oid(value).map_err(|error| match error {
                PgOidParseError::InvalidSyntax => {
                    SqlError::invalid_text_representation("oid", format!("\"{value}\""))
                }
                PgOidParseError::OutOfRange => {
                    SqlError::numeric_value_out_of_range("OID out of range")
                }
            })?,
            SqlValue::Int(value) => i32::try_from(*value)
                .map(|value| value as u32)
                .or_else(|_| u32::try_from(*value))
                .map_err(|_| SqlError::numeric_value_out_of_range("OID out of range"))?,
            _ => {
                return Err(SqlError::undefined_function(
                    "OID comparison requires an integer operand",
                ));
            }
        },
        other => {
            return Err(SqlError::undefined_function(format!(
                "operator does not exist: {} = oid",
                other.unwrap_or("unknown")
            )));
        }
    };
    Ok(SqlValue::Int(i64::from(oid)))
}

pub(crate) fn type_without_comparison_operators(pg_type: Option<&str>) -> Option<&'static str> {
    match pg_type {
        Some("xml") => Some("xml"),
        Some("refcursor") => Some("refcursor"),
        Some("pg_snapshot") => Some("pg_snapshot"),
        Some("txid_snapshot") => Some("txid_snapshot"),
        _ => None,
    }
}

pub(crate) fn reject_undefined_comparison(
    left_type: Option<&str>,
    op: &BinaryOperator,
    right_type: Option<&str>,
) -> Result<()> {
    if let (Some(left), Some(right)) = (left_type, right_type) {
        let known = |pg_type: &str| pg_type != "unknown";
        let same_type_required =
            |pg_type: &str| matches!(pg_type, "oidvector" | "int2vector" | "pg_lsn");
        if left != right
            && known(left)
            && known(right)
            && (same_type_required(left) || same_type_required(right))
        {
            return Err(SqlError::coded(
                "42883",
                format!("operator does not exist: {} {op} {}", common_type_display(left), common_type_display(right)),
                None,
                Some("No operator matches the given name and argument types. You might need to add explicit type casts.".to_string()),
            ));
        }
    }
    let unsupported = type_without_comparison_operators(left_type)
        .or_else(|| type_without_comparison_operators(right_type));
    let Some(unsupported) = unsupported else {
        return Ok(());
    };
    let left = if left_type == Some(unsupported)
        || left_type.is_none() && right_type == Some(unsupported)
    {
        unsupported
    } else {
        left_type.unwrap_or("unknown")
    };
    let right = if right_type == Some(unsupported)
        || right_type.is_none() && left_type == Some(unsupported)
    {
        unsupported
    } else {
        right_type.unwrap_or("unknown")
    };
    Err(SqlError::undefined_function(format!(
        "operator does not exist: {left} {op} {right}"
    )))
}

pub(crate) fn reject_comparison_for_db(
    db: &BicDb,
    left_type: Option<&str>,
    op: &BinaryOperator,
    right_type: Option<&str>,
) -> Result<()> {
    if !matches!(
        op,
        BinaryOperator::Eq
            | BinaryOperator::NotEq
            | BinaryOperator::Lt
            | BinaryOperator::LtEq
            | BinaryOperator::Gt
            | BinaryOperator::GtEq
    ) {
        return Ok(());
    }
    reject_undefined_comparison(left_type, op, right_type)?;
    let (Some(left), Some(right)) = (left_type, right_type) else {
        return Ok(());
    };
    if left == right {
        return Ok(());
    }
    let left = crate::type_codec::comparison_base_type_for_db(db, left)?;
    let right = crate::type_codec::comparison_base_type_for_db(db, right)?;
    if left != right
        && (matches!(left.as_str(), "money" | "money[]")
            || matches!(right.as_str(), "money" | "money[]"))
        && left != "unknown"
        && right != "unknown"
        && !crate::oracle::is_oracle_database(db)?
    {
        return Err(SqlError::undefined_function(format!(
            "operator does not exist: {} {op} {}",
            common_type_display(&left),
            common_type_display(&right),
        )));
    }
    let numeric = |kind: &str| is_numeric_pg_type(kind) || matches!(kind, "float4" | "float8");
    let text = |kind: &str| matches!(kind, "text" | "varchar" | "bpchar" | "name");
    if ((numeric(&left) && text(&right)) || (text(&left) && numeric(&right)))
        && !crate::oracle::is_oracle_database(db)?
    {
        return Err(SqlError::undefined_function(format!(
            "operator does not exist: {left} {op} {right}"
        )));
    }
    Ok(())
}

pub(crate) fn comparison_from_ordering(op: &BinaryOperator, ordering: Ordering) -> bool {
    match op {
        BinaryOperator::Eq => ordering == Ordering::Equal,
        BinaryOperator::NotEq => ordering != Ordering::Equal,
        BinaryOperator::Gt => ordering == Ordering::Greater,
        BinaryOperator::GtEq => ordering != Ordering::Less,
        BinaryOperator::Lt => ordering == Ordering::Less,
        BinaryOperator::LtEq => ordering != Ordering::Greater,
        _ => false,
    }
}

/// Row predicates need the same temporal interpretation as typed SELECTs.
/// Stored values and bound literals may spell one instant differently; text
/// ordering cannot implement a date/time comparison.
pub(crate) fn compare_temporal_values(
    left_type: Option<&str>,
    right_type: Option<&str>,
    left: &SqlValue,
    op: &BinaryOperator,
    right: &SqlValue,
) -> Result<Option<Option<bool>>> {
    fn temporal(pg_type: &str) -> bool {
        let pg_type = pg_type.strip_suffix("[]").unwrap_or(pg_type);
        matches!(
            pg_type,
            "date" | "timestamp" | "timestamptz" | "time" | "timetz" | "interval"
        )
    }
    fn datetime_rank(pg_type: &str) -> Option<usize> {
        match pg_type {
            "date" => Some(0),
            "timestamp" => Some(1),
            "timestamptz" => Some(2),
            _ => None,
        }
    }
    let pg_type = match (left_type, right_type) {
        (Some(left), Some(right))
            if datetime_rank(left).is_some() && datetime_rank(right).is_some() =>
        {
            ["date", "timestamp", "timestamptz"][datetime_rank(left)
                .unwrap()
                .max(datetime_rank(right).unwrap())]
        }
        (Some(left), Some(right)) if left == right && temporal(left) => left,
        (Some(pg_type), None) | (None, Some(pg_type)) if temporal(pg_type) => pg_type,
        _ => return Ok(None),
    };
    if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
        return Ok(Some(None));
    }
    // Casts apply the active timezone to naive timestamptz/timetz inputs;
    // the canonical comparator then compares normalized values.
    let left = cast_value_to_pg_type(left.clone(), pg_type)?;
    let right = cast_value_to_pg_type(right.clone(), pg_type)?;
    Ok(Some(Some(comparison_from_ordering(
        op,
        pg_typed_compare(pg_type, &left, &right)?,
    ))))
}

pub(crate) fn comparison_collation(
    left: &Expr,
    right: &Expr,
    schema: Option<&TableSchema>,
) -> Result<Option<String>> {
    let left_explicit = matches!(unwrap_nested_expr(left), Expr::Collate { .. });
    let right_explicit = matches!(unwrap_nested_expr(right), Expr::Collate { .. });
    let left = expr_collation(left, schema)?;
    let right = expr_collation(right, schema)?;
    match (left_explicit, right_explicit, left, right) {
        (true, true, Some(left), Some(right)) if left != right => Err(SqlError::data_exception(
            "42P21",
            format!(
                "collation mismatch between explicit collations \"{}\" and \"{}\"",
                crate::collations::display_name(&left),
                crate::collations::display_name(&right)
            ),
            None,
        )),
        (true, _, left, _) => Ok(left),
        (_, true, _, right) => Ok(right),
        (_, _, left, right) => implicit_comparison_collation(left, right),
    }
}

pub(crate) fn implicit_comparison_collation(
    left: Option<String>,
    right: Option<String>,
) -> Result<Option<String>> {
    let left = left.filter(|collation| collation != "default");
    let right = right.filter(|collation| collation != "default");
    if left
        .as_ref()
        .zip(right.as_ref())
        .is_some_and(|(left, right)| left != right)
    {
        return Err(SqlError::coded(
            "42P22",
            "could not determine which collation to use for string comparison",
            None,
            Some("Use the COLLATE clause to set the collation explicitly.".into()),
        ));
    }
    Ok(left.or(right))
}

pub(crate) fn compare_values_with_collation(
    collation: Option<&str>,
    left: &SqlValue,
    op: &BinaryOperator,
    right: &SqlValue,
) -> Option<Option<bool>> {
    let collation = collation?;
    if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
        return Some(None);
    }
    let (SqlValue::String(left), SqlValue::String(right)) = (left, right) else {
        return None;
    };
    locale_text_ordering(collation, left, right)
        .map(|ordering| Some(comparison_from_ordering(op, ordering)))
}

pub(crate) fn expr_collation(expr: &Expr, schema: Option<&TableSchema>) -> Result<Option<String>> {
    match expr {
        Expr::Collate { collation, .. } => normalize_column_collation(collation)
            .map(crate::collations::semantic_collation)
            .map(Some),
        Expr::Identifier(ident) => Ok(schema
            .and_then(|schema| schema.column(&ident.value))
            .filter(|column| pg_type_is_collatable(&column.pg_type))
            .map(|column| {
                crate::collations::semantic_collation(
                    column
                        .collation
                        .clone()
                        .unwrap_or_else(|| "default".to_string()),
                )
            })),
        Expr::CompoundIdentifier(idents) => Ok(idents
            .last()
            .and_then(|ident| schema.and_then(|schema| schema.column(&ident.value)))
            .filter(|column| pg_type_is_collatable(&column.pg_type))
            .map(|column| {
                crate::collations::semantic_collation(
                    column
                        .collation
                        .clone()
                        .unwrap_or_else(|| "default".to_string()),
                )
            })),
        Expr::Nested(expr) => expr_collation(expr, schema),
        _ => Ok(None),
    }
}

pub(crate) fn explicit_expr_collation(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Collate { collation, .. } => normalize_column_collation(collation)
            .ok()
            .map(crate::collations::semantic_collation),
        Expr::Nested(expr) => explicit_expr_collation(expr),
        _ => None,
    }
}

pub(crate) fn locale_text_ordering(collation: &str, left: &str, right: &str) -> Option<Ordering> {
    if let Some(ordering) = crate::collations::user_collation_ordering(collation, left, right) {
        return Some(ordering);
    }
    if collation != "en-x-icu" {
        return None;
    }
    thread_local! {
        static EN_COLLATOR: RefCell<Option<CollatorBorrowed<'static>>> = RefCell::new(
            Collator::try_new(Default::default(), Default::default()).ok()
        );
    }
    let ordering = EN_COLLATOR.with(|collator| {
        collator
            .borrow()
            .as_ref()
            .map(|collator| collator.compare(left, right))
    })?;
    Some(if ordering == Ordering::Equal {
        left.cmp(right)
    } else {
        ordering
    })
}

pub(crate) fn eval_money_arithmetic(
    left: SqlValue,
    op: &BinaryOperator,
    right: SqlValue,
    left_type: Option<&str>,
    right_type: Option<&str>,
) -> Result<SqlValue> {
    if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
        return Ok(SqlValue::Null);
    }
    let left_money = matches!(left_type, Some("money"));
    let right_money = matches!(right_type, Some("money"));
    let result = match op {
        BinaryOperator::Plus | BinaryOperator::Minus if left_money && right_money => {
            let left = money_cents(&left)?;
            let right = money_cents(&right)?;
            let cents = if matches!(op, BinaryOperator::Plus) {
                left.checked_add(right)
            } else {
                left.checked_sub(right)
            }
            .ok_or_else(SqlError::money_out_of_range)?;
            SqlValue::String(crate::pg_money_text_from_cents(cents))
        }
        BinaryOperator::Multiply if left_money ^ right_money => {
            let (money, scalar, scalar_type) = if left_money {
                (&left, &right, right_type)
            } else {
                (&right, &left, left_type)
            };
            if !scalar_type.is_some_and(is_money_scalar_pg_type) {
                return Err(money_operator_error(op, left_type, right_type));
            }
            eval_money_scaled(money, scalar, op)?
        }
        BinaryOperator::Divide if left_money && right_money => {
            let right = money_cents(&right)?;
            if right == 0 {
                return Err(division_by_zero());
            }
            SqlValue::Float(money_cents(&left)? as f64 / right as f64)
        }
        BinaryOperator::Divide
            if left_money
                && matches!(right_type, Some("int2" | "int4" | "int8"))
                && !oracle::simple_case::enabled() =>
        {
            let divisor = match right {
                SqlValue::Int(value) => value,
                value => value.to_cell().parse::<i64>().map_err(|_| {
                    SqlError::InvalidTextRepresentation("invalid money scalar".into())
                })?,
            };
            if divisor == 0 {
                return Err(division_by_zero());
            }
            // PostgreSQL's integer overloads divide cents and truncate toward zero.
            let cents = money_cents(&left)?.checked_div(divisor).ok_or_else(|| {
                SqlError::coded(
                    "22P01",
                    "floating-point exception",
                    Some("An invalid floating-point operation was signaled. This probably means an out-of-range result or an invalid operation, such as division by zero.".into()),
                    None,
                )
            })?;
            SqlValue::String(crate::pg_money_text_from_cents(cents))
        }
        BinaryOperator::Divide if left_money && right_type.is_some_and(is_money_scalar_pg_type) => {
            eval_money_scaled(&left, &right, op)?
        }
        _ => return Err(money_operator_error(op, left_type, right_type)),
    };
    Ok(result)
}

pub(crate) fn eval_money_scaled(
    money: &SqlValue,
    scalar: &SqlValue,
    op: &BinaryOperator,
) -> Result<SqlValue> {
    let money = Decimal {
        mantissa: BigInt::from(money_cents(money)?),
        scale: 2,
    };
    let scalar = match scalar {
        SqlValue::Float(value) => parse_decimal(&canonical_float_decimal(*value)?)?,
        value => decimal_value(value)
            .ok_or_else(|| SqlError::InvalidTextRepresentation("invalid money scalar".into()))??,
    };
    let value = eval_decimal_arithmetic(money, op, scalar)?;
    let cents = crate::pg_money_cents_from_text(&value.to_cell()).map_err(|error| match error {
        PgCanonicalValueError::NumericOverflow => SqlError::money_out_of_range(),
        _ => SqlError::InvalidTextRepresentation("invalid money arithmetic result".into()),
    })?;
    Ok(SqlValue::String(crate::pg_money_text_from_cents(cents)))
}

pub(crate) fn money_cents(value: &SqlValue) -> Result<i64> {
    crate::pg_money_cents_from_text(&value.to_cell()).map_err(|error| match error {
        PgCanonicalValueError::NumericOverflow => SqlError::money_out_of_range(),
        _ => SqlError::InvalidTextRepresentation(format!(
            "invalid input syntax for type money: \"{}\"",
            value.to_cell()
        )),
    })
}

pub(crate) fn is_money_scalar_pg_type(pg_type: &str) -> bool {
    matches!(
        pg_type,
        "int2" | "int4" | "int8" | "numeric" | "float4" | "float8"
    )
}

pub(crate) fn money_operator_error(
    op: &BinaryOperator,
    left_type: Option<&str>,
    right_type: Option<&str>,
) -> SqlError {
    SqlError::undefined_function(format!(
        "operator does not exist: {} {op} {}",
        left_type.unwrap_or("unknown"),
        right_type.unwrap_or("unknown")
    ))
}

pub(crate) fn eval_pg_numeric_arithmetic(
    left: SqlValue,
    op: &BinaryOperator,
    right: SqlValue,
) -> Result<SqlValue> {
    // Same fast path as the untyped arithmetic: two small canonical decimals
    // under +, - or * produce the identical text the PgNumeric path renders,
    // without parsing into PgNumeric/BigInt.
    if let (Some(small_left), Some(small_right)) =
        (small_decimal_value(&left), small_decimal_value(&right))
    {
        if let Some(value) = small_decimal_arithmetic(small_left, op, small_right) {
            return Ok(value);
        }
    }
    let left = pg_numeric_from_sql_value(left)?;
    let right = pg_numeric_from_sql_value(right)?;
    if matches!(left, PgNumeric::NaN) || matches!(right, PgNumeric::NaN) {
        return Ok(SqlValue::String("NaN".to_string()));
    }
    if matches!(op, BinaryOperator::Divide | BinaryOperator::Modulo) && pg_numeric_is_zero(&right) {
        return Err(division_by_zero());
    }
    if let (PgNumeric::Finite { .. }, PgNumeric::Finite { .. }) = (&left, &right) {
        let result = eval_decimal_arithmetic(
            decimal_from_pg_numeric(left)?,
            op,
            decimal_from_pg_numeric(right)?,
        )?;
        let SqlValue::String(text) = &result else {
            unreachable!();
        };
        PgNumeric::from_postgres_text(text).map_err(|error| match error {
            PgCanonicalValueError::NumericOverflow => {
                SqlError::numeric_value_out_of_range("value overflows numeric format")
            }
            _ => SqlError::InvalidTextRepresentation(format!(
                "invalid input syntax for type numeric: \"{text}\""
            )),
        })?;
        return Ok(result);
    }

    let result = match op {
        BinaryOperator::Plus | BinaryOperator::Minus => {
            let right = if matches!(op, BinaryOperator::Minus) {
                negate_pg_numeric(right)
            } else {
                right
            };
            match (left, right) {
                (PgNumeric::PositiveInfinity, PgNumeric::NegativeInfinity)
                | (PgNumeric::NegativeInfinity, PgNumeric::PositiveInfinity) => PgNumeric::NaN,
                (value @ (PgNumeric::PositiveInfinity | PgNumeric::NegativeInfinity), _)
                | (_, value @ (PgNumeric::PositiveInfinity | PgNumeric::NegativeInfinity)) => value,
                _ => unreachable!(),
            }
        }
        BinaryOperator::Multiply => {
            if pg_numeric_is_zero(&left) || pg_numeric_is_zero(&right) {
                PgNumeric::NaN
            } else if pg_numeric_is_negative(&left) == pg_numeric_is_negative(&right) {
                PgNumeric::PositiveInfinity
            } else {
                PgNumeric::NegativeInfinity
            }
        }
        BinaryOperator::Divide => match (&left, &right) {
            (
                PgNumeric::PositiveInfinity | PgNumeric::NegativeInfinity,
                PgNumeric::PositiveInfinity | PgNumeric::NegativeInfinity,
            ) => PgNumeric::NaN,
            (PgNumeric::Finite { .. }, _) => {
                PgNumeric::finite(false, "0", 0).expect("zero is a valid numeric")
            }
            _ if pg_numeric_is_negative(&left) == pg_numeric_is_negative(&right) => {
                PgNumeric::PositiveInfinity
            }
            _ => PgNumeric::NegativeInfinity,
        },
        BinaryOperator::Modulo => match (&left, &right) {
            (PgNumeric::PositiveInfinity | PgNumeric::NegativeInfinity, _) => PgNumeric::NaN,
            (value @ PgNumeric::Finite { .. }, _) => value.clone(),
            _ => unreachable!(),
        },
        _ => unreachable!(),
    };
    Ok(SqlValue::String(result.to_decimal_text()))
}

pub(crate) fn pg_numeric_from_sql_value(value: SqlValue) -> Result<PgNumeric> {
    let value = cast_value_to_pg_type(value, "numeric")?.to_cell();
    PgNumeric::from_postgres_text(&value).map_err(|error| match error {
        PgCanonicalValueError::NumericOverflow => {
            SqlError::numeric_value_out_of_range("value overflows numeric format")
        }
        _ => SqlError::InvalidTextRepresentation(format!(
            "invalid input syntax for type numeric: \"{value}\""
        )),
    })
}

pub(crate) fn decimal_from_pg_numeric(value: PgNumeric) -> Result<Decimal> {
    let PgNumeric::Finite {
        negative,
        coefficient,
        display_scale,
    } = value
    else {
        return Err(SqlError::InvalidSql(
            "numeric value is not finite".to_string(),
        ));
    };
    let mut mantissa = BigInt::parse_bytes(coefficient.as_bytes(), 10)
        .expect("PgNumeric coefficients contain decimal digits");
    if display_scale < 0 {
        mantissa *= pow10_bigint(display_scale.unsigned_abs());
    }
    if negative {
        mantissa = -mantissa;
    }
    Ok(Decimal {
        mantissa,
        scale: display_scale.max(0) as u32,
    })
}

pub(crate) fn negate_pg_numeric(value: PgNumeric) -> PgNumeric {
    match value {
        PgNumeric::Finite {
            negative,
            coefficient,
            display_scale,
        } => PgNumeric::finite(!negative, coefficient, display_scale)
            .expect("existing PgNumeric values remain canonical when negated"),
        PgNumeric::PositiveInfinity => PgNumeric::NegativeInfinity,
        PgNumeric::NegativeInfinity => PgNumeric::PositiveInfinity,
        PgNumeric::NaN => PgNumeric::NaN,
    }
}

pub(crate) fn pg_numeric_is_zero(value: &PgNumeric) -> bool {
    matches!(value, PgNumeric::Finite { coefficient, .. } if coefficient == "0")
}

pub(crate) fn pg_numeric_is_negative(value: &PgNumeric) -> bool {
    matches!(
        value,
        PgNumeric::NegativeInfinity | PgNumeric::Finite { negative: true, .. }
    )
}

pub(crate) fn eval_float_arithmetic_value(
    left: SqlValue,
    op: &BinaryOperator,
    right: SqlValue,
    pg_type: &str,
) -> Result<SqlValue> {
    let left = sql_value_f64(&left).ok_or_else(|| {
        SqlError::InvalidSql("floating-point arithmetic requires numeric operands".to_string())
    })?;
    let right = sql_value_f64(&right).ok_or_else(|| {
        SqlError::InvalidSql("floating-point arithmetic requires numeric operands".to_string())
    })?;
    // As float8div: NaN divided by zero is NaN, not an error.
    if matches!(op, BinaryOperator::Divide | BinaryOperator::Modulo)
        && right == 0.0
        && !left.is_nan()
    {
        return Err(division_by_zero());
    }
    if pg_type == "float4" {
        let left = left as f32;
        let right = right as f32;
        let result = match op {
            BinaryOperator::Plus => left + right,
            BinaryOperator::Minus => left - right,
            BinaryOperator::Multiply => left * right,
            BinaryOperator::Divide => left / right,
            BinaryOperator::Modulo => left % right,
            _ => unreachable!(),
        };
        validate_float_arithmetic_result(f64::from(left), op, f64::from(right), f64::from(result))?;
        Ok(SqlValue::Float(f64::from(result)))
    } else {
        let result = match op {
            BinaryOperator::Plus => left + right,
            BinaryOperator::Minus => left - right,
            BinaryOperator::Multiply => left * right,
            BinaryOperator::Divide => left / right,
            BinaryOperator::Modulo => left % right,
            _ => unreachable!(),
        };
        validate_float_arithmetic_result(left, op, right, result)?;
        Ok(SqlValue::Float(result))
    }
}

pub(crate) fn validate_float_arithmetic_result(
    left: f64,
    op: &BinaryOperator,
    right: f64,
    result: f64,
) -> Result<()> {
    if result.is_infinite() && left.is_finite() && right.is_finite() {
        return Err(float_arithmetic_out_of_range("overflow"));
    }
    let underflow = result == 0.0
        && match op {
            BinaryOperator::Multiply => left != 0.0 && right != 0.0,
            BinaryOperator::Divide => left != 0.0 && right.is_finite(),
            _ => false,
        };
    if underflow {
        return Err(float_arithmetic_out_of_range("underflow"));
    }
    Ok(())
}

pub(crate) fn float_arithmetic_out_of_range(kind: &str) -> SqlError {
    SqlError::DataException {
        sqlstate: "22003",
        message: format!("value out of range: {kind}"),
        data_type: None,
    }
}

pub(crate) fn remap_integer_overflow(error: SqlError, pg_type: Option<&str>) -> SqlError {
    match (error, pg_type) {
        (
            SqlError::DataException {
                sqlstate: "22003", ..
            },
            Some(pg_type @ ("int2" | "smallint" | "int4" | "int" | "integer" | "int8" | "bigint")),
        ) => integer_out_of_range(pg_type),
        (error, _) => error,
    }
}

pub(crate) fn division_by_zero() -> SqlError {
    SqlError::DataException {
        sqlstate: "22012",
        message: "division by zero".to_string(),
        data_type: None,
    }
}

pub(crate) fn eval_json_concat(left: &SqlValue, right: &SqlValue) -> Option<SqlValue> {
    let as_json = |value: &SqlValue| match value {
        SqlValue::Json(json) => Some(json.clone()),
        _ => None,
    };
    let (left_json, right_json) = (as_json(left), as_json(right));
    match (left_json.as_deref(), right_json.as_deref()) {
        (Some(JsonValue::Object(left)), Some(JsonValue::Object(right))) => {
            let mut merged = left.clone();
            for (key, value) in right {
                merged.insert(key.clone(), value.clone());
            }
            Some(SqlValue::json(JsonValue::Object(merged)))
        }
        (Some(JsonValue::Array(left)), Some(JsonValue::Array(right))) => {
            let mut merged = left.clone();
            merged.extend(right.iter().cloned());
            Some(SqlValue::json(JsonValue::Array(merged)))
        }
        (Some(JsonValue::Array(left)), _) => {
            let mut merged = left.clone();
            merged.push(sql_value_to_json(right.clone()));
            Some(SqlValue::json(JsonValue::Array(merged)))
        }
        (_, Some(JsonValue::Array(right))) => {
            let mut merged = vec![sql_value_to_json(left.clone())];
            merged.extend(right.iter().cloned());
            Some(SqlValue::json(JsonValue::Array(merged)))
        }
        (Some(left), Some(right)) => Some(SqlValue::json(JsonValue::Array(vec![
            left.clone(),
            right.clone(),
        ]))),
        (Some(left), None) => Some(SqlValue::json(JsonValue::Array(vec![
            left.clone(),
            sql_value_to_json(right.clone()),
        ]))),
        (None, Some(right)) => Some(SqlValue::json(JsonValue::Array(vec![
            sql_value_to_json(left.clone()),
            right.clone(),
        ]))),
        _ => None,
    }
}

pub(crate) fn eval_containment_truth(
    left: SqlValue,
    op: &BinaryOperator,
    right: SqlValue,
) -> Result<Option<bool>> {
    if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
        return Ok(None);
    }
    let left_range_type = inferred_range_type_from_value(&left);
    let right_range_type = inferred_range_type_from_value(&right);
    if matches!(op, BinaryOperator::AtArrow) {
        if let Some(range_type) = left_range_type {
            let range = range_from_sql_value(&left, range_type)?.unwrap();
            return if right_range_type == Some(range_type) {
                let right = range_from_sql_value(&right, range_type)?.unwrap();
                Ok(Some(range_contains_range(&range, &right)))
            } else {
                Ok(Some(range_contains_element(
                    &range,
                    &range_element_from_value(range_type, &right)?,
                )))
            };
        }
    } else if matches!(op, BinaryOperator::ArrowAt) {
        if let Some(range_type) = right_range_type {
            let range = range_from_sql_value(&right, range_type)?.unwrap();
            return if left_range_type == Some(range_type) {
                let left = range_from_sql_value(&left, range_type)?.unwrap();
                Ok(Some(range_contains_range(&range, &left)))
            } else {
                Ok(Some(range_contains_element(
                    &range,
                    &range_element_from_value(range_type, &left)?,
                )))
            };
        }
    }
    let left = sql_value_to_json_ref(&left);
    let right = sql_value_to_json_ref(&right);
    match op {
        BinaryOperator::AtArrow => Ok(Some(json_contains(&left, &right)?)),
        BinaryOperator::ArrowAt => Ok(Some(json_contains(&right, &left)?)),
        other => Err(SqlError::Unsupported(format!(
            "unsupported containment operator {other}"
        ))),
    }
}

pub(crate) fn eval_arithmetic_value(
    left: SqlValue,
    op: &BinaryOperator,
    right: SqlValue,
) -> Result<SqlValue> {
    eval_arithmetic_value_ref(&left, op, &right)
}

/// Arithmetic does not consume its operands. Prepared expressions can borrow
/// columns and variables directly instead of cloning their numeric text.
pub(crate) fn eval_arithmetic_value_ref(
    left: &SqlValue,
    op: &BinaryOperator,
    right: &SqlValue,
) -> Result<SqlValue> {
    if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
        return Ok(SqlValue::Null);
    }
    if let Some(value) = eval_interval_scale(&left, op, &right) {
        return Ok(value);
    }
    if let (&SqlValue::Int(left), &SqlValue::Int(right)) = (left, right) {
        return match op {
            BinaryOperator::Plus => left
                .checked_add(right)
                .map(SqlValue::Int)
                .ok_or_else(|| integer_out_of_range("int8")),
            BinaryOperator::Minus => left
                .checked_sub(right)
                .map(SqlValue::Int)
                .ok_or_else(|| integer_out_of_range("int8")),
            BinaryOperator::Multiply => left
                .checked_mul(right)
                .map(SqlValue::Int)
                .ok_or_else(|| integer_out_of_range("int8")),
            BinaryOperator::Modulo => {
                if right == 0 {
                    Err(division_by_zero())
                } else if left == i64::MIN && right == -1 {
                    Ok(SqlValue::Int(0))
                } else {
                    left.checked_rem(right)
                        .map(SqlValue::Int)
                        .ok_or_else(|| integer_out_of_range("int8"))
                }
            }
            BinaryOperator::Divide => {
                if right == 0 {
                    Err(division_by_zero())
                } else {
                    left.checked_div(right)
                        .map(SqlValue::Int)
                        .ok_or_else(|| integer_out_of_range("int8"))
                }
            }
            _ => unreachable!(),
        };
    }

    if let (Some(small_left), Some(small_right)) =
        (small_decimal_value(&left), small_decimal_value(&right))
    {
        if let Some(value) = small_decimal_arithmetic(small_left, op, small_right) {
            return Ok(value);
        }
    }
    if let (Some(left), Some(right)) = (decimal_value(&left), decimal_value(&right)) {
        return eval_decimal_arithmetic(left?, op, right?);
    }
    if let Some(value) = eval_date_interval_arithmetic(&left, op, &right)? {
        return Ok(value);
    }
    if let Some(value) = eval_untyped_date_day_arithmetic(left, op, right)? {
        return Ok(value);
    }

    let left = sql_value_f64(&left)
        .ok_or_else(|| SqlError::InvalidSql("arithmetic operands must be numeric".to_string()))?;
    let right = sql_value_f64(&right)
        .ok_or_else(|| SqlError::InvalidSql("arithmetic operands must be numeric".to_string()))?;
    let result = match op {
        BinaryOperator::Plus => left + right,
        BinaryOperator::Minus => left - right,
        BinaryOperator::Multiply => left * right,
        BinaryOperator::Divide => {
            if right == 0.0 && !left.is_nan() {
                return Err(division_by_zero());
            }
            left / right
        }
        BinaryOperator::Modulo => {
            if right == 0.0 {
                return Err(division_by_zero());
            }
            left % right
        }
        _ => unreachable!(),
    };
    // Float arithmetic (an untyped literal operand resolves to float8)
    // checks overflow and underflow as float8_mul and friends do.
    validate_float_arithmetic_result(left, op, right, result)?;
    Ok(SqlValue::Float(result))
}

pub(crate) fn eval_interval_scale(
    left: &SqlValue,
    op: &BinaryOperator,
    right: &SqlValue,
) -> Option<SqlValue> {
    match op {
        BinaryOperator::Multiply => {
            if let (Some(multiplier), SqlValue::String(interval)) = (sql_value_f64(left), right) {
                if is_unambiguous_interval_text(interval) {
                    return PgInterval::from_postgres_text(interval)
                        .and_then(|interval| interval.checked_scale(multiplier))
                        .ok()
                        .map(render_interval)
                        .map(SqlValue::String);
                }
            }
            if let (SqlValue::String(interval), Some(multiplier)) = (left, sql_value_f64(right)) {
                if is_unambiguous_interval_text(interval) {
                    return PgInterval::from_postgres_text(interval)
                        .and_then(|interval| interval.checked_scale(multiplier))
                        .ok()
                        .map(render_interval)
                        .map(SqlValue::String);
                }
            }
            None
        }
        BinaryOperator::Divide => {
            if let (SqlValue::String(interval), Some(divisor)) = (left, sql_value_f64(right)) {
                if is_unambiguous_interval_text(interval) {
                    if divisor == 0.0 {
                        return None;
                    }
                    return PgInterval::from_postgres_text(interval)
                        .and_then(|interval| interval.checked_div(divisor))
                        .ok()
                        .map(render_interval)
                        .map(SqlValue::String);
                }
            }
            None
        }
        _ => None,
    }
}

pub(crate) fn is_unambiguous_interval_text(value: &str) -> bool {
    let value = value.trim();
    value.contains(':')
        || value
            .chars()
            .any(|character| character.is_ascii_alphabetic())
        || value.split_whitespace().count() > 1
}

pub(crate) fn compare_values(
    left: &SqlValue,
    op: &BinaryOperator,
    right: &SqlValue,
) -> Result<Option<bool>> {
    if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
        return Ok(None);
    }
    if let (SqlValue::Composite(left), SqlValue::Composite(right)) = (left, right) {
        let left = left
            .fields
            .iter()
            .map(|field| field.value.clone())
            .collect::<Vec<_>>();
        let right = right
            .fields
            .iter()
            .map(|field| field.value.clone())
            .collect::<Vec<_>>();
        return compare_tuple_values(&left, op, &right);
    }
    let ordering = value_ordering(left, right);
    let equal = values_equal(left, right);
    Ok(Some(match op {
        BinaryOperator::Eq => equal,
        BinaryOperator::NotEq => !equal,
        BinaryOperator::Gt => ordering.is_some_and(|ordering| ordering == Ordering::Greater),
        BinaryOperator::GtEq => {
            equal || ordering.is_some_and(|ordering| ordering == Ordering::Greater)
        }
        BinaryOperator::Lt => ordering.is_some_and(|ordering| ordering == Ordering::Less),
        BinaryOperator::LtEq => {
            equal || ordering.is_some_and(|ordering| ordering == Ordering::Less)
        }
        _ => false,
    }))
}

/// Both operand types are resolved and combine to NUMERIC (numeric with
/// numeric or an integer). Such values travel as decimal text, which the
/// untyped comparison would compare as text: `2` against `2.000`.
pub(crate) fn numeric_comparison_types(left: Option<&str>, right: Option<&str>) -> bool {
    left.is_some()
        && right.is_some()
        && numeric_combine_pg_type(left, right).as_deref() == Some("numeric")
}

/// Compare two values by NUMERIC value with SQL NULL semantics.
pub(crate) fn compare_numeric_values(
    left: &SqlValue,
    op: &BinaryOperator,
    right: &SqlValue,
) -> Result<Option<bool>> {
    if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
        return Ok(None);
    }
    Ok(Some(comparison_from_ordering(
        op,
        pg_typed_compare("numeric", left, right)?,
    )))
}

/// `compare_values` for operands with resolved types: NUMERIC combinations
/// compare by value; everything else keeps the untyped comparison.
pub(crate) fn compare_values_with_types(
    left_type: Option<&str>,
    right_type: Option<&str>,
    left: &SqlValue,
    op: &BinaryOperator,
    right: &SqlValue,
) -> Result<Option<bool>> {
    if numeric_comparison_types(left_type, right_type) {
        return compare_numeric_values(left, op, right);
    }
    if numeric_against_untyped(left_type, right_type) {
        // The untyped side (a derived-table column, say) has a real type
        // the row cannot name. Only a numeric operand compares with NUMERIC
        // without a cast; anything that does not parse keeps the old path.
        if let Ok(truth) = compare_numeric_values(left, op, right) {
            return Ok(truth);
        }
    }
    compare_values(left, op, right)
}

/// Exactly one operand type is resolved, and it is NUMERIC.
pub(crate) fn numeric_against_untyped(left: Option<&str>, right: Option<&str>) -> bool {
    match (left, right) {
        (Some(known), None) | (None, Some(known)) => {
            numeric_combine_pg_type(Some(known), None).as_deref() == Some("numeric")
        }
        _ => false,
    }
}

pub(crate) fn eval_tuple_comparison<F>(
    left: &Expr,
    op: &BinaryOperator,
    right: &Expr,
    eval: &mut F,
) -> Result<Option<Option<bool>>>
where
    F: FnMut(&Expr) -> Result<SqlValue>,
{
    let left = eval_tuple_values(left, eval)?;
    let right = eval_tuple_values(right, eval)?;
    match (left, right) {
        (None, None) => Ok(None),
        (Some(left), Some(right)) => compare_tuple_values(&left, op, &right).map(Some),
        _ => Err(row_value_side_error()),
    }
}

pub(crate) fn eval_tuple_in_list_truth<F>(
    expr: &Expr,
    list: &[Expr],
    negated: bool,
    eval: &mut F,
) -> Result<Option<Option<bool>>>
where
    F: FnMut(&Expr) -> Result<SqlValue>,
{
    let Some(value) = eval_tuple_values(expr, eval)? else {
        return Ok(None);
    };
    let mut saw_null = false;
    for candidate in list {
        let Some(candidate) = eval_tuple_values(candidate, eval)? else {
            return Err(row_value_side_error());
        };
        match compare_tuple_values(&value, &BinaryOperator::Eq, &candidate)? {
            Some(true) => return Ok(Some(Some(!negated))),
            Some(false) => {}
            None => saw_null = true,
        }
    }
    Ok(Some(if saw_null { None } else { Some(negated) }))
}

pub(crate) fn eval_tuple_between_truth<F>(
    expr: &Expr,
    low: &Expr,
    high: &Expr,
    negated: bool,
    eval: &mut F,
) -> Result<Option<Option<bool>>>
where
    F: FnMut(&Expr) -> Result<SqlValue>,
{
    let Expr::Tuple(value_exprs) = unwrap_nested_expr(expr) else {
        return Ok(None);
    };
    let Expr::Tuple(low_exprs) = unwrap_nested_expr(low) else {
        return Err(row_value_side_error());
    };
    let Expr::Tuple(high_exprs) = unwrap_nested_expr(high) else {
        return Err(row_value_side_error());
    };
    if value_exprs.len() != low_exprs.len() || value_exprs.len() != high_exprs.len() {
        return Err(row_value_length_error());
    }
    let value = value_exprs
        .iter()
        .map(&mut *eval)
        .collect::<Result<Vec<_>>>()?;
    let low = low_exprs
        .iter()
        .map(&mut *eval)
        .collect::<Result<Vec<_>>>()?;
    let lower = compare_tuple_values(&value, &BinaryOperator::GtEq, &low)?;
    if lower == Some(false) {
        return Ok(Some(Some(negated)));
    }
    let value = eval_tuple_values(expr, eval)?.expect("tuple expression shape is unchanged");
    let Some(high) = eval_tuple_values(high, eval)? else {
        return Err(row_value_side_error());
    };
    let upper = compare_tuple_values(&value, &BinaryOperator::LtEq, &high)?;
    Ok(Some(sql_and(lower, upper).map(|matched| {
        if negated {
            !matched
        } else {
            matched
        }
    })))
}

pub(crate) fn eval_tuple_not_distinct<F>(
    left: &Expr,
    right: &Expr,
    eval: &mut F,
) -> Result<Option<bool>>
where
    F: FnMut(&Expr) -> Result<SqlValue>,
{
    let left = eval_tuple_values(left, eval)?;
    let right = eval_tuple_values(right, eval)?;
    match (left, right) {
        (None, None) => Ok(None),
        (Some(left), Some(right)) => tuple_values_not_distinct(&left, &right).map(Some),
        _ => Err(row_value_side_error()),
    }
}

pub(crate) fn eval_tuple_values<F>(expr: &Expr, eval: &mut F) -> Result<Option<Vec<SqlValue>>>
where
    F: FnMut(&Expr) -> Result<SqlValue>,
{
    match unwrap_nested_expr(expr) {
        Expr::Tuple(exprs) => exprs.iter().map(eval).collect::<Result<Vec<_>>>().map(Some),
        _ => Ok(None),
    }
}

pub(crate) fn eval_tuple_in_rows_truth<I, R>(
    value: &[SqlValue],
    rows: I,
    negated: bool,
) -> Result<Option<bool>>
where
    I: IntoIterator<Item = R>,
    R: AsRef<[SqlValue]>,
{
    let mut saw_null = false;
    for row in rows {
        match compare_tuple_values(value, &BinaryOperator::Eq, row.as_ref())? {
            Some(true) => return Ok(Some(!negated)),
            Some(false) => {}
            None => saw_null = true,
        }
    }
    Ok(if saw_null { None } else { Some(negated) })
}

pub(crate) fn compare_tuple_values(
    left: &[SqlValue],
    op: &BinaryOperator,
    right: &[SqlValue],
) -> Result<Option<bool>> {
    if left.len() != right.len() {
        return Err(row_value_length_error());
    }
    match op {
        BinaryOperator::Eq => tuple_values_equal(left, right),
        BinaryOperator::NotEq => tuple_values_equal(left, right).map(|value| value.map(|v| !v)),
        BinaryOperator::Gt | BinaryOperator::GtEq | BinaryOperator::Lt | BinaryOperator::LtEq => {
            tuple_values_ordered(left, op, right)
        }
        _ => Err(SqlError::Unsupported(format!(
            "unsupported row value comparison operator {op}"
        ))),
    }
}

pub(crate) fn tuple_values_equal(left: &[SqlValue], right: &[SqlValue]) -> Result<Option<bool>> {
    if left.len() != right.len() {
        return Err(row_value_length_error());
    }
    let mut saw_null = false;
    for (left, right) in left.iter().zip(right) {
        match compare_values(left, &BinaryOperator::Eq, right)? {
            Some(true) => {}
            Some(false) => return Ok(Some(false)),
            None => saw_null = true,
        }
    }
    Ok(if saw_null { None } else { Some(true) })
}

pub(crate) fn tuple_values_ordered(
    left: &[SqlValue],
    op: &BinaryOperator,
    right: &[SqlValue],
) -> Result<Option<bool>> {
    if left.len() != right.len() {
        return Err(row_value_length_error());
    }
    for (left, right) in left.iter().zip(right) {
        match compare_values(left, &BinaryOperator::Eq, right)? {
            Some(true) => continue,
            Some(false) => return compare_values(left, op, right),
            None => return Ok(None),
        }
    }
    Ok(Some(matches!(
        op,
        BinaryOperator::GtEq | BinaryOperator::LtEq
    )))
}

pub(crate) fn tuple_values_not_distinct(left: &[SqlValue], right: &[SqlValue]) -> Result<bool> {
    if left.len() != right.len() {
        return Err(row_value_length_error());
    }
    Ok(left
        .iter()
        .zip(right)
        .all(|(left, right)| values_not_distinct(left, right)))
}

pub(crate) fn row_value_side_error() -> SqlError {
    SqlError::InvalidSql("row value comparisons require row constructors on both sides".to_string())
}

pub(crate) fn row_value_length_error() -> SqlError {
    SqlError::InvalidSql("row value expressions must have the same number of fields".to_string())
}

pub(crate) fn values_equal(left: &SqlValue, right: &SqlValue) -> bool {
    match (left, right) {
        (SqlValue::Null, _) | (_, SqlValue::Null) => false,
        (SqlValue::Composite(left), SqlValue::Composite(right)) => {
            left.fields.len() == right.fields.len()
                && left
                    .fields
                    .iter()
                    .zip(&right.fields)
                    .all(|(left, right)| values_equal(&left.value, &right.value))
        }
        (SqlValue::Json(left), SqlValue::Json(right)) => json_values_equal(left, right),
        // Two text values compare as text, even when both look like array
        // literals: `'{x}'::text = '{"x"}'::text` is false.
        (SqlValue::String(_), SqlValue::String(_)) => values_equal_scalar(left, right),
        _ => {
            if let Some((left, right)) = mixed_array_comparison_operands(left, right) {
                return left.dimensions == right.dimensions
                    && left.lower_bounds == right.lower_bounds
                    && left.elements.len() == right.elements.len()
                    && left
                        .elements
                        .iter()
                        .zip(&right.elements)
                        .all(|(left, right)| values_not_distinct(left, right));
            }
            values_equal_scalar(left, right)
        }
    }
}

/// The untyped row path can hold one array as decoded SQL cells and the other
/// as its literal text. Both still carry dimensions and lower bounds.
struct ArrayComparisonOperand {
    elements: Vec<SqlValue>,
    dimensions: Vec<usize>,
    lower_bounds: Vec<i32>,
}

impl ArrayComparisonOperand {
    fn new(value: &JsonValue, lower_bounds: Option<Vec<i32>>) -> Self {
        let dimensions = array_dimensions(value);
        let mut flattened = Vec::new();
        flatten_array_json(value, &mut flattened);
        Self {
            elements: flattened.into_iter().map(json_to_sql_value).collect(),
            lower_bounds: lower_bounds.unwrap_or_else(|| vec![1; dimensions.len()]),
            dimensions,
        }
    }

    fn compare(&self, other: &Self) -> Option<Ordering> {
        for (left, right) in self.elements.iter().zip(&other.elements) {
            let ordering = match (left, right) {
                (SqlValue::Null, SqlValue::Null) => Ordering::Equal,
                (SqlValue::Null, _) => Ordering::Greater,
                (_, SqlValue::Null) => Ordering::Less,
                (SqlValue::String(left), SqlValue::String(right)) => left.cmp(right),
                _ => value_ordering(left, right)?,
            };
            if ordering != Ordering::Equal {
                return Some(ordering);
            }
        }
        Some(
            self.elements
                .len()
                .cmp(&other.elements.len())
                .then_with(|| self.dimensions.len().cmp(&other.dimensions.len()))
                .then_with(|| self.dimensions.cmp(&other.dimensions))
                .then_with(|| self.lower_bounds.cmp(&other.lower_bounds)),
        )
    }
}

fn mixed_array_comparison_operands(
    left: &SqlValue,
    right: &SqlValue,
) -> Option<(ArrayComparisonOperand, ArrayComparisonOperand)> {
    fn operands(
        array: &SqlValue,
        literal: &str,
    ) -> Option<(ArrayComparisonOperand, ArrayComparisonOperand)> {
        // Square-bracket JSON text is not a PostgreSQL array literal. An
        // optional PostgreSQL array bounds prefix is followed by '='.
        let text = literal.trim_start();
        if !text.starts_with('{') && !(text.starts_with('[') && text.contains('=')) {
            return None;
        }
        let (value, bounds) = array_json_parts(array, "array comparison").ok()??;
        let literal = parse_pg_array_value(text).ok()?;
        Some((
            ArrayComparisonOperand::new(value, Some(bounds)),
            ArrayComparisonOperand::new(&literal.value, literal.lower_bounds),
        ))
    }
    match (left, right) {
        (SqlValue::Json(_), SqlValue::String(literal)) => operands(left, literal),
        (SqlValue::String(literal), SqlValue::Json(_)) => {
            operands(right, literal).map(|(right, left)| (left, right))
        }
        _ => None,
    }
}

/// Resolve unknown simple-CASE literals against the other operand's type.
/// An untyped row expression must retain its own runtime resolution.
pub(crate) fn simple_case_expr_values_equal(
    db: &BicDb,
    left_expr: &Expr,
    right_expr: &Expr,
    mut left: SqlValue,
    mut right: SqlValue,
    mut left_type: Option<String>,
    mut right_type: Option<String>,
) -> Result<bool> {
    left_type = left_type
        .map(|kind| crate::type_codec::comparison_base_type_for_db(db, &kind))
        .transpose()?;
    right_type = right_type
        .map(|kind| crate::type_codec::comparison_base_type_for_db(db, &kind))
        .transpose()?;
    if crate::planner::is_unknown_literal(right_expr) {
        if let Some(kind) = left_type
            .as_deref()
            .filter(|kind| *kind == "char" || pg_comparison_kind(kind, kind).is_some())
        {
            right = cast_value_to_pg_type(right, kind)?;
            right_type = left_type.clone();
        }
    }
    if crate::planner::is_unknown_literal(left_expr) {
        if let Some(kind) = right_type
            .as_deref()
            .filter(|kind| *kind == "char" || pg_comparison_kind(kind, kind).is_some())
        {
            left = cast_value_to_pg_type(left, kind)?;
            left_type = right_type.clone();
        }
    }
    reject_comparison_for_db(
        db,
        left_type.as_deref(),
        &BinaryOperator::Eq,
        right_type.as_deref(),
    )?;
    simple_case_values_equal(&left, &right, left_type.as_deref(), right_type.as_deref())
}

/// A simple CASE retains SQL NULL inequality and uses bpchar equality when
/// both operands resolve to CHAR (or its unknown literal coercion). DECODE's
/// generated opaque TEXT keys deliberately do not take this padded path.
pub(crate) fn simple_case_values_equal(
    left: &SqlValue,
    right: &SqlValue,
    left_type: Option<&str>,
    right_type: Option<&str>,
) -> Result<bool> {
    if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
        return Ok(false);
    }
    if let Some(truth) =
        compare_values_by_pg_types(left_type, right_type, left, &BinaryOperator::Eq, right)?
    {
        return Ok(truth == Some(true));
    }
    if left_type == Some("bpchar") && matches!(right_type, Some("bpchar") | None)
        || right_type == Some("bpchar") && left_type.is_none()
    {
        return Ok(pg_typed_compare("bpchar", left, right)? == Ordering::Equal);
    }
    if numeric_comparison_types(left_type, right_type) {
        return Ok(pg_typed_compare("numeric", left, right)? == Ordering::Equal);
    }
    if numeric_against_untyped(left_type, right_type) {
        if let Ok(ordering) = pg_typed_compare("numeric", left, right) {
            return Ok(ordering == Ordering::Equal);
        }
    }
    Ok(values_equal(left, right))
}

/// Resolve the equality strategy once for an IN result, rather than running
/// the type dispatcher for every candidate of every outer row. These types
/// already have the same equality in their canonical runtime values.
pub(crate) fn typed_equality_uses_plain_values(
    left_type: Option<&str>,
    right_type: Option<&str>,
) -> bool {
    let (Some(left), Some(right)) = (left_type, right_type) else {
        return false;
    };
    (left == "uuid" && right == "uuid")
        || matches!(
            pg_comparison_kind(left, right),
            Some(PgComparisonKind::Integer | PgComparisonKind::Text | PgComparisonKind::Bool)
        )
}

#[cfg(test)]
mod simple_case_tests {
    use super::*;

    #[test]
    fn native_case_uses_padded_char_comparison_and_keeps_text_and_null_rules() {
        let root = tempfile::tempdir().unwrap();
        let mut db = BicDb::open(root.path()).unwrap();
        let mut session = SqlSession::new(&mut db);
        for sql in [
            "CREATE TABLE case_padding(a CHAR(3),b CHAR(1))",
            "INSERT INTO case_padding VALUES('x','x')",
            "CREATE FUNCTION case_padding_test() RETURNS INT LANGUAGE plpgsql AS $$DECLARE v INT; BEGIN SELECT CASE a WHEN b THEN 1 ELSE 2 END INTO v FROM case_padding; RETURN v; END$$",
        ] {
            session.execute(sql).unwrap();
        }
        for (sql, expected) in [
            (
                "SELECT CASE CAST('x' AS CHAR(3)) WHEN CAST('x' AS CHAR(1)) THEN 1 ELSE 2 END",
                1,
            ),
            (
                "SELECT CASE CAST('x  ' AS VARCHAR) WHEN CAST('x' AS VARCHAR) THEN 1 ELSE 2 END",
                2,
            ),
            ("SELECT CASE NULL WHEN NULL THEN 1 ELSE 2 END", 2),
            (
                "SELECT CASE a WHEN b THEN 1 ELSE 2 END FROM case_padding",
                1,
            ),
            ("SELECT case_padding_test()", 1),
        ] {
            assert_eq!(
                session.execute(sql).unwrap().rows[0][0].to_cell(),
                expected.to_string(),
                "{sql}"
            );
        }
    }
}

pub(crate) fn values_equal_scalar(left: &SqlValue, right: &SqlValue) -> bool {
    match (left, right) {
        (SqlValue::Null, _) | (_, SqlValue::Null) => false,
        (SqlValue::Bool(left), SqlValue::Bool(right)) => left == right,
        (SqlValue::Bool(left), right) => sql_value_bool(right).is_some_and(|right| *left == right),
        (left, SqlValue::Bool(right)) => sql_value_bool(left).is_some_and(|left| left == *right),
        (SqlValue::String(left), SqlValue::String(right)) => left == right,
        _ if small_decimal_value(left)
            .zip(small_decimal_value(right))
            .and_then(|(l, r)| small_decimal_cmp(l, r))
            .is_some() =>
        {
            small_decimal_value(left)
                .zip(small_decimal_value(right))
                .and_then(|(l, r)| small_decimal_cmp(l, r))
                == Some(Ordering::Equal)
        }
        _ if decimal_value(left).is_some() && decimal_value(right).is_some() => {
            match (decimal_value(left), decimal_value(right)) {
                (Some(Ok(left)), Some(Ok(right))) => left.cmp(&right) == Ordering::Equal,
                _ => false,
            }
        }
        _ if float_and_numeric(left, right).is_some() => float_and_numeric(left, right)
            .is_some_and(|(left, right)| postgres_float_ordering(left, right) == Ordering::Equal),
        _ => match (left.as_f64(), right.as_f64()) {
            (Some(left), Some(right)) => postgres_float_ordering(left, right) == Ordering::Equal,
            _ => left == right,
        },
    }
}

/// `real/double precision <op> numeric`: PostgreSQL compares as double precision. A NUMERIC operand
/// is held as decimal text, which neither the decimal path (no floats) nor `as_f64` (no text) took,
/// so `real_col > 0.5` was "incomparable" and every such comparison came out false.
pub(crate) fn float_and_numeric(left: &SqlValue, right: &SqlValue) -> Option<(f64, f64)> {
    let numeric = |value: &SqlValue| match value {
        SqlValue::String(text) if numeric_text_plausible(text) && is_valid_numeric_text(text) => {
            text.trim().parse::<f64>().ok()
        }
        _ => None,
    };
    match (left, right) {
        (SqlValue::Float(left), right) => Some((*left, numeric(right)?)),
        (left, SqlValue::Float(right)) => Some((numeric(left)?, *right)),
        _ => None,
    }
}

pub(crate) fn values_not_distinct(left: &SqlValue, right: &SqlValue) -> bool {
    match (left, right) {
        (SqlValue::Null, SqlValue::Null) => true,
        (SqlValue::Null, _) | (_, SqlValue::Null) => false,
        (SqlValue::Composite(left), SqlValue::Composite(right)) => {
            left.fields.len() == right.fields.len()
                && left
                    .fields
                    .iter()
                    .zip(&right.fields)
                    .all(|(left, right)| values_not_distinct(&left.value, &right.value))
        }
        _ => values_equal(left, right),
    }
}

pub(crate) fn value_is_null_predicate(value: &SqlValue) -> bool {
    match value {
        SqlValue::Null => true,
        SqlValue::Composite(composite) => composite
            .fields
            .iter()
            .all(|field| matches!(field.value, SqlValue::Null)),
        SqlValue::Json(value) => pg_composite_from_array_json(value).is_some_and(|composite| {
            composite
                .fields
                .iter()
                .all(|field| matches!(field.value, SqlValue::Null))
        }),
        _ => false,
    }
}

pub(crate) fn value_is_not_null_predicate(value: &SqlValue) -> bool {
    match value {
        SqlValue::Null => false,
        SqlValue::Composite(composite) => composite
            .fields
            .iter()
            .all(|field| !matches!(field.value, SqlValue::Null)),
        SqlValue::Json(value) => pg_composite_from_array_json(value).map_or(true, |composite| {
            composite
                .fields
                .iter()
                .all(|field| !matches!(field.value, SqlValue::Null))
        }),
        _ => true,
    }
}

pub(crate) fn sql_and(left: Option<bool>, right: Option<bool>) -> Option<bool> {
    match (left, right) {
        (Some(false), _) | (_, Some(false)) => Some(false),
        (Some(true), Some(true)) => Some(true),
        _ => None,
    }
}

pub(crate) fn sql_or(left: Option<bool>, right: Option<bool>) -> Option<bool> {
    match (left, right) {
        (Some(true), _) | (_, Some(true)) => Some(true),
        (Some(false), Some(false)) => Some(false),
        _ => None,
    }
}

pub(crate) fn sql_not(value: Option<bool>) -> Option<bool> {
    value.map(|value| !value)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Decimal {
    pub(crate) mantissa: BigInt,
    pub(crate) scale: u32,
}

impl Decimal {
    pub(crate) fn neg(self) -> Self {
        Self {
            mantissa: -self.mantissa,
            scale: self.scale,
        }
    }

    pub(crate) fn cmp(&self, other: &Self) -> Ordering {
        let scale = self.scale.max(other.scale);
        let left = &self.mantissa * pow10_bigint(scale - self.scale);
        let right = &other.mantissa * pow10_bigint(scale - other.scale);
        left.cmp(&right)
    }

    pub(crate) fn format(self) -> String {
        let negative = self.mantissa.is_negative();
        let digits = self.mantissa.abs().to_string();
        let rendered = if self.scale == 0 {
            digits
        } else {
            let scale = self.scale as usize;
            if digits.len() <= scale {
                format!("0.{}{}", "0".repeat(scale - digits.len()), digits)
            } else {
                let split = digits.len() - scale;
                format!("{}.{}", &digits[..split], &digits[split..])
            }
        };
        let rendered = if rendered.is_empty() {
            "0".to_string()
        } else {
            rendered
        };
        if negative && rendered != "0" {
            format!("-{rendered}")
        } else {
            rendered
        }
    }
}

/// Truncates an exact numeric toward zero; pad_scale preserves the native
/// PostgreSQL display scale instead of Oracle NUMBER's unpadded representation.
pub(crate) fn truncate_numeric_value(
    value: &SqlValue,
    scale: i64,
    pad_scale: bool,
) -> Result<SqlValue> {
    let number = pg_numeric_from_sql_value(value.clone())?;
    if !matches!(number, PgNumeric::Finite { .. }) {
        return Ok(SqlValue::String(number.to_decimal_text()));
    }
    let value = decimal_from_pg_numeric(number)?;
    // PostgreSQL caps a requested display scale at NUMERIC_DSCALE_MAX (14 bits).
    let target = scale.min(16_383);
    let current = i64::from(value.scale);
    let mut result = if target >= current {
        if pad_scale {
            Decimal {
                mantissa: value.mantissa * pow10_bigint((target - current) as u32),
                scale: target as u32,
            }
        } else {
            value
        }
    } else {
        let drop = current - target;
        let digits = value.mantissa.abs().to_str_radix(10).len() as i64;
        let coefficient = if drop >= digits {
            BigInt::ZERO
        } else {
            value.mantissa / pow10_bigint(drop as u32)
        };
        if target >= 0 {
            Decimal {
                mantissa: coefficient,
                scale: target as u32,
            }
        } else {
            Decimal {
                mantissa: if coefficient.is_zero() {
                    coefficient
                } else {
                    coefficient * pow10_bigint((-target) as u32)
                },
                scale: 0,
            }
        }
    }
    .format();
    if !pad_scale && result.contains('.') {
        result = result
            .trim_end_matches('0')
            .trim_end_matches('.')
            .to_string();
    }
    Ok(SqlValue::String(result))
}

pub(crate) fn round_decimal_half_away(value: Decimal, scale: i64) -> String {
    let target = scale.clamp(-1000, 1000);
    let current = i64::from(value.scale);
    if target >= current {
        return value.format();
    }
    let drop = (current - target) as u32;
    let divisor = pow10_bigint(drop);
    let negative = value.mantissa.is_negative();
    let magnitude = value.mantissa.abs();
    let (quotient, remainder) = (&magnitude / &divisor, &magnitude % &divisor);
    let mut rounded = quotient;
    if &remainder * 2_i32 >= divisor {
        rounded += 1_i32;
    }
    if negative {
        rounded = -rounded;
    }
    let result = if target >= 0 {
        Decimal {
            mantissa: rounded,
            scale: target as u32,
        }
    } else {
        Decimal {
            mantissa: rounded * pow10_bigint((-target) as u32),
            scale: 0,
        }
    };
    result.format()
}

pub(crate) fn parse_decimal(value: &str) -> Result<Decimal> {
    let numeric = PgNumeric::from_postgres_text(value).map_err(|error| match error {
        PgCanonicalValueError::NumericOverflow => {
            SqlError::numeric_value_out_of_range("value overflows numeric format")
        }
        _ => SqlError::InvalidTextRepresentation(format!(
            "invalid input syntax for type numeric: \"{}\"",
            value.trim()
        )),
    })?;
    decimal_from_pg_numeric(numeric)
}

/// Cheap syntactic pre-filter for `is_valid_numeric_text`: PgNumeric text can
/// only start (after whitespace) with a digit, sign, point, or the first
/// letter of nan/infinity. Everything else — names, codes, UUIDs — is rejected
/// here for free instead of after a trim + lowercase allocation inside the
/// real parser. Every string comparison used to pay that allocation twice.
fn numeric_text_plausible(text: &str) -> bool {
    text.bytes()
        .find(|byte| !byte.is_ascii_whitespace())
        .is_some_and(|byte| {
            matches!(
                byte,
                b'0'..=b'9' | b'+' | b'-' | b'.' | b'n' | b'N' | b'i' | b'I'
            )
        })
}

pub(crate) fn decimal_value(value: &SqlValue) -> Option<Result<Decimal>> {
    match value {
        SqlValue::Int(value) => Some(Ok(Decimal {
            mantissa: BigInt::from(*value),
            scale: 0,
        })),
        SqlValue::String(value)
            if numeric_text_plausible(value) && is_valid_numeric_text(value) =>
        {
            Some(parse_decimal(value))
        }
        _ => None,
    }
}

/// A NUMERIC that fits a machine word: `(mantissa, scale)` with at most
/// `SMALL_DECIMAL_MAX_DIGITS` significant digits. This is the shape every
/// money/quantity column takes (NUMERIC(12,2) and friends), and it is the
/// canonical text form the engine stores and emits, so the fast path below
/// covers the overwhelming majority of arithmetic and comparisons without a
/// single heap allocation. Anything outside the grammar (`-?\d+(\.\d+)?`),
/// or wider than the digit budget, returns None and takes the exact BigInt
/// path — the two paths are differentially tested to agree.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SmallDecimal {
    mantissa: i128,
    scale: u32,
}

/// 18 digits per operand keeps rescale-to-common-scale and multiply inside
/// i128 without checked arithmetic ever failing in practice (10^36 < 2^127).
const SMALL_DECIMAL_MAX_DIGITS: usize = 18;

pub(crate) fn small_decimal_text(text: &str) -> Option<SmallDecimal> {
    let bytes = text.as_bytes();
    let (negative, digits) = match bytes.split_first() {
        Some((b'-', rest)) => (true, rest),
        _ => (false, bytes),
    };
    if digits.is_empty() || digits.len() > SMALL_DECIMAL_MAX_DIGITS + 1 {
        return None;
    }
    let mut mantissa: i128 = 0;
    let mut scale: u32 = 0;
    let mut seen_point = false;
    let mut int_digits = 0usize;
    let mut frac_digits = 0usize;
    for &byte in digits {
        match byte {
            b'0'..=b'9' => {
                mantissa = mantissa * 10 + i128::from(byte - b'0');
                if seen_point {
                    frac_digits += 1;
                } else {
                    int_digits += 1;
                }
            }
            b'.' if !seen_point => seen_point = true,
            _ => return None,
        }
    }
    if int_digits == 0 || (seen_point && frac_digits == 0) {
        return None;
    }
    if int_digits + frac_digits > SMALL_DECIMAL_MAX_DIGITS {
        return None;
    }
    scale += frac_digits as u32;
    Some(SmallDecimal {
        mantissa: if negative { -mantissa } else { mantissa },
        scale,
    })
}

pub(crate) fn small_decimal_value(value: &SqlValue) -> Option<SmallDecimal> {
    match value {
        SqlValue::Int(value) => Some(SmallDecimal {
            mantissa: i128::from(*value),
            scale: 0,
        }),
        SqlValue::String(text) => small_decimal_text(text),
        _ => None,
    }
}

fn pow10_i128(exp: u32) -> Option<i128> {
    10_i128.checked_pow(exp)
}

/// Both operands rescaled to the larger scale; None when that would overflow
/// (only possible with pathological scales — the caller then falls back).
fn small_decimal_aligned(left: SmallDecimal, right: SmallDecimal) -> Option<(i128, i128, u32)> {
    let scale = left.scale.max(right.scale);
    let left_m = left.mantissa.checked_mul(pow10_i128(scale - left.scale)?)?;
    let right_m = right
        .mantissa
        .checked_mul(pow10_i128(scale - right.scale)?)?;
    Some((left_m, right_m, scale))
}

pub(crate) fn small_decimal_cmp(left: SmallDecimal, right: SmallDecimal) -> Option<Ordering> {
    let (left, right, _) = small_decimal_aligned(left, right)?;
    Some(left.cmp(&right))
}

/// Byte-identical to `Decimal::format` for the same (mantissa, scale).
pub(crate) fn small_decimal_format(value: SmallDecimal) -> String {
    // Digits into a stack buffer, then exactly one String at its final size.
    let magnitude = value.mantissa.unsigned_abs();
    let mut buffer = [0u8; 40];
    let mut start = buffer.len();
    let mut rest = magnitude;
    loop {
        start -= 1;
        buffer[start] = b'0' + (rest % 10) as u8;
        rest /= 10;
        if rest == 0 {
            break;
        }
    }
    let digits = &buffer[start..];
    let scale = value.scale as usize;
    let negative = value.mantissa < 0;
    let mut out = String::with_capacity(digits.len().max(scale + 1) + 2);
    if negative {
        out.push('-');
    }
    if scale == 0 {
        out.push_str(std::str::from_utf8(digits).expect("ascii digits"));
    } else if digits.len() <= scale {
        out.push_str("0.");
        for _ in 0..scale - digits.len() {
            out.push('0');
        }
        out.push_str(std::str::from_utf8(digits).expect("ascii digits"));
    } else {
        let split = digits.len() - scale;
        out.push_str(std::str::from_utf8(&digits[..split]).expect("ascii digits"));
        out.push('.');
        out.push_str(std::str::from_utf8(&digits[split..]).expect("ascii digits"));
    }
    out
}

/// Plus/Minus/Multiply on small decimals with the exact scale rules of
/// `eval_decimal_arithmetic`. Divide and Modulo keep the BigInt path (their
/// result-scale rules are PostgreSQL-specific and not worth duplicating).
pub(crate) fn small_decimal_arithmetic(
    left: SmallDecimal,
    op: &BinaryOperator,
    right: SmallDecimal,
) -> Option<SqlValue> {
    small_decimal_result(left, op, right)
        .map(|result| SqlValue::String(small_decimal_format(result)))
}

/// Keep exact numeric intermediates typed until an operator or output actually
/// needs the SQL text representation. Overflow still takes the BigInt path.
pub(crate) fn small_decimal_result(
    left: SmallDecimal,
    op: &BinaryOperator,
    right: SmallDecimal,
) -> Option<SmallDecimal> {
    let result = match op {
        BinaryOperator::Plus | BinaryOperator::Minus => {
            let (l, r, scale) = small_decimal_aligned(left, right)?;
            let mantissa = if matches!(op, BinaryOperator::Plus) {
                l.checked_add(r)?
            } else {
                l.checked_sub(r)?
            };
            SmallDecimal { mantissa, scale }
        }
        BinaryOperator::Multiply => SmallDecimal {
            mantissa: left.mantissa.checked_mul(right.mantissa)?,
            scale: left.scale.checked_add(right.scale)?,
        },
        _ => return None,
    };
    Some(result)
}

pub(crate) fn decimal_to_i64_rounded(value: Decimal) -> Result<i64> {
    let rounded = if value.scale == 0 {
        value.mantissa
    } else {
        let divisor = pow10_bigint(value.scale);
        let quotient = &value.mantissa / &divisor;
        let remainder = (&value.mantissa % &divisor).abs();
        let increment = if &remainder * 2 >= divisor {
            if value.mantissa.is_negative() {
                BigInt::from(-1)
            } else {
                BigInt::from(1)
            }
        } else {
            BigInt::ZERO
        };
        quotient + increment
    };
    rounded
        .to_i64()
        .ok_or_else(|| SqlError::InvalidSql("integer out of range".to_string()))
}

pub(crate) fn float_to_i64_rounded(value: f64) -> Result<i64> {
    if !value.is_finite() {
        return Err(SqlError::InvalidSql("integer out of range".to_string()));
    }
    // float-to-integer casts round half to even (`rint`), as PostgreSQL does.
    let rounded = value.round_ties_even();
    if rounded < i64::MIN as f64 || rounded > i64::MAX as f64 {
        return Err(SqlError::InvalidSql("integer out of range".to_string()));
    }
    Ok(rounded as i64)
}

pub(crate) fn eval_decimal_arithmetic(
    left: Decimal,
    op: &BinaryOperator,
    right: Decimal,
) -> Result<SqlValue> {
    let result = match op {
        BinaryOperator::Plus | BinaryOperator::Minus => {
            let scale = left.scale.max(right.scale);
            let left = left.mantissa * pow10_bigint(scale - left.scale);
            let right = right.mantissa * pow10_bigint(scale - right.scale);
            Decimal {
                mantissa: if matches!(op, BinaryOperator::Plus) {
                    left + right
                } else {
                    left - right
                },
                scale,
            }
        }
        BinaryOperator::Multiply => Decimal {
            mantissa: left.mantissa * right.mantissa,
            scale: left.scale + right.scale,
        },
        BinaryOperator::Divide => {
            if right.mantissa.is_zero() {
                return Err(division_by_zero());
            }
            let quotient_exponent = decimal_quotient_exponent(&left, &right)?;
            let quotient_weight = quotient_exponent.div_euclid(4);
            let scale = (16 - quotient_weight * 4)
                .max(i32::try_from(left.scale).unwrap_or(i32::MAX))
                .max(i32::try_from(right.scale).unwrap_or(i32::MAX))
                .max(0)
                .min(PG_NUMERIC_MAX_FRACTIONAL_DIGITS) as u32;
            let exponent = i64::from(scale) + i64::from(right.scale) - i64::from(left.scale);
            let (numerator, denominator) = if exponent >= 0 {
                (
                    left.mantissa * pow10_bigint(exponent as u32),
                    right.mantissa,
                )
            } else {
                (
                    left.mantissa,
                    right.mantissa * pow10_bigint((-exponent) as u32),
                )
            };
            let mut quotient = &numerator / &denominator;
            let remainder = (&numerator % &denominator).abs();
            if &remainder * 2 >= denominator.abs() {
                quotient += if numerator.sign() == denominator.sign() {
                    1
                } else {
                    -1
                };
            }
            Decimal {
                mantissa: quotient,
                scale,
            }
        }
        BinaryOperator::Modulo => {
            if right.mantissa.is_zero() {
                return Err(division_by_zero());
            }
            let scale = left.scale.max(right.scale);
            let left = left.mantissa * pow10_bigint(scale - left.scale);
            let right = right.mantissa * pow10_bigint(scale - right.scale);
            Decimal {
                mantissa: left % right,
                scale,
            }
        }
        _ => unreachable!(),
    };
    Ok(SqlValue::String(result.format()))
}

pub(crate) fn decimal_quotient_exponent(left: &Decimal, right: &Decimal) -> Result<i32> {
    if left.mantissa.is_zero() {
        return Ok(0);
    }
    let left_digits = left.mantissa.abs().to_string().len() as i64;
    let right_digits = right.mantissa.abs().to_string().len() as i64;
    let guess = left_digits - i64::from(left.scale) - right_digits + i64::from(right.scale);
    let delta = i64::from(right.scale) - i64::from(left.scale) - guess;
    let left_scaled = if delta >= 0 {
        left.mantissa.abs() * pow10_bigint(delta as u32)
    } else {
        left.mantissa.abs()
    };
    let right_scaled = if delta < 0 {
        right.mantissa.abs() * pow10_bigint((-delta) as u32)
    } else {
        right.mantissa.abs()
    };
    i32::try_from(if left_scaled < right_scaled {
        guess - 1
    } else {
        guess
    })
    .map_err(|_| SqlError::numeric_value_out_of_range("value overflows numeric format"))
}

pub(crate) fn pow10_bigint(exp: u32) -> BigInt {
    BigInt::from(10_u8).pow(exp)
}

pub(crate) fn canonical_float_decimal(value: f64) -> Result<String> {
    if !value.is_finite() {
        return Err(SqlError::InvalidTextRepresentation(format!(
            "invalid input syntax for type numeric: \"{value}\""
        )));
    }
    Ok(value.to_string())
}

pub(crate) fn eval_in_list_truth(
    value: SqlValue,
    candidates: Vec<SqlValue>,
    negated: bool,
) -> Result<Option<bool>> {
    let matched = candidates
        .iter()
        .any(|candidate| values_equal(&value, candidate));
    if matched {
        Ok(Some(!negated))
    } else if matches!(value, SqlValue::Null)
        || candidates
            .iter()
            .any(|candidate| matches!(candidate, SqlValue::Null))
    {
        Ok(None)
    } else {
        Ok(Some(negated))
    }
}

/// SQL expands BETWEEN into two comparisons. Oracle procedural expressions
/// retain the tested value for the second comparison. In both cases a false
/// lower comparison skips the upper comparison, including its operands.
/// Operand types come from expressions/bindings, never string contents.
pub(crate) fn eval_between_expr_truth<F>(
    exprs: [&Expr; 3],
    negated: bool,
    schema: Option<&TableSchema>,
    types: Option<[Option<String>; 3]>,
    oracle_procedural: bool,
    mut eval: F,
) -> Result<Option<bool>>
where
    F: FnMut(&Expr) -> Result<SqlValue>,
{
    let types = types.unwrap_or_else(|| exprs.map(|expr| projected_expr_pg_type(expr, schema)));
    let [value_type, low_type, high_type] = types;
    // An untyped string-literal bound is an `unknown` literal in PostgreSQL
    // and takes the tested value's type, exactly as it does in `x >= '..'`.
    // Without this, `inet_col BETWEEN '1.0.0.0' AND '9.255.255.255'` compared
    // as text and returned 10.0.0.2.
    let resolve = |bound_type: Option<String>, bound: &Expr| {
        if bound_type.is_none() && is_untyped_string_literal(bound) {
            value_type.clone()
        } else {
            bound_type
        }
    };
    let low_type = resolve(low_type, exprs[1]);
    let high_type = resolve(high_type, exprs[2]);
    let mut value = eval(exprs[0])?;
    let low = eval(exprs[1])?;
    let lower = compare_expr_values_resolved(
        exprs[0],
        &BinaryOperator::GtEq,
        exprs[1],
        &value,
        &low,
        schema,
        [value_type.clone(), low_type],
    )?;
    if lower == Some(false) {
        return Ok(Some(negated));
    }
    if !oracle_procedural {
        value = eval(exprs[0])?;
    }
    let high = eval(exprs[2])?;
    let upper = compare_expr_values_resolved(
        exprs[0],
        &BinaryOperator::LtEq,
        exprs[2],
        &value,
        &high,
        schema,
        [value_type, high_type],
    )?;
    Ok(sql_and(lower, upper).map(|matched| if negated { !matched } else { matched }))
}

fn is_untyped_string_literal(expr: &Expr) -> bool {
    match expr {
        Expr::Nested(inner) => is_untyped_string_literal(inner),
        Expr::Value(value) => matches!(value.value, Value::SingleQuotedString(_)),
        _ => false,
    }
}

pub(crate) fn quantified_operand_value(value: SqlValue, pg_type: Option<&str>) -> Result<SqlValue> {
    if matches!(value, SqlValue::Null) || !matches!(pg_type, Some("int2vector" | "oidvector")) {
        return Ok(value);
    }
    let values = pg_int_vector_values(&value.to_cell())
        .ok_or_else(|| SqlError::InvalidSql("invalid vector array operand".into()))?;
    Ok(SqlValue::Json(
        JsonValue::Array(values.into_iter().map(sql_value_to_json).collect()).into(),
    ))
}

pub(crate) fn eval_quantified_truth(
    left: SqlValue,
    op: &BinaryOperator,
    right: SqlValue,
    all: bool,
) -> Result<Option<bool>> {
    if matches!(right, SqlValue::Null) {
        return Ok(None);
    }
    let element = |value: &JsonValue| {
        if matches!(left, SqlValue::Composite(_)) {
            if let Some(record) = pg_composite_from_array_json(value) {
                return SqlValue::Composite(record);
            }
        }
        json_to_sql_value(value)
    };
    let values: Vec<SqlValue> = match &right {
        SqlValue::Json(_) => {
            let (array, _) = array_json_parts(&right, "ANY/ALL")?.ok_or_else(|| {
                SqlError::InvalidSql("right operand of ANY/ALL must be an array".to_string())
            })?;
            let mut flattened = Vec::new();
            flatten_array_json(array, &mut flattened);
            flattened.into_iter().map(element).collect()
        }
        SqlValue::String(value) => {
            let parsed = parse_array_literal(value).map_err(|_| {
                SqlError::InvalidSql("right operand of ANY/ALL must be an array".to_string())
            })?;
            let mut flattened = Vec::new();
            for value in &parsed {
                flatten_array_json(value, &mut flattened);
            }
            flattened.into_iter().map(json_to_sql_value).collect()
        }
        _ => {
            return Err(SqlError::InvalidSql(
                "right operand of ANY/ALL must be an array".to_string(),
            ));
        }
    };
    eval_quantified_values_truth(&left, op, values.iter(), all)
}

/// `left op ANY/ALL (values)` with SQL three-valued logic; also the
/// `ANY/ALL (subquery)` form over the subquery's single column.
pub(crate) fn eval_quantified_values_truth<'a>(
    left: &SqlValue,
    op: &BinaryOperator,
    values: impl Iterator<Item = &'a SqlValue>,
    all: bool,
) -> Result<Option<bool>> {
    let mut saw_null = false;
    let mut any_true = false;
    for value in values {
        let comparison = match (left, value) {
            (SqlValue::Composite(left), SqlValue::Composite(right)) => {
                Some(compare_quantified_records(left, op, right)?)
            }
            _ => compare_values(left, op, value)?,
        };
        match comparison {
            Some(true) if !all => return Ok(Some(true)),
            Some(false) if all => return Ok(Some(false)),
            Some(true) => any_true = true,
            Some(false) => {}
            None => saw_null = true,
        }
    }
    if saw_null {
        Ok(None)
    } else if all {
        Ok(Some(true))
    } else {
        Ok(Some(any_true))
    }
}

/// ANY/ALL over records calls PostgreSQL's record operator. Its field
/// comparisons treat NULL attributes as equal and sort them after values.
fn compare_quantified_records(
    left: &SqlComposite,
    op: &BinaryOperator,
    right: &SqlComposite,
) -> Result<bool> {
    let equality = matches!(op, BinaryOperator::Eq | BinaryOperator::NotEq);
    for (index, (left, right)) in left.fields.iter().zip(&right.fields).enumerate() {
        let kind = left.pg_type.as_str();
        let other = right.pg_type.as_str();
        let display = common_type_display(kind);
        if kind != other && display != common_type_display(other) {
            return Err(SqlError::data_exception_public(
                "42804",
                format!(
                    "cannot compare dissimilar column types {} and {} at record column {}",
                    display,
                    common_type_display(other),
                    index + 1,
                ),
                None,
            ));
        }
        if matches!(kind, "unknown" | "json" | "xml") {
            return Err(SqlError::undefined_function(format!(
                "could not identify an {} operator for type {display}",
                if equality { "equality" } else { "ordering" },
            )));
        }
        let ordering = match (&left.value, &right.value) {
            (SqlValue::Null, SqlValue::Null) => Ordering::Equal,
            (SqlValue::Null, _) => Ordering::Greater,
            (_, SqlValue::Null) => Ordering::Less,
            (SqlValue::Composite(left), SqlValue::Composite(right)) => {
                if compare_quantified_records(left, &BinaryOperator::Eq, right)? {
                    Ordering::Equal
                } else if equality {
                    return Ok(*op == BinaryOperator::NotEq);
                } else if compare_quantified_records(left, &BinaryOperator::Lt, right)? {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (left, right) => {
                if let Some(family) = pg_comparison_kind(kind, kind) {
                    if compare_values_by_kind(family, kind, kind, left, &BinaryOperator::Eq, right)?
                        == Some(true)
                    {
                        Ordering::Equal
                    } else if equality {
                        return Ok(*op == BinaryOperator::NotEq);
                    } else if compare_values_by_kind(
                        family,
                        kind,
                        kind,
                        left,
                        &BinaryOperator::Lt,
                        right,
                    )? == Some(true)
                    {
                        Ordering::Less
                    } else {
                        Ordering::Greater
                    }
                } else {
                    match value_ordering(left, right) {
                        Some(ordering) => ordering,
                        None if values_equal(left, right) => Ordering::Equal,
                        None if equality => return Ok(*op == BinaryOperator::NotEq),
                        None => {
                            return Err(SqlError::undefined_function(format!(
                                "could not identify an ordering operator for type {display}",
                            )));
                        }
                    }
                }
            }
        };
        if ordering != Ordering::Equal {
            return Ok(comparison_from_ordering(op, ordering));
        }
    }
    if left.fields.len() != right.fields.len() {
        return Err(SqlError::data_exception_public(
            "42804",
            "cannot compare record types with different numbers of columns",
            None,
        ));
    }
    Ok(comparison_from_ordering(op, Ordering::Equal))
}

pub(crate) fn array_like_values(value: &SqlValue) -> Option<Vec<SqlValue>> {
    match value {
        SqlValue::Json(json) if json.is_array() => {
            Some(json.as_array()?.iter().map(json_to_sql_value).collect())
        }
        SqlValue::Json(json) if json.is_object() => json
            .get("$bicdb_array_input")?
            .get("value")?
            .as_array()
            .map(|values| values.iter().map(json_to_sql_value).collect()),
        SqlValue::String(value) => parse_array_literal(value)
            .ok()
            .map(|values| values.iter().map(json_to_sql_value).collect())
            .or_else(|| pg_int_vector_values(value)),
        _ => None,
    }
}

pub(crate) fn eval_access_chain_expr<F>(
    root: &Expr,
    access_chain: &[AccessExpr],
    root_type: Option<&str>,
    mut eval: F,
) -> Result<SqlValue>
where
    F: FnMut(&Expr) -> Result<SqlValue>,
{
    let jsonb_subscript = root_type == Some("jsonb");
    // A value of a known array type whose elements are not themselves JSON:
    // an index subscript that leaves an array behind used fewer subscripts
    // than the array has dimensions, which PostgreSQL answers with NULL.
    let known_scalar_array = root_type.is_some_and(|pg_type| {
        pg_type
            .strip_suffix("[]")
            .is_some_and(|element| !matches!(element, "json" | "jsonb"))
    });
    let mut next_access = 0;
    let mut compound_root = None;
    let mut parts = match root {
        Expr::Identifier(ident) => vec![ident.clone()],
        Expr::CompoundIdentifier(idents) => idents.clone(),
        _ => Vec::new(),
    };
    if !parts.is_empty() {
        while let Some(AccessExpr::Dot(Expr::Identifier(ident))) = access_chain.get(next_access) {
            parts.push(ident.clone());
            next_access += 1;
        }
        if next_access > 0 {
            compound_root = Some(Expr::CompoundIdentifier(parts));
        }
    }

    let mut value = if let Some(root) = compound_root.as_ref() {
        eval(root)?
    } else {
        eval(root)?
    };
    let array_slice_mode = !jsonb_subscript
        && access_chain[next_access..]
            .iter()
            .any(|access| matches!(access, AccessExpr::Subscript(Subscript::Slice { .. })));
    let mut array_subscript_dimension = 0usize;
    for access in &access_chain[next_access..] {
        if let SqlValue::Json(json) = &value {
            if let Some(composite) = pg_composite_from_array_json(json) {
                value = SqlValue::Composite(composite);
            }
        }
        value = match access {
            AccessExpr::Subscript(subscript) => eval_subscript_value(
                value,
                subscript,
                jsonb_subscript,
                array_slice_mode,
                array_subscript_dimension,
                &mut eval,
            )?,
            AccessExpr::Dot(Expr::Identifier(ident)) => match value {
                SqlValue::Null => SqlValue::Null,
                SqlValue::Composite(composite) => composite
                    .field(&ident.value)
                    .cloned()
                    .ok_or_else(|| SqlError::UndefinedColumn {
                        table: composite.type_name.clone(),
                        column: ident.value.clone(),
                    })?,
                SqlValue::Json(json) if json.is_object() => json
                    .get(&ident.value)
                    .map(json_to_sql_value)
                    .unwrap_or(SqlValue::Null),
                other => {
                    return Err(SqlError::Unsupported(format!(
                        "cannot select field {} from non-composite value {}",
                        ident.value,
                        other.to_cell()
                    )));
                }
            },
            AccessExpr::Dot(expr) => {
                return Err(SqlError::Unsupported(format!(
                    "unsupported compound field access .{expr}"
                )));
            }
        };
        if matches!(access, AccessExpr::Subscript(_)) && array_slice_mode {
            array_subscript_dimension += 1;
        }
    }
    if known_scalar_array
        && !array_slice_mode
        && next_access == 0
        && access_chain
            .iter()
            .all(|access| matches!(access, AccessExpr::Subscript(Subscript::Index { .. })))
        && matches!(&value, SqlValue::Json(json) if json.is_array())
    {
        return Ok(SqlValue::Null);
    }
    if let Some(object) = match &value {
        SqlValue::Json(json) => json.as_object(),
        _ => None,
    } {
        if let Some(input) = object
            .get("$bicdb_array_input")
            .and_then(JsonValue::as_object)
        {
            if !array_slice_mode
                && matches!(
                    access_chain.last(),
                    Some(AccessExpr::Subscript(Subscript::Index { .. }))
                )
            {
                return Ok(SqlValue::Null);
            }
            if array_slice_mode {
                if let Some(array) = input.get("value") {
                    return Ok(SqlValue::Json(array.clone().into()));
                }
            }
        }
    }
    Ok(value)
}

/// One `value[index]` step on a non-jsonb value with the index already
/// evaluated: exactly what `eval_access_chain_expr` does for a root followed
/// by a single `Subscript::Index` access (composite conversion, the array
/// subscript, and the array-input-wrapper tail). The bound routine-expression
/// evaluator uses it for `array_var[index]`.
pub(crate) fn eval_single_index_value(
    value: SqlValue,
    subscript: &Subscript,
    index: SqlValue,
) -> Result<SqlValue> {
    let mut value = value;
    if let SqlValue::Json(json) = &value {
        if let Some(composite) = pg_composite_from_array_json(json) {
            value = SqlValue::Composite(composite);
        }
    }
    let value = eval_subscript_value(
        value,
        subscript,
        false,
        false,
        0,
        &mut |_| Ok(index.clone()),
    )?;
    if let Some(object) = match &value {
        SqlValue::Json(json) => json.as_object(),
        _ => None,
    } {
        if object
            .get("$bicdb_array_input")
            .and_then(JsonValue::as_object)
            .is_some()
        {
            return Ok(SqlValue::Null);
        }
    }
    Ok(value)
}

pub(crate) fn eval_subscript_value<F>(
    value: SqlValue,
    subscript: &Subscript,
    jsonb_subscript: bool,
    array_slice_mode: bool,
    array_subscript_dimension: usize,
    eval: &mut F,
) -> Result<SqlValue>
where
    F: FnMut(&Expr) -> Result<SqlValue>,
{
    if matches!(value, SqlValue::Null) {
        return Ok(SqlValue::Null);
    }
    if matches!(value, SqlValue::JsonText(_)) {
        return Err(SqlError::ConstraintViolation {
            sqlstate: "42804",
            message: "cannot subscript type json because it does not support subscripting"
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
    if jsonb_subscript {
        return eval_jsonb_subscript_value(value, subscript, eval);
    }
    if let SqlValue::String(text) = &value {
        if pg_int_vector_values(text).is_none() {
            return eval_string_subscript_value(text, subscript, eval);
        }
    }
    // int2vector and oidvector (`pg_index.indkey`, `indoption`, `proargtypes`)
    // subscript from 0, as their PostgreSQL array lower bound is 0.
    let value = match value {
        SqlValue::String(text) => array_value_with_lower_bounds(
            pg_int_vector_values(&text)
                .expect("non-vector strings returned through string subscripting"),
            vec![0],
        ),
        value => value,
    };
    let Some((array, lower_bounds)) = array_json_parts(&value, "array subscript")? else {
        return Ok(SqlValue::Null);
    };
    let dimensions = array_dimensions(array);
    let dimension = if array_slice_mode {
        array_subscript_dimension
    } else {
        0
    };
    let dimension_length = dimensions.get(dimension).copied().unwrap_or(0);
    let array_lower = i64::from(lower_bounds.get(dimension).copied().unwrap_or(1));
    let array_upper = array_lower + dimension_length as i64 - 1;
    if array_slice_mode && dimension > 0 {
        let (lower, upper) = match subscript {
            Subscript::Index { index } => {
                let index = eval_subscript_bound(eval(index)?)?;
                (index, index)
            }
            Subscript::Slice {
                lower_bound,
                upper_bound,
                stride,
            } => {
                if stride.is_some() {
                    return Err(SqlError::Unsupported(
                        "array slice stride is not supported by PostgreSQL".to_string(),
                    ));
                }
                let lower = lower_bound
                    .as_ref()
                    .map(|expr| eval(expr).and_then(eval_subscript_bound))
                    .transpose()?
                    .unwrap_or(array_lower);
                let upper = upper_bound
                    .as_ref()
                    .map(|expr| eval(expr).and_then(eval_subscript_bound))
                    .transpose()?
                    .unwrap_or(array_upper);
                (lower, upper)
            }
        };
        let start = lower.max(array_lower);
        let end = upper.min(array_upper);
        let mut sliced = array.clone();
        slice_array_json_dimension(
            &mut sliced,
            dimension,
            usize::try_from(start.saturating_sub(array_lower)).unwrap_or(usize::MAX),
            if start > end {
                0
            } else {
                usize::try_from(end - start + 1).unwrap_or(0)
            },
        )?;
        let mut bounds = lower_bounds;
        bounds[dimension] = 1;
        return Ok(array_json_value_with_lower_bounds(sliced, bounds));
    }
    let values = array.as_array().expect("validated array");
    match subscript {
        Subscript::Index { index } if !array_slice_mode => {
            let index = eval_subscript_bound(eval(index)?)?;
            if index < array_lower || index > array_upper {
                return Ok(SqlValue::Null);
            }
            let value = values
                .get((index - array_lower) as usize)
                .map(json_to_sql_value)
                .unwrap_or(SqlValue::Null);
            if matches!(&value, SqlValue::Json(json) if json.is_array()) && lower_bounds.len() > 1 {
                let SqlValue::Json(value) = value else {
                    unreachable!()
                };
                Ok(array_json_value_with_lower_bounds(
                    SqlValue::into_json_value(value),
                    lower_bounds[1..].to_vec(),
                ))
            } else {
                Ok(value)
            }
        }
        Subscript::Index { index } => {
            let index = eval_subscript_bound(eval(index)?)?;
            if index < array_lower || index > array_upper {
                return Ok(SqlValue::Json(JsonValue::Array(Vec::new()).into()));
            }
            let value = values[(index - array_lower) as usize].clone();
            let mut bounds = vec![1];
            bounds.extend_from_slice(&lower_bounds[1..]);
            Ok(array_json_value_with_lower_bounds(
                JsonValue::Array(vec![value]),
                bounds,
            ))
        }
        Subscript::Slice {
            lower_bound,
            upper_bound,
            stride,
        } => {
            let lower = lower_bound
                .as_ref()
                .map(|expr| eval(expr).and_then(eval_subscript_bound))
                .transpose()?
                .unwrap_or(array_lower);
            let upper = upper_bound
                .as_ref()
                .map(|expr| eval(expr).and_then(eval_subscript_bound))
                .transpose()?
                .unwrap_or(array_upper);
            let stride = stride
                .as_ref()
                .map(|expr| eval(expr).and_then(eval_subscript_bound))
                .transpose()?
                .unwrap_or(1);
            if stride < 1 {
                return Err(SqlError::InvalidSql(
                    "array slice stride must be positive".to_string(),
                ));
            }
            let start = lower.max(array_lower);
            let end = upper.min(array_upper);
            if start > end {
                return Ok(SqlValue::Json(JsonValue::Array(Vec::new()).into()));
            }
            let mut sliced = Vec::new();
            let mut idx = start;
            while idx <= end {
                if let Some(value) = values.get((idx - array_lower) as usize) {
                    sliced.push(value.clone());
                }
                idx += stride;
            }
            let mut bounds = vec![1];
            bounds.extend_from_slice(&lower_bounds[1..]);
            Ok(array_json_value_with_lower_bounds(
                JsonValue::Array(sliced),
                bounds,
            ))
        }
    }
}

pub(crate) fn slice_array_json_dimension(
    value: &mut JsonValue,
    dimension: usize,
    start: usize,
    length: usize,
) -> Result<()> {
    let values = value
        .as_array_mut()
        .ok_or_else(|| SqlError::InvalidSql("wrong number of array subscripts".to_string()))?;
    if dimension == 0 {
        let end = start.saturating_add(length).min(values.len());
        *values = if start >= values.len() {
            Vec::new()
        } else {
            values[start..end].to_vec()
        };
        return Ok(());
    }
    for child in values {
        slice_array_json_dimension(child, dimension - 1, start, length)?;
    }
    Ok(())
}

pub(crate) fn eval_jsonb_subscript_value<F>(
    value: SqlValue,
    subscript: &Subscript,
    eval: &mut F,
) -> Result<SqlValue>
where
    F: FnMut(&Expr) -> Result<SqlValue>,
{
    let Subscript::Index { index } = subscript else {
        return Err(SqlError::Unsupported(
            "jsonb does not support array slices".to_string(),
        ));
    };
    let index = eval(index)?;
    let key = match index {
        SqlValue::Null => return Ok(SqlValue::Null),
        SqlValue::String(value) => value,
        value => value.to_cell(),
    };
    let selected = match value {
        SqlValue::Json(json) if json.is_array() => key.parse::<i64>().ok().and_then(|index| {
            let values = json.as_array()?;
            let index = if index < 0 {
                i64::try_from(values.len()).ok()?.checked_add(index)?
            } else {
                index
            };
            usize::try_from(index)
                .ok()
                .and_then(|index| values.get(index))
                .cloned()
        }),
        SqlValue::Json(json) if json.is_object() => json.get(&key).cloned(),
        SqlValue::Json(_) => None,
        value => {
            return Err(SqlError::Unsupported(format!(
                "cannot subscript non-jsonb value {}",
                value.to_cell()
            )));
        }
    };
    Ok(selected.map(SqlValue::json).unwrap_or(SqlValue::Null))
}

pub(crate) fn eval_string_subscript_value<F>(
    value: &str,
    subscript: &Subscript,
    eval: &mut F,
) -> Result<SqlValue>
where
    F: FnMut(&Expr) -> Result<SqlValue>,
{
    match subscript {
        Subscript::Index { index } => {
            let index = eval_subscript_bound(eval(index)?)?;
            if index < 0 {
                return Ok(SqlValue::Null);
            }
            Ok(value
                .chars()
                .nth(index as usize)
                .map(|ch| SqlValue::String(ch.to_string()))
                .unwrap_or(SqlValue::Null))
        }
        Subscript::Slice { .. } => Err(SqlError::Unsupported(
            "string slices are not supported".to_string(),
        )),
    }
}

pub(crate) fn eval_subscript_bound(value: SqlValue) -> Result<i64> {
    sql_value_i64(&value).ok_or_else(|| {
        SqlError::InvalidSql(format!(
            "array subscript must be an integer, got {}",
            value.to_cell()
        ))
    })
}

pub(crate) fn pg_int_vector_values(value: &str) -> Option<Vec<SqlValue>> {
    value
        .split_whitespace()
        .map(|part| part.parse::<i64>().ok().map(SqlValue::Int))
        .collect()
}

pub(crate) fn eval_pg_like_operator(
    left: &SqlValue,
    op: &BinaryOperator,
    right: &SqlValue,
) -> Result<Option<bool>> {
    let (negated, case_insensitive) = match op {
        BinaryOperator::PGLikeMatch => (false, false),
        BinaryOperator::PGILikeMatch => (false, true),
        BinaryOperator::PGNotLikeMatch => (true, false),
        BinaryOperator::PGNotILikeMatch => (true, true),
        _ => unreachable!(),
    };
    eval_like_values(left.clone(), right.clone(), negated, case_insensitive, None)
}

pub(crate) fn eval_pg_pattern_operator(
    left: &SqlValue,
    op: &BinaryOperator,
    right: &SqlValue,
) -> Result<Option<bool>> {
    match op {
        BinaryOperator::PGLikeMatch
        | BinaryOperator::PGILikeMatch
        | BinaryOperator::PGNotLikeMatch
        | BinaryOperator::PGNotILikeMatch => eval_pg_like_operator(left, op, right),
        BinaryOperator::PGRegexMatch
        | BinaryOperator::PGRegexIMatch
        | BinaryOperator::PGRegexNotMatch
        | BinaryOperator::PGRegexNotIMatch => eval_pg_regex_operator(left, op, right),
        _ => unreachable!(),
    }
}

pub(crate) fn eval_pg_regex_operator(
    left: &SqlValue,
    op: &BinaryOperator,
    right: &SqlValue,
) -> Result<Option<bool>> {
    if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
        return Ok(None);
    }
    let (negated, case_insensitive) = match op {
        BinaryOperator::PGRegexMatch => (false, false),
        BinaryOperator::PGRegexIMatch => (false, true),
        BinaryOperator::PGRegexNotMatch => (true, false),
        BinaryOperator::PGRegexNotIMatch => (true, true),
        _ => unreachable!(),
    };
    let pattern = right.to_cell();
    crate::reject_oversized_regex(&pattern)?;
    let matched = match RegexBuilder::new(&pattern)
        .case_insensitive(case_insensitive)
        .size_limit(1 << 20)
        .dfa_size_limit(1 << 20)
        .build()
    {
        Ok(regex) => regex.is_match(&left.to_cell()),
        // Lookaround (valid in PostgreSQL's advanced regular expressions)
        // needs the backtracking engine.
        Err(error) => fancy_regex::RegexBuilder::new(&pattern)
            .case_insensitive(case_insensitive)
            .build()
            .map_err(|_| {
                SqlError::InvalidSql(format!("invalid regular expression {pattern:?}: {error}"))
            })?
            .is_match(&left.to_cell())
            .map_err(|error| {
                SqlError::InvalidSql(format!("regular expression {pattern:?} failed: {error}"))
            })?,
    };
    Ok(Some(if negated { !matched } else { matched }))
}

pub(crate) fn eval_like_values(
    value: SqlValue,
    pattern: SqlValue,
    negated: bool,
    case_insensitive: bool,
    escape_char: Option<&ValueWithSpan>,
) -> Result<Option<bool>> {
    if matches!(value, SqlValue::Null) || matches!(pattern, SqlValue::Null) {
        return Ok(None);
    }
    let escape = match escape_char {
        None => Some('\\'),
        Some(value) => {
            let value = literal_to_value(value)?;
            if matches!(value, SqlValue::Null) {
                return Ok(None);
            }
            let value = value.to_cell();
            if value.chars().count() > 1 {
                return Err(invalid_like_escape());
            }
            value.chars().next()
        }
    };
    let matched = like_matches(
        &value.to_cell(),
        &pattern.to_cell(),
        case_insensitive,
        escape,
    )?;
    Ok(Some(if negated { !matched } else { matched }))
}

pub(crate) fn invalid_like_escape() -> SqlError {
    SqlError::coded(
        "22025",
        "invalid escape string",
        None,
        Some("Escape string must be empty or one character.".to_string()),
    )
}

pub(crate) fn like_matches(
    value: &str,
    pattern: &str,
    case_insensitive: bool,
    escape: Option<char>,
) -> Result<bool> {
    let value = if case_insensitive {
        value.to_lowercase()
    } else {
        value.to_string()
    };
    let pattern = if case_insensitive {
        pattern.to_lowercase()
    } else {
        pattern.to_string()
    };
    let value = value.chars().collect::<Vec<_>>();
    if bicdb_core::like_pattern_ends_with_escape(&pattern, escape) {
        return Err(SqlError::data_exception(
            "22025",
            "LIKE pattern must not end with escape character",
            Some("text".to_string()),
        ));
    }
    let pattern = pattern.chars().collect::<Vec<_>>();
    Ok(like_match_chars(&value, &pattern, escape))
}

pub(crate) use bicdb_core::like_match_chars;

pub(crate) fn value_ordering(left: &SqlValue, right: &SqlValue) -> Option<Ordering> {
    if let (SqlValue::Composite(left), SqlValue::Composite(right)) = (left, right) {
        if left.fields.len() != right.fields.len() {
            return None;
        }
        for (left, right) in left.fields.iter().zip(&right.fields) {
            if values_equal(&left.value, &right.value) {
                continue;
            }
            return value_ordering(&left.value, &right.value);
        }
        return Some(Ordering::Equal);
    }
    if let (SqlValue::Json(left), SqlValue::Json(right)) = (left, right) {
        return Some(jsonb_value_ordering(left, right));
    }
    if let Some((left, right)) = mixed_array_comparison_operands(left, right) {
        return left.compare(&right);
    }
    if let (Some(small_left), Some(small_right)) =
        (small_decimal_value(left), small_decimal_value(right))
    {
        if let Some(ordering) = small_decimal_cmp(small_left, small_right) {
            return Some(ordering);
        }
    }
    if let (Some(Ok(left)), Some(Ok(right))) = (decimal_value(left), decimal_value(right)) {
        return Some(left.cmp(&right));
    }
    match (left, right) {
        (SqlValue::Bool(left), right) => {
            return sql_value_bool(right).map(|right| left.cmp(&right));
        }
        (left, SqlValue::Bool(right)) => {
            return sql_value_bool(left).map(|left| left.cmp(right));
        }
        _ => {}
    }
    if let Some((left, right)) = float_and_numeric(left, right) {
        return Some(postgres_float_ordering(left, right));
    }
    match (left.as_f64(), right.as_f64()) {
        (Some(left), Some(right)) => Some(postgres_float_ordering(left, right)),
        _ => match (left, right) {
            (SqlValue::String(left), SqlValue::String(right)) => Some(left.cmp(right)),
            (SqlValue::Bool(left), SqlValue::Bool(right)) => Some(left.cmp(right)),
            _ => None,
        },
    }
}

pub(crate) fn postgres_float_ordering(left: f64, right: f64) -> Ordering {
    match (left.is_nan(), right.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => left.partial_cmp(&right).unwrap_or(Ordering::Equal),
    }
}

pub(crate) fn has_aggregates(items: &[SelectItem]) -> bool {
    items.iter().any(|item| match item {
        SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
            expr_contains_aggregate(expr)
        }
        _ => false,
    })
}

pub(crate) fn expr_contains_aggregate(expr: &Expr) -> bool {
    match expr {
        Expr::Function(function) if function.over.is_none() && is_aggregate_function(function) => {
            true
        }
        Expr::Function(function) => function_args(function).iter().any(expr_contains_aggregate),
        Expr::BinaryOp { left, right, .. }
        | Expr::IsDistinctFrom(left, right)
        | Expr::IsNotDistinctFrom(left, right) => {
            expr_contains_aggregate(left) || expr_contains_aggregate(right)
        }
        Expr::UnaryOp { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Nested(expr)
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::IsTrue(expr)
        | Expr::IsNotTrue(expr)
        | Expr::IsFalse(expr)
        | Expr::IsNotFalse(expr)
        | Expr::IsUnknown(expr)
        | Expr::IsNotUnknown(expr)
        | Expr::Extract { expr, .. } => expr_contains_aggregate(expr),
        Expr::Position { expr, r#in } => {
            expr_contains_aggregate(expr) || expr_contains_aggregate(r#in)
        }
        Expr::InList { expr, list, .. } => {
            expr_contains_aggregate(expr) || list.iter().any(expr_contains_aggregate)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            expr_contains_aggregate(expr)
                || expr_contains_aggregate(low)
                || expr_contains_aggregate(high)
        }
        Expr::AnyOp { left, right, .. } | Expr::AllOp { left, right, .. } => {
            expr_contains_aggregate(left) || expr_contains_aggregate(right)
        }
        Expr::Like { expr, pattern, .. } | Expr::ILike { expr, pattern, .. } => {
            expr_contains_aggregate(expr) || expr_contains_aggregate(pattern)
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            operand.as_deref().is_some_and(expr_contains_aggregate)
                || conditions.iter().any(|condition| {
                    expr_contains_aggregate(&condition.condition)
                        || expr_contains_aggregate(&condition.result)
                })
                || else_result.as_deref().is_some_and(expr_contains_aggregate)
        }
        Expr::Array(array) => array.elem.iter().any(expr_contains_aggregate),
        Expr::CompoundFieldAccess { root, access_chain } => {
            expr_contains_aggregate(root)
                || access_chain.iter().any(|access| match access {
                    sqlparser::ast::AccessExpr::Dot(expr) => expr_contains_aggregate(expr),
                    sqlparser::ast::AccessExpr::Subscript(subscript) => {
                        subscript_contains_aggregate(subscript)
                    }
                })
        }
        Expr::Interval(interval) => expr_contains_aggregate(&interval.value),
        Expr::Trim {
            trim_what,
            expr,
            trim_characters,
            ..
        } => {
            trim_what.as_deref().is_some_and(expr_contains_aggregate)
                || expr_contains_aggregate(expr)
                || trim_characters
                    .as_deref()
                    .is_some_and(|characters| characters.iter().any(expr_contains_aggregate))
        }
        Expr::JsonAccess { value, .. } => expr_contains_aggregate(value),
        Expr::InSubquery { expr, .. } | Expr::InUnnest { expr, .. } => {
            expr_contains_aggregate(expr)
        }
        Expr::Convert { expr, styles, .. } => {
            expr_contains_aggregate(expr) || styles.iter().any(expr_contains_aggregate)
        }
        Expr::AtTimeZone {
            timestamp,
            time_zone,
        } => expr_contains_aggregate(timestamp) || expr_contains_aggregate(time_zone),
        Expr::Ceil { expr, .. } | Expr::Floor { expr, .. } => expr_contains_aggregate(expr),
        Expr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            expr_contains_aggregate(expr)
                || substring_from
                    .as_deref()
                    .is_some_and(expr_contains_aggregate)
                || substring_for
                    .as_deref()
                    .is_some_and(expr_contains_aggregate)
        }
        Expr::Overlay {
            expr,
            overlay_what,
            overlay_from,
            overlay_for,
        } => {
            expr_contains_aggregate(expr)
                || expr_contains_aggregate(overlay_what)
                || expr_contains_aggregate(overlay_from)
                || overlay_for.as_deref().is_some_and(expr_contains_aggregate)
        }
        Expr::Collate { expr, .. } => expr_contains_aggregate(expr),
        Expr::Prefixed { value, .. } => expr_contains_aggregate(value),
        Expr::Tuple(exprs) => exprs.iter().any(expr_contains_aggregate),
        Expr::Struct { values, .. } => values.iter().any(expr_contains_aggregate),
        Expr::Named { expr, .. } => expr_contains_aggregate(expr),
        Expr::GroupingSets(groups) | Expr::Cube(groups) | Expr::Rollup(groups) => {
            groups.iter().flatten().any(expr_contains_aggregate)
        }
        Expr::OuterJoin(expr) | Expr::Prior(expr) => expr_contains_aggregate(expr),
        Expr::Lambda(lambda) => expr_contains_aggregate(&lambda.body),
        Expr::SimilarTo { expr, pattern, .. } | Expr::RLike { expr, pattern, .. } => {
            expr_contains_aggregate(expr) || expr_contains_aggregate(pattern)
        }
        Expr::Subquery(_)
        | Expr::Exists { .. }
        | Expr::TypedString(_)
        | Expr::Dictionary(_)
        | Expr::Map(_)
        | Expr::MatchAgainst { .. }
        | Expr::Wildcard(_)
        | Expr::QualifiedWildcard(_, _)
        | Expr::MemberOf(_) => false,
        _ => false,
    }
}

pub(crate) fn subscript_contains_aggregate(subscript: &sqlparser::ast::Subscript) -> bool {
    match subscript {
        sqlparser::ast::Subscript::Index { index } => expr_contains_aggregate(index),
        sqlparser::ast::Subscript::Slice {
            lower_bound,
            upper_bound,
            stride,
        } => {
            lower_bound.as_ref().is_some_and(expr_contains_aggregate)
                || upper_bound.as_ref().is_some_and(expr_contains_aggregate)
                || stride.as_ref().is_some_and(expr_contains_aggregate)
        }
    }
}

pub(crate) fn is_aggregate_function(function: &Function) -> bool {
    if is_regression_slope(function) || OrderedSetAggregate::kind_of(function).is_some() {
        return true;
    }
    matches!(
        object_name(&function.name)
            .unwrap_or_default()
            .to_ascii_lowercase()
            .as_str(),
        "count"
            | "sum"
            | "bicdb_exact_sum_units"
            | "avg"
            | "min"
            | "max"
            | "bool_and"
            | "pg_catalog.bool_and"
            | "bool_or"
            | "pg_catalog.bool_or"
            | "every"
            | "pg_catalog.every"
            | "string_agg"
            | "pg_catalog.string_agg"
            | "array_agg"
            | "range_agg"
            | "pg_catalog.range_agg"
            | "range_intersect_agg"
            | "pg_catalog.range_intersect_agg"
            | "xmlagg"
            | "pg_catalog.xmlagg"
            | "json_agg"
            | "pg_catalog.json_agg"
            | "json_agg_strict"
            | "pg_catalog.json_agg_strict"
            | "json_arrayagg"
            | "pg_catalog.json_arrayagg"
            | "json_arrayagg_encoding_error"
            | "pg_catalog.json_arrayagg_encoding_error"
            | "jsonb_agg"
            | "pg_catalog.jsonb_agg"
            | "jsonb_agg_strict"
            | "pg_catalog.jsonb_agg_strict"
            | "json_object_agg"
            | "pg_catalog.json_object_agg"
            | "json_object_agg_strict"
            | "pg_catalog.json_object_agg_strict"
            | "json_object_agg_unique"
            | "pg_catalog.json_object_agg_unique"
            | "json_object_agg_unique_strict"
            | "pg_catalog.json_object_agg_unique_strict"
            | "json_objectagg"
            | "pg_catalog.json_objectagg"
            | "json_objectagg_unique"
            | "pg_catalog.json_objectagg_unique"
            | "json_objectagg_encoding_error"
            | "pg_catalog.json_objectagg_encoding_error"
            | "json_objectagg_unique_encoding_error"
            | "pg_catalog.json_objectagg_unique_encoding_error"
            | "jsonb_object_agg"
            | "pg_catalog.jsonb_object_agg"
            | "jsonb_object_agg_strict"
            | "pg_catalog.jsonb_object_agg_strict"
            | "jsonb_object_agg_unique"
            | "pg_catalog.jsonb_object_agg_unique"
            | "jsonb_object_agg_unique_strict"
            | "pg_catalog.jsonb_object_agg_unique_strict"
    )
}

pub(crate) fn execute_aggregates(
    items: &[SelectItem],
    records: &[Arc<Record>],
    schema: Option<&TableSchema>,
) -> Result<SqlResult> {
    // Aggregates fold over the whole record set; materialize owned records once
    // here so the existing &[Record] aggregate machinery is unchanged.
    let records: Vec<Record> = records
        .iter()
        .map(|record| record.as_ref().clone())
        .collect();
    let mut columns = Vec::new();
    let mut row = Vec::new();

    for item in items {
        let (expr, alias) = match item {
            SelectItem::UnnamedExpr(expr) => (expr, None),
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias.value.clone())),
            other => {
                return Err(SqlError::Unsupported(format!(
                    "aggregate SELECT cannot mix unsupported projection {other}"
                )));
            }
        };
        columns.push(alias.unwrap_or_else(|| aggregate_column_name(expr, schema)));
        row.push(eval_record_aggregate_expr(&records, expr, schema)?);
    }

    let column_types = aggregate_projection_column_types(items, schema);
    validate_integer_result_types(
        SqlResult::new(columns, vec![row]).with_column_types(column_types),
    )
}

pub(crate) fn eval_record_aggregate_expr(
    records: &[Record],
    expr: &Expr,
    schema: Option<&TableSchema>,
) -> Result<SqlValue> {
    let key = crate::aggregate_evaluation::GroupKey(
        0,
        records.as_ptr() as usize,
        records.len(),
        schema.map_or(0, |schema| schema as *const TableSchema as usize),
    );
    crate::aggregate_evaluation::evaluate(key, expr, |expr| {
        eval_record_aggregate_expr_inner(records, expr, schema)
    })
}

fn eval_record_aggregate_expr_inner(
    records: &[Record],
    expr: &Expr,
    schema: Option<&TableSchema>,
) -> Result<SqlValue> {
    match expr {
        Expr::Function(function) if is_aggregate_function(function) => {
            Aggregate::from_function(function, schema)?.evaluate(records)
        }
        Expr::Function(function) => eval_record_aggregate_function_value(records, function, schema),
        Expr::Value(value) => literal_to_value(value),
        Expr::TypedString(value) => typed_string_to_value(value),
        Expr::BinaryOp { left, op, right } => eval_binary_expr_value(
            left,
            op,
            right,
            eval_record_aggregate_expr(records, left, schema)?,
            eval_record_aggregate_expr(records, right, schema)?,
            schema,
        ),
        Expr::Cast {
            expr, data_type, ..
        } => cast_expr_value(
            eval_record_aggregate_expr(records, expr, schema)?,
            expr,
            data_type,
            schema,
        ),
        Expr::Position { expr, r#in } => eval_position_typed_value(
            eval_record_aggregate_expr(records, expr, schema)?,
            eval_record_aggregate_expr(records, r#in, schema)?,
            [
                projected_expr_pg_type(expr, schema).as_deref(),
                projected_expr_pg_type(r#in, schema).as_deref(),
            ],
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
            |expr| eval_record_aggregate_expr(records, expr, schema),
            projected_expr_pg_type(expr, schema).as_deref() == Some("bytea"),
        ),
        Expr::Extract { field, expr, .. } => {
            eval_extract_value(field, eval_record_aggregate_expr(records, expr, schema)?)
        }
        Expr::Array(array) => sql_array_value(
            array
                .elem
                .iter()
                .map(|expr| eval_record_aggregate_expr(records, expr, schema))
                .collect::<Result<Vec<_>>>()?,
        ),
        Expr::CompoundFieldAccess { root, access_chain } => eval_access_chain_expr(
            root,
            access_chain,
            projected_expr_pg_type(root, schema).as_deref(),
            |expr| eval_record_aggregate_expr(records, expr, schema),
        ),
        Expr::Interval(interval) => interval_literal_value(interval, |expr| {
            eval_record_aggregate_expr(records, expr, schema)
        }),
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
            |expr| eval_record_aggregate_expr(records, expr, schema),
        ),
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => eval_record_aggregate_case(
            records,
            operand.as_deref(),
            conditions,
            else_result.as_deref(),
            schema,
        ),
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
        | Expr::IsNotUnknown(_) => eval_record_aggregate_truth(records, expr, schema)
            .map(|value| value.map(SqlValue::Bool).unwrap_or(SqlValue::Null)),
        Expr::Nested(expr) => eval_record_aggregate_expr(records, expr, schema),
        Expr::Collate { expr, .. } => eval_record_aggregate_expr(records, expr, schema),
        Expr::UnaryOp { op, expr } if op.to_string().eq_ignore_ascii_case("NOT") => {
            eval_record_aggregate_truth(records, expr, schema)
                .map(sql_not)
                .map(|value| value.map(SqlValue::Bool).unwrap_or(SqlValue::Null))
        }
        Expr::UnaryOp { op, expr } if op.to_string() == "-" => eval_unary_minus_expr_value(
            expr,
            eval_record_aggregate_expr(records, expr, schema)?,
            schema,
        ),
        Expr::UnaryOp { op, expr } if op.to_string() == "+" => eval_unary_plus_expr_value(
            expr,
            eval_record_aggregate_expr(records, expr, schema)?,
            schema,
        ),
        Expr::UnaryOp { op, expr } if is_builtin_prefix_operator(op) => {
            eval_unary_bit_not_expr_value(
                op,
                expr,
                eval_record_aggregate_expr(records, expr, schema)?,
                schema,
            )
        }
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => Err(SqlError::Unsupported(
            "aggregate SELECT cannot mix raw fields and aggregates without GROUP BY".to_string(),
        )),
        other => Err(SqlError::Unsupported(format!(
            "unsupported aggregate expression {other}"
        ))),
    }
}

pub(crate) fn eval_record_aggregate_function_value(
    records: &[Record],
    function: &Function,
    schema: Option<&TableSchema>,
) -> Result<SqlValue> {
    let name = object_name(&function.name)?.to_ascii_lowercase();
    let arg_exprs = borrowed_function_args(function);
    if matches!(name.as_str(), "coalesce" | "pg_catalog.coalesce") {
        let types = arg_exprs
            .iter()
            .map(|arg| projected_expr_pg_type(arg, schema))
            .collect::<Vec<_>>();
        let common_type = select_common_builtin_projected_type(&types);
        for arg in &arg_exprs {
            let value = eval_record_aggregate_expr(records, arg, schema)?;
            if !matches!(value, SqlValue::Null) {
                return coerce_common_json_value(value, common_type.as_deref());
            }
        }
        return Ok(SqlValue::Null);
    }
    let args = arg_exprs
        .iter()
        .map(|arg| eval_record_aggregate_expr(records, arg, schema))
        .collect::<Result<Vec<_>>>()?;
    let arg_types = arg_exprs
        .iter()
        .map(|arg| projected_expr_pg_type(arg, schema))
        .collect::<Vec<_>>();
    if matches!(name.as_str(), "pg_typeof" | "pg_catalog.pg_typeof") {
        return Ok(pg_typeof_result(
            arg_types.first().and_then(Option::as_ref),
            args.first(),
        ));
    }
    if let Some(value) = eval_network_function_value(&name, &args, &arg_types)? {
        return Ok(value);
    }
    if let Some(value) = eval_json_function_call_value(function, &args, &arg_types)? {
        return Ok(value);
    }
    if let Some(value) = crate::eval_xml_function_value(&name, &args, Some(&arg_types))? {
        return Ok(value);
    }
    if let Some(value) = eval_fts_function_value(&name, &args, Some(&arg_types))? {
        return Ok(value);
    }
    if let Some(value) = eval_catalog_function_value(&name, &args) {
        return Ok(value);
    }
    if let Some(value) = eval_compatibility_function_value(&name, &args, Some(&arg_types))? {
        return Ok(value);
    }
    if let Some(value) = eval_spatial_function_value(&name, &args, &arg_types)? {
        return Ok(value);
    }
    Err(SqlError::Unsupported(format!(
        "function {} is not supported in aggregate projection",
        function.name
    )))
}

pub(crate) fn eval_record_aggregate_case(
    records: &[Record],
    operand: Option<&Expr>,
    conditions: &[sqlparser::ast::CaseWhen],
    else_result: Option<&Expr>,
    schema: Option<&TableSchema>,
) -> Result<SqlValue> {
    let operand_value = operand
        .map(|expr| eval_record_aggregate_expr(records, expr, schema))
        .transpose()?;
    for condition in conditions {
        let matched = if let Some(operand_value) = &operand_value {
            values_equal(
                operand_value,
                &eval_record_aggregate_expr(records, &condition.condition, schema)?,
            )
        } else {
            eval_record_aggregate_truth(records, &condition.condition, schema)?.unwrap_or(false)
        };
        if matched {
            return eval_record_aggregate_expr(records, &condition.result, schema);
        }
    }
    else_result
        .map(|expr| eval_record_aggregate_expr(records, expr, schema))
        .unwrap_or(Ok(SqlValue::Null))
}

pub(crate) fn eval_record_aggregate_truth(
    records: &[Record],
    expr: &Expr,
    schema: Option<&TableSchema>,
) -> Result<Option<bool>> {
    match expr {
        Expr::BinaryOp { left, op, right } => match op {
            BinaryOperator::And => Ok(sql_and(
                eval_record_aggregate_truth(records, left, schema)?,
                eval_record_aggregate_truth(records, right, schema)?,
            )),
            BinaryOperator::Or => Ok(sql_or(
                eval_record_aggregate_truth(records, left, schema)?,
                eval_record_aggregate_truth(records, right, schema)?,
            )),
            BinaryOperator::Eq
            | BinaryOperator::NotEq
            | BinaryOperator::Gt
            | BinaryOperator::GtEq
            | BinaryOperator::Lt
            | BinaryOperator::LtEq => compare_values(
                &eval_record_aggregate_expr(records, left, schema)?,
                op,
                &eval_record_aggregate_expr(records, right, schema)?,
            ),
            BinaryOperator::PGLikeMatch
            | BinaryOperator::PGILikeMatch
            | BinaryOperator::PGNotLikeMatch
            | BinaryOperator::PGNotILikeMatch
            | BinaryOperator::PGRegexMatch
            | BinaryOperator::PGRegexIMatch
            | BinaryOperator::PGRegexNotMatch
            | BinaryOperator::PGRegexNotIMatch => eval_pg_pattern_operator(
                &eval_record_aggregate_expr(records, left, schema)?,
                op,
                &eval_record_aggregate_expr(records, right, schema)?,
            ),
            BinaryOperator::AtArrow | BinaryOperator::ArrowAt => eval_containment_truth(
                eval_record_aggregate_expr(records, left, schema)?,
                op,
                eval_record_aggregate_expr(records, right, schema)?,
            ),
            _ => eval_record_aggregate_expr(records, expr, schema).and_then(sql_value_truth),
        },
        Expr::InList {
            expr,
            list,
            negated,
        } => eval_in_list_truth(
            eval_record_aggregate_expr(records, expr, schema)?,
            list.iter()
                .map(|expr| eval_record_aggregate_expr(records, expr, schema))
                .collect::<Result<Vec<_>>>()?,
            *negated,
        ),
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => eval_between_expr_truth(
            [expr, low, high],
            *negated,
            schema,
            None,
            false,
            |operand| eval_record_aggregate_expr(records, operand, schema),
        ),
        Expr::AnyOp {
            left,
            compare_op,
            right,
            ..
        } => eval_quantified_truth(
            eval_record_aggregate_expr(records, left, schema)?,
            compare_op,
            eval_record_aggregate_expr(records, right, schema)?,
            false,
        ),
        Expr::AllOp {
            left,
            compare_op,
            right,
        } => eval_quantified_truth(
            eval_record_aggregate_expr(records, left, schema)?,
            compare_op,
            eval_record_aggregate_expr(records, right, schema)?,
            true,
        ),
        Expr::IsNull(expr) => Ok(Some(value_is_null_predicate(&eval_record_aggregate_expr(
            records, expr, schema,
        )?))),
        Expr::IsNotNull(expr) => Ok(Some(value_is_not_null_predicate(
            &eval_record_aggregate_expr(records, expr, schema)?,
        ))),
        Expr::IsDistinctFrom(left, right) => Ok(Some(!values_not_distinct(
            &eval_record_aggregate_expr(records, left, schema)?,
            &eval_record_aggregate_expr(records, right, schema)?,
        ))),
        Expr::IsNotDistinctFrom(left, right) => Ok(Some(values_not_distinct(
            &eval_record_aggregate_expr(records, left, schema)?,
            &eval_record_aggregate_expr(records, right, schema)?,
        ))),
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
                eval_record_aggregate_expr(records, expr, schema)?,
                eval_record_aggregate_expr(records, pattern, schema)?,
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
                eval_record_aggregate_expr(records, expr, schema)?,
                eval_record_aggregate_expr(records, pattern, schema)?,
                *negated,
                true,
                escape_char.as_ref(),
            )
        }
        Expr::SimilarTo { .. } => Err(SqlError::Unsupported(
            "SIMILAR TO is not supported".to_string(),
        )),
        Expr::IsTrue(expr) => Ok(Some(matches!(
            eval_record_aggregate_truth(records, expr, schema)?,
            Some(true)
        ))),
        Expr::IsNotTrue(expr) => Ok(Some(!matches!(
            eval_record_aggregate_truth(records, expr, schema)?,
            Some(true)
        ))),
        Expr::IsFalse(expr) => Ok(Some(matches!(
            eval_record_aggregate_truth(records, expr, schema)?,
            Some(false)
        ))),
        Expr::IsNotFalse(expr) => Ok(Some(!matches!(
            eval_record_aggregate_truth(records, expr, schema)?,
            Some(false)
        ))),
        Expr::IsUnknown(expr) => Ok(Some(
            eval_record_aggregate_truth(records, expr, schema)?.is_none(),
        )),
        Expr::IsNotUnknown(expr) => Ok(Some(
            eval_record_aggregate_truth(records, expr, schema)?.is_some(),
        )),
        Expr::UnaryOp { op, expr } if op.to_string().eq_ignore_ascii_case("NOT") => {
            Ok(sql_not(eval_record_aggregate_truth(records, expr, schema)?))
        }
        Expr::Nested(expr) => eval_record_aggregate_truth(records, expr, schema),
        _ => eval_record_aggregate_expr(records, expr, schema).and_then(sql_value_truth),
    }
}

pub(crate) fn aggregate_from_expr<'a>(
    expr: &'a Expr,
    schema: Option<&TableSchema>,
) -> Result<(Aggregate, Option<&'a DataType>)> {
    match expr {
        Expr::Function(function) => Ok((Aggregate::from_function(function, schema)?, None)),
        Expr::Cast {
            expr, data_type, ..
        } => {
            let (aggregate, _) = aggregate_from_expr(expr, schema)?;
            Ok((aggregate, Some(data_type)))
        }
        Expr::Nested(expr) => aggregate_from_expr(expr, schema),
        _ => Err(SqlError::Unsupported(
            "aggregate SELECT cannot mix raw fields and aggregates".to_string(),
        )),
    }
}

#[cfg(test)]
mod small_decimal_tests {
    use super::*;

    const SAMPLES: &[&str] = &[
        "0",
        "1",
        "-1",
        "0.00",
        "-0.00",
        "12.50",
        "-12.50",
        "0.05",
        "-0.05",
        "007",
        "007.50",
        "999999999999999999",
        "123456789012.345678",
        "3.14159",
        "100",
        "1.0",
        "1.00",
        "2.5",
        "4500.00",
        "0.0001",
        "-99999.99",
    ];

    #[test]
    fn fast_parse_agrees_with_pg_numeric() {
        for text in SAMPLES {
            let fast = small_decimal_text(text).expect(text);
            let slow = parse_decimal(text).expect(text);
            assert_eq!(BigInt::from(fast.mantissa), slow.mantissa, "{text}");
            assert_eq!(fast.scale, slow.scale, "{text}");
            assert_eq!(small_decimal_format(fast), slow.format(), "{text}");
        }
        for text in [
            "",
            "-",
            ".",
            "1.",
            ".5",
            "+1",
            " 1",
            "1 ",
            "1e3",
            "NaN",
            "abc",
            "1.2.3",
            "--1",
            "1234567890123456789",
            "1234567890.123456789",
        ] {
            assert!(
                small_decimal_text(text).is_none(),
                "{text:?} must fall back"
            );
        }
    }

    #[test]
    fn fast_arithmetic_and_ordering_agree_with_bigint() {
        for left in SAMPLES {
            for right in SAMPLES {
                let (l, r) = (
                    small_decimal_text(left).unwrap(),
                    small_decimal_text(right).unwrap(),
                );
                let (sl, sr) = (parse_decimal(left).unwrap(), parse_decimal(right).unwrap());
                assert_eq!(
                    small_decimal_cmp(l, r),
                    Some(sl.cmp(&sr)),
                    "{left} vs {right}"
                );
                for op in [
                    BinaryOperator::Plus,
                    BinaryOperator::Minus,
                    BinaryOperator::Multiply,
                ] {
                    let fast = small_decimal_arithmetic(l, &op, r).expect("in budget");
                    let slow = eval_decimal_arithmetic(
                        parse_decimal(left).unwrap(),
                        &op,
                        parse_decimal(right).unwrap(),
                    )
                    .unwrap();
                    assert_eq!(fast, slow, "{left} {op:?} {right}");
                }
                assert!(small_decimal_arithmetic(l, &BinaryOperator::Divide, r).is_none());
            }
        }
    }

    #[test]
    fn plausibility_prefilter_never_rejects_valid_numeric_text() {
        for text in [
            "1", " 1", "+1", "-1", ".5", "NaN", "nan", "Infinity", "-inf", "1e5",
        ] {
            assert!(numeric_text_plausible(text), "{text:?}");
        }
        assert!(!numeric_text_plausible("BARBAR"));
        assert!(!numeric_text_plausible(""));
        assert!(!numeric_text_plausible("x1"));
    }
}

/// `date ± integer` when the operand types did not reach evaluation (bound
/// projections over CTE, derived-table or table columns): a date-only text
/// plus or minus an integer is a day offset, as PostgreSQL's `date + int4`.
fn eval_untyped_date_day_arithmetic(
    left: &SqlValue,
    op: &BinaryOperator,
    right: &SqlValue,
) -> Result<Option<SqlValue>> {
    let is_date = |text: &str| {
        let text = text.trim();
        !text.contains(':')
            && !text.contains(' ')
            && !text.contains('T')
            && PgDate::from_postgres_text(text).is_ok()
    };
    match (left, op, right) {
        (
            SqlValue::String(date),
            BinaryOperator::Plus | BinaryOperator::Minus,
            SqlValue::Int(_),
        ) if is_date(date) => {
            eval_typed_date_arithmetic(left, op, right, Some("date"), Some("int4"))
        }
        (SqlValue::Int(_), BinaryOperator::Plus, SqlValue::String(date)) if is_date(date) => {
            eval_typed_date_arithmetic(left, op, right, Some("int4"), Some("date"))
        }
        _ => Ok(None),
    }
}

#[cfg(test)]
mod between_type_tests {
    use super::*;

    #[test]
    fn anonymous_block_inference_does_not_parse_or_execute_its_body() {
        let root = tempfile::tempdir().unwrap();
        let db = BicDb::open(root.path()).unwrap();
        let sql = "/* anonymous */ DO $$DECLARE n INTEGER; BEGIN n:=$1; END$$";
        assert!(infer_parameter_types(&db, sql).unwrap().is_empty());
        assert!(infer_query_result_columns(&db, sql).unwrap().is_none());
        assert!(infer_parameter_types(&db, "DO $$BEGIN NULL; END$$; SELECT $1").is_err());
        assert!(infer_parameter_types(&db, "DO $$BEGIN NULL; END$$ garbage").is_err());
    }

    #[test]
    fn sql_between_repeats_the_value_and_skips_an_unneeded_upper_bound() {
        let root = tempfile::tempdir().unwrap();
        let mut db = BicDb::open(root.path()).unwrap();
        let mut session = SqlSession::new(&mut db);
        for (name, expression, expected, calls) in [
            ("be_equal", "nextval('be_equal') BETWEEN 1 AND 1", false, 2),
            (
                "be_short",
                "nextval('be_short') BETWEEN 5 AND nextval('be_short')+100",
                false,
                1,
            ),
            (
                "be_order",
                "nextval('be_order') BETWEEN nextval('be_order')-2 AND nextval('be_order')",
                true,
                4,
            ),
            (
                "be_tuple",
                "(nextval('be_tuple'),0) BETWEEN (1,0) AND (1,0)",
                false,
                2,
            ),
        ] {
            session
                .execute(&format!("CREATE SEQUENCE {name} START WITH 1"))
                .unwrap();
            assert_eq!(
                session
                    .execute(&format!("SELECT {expression}"))
                    .unwrap()
                    .rows[0][0],
                SqlValue::Bool(expected),
                "{name}"
            );
            assert_eq!(
                session
                    .execute(&format!("SELECT currval('{name}')"))
                    .unwrap()
                    .rows[0][0],
                SqlValue::Int(calls),
                "{name}"
            );
        }
    }

    #[test]
    fn between_keeps_timestamp_boundaries_text_and_null_logic() {
        let root = tempfile::tempdir().unwrap();
        let mut db = BicDb::open(root.path()).unwrap();
        let mut session = SqlSession::new(&mut db);
        for (sql, expected) in [
            ("SELECT TIMESTAMP '2026-11-01 00:00:00' BETWEEN '2026-11-01 00:00:00.0' AND '2026-11-30 00:00:00.0'", SqlValue::Bool(true)),
            ("SELECT date_trunc('day',TIMESTAMP '2026-11-01 13:14:15.123456') BETWEEN '2026-11-01 00:00:00.000000' AND '2026-11-30 00:00:00.0'", SqlValue::Bool(true)),
            ("SELECT CAST('2026-11-01 00:00:00' AS TEXT) BETWEEN '2026-11-01 00:00:00.0' AND '2026-11-30 00:00:00.0'", SqlValue::Bool(false)),
            ("SELECT TIMESTAMP '2026-11-01' NOT BETWEEN '2026-11-01 00:00:00.0' AND '2026-11-30 00:00:00.0'", SqlValue::Bool(false)),
            ("SELECT 5 BETWEEN NULL AND 3", SqlValue::Bool(false)),
            ("SELECT 5 BETWEEN NULL AND 8", SqlValue::Null),
            ("SELECT 5 NOT BETWEEN NULL AND 3", SqlValue::Bool(true)),
        ] {
            assert_eq!(session.execute(sql).unwrap().rows[0][0], expected, "{sql}");
        }
        session.execute("CREATE TABLE boundary_values(id INTEGER PRIMARY KEY, happened TIMESTAMP(6), label TEXT)").unwrap();
        session.execute("INSERT INTO boundary_values VALUES (1,TIMESTAMP '2026-11-01','2026-11-01 00:00:00'),(2,TIMESTAMP '2026-11-04','2026-11-04 00:00:00')").unwrap();
        let result = session.execute("SELECT id FROM boundary_values WHERE happened BETWEEN '2026-11-01 00:00:00.0' AND '2026-11-30 00:00:00.0' ORDER BY id").unwrap();
        assert_eq!(
            result.rows,
            vec![vec![SqlValue::Int(1)], vec![SqlValue::Int(2)]]
        );
        let result = session.execute("SELECT id FROM boundary_values WHERE label BETWEEN '2026-11-01 00:00:00.0' AND '2026-11-30 00:00:00.0' ORDER BY id").unwrap();
        assert_eq!(result.rows, vec![vec![SqlValue::Int(2)]]);
        drop(session);
        drop(db);
        let oracle_root = tempfile::tempdir().unwrap();
        let mut db = BicDb::open(oracle_root.path()).unwrap();
        oracle::ensure_database_profile(&mut db, oracle::ORACLE_PREVIEW_PROFILE).unwrap();
        for source in [
            "CREATE SEQUENCE boundary_sequence START WITH 1",
            "CREATE FUNCTION boundary_counter RETURN INTEGER IS BEGIN IF boundary_sequence.NEXTVAL BETWEEN 1 AND 1 THEN RETURN 1; ELSE RETURN 0; END IF; END;",
        ] {
            let sql = oracle::lower_session_sql(&db, source, oracle::ORACLE_PREVIEW_PROFILE, None, "bicdb").unwrap();
            SqlSession::new(&mut db).execute(&sql).unwrap();
        }
        let queries = [
            "SELECT boundary_counter() FROM DUAL",
            "SELECT boundary_sequence.CURRVAL FROM DUAL",
        ]
        .map(|source| {
            oracle::lower_session_sql(&db, source, oracle::ORACLE_PREVIEW_PROFILE, None, "bicdb")
                .unwrap()
        });
        let mut session = SqlSession::new(&mut db);
        for sql in queries {
            assert_eq!(session.execute(&sql).unwrap().rows[0][0].to_cell(), "1");
        }
        // A native routine keeps PostgreSQL evaluation even in a database
        // provisioned with Oracle metadata. The stored language decides.
        session
            .execute("CREATE SEQUENCE native_frame_sequence START WITH 1")
            .unwrap();
        session.execute("CREATE FUNCTION native_frame_between() RETURNS INTEGER LANGUAGE plpgsql AS $$BEGIN IF nextval('native_frame_sequence') BETWEEN 1 AND 1 THEN RETURN 1; ELSE RETURN 0; END IF; END$$").unwrap();
        assert_eq!(
            session
                .execute("SELECT native_frame_between()")
                .unwrap()
                .rows[0][0],
            SqlValue::Int(0)
        );
        assert_eq!(
            session
                .execute("SELECT currval('native_frame_sequence')")
                .unwrap()
                .rows[0][0],
            SqlValue::Int(2)
        );
    }
}

/// How PostgreSQL compares two operands of the given (resolved) types:
/// the operator its resolution rules pick and the conversions that apply
/// to each side. `None` for type pairs this table does not cover; callers
/// keep their own handling for those.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PgComparisonKind {
    /// Integer with integer (any width): exact integer comparison.
    Integer,
    /// NUMERIC with NUMERIC or an integer: exact decimal comparison.
    Numeric,
    /// A float with any number: both sides as float8, NaN equal to itself
    /// and above every other value.
    Float,
    /// date / timestamp / timestamptz: both sides promoted to the wider type
    /// (timestamptz in the session time zone).
    Temporal,
    /// character(n) with character(n) or varchar: trailing blanks are
    /// insignificant on both sides.
    Bpchar,
    /// character(n) with text: the character side loses its trailing blanks
    /// (the bpchar-to-text cast) and the comparison is text's.
    BpcharText {
        left_bpchar: bool,
    },
    /// A name operand and a name or unknown literal use the name input limit.
    Name,
    CatalogVector,
    /// text / varchar / name with one another: plain text comparison.
    Text,
    Bool,
}

pub(crate) fn pg_comparison_kind(left: &str, right: &str) -> Option<PgComparisonKind> {
    if left == "name" && right == "name" {
        return Some(PgComparisonKind::Name);
    }
    if left == right && matches!(left, "oidvector" | "int2vector") {
        return Some(PgComparisonKind::CatalogVector);
    }
    #[derive(PartialEq)]
    enum Class {
        Int,
        Numeric,
        Float,
        Temporal,
        Bpchar,
        Varchar,
        Text,
        Bool,
    }
    fn class(pg_type: &str) -> Option<Class> {
        Some(match pg_type {
            "int2" | "smallint" | "int4" | "int" | "integer" | "int8" | "bigint" => Class::Int,
            "numeric" | "decimal" => Class::Numeric,
            "float4" | "real" | "float8" | "double precision" => Class::Float,
            "date" | "timestamp" | "timestamptz" => Class::Temporal,
            // Canonical `char` names PostgreSQL's internal one-byte type;
            // SQL CHAR(n) has already normalized to bpchar.
            "bpchar" | "character" => Class::Bpchar,
            "varchar" | "character varying" => Class::Varchar,
            "text" | "name" => Class::Text,
            "bool" | "boolean" => Class::Bool,
            _ => return None,
        })
    }
    use PgComparisonKind as Kind;
    let (left, right) = (class(left)?, class(right)?);
    Some(match (&left, &right) {
        (Class::Int, Class::Int) => Kind::Integer,
        (Class::Numeric, Class::Int | Class::Numeric) | (Class::Int, Class::Numeric) => {
            Kind::Numeric
        }
        (Class::Float, Class::Int | Class::Numeric | Class::Float)
        | (Class::Int | Class::Numeric, Class::Float) => Kind::Float,
        (Class::Temporal, Class::Temporal) => Kind::Temporal,
        (Class::Bpchar, Class::Bpchar | Class::Varchar) | (Class::Varchar, Class::Bpchar) => {
            Kind::Bpchar
        }
        (Class::Bpchar, Class::Text) => Kind::BpcharText { left_bpchar: true },
        (Class::Text, Class::Bpchar) => Kind::BpcharText { left_bpchar: false },
        (Class::Varchar | Class::Text, Class::Varchar | Class::Text) => Kind::Text,
        (Class::Bool, Class::Bool) => Kind::Bool,
        _ => return None,
    })
}

/// A float8 operand value: integers and decimal text widen, `NaN` and the
/// infinities in any spelling PostgreSQL accepts.
fn comparison_float_value(value: &SqlValue) -> Result<f64> {
    match value {
        SqlValue::Int(value) => Ok(*value as f64),
        SqlValue::Float(value) => Ok(*value),
        SqlValue::String(text) => {
            let trimmed = text.trim();
            match trimmed.to_ascii_lowercase().as_str() {
                "nan" => Ok(f64::NAN),
                "infinity" | "+infinity" | "inf" | "+inf" => Ok(f64::INFINITY),
                "-infinity" | "-inf" => Ok(f64::NEG_INFINITY),
                _ => trimmed.parse::<f64>().map_err(|_| {
                    SqlError::invalid_text_representation("double precision", format!("\"{text}\""))
                }),
            }
        }
        other => sql_value_f64(other).ok_or_else(|| {
            SqlError::invalid_text_representation(
                "double precision",
                format!("\"{}\"", other.to_cell()),
            )
        }),
    }
}

/// PostgreSQL's float8 ordering: NaN equals NaN and sorts above every
/// other value; -0 equals 0.
fn float8_ordering(left: f64, right: f64) -> Ordering {
    match (left.is_nan(), right.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => left.partial_cmp(&right).unwrap_or(Ordering::Equal),
    }
}

fn comparison_text(value: &SqlValue) -> std::borrow::Cow<'_, str> {
    match value {
        SqlValue::String(text) => std::borrow::Cow::Borrowed(text.as_str()),
        other => std::borrow::Cow::Owned(other.to_cell()),
    }
}

/// Compare two non-NULL-checked values under `kind`, with SQL NULL
/// semantics. `left_type`/`right_type` are the operands' resolved types
/// (needed for the temporal promotion).
pub(crate) fn compare_values_by_kind(
    kind: PgComparisonKind,
    left_type: &str,
    right_type: &str,
    left: &SqlValue,
    op: &BinaryOperator,
    right: &SqlValue,
) -> Result<Option<bool>> {
    if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
        return Ok(None);
    }
    use PgComparisonKind as Kind;
    let ordering = match kind {
        Kind::Integer => match (left, right) {
            (SqlValue::Int(left), SqlValue::Int(right)) => left.cmp(right),
            _ => pg_typed_compare("numeric", left, right)?,
        },
        Kind::Numeric => pg_typed_compare("numeric", left, right)?,
        Kind::Float => {
            // A float4 operand (an untyped literal resolved to float4
            // included) holds its float4 value; float48 comparisons widen it.
            let value = |value: &SqlValue, pg_type: &str| -> Result<f64> {
                let number = comparison_float_value(value)?;
                Ok(if matches!(pg_type, "float4" | "real") {
                    f64::from(number as f32)
                } else {
                    number
                })
            };
            float8_ordering(value(left, left_type)?, value(right, right_type)?)
        }
        Kind::Temporal => {
            return compare_temporal_values(Some(left_type), Some(right_type), left, op, right)
                .map(|truth| truth.flatten());
        }
        Kind::Bpchar => {
            let left = comparison_text(left);
            let right = comparison_text(right);
            left.trim_end_matches(' ').cmp(right.trim_end_matches(' '))
        }
        Kind::BpcharText { left_bpchar } => {
            let left_text = comparison_text(left);
            let right_text = comparison_text(right);
            let (left_text, right_text) = if left_bpchar {
                (left_text.trim_end_matches(' '), right_text.as_ref())
            } else {
                (left_text.as_ref(), right_text.trim_end_matches(' '))
            };
            left_text.cmp(right_text)
        }
        Kind::Name => pg_typed_compare("name", left, right)?,
        Kind::CatalogVector => pg_typed_compare(left_type, left, right)?,
        Kind::Text => comparison_text(left).cmp(&comparison_text(right)),
        Kind::Bool => match (left, right) {
            (SqlValue::Bool(left), SqlValue::Bool(right)) => left.cmp(right),
            _ => return compare_values(left, op, right),
        },
    };
    Ok(Some(comparison_from_ordering(op, ordering)))
}

/// Catalog display names returned by pg_typeof and the integral values of
/// regtype casts represent the same OID. Preserve the name at the result
/// boundary while comparing two resolved built-in regtype operands by OID.
pub(crate) fn compare_builtin_regtype_values(
    left: &SqlValue,
    op: &BinaryOperator,
    right: &SqlValue,
) -> Option<Option<bool>> {
    if !matches!(
        op,
        BinaryOperator::Eq
            | BinaryOperator::NotEq
            | BinaryOperator::Lt
            | BinaryOperator::LtEq
            | BinaryOperator::Gt
            | BinaryOperator::GtEq
    ) {
        return None;
    }
    if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
        return Some(None);
    }
    let oid = |value: &SqlValue| {
        sql_value_i64(value).or_else(|| {
            pg_type_regtype_name(&value.to_cell()).map(|canonical| pg_type_oid(&canonical))
        })
    };
    let order = oid(left)?.cmp(&oid(right)?);
    Some(Some(comparison_from_ordering(op, order)))
}

/// `compare_values_by_kind` when both operand types are resolved and the
/// pair is one `pg_comparison_kind` covers; `None` otherwise.
pub(crate) fn compare_values_by_pg_types(
    left_type: Option<&str>,
    right_type: Option<&str>,
    left: &SqlValue,
    op: &BinaryOperator,
    right: &SqlValue,
) -> Result<Option<Option<bool>>> {
    if left_type == Some("money") && right_type == Some("money") && !oracle::simple_case::enabled()
    {
        if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
            return Ok(Some(None));
        }
        return Ok(Some(Some(comparison_from_ordering(
            op,
            money_cents(left)?.cmp(&money_cents(right)?),
        ))));
    }
    if left_type == Some("regtype") && right_type == Some("regtype") {
        return Ok(compare_builtin_regtype_values(left, op, right));
    }
    if matches!(
        (left_type, right_type),
        (Some("name"), Some("unknown") | None) | (Some("unknown") | None, Some("name"))
    ) {
        return compare_values_by_kind(PgComparisonKind::Name, "name", "name", left, op, right)
            .map(Some);
    }
    let array_type = match (left_type, right_type) {
        (Some(left), Some(right)) if left == right => Some(left),
        (Some(kind), Some("unknown") | None) | (Some("unknown") | None, Some(kind)) => Some(kind),
        _ => None,
    };
    if let Some(pg_type) = array_type.filter(|kind| {
        matches!(*kind, "oidvector" | "int2vector")
            || (kind.ends_with("[]") && pg_type_oid_by_name(kind).is_some())
    }) {
        if matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
            return Ok(Some(None));
        }
        let ordering = pg_typed_compare(pg_type, left, right)?;
        return Ok(Some(Some(comparison_from_ordering(op, ordering))));
    }
    let (Some(left_type), Some(right_type)) = (left_type, right_type) else {
        return Ok(None);
    };
    let Some(kind) = pg_comparison_kind(left_type, right_type) else {
        return Ok(None);
    };
    compare_values_by_kind(kind, left_type, right_type, left, op, right).map(Some)
}
