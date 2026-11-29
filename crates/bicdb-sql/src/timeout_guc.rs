//! PostgreSQL integer millisecond settings shared by SQL and PgWire.
use crate::{Result, SqlError};

const UNITS: [(&str, f64); 6] = [
    ("d", 86_400_000.0),
    ("h", 3_600_000.0),
    ("min", 60_000.0),
    ("s", 1_000.0),
    ("ms", 1.0),
    ("us", 0.001),
];

pub(crate) fn is_timeout(name: &str) -> bool {
    matches!(
        name,
        "statement_timeout"
            | "lock_timeout"
            | "idle_in_transaction_session_timeout"
            | "idle_session_timeout"
            | "transaction_timeout"
    )
}

/// Validates a timeout supplied in the PostgreSQL startup packet.
pub fn normalize_startup_timeout(name: &str, value: &str) -> Result<Option<String>> {
    is_timeout(name).then(|| normalize(name, value)).transpose()
}

/// Millisecond duration for a previously assigned PostgreSQL timeout.
pub fn postgres_timeout_milliseconds(value: &str) -> Option<u32> {
    u32::try_from(parse(value).ok()?).ok()
}

pub(crate) fn normalize(name: &str, value: &str) -> Result<String> {
    match parse(value) {
        Ok(millis) if millis >= 0 => Ok(display(millis)),
        Ok(millis) => Err(SqlError::invalid_parameter_value(format!(
            "{millis} ms is outside the valid range for parameter \"{name}\" (0 ms .. {} ms)",
            i32::MAX
        ))),
        Err(problem) => {
            let hint = match problem {
                ParseError::Syntax => None,
                ParseError::Unit => Some(
                    "Valid units for this parameter are \"us\", \"ms\", \"s\", \"min\", \"h\", and \"d\"."
                        .into(),
                ),
                ParseError::Range => Some("Value exceeds integer range.".into()),
            };
            Err(SqlError::with_detail_fields(
                SqlError::invalid_parameter_value(format!(
                    "invalid value for parameter \"{name}\": \"{value}\""
                )),
                None,
                hint,
                None,
            ))
        }
    }
}

pub(crate) fn display_setting(value: Option<&str>) -> String {
    let value = value.unwrap_or("0");
    match parse(value) {
        Ok(millis) if millis >= 0 => display(millis),
        _ => value.to_owned(),
    }
}

fn display(millis: i32) -> String {
    if millis == 0 {
        return "0".into();
    }
    for (unit, multiplier) in &UNITS[..5] {
        let multiplier = *multiplier as i32;
        if millis % multiplier == 0 {
            return format!("{}{unit}", millis / multiplier);
        }
    }
    unreachable!("milliseconds always divide by one")
}

enum ParseError {
    Syntax,
    Unit,
    Range,
}

fn parse(value: &str) -> std::result::Result<i32, ParseError> {
    let (number, unit) = split_number(value).ok_or(ParseError::Syntax)?;
    let unit = unit.trim_ascii();
    let mut millis = number;
    if !unit.is_empty() {
        let (index, (_, multiplier)) = UNITS
            .iter()
            .enumerate()
            .find(|(_, (candidate, _))| *candidate == unit)
            .ok_or(ParseError::Unit)?;
        millis *= multiplier;
        if let Some((_, smaller)) = UNITS.get(index + 1) {
            millis = (millis / smaller).round_ties_even() * smaller;
        }
    }
    let result = millis.round_ties_even();
    if !(f64::from(i32::MIN)..=f64::from(i32::MAX)).contains(&result) {
        return Err(ParseError::Range);
    }
    Ok(result as i32)
}

fn split_number(input: &str) -> Option<(f64, &str)> {
    let text = input.trim_ascii_start();
    let (negative, body) = match text.as_bytes().first()? {
        b'-' => (true, &text[1..]),
        b'+' => (false, &text[1..]),
        _ => (false, text),
    };
    let hex = body.strip_prefix("0x").or_else(|| body.strip_prefix("0X"));
    let (digits, radix) =
        match hex.filter(|digits| digits.as_bytes().first().is_some_and(u8::is_ascii_hexdigit)) {
            Some(digits) => (digits, 16),
            None if body.starts_with('0') => (body, 8),
            None => (body, 10),
        };
    let end = digits
        .bytes()
        .take_while(|byte| (*byte as char).is_digit(radix))
        .count();
    // With no integer digits, PostgreSQL retries a directly leading decimal
    // point. A sign or whitespace before that point leaves no integer prefix.
    if end == 0 && !input.starts_with('.') {
        return None;
    }
    let (number, rest) = digits.split_at(end);
    let integer = i64::from_str_radix(number, radix).ok();
    let (number, rest) = if rest.starts_with(['.', 'e', 'E']) || (end > 0 && integer.is_none()) {
        match hex {
            Some(digits) => parse_hex_float(digits)?,
            None => parse_decimal_float(body)?,
        }
    } else {
        (integer? as f64, rest)
    };
    Some((if negative { -number } else { number }, rest))
}

fn numeric_parts(input: &str, radix: u32) -> Option<(&str, &str, &str)> {
    let digits = |text: &str| {
        text.bytes()
            .take_while(|byte| (*byte as char).is_digit(radix))
            .count()
    };
    let (whole, rest) = input.split_at(digits(input));
    let (fraction, rest) = match rest.strip_prefix('.') {
        Some(rest) => rest.split_at(digits(rest)),
        None => ("", rest),
    };
    (!whole.is_empty() || !fraction.is_empty()).then_some((whole, fraction, rest))
}

fn exponent_end(input: &str, markers: [char; 2]) -> usize {
    let Some(exponent) = input.strip_prefix(markers) else {
        return 0;
    };
    let digits = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
    let end = digits.bytes().take_while(u8::is_ascii_digit).count();
    if end == 0 {
        return 0;
    }
    input.len() - digits.len() + end
}

fn parse_decimal_float(input: &str) -> Option<(f64, &str)> {
    let (whole, fraction, rest) = numeric_parts(input, 10)?;
    let end = input.len() - rest.len() + exponent_end(rest, ['e', 'E']);
    let (number, rest) = input.split_at(end);
    let value = number.parse::<f64>().ok()?;
    let underflow = value.is_subnormal()
        || (value == 0.0
            && whole
                .bytes()
                .chain(fraction.bytes())
                .any(|digit| digit != b'0'));
    (value.is_finite() && !underflow).then_some((value, rest))
}

fn parse_hex_float(input: &str) -> Option<(f64, &str)> {
    let (whole, fraction, rest) = numeric_parts(input, 16)?;
    let end = exponent_end(rest, ['p', 'P']);
    let exponent = if end == 0 {
        0
    } else {
        rest[1..end].parse::<i32>().ok()?
    };
    let digit = |digit: char| f64::from(digit.to_digit(16).expect("hexadecimal digit"));
    let whole = whole
        .chars()
        .fold(0.0, |value, next| value * 16.0 + digit(next));
    let fraction = fraction
        .chars()
        .rev()
        .fold(0.0, |value, next| (value + digit(next)) / 16.0);
    let value = (whole + fraction) * 2.0_f64.powi(exponent);
    (value.is_finite() && !value.is_subnormal()).then_some((value, &rest[end..]))
}
