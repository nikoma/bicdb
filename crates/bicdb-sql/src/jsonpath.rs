use std::cell::Cell;
use std::cmp::Ordering;

use regex::RegexBuilder;
use serde_json::{json, Map, Number, Value as JsonValue};

use crate::{Result, SqlError, SqlValue};

#[path = "jsonpath_datetime.rs"]
mod datetime;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Mode {
    Lax,
    Strict,
}

#[derive(Clone, Debug, PartialEq)]
enum Token {
    Root,
    Current,
    Variable(String),
    String(String),
    Number(String),
    Ident(String),
    Dot,
    Question,
    LParen,
    RParen,
    LBracket,
    RBracket,
    LBrace,
    RBrace,
    Comma,
    Plus,
    Minus,
    Star,
    Slash,
    Percent,
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    And,
    Or,
    Not,
    Eof,
}

#[derive(Clone, Debug)]
pub(crate) struct JsonPath {
    mode: Mode,
    expression: Expr,
}

#[derive(Clone, Debug)]
enum Expr {
    Root,
    Current,
    Variable(String),
    Literal(JsonValue),
    Member(Box<Expr>, String),
    MemberWildcard(Box<Expr>),
    Descendant(Box<Expr>, DescendantBounds),
    Array(Box<Expr>, Vec<ArraySelector>),
    Filter(Box<Expr>, Box<Expr>),
    Method(Box<Expr>, Method, Vec<Expr>),
    Exists(Box<Expr>),
    Unary(UnaryOp, Box<Expr>),
    Binary(Box<Expr>, BinaryOp, Box<Expr>),
    LikeRegex(Box<Expr>, Box<Expr>, String),
    IsUnknown(Box<Expr>),
    /// `last` inside an array subscript.
    Last,
}

#[derive(Clone, Copy, Debug)]
enum DescendantBounds {
    Levels(usize, Option<usize>),
    Leaves,
    LastToLevel(usize),
}

impl DescendantBounds {
    fn suffix(self) -> String {
        match self {
            Self::Levels(0, None) => String::new(),
            Self::Levels(minimum, None) => format!("{{{minimum} to last}}"),
            Self::Levels(minimum, Some(maximum)) if minimum == maximum => format!("{{{minimum}}}"),
            Self::Levels(minimum, Some(maximum)) => format!("{{{minimum} to {maximum}}}"),
            Self::Leaves => "{last}".to_string(),
            Self::LastToLevel(maximum) => format!("{{last to {maximum}}}"),
        }
    }
}

#[derive(Clone, Debug)]
enum ArraySelector {
    Wildcard,
    Index(Endpoint),
    Range(Endpoint, Endpoint),
}

#[derive(Clone, Debug)]
struct Endpoint(Box<Expr>);

#[derive(Clone, Copy, Debug)]
enum UnaryOp {
    Not,
    Plus,
    Minus,
}

#[derive(Clone, Copy, Debug)]
enum BinaryOp {
    Or,
    And,
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    Add,
    Subtract,
    Multiply,
    Divide,
    Modulo,
    StartsWith,
}

#[derive(Clone, Copy, Debug)]
enum Method {
    Type,
    Size,
    Double,
    Ceiling,
    Floor,
    Abs,
    KeyValue,
    BigInt,
    Boolean,
    Decimal,
    Integer,
    Number,
    String,
    Date,
    Time,
    TimeTz,
    Timestamp,
    TimestampTz,
    DateTime,
}

impl Method {
    fn parse(name: &str) -> Option<Self> {
        Some(match name {
            "type" => Self::Type,
            "size" => Self::Size,
            "double" => Self::Double,
            "ceiling" => Self::Ceiling,
            "floor" => Self::Floor,
            "abs" => Self::Abs,
            "keyvalue" => Self::KeyValue,
            "bigint" => Self::BigInt,
            "boolean" => Self::Boolean,
            "decimal" => Self::Decimal,
            "integer" => Self::Integer,
            "number" => Self::Number,
            "string" => Self::String,
            "date" => Self::Date,
            "time" => Self::Time,
            "time_tz" => Self::TimeTz,
            "timestamp" => Self::Timestamp,
            "timestamp_tz" => Self::TimestampTz,
            "datetime" => Self::DateTime,
            _ => return None,
        })
    }
}

fn syntax_error(message: impl Into<String>) -> SqlError {
    SqlError::data_exception("42601", message, Some("jsonpath".to_string()))
}

fn execution_error(message: impl Into<String>) -> SqlError {
    SqlError::data_exception("2203A", message, Some("jsonpath".to_string()))
}

struct Lexer<'a> {
    input: &'a str,
    offset: usize,
}

impl<'a> Lexer<'a> {
    fn new(input: &'a str) -> Self {
        Self { input, offset: 0 }
    }

    fn tokenize(mut self) -> Result<Vec<Token>> {
        let mut tokens = Vec::new();
        loop {
            self.skip_whitespace();
            if self.offset == self.input.len() {
                tokens.push(Token::Eof);
                return Ok(tokens);
            }
            let token = self.next_token()?;
            tokens.push(token);
        }
    }

    fn next_token(&mut self) -> Result<Token> {
        let rest = &self.input[self.offset..];
        let first = rest.chars().next().expect("lexer has input");
        let width = first.len_utf8();
        self.offset += width;
        Ok(match first {
            '$' => {
                if self.consume('"') {
                    Token::Variable(self.quoted_string()?)
                } else if self.peek().is_some_and(is_ident_start) {
                    Token::Variable(self.identifier())
                } else {
                    Token::Root
                }
            }
            '@' => Token::Current,
            '"' => Token::String(self.quoted_string()?),
            '.' if self.peek().is_some_and(|next| next.is_ascii_digit()) => {
                self.offset -= width;
                Token::Number(self.number()?)
            }
            '.' => Token::Dot,
            '?' => Token::Question,
            '(' => Token::LParen,
            ')' => Token::RParen,
            '[' => Token::LBracket,
            ']' => Token::RBracket,
            '{' => Token::LBrace,
            '}' => Token::RBrace,
            ',' => Token::Comma,
            '+' => Token::Plus,
            '-' => Token::Minus,
            '*' => Token::Star,
            '/' => Token::Slash,
            '%' => Token::Percent,
            '=' if self.consume('=') => Token::Eq,
            '=' => return Err(syntax_error("single '=' is not allowed in jsonpath")),
            '!' if self.consume('=') => Token::NotEq,
            '!' => Token::Not,
            '<' if self.consume('=') => Token::LtEq,
            '<' => Token::Lt,
            '>' if self.consume('=') => Token::GtEq,
            '>' => Token::Gt,
            '&' if self.consume('&') => Token::And,
            '|' if self.consume('|') => Token::Or,
            character if character.is_ascii_digit() => {
                self.offset -= width;
                Token::Number(self.number()?)
            }
            character if is_ident_start(character) => {
                self.offset -= width;
                Token::Ident(self.identifier())
            }
            character => {
                return Err(syntax_error(format!(
                    "unexpected character '{character}' in jsonpath"
                )))
            }
        })
    }

    fn peek(&self) -> Option<char> {
        self.input[self.offset..].chars().next()
    }

    fn consume(&mut self, expected: char) -> bool {
        if self.peek() == Some(expected) {
            self.offset += expected.len_utf8();
            true
        } else {
            false
        }
    }

    fn skip_whitespace(&mut self) {
        while self.peek().is_some_and(char::is_whitespace) {
            self.offset += self.peek().unwrap().len_utf8();
        }
    }

    fn identifier(&mut self) -> String {
        let start = self.offset;
        while self.peek().is_some_and(is_ident_continue) {
            self.offset += self.peek().unwrap().len_utf8();
        }
        self.input[start..self.offset].to_string()
    }

    /// A double-quoted string with PostgreSQL's jsonpath escapes:
    /// `\b \f \n \r \t \v`, `\xHH`, `\uXXXX`, `\u{X..}` (surrogate pairs
    /// combine), and any other escaped character standing for itself.
    fn quoted_string(&mut self) -> Result<String> {
        let mut output = String::new();
        let mut pending_high: Option<u32> = None;
        let surrogate_error = |detail: &str| {
            SqlError::InvalidTextRepresentation(format!(
                "invalid input syntax for type jsonpath\nDETAIL:  {detail}"
            ))
        };
        loop {
            let Some(character) = self.peek() else {
                return Err(syntax_error(
                    "unexpected end of quoted string at end of jsonpath input",
                ));
            };
            self.offset += character.len_utf8();
            if character == '"' {
                if pending_high.is_some() {
                    return Err(surrogate_error(
                        "Unicode low surrogate must follow a high surrogate.",
                    ));
                }
                return Ok(output);
            }
            if character != '\\' {
                if pending_high.is_some() {
                    return Err(surrogate_error(
                        "Unicode low surrogate must follow a high surrogate.",
                    ));
                }
                output.push(character);
                continue;
            }
            let escape_start = self.offset - 1;
            let Some(escaped) = self.peek() else {
                return Err(syntax_error(
                    "unexpected end of quoted string at end of jsonpath input",
                ));
            };
            self.offset += escaped.len_utf8();
            let code = match escaped {
                'u' => {
                    let rest = &self.input[self.offset..];
                    let (code, used) = if let Some(braced) = rest.strip_prefix('{') {
                        let digits = braced.bytes().take_while(u8::is_ascii_hexdigit).count();
                        if digits == 0 || digits > 6 || braced.as_bytes().get(digits) != Some(&b'}')
                        {
                            let shown = &self.input[escape_start..self.offset + 1 + digits.min(6)];
                            return Err(syntax_error(format!(
                                "invalid Unicode escape sequence at or near \"{shown}\" of jsonpath input"
                            )));
                        }
                        (
                            u32::from_str_radix(&braced[..digits], 16).unwrap_or(u32::MAX),
                            digits + 2,
                        )
                    } else {
                        let digits = rest
                            .bytes()
                            .take(4)
                            .take_while(u8::is_ascii_hexdigit)
                            .count();
                        if digits < 4 {
                            let shown = &self.input[escape_start..self.offset + digits];
                            return Err(syntax_error(format!(
                                "invalid Unicode escape sequence at or near \"{shown}\" of jsonpath input"
                            )));
                        }
                        (u32::from_str_radix(&rest[..4], 16).unwrap_or(u32::MAX), 4)
                    };
                    self.offset += used;
                    if code == 0 {
                        return Err(SqlError::data_exception(
                            "22P05",
                            "unsupported Unicode escape sequence\nDETAIL:  \\u0000 cannot be converted to text.",
                            Some("jsonpath".to_string()),
                        ));
                    }
                    if (0xD800..0xDC00).contains(&code) {
                        if pending_high.is_some() {
                            return Err(surrogate_error(
                                "Unicode high surrogate must not follow a high surrogate.",
                            ));
                        }
                        pending_high = Some(code);
                        continue;
                    }
                    if (0xDC00..0xE000).contains(&code) {
                        let Some(high) = pending_high.take() else {
                            return Err(surrogate_error(
                                "Unicode low surrogate must follow a high surrogate.",
                            ));
                        };
                        0x10000 + ((high - 0xD800) << 10) + (code - 0xDC00)
                    } else {
                        code
                    }
                }
                'x' => {
                    let rest = &self.input[self.offset..];
                    let digits = rest
                        .bytes()
                        .take(2)
                        .take_while(u8::is_ascii_hexdigit)
                        .count();
                    if digits < 2 {
                        u32::from('x')
                    } else {
                        self.offset += 2;
                        u32::from_str_radix(&rest[..2], 16).unwrap_or(u32::from('x'))
                    }
                }
                'b' => 0x08,
                'f' => 0x0C,
                'n' => 0x0A,
                'r' => 0x0D,
                't' => 0x09,
                'v' => 0x0B,
                other => u32::from(other),
            };
            if pending_high.is_some() {
                return Err(surrogate_error(
                    "Unicode low surrogate must follow a high surrogate.",
                ));
            }
            output.push(char::from_u32(code).ok_or_else(|| {
                syntax_error("invalid Unicode escape value at end of jsonpath input")
            })?);
        }
    }

    /// A numeric literal by PostgreSQL's jsonpath scanner rules, as its
    /// canonical numeric text; trailing identifier characters are an error.
    fn number(&mut self) -> Result<String> {
        let rest = &self.input[self.offset..];
        let bytes = rest.as_bytes();
        let digits_with_underscores = |from: usize, radix: u32| -> usize {
            // digit(_?digit)*
            let is_digit = |byte: u8| (byte as char).is_digit(radix);
            let mut end = from;
            if !bytes.get(end).is_some_and(|byte| is_digit(*byte)) {
                return from;
            }
            end += 1;
            loop {
                if bytes.get(end).is_some_and(|byte| is_digit(*byte)) {
                    end += 1;
                } else if bytes.get(end) == Some(&b'_')
                    && bytes.get(end + 1).is_some_and(|byte| is_digit(*byte))
                {
                    end += 2;
                } else {
                    return end;
                }
            }
        };
        let mut end;
        let mut value = None;
        // 0x / 0o / 0b integers.
        if bytes.first() == Some(&b'0') {
            let radix = match bytes.get(1) {
                Some(b'x' | b'X') => Some(16),
                Some(b'o' | b'O') => Some(8),
                Some(b'b' | b'B') => Some(2),
                _ => None,
            };
            if let Some(radix) = radix {
                let digits_end = digits_with_underscores(2, radix);
                if digits_end > 2 {
                    let digits = rest[2..digits_end].replace('_', "");
                    let number = num_bigint::BigInt::parse_bytes(digits.as_bytes(), radix)
                        .ok_or_else(|| syntax_error("invalid numeric literal"))?;
                    value = Some(number.to_string());
                    end = digits_end;
                } else {
                    end = 1;
                }
            } else {
                end = 1;
            }
        } else {
            end = digits_with_underscores(0, 10);
        }
        if value.is_none() {
            // decinteger, decimal, real
            let integer_end = end;
            let mut fraction_end = None;
            if bytes.get(end) == Some(&b'.') {
                let after = digits_with_underscores(end + 1, 10);
                if integer_end > 0 || after > end + 1 {
                    fraction_end = Some(after);
                    end = after;
                }
            }
            let mantissa_end = end;
            let mut exponent = 0i64;
            if matches!(bytes.get(end), Some(b'e' | b'E')) && mantissa_end > 0 {
                let mut cursor = end + 1;
                let negative = bytes.get(cursor) == Some(&b'-');
                if matches!(bytes.get(cursor), Some(b'+' | b'-')) {
                    cursor += 1;
                }
                let exponent_end = digits_with_underscores(cursor, 10);
                if exponent_end > cursor {
                    exponent = rest[cursor..exponent_end]
                        .replace('_', "")
                        .parse::<i64>()
                        .map_err(|_| syntax_error("invalid numeric literal"))?;
                    if negative {
                        exponent = -exponent;
                    }
                    end = exponent_end;
                } else if cursor > end + 1 {
                    // `1e+`: sign without digits.
                    self.offset += cursor;
                    return Err(self.junk_error("invalid numeric literal", &rest[..cursor]));
                }
            }
            let integer = rest[..integer_end].replace('_', "");
            let fraction = fraction_end
                .map(|fraction_end| rest[integer_end + 1..fraction_end].replace('_', ""))
                .unwrap_or_default();
            value = Some(canonical_numeric(&integer, &fraction, exponent));
        }
        // {number}{other}: trailing junk.
        if let Some(next) = rest[end..].chars().next() {
            if is_other_char(next) {
                let junk = &rest[..end + next.len_utf8()];
                return Err(self.junk_error("trailing junk after numeric literal", junk));
            }
        }
        self.offset += end;
        Ok(value.expect("numeric literal value"))
    }

    fn junk_error(&self, message: &str, text: &str) -> SqlError {
        syntax_error(format!("{message} at or near \"{text}\" of jsonpath input"))
    }
}

/// Characters of PostgreSQL's jsonpath scanner class `other`.
fn is_other_char(character: char) -> bool {
    !matches!(
        character,
        '?' | '%'
            | '$'
            | '.'
            | '['
            | ']'
            | '{'
            | '}'
            | '('
            | ')'
            | '|'
            | '&'
            | '!'
            | '='
            | '<'
            | '>'
            | '@'
            | '#'
            | ','
            | '*'
            | ':'
            | '-'
            | '+'
            | '/'
            | '\\'
            | '"'
            | ' '
            | '\t'
            | '\n'
            | '\r'
            | '\x0c'
    )
}

/// `numeric_in` text of `integer.fraction e exponent`.
fn canonical_numeric(integer: &str, fraction: &str, exponent: i64) -> String {
    let digits = format!("{integer}{fraction}");
    let scale = fraction.len() as i64 - exponent;
    let digits = digits.trim_start_matches('0');
    let display_scale = scale.max(0) as usize;
    let mut digits = digits.to_string();
    if scale < 0 {
        digits.push_str(&"0".repeat((-scale) as usize));
    }
    if digits.is_empty() {
        digits.push('0');
    }
    if display_scale == 0 {
        return digits;
    }
    if digits.len() <= display_scale {
        digits = format!("{}{digits}", "0".repeat(display_scale - digits.len() + 1));
    }
    let split = digits.len() - display_scale;
    format!("{}.{}", &digits[..split], &digits[split..])
}

fn is_ident_start(character: char) -> bool {
    character == '_' || character.is_alphabetic()
}

fn is_ident_continue(character: char) -> bool {
    is_ident_start(character) || character.is_ascii_digit()
}

/// Result of one optional parser step: the extended expression, or the
/// original back when the next token does not continue it.
enum Postfix {
    Extended(Expr),
    Unchanged(Expr),
}

#[cold]
#[inline(never)]
fn unexpected_token(_context: &str, token: Token) -> SqlError {
    let text = match token {
        Token::Eof => return syntax_error("syntax error at end of jsonpath input"),
        Token::Root => "$".to_string(),
        Token::Current => "@".to_string(),
        Token::Variable(name) => format!("${name}"),
        Token::String(text) | Token::Number(text) | Token::Ident(text) => text,
        Token::Dot => ".".into(),
        Token::Question => "?".into(),
        Token::LParen => "(".into(),
        Token::RParen => ")".into(),
        Token::LBracket => "[".into(),
        Token::RBracket => "]".into(),
        Token::LBrace => "{".into(),
        Token::RBrace => "}".into(),
        Token::Comma => ",".into(),
        Token::Plus => "+".into(),
        Token::Minus => "-".into(),
        Token::Star => "*".into(),
        Token::Slash => "/".into(),
        Token::Percent => "%".into(),
        Token::Eq => "==".into(),
        Token::NotEq => "!=".into(),
        Token::Lt => "<".into(),
        Token::LtEq => "<=".into(),
        Token::Gt => ">".into(),
        Token::GtEq => ">=".into(),
        Token::And => "&&".into(),
        Token::Or => "||".into(),
        Token::Not => "!".into(),
    };
    syntax_error(format!(
        "syntax error at or near \"{text}\" of jsonpath input"
    ))
}

struct Parser {
    tokens: Vec<Token>,
    cursor: usize,
    /// jsonpath is recursive descent over a CLIENT-SUPPLIED path string:
    /// `jsonb_path_exists('{}', '(((((…')` recurses once per token and
    /// overflows the stack without this. See `bicdb_core::parse_budget`.
    budget: bicdb_core::parse_budget::ParseBudget,
    /// Nesting depth of array subscripts (`last` is allowed inside one).
    subscript_depth: usize,
}

impl Parser {
    fn parse(input: &str) -> Result<JsonPath> {
        let tokens = Lexer::new(input).tokenize()?;
        let mut parser = Self {
            tokens,
            cursor: 0,
            budget: bicdb_core::parse_budget::ParseBudget::new("jsonpath"),
            subscript_depth: 0,
        };
        let mode = match parser.peek() {
            Token::Ident(value) if value.eq_ignore_ascii_case("strict") => {
                parser.next();
                Mode::Strict
            }
            Token::Ident(value) if value.eq_ignore_ascii_case("lax") => {
                parser.next();
                Mode::Lax
            }
            _ => Mode::Lax,
        };
        let expression = parser.expression(0)?;
        if !matches!(parser.peek(), Token::Eof) {
            return Err(syntax_error(format!(
                "unexpected token {:?} after jsonpath expression",
                parser.peek()
            )));
        }
        Ok(JsonPath { mode, expression })
    }

    fn peek(&self) -> &Token {
        &self.tokens[self.cursor]
    }

    fn next(&mut self) -> Token {
        let token = self.tokens[self.cursor].clone();
        self.cursor += 1;
        token
    }

    /// Nesting-budgeted entry to the expression grammar. Every recursive
    /// descent in `prefix` routes through here.
    fn nested_expression(&mut self, min_binding_power: u8) -> Result<Expr> {
        self.budget
            .enter()
            .map_err(|error| syntax_error(error.message().to_string()))?;
        let expression = self.expression(min_binding_power);
        self.budget.leave();
        expression
    }

    /// Charge one level of TREE depth for a step that wraps the accumulated
    /// expression. These loops are iterative, so the PARSER never recurses —
    /// but each step deepens the tree, and evaluation and the tree's own
    /// recursive `Drop` do recurse over it. No matching `leave`: the level
    /// persists in the tree.
    fn charge_tree_depth(&mut self) -> Result<()> {
        self.budget
            .enter()
            .map_err(|error| syntax_error(error.message().to_string()))
    }

    /// Kept tiny on purpose: it sits on every level of the parser's
    /// recursion (`prefix` -> `nested_expression` -> `expression`), so its
    /// frame, not the operator loop's, multiplies by the nesting depth.
    fn expression(&mut self, min_binding_power: u8) -> Result<Expr> {
        let left = self.prefix()?;
        self.expression_tail(left, min_binding_power)
    }

    /// The operator loop. Like every function on the recursion path it only
    /// dispatches: each step that recurses lives in its own small outlined
    /// helper, so a nesting level costs a handful of small frames rather than
    /// one frame sized for every arm's temporaries.
    #[inline(never)]
    fn expression_tail(&mut self, mut left: Expr, min_binding_power: u8) -> Result<Expr> {
        loop {
            // Each postfix step wraps the accumulated expression in another
            // node, so a FLAT chain like `$.a.a.a…` or `$[0][0][0]…` builds a
            // tree exactly as deep as the chain is long — even though this
            // loop is iterative and never recurses. That depth overflows the
            // stack in evaluation and in the tree's recursive `Drop`, and a
            // stack overflow is a hardware fault, not a panic: it aborts the
            // process for every tenant. Charge tree depth here, where the
            // depth is created, and never `leave` — the level persists.
            loop {
                match self.postfix(left)? {
                    Postfix::Extended(next) => {
                        self.charge_tree_depth()?;
                        left = next;
                    }
                    Postfix::Unchanged(unchanged) => {
                        left = unchanged;
                        break;
                    }
                }
            }
            match self.infix(left, min_binding_power)? {
                Postfix::Extended(next) => left = next,
                Postfix::Unchanged(done) => return Ok(done),
            }
        }
    }

    /// One infix step, or `Unchanged` when the next token ends this operand.
    #[inline(never)]
    fn infix(&mut self, left: Expr, min_binding_power: u8) -> Result<Postfix> {
        let (operator, left_power, right_power) = match self.peek() {
            Token::Ident(value) if value.eq_ignore_ascii_case("starts") => {
                if 5 < min_binding_power {
                    return Ok(Postfix::Unchanged(left));
                }
                return self.starts_with(left).map(Postfix::Extended);
            }
            Token::Ident(value) if value.eq_ignore_ascii_case("like_regex") => {
                if 5 < min_binding_power {
                    return Ok(Postfix::Unchanged(left));
                }
                return self.like_regex(left).map(Postfix::Extended);
            }
            Token::Ident(value) if value.eq_ignore_ascii_case("is") => {
                if 5 < min_binding_power {
                    return Ok(Postfix::Unchanged(left));
                }
                return self.is_unknown(left).map(Postfix::Extended);
            }
            Token::Or => (BinaryOp::Or, 1, 2),
            Token::And => (BinaryOp::And, 3, 4),
            Token::Eq => (BinaryOp::Eq, 5, 6),
            Token::NotEq => (BinaryOp::NotEq, 5, 6),
            Token::Lt => (BinaryOp::Lt, 5, 6),
            Token::LtEq => (BinaryOp::LtEq, 5, 6),
            Token::Gt => (BinaryOp::Gt, 5, 6),
            Token::GtEq => (BinaryOp::GtEq, 5, 6),
            Token::Plus => (BinaryOp::Add, 7, 8),
            Token::Minus => (BinaryOp::Subtract, 7, 8),
            Token::Star => (BinaryOp::Multiply, 9, 10),
            Token::Slash => (BinaryOp::Divide, 9, 10),
            Token::Percent => (BinaryOp::Modulo, 9, 10),
            _ => return Ok(Postfix::Unchanged(left)),
        };
        if left_power < min_binding_power {
            return Ok(Postfix::Unchanged(left));
        }
        self.binary(left, operator, right_power)
            .map(Postfix::Extended)
    }

    #[inline(never)]
    fn binary(&mut self, left: Expr, operator: BinaryOp, right_power: u8) -> Result<Expr> {
        self.next();
        let right = self.nested_expression(right_power)?;
        self.charge_tree_depth()?;
        Ok(Expr::Binary(Box::new(left), operator, Box::new(right)))
    }

    #[inline(never)]
    fn starts_with(&mut self, left: Expr) -> Result<Expr> {
        self.next();
        let with = self.next();
        if !matches!(&with, Token::Ident(value) if value.eq_ignore_ascii_case("with")) {
            return Err(unexpected_token("expected WITH after STARTS", with));
        }
        let right = self.nested_expression(6)?;
        self.charge_tree_depth()?;
        Ok(Expr::Binary(
            Box::new(left),
            BinaryOp::StartsWith,
            Box::new(right),
        ))
    }

    #[inline(never)]
    fn like_regex(&mut self, left: Expr) -> Result<Expr> {
        self.next();
        let right = self.nested_expression(6)?;
        let flags = self.like_regex_flags()?;
        self.charge_tree_depth()?;
        Ok(Expr::LikeRegex(Box::new(left), Box::new(right), flags))
    }

    #[inline(never)]
    fn like_regex_flags(&mut self) -> Result<String> {
        if !matches!(self.peek(), Token::Ident(value) if value.eq_ignore_ascii_case("flag")) {
            return Ok(String::new());
        }
        self.next();
        match self.next() {
            Token::String(flags) => Ok(flags),
            token => Err(unexpected_token("expected quoted flags after FLAG", token)),
        }
    }

    #[inline(never)]
    fn is_unknown(&mut self, left: Expr) -> Result<Expr> {
        self.next();
        let unknown = self.next();
        if !matches!(&unknown, Token::Ident(value) if value.eq_ignore_ascii_case("unknown")) {
            return Err(unexpected_token("expected UNKNOWN after IS", unknown));
        }
        self.charge_tree_depth()?;
        Ok(Expr::IsUnknown(Box::new(left)))
    }

    /// Dispatches without holding the atoms' temporaries: the recursive forms
    /// (parentheses, EXISTS, unary operators) go through small outlined
    /// helpers so each nesting level costs only a few small frames.
    fn prefix(&mut self) -> Result<Expr> {
        match self.peek() {
            Token::LParen => self.parenthesized(),
            Token::Not | Token::Plus | Token::Minus => self.unary(),
            Token::Ident(value) if value.eq_ignore_ascii_case("exists") => self.exists(),
            _ => self.atom(),
        }
    }

    #[inline(never)]
    fn parenthesized(&mut self) -> Result<Expr> {
        self.next();
        let expression = self.nested_expression(0)?;
        self.expect(Token::RParen)?;
        Ok(expression)
    }

    #[inline(never)]
    fn unary(&mut self) -> Result<Expr> {
        let operator = match self.next() {
            Token::Not => UnaryOp::Not,
            Token::Plus => UnaryOp::Plus,
            _ => UnaryOp::Minus,
        };
        let operand = self.nested_expression(11)?;
        // A sign on a numeric literal folds into the literal, as in
        // PostgreSQL's makeItemUnary.
        if let Expr::Literal(JsonValue::Number(number)) = &operand {
            match operator {
                UnaryOp::Plus => return Ok(operand),
                UnaryOp::Minus => {
                    let text = number.to_string();
                    let negated = match text.strip_prefix('-') {
                        Some(positive) => positive.to_string(),
                        None if text.bytes().all(|byte| matches!(byte, b'0' | b'.')) => text,
                        None => format!("-{text}"),
                    };
                    if let Ok(number) = negated.parse() {
                        return Ok(Expr::Literal(JsonValue::Number(number)));
                    }
                }
                UnaryOp::Not => {}
            }
        }
        Ok(Expr::Unary(operator, Box::new(operand)))
    }

    #[inline(never)]
    fn exists(&mut self) -> Result<Expr> {
        self.next();
        self.expect(Token::LParen)?;
        let expression = self.nested_expression(0)?;
        self.expect(Token::RParen)?;
        Ok(Expr::Exists(Box::new(expression)))
    }

    /// Non-recursive leaves.
    #[inline(never)]
    fn atom(&mut self) -> Result<Expr> {
        Ok(match self.next() {
            Token::Root => Expr::Root,
            Token::Current => Expr::Current,
            Token::Variable(name) => Expr::Variable(name),
            Token::String(value) => Expr::Literal(JsonValue::String(value)),
            Token::Number(value) => Expr::Literal(JsonValue::Number(
                value
                    .parse()
                    .map_err(|_| syntax_error("invalid jsonpath numeric literal"))?,
            )),
            Token::Ident(value) if value.eq_ignore_ascii_case("true") => {
                Expr::Literal(JsonValue::Bool(true))
            }
            Token::Ident(value) if value.eq_ignore_ascii_case("false") => {
                Expr::Literal(JsonValue::Bool(false))
            }
            Token::Ident(value) if value.eq_ignore_ascii_case("null") => {
                Expr::Literal(JsonValue::Null)
            }
            Token::Ident(value) if value == "last" => {
                if self.subscript_depth == 0 {
                    return Err(syntax_error("LAST is allowed only in array subscripts"));
                }
                Expr::Last
            }
            token => return Err(unexpected_token("jsonpath expression", token)),
        })
    }

    /// One accessor step after `left`, or `Unchanged` when there is none.
    /// Takes `left` by value: the old signature cloned the whole accumulated
    /// tree on every step of a chain.
    #[inline(never)]
    fn postfix(&mut self, left: Expr) -> Result<Postfix> {
        match self.peek() {
            Token::Dot => self.member_step(left).map(Postfix::Extended),
            Token::LBracket => self.array_step(left).map(Postfix::Extended),
            Token::Question => self.filter_step(left).map(Postfix::Extended),
            _ => Ok(Postfix::Unchanged(left)),
        }
    }

    #[inline(never)]
    fn member_step(&mut self, left: Expr) -> Result<Expr> {
        self.next();
        match self.next() {
            Token::String(name) | Token::Ident(name) => {
                if matches!(self.peek(), Token::LParen) {
                    self.method_call(left, name)
                } else {
                    Ok(Expr::Member(Box::new(left), name))
                }
            }
            Token::Star => {
                if matches!(self.peek(), Token::Star) {
                    self.next();
                    let bounds = self.descendant_bounds()?;
                    Ok(Expr::Descendant(Box::new(left), bounds))
                } else {
                    Ok(Expr::MemberWildcard(Box::new(left)))
                }
            }
            token => Err(unexpected_token(
                "expected member, wildcard, or method after '.'",
                token,
            )),
        }
    }

    #[inline(never)]
    fn method_call(&mut self, left: Expr, name: String) -> Result<Expr> {
        self.next();
        if let Some(method) = Method::parse(&name).filter(|method| is_datetime_method(*method)) {
            return self.datetime_method_call(left, method);
        }
        let mut arguments = Vec::new();
        if !matches!(self.peek(), Token::RParen) {
            loop {
                arguments.push(self.nested_expression(0)?);
                if !matches!(self.peek(), Token::Comma) {
                    break;
                }
                self.next();
            }
        }
        self.expect(Token::RParen)?;
        let method = Method::parse(&name)
            .ok_or_else(|| syntax_error(format!("unknown jsonpath method {name}()")))?;
        validate_method_argument_count(method, arguments.len())?;
        Ok(Expr::Method(Box::new(left), method, arguments))
    }

    /// The grammar's datetime methods: `.datetime([template string])`,
    /// `.date()` and `.time*/.timestamp*([integer precision])`.
    #[inline(never)]
    fn datetime_method_call(&mut self, left: Expr, method: Method) -> Result<Expr> {
        let mut arguments = Vec::new();
        match (method, self.peek().clone()) {
            (_, Token::RParen) => {}
            (Method::DateTime, Token::String(template)) => {
                self.next();
                arguments.push(Expr::Literal(JsonValue::String(template)));
            }
            (
                Method::Time | Method::TimeTz | Method::Timestamp | Method::TimestampTz,
                Token::Number(text),
            ) if text.bytes().all(|byte| byte.is_ascii_digit()) => {
                self.next();
                let number = text
                    .parse::<Number>()
                    .map_err(|_| syntax_error("invalid jsonpath method argument"))?;
                arguments.push(Expr::Literal(JsonValue::Number(number)));
            }
            (_, token) => return Err(unexpected_token("method argument", token)),
        }
        match self.next() {
            Token::RParen => Ok(Expr::Method(Box::new(left), method, arguments)),
            token => Err(unexpected_token("method argument", token)),
        }
    }

    #[inline(never)]
    fn array_step(&mut self, left: Expr) -> Result<Expr> {
        self.next();
        let selectors = self.array_selectors()?;
        self.expect(Token::RBracket)?;
        Ok(Expr::Array(Box::new(left), selectors))
    }

    #[inline(never)]
    fn filter_step(&mut self, left: Expr) -> Result<Expr> {
        self.next();
        self.expect(Token::LParen)?;
        let predicate = self.nested_expression(0)?;
        self.expect(Token::RParen)?;
        Ok(Expr::Filter(Box::new(left), Box::new(predicate)))
    }

    fn descendant_bounds(&mut self) -> Result<DescendantBounds> {
        if !matches!(self.peek(), Token::LBrace) {
            return Ok(DescendantBounds::Levels(0, None));
        }
        self.next();
        let minimum = self.descendant_level()?;
        let maximum = if matches!(self.peek(), Token::Ident(value) if value.eq_ignore_ascii_case("to"))
        {
            self.next();
            self.descendant_level()?
        } else {
            minimum
        };
        self.expect(Token::RBrace)?;
        match (minimum, maximum) {
            (None, None) => Ok(DescendantBounds::Leaves),
            (None, Some(maximum)) => Ok(DescendantBounds::LastToLevel(maximum)),
            (Some(minimum), maximum) => {
                if maximum.is_some_and(|maximum| maximum < minimum) {
                    return Err(syntax_error("jsonpath descendant maximum is below minimum"));
                }
                Ok(DescendantBounds::Levels(minimum, maximum))
            }
        }
    }

    fn descendant_level(&mut self) -> Result<Option<usize>> {
        match self.next() {
            Token::Number(value) => value
                .parse::<usize>()
                .map(Some)
                .map_err(|_| syntax_error("jsonpath bound must be a nonnegative integer")),
            Token::Ident(value) if value.eq_ignore_ascii_case("last") => Ok(None),
            token => Err(syntax_error(format!(
                "expected nonnegative integer, found {token:?}"
            ))),
        }
    }

    fn array_selectors(&mut self) -> Result<Vec<ArraySelector>> {
        let mut selectors = Vec::new();
        loop {
            if matches!(self.peek(), Token::Star) {
                self.next();
                selectors.push(ArraySelector::Wildcard);
            } else {
                let start = self.endpoint()?;
                if matches!(self.peek(), Token::Ident(value) if value.eq_ignore_ascii_case("to")) {
                    self.next();
                    selectors.push(ArraySelector::Range(start, self.endpoint()?));
                } else {
                    selectors.push(ArraySelector::Index(start));
                }
            }
            if !matches!(self.peek(), Token::Comma) {
                break;
            }
            self.next();
        }
        Ok(selectors)
    }

    fn endpoint(&mut self) -> Result<Endpoint> {
        self.subscript_depth += 1;
        let expression = self.nested_expression(0);
        self.subscript_depth -= 1;
        Ok(Endpoint(Box::new(expression?)))
    }

    fn expect(&mut self, expected: Token) -> Result<()> {
        let actual = self.next();
        if std::mem::discriminant(&actual) == std::mem::discriminant(&expected) {
            Ok(())
        } else {
            Err(syntax_error(format!(
                "expected {expected:?}, found {actual:?}"
            )))
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Truth {
    True,
    False,
    Unknown,
}

impl From<bool> for Truth {
    fn from(value: bool) -> Self {
        if value {
            Self::True
        } else {
            Self::False
        }
    }
}

struct EvalContext<'a> {
    root: &'a JsonValue,
    current: &'a JsonValue,
    variables: &'a Map<String, JsonValue>,
    mode: Mode,
    timezone_aware: bool,
    keyvalue_counter: &'a Cell<u64>,
    /// The innermost array subscript's `last`.
    last: Option<i64>,
}

impl JsonPath {
    pub(crate) fn parse(input: &str) -> Result<Self> {
        Parser::parse(input)
    }

    pub(crate) fn query(
        &self,
        target: &JsonValue,
        variables: &Map<String, JsonValue>,
        timezone_aware: bool,
    ) -> Result<Vec<JsonValue>> {
        let keyvalue_counter = Cell::new(1);
        self.expression
            .evaluate(&EvalContext {
                root: target,
                current: target,
                variables,
                mode: self.mode,
                timezone_aware,
                keyvalue_counter: &keyvalue_counter,
                last: None,
            })
            .map(datetime::finalize)
    }

    fn required_member_keys(&self) -> Vec<String> {
        let mut keys = Vec::new();
        self.expression.required_member_keys(&mut keys);
        keys.sort();
        keys.dedup();
        keys
    }

    fn canonical_text(&self) -> String {
        let expression = self.expression.pg_text(true);
        if self.mode == Mode::Strict {
            format!("strict {expression}")
        } else {
            expression
        }
    }
}

/// PostgreSQL's `operationPriority`.
fn operation_priority(expression: &Expr) -> u8 {
    match expression {
        Expr::Binary(_, operator, _) => match operator {
            BinaryOp::Or => 0,
            BinaryOp::And => 1,
            BinaryOp::Eq
            | BinaryOp::NotEq
            | BinaryOp::Lt
            | BinaryOp::LtEq
            | BinaryOp::Gt
            | BinaryOp::GtEq
            | BinaryOp::StartsWith => 2,
            BinaryOp::Add | BinaryOp::Subtract => 3,
            BinaryOp::Multiply | BinaryOp::Divide | BinaryOp::Modulo => 4,
        },
        Expr::Unary(UnaryOp::Plus | UnaryOp::Minus, _) => 5,
        _ => 6,
    }
}

impl Expr {
    /// The base of an accessor chain: printed with brackets, and a numeric
    /// literal parenthesized (`(1).type()`).
    fn pg_chain_base(&self) -> String {
        match self {
            Self::Literal(JsonValue::Number(number)) => format!("({number})"),
            other => other.pg_text(true),
        }
    }

    /// PostgreSQL's `printJsonPathItem` output.
    fn pg_text(&self, brackets: bool) -> String {
        let operand = |child: &Expr, parent: &Expr| {
            child.pg_text(operation_priority(child) <= operation_priority(parent))
        };
        let wrap = |text: String| if brackets { format!("({text})") } else { text };
        match self {
            Self::Root => "$".to_string(),
            Self::Current => "@".to_string(),
            Self::Variable(name) => format!("${}", quoted(name)),
            Self::Literal(value) => value.to_string(),
            Self::Member(base, name) => format!("{}.{}", base.pg_chain_base(), quoted(name)),
            Self::MemberWildcard(base) => format!("{}.*", base.pg_chain_base()),
            Self::Descendant(base, bounds) => {
                format!("{}.**{}", base.pg_chain_base(), bounds.suffix())
            }
            Self::Array(base, selectors) => format!(
                "{}[{}]",
                base.pg_chain_base(),
                selectors
                    .iter()
                    .map(ArraySelector::canonical_text)
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            Self::Filter(base, predicate) => {
                format!("{}?({})", base.pg_chain_base(), predicate.pg_text(false))
            }
            Self::Method(base, method, arguments) => format!(
                "{}.{}({})",
                base.pg_chain_base(),
                method.name(),
                arguments
                    .iter()
                    .map(|argument| argument.pg_text(false))
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            Self::Exists(expression) => format!("exists ({})", expression.pg_text(false)),
            Self::Unary(UnaryOp::Not, expression) => format!("!({})", expression.pg_text(false)),
            Self::Unary(operator, expression) => {
                let sign = if matches!(operator, UnaryOp::Plus) {
                    "+"
                } else {
                    "-"
                };
                wrap(format!("{sign}{}", operand(expression, self)))
            }
            Self::Binary(left, operator, right) => wrap(format!(
                "{} {} {}",
                operand(left, self),
                operator.name(),
                operand(right, self)
            )),
            Self::LikeRegex(left, pattern, flags) => {
                let pattern = match pattern.as_ref() {
                    Self::Literal(JsonValue::String(text)) => quoted(text),
                    other => other.pg_text(false),
                };
                let mut text = format!("{} like_regex {pattern}", operand(left, self));
                if !flags.is_empty() {
                    let mut ordered = String::new();
                    for flag in ['i', 's', 'm', 'x', 'q'] {
                        if flags.contains(flag) {
                            ordered.push(flag);
                        }
                    }
                    text.push_str(&format!(" flag \"{ordered}\""));
                }
                wrap(text)
            }
            Self::IsUnknown(expression) => format!("({}) is unknown", expression.pg_text(false)),
            Self::Last => "last".to_string(),
        }
    }
}

impl Expr {
    fn canonical_text(&self) -> String {
        match self {
            Self::Root => "$".to_string(),
            Self::Current => "@".to_string(),
            Self::Variable(name) => format!("${}", quoted(name)),
            Self::Literal(value) => value.to_string(),
            Self::Member(base, name) => format!("{}.{}", base.canonical_text(), quoted(name)),
            Self::MemberWildcard(base) => format!("{}.*", base.canonical_text()),
            Self::Descendant(base, bounds) => {
                format!("{}.**{}", base.canonical_text(), bounds.suffix())
            }
            Self::Array(base, selectors) => format!(
                "{}[{}]",
                base.canonical_text(),
                selectors
                    .iter()
                    .map(ArraySelector::canonical_text)
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            Self::Filter(base, predicate) => {
                let predicate = predicate.canonical_text();
                if predicate.starts_with('(') && predicate.ends_with(')') {
                    format!("{}?{predicate}", base.canonical_text())
                } else {
                    format!("{}?({predicate})", base.canonical_text())
                }
            }
            Self::Method(base, method, arguments) => format!(
                "{}.{}({})",
                base.canonical_text(),
                method.name(),
                arguments
                    .iter()
                    .map(Self::canonical_text)
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            Self::Exists(expression) => format!("exists({})", expression.canonical_text()),
            Self::Unary(operator, expression) => format!(
                "{}{}",
                match operator {
                    UnaryOp::Not => "!",
                    UnaryOp::Plus => "+",
                    UnaryOp::Minus => "-",
                },
                expression.canonical_text()
            ),
            Self::Binary(left, operator, right) => format!(
                "({} {} {})",
                left.canonical_text(),
                operator.name(),
                right.canonical_text()
            ),
            Self::LikeRegex(left, pattern, flags) => {
                let flags = if flags.is_empty() {
                    String::new()
                } else {
                    format!(" flag {}", quoted(flags))
                };
                format!(
                    "({} like_regex {}{flags})",
                    left.canonical_text(),
                    pattern.canonical_text()
                )
            }
            Self::IsUnknown(expression) => format!("({} is unknown)", expression.canonical_text()),
            Self::Last => "last".to_string(),
        }
    }

    fn required_member_keys(&self, output: &mut Vec<String>) {
        match self {
            Self::Member(base, name) => {
                base.required_member_keys(output);
                output.push(name.clone());
            }
            Self::MemberWildcard(base)
            | Self::Descendant(base, ..)
            | Self::Array(base, ..)
            | Self::Method(base, ..) => base.required_member_keys(output),
            Self::Filter(base, _) => base.required_member_keys(output),
            Self::Exists(expression) | Self::Unary(_, expression) | Self::IsUnknown(expression) => {
                expression.required_member_keys(output)
            }
            Self::Root
            | Self::Current
            | Self::Variable(_)
            | Self::Literal(_)
            | Self::Last
            | Self::Binary(..)
            | Self::LikeRegex(..) => {}
        }
    }

    fn evaluate(&self, context: &EvalContext<'_>) -> Result<Vec<JsonValue>> {
        match self {
            Self::Root => Ok(vec![context.root.clone()]),
            Self::Current => Ok(vec![context.current.clone()]),
            Self::Variable(name) => context
                .variables
                .get(name)
                .cloned()
                .map(|value| vec![value])
                .ok_or_else(|| {
                    SqlError::data_exception(
                        "42704",
                        format!("could not find jsonpath variable {}", quoted(name)),
                        None,
                    )
                }),
            Self::Literal(value) => Ok(vec![value.clone()]),
            Self::Member(base, name) => {
                let mut output = Vec::new();
                for value in base.evaluate(context)? {
                    member_values(&value, name, context.mode, &mut output)?;
                }
                Ok(output)
            }
            Self::MemberWildcard(base) => {
                let mut output = Vec::new();
                for value in base.evaluate(context)? {
                    match value {
                        JsonValue::Object(_) if datetime::is_item(&value) => {
                            if context.mode == Mode::Strict {
                                return Err(execution_error(
                                    "jsonpath wildcard member accessor can only be applied to an object",
                                ));
                            }
                        }
                        JsonValue::Object(object) => output.extend(object.into_values()),
                        JsonValue::Array(values) if context.mode == Mode::Lax => {
                            for value in values {
                                match value {
                                    JsonValue::Object(object) if !datetime::is_item(&value) => {
                                        output.extend(object.into_values())
                                    }
                                    _ => output.push(value),
                                }
                            }
                        }
                        _ if context.mode == Mode::Strict => return Err(execution_error(
                            "jsonpath wildcard member accessor can only be applied to an object",
                        )),
                        _ => {}
                    }
                }
                Ok(output)
            }
            Self::Descendant(base, bounds) => {
                let mut output = Vec::new();
                for value in base.evaluate(context)? {
                    descendants(&value, 0, *bounds, &mut output);
                }
                Ok(output)
            }
            Self::Array(base, selectors) => {
                let mut output = Vec::new();
                for value in base.evaluate(context)? {
                    match value {
                        JsonValue::Array(values) => {
                            for selector in selectors {
                                selector.select(&values, context, &mut output)?;
                            }
                        }
                        value if context.mode == Mode::Lax => {
                            let values = vec![value];
                            for selector in selectors {
                                selector.select(&values, context, &mut output)?;
                            }
                        }
                        _ => {
                            let accessor =
                                if matches!(selectors.as_slice(), [ArraySelector::Wildcard]) {
                                    "wildcard array accessor"
                                } else {
                                    "array accessor"
                                };
                            return Err(SqlError::data_exception(
                                "22039",
                                format!("jsonpath {accessor} can only be applied to an array"),
                                None,
                            ));
                        }
                    }
                }
                Ok(output)
            }
            Self::Filter(base, predicate) => {
                let mut output = Vec::new();
                for value in base.evaluate(context)? {
                    let candidates = match value {
                        JsonValue::Array(values) if context.mode == Mode::Lax => values,
                        value => vec![value],
                    };
                    for value in candidates {
                        let local = EvalContext {
                            current: &value,
                            ..*context
                        };
                        if predicate.truth(&local)? == Truth::True {
                            output.push(value);
                        }
                    }
                }
                Ok(output)
            }
            Self::Method(base, method, arguments) => {
                let mut output = Vec::new();
                for value in base.evaluate(context)? {
                    match value {
                        // Lax mode applies an item method to an array's
                        // elements (all but .type() and .size()).
                        JsonValue::Array(values)
                            if context.mode == Mode::Lax
                                && !matches!(method, Method::Type | Method::Size) =>
                        {
                            for value in values {
                                apply_method(*method, arguments, value, context, &mut output)?;
                            }
                        }
                        value => apply_method(*method, arguments, value, context, &mut output)?,
                    }
                }
                Ok(output)
            }
            Self::Exists(expression) => {
                let result = expression
                    .predicate_items(context)?
                    .map_or(Truth::Unknown, |values| Truth::from(!values.is_empty()));
                Ok(vec![truth_json(result)])
            }
            Self::Unary(UnaryOp::Not, expression) => {
                Ok(vec![truth_json(match expression.truth(context)? {
                    Truth::True => Truth::False,
                    Truth::False => Truth::True,
                    Truth::Unknown => Truth::Unknown,
                })])
            }
            Self::Unary(operator @ (UnaryOp::Plus | UnaryOp::Minus), expression) => expression
                .evaluate(context)?
                .into_iter()
                .map(|value| unary_number(*operator, value))
                .collect(),
            Self::Binary(left, operator, right) => match operator {
                BinaryOp::Or | BinaryOp::And => Ok(vec![truth_json(self.truth(context)?)]),
                BinaryOp::Eq
                | BinaryOp::NotEq
                | BinaryOp::Lt
                | BinaryOp::LtEq
                | BinaryOp::Gt
                | BinaryOp::GtEq => {
                    let Some(left) = left.predicate_items(context)? else {
                        return Ok(vec![JsonValue::Null]);
                    };
                    let Some(right) = right.predicate_items(context)? else {
                        return Ok(vec![JsonValue::Null]);
                    };
                    let truth = compare_sequences(&left, *operator, &right, context)?;
                    Ok(vec![truth_json(truth)])
                }
                BinaryOp::Add
                | BinaryOp::Subtract
                | BinaryOp::Multiply
                | BinaryOp::Divide
                | BinaryOp::Modulo => arithmetic_sequences(
                    &left.evaluate(context)?,
                    *operator,
                    &right.evaluate(context)?,
                ),
                BinaryOp::StartsWith => {
                    let Some(left) = left.predicate_items(context)? else {
                        return Ok(vec![JsonValue::Null]);
                    };
                    let Some(right) = right.predicate_items(context)? else {
                        return Ok(vec![JsonValue::Null]);
                    };
                    let left = comparison_items(&left, context.mode);
                    let outcomes = left.iter().flat_map(|left| {
                        right.iter().map(move |right| {
                            Ok(match (left.as_str(), right.as_str()) {
                                (Some(left), Some(right)) => Truth::from(left.starts_with(right)),
                                _ => Truth::Unknown,
                            })
                        })
                    });
                    Ok(vec![truth_json(predicate_truth(outcomes, context.mode)?)])
                }
            },
            Self::LikeRegex(left, pattern, flags) => {
                let patterns = pattern.evaluate(context)?;
                let [JsonValue::String(pattern)] = patterns.as_slice() else {
                    return Ok(vec![JsonValue::Null]);
                };
                crate::reject_oversized_regex(pattern)?;
                let mut builder = RegexBuilder::new(pattern);
                builder.size_limit(1 << 20).dfa_size_limit(1 << 20);
                for flag in flags.chars() {
                    match flag {
                        'i' => {
                            builder.case_insensitive(true);
                        }
                        'm' => {
                            builder.multi_line(true);
                        }
                        's' => {
                            builder.dot_matches_new_line(true);
                        }
                        'q' => {
                            builder = RegexBuilder::new(&regex::escape(pattern));
                        }
                        'x' => {
                            builder.ignore_whitespace(true);
                        }
                        _ => {
                            return Err(syntax_error(format!(
                                "unrecognized jsonpath regular expression flag '{flag}'"
                            )))
                        }
                    }
                }
                let regex = builder.build().map_err(|error| {
                    execution_error(format!("invalid regular expression: {error}"))
                })?;
                let Some(left) = left.predicate_items(context)? else {
                    return Ok(vec![JsonValue::Null]);
                };
                let outcomes = comparison_items(&left, context.mode)
                    .into_iter()
                    .map(|value| {
                        Ok(value
                            .as_str()
                            .map_or(Truth::Unknown, |value| Truth::from(regex.is_match(value))))
                    });
                Ok(vec![truth_json(predicate_truth(outcomes, context.mode)?)])
            }
            Self::IsUnknown(expression) => Ok(vec![JsonValue::Bool(
                expression.truth(context)? == Truth::Unknown,
            )]),
            Self::Last => match context.last {
                Some(last) => Ok(vec![JsonValue::from(last)]),
                None => Err(execution_error(
                    "evaluating jsonpath LAST outside of array subscript",
                )),
            },
        }
    }

    fn predicate_items(&self, context: &EvalContext<'_>) -> Result<Option<Vec<JsonValue>>> {
        match self.evaluate(context) {
            Ok(values) => Ok(Some(values)),
            Err(error) if is_suppressible(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn truth(&self, context: &EvalContext<'_>) -> Result<Truth> {
        match self {
            Self::Binary(left, BinaryOp::Or, right) => {
                let left = left.truth(context)?;
                if left == Truth::True {
                    return Ok(Truth::True);
                }
                let right = right.truth(context)?;
                Ok(match (left, right) {
                    (_, Truth::True) => Truth::True,
                    (Truth::False, Truth::False) => Truth::False,
                    _ => Truth::Unknown,
                })
            }
            Self::Binary(left, BinaryOp::And, right) => {
                let left = left.truth(context)?;
                if left == Truth::False {
                    return Ok(Truth::False);
                }
                let right = right.truth(context)?;
                Ok(match (left, right) {
                    (_, Truth::False) => Truth::False,
                    (Truth::True, Truth::True) => Truth::True,
                    _ => Truth::Unknown,
                })
            }
            _ => {
                let values = self.evaluate(context)?;
                if values.len() != 1 {
                    return Ok(Truth::Unknown);
                }
                Ok(match values.first() {
                    Some(JsonValue::Bool(true)) => Truth::True,
                    Some(JsonValue::Bool(false)) => Truth::False,
                    _ => Truth::Unknown,
                })
            }
        }
    }
}

impl ArraySelector {
    fn canonical_text(&self) -> String {
        match self {
            Self::Wildcard => "*".to_string(),
            Self::Index(endpoint) => endpoint.canonical_text(),
            Self::Range(start, end) => {
                format!("{} to {}", start.canonical_text(), end.canonical_text())
            }
        }
    }

    fn select(
        &self,
        values: &[JsonValue],
        context: &EvalContext<'_>,
        output: &mut Vec<JsonValue>,
    ) -> Result<()> {
        let last = i64::try_from(values.len())
            .map_err(|_| execution_error("jsonpath array is too large"))?
            - 1;
        let (start, end) = match self {
            Self::Wildcard => {
                output.extend_from_slice(values);
                return Ok(());
            }
            Self::Index(endpoint) => {
                let index = i64::from(endpoint.resolve(last, context)?);
                (index, index)
            }
            Self::Range(start, end) => (
                i64::from(start.resolve(last, context)?),
                i64::from(end.resolve(last, context)?),
            ),
        };
        if context.mode == Mode::Strict && (start < 0 || start > end || end > last) {
            return Err(array_subscript_error(
                "jsonpath array subscript is out of bounds",
            ));
        }

        // Lax ranges intersect the existing array positions.
        let start = start.max(0);
        let end = end.min(last);
        if start <= end {
            output.extend_from_slice(&values[start as usize..=end as usize]);
        }
        Ok(())
    }
}

fn array_subscript_error(message: &'static str) -> SqlError {
    SqlError::data_exception("22033", message, None)
}

impl Endpoint {
    fn canonical_text(&self) -> String {
        self.0.pg_text(false)
    }

    fn resolve(&self, last: i64, context: &EvalContext<'_>) -> Result<i32> {
        let local = EvalContext {
            last: Some(last),
            ..*context
        };
        let values = self.0.evaluate(&local)?;
        let [JsonValue::Number(number)] = values.as_slice() else {
            return Err(array_subscript_error(
                "jsonpath array subscript is not a single numeric value",
            ));
        };
        let range_error =
            || array_subscript_error("jsonpath array subscript is out of integer range");
        // Truncate as a PostgreSQL numeric before checking the int4 limits.
        let number = crate::PgNumeric::from_decimal_text(&number.to_string())
            .map_err(|_| range_error())?
            .to_decimal_text();
        let integral = number
            .split_once('.')
            .map_or(number.as_str(), |(integer, _)| integer);
        integral.parse().map_err(|_| range_error())
    }
}

impl BinaryOp {
    fn name(self) -> &'static str {
        match self {
            Self::Or => "||",
            Self::And => "&&",
            Self::Eq => "==",
            Self::NotEq => "!=",
            Self::Lt => "<",
            Self::LtEq => "<=",
            Self::Gt => ">",
            Self::GtEq => ">=",
            Self::Add => "+",
            Self::Subtract => "-",
            Self::Multiply => "*",
            Self::Divide => "/",
            Self::Modulo => "%",
            Self::StartsWith => "starts with",
        }
    }
}

impl Method {
    fn name(self) -> &'static str {
        match self {
            Self::Type => "type",
            Self::Size => "size",
            Self::Double => "double",
            Self::Ceiling => "ceiling",
            Self::Floor => "floor",
            Self::Abs => "abs",
            Self::KeyValue => "keyvalue",
            Self::BigInt => "bigint",
            Self::Boolean => "boolean",
            Self::Decimal => "decimal",
            Self::Integer => "integer",
            Self::Number => "number",
            Self::String => "string",
            Self::Date => "date",
            Self::Time => "time",
            Self::TimeTz => "time_tz",
            Self::Timestamp => "timestamp",
            Self::TimestampTz => "timestamp_tz",
            Self::DateTime => "datetime",
        }
    }
}

fn quoted(value: &str) -> String {
    serde_json::to_string(value).expect("JSON string serialization is infallible")
}

fn member_values(
    value: &JsonValue,
    name: &str,
    mode: Mode,
    output: &mut Vec<JsonValue>,
) -> Result<()> {
    match value {
        JsonValue::Object(object) if !datetime::is_item(value) => match object.get(name) {
            Some(value) => output.push(value.clone()),
            None if mode == Mode::Strict => {
                return Err(execution_error(format!(
                    "JSON object does not contain key {}",
                    quoted(name)
                )))
            }
            None => {}
        },
        JsonValue::Array(values) if mode == Mode::Lax => {
            for value in values {
                member_values(value, name, mode, output)?;
            }
        }
        _ if mode == Mode::Strict => {
            return Err(execution_error(
                "jsonpath member accessor can only be applied to an object",
            ))
        }
        _ => {}
    }
    Ok(())
}

fn descendants(
    value: &JsonValue,
    depth: usize,
    bounds: DescendantBounds,
    output: &mut Vec<JsonValue>,
) {
    match bounds {
        DescendantBounds::Levels(minimum, maximum) => {
            if depth >= minimum && maximum.is_none_or(|maximum| depth <= maximum) {
                output.push(value.clone());
            }
            if maximum.is_some_and(|maximum| depth >= maximum) {
                return;
            }
        }
        DescendantBounds::LastToLevel(_) => return,
        DescendantBounds::Leaves => {}
    }
    match value {
        JsonValue::Array(values) => {
            for value in values {
                descendants(value, depth + 1, bounds, output);
            }
        }
        JsonValue::Object(object) if !datetime::is_item(value) => {
            if matches!(bounds, DescendantBounds::Leaves) {
                // JSONB visits object members by key byte length, then by bytes.
                let mut members: Vec<_> = object.iter().collect();
                members.sort_unstable_by(|(left, _), (right, _)| {
                    left.len().cmp(&right.len()).then_with(|| left.cmp(right))
                });
                for (_, value) in members {
                    descendants(value, depth + 1, bounds, output);
                }
            } else {
                for value in object.values() {
                    descendants(value, depth + 1, bounds, output);
                }
            }
        }
        _ if depth > 0 && matches!(bounds, DescendantBounds::Leaves) => output.push(value.clone()),
        _ => {}
    }
}

fn truth_json(truth: Truth) -> JsonValue {
    match truth {
        Truth::True => JsonValue::Bool(true),
        Truth::False => JsonValue::Bool(false),
        Truth::Unknown => JsonValue::Null,
    }
}

fn compare_sequences(
    left: &[JsonValue],
    operator: BinaryOp,
    right: &[JsonValue],
    context: &EvalContext<'_>,
) -> Result<Truth> {
    let left = comparison_items(left, context.mode);
    let right = comparison_items(right, context.mode);
    let outcomes = left.iter().flat_map(|left| {
        right.iter().map(move |right| {
            let comparison = compare_json_values(left, right, context.timezone_aware)?;
            Ok(match comparison {
                Comparison::Ordered(ordering) => Truth::from(match operator {
                    BinaryOp::Eq => ordering == Ordering::Equal,
                    BinaryOp::NotEq => ordering != Ordering::Equal,
                    BinaryOp::Lt => ordering == Ordering::Less,
                    BinaryOp::LtEq => ordering != Ordering::Greater,
                    BinaryOp::Gt => ordering == Ordering::Greater,
                    BinaryOp::GtEq => ordering != Ordering::Less,
                    _ => unreachable!(),
                }),
                Comparison::NullMismatch => Truth::from(matches!(operator, BinaryOp::NotEq)),
                Comparison::Unknown => Truth::Unknown,
            })
        })
    });
    predicate_truth(outcomes, context.mode)
}

fn predicate_truth(outcomes: impl IntoIterator<Item = Result<Truth>>, mode: Mode) -> Result<Truth> {
    let mut result = Truth::False;
    for outcome in outcomes {
        let outcome = match outcome {
            Ok(truth) => truth,
            Err(error) if is_suppressible(&error) => Truth::Unknown,
            Err(error) => return Err(error),
        };
        match (mode, outcome) {
            (Mode::Strict, Truth::Unknown) => return Ok(Truth::Unknown),
            (Mode::Lax, Truth::True) => return Ok(Truth::True),
            (Mode::Strict, Truth::True) => result = Truth::True,
            (Mode::Lax, Truth::Unknown) => result = Truth::Unknown,
            (_, Truth::False) => {}
        }
    }
    Ok(result)
}

fn is_datetime_method(method: Method) -> bool {
    matches!(
        method,
        Method::Date
            | Method::Time
            | Method::TimeTz
            | Method::Timestamp
            | Method::TimestampTz
            | Method::DateTime
    )
}

fn comparison_items(values: &[JsonValue], mode: Mode) -> Vec<&JsonValue> {
    if mode == Mode::Strict {
        return values.iter().collect();
    }
    values
        .iter()
        .flat_map(|value| match value {
            JsonValue::Array(values) => values.iter().collect::<Vec<_>>(),
            value => vec![value],
        })
        .collect()
}

enum Comparison {
    Ordered(Ordering),
    NullMismatch,
    Unknown,
}

/// PostgreSQL's `compareItems`.
fn compare_json_values(
    left: &JsonValue,
    right: &JsonValue,
    timezone_aware: bool,
) -> Result<Comparison> {
    let ordered =
        |ordering: Option<Ordering>| Ok(ordering.map_or(Comparison::Unknown, Comparison::Ordered));
    match (left, right) {
        (JsonValue::Null, JsonValue::Null) => ordered(Some(Ordering::Equal)),
        (JsonValue::Null, _) | (_, JsonValue::Null) => Ok(Comparison::NullMismatch),
        (JsonValue::Bool(left), JsonValue::Bool(right)) => ordered(Some(left.cmp(right))),
        (JsonValue::String(left), JsonValue::String(right)) => ordered(Some(left.cmp(right))),
        (JsonValue::Number(left), JsonValue::Number(right)) => ordered(
            crate::pg_typed_compare(
                "numeric",
                &SqlValue::String(left.to_string()),
                &SqlValue::String(right.to_string()),
            )
            .ok(),
        ),
        _ => match (
            datetime::Item::from_json(left),
            datetime::Item::from_json(right),
        ) {
            (Some(left), Some(right)) => ordered(datetime::compare(left, right, timezone_aware)?),
            // Arrays and objects are not comparable.
            _ => Ok(Comparison::Unknown),
        },
    }
}

fn unary_number(operator: UnaryOp, value: JsonValue) -> Result<JsonValue> {
    let JsonValue::Number(number) = value else {
        return Err(execution_error(
            "jsonpath numeric operation requires a number",
        ));
    };
    let mut numeric = crate::PgNumeric::from_decimal_text(&number.to_string())
        .map_err(|_| execution_error("invalid jsonpath numeric value"))?;
    if matches!(operator, UnaryOp::Minus) {
        if let crate::PgNumeric::Finite {
            negative,
            coefficient,
            ..
        } = &mut numeric
        {
            *negative = coefficient != "0" && !*negative;
        }
    }
    numeric_json_value(numeric.to_decimal_text())
}

fn arithmetic_sequences(
    left: &[JsonValue],
    operator: BinaryOp,
    right: &[JsonValue],
) -> Result<Vec<JsonValue>> {
    if left.len() != 1 || right.len() != 1 {
        return Err(execution_error(
            "jsonpath arithmetic operands must contain one numeric item",
        ));
    }
    let (JsonValue::Number(left), JsonValue::Number(right)) = (&left[0], &right[0]) else {
        return Err(execution_error(
            "jsonpath arithmetic operands must be numeric",
        ));
    };
    let operator = match operator {
        BinaryOp::Add => sqlparser::ast::BinaryOperator::Plus,
        BinaryOp::Subtract => sqlparser::ast::BinaryOperator::Minus,
        BinaryOp::Multiply => sqlparser::ast::BinaryOperator::Multiply,
        BinaryOp::Divide => sqlparser::ast::BinaryOperator::Divide,
        BinaryOp::Modulo => sqlparser::ast::BinaryOperator::Modulo,
        _ => unreachable!(),
    };
    let result = crate::eval_pg_numeric_arithmetic(
        SqlValue::String(left.to_string()),
        &operator,
        SqlValue::String(right.to_string()),
    )?;
    Ok(vec![numeric_json_value(result.to_cell())?])
}

fn numeric_json_value(value: String) -> Result<JsonValue> {
    value
        .parse::<Number>()
        .map(JsonValue::Number)
        .map_err(|_| execution_error("invalid jsonpath numeric result"))
}

fn finite_json_number(value: f64) -> Result<JsonValue> {
    if value.fract() == 0.0 && value >= i64::MIN as f64 && value <= i64::MAX as f64 {
        return Ok(JsonValue::Number(Number::from(value as i64)));
    }
    Number::from_f64(value)
        .map(JsonValue::Number)
        .ok_or_else(|| execution_error("jsonpath numeric result is not finite"))
}

fn exact_json_number(value: &str) -> Result<JsonValue> {
    let numeric = crate::PgNumeric::from_decimal_text(value)
        .map_err(|_| execution_error("jsonpath numeric conversion requires a numeric string"))?;
    numeric_json_value(numeric.to_decimal_text())
}

fn increment_decimal_digits(value: &str) -> String {
    let mut digits = value.as_bytes().to_vec();
    for digit in digits.iter_mut().rev() {
        if *digit < b'9' {
            *digit += 1;
            return String::from_utf8(digits).expect("decimal digits are UTF-8");
        }
        *digit = b'0';
    }
    let mut incremented = String::with_capacity(digits.len() + 1);
    incremented.push('1');
    incremented.push_str(std::str::from_utf8(&digits).expect("decimal digits are UTF-8"));
    incremented
}

fn exact_numeric_method(value: &JsonValue, method: Method) -> Result<JsonValue> {
    let JsonValue::Number(value) = value else {
        return Err(execution_error(
            "jsonpath numeric operation requires a number",
        ));
    };
    let numeric = crate::PgNumeric::from_decimal_text(&value.to_string())
        .map_err(|_| execution_error("jsonpath numeric operation requires a number"))?;
    let crate::PgNumeric::Finite {
        negative,
        coefficient,
        display_scale,
    } = numeric
    else {
        return Err(execution_error("jsonpath numeric result is not finite"));
    };
    if matches!(method, Method::Abs) {
        return numeric_json_value(
            crate::PgNumeric::finite(false, coefficient, display_scale)
                .expect("an existing numeric remains valid without its sign")
                .to_decimal_text(),
        );
    }
    if display_scale <= 0 {
        return numeric_json_value(
            crate::PgNumeric::finite(negative, coefficient, display_scale)
                .expect("an existing numeric remains valid")
                .to_decimal_text(),
        );
    }

    let integer_len = coefficient.len().saturating_sub(display_scale as usize);
    let integer = if integer_len == 0 {
        "0"
    } else {
        &coefficient[..integer_len]
    };
    let has_fraction = coefficient[integer_len..]
        .bytes()
        .any(|digit| digit != b'0');
    let away_from_zero = has_fraction
        && matches!(
            (method, negative),
            (Method::Ceiling, false) | (Method::Floor, true)
        );
    let integer = if away_from_zero {
        increment_decimal_digits(integer)
    } else {
        integer.to_string()
    };
    numeric_json_value(
        crate::PgNumeric::finite(negative, integer, 0)
            .expect("integer digits form a valid numeric")
            .to_decimal_text(),
    )
}

fn apply_method(
    method: Method,
    arguments: &[Expr],
    value: JsonValue,
    context: &EvalContext<'_>,
    output: &mut Vec<JsonValue>,
) -> Result<()> {
    let datetime_item = datetime::Item::from_json(&value);
    let result = match method {
        Method::Type if datetime_item.is_some() => JsonValue::String(
            datetime_item
                .expect("checked datetime item")
                .type_name()
                .to_string(),
        ),
        Method::String if datetime_item.is_some() => {
            JsonValue::String(datetime_item.expect("checked datetime item").encode())
        }
        Method::KeyValue if datetime_item.is_some() => {
            return Err(method_type_error(method, "an object"));
        }
        Method::Type => JsonValue::String(
            match value {
                JsonValue::Null => "null",
                JsonValue::Bool(_) => "boolean",
                JsonValue::Number(_) => "number",
                JsonValue::String(_) => "string",
                JsonValue::Array(_) => "array",
                JsonValue::Object(_) => "object",
            }
            .to_string(),
        ),
        Method::Size => JsonValue::Number(Number::from(match &value {
            JsonValue::Array(values) => values.len(),
            _ if context.mode == Mode::Lax => 1,
            _ => {
                return Err(execution_error(
                    "jsonpath item method .size() can only be applied to an array",
                ))
            }
        })),
        Method::Double => match value {
            JsonValue::Number(_) => value,
            JsonValue::String(text) => {
                let parsed =
                    text.trim().parse::<f64>().ok().ok_or_else(|| {
                        method_invalid_argument(&text, method, "double precision")
                    })?;
                if !parsed.is_finite() {
                    return Err(execution_error(
                        "NaN or Infinity is not allowed for jsonpath item method .double()",
                    ));
                }
                finite_json_number(parsed)?
            }
            _ => return Err(method_type_error(method, "a string or numeric value")),
        },
        Method::Number => match value {
            JsonValue::Number(_) => value,
            JsonValue::String(text) => {
                let lower = text.trim().to_ascii_lowercase();
                if matches!(
                    lower.as_str(),
                    "nan" | "infinity" | "-infinity" | "+infinity" | "inf" | "-inf"
                ) {
                    return Err(execution_error(
                        "NaN or Infinity is not allowed for jsonpath item method .number()",
                    ));
                }
                exact_json_number(text.trim())
                    .map_err(|_| method_invalid_argument(&text, method, "numeric"))?
            }
            _ => return Err(method_type_error(method, "a string or numeric value")),
        },
        Method::Decimal => {
            let text = match value {
                JsonValue::Number(value) => value.to_string(),
                JsonValue::String(value) => value,
                _ => return Err(method_type_error(method, "a string or numeric value")),
            };
            let lower = text.trim().to_ascii_lowercase();
            if matches!(
                lower.as_str(),
                "nan" | "infinity" | "-infinity" | "+infinity" | "inf" | "-inf"
            ) {
                return Err(execution_error(
                    "NaN or Infinity is not allowed for jsonpath item method .decimal()",
                ));
            }
            let mut numeric = crate::PgNumeric::from_decimal_text(text.trim())
                .map_err(|_| method_invalid_argument(&text, method, "numeric"))?;
            if !arguments.is_empty() {
                let precision = method_integer_argument(&arguments[0], context)?;
                let scale = if arguments.len() == 2 {
                    method_integer_argument(&arguments[1], context)?
                } else {
                    0
                };
                numeric = numeric
                    .with_typmod(
                        u16::try_from(precision).map_err(|_| {
                            execution_error("jsonpath decimal precision is out of range")
                        })?,
                        i16::try_from(scale).map_err(|_| {
                            execution_error("jsonpath decimal scale is out of range")
                        })?,
                    )
                    .map_err(|_| execution_error("jsonpath decimal value is out of range"))?;
            }
            JsonValue::Number(
                numeric
                    .to_decimal_text()
                    .parse()
                    .map_err(|_| execution_error("jsonpath decimal conversion failed"))?,
            )
        }
        Method::Ceiling | Method::Floor | Method::Abs => exact_numeric_method(&value, method)?,
        Method::BigInt | Method::Integer => {
            let type_name = if matches!(method, Method::Integer) {
                "integer"
            } else {
                "bigint"
            };
            let number = match &value {
                // A numeric rounds to the nearest integer (numeric_int4/8).
                JsonValue::Number(number) => {
                    let text = number.to_string();
                    let rounded = crate::PgNumeric::from_decimal_text(&text)
                        .ok()
                        .and_then(|numeric| numeric.with_typmod(1000, 0).ok())
                        .map(|numeric| numeric.to_decimal_text());
                    rounded
                        .and_then(|text| text.parse::<i64>().ok())
                        .ok_or_else(|| method_invalid_argument(&text, method, type_name))?
                }
                JsonValue::String(text) => text
                    .trim()
                    .parse::<i64>()
                    .map_err(|_| method_invalid_argument(text, method, type_name))?,
                _ => return Err(method_type_error(method, "a string or numeric value")),
            };
            if matches!(method, Method::Integer) && i32::try_from(number).is_err() {
                return Err(method_invalid_argument(
                    &value_text(&value),
                    method,
                    type_name,
                ));
            }
            JsonValue::Number(Number::from(number))
        }
        Method::Boolean => match &value {
            JsonValue::Bool(_) => value,
            JsonValue::Number(number) => match number.as_i64() {
                Some(integer)
                    if number
                        .to_string()
                        .bytes()
                        .all(|b| b.is_ascii_digit() || b == b'-') =>
                {
                    JsonValue::Bool(integer != 0)
                }
                _ => {
                    return Err(method_invalid_argument(
                        &number.to_string(),
                        method,
                        "boolean",
                    ))
                }
            },
            JsonValue::String(text) => match parse_bool_text(text) {
                Some(flag) => JsonValue::Bool(flag),
                None => return Err(method_invalid_argument(text, method, "boolean")),
            },
            _ => {
                return Err(method_type_error(
                    method,
                    "a boolean, string, or numeric value",
                ))
            }
        },
        Method::String => JsonValue::String(match value {
            JsonValue::String(value) => value,
            value @ (JsonValue::Bool(_) | JsonValue::Number(_)) => value.to_string(),
            _ => {
                return Err(method_type_error(
                    method,
                    "a boolean, string, numeric, or datetime value",
                ))
            }
        }),
        Method::KeyValue => {
            let JsonValue::Object(object) = value else {
                return Err(method_type_error(method, "an object"));
            };
            let id = context.keyvalue_counter.get();
            context.keyvalue_counter.set(id.saturating_add(1));
            output.extend(
                object
                    .into_iter()
                    .map(|(key, value)| json!({"id": id, "key": key, "value": value})),
            );
            return Ok(());
        }
        Method::Date
        | Method::Time
        | Method::TimeTz
        | Method::Timestamp
        | Method::TimestampTz
        | Method::DateTime => {
            let JsonValue::String(text) = value else {
                return Err(method_type_error(method, "a string"));
            };
            let target = match method {
                Method::Date => datetime::Target::Date,
                Method::Time => datetime::Target::Time,
                Method::TimeTz => datetime::Target::TimeTz,
                Method::Timestamp => datetime::Target::Timestamp,
                Method::TimestampTz => datetime::Target::TimestampTz,
                _ => datetime::Target::DateTime,
            };
            let (template, precision) = match arguments.first() {
                Some(Expr::Literal(JsonValue::String(template))) => (Some(template.as_str()), None),
                Some(Expr::Literal(JsonValue::Number(number))) => {
                    (None, Some(number.as_i64().ok_or(())))
                }
                _ => (None, None),
            };
            datetime::execute(target, &text, template, precision, context.timezone_aware)?.to_json()
        }
    };
    output.push(result);
    Ok(())
}

/// `argument "X" of jsonpath item method .m() is invalid for type T`.
fn method_invalid_argument(text: &str, method: Method, type_name: &str) -> SqlError {
    SqlError::data_exception(
        "22036",
        format!(
            "argument \"{text}\" of jsonpath item method .{}() is invalid for type {type_name}",
            method.name()
        ),
        Some("jsonpath".to_string()),
    )
}

/// `jsonpath item method .m() can only be applied to ...`.
fn method_type_error(method: Method, what: &str) -> SqlError {
    let code = match method {
        Method::Double
        | Method::Number
        | Method::Decimal
        | Method::BigInt
        | Method::Integer
        | Method::Ceiling
        | Method::Floor
        | Method::Abs
        | Method::Boolean
        | Method::String => "22036",
        Method::KeyValue => "2203C",
        Method::Date
        | Method::Time
        | Method::TimeTz
        | Method::Timestamp
        | Method::TimestampTz
        | Method::DateTime => "22031",
        _ => "22038",
    };
    SqlError::data_exception(
        code,
        format!(
            "jsonpath item method .{}() can only be applied to {what}",
            method.name()
        ),
        Some("jsonpath".to_string()),
    )
}

/// PostgreSQL's `boolin`: unique prefixes of true/false/yes/no, on/off,
/// 1/0, ignoring case and surrounding space.
fn parse_bool_text(text: &str) -> Option<bool> {
    let lower = text.trim().to_ascii_lowercase();
    let prefix_of = |word: &str, minimum: usize| lower.len() >= minimum && word.starts_with(&lower);
    if prefix_of("true", 1) || prefix_of("yes", 1) || prefix_of("on", 2) || lower == "1" {
        Some(true)
    } else if prefix_of("false", 1) || prefix_of("no", 1) || prefix_of("off", 2) || lower == "0" {
        Some(false)
    } else {
        None
    }
}

fn value_text(value: &JsonValue) -> String {
    match value {
        JsonValue::String(text) => text.clone(),
        other => other.to_string(),
    }
}

fn validate_method_argument_count(method: Method, actual: usize) -> Result<()> {
    let valid = match method {
        Method::Decimal => actual <= 2,
        Method::DateTime
        | Method::Time
        | Method::TimeTz
        | Method::Timestamp
        | Method::TimestampTz => actual <= 1,
        _ => actual == 0,
    };
    valid
        .then_some(())
        .ok_or_else(|| syntax_error("invalid number of jsonpath method arguments"))
}

fn method_integer_argument(expression: &Expr, context: &EvalContext<'_>) -> Result<i64> {
    let values = expression.evaluate(context)?;
    let [JsonValue::Number(value)] = values.as_slice() else {
        return Err(execution_error(
            "jsonpath method argument must be an integer",
        ));
    };
    value
        .as_i64()
        .ok_or_else(|| execution_error("jsonpath method argument must be an integer"))
}

fn jsonpath_args(
    name: &str,
    args: &[SqlValue],
) -> Result<Option<(JsonValue, JsonPath, Map<String, JsonValue>, bool)>> {
    if !(2..=4).contains(&args.len()) {
        return Err(SqlError::undefined_function(format!(
            "function {name} expects 2 to 4 arguments"
        )));
    }
    if args.iter().any(|value| matches!(value, SqlValue::Null)) {
        return Ok(None);
    }
    let target = match &args[0] {
        SqlValue::Json(value) => (**value).clone(),
        SqlValue::JsonText(value) => value.parsed().clone(),
        value => serde_json::from_str(&value.to_cell())
            .map_err(|_| SqlError::invalid_text_representation("jsonb", value.to_cell()))?,
    };
    let raw_path = match &args[1] {
        SqlValue::String(value) => value,
        value => {
            return Err(SqlError::invalid_text_representation(
                "jsonpath",
                value.to_cell(),
            ))
        }
    };
    let path = JsonPath::parse(raw_path)?;
    let variables = match args.get(2) {
        None => Map::new(),
        Some(SqlValue::Json(json)) if json.is_object() => {
            json.as_object().expect("checked object").clone()
        }
        Some(SqlValue::JsonText(value)) => value
            .parsed()
            .as_object()
            .cloned()
            .ok_or_else(|| execution_error("jsonpath vars argument must be an object"))?,
        Some(value) => serde_json::from_str::<JsonValue>(&value.to_cell())
            .ok()
            .and_then(|value| value.as_object().cloned())
            .ok_or_else(|| execution_error("jsonpath vars argument must be an object"))?,
    };
    let silent = match args.get(3) {
        None => false,
        Some(SqlValue::Bool(value)) => *value,
        Some(_) => {
            return Err(SqlError::undefined_function(format!(
                "function {name} silent argument must be boolean"
            )))
        }
    };
    Ok(Some((target, path, variables, silent)))
}

pub(crate) fn eval_jsonpath_function_value(
    name: &str,
    args: &[SqlValue],
) -> Result<Option<SqlValue>> {
    let name = name.strip_prefix("pg_catalog.").unwrap_or(name);
    if matches!(name, "jsonpath_in" | "jsonpath_out" | "jsonpath_send") {
        if args.len() != 1 {
            return Err(SqlError::undefined_function(format!(
                "function {name} expects one argument"
            )));
        }
        if matches!(args[0], SqlValue::Null) {
            return Ok(Some(SqlValue::Null));
        }
        let canonical = normalize_jsonpath(&args[0].to_cell())?;
        if name == "jsonpath_send" {
            let mut bytes = vec![1];
            bytes.extend_from_slice(canonical.as_bytes());
            return Ok(Some(SqlValue::String(crate::format_bytea_hex(&bytes))));
        }
        return Ok(Some(SqlValue::String(canonical)));
    }
    let timezone_aware = name.ends_with("_tz");
    let base_name = match name.strip_suffix("_tz").unwrap_or(name) {
        "jsonb_path_exists_opr" => "jsonb_path_exists",
        "jsonb_path_match_opr" => "jsonb_path_match",
        name => name,
    };
    if !matches!(
        base_name,
        "jsonb_path_exists"
            | "jsonb_path_match"
            | "jsonb_path_query_array"
            | "jsonb_path_query_first"
    ) {
        return Ok(None);
    }
    let Some((target, path, variables, silent)) = jsonpath_args(name, args)? else {
        return Ok(Some(SqlValue::Null));
    };
    let result = path.query(&target, &variables, timezone_aware);
    let values = match result {
        Ok(values) => values,
        Err(error) if silent && is_suppressible(&error) => {
            if base_name == "jsonb_path_exists" {
                return Ok(Some(SqlValue::Null));
            }
            Vec::new()
        }
        Err(error) => return Err(error),
    };
    let value = match base_name {
        "jsonb_path_exists" => SqlValue::Bool(!values.is_empty()),
        // `jsonb_path_match_internal`: anything but one boolean or null item
        // is an error unless silent (an empty result included).
        "jsonb_path_match" => match values.as_slice() {
            [JsonValue::Bool(value)] => SqlValue::Bool(*value),
            [JsonValue::Null] => SqlValue::Null,
            _ if silent => SqlValue::Null,
            _ => {
                return Err(SqlError::data_exception(
                    "22038",
                    "single boolean result is expected",
                    Some("jsonpath".to_string()),
                ))
            }
        },
        "jsonb_path_query_array" => SqlValue::Json(JsonValue::Array(values).into()),
        "jsonb_path_query_first" => values
            .into_iter()
            .next()
            .map(SqlValue::json)
            .unwrap_or(SqlValue::Null),
        _ => unreachable!(),
    };
    Ok(Some(value))
}

pub(crate) fn eval_jsonpath_operator_value(
    target: SqlValue,
    path: SqlValue,
    predicate: bool,
) -> Result<SqlValue> {
    if matches!(target, SqlValue::Null) || matches!(path, SqlValue::Null) {
        return Ok(SqlValue::Null);
    }
    eval_jsonpath_function_value(
        if predicate {
            "jsonb_path_match"
        } else {
            "jsonb_path_exists"
        },
        &[
            target,
            path,
            SqlValue::json(json!({}).into()),
            SqlValue::Bool(true),
        ],
    )?
    .ok_or_else(|| SqlError::Unsupported("jsonpath operator is unavailable".to_string()))
}

fn is_suppressible(error: &SqlError) -> bool {
    error.sqlstate() != "42704" && !datetime::is_unsuppressible(error)
}

pub(crate) fn eval_jsonpath_query_values(name: &str, args: &[SqlValue]) -> Result<Vec<SqlValue>> {
    let timezone_aware = name
        .strip_prefix("pg_catalog.")
        .unwrap_or(name)
        .ends_with("_tz");
    let Some((target, path, variables, silent)) = jsonpath_args(name, args)? else {
        return Ok(Vec::new());
    };
    match path.query(&target, &variables, timezone_aware) {
        Ok(values) => Ok(values.into_iter().map(SqlValue::json).collect()),
        Err(error) if silent && is_suppressible(&error) => Ok(Vec::new()),
        Err(error) => Err(error),
    }
}

pub(crate) fn jsonpath_function_pg_type(name: &str) -> Option<&'static str> {
    let name = name.strip_prefix("pg_catalog.").unwrap_or(name);
    let name = name.strip_suffix("_tz").unwrap_or(name);
    match name {
        "jsonpath_in" => Some("jsonpath"),
        "jsonpath_out" => Some("cstring"),
        "jsonpath_send" => Some("bytea"),
        "jsonb_path_exists_opr" | "jsonb_path_match_opr" => Some("bool"),
        "jsonb_path_exists" | "jsonb_path_match" => Some("bool"),
        "jsonb_path_query_array" | "jsonb_path_query_first" | "jsonb_path_query" => Some("jsonb"),
        _ => None,
    }
}

pub(crate) fn normalize_jsonpath(input: &str) -> Result<String> {
    JsonPath::parse(input).map(|path| path.canonical_text())
}

pub(crate) fn jsonpath_index_terms(value: &SqlValue) -> Result<Vec<String>> {
    let SqlValue::String(path) = value else {
        return Ok(Vec::new());
    };
    Ok(JsonPath::parse(path)?
        .required_member_keys()
        .into_iter()
        .map(|key| crate::jsonb_index_key_token(&key))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn query(target: JsonValue, path: &str) -> Vec<JsonValue> {
        JsonPath::parse(path)
            .unwrap()
            .query(&target, &Map::new(), false)
            .unwrap()
    }

    #[test]
    fn members_arrays_filters_and_variables_execute() {
        let target = json!({"a": [1, 2, 3]});
        let path = JsonPath::parse("$.a[*] ? (@ >= $min)").unwrap();
        let variables = Map::from_iter([("min".to_string(), json!(2))]);
        assert_eq!(
            path.query(&target, &variables, false).unwrap(),
            vec![json!(2), json!(3)]
        );
    }

    #[test]
    fn array_ranges_last_and_methods_execute() {
        assert_eq!(
            query(json!({"a": [10, 20, 30]}), "$.a[0 to last - 1]"),
            vec![json!(10), json!(20)]
        );
        assert_eq!(query(json!({"a": [1, 2]}), "$.a.size()"), vec![json!(2)]);
        assert_eq!(query(json!({"a": 1.2}), "$.a.ceiling()"), vec![json!(2)]);
    }

    #[test]
    fn exact_numeric_methods_do_not_round_through_f64() {
        let target: JsonValue = serde_json::from_str(
            r#"{"positive":9007199254740993.1,"negative":-9007199254740993.1,"text":"9007199254740993.1"}"#,
        )
        .unwrap();
        assert_eq!(
            query(target.clone(), "$.positive.ceiling()")[0].to_string(),
            "9007199254740994"
        );
        assert_eq!(
            query(target.clone(), "$.negative.floor()")[0].to_string(),
            "-9007199254740994"
        );
        assert_eq!(
            query(target.clone(), "$.negative.abs()")[0].to_string(),
            "9007199254740993.1"
        );
        assert_eq!(
            query(target, "$.text.number()")[0].to_string(),
            "9007199254740993.1"
        );
    }

    #[test]
    fn strict_mode_reports_structural_errors_while_lax_suppresses_them() {
        assert!(query(json!({}), "$.missing").is_empty());
        assert!(JsonPath::parse("strict $.missing")
            .unwrap()
            .query(&json!({}), &Map::new(), false)
            .is_err());
    }

    #[test]
    fn invalid_paths_are_rejected_at_input() {
        assert!(JsonPath::parse("$.a[").is_err());
        assert!(JsonPath::parse("$.unknown()").is_err());
        assert!(JsonPath::parse("$.a = 1").is_err());
    }
}
