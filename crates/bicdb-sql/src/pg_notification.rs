//! PostgreSQL asynchronous notification statements and their shared limits.
use crate::{Result, SqlError, SqlNotice, SqlResult};
use sqlparser::{
    dialect::PostgreSqlDialect,
    tokenizer::{Token, Tokenizer},
};

#[derive(Debug, PartialEq, Eq)]
pub enum NotificationCommand {
    Listen(String),
    Unlisten(Option<String>),
    Notify { channel: String, payload: String },
}

fn syntax_error(token: Option<&Token>) -> SqlError {
    let message = match token {
        Some(token) => format!("syntax error at or near \"{token}\""),
        None => "syntax error at end of input".to_string(),
    };
    SqlError::data_exception_public("42601", message, None)
}

fn channel_name(token: Option<&Token>) -> Result<(String, Option<SqlNotice>)> {
    let Some(Token::Word(word)) = token else {
        return Err(syntax_error(token));
    };
    let channel = if word.quote_style == Some('"') {
        if word.value.is_empty() {
            return Err(SqlError::data_exception_public(
                "42601",
                "zero-length delimited identifier at or near \"\"\"\"",
                None,
            ));
        }
        word.value.clone()
    } else if word.quote_style.is_none() {
        let folded = word.value.to_ascii_lowercase();
        if !crate::pg_keywords::accepts_column_identifier(&folded) {
            return Err(syntax_error(token));
        }
        folded
    } else {
        return Err(syntax_error(token));
    };

    let clipped = crate::identifier_truncation::clip(&channel);
    let notice = (clipped.len() != channel.len()).then(|| SqlNotice {
        sqlstate: "42622".into(),
        message: format!("identifier \"{channel}\" will be truncated to \"{clipped}\""),
        fields: Vec::new(),
    });
    Ok((clipped.to_string(), notice))
}

/// Recognize a leading notification keyword without tokenizing unrelated SQL.
pub fn notification_command_tag(sql: &str) -> Option<&'static str> {
    let sql = sql.trim_start();
    let end = sql
        .bytes()
        .position(|byte| !byte.is_ascii_alphabetic())
        .unwrap_or(sql.len());
    if sql.as_bytes().get(end).is_some_and(|byte| {
        !byte.is_ascii() || byte.is_ascii_digit() || matches!(byte, b'_' | b'$')
    }) {
        return None;
    }
    let word = &sql[..end];
    if word.eq_ignore_ascii_case("listen") {
        Some("LISTEN")
    } else if word.eq_ignore_ascii_case("unlisten") {
        Some("UNLISTEN")
    } else if word.eq_ignore_ascii_case("notify") {
        Some("NOTIFY")
    } else {
        None
    }
}

/// Parse one wire utility command after normalizing PostgreSQL string constants.
/// LISTEN and NOTIFY use ColId, whereas pg_notify takes text and never clips a channel.
pub fn parse_notification_statement(sql: &str) -> Result<(NotificationCommand, SqlResult)> {
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, sql)
        .tokenize()
        .map_err(|error| SqlError::data_exception_public("42601", error.to_string(), None))?;
    let mut tokens = tokens
        .into_iter()
        .filter(|token| !matches!(token, Token::Whitespace(_)))
        .collect::<Vec<_>>();
    if matches!(tokens.last(), Some(Token::SemiColon)) {
        tokens.pop();
    }
    let [Token::Word(operation), rest @ ..] = tokens.as_slice() else {
        return Err(syntax_error(tokens.first()));
    };
    let tag = (operation.quote_style.is_none())
        .then(|| notification_command_tag(&operation.value))
        .flatten()
        .ok_or_else(|| syntax_error(tokens.first()))?;
    let mut result = SqlResult::command(tag);
    if tag == "UNLISTEN" && matches!(rest.first(), Some(Token::Mul)) {
        if let Some(unexpected) = rest.get(1) {
            return Err(syntax_error(Some(unexpected)));
        }
        return Ok((NotificationCommand::Unlisten(None), result));
    }
    let (channel, notice) = channel_name(rest.first())?;
    let command = match (tag, &rest[1..]) {
        ("LISTEN", []) => NotificationCommand::Listen(channel),
        ("UNLISTEN", []) => NotificationCommand::Unlisten(Some(channel)),
        ("NOTIFY", [] | [Token::Comma, _]) => {
            let payload = match rest.get(2) {
                None => String::new(),
                Some(Token::SingleQuotedString(value) | Token::EscapedStringLiteral(value)) => {
                    value.clone()
                }
                Some(Token::DollarQuotedString(value)) => value.value.clone(),
                token => return Err(syntax_error(token)),
            };
            validate_notification_values(&channel, &payload)?;
            NotificationCommand::Notify { channel, payload }
        }
        ("NOTIFY", [Token::Comma]) => return Err(syntax_error(None)),
        ("NOTIFY", [Token::Comma, _, unexpected, ..]) => {
            return Err(syntax_error(Some(unexpected)));
        }
        (_, unexpected) => return Err(syntax_error(unexpected.first())),
    };
    result.notices.extend(notice);
    Ok((command, result))
}

pub(crate) fn validate_notification_values(channel: &str, payload: &str) -> Result<()> {
    if channel.is_empty() {
        return Err(SqlError::invalid_parameter_value(
            "channel name cannot be empty",
        ));
    }
    if channel.len() > crate::identifier_truncation::MAX_IDENTIFIER_BYTES {
        return Err(SqlError::invalid_parameter_value("channel name too long"));
    }
    if payload.len() >= 8000 {
        return Err(SqlError::invalid_parameter_value("payload string too long"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_full_notification_grammar_and_byte_limits() {
        for (sql, expected) in [
            ("LISTEN MiXeD", NotificationCommand::Listen("mixed".into())),
            (
                r#"LISTEN "a,b "" Quoted""#,
                NotificationCommand::Listen("a,b \" Quoted".into()),
            ),
            (
                r#"LISTEN U&"c!03BB" UESCAPE '!'"#,
                NotificationCommand::Listen("cλ".into()),
            ),
            (
                "LISTEN integer",
                NotificationCommand::Listen("integer".into()),
            ),
            ("UNLISTEN *", NotificationCommand::Unlisten(None)),
            (
                r#"NOTIFY "a,b", $msg$hello, 'again'$msg$"#,
                NotificationCommand::Notify {
                    channel: "a,b".into(),
                    payload: "hello, 'again'".into(),
                },
            ),
            (
                r"NOTIFY mixed, E'line\nnext'",
                NotificationCommand::Notify {
                    channel: "mixed".into(),
                    payload: "line\nnext".into(),
                },
            ),
            (
                "NOTIFY mixed, 'a'\n'b'",
                NotificationCommand::Notify {
                    channel: "mixed".into(),
                    payload: "ab".into(),
                },
            ),
        ] {
            let normalized =
                crate::normalize_client_string_constants(sql, &Default::default()).unwrap();
            let (command, _) = parse_notification_statement(&normalized).unwrap();
            assert_eq!(command, expected, "{sql}");
        }
        let name = format!("{}éxyz", "x".repeat(62));
        let (command, result) =
            parse_notification_statement(&format!("LISTEN \"{name}\"")).unwrap();
        assert_eq!(command, NotificationCommand::Listen("x".repeat(62)));
        assert_eq!(result.notices[0].sqlstate, "42622");
        assert!(result.notices[0].message.contains(&name));

        for sql in [
            "LISTEN select",
            "LISTEN authorization",
            "LISTEN ''",
            "LISTEN \"\"",
            "NOTIFY mixed, 4",
            "NOTIFY mixed, 'a' 'b'",
            "NOTIFY bad.channel",
        ] {
            assert_eq!(
                parse_notification_statement(sql).unwrap_err().sqlstate(),
                "42601",
                "{sql}"
            );
        }
        assert!(
            parse_notification_statement(&format!("NOTIFY mixed, '{}'", "é".repeat(3999))).is_ok()
        );
        assert_eq!(
            parse_notification_statement(&format!("NOTIFY mixed, '{}'", "é".repeat(4000)))
                .unwrap_err()
                .sqlstate(),
            "22023",
        );
    }
}
