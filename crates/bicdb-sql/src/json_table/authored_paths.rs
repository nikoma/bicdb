//! PostgreSQL path names and the plain implicit-path column syntax, which
//! sqlparser's JSON_TABLE AST cannot represent directly.
use super::*;
use sqlparser::keywords::Keyword;
use std::ops::Range;

const PATH_NAMES_VERSION: &str = "pg_json_table_path_names_v1";

#[derive(Default, Deserialize, Serialize)]
pub(super) struct PathNames {
    pub(super) root: Option<String>,
    pub(super) nested: Vec<Option<String>>,
}

impl PathNames {
    pub(super) fn from_carrier(expr: &Expr) -> Option<Self> {
        let Expr::Value(value) = expr else {
            return None;
        };
        let text = literal_text(value)?;
        let (version, names) = serde_json::from_str::<(String, Self)>(&text).ok()?;
        (version == PATH_NAMES_VERSION).then_some(names)
    }
}

struct SourceToken {
    token: Token,
    bytes: Range<usize>,
}

fn keyword(tokens: &[SourceToken], index: usize, expected: Keyword) -> bool {
    matches!(tokens.get(index).map(|token| &token.token), Some(Token::Word(word))
        if word.quote_style.is_none() && word.keyword == expected)
}

fn identifier(token: &Token) -> Option<String> {
    let Token::Word(word) = token else {
        return None;
    };
    let name = normalized_identifier(&word.value, word.quote_style.is_some());
    (!name.is_empty()
        && (word.quote_style.is_some() || crate::pg_keywords::accepts_column_identifier(&name)))
    .then_some(name)
}

fn string_token(token: &Token) -> bool {
    matches!(
        token,
        Token::SingleQuotedString(_)
            | Token::EscapedStringLiteral(_)
            | Token::DollarQuotedString(_)
    )
}

fn close_paren(tokens: &[SourceToken], open: usize) -> Option<usize> {
    if tokens.get(open)?.token != Token::LParen {
        return None;
    }
    let mut depth = 1usize;
    for (index, token) in tokens.iter().enumerate().skip(open + 1) {
        match token.token {
            Token::LParen => depth += 1,
            Token::RParen => {
                depth -= 1;
                if depth == 0 {
                    return Some(index);
                }
            }
            Token::SemiColon => return None,
            _ => {}
        }
    }
    None
}

fn top_level(tokens: &[SourceToken], range: Range<usize>) -> impl Iterator<Item = usize> + '_ {
    let mut depth = 0usize;
    range.filter(move |&index| match tokens[index].token {
        Token::LParen | Token::LBracket => {
            depth += 1;
            false
        }
        Token::RParen | Token::RBracket => {
            depth = depth.saturating_sub(1);
            false
        }
        _ => depth == 0,
    })
}

type Edit = (Range<usize>, String);

fn take_path_alias(
    tokens: &[SourceToken],
    at: &mut usize,
    edits: &mut Vec<Edit>,
) -> Result<Option<String>> {
    if !keyword(tokens, *at, Keyword::AS) {
        return Ok(None);
    }
    let Some(token) = tokens.get(*at + 1) else {
        return Err(SqlError::InvalidSql("invalid JSON_TABLE path name".into()));
    };
    let name = identifier(&token.token).ok_or_else(|| {
        SqlError::InvalidSql(format!("syntax error at or near \"{}\"", token.token))
    })?;
    edits.push((tokens[*at].bytes.start..token.bytes.end, String::new()));
    *at += 2;
    Ok(Some(name))
}

fn lower_columns(
    tokens: &[SourceToken],
    columns: Range<usize>,
    names: &mut PathNames,
    edits: &mut Vec<Edit>,
    depth: usize,
) -> Result<bool> {
    if depth >= 64 {
        return Ok(false);
    }
    let mut start = columns.start;
    for end in top_level(tokens, columns.clone())
        .filter(|&i| tokens[i].token == Token::Comma)
        .chain(std::iter::once(columns.end))
    {
        if start == end {
            return Ok(false);
        }
        if keyword(tokens, start, Keyword::NESTED) {
            let mut path = start + 1;
            if keyword(tokens, path, Keyword::PATH) {
                path += 1;
            }
            if path >= end || !string_token(&tokens[path].token) {
                return Ok(false);
            }
            let mut next = path + 1;
            let alias = take_path_alias(tokens, &mut next, edits)?;
            if !keyword(tokens, next, Keyword::COLUMNS)
                || close_paren(tokens, next + 1) != Some(end - 1)
            {
                return Ok(false);
            }
            names.nested.push(alias);
            if !lower_columns(tokens, next + 2..end - 1, names, edits, depth + 1)? {
                return Ok(false);
            }
        } else if let Some(name) = identifier(&tokens[start].token) {
            // Restrict the new implicit form to a plain name and complete
            // data type. Existing PATH/ordinality and richer clauses stay
            // with their existing parser or refusal path.
            let type_tokens = tokens[start + 1..end]
                .iter()
                .map(|token| token.token.clone())
                .collect();
            let mut parser = Parser::new(&PostgreSqlDialect {}).with_tokens(type_tokens);
            if parser.parse_data_type().is_ok() && parser.peek_token().token == Token::EOF {
                let path = format!("$.{}", serde_json::to_string(&name)?);
                let after_type = tokens[end - 1].bytes.end;
                edits.push((
                    after_type..after_type,
                    format!(" PATH {}", quote_literal(&path)),
                ));
                edits.push((tokens[start].bytes.clone(), quote_ident(&name)));
            }
        }
        start = end + 1;
    }
    Ok(true)
}

pub(crate) fn lower(db: &BicDb, sql: &str) -> Result<Option<String>> {
    if !mentions_json_table(sql) || oracle::is_oracle_database(db)? {
        return Ok(None);
    }
    let Some(spans) = tokens_with_source(&PostgreSqlDialect {}, sql) else {
        return Ok(None);
    };
    let mut offset = 0;
    let mut tokens = Vec::new();
    for (token, source) in spans {
        let end = offset + source.len();
        if !matches!(token, Token::Whitespace(_)) {
            tokens.push(SourceToken {
                token,
                bytes: offset..end,
            });
        }
        offset = end;
    }

    let mut edits = Vec::new();
    for start in 0..tokens.len() {
        if !keyword(&tokens, start, Keyword::JSON_TABLE) {
            continue;
        }
        let Some(close) = close_paren(&tokens, start + 1) else {
            continue;
        };
        let contents = start + 2..close;
        let Some(comma) =
            top_level(&tokens, contents.clone()).find(|&i| tokens[i].token == Token::Comma)
        else {
            continue;
        };
        let mut after_path = comma + 2;
        if after_path >= close || !string_token(&tokens[comma + 1].token) {
            continue;
        }
        let mut local_edits = Vec::new();
        let root = take_path_alias(&tokens, &mut after_path, &mut local_edits)?;
        let Some(columns) = top_level(&tokens, after_path..close).find(|&i| {
            keyword(&tokens, i, Keyword::COLUMNS) && tokens[i + 1].token == Token::LParen
        }) else {
            continue;
        };
        let Some(column_end) = close_paren(&tokens, columns + 1).filter(|end| *end < close) else {
            continue;
        };
        let mut names = PathNames {
            root,
            nested: Vec::new(),
        };
        if !lower_columns(
            &tokens,
            columns + 2..column_end,
            &mut names,
            &mut local_edits,
            0,
        )? {
            continue;
        }
        if names.root.is_some() || names.nested.iter().any(Option::is_some) {
            // Preserve existing PASSING/top-level ON ERROR normalization.
            // If present, that pass wraps this carrier in its usual
            // three-argument wrapper. Only the outer wrapper selects modes.
            let args = serde_json::to_string(&(PATH_NAMES_VERSION, names))?;
            let context = tokens[start + 2].bytes.start;
            let context_end = tokens[comma].bytes.start;
            local_edits.push((context..context, format!("{JT_ARGS_FUNCTION}(")));
            local_edits.push((
                context_end..context_end,
                format!(", NULL, 'empty', {})", quote_literal(&args)),
            ));
        }
        edits.extend(local_edits);
    }
    if edits.is_empty() {
        return Ok(None);
    }
    edits.sort_by_key(|(span, _)| (span.start, span.end));
    let mut out = String::with_capacity(sql.len());
    let mut copied = 0;
    for (span, replacement) in edits {
        if span.start < copied {
            return Ok(None);
        }
        out.push_str(&sql[copied..span.start]);
        out.push_str(&replacement);
        copied = span.end;
    }
    out.push_str(&sql[copied..]);
    Ok(Some(out))
}
