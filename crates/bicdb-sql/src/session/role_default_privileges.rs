//! Role-qualified PostgreSQL default table privileges in ordinary schemas.
use super::owned_objects::{keyword, role_spec, RoleSpec};
use super::*;
use sqlparser::tokenizer::{Token, Tokenizer};

const TABLE_PRIVILEGES: &[&str] = &[
    "SELECT",
    "INSERT",
    "UPDATE",
    "DELETE",
    "TRUNCATE",
    "REFERENCES",
    "TRIGGER",
    "MAINTAIN",
];

struct RoleDefaultPrivileges {
    owners: Vec<RoleSpec>,
    schemas: Vec<String>,
    grantees: Vec<RoleSpec>,
    privileges: Vec<String>,
    grant: bool,
}

fn syntax(message: &str) -> SqlError {
    SqlError::coded("42601", message, None, None)
}

fn take_keyword(tokens: &mut &[&Token], word: &str) -> bool {
    if keyword(tokens.first(), word) {
        *tokens = &tokens[1..];
        true
    } else {
        false
    }
}

fn take_list<T>(
    tokens: &mut &[&Token],
    parse_item: impl Fn(&Token) -> Result<T>,
) -> Result<Vec<T>> {
    let mut items = Vec::new();
    loop {
        let Some((&item, rest)) = tokens.split_first() else {
            return Err(syntax(
                "expected a name or privilege in ALTER DEFAULT PRIVILEGES",
            ));
        };
        items.push(parse_item(item)?);
        *tokens = rest;
        if tokens.first() != Some(&&Token::Comma) {
            return Ok(items);
        }
        *tokens = &tokens[1..];
    }
}

fn validate_name(name: &str) -> Result<()> {
    // Role names are normalized by the stored role catalog. Default ACL
    // matching also folds schema names. Reject spellings those paths could
    // otherwise attach to a different role or schema.
    if !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    {
        Ok(())
    } else {
        Err(SqlError::Unsupported(
            "ALTER DEFAULT PRIVILEGES requires canonical role and schema names".into(),
        ))
    }
}

fn parse_role(token: &Token) -> Result<RoleSpec> {
    let role = role_spec(Some(&token))
        .ok_or_else(|| syntax("expected role name in ALTER DEFAULT PRIVILEGES"))?;
    if let RoleSpec::Name(name) = &role {
        validate_name(name)?;
        if matches!(token, Token::Word(word) if word.quote_style.is_none())
            && !crate::pg_keywords::accepts_non_reserved_word(name)
        {
            return Err(syntax("expected role name in ALTER DEFAULT PRIVILEGES"));
        }
        if name == "none" {
            return Err(SqlError::coded(
                "42939",
                "role name \"none\" is reserved",
                None,
                None,
            ));
        }
    }
    Ok(role)
}

fn parse_schema(token: &Token) -> Result<String> {
    let Token::Word(word) = token else {
        return Err(syntax("expected schema name in ALTER DEFAULT PRIVILEGES"));
    };
    let name = if word.quote_style.is_some() {
        word.value.clone()
    } else {
        let name = word.value.to_ascii_lowercase();
        if !crate::pg_keywords::accepts_column_identifier(&name) {
            return Err(syntax("expected schema name in ALTER DEFAULT PRIVILEGES"));
        }
        name
    };
    validate_name(&name)?;
    Ok(name)
}

fn parse(db: &BicDb, sql: &str) -> Result<Option<RoleDefaultPrivileges>> {
    let (sql, _) = trim_leading_sql_comments_with_offset(sql.trim_start());
    if !sql
        .get(..5)
        .is_some_and(|head| head.eq_ignore_ascii_case("ALTER"))
        || !sql
            .as_bytes()
            .windows(10)
            .any(|part| part.eq_ignore_ascii_case(b"privileges"))
    {
        return Ok(None);
    }
    reject_oversized_sql(sql)?;
    let raw = Tokenizer::new(&PostgreSqlDialect {}, sql)
        .tokenize()
        .map_err(|error| SqlError::InvalidSql(error.to_string()))?;
    let tokens = raw
        .iter()
        .filter(|token| !matches!(token, Token::Whitespace(_)))
        .collect::<Vec<_>>();
    let mut tokens = tokens.as_slice();
    while tokens.last() == Some(&&Token::SemiColon) {
        tokens = &tokens[..tokens.len() - 1];
    }
    if !take_keyword(&mut tokens, "ALTER")
        || !take_keyword(&mut tokens, "DEFAULT")
        || !take_keyword(&mut tokens, "PRIVILEGES")
        || tokens.contains(&&Token::SemiColon)
        || !tokens
            .iter()
            .take_while(|token| !keyword(Some(token), "GRANT") && !keyword(Some(token), "REVOKE"))
            .any(|token| keyword(Some(token), "FOR"))
        || oracle::is_oracle_database(db)?
    {
        return Ok(None);
    }

    let mut owners = None;
    let mut schemas = None;
    loop {
        if take_keyword(&mut tokens, "FOR") {
            if owners.is_some() {
                return Err(syntax("conflicting or redundant options"));
            }
            if !take_keyword(&mut tokens, "ROLE") && !take_keyword(&mut tokens, "USER") {
                return Err(syntax("expected ROLE or USER after FOR"));
            }
            owners = Some(take_list(&mut tokens, parse_role)?);
        } else if take_keyword(&mut tokens, "IN") {
            if schemas.is_some() {
                return Err(syntax("conflicting or redundant options"));
            }
            if !take_keyword(&mut tokens, "SCHEMA") {
                return Err(syntax("expected SCHEMA after IN"));
            }
            schemas = Some(take_list(&mut tokens, parse_schema)?);
        } else {
            break;
        }
    }
    let owners = owners.ok_or_else(|| syntax("expected FOR ROLE or FOR USER"))?;
    let schemas = schemas.ok_or_else(|| {
        SqlError::Unsupported("role-qualified global default privileges are not supported".into())
    })?;

    let grant = take_keyword(&mut tokens, "GRANT");
    if !grant {
        if !take_keyword(&mut tokens, "REVOKE") {
            return Err(syntax(
                "expected GRANT or REVOKE in ALTER DEFAULT PRIVILEGES",
            ));
        }
        if take_keyword(&mut tokens, "GRANT") {
            return Err(SqlError::Unsupported(
                "default privilege grant options are not supported".into(),
            ));
        }
    }

    let privileges = if take_keyword(&mut tokens, "ALL") {
        take_keyword(&mut tokens, "PRIVILEGES");
        TABLE_PRIVILEGES
            .iter()
            .map(|name| (*name).to_string())
            .collect()
    } else {
        take_list(&mut tokens, |token| {
            TABLE_PRIVILEGES
                .iter()
                .find(|name| keyword(Some(&token), name))
                .map(|name| (*name).to_string())
                .ok_or_else(|| SqlError::Unsupported("unsupported default table privilege".into()))
        })?
    };
    if !take_keyword(&mut tokens, "ON") {
        return Err(syntax("expected ON in ALTER DEFAULT PRIVILEGES"));
    }
    if !take_keyword(&mut tokens, "TABLES") {
        return Err(SqlError::Unsupported(
            "role-qualified default privileges support TABLES only".into(),
        ));
    }
    if !take_keyword(&mut tokens, if grant { "TO" } else { "FROM" }) {
        return Err(syntax("expected TO or FROM in ALTER DEFAULT PRIVILEGES"));
    }
    let grantees = take_list(&mut tokens, parse_role)?;
    if grant && take_keyword(&mut tokens, "WITH") {
        return Err(SqlError::Unsupported(
            "default privilege grant options are not supported".into(),
        ));
    }
    if !grant && !take_keyword(&mut tokens, "RESTRICT") && take_keyword(&mut tokens, "CASCADE") {
        return Err(SqlError::Unsupported(
            "CASCADE on default privileges is not supported".into(),
        ));
    }
    if !tokens.is_empty() {
        return Err(syntax(
            "unexpected trailing input in ALTER DEFAULT PRIVILEGES",
        ));
    }

    Ok(Some(RoleDefaultPrivileges {
        owners,
        schemas,
        grantees,
        privileges,
        grant,
    }))
}

/// This utility command has no bind parameters or result columns.
pub(crate) fn is_role_default_privileges(db: &BicDb, sql: &str) -> Result<bool> {
    parse(db, sql).map(|ddl| ddl.is_some())
}

impl SqlSession<'_> {
    pub(super) fn execute_role_default_privileges(
        &mut self,
        sql: &str,
    ) -> Result<Option<SqlResult>> {
        let Some(ddl) = parse(self.db_ref(), sql)? else {
            return Ok(None);
        };
        self.require_transaction_write()?;

        let mut grantees = Vec::new();
        for grantee in ddl.grantees {
            grantees.push(match grantee {
                RoleSpec::Name(name) if name == "public" => name,
                role => self.resolve_existing_role_spec(role)?,
            });
        }
        let mut owners = Vec::new();
        for owner in ddl.owners {
            if matches!(&owner, RoleSpec::Name(name) if name == "public") {
                return Err(SqlError::UndefinedRole {
                    name: "public".into(),
                });
            }
            let owner = self.resolve_existing_role_spec(owner)?;
            if !pg_session_has_privileges_of_role(self.db_ref(), &self.session_gucs, &owner)? {
                return Err(SqlError::coded(
                    "42501",
                    "permission denied to change default privileges",
                    None,
                    None,
                ));
            }
            owners.push(owner);
        }
        for schema in &ddl.schemas {
            if load_namespace(self.db_ref(), schema)?.is_none() {
                return Err(SqlError::coded(
                    "3F000",
                    format!("schema \"{schema}\" does not exist"),
                    None,
                    None,
                ));
            }
        }

        self.with_statement_transaction(|session| {
            for owner in &owners {
                for schema in &ddl.schemas {
                    session.update_default_privileges(
                        owner,
                        schema,
                        PrivilegeObjectType::Table,
                        &grantees,
                        &ddl.privileges,
                        ddl.grant,
                    )?;
                }
            }
            Ok(SqlResult::command("ALTER DEFAULT PRIVILEGES"))
        })
        .map(Some)
    }
}
