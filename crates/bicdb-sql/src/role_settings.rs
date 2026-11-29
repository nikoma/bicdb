//! Per-role session defaults: `ALTER ROLE name SET parameter TO value` and
//! `ALTER ROLE name RESET parameter | ALL`. A login applies its role's
//! defaults before the client's startup parameters, which take precedence.
use crate::*;

fn setting_value(text: &str) -> String {
    let mut values = Vec::new();
    let (mut depth, mut quote, mut start) = (0usize, None::<char>, 0usize);
    let mut parts = Vec::new();
    for (index, ch) in text.char_indices() {
        match (quote, ch) {
            (Some(open), ch) if ch == open => quote = None,
            (Some(_), _) => {}
            (None, '\'' | '"') => quote = Some(ch),
            (None, '(') => depth += 1,
            (None, ')') => depth = depth.saturating_sub(1),
            (None, ',') if depth == 0 => {
                parts.push(&text[start..index]);
                start = index + 1;
            }
            _ => {}
        }
    }
    parts.push(&text[start..]);
    for part in parts {
        let part = part.trim();
        if let Some(inner) = part
            .strip_prefix('\'')
            .and_then(|rest| rest.strip_suffix('\''))
        {
            values.push(inner.replace("''", "'"));
        } else if part.starts_with('"') {
            values.push(part.to_string());
        } else {
            values.push(part.to_ascii_lowercase());
        }
    }
    values.join(", ")
}

pub(crate) enum RoleSettingChange {
    Set(String, String),
    FromCurrent(String),
    Reset(Option<String>),
}

struct RoleSettingStatement {
    role: String,
    role_quoted: bool,
    database: Option<String>,
    change: RoleSettingChange,
}

fn parse(sql: &str) -> Option<RoleSettingStatement> {
    let trimmed = trim_sql_statement(sql);
    let rest = strip_prefix_ci(trimmed, "ALTER ROLE ")
        .or_else(|| strip_prefix_ci(trimmed, "ALTER USER "))?
        .trim_start();
    let role_quoted = rest.starts_with('"');
    let (role, rest) = parse_leading_sql_identifier(rest).ok()?;
    let mut rest = rest.trim_start();
    let database = if let Some(after) = strip_prefix_ci(rest, "IN DATABASE ") {
        let (database, after) = parse_leading_sql_identifier(after).ok()?;
        rest = after.trim_start();
        Some(normalize_database_name(&database))
    } else {
        None
    };
    let statement = |change| {
        Some(RoleSettingStatement {
            role,
            role_quoted,
            database,
            change,
        })
    };
    if let Some(after) = strip_prefix_ci(rest, "SET ") {
        let after = after.trim_start();
        if let Some(parameter) = crate::ddl_alter::setting_from_current(after).ok().flatten() {
            return statement(RoleSettingChange::FromCurrent(parameter));
        }
        let end = after.find(|c: char| c.is_whitespace() || c == '=')?;
        let parameter = after[..end].to_ascii_lowercase();
        let value = after[end..].trim_start();
        let value = value
            .strip_prefix('=')
            .or_else(|| strip_prefix_ci(value, "TO "))?
            .trim();
        if value.eq_ignore_ascii_case("DEFAULT") {
            return statement(RoleSettingChange::Reset(Some(parameter)));
        }
        return statement(RoleSettingChange::Set(parameter, value.to_string()));
    }
    if let Some(after) = strip_prefix_ci(rest, "RESET ") {
        let parameter = after.trim().to_ascii_lowercase();
        return statement(RoleSettingChange::Reset(
            (parameter != "all").then_some(parameter),
        ));
    }
    None
}

/// Binds CURRENT_USER/CURRENT_ROLE/SESSION_USER before catalog replay on other stores.
pub fn resolve_role_setting_subject_for_replay(
    sql: &str,
    gucs: &HashMap<String, String>,
) -> Option<String> {
    let statement = parse(sql)?;
    if statement.role_quoted {
        return None;
    }
    let role = match statement.role.to_ascii_lowercase().as_str() {
        "current_user" | "current_role" => current_user_from_gucs(gucs),
        "session_user" => session_user_from_gucs(gucs),
        _ => return None,
    };
    let sql = trim_sql_statement(sql);
    let subject =
        strip_prefix_ci(sql, "ALTER ROLE ").or_else(|| strip_prefix_ci(sql, "ALTER USER "))?;
    let (_, tail) = parse_leading_sql_identifier(subject).ok()?;
    Some(format!(
        "ALTER ROLE \"{}\"{tail}",
        role.replace('"', "\"\"")
    ))
}

/// The effective value of a successful FROM CURRENT catalog statement.
#[derive(Clone)]
pub struct CatalogSettingCapture {
    parameter: String,
    value: String,
}

impl std::fmt::Debug for CatalogSettingCapture {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CatalogSettingCapture")
            .field("parameter", &self.parameter)
            .finish_non_exhaustive()
    }
}

impl CatalogSettingCapture {
    pub fn memory_estimate(&self) -> usize {
        self.parameter
            .capacity()
            .saturating_add(self.value.capacity())
    }
}

/// Resolve the value once for cross-store replay after the source statement succeeds.
pub fn capture_current_catalog_setting(
    sql: &str,
    gucs: &HashMap<String, String>,
) -> Result<Option<CatalogSettingCapture>> {
    let Some(parameter) = from_current_parameter(sql)? else {
        return Ok(None);
    };
    Ok(Some(CatalogSettingCapture {
        value: require_current_setting(&parameter, gucs)?,
        parameter,
    }))
}

fn from_current_parameter(sql: &str) -> Result<Option<String>> {
    if let Some(statement) = parse(sql) {
        return Ok(match statement.change {
            RoleSettingChange::FromCurrent(parameter) => Some(parameter),
            _ => None,
        });
    }
    Ok(match parse_database_ddl(sql)? {
        Some(DatabaseDdl::SetSettingFromCurrent { setting, .. }) => Some(setting),
        _ => None,
    })
}

fn require_current_setting(parameter: &str, gucs: &HashMap<String, String>) -> Result<String> {
    crate::eval::current_setting_value(parameter, gucs).ok_or_else(|| {
        SqlError::undefined_object(format!(
            "unrecognized configuration parameter \"{parameter}\""
        ))
    })
}

impl SqlSession<'_> {
    /// Replay a single catalog assignment with its source value. The replay
    /// session keeps its own GUCs and security context.
    pub fn replay_catalog_setting(
        &mut self,
        sql: &str,
        capture: &CatalogSettingCapture,
    ) -> Result<SqlResult> {
        if from_current_parameter(sql)?.as_deref() != Some(capture.parameter.as_str()) {
            return Err(SqlError::InvalidSql(
                "catalog setting capture does not match statement".into(),
            ));
        }
        let previous = self.catalog_setting_capture.replace(capture.clone());
        let result = self.execute(sql);
        self.catalog_setting_capture = previous;
        result
    }

    pub(crate) fn catalog_setting_from_current(
        &self,
        parameter: String,
    ) -> Result<RoleSettingChange> {
        let value = match &self.catalog_setting_capture {
            Some(capture) if capture.parameter == parameter => capture.value.clone(),
            Some(_) => {
                return Err(SqlError::InvalidSql(
                    "catalog setting capture does not match statement".into(),
                ));
            }
            None => require_current_setting(&parameter, &self.session_gucs)?,
        };
        Ok(RoleSettingChange::Set(parameter, value))
    }

    pub(crate) fn execute_raw_alter_role_settings(
        &mut self,
        sql: &str,
    ) -> Result<Option<SqlResult>> {
        let Some(statement) = parse(sql) else {
            return Ok(None);
        };
        if !statement.role_quoted && statement.role.eq_ignore_ascii_case("all") {
            if let Some(database) = statement.database {
                let change = match statement.change {
                    change @ RoleSettingChange::FromCurrent(_) => change,
                    change => self.normalize_role_setting_change(change)?,
                };
                self.alter_database_session_defaults(&database, change)?;
            } else {
                if !self.current_user_is_superuser()? {
                    return Err(SqlError::data_exception_public(
                        "42501",
                        "permission denied to alter setting",
                        None,
                    ));
                }
                let change = self.normalize_role_setting_change(statement.change)?;
                let mut bootstrap = self
                    .role_for_setting_change(BOOTSTRAP_ROLE_NAME)?
                    .unwrap_or_else(current_role_schema);
                apply_setting_change(&mut bootstrap.global_settings, change, true)?;
                self.write_role_setting_record(bootstrap)?;
            }
            return Ok(Some(SqlResult::command("ALTER ROLE")));
        }
        let current_user = current_user_from_gucs(&self.session_gucs);
        let role_name = if statement.role_quoted {
            normalize_role_name(&statement.role)
        } else {
            match statement.role.to_ascii_lowercase().as_str() {
                "current_user" | "current_role" => current_user.clone(),
                "session_user" => session_user_from_gucs(&self.session_gucs),
                name => normalize_role_name(name),
            }
        };
        if is_predefined_role(&role_name) {
            return Err(SqlError::Unsupported(format!(
                "ALTER ROLE of predefined role \"{role_name}\" is not supported"
            )));
        }
        let mut role =
            self.role_for_setting_change(&role_name)?
                .ok_or_else(|| SqlError::UndefinedRole {
                    name: role_name.clone(),
                })?;
        self.check_role_setting_authority(&current_user, &role)?;
        if let Some(database) = &statement.database {
            if !database_exists(self.db_ref(), database)? {
                return Err(SqlError::data_exception_public(
                    "3D000",
                    format!("database \"{database}\" does not exist"),
                    None,
                ));
            }
        }
        let settings = match &statement.database {
            Some(database) => role.database_settings.entry(database.clone()).or_default(),
            None => &mut role.settings,
        };
        let change = self.normalize_role_setting_change(statement.change)?;
        apply_setting_change(settings, change, self.current_user_is_superuser()?)?;
        if let Some(database) = &statement.database {
            if settings.is_empty() {
                role.database_settings.remove(database);
            }
        }
        self.write_role_setting_record(role)?;
        Ok(Some(SqlResult::command("ALTER ROLE")))
    }

    pub(crate) fn role_for_setting_change(&self, name: &str) -> Result<Option<RoleSchema>> {
        match self.read_tx() {
            Some(tx) => load_role_schema_in_transaction(tx, name),
            None => load_role_schema(self.db_ref(), name),
        }
    }

    pub(crate) fn role_catalog_has_pending_settings(&self) -> bool {
        self.tx
            .as_ref()
            .is_some_and(|tx| tx.has_pending_writes(ROLE_COLLECTION))
    }

    pub(crate) fn remove_session_role_record(&mut self, role: &str) -> Result<()> {
        if self.role_catalog_has_pending_settings() {
            self.tx.as_mut().unwrap().delete(ROLE_COLLECTION, role)?;
            return Ok(());
        }
        self.capture_role_undo(role)?;
        delete_role_record(self.db_mut()?, role)
    }

    pub(crate) fn write_role_setting_record(&mut self, role: RoleSchema) -> Result<()> {
        if self.tx.is_some() {
            if !self.db_ref().has_collection(ROLE_COLLECTION) {
                ensure_role_collection(self.db_mut()?)?;
            }
            self.tx
                .as_mut()
                .unwrap()
                .insert(ROLE_COLLECTION, stored_role_record(role)?)?;
            return Ok(());
        }
        save_role_record(self.db_mut()?, role)
    }

    fn normalize_role_setting_change(
        &self,
        change: RoleSettingChange,
    ) -> Result<RoleSettingChange> {
        let (parameter, value) = match change {
            RoleSettingChange::Set(parameter, value) => (parameter, value),
            RoleSettingChange::FromCurrent(parameter) => {
                return self.catalog_setting_from_current(parameter);
            }
            RoleSettingChange::Reset(_) => return Ok(change),
        };
        let value = if parameter == "search_path" && !oracle::is_oracle_database(self.db_ref())? {
            crate::search_path::render_raw_assignment(&value)
        } else {
            setting_value(&value)
        };
        let value = if crate::timeout_guc::is_timeout(&parameter) {
            crate::timeout_guc::normalize(&parameter, &value)?
        } else {
            value
        };
        Ok(RoleSettingChange::Set(parameter, value))
    }

    pub(crate) fn database_for_setting_change(&self, name: &str) -> Result<DatabaseSchema> {
        list_catalog_databases(self.db_ref(), self.read_tx())?
            .into_iter()
            .find(|database| database.name.eq_ignore_ascii_case(name))
            .ok_or_else(|| {
                SqlError::data_exception_public(
                    "3D000",
                    format!("database \"{name}\" does not exist"),
                    None,
                )
            })
    }

    pub(crate) fn alter_database_session_defaults(
        &mut self,
        name: &str,
        change: RoleSettingChange,
    ) -> Result<()> {
        let mut database = self.database_for_setting_change(name)?;
        if !self.current_user_is_superuser()? && !self.current_user_holds_role(&database.owner)? {
            return Err(SqlError::data_exception_public(
                "42501",
                format!("must be owner of database {name}"),
                None,
            ));
        }
        let change = match change {
            RoleSettingChange::FromCurrent(parameter) => {
                self.catalog_setting_from_current(parameter)?
            }
            change => change,
        };
        apply_setting_change(
            &mut database.settings,
            change,
            self.current_user_is_superuser()?,
        )?;
        self.write_database_for_setting_change(database)
    }

    pub(crate) fn write_database_for_setting_change(
        &mut self,
        database: DatabaseSchema,
    ) -> Result<()> {
        if self.tx.is_some() {
            if !self.db_ref().has_collection(DATABASE_COLLECTION) {
                ensure_database_collection(self.db_mut()?)?;
            }
            self.tx
                .as_mut()
                .unwrap()
                .insert(DATABASE_COLLECTION, stored_database_record(database)?)?;
            return Ok(());
        }
        save_database(self.db_mut()?, database)
    }

    fn check_role_setting_authority(&self, current_user: &str, target: &RoleSchema) -> Result<()> {
        if self.current_user_is_superuser()? {
            return Ok(());
        }
        if !target.superuser && target.name != BOOTSTRAP_ROLE_NAME {
            if target.name == current_user {
                return Ok(());
            }
            let caller = load_role_schema(self.db_ref(), current_user)?;
            if caller.is_some_and(|role| role.create_role)
                && crate::session::role_admin_of(
                    &list_role_memberships(self.db_ref())?,
                    current_user,
                    &target.name,
                )
            {
                return Ok(());
            }
        }
        Err(SqlError::BicDb(BicDbError::Authorization(
            "permission denied to alter role".to_string(),
        )))
    }
}

fn apply_setting_change(
    settings: &mut BTreeMap<String, String>,
    change: RoleSettingChange,
    superuser: bool,
) -> Result<()> {
    let parameter = match &change {
        RoleSettingChange::Set(parameter, _) | RoleSettingChange::Reset(Some(parameter)) => {
            Some(parameter.as_str())
        }
        RoleSettingChange::Reset(None) => None,
        RoleSettingChange::FromCurrent(_) => {
            return Err(SqlError::InvalidSql("FROM CURRENT was not resolved".into()));
        }
    };
    if let Some(parameter) = parameter {
        if is_protected_security_setting(parameter) || parameter == "bicdb.sql_profile" {
            return Err(crate::session::protected_security_setting_error(parameter));
        }
        if !superuser && parameter.contains('.') {
            return Err(SqlError::data_exception_public(
                "42501",
                format!("permission denied to set parameter \"{parameter}\""),
                None,
            ));
        }
    }
    match change {
        RoleSettingChange::Set(parameter, value) => {
            settings.insert(parameter, value);
        }
        RoleSettingChange::Reset(Some(parameter)) => {
            settings.remove(&parameter);
        }
        RoleSettingChange::Reset(None) if superuser => settings.clear(),
        RoleSettingChange::Reset(None) => settings.retain(|parameter, _| parameter.contains('.')),
        RoleSettingChange::FromCurrent(_) => {
            return Err(SqlError::InvalidSql("FROM CURRENT was not resolved".into()));
        }
    }
    Ok(())
}

/// Session defaults of the role a connection logs in as.
pub fn role_session_settings(db: &BicDb, user: &str) -> Result<Vec<(String, String)>> {
    Ok(load_role_schema(db, &normalize_role_name(user))?
        .map(|role| role.settings.into_iter().collect())
        .unwrap_or_default())
}

/// Database and authenticated role defaults, in increasing precedence.
pub fn login_session_defaults(
    db: &BicDb,
    database: &str,
    user: &str,
) -> Result<BTreeMap<String, String>> {
    let mut settings = load_role_schema(db, BOOTSTRAP_ROLE_NAME)?
        .map(|role| role.global_settings)
        .unwrap_or_default();
    settings.extend(database_settings(db, database)?);
    if let Some(mut role) = load_role_schema(db, user)? {
        settings.append(&mut role.settings);
        if let Some(mut scoped) = role
            .database_settings
            .remove(&normalize_database_name(database))
        {
            settings.append(&mut scoped);
        }
    }
    Ok(settings)
}
