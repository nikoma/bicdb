//! Bind one host-approved PostgreSQL foreign read to the live SQL catalog.

use bicdb_core::{AuthenticationStrength, CatalogScopeToken};

use crate::foreign_data::{
    load_foreign_catalog, role_has_usage, role_is_owner, CATALOG_KEY, FOREIGN_DATA_COLLECTION,
    POSTGRES_FDW, POSTGRES_FDW_VALIDATOR,
};
use crate::*;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ForeignScanType {
    Bool,
    Int2,
    Int4,
    Int8,
    Float4,
    Float8,
    Text,
}

impl ForeignScanType {
    fn catalog_name(self) -> &'static str {
        match self {
            Self::Bool => "bool",
            Self::Int2 => "int2",
            Self::Int4 => "int4",
            Self::Int8 => "int8",
            Self::Float4 => "float4",
            Self::Float8 => "float8",
            Self::Text => "text",
        }
    }

    fn from_catalog_name(name: &str) -> Result<Self> {
        Ok(match name {
            "bool" => Self::Bool,
            "int2" => Self::Int2,
            "int4" => Self::Int4,
            "int8" => Self::Int8,
            "float4" => Self::Float4,
            "float8" => Self::Float8,
            "text" => Self::Text,
            _ => {
                return Err(SqlError::Unsupported(
                    "foreign scan column type is unsupported".into(),
                ))
            }
        })
    }
}

/// Identify the first executable shape using the parsed syntax, before any
/// remote request. A qualified name is mandatory and no arbitrary SQL is
/// forwarded to the peer.
pub fn standalone_select_name(sql: &str) -> Result<Option<(String, String)>> {
    let Ok(statements) = Parser::parse_sql(&PostgreSqlDialect {}, sql) else {
        return Ok(None);
    };
    let [Statement::Query(query)] = statements.as_slice() else {
        return Ok(None);
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Ok(None);
    };
    let [from] = select.from.as_slice() else {
        return Ok(None);
    };
    let TableFactor::Table { name, .. } = &from.relation else {
        return Ok(None);
    };
    let parts = object_name_parts(name);
    let [schema, table] = parts.as_slice() else {
        return Ok(None);
    };
    // Compare against the parsed canonical scan of the same relation.
    let canonical = Parser::parse_sql(&PostgreSqlDialect {}, &format!("SELECT * FROM {name}")).ok();
    if canonical.as_deref() == Some(statements.as_slice()) {
        return Ok(Some((schema.clone(), table.clone())));
    }
    Ok(None)
}

pub fn has_foreign_claim(db: &BicDb, schema: &str, table: &str) -> Result<bool> {
    let name = relation_name_from_parts(&[schema.to_owned(), table.to_owned()])?;
    Ok(crate::foreign_data::foreign_table(db, None, &name)?.is_some())
}

pub struct ForeignScanColumn {
    pub name: String,
    pub data_type: ForeignScanType,
}

/// A non-cloneable, in-process capability. Its live transaction owns the
/// catalog scope until this value is dropped. The fields are neither
/// deserializable nor writable by callers. The host must keep the database
/// instance alive, and take its guard again before using the returned rows.
pub struct PreparedForeignScan {
    owner: Transaction,
    scope: CatalogScopeToken,
    names: Vec<String>,
    records: Vec<(String, String)>,
    database_instance: u64,
    table_oid: i64,
    server_oid: i64,
    host: String,
    port: u16,
    database: String,
    user: String,
    password: String,
    schema: String,
    table: String,
    columns: Vec<ForeignScanColumn>,
    local_relation: String,
    privilege_generations: [u64; 5],
}

impl PreparedForeignScan {
    /// Use only local OID/type information for protocol Describe and Execute.
    pub fn result(&self, rows: Vec<Vec<SqlValue>>) -> SqlResult {
        let columns = self
            .columns
            .iter()
            .map(|column| column.name.clone())
            .collect();
        let types = self
            .columns
            .iter()
            .map(|column| Some(column.data_type.catalog_name().into()))
            .collect();
        let metadata = self
            .columns
            .iter()
            .enumerate()
            .map(|(index, _)| SqlColumnMetadata {
                table_oid: self.table_oid as i32,
                attribute_number: index as i16 + 1,
                type_modifier: -1,
            })
            .collect();
        SqlResult::new(columns, rows)
            .with_column_types(types)
            .with_column_metadata(metadata)
    }

    pub fn endpoint(&self) -> (&str, u16) {
        (&self.host, self.port)
    }

    pub fn remote_login(&self) -> (&str, &str, &[u8]) {
        (&self.database, &self.user, self.password.as_bytes())
    }

    pub fn remote_table(&self) -> (&str, &str, &[ForeignScanColumn]) {
        (&self.schema, &self.table, &self.columns)
    }

    /// Call under the original database guard before using the returned rows.
    pub fn check_owner(&self, db: &BicDb) -> Result<()> {
        if db.instance_id() != self.database_instance {
            return Err(stale_catalog());
        }
        self.owner.check_catalog_scope_owner(&self.scope)?;
        db.check_catalog_scope_resources(&self.scope, &self.names, &self.records)?;
        let _read = self.owner.enter_catalog_read_access()?;
        if privilege_generations(db) != self.privilege_generations
            || !crate::foreign_data::foreign_table(db, None, &self.local_relation)?.is_some_and(
                |table| table.oid == self.table_oid && table.server_oid == self.server_oid,
            )
        {
            return Err(stale_catalog());
        }
        Ok(())
    }
}

/// Prepare using the current autocommit statement's snapshot floor and
/// host-authenticated security context. The host is responsible for excluding
/// caller-owned transactions, nested SQL and non-scan query shapes. A
/// qualified name avoids carrying search-path or temporary-schema precedence
/// across the detached execution boundary.
pub fn prepare_foreign_scan(
    db: &BicDb,
    snapshot_floor: u64,
    session_gucs: &HashMap<String, String>,
    security: &SecurityContext,
    schema: &str,
    table: &str,
) -> Result<Option<PreparedForeignScan>> {
    prepare_in_snapshot(
        db,
        db.begin_transaction_after(snapshot_floor)?,
        session_gucs,
        security,
        schema,
        table,
    )
}

fn prepare_in_snapshot(
    db: &BicDb,
    owner: Transaction,
    session_gucs: &HashMap<String, String>,
    security: &SecurityContext,
    schema: &str,
    table: &str,
) -> Result<Option<PreparedForeignScan>> {
    if schema.is_empty()
        || crate::search_path::is_temp_schema(schema)
        || matches!(
            schema,
            "pg_temp" | "pg_catalog" | "information_schema" | "bicdb_projection"
        )
    {
        return Ok(None);
    }
    let relname = relation_name_from_parts(&[schema.to_owned(), table.to_owned()])?;
    let catalog = load_foreign_catalog(db, Some(&owner))?;
    let Some(foreign_table) = catalog
        .tables
        .iter()
        .find(|entry| entry.name == relname && entry.schema == schema)
    else {
        return Ok(None);
    };

    let role = require_effective_role(db, session_gucs, security)?;

    let server = catalog
        .servers
        .iter()
        .find(|server| server.oid == foreign_table.server_oid)
        .ok_or_else(stale_catalog)?;
    let wrapper = catalog.wrapper(&server.wrapper).ok_or_else(stale_catalog)?;
    let Some(extension) = &wrapper.postgres_fdw else {
        return Err(stale_catalog());
    };
    if wrapper.name != POSTGRES_FDW || wrapper.validator.as_deref() != Some(POSTGRES_FDW_VALIDATOR)
    {
        return Err(stale_catalog());
    }

    let (names, mut records) = relation_resources(schema, table, &relname);
    records.extend([
        (FOREIGN_DATA_COLLECTION.into(), CATALOG_KEY.into()),
        (ROLE_COLLECTION.into(), role.clone()),
        (
            ROLE_COLLECTION.into(),
            normalize_role_name(&security.user_id),
        ),
        (NAMESPACE_COLLECTION.into(), extension.schema.clone()),
    ]);
    let scope = owner.reserve_catalog_resources(&names, &records)?;

    let detail = {
        let _catalog_read = owner.enter_catalog_read_access()?;
        // A scope prevents a future conflicting mutation. It cannot make an
        // old MVCC snapshot current or authorize a locally buffered change.
        check_current_records(db, &owner, &records)?;
        if require_effective_role(db, session_gucs, security)? != role
            || !role_can_use_schema(db, &role, schema)?
            || !role_is_owner(db, &role, &foreign_table.owner)?
            || !role_has_usage(db, &role, &server.acl, &server.owner)?
        {
            return Err(scan_permission_denied());
        }
        if load_namespace(db, schema)?.is_none()
            || (!matches!(
                extension.schema.as_str(),
                "pg_catalog" | "information_schema"
            ) && load_namespace(db, &extension.schema)?.is_none())
            || crate::foreign_data::foreign_table(db, None, &relname)?
                .is_none_or(|current| current.oid != foreign_table.oid)
        {
            return Err(stale_catalog());
        }

        // An exact role mapping takes precedence over PUBLIC; an incomplete
        // exact mapping must fail closed without borrowing PUBLIC credentials.
        let mapping = catalog
            .mapping(Some(&role), &server.name)
            .or_else(|| catalog.mapping(None, &server.name))
            .ok_or_else(|| {
                SqlError::data_exception_public(
                    "42704",
                    format!("user mapping not found for \"{role}\""),
                    None,
                )
            })?;
        let server_options = &server.options;
        let mapping_options = &mapping.options;
        if !valid_options(server_options, &["host", "port", "dbname", "sslmode"])
            || !valid_options(mapping_options, &["user", "password"])
            || !valid_options(&foreign_table.options, &["schema_name", "table_name"])
        {
            return Err(unsupported_option());
        }
        if let Some(mode) = option(server_options, "sslmode")? {
            if mode != "verify-full" {
                return Err(unsupported_option());
            }
        }
        let port = match option(server_options, "port")? {
            Some(port) => port
                .parse::<u16>()
                .ok()
                .filter(|port| *port != 0)
                .ok_or_else(unsupported_option)?,
            None => 5432,
        };
        let columns = foreign_table
            .columns
            .iter()
            .map(|column| {
                let data_type = ForeignScanType::from_catalog_name(&column.pg_type)?;
                Ok(ForeignScanColumn {
                    name: column.name.clone(),
                    data_type,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        PreparedForeignScan {
            owner,
            scope,
            names,
            records,
            database_instance: db.instance_id(),
            table_oid: foreign_table.oid,
            server_oid: server.oid,
            host: required_option(server_options, "host")?,
            port,
            database: required_option(server_options, "dbname")?,
            user: required_option(mapping_options, "user")?,
            password: required_option(mapping_options, "password")?,
            schema: option(&foreign_table.options, "schema_name")?
                .unwrap_or(schema)
                .to_owned(),
            table: option(&foreign_table.options, "table_name")?
                .unwrap_or(table)
                .to_owned(),
            columns,
            local_relation: relname,
            privilege_generations: privilege_generations(db),
        }
    };
    Ok(Some(detail))
}

/// Physical and catalog resource identities shared by publication and reads.
fn relation_resources(
    schema: &str,
    table: &str,
    name: &str,
) -> (Vec<String>, Vec<(String, String)>) {
    let mut names = vec![name.to_owned()];
    let mut records = vec![
        (NAMESPACE_COLLECTION.into(), schema.into()),
        (USER_TYPE_COLLECTION.into(), user_type_key(schema, table)),
    ];
    let legacy = legacy_public_relation_name(name).filter(|legacy| legacy != name);
    for relation in std::iter::once(name).chain(legacy.as_deref()) {
        records.extend([
            (SCHEMA_COLLECTION.into(), relation.into()),
            (VIEW_COLLECTION.into(), relation.into()),
            (SEQUENCE_COLLECTION.into(), relation.into()),
        ]);
    }
    if let Some(legacy) = legacy {
        // Legacy names outside the native storage alphabet cannot be created
        // as collections. Their metadata keys still participate above.
        if legacy.len() <= 255
            && legacy
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            names.push(legacy);
        }
    }
    (names, records)
}

fn check_current_records(
    db: &BicDb,
    snapshot: &Transaction,
    records: &[(String, String)],
) -> Result<()> {
    for (collection, key) in records {
        let observed = present_row(snapshot.get(collection, key))?;
        let committed = present_row(db.get(collection, key))?;
        if observed.as_ref().map(|row| &row.metadata) != committed.as_ref().map(|row| &row.metadata)
        {
            return Err(stale_catalog());
        }
    }
    Ok(())
}

fn valid_options(options: &[(String, String)], allowed: &[&str]) -> bool {
    options
        .iter()
        .all(|(key, _)| allowed.contains(&key.as_str()))
}

fn option<'a>(options: &'a [(String, String)], key: &str) -> Result<Option<&'a str>> {
    let mut values = options.iter().filter(|(name, _)| name == key);
    let value = values.next().map(|(_, value)| value.as_str());
    if values.next().is_some() || value.is_some_and(str::is_empty) {
        return Err(unsupported_option());
    }
    Ok(value)
}

fn required_option(options: &[(String, String)], key: &str) -> Result<String> {
    option(options, key)?
        .map(str::to_owned)
        .ok_or_else(unsupported_option)
}

fn present_row(result: bicdb_core::Result<Option<Arc<Record>>>) -> Result<Option<Arc<Record>>> {
    match result {
        Ok(record) => Ok(record),
        Err(BicDbError::CollectionNotFound(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn privilege_generations(db: &BicDb) -> [u64; 5] {
    [
        ROLE_COLLECTION,
        ROLE_MEMBERSHIP_COLLECTION,
        PRIVILEGE_COLLECTION,
        NAMESPACE_COLLECTION,
        FOREIGN_DATA_COLLECTION,
    ]
    .map(|collection| db.collection_generation(collection))
}

fn require_effective_role(
    db: &BicDb,
    session_gucs: &HashMap<String, String>,
    security: &SecurityContext,
) -> Result<String> {
    let login = normalize_role_name(&security.user_id);
    let role = current_user_from_gucs(session_gucs);
    if !matches!(
        security.authentication_strength,
        AuthenticationStrength::Password | AuthenticationStrength::ScramSha256
    ) || login != session_user_from_gucs(session_gucs)
        || login != initial_session_user_from_gucs(session_gucs)
        || session_gucs.contains_key(RLS_CHECK_AS_GUC)
        || !role_exists(db, &login)?
        || !role_exists(db, &role)?
        || (role != login
            && !pg_role_is_superuser(db, &login)?
            && !settable_role_closure(db, &login)?.contains(&role))
    {
        return Err(scan_permission_denied());
    }
    Ok(role)
}

fn scan_permission_denied() -> SqlError {
    SqlError::data_exception_public("42501", "permission denied for foreign table scan", None)
}

fn stale_catalog() -> SqlError {
    BicDbError::TransactionConflict("foreign scan catalog binding changed".into()).into()
}

fn unsupported_option() -> SqlError {
    SqlError::Unsupported("foreign scan connection or relation options are unsupported".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn foreign_scan_parser_accepts_only_a_qualified_bare_select() {
        assert_eq!(
            standalone_select_name(r#"SELECT * FROM "My schema"."T""quoted""#).unwrap(),
            Some(("My schema".into(), r#"T"quoted"#.into())),
        );
        for sql in [
            "SELECT * FROM f",
            "SELECT * FROM public.f WHERE false",
            "SELECT id FROM public.f",
            "SELECT * FROM public.f AS x",
            "SELECT * FROM public.f; SELECT * FROM public.f",
            "SELECT * FROM public.f FOR UPDATE",
        ] {
            assert_eq!(standalone_select_name(sql).unwrap(), None, "{sql}");
        }
    }

    #[test]
    fn prepared_foreign_scan_holds_the_catalog_identity_until_completion() {
        let root = tempfile::tempdir().unwrap();
        let mut db = BicDb::open(root.path()).unwrap();
        let mut session = SqlSession::new(&mut db);
        for sql in [
            "CREATE EXTENSION postgres_fdw",
            "CREATE SERVER fs FOREIGN DATA WRAPPER postgres_fdw OPTIONS (host 'local-fixture', dbname 'fixture')",
            "CREATE USER MAPPING FOR PUBLIC SERVER fs OPTIONS (user 'fallback', password 'fixture-only')",
            "CREATE USER MAPPING FOR bicdb SERVER fs OPTIONS (user 'exact', password 'fixture-only')",
            "CREATE FOREIGN TABLE public.ft (value int) SERVER fs",
        ] {
            session.execute(sql).unwrap();
        }
        drop(session);
        let security = SecurityContext::new("bicdb", "fixture")
            .with_authenticated_session("fixture", AuthenticationStrength::ScramSha256);
        let gucs = HashMap::new();
        let prepared = prepare_foreign_scan(&db, 0, &gucs, &security, "public", "ft")
            .unwrap()
            .unwrap();
        assert_eq!(prepared.remote_login().1, "exact");
        prepared.check_owner(&db).unwrap();

        let mut session = SqlSession::new(&mut db);
        assert!(session
            .execute("DROP USER MAPPING FOR bicdb SERVER fs")
            .is_err());
        drop(session);
        prepared.check_owner(&db).unwrap();
        drop(prepared);

        SqlSession::new(&mut db)
            .execute("DROP USER MAPPING FOR bicdb SERVER fs")
            .unwrap();
        let prepared = prepare_foreign_scan(&db, 0, &gucs, &security, "public", "ft")
            .unwrap()
            .unwrap();
        assert_eq!(prepared.remote_login().1, "fallback");
    }
}
