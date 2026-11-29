//! Outbound PostgreSQL reads for a host-approved endpoint. SQL execution must
//! furnish an authorized, owned relation descriptor and release database
//! guards before awaiting this transport.

use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use bicdb_core::{BicDb, BicDbError, CancellationToken};
use bicdb_sql::postgres_fdw::{ForeignScanType as RemoteType, PreparedForeignScan};
use bicdb_sql::SqlValue;
use futures_util::TryStreamExt;
use rustls::{ClientConfig, RootCertStore};
use thiserror::Error;
use tokio::sync::Semaphore;
use tokio_postgres::config::{ChannelBinding, SslMode};
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Client, Config, Row};
use tokio_postgres_rustls::MakeRustlsConnect;

const MAX_COLUMNS: usize = 16;
const MAX_FIELD_BYTES: usize = 64 * 1024;
const MAX_ROWS: usize = 4_096;
const MAX_TEXT_BYTES: usize = 8 * 1024 * 1024;
const SCAN_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Error)]
pub enum ScanError {
    #[error("invalid PostgreSQL foreign scan configuration")]
    Configuration,
    #[error("invalid PostgreSQL foreign relation or column descriptor")]
    Descriptor,
    #[error("too many active PostgreSQL foreign scans for this endpoint")]
    Busy,
    #[error("PostgreSQL foreign server connection or authentication failed")]
    Connect,
    #[error("PostgreSQL foreign server returned unexpected column types")]
    ColumnType,
    #[error("PostgreSQL foreign scan exceeded its result size limit")]
    SizeLimit,
    #[error("PostgreSQL foreign scan failed")]
    Remote { sqlstate: Option<String> },
    #[error("PostgreSQL foreign scan timed out")]
    Timeout,
    #[error(transparent)]
    Local(#[from] BicDbError),
}

pub struct PgForeignRead {
    address: SocketAddr,
    tls_name: String,
    tls: MakeRustlsConnect,
    permits: Semaphore,
}

impl std::fmt::Debug for PgForeignRead {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PgForeignRead")
            .finish_non_exhaustive()
    }
}

/// A detached scan result whose binding remains live through local execution.
pub(crate) struct ForeignScanRows {
    prepared: PreparedForeignScan,
    rows: Vec<Vec<SqlValue>>,
}

impl ForeignScanRows {
    /// Recheck the exact reservation under the database guard, then build
    /// the wire result from the same typed projection.
    pub(crate) fn into_sql_result(self, db: &BicDb) -> bicdb_sql::Result<bicdb_sql::SqlResult> {
        let Self { prepared, rows } = self;
        prepared.check_owner(db)?;
        Ok(prepared.result(rows))
    }
}

/// Credentials selected by the SQL authorization layer for this statement.
struct RemoteLogin<'a> {
    database: &'a str,
    user: &'a str,
    password: &'a [u8],
}

struct RemoteTable<'a> {
    schema: &'a str,
    table: &'a str,
    columns: &'a [RemoteColumn<'a>],
}

struct RemoteColumn<'a> {
    name: &'a str,
    data_type: RemoteType,
}

fn pg_type(data_type: RemoteType) -> Type {
    match data_type {
        RemoteType::Bool => Type::BOOL,
        RemoteType::Int2 => Type::INT2,
        RemoteType::Int4 => Type::INT4,
        RemoteType::Int8 => Type::INT8,
        RemoteType::Float4 => Type::FLOAT4,
        RemoteType::Float8 => Type::FLOAT8,
        RemoteType::Text => Type::TEXT,
    }
}

fn read_value(
    data_type: RemoteType,
    row: &Row,
    index: usize,
) -> std::result::Result<SqlValue, ScanError> {
    fn value<T: tokio_postgres::types::FromSqlOwned>(
        row: &Row,
        index: usize,
        convert: impl FnOnce(T) -> SqlValue,
    ) -> std::result::Result<SqlValue, ScanError> {
        row.try_get::<_, Option<T>>(index)
            .map(|value| value.map_or(SqlValue::Null, convert))
            .map_err(remote_error)
    }
    match data_type {
        RemoteType::Bool => value(row, index, SqlValue::Bool),
        RemoteType::Int2 => value(row, index, |n: i16| SqlValue::Int(n.into())),
        RemoteType::Int4 => value(row, index, |n: i32| SqlValue::Int(n.into())),
        RemoteType::Int8 => value(row, index, SqlValue::Int),
        RemoteType::Float4 => value(row, index, |n: f32| SqlValue::Float(n.into())),
        RemoteType::Float8 => value(row, index, SqlValue::Float),
        RemoteType::Text => value(row, index, SqlValue::String),
    }
}

impl PgForeignRead {
    /// The host fixes the exact network address, TLS server identity and
    /// trust roots. The captured SQL descriptor cannot choose an address or
    /// weaken authentication. The hostname is used only for TLS verification.
    pub fn new(
        address: SocketAddr,
        tls_name: String,
        roots: RootCertStore,
    ) -> std::result::Result<Self, ScanError> {
        let ip = address.ip();
        if address.port() == 0
            || ip.is_unspecified()
            || ip.is_multicast()
            || matches!(ip, IpAddr::V4(ip) if ip.is_broadcast())
            || matches!(address, SocketAddr::V6(addr) if addr.scope_id() != 0)
            || roots.is_empty()
            || rustls::pki_types::ServerName::try_from(tls_name.as_str()).is_err()
        {
            return Err(ScanError::Configuration);
        }
        let tls = ClientConfig::builder_with_provider(std::sync::Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(|_| ScanError::Configuration)?
        .with_root_certificates(roots)
        .with_no_client_auth();
        Ok(Self {
            address,
            tls_name,
            tls: MakeRustlsConnect::new(tls),
            permits: Semaphore::new(4),
        })
    }

    pub(crate) fn check_bound_endpoint(
        &self,
        prepared: &PreparedForeignScan,
    ) -> std::result::Result<(), ScanError> {
        let (host, port) = prepared.endpoint();
        if !host.eq_ignore_ascii_case(&self.tls_name) || port != self.address.port() {
            return Err(ScanError::Configuration);
        }
        Ok(())
    }

    /// Execute an authorized SQL catalog binding against this host's fixed
    /// endpoint. The caller keeps the originating database instance alive
    /// across the wait and reacquires its guard for result materialization.
    pub(crate) async fn scan_bound(
        &self,
        prepared: PreparedForeignScan,
        max_rows: usize,
        cancellation: &CancellationToken,
    ) -> std::result::Result<ForeignScanRows, ScanError> {
        self.check_bound_endpoint(&prepared)?;
        let (database, user, password) = prepared.remote_login();
        let (schema, table, columns) = prepared.remote_table();
        let columns = columns
            .iter()
            .map(|column| RemoteColumn {
                name: &column.name,
                data_type: column.data_type,
            })
            .collect::<Vec<_>>();
        let rows = self
            .scan(
                RemoteLogin {
                    database,
                    user,
                    password,
                },
                RemoteTable {
                    schema,
                    table,
                    columns: &columns,
                },
                max_rows,
                cancellation,
            )
            .await?;
        Ok(ForeignScanRows { prepared, rows })
    }

    /// Execute a read-only scan in a fresh remote session. This entry point
    /// takes no BicDB database or transaction guard.
    async fn scan(
        &self,
        login: RemoteLogin<'_>,
        relation: RemoteTable<'_>,
        max_rows: usize,
        cancellation: &CancellationToken,
    ) -> std::result::Result<Vec<Vec<SqlValue>>, ScanError> {
        cancellation.check()?;
        if !(1..=1024).contains(&login.password.len())
            || [login.user, login.database]
                .into_iter()
                .any(|name| name.is_empty() || name.len() > 63 || name.contains('\0'))
        {
            return Err(ScanError::Configuration);
        }
        let max_rows = max_rows.min(MAX_ROWS);
        let sql = scan_sql(&relation, max_rows)?;
        let _permit = self.permits.try_acquire().map_err(|_| ScanError::Busy)?;
        let mut config = Config::new();
        config
            .host(&self.tls_name)
            .hostaddr(self.address.ip())
            .port(self.address.port())
            .dbname(login.database)
            .user(login.user)
            .password(login.password)
            .application_name("BicDB postgres_fdw")
            .ssl_mode(SslMode::Require)
            // The client rejects trust and other authentication without proof
            // of SCRAM password use bound to the verified server certificate.
            .channel_binding(ChannelBinding::Require);
        tokio::select! {
            biased;
            error = wait_for_cancellation(cancellation) => Err(error),
            result = tokio::time::timeout(SCAN_TIMEOUT, async {
                let (client, connection) = config
                    .connect(self.tls.clone())
                    .await
                    .map_err(|_| ScanError::Connect)?;
                // Poll both futures together so returning or canceling drops
                // the driver and socket, including any open transaction.
                tokio::select! {
                    result = fetch(&client, &sql, relation.columns, max_rows, cancellation) => result,
                    result = connection => {
                        Err(result.err().map_or(ScanError::Connect, remote_error))
                    }
                }
            }) => result.map_err(|_| ScanError::Timeout)?,
        }
    }
}

async fn wait_for_cancellation(cancellation: &CancellationToken) -> ScanError {
    loop {
        if let Err(error) = cancellation.check() {
            return error.into();
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn scan_sql(relation: &RemoteTable<'_>, max_rows: usize) -> std::result::Result<String, ScanError> {
    fn quote(name: &str) -> std::result::Result<String, ScanError> {
        if name.is_empty() || name.len() > 63 || name.contains('\0') {
            return Err(ScanError::Descriptor);
        }
        Ok(format!("\"{}\"", name.replace('"', "\"\"")))
    }

    let columns = relation.columns;
    if columns.is_empty() || columns.len() > MAX_COLUMNS {
        return Err(ScanError::Descriptor);
    }
    let schema = quote(relation.schema)?;
    let table = quote(relation.table)?;
    let mut projected = Vec::with_capacity(columns.len() + 1);
    let mut oversized = Vec::new();
    for column in columns {
        let name = quote(column.name)?;
        if column.data_type == RemoteType::Text {
            // Flag oversized text before it travels across the wire, preserving
            // SQL NULL as distinct from hitting the bound.
            let too_large = format!("pg_catalog.octet_length({name}) > {MAX_FIELD_BYTES}");
            projected.push(format!("CASE WHEN {too_large} THEN NULL ELSE {name} END"));
            oversized.push(too_large);
        } else {
            projected.push(name);
        }
    }
    projected.push(if oversized.is_empty() {
        "false".into()
    } else {
        format!("COALESCE({}, false)", oversized.join(" OR "))
    });
    Ok(format!(
        "SELECT {} FROM {schema}.{table} LIMIT {}",
        projected.join(", "),
        max_rows + 1
    ))
}

async fn fetch(
    client: &Client,
    sql: &str,
    columns: &[RemoteColumn<'_>],
    max_rows: usize,
    cancellation: &CancellationToken,
) -> std::result::Result<Vec<Vec<SqlValue>>, ScanError> {
    client
        .batch_execute(
            "BEGIN READ ONLY; SET LOCAL search_path TO pg_catalog; SET LOCAL statement_timeout TO '10s'",
        )
        .await
        .map_err(remote_error)?;
    let statement = client.prepare(sql).await.map_err(remote_error)?;
    let expected = columns
        .iter()
        .map(|column| pg_type(column.data_type))
        .chain(std::iter::once(Type::BOOL));
    if !statement
        .columns()
        .iter()
        .map(|col| col.type_().clone())
        .eq(expected)
    {
        return Err(ScanError::ColumnType);
    }
    let stream = client
        .query_raw(&statement, std::iter::empty::<&(dyn ToSql + Sync)>())
        .await
        .map_err(remote_error)?;
    tokio::pin!(stream);
    let mut rows = Vec::new();
    let mut text_bytes = 0;
    while let Some(row) = stream.as_mut().try_next().await.map_err(remote_error)? {
        cancellation.check()?;
        if rows.len() == max_rows || row.try_get(columns.len()).map_err(remote_error)? {
            return Err(ScanError::SizeLimit);
        }
        let mut values = Vec::with_capacity(columns.len());
        for (index, column) in columns.iter().enumerate() {
            let value = read_value(column.data_type, &row, index)?;
            if let SqlValue::String(text) = &value {
                text_bytes += text.len();
                if text.len() > MAX_FIELD_BYTES || text_bytes > MAX_TEXT_BYTES {
                    return Err(ScanError::SizeLimit);
                }
            }
            values.push(value);
        }
        rows.push(values);
        bicdb_core::query_budget::observe(
            text_bytes
                + rows.len()
                    * (std::mem::size_of::<Vec<SqlValue>>()
                        + columns.len() * std::mem::size_of::<SqlValue>()),
        );
        bicdb_core::query_budget::check()?;
    }
    cancellation.check()?;
    Ok(rows)
}

fn remote_error(error: tokio_postgres::Error) -> ScanError {
    ScanError::Remote {
        sqlstate: error.code().map(|code| code.code().to_owned()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scan_sql_quotes_each_identifier_and_limits_rows() {
        let columns = [RemoteColumn {
            name: "col\"; --",
            data_type: RemoteType::Int4,
        }];
        let table = RemoteTable {
            schema: "Case sensitive",
            table: "table.name",
            columns: &columns,
        };
        assert_eq!(
            scan_sql(&table, MAX_ROWS).unwrap(),
            r#"SELECT "col""; --", false FROM "Case sensitive"."table.name" LIMIT 4097"#
        );
        for bad in ["", "a\0b", &"x".repeat(64)] {
            assert!(matches!(
                scan_sql(
                    &RemoteTable {
                        table: bad,
                        ..table
                    },
                    MAX_ROWS
                ),
                Err(ScanError::Descriptor)
            ));
        }
    }
}
