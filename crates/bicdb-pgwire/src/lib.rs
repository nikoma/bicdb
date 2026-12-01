mod region_reads;
mod workload;
pub use workload::{RoleLimits, WorkloadConfig};
mod verification;
pub use verification::VerificationConfig;
mod delegation;
pub mod operator;
pub use delegation::{set_user_delegation_policy, DelegationPolicy};
mod server_cluster;
pub use server_cluster::PgWireCluster;
pub(crate) use server_cluster::*;
mod extended_transaction;
mod function_call;
mod query_exec;
mod routine_outcome_trace;
pub(crate) use query_exec::*;
mod copy_euc_jp;
mod copy_options;
pub(crate) use copy_options::*;
mod server_copy;
pub use server_copy::ServerCopyConfig;
mod sql_parsing;
pub(crate) use sql_parsing::*;
mod binary_codec;
pub(crate) use binary_codec::*;
mod error_position;
mod protocol_wire;
pub(crate) use protocol_wire::*;
mod checkpoint_driver;
mod concurrent_index;
pub mod connectors;
mod distribution_controller;
mod embedded_ha;
mod postgres_fdw_route;
pub mod postgres_fdw_transport;
pub use distribution_controller::BalancedDistributionHostService;
mod high_availability;
pub use embedded_ha::{EmbeddedHaDatabase, HaWriterLease};
mod live_queries;
mod two_phase;
pub use live_queries::EmbeddedSubscription;
mod backups;
mod log_archive;
pub use backups::OnlineBackupConfig;
mod metrics;
pub(crate) use checkpoint_driver::*;
pub use connectors::{ConnectorStatus, ConnectorsConfig};
pub use high_availability::{
    restart_requested, AllowedStandby, FailoverConfig, HaPeer, HaServerConfig, HaServerRole,
    HA_REPLICATION_PROTOCOL_VERSION, MIN_FAILOVER_TIMEOUT,
};
pub use log_archive::LogArchiveConfig;
mod tls_binding;
mod validation;
use rustc_hash::{FxHashMap, FxHashSet};
mod database_options;
pub use database_options::ServerDatabaseOptions;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fs::{self, File};
use std::hash::{Hash, Hasher};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::net::{IpAddr, SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};
pub(crate) use tls_binding::*;
pub(crate) use validation::*;

use parking_lot::{Mutex as ParkingMutex, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use argon2::{Algorithm, Argon2, Params, Version};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use bicdb_core::replication_transport;
use bicdb_core::{
    append_structured_log, load_distribution_config, operational_event_json, plan_point_query,
    plan_scatter_query, plan_shard_local_write, redact_query_text, save_distribution_config,
    start_cluster_data_server_with_metadata_read_provider, AuthenticationStrength,
    AutomaticRangeAntiEntropyController, AutomaticRangeAntiEntropyLimits, BicDb, BicDbError,
    CancellationToken, ClusterDataNodeService, ClusterNodeId, ClusterRelocationTransportConfig,
    ClusterRequestRouter, ClusterSupervisor, ClusterSupervisorConfig, DbConfig,
    DistributedQueryLimits, DistributedQueryPlan, DistributedWriteIntent, DistributionStore,
    HaRole, HaStatus, MetadataConsensusRole, MetadataConsensusStore,
    PagedCheckpointMaintenanceHandle, PagedCheckpointScheduleAdvance,
    PagedCheckpointScheduleLimits, PointOperation, RangeWriteCoordinator, ReadAheadLimits,
    RedactionConfig, ReplicationConfig, ReplicationMode, ReplicationTlsConfig, ResourceDemand,
    ResourceGovernor, ResourceGovernorConfig, ResourceLane, RouteDecision, RouteValidation,
    RoutedRequestHeader, SecurityContext, ShardLocalWritePlan, SlowQueryLogEntry, StorageMode,
    TcpClusterRelocationTransport, Transaction, TransportClusterRelocationDriver, TxLogHandle,
    DEFAULT_DISTRIBUTION_CONFIG, DEFAULT_SLOW_QUERY_THRESHOLD_MS, SCHEMA_BOOTSTRAP_NODE_LABEL,
    SCHEMA_COMPATIBILITY_NODE_LABEL,
};
use bicdb_sql::{
    copy_cluster_role_catalog, ensure_primary_key_indexes, ensure_unique_constraint_indexes,
    format_pg_lsn, infer_query_result_column_metadata,
    infer_query_result_columns_for_describe_with_session, infer_query_result_types,
    is_role_membership_ddl, parse_database_ddl, parse_pg_canonical_special,
    parse_transaction_control_for_profile, pg_type_from_data_type, postgres_jsonb_text,
    routine_exception_counts_snapshot, split_sql_statements, DatabaseDdl, PgBinaryCodec,
    PgBitString, PgCanonicalValue, PgDate, PgFloat8, PgGeometric, PgInterval, PgIpAddress,
    PgMacAddress, PgNetwork, PgNetworkKind, PgNumeric, PgPoint, PgRange, PgRangeBound, PgSnapshot,
    PgTime, PgTimeTz, PgTimestamp, PgTsQuery, PgTsVector, PreparedStatementCatalog,
    PreparedStatementCatalogEntry, PreparedStatementCatalogScope, SqlBackendActivity, SqlError,
    SqlErrorField, SqlResult, SqlRowStream, SqlSession, SqlSessionCatalogCache,
    SqlSessionDdlUndoLog, SqlSessionGucState, SqlSessionRuntime, SqlValue, TransactionControl,
    POSTGRES_COMPATIBILITY_VERSION, POSTGRES_COMPATIBILITY_VERSION_NUM,
};
use hmac::{Hmac, Mac};
use pbkdf2::pbkdf2_hmac;
use rustls::pki_types::CertificateDer;
use rustls::{ServerConfig, ServerConnection, StreamOwned};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value as JsonValue};
use sha2::{Digest, Sha256};
use sqlparser::ast::{
    BinaryOperator, Expr, FromTable, FunctionArg, FunctionArgExpr, FunctionArguments, Ident,
    ObjectName, SelectItem, SetExpr, Statement, TableFactor, TableObject, UnaryOperator, Value,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, Tokenizer};
use subtle::ConstantTimeEq;
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener as TokioTcpListener, TcpStream as TokioTcpStream};
use tokio::runtime::Builder as TokioRuntimeBuilder;
use tokio::time;
use uuid::Uuid;

pub type Result<T> = std::result::Result<T, PgWireError>;

/// Derive PostgreSQL's numeric server version from its human-readable release.
/// PostgreSQL 10+ uses `major * 10000 + minor`; older releases use
/// `major * 10000 + minor * 100 + patch`.
pub fn derive_postgres_server_version_num(version: &str) -> std::result::Result<String, String> {
    let parts = version.split('.').collect::<Vec<_>>();
    if parts.is_empty() || parts.len() > 3 || parts.iter().any(|part| part.is_empty()) {
        return Err(format!(
            "invalid PostgreSQL server version `{version}`; expected MAJOR[.MINOR[.PATCH]]"
        ));
    }
    let numbers = parts
        .iter()
        .map(|part| {
            if !part.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err(format!(
                    "invalid PostgreSQL server version `{version}`; components must be decimal integers"
                ));
            }
            part.parse::<u32>().map_err(|_| {
                format!("invalid PostgreSQL server version `{version}`; component is out of range")
            })
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let major = numbers[0];
    if major == 0 || major > 99 {
        return Err(format!(
            "invalid PostgreSQL server version `{version}`; major must be 1..=99"
        ));
    }
    let minor = numbers.get(1).copied().unwrap_or(0);
    if minor > 99 {
        return Err(format!(
            "invalid PostgreSQL server version `{version}`; minor must be 0..=99"
        ));
    }
    let numeric = if major >= 10 {
        if numbers.len() > 2 {
            return Err(format!(
                "invalid PostgreSQL server version `{version}`; PostgreSQL 10+ versions have no patch component"
            ));
        }
        major * 10_000 + minor
    } else {
        let patch = numbers.get(2).copied().unwrap_or(0);
        if patch > 99 {
            return Err(format!(
                "invalid PostgreSQL server version `{version}`; patch must be 0..=99"
            ));
        }
        major * 10_000 + minor * 100 + patch
    };
    Ok(numeric.to_string())
}

const SSL_REQUEST: i32 = 80_877_103;
const CANCEL_REQUEST: i32 = 80_877_102;
const GSSENC_REQUEST: i32 = 80_877_104;
const PROTOCOL_V3: i32 = 196_608;
const PROTOCOL_V3_2: i32 = 196_610;
const PROTOCOL_MAJOR_V3: i32 = 3;
/// SCRAM-SHA-256 iteration count for newly written verifiers.
///
/// PostgreSQL's default is 4096, which is weak against an offline attack on
/// a leaked catalog — and the catalog stores the StoredKey, the softer
/// target next to the Argon2id password hash. Raised well above the
/// interoperable default; existing verifiers keep their recorded count, so
/// this applies as passwords are set.
const SCRAM_ITERATIONS: u32 = 32_768;
pub const CLEAN_SHUTDOWN_MARKER: &str = "server.shutdown";

/// How long a clean shutdown waits for background workers to exit before
/// giving up on them. Long enough for the slowest default poll interval,
/// short enough that a wedged worker cannot hang a shutdown.
pub(crate) const BACKGROUND_QUIESCE_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(10);
pub const USER_CATALOG_FILE: &str = "server_users.json";
pub const CLUSTER_MANIFEST_FILE: &str = "bicdb-cluster.json";
const MAX_BACKGROUND_TASK_POLL_INTERVAL: Duration = Duration::from_secs(60);
const MAX_AUTOMATIC_CHECKPOINT_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);
const NAME_ARRAY_OID: i32 = 1003;
const COPY_IN_FLUSH_ROWS: usize = 1_000;
const COPY_IN_TRANSACTION_BATCH_ROWS: usize = 10_000;

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Error)]
pub enum PgWireError {
    #[error("io error: {0}")]
    Io(#[from] io::Error),

    #[error("bicdb error: {0}")]
    BicDb(#[from] bicdb_core::BicDbError),

    #[error("sql error: {0}")]
    Sql(#[from] bicdb_sql::SqlError),

    #[error("invalid PostgreSQL wire message: {0}")]
    Protocol(String),

    #[error("password authentication failed")]
    Authentication,

    #[error("database \"{0}\" does not exist")]
    DatabaseNotFound(String),

    #[error("database \"{0}\" already exists")]
    DatabaseAlreadyExists(String),

    #[error("server error: {0}")]
    Server(String),

    #[error("server error: {0}")]
    PersistentConnectionMemoryLimit(String),

    #[error("{0}")]
    QueryRejected(String),

    #[error("canceling statement due to user request")]
    QueryCanceled,

    #[error("canceling statement due to query timeout")]
    QueryTimedOut,

    #[error("current transaction is aborted, commands ignored until end of transaction block")]
    InFailedTransaction,
}

impl PgWireError {
    fn closes_connection(&self) -> bool {
        matches!(self, Self::PersistentConnectionMemoryLimit(_))
    }
}

#[derive(Clone, Debug)]
pub struct PgWireConfig {
    /// Versioned SQL front end. PostgreSQL wire types and default behavior stay
    /// native. Non-default profiles are persisted on an initially empty DB.
    pub sql_profile: String,
    pub host: String,
    pub port: u16,
    /// PostgreSQL compatibility identity advertised to clients. This never
    /// changes BicDB's own build identity (`bicdb_version()`).
    pub postgres_server_version: String,
    pub postgres_server_version_num: String,
    /// Return a PostgreSQL-shaped `version()` banner for compatibility clients.
    /// This changes no authorization behavior; `bicdb_version()` remains
    /// truthful and immutable.
    pub postgres_version_banner: bool,
    pub max_connections: usize,
    /// Maximum simultaneously admitted sockets from one source address. This
    /// applies before startup/authentication so a slowloris cannot consume the
    /// entire global connection pool from one host.
    pub max_connections_per_ip: usize,
    pub max_pending_accepts: usize,
    pub max_active_queries: usize,
    pub max_queued_queries: usize,
    pub max_active_reads: usize,
    pub max_queued_reads: usize,
    pub max_active_writes: usize,
    pub max_queued_writes: usize,
    pub idle_timeout: Duration,
    /// Absolute wall-clock budget for startup, TLS negotiation, and
    /// authentication. Unlike `idle_timeout`, trickling bytes does not reset it.
    pub authentication_timeout: Duration,
    pub max_request_bytes: usize,
    pub max_result_rows: usize,
    pub query_timeout: Duration,
    pub overload_timeout: Duration,
    pub write_timeout: Duration,
    pub per_connection_memory_limit: usize,
    /// Build the compact primary-key/row-id registry required to hydrate
    /// row-id-addressed secondary-index results. Disable only for scan/direct
    /// primary-key/generation-backed FTS workloads whose startup must remain
    /// independent of corpus size.
    pub paged_rowid_registry: bool,
    pub require_auth: bool,
    pub auth_method: AuthMethod,
    /// None preserves the transport default: require PLUS with configured TLS,
    /// plain SCRAM without TLS. Explicit Require also requires authentication.
    pub channel_binding: Option<ChannelBindingPolicy>,
    pub allow_remote_no_auth: bool,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
    pub require_tls: bool,
    pub tls_client_ca: Option<PathBuf>,
    pub flush_interval: Duration,
    pub checkpoint_interval: Duration,
    pub metrics_interval: Duration,
    pub shutdown_grace_period: Duration,
    pub security_context: Option<SecurityContext>,
    pub standby_read_only: bool,
    pub slow_query_log: Option<PathBuf>,
    pub slow_query_threshold: Duration,
    pub slow_query_redaction: RedactionConfig,
    /// Enable the first-party host driver for durable server-paged checkpoint
    /// schedules. Existing active schedules are resumed before new work starts.
    pub automatic_paged_checkpoint: bool,
    /// How often the host checks durable due times and shutdown state. This is
    /// not the checkpoint cadence; each schedule retains its own due time.
    pub automatic_paged_checkpoint_poll_interval: Duration,
    /// How often a new automatic vacuum pass may start (bounded steps run
    /// governor-paced in between). Dead-version reclamation is the
    /// autovacuum half the checkpoint loop does not cover.
    pub automatic_paged_vacuum_interval: Duration,
    pub automatic_paged_vacuum_poll_interval: Duration,
    pub automatic_paged_vacuum_limits: bicdb_core::PagedVacuumScheduleLimits,
    /// Fold an FTS index's unfolded tail once it crosses this many entries;
    /// 0 disables automatic folding. Unfolded tails are the classic ranked-
    /// search cliff, and folds also shrink the entry keyspace.
    pub automatic_fts_fold_threshold_entries: usize,
    pub automatic_fts_fold_poll_interval: Duration,
    /// Immutable page-work and resource envelope adopted by each newly started
    /// automatic checkpoint. Active schedules retain their persisted envelope.
    pub automatic_paged_checkpoint_limits: PagedCheckpointScheduleLimits,
    /// Drain exact B-tree/overflow hints on a separate background worker. The
    /// query path only submits to the hard-bounded, deduplicated queue.
    pub automatic_paged_read_ahead: bool,
    /// Idle/error polling cadence; a worker with queued work advances again
    /// immediately while the shared governor continues to admit it.
    pub automatic_paged_read_ahead_poll_interval: Duration,
    /// Immutable candidate, logical-I/O, and cooperative-duration envelope for
    /// every speculative read step.
    pub automatic_paged_read_ahead_limits: ReadAheadLimits,
    /// Explicit node-governor reservation and token-bucket charge per step.
    pub automatic_paged_read_ahead_demand: ResourceDemand,
    /// One node governor shared by automatic checkpoint and cluster repair work.
    pub resource_governor: ResourceGovernorConfig,
    /// Durable automatic range-integrity cadence, bounds, and resource demand.
    /// A changed value is adopted on restart only when no sweep is active.
    pub automatic_anti_entropy_limits: AutomaticRangeAntiEntropyLimits,
    /// Sync database persistence before acknowledgement. Disable only for
    /// explicitly non-durable diagnostic benchmarks.
    pub fsync: bool,
    /// Streaming replication role (primary with standbys, or standby).
    pub high_availability: Option<HaServerConfig>,
    /// Commit log archive for whole-database point-in-time recovery.
    pub log_archive: Option<LogArchiveConfig>,
    pub online_backups: Option<OnlineBackupConfig>,
    pub online_backup_limits: bicdb_core::OnlineBackupLimits,
    pub verification: Option<VerificationConfig>,
    pub workload: WorkloadConfig,
    /// Operator label for the region serving this node.
    pub region: String,
    /// Serve Prometheus metrics on this address (`GET /metrics`).
    pub metrics_listen: Option<SocketAddr>,
    /// Registered live subscriptions a connection may hold (0 = no limit).
    pub max_live_subscriptions_per_connection: usize,
    /// Connectors to external messaging systems (`--connectors FILE`).
    pub connectors: Option<ConnectorsConfig>,
    /// Stable engine tuning applied before opening each served database.
    pub database_options: ServerDatabaseOptions,
    /// Immutable, already-redacted CLI startup snapshot for administrator inspection.
    pub startup_configuration: Option<Arc<serde_json::Value>>,
    /// Server-side COPY (files, programs). Off unless the operator enables it
    /// at server start; deliberately not a SQL setting (see `server_copy`).
    pub server_copy: ServerCopyConfig,
}

impl Default for PgWireConfig {
    fn default() -> Self {
        Self {
            sql_profile: bicdb_sql::oracle::POSTGRES_PROFILE.to_string(),
            host: "127.0.0.1".to_string(),
            port: 5433,
            postgres_server_version: POSTGRES_COMPATIBILITY_VERSION.to_string(),
            postgres_server_version_num: POSTGRES_COMPATIBILITY_VERSION_NUM.to_string(),
            postgres_version_banner: false,
            max_connections: 100,
            max_connections_per_ip: 20,
            max_pending_accepts: 100,
            max_active_queries: default_max_active_queries(),
            max_queued_queries: default_max_queued_queries(),
            max_active_reads: default_max_active_queries(),
            max_queued_reads: default_max_queued_queries(),
            max_active_writes: default_max_active_queries(),
            max_queued_writes: default_max_queued_writes(),
            idle_timeout: Duration::from_secs(300),
            authentication_timeout: Duration::from_secs(10),
            max_request_bytes: 10 * 1024 * 1024,
            max_result_rows: 100_000,
            // PostgreSQL's statement_timeout defaults to 0 (disabled). Keep
            // the operator override available, but do not impose a timeout on
            // clients that did not ask for one.
            query_timeout: Duration::ZERO,
            overload_timeout: Duration::from_millis(30_000),
            write_timeout: Duration::from_millis(30_000),
            per_connection_memory_limit: 16 * 1024 * 1024,
            paged_rowid_registry: true,
            require_auth: false,
            auth_method: AuthMethod::ScramSha256,
            channel_binding: None,
            allow_remote_no_auth: false,
            tls_cert: None,
            tls_key: None,
            require_tls: false,
            tls_client_ca: None,
            flush_interval: Duration::from_secs(5),
            checkpoint_interval: Duration::from_secs(60),
            metrics_interval: Duration::from_secs(60),
            shutdown_grace_period: Duration::from_secs(10),
            security_context: None,
            standby_read_only: true,
            slow_query_log: None,
            slow_query_threshold: Duration::from_millis(DEFAULT_SLOW_QUERY_THRESHOLD_MS),
            slow_query_redaction: RedactionConfig::default(),
            automatic_paged_checkpoint: true,
            automatic_paged_checkpoint_poll_interval: Duration::from_millis(100),
            automatic_paged_vacuum_interval: Duration::from_secs(3_600),
            automatic_paged_vacuum_poll_interval: Duration::from_millis(250),
            automatic_paged_vacuum_limits: bicdb_core::PagedVacuumScheduleLimits::default(),
            automatic_fts_fold_threshold_entries: 16_384,
            automatic_fts_fold_poll_interval: Duration::from_secs(60),
            automatic_paged_checkpoint_limits: PagedCheckpointScheduleLimits::default(),
            automatic_paged_read_ahead: true,
            automatic_paged_read_ahead_poll_interval: Duration::from_millis(2),
            automatic_paged_read_ahead_limits: ReadAheadLimits::default(),
            automatic_paged_read_ahead_demand: ResourceDemand {
                memory_bytes: 64 * 1024,
                io_bytes: ReadAheadLimits::default().max_io_bytes,
                cpu_slots: 1,
                io_charge_bytes: ReadAheadLimits::default().max_io_bytes,
            },
            resource_governor: ResourceGovernorConfig::default(),
            automatic_anti_entropy_limits: AutomaticRangeAntiEntropyLimits::default(),
            fsync: true,
            high_availability: None,
            log_archive: None,
            online_backups: None,
            online_backup_limits: bicdb_core::OnlineBackupLimits::default(),
            verification: None,
            workload: WorkloadConfig::default(),
            region: String::new(),
            metrics_listen: None,
            max_live_subscriptions_per_connection: 1_000,
            connectors: None,
            database_options: ServerDatabaseOptions::default(),
            startup_configuration: None,
            server_copy: ServerCopyConfig::default(),
        }
    }
}

fn default_max_active_queries() -> usize {
    std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(4)
        .max(1)
}

fn default_max_queued_writes() -> usize {
    default_max_active_queries().saturating_mul(4).max(16)
}

fn default_max_queued_queries() -> usize {
    default_max_active_queries().saturating_mul(4).max(16)
}

fn database_config_for_server(path: &Path, config: &PgWireConfig) -> Result<DbConfig> {
    // Bootstrap can change storage mode and persisted HA history. Resolve both
    // from the installed image, rather than the previous empty directory.
    bicdb_core::finish_standby_bootstrap(path)?;
    // The server checkpoints from its own background worker (BICDB_AUTO_COMPACT_WAL_MB).
    let mut base_config = DbConfig::default();
    config.database_options.apply(&mut base_config);
    let mut db_config = base_config
        .with_storage_mode(bicdb_core::storage_mode(path)?)
        .with_auto_checkpoint_wal_bytes(0)
        .with_fsync(config.fsync)
        .with_paged_rowid_registry(config.paged_rowid_registry);
    if !path.join(DEFAULT_DISTRIBUTION_CONFIG).exists() {
        if let Some(ha) = config.high_availability.as_ref() {
            let recorded = bicdb_core::read_persisted_ha_role(path)?;
            db_config = db_config.with_replication(ha.resolved(recorded).database_replication());
        } else if config.log_archive.is_some() {
            // The archive needs complete commit frames, which a replication
            // primary keeps; nothing listens.
            db_config = db_config.with_replication(log_archive::local_replication());
        }
        return Ok(db_config);
    }
    if config.high_availability.is_some() {
        return Err(PgWireError::Server(
            "streaming replication cannot be combined with distributed placement".to_string(),
        ));
    }
    let distribution = load_distribution_config(path)?;
    db_config = db_config.with_storage_mode(StorageMode::ServerPaged);
    let tls = if distribution.transport.dev_localhost_plaintext {
        Some(ReplicationTlsConfig {
            cert_path: PathBuf::new(),
            key_path: PathBuf::new(),
            ca_path: PathBuf::new(),
            require_client_cert: false,
            dev_localhost_plaintext: true,
        })
    } else {
        distribution.transport.tls.clone()
    };
    let replication = ReplicationConfig {
        enabled: true,
        mode: ReplicationMode::Primary,
        listen_addr: Some(distribution.node_address.clone()),
        advertise_addr: Some(distribution.node_address.clone()),
        tls,
        cluster_id: distribution.cluster_id.as_str().to_string(),
        node_id: distribution.node_id.as_str().to_string(),
        max_frame_bytes: distribution.transport.max_frame_bytes,
        ..ReplicationConfig::default()
    };
    db_config = db_config
        .with_replication(replication)
        .with_required_commit_admission(true);
    Ok(db_config)
}

#[cfg(test)]
mod database_config_tests {
    use super::*;

    #[test]
    fn server_can_disable_the_corpus_sized_rowid_registry() {
        let root = tempfile::tempdir().unwrap();
        let config = PgWireConfig {
            paged_rowid_registry: false,
            ..PgWireConfig::default()
        };

        let database = database_config_for_server(root.path(), &config).unwrap();

        assert!(!database.paged_rowid_registry);
    }

    #[test]
    fn server_engine_options_reach_database_without_overriding_durability() {
        let root = tempfile::tempdir().unwrap();
        let config = PgWireConfig {
            database_options: ServerDatabaseOptions {
                query_work_memory_bytes: Some(2 * 1024 * 1024),
                query_temp_space_bytes: Some(16 * 1024 * 1024),
                paged_value_compression: Some(false),
                ..Default::default()
            },
            fsync: true,
            ..PgWireConfig::default()
        };
        let database = database_config_for_server(root.path(), &config).unwrap();
        assert_eq!(database.query_work_memory_bytes, 2 * 1024 * 1024);
        assert_eq!(database.query_temp_space_bytes, 16 * 1024 * 1024);
        assert!(!database.paged_value_compression);
        assert!(database.fsync);
        assert!(!root.path().join("database").exists());
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AuthMethod {
    Cleartext,
    ScramSha256,
}

/// Server-side SCRAM channel-binding policy. This does not relax TLS policy.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ChannelBindingPolicy {
    Require,
    Prefer,
    Disable,
}

impl PgWireConfig {
    /// Validate parameters and referenced TLS material without opening a
    /// database, binding a listener, or contacting another node.
    pub fn validate(&self) -> Result<()> {
        validate_server_config(self)?;
        self.database_options.validate()?;
        let tls = load_tls_config(self)?;
        if self.require_auth
            && self.auth_method == AuthMethod::ScramSha256
            && self.effective_channel_binding_policy() == ChannelBindingPolicy::Require
        {
            if let Some(tls) = tls {
                if let Err(error) = &tls.channel_binding {
                    return Err(PgWireError::Server(error.clone()));
                }
            }
        }
        if let Some(ha) = &self.high_availability {
            ha.validate()?;
            bicdb_core::replication_transport::validate_transport_config(
                &ha.database_replication(),
            )?;
        }
        Ok(())
    }
    pub fn effective_channel_binding_policy(&self) -> ChannelBindingPolicy {
        self.channel_binding.unwrap_or(if self.tls_cert.is_some() {
            ChannelBindingPolicy::Require
        } else {
            ChannelBindingPolicy::Disable
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct UserCatalog {
    version: u32,
    users: HashMap<String, StoredUser>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct StoredUser {
    username: String,
    salt_hex: String,
    hash_hex: String,
    algorithm: String,
    #[serde(default)]
    disabled: bool,
    #[serde(default)]
    scram_salt_hex: Option<String>,
    #[serde(default)]
    scram_stored_key_hex: Option<String>,
    #[serde(default)]
    scram_server_key_hex: Option<String>,
    #[serde(default)]
    scram_iterations: Option<u32>,
    #[serde(default)]
    security_identity: Option<PgWireUserIdentity>,
}

/// Host-authorized identity attributes persisted alongside a pgwire login.
/// They are read only after password/SCRAM authentication succeeds and cannot
/// be supplied through startup parameters or SQL.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct PgWireUserIdentity {
    pub user_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    #[serde(default)]
    pub tenant_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub roles: BTreeSet<String>,
    #[serde(default)]
    pub scopes: BTreeSet<String>,
}

impl PgWireUserIdentity {
    pub fn new(user_id: impl Into<String>, tenant_id: impl Into<String>) -> Self {
        Self {
            user_id: user_id.into(),
            tenant_id: tenant_id.into(),
            ..Self::default()
        }
    }

    pub fn with_client_id(mut self, client_id: impl Into<String>) -> Self {
        self.client_id = Some(client_id.into());
        self
    }

    pub fn with_workspace_id(mut self, workspace_id: impl Into<String>) -> Self {
        self.workspace_id = Some(workspace_id.into());
        self
    }

    pub fn with_roles<I, S>(mut self, roles: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.roles = roles.into_iter().map(Into::into).collect();
        self
    }

    pub fn with_scopes<I, S>(mut self, scopes: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.scopes = scopes.into_iter().map(Into::into).collect();
        self
    }
}

impl Default for UserCatalog {
    fn default() -> Self {
        Self {
            version: 1,
            users: HashMap::new(),
        }
    }
}

pub fn create_user(path: impl AsRef<Path>, username: &str, password: &str) -> Result<()> {
    create_user_record(path.as_ref(), username, password, None, false)
}

fn create_user_record(
    path: &Path,
    username: &str,
    password: &str,
    security_identity: Option<PgWireUserIdentity>,
    sql_origin: bool,
) -> Result<()> {
    validate_username(username)?;
    if security_identity
        .as_ref()
        .is_some_and(|identity| identity.user_id.trim().is_empty())
    {
        return Err(PgWireError::Server(
            "security identity user_id must not be empty".to_string(),
        ));
    }
    if password.is_empty() {
        return Err(PgWireError::Server(
            "password must not be empty".to_string(),
        ));
    }
    // Derivation is deliberately outside catalog ownership. A password
    // rotation must not serialize identity/list/revoke requests behind KDF work.
    // Recheck SQL authority after acquiring the lock to close the marker race.
    if sql_origin {
        check_sql_credential_mutation(path)?;
    }
    let mut user = password_record(username, password, None, false)?;
    let _lock = lock_user_catalog(path)?;
    if sql_origin {
        check_sql_credential_mutation(path)?;
    }
    let mut catalog = load_user_catalog(path)?;
    // A password change (`ALTER ROLE ... PASSWORD`, `bicdb user create` on an
    // existing login) must not silently unbind the login's trusted identity:
    // that binding is host authority, set only through
    // `set_user_security_identity`, and losing it turns a tenant-bound login
    // into an unbound one without anyone asking for it.
    let security_identity = security_identity.or_else(|| {
        catalog
            .users
            .get(username)
            .and_then(|existing| existing.security_identity.clone())
    });
    let disabled = catalog
        .users
        .get(username)
        .is_some_and(|user| user.disabled);
    user.security_identity = security_identity;
    user.disabled = disabled;
    if !catalog.users.contains_key(username) {
        delegation::write_policy_locked(path, username, None)?;
    }
    catalog.users.insert(username.to_owned(), user);
    persist_user_catalog(path, &catalog)
}

fn password_record(
    username: &str,
    password: &str,
    security_identity: Option<PgWireUserIdentity>,
    disabled: bool,
) -> Result<StoredUser> {
    let salt = *Uuid::new_v4().as_bytes();
    let hash = hash_password(password, &salt)?;
    let scram_salt = *Uuid::new_v4().as_bytes();
    let scram = ScramVerifier::from_password(password, &scram_salt, SCRAM_ITERATIONS)?;
    Ok(StoredUser {
        username: username.to_owned(),
        salt_hex: hex::encode(salt),
        hash_hex: hex::encode(hash),
        algorithm: "argon2id".to_owned(),
        disabled,
        scram_salt_hex: Some(hex::encode(scram_salt)),
        scram_stored_key_hex: Some(hex::encode(scram.stored_key)),
        scram_server_key_hex: Some(hex::encode(scram.server_key)),
        scram_iterations: Some(scram.iterations),
        security_identity,
    })
}

/// Creates a login and atomically binds its host-authorized security identity.
pub fn create_user_with_identity(
    path: impl AsRef<Path>,
    username: &str,
    password: &str,
    identity: PgWireUserIdentity,
) -> Result<()> {
    create_user_record(path.as_ref(), username, password, Some(identity), false)
}

/// Replaces the security identity used for future authenticated connections.
/// Existing connections retain their immutable context until disconnect.
pub fn set_user_security_identity(
    path: impl AsRef<Path>,
    username: &str,
    identity: PgWireUserIdentity,
) -> Result<()> {
    validate_username(username)?;
    if identity.user_id.trim().is_empty() {
        return Err(PgWireError::Server(
            "security identity user_id must not be empty".to_string(),
        ));
    }
    let path = path.as_ref();
    let _lock = lock_user_catalog(path)?;
    let mut catalog = load_user_catalog(path)?;
    let user = catalog.users.get_mut(username).ok_or_else(|| {
        PgWireError::Server(format!("BicDB server user `{username}` does not exist"))
    })?;
    user.security_identity = Some(identity);
    persist_user_catalog(path, &catalog)
}

pub fn user_exists(path: impl AsRef<Path>, username: &str) -> Result<bool> {
    Ok(load_user_catalog(path.as_ref())?
        .users
        .contains_key(username))
}

#[derive(Debug)]
pub struct ServerStatsSnapshot {
    pub max_connections: usize,
    pub active_connections: usize,
    pub peak_active_connections: usize,
    pub total_connections: u64,
    pub rejected_connections: u64,
    pub max_pending_accepts: usize,
    pub max_active_queries: usize,
    pub max_queued_queries: usize,
    pub active_queries: usize,
    pub peak_active_queries: usize,
    pub queued_queries: usize,
    pub queued_queries_max: usize,
    pub rejected_queries: u64,
    pub max_active_reads: usize,
    pub active_reads: usize,
    pub peak_active_reads: usize,
    pub max_queued_reads: usize,
    pub queued_reads: usize,
    pub queued_reads_max: usize,
    pub max_active_writes: usize,
    pub active_writes: usize,
    pub peak_active_writes: usize,
    pub queued_writes: usize,
    pub queued_writes_max: usize,
    pub query_queue_wait_p50_ns: u64,
    pub query_queue_wait_p95_ns: u64,
    pub query_queue_wait_p99_ns: u64,
    pub queries_executed: u64,
    pub failed_queries: u64,
    pub canceled_queries: u64,
    pub timed_out_queries: u64,
    pub last_cancel_at: Option<i64>,
    pub last_cancel_connection_id: Option<u64>,
    pub last_cancel_reason: Option<String>,
    pub last_cancel_sqlstate: Option<String>,
    pub uptime_seconds: i64,
    pub db_size_bytes: u64,
    pub memory_estimate_bytes: u64,
    pub last_checkpoint: Option<i64>,
    pub writes_executed: u64,
    pub proc_neword: u64,
    pub proc_payment: u64,
    pub proc_delivery: u64,
    pub proc_orderstatus: u64,
    pub proc_stocklevel: u64,
    pub routine_serialization_failure: u64,
    pub routine_deadlock_detected: u64,
    pub routine_no_data_found: u64,
    pub routine_other: u64,
    pub wal_written_seq: u64,
    pub wal_write_calls: u64,
    pub wal_sync_calls: u64,
    pub wal_bytes_written: u64,
    pub wal_commits_written: u64,
    pub wal_max_batch_commits: u64,
    pub max_queued_writes: usize,
    pub write_queue_depth: usize,
    pub write_queue_depth_max: usize,
    pub write_wait_total_ns: u64,
    pub write_wait_max_ns: u64,
    pub write_execution_total_ns: u64,
    pub write_execution_max_ns: u64,
    pub write_rejected_count: u64,
    pub write_timed_out_count: u64,
    pub db_lock_acquisitions: u64,
    pub db_lock_wait_total_ns: u64,
    pub db_lock_wait_max_ns: u64,
    pub db_lock_hold_total_ns: u64,
    pub db_lock_hold_max_ns: u64,
    pub db_read_lock_acquisitions: u64,
    pub db_read_lock_wait_total_ns: u64,
    pub db_read_lock_wait_max_ns: u64,
    pub db_read_lock_hold_total_ns: u64,
    pub db_read_lock_hold_max_ns: u64,
    pub db_write_lock_acquisitions: u64,
    pub db_write_lock_wait_total_ns: u64,
    pub db_write_lock_wait_max_ns: u64,
    pub db_write_lock_hold_total_ns: u64,
    pub db_write_lock_hold_max_ns: u64,
    pub rows_streamed: u64,
    pub bytes_streamed: u64,
    pub cursor_count: usize,
    pub cursor_memory_bytes: usize,
    pub spilled_to_disk_bytes: u64,
    pub ha_status: Option<HaStatus>,
}

#[derive(Clone, Debug)]
pub struct ServerConnectionSnapshot {
    pub connection_id: u64,
    pub user: String,
    pub peer_addr: Option<String>,
    pub connected_at: i64,
    pub last_query_at: Option<i64>,
    pub active_query: Option<String>,
    pub queries_executed: u64,
    pub failed_queries: u64,
    pub in_transaction: bool,
}

fn truncate_activity_text(value: &str, max_bytes: usize) -> &str {
    let mut end = value.len().min(max_bytes);
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    &value[..end]
}

/// Permanent disconnect state is separate from the one-shot query
/// cancellation token, which the protocol loop may clear at a boundary.
#[derive(Debug)]
struct BackendTermination {
    requested: AtomicBool,
    cancel: Arc<AtomicBool>,
    socket: Arc<TcpStream>,
}

impl BackendTermination {
    fn request(&self) -> bool {
        if self.requested.swap(true, Ordering::AcqRel) {
            return false;
        }
        self.cancel.store(true, Ordering::Release);
        self.socket.shutdown(std::net::Shutdown::Both).is_ok()
    }
}

#[derive(Debug)]
struct RegisteredConnectionSnapshot {
    operational: ServerConnectionSnapshot,
    database: Option<String>,
    application_name: String,
    failed_transaction: bool,
    delegation_protected: bool,
    termination: Option<Arc<BackendTermination>>,
}

type ConnectionRegistry = Arc<Mutex<HashMap<u64, RegisteredConnectionSnapshot>>>;

#[derive(Debug)]
pub struct PgWireServer {
    path: PathBuf,
    auth_path: PathBuf,
    config: PgWireConfig,
    db: Arc<RwLock<BicDb>>,
    postgres_fdw: OnceLock<Arc<postgres_fdw_transport::PgForeignRead>>,
    /// Optional distributed point router shared by all sessions on this
    /// gateway. Generic transport execution lives in `ClusterPointGateway`;
    /// pgwire sessions use these hooks to route and destination-fence work.
    distribution_router: Option<ClusterRequestRouter>,
    /// Shared node-level admission state for first-party background tasks.
    /// Keeping one governor here makes compaction and repair contend inside the
    /// same declared background envelope instead of each assuming it owns it.
    resource_governor: ResourceGovernor,
    // Decoupled group-commit writer handle: lets the durable WAL write run after
    // the database write lock is released so concurrent commits pipeline.
    tx_log: TxLogHandle,
    // Synchronous replication: write acknowledgements wait here for standby
    // confirmations (a lock-free no-op when no synchronous standby is set).
    sync_quorum: Arc<bicdb_core::SyncQuorum>,
    // Durable-progress feed for in-server replication senders.
    replication_feed: bicdb_core::ReplicationFeed,
    started_at: Instant,
    // Server-wide gate for the concurrent (read-lock execute) write path. The
    // credit falls when shared commits conflict and rises when they succeed; the
    // shared path is used while credit is positive, with occasional probes while
    // negative so the server recovers when contention subsides. Under sustained
    // write contention this collapses the shared path back to serial execution,
    // avoiding writer starvation of the database write lock.
    shared_write_credit: AtomicI64,
    shared_write_probe: AtomicU64,
    // Bound on concurrent shared (read-lock) write executions. Continuous
    // read-lock execution would otherwise starve the database write lock that
    // commits need; capping the number of in-flight shared executions lets the
    // write lock interleave while still overlapping execution.
    active_shared_writes: AtomicUsize,
    active_connections: AtomicUsize,
    /// Sessions connected to this database (in cluster mode they may have
    /// arrived through another database's listener).
    database_sessions: AtomicUsize,
    /// A handle to each session's socket, so `DROP DATABASE ... WITH (FORCE)`
    /// can terminate the database's other sessions, including idle ones
    /// blocked in a read.
    terminable_sessions: Mutex<HashMap<u64, Arc<TcpStream>>>,
    /// Status of the connectors this server runs.
    connectors: connectors::ConnectorRegistry,
    active_connections_by_ip: Mutex<HashMap<IpAddr, usize>>,
    /// Bounds the short-lived tasks which half-close and drain refused TCP
    /// connections. Draining the already-sent startup packet prevents Linux
    /// from replacing the PostgreSQL FATAL frame with an RST, while this
    /// semaphore keeps a connection flood from creating unbounded drain work.
    rejection_drains: Arc<tokio::sync::Semaphore>,
    peak_active_connections: AtomicUsize,
    total_connections: AtomicU64,
    rejected_connections: AtomicU64,
    /// Epoch-millis of the last saturation operator hint, shared across all
    /// admission gates so hints stay rate-limited as a group.
    saturation_hint_millis: AtomicU64,
    active_queries: AtomicUsize,
    peak_active_queries: AtomicUsize,
    queued_queries: AtomicUsize,
    queued_queries_max: AtomicUsize,
    rejected_queries: AtomicU64,
    active_reads: AtomicUsize,
    peak_active_reads: AtomicUsize,
    queued_reads: AtomicUsize,
    queued_reads_max: AtomicUsize,
    active_writes: AtomicUsize,
    peak_active_writes: AtomicUsize,
    queued_writes: AtomicUsize,
    queued_writes_max: AtomicUsize,
    query_queue_wait_samples_ns: Mutex<Vec<u64>>,
    next_connection_id: AtomicU64,
    queries_executed: AtomicU64,
    failed_queries: AtomicU64,
    canceled_queries: AtomicU64,
    timed_out_queries: AtomicU64,
    writes_executed: AtomicU64,
    proc_neword: AtomicU64,
    proc_payment: AtomicU64,
    proc_delivery: AtomicU64,
    proc_orderstatus: AtomicU64,
    proc_stocklevel: AtomicU64,
    write_queue_depth: AtomicUsize,
    write_queue_depth_max: AtomicUsize,
    write_wait_total_ns: AtomicU64,
    write_wait_max_ns: AtomicU64,
    write_execution_total_ns: AtomicU64,
    write_execution_max_ns: AtomicU64,
    write_rejected_count: AtomicU64,
    write_timed_out_count: AtomicU64,
    db_lock_acquisitions: AtomicU64,
    db_lock_wait_total_ns: AtomicU64,
    db_lock_wait_max_ns: AtomicU64,
    db_lock_hold_total_ns: AtomicU64,
    db_lock_hold_max_ns: AtomicU64,
    db_read_lock_acquisitions: AtomicU64,
    db_read_lock_wait_total_ns: AtomicU64,
    db_read_lock_wait_max_ns: AtomicU64,
    db_read_lock_hold_total_ns: AtomicU64,
    db_read_lock_hold_max_ns: AtomicU64,
    db_write_lock_acquisitions: AtomicU64,
    db_write_lock_wait_total_ns: AtomicU64,
    db_write_lock_wait_max_ns: AtomicU64,
    db_write_lock_hold_total_ns: AtomicU64,
    db_write_lock_hold_max_ns: AtomicU64,
    rows_streamed: AtomicU64,
    bytes_streamed: AtomicU64,
    active_cursors: AtomicUsize,
    cursor_memory_bytes: AtomicUsize,
    spilled_to_disk_bytes: AtomicU64,
    last_checkpoint: Mutex<Option<i64>>,
    connections: ConnectionRegistry,
    cancel_tokens: Mutex<HashMap<(i32, i32), Arc<AtomicBool>>>,
    /// Open `SUBSCRIBE` statements.
    live_subscriptions: AtomicU64,
    /// Subscription evaluations that re-read the whole query / only the
    /// changed rows or groups.
    live_full_runs: AtomicU64,
    live_incremental_runs: AtomicU64,
    /// Subscriptions registered with `SUBSCRIBE name AS ...`.
    live_registry: live_queries::LiveRegistry,
    verification_runs: Mutex<Vec<verification::VerificationRun>>,
    /// The commit log archiver's health (`bicdb_log_archive`, metrics).
    log_archive_status: Mutex<log_archive::LogArchiveStatus>,
    backup_jobs: Mutex<backups::BackupJobs>,
    workload: workload::WorkloadState,
    live_breaker_trips: AtomicU64,
    replica_read_watermark: Mutex<Option<Instant>>,
    last_cancel: Mutex<Option<CancelMetadata>>,
    shutdown: AtomicBool,
    ha_background_started: AtomicBool,
    database_background_started: AtomicBool,
    host_background_started: AtomicBool,
    /// Optional host-level services installed by the embedding binary before
    /// serving begins. Protocol lifecycle invokes these services, but never
    /// selects or constructs a controller implementation itself.
    host_services: Mutex<Vec<Arc<dyn PgWireHostService>>>,
    /// Number of background workers currently holding this server.
    ///
    /// Shutdown is not complete while any of them is live: they hold an
    /// `Arc<PgWireServer>`, and through it the database, and the flush and
    /// checkpoint loops still write. Reporting a clean shutdown before they
    /// have exited claims the database is closed while it is still open.
    background_workers: std::sync::atomic::AtomicUsize,
    tls_config: Option<Arc<PgWireTlsConfig>>,
    // LISTEN/NOTIFY dispatch (see NotificationBus).
    notifications: Arc<Mutex<NotificationBus>>,
    advisory_locks: Arc<AdvisoryLockManager>,
    cluster: Option<Weak<PgWireCluster>>,
}

/// A host-level service whose lifecycle is attached to a pgwire server.
///
/// Implementations are selected by the embedding binary. This keeps protocol
/// serving independent from fleet, placement, migration, or other control
/// plane policy while still providing a stable place to start such services.
pub trait PgWireHostService: std::fmt::Debug + Send + Sync + 'static {
    /// Stable diagnostic name used to reject duplicate registrations.
    fn name(&self) -> &'static str;

    /// Start the service. Implementations that need a long-running worker
    /// should spawn it here and observe [`PgWireHostContext::is_shutdown_requested`].
    fn start(&self, context: PgWireHostContext) -> Result<()>;
}

/// Narrow server context exposed to optional host-controller implementations.
///
/// The context deliberately exposes database mechanisms and lifecycle signals,
/// not ownership of listener/protocol internals.
#[derive(Clone, Debug)]
pub struct PgWireHostContext {
    server: Arc<PgWireServer>,
}

impl PgWireHostContext {
    pub fn config(&self) -> &PgWireConfig {
        self.server.config()
    }

    pub fn database_path(&self) -> &Path {
        &self.server.path
    }

    pub fn database(&self) -> Arc<RwLock<BicDb>> {
        Arc::clone(&self.server.db)
    }

    pub fn resource_governor(&self) -> ResourceGovernor {
        self.server.resource_governor.clone()
    }

    pub fn distribution_router(&self) -> Option<&ClusterRequestRouter> {
        self.server.distribution_router()
    }

    pub fn request_shutdown(&self) {
        self.server.request_shutdown();
    }

    /// Live-query counters: (open subscriptions, whole re-runs, incremental
    /// rounds).
    pub fn live_query_stats(&self) -> (u64, u64, u64) {
        self.server.live_query_stats()
    }

    pub fn is_shutdown_requested(&self) -> bool {
        self.server.is_shutdown_requested()
    }

    /// Install a validated topology into the protocol router, when this server
    /// was opened as a distribution member.
    pub fn install_distribution_topology(
        &self,
        topology: bicdb_core::ClusterTopology,
    ) -> Result<()> {
        if let Some(router) = self.server.distribution_router.as_ref() {
            router.install_topology(topology)?;
        }
        Ok(())
    }

    /// Start BicDB's public distribution data plane with an explicitly
    /// constructed controller runtime.
    ///
    /// The runtime contains no built-in placement policy. Community hosts can
    /// use manual convergence, while external controllers inject a planner
    /// through `ClusterSupervisor::with_planner`.
    pub fn start_distribution_controller(&self, controller: ClusterSupervisor) -> Result<()> {
        if self.server.distribution_router.is_some() {
            start_distribution_supervisor(Arc::clone(&self.server), controller);
        }
        Ok(())
    }

    /// Start controller work under pgwire's graceful-shutdown accounting.
    ///
    /// The callback receives only the public host context. This permits an
    /// out-of-tree controller to own its policy and scheduling loop without
    /// reaching into protocol internals or keeping a database directory open
    /// beyond the configured shutdown grace period.
    pub fn spawn_background_task(
        &self,
        task: impl FnOnce(PgWireHostContext) + Send + 'static,
    ) -> thread::JoinHandle<()> {
        let context = self.clone();
        thread::spawn(move || {
            let _worker = BackgroundWorker::register(Arc::clone(&context.server));
            task(context);
        })
    }

    /// Sleep in bounded slices and return `false` when shutdown interrupts the
    /// interval.
    pub fn sleep_until_shutdown(&self, total: Duration) -> bool {
        let slice = Duration::from_millis(25);
        let started = Instant::now();
        while started.elapsed() < total {
            if self.is_shutdown_requested() {
                return false;
            }
            let remaining = total.saturating_sub(started.elapsed());
            thread::sleep(remaining.min(slice));
        }
        !self.is_shutdown_requested()
    }
}

/// Community distribution host service.
///
/// It starts the replication/data-plane lifecycle and advances relocations
/// that an operator explicitly created. It does not choose placements, retry
/// failed operations, or rebalance a fleet automatically.
#[derive(Debug, Default)]
pub struct ManualDistributionHostService;

impl PgWireHostService for ManualDistributionHostService {
    fn name(&self) -> &'static str {
        "manual-distribution"
    }

    fn start(&self, context: PgWireHostContext) -> Result<()> {
        context.start_distribution_controller(ClusterSupervisor::new(ClusterSupervisorConfig {
            // Metadata consensus owns refreshes; the controller runs on an
            // ephemeral fork of committed state.
            refresh_topology_each_tick: false,
            ..ClusterSupervisorConfig::default()
        })?)
    }
}

pub fn serve(path: impl AsRef<Path>, config: PgWireConfig) -> Result<()> {
    serve_with_host_services(path, config, Vec::new())
}

/// Serve a database with explicitly selected host-level services.
pub fn serve_with_host_services(
    path: impl AsRef<Path>,
    config: PgWireConfig,
    host_services: Vec<Arc<dyn PgWireHostService>>,
) -> Result<()> {
    let address = format!("{}:{}", config.host, config.port);
    let listener = TcpListener::bind(address)?;
    // Open the database (recovery can take many seconds on a large dataset) on a
    // background thread while a startup gate answers any early connections with PG
    // SQLSTATE 57P03 ("the database system is starting up"), exactly like
    // PostgreSQL. Clients/poolers then retry instead of stalling on a silent hang.
    let server = open_with_startup_gate(&listener, path, config)?;
    server.install_host_services(host_services)?;
    install_process_shutdown_handler(server.clone())?;
    serve_existing_listener(server, listener)
}

pub fn serve_cluster(
    root: impl AsRef<Path>,
    default_database: impl Into<String>,
    config: PgWireConfig,
) -> Result<()> {
    serve_cluster_with_host_services(root, default_database, config, Vec::new())
}

/// Serve a multi-database root with explicitly selected host-level services.
pub fn serve_cluster_with_host_services(
    root: impl AsRef<Path>,
    default_database: impl Into<String>,
    config: PgWireConfig,
    host_services: Vec<Arc<dyn PgWireHostService>>,
) -> Result<()> {
    let address = format!("{}:{}", config.host, config.port);
    let listener = TcpListener::bind(address)?;
    let cluster = PgWireCluster::open(root, default_database, config)?;
    let server = cluster.default_server()?;
    server.install_host_services(host_services)?;
    install_process_shutdown_handler(server.clone())?;
    serve_existing_listener(server, listener)
}

/// Open the server on a background thread; until it is ready, accept connections on
/// `listener` and reject each with a `57P03` "starting up" error. Returns the opened
/// server (or propagates the open error).
fn open_with_startup_gate(
    listener: &TcpListener,
    path: impl AsRef<Path>,
    config: PgWireConfig,
) -> Result<Arc<PgWireServer>> {
    let path = path.as_ref().to_path_buf();
    let max_request_bytes = config.max_request_bytes;
    let ready = Arc::new(AtomicBool::new(false));
    let ready_for_open = ready.clone();
    let open_handle = std::thread::spawn(move || {
        let result = PgWireServer::open(path, config);
        ready_for_open.store(true, Ordering::SeqCst);
        result
    });

    let prev_nonblocking = listener.set_nonblocking(true);
    while !ready.load(Ordering::SeqCst) {
        match listener.accept() {
            Ok((stream, _peer)) => {
                std::thread::spawn(move || {
                    let _ = reject_connection_starting_up(stream, max_request_bytes);
                });
            }
            Err(ref error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(25));
            }
            Err(_) => std::thread::sleep(Duration::from_millis(25)),
        }
    }
    // Restore blocking mode if we changed it; serve_existing_listener will set its
    // own mode regardless.
    if prev_nonblocking.is_ok() {
        let _ = listener.set_nonblocking(false);
    }

    open_handle
        .join()
        .map_err(|_| PgWireError::Server("database open thread panicked".to_string()))?
}

/// Minimal PG startup handshake that answers with a fatal `57P03` "starting up"
/// error. Handles the SSLRequest negotiation (declines TLS for the transient
/// startup window) and ignores CancelRequest.
fn reject_connection_starting_up(stream: TcpStream, max_request_bytes: usize) -> Result<()> {
    stream.set_nonblocking(false)?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let mut client = ClientStream::plain(stream);
    loop {
        let payload = read_startup_payload(&mut client, max_request_bytes)?;
        if payload.len() < 4 {
            return Ok(());
        }
        match i32::from_be_bytes(payload[0..4].try_into().unwrap()) {
            SSL_REQUEST => {
                client.write_all(b"N")?;
                client.flush()?;
            }
            CANCEL_REQUEST => return Ok(()),
            _ => {
                let _ = error_response_with_fields(
                    &mut client,
                    "FATAL",
                    "57P03",
                    "the database system is starting up",
                    &[],
                );
                let _ = client.flush();
                return Ok(());
            }
        }
    }
}

pub fn serve_addr(path: impl AsRef<Path>, address: impl ToSocketAddrs) -> Result<()> {
    let listener = TcpListener::bind(address)?;
    serve_listener(path, listener)
}

pub fn serve_listener(path: impl AsRef<Path>, listener: TcpListener) -> Result<()> {
    serve_listener_with_config(path, listener, PgWireConfig::default())
}

pub fn serve_listener_with_config(
    path: impl AsRef<Path>,
    listener: TcpListener,
    config: PgWireConfig,
) -> Result<()> {
    let server = PgWireServer::open(path, config)?;
    serve_existing_listener(server, listener)
}

pub fn serve_cluster_listener_with_config(
    root: impl AsRef<Path>,
    default_database: impl Into<String>,
    listener: TcpListener,
    config: PgWireConfig,
) -> Result<()> {
    let cluster = PgWireCluster::open(root, default_database, config)?;
    serve_existing_listener(cluster.default_server()?, listener)
}

fn install_process_shutdown_handler(server: Arc<PgWireServer>) -> Result<()> {
    ctrlc::set_handler(move || {
        log_operational_event("server.shutdown_signal", "info", json!({}));
        server.request_shutdown();
    })
    .map_err(|error| PgWireError::Server(format!("install shutdown signal handler: {error}")))
}

pub fn serve_existing_listener(server: Arc<PgWireServer>, listener: TcpListener) -> Result<()> {
    if let Ok(address) = listener.local_addr() {
        log_operational_event(
            "server.listening",
            "info",
            json!({ "address": address.to_string() }),
        );
    }
    listener.set_nonblocking(true)?;
    start_background_tasks(server.clone())?;
    let worker_threads = server
        .config
        .max_active_queries
        .max(2)
        .min(default_max_active_queries().max(2));
    let max_blocking_threads = server
        .config
        .max_connections
        .saturating_add(server.config.max_active_queries)
        .saturating_add(8)
        .max(8);
    let runtime = TokioRuntimeBuilder::new_multi_thread()
        .worker_threads(worker_threads)
        .max_blocking_threads(max_blocking_threads)
        .enable_io()
        .enable_time()
        .build()
        .map_err(|error| PgWireError::Server(format!("build pgwire runtime: {error}")))?;
    let grace = runtime_shutdown_grace(&server);
    let result = runtime.block_on(async move {
        let listener = TokioTcpListener::from_std(listener)?;
        serve_existing_listener_async(server, listener).await
    });
    // Bound the teardown. Dropping a runtime waits FOREVER for blocking
    // tasks, and every connection handler is one — so a single connection
    // parked in a socket read or a long query kept the process alive past
    // the declared grace period with nothing left to do but SIGKILL it.
    // `shutdown_timeout` detaches whatever has not finished by then.
    runtime.shutdown_timeout(grace);
    result
}

/// How long teardown may wait for in-flight connection work. Slightly beyond
/// the connection-drain grace so the drain gets its full window first.
fn runtime_shutdown_grace(server: &Arc<PgWireServer>) -> Duration {
    server
        .config
        .shutdown_grace_period
        .saturating_add(Duration::from_secs(2))
}

/// One line, at startup, with every admission limit and the flag that sets
/// it. The defaults are HOST-SIZED (`max_active_queries` = this machine's
/// core count) — fine for a laptop, silently throttling for a production
/// fleet — so the effective numbers must be visible at the only moment an
/// operator is reliably looking.
fn announce_effective_limits(server: &PgWireServer, listener: &TokioTcpListener) {
    let address = listener
        .local_addr()
        .map(|addr| addr.to_string())
        .unwrap_or_else(|_| "<unknown>".to_string());
    let config = &server.config;
    eprintln!(
        "bicdb pgwire listening on {address} — effective limits: \
         --max-connections={} --max-pending-accepts={} --max-active-queries={} \
         (reads {} / writes {}) --max-queued-queries={} (reads {} / writes {}). \
         Defaults are host-sized; set these explicitly for production.",
        config.max_connections,
        config.max_pending_accepts,
        config.max_active_queries,
        config.max_active_reads,
        config.max_active_writes,
        config.max_queued_queries,
        config.max_queued_reads,
        config.max_queued_writes,
    );
    log_operational_event(
        "server.limits",
        "info",
        json!({
            "address": address,
            "max_connections": config.max_connections,
            "max_pending_accepts": config.max_pending_accepts,
            "max_active_queries": config.max_active_queries,
            "max_active_reads": config.max_active_reads,
            "max_active_writes": config.max_active_writes,
            "max_queued_queries": config.max_queued_queries,
            "max_queued_reads": config.max_queued_reads,
            "max_queued_writes": config.max_queued_writes,
        }),
    );
}

async fn serve_existing_listener_async(
    server: Arc<PgWireServer>,
    listener: TokioTcpListener,
) -> Result<()> {
    announce_effective_limits(&server, &listener);
    while !server.is_shutdown_requested() {
        match time::timeout(Duration::from_millis(25), listener.accept()).await {
            Ok(Ok((stream, peer_addr))) => {
                let admission = match server.admit_connection(peer_addr.ip()) {
                    Ok(admission) => admission,
                    Err(limit) => {
                        log_operational_event(
                            "connection.rejected",
                            "warn",
                            json!({
                                "peer_addr": peer_addr.to_string(),
                                "reason": limit.reason()
                            }),
                        );
                        server.saturation_operator_hint(|| {
                            limit.operator_hint(server.rejected_connections.load(Ordering::SeqCst))
                        });
                        let drain_permit = server.rejection_drains.clone().try_acquire_owned().ok();
                        if drain_permit.is_some() {
                            let max_drain_bytes = server.config.max_request_bytes;
                            tokio::spawn(reject_connection_at_capacity_async(
                                stream,
                                max_drain_bytes,
                                drain_permit,
                            ));
                        } else {
                            // Backpressure the accept loop once the bounded
                            // task budget is exhausted. Draining inline keeps
                            // the FATAL frame reliable without creating more
                            // concurrent work; the same timeout bounds peers
                            // which intentionally withhold input.
                            reject_connection_at_capacity_async(
                                stream,
                                server.config.max_request_bytes,
                                None,
                            )
                            .await;
                        }
                        continue;
                    }
                };
                let server = server.clone();
                tokio::spawn(async move {
                    if let Err(error) =
                        handle_client_async_with_admission(stream, peer_addr, server, admission)
                            .await
                    {
                        log_operational_event(
                            "connection.error",
                            "error",
                            json!({ "error": error.to_string() }),
                        );
                    }
                });
            }
            Ok(Err(error)) => return Err(error.into()),
            Err(_) => {}
        }
    }
    wait_for_connection_drain_async(&server).await;
    server.close()?;
    Ok(())
}

async fn wait_for_connection_drain_async(server: &PgWireServer) {
    let started = Instant::now();
    while server.active_connections.load(Ordering::SeqCst) > 0 {
        if started.elapsed() >= server.config.shutdown_grace_period {
            // The grace period used to be advisory: it waited on a COUNT and
            // then returned, cancelling nothing, so the runtime drop below
            // inherited the stall. Cancel every in-flight query first — that
            // releases connections parked in long statements — and report
            // what is still live so the operator sees why teardown lingered.
            let remaining = server.active_connections.load(Ordering::SeqCst);
            server.cancel_all_active_queries();
            eprintln!(
                "bicdb server shutdown grace period expired with {remaining} active \
                 connections; cancelling in-flight queries and detaching"
            );
            log_operational_event(
                "server.shutdown_grace_expired",
                "warn",
                json!({ "active_connections": remaining }),
            );
            return;
        }
        time::sleep(Duration::from_millis(25)).await;
    }
}

pub fn handle_client(stream: TcpStream, db_path: impl AsRef<Path>) -> Result<()> {
    let server = PgWireServer::open(db_path, PgWireConfig::default())?;
    let peer_addr = stream.peer_addr().ok();
    handle_client_with_server(
        stream,
        peer_addr.unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 0))),
        server,
    )
}

/// Per-connection output is buffered and flushed once per request rather than
/// written message-by-message. The raw `TcpStream` is unbuffered, so a reply built
/// from N protocol messages issued N×3 `write()` syscalls (a `SELECT 1` reply is
/// 4 messages ≈ 12 writes) — the dominant per-statement cost (the TCP send path
/// shows up as ~25-30% of CPU under a `SELECT 1` load). Batching collapses that to
/// one write. The buffer is flushed before every read (so a request/response peer
/// never blocks on bytes we still hold) and whenever it passes this threshold (so
/// large result sets don't buffer unbounded — mirrors PostgreSQL's ~8KB output
/// buffer; big replies just use several writes).
const CLIENT_WRITE_FLUSH_THRESHOLD: usize = 32 * 1024;

enum ClientStream {
    Plain(TcpStream, Vec<u8>, Option<Instant>),
    Tls(
        Box<StreamOwned<ServerConnection, TcpStream>>,
        Vec<u8>,
        Option<Instant>,
    ),
    Upgrading,
}

impl ClientStream {
    fn plain(stream: TcpStream) -> Self {
        Self::Plain(stream, Vec::new(), None)
    }

    fn set_nonblocking(&self, nonblocking: bool) -> io::Result<()> {
        self.tcp().set_nonblocking(nonblocking)
    }

    fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        self.tcp().set_read_timeout(timeout)
    }

    fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        self.tcp().set_write_timeout(timeout)
    }

    fn set_read_deadline(&mut self, deadline: Option<Instant>) {
        match self {
            Self::Plain(_, _, current) | Self::Tls(_, _, current) => *current = deadline,
            Self::Upgrading => {}
        }
    }

    fn tcp(&self) -> &TcpStream {
        match self {
            Self::Plain(stream, _, _) => stream,
            Self::Tls(stream, _, _) => stream.get_ref(),
            Self::Upgrading => panic!("client stream is temporarily upgrading"),
        }
    }

    fn is_tls(&self) -> bool {
        matches!(self, Self::Tls(..))
    }

    fn into_plain(mut self) -> Result<TcpStream> {
        // Drain buffered output before handing the raw socket back to the async
        // read loop: the client is waiting on this reply before its next request.
        self.flush().map_err(PgWireError::from)?;
        match self {
            Self::Plain(stream, _, _) => Ok(stream),
            Self::Tls(_, _, _) => Err(PgWireError::Server(
                "TLS stream cannot enter async plain socket loop".to_string(),
            )),
            Self::Upgrading => Err(PgWireError::Server(
                "client stream is upgrading".to_string(),
            )),
        }
    }

    fn upgrade_tls(&mut self, config: Arc<ServerConfig>) -> Result<()> {
        self.flush().map_err(PgWireError::from)?;
        let current = std::mem::replace(self, Self::Upgrading);
        let tcp = match current {
            Self::Plain(stream, _, deadline) => (stream, deadline),
            other @ Self::Tls(..) => {
                *self = other;
                return Err(PgWireError::Protocol(
                    "connection is already using TLS".to_string(),
                ));
            }
            Self::Upgrading => {
                return Err(PgWireError::Protocol(
                    "connection is already upgrading TLS".to_string(),
                ));
            }
        };
        let connection = ServerConnection::new(config)
            .map_err(|error| PgWireError::Server(error.to_string()))?;
        *self = Self::Tls(
            Box::new(StreamOwned::new(connection, tcp.0)),
            Vec::new(),
            tcp.1,
        );
        Ok(())
    }
}

impl ClientStream {
    /// True once a startup/authentication read deadline has been set and has
    /// passed. Lets patient readers tell that terminal condition apart from
    /// the ordinary 250 ms poll timeout, which they retry.
    pub(crate) fn read_deadline_expired(&self) -> bool {
        match self {
            Self::Plain(_, _, Some(deadline)) | Self::Tls(_, _, Some(deadline)) => {
                deadline.saturating_duration_since(Instant::now()).is_zero()
            }
            _ => false,
        }
    }
}

impl Read for ClientStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        // Send any buffered reply before blocking on the next request so a
        // request/response peer never deadlocks on bytes we are still holding.
        self.flush()?;
        let deadline = match self {
            Self::Plain(_, _, deadline) | Self::Tls(_, _, deadline) => *deadline,
            Self::Upgrading => None,
        };
        if let Some(deadline) = deadline {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "startup/authentication deadline exceeded",
                ));
            }
            self.tcp().set_read_timeout(Some(remaining))?;
        }
        match self {
            Self::Plain(stream, _, _) => stream.read(buf),
            Self::Tls(stream, _, _) => stream.read(buf),
            Self::Upgrading => Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "client stream is upgrading",
            )),
        }
    }
}

impl Write for ClientStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let over = match self {
            Self::Plain(_, wbuf, _) | Self::Tls(_, wbuf, _) => {
                wbuf.extend_from_slice(buf);
                wbuf.len() >= CLIENT_WRITE_FLUSH_THRESHOLD
            }
            Self::Upgrading => {
                return Err(io::Error::new(
                    io::ErrorKind::NotConnected,
                    "client stream is upgrading",
                ));
            }
        };
        if over {
            self.flush()?;
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Plain(stream, wbuf, _) => {
                if !wbuf.is_empty() {
                    stream.write_all(wbuf)?;
                    wbuf.clear();
                }
                stream.flush()
            }
            Self::Tls(stream, wbuf, _) => {
                if !wbuf.is_empty() {
                    stream.write_all(wbuf)?;
                    wbuf.clear();
                }
                stream.flush()
            }
            Self::Upgrading => Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "client stream is upgrading",
            )),
        }
    }
}

pub fn handle_client_with_server(
    stream: TcpStream,
    peer_addr: SocketAddr,
    server: Arc<PgWireServer>,
) -> Result<()> {
    let admission = server.try_admit_connection(peer_addr.ip()).ok_or_else(|| {
        PgWireError::Server(format!(
            "max connections reached: {}",
            server.config.max_connections
        ))
    })?;
    handle_client_with_server_admitted(stream, peer_addr, server, admission)
}

fn handle_client_with_server_admitted(
    stream: TcpStream,
    peer_addr: SocketAddr,
    server: Arc<PgWireServer>,
    admission: ConnectionAdmission,
) -> Result<()> {
    match initialize_client_with_server_admitted(stream, peer_addr, server.clone(), admission)? {
        InitializedClient::Plain(initialized) => {
            let initialized = *initialized;
            let data_server = initialized.server;
            let _control_server = initialized.control_server;
            let mut stream = ClientStream::plain(initialized.stream);
            let mut state = initialized.state;
            let result = handle_client_loop(&mut stream, &data_server, &mut state)
                .and(extended_transaction::abort(&data_server, &mut state));
            cleanup_portals(&data_server, &mut state);
            // Unregistration is the RAII guard's job (it also covers the
            // panic and early-return paths this call never did).
            drop(initialized.admission);
            result
        }
        InitializedClient::Blocking(initialized) => {
            let initialized = *initialized;
            let data_server = initialized.server;
            let _control_server = initialized.control_server;
            let mut stream = initialized.stream;
            let mut state = initialized.state;
            let result = handle_client_loop(&mut stream, &data_server, &mut state)
                .and(extended_transaction::abort(&data_server, &mut state));
            cleanup_portals(&data_server, &mut state);
            // Unregistration is the RAII guard's job (it also covers the
            // panic and early-return paths this call never did).
            drop(initialized.admission);
            result
        }
        InitializedClient::Done => Ok(()),
    }
}

/// Disable Nagle's algorithm on a freshly accepted client socket.
///
/// The pgwire protocol is a latency-sensitive request/response loop dominated by
/// small messages (a `CALL`/`Query` and its reply are often a few hundred bytes).
/// With Nagle's algorithm enabled the kernel withholds a small outgoing segment
/// until the previous one is acknowledged, and on a real TCP path this collides
/// with the peer's delayed-ACK timer to add up to ~40ms of latency per round
/// trip — which serializes the whole driver to ~25 transactions/second per
/// connection regardless of how fast statements actually execute. PostgreSQL sets
/// `TCP_NODELAY` on every backend socket for exactly this reason; match it.
///
/// Failure is non-fatal: a non-TCP transport (or a kernel that rejects the
/// option) should still serve the connection, just without the latency win.
fn configure_accepted_socket(stream: &TcpStream) {
    if let Err(error) = stream.set_nodelay(true) {
        log_operational_event(
            "connection.set_nodelay_failed",
            "warn",
            json!({ "error": error.to_string() }),
        );
    }
}

fn initialize_client_with_server_admitted(
    stream: TcpStream,
    peer_addr: SocketAddr,
    server: Arc<PgWireServer>,
    admission: ConnectionAdmission,
) -> Result<InitializedClient> {
    configure_accepted_socket(&stream);
    let terminator = stream.try_clone().ok().map(Arc::new);
    let mut stream = ClientStream::plain(stream);
    stream.set_nonblocking(false)?;
    let authentication_deadline = Instant::now() + server.config.authentication_timeout;
    stream.set_read_deadline(Some(authentication_deadline));
    stream.set_read_timeout(Some(server.config.authentication_timeout))?;
    stream.set_write_timeout(Some(server.config.idle_timeout))?;
    let connection_id = server.next_connection_id.fetch_add(1, Ordering::SeqCst);
    let process_id = i32::try_from(connection_id)
        .map_err(|_| PgWireError::Server("PostgreSQL backend id space exhausted".to_string()))?;
    let secret_key = cancel_secret_key(connection_id);
    let cancel_token = server.register_cancel_token(process_id, secret_key);
    let startup = match startup(&mut stream, &server, process_id, secret_key) {
        Ok(Some(startup)) => startup,
        Ok(None) => {
            // Startup declined (e.g. SSL/auth rejection): flush any buffered
            // ErrorResponse before the stream drops and the socket closes,
            // otherwise the client sees EOF instead of the error.
            let _ = stream.flush();
            server.unregister_cancel_token(process_id, secret_key);
            return Ok(InitializedClient::Done);
        }
        Err(error) => {
            let _ = stream.flush();
            server.unregister_cancel_token(process_id, secret_key);
            return Err(error);
        }
    };
    stream.set_read_deadline(None);
    stream.set_read_timeout(Some(Duration::from_millis(250)))?;

    let data_server = startup.data_server;

    let security_context = startup.security_context;
    let mut state = ConnectionState::new_with_security_context(
        connection_id,
        startup.user,
        Some(peer_addr.to_string()),
        security_context,
    );
    state.database = Some(startup.database.clone());
    state
        .session_state
        .insert_session_guc("database".to_string(), startup.database.clone());
    state.reported_application_name = startup
        .session_gucs
        .get("application_name")
        .cloned()
        .unwrap_or_default();
    if let Some(path) = startup.session_gucs.get("search_path") {
        state.reported_search_path = path.clone();
    }
    if let Some(style) = startup.session_gucs.get("datestyle") {
        state.reported_date_style = style.clone();
    }
    if let Some(style) = startup.session_gucs.get("intervalstyle") {
        state.reported_interval_style = style.clone();
    }
    if let Some(zone) = startup.session_gucs.get("timezone") {
        state.reported_time_zone = zone.clone();
    }
    if let Some(conforming) = startup.session_gucs.get("standard_conforming_strings") {
        state.reported_standard_conforming_strings = conforming.clone();
    }
    state.session_state.set_startup_gucs(startup.session_gucs);
    state.session_state.insert_session_guc(
        "server_version".to_string(),
        data_server.config.postgres_server_version.clone(),
    );
    state.session_state.insert_session_guc(
        "server_version_num".to_string(),
        data_server.config.postgres_server_version_num.clone(),
    );
    state.session_state.insert_session_guc(
        "bicdb.sql_profile".to_string(),
        data_server.config.sql_profile.clone(),
    );
    if data_server.config.postgres_version_banner {
        state.session_state.insert_session_guc(
            "bicdb.postgres_version_banner".to_string(),
            "on".to_string(),
        );
    }
    state.session_state.insert_session_guc(
        "bicdb.connection_client_address".into(),
        peer_addr.ip().to_string(),
    );
    state.cancel_token = cancel_token;
    state.backend_termination = terminator.as_ref().map(|socket| {
        Arc::new(BackendTermination {
            requested: AtomicBool::new(false),
            cancel: Arc::clone(&state.cancel_token),
            socket: Arc::clone(socket),
        })
    });

    data_server
        .connections
        .lock()
        .unwrap()
        .insert(connection_id, state.snapshot());
    log_operational_event(
        "connection.opened",
        "info",
        json!({
            "connection_id": connection_id,
            "peer_addr": peer_addr.to_string(),
            "user": state.user,
            "database": startup.database,
            "tls": stream.is_tls(),
        }),
    );

    if stream.is_tls() {
        let registration = ConnectionRegistration::new(
            Arc::clone(&data_server),
            Arc::clone(&server),
            state.connection_id,
            process_id,
            secret_key,
            terminator,
        );
        Ok(InitializedClient::Blocking(Box::new(
            InitializedBlockingClient {
                _registration: registration,
                stream,
                server: data_server,
                control_server: server,
                state,
                process_id,
                secret_key,
                admission,
            },
        )))
    } else {
        // Constructed before `into_plain()`, whose flush can fail if the peer
        // vanished during startup: the guard must already own the cleanup by
        // the time that `?` can return.
        let registration = ConnectionRegistration::new(
            Arc::clone(&data_server),
            Arc::clone(&server),
            state.connection_id,
            process_id,
            secret_key,
            terminator,
        );
        let plain = stream.into_plain()?;
        Ok(InitializedClient::Plain(Box::new(InitializedPlainClient {
            _registration: registration,
            stream: plain,
            server: data_server,
            control_server: server,
            state,
            process_id,
            secret_key,
            admission,
        })))
    }
}

fn cleanup_client(
    server: &PgWireServer,
    control_server: &PgWireServer,
    connection_id: u64,
    process_id: i32,
    secret_key: i32,
) {
    server.advisory_locks.disconnect(connection_id);
    server.live_registry.remove_connection(connection_id);
    if let Ok(mut bus) = server.notifications.lock() {
        bus.disconnect(connection_id);
    }
    // Poison-tolerant: a panic elsewhere while holding this lock must not
    // stop every other connection from unregistering.
    match server.connections.lock() {
        Ok(mut connections) => {
            connections.remove(&connection_id);
        }
        Err(poisoned) => {
            poisoned.into_inner().remove(&connection_id);
        }
    }
    control_server.unregister_cancel_token(process_id, secret_key);
    log_operational_event(
        "connection.closed",
        "info",
        json!({ "connection_id": connection_id }),
    );
}

async fn reject_connection_at_capacity_async(
    mut stream: TokioTcpStream,
    max_drain_bytes: usize,
    _drain_permit: Option<tokio::sync::OwnedSemaphorePermit>,
) {
    let mut payload = Vec::new();
    payload.push(b'S');
    payload.extend_from_slice(b"FATAL\0");
    payload.push(b'C');
    payload.extend_from_slice(b"53300\0");
    payload.push(b'M');
    payload.extend_from_slice(b"too many connections\0");
    payload.push(0);
    let len = (payload.len() + 4) as i32;
    let mut frame = Vec::with_capacity(1 + 4 + payload.len());
    frame.push(b'E');
    frame.extend_from_slice(&len.to_be_bytes());
    frame.extend_from_slice(&payload);
    if stream.write_all(&frame).await.is_err() || stream.flush().await.is_err() {
        return;
    }

    // A close with unread peer bytes is an abortive close on Linux: the
    // kernel sends RST and may discard the FATAL frame which was just queued.
    // Half-close the write side first, then consume a bounded startup packet
    // while the error travels to the client. Refused peers never receive an
    // admission slot, and both drain concurrency and bytes are bounded.
    let _ = stream.shutdown().await;
    if max_drain_bytes == 0 {
        return;
    }
    let drain = async {
        let mut remaining = max_drain_bytes;
        let mut buffer = [0_u8; 8 * 1024];
        while remaining > 0 {
            let read_bound = remaining.min(buffer.len());
            match stream.read(&mut buffer[..read_bound]).await {
                Ok(0) | Err(_) => break,
                Ok(read) => remaining = remaining.saturating_sub(read),
            }
        }
    };
    let _ = time::timeout(Duration::from_millis(250), drain).await;
}

async fn handle_client_async_with_admission(
    stream: TokioTcpStream,
    peer_addr: SocketAddr,
    server: Arc<PgWireServer>,
    admission: ConnectionAdmission,
) -> Result<()> {
    let stream = stream.into_std()?;
    let server_for_startup = server.clone();
    let initialized = tokio::task::spawn_blocking(move || {
        initialize_client_with_server_admitted(stream, peer_addr, server_for_startup, admission)
    })
    .await
    .map_err(|error| PgWireError::Server(format!("pgwire startup task failed: {error}")))??;

    match initialized {
        InitializedClient::Plain(initialized) => tokio::task::spawn_blocking(move || {
            let initialized = *initialized;
            let data_server = initialized.server;
            let _control_server = initialized.control_server;
            let mut stream = ClientStream::plain(initialized.stream);
            let mut state = initialized.state;
            let result = handle_client_loop(&mut stream, &data_server, &mut state)
                .and(extended_transaction::abort(&data_server, &mut state));
            cleanup_portals(&data_server, &mut state);
            // Unregistration is the RAII guard's job (it also covers the
            // panic and early-return paths this call never did).
            drop(initialized.admission);
            result
        })
        .await
        .map_err(|error| PgWireError::Server(format!("pgwire plain task failed: {error}")))?,
        InitializedClient::Blocking(initialized) => tokio::task::spawn_blocking(move || {
            let initialized = *initialized;
            let data_server = initialized.server;
            let _control_server = initialized.control_server;
            let mut stream = initialized.stream;
            let mut state = initialized.state;
            let result = handle_client_loop(&mut stream, &data_server, &mut state)
                .and(extended_transaction::abort(&data_server, &mut state));
            cleanup_portals(&data_server, &mut state);
            // Unregistration is the RAII guard's job (it also covers the
            // panic and early-return paths this call never did).
            drop(initialized.admission);
            result
        })
        .await
        .map_err(|error| PgWireError::Server(format!("pgwire TLS task failed: {error}")))?,
        InitializedClient::Done => Ok(()),
    }
}

async fn handle_plain_client_async(
    initialized: InitializedPlainClient,
    _server: Arc<PgWireServer>,
) -> Result<()> {
    let InitializedPlainClient {
        // Held for the whole connection: unregisters on every exit path,
        // including an error return or a panic from the async loop below.
        _registration: registration,
        stream,
        server: initialized_server,
        control_server,
        state,
        process_id,
        secret_key,
        admission,
    } = initialized;
    let _registration = registration;
    let server = initialized_server;
    let connection_id = state.connection_id;
    let mut state = Some(state);
    stream.set_nonblocking(true)?;
    let mut stream = TokioTcpStream::from_std(stream)?;
    let mut last_activity = Instant::now();
    let mut result = Ok(());
    let mut read_buffer = Vec::new();

    loop {
        if server.is_shutdown_requested() {
            break;
        }
        // Push-style LISTEN/NOTIFY delivery: pending notifications are
        // written while the connection is idle (the read below polls at
        // 250ms), so a listening client wakes without issuing a query.
        if let Err(error) = flush_notifications_async(
            &mut stream,
            &server,
            connection_id,
            state.as_ref().is_some_and(|state| state.in_transaction),
        )
        .await
        {
            result = Err(error);
            break;
        }
        let frame = read_frontend_message_async(
            &mut stream,
            &mut read_buffer,
            server.config.max_request_bytes,
            Duration::from_millis(250),
        )
        .await;
        let first_message = match frame {
            Ok(AsyncFrontendMessageRead::Message(tag, payload)) => {
                last_activity = Instant::now();
                (tag, payload)
            }
            Ok(AsyncFrontendMessageRead::Eof) => break,
            Ok(AsyncFrontendMessageRead::Timeout) => {
                if last_activity.elapsed() >= server.config.idle_timeout {
                    break;
                }
                continue;
            }
            Err(error) => {
                result = Err(error);
                break;
            }
        };
        let mut messages = vec![first_message];
        match drain_available_frontend_messages(
            &mut stream,
            &mut read_buffer,
            server.config.max_request_bytes,
            32,
        ) {
            Ok(mut drained) => {
                if !drained.is_empty() {
                    last_activity = Instant::now();
                    messages.append(&mut drained);
                }
            }
            Err(error) => {
                result = Err(error);
                break;
            }
        }

        let std_stream = stream.into_std()?;
        let server_for_message = server.clone();
        let mut message_state = state
            .take()
            .ok_or_else(|| PgWireError::Server("connection state missing".to_string()))?;
        let message_result = tokio::task::spawn_blocking(move || {
            std_stream.set_nonblocking(false)?;
            let mut client_stream = ClientStream::plain(std_stream);
            let mut keep_open = true;
            for (tag, payload) in messages {
                if message_state.termination_requested() {
                    keep_open = false;
                    break;
                }
                message_state.observe_request(payload.len());
                enforce_connection_memory(&message_state, &server_for_message.config)?;
                server_for_message
                    .connections
                    .lock()
                    .unwrap()
                    .insert(message_state.connection_id, message_state.snapshot());
                if message_state.discard_until_sync && tag != b'S' {
                    message_state.finish_request();
                    continue;
                }
                keep_open = handle_frontend_message(
                    &mut client_stream,
                    &server_for_message,
                    &mut message_state,
                    tag,
                    payload,
                )?;
                message_state.finish_request();
                if !keep_open {
                    break;
                }
            }
            let std_stream = client_stream.into_plain()?;
            std_stream.set_nonblocking(true)?;
            Ok::<_, PgWireError>((std_stream, message_state, keep_open))
        })
        .await
        .map_err(|error| PgWireError::Server(format!("pgwire message task failed: {error}")))?;

        match message_result {
            Ok((std_stream, next_state, keep_open)) => {
                state = Some(next_state);
                if !keep_open {
                    break;
                }
                stream = TokioTcpStream::from_std(std_stream)?;
                // Execution and reply flushing are busy time, including COPY.
                // Give the client its full idle budget after the reply.
                last_activity = Instant::now();
            }
            Err(error) => {
                result = Err(error);
                break;
            }
        }
    }

    if let Some(state) = state.as_mut() {
        result = result.and(extended_transaction::abort(&server, state));
        cleanup_portals(&server, state);
    }
    // Unregistration happens when `_registration` drops.
    drop(admission);
    result
}

/// A queued notification can contain business data from an earlier callback.
/// Refuse it after a durability fence, even if its producer ran while healthy.
fn drain_checked_notifications(
    server: &PgWireServer,
    connection_id: u64,
    defer_public: bool,
) -> Result<Vec<(String, String, i32)>> {
    server.tx_log.check_recovery_state()?;
    let pending = match server.notifications.lock() {
        Ok(mut bus) => bus.drain(connection_id, defer_public),
        Err(_) => return Ok(Vec::new()),
    };
    server.tx_log.check_recovery_state()?;
    Ok(pending)
}

#[cfg(test)]
mod notification_fence_tests {
    use super::*;

    #[test]
    fn busy_listener_retains_public_events_while_private_events_pass() {
        let mut bus = NotificationBus::default();
        let listener = 4;
        bus.listen(listener, "zebra");
        bus.listen(listener, "alpha");
        bus.listen(listener, "zebra");
        assert_eq!(bus.listening_channels(listener), vec!["zebra", "alpha"]);

        bus.notify("zebra", "first public", 12);
        assert!(bus.notify_private_batch(listener, "zebra", vec!["private".into()]));
        bus.notify("alpha", "public broker", 0);
        assert_eq!(
            bus.drain(listener, true),
            vec![("zebra".into(), "private".into(), 0)]
        );
        bus.unlisten(listener, Some("alpha"));
        assert_eq!(
            bus.drain(listener, false),
            vec![("zebra".into(), "first public".into(), 12)]
        );
    }

    #[test]
    fn queued_notification_is_refused_after_durability_failure() {
        let dir = tempfile::tempdir().unwrap();
        let server = PgWireServer::open(dir.path(), PgWireConfig::default()).unwrap();
        {
            let mut bus = server.notifications.lock().unwrap();
            bus.listen(7, "business");
            bus.notify("business", "committed row", 1);
        }
        assert_eq!(
            drain_checked_notifications(&server, 7, false)
                .unwrap()
                .len(),
            1
        );
        server
            .notifications
            .lock()
            .unwrap()
            .notify("business", "queued row", 1);
        server
            .db
            .read()
            .durability_health_for_test()
            .record_failure("test.notification_fence", &"injected");
        assert!(matches!(
            drain_checked_notifications(&server, 7, false),
            Err(PgWireError::BicDb(
                bicdb_core::BicDbError::WriteFailed { .. }
            ))
        ));
        assert!(matches!(
            drain_checked_notifications(&server, 8, false),
            Err(PgWireError::BicDb(
                bicdb_core::BicDbError::WriteFailed { .. }
            ))
        ));
    }
}

async fn flush_notifications_async(
    stream: &mut TokioTcpStream,
    server: &PgWireServer,
    connection_id: u64,
    defer_public: bool,
) -> Result<()> {
    let pending = drain_checked_notifications(server, connection_id, defer_public)?;
    if pending.is_empty() {
        return Ok(());
    }
    let mut buffer = Vec::new();
    for (channel, payload, sender_pid) in pending {
        let mut body = Vec::with_capacity(8 + channel.len() + payload.len() + 2);
        body.extend_from_slice(&sender_pid.to_be_bytes());
        body.extend_from_slice(channel.as_bytes());
        body.push(0);
        body.extend_from_slice(payload.as_bytes());
        body.push(0);
        buffer.push(b'A');
        buffer.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
        buffer.extend_from_slice(&body);
    }
    server.tx_log.check_recovery_state()?;
    stream.write_all(&buffer).await?;
    Ok(())
}

enum AsyncFrontendMessageRead {
    Message(u8, Vec<u8>),
    Eof,
    Timeout,
}

fn parse_frontend_message_buffer(
    buffer: &mut Vec<u8>,
    max_request_bytes: usize,
) -> Result<Option<(u8, Vec<u8>)>> {
    if buffer.len() < 5 {
        return Ok(None);
    }
    let len = i32::from_be_bytes([buffer[1], buffer[2], buffer[3], buffer[4]]);
    if len < 4 {
        return Err(PgWireError::Protocol(format!(
            "invalid message length {len}"
        )));
    }
    let payload_len = (len - 4) as usize;
    if payload_len > max_request_bytes {
        return Err(PgWireError::Protocol(format!(
            "frontend message length {payload_len} exceeds max_request_bytes {max_request_bytes}"
        )));
    }
    let frame_len = 1 + len as usize;
    if buffer.len() < frame_len {
        return Ok(None);
    }
    let tag = buffer[0];
    let payload = buffer[5..frame_len].to_vec();
    buffer.drain(..frame_len);
    Ok(Some((tag, payload)))
}

async fn read_frontend_message_async(
    stream: &mut TokioTcpStream,
    buffer: &mut Vec<u8>,
    max_request_bytes: usize,
    read_timeout: Duration,
) -> Result<AsyncFrontendMessageRead> {
    if let Some((tag, payload)) = parse_frontend_message_buffer(buffer, max_request_bytes)? {
        return Ok(AsyncFrontendMessageRead::Message(tag, payload));
    }
    let mut chunk = [0_u8; 8192];
    let mut partial_since: Option<Instant> = None;
    loop {
        match time::timeout(read_timeout, stream.read(&mut chunk)).await {
            Ok(Ok(0)) if buffer.is_empty() => return Ok(AsyncFrontendMessageRead::Eof),
            Ok(Ok(0)) => {
                return Err(PgWireError::Protocol(
                    "connection closed mid-message".to_string(),
                ));
            }
            Ok(Ok(n)) => {
                buffer.extend_from_slice(&chunk[..n]);
                if let Some((tag, payload)) =
                    parse_frontend_message_buffer(buffer, max_request_bytes)?
                {
                    return Ok(AsyncFrontendMessageRead::Message(tag, payload));
                }
            }
            Ok(Err(error)) => return Err(error.into()),
            Err(_) if buffer.is_empty() => return Ok(AsyncFrontendMessageRead::Timeout),
            Err(_) => {
                // A message in flight: `read_timeout` is only the idle poll
                // interval, not a protocol deadline. A large statement from a
                // slow or CPU-starved client may legitimately pause for
                // longer than that between segments; keep waiting up to
                // PARTIAL_MESSAGE_BUDGET before calling it a dead peer.
                let since = *partial_since.get_or_insert_with(Instant::now);
                if since.elapsed() >= PARTIAL_MESSAGE_BUDGET {
                    return Err(PgWireError::Protocol(
                        "timed out reading partial frontend message".to_string(),
                    ));
                }
            }
        }
    }
}

fn drain_available_frontend_messages(
    stream: &mut TokioTcpStream,
    buffer: &mut Vec<u8>,
    max_request_bytes: usize,
    limit: usize,
) -> Result<Vec<(u8, Vec<u8>)>> {
    let mut messages = Vec::new();
    let mut chunk = [0_u8; 8192];
    loop {
        while messages.len() < limit {
            let Some(message) = parse_frontend_message_buffer(buffer, max_request_bytes)? else {
                break;
            };
            let stop_at_sync = message.0 == b'S';
            messages.push(message);
            if stop_at_sync {
                return Ok(messages);
            }
        }
        if messages.len() >= limit {
            return Ok(messages);
        }
        match stream.try_read(&mut chunk) {
            Ok(0) => return Ok(messages),
            Ok(n) => buffer.extend_from_slice(&chunk[..n]),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(messages),
            Err(error) => return Err(error.into()),
        }
    }
}

fn cancel_secret_key(connection_id: u64) -> i32 {
    let mut hash = Sha256::new();
    hash.update(connection_id.to_be_bytes());
    hash.update(unix_timestamp().to_be_bytes());
    hash.update(Uuid::new_v4().as_bytes());
    i32::from_be_bytes(hash.finalize()[0..4].try_into().unwrap())
}

fn handle_client_loop(
    stream: &mut ClientStream,
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
) -> Result<()> {
    let mut last_activity = Instant::now();
    loop {
        if server.is_shutdown_requested() || state.termination_requested() {
            let _ = stream.flush();
            cleanup_portals(server, state);
            return Ok(());
        }
        // Push-style LISTEN/NOTIFY delivery: pending notifications are
        // written while the connection is idle (the read below polls on a
        // timeout), so a listening client wakes without issuing a query.
        flush_notifications(stream, server, state)?;
        let (tag, payload) = match read_frontend_message(stream, server.config.max_request_bytes)? {
            FrontendMessageRead::Message(tag, payload) => {
                last_activity = Instant::now();
                (tag, payload)
            }
            FrontendMessageRead::Eof => {
                cleanup_portals(server, state);
                return Ok(());
            }
            FrontendMessageRead::Timeout => {
                if last_activity.elapsed() >= server.config.idle_timeout {
                    cleanup_portals(server, state);
                    return Ok(());
                }
                continue;
            }
        };
        state.observe_request(payload.len());
        enforce_connection_memory(state, &server.config)?;
        server
            .connections
            .lock()
            .unwrap()
            .insert(state.connection_id, state.snapshot());

        if state.discard_until_sync && tag != b'S' {
            continue;
        }

        let handled = handle_frontend_message(stream, server, state, tag, payload);
        state.finish_request();
        if !handled? {
            // Closing without another read: flush any buffered final reply.
            let _ = stream.flush();
            cleanup_portals(server, state);
            return Ok(());
        }
        stream.flush()?;
        last_activity = Instant::now();
    }
}

fn cleanup_portals(server: &Arc<PgWireServer>, state: &mut ConnectionState) {
    for (_, portal) in state.portals.drain() {
        if portal.stream.is_some() {
            server.unregister_cursor_memory(portal.registered_stream_memory);
        }
    }
}

fn handle_frontend_message(
    stream: &mut ClientStream,
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    tag: u8,
    payload: Vec<u8>,
) -> Result<bool> {
    let result = handle_frontend_message_inner(stream, server, state, tag, payload);
    if state.discard_until_sync || !matches!(result, Ok(true)) {
        let rollback = extended_transaction::abort(server, state);
        return match result {
            Ok(keep_open) => rollback.map(|()| keep_open),
            Err(error) => Err(error),
        };
    }
    result
}

// ReadyForQuery is the transaction-state boundary for the client. Publish
// the same state to activity readers before sending it: failures and implicit
// transaction cleanup can change it after the executor cleared the active SQL.
fn ready_for_connection(
    stream: &mut ClientStream,
    server: &PgWireServer,
    state: &ConnectionState,
) -> Result<()> {
    if let Some(entry) = server
        .connections
        .lock()
        .unwrap()
        .get_mut(&state.connection_id)
    {
        entry.operational.in_transaction = state.in_transaction;
        entry.failed_transaction = state.failed_transaction;
    }
    ready_for_query_status(stream, state.transaction_status())
}

fn handle_frontend_message_inner(
    stream: &mut ClientStream,
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    tag: u8,
    payload: Vec<u8>,
) -> Result<bool> {
    if state.termination_requested() {
        return Ok(false);
    }
    // Float results are written with the connection's extra_float_digits
    // (a SET inside this message updates it for the rest of the message).
    let _float_digits = bicdb_sql::ExtraFloatDigitsScope::enter(
        bicdb_sql::extra_float_digits_setting(state.session_state.session_gucs()),
    );
    let _text_search_references =
        bicdb_sql::TextSearchReferenceScope::enter(state.session_state.shared_session_gucs());
    let _text_search = bicdb_sql::TextSearchConfigScope::enter(
        &bicdb_sql::default_text_search_config_setting(state.session_state.session_gucs()),
    );
    if state.copy_in_discarding {
        match tag {
            // The error was already reported; drop the rest of the data.
            b'd' | b'S' | b'H' => return Ok(true),
            b'c' | b'f' => {
                state.copy_in_discarding = false;
                ready_for_connection(stream, server, state)?;
                return Ok(true);
            }
            b'X' => return Ok(false),
            _ => state.copy_in_discarding = false,
        }
    }
    if state.copy_in.is_some() {
        let extended = state.copy_in.as_ref().is_some_and(|copy| copy.extended);
        match tag {
            b'd' => {
                if let Err(error) = copy_in_data(state, &payload) {
                    abort_copy_in(server, state)?;
                    state.failed_queries += 1;
                    server.failed_queries.fetch_add(1, Ordering::SeqCst);
                    state.record_query_error(&server.config.sql_profile);
                    error_response_for_error(stream, &error)?;
                    if error.closes_connection() {
                        return Ok(false);
                    }
                    if extended {
                        state.discard_until_sync = true;
                        extended_transaction::abort(server, state)?;
                    } else {
                        // ReadyForQuery follows the client's CopyDone or CopyFail.
                        state.copy_in_discarding = true;
                    }
                }
            }
            b'c' => {
                let batch = state
                    .copy_in
                    .as_mut()
                    .and_then(|copy| copy.simple_batch.take());
                let result = finish_copy_in(server, state).and_then(|count| {
                    if let Some(seq) = bicdb_core::take_thread_commit_seq() {
                        server.sync_quorum.wait_for(seq)?;
                    }
                    Ok(count)
                });
                for notice in std::mem::take(&mut state.pending_notices) {
                    notice_response(stream, &notice)?;
                }
                let result = result.and_then(|count| {
                    command_complete(stream, &format!("COPY {count}"))?;
                    match batch {
                        Some(batch) => execute_simple_query_batch(stream, server, state, batch),
                        None => Ok(QueryFlow::Complete),
                    }
                });
                match result {
                    Ok(QueryFlow::Complete) if !extended => {
                        extended_transaction::finish(stream, server, state)?;
                        write_session_parameter_status(stream, state)?;
                        flush_notifications(stream, server, state)?;
                        ready_for_connection(stream, server, state)?;
                    }
                    Ok(_) => {}
                    Err(error) => {
                        if state.implicit_simple_transaction {
                            rollback_open_transaction(server, state, None)?;
                        }
                        if !extended {
                            extended_transaction::abort(server, state)?;
                        }
                        state.failed_queries += 1;
                        server.failed_queries.fetch_add(1, Ordering::SeqCst);
                        state.record_query_error(&server.config.sql_profile);
                        error_response_for_error(stream, &error)?;
                        if error.closes_connection() {
                            return Ok(false);
                        }
                        if extended {
                            state.discard_until_sync = true;
                            extended_transaction::abort(server, state)?;
                        } else {
                            write_session_parameter_status(stream, state)?;
                            ready_for_connection(stream, server, state)?;
                        }
                    }
                }
            }
            b'f' => {
                abort_copy_in(server, state)?;
                let message = cstring_payload(&payload).unwrap_or("COPY failed");
                state.failed_queries += 1;
                server.failed_queries.fetch_add(1, Ordering::SeqCst);
                state.record_query_error(&server.config.sql_profile);
                error_response(stream, message)?;
                if extended {
                    state.discard_until_sync = true;
                    extended_transaction::abort(server, state)?;
                } else {
                    ready_for_connection(stream, server, state)?;
                }
            }
            // Drivers may pipeline Sync after Bind/Execute. PostgreSQL ignores
            // Sync and Flush while receiving COPY data; CopyDone/CopyFail ends
            // this mode, and the subsequent Sync supplies ReadyForQuery.
            b'S' | b'H' => {}
            b'X' => {
                abort_copy_in(server, state)?;
                return Ok(false);
            }
            other => {
                abort_copy_in(server, state)?;
                state.failed_queries += 1;
                server.failed_queries.fetch_add(1, Ordering::SeqCst);
                state.record_query_error(&server.config.sql_profile);
                error_response_with_fields(
                    stream,
                    "ERROR",
                    "08P01",
                    &format!("unexpected message type 0x{other:02X} during COPY from stdin"),
                    &[],
                )?;
                // A simple-query client sends no Sync: waiting for one hung the session.
                if extended {
                    state.discard_until_sync = true;
                    extended_transaction::abort(server, state)?;
                } else {
                    ready_for_connection(stream, server, state)?;
                }
            }
        }
        return Ok(true);
    }

    match tag {
        b'F' => return function_call::handle(stream, server, state, &payload),
        b'Q' => {
            let query = cstring_payload(&payload)?;
            let lowered;
            // Host status commands are interpreted by pgwire, outside the
            // application's SQL namespace. Keep their existing exact command
            // boundary and authorization checks in every SQL profile.
            let query = if bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile)
                && !is_server_status_query(query)
            {
                let database = if state.in_transaction {
                    server.read_db_for_transaction_progress()
                } else {
                    server.read_db()
                };
                let result = database.and_then(|db| {
                    state.catalog_cache.with_schema_cache(&db, || {
                        bicdb_sql::oracle::lower_session_sql(
                            &db,
                            query,
                            &server.config.sql_profile,
                            state
                                .session_state
                                .session_gucs()
                                .get("search_path")
                                .map(String::as_str),
                            &state.user,
                        )
                        .map_err(PgWireError::from)
                    })
                });
                match result {
                    Ok(sql) => {
                        lowered = sql;
                        lowered.as_str()
                    }
                    Err(error) => {
                        state.record_query_error(&server.config.sql_profile);
                        error_response_for_error(stream, &error)?;
                        extended_transaction::abort(server, state)?;
                        ready_for_connection(stream, server, state)?;
                        return Ok(true);
                    }
                }
            } else {
                // String constants take PostgreSQL's decoding before any
                // statement splitting or classification reads the text.
                match bicdb_sql::normalize_client_string_constants_with_warnings(
                    query,
                    state.session_state.session_gucs(),
                ) {
                    Ok((text, warnings)) => {
                        // The lexer's warnings come before any result.
                        for warning in &warnings {
                            notice_response(stream, warning)?;
                        }
                        match text {
                            std::borrow::Cow::Borrowed(_) => query,
                            std::borrow::Cow::Owned(sql) => {
                                lowered = sql;
                                lowered.as_str()
                            }
                        }
                    }
                    Err(error) => {
                        state.failed_queries += 1;
                        server.failed_queries.fetch_add(1, Ordering::SeqCst);
                        state.record_query_error(&server.config.sql_profile);
                        error_response_for_error(stream, &PgWireError::from(error))?;
                        extended_transaction::abort(server, state)?;
                        ready_for_connection(stream, server, state)?;
                        return Ok(true);
                    }
                }
            };
            if sql_is_blank(query) {
                extended_transaction::finish(stream, server, state)?;
                flush_notifications(stream, server, state)?;
                write_message(stream, b'I', &[])?;
                ready_for_connection(stream, server, state)?;
                return Ok(true);
            }
            let _ = bicdb_core::take_thread_commit_seq();
            let single_first_statement = state.implicit_extended_transaction
                == Some(extended_transaction::Phase::Preparing)
                && split_sql_statements(query).len() == 1;
            let result = if single_first_statement {
                extended_transaction::start_execution(server, state, query)
            } else {
                Ok(())
            }
            .and_then(|()| execute_server_query(stream, server, state, query))
            .and_then(|flow| {
                if matches!(flow, QueryFlow::Complete) {
                    extended_transaction::finish(stream, server, state)?;
                    if !state.in_transaction
                        && !bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile)
                    {
                        cleanup_portals(server, state);
                    }
                }
                Ok(flow)
            });
            match result {
                Ok(QueryFlow::Complete) => {
                    write_session_parameter_status(stream, state)?;
                    flush_notifications(stream, server, state)?;
                    ready_for_connection(stream, server, state)?;
                }
                Ok(QueryFlow::CopyInStarted) => {}
                Err(error) => {
                    state.failed_queries += 1;
                    server.failed_queries.fetch_add(1, Ordering::SeqCst);
                    state.record_query_error(&server.config.sql_profile);
                    extended_transaction::abort(server, state)?;
                    log_failed_query(server, state, Some(query), &error);
                    error_response_for_query_error(stream, &error, Some(query))?;
                    write_session_parameter_status(stream, state)?;
                    if error.closes_connection() {
                        return Ok(false);
                    }
                    ready_for_connection(stream, server, state)?;
                }
            }
        }
        b'P' => match parse_message(&payload, server, state) {
            Ok(parsed) => {
                if let Some(entry) = parsed.catalog_entry {
                    state.prepared_catalog.insert(parsed.name.clone(), entry);
                }
                state.prepared.insert(parsed.name, parsed.statement);
                parse_complete(stream)?;
            }
            Err(error) => {
                state.failed_queries += 1;
                server.failed_queries.fetch_add(1, Ordering::SeqCst);
                state.record_query_error(&server.config.sql_profile);
                state.discard_until_sync = true;
                extended_transaction::abort(server, state)?;
                log_failed_query(server, state, parse_payload_sql(&payload), &error);
                error_response_for_query_error(stream, &error, parse_payload_sql(&payload))?;
                if error.closes_connection() {
                    return Ok(false);
                }
            }
        },
        b'B' => match bind_message_for_connection(&payload, server, state) {
            Ok((portal_name, portal, has_parameters, statement_name)) => {
                if !statement_name.is_empty() {
                    state
                        .prepared_catalog
                        .record_plan(&statement_name, !has_parameters);
                }
                if let Some(previous) = state.portals.insert(portal_name, portal) {
                    if previous.stream.is_some() {
                        server.unregister_cursor_memory(previous.registered_stream_memory);
                    }
                }
                bind_complete(stream)?;
            }
            Err(error) => {
                state.failed_queries += 1;
                server.failed_queries.fetch_add(1, Ordering::SeqCst);
                if matches!(error, PgWireError::Sql(_))
                    && !bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile)
                {
                    state.record_query_error(&server.config.sql_profile);
                }
                state.discard_until_sync = true;
                extended_transaction::abort(server, state)?;
                log_failed_query(server, state, None, &error);
                error_response_for_error(stream, &error)?;
                if error.closes_connection() {
                    return Ok(false);
                }
            }
        },
        b'D' => {
            if let Err(error) = describe_message(stream, &payload, server, state) {
                // Describe executes row-returning statements early, so its
                // errors are query failures like Execute's.
                state.failed_queries += 1;
                server.failed_queries.fetch_add(1, Ordering::SeqCst);
                state.discard_until_sync = true;
                extended_transaction::abort(server, state)?;
                let sql = describe_payload_sql(&payload, state);
                log_failed_query(server, state, sql.as_deref(), &error);
                error_response_for_error(stream, &error)?;
                if error.closes_connection() {
                    return Ok(false);
                }
            }
        }
        b'E' => {
            let source_sql = portal_source_sql_from_execute_payload(&payload, state);
            if let Some((sql, _)) = portal_sql_and_formats_from_execute_payload(&payload, state) {
                if parse_copy_statement(&sql)?.is_some() {
                    match extended_transaction::start_execution(server, state, &sql)
                        .and_then(|()| execute_server_query(stream, server, state, &sql))
                    {
                        Ok(QueryFlow::CopyInStarted) => {
                            if let Some(copy) = state.copy_in.as_mut() {
                                copy.extended = true;
                            }
                        }
                        Ok(QueryFlow::Complete) => {}
                        Err(error) => {
                            state.failed_queries += 1;
                            server.failed_queries.fetch_add(1, Ordering::SeqCst);
                            state.record_query_error(&server.config.sql_profile);
                            state.discard_until_sync = true;
                            extended_transaction::abort(server, state)?;
                            log_failed_query(server, state, source_sql.as_deref(), &error);
                            error_response_for_query_error(stream, &error, source_sql.as_deref())?;
                            if error.closes_connection() {
                                return Ok(false);
                            }
                        }
                    }
                    return Ok(true);
                }
            }
            // A SUBSCRIBE portal streams until the client cancels it; the
            // Describe that preceded it (if any) sent the row description.
            // The portal's SQL has the bound parameters substituted.
            let subscription = portal_sql_and_formats_from_execute_payload(&payload, state)
                .and_then(|(sql, formats)| {
                    live_queries::parse_subscribe(&sql)
                        .filter(|subscribe| subscribe.name.is_none())
                        .map(|subscribe| (subscribe.query.to_string(), formats))
                });
            if let Some((query, formats)) = subscription {
                let outcome = delegation::validate_delegation(server, state).and_then(|()| {
                    extended_transaction::finish_preparation(server, state)?;
                    live_queries::run_subscription(
                        stream, server, state, &query, None, false, &formats,
                    )
                });
                if let Err(error) = outcome {
                    state.failed_queries += 1;
                    server.failed_queries.fetch_add(1, Ordering::SeqCst);
                    state.record_query_error(&server.config.sql_profile);
                    state.discard_until_sync = true;
                    extended_transaction::abort(server, state)?;
                    log_failed_query(server, state, source_sql.as_deref(), &error);
                    error_response_for_error(stream, &error)?;
                    if error.closes_connection() {
                        return Ok(false);
                    }
                }
                return Ok(true);
            }
            // No reset here: the extended protocol may already have executed
            // (and committed) this statement at Bind/Describe time.
            let executed = execute_message(&payload, server, state).and_then(|executed| {
                if let Some(seq) = bicdb_core::take_thread_commit_seq() {
                    server.sync_quorum.wait_for(seq)?;
                }
                write_session_parameter_status(stream, state)?;
                // Encoding can raise a SQL error (for example a type with no
                // binary output function). Keep it inside Execute's ordinary
                // error path so the client receives ErrorResponse and can
                // recover at Sync rather than losing the connection.
                let stats = write_query_result(
                    stream,
                    server,
                    &executed.result,
                    &executed.result_formats,
                    Some(&executed.source_sql),
                    false,
                    !executed.suspended,
                    Some(&mut state.catalog_cache),
                    &bicdb_sql::TemporalOutput::from_gucs(state.session_state.session_gucs()),
                )?;
                Ok((executed.suspended, stats))
            });
            match executed {
                Ok((suspended, stats)) => {
                    server.record_streamed_rows(stats.rows, stats.bytes);
                    if suspended {
                        portal_suspended(stream)?;
                    }
                    if !state.in_transaction
                        && !bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile)
                    {
                        cleanup_portals(server, state);
                    }
                }
                Err(error) => {
                    state.failed_queries += 1;
                    server.failed_queries.fetch_add(1, Ordering::SeqCst);
                    state.record_query_error(&server.config.sql_profile);
                    state.discard_until_sync = true;
                    extended_transaction::abort(server, state)?;
                    log_failed_query(server, state, source_sql.as_deref(), &error);
                    error_response_for_error(stream, &error)?;
                    if error.closes_connection() {
                        return Ok(false);
                    }
                }
            }
        }
        b'S' => {
            if let Err(error) = extended_transaction::finish(stream, server, state) {
                log_failed_query(server, state, None, &error);
                error_response_for_error(stream, &error)?;
                if error.closes_connection() {
                    return Ok(false);
                }
            }
            if !state.in_transaction
                && !bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile)
            {
                cleanup_portals(server, state);
            }
            state.discard_until_sync = false;
            // A statement executed at Bind/Describe time but never Executed
            // still committed: hold ReadyForQuery for its synchronous standbys.
            if let Some(seq) = bicdb_core::take_thread_commit_seq() {
                if let Err(error) = server.sync_quorum.wait_for(seq) {
                    let error = PgWireError::from(error);
                    log_failed_query(server, state, None, &error);
                    error_response_for_error(stream, &error)?;
                }
            }
            write_session_parameter_status(stream, state)?;
            flush_notifications(stream, server, state)?;
            ready_for_connection(stream, server, state)?;
        }
        b'C' => match close_message_with_server(&payload, server, state) {
            Ok(()) => close_complete(stream)?,
            Err(error) => {
                state.discard_until_sync = true;
                extended_transaction::abort(server, state)?;
                error_response_for_error(stream, &error)?;
                if error.closes_connection() {
                    return Ok(false);
                }
            }
        },
        b'H' => stream.flush()?,
        b'X' => return Ok(false),
        _ => {
            state.discard_until_sync = true;
            extended_transaction::abort(server, state)?;
            error_response(
                stream,
                "BicDB pgwire does not support this frontend message yet",
            )?;
        }
    }
    Ok(true)
}

/// Source SQL of the statement or portal a Describe message names.
fn describe_payload_sql(payload: &[u8], state: &ConnectionState) -> Option<String> {
    let (kind, rest) = payload.split_first()?;
    let end = rest.iter().position(|byte| *byte == 0)?;
    let name = std::str::from_utf8(&rest[..end]).ok()?;
    match kind {
        b'S' => state
            .prepared
            .get(name)
            .map(|statement| statement.sql.clone()),
        b'P' => state
            .portals
            .get(name)
            .map(|portal| portal.source_sql.clone()),
        _ => None,
    }
}

#[derive(Clone, Debug)]
struct PreparedStatement {
    sql: String,
    param_type_oids: Vec<i32>,
    oracle_host_block: Option<Arc<bicdb_sql::oracle::host_binds::AnonymousBlock>>,
}

#[derive(Clone, Debug)]
struct Portal {
    replica_watermark: Option<Instant>,
    sql: String,
    source_sql: String,
    result_formats: Vec<i16>,
    stream: Option<SqlRowStream>,
    registered_stream_memory: usize,
    /// Result computed eagerly during Describe(Portal) for a statement whose
    /// result shape cannot be known without running it. Execute replays this
    /// result instead of running the statement twice.
    predescribed: Option<SqlResult>,
}

#[derive(Debug)]
struct SimpleQueryBatch {
    statements: VecDeque<String>,
}

#[derive(Debug)]
struct CopyInState {
    spec: CopyStatement,
    rows: Vec<Vec<Option<String>>>,
    pending: String,
    /// Bytes of a UTF-8 character split across CopyData messages: clients
    /// chunk COPY data by size (psql uses 8 KiB), not by character.
    pending_bytes: Vec<u8>,
    header_seen: bool,
    /// Text COPY FROM: a complete end-of-copy line arrived.
    text_trailer_seen: bool,
    /// Binary COPY FROM: the end-of-data marker arrived.
    binary_trailer_seen: bool,
    resolved_columns: Option<Vec<String>>,
    inserted_rows: usize,
    spill: Option<CopySpillState>,
    started_guc_transaction: bool,
    owns_serializable_transaction: bool,
    extended: bool,
    /// A simple-query message suspended while the client supplies COPY data.
    simple_batch: Option<SimpleQueryBatch>,
    /// Input line number of each row in `rows` (PostgreSQL's COPY CONTEXT).
    row_lines: Vec<u64>,
    /// Per row in `rows`: the fields that were the DEFAULT marker.
    row_marks: Vec<Vec<usize>>,
    /// Rows ON_ERROR IGNORE skipped so far.
    skipped_rows: u64,
    /// A line that could not be read (missing or extra fields, a bad
    /// quote, a DEFAULT marker without a default): reported once the rows
    /// before it are converted, as PostgreSQL reports errors in input order.
    deferred_error: Option<PgWireError>,
    /// Lines read so far, counted as PostgreSQL does (a header and newlines
    /// inside quoted CSV fields count).
    line_number: u64,
    /// CSV: how far `pending` was scanned for the end of the record, and
    /// whether that point is inside a quoted field.
    csv_scanned: usize,
    csv_in_quote: bool,
    csv_last_was_escape: bool,
    /// CSV: line ends inside the quoted fields of the record being read, and
    /// whether the input ends its lines with CRLF (unknown before the first).
    csv_embedded_lines: u64,
    csv_eol_crlf: Option<bool>,
    /// The columns a row fills, for "missing data for column".
    target_columns: Vec<String>,
    /// The relation name CONTEXT lines show (without its schema).
    display_relation: String,
}

impl CopyInState {
    fn memory_estimate(&self) -> usize {
        let spec = self
            .spec
            .relation
            .as_ref()
            .map(String::len)
            .unwrap_or_default()
            + self
                .spec
                .relation_sql
                .as_ref()
                .map(String::len)
                .unwrap_or_default()
            + self.spec.columns.iter().map(String::len).sum::<usize>()
            + self
                .spec
                .query
                .as_ref()
                .map(String::len)
                .unwrap_or_default();
        let resolved_columns = self
            .resolved_columns
            .as_ref()
            .map(|columns| columns.iter().map(String::len).sum::<usize>())
            .unwrap_or_default();
        let rows = copy_rows_memory_estimate(&self.rows);
        let spill = self
            .spill
            .as_ref()
            .map(CopySpillState::memory_estimate)
            .unwrap_or_default();
        let batch = self.simple_batch.as_ref().map_or(0, |batch| {
            batch.statements.capacity() * std::mem::size_of::<String>()
                + batch.statements.iter().map(String::capacity).sum::<usize>()
        });
        spec + resolved_columns + self.pending.len() + rows + spill + batch
    }
}

fn copy_rows_memory_estimate(rows: &[Vec<Option<String>>]) -> usize {
    rows.iter()
        .flat_map(|row| row.iter())
        .map(|cell| cell.as_ref().map(String::len).unwrap_or_default())
        .sum::<usize>()
}

#[derive(Debug)]
struct CopySpillState {
    path: PathBuf,
    writer: BufWriter<File>,
    rows: usize,
}

impl CopySpillState {
    fn new() -> Result<Self> {
        let path = std::env::temp_dir().join(format!(
            "bicdb-copy-{}-{}.jsonl",
            std::process::id(),
            Uuid::new_v4()
        ));
        let file = File::create(&path)?;
        Ok(Self {
            path,
            writer: BufWriter::new(file),
            rows: 0,
        })
    }

    fn memory_estimate(&self) -> usize {
        self.path.to_string_lossy().len()
            + self.writer.buffer().len()
            + self.rows.saturating_mul(std::mem::size_of::<usize>())
    }
}

impl Drop for CopySpillState {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

#[derive(Clone, Debug)]
struct CopyStatement {
    relation: Option<String>,
    // Preserve identifier quoting when constructing metadata/export SQL.
    relation_sql: Option<String>,
    columns: Vec<String>,
    /// `FromStdin` / `ToStdout` name the direction; `endpoint` says where the
    /// data comes from or goes to (the client, a server file, a program).
    direction: CopyDirection,
    endpoint: CopyEndpoint,
    format: CopyFormat,
    query: Option<String>,
    header: bool,
    /// `HEADER MATCH`: the header line must name the target columns.
    header_match: bool,
    /// The target column names a `HEADER MATCH` line is checked against.
    header_expected: Vec<String>,
    /// `FORMAT binary` (or the `BINARY` keyword): PostgreSQL's binary COPY.
    binary: bool,
    /// COPY FROM binary: the type of each target column, to decode fields.
    binary_column_oids: Vec<i32>,
    /// `COPY ... FROM ... WHERE <condition>`.
    where_clause: Option<String>,
    /// DELIMITER, NULL, QUOTE, ESCAPE, FORCE_*, ENCODING, ... as processed.
    options: CopyOptions,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CopyDirection {
    FromStdin,
    ToStdout,
}

/// Where COPY data comes from or goes to.
#[derive(Clone, Debug, PartialEq, Eq)]
enum CopyEndpoint {
    /// `STDIN` / `STDOUT`: the client, through the COPY sub-protocol.
    Client,
    /// A server-side file (`COPY ... FROM/TO 'path'`), see `server_copy`.
    File(String),
    /// A server-side shell command (`COPY ... FROM/TO PROGRAM 'cmd'`).
    Program(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CopyFormat {
    Text,
    Csv,
}

#[derive(Debug, Default)]
struct ConnectionState {
    replica_tx_watermark: Option<Instant>,
    delegation_challenge: Option<String>,
    delegated_identity: Option<delegation::DelegatedIdentity>,
    /// A pooled connection may retain a delegate's session-level settings
    /// after the transaction restores the gateway identity.
    activity_delegation_protected: bool,
    connection_id: u64,
    user: String,
    database: Option<String>,
    security_context: Option<SecurityContext>,
    peer_addr: Option<String>,
    connected_at: i64,
    last_query_at: Option<i64>,
    active_query: Option<String>,
    queries_executed: u64,
    failed_queries: u64,
    in_transaction: bool,
    /// The current transaction was opened by a multi-statement Simple Query
    /// and has not been promoted to an explicit block by BEGIN.
    implicit_simple_transaction: bool,
    implicit_extended_transaction: Option<extended_transaction::Phase>,
    failed_transaction: bool,
    oracle_error_recovered: bool,
    discard_until_sync: bool,
    tx_statements: Vec<TxBufferedOperation>,
    tx: Option<Transaction>,
    tx_ddl_undo: SqlSessionDdlUndoLog,
    tx_collection_generations: HashMap<String, u64>,
    tx_write_tables: FxHashSet<String>,
    /// REPEATABLE READ / SERIALIZABLE: one snapshot for the whole transaction.
    /// Otherwise (READ COMMITTED, the default) every statement sees the
    /// commits made before it starts, as in PostgreSQL.
    tx_fixed_snapshot: bool,
    /// Trigger `pg_notify` notifications of the open transaction, delivered
    /// to listeners when it commits.
    tx_notifications: Vec<(String, String)>,
    /// LISTEN/UNLISTEN actions, applied in statement order at commit.
    tx_subscription_changes: Vec<SubscriptionChange>,
    tx_shared_role_ddl: Vec<SharedCatalogStatement>,
    committed_shared_role_ddl: Vec<SharedCatalogStatement>,
    savepoints: Vec<SavepointMark>,
    active_request_bytes: usize,
    prepared: FxHashMap<String, PreparedStatement>,
    prepared_catalog: PreparedStatementCatalog,
    portals: FxHashMap<String, Portal>,
    session_state: SqlSessionGucState,
    reported_interval_style: String,
    reported_application_name: String,
    reported_search_path: String,
    reported_date_style: String,
    reported_time_zone: String,
    reported_standard_conforming_strings: String,
    catalog_cache: SqlSessionCatalogCache,
    copy_in: Option<CopyInState>,
    /// Notices of work done outside a statement's own result (COPY rows,
    /// deferred triggers at COMMIT), sent before that work completes.
    pending_notices: Vec<bicdb_sql::SqlNotice>,
    /// A COPY FROM STDIN failed: PostgreSQL discards the client's remaining
    /// CopyData until CopyDone or CopyFail instead of treating it as new
    /// protocol messages.
    copy_in_discarding: bool,
    cancel_token: Arc<AtomicBool>,
    backend_termination: Option<Arc<BackendTermination>>,
    // Highest commit_seq this connection has committed. Used as the snapshot
    // floor for subsequent transactions so the connection reads — and does not
    // spuriously self-conflict against — its own writes while the contiguous
    // visibility watermark lags concurrent commits.
    last_commit_seq: u64,
}

#[derive(Debug)]
enum SubscriptionChange {
    Listen(String),
    Unlisten(Option<String>),
}

#[derive(Clone, Debug)]
struct SavepointMark {
    name: String,
    statement_len: usize,
    transaction: bicdb_core::TransactionRollbackMark,
    ddl_undo_len: usize,
    /// `SqlSessionDdlUndoLog::fresh_relation_count` at the savepoint.
    fresh_relations_len: usize,
    shared_role_ddl_len: usize,
    notifications_len: usize,
    subscription_changes_len: usize,
    large_objects: bicdb_sql::SqlLargeObjectSavepoint,
    session_state: SqlSessionGucState,
}

impl SavepointMark {
    fn memory_estimate(&self, counted: &mut FxHashSet<usize>) -> usize {
        self.name
            .capacity()
            .saturating_add(self.session_state.memory_estimate_beyond(counted))
    }
}

#[derive(Clone, Debug)]
enum TxBufferedOperation {
    Sql(String),
    CopyRows {
        relation: String,
        columns: Vec<String>,
        rows: Vec<Vec<Option<String>>>,
    },
}

impl TxBufferedOperation {
    fn memory_estimate(&self) -> usize {
        match self {
            TxBufferedOperation::Sql(statement) => statement.len(),
            TxBufferedOperation::CopyRows {
                relation,
                columns,
                rows,
            } => {
                relation.len()
                    + columns.iter().map(String::len).sum::<usize>()
                    + copy_rows_memory_estimate(rows)
            }
        }
    }

    fn write_table(&self) -> Option<String> {
        match self {
            TxBufferedOperation::Sql(statement) => {
                write_table_for_buffered_sql(&normalize_executable_sql(statement))
            }
            TxBufferedOperation::CopyRows { relation, .. } => Some(relation.clone()),
        }
    }
}

impl ConnectionState {
    fn new(connection_id: u64, user: String, peer_addr: Option<String>) -> Self {
        Self::new_with_security_context(connection_id, user, peer_addr, None)
    }

    fn new_with_security_context(
        connection_id: u64,
        user: String,
        peer_addr: Option<String>,
        security_context: Option<SecurityContext>,
    ) -> Self {
        // Seed the PostgreSQL identity GUCs from the authenticated startup
        // user so RLS, current_user, and SET SESSION AUTHORIZATION permission
        // checks see the connection's real identity.
        let mut session_gucs = HashMap::new();
        let normalized_user = user.trim().trim_matches('"').to_ascii_lowercase();
        if !normalized_user.is_empty() {
            session_gucs.insert("session_authorization".to_string(), normalized_user.clone());
            session_gucs.insert(
                "bicdb.initial_session_authorization".to_string(),
                normalized_user,
            );
        }
        Self {
            replica_tx_watermark: None,
            delegation_challenge: None,
            delegated_identity: None,
            activity_delegation_protected: false,
            connection_id,
            user,
            database: None,
            security_context,
            peer_addr,
            connected_at: unix_timestamp(),
            last_query_at: None,
            active_query: None,
            queries_executed: 0,
            failed_queries: 0,
            in_transaction: false,
            implicit_simple_transaction: false,
            implicit_extended_transaction: None,
            failed_transaction: false,
            oracle_error_recovered: false,
            discard_until_sync: false,
            tx_statements: Vec::new(),
            tx: None,
            tx_ddl_undo: SqlSessionDdlUndoLog::default(),
            tx_collection_generations: HashMap::new(),
            tx_write_tables: FxHashSet::default(),
            tx_fixed_snapshot: false,
            tx_notifications: Vec::new(),
            tx_subscription_changes: Vec::new(),
            tx_shared_role_ddl: Vec::new(),
            committed_shared_role_ddl: Vec::new(),
            savepoints: Vec::new(),
            active_request_bytes: 0,
            prepared: FxHashMap::default(),
            prepared_catalog: PreparedStatementCatalog::default(),
            portals: FxHashMap::default(),
            session_state: SqlSessionGucState::from_session_gucs(session_gucs),
            reported_interval_style: "postgres".into(),
            reported_application_name: String::new(),
            reported_search_path: bicdb_sql::search_path::DEFAULT_SEARCH_PATH.into(),
            reported_date_style: "ISO, MDY".into(),
            reported_time_zone: "UTC".into(),
            reported_standard_conforming_strings: "on".into(),
            catalog_cache: SqlSessionCatalogCache::default(),
            copy_in: None,
            pending_notices: Vec::new(),
            copy_in_discarding: false,
            cancel_token: Arc::new(AtomicBool::new(false)),
            backend_termination: None,
            last_commit_seq: 0,
        }
    }

    fn snapshot(&self) -> RegisteredConnectionSnapshot {
        RegisteredConnectionSnapshot {
            operational: ServerConnectionSnapshot {
                connection_id: self.connection_id,
                user: self.user.clone(),
                peer_addr: self.peer_addr.clone(),
                connected_at: self.connected_at,
                last_query_at: self.last_query_at,
                active_query: self.active_query.clone(),
                queries_executed: self.queries_executed,
                failed_queries: self.failed_queries,
                in_transaction: self.in_transaction,
            },
            database: self.database.clone(),
            failed_transaction: self.failed_transaction,
            delegation_protected: self.activity_delegation_protected,
            termination: self.backend_termination.clone(),
            application_name: truncate_activity_text(
                self.session_state
                    .session_gucs()
                    .get("application_name")
                    .map_or("", String::as_str),
                63,
            )
            .to_owned(),
        }
    }

    fn transaction_status(&self) -> u8 {
        if self.failed_transaction {
            b'E'
        } else if self.in_transaction {
            b'T'
        } else {
            b'I'
        }
    }

    fn record_query_error(&mut self, profile: &str) {
        if profile == bicdb_sql::oracle::ORACLE_PREVIEW_PROFILE && self.oracle_error_recovered {
            return;
        }
        if self.in_transaction {
            // Abort the current subtransaction's handles immediately. Older
            // descriptors survive ROLLBACK TO with their advanced positions.
            if let Some(mark) = self.savepoints.last() {
                if self
                    .catalog_cache
                    .rollback_large_objects_to(mark.large_objects)
                    .is_err()
                {
                    self.catalog_cache.close_transaction_large_objects();
                }
            } else {
                self.catalog_cache.close_transaction_large_objects();
            }
            self.failed_transaction = true;
        }
    }

    fn observe_request(&mut self, bytes: usize) {
        self.oracle_error_recovered = false;
        self.active_request_bytes = bytes;
    }

    fn finish_request(&mut self) {
        self.active_request_bytes = 0;
    }

    fn memory_estimate(&self) -> usize {
        let prepared = self
            .prepared
            .values()
            .map(|statement| {
                statement.sql.len()
                    + statement.param_type_oids.len() * 4
                    + statement
                        .oracle_host_block
                        .as_ref()
                        .map_or(0, |block| block.memory_estimate())
            })
            .sum::<usize>();
        let portals = self
            .portals
            .values()
            .map(|portal| {
                portal.sql.len()
                    + portal.source_sql.len()
                    + portal.result_formats.len() * 2
                    + portal.registered_stream_memory
            })
            .sum::<usize>();
        let buffered = self
            .tx_statements
            .iter()
            .map(TxBufferedOperation::memory_estimate)
            .sum::<usize>();
        let shared_role_ddl = self
            .tx_shared_role_ddl
            .iter()
            .chain(&self.committed_shared_role_ddl)
            .map(SharedCatalogStatement::memory_estimate)
            .sum::<usize>();
        let notifications = notification_memory_estimate(&self.tx_notifications);
        let subscription_changes = self
            .tx_subscription_changes
            .iter()
            .map(|change| match change {
                SubscriptionChange::Listen(channel)
                | SubscriptionChange::Unlisten(Some(channel)) => channel.len(),
                SubscriptionChange::Unlisten(None) => 0,
            })
            .sum::<usize>()
            .saturating_add(
                self.tx_subscription_changes
                    .len()
                    .saturating_mul(std::mem::size_of::<SubscriptionChange>()),
            );
        let session_state = self.session_state.memory_estimate();
        // Savepoints share the connection's setting maps until one changes.
        let mut counted = FxHashSet::default();
        self.session_state.note_shared_maps(&mut counted);
        let savepoints = self.savepoints.iter().fold(0_usize, |estimate, mark| {
            estimate.saturating_add(mark.memory_estimate(&mut counted))
        });
        let copy_in = self
            .copy_in
            .as_ref()
            .map(CopyInState::memory_estimate)
            .unwrap_or_default();
        prepared
            .saturating_add(self.prepared_catalog.memory_estimate())
            .saturating_add(portals)
            .saturating_add(buffered)
            .saturating_add(shared_role_ddl)
            .saturating_add(notifications)
            .saturating_add(subscription_changes)
            .saturating_add(savepoints)
            .saturating_add(session_state)
            .saturating_add(copy_in)
            .saturating_add(self.active_request_bytes)
            .saturating_add(self.catalog_cache.large_object_retained_bytes())
    }

    fn termination_requested(&self) -> bool {
        self.backend_termination
            .as_ref()
            .is_some_and(|backend| backend.requested.load(Ordering::Acquire))
    }

    fn take_cancel_request(&self) -> bool {
        self.cancel_token.swap(false, Ordering::SeqCst)
    }
}

fn notification_memory_estimate(notifications: &[(String, String)]) -> usize {
    notifications.iter().fold(0, |memory, (channel, payload)| {
        memory
            .saturating_add(std::mem::size_of::<(String, String)>())
            .saturating_add(channel.len())
            .saturating_add(payload.len())
    })
}

struct ParsedStatementMessage {
    name: String,
    statement: PreparedStatement,
    catalog_entry: Option<PreparedStatementCatalogEntry>,
}

enum QueryFlow {
    Complete,
    CopyInStarted,
}

fn execute_server_query(
    stream: &mut ClientStream,
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    sql: &str,
) -> Result<QueryFlow> {
    if sql.contains(';') {
        let statements = split_sql_statements(sql);
        if statements.len() > 1 {
            let oracle = bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile);
            let standby = server.config.standby_read_only
                && server.read_db_for_transaction_progress()?.ha_role() == HaRole::Standby;
            if !oracle && !standby {
                return execute_simple_query_batch(
                    stream,
                    server,
                    state,
                    SimpleQueryBatch {
                        statements: statements.into(),
                    },
                );
            }
            let mut boundaries = state.in_transaction;
            let mut copy = false;
            for statement in &statements {
                let normalized = normalize_executable_sql(statement);
                boundaries |= is_transaction_control_candidate(&normalized)
                    && parse_transaction_control_for_profile(
                        statement,
                        &server.config.sql_profile,
                    )?
                    .is_some()
                    || delegation::transaction_end(statement, &normalized)?.is_some();
                copy |= normalized.starts_with("copy ");
            }
            if boundaries || copy {
                for statement in &statements[..statements.len() - 1] {
                    if matches!(
                        parse_copy_statement(statement)?,
                        Some(CopyStatement {
                            direction: CopyDirection::FromStdin,
                            endpoint: CopyEndpoint::Client,
                            ..
                        })
                    ) {
                        return Err(PgWireError::Protocol(
                            "COPY FROM STDIN must be the last statement in a query message".into(),
                        ));
                    }
                }
                let mut flow = QueryFlow::Complete;
                for statement in statements {
                    flow = execute_server_query(stream, server, state, &statement)?;
                }
                return Ok(flow);
            }
        }
    }
    if let Some(name) = live_queries::parse_unsubscribe(sql) {
        let result = live_queries::unsubscribe(server, state, name.as_deref())?;
        write_query_result(
            stream,
            server,
            &result,
            &[],
            None,
            true,
            true,
            Some(&mut state.catalog_cache),
            &bicdb_sql::TemporalOutput::from_gucs(state.session_state.session_gucs()),
        )?;
        return Ok(QueryFlow::Complete);
    }
    if let Some(subscribe) = live_queries::parse_subscribe(sql) {
        delegation::validate_delegation(server, state)?;
        match subscribe.name {
            Some(name) => {
                let result =
                    live_queries::register_subscription(server, state, &name, subscribe.query)?;
                write_query_result(
                    stream,
                    server,
                    &result,
                    &[],
                    None,
                    true,
                    true,
                    Some(&mut state.catalog_cache),
                    &bicdb_sql::TemporalOutput::from_gucs(state.session_state.session_gucs()),
                )?;
            }
            None => live_queries::run_subscription(
                stream,
                server,
                state,
                subscribe.query,
                None,
                true,
                &[],
            )?,
        }
        return Ok(QueryFlow::Complete);
    }
    if let Some(mut copy) = parse_copy_statement(sql)? {
        delegation::validate_delegation(server, state)?;
        acquire_postgres_statement_snapshot(server, state, None, || true)?;
        if copy.endpoint != CopyEndpoint::Client {
            return server_copy::execute_server_side_copy(stream, server, state, copy);
        }
        if let (CopyDirection::ToStdout, Some(query)) = (
            copy.direction,
            copy.query
                .as_deref()
                .and_then(live_queries::subscribed_query),
        ) {
            if state.failed_transaction {
                return Err(PgWireError::InFailedTransaction);
            }
            live_queries::run_subscription(
                stream,
                server,
                state,
                query,
                Some(copy.format),
                true,
                &[],
            )?;
            return Ok(QueryFlow::Complete);
        }
        match copy.direction {
            CopyDirection::FromStdin => {
                if state.failed_transaction {
                    return Err(PgWireError::InFailedTransaction);
                }
                let column_count = begin_copy_in(server, state, copy)?;
                let copy = &state
                    .copy_in
                    .as_ref()
                    .ok_or_else(|| {
                        PgWireError::Server("COPY FROM STDIN state is missing".to_string())
                    })?
                    .spec;
                copy_in_response(stream, copy, column_count)?;
                state.last_query_at = Some(unix_timestamp());
                Ok(QueryFlow::CopyInStarted)
            }
            CopyDirection::ToStdout => {
                if state.failed_transaction {
                    return Err(PgWireError::InFailedTransaction);
                }
                let result = execute_copy_query(server, state, &mut copy)?;
                copy_out_response_with_format(stream, &result, copy.binary)?;
                let bytes_streamed = render_copy_out(server, state, &copy, &result, |payload| {
                    copy_data(stream, payload)
                })?;
                server.record_streamed_rows(result.rows.len() as u64, bytes_streamed);
                write_message(stream, b'c', &[])?;
                command_complete(stream, &format!("COPY {}", result.rows.len()))?;
                Ok(QueryFlow::Complete)
            }
        }
    } else {
        // Normalized once per query; every classification below reads it.
        let normalized = normalize_executable_sql(sql);
        if let Some(result) = execute_sql_prepared_statement_query(server, state, sql, &normalized)?
        {
            write_session_parameter_status(stream, state)?;
            write_query_result(
                stream,
                server,
                &result.result,
                &[],
                result.source_sql.as_deref(),
                true,
                true,
                Some(&mut state.catalog_cache),
                &bicdb_sql::TemporalOutput::from_gucs(state.session_state.session_gucs()),
            )?;
        } else {
            let result =
                execute_server_sql_normalized(server, state, sql, &normalized, true, true)?;
            write_session_parameter_status(stream, state)?;
            let source_sql = normalized.starts_with("select ").then_some(sql);
            write_query_result(
                stream,
                server,
                &result,
                &[],
                source_sql,
                true,
                true,
                Some(&mut state.catalog_cache),
                &bicdb_sql::TemporalOutput::from_gucs(state.session_state.session_gucs()),
            )?;
        }
        Ok(QueryFlow::Complete)
    }
}

fn execute_simple_query_batch(
    stream: &mut ClientStream,
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    mut batch: SimpleQueryBatch,
) -> Result<QueryFlow> {
    let result = (|| {
        while let Some(statement) = batch.statements.pop_front() {
            if !state.in_transaction {
                let normalized = normalize_executable_sql(&statement);
                let opens_block = is_transaction_control_candidate(&normalized)
                    && parse_transaction_control_for_profile(
                        &statement,
                        &server.config.sql_profile,
                    )? == Some(TransactionControl::Begin);
                if !opens_block {
                    begin_buffered_transaction(server, state)?;
                    state.implicit_simple_transaction = true;
                }
            }
            if matches!(
                execute_server_query(stream, server, state, &statement)?,
                QueryFlow::CopyInStarted
            ) {
                let copy = state.copy_in.as_mut().ok_or_else(|| {
                    PgWireError::Server("COPY FROM STDIN state is missing".to_string())
                })?;
                copy.simple_batch = Some(batch);
                return Ok(QueryFlow::CopyInStarted);
            }
        }
        if state.implicit_simple_transaction {
            // The implicit COMMIT can issue notices but has no result frame.
            state.implicit_simple_transaction = false;
            let result = execute_server_sql_with_options_normalized(
                server, state, "COMMIT", "commit", false,
            );
            if result.is_err() && state.in_transaction {
                state.implicit_simple_transaction = true;
            }
            let result = result?;
            for notice in &result.notices {
                notice_response(stream, notice)?;
            }
        }
        Ok(QueryFlow::Complete)
    })();
    if result.is_err() && state.implicit_simple_transaction {
        rollback_open_transaction(server, state, None)?;
    }
    result
}

/// The columns a COPY of a table reads or writes and the table's generated
/// columns (see `SqlSession::copy_target_columns`), resolved as the session
/// would (search_path, role). `None` for a query or a relation without a
/// table schema.
pub(crate) fn copy_target_columns(
    server: &Arc<PgWireServer>,
    state: &ConnectionState,
    copy: &CopyStatement,
    columns: &[String],
) -> Result<Option<(Vec<String>, Vec<String>)>> {
    let Some(relation) = copy.relation.as_deref() else {
        return Ok(None);
    };
    let db = server.read_db_for_transaction_progress()?;
    let tx = db.begin_transaction()?;
    // The connection's runtime too: it names the session's temporary schema.
    let mut session =
        with_connection_guc_state(sql_session_shared_for_server(server, &db), server, state)
            .with_pending_transaction(tx)
            .with_deferred_commit();
    let result = session.copy_target_columns(relation, columns);
    if let Some(tx) = session.take_pending_transaction() {
        tx.rollback()?;
    }
    Ok(result?)
}

/// See `SqlSession::copy_relation_info`.
fn copy_relation_info(
    server: &Arc<PgWireServer>,
    state: &ConnectionState,
    copy: &CopyStatement,
    targets: &[String],
    check_defaults: bool,
) -> Result<Option<bicdb_sql::CopyRelationInfo>> {
    let Some(relation) = copy.relation.as_deref() else {
        return Ok(None);
    };
    let db = server.read_db_for_transaction_progress()?;
    let tx = db.begin_transaction()?;
    let mut session =
        with_connection_guc_state(sql_session_shared_for_server(server, &db), server, state)
            .with_pending_transaction(tx)
            .with_deferred_commit();
    let result = (|| {
        if check_defaults {
            session.validate_copy_from_defaults(
                relation,
                targets,
                copy.options.default_marker.is_some(),
            )?;
        }
        session.copy_relation_info(relation, targets)
    })();
    if let Some(tx) = session.take_pending_transaction() {
        tx.rollback()?;
    }
    Ok(result?)
}

/// COPY FREEZE under PostgreSQL's conditions: not on a partitioned table,
/// and only on a table the current subtransaction created or truncated (its
/// rows cannot then be seen by anyone else before commit). BicDB has no
/// separate frozen visibility, so when the conditions hold FREEZE changes
/// nothing; when they do not, it fails as in PostgreSQL.
fn check_copy_freeze(
    state: &ConnectionState,
    explicit_transaction: bool,
    info: Option<&bicdb_sql::CopyRelationInfo>,
) -> Result<()> {
    let Some(info) = info else {
        return Err(PgWireError::Sql(SqlError::coded_public(
            "0A000",
            "COPY FREEZE is not supported for this relation",
            None,
            None,
        )));
    };
    if info.partitioned {
        return Err(PgWireError::Sql(SqlError::coded_public(
            "0A000",
            "cannot perform COPY FREEZE on a partitioned table",
            None,
            None,
        )));
    }
    let since = state
        .savepoints
        .last()
        .map_or(0, |savepoint| savepoint.fresh_relations_len);
    if !explicit_transaction
        || !state
            .tx_ddl_undo
            .relation_fresh_since(&info.physical_name, since)
    {
        return Err(PgWireError::Sql(SqlError::coded_public(
            "55000",
            "cannot perform COPY FREEZE because the table was not created or truncated in the current subtransaction",
            None,
            None,
        )));
    }
    Ok(())
}

/// `COPY ... FROM ... WHERE`: PostgreSQL's checks of the condition before
/// COPY starts. It may not read a generated column (a whole-row reference
/// reads them all), nor use a subquery, an aggregate, a window function or a
/// set-returning function. The condition itself is evaluated per row when the
/// rows are inserted.
fn check_copy_where(
    copy: &CopyStatement,
    condition: &str,
    generated: &[String],
    table_columns: &[String],
) -> Result<()> {
    let relation = copy
        .relation
        .as_deref()
        .unwrap_or_default()
        .rsplit('.')
        .next()
        .unwrap_or_default()
        .to_string();
    let mut referenced = BTreeSet::new();
    if let Ok(tokens) =
        sqlparser::tokenizer::Tokenizer::new(&PostgreSqlDialect {}, condition).tokenize()
    {
        for token in tokens {
            if let sqlparser::tokenizer::Token::Word(word) = token {
                referenced.insert(if word.quote_style.is_some() {
                    word.value
                } else {
                    word.value.to_ascii_lowercase()
                });
            }
        }
    }
    let whole_row = referenced.contains(&relation);
    if let Some(column) = generated
        .iter()
        .find(|column| whole_row || referenced.contains(column.as_str()))
    {
        return Err(PgWireError::Sql(SqlError::coded_public(
            "42P10",
            "generated columns are not supported in COPY FROM WHERE conditions",
            Some(format!("Column \"{column}\" is a generated column.")),
            None,
        )));
    }
    let expr = sqlparser::parser::Parser::new(&PostgreSqlDialect {})
        .try_with_sql(condition)
        .and_then(|mut parser| parser.parse_expr())
        .map_err(|error| PgWireError::Sql(SqlError::InvalidSql(error.to_string())))?;
    const AGGREGATES: &[&str] = &[
        "avg",
        "bit_and",
        "bit_or",
        "bit_xor",
        "bool_and",
        "bool_or",
        "count",
        "every",
        "max",
        "min",
        "sum",
        "array_agg",
        "string_agg",
        "json_agg",
        "jsonb_agg",
        "json_object_agg",
        "jsonb_object_agg",
        "stddev",
        "variance",
    ];
    const SET_RETURNING: &[&str] = &[
        "generate_series",
        "unnest",
        "regexp_matches",
        "regexp_split_to_table",
        "json_array_elements",
        "jsonb_array_elements",
        "json_each",
        "jsonb_each",
    ];
    // A column the table does not have fails before COPY starts, as the
    // parse analysis of PostgreSQL's DoCopy does.
    let mut unknown: Option<String> = None;
    let _ = sqlparser::ast::visit_expressions(&expr, |node| {
        let name = match node {
            sqlparser::ast::Expr::Identifier(ident) => Some(ident),
            sqlparser::ast::Expr::CompoundIdentifier(parts) if parts.len() == 2 => Some(&parts[1]),
            _ => None,
        };
        if let Some(ident) = name {
            let column = if ident.quote_style.is_some() {
                ident.value.clone()
            } else {
                ident.value.to_ascii_lowercase()
            };
            if column != relation
                && !table_columns.iter().any(|known| *known == column)
                && !matches!(column.as_str(), "true" | "false" | "null")
            {
                unknown = Some(column);
                return std::ops::ControlFlow::Break(());
            }
        }
        std::ops::ControlFlow::Continue(())
    });
    if let Some(column) = unknown {
        return Err(PgWireError::Sql(SqlError::coded_public(
            "42703",
            format!("column \"{column}\" does not exist"),
            None,
            None,
        )));
    }
    let mut refusal: Option<(&'static str, &'static str)> = None;
    let _ = sqlparser::ast::visit_expressions(&expr, |node| {
        let found = match node {
            sqlparser::ast::Expr::Subquery(_)
            | sqlparser::ast::Expr::Exists { .. }
            | sqlparser::ast::Expr::InSubquery { .. } => {
                Some(("0A000", "cannot use subquery in COPY FROM WHERE condition"))
            }
            sqlparser::ast::Expr::Function(function) => {
                let name = function.name.to_string().to_ascii_lowercase();
                let name = name.rsplit('.').next().unwrap_or(&name).to_string();
                if function.over.is_some() {
                    Some((
                        "42P20",
                        "window functions are not allowed in COPY FROM WHERE conditions",
                    ))
                } else if AGGREGATES.contains(&name.as_str()) {
                    Some((
                        "42803",
                        "aggregate functions are not allowed in COPY FROM WHERE conditions",
                    ))
                } else if SET_RETURNING.contains(&name.as_str()) {
                    Some((
                        "0A000",
                        "set-returning functions are not allowed in COPY FROM WHERE conditions",
                    ))
                } else {
                    None
                }
            }
            _ => None,
        };
        match found {
            Some(found) => {
                refusal = Some(found);
                std::ops::ControlFlow::Break(())
            }
            None => std::ops::ControlFlow::Continue(()),
        }
    });
    match refusal {
        Some((sqlstate, message)) => Err(PgWireError::Sql(SqlError::coded_public(
            sqlstate, message, None, None,
        ))),
        None => Ok(()),
    }
}

/// Enter COPY FROM mode for `copy`: resolve its target (as the session would)
/// and install `state.copy_in`, opening the transaction COPY runs in. Returns
/// the number of target columns. Shared by COPY FROM STDIN and the
/// server-side sources (a file, a program), which feed `copy_in_data`.
fn begin_copy_in(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    mut copy: CopyStatement,
) -> Result<usize> {
    // COPY FREEZE asks about the client's transaction block, not the one
    // COPY may open for itself below.
    let explicit_transaction = state.in_transaction;
    let owns_serializable_transaction = !state.in_transaction
        && !bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile)
        && state
            .session_state
            .default_transaction_isolation(&server.config.sql_profile)?
            == "serializable";
    if owns_serializable_transaction {
        begin_buffered_transaction(server, state)?;
        if let Err(error) = acquire_postgres_statement_snapshot(server, state, None, || true) {
            rollback_open_transaction(server, state, None)?;
            return Err(error);
        }
    }
    let started_guc_transaction = !state.session_state.transaction_active();
    if started_guc_transaction {
        state.session_state.begin_transaction();
    }
    // Resolve the target before entering COPY mode, as PostgreSQL does and as the
    // session would (search_path, role): a missing relation is reported instead of
    // CopyInResponse. Resolving it after the session had entered COPY mode left the
    // server waiting for CopyData while the client had already seen the error and
    // went on sending queries, so the session hung.
    let prepared = (|| -> Result<Vec<String>> {
        let relation = copy.relation_sql.clone().unwrap_or_default();
        // Bind the relation through the session's search_path and its
        // temporary schema first, as a statement of the session would: the
        // description alone does not see the session's temporary tables.
        let describe = |state: &mut ConnectionState, sql: String| {
            let temp = bicdb_sql::temp_schema_for_backend(
                i32::try_from(state.connection_id).unwrap_or(i32::MAX),
            );
            let bound = {
                let db = server.read_db_for_transaction_progress()?;
                bicdb_sql::search_path::bind_session_sql_with_temp(
                    &db,
                    &sql,
                    state.session_state.session_gucs(),
                    Some(&temp),
                )?
            };
            let sql = bound.unwrap_or(sql);
            execute_server_sql_for_describe_with_session(
                server,
                &sql,
                &state.session_state,
                state.security_context.as_ref(),
                &mut state.catalog_cache,
            )
        };
        let all_columns = describe(state, format!("SELECT * FROM {relation} LIMIT 0"))?;
        // PostgreSQL's column list: generated columns are left out by
        // default and refused when named, before any data is read.
        // The WHERE check comes first, as in PostgreSQL's DoCopy.
        if let Some(condition) = &copy.where_clause {
            let generated = copy_target_columns(server, state, &copy, &[])?
                .map(|(_, generated)| generated)
                .unwrap_or_default();
            check_copy_where(&copy, condition, &generated, &all_columns.columns)?;
        }
        let targets = match copy_target_columns(server, state, &copy, &copy.columns)? {
            Some((targets, _)) => targets,
            None if copy.columns.is_empty() => all_columns.columns.clone(),
            None => copy.columns.clone(),
        };
        if copy.binary {
            let target = targets
                .iter()
                .map(|column| format!("\"{}\"", column.replace('"', "\"\"")))
                .collect::<Vec<_>>()
                .join(", ");
            let target = if target.is_empty() {
                "*".to_string()
            } else {
                target
            };
            let described = describe(state, format!("SELECT {target} FROM {relation} LIMIT 0"))?;
            let db = server.read_db_for_transaction_progress()?;
            copy.binary_column_oids = result_column_types_with_db(&db, &described, None)?;
        }
        if copy.header_match {
            copy.header_expected = targets.clone();
        }
        let defaults = match copy_target_columns(server, state, &copy, &[])? {
            Some((defaults, _)) => defaults,
            None => all_columns.columns.clone(),
        };
        copy.options
            .resolve_columns(&targets, &defaults, copy.relation.as_deref())?;
        let has_default_marker = copy.options.default_marker.is_some();
        let check_defaults = !bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile)
            && (has_default_marker || targets.len() < defaults.len());
        if copy.options.freeze || has_default_marker || check_defaults {
            let info = copy_relation_info(server, state, &copy, &targets, check_defaults)?;
            if copy.options.freeze {
                check_copy_freeze(state, explicit_transaction, info.as_ref())?;
            }
            if let Some(info) = info {
                copy.options.default_flags = info.has_default;
            }
        }
        Ok(targets)
    })();
    let target_columns = match prepared {
        Ok(columns) => columns,
        Err(error) => {
            if owns_serializable_transaction {
                rollback_open_transaction(server, state, None)?;
            } else if started_guc_transaction {
                state.session_state.rollback_transaction();
            }
            return Err(error);
        }
    };
    let column_count = target_columns.len();
    // PostgreSQL's CONTEXT names the relation without its schema.
    let display_relation = copy
        .relation
        .as_deref()
        .unwrap_or_default()
        .rsplit('.')
        .next()
        .unwrap_or_default()
        .trim_matches('"')
        .to_string();
    state.copy_in = Some(CopyInState {
        spec: copy,
        rows: Vec::new(),
        pending: String::new(),
        pending_bytes: Vec::new(),
        header_seen: false,
        text_trailer_seen: false,
        binary_trailer_seen: false,
        resolved_columns: None,
        inserted_rows: 0,
        spill: None,
        started_guc_transaction,
        owns_serializable_transaction,
        extended: false,
        simple_batch: None,
        row_lines: Vec::new(),
        row_marks: Vec::new(),
        skipped_rows: 0,
        deferred_error: None,
        line_number: 0,
        csv_scanned: 0,
        csv_in_quote: false,
        csv_last_was_escape: false,
        csv_embedded_lines: 0,
        csv_eol_crlf: None,
        target_columns,
        display_relation,
    });
    if let Err(error) = enforce_persistent_connection_memory(state, &server.config) {
        abort_copy_in(server, state)?;
        return Err(error);
    }
    Ok(column_count)
}

/// Render the rows of a COPY TO result (header, rows, binary trailer) and
/// hand each chunk to `sink`. Shared by COPY TO STDOUT and the server-side
/// sinks (a file, a program). Returns the bytes written.
fn render_copy_out(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    copy: &CopyStatement,
    result: &SqlResult,
    mut sink: impl FnMut(&[u8]) -> Result<()>,
) -> Result<u64> {
    if copy.header {
        sink(&render_copy_header(&result.columns, &copy.options)?)?;
    }
    if copy.binary {
        sink(&copy_binary_header())?;
    }
    let db = server.read_db_for_transaction_progress()?;
    let column_types = result_column_types_with_db(&db, result, None)?;
    let deadline = (!server.config.query_timeout.is_zero())
        .then(|| Instant::now() + server.config.query_timeout);
    let cancellation = CancellationToken::new(state.cancel_token.clone(), deadline);
    let mut bytes_streamed = 0_u64;
    for (idx, row) in result.rows.iter().enumerate() {
        if idx % 1024 == 0 {
            if let Err(error) = cancellation.check() {
                return Err(classify_bicdb_interrupt(server, state, error));
            }
        }
        let payload = if copy.binary {
            render_copy_binary_row(&db, row, &column_types)?
        } else {
            render_copy_row(&db, row, &column_types, &copy.options)?
        };
        bytes_streamed = bytes_streamed.saturating_add(payload.len() as u64);
        sink(&payload)?;
    }
    if copy.binary {
        sink(&(-1i16).to_be_bytes())?;
    }
    Ok(bytes_streamed)
}

struct SqlPreparedStatementResult {
    result: SqlResult,
    source_sql: Option<String>,
}

fn write_session_parameter_status(
    stream: &mut ClientStream,
    state: &mut ConnectionState,
) -> Result<()> {
    let gucs = state.session_state.session_gucs();
    for (key, label, default, reported) in [
        (
            "intervalstyle",
            "IntervalStyle",
            "postgres",
            &mut state.reported_interval_style,
        ),
        ("timezone", "TimeZone", "UTC", &mut state.reported_time_zone),
        (
            "application_name",
            "application_name",
            "",
            &mut state.reported_application_name,
        ),
        (
            "search_path",
            "search_path",
            bicdb_sql::search_path::DEFAULT_SEARCH_PATH,
            &mut state.reported_search_path,
        ),
        (
            "datestyle",
            "DateStyle",
            "ISO, MDY",
            &mut state.reported_date_style,
        ),
        // Clients lex statements by this setting, so they must hear its changes.
        (
            "standard_conforming_strings",
            "standard_conforming_strings",
            "on",
            &mut state.reported_standard_conforming_strings,
        ),
    ] {
        let value = gucs.get(key).map_or(default, String::as_str);
        if value != reported.as_str() {
            parameter_status(stream, label, value)?;
            *reported = value.to_string();
        }
    }
    Ok(())
}

fn execute_sql_prepared_statement_query(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    sql: &str,
    normalized: &str,
) -> Result<Option<SqlPreparedStatementResult>> {
    if normalized.starts_with("create ")
        && normalized.contains("execute")
        && !bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile)
    {
        if let Some(ctas) = bicdb_sql::PreparedCreateTableAs::parse(sql)? {
            if state.failed_transaction {
                return Err(PgWireError::InFailedTransaction);
            }
            let statements = Parser::parse_sql(&PostgreSqlDialect {}, ctas.execute_sql())
                .map_err(|error| PgWireError::Sql(SqlError::InvalidSql(error.to_string())))?;
            let [statement @ Statement::Execute { .. }] = statements.as_slice() else {
                return Err(SqlError::InvalidSql(
                    "CREATE TABLE AS requires one EXECUTE statement".into(),
                )
                .into());
            };
            let (name, prepared, args) = resolve_sql_execute(state, statement)?;
            let literal_metadata = !ctas.with_data() && !args.is_empty();
            let sql = if literal_metadata {
                ctas.bind_metadata_literals(&prepared.sql, args, &prepared.param_type_oids)?
            } else {
                ctas.bind_select(&bind_resolved_sql_execute(server, prepared, args)?)?
            };
            let generic_plan = args.is_empty();
            state.prepared_catalog.record_plan(&name, generic_plan);
            let mut result = execute_server_sql_with_options(server, state, &sql, true)?;
            if literal_metadata {
                result.command_tag = Some("SELECT 0".into());
            }
            return Ok(Some(SqlPreparedStatementResult {
                result,
                source_sql: None,
            }));
        }
    }

    let explain = normalized.starts_with("explain ")
        && find_top_level_keyword(normalized, "execute").is_some();
    if !(explain
        || normalized.starts_with("prepare ")
        || normalized.starts_with("execute ")
        || normalized.starts_with("deallocate "))
        || normalized.starts_with("prepare transaction ")
    {
        return Ok(None);
    }

    let without_comments = explain.then(|| strip_sql_comments(sql));
    let sql = without_comments.as_deref().unwrap_or(sql);
    let dialect = PostgreSqlDialect {};
    let statements = match Parser::parse_sql(&dialect, sql) {
        Ok(statements) => statements,
        Err(error) if normalized.starts_with("prepare ") => {
            if let Some((name, param_type_oids, statement_sql)) = parse_raw_sql_prepare(sql)? {
                register_sql_prepared_statement(
                    server,
                    state,
                    name,
                    param_type_oids,
                    statement_sql,
                    sql,
                )?;
                return Ok(Some(SqlPreparedStatementResult {
                    result: SqlResult::command("PREPARE"),
                    source_sql: None,
                }));
            }
            return Err(PgWireError::Protocol(error.to_string()));
        }
        Err(_) if explain => return Ok(None),
        Err(error) => return Err(PgWireError::Protocol(error.to_string())),
    };
    let [statement] = statements.as_slice() else {
        return Ok(None);
    };

    let (statement, explain_prefix) = match statement {
        Statement::Explain { statement, .. }
            if matches!(statement.as_ref(), Statement::Execute { .. }) =>
        {
            let Some(index) = find_top_level_keyword(sql, "execute") else {
                return Ok(None);
            };
            (statement.as_ref(), Some(&sql[..index]))
        }
        _ => (statement, None),
    };
    match statement {
        Statement::Prepare {
            name,
            data_types,
            statement,
        } => {
            let name = sql_prepared_name_from_ident(name);
            let param_type_oids = data_types
                .iter()
                .map(|data_type| require_type_oid(&data_type.to_string()))
                .collect::<Result<Vec<_>>>()?;
            // Validate the original PostgreSQL body before any AST rendering
            // could reinterpret user-written syntax as an internal rewrite.
            let source = if bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile) {
                None
            } else {
                parse_raw_sql_prepare(sql)?.map(|(_, _, source)| source)
            };
            register_sql_prepared_statement(
                server,
                state,
                name,
                param_type_oids,
                source.unwrap_or_else(|| bicdb_sql::sql_text::sql_text(&*statement)),
                sql,
            )?;
            Ok(Some(SqlPreparedStatementResult {
                result: SqlResult::command("PREPARE"),
                source_sql: None,
            }))
        }
        Statement::Execute { .. } => {
            let bound = bind_sql_execute(server, state, statement)?;
            state
                .prepared_catalog
                .record_plan(&bound.name, bound.generic_plan);
            let result = match explain_prefix {
                Some(prefix) => execute_server_sql_with_options(
                    server,
                    state,
                    &format!("{prefix}{}", bound.sql),
                    true,
                )?,
                None => execute_server_sql_with_options(server, state, &bound.sql, true)?,
            };
            Ok(Some(SqlPreparedStatementResult {
                result,
                source_sql: explain_prefix.is_none().then_some(bound.source_sql),
            }))
        }
        Statement::Deallocate { name, .. } => {
            let name = sql_prepared_name_from_ident(name);
            if name.eq_ignore_ascii_case("all") {
                state.prepared.clear();
                state.prepared_catalog.clear();
            } else {
                state.prepared.remove(&name);
                state.prepared_catalog.remove(&name);
            }
            Ok(Some(SqlPreparedStatementResult {
                result: SqlResult::command("DEALLOCATE"),
                source_sql: None,
            }))
        }
        _ => Ok(None),
    }
}

struct BoundSqlExecute {
    name: String,
    source_sql: String,
    sql: String,
    generic_plan: bool,
}

fn bind_sql_execute(
    server: &PgWireServer,
    state: &ConnectionState,
    statement: &Statement,
) -> Result<BoundSqlExecute> {
    let (name, prepared, args) = resolve_sql_execute(state, statement)?;
    Ok(BoundSqlExecute {
        name,
        source_sql: prepared.sql.clone(),
        sql: bind_resolved_sql_execute(server, prepared, args)?,
        generic_plan: args.is_empty(),
    })
}

fn resolve_sql_execute<'a>(
    state: &'a ConnectionState,
    statement: &'a Statement,
) -> Result<(String, &'a PreparedStatement, &'a [Expr])> {
    let Statement::Execute {
        name,
        parameters,
        has_parentheses: _,
        immediate,
        into,
        using,
        output,
        default,
    } = statement
    else {
        return Err(SqlError::InvalidSql("expected EXECUTE".into()).into());
    };
    if *immediate || !into.is_empty() || !using.is_empty() || *output || *default {
        return Err(PgWireError::Sql(SqlError::Unsupported(
            "unsupported EXECUTE statement variant".to_string(),
        )));
    }
    let Some(name) = name else {
        return Err(PgWireError::Sql(SqlError::InvalidSql(
            "EXECUTE requires a prepared statement name".to_string(),
        )));
    };
    let name = sql_prepared_name_from_object(name)?;
    let prepared = state.prepared.get(&name).ok_or_else(|| {
        PgWireError::Sql(SqlError::coded_public(
            "26000",
            format!("prepared statement {name:?} does not exist"),
            None,
            None,
        ))
    })?;
    if parameters.len() != prepared.param_type_oids.len() {
        return Err(PgWireError::Sql(SqlError::InvalidSql(format!(
            "prepared statement {name:?} expects {} parameters, got {}",
            prepared.param_type_oids.len(),
            parameters.len()
        ))));
    }
    Ok((name, prepared, parameters))
}

fn bind_resolved_sql_execute(
    server: &PgWireServer,
    prepared: &PreparedStatement,
    args: &[Expr],
) -> Result<String> {
    let params = args
        .iter()
        .zip(prepared.param_type_oids.iter().copied())
        .map(|(expr, oid)| sql_prepared_parameter(expr, oid))
        .collect::<Result<Vec<_>>>()?;
    match &prepared.oracle_host_block {
        Some(block) => {
            let db = server.read_db_for_transaction_progress()?;
            Ok(block.bind(&db, &params)?)
        }
        None => substitute_parameters(&prepared.sql, &params),
    }
}

fn register_sql_prepared_statement(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    name: String,
    mut param_type_oids: Vec<i32>,
    sql: String,
    source_sql: &str,
) -> Result<()> {
    if !bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile) {
        if state.prepared.contains_key(&name) {
            return Err(PgWireError::Sql(SqlError::coded_public(
                "42P05",
                format!("prepared statement {name:?} already exists"),
                None,
                None,
            )));
        }
        let db = server.read_db_for_transaction_progress()?;
        let _catalog_owner = db.enter_catalog_read_access(state.tx.as_ref())?;
        let temp_schema = bicdb_sql::temp_schema_for_backend(
            i32::try_from(state.connection_id).unwrap_or(i32::MAX),
        );
        let result_oids = state
            .catalog_cache
            .with_schema_cache(&db, || -> Result<_> {
                let bound = bicdb_sql::search_path::bind_session_sql_with_temp(
                    &db,
                    &sql,
                    state.session_state.session_gucs(),
                    Some(&temp_schema),
                )?;
                let bound = bound.as_deref().unwrap_or(&sql);
                let inferred =
                    bicdb_sql::infer_parameter_types_with_oids(&db, bound, &param_type_oids)?;
                param_type_oids = resolve_parameter_type_oids(
                    &db,
                    std::mem::take(&mut param_type_oids),
                    inferred,
                )?;
                Ok(prepared_catalog_result_oids(
                    &db,
                    bound,
                    &param_type_oids,
                    &state.session_state,
                    Some(&temp_schema),
                ))
            })?;
        state.prepared_catalog.insert(
            name.clone(),
            PreparedStatementCatalogEntry::new(
                source_sql.to_string(),
                param_type_oids.clone(),
                result_oids,
                true,
            ),
        );
    }
    state.prepared.insert(
        name,
        PreparedStatement {
            sql,
            param_type_oids,
            oracle_host_block: None,
        },
    );
    Ok(())
}

fn parse_raw_sql_prepare(sql: &str) -> Result<Option<(String, Vec<i32>, String)>> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let Some(rest) = strip_prefix_ci(trimmed, "prepare ") else {
        return Ok(None);
    };
    let rest = rest.trim_start();
    let (name, mut rest) = parse_prepared_statement_name(rest)?;
    rest = rest.trim_start();

    let mut param_type_oids = Vec::new();
    if rest.starts_with('(') {
        let close = matching_close_paren(rest, 0).ok_or_else(|| {
            PgWireError::Protocol("PREPARE parameter type list is not balanced".to_string())
        })?;
        let parameter_types = &rest[1..close];
        if !parameter_types.trim().is_empty() {
            param_type_oids = split_top_level_commas(parameter_types)
                .into_iter()
                .map(require_type_oid)
                .collect::<Result<Vec<_>>>()?;
        }
        rest = rest[close + 1..].trim_start();
    }

    let Some(as_idx) = find_top_level_keyword(rest, "as") else {
        return Err(PgWireError::Protocol(
            "PREPARE requires AS query".to_string(),
        ));
    };
    let statement_sql = rest[as_idx + "as".len()..].trim();
    if statement_sql.is_empty() {
        return Err(PgWireError::Protocol(
            "PREPARE requires a query after AS".to_string(),
        ));
    }

    Ok(Some((name, param_type_oids, statement_sql.to_string())))
}

fn strip_prefix_ci<'a>(value: &'a str, prefix: &str) -> Option<&'a str> {
    value
        .get(..prefix.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
        .then_some(&value[prefix.len()..])
}

fn parse_prepared_statement_name(input: &str) -> Result<(String, &str)> {
    if input.starts_with('"') {
        let mut idx = 1;
        let bytes = input.as_bytes();
        while idx < bytes.len() {
            if bytes[idx] == b'"' {
                if bytes.get(idx + 1) == Some(&b'"') {
                    idx += 2;
                    continue;
                }
                let name = normalize_identifier(&input[..=idx]);
                return Ok((name, &input[idx + 1..]));
            }
            idx += 1;
        }
        return Err(PgWireError::Protocol(
            "quoted PREPARE statement name is not terminated".to_string(),
        ));
    }

    let end = input
        .char_indices()
        .find(|(_, ch)| ch.is_whitespace() || *ch == '(')
        .map(|(idx, _)| idx)
        .unwrap_or(input.len());
    let name = input[..end].trim();
    if name.is_empty() {
        return Err(PgWireError::Protocol(
            "PREPARE requires a statement name".to_string(),
        ));
    }
    Ok((
        normalize_identifier(name).to_ascii_lowercase(),
        &input[end..],
    ))
}

fn matching_close_paren(sql: &str, open_idx: usize) -> Option<usize> {
    let bytes = sql.as_bytes();
    if bytes.get(open_idx) != Some(&b'(') {
        return None;
    }
    let mut depth = 0usize;
    let mut idx = open_idx;
    let mut in_single = false;
    let mut in_double = false;
    while idx < bytes.len() {
        let byte = bytes[idx];
        if in_single {
            if byte == b'\'' {
                if bytes.get(idx + 1) == Some(&b'\'') {
                    idx += 2;
                    continue;
                }
                in_single = false;
            }
            idx += 1;
            continue;
        }
        if in_double {
            if byte == b'"' {
                if bytes.get(idx + 1) == Some(&b'"') {
                    idx += 2;
                    continue;
                }
                in_double = false;
            }
            idx += 1;
            continue;
        }
        match byte {
            b'\'' => in_single = true,
            b'"' => in_double = true,
            b'(' => depth += 1,
            b')' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return Some(idx);
                }
            }
            _ => {}
        }
        idx += 1;
    }
    None
}

fn sql_prepared_name_from_ident(ident: &Ident) -> String {
    if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        ident.value.to_ascii_lowercase()
    }
}

fn sql_prepared_name_from_object(name: &ObjectName) -> Result<String> {
    let [part] = name.0.as_slice() else {
        return Err(PgWireError::Sql(SqlError::InvalidSql(format!(
            "prepared statement name must be unqualified, got {name}"
        ))));
    };
    let Some(ident) = part.as_ident() else {
        return Err(PgWireError::Sql(SqlError::InvalidSql(format!(
            "prepared statement name must be an identifier, got {name}"
        ))));
    };
    Ok(sql_prepared_name_from_ident(ident))
}

fn sql_prepared_parameter(expr: &Expr, oid: i32) -> Result<String> {
    let type_name = bicdb_sql::pg_type_name_by_oid(oid).ok_or_else(|| {
        PgWireError::Protocol(format!(
            "SQL prepared parameter type OID {oid} is not registered"
        ))
    })?;
    Ok(format!("CAST({expr} AS {type_name})"))
}

fn execute_server_sql_for_describe(server: &Arc<PgWireServer>, sql: &str) -> Result<SqlResult> {
    let _permit = server.acquire_query(query_kind_for_sql(sql))?;
    execute_server_sql_for_describe_inner(
        server,
        sql,
        &SqlSessionGucState::default(),
        None,
        &mut SqlSessionCatalogCache::default(),
        None,
    )
}

fn execute_server_sql_for_describe_with_session(
    server: &Arc<PgWireServer>,
    sql: &str,
    session_state: &SqlSessionGucState,
    security_context: Option<&SecurityContext>,
    catalog_cache: &mut SqlSessionCatalogCache,
) -> Result<SqlResult> {
    execute_server_sql_for_describe_with_temp(
        server,
        sql,
        session_state,
        security_context,
        catalog_cache,
        None,
    )
}

fn execute_server_sql_for_describe_with_temp(
    server: &Arc<PgWireServer>,
    sql: &str,
    session_state: &SqlSessionGucState,
    security_context: Option<&SecurityContext>,
    catalog_cache: &mut SqlSessionCatalogCache,
    temp_schema: Option<&str>,
) -> Result<SqlResult> {
    let user = session_state
        .session_gucs()
        .get("bicdb.initial_session_authorization")
        .or_else(|| session_state.session_gucs().get("session_authorization"))
        .map(String::as_str)
        .or_else(|| security_context.map(|context| context.user_id.as_str()))
        .unwrap_or("");
    let role = workload::admit(server, user, security_context, sql)?;
    let _memory = if role.timeout.is_zero() {
        bicdb_core::query_budget::QueryMemoryScope::new(role.memory_bytes)
    } else {
        bicdb_core::query_budget::QueryMemoryScope::with_deadline(
            role.memory_bytes,
            Instant::now() + role.timeout,
        )
    };
    region_reads::check(server, session_state, None)?;
    let _permit = server.acquire_query(query_kind_for_sql(sql))?;
    let result = execute_server_sql_for_describe_inner(
        server,
        sql,
        session_state,
        security_context,
        catalog_cache,
        temp_schema,
    )?;
    bicdb_core::query_budget::observe(result.memory_estimate());
    bicdb_core::query_budget::check()?;
    Ok(result)
}

fn execute_server_sql_for_describe_inner(
    server: &Arc<PgWireServer>,
    sql: &str,
    session_state: &SqlSessionGucState,
    security_context: Option<&SecurityContext>,
    catalog_cache: &mut SqlSessionCatalogCache,
    temp_schema: Option<&str>,
) -> Result<SqlResult> {
    let _description = bicdb_sql::SqlDescriptionScope::enter();
    if let Some(result) = delegation::delegation_description(sql)? {
        return Ok(result);
    }
    if let Some(result) = execute_server_virtual_query(server, sql)? {
        return Ok(result);
    }
    {
        let db = server.read_db_for_transaction_progress()?;
        let description =
            catalog_cache.with_schema_cache(&db, || -> Result<Option<SqlResult>> {
                if let Some(columns) = infer_query_result_columns_for_describe_with_session(
                    &db,
                    sql,
                    session_state.session_gucs(),
                    temp_schema,
                )? {
                    let (names, types): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
                    let mut result = SqlResult::empty(names).with_column_types(types);
                    if let Some(metadata) = infer_query_result_column_metadata(&db, sql)? {
                        result = result.with_column_metadata(metadata);
                    }
                    return Ok(Some(result));
                }
                Ok(None)
            })?;
        if let Some(result) = description {
            return Ok(result);
        }
    }
    execute_server_db_sql(
        server,
        sql,
        &CancellationToken::uncancelable(),
        session_state,
        security_context,
        true,
    )
}

fn execute_server_db_sql(
    server: &Arc<PgWireServer>,
    sql: &str,
    cancellation: &CancellationToken,
    session_state: &SqlSessionGucState,
    security_context: Option<&SecurityContext>,
    metadata_progress: bool,
) -> Result<SqlResult> {
    if is_read_only_sql_for_shared_execution(sql) {
        let (result, pending, independent) = {
            let db = if metadata_progress {
                server.read_db_for_transaction_progress()?
            } else {
                server.read_db()?
            };
            let tx = db.begin_transaction()?;
            let mut session = sql_session_shared_for_server(server, &db)
                .with_security_context(security_context.cloned())
                .with_session_guc_state(session_state.clone())
                .with_cancellation(cancellation.clone())
                .with_pending_transaction(tx)
                .with_deferred_commit();
            let result = session.execute(sql);
            let pending = session.take_pending_transaction();
            (
                result,
                pending,
                session.last_statement_had_independent_execution(),
            )
        };
        if let Some(tx) = pending {
            tx.rollback()?;
        }
        if metadata_progress
            || independent
            || !result
                .as_ref()
                .is_err_and(|error| error.requires_exclusive_database_access())
        {
            return result.map_err(PgWireError::from);
        }
        // A SELECT can invoke a PL/pgSQL function which writes. PostgreSQL
        // permits that call. This path is used for protocol description, so
        // evaluate it with exclusive access but defer and roll back any writes;
        // describing a prepared statement must never execute its side effects.
        ensure_server_writable(server)?;
        let admission = server.try_admit_write()?;
        let mut db = server.write_db_with_admission(&admission)?;
        let tx = db.begin_transaction()?;
        let mut session = sql_session_for_server(server, &mut db)
            .with_security_context(security_context.cloned())
            .with_session_guc_state(session_state.clone())
            .with_cancellation(cancellation.clone())
            .with_pending_transaction(tx)
            .with_deferred_commit();
        let result = session.execute(sql);
        if let Some(tx) = session.take_pending_transaction() {
            tx.rollback()?;
        }
        return result.map_err(PgWireError::from);
    }
    execute_server_write_sql(server, sql, cancellation, session_state, security_context)
}

fn execute_server_db_sql_for_state(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    sql: &str,
    normalized: &str,
    cancellation: &CancellationToken,
) -> Result<SqlResult> {
    // Borrow the connection rather than cloning its lazy descriptor state:
    // ordinary queries must not allocate an unused large-object registry.
    // Drop still runs on every return and during the outer panic containment.
    struct DescriptorCleanup<'a> {
        state: &'a mut ConnectionState,
        implicit: bool,
    }
    impl Drop for DescriptorCleanup<'_> {
        fn drop(&mut self) {
            if self.implicit {
                self.state.catalog_cache.close_transaction_large_objects();
            }
        }
    }
    let implicit = !state.in_transaction;
    let cleanup = DescriptorCleanup { state, implicit };
    let trace = routine_outcome_trace::RoutineOutcomeTrace::start(normalized);
    let result =
        execute_server_db_sql_for_state_inner(server, cleanup.state, sql, normalized, cancellation);
    if let Some(trace) = trace {
        trace.finish(result.is_ok());
    }
    result
}

fn execute_server_db_sql_for_state_inner(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    sql: &str,
    normalized: &str,
    cancellation: &CancellationToken,
) -> Result<SqlResult> {
    if normalized.starts_with("set ") && is_literal_session_setting_sql(sql) {
        // A connection's literal setting changes need neither a durable writer
        // nor an implicit database transaction. Recursive shared access lets
        // them progress while an existing reader holds up a queued writer.
        // Execute through the session so authorization, validation and scoped
        // GUC behavior remain authoritative.
        let db = server.read_db_for_transaction_progress()?;
        let mut session =
            with_connection_guc_state(sql_session_shared_for_server(server, &db), server, state)
                .with_catalog_cache(std::mem::take(&mut state.catalog_cache))
                .with_cancellation(cancellation.clone());
        let result = session.execute(sql).map_err(PgWireError::from);
        capture_connection_guc_state(state, &session);
        state.catalog_cache = session.into_catalog_cache();
        return result;
    }
    if !bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile)
        && state
            .session_state
            .default_transaction_isolation(&server.config.sql_profile)?
            == "serializable"
        && split_sql_statements(sql)
            .iter()
            .any(|statement| bicdb_sql::postgres_parse_requires_snapshot(statement))
    {
        begin_buffered_transaction(server, state)?;
        let result =
            acquire_postgres_statement_snapshot(server, state, Some(cancellation), || true)
                .and_then(|()| {
                    execute_server_transaction_sql(server, state, sql, normalized, cancellation)
                });
        return match result {
            Ok(result) => {
                commit_buffered_transaction(server, state, cancellation)?;
                Ok(result)
            }
            Err(error) => {
                rollback_open_transaction(server, state, None)?;
                Err(error)
            }
        };
    }
    let read_only_candidate = is_read_only_sql_for_shared_execution_normalized(normalized);
    if !read_only_candidate {
        ensure_server_writable(server)?;
    }

    // Concurrent path: execute the statement under a shared read lock (so
    // executions of different write transactions overlap), then apply the
    // buffered transaction under the exclusive write lock. Statements that need
    // exclusive access (DDL, non-transactional writes) error during the shared
    // attempt and fall through to the exclusive path below. A commit conflict
    // re-runs once on the exclusive path (no optimistic re-execution) and
    // debits the server-wide gate, so sustained contention collapses the shared
    // path back to serial execution and avoids writer starvation.
    let mut catalog_cache = std::mem::take(&mut state.catalog_cache);
    // Shared (concurrent) commit path with BOUNDED OPTIMISTIC RETRY on conflict.
    // Re-executing under a fresh snapshot makes forward progress WITHOUT ever
    // taking the exclusive write lock, so a burst of first-committer-wins
    // conflicts on a hot row no longer ping-pongs into the exclusive path --
    // which, under the fair RwLock, blocks all concurrent readers/committers (the
    // convoy that made vu4/vu8 regress). Only after exhausting retries (or when
    // the shared-slot gate is saturated) do we fall back to the exclusive path for
    // guaranteed progress. DDL / non-transactional statements still error out of
    // the shared attempt and take the exclusive path.
    const MAX_SHARED_COMMIT_ATTEMPTS: u32 = 8;
    // Only exhausted conflict retries are contention; statements that need
    // exclusive access (DDL) or a closed gate must not debit the gate.
    let mut conflicts_exhausted = false;
    // A lost unique-key race re-runs on this shared path under its own
    // budget (see the `UniqueIndexConflict` arm below), so it neither spends
    // the conflict attempts nor escalates to the exclusive path.
    const MAX_UNIQUE_RACE_RETRIES: u32 = 64;
    let mut unique_race_retries = 0u32;
    let mut attempt = 0u32;
    while attempt < MAX_SHARED_COMMIT_ATTEMPTS {
        conflicts_exhausted = attempt + 1 == MAX_SHARED_COMMIT_ATTEMPTS;
        attempt += 1;
        // Plain SELECTs must never be throttled by the write gate. A SELECT
        // can still invoke a writing PL/pgSQL function, though, so execute it
        // with deferred commit and only enter write admission when the session
        // actually produced a buffered transaction. Keeping that work under a
        // shared database guard is important: a function waiting for a row
        // owner must not hold the global exclusive guard that the owner needs
        // to COMMIT and release the row.
        let _shared_slot = if read_only_candidate {
            None
        } else {
            let Some(slot) = server.try_acquire_shared_write() else {
                conflicts_exhausted = false;
                break;
            };
            Some(slot)
        };
        let started = Instant::now();
        let (
            result,
            pending,
            session_state,
            cache,
            independent,
            independent_sequence,
            mut notifications,
        ) = {
            let db = server.read_db()?;
            let mut session = with_connection_guc_state(
                sql_session_shared_for_server(server, &db),
                server,
                state,
            )
            .with_catalog_cache(catalog_cache)
            .with_cancellation(cancellation.clone())
            .with_snapshot_floor(state.last_commit_seq)
            .with_deferred_commit();
            // Top-level DML starts its deferred transaction in the SQL
            // dispatcher. A SELECT does not, but it may invoke a writing
            // PL/pgSQL function. Seed SELECT candidates so nested DML joins
            // this statement transaction instead of trying to mutate the
            // database directly under the shared server guard.
            if read_only_candidate {
                session = session
                    .with_pending_transaction(db.begin_transaction_after(state.last_commit_seq)?);
            }
            let result = session.execute(sql);
            let session_state = session.session_guc_state();
            let pending = session.take_pending_transaction();
            let independent = session.last_statement_had_independent_execution();
            let independent_sequence = session.last_independent_commit_sequence();
            let notifications = session.take_pending_notifications();
            let cache = session.into_catalog_cache();
            (
                result,
                pending,
                session_state,
                cache,
                independent,
                independent_sequence,
                notifications,
            )
        };
        catalog_cache = cache;
        state.last_commit_seq = state.last_commit_seq.max(independent_sequence);
        if independent && result.is_err() {
            state.session_state = session_state;
            state.catalog_cache = catalog_cache;
            if let Some(tx) = pending {
                tx.rollback()?;
            }
            return result.map_err(PgWireError::from);
        }
        // A row-lock or snapshot conflict raised while executing is retried
        // here with a fresh snapshot: DML waits for row owners on this shared
        // path, whereas the exclusive path would hold the global guard the
        // owner needs to reach COMMIT.
        if matches!(
            result,
            Err(SqlError::BicDb(BicDbError::TransactionConflict(_)))
        ) {
            if let Some(tx) = pending {
                tx.rollback()?;
            }
            continue;
        }
        let mut res = match result {
            Ok(result) => result,
            Err(error) if error.requires_exclusive_database_access() => {
                // Only the internal lease request needs another execution.
                conflicts_exhausted = false;
                break;
            }
            Err(error) => {
                // A definitive SQL failure (notably 23505 after waiting for a
                // unique-key owner) must be returned without replay. Queuing
                // an exclusive writer here can block the shared commit of a
                // new owner while other INSERTs still hold shared guards and
                // wait for that owner's key, creating a global lock convoy.
                if let Some(tx) = pending {
                    tx.rollback()?;
                }
                state.session_state = session_state;
                state.catalog_cache = catalog_cache;
                return Err(error.into());
            }
        };
        if independent {
            // The flat session journal cannot distinguish events from the
            // separate transactions a procedure may already have ended.
            notifications.clear();
        }
        let Some(tx) = pending else {
            // Read-only / no buffered write: nothing to commit.
            state.session_state = session_state;
            state.catalog_cache = catalog_cache;
            if !read_only_candidate {
                server.record_write_execution(duration_nanos_u64(started.elapsed()));
            }
            deliver_notifications(server, state.connection_id, notifications);
            return Ok(res);
        };
        if tx.write_len() == 0 && tx.broker_publish_len() == 0 && !tx.has_deferred_hooks() {
            tx.rollback()?;
            state.session_state = session_state;
            // The database transaction is empty, but the successful statement
            // still commits its implicit PostgreSQL GUC transaction: SET LOCAL
            // values revert while session-scoped values persist.
            state.session_state.commit_transaction();
            state.catalog_cache = catalog_cache;
            // A successful notification-only statement needs no data commit.
            deliver_notifications(server, state.connection_id, notifications);
            return Ok(res);
        }
        ensure_server_writable(server)?;
        // An autocommit statement's deferred constraint triggers fire at its
        // commit, which is here.
        let mut tx = match crate::sql_parsing::drain_deferred_trigger_hooks(
            server,
            state,
            cancellation,
            tx,
            &mut notifications,
        )
        .and_then(|tx| {
            crate::sql_parsing::apply_temp_on_commit_hooks(
                server,
                state,
                cancellation,
                tx,
                &mut notifications,
            )
        }) {
            Ok(tx) => tx,
            Err(error) => {
                state.session_state = session_state;
                return Err(error);
            }
        };
        res.notices.append(&mut state.pending_notices);
        // Serialize the WAL frames off the serial commit critical section.
        let phase_exec = started.elapsed();
        tx.prepare_wal_payloads();
        let phase_wal = started.elapsed();
        let admission = server.try_admit_write()?;
        let phase_admit = started.elapsed();
        let rdb = server.read_db_for_transaction_progress()?;
        let phase_rdb = started.elapsed();
        match rdb.commit_buffered_transaction(&mut tx) {
            Ok(commit_seq) => {
                let phase_commit = started.elapsed();
                // Decoupled group commit: release the read lock, THEN make the WAL
                // durable so the next commit's apply overlaps our durable write.
                drop(rdb);
                drop(admission);
                state.session_state = session_state;
                state.session_state.commit_transaction();
                state.catalog_cache = catalog_cache;
                let durability = server.tx_log.write_durable(commit_seq);
                let admission_finalization = durability
                    .as_ref()
                    .map(|_| ())
                    .map_err(|error| BicDbError::Cluster(error.to_string()))
                    .and_then(|_| tx.finalize_commit_admission());
                // Messages published with broker_publish_on_commit become
                // visible once the commit is durable, never before.
                if durability.is_ok() {
                    tx.finalize_committed_broker_outbox();
                    deliver_notifications(server, state.connection_id, notifications);
                }
                let finalization = tx.finalize_committed_memory_jobs();
                commit_phase_trace(
                    phase_exec,
                    phase_wal,
                    phase_admit,
                    phase_rdb,
                    phase_commit,
                    started.elapsed(),
                );
                server.note_shared_commit(false);
                // Read-your-writes: future transactions on this connection floor
                // their snapshot at this commit so they never self-conflict on a
                // row they just wrote while the visibility watermark lags.
                state.last_commit_seq = state.last_commit_seq.max(commit_seq);
                server.record_write_execution(duration_nanos_u64(started.elapsed()));
                durability?;
                admission_finalization?;
                finalization?;
                server.sync_quorum.wait_for(commit_seq)?;
                return Ok(res);
            }
            Err(error @ BicDbError::TransactionConflict(_)) if independent => {
                state.session_state = session_state;
                state.catalog_cache = catalog_cache;
                return Err(error.into());
            }
            Err(BicDbError::UniqueIndexConflict { .. }) if !independent => {
                // Another transaction committed (or is committing) the same
                // unique key after this statement's snapshot was taken. That
                // decides nothing yet: an `INSERT ... ON CONFLICT` must find
                // that row and take its conflict action instead of failing,
                // and a plain INSERT must report unique_violation at
                // statement time. Re-run here, under a fresh snapshot, once
                // the rival commit has had a moment to publish.
                //
                // Not on the exclusive path: its write guard stops in-flight
                // shared transactions from committing, so a re-run that
                // turns into an UPDATE of the rival row waits on a row lock
                // whose owner cannot commit until the row-lock wait budget
                // (seconds) expires, then fails with 40001.
                drop(tx);
                drop(rdb);
                drop(admission);
                if unique_race_retries < MAX_UNIQUE_RACE_RETRIES {
                    unique_race_retries += 1;
                    attempt -= 1;
                    if unique_race_retries > 2 {
                        thread::sleep(Duration::from_micros(
                            50 * u64::from(unique_race_retries.min(40)),
                        ));
                    } else {
                        thread::yield_now();
                    }
                    continue;
                }
                // Still racing after the whole budget: let the exclusive path
                // settle it. Not contention, so no gate debit.
                conflicts_exhausted = false;
                break;
            }
            Err(BicDbError::TransactionConflict(_)) => {
                // Lost the first-committer-wins race. Do NOT debit the gate here:
                // most conflicts under concurrent commit are TRANSIENT watermark-lag
                // false conflicts (the contiguous visibility watermark lags the
                // assigned commit_seq by the in-flight count, so a cross-warehouse
                // read/write can momentarily look stale) that HEAL on the very next
                // shared retry with a fresh snapshot. Debiting per conflict crashed
                // the gate to its floor and shoved the heavy NewOrder txn onto the
                // serialized exclusive path (3b's NOPM collapse). Retry on the shared
                // path; only debit ONCE below if every retry is exhausted (genuine
                // sustained contention). Correctness is unaffected: lost-update
                // prevention lives in the core conflict check + write_locks
                // regardless of which path commits.
                drop(tx);
                drop(rdb);
                drop(admission);
                continue;
            }
            Err(error) => return Err(PgWireError::from(error)),
        }
    }

    // Every shared retry was exhausted (or the gate was already closed): this is
    // genuine sustained contention, so debit the gate ONCE to throttle the shared
    // slot count, then fall back to the exclusive path for guaranteed progress.
    if !read_only_candidate && conflicts_exhausted {
        server.note_shared_commit(true);
    }

    // Exclusive fallback.
    ensure_server_writable(server)?;
    let admission = server.try_admit_write()?;
    let mut db = server.write_db_with_admission(&admission)?;
    let started = Instant::now();
    let mut session =
        with_connection_guc_state(sql_session_for_server(server, &mut db), server, state)
            .with_catalog_cache(catalog_cache)
            .with_cancellation(cancellation.clone());
    let result = session.execute(sql).map_err(PgWireError::from);
    let notifications = session.take_pending_notifications();
    if result.is_ok() {
        deliver_notifications(server, state.connection_id, notifications);
    }
    capture_connection_guc_state(state, &session);
    state.catalog_cache = session.into_catalog_cache();
    server.record_write_execution(duration_nanos_u64(started.elapsed()));
    result
}

/// Hand committed trigger notifications to every listening connection.
pub(crate) fn deliver_notifications(
    server: &PgWireServer,
    connection_id: u64,
    notifications: Vec<(String, String)>,
) {
    publish_notification_transaction(server, connection_id, Vec::new(), notifications);
}

fn publish_notification_transaction(
    server: &PgWireServer,
    connection_id: u64,
    changes: Vec<SubscriptionChange>,
    notifications: Vec<(String, String)>,
) {
    if changes.is_empty() && notifications.is_empty() {
        return;
    }
    // PostgreSQL commits subscription changes before publishing this
    // transaction's notifications, regardless of their statement order.
    if let Ok(mut bus) = server.notifications.lock() {
        for change in changes {
            match change {
                SubscriptionChange::Listen(channel) => bus.listen(connection_id, &channel),
                SubscriptionChange::Unlisten(channel) => {
                    bus.unlisten(connection_id, channel.as_deref())
                }
            }
        }
        // Deliver identical (channel, payload) pairs once, in send order.
        let mut seen = std::collections::HashSet::new();
        for (channel, payload) in notifications {
            if seen.insert((channel.clone(), payload.clone())) {
                bus.notify(&channel, &payload, connection_id as i32);
            }
        }
    }
}

fn publish_committed_notifications(server: &PgWireServer, state: &mut ConnectionState) {
    publish_notification_transaction(
        server,
        state.connection_id,
        std::mem::take(&mut state.tx_subscription_changes),
        std::mem::take(&mut state.tx_notifications),
    );
}

fn execute_server_transaction_sql(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    sql: &str,
    normalized: &str,
    cancellation: &CancellationToken,
) -> Result<SqlResult> {
    cancellation
        .check()
        .map_err(|error| classify_bicdb_interrupt(server, state, error))?;
    let Some(mut tx) = state.tx.take() else {
        return Err(PgWireError::Server(
            "transaction is open but no transaction state is available".to_string(),
        ));
    };
    if !state.tx_fixed_snapshot {
        // READ COMMITTED: each statement starts from the latest commits.
        if let Err(error) = tx.refresh_read_committed_snapshot() {
            state.tx = Some(tx);
            return Err(error.into());
        }
    }
    let started = Instant::now();
    let catalog_cache = std::mem::take(&mut state.catalog_cache);
    let ddl_undo_log = std::mem::take(&mut state.tx_ddl_undo);
    let mut notifications = Vec::new();
    let (
        result,
        session_state,
        pending_tx,
        catalog_cache,
        ddl_undo_log,
        independent,
        independent_sequence,
        recovered,
    ) = {
        let db = server.read_db_for_transaction_progress()?;
        let mut session =
            with_connection_guc_state(sql_session_shared_for_server(server, &db), server, state)
                .with_catalog_cache(catalog_cache)
                .with_ddl_undo_log(ddl_undo_log)
                .with_cancellation(cancellation.clone())
                .with_pending_transaction(tx);
        let result = session.execute(sql);
        let recovered = session.last_statement_error_recovered();
        notifications = session.take_pending_notifications();
        let session_state = session.session_guc_state();
        let pending_tx = session.take_pending_transaction();
        let ddl_undo_log = session.take_ddl_undo_log();
        let independent = session.last_statement_had_independent_execution();
        let independent_sequence = session.last_independent_commit_sequence();
        let catalog_cache = session.into_catalog_cache();
        (
            result,
            session_state,
            pending_tx,
            catalog_cache,
            ddl_undo_log,
            independent,
            independent_sequence,
            recovered,
        )
    };
    state.last_commit_seq = state.last_commit_seq.max(independent_sequence);
    let ran_exclusive = !independent
        && result
            .as_ref()
            .is_err_and(|error| error.requires_exclusive_database_access());
    let (result, session_state, pending_tx, catalog_cache, ddl_undo_log, recovered) =
        if ran_exclusive {
            let Some(tx) = pending_tx else {
                return Err(PgWireError::Server(
                    "transaction is open but no transaction state is available".to_string(),
                ));
            };
            ensure_server_writable(server)?;
            let admission = server.try_admit_write()?;
            let mut db = server.write_db_with_admission(&admission)?;
            // Escalating database access must preserve this connection's
            // backend identity and advisory locks, including signed operation
            // bindings consumed by BEFORE triggers and restored for retry.
            let mut session =
                with_connection_guc_state(sql_session_for_server(server, &mut db), server, state)
                    .with_session_guc_state(session_state)
                    .with_catalog_cache(catalog_cache)
                    .with_ddl_undo_log(ddl_undo_log)
                    .with_cancellation(cancellation.clone())
                    .with_pending_transaction(tx);
            let result = session.execute(sql);
            let recovered = session.last_statement_error_recovered();
            notifications = session.take_pending_notifications();
            state.last_commit_seq = state
                .last_commit_seq
                .max(session.last_independent_commit_sequence());
            let session_state = session.session_guc_state();
            let pending_tx = session.take_pending_transaction();
            let ddl_undo_log = session.take_ddl_undo_log();
            let catalog_cache = session.into_catalog_cache();
            (
                result,
                session_state,
                pending_tx,
                catalog_cache,
                ddl_undo_log,
                recovered,
            )
        } else {
            (
                result,
                session_state,
                pending_tx,
                catalog_cache,
                ddl_undo_log,
                recovered,
            )
        };
    if ran_exclusive && result.is_ok() && pending_tx.is_none() {
        // Exclusive statements commit inside the session; with the write lock
        // released, hold the acknowledgement for the synchronous standbys.
        server
            .sync_quorum
            .wait_for(server.replication_feed.durable_seq())?;
    }
    state.oracle_error_recovered = result.is_err() && recovered;
    state.session_state = session_state;
    state.tx = pending_tx;
    state.tx_fixed_snapshot = state
        .tx
        .as_ref()
        .is_some_and(|tx| tx.isolation() != bicdb_core::TransactionIsolation::ReadCommitted);
    if result.is_ok() {
        state.tx_notifications.extend(notifications);
    }
    // The session — not the dispatcher's string match — is authoritative for
    // whether a transaction block is still open. Non-canonical spellings
    // (`ROLLBACK WORK`, `COMMIT WORK`, `END`, `ROLLBACK TRANSACTION`) reach
    // the session directly, which ends the transaction; leaving
    // `in_transaction` set desynced the connection, so ReadyForQuery kept
    // claiming 'T' and the next BEGIN failed with `nested transactions are
    // not supported`.
    if state.tx.is_none() && state.in_transaction {
        clear_open_transaction_state(server, state);
        server
            .advisory_locks
            .release_transaction(state.connection_id);
    }
    state.tx_ddl_undo = ddl_undo_log;
    state.catalog_cache = catalog_cache;
    if is_write_sql(normalized) {
        server.record_write_execution(duration_nanos_u64(started.elapsed()));
    }
    result.map_err(PgWireError::from)
}

fn execute_server_write_sql(
    server: &Arc<PgWireServer>,
    sql: &str,
    cancellation: &CancellationToken,
    session_state: &SqlSessionGucState,
    security_context: Option<&SecurityContext>,
) -> Result<SqlResult> {
    ensure_server_writable(server)?;
    let result = {
        let admission = server.try_admit_write()?;
        let mut db = server.write_db_with_admission(&admission)?;
        let started = Instant::now();
        let result = sql_session_for_server(server, &mut db)
            .with_security_context(security_context.cloned())
            .with_session_guc_state(session_state.clone())
            .with_cancellation(cancellation.clone())
            .execute(sql)
            .map_err(PgWireError::from);
        server.record_write_execution(duration_nanos_u64(started.elapsed()));
        result
    };
    // With the write lock released, hold the acknowledgement until the
    // synchronous standbys have every commit made so far (ours included).
    if result.is_ok() {
        server
            .sync_quorum
            .wait_for(server.replication_feed.durable_seq())?;
    }
    result
}

fn sql_session_for_server<'db>(server: &PgWireServer, db: &'db mut BicDb) -> SqlSession<'db> {
    match server.config.security_context.clone() {
        Some(ctx) => SqlSession::new_secure(db, ctx),
        None => SqlSession::new(db),
    }
}

fn sql_session_shared_for_server<'db>(server: &PgWireServer, db: &'db BicDb) -> SqlSession<'db> {
    match server.config.security_context.clone() {
        Some(ctx) => SqlSession::new_shared_secure(db, ctx),
        None => SqlSession::new_shared(db),
    }
}

fn with_connection_guc_state<'db>(
    session: SqlSession<'db>,
    server: &PgWireServer,
    state: &ConnectionState,
) -> SqlSession<'db> {
    session
        .with_security_context(state.security_context.clone())
        .with_session_guc_state(state.session_state.clone())
        .with_snapshot_floor(state.last_commit_seq)
        .with_host_subtransaction(!state.savepoints.is_empty())
        .with_implicit_simple_batch(state.implicit_simple_transaction)
        .with_runtime(Arc::new(PgWireSqlRuntime {
            connection_id: state.connection_id,
            in_transaction: state.in_transaction,
            caller_delegated: state.delegated_identity.is_some(),
            caller_delegation_protected: state.activity_delegation_protected,
            authenticated_role: state.user.clone(),
            authenticated_transport: state.backend_termination.is_some(),
            auth_path: server.auth_path.clone(),
            advisory_locks: Arc::clone(&server.advisory_locks),
            notifications: Arc::clone(&server.notifications),
            connections: Arc::clone(&server.connections),
            cluster: server.cluster.clone(),
        }))
}

fn capture_connection_guc_state(state: &mut ConnectionState, session: &SqlSession<'_>) {
    state.session_state = session.session_guc_state();
}

/// Runs one statement as the bootstrap superuser against a cluster directory
/// that no server has open (the `bicdb branch` commands).
pub fn execute_cluster_statement(root: impl AsRef<Path>, sql: &str) -> Result<SqlResult> {
    let cluster = PgWireCluster::open(root, "bicdb", PgWireConfig::default())?;
    let server = cluster.default_server()?;
    let mut state = ConnectionState::new(0, "bicdb".to_string(), None);
    state
        .session_state
        .insert_session_guc("database".to_string(), cluster.default_database());
    execute_server_sql(&server, &mut state, sql)
}

fn execute_server_sql(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    sql: &str,
) -> Result<SqlResult> {
    execute_server_sql_with_options(server, state, sql, true)
}

fn execute_server_sql_with_options(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    sql: &str,
    enforce_max_result_rows: bool,
) -> Result<SqlResult> {
    let normalized = normalize_executable_sql(sql);
    execute_server_sql_with_options_normalized(
        server,
        state,
        sql,
        &normalized,
        enforce_max_result_rows,
    )
}

fn acquire_postgres_statement_snapshot(
    server: &PgWireServer,
    state: &mut ConnectionState,
    execution_cancellation: Option<&CancellationToken>,
    requires_snapshot: impl FnOnce() -> bool,
) -> Result<()> {
    if state.failed_transaction || bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile)
    {
        return Ok(());
    }
    if let Some(tx) = state.tx.as_mut() {
        if !tx.statement_snapshot_acquired() && requires_snapshot() {
            // Sample before refreshing so a subsequent replica apply cannot
            // make the newly pinned snapshot look fresher than it is.
            let watermark = *server.replica_read_watermark.lock().unwrap();
            if state.session_state.transaction_is_serializable() {
                let preparation_cancellation;
                let cancellation = match execution_cancellation {
                    Some(cancellation) => cancellation,
                    None => {
                        let deadline = (!server.config.query_timeout.is_zero())
                            .then(|| Instant::now() + server.config.query_timeout);
                        preparation_cancellation =
                            CancellationToken::new(state.cancel_token.clone(), deadline);
                        &preparation_cancellation
                    }
                };
                tx.acquire_postgres_serializable_snapshot(
                    state.last_commit_seq,
                    state.session_state.transaction_read_only(),
                    state.session_state.transaction_deferrable(),
                    cancellation,
                )?;
            } else {
                tx.acquire_statement_snapshot(state.last_commit_seq)?;
            }
            state.replica_tx_watermark = watermark;
        }
    }
    Ok(())
}

fn no_explicit_transaction_warning() -> bicdb_sql::SqlNotice {
    bicdb_sql::SqlNotice {
        sqlstate: "25P01".to_string(),
        message: "there is no transaction in progress".to_string(),
        fields: vec![bicdb_sql::SqlErrorField::Severity("WARNING".to_string())],
    }
}

/// `execute_server_sql_with_options` for a caller that already normalized
/// the text (the simple-query path normalizes once per query).
fn execute_server_sql_with_options_normalized(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    sql: &str,
    normalized: &str,
    enforce_max_result_rows: bool,
) -> Result<SqlResult> {
    execute_server_sql_normalized(
        server,
        state,
        sql,
        normalized,
        enforce_max_result_rows,
        false,
    )
}

fn execute_server_sql_normalized(
    server: &Arc<PgWireServer>,
    state: &mut ConnectionState,
    sql: &str,
    normalized: &str,
    enforce_max_result_rows: bool,
    standalone_simple_query: bool,
) -> Result<SqlResult> {
    let _prepared_catalog = PreparedStatementCatalogScope::enter(&state.prepared_catalog);
    if [
        "create role ",
        "create user ",
        "alter role ",
        "alter user ",
        "drop role ",
        "drop user ",
    ]
    .iter()
    .any(|prefix| normalized.starts_with(prefix))
    {
        check_sql_credential_changes(&server.auth_path, sql)?;
    }
    let two_phase_command =
        bicdb_sql::two_phase::parse_two_phase_command(sql).map_err(PgWireError::from)?;
    let transaction_end = delegation::transaction_end(sql, normalized)?;
    if !matches!(
        transaction_end,
        Some(delegation::TransactionEnd::Rollback { .. })
    ) && !(transaction_end.is_some() && state.failed_transaction)
    {
        delegation::validate_delegation(server, state)?;
    }
    let server_status_query = is_server_status_query_normalized(normalized);
    let pin_under_execution_admission =
        state.session_state.transaction_is_serializable() && !server_status_query;
    if !pin_under_execution_admission {
        acquire_postgres_statement_snapshot(server, state, None, || {
            bicdb_sql::postgres_execution_requires_snapshot(sql)
        })?;
    }
    if server_status_query {
        let gucs = state.session_state.session_gucs();
        let configuration_user = gucs
            .get("role")
            .filter(|role| !role.is_empty() && !role.eq_ignore_ascii_case("none"))
            .or_else(|| gucs.get("session_authorization"))
            .map(String::as_str)
            .unwrap_or(state.user.as_str());
        if let Some(result) = execute_server_virtual_query_for_normalized(
            server,
            sql,
            normalized,
            Some(VirtualQueryCaller {
                connection_id: state.connection_id,
                user: if normalized == "select * from bicdb_server_configuration" {
                    configuration_user
                } else {
                    state.user.as_str()
                },
            }),
        )? {
            return Ok(result);
        }
    }
    if let Some(cluster) = server.cluster.as_ref().and_then(Weak::upgrade) {
        match parse_database_ddl(sql)? {
            Some(DatabaseDdl::Create {
                name,
                owner,
                template,
            }) => {
                if state.in_transaction {
                    return Err(PgWireError::Server(
                        "CREATE DATABASE cannot run inside a transaction block".to_string(),
                    ));
                }
                return cluster.create_database(
                    server,
                    state,
                    sql,
                    &name,
                    owner.as_deref(),
                    template.as_deref(),
                );
            }
            Some(DatabaseDdl::Drop {
                name,
                if_exists,
                force,
            }) => {
                if state.in_transaction {
                    return Err(PgWireError::Server(
                        "DROP DATABASE cannot run inside a transaction block".to_string(),
                    ));
                }
                return cluster.drop_database(server, state, sql, &name, if_exists, force);
            }
            _ => {}
        }
        if let Some(statement) = parse_branch_statement(normalized) {
            return cluster.execute_branch_statement(server, state, statement);
        }
    }
    if normalized.starts_with("select ")
        || normalized.starts_with("with ")
        || normalized.starts_with("explain ")
    {
        region_reads::check(
            server,
            &state.session_state,
            if state.in_transaction && state.tx_fixed_snapshot {
                Some(state.replica_tx_watermark)
            } else {
                None
            },
        )?;
    }
    if let Some(result) = high_availability::execute_switchover(server, state, sql)? {
        return Ok(result);
    }
    if let Some(result) = backups::execute(server, state, sql)? {
        return Ok(result);
    }
    let role_permit = workload::admit(server, &state.user, state.security_context.as_ref(), sql)?;
    let memory_scope = bicdb_core::query_budget::QueryMemoryScope::new(role_permit.memory_bytes);
    let permit = match server.acquire_query(query_kind_for_normalized_sql(normalized)) {
        Ok(permit) => permit,
        Err(PgWireError::QueryTimedOut) => {
            server.record_cancel_metadata(state.connection_id, "timeout", "57014");
            return Err(PgWireError::QueryTimedOut);
        }
        Err(error) => return Err(error),
    };
    let _permit = PausableQueryPermit::new(permit);
    if state.take_cancel_request() {
        server.canceled_queries.fetch_add(1, Ordering::SeqCst);
        server.record_cancel_metadata(state.connection_id, "cancel", "57014");
        return Err(PgWireError::QueryCanceled);
    }
    state.last_query_at = Some(unix_timestamp());

    let started = Instant::now();
    // The session's statement_timeout (SET [LOCAL] statement_timeout) bounds
    // the statement together with the server/role limit; the shorter wins.
    let gucs = state.session_state.session_gucs();
    let session_timeout = session_timeout_duration(gucs, "statement_timeout")
        .filter(|session| role_permit.timeout.is_zero() || *session <= role_permit.timeout);
    let timeout = session_timeout.unwrap_or(role_permit.timeout);
    let deadline = (!timeout.is_zero()).then(|| Instant::now() + timeout);
    let row_lock_timeout = if bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile) {
        None
    } else {
        session_timeout_duration(gucs, "lock_timeout")
    };
    let cancellation = CancellationToken::new(state.cancel_token.clone(), deadline)
        .with_row_lock_timeout(row_lock_timeout)
        .with_wait_admission(_permit.observer());
    let transaction_control = if is_transaction_control_candidate(normalized) {
        Some(
            bicdb_sql::parse_transaction_control_for_session(
                sql,
                &server.config.sql_profile,
                state.session_state.transaction_read_only(),
            )
            .map_err(PgWireError::from)?,
        )
    } else {
        None
    };
    if is_write_sql(normalized) {
        ensure_server_writable(server)?;
    }
    set_active_query(server, state, sql);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        if pin_under_execution_admission {
            acquire_postgres_statement_snapshot(server, state, Some(&cancellation), || {
                bicdb_sql::postgres_execution_requires_snapshot(sql)
            })?;
        }
        if transaction_control == Some(Some(TransactionControl::Begin)) && state.in_transaction {
            // PostgreSQL: BEGIN inside an explicit transaction block warns and keeps the
            // block, but still applies its modes as SET TRANSACTION would
            // (`START TRANSACTION READ ONLY` makes the open block read-only).
            if state.failed_transaction {
                return Err(PgWireError::InFailedTransaction);
            }
            if let Some(modes) = nested_begin_modes(normalized) {
                let set_sql = format!("set transaction {modes}");
                let set_normalized = normalize_executable_sql(&set_sql);
                execute_server_transaction_sql(
                    server,
                    state,
                    &set_sql,
                    &set_normalized,
                    &cancellation,
                )?;
                state.tx_fixed_snapshot = state.tx.as_ref().is_some_and(|tx| {
                    tx.isolation() != bicdb_core::TransactionIsolation::ReadCommitted
                });
            }
            let mut result = SqlResult::command("BEGIN");
            let implicit_simple = std::mem::take(&mut state.implicit_simple_transaction);
            let implicit_extended = std::mem::take(&mut state.implicit_extended_transaction);
            if !implicit_simple && implicit_extended.is_none() {
                result.notices.push(bicdb_sql::SqlNotice {
                    sqlstate: "25001".to_string(),
                    message: "there is already a transaction in progress".to_string(),
                    fields: vec![bicdb_sql::SqlErrorField::Severity("WARNING".to_string())],
                });
            }
            Ok(result)
        } else if transaction_control == Some(Some(TransactionControl::Begin)) {
            let deferrable = if bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile) {
                None
            } else {
                bicdb_sql::postgres_transaction_deferrability(sql)?
            };
            let modes_sql = deferrable
                .as_ref()
                .map_or(sql, |(stripped, _)| stripped.as_str());
            let result = begin_buffered_transaction(server, state);
            if result.is_ok() {
                if let Some(read_only) = bicdb_sql::parse_transaction_read_only(modes_sql)? {
                    state
                        .session_state
                        .set_transaction_read_only_label(read_only)?;
                }
                if let Some(isolation) = bicdb_sql::parse_transaction_isolation_for_profile(
                    modes_sql,
                    &server.config.sql_profile,
                )? {
                    let fixed = isolation == "repeatable read" || isolation == "serializable";
                    let tx = state.tx.as_mut().unwrap();
                    if bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile) {
                        tx.set_snapshot_isolation(fixed, state.last_commit_seq)?;
                    } else {
                        tx.set_deferred_snapshot_isolation(fixed, state.last_commit_seq)?;
                    }
                    state
                        .tx
                        .as_mut()
                        .unwrap()
                        .set_statement_write_conflict_check(fixed)?;
                    state.tx_fixed_snapshot = fixed;
                    state
                        .session_state
                        .set_transaction_isolation_label(isolation)?;
                }
                if let Some((_, deferrable)) = deferrable {
                    state.session_state.set_transaction_deferrable(deferrable);
                }
            }
            result
        } else if transaction_control == Some(Some(TransactionControl::SetTransaction)) {
            if state.failed_transaction {
                Err(PgWireError::InFailedTransaction)
            } else {
                if !state.in_transaction
                    && server.config.sql_profile == bicdb_sql::oracle::ORACLE_PREVIEW_PROFILE
                {
                    begin_buffered_transaction(server, state)?;
                }
                if state.in_transaction {
                    let result = execute_server_transaction_sql(
                        server,
                        state,
                        sql,
                        normalized,
                        &cancellation,
                    );
                    state.tx_fixed_snapshot = state.tx.as_ref().is_some_and(|tx| {
                        tx.isolation() != bicdb_core::TransactionIsolation::ReadCommitted
                    });
                    result
                } else {
                    Ok(SqlResult::command("SET"))
                }
            }
        } else if let Some(command) = two_phase_command.clone() {
            two_phase::execute(server, state, command, &cancellation)
        } else if let Some(ending) = transaction_end {
            let had_explicit_block = state.in_transaction
                && !state.implicit_simple_transaction
                && state.implicit_extended_transaction.is_none();
            if !had_explicit_block {
                let command = match ending {
                    delegation::TransactionEnd::Commit { chain: true } => Some("COMMIT"),
                    delegation::TransactionEnd::Rollback { chain: true } => Some("ROLLBACK"),
                    _ => None,
                };
                if let Some(command) = command {
                    return Err(SqlError::InvalidTransactionState {
                        message: format!(
                            "{command} AND CHAIN can only be used in transaction blocks"
                        ),
                    }
                    .into());
                }
            }
            let chain_read_only = state.session_state.transaction_read_only();
            let chain_deferrable = state.session_state.transaction_deferrable();
            let chain_isolation = state
                .session_state
                .session_gucs()
                .get("transaction_isolation")
                .cloned();
            let (mut result, chain) = match ending {
                delegation::TransactionEnd::Commit { chain } if !state.failed_transaction => (
                    commit_buffered_transaction(server, state, &cancellation)?,
                    chain,
                ),
                delegation::TransactionEnd::Commit { chain }
                | delegation::TransactionEnd::Rollback { chain } => {
                    rollback_open_transaction(server, state, Some(&cancellation))?;
                    (SqlResult::command("ROLLBACK"), chain)
                }
            };
            // Notices the deferred triggers reported while committing.
            result.notices.append(&mut state.pending_notices);
            if !had_explicit_block
                && !bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile)
            {
                result.notices.push(no_explicit_transaction_warning());
            }
            if chain {
                let committed_ddl = std::mem::take(&mut state.committed_shared_role_ddl);
                let begin = begin_buffered_transaction(server, state);
                state.committed_shared_role_ddl = committed_ddl;
                begin?;
                state
                    .session_state
                    .set_transaction_read_only_label(chain_read_only)?;
                state
                    .session_state
                    .set_transaction_deferrable(chain_deferrable);
                if let Some(isolation) = chain_isolation {
                    let fixed = isolation == "repeatable read" || isolation == "serializable";
                    let tx = state.tx.as_mut().unwrap();
                    if bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile) {
                        tx.set_snapshot_isolation(fixed, state.last_commit_seq)?;
                    } else {
                        tx.set_deferred_snapshot_isolation(fixed, state.last_commit_seq)?;
                    }
                    state
                        .tx
                        .as_mut()
                        .unwrap()
                        .set_statement_write_conflict_check(fixed)?;
                    state.tx_fixed_snapshot = fixed;
                    state
                        .session_state
                        .set_transaction_isolation_label(&isolation)?;
                }
            }
            Ok(result)
        } else if let Some(command) = parse_savepoint_command(sql, normalized) {
            execute_savepoint_command(server, state, command, &cancellation)
        } else if state.failed_transaction {
            Err(PgWireError::InFailedTransaction)
        } else if let Some(result) = delegation::execute_delegation(server, state, sql)? {
            Ok(result)
        } else if let Some(result) = try_listen_notify_statement(server, state, sql, normalized)? {
            Ok(result)
        } else if let Some(result) =
            concurrent_index::try_execute(server, state, sql, &cancellation)?
        {
            Ok(result)
        } else if let Some(result) = postgres_fdw_route::try_execute(
            server,
            state,
            sql,
            normalized,
            standalone_simple_query,
            &cancellation,
        )? {
            Ok(result)
        } else if state.in_transaction {
            if let Some(result) = execute_server_virtual_query_cancellable(
                server,
                state,
                sql,
                normalized,
                &cancellation,
            )? {
                Ok(result)
            } else {
                execute_server_transaction_sql(server, state, sql, normalized, &cancellation)
            }
        } else if let Some(result) =
            execute_server_virtual_query_cancellable(server, state, sql, normalized, &cancellation)?
        {
            Ok(result)
        } else {
            execute_server_db_sql_for_state(server, state, sql, normalized, &cancellation)
        }
    }))
    .unwrap_or_else(|_| {
        log_operational_event(
            "query.panic_contained",
            "error",
            json!({ "connection_id": state.connection_id }),
        );
        Err(PgWireError::Server(
            "internal query execution panic was contained".to_string(),
        ))
    });

    role_permit.observe(memory_scope.peak_bytes());
    let result = result.and_then(|result| {
        bicdb_core::query_budget::observe(result.memory_estimate());
        role_permit.observe(memory_scope.peak_bytes());
        bicdb_core::query_budget::check()?;
        Ok(result)
    });
    let result = match result {
        Ok(result) => result,
        Err(error) => {
            clear_active_query(server, state);
            return classify_query_interrupt(server, state, error).map_err(|error| {
                if matches!(error, PgWireError::QueryTimedOut)
                    && session_timeout.is_some()
                    && deadline.is_some_and(|deadline| Instant::now() >= deadline)
                    && !bicdb_sql::oracle::is_oracle_profile(&server.config.sql_profile)
                {
                    return SqlError::DataException {
                        sqlstate: "57014",
                        message: "canceling statement due to statement timeout".into(),
                        data_type: None,
                    }
                    .into();
                }
                error
            });
        }
    };

    if !role_permit.timeout.is_zero() && started.elapsed() > role_permit.timeout {
        server.timed_out_queries.fetch_add(1, Ordering::SeqCst);
        state.take_cancel_request();
        server.record_cancel_metadata(state.connection_id, "timeout", "57014");
        clear_active_query(server, state);
        return Err(PgWireError::QueryTimedOut);
    }
    if enforce_max_result_rows && result.rows.len() > server.config.max_result_rows {
        clear_active_query(server, state);
        return Err(PgWireError::Server(format!(
            "query returned {} rows, exceeding max_result_rows {}",
            result.rows.len(),
            server.config.max_result_rows
        )));
    }
    let gucs = state.session_state.session_gucs();
    let shared_role_ddl = shared_role_ddl_statements(sql)
        .into_iter()
        .map(|statement| {
            let setting_capture = bicdb_sql::capture_current_catalog_setting(&statement, gucs)?;
            let sql = bicdb_sql::resolve_role_setting_subject_for_replay(&statement, gucs)
                .unwrap_or(statement);
            Ok(SharedCatalogStatement {
                sql,
                setting_capture,
            })
        })
        .collect::<std::result::Result<Vec<_>, SqlError>>();
    let shared_role_ddl = match shared_role_ddl {
        Ok(statements) => statements,
        Err(error) => {
            clear_active_query(server, state);
            return classify_query_interrupt(server, state, error.into());
        }
    };
    let pending_catalog_bytes = if state.in_transaction {
        shared_role_ddl.iter().fold(0usize, |bytes, statement| {
            bytes.saturating_add(statement.memory_estimate())
        })
    } else {
        0
    };
    let persistent_bytes = state
        .memory_estimate()
        .saturating_sub(state.active_request_bytes)
        .saturating_add(pending_catalog_bytes);
    if let Err(error) = enforce_connection_memory_estimate(persistent_bytes, &server.config) {
        // A resource-limit error aborts the current SQL transaction. Restore
        // its session state now so the rejected mutation cannot keep the
        // connection above the cap and a following ROLLBACK can recover it.
        state.session_state.rollback_transaction();
        let error = classify_memory_error_after_transaction_cleanup(state, &server.config, error);
        clear_active_query(server, state);
        return Err(error);
    }
    maybe_log_slow_query(server, state, sql, result.rows.len(), started.elapsed());

    state.queries_executed += 1;
    server.queries_executed.fetch_add(1, Ordering::SeqCst);
    record_proc_mix_if_enabled(server, &normalized);
    if is_write_sql(&normalized) {
        server.writes_executed.fetch_add(1, Ordering::SeqCst);
    }
    if result.command_tag.as_deref() == Some("DISCARD ALL") {
        state.prepared.clear();
        state.prepared_catalog.clear();
        state.portals.clear();
        state.catalog_cache = SqlSessionCatalogCache::default();
        if let Ok(mut bus) = server.notifications.lock() {
            bus.discard_listens(state.connection_id);
        }
        server
            .advisory_locks
            .unlock_all_session(state.connection_id);
    }
    let mut committed = std::mem::take(&mut state.committed_shared_role_ddl);
    if state.in_transaction {
        state.tx_shared_role_ddl.extend(shared_role_ddl);
    } else {
        committed.extend(shared_role_ddl);
    }
    if !committed.is_empty() {
        let sql = committed
            .iter()
            .map(|statement| statement.sql.as_str())
            .collect::<Vec<_>>()
            .join(";\n");
        sync_role_credentials_after_success(server, &sql);
        if let Some(cluster) = server.cluster.as_ref().and_then(Weak::upgrade) {
            cluster.sync_role_ddl(server, &committed)?;
        }
    }
    clear_active_query(server, state);
    Ok(result)
}

// Role DDL executes inside bicdb-sql, which has no access to the pgwire
// credential store. After a statement batch succeeds, mirror any
// CREATE/ALTER ROLE ... PASSWORD and DROP ROLE into the store so
// least-privilege roles (e.g. NOSUPERUSER NOBYPASSRLS app roles) can
// actually authenticate over the wire.
fn role_credential_changes(sql: &str) -> Vec<(String, PasswordDdl)> {
    let mut changes = Vec::new();
    for statement in split_sql_statements(sql) {
        let trimmed = statement.trim().trim_end_matches(';').trim();
        let lower = trimmed.to_ascii_lowercase();
        let is_create_or_alter = lower.starts_with("create role ")
            || lower.starts_with("create user ")
            || lower.starts_with("alter role ")
            || lower.starts_with("alter user ");
        if is_create_or_alter {
            let rest = &trimmed[lower
                .find(" role ")
                .or_else(|| lower.find(" user "))
                .map(|pos| pos + " role ".len())
                .unwrap_or(trimmed.len())..];
            let Some(name) = rest.split_whitespace().next() else {
                continue;
            };
            let role = name.trim_matches('"').to_ascii_lowercase();
            match extract_password_literal(rest) {
                Some(PasswordDdl::Literal(password)) => {
                    changes.push((role, PasswordDdl::Literal(password)));
                }
                Some(PasswordDdl::Null) => changes.push((role, PasswordDdl::Null)),
                None => {}
            }
        } else if lower.starts_with("drop role ") || lower.starts_with("drop user ") {
            let mut rest = trimmed["drop role ".len()..].trim();
            if rest.to_ascii_lowercase().starts_with("if exists ") {
                rest = rest["if exists ".len()..].trim();
            }
            for name in rest.split(',') {
                let role = name.trim().trim_matches('"').to_ascii_lowercase();
                if !role.is_empty() {
                    changes.push((role, PasswordDdl::Null));
                }
            }
        }
    }
    changes
}

fn check_sql_credential_changes(path: &Path, sql: &str) -> Result<()> {
    let changes = role_credential_changes(sql);
    if changes.is_empty() || !operator_only_credentials(path)? {
        return Ok(());
    }
    let catalog = load_user_catalog(path)?;
    if changes.iter().any(|(role, change)| {
        matches!(change, PasswordDdl::Literal(_)) || catalog.users.contains_key(role)
    }) {
        return check_sql_credential_mutation(path);
    }
    Ok(())
}

fn sync_role_credentials_after_success(server: &Arc<PgWireServer>, sql: &str) {
    for (role, change) in role_credential_changes(sql) {
        let result = match change {
            PasswordDdl::Literal(password) => {
                if password.starts_with("SCRAM-SHA-256$") || password.starts_with("md5") {
                    log_operational_event(
                        "auth.password_sync_skipped",
                        "warning",
                        json!({"role": role, "reason": "pre-hashed passwords are not importable"}),
                    );
                    continue;
                }
                create_user_record(&server.auth_path, &role, &password, None, true)
            }
            PasswordDdl::Null => remove_user_record(&server.auth_path, &role, true),
        };
        if let Err(error) = result {
            log_operational_event(
                "auth.password_sync_failed",
                "warning",
                json!({ "role": role, "error": error.to_string() }),
            );
        }
    }
}

enum PasswordDdl {
    Literal(String),
    Null,
}

// Locate the PASSWORD keyword outside quoted strings, then read the
// following single-quoted literal (with '' escapes) or the NULL keyword.
fn extract_password_literal(statement: &str) -> Option<PasswordDdl> {
    let bytes = statement.as_bytes();
    let lower = statement.to_ascii_lowercase();
    let mut idx = 0;
    let mut keyword_at = None;
    while idx < bytes.len() {
        match bytes[idx] {
            b'\'' => {
                idx += 1;
                while idx < bytes.len() {
                    if bytes[idx] == b'\'' {
                        if bytes.get(idx + 1) == Some(&b'\'') {
                            idx += 2;
                            continue;
                        }
                        break;
                    }
                    idx += 1;
                }
            }
            b'"' => {
                idx += 1;
                while idx < bytes.len() && bytes[idx] != b'"' {
                    idx += 1;
                }
            }
            _ => {
                if lower[idx..].starts_with("password")
                    && (idx == 0 || !bytes[idx - 1].is_ascii_alphanumeric())
                    && !bytes
                        .get(idx + "password".len())
                        .is_some_and(|next| next.is_ascii_alphanumeric() || *next == b'_')
                {
                    keyword_at = Some(idx + "password".len());
                    break;
                }
            }
        }
        idx += 1;
    }
    let after = statement[keyword_at?..].trim_start();
    if after.to_ascii_lowercase().starts_with("null") {
        return Some(PasswordDdl::Null);
    }
    let after = after.strip_prefix('\'')?;
    let mut password = String::new();
    let mut chars = after.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\'' {
            if chars.peek() == Some(&'\'') {
                chars.next();
                password.push('\'');
                continue;
            }
            return Some(PasswordDdl::Literal(password));
        }
        password.push(ch);
    }
    None
}

pub fn remove_user(path: impl AsRef<Path>, username: &str) -> Result<()> {
    remove_user_record(path.as_ref(), username, false)
}

fn remove_user_record(path: &Path, username: &str, sql_origin: bool) -> Result<()> {
    let _lock = lock_user_catalog(path)?;
    let mut catalog = load_user_catalog(path)?;
    if sql_origin && catalog.users.contains_key(username) {
        check_sql_credential_mutation(path)?;
    }
    delegation::write_policy_locked(path, username, None)?;
    if catalog.users.remove(username).is_some() {
        persist_user_catalog(path, &catalog)?;
    }
    Ok(())
}
