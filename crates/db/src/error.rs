//! 数据库错误处理模块
//!
//! 该模块定义了数据库操作中可能发生的各种错误类型，使用thiserror库实现：
//! 1. 统一的错误类型枚举
//! 2. 从各种底层错误类型的自动转换
//! 3. 友好的错误信息
//! 4. 结果类型别名

// 标准库
// 无

// 外部crate
use clickhouse::error::Error as ClickHouseError;
use data_mover::model::SnapshotDecodeError;
use hyper_util::client::legacy::Error as HyperClientError;
use std::error::Error as StdError;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;

#[derive(Debug, Error)]
#[error("scan cancellation deadline expired; remote request completion is unconfirmed")]
pub(crate) struct ScanCancellationDeadline;

/// 集群暂存表需要独立清理的两个对象。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TemporaryPart {
    Route,
    Storage,
}

/// 数据库操作的错误类型定义
/// 使用thiserror库实现错误处理和转换
#[derive(Error, Debug)]
pub enum DatabaseError {
    #[error("改名身份编码无效，{0}")]
    HandleEncoding(#[source] hex::FromHexError),
    #[error("根目录原值编码无效: {source}")]
    CopyRootSnapshotEncoding {
        #[source]
        source: hex::FromHexError,
    },
    #[error("迁移代次记录无效: {field}")]
    CopyGenerationInvalid { field: &'static str },
    #[error("迁移代次记录序列化失败: {source}")]
    CopyGenerationJson {
        #[source]
        source: serde_json::Error,
    },
    #[error("删源代次的 base 清理尚未确认，仍有 {remaining} 行；代次 {sequence}")]
    CopyBaseRetirementIncomplete { sequence: u64, remaining: u64 },
    #[error("删源代次 {sequence} 的 base 清理失败: {source}")]
    CopyBaseRetirementFailed {
        sequence: u64,
        #[source]
        source: Box<DatabaseError>,
    },
    #[error("删源代次 base 清理失败: {cleanup}; 失败代次记录保存也失败: {reporting}")]
    CopyBaseRetirementReportingFailed {
        #[source]
        cleanup: Box<DatabaseError>,
        reporting: Box<DatabaseError>,
    },
    #[error(transparent)]
    MigrationPolicy(#[from] task_model::TaskModelError),
    #[error("本轮复制代次提交仍待确认")]
    CopyGenerationCommitUnconfirmed,
    #[error("本轮复制执行身份尚未准备，拒绝查询删源或目录收尾候选")]
    CopyExecutionUnavailable,
    #[error(
        "Cannot determine rename for {path}: {reason}; confirmed missing paths={confirmed_paths}, current observed paths={observed_paths}"
    )]
    RenameAssociationInvalid {
        path: String,
        reason: &'static str,
        confirmed_paths: usize,
        observed_paths: usize,
    },
    #[error("Notification request timed out; its outcome is unconfirmed: {source}")]
    NotificationRequestTimedOut {
        #[source]
        source: tokio::time::error::Elapsed,
    },
    #[error("Invalid notification archive field: {field}")]
    NotificationRecordInvalid { field: &'static str },
    #[error("Invalid notification JSON payload: {source}")]
    NotificationPayloadJson {
        #[source]
        source: serde_json::Error,
    },
    #[error("Notification archive batch exceeds bounds: records={records}, payload_bytes={bytes}")]
    NotificationBatchTooLarge { records: usize, bytes: usize },
    #[error("ClickHouse could not confirm a majority of configured replicas in every shard")]
    ClusterProbeIncomplete,
    #[error("ClickHouse operation requires all configured replicas to respond")]
    ClusterMembersMissing,
    #[error("ClickHouse DDL was not sent because membership verification failed: {source}")]
    DdlGuardFailed {
        #[source]
        source: Box<DatabaseError>,
    },
    #[error("ClickHouse catalogue {table} still has pending DDL; finish recovery before reuse")]
    CatalogueDdlPending { table: String },
    #[error("ClickHouse table {table} is missing on a responding replica")]
    ClusterTableIncomplete { table: String },
    #[error("ClickHouse replica deadline elapsed before synchronization of {table} could restart")]
    ReplicaSyncNotStarted { table: String },
    #[error("ClickHouse replication for {table} could not be confirmed before the deadline")]
    ReplicaNotReady { table: String },
    #[error("ClickHouse replica deadline prevented retry of {table}: {source}")]
    ReplicaReadDeadline { table: String, source: Arc<DatabaseError> },
    #[error("ClickHouse snapshot failed on {side}: {source}, other table: {other}")]
    SnapshotPairFailed {
        side: &'static str,
        #[source]
        source: Box<DatabaseError>,
        other: Box<DatabaseError>,
    },
    #[error("ClickHouse connectivity monitor ended unexpectedly")]
    ConnectivityMonitorStopped,
    #[error("ClickHouse scan request failed: {source}")]
    ScanRequestFailed {
        #[source]
        source: Arc<DatabaseError>,
    },
    #[error("ClickHouse 请求在 {phase} 阶段失败: {source}")]
    RequestFailureInPhase {
        phase: &'static str,
        #[source]
        source: Box<DatabaseError>,
    },
    #[error("ClickHouse unavailable after {recovery_window:?} recovery: {source}; termination: {termination:?}")]
    ScanDatabaseUnavailable {
        recovery_window: Duration,
        #[source]
        source: Arc<DatabaseError>,
        termination: Option<Box<DatabaseError>>,
    },
    #[error("ClickHouse health probe timed out: {source}")]
    ProbeTimeout {
        #[source]
        source: tokio::time::error::Elapsed,
    },
    #[error("Scan database operation cancelled before starting another request")]
    ScanCancelled,
    #[cfg(feature = "lab-fault-injection")]
    #[error("Lab failure after durable events, before base update")]
    LabScanAfterEvents,
    #[error("System clock is before the epoch: {0}")]
    SystemClock(#[from] std::time::SystemTimeError),
    #[error("Integer conversion failed: {0}")]
    IntegerConversion(#[from] std::num::TryFromIntError),
    #[error("Invalid native scan observation: {0}")]
    ObservationModel(#[from] data_mover::model::ModelValueError),
    #[error("Observation tag serialization failed: {0}")]
    ObservationJson(#[from] serde_json::Error),
    /// data-mover 拒绝数据库中损坏或未知版本的 opaque observation snapshot。
    #[error("Observation snapshot codec error: {0}")]
    SnapshotDecode(#[from] SnapshotDecodeError),

    /// 可查询列与同一行的 opaque snapshot 不一致。
    #[error("Observation query projection mismatch in field {field}")]
    ObservationProjectionMismatch { field: &'static str },

    #[error("Catalogue batch failed: {source}; staging cleanup also failed: {cleanup}")]
    CatalogueBatchCleanupFailed {
        #[source]
        source: Box<DatabaseError>,
        cleanup: Box<DatabaseError>,
    },
    #[error("Temporary {part:?} drop failed: {source}")]
    TemporaryDropFailed {
        part: TemporaryPart,
        #[source]
        source: Box<DatabaseError>,
    },
    #[error("Temporary route drop failed: {route}; storage drop also failed: {storage}")]
    TemporaryDropsFailed {
        #[source]
        route: Box<DatabaseError>,
        storage: Box<DatabaseError>,
    },
    #[error("ClickHouse comparison staging cleanup exceeded the shutdown deadline: {source}")]
    ComparisonCleanupTimeout {
        #[source]
        source: tokio::time::error::Elapsed,
    },

    /// `ClickHouse` 数据库相关错误
    /// 从 `clickhouse` 库的错误类型自动转换
    #[error("ClickHouse error: {0}")]
    ClickHouseError(#[source] clickhouse::error::Error),

    #[error("ClickHouse request termination could not be confirmed; last acknowledged checkpoint retained: {source}")]
    ScanTerminationUnconfirmed {
        #[source]
        source: clickhouse::error::Error,
    },

    #[error("ClickHouse response was lost; request outcome is unconfirmed: {source}")]
    RequestOutcomeUnconfirmed {
        #[source]
        source: clickhouse::error::Error,
    },

    /// 配置错误
    /// 当数据库配置无效或不完整时触发
    #[error("Configuration error: {0}")]
    ConfigError(String),

    /// 数据库禁用错误
    /// 当尝试使用已禁用的数据库时触发
    #[error("Database disabled error")]
    DatabaseDisabledError(),

    /// 表不存在错误
    /// 当尝试访问不存在的表时触发
    #[error("Table not found: {0}")]
    TableNotFound(String),

    /// 数据库连接错误
    /// 无法建立或保持数据库连接时触发
    #[error("Connection error: {0}")]
    ConnectionError(String),

    /// SQL查询错误
    /// 执行SQL查询时发生错误时触发
    #[error("Query error: {0}")]
    QueryError(String),

    /// IO操作错误
    /// 文件或网络IO操作失败时触发
    #[error("IO error: {0}")]
    IoError(#[from] std::io::Error),

    /// UUID生成或解析错误
    /// 处理UUID值时发生错误时触发
    #[error("UUID error: {0}")]
    UuidError(#[from] uuid::Error),

    /// 异步任务执行错误
    /// 当异步任务执行失败时触发
    #[error("Task join error: {0}")]
    TaskJoinError(#[from] tokio::task::JoinError),

    /// 事务错误
    /// 事务处理过程中发生错误时触发
    #[error("Transaction error: {0}")]
    TransactionError(String),

    /// 并发错误
    /// 并发数据库操作时发生错误时触发
    #[error("Concurrency error: {0}")]
    ConcurrencyError(String),

    /// 数据转换错误
    /// 数据转换过程中发生错误时触发
    #[error("Data conversion error: {0}")]
    ConversionError(String),

    /// 工具层错误
    /// 从utils crate传播的错误，保留完整类型信息
    #[error("Utils error: {0}")]
    UtilsError(#[from] utils::error::UtilsError),
}

/// 数据库操作的结果类型别名
/// 封装了 `DatabaseError` 作为错误类型
pub type Result<T> = std::result::Result<T, DatabaseError>;

impl From<clickhouse::error::Error> for DatabaseError {
    fn from(source: clickhouse::error::Error) -> Self {
        let mut cause: Option<&(dyn StdError + 'static)> = Some(&source);
        while let Some(error) = cause {
            if error.is::<ScanCancellationDeadline>() {
                return Self::ScanTerminationUnconfirmed { source };
            }
            // io::Error 的 source 可能跳过自定义内层，SDK Other 也未声明 source。
            cause = if let Some(io) = error.downcast_ref::<std::io::Error>() {
                io.get_ref().map(|inner| inner as &(dyn StdError + 'static))
            } else if let Some(clickhouse::error::Error::Other(inner)) =
                error.downcast_ref::<clickhouse::error::Error>()
            {
                Some(inner.as_ref())
            } else {
                error.source()
            };
        }
        let unconfirmed = match &source {
            clickhouse::error::Error::Network(error) => !error
                .downcast_ref::<HyperClientError>()
                .is_some_and(HyperClientError::is_connect),
            clickhouse::error::Error::TimedOut => true,
            clickhouse::error::Error::Other(error) => error.is::<std::io::Error>(),
            _ => false,
        };
        if unconfirmed {
            Self::RequestOutcomeUnconfirmed { source }
        } else {
            Self::ClickHouseError(source)
        }
    }
}

/// 只读扫描预检的失败原因，不包含服务器返回的诊断文本。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanPreflightFailure {
    Configuration,
    AccessDenied,
    Connectivity,
    Cancelled,
    Other,
}

impl DatabaseError {
    pub fn scan_preflight_failure(&self) -> ScanPreflightFailure {
        match self {
            Self::DdlGuardFailed { source }
            | Self::RequestFailureInPhase { source, .. }
            | Self::TemporaryDropFailed { source, .. } => source.scan_preflight_failure(),
            Self::ScanRequestFailed { source } | Self::ScanDatabaseUnavailable { source, .. } => {
                source.scan_preflight_failure()
            }
            Self::ConfigError(_) => ScanPreflightFailure::Configuration,
            _ if self.is_confirmed_scan_cancellation() => ScanPreflightFailure::Cancelled,
            _ if self.is_transient_connectivity_failure() => ScanPreflightFailure::Connectivity,
            Self::ClickHouseError(ClickHouseError::BadResponse(message)) => {
                match server_error_code(message) {
                    // UNKNOWN_DATABASE / CLUSTER_DOESNT_EXIST
                    Some(81 | 701) => ScanPreflightFailure::Configuration,
                    Some(192..=194 | 497 | 516) => ScanPreflightFailure::AccessDenied,
                    _ if matches!(message.as_str(), "401 Unauthorized" | "403 Forbidden") => {
                        ScanPreflightFailure::AccessDenied
                    }
                    _ => ScanPreflightFailure::Other,
                }
            }
            _ => ScanPreflightFailure::Other,
        }
    }

    /// 日志只暴露稳定分类和服务端数字码，原始响应可能含 SQL 或绑定值，留在 typed cause 中。
    pub fn diagnostic_class(&self) -> (&'static str, Option<u32>) {
        match self {
            Self::RenameAssociationInvalid { .. } => ("rename_association_invalid", None),
            Self::ReplicaReadDeadline { source, .. }
            | Self::ScanRequestFailed { source }
            | Self::ScanDatabaseUnavailable { source, .. } => source.diagnostic_class(),
            Self::DdlGuardFailed { source }
            | Self::RequestFailureInPhase { source, .. }
            | Self::SnapshotPairFailed { source, .. }
            | Self::TemporaryDropFailed { source, .. } => source.diagnostic_class(),
            Self::ScanTerminationUnconfirmed { .. } => ("termination_unconfirmed", None),
            Self::RequestOutcomeUnconfirmed { .. } => ("request_unconfirmed", None),
            Self::ProbeTimeout { .. } => ("probe_timeout", None),
            Self::ClusterProbeIncomplete => ("cluster_unavailable", None),
            Self::ClusterMembersMissing => ("cluster_members_missing", None),
            Self::CatalogueDdlPending { .. } => ("catalogue_ddl_pending", None),
            Self::ClusterTableIncomplete { .. } => ("cluster_table_incomplete", None),
            Self::ReplicaSyncNotStarted { .. } => ("replica_sync_not_started", None),
            Self::ReplicaNotReady { .. } => ("replica_not_ready", None),
            Self::ConnectivityMonitorStopped => ("monitor_stopped", None),
            Self::TemporaryDropsFailed { .. } => ("temporary_drops_failed", None),
            Self::ComparisonCleanupTimeout { .. } => ("comparison_cleanup_timeout", None),
            Self::ScanCancelled => ("cancelled", None),
            Self::ClickHouseError(clickhouse::error::Error::BadResponse(message)) => {
                ("server_response", server_error_code(message))
            }
            Self::ClickHouseError(_) => ("client_error", None),
            _ => ("database_error", None),
        }
    }
    /// SDK 在网关给出正文时会丢掉 HTTP 状态。无法识别的提交响应需要据持久记录查证。
    pub(crate) fn scan_commit_response(source: clickhouse::error::Error) -> Self {
        if matches!(
            &source,
            clickhouse::error::Error::BadResponse(message)
                if server_error_code(message).is_none()
                    && !matches!(message.as_str(), "400 Bad Request" | "401 Unauthorized" | "403 Forbidden")
        ) {
            return Self::RequestOutcomeUnconfirmed { source };
        }
        Self::from(source)
    }

    pub(crate) fn request_was_not_sent(&self) -> bool {
        match self {
            Self::DdlGuardFailed { .. } => true,
            Self::ScanRequestFailed { source } => source.request_was_not_sent(),
            Self::RequestFailureInPhase { source, .. } | Self::TemporaryDropFailed { source, .. } => {
                source.request_was_not_sent()
            }
            Self::ClickHouseError(clickhouse::error::Error::Network(error)) => error
                .downcast_ref::<HyperClientError>()
                .is_some_and(HyperClientError::is_connect),
            _ => false,
        }
    }
    pub fn is_transient_connectivity_failure(&self) -> bool {
        match self {
            Self::SnapshotPairFailed { source, other, .. } => {
                source.is_transient_connectivity_failure() && other.is_transient_connectivity_failure()
            }
            Self::ProbeTimeout { .. } | Self::ClusterProbeIncomplete | Self::NotificationRequestTimedOut { .. } => true,
            Self::ScanRequestFailed { source } | Self::ScanDatabaseUnavailable { source, .. } => {
                source.is_transient_connectivity_failure()
            }
            Self::DdlGuardFailed { source }
            | Self::RequestFailureInPhase { source, .. }
            | Self::TemporaryDropFailed { source, .. } => source.is_transient_connectivity_failure(),
            Self::RequestOutcomeUnconfirmed { .. } => true,
            Self::ClickHouseError(source) => match source {
                clickhouse::error::Error::Network(_) | clickhouse::error::Error::TimedOut => true,
                clickhouse::error::Error::Other(error) => error.is::<std::io::Error>(),
                clickhouse::error::Error::BadResponse(message) => matches!(
                    server_error_code(message),
                    Some(198 | 209 | 210 | 254 | 265 | 279 | 285 | 286 | 289 | 297)
                ),
                _ => false,
            },
            _ => false,
        }
    }
    pub fn is_confirmed_scan_cancellation(&self) -> bool {
        match self {
            Self::TemporaryDropFailed { source, .. } => source.is_confirmed_scan_cancellation(),
            Self::CatalogueBatchCleanupFailed { source, cleanup } => {
                source.is_confirmed_scan_cancellation() && cleanup.is_confirmed_scan_cancellation()
            }
            Self::TemporaryDropsFailed { route, storage } => {
                route.is_confirmed_scan_cancellation() && storage.is_confirmed_scan_cancellation()
            }
            Self::SnapshotPairFailed { source, other, .. } => {
                source.is_confirmed_scan_cancellation() && other.is_confirmed_scan_cancellation()
            }
            Self::ScanCancelled => true,
            Self::RequestFailureInPhase { source, .. } => source.is_confirmed_scan_cancellation(),
            Self::ClickHouseError(clickhouse::error::Error::BadResponse(message)) => {
                let code = server_error_code(message);
                // 服务端明确确认 QUERY_WAS_CANCELLED / QUERY_WAS_CANCELLED_BY_CLIENT。
                matches!(code, Some(394 | 735))
            }
            _ => false,
        }
    }
}

fn server_error_code(message: &str) -> Option<u32> {
    message
        .trim_start()
        .strip_prefix("Code:")
        .and_then(|text| text.trim_start().split('.').next())
        .and_then(|text| text.parse().ok())
}
