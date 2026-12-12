use super::storage_failure::StorageFailureDetail;
use serde::{Deserialize, Serialize};
use task_model::GenerationCommitResult;
use task_model::integrity::IntegritySummary;
use task_model::report::ProgressDetail;
use task_model::report::{ProgressReport, ScanRuntimeState, ScanSnapshot};

use super::task::{MigrationTask, TaskStatus};
use chrono::Utc;
use task_model::migration::MigrationMode;
use uuid::Uuid;

/// 增量任务的条目变化，扫描与迁移保留各自的事件含义。
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct ChangeCounts {
    pub new: u64,
    pub changed: u64,
    pub deleted: u64,
    pub renamed: u64,
}
impl ChangeCounts {
    pub fn from_report(report: &ProgressReport) -> Option<Self> {
        match report.detail {
            ProgressDetail::Incremental {
                new_count,
                changed_count,
                deleted_count,
                renamed_count,
                ..
            } => Some(Self {
                new: new_count,
                changed: changed_count,
                deleted: deleted_count,
                renamed: renamed_count,
            }),
            ProgressDetail::Full { .. } => None,
        }
    }
}

/// 执行统计数据（值对象）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecutionStats {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changes: Option<ChangeCounts>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub integrity: Option<IntegritySummary>,
    #[serde(default)]
    pub skipped_count: u64,
    pub scanned_files: u64,
    pub scanned_dirs: u64,
    pub total_bytes: u64,
    pub transferred_bytes: u64,
    pub error_count: u64,
    pub duration_secs: f64,
    pub avg_speed_bytes_per_sec: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scan: Option<ScanSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scan_runtime: Option<ScanRuntimeState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub generation_commit_result: Option<GenerationCommitResult>,
}

impl From<&ProgressReport> for ExecutionStats {
    fn from(report: &ProgressReport) -> Self {
        let totals = report.detail.totals();
        Self {
            changes: ChangeCounts::from_report(report),
            integrity: report.final_stats.as_ref().and_then(|stats| stats.integrity),
            skipped_count: report.skipped_count,
            scanned_files: totals.scanned_files,
            scanned_dirs: totals.scanned_dirs,
            total_bytes: totals.total_bytes,
            transferred_bytes: totals.transferred_bytes,
            error_count: totals.error_count,
            duration_secs: report.elapsed_secs,
            avg_speed_bytes_per_sec: report.speed_bytes_per_sec,
            scan: report.scan.clone(),
            scan_runtime: report.scan_runtime.clone(),
            generation_commit_result: report.generation_commit_result,
        }
    }
}

/// 执行类型
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionType {
    Full,
    Incremental,
}

impl From<MigrationMode> for ExecutionType {
    fn from(mode: MigrationMode) -> Self {
        match mode {
            MigrationMode::Full => Self::Full,
            MigrationMode::Incremental => Self::Incremental,
        }
    }
}

impl std::fmt::Display for ExecutionType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Full => write!(f, "full"),
            Self::Incremental => write!(f, "incremental"),
        }
    }
}

impl std::str::FromStr for ExecutionType {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "full" => Ok(Self::Full),
            "incremental" => Ok(Self::Incremental),
            other => Err(format!("unknown execution type: {other}")),
        }
    }
}

/// `TaskExecution` 实体 — 任务执行历史记录
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskExecution {
    pub id: String,
    pub task_id: String,
    pub execution_type: Option<ExecutionType>,
    pub status: TaskStatus,
    pub started_at: chrono::DateTime<chrono::Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stats: Option<ExecutionStats>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_error: Option<StorageFailureDetail>,
}

impl TaskExecution {
    pub(crate) fn start(task: &MigrationTask, execution_type: Option<ExecutionType>) -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            task_id: task.id.clone(),
            execution_type,
            status: TaskStatus::Running,
            started_at: Utc::now(),
            finished_at: None,
            stats: None,
            error_message: None,
            storage_error: None,
        }
    }
}

/// 日志级别
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum LogLevel {
    Info,
    Warn,
    Error,
}

impl std::fmt::Display for LogLevel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Info => write!(f, "info"),
            Self::Warn => write!(f, "warn"),
            Self::Error => write!(f, "error"),
        }
    }
}

impl std::str::FromStr for LogLevel {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "info" => Ok(Self::Info),
            "warn" => Ok(Self::Warn),
            "error" => Ok(Self::Error),
            other => Err(format!("unknown log level: {other}")),
        }
    }
}

/// `TaskLog` 值对象 — 任务执行日志
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskLog {
    pub id: String,
    pub execution_id: String,
    pub level: LogLevel,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_path: Option<String>,
    pub created_at: chrono::DateTime<chrono::Utc>,
}
