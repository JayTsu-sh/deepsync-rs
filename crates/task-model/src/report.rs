//! 任务进度、终态结果和分布统计。扫描检查点与回调使用同一份逻辑快照。
use crate::diagnostics::{CallbackIdentity, DiagnosticBatch};
use crate::integrity::IntegritySummary;
use crate::{GenerationCommitResult, migration::MigrationReport};
use serde::{Deserialize, Serialize};

mod counts;
mod extensions;
mod scan;
pub use counts::{DeltaCounts, ErrorStats};
pub use scan::{
    EntryKindCounts, MetadataStatisticCapability, ScanCapabilities, ScanCounts, ScanSnapshot, StatisticSupport,
};

/// 扫描目录汇总的首要排序指标。
#[derive(Debug, Default, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AnalysisMetric {
    #[default]
    Size,
    Count,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum ProgressDetail {
    Full {
        scanned_files: u64,
        scanned_dirs: u64,
        total_bytes: u64,
        transferred_bytes: u64,
        error_count: u64,
    },
    Incremental {
        scanned_files: u64,
        scanned_dirs: u64,
        scanned_symlinks: u64,
        scanned_size: u64,
        transferred_bytes: u64,
        error_count: u64,
        new_count: u64,
        new_size: u64,
        changed_count: u64,
        changed_size: u64,
        deleted_count: u64,
        deleted_size: u64,
        renamed_count: u64,
        renamed_size: u64,
    },
}

/// 按统一口径展示进度与执行历史。全量的文件数已经包含软链接。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProgressTotals {
    pub scanned_files: u64,
    pub scanned_dirs: u64,
    pub total_bytes: u64,
    pub transferred_bytes: u64,
    pub error_count: u64,
}

impl ProgressDetail {
    /// 全量合计普通文件和软链接，增量保留两类明细。字节口径由统计来源决定。
    pub fn set_scanned(&mut self, files: u64, links: u64, dirs: u64, bytes: u64) {
        match self {
            Self::Full {
                scanned_files,
                scanned_dirs,
                total_bytes,
                ..
            } => {
                *scanned_files = files + links;
                *scanned_dirs = dirs;
                *total_bytes = bytes;
            }
            Self::Incremental {
                scanned_files,
                scanned_dirs,
                scanned_symlinks,
                scanned_size,
                ..
            } => {
                *scanned_files = files;
                *scanned_dirs = dirs;
                *scanned_symlinks = links;
                *scanned_size = bytes;
            }
        }
    }

    pub fn totals(&self) -> ProgressTotals {
        match *self {
            Self::Full {
                scanned_files,
                scanned_dirs,
                total_bytes,
                transferred_bytes,
                error_count,
            } => ProgressTotals {
                scanned_files,
                scanned_dirs,
                total_bytes,
                transferred_bytes,
                error_count,
            },
            Self::Incremental {
                scanned_files,
                scanned_symlinks,
                scanned_dirs,
                scanned_size,
                transferred_bytes,
                error_count,
                ..
            } => ProgressTotals {
                scanned_files: scanned_files.saturating_add(scanned_symlinks),
                scanned_dirs,
                total_bytes: scanned_size,
                transferred_bytes,
                error_count,
            },
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ScanRuntimePhase {
    #[default]
    Running,
    Recovering,
    Failed,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct ScanRuntimeState {
    pub state: ScanRuntimePhase,
    pub network_faults: u64,
    pub recovery_attempts: u64,
    pub successful_recoveries: u64,
    pub current_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProgressReport {
    pub target_preserved_count: u64,
    #[serde(default)]
    pub skipped_count: u64,
    pub job_id: String,
    pub job_type: String,
    pub elapsed_secs: f64,
    pub speed_bytes_per_sec: f64,
    pub detail: ProgressDetail,
    /// 当前文件尚未发布的本轮确认写入字节。
    #[serde(default)]
    pub in_flight_bytes: u64,
    pub is_final: bool,
    #[serde(default)]
    pub diagnostics_complete: bool,
    #[serde(default)]
    pub task_error_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scan: Option<ScanSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub callback_identity: Option<CallbackIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diagnostics: Option<DiagnosticBatch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scan_runtime: Option<ScanRuntimeState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub generation_commit_result: Option<GenerationCommitResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub migration: Option<MigrationReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub final_stats: Option<FinalStats>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobResult {
    pub skipped_count: u64,
    pub job_id: String,
    pub job_type: String,
    pub duration_secs: f64,
    pub summary: JobSummary,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum JobSummary {
    Full {
        dirs: usize,
        regular_files: usize,
        symlinks: usize,
        total_size: i64,
        transferred_bytes: u64,
        errors: ErrorStats,
    },
    Incremental {
        scanned_dirs: usize,
        scanned_regular_files: usize,
        scanned_symlinks: usize,
        scanned_size: i64,
        transferred_bytes: u64,
        errors: ErrorStats,
        new: DeltaCounts,
        changed: DeltaCounts,
        deleted: DeltaCounts,
        renamed: DeltaCounts,
    },
}

#[derive(Debug, Clone, Serialize)]
pub struct FinalStats {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub integrity: Option<IntegritySummary>,
    #[serde(default)]
    pub skipped_count: u64,
    pub dirs: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dir_size: Option<i64>,
    pub regular_files: usize,
    pub regular_file_size: i64,
    pub symlinks: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub symlink_size: Option<i64>,
    pub errors: ErrorStats,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extension_stats: Option<Vec<ExtensionStatEntry>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_range_stats: Option<Vec<TimeRangeStatEntry>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_size_range_stats: Option<Vec<FileSizeRangeStatEntry>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incremental: Option<IncrementalDeltaStats>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IncrementalDeltaStats {
    pub new: DeltaCounts,
    pub changed: DeltaCounts,
    pub deleted: DeltaCounts,
    pub renamed: DeltaCounts,
}

pub const EXTENSION_TOP_N: usize = 20;
/// 扩展名原文和小写键均须满足字节上限。
pub const MAX_EXTENSION_KEY_BYTES: usize = 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExtensionStatEntry {
    #[serde(default)]
    pub is_other: bool,
    #[serde(default)]
    pub approximate: bool,
    pub extension: String,
    pub total_size: i64,
    pub count: usize,
}

impl ExtensionStatEntry {
    pub fn other(total_size: i64, count: usize, approximate: bool) -> Self {
        Self {
            extension: "(others)".into(),
            total_size,
            count,
            approximate,
            is_other: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimeRangeStatEntry {
    pub range: String,
    pub total_size: i64,
    pub count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileSizeRangeStatEntry {
    pub range: String,
    pub total_size: i64,
    pub count: usize,
}

impl FinalStats {
    /// 用已去重的逻辑条目数收尾；仅保留与当前快照一致的分布。
    pub fn apply_scan_snapshot(&mut self, scan: &ScanSnapshot) {
        self.dirs = scan.counts.retained.directories as usize;
        self.regular_files = scan.counts.retained.regular_files as usize;
        self.symlinks = scan.counts.retained.symlinks as usize;
        self.regular_file_size = scan.counts.regular_file_bytes as i64;
        if !scan.distributions_reconciled || scan.counts.versions > 0 || scan.counts.delete_markers > 0 {
            self.dir_size = None;
            self.symlink_size = None;
        }
        if !scan.has_distributions() {
            // 旧分布按版本/交付流累积，不能冒充去重后的逻辑 entry 分布。
            self.clear_distributions();
        }
    }

    pub fn clear_distributions(&mut self) {
        self.extension_stats = None;
        self.time_range_stats = None;
        self.file_size_range_stats = None;
    }
}
