// 标准库
use std::collections::HashMap;
use std::fmt;
use std::path::Path;
use std::time::{Instant, SystemTime};

// 外部crate
use serde::{Deserialize, Serialize};
use task_model::integrity::IntegrityOutcome;
use task_model::integrity::IntegritySummary;
use task_model::observation::{EntryProgress, EntryStatistics, ObservedView};
use task_model::{EntryChange, StorageEntryMessage, TargetDeletionOutcome};
use tracing::trace;

// 内部模块
use super::extensions::ExtensionStats;
use crate::config::JobType;
use task_model::report::{DeltaCounts, ErrorStats, ScanCounts};

// ─────────────────────────────────────────────────
// 枚举：时间区间 / 文件大小区间
// ─────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TimeRange {
    WithinDay,       // 一天以内
    DayToWeek,       // 大于一天到一周内
    WeekToMonth,     // 大于一周到一月内
    MonthToHalfYear, // 大于一月到半年内
    HalfYearToYear,  // 大于半年到1年内
    OverYear,        // 大于一年
}

impl fmt::Display for TimeRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WithinDay => write!(f, "1天以内"),
            Self::DayToWeek => write!(f, "1天~1周"),
            Self::WeekToMonth => write!(f, "1周~1月"),
            Self::MonthToHalfYear => write!(f, "1月~半年"),
            Self::HalfYearToYear => write!(f, "半年~1年"),
            Self::OverYear => write!(f, "1年以上"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum FileSizeRange {
    LessThan4K,
    Between4KAnd64K,
    Between64KAnd128K,
    Between128KAnd256K,
    Between256KAnd512K,
    Between512KAnd1M,
    Between1MAnd2M,
    Between2MAnd16M,
    Between16MAnd64M,
    Between64MAnd128M,
    Between128MAnd512M,
    Over512M,
}

impl fmt::Display for FileSizeRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LessThan4K => write!(f, "<4KB"),
            Self::Between4KAnd64K => write!(f, "4KB~64KB"),
            Self::Between64KAnd128K => write!(f, "64KB~128KB"),
            Self::Between128KAnd256K => write!(f, "128KB~256KB"),
            Self::Between256KAnd512K => write!(f, "256KB~512KB"),
            Self::Between512KAnd1M => write!(f, "512KB~1MB"),
            Self::Between1MAnd2M => write!(f, "1MB~2MB"),
            Self::Between2MAnd16M => write!(f, "2MB~16MB"),
            Self::Between16MAnd64M => write!(f, "16MB~64MB"),
            Self::Between64MAnd128M => write!(f, "64MB~128MB"),
            Self::Between128MAnd512M => write!(f, "128MB~512MB"),
            Self::Over512M => write!(f, ">512MB"),
        }
    }
}

// ─────────────────────────────────────────────────
// 工具函数
// ─────────────────────────────────────────────────

pub fn calculate_time_range(mtime: i64) -> TimeRange {
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
        .unwrap_or(0);
    let time_diff = if now > mtime { now - mtime } else { 0 };
    let days = time_diff as f64 / (24u64 * 60 * 60 * 1_000_000_000) as f64;
    if days < 1.0 {
        TimeRange::WithinDay
    } else if days < 7.0 {
        TimeRange::DayToWeek
    } else if days < 30.0 {
        TimeRange::WeekToMonth
    } else if days < 180.0 {
        TimeRange::MonthToHalfYear
    } else if days < 365.0 {
        TimeRange::HalfYearToYear
    } else {
        TimeRange::OverYear
    }
}

pub fn calculate_file_size_range(size: u64) -> FileSizeRange {
    match size {
        s if s < 4 * 1024 => FileSizeRange::LessThan4K,
        s if s < 64 * 1024 => FileSizeRange::Between4KAnd64K,
        s if s < 128 * 1024 => FileSizeRange::Between64KAnd128K,
        s if s < 256 * 1024 => FileSizeRange::Between128KAnd256K,
        s if s < 512 * 1024 => FileSizeRange::Between256KAnd512K,
        s if s < 1024 * 1024 => FileSizeRange::Between512KAnd1M,
        s if s < 2 * 1024 * 1024 => FileSizeRange::Between1MAnd2M,
        s if s < 16 * 1024 * 1024 => FileSizeRange::Between2MAnd16M,
        s if s < 64 * 1024 * 1024 => FileSizeRange::Between16MAnd64M,
        s if s < 128 * 1024 * 1024 => FileSizeRange::Between64MAnd128M,
        s if s < 512 * 1024 * 1024 => FileSizeRange::Between128MAnd512M,
        _ => FileSizeRange::Over512M,
    }
}

fn calculate_depth(path: &Path) -> usize {
    path.components().count().max(1)
}

// ─────────────────────────────────────────────────
// FullStats：Scan / Copy / IntegrityCheck 的最终统计
// ─────────────────────────────────────────────────

/// 按目录、普通文件、软链接和其余类型保存数量与大小
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FullStats {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub integrity: Option<IntegritySummary>,
    pub skipped_count: u64,
    // 类型计数及大小
    pub dir_count: usize,
    pub dir_size: i64,
    pub regular_file_count: usize,
    pub regular_file_size: i64,
    pub symlink_count: usize,
    pub symlink_size: i64,
    /// 其余类型（含特殊文件）；细分种类见扫描的 typed counts。
    #[serde(default)]
    pub other_entry_count: usize,
    #[serde(default)]
    pub other_entry_size: i64,

    // 目录深度
    pub total_dir_depth: i64,
    pub max_dir_depth: usize,
    // 名称长度
    pub total_name_length: i64,
    pub max_name_length: usize,

    // 分布统计（仅对 regular_files）
    pub extension_stats: ExtensionStats,
    #[serde(skip)]
    pub(super) defer_distributions: bool,
    pub time_range_stats: HashMap<TimeRange, (i64, usize)>,
    pub file_size_range_stats: HashMap<FileSizeRange, (i64, usize)>,

    pub error_stats: ErrorStats,

    // 元数据
    #[serde(skip)]
    pub command: String,
    pub job_id: String,
    pub job_type: JobType,
    #[serde(skip)]
    pub log_path: String,
    #[serde(skip, default = "Instant::now")]
    pub start_time: Instant,
}

impl FullStats {
    pub(crate) fn scan_prefix(&self, counts: &ScanCounts) -> Self {
        let mut result = Self::new(
            self.job_type.clone(),
            self.job_id.clone(),
            self.command.clone(),
            self.log_path.clone(),
        );
        result.set_scan_counts(counts);
        result.error_stats = self.error_stats.clone();
        result.skipped_count = self.skipped_count;
        result.start_time = self.start_time;
        result
    }
    pub(crate) fn set_scan_counts(&mut self, counts: &ScanCounts) {
        self.dir_count = counts.retained.directories as usize;
        self.regular_file_count = counts.retained.regular_files as usize;
        self.symlink_count = counts.retained.symlinks as usize;
        self.other_entry_count = (counts.retained.block_devices
            + counts.retained.character_devices
            + counts.retained.fifos
            + counts.retained.sockets
            + counts.retained.unknown) as usize;
        self.regular_file_size = counts.regular_file_bytes as i64;
    }
    pub fn new(job_type: JobType, job_id: String, command: String, log_path: String) -> Self {
        Self {
            integrity: matches!(job_type, JobType::IntegrityCheck).then(Default::default),
            skipped_count: 0,
            dir_count: 0,
            dir_size: 0,
            regular_file_count: 0,
            regular_file_size: 0,
            symlink_count: 0,
            symlink_size: 0,
            other_entry_count: 0,
            other_entry_size: 0,
            total_dir_depth: 0,
            max_dir_depth: 0,
            total_name_length: 0,
            max_name_length: 0,
            extension_stats: ExtensionStats::default(),
            defer_distributions: false,
            time_range_stats: HashMap::new(),
            file_size_range_stats: HashMap::new(),
            error_stats: ErrorStats::default(),
            command,
            job_id,
            job_type,
            log_path,
            start_time: Instant::now(),
        }
    }

    // ── 派生计算 ──
    pub fn total_file_count(&self) -> usize {
        self.regular_file_count + self.symlink_count + self.other_entry_count
    }

    pub fn total_file_size(&self) -> i64 {
        self.regular_file_size + self.symlink_size + self.other_entry_size
    }

    pub fn total_count(&self) -> usize {
        self.dir_count + self.regular_file_count + self.symlink_count + self.other_entry_count
    }

    pub fn total_size(&self) -> i64 {
        self.dir_size + self.regular_file_size + self.symlink_size + self.other_entry_size
    }

    /// 根据 entry 类型更新对应维度的统计
    pub fn update(&mut self, entry: &impl EntryStatistics) {
        let size = entry.get_size() as i64;
        let count = entry.entry_count();
        let name_len = entry.get_name().len();

        self.total_name_length += (name_len * count) as i64;
        if name_len > self.max_name_length {
            self.max_name_length = name_len;
        }

        if entry.get_is_dir() {
            self.dir_count += count;
            self.dir_size += size;
            let depth = calculate_depth(entry.get_relative_path());
            self.total_dir_depth += (depth * count) as i64;
            if depth > self.max_dir_depth {
                self.max_dir_depth = depth;
            }
        } else if entry.get_is_symlink() {
            self.symlink_count += count;
            self.symlink_size += size;
        } else if entry.get_is_regular_file() {
            self.regular_file_count += count;
            self.regular_file_size += size;
        } else {
            self.other_entry_count += count;
            self.other_entry_size += size;
        }
        if self.integrity.is_none() {
            self.update_distributions(entry, entry.get_is_regular_file());
        }
    }

    /// 扫描标量只取目录确认快照；此处只观察可选分布，不再累加条目数。
    pub(crate) fn update_distributions(&mut self, entry: &impl EntryStatistics, regular: bool) {
        let size = entry.get_size() as i64;
        let count = entry.entry_count();
        if regular {
            self.extension_stats
                .record(entry.get_extension().unwrap_or(""), size, count);
            let range = calculate_file_size_range(entry.distribution_size());
            let value = self.file_size_range_stats.entry(range).or_insert((0, 0));
            value.0 += size;
            value.1 += count;
        }
        let range = calculate_time_range(entry.get_mtime());
        let value = self.time_range_stats.entry(range).or_insert((0, 0));
        value.0 += size;
        value.1 += count;
    }

    pub fn update_from_message(&mut self, message: &StorageEntryMessage) {
        if let Some(error) = message.counted_error() {
            self.error_stats.record(error);
            return;
        }
        match message {
            StorageEntryMessage::CopySkipped { .. } => self.skipped_count = self.skipped_count.saturating_add(1),
            StorageEntryMessage::IntegrityChecked { entry, outcome } => {
                if let Some(summary) = &mut self.integrity {
                    summary.record(*outcome);
                    if matches!(outcome, IntegrityOutcome::Skipped) {
                        self.skipped_count += 1;
                    } else {
                        self.update(entry.as_ref());
                    }
                }
            }
            StorageEntryMessage::Scanned(entry) | StorageEntryMessage::Packaged(entry) => {
                trace!("[FullStats] update: {:?}", entry.get_relative_path());
                for view in ObservedView::all(entry) {
                    self.update(&view);
                }
            }
            StorageEntryMessage::New(item) if item.entry.history().is_none() => self.update(&item.view()),
            StorageEntryMessage::CopyEntryCompleted { entry, logical_bytes } => {
                self.update(&EntryProgress {
                    entry,
                    logical_bytes: *logical_bytes,
                    count_entry: true,
                    distribution_bytes: None,
                });
            }
            _ => {}
        }
    }

    pub fn get_top_extensions(&self) -> Vec<(&String, &(i64, usize))> {
        self.extension_stats.top(5)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IncrementalStats {
    pub skipped_count: u64,
    pub scanned: FullStats,
    pub new: DeltaCounts,
    pub changed: DeltaCounts,
    pub deleted: DeltaCounts,
    pub renamed: DeltaCounts,
    pub error_stats: ErrorStats,
    #[serde(skip)]
    pub command: String,
    pub job_id: String,
    pub job_type: JobType,
    #[serde(skip)]
    pub log_path: String,
    #[serde(skip, default = "Instant::now")]
    pub start_time: Instant,
}

impl IncrementalStats {
    pub fn new(job_type: JobType, job_id: String, command: String, log_path: String) -> Self {
        // scanned 的元数据字段填充（仅用于分布统计，不用于最终 Display）
        let scanned = FullStats::new(job_type.clone(), job_id.clone(), command.clone(), log_path.clone());
        Self {
            skipped_count: 0,
            scanned,
            new: DeltaCounts::default(),
            changed: DeltaCounts::default(),
            deleted: DeltaCounts::default(),
            renamed: DeltaCounts::default(),
            error_stats: ErrorStats::default(),
            command,
            job_id,
            job_type,
            log_path,
            start_time: Instant::now(),
        }
    }

    pub fn update_from_message(&mut self, message: &StorageEntryMessage) {
        if let Some(error) = message.counted_error() {
            self.error_stats.record(error);
            return;
        }
        match message {
            StorageEntryMessage::CopySkipped { .. } => self.skipped_count = self.skipped_count.saturating_add(1),
            StorageEntryMessage::Scanned(entry) | StorageEntryMessage::Packaged(entry) => {
                for view in ObservedView::all(entry) {
                    self.scanned.update(&view);
                }
            }
            StorageEntryMessage::New(item)
                if self.job_type != JobType::IncrementalCopy || item.entry.history().is_none() =>
            {
                self.new.add(&item.view())
            }
            StorageEntryMessage::Changed { entry, .. }
                if self.job_type != JobType::IncrementalCopy || entry.entry.history().is_none() =>
            {
                self.changed.add(&entry.view())
            }
            StorageEntryMessage::CopyEntryDeltaCompleted {
                entry,
                change,
                logical_bytes,
            } => {
                let progress = EntryProgress {
                    entry,
                    logical_bytes: *logical_bytes,
                    count_entry: true,
                    distribution_bytes: None,
                };
                match change {
                    EntryChange::New => self.new.add(&progress),
                    EntryChange::Changed(_) => self.changed.add(&progress),
                }
            }
            StorageEntryMessage::TargetDeletion {
                entry,
                outcome: TargetDeletionOutcome::Deleted,
                ..
            } => {
                self.deleted.add(entry.as_ref());
            }
            StorageEntryMessage::Deleted(entry) => {
                for view in ObservedView::all(entry) {
                    self.deleted.add(&view);
                }
            }
            StorageEntryMessage::Renamed((_, to_entry)) | StorageEntryMessage::CopyRenameRecovered((_, to_entry)) => {
                for view in ObservedView::all(to_entry) {
                    self.renamed.add(&view);
                }
            }
            _ => {}
        }
    }
}

// ─────────────────────────────────────────────────
// StatsKind 枚举
// ─────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
#[allow(clippy::large_enum_variant)]
pub enum StatsKind {
    Full(FullStats),
    Incremental(IncrementalStats),
}

impl StatsKind {
    pub(super) fn scanned_mut(&mut self) -> &mut FullStats {
        match self {
            Self::Full(value) => value,
            Self::Incremental(value) => &mut value.scanned,
        }
    }

    pub(crate) fn new(job_type: JobType, job_id: String, command: String, log_path: String) -> Self {
        match job_type {
            JobType::Scan | JobType::Copy | JobType::IntegrityCheck => {
                Self::Full(FullStats::new(job_type, job_id, command, log_path))
            }
            JobType::IncrementalScan | JobType::IncrementalCopy => {
                Self::Incremental(IncrementalStats::new(job_type, job_id, command, log_path))
            }
        }
    }

    pub fn skipped_count(&self) -> u64 {
        match self {
            Self::Full(stats) => stats.skipped_count,
            Self::Incremental(stats) => stats.skipped_count,
        }
    }
    pub(crate) fn scan_prefix(&self, counts: &ScanCounts) -> Self {
        let mut prefix = match self {
            Self::Full(value) => Self::Full(value.scan_prefix(counts)),
            Self::Incremental(value) => Self::Incremental(IncrementalStats {
                skipped_count: value.skipped_count,
                scanned: value.scanned.scan_prefix(counts),
                new: value.new.clone(),
                changed: value.changed.clone(),
                deleted: value.deleted.clone(),
                renamed: value.renamed.clone(),
                error_stats: value.error_stats.clone(),
                command: value.command.clone(),
                job_id: value.job_id.clone(),
                job_type: value.job_type.clone(),
                log_path: value.log_path.clone(),
                start_time: value.start_time,
            }),
        };
        prefix.set_scan_entry_errors(counts.failed.total());
        prefix
    }
    pub(crate) fn set_scan_entry_errors(&mut self, failed: u64) -> bool {
        let errors = self.scan_error_stats();
        let missing = (errors.scan as u64) < failed;
        errors.scan = usize::try_from(failed).unwrap_or(usize::MAX);
        missing
    }
    pub(crate) fn count_scan_entry_error(&mut self) {
        let errors = self.scan_error_stats();
        errors.scan = errors.scan.saturating_add(1);
    }
    fn scan_error_stats(&mut self) -> &mut ErrorStats {
        match self {
            Self::Full(value) => &mut value.error_stats,
            Self::Incremental(value) => &mut value.error_stats,
        }
    }
    pub fn update_from_message(&mut self, message: &StorageEntryMessage) {
        match self {
            StatsKind::Full(s) => s.update_from_message(message),
            StatsKind::Incremental(s) => s.update_from_message(message),
        }
    }

    pub fn job_type(&self) -> &JobType {
        match self {
            StatsKind::Full(s) => &s.job_type,
            StatsKind::Incremental(s) => &s.job_type,
        }
    }

    pub fn job_id(&self) -> &str {
        match self {
            StatsKind::Full(s) => &s.job_id,
            StatsKind::Incremental(s) => &s.job_id,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use data_mover::model::{
        BackendIdentity, BackendKind, EntryKind, IdentityStrength, ObservedEntry, SourceIdentity, SpecialFileKind,
        StoragePath,
    };
    use task_model::observation::ObservedView;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    #[test]
    fn extension_checkpoint_stays_bounded_and_tracks_late_heavy_files() -> TestResult {
        let backend = BackendIdentity::new(BackendKind::Nfs, "extensions")?;
        let mut full = FullStats::new(JobType::Scan, "types".into(), String::new(), String::new());
        let path = "no-extension".to_owned();
        let identity = SourceIdentity::new(backend.clone(), IdentityStrength::StableWithinBackend, path.as_bytes())?;
        let entry = ObservedEntry::new(StoragePath::new(path)?, EntryKind::File, Some(1000), None, identity)?;
        full.update(&ObservedView {
            entry: &entry,
            version_index: None,
        });
        let path = "zero-byte.bin";
        let identity = SourceIdentity::new(backend.clone(), IdentityStrength::StableWithinBackend, path.as_bytes())?;
        let entry = ObservedEntry::new(StoragePath::new(path)?, EntryKind::File, Some(0), None, identity)?;
        full.update(&ObservedView {
            entry: &entry,
            version_index: None,
        });
        for index in 0..4096 {
            let path = if index < 4095 {
                format!("file.bmp{index}")
            } else {
                "late.JPG".into()
            };
            let identity =
                SourceIdentity::new(backend.clone(), IdentityStrength::StableWithinBackend, path.as_bytes())?;
            let entry = ObservedEntry::new(
                StoragePath::new(path)?,
                EntryKind::File,
                Some(if index < 4095 { 1 } else { 10000 }),
                None,
                identity,
            )?;
            full.update(&ObservedView {
                entry: &entry,
                version_index: None,
            });
        }
        let distribution = full.extension_stats.report();
        assert!(distribution.iter().any(|entry| entry.extension.is_empty()));
        assert_eq!(distribution.iter().map(|entry| entry.count).sum::<usize>(), 4098);
        assert_eq!(distribution.iter().map(|entry| entry.total_size).sum::<i64>(), 15095);

        let checkpoint = serde_json::to_string(&full)?;
        assert!(checkpoint.len() < 32768, "checkpoint size {}", checkpoint.len());
        let restored: FullStats = serde_json::from_str(&checkpoint)?;
        assert_eq!(restored.get_top_extensions()[0].0, "jpg");
        Ok(())
    }

    #[test]
    fn special_changes_keep_their_totals_without_becoming_regular_files() -> TestResult {
        let backend = BackendIdentity::new(BackendKind::Nfs, "typed-deltas")?;
        let mut full = FullStats::new(JobType::Scan, "types".into(), String::new(), String::new());
        let mut delta = DeltaCounts::default();
        for (index, kind) in [
            EntryKind::File,
            EntryKind::Directory,
            EntryKind::Special(SpecialFileKind::Fifo),
        ]
        .into_iter()
        .enumerate()
        {
            let path = format!("node{index}.dat");
            let identity =
                SourceIdentity::new(backend.clone(), IdentityStrength::StableWithinBackend, path.as_bytes())?;
            let entry = ObservedEntry::new(StoragePath::new(path)?, kind, Some(17), None, identity)?;
            let view = ObservedView {
                entry: &entry,
                version_index: None,
            };
            full.update(&view);
            delta.add(&view);
        }
        assert_eq!(
            (full.total_count(), full.regular_file_count, full.other_entry_count),
            (3, 1, 1)
        );
        assert_eq!(
            (delta.total_count(), delta.regular_file_count, delta.other_entry_count),
            (3, 1, 1)
        );
        assert_eq!((delta.total_size(), delta.other_entry_size), (51, 17));
        assert_eq!(full.get_top_extensions(), vec![(&"dat".to_string(), &(17, 1))]);
        let mut counts = ScanCounts::default();
        counts.retained.fifos = 1;
        counts.retained.regular_files = 1;
        counts.retained.directories = 1;
        let prefix = full.scan_prefix(&counts);
        assert_eq!((prefix.total_count(), prefix.other_entry_count), (3, 1));
        let old: DeltaCounts = serde_json::from_str(
            r#"{"dir_count":1,"dir_size":0,"regular_file_count":2,"regular_file_size":0,"symlink_count":3,"symlink_size":0}"#,
        )?;
        assert_eq!((old.total_count(), old.other_entry_count), (6, 0));
        Ok(())
    }

    #[test]
    fn completion_summary_redacts_storage_credentials_defensively() {
        let stats = FullStats::new(
            JobType::Copy,
            "redaction".into(),
            "deepsync sync /src s3://access:secret@bucket.host/prefix".into(),
            "/tmp/app.log".into(),
        );

        let summary = stats.to_string();
        assert!(summary.contains("s3://***:***@bucket.host/prefix"));
        assert!(!summary.contains("access"));
        assert!(!summary.contains("secret"));
    }
}
