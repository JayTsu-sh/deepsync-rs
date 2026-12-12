//! 将任务累计值投影为对外报告。
use std::collections::HashMap;

use super::accumulator::{FileSizeRange, StatsKind, TimeRange};
use crate::config::JobType;
use task_model::report::{
    ExtensionStatEntry, FileSizeRangeStatEntry, FinalStats, IncrementalDeltaStats, TimeRangeStatEntry,
};

#[cfg(test)]
use task_model::report::{JobResult, JobSummary};

use super::StatisticConsumer;
use super::accumulator::FullStats;
use task_model::report::{ProgressDetail, ProgressReport, ScanCounts, ScanSnapshot};

#[derive(Clone, Copy)]
pub(super) struct ScanProgress {
    pub scanned_entries: u64,
    pub filtered_entries: u64,
    pub retained_entries: u64,
}

/// 一次采样只读标量，不克隆分布表、诊断队列或回调状态。
pub(super) struct ProgressSnapshot {
    pub job_type: JobType,
    pub elapsed_secs: f64,
    pub in_flight_bytes: u64,
    pub detail: ProgressDetail,
    pub scan: Option<ScanProgress>,
}

impl ProgressSnapshot {
    pub(super) fn rate_bytes(&self) -> u64 {
        let totals = self.detail.totals();
        match self.job_type {
            JobType::Copy | JobType::IncrementalCopy => totals.transferred_bytes.saturating_add(self.in_flight_bytes),
            JobType::Scan | JobType::IncrementalScan | JobType::IntegrityCheck => totals.total_bytes,
        }
    }
}

impl FullStats {
    pub(crate) fn progress_detail(&self, transferred_bytes: u64) -> ProgressDetail {
        ProgressDetail::Full {
            scanned_files: self.total_file_count() as u64,
            scanned_dirs: self.dir_count as u64,
            total_bytes: self.total_size() as u64,
            transferred_bytes,
            error_count: self.error_stats.total() as u64,
        }
    }
}

impl StatisticConsumer {
    pub(super) fn progress_snapshot(&self) -> ProgressSnapshot {
        self.project_progress(&self.stats, self.scan_snapshot.as_ref())
    }
    fn project_progress(&self, stats: &StatsKind, snapshot: Option<&ScanSnapshot>) -> ProgressSnapshot {
        let (transferred_bytes, in_flight_bytes) = self.progress_bar.transfer_snapshot();
        let (start, mut detail) = match stats {
            StatsKind::Full(s) => (s.start_time, s.progress_detail(transferred_bytes)),
            StatsKind::Incremental(s) => (
                s.start_time,
                ProgressDetail::Incremental {
                    scanned_files: s.scanned.regular_file_count as u64,
                    scanned_dirs: s.scanned.dir_count as u64,
                    scanned_symlinks: s.scanned.symlink_count as u64,
                    scanned_size: s.scanned.total_size() as u64,
                    transferred_bytes,
                    error_count: s.error_stats.total() as u64,
                    new_count: s.new.total_count() as u64,
                    new_size: s.new.total_size() as u64,
                    changed_count: s.changed.total_count() as u64,
                    changed_size: s.changed.total_size() as u64,
                    deleted_count: s.deleted.total_count() as u64,
                    deleted_size: s.deleted.total_size() as u64,
                    renamed_count: s.renamed.total_count() as u64,
                    renamed_size: s.renamed.total_size() as u64,
                },
            ),
        };
        let scan = snapshot.map(|scan| {
            let retained = scan.counts.retained;
            detail.set_scanned(
                retained.regular_files,
                retained.symlinks,
                retained.directories,
                scan.counts.regular_file_bytes,
            );
            ScanProgress {
                scanned_entries: scan.scanned_entries,
                filtered_entries: scan.filtered_entries,
                retained_entries: scan.retained_entries,
            }
        });
        ProgressSnapshot {
            job_type: stats.job_type().clone(),
            elapsed_secs: start.elapsed().as_secs_f64(),
            in_flight_bytes,
            detail,
            scan,
        }
    }

    pub fn to_report(&self, is_final: bool) -> ProgressReport {
        self.report_for_scan(is_final, self.scan_snapshot.as_ref(), &self.stats)
    }

    pub(crate) fn to_report_for_scan_prefix(&self, counts: &ScanCounts, stats: &StatsKind) -> ProgressReport {
        let mut snapshot = self.scan_snapshot.clone();
        if let Some(scan) = &mut snapshot {
            scan.set_prefix(counts.clone());
        }
        self.report_for_scan(false, snapshot.as_ref(), stats)
    }

    fn report_for_scan(&self, is_final: bool, snapshot: Option<&ScanSnapshot>, stats: &StatsKind) -> ProgressReport {
        let progress = self.project_progress(stats, snapshot);
        let elapsed_secs = progress.elapsed_secs;
        ProgressReport {
            job_id: stats.job_id().to_owned(),
            job_type: progress.job_type.to_callback_name().to_owned(),
            elapsed_secs,
            speed_bytes_per_sec: if elapsed_secs > 0.0 {
                progress.rate_bytes() as f64 / elapsed_secs
            } else {
                0.0
            },
            detail: progress.detail,
            is_final,
            skipped_count: stats.skipped_count(),
            target_preserved_count: self.callback.target_preserved_count,
            task_error_count: self.callback.task_error_count,
            generation_commit_result: self.generation_commit_result.filter(|_| is_final),
            in_flight_bytes: progress.in_flight_bytes,
            migration: self.migration.clone(),
            scan: snapshot.cloned(),
            scan_runtime: snapshot.map(|_| self.callback.runtime.clone()),
            callback_identity: Some(self.callback.identity.clone()),
            diagnostics_complete: false,
            diagnostics: None,
            final_stats: is_final.then(|| {
                let mut stats = stats.to_final_stats();
                if let Some(scan) = snapshot {
                    stats.apply_scan_snapshot(scan);
                }
                stats
            }),
        }
    }
}

impl StatsKind {
    /// 生成最终结果报告（替代 `StatisticJobStats`）
    #[cfg(test)]
    pub fn to_job_result(&self) -> JobResult {
        match self {
            StatsKind::Full(s) => JobResult {
                skipped_count: s.skipped_count,
                job_id: s.job_id.clone(),
                job_type: s.job_type.to_callback_name().to_string(),
                duration_secs: s.start_time.elapsed().as_secs_f64(),
                summary: JobSummary::Full {
                    dirs: s.dir_count,
                    regular_files: s.regular_file_count,
                    symlinks: s.symlink_count,
                    total_size: s.total_size(),
                    transferred_bytes: 0, // scan 不传输
                    errors: s.error_stats.clone(),
                },
            },
            StatsKind::Incremental(s) => JobResult {
                skipped_count: s.skipped_count,
                job_id: s.job_id.clone(),
                job_type: s.job_type.to_callback_name().to_string(),
                duration_secs: s.start_time.elapsed().as_secs_f64(),
                summary: JobSummary::Incremental {
                    scanned_dirs: s.scanned.dir_count,
                    scanned_regular_files: s.scanned.regular_file_count,
                    scanned_symlinks: s.scanned.symlink_count,
                    scanned_size: s.scanned.total_size(),
                    transferred_bytes: 0,
                    errors: s.error_stats.clone(),
                    new: s.new.clone(),
                    changed: s.changed.clone(),
                    deleted: s.deleted.clone(),
                    renamed: s.renamed.clone(),
                },
            },
        }
    }

    /// 生成最终分布统计
    pub fn to_final_stats(&self) -> FinalStats {
        match self {
            StatsKind::Full(s) => {
                let is_ic = matches!(s.job_type, JobType::IntegrityCheck);
                FinalStats {
                    integrity: s.integrity,
                    skipped_count: s.skipped_count,
                    dirs: s.dir_count,
                    dir_size: Some(s.dir_size),
                    regular_files: s.regular_file_count,
                    regular_file_size: s.regular_file_size,
                    symlinks: s.symlink_count,
                    symlink_size: Some(s.symlink_size),
                    errors: s.error_stats.clone(),
                    extension_stats: if is_ic {
                        None
                    } else {
                        Some(convert_extension_stats(&s.extension_stats))
                    },
                    time_range_stats: if is_ic {
                        None
                    } else {
                        Some(convert_time_range_stats(&s.time_range_stats))
                    },
                    file_size_range_stats: if is_ic {
                        None
                    } else {
                        Some(convert_file_size_range_stats(&s.file_size_range_stats))
                    },
                    incremental: None,
                }
            }
            StatsKind::Incremental(s) => FinalStats {
                integrity: None,
                skipped_count: s.skipped_count,
                dirs: s.scanned.dir_count,
                dir_size: Some(s.scanned.dir_size),
                regular_files: s.scanned.regular_file_count,
                regular_file_size: s.scanned.regular_file_size,
                symlinks: s.scanned.symlink_count,
                symlink_size: Some(s.scanned.symlink_size),
                errors: s.error_stats.clone(),
                extension_stats: Some(convert_extension_stats(&s.scanned.extension_stats)),
                time_range_stats: Some(convert_time_range_stats(&s.scanned.time_range_stats)),
                file_size_range_stats: Some(convert_file_size_range_stats(&s.scanned.file_size_range_stats)),
                incremental: Some(IncrementalDeltaStats {
                    new: s.new.clone(),
                    changed: s.changed.clone(),
                    deleted: s.deleted.clone(),
                    renamed: s.renamed.clone(),
                }),
            },
        }
    }
}

fn convert_extension_stats(stats: &HashMap<String, (i64, usize)>) -> Vec<ExtensionStatEntry> {
    let mut v: Vec<_> = stats
        .iter()
        .map(|(ext, (size, count))| ExtensionStatEntry {
            extension: ext.clone(),
            total_size: *size,
            count: *count,
        })
        .collect();
    v.sort_by(|a, b| b.total_size.cmp(&a.total_size));
    v
}

fn convert_time_range_stats(stats: &HashMap<TimeRange, (i64, usize)>) -> Vec<TimeRangeStatEntry> {
    stats
        .iter()
        .map(|(range, (size, count))| TimeRangeStatEntry {
            range: range.to_string(),
            total_size: *size,
            count: *count,
        })
        .collect()
}

fn convert_file_size_range_stats(stats: &HashMap<FileSizeRange, (i64, usize)>) -> Vec<FileSizeRangeStatEntry> {
    stats
        .iter()
        .map(|(range, (size, count))| FileSizeRangeStatEntry {
            range: range.to_string(),
            total_size: *size,
            count: *count,
        })
        .collect()
}
