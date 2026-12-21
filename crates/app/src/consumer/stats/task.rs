//! 统计更新、检查点和持久化对账共享同一个统计实例。
use super::callback_state::{SavedStatistics, StatisticsCheckpoint};
use super::extensions::ExtensionStats;
use super::recovery_progress::RecoveryProgress;
use super::{FileSizeRange, StatisticConsumer, StatsKind, TimeRange, journal};
use crate::error::{AppError, Result};
use data_mover::model::ObservedEntry;
use data_mover::traversal::ScanFailure;
use data_mover::traversal::TraversalRecoveryStatus;
use db::scan::{ScanFinalEvent, ScanResumeStatistics};
use std::sync::Arc;
use std::time::{Duration, Instant};
use task_model::integrity::IntegritySummary;
use task_model::observation::ObservedScanEvent;
use task_model::report::{ProgressDetail, ScanCapabilities, ScanCounts, ScanSnapshot};
use task_model::{ErrorEvent, StorageEntryMessage, diagnostics::safe_diagnostic_text};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use tracing::warn;

/// 工作任务共享统计状态，不持有生命周期守卫或其他消费者。
#[derive(Clone)]
pub(crate) struct TaskStatistics {
    pub(in crate::consumer) inner: Option<Arc<Mutex<StatisticConsumer>>>,
}

impl TaskStatistics {
    pub(crate) async fn record_unnamed_child(&self, failure: &ScanFailure) {
        if let Some(sc) = &self.inner {
            let reason = format!("{}; {}", failure.failure, failure.failure.diagnostic());
            warn!(path = %safe_diagnostic_text(failure.path.as_str()), reason = %safe_diagnostic_text(&reason), "Scan skipped an entry with an unreadable name");
            let recorded = journal::record_diagnostic(sc, None, |state| {
                state.stats.count_scan_entry_error();
                state.enqueue_operation_diagnostic(ErrorEvent::Scan, Some(failure.path.as_str()), &reason);
            })
            .await;
            if let Err(error) = recorded {
                StatisticConsumer::diagnostic_failure(sc, error).await;
            }
        }
    }

    pub(crate) async fn finish_incomplete_scan(&self, entry_failures: u64) {
        if let Some(sc) = &self.inner {
            sc.lock().await.finish_incomplete_scan(entry_failures);
        }
    }

    pub(crate) async fn integrity_summary(&self) -> Result<IntegritySummary> {
        if let Some(consumer) = &self.inner
            && let StatsKind::Full(stats) = &consumer.lock().await.stats
            && let Some(summary) = stats.integrity
        {
            return Ok(summary);
        }
        Err(AppError::ConfigError("Missing integrity check statistics".into()))
    }

    /// 扫描条目按实际输入流更新，变更事件落盘后更新；保存游标前等待两者处理完成。
    pub(crate) async fn record_statistics(&self, messages: impl IntoIterator<Item = StorageEntryMessage>) {
        if let Some(sc) = &self.inner {
            for message in messages {
                if let Err(error) = journal::record(sc, &message).await {
                    StatisticConsumer::diagnostic_failure(sc, error).await;
                }
            }
        }
    }

    pub(crate) async fn restore_scan_counts(&self, counts: ScanCounts) {
        if let Some(sc) = &self.inner {
            let mut sc = sc.lock().await;
            sc.stats.set_scan_entry_errors(counts.failed.total());
            if let Some(snapshot) = &mut sc.scan_snapshot {
                snapshot.restart_from(counts);
            }
            sc.clear_scan_distributions();
            sc.sync_scan_progress();
        }
    }
    /// 只回退可重放的事件计数；网络故障累计、诊断和回调 ACK 继续保留。
    pub(crate) async fn restore_scan_event_counts(&self, saved: &str) -> Result<()> {
        let saved = if saved.is_empty() {
            None
        } else {
            let (stats, _, _) = serde_json::from_str::<SavedStatistics>(saved)?.into_parts()?;
            match stats {
                StatsKind::Incremental(value) => Some(value),
                StatsKind::Full(_) => None,
            }
        };
        if let Some(sc) = &self.inner {
            let mut sc = sc.lock().await;
            if let StatsKind::Incremental(current) = &mut sc.stats {
                (current.new, current.changed, current.deleted, current.renamed) = saved.map_or_else(
                    || Default::default(),
                    |value| (value.new, value.changed, value.deleted, value.renamed),
                );
            }
            sc.sync_scan_progress();
        }
        Ok(())
    }
    pub(crate) async fn snapshot(&self) -> Option<ScanSnapshot> {
        match &self.inner {
            Some(sc) => sc.lock().await.scan_snapshot.clone(),
            None => None,
        }
    }
    pub(crate) async fn watch_recovery(&self, status: Option<&TraversalRecoveryStatus>) -> Option<RecoveryProgress> {
        Some(RecoveryProgress::start(self.inner.clone()?, status?.clone()).await)
    }
    pub(crate) async fn replace_directory_contributions(&self, changes: &[(ScanCounts, ScanCounts)]) {
        if let Some(sc) = &self.inner {
            let mut sc = sc.lock().await;
            if let Some(snapshot) = &mut sc.scan_snapshot {
                for (old, new) in changes {
                    snapshot.replace(old, new);
                }
            }
            sc.sync_scan_progress();
        }
    }

    pub(crate) async fn complete_scan(&self) {
        if let Some(sc) = &self.inner {
            if let Some(snapshot) = &mut sc.lock().await.scan_snapshot {
                snapshot.complete = true;
            }
        }
    }

    pub(crate) async fn scanned_entries(&self) -> u64 {
        match &self.inner {
            Some(sc) => sc
                .lock()
                .await
                .scan_snapshot
                .as_ref()
                .map_or(0, |scan| scan.scanned_entries),
            None => 0,
        }
    }
    pub(crate) async fn record_observed_events(&self, events: &[ObservedScanEvent]) {
        if let Some(sc) = &self.inner {
            let mut sc = sc.lock().await;
            for event in events {
                sc.update_observed_event(event);
            }
        }
    }

    pub(crate) async fn record_observations(&self, entries: &[impl AsRef<ObservedEntry>]) {
        if let Some(sc) = &self.inner {
            let mut sc = sc.lock().await;
            for entry in entries {
                sc.update_observed_entry(entry.as_ref());
            }
        }
    }

    pub(crate) async fn statistics_checkpoint(&self) -> Result<String> {
        match &self.inner {
            Some(sc) => {
                let sc = sc.lock().await;
                Ok(serde_json::to_string(&StatisticsCheckpoint {
                    version: 2,
                    stats: sc.stats.clone(),
                    report: sc.to_report(false),
                    callback: sc.callback.clone(),
                })?)
            }
            None => Ok(String::new()),
        }
    }

    pub(crate) async fn checkpoint_for_scan_prefix(&self, counts: &ScanCounts) -> Result<String> {
        let Some(sc) = &self.inner else {
            return Ok(String::new());
        };
        let sc = sc.lock().await;
        let stats = sc.stats.scan_prefix(counts);
        Ok(serde_json::to_string(&StatisticsCheckpoint {
            version: 2,
            report: sc.to_report_for_scan_prefix(counts, &stats),
            stats,
            callback: sc.callback.clone(),
        })?)
    }
    pub(crate) async fn initialize_scan_statistics(
        &self, capabilities: ScanCapabilities, round: Option<i64>,
    ) -> Result<()> {
        if let Some(sc) = &self.inner {
            let mut sc = sc.lock().await;
            let job_id = sc.stats.job_id().to_owned();
            let mut callback = std::mem::take(&mut sc.callback);
            callback.initialize_scan(&job_id, round)?;
            sc.callback = callback;
            // 持久化扫描只发布已对账的快照。提交已生效的续扫会直接收尾，不能丢弃已有摘要。
            sc.stats.scanned_mut().defer_distributions = round.is_some();
            if sc.scan_snapshot.is_none() {
                sc.scan_snapshot = Some(ScanSnapshot::new(capabilities));
            }
            sc.sync_scan_progress();
        }
        Ok(())
    }
    /// 只使本次尝试的分布失效，保留已确认的扫描计数和持久化检查点。
    pub(crate) async fn invalidate_scan_distributions(&self) {
        if let Some(sc) = &self.inner {
            let mut sc = sc.lock().await;
            if let Some(scan) = &mut sc.scan_snapshot {
                scan.distributions_complete = false;
                scan.distributions_reconciled = false;
            }
            sc.clear_scan_distributions();
        }
    }

    pub(crate) async fn record_final_events(&self, events: &[ScanFinalEvent]) {
        if let Some(sc) = &self.inner {
            let mut sc = sc.lock().await;
            for event in events {
                sc.update_recorded_event(event.operation(), event.item());
            }
        }
    }
    /// 最终报告以持久化唯一条目为准；恢复时重放的目录不能重复计入结果统计。
    pub(crate) async fn reconcile_scan_statistics(&self, values: ScanResumeStatistics) -> Result<()> {
        if let Some(sc) = &self.inner {
            let mut sc = sc.lock().await;
            let summary = &values.summary;
            let totals = (summary.files, summary.file_bytes);
            if totals != (values.extensions.total_files, values.extensions.total_bytes) {
                return Err(AppError::ScanError(
                    "Extension totals differ from persisted regular files".into(),
                ));
            }
            if let Some(scan) = &mut sc.scan_snapshot {
                if scan.can_reconcile_distributions()
                    && (summary.files != scan.counts.retained.regular_files
                        || u64::try_from(summary.file_bytes).ok() != Some(scan.counts.regular_file_bytes))
                {
                    return Err(AppError::ScanError(
                        "Persisted regular files differ from confirmed scan counts".into(),
                    ));
                }
                scan.distributions_reconciled = true;
            }
            if let StatsKind::Incremental(incremental) = &mut sc.stats {
                incremental.new = Default::default();
                incremental.changed = Default::default();
                incremental.deleted = Default::default();
                incremental.renamed = Default::default();
                for event in values.events {
                    let count = event.entries as usize;
                    let size = event.bytes;
                    let target = match event.operation_type.as_str() {
                        "new" => &mut incremental.new,
                        _ if event.is_direct_change() => &mut incremental.changed,
                        "deleted" => &mut incremental.deleted,
                        "rename" => &mut incremental.renamed,
                        _ => continue,
                    };
                    if event.is_dir {
                        target.dir_count += count;
                        target.dir_size += size;
                    } else if event.is_symlink {
                        target.symlink_count += count;
                        target.symlink_size += size;
                    } else if event.is_regular_file {
                        target.regular_file_count += count;
                        target.regular_file_size += size;
                    } else {
                        target.other_entry_count += count;
                        target.other_entry_size += size;
                    }
                }
            }
            let full = sc.stats.scanned_mut();
            let s = values.summary;
            full.dir_count = s.dirs as usize;
            full.dir_size = s.dir_bytes;
            full.regular_file_count = s.files as usize;
            full.regular_file_size = s.file_bytes;
            full.symlink_count = s.links as usize;
            full.symlink_size = s.link_bytes;
            full.total_dir_depth = s.total_depth;
            full.max_dir_depth = s.max_depth as usize;
            full.total_name_length = s.total_name_length;
            full.max_name_length = s.max_name_length as usize;
            full.extension_stats = ExtensionStats::from(values.extensions);
            let ages = [
                TimeRange::WithinDay,
                TimeRange::DayToWeek,
                TimeRange::WeekToMonth,
                TimeRange::MonthToHalfYear,
                TimeRange::HalfYearToYear,
                TimeRange::OverYear,
            ];
            full.time_range_stats = values
                .ages
                .into_iter()
                .filter_map(|(key, size, count)| ages.get(key as usize).map(|range| (*range, (size, count as usize))))
                .collect();
            let sizes = [
                FileSizeRange::LessThan4K,
                FileSizeRange::Between4KAnd64K,
                FileSizeRange::Between64KAnd128K,
                FileSizeRange::Between128KAnd256K,
                FileSizeRange::Between256KAnd512K,
                FileSizeRange::Between512KAnd1M,
                FileSizeRange::Between1MAnd2M,
                FileSizeRange::Between2MAnd16M,
                FileSizeRange::Between16MAnd64M,
                FileSizeRange::Between64MAnd128M,
                FileSizeRange::Between128MAnd512M,
                FileSizeRange::Over512M,
            ];
            full.file_size_range_stats = values
                .sizes
                .into_iter()
                .filter_map(|(key, size, count)| sizes.get(key as usize).map(|range| (*range, (size, count as usize))))
                .collect();
            sc.sync_scan_progress();
        }
        Ok(())
    }

    pub(crate) async fn restore_statistics(&self, saved: &mut String, cancel: &CancellationToken) -> Result<()> {
        if saved.is_empty() {
            return Ok(());
        }
        let (mut stats, report, callback) = SavedStatistics::read_bounded(saved, cancel).await?.into_parts()?;
        let duration = Duration::try_from_secs_f64(report.elapsed_secs)
            .map_err(|_| AppError::ConfigError("Invalid saved scan duration".into()))?;
        let start = Instant::now().checked_sub(duration).unwrap_or_else(Instant::now);
        if let Some(sc) = &self.inner {
            let mut sc = sc.lock().await;
            if stats.job_id() != sc.stats.job_id() || stats.job_type() != sc.stats.job_type() {
                return Err(AppError::ConfigError(
                    "Saved scan statistics belong to another job".into(),
                ));
            }
            match (&mut stats, &sc.stats) {
                (StatsKind::Full(saved), StatsKind::Full(current)) => {
                    saved.command.clone_from(&current.command);
                    saved.log_path.clone_from(&current.log_path);
                    saved.start_time = start;
                }
                (StatsKind::Incremental(saved), StatsKind::Incremental(current)) => {
                    saved.command.clone_from(&current.command);
                    saved.log_path.clone_from(&current.log_path);
                    saved.start_time = start;
                    saved.scanned.start_time = start;
                }
                _ => return Err(AppError::ConfigError("Saved scan statistics kind differs".into())),
            }
            if !matches!(
                (&stats, &report.detail),
                (StatsKind::Full(_), ProgressDetail::Full { .. })
                    | (StatsKind::Incremental(_), ProgressDetail::Incremental { .. })
            ) {
                return Err(AppError::ConfigError("Saved scan progress kind differs".into()));
            }
            sc.progress_bar.restore_bytes(report.detail.totals().transferred_bytes);
            sc.scan_snapshot = report.scan;
            sc.stats = stats;
            sc.sync_scan_progress();
            if let Some(callback) = callback {
                sc.callback.restore_checkpoint(callback)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use crate::config::JobType;
    use crate::consumer::stats::{FullStats, ProgressBar};
    use db::scan::{ExtensionSummary, ScanResumeSummary};
    use task_model::report::StatisticSupport;

    fn capabilities() -> ScanCapabilities {
        ScanCapabilities {
            backend: "local".into(),
            symlinks: StatisticSupport::Supported,
            special_files: StatisticSupport::Supported,
            directory_objects: false,
            metadata: vec![],
        }
    }

    fn scan() -> TaskStatistics {
        TaskStatistics {
            inner: Some(Arc::new(Mutex::new(StatisticConsumer {
                stats: StatsKind::Full(FullStats::new(
                    JobType::Scan,
                    "resume".into(),
                    String::new(),
                    String::new(),
                )),
                progress_bar: ProgressBar::new(),
                callback_url: None,
                generation_commit_result: None,
                migration: None,
                scan_snapshot: None,
                callback: Default::default(),
                pb_handle: None,
            }))),
        }
    }

    #[tokio::test]
    async fn replay_restores_legacy_event_counts_without_rolling_back_diagnostics() -> Result<()> {
        let task = scan();
        let inner = task.inner.as_ref().unwrap();
        let mut legacy = {
            let mut sc = inner.lock().await;
            sc.stats = StatsKind::new(JobType::IncrementalScan, "resume".into(), String::new(), String::new());
            if let StatsKind::Incremental(stats) = &mut sc.stats {
                stats.new.regular_file_count = 7;
            }
            serde_json::to_string(&(&sc.stats, sc.to_report(false)))?
        };
        task.restore_statistics(&mut legacy, &CancellationToken::new()).await?;
        task.restore_scan_event_counts("").await?;
        inner.lock().await.callback.task_error_count = 1;
        task.restore_scan_event_counts(&legacy).await?;
        let sc = inner.lock().await;
        assert!(matches!(&sc.stats, StatsKind::Incremental(stats) if stats.new.regular_file_count == 7));
        assert_eq!(sc.callback.task_error_count, 1);
        Ok(())
    }

    #[tokio::test]
    async fn empty_and_filtered_persisted_prefixes_have_no_reconciled_distribution() -> Result<()> {
        let task = scan();
        task.initialize_scan_statistics(capabilities(), Some(123)).await?;
        let mut filtered = ScanCounts::default();
        filtered.scanned.regular_files = 1;
        filtered.filtered.regular_files = 1;
        for counts in [ScanCounts::default(), filtered] {
            let saved: StatisticsCheckpoint = serde_json::from_str(&task.checkpoint_for_scan_prefix(&counts).await?)?;
            let scan = saved.report.scan.unwrap();
            assert_eq!(scan.retained_entries, 0);
            assert!(!scan.distributions_complete);
            assert!(!scan.distributions_reconciled);
        }
        Ok(())
    }

    #[tokio::test]
    async fn committed_extension_summary_survives_resume_without_rescanning() -> Result<()> {
        let task = scan();
        task.initialize_scan_statistics(capabilities(), Some(123)).await?;
        let mut counts = ScanCounts::default();
        counts.retained.regular_files = 1;
        counts.scanned.regular_files = 1;
        counts.regular_file_bytes = 42;
        task.replace_directory_contributions(&[(ScanCounts::default(), counts)])
            .await;
        task.complete_scan().await;
        // 遍历已结束但数据库对账未成功，不能将未取得的数据表示为空分布。
        let pending = task.inner.as_ref().unwrap().lock().await.to_report(true);
        assert!(pending.final_stats.unwrap().extension_stats.is_none());
        assert!(!pending.scan.unwrap().distributions_complete);
        let summary = || ScanResumeStatistics {
            summary: ScanResumeSummary {
                dirs: 0,
                dir_bytes: 0,
                files: 1,
                file_bytes: 42,
                links: 0,
                link_bytes: 0,
                total_depth: 0,
                max_depth: 0,
                total_name_length: 5,
                max_name_length: 5,
            },
            extensions: ExtensionSummary {
                top_extensions: vec![("txt".into(), 42, 1)],
                total_bytes: 42,
                total_files: 1,
                approximate: false,
            },
            ages: vec![],
            sizes: vec![],
            events: vec![],
        };
        let mut missing = summary();
        missing.extensions = ExtensionSummary::default();
        assert!(task.reconcile_scan_statistics(missing).await.is_err());
        let mut truncated = summary();
        truncated.extensions.total_bytes = 41;
        truncated.summary.file_bytes = 41;
        assert!(task.reconcile_scan_statistics(truncated).await.is_err());
        assert!(!task.snapshot().await.unwrap().distributions_reconciled);
        task.reconcile_scan_statistics(summary()).await?;
        let mut checkpoint = task.statistics_checkpoint().await?;
        let mut old: serde_json::Value = serde_json::from_str(&checkpoint)?;
        old["stats"]["Full"]["extension_stats"] = serde_json::json!({"txt":[5,1]});
        old["stats"]["Full"]["regular_file_count"] = 2.into();
        old["stats"]["Full"]["regular_file_size"] = 15.into();
        old["report"]["scan"]["scanned_entries"] = 2.into();
        old["report"]["scan"]["retained_entries"] = 2.into();
        old["report"]["scan"]["counts"]["scanned"]["regular_files"] = 2.into();
        old["report"]["scan"]["counts"]["retained"]["regular_files"] = 2.into();
        old["report"]["scan"]["counts"]["regular_file_bytes"] = 15.into();
        let legacy = scan();
        legacy
            .restore_statistics(&mut old.to_string(), &CancellationToken::new())
            .await?;
        legacy.initialize_scan_statistics(capabilities(), Some(123)).await?;
        let report = legacy.inner.as_ref().unwrap().lock().await.to_report(true);
        let entries = report.final_stats.unwrap().extension_stats.unwrap();
        assert_eq!(
            (entries[0].extension.as_str(), entries[0].total_size, entries[0].count),
            ("", 10, 1)
        );
        assert_eq!(entries[1].extension, "txt");
        let restored = scan();
        restored
            .restore_statistics(&mut checkpoint, &CancellationToken::new())
            .await?;
        restored.initialize_scan_statistics(capabilities(), Some(123)).await?;
        let report = restored.inner.as_ref().unwrap().lock().await.to_report(true);
        let entries = report.final_stats.unwrap().extension_stats.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(
            (entries[0].extension.as_str(), entries[0].total_size, entries[0].count),
            ("txt", 42, 1)
        );

        // 同一份快照若确认未提交，重新对账失败时不能发布旧排名或伪造空分布。
        restored.invalidate_scan_distributions().await;
        let mut inconsistent = summary();
        inconsistent.extensions.total_bytes = 41;
        assert!(restored.reconcile_scan_statistics(inconsistent).await.is_err());
        let report = restored.inner.as_ref().unwrap().lock().await.to_report(true);
        let snapshot = report.scan.unwrap();
        assert!(snapshot.complete && !snapshot.has_distributions());
        let stats = report.final_stats.unwrap();
        assert_eq!((stats.regular_files, stats.regular_file_size), (1, 42));
        assert!(
            stats.extension_stats.is_none()
                && stats.time_range_stats.is_none()
                && stats.file_size_range_stats.is_none()
        );
        restored.reconcile_scan_statistics(summary()).await?;
        assert!(restored.snapshot().await.unwrap().has_distributions());
        Ok(())
    }
}
