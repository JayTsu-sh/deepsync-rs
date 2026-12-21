//! 历史版本的行级确认与 entry 级复制完成分别推进，防止部分完成和版本数放大计数。
#![allow(clippy::unwrap_used)]

use std::sync::Arc;

use data_mover::model::{BackendKind, EntryKind, HistoryOrder, ObjectHistory, ObservedEntry, StoragePath};
use task_model::observation::{EntryProgress, ObservedItem};
use task_model::{SourcePresence, StorageEntryMessage, TargetRetention, TargetRetentionReason};

use super::FileSizeRange;
use super::IncrementalStats;
use super::callback_state::CallbackState;
use super::journal;
use super::{FullStats, ProgressBar, ProgressDetail, StatisticConsumer, StatsKind};
use crate::config::JobType;
use crate::migration_fixtures::request;
use crate::observed_fixtures::observation;
use task_model::migration::{CopyGeneration, CopyGenerationPhase, CopyGenerationPlan};

fn retention_consumer() -> StatisticConsumer {
    StatisticConsumer {
        stats: StatsKind::Full(FullStats::new(
            JobType::Copy,
            "retention".into(),
            String::new(),
            String::new(),
        )),
        progress_bar: ProgressBar::new(),
        callback_url: None,
        generation_commit_result: None,
        migration: None,
        scan_snapshot: None,
        callback: CallbackState::default(),
        pb_handle: None,
    }
}

#[test]
fn retained_entry_and_unexpanded_scope_are_visible_without_counting_errors_or_fake_entries() {
    let mut consumer = retention_consumer();
    let retention = TargetRetention::entry(
        &StoragePath::new("payload").unwrap(),
        TargetRetentionReason::SourceDeletionUnconfirmed,
    );
    for decision in [
        retention,
        TargetRetention::source_range(TargetRetentionReason::FilteredSelection),
    ] {
        consumer.update_statistics(&StorageEntryMessage::TargetPreserved {
            retention: Box::new(decision),
            reason: "source deletion was not verified; retaining target".into(),
        });
    }
    let batch = consumer.callback.outbox.prepare_batch().unwrap();
    assert_eq!(batch.events.len(), 2);
    assert_eq!(batch.events[0].code, "target_preserved");
    assert_eq!(
        batch.events[0].retention.as_ref().unwrap().source_presence,
        SourcePresence::Unknown
    );
    let report = consumer.to_report(true);
    assert_eq!(report.target_preserved_count, 1);
    assert_eq!(report.task_error_count, 0);
    assert!(matches!(
        report.detail,
        ProgressDetail::Full {
            error_count: 0,
            scanned_files: 0,
            ..
        }
    ));
    assert_eq!(consumer.callback.outbox.prepare_batch().unwrap(), batch);
    assert!(consumer.callback.outbox.ack(&batch.batch_id));
    assert!(consumer.callback.outbox.prepare_batch().is_none());
    assert_eq!(consumer.to_report(true).target_preserved_count, 1);
}

#[test]
fn retained_details_remain_bounded_redacted_and_restorable_without_recounting() {
    let mut consumer = retention_consumer();
    let mut retention = TargetRetention::entry(
        &StoragePath::new("payload").unwrap(),
        TargetRetentionReason::SourceQueryFailed,
    );
    retention.target_path = Some(format!("s3://access:secret@bucket/{}", "x".repeat(5000)));
    consumer.update_statistics(&StorageEntryMessage::TargetPreserved {
        retention: Box::new(retention),
        reason: "cannot verify s3://access:secret@bucket/path".into(),
    });
    let batch = consumer.callback.outbox.prepare_batch().unwrap();
    assert!(batch.events[0].is_bounded());
    let encoded = serde_json::to_string(&batch).unwrap();
    assert!(!encoded.contains("access:secret"));
    assert!(journal::records(&batch.events).is_ok());
    let saved = serde_json::to_vec(&consumer.callback).unwrap();
    let mut restored = CallbackState::default();
    restored
        .restore_checkpoint(serde_json::from_slice(&saved).unwrap())
        .unwrap();
    assert_eq!(restored.target_preserved_count, 1);
    assert_eq!(restored.outbox.prepare_batch().unwrap(), batch);
    assert!(restored.outbox.ack(&batch.batch_id));
    assert_eq!(restored.target_preserved_count, 1);
}

fn history_entry() -> Arc<ObservedEntry> {
    let mut records = Vec::new();
    let mut latest = None;
    for index in 1..=20 {
        let entry = observation(
            BackendKind::S3,
            "payload".into(),
            EntryKind::File,
            index,
            [0; 3],
            None,
            None,
            None,
            Some((Some(format!("v{index}")), index == 20, false)),
        );
        records.push(entry.history().unwrap().records()[0].clone());
        latest = Some(entry);
    }
    Arc::new(
        latest
            .unwrap()
            .with_history(Some(Box::new(
                ObjectHistory::whole(records, HistoryOrder::Server).unwrap(),
            )))
            .unwrap(),
    )
}

fn check_count(stats: &FullStats, count: usize, bytes: u64) {
    assert_eq!(stats.total_count(), count);
    assert_eq!(stats.total_size(), bytes as i64);
    match stats.progress_detail(0) {
        ProgressDetail::Full {
            scanned_files,
            total_bytes,
            ..
        } => {
            assert_eq!(scanned_files, count as u64);
            assert_eq!(total_bytes, bytes);
        }
        other @ ProgressDetail::Incremental { .. } => panic!("unexpected report: {other:?}"),
    }
}

#[test]
fn partial_and_complete_history_entries_have_distinct_counts_and_selected_bytes() {
    let entry = history_entry();
    let mut stats = FullStats::new(JobType::Copy, "versions".into(), String::new(), String::new());
    for item in ObservedItem::all(&entry) {
        let message = StorageEntryMessage::New(item);
        stats.update_from_message(&message);
        check_count(&stats, 0, 0);
    }
    let completed = StorageEntryMessage::CopyEntryCompleted {
        entry,
        logical_bytes: 210,
    };
    stats.update_from_message(&completed);
    check_count(&stats, 1, 210);
}

#[test]
fn latest_only_selection_counts_one_entry_and_only_the_selected_payload() {
    let entry = history_entry();
    let mut stats = FullStats::new(JobType::Copy, "latest".into(), String::new(), String::new());
    let message = StorageEntryMessage::New(ObservedItem::all(&entry).last().unwrap());
    stats.update_from_message(&message);
    check_count(&stats, 0, 0);
    let completed = StorageEntryMessage::CopyEntryCompleted {
        entry,
        logical_bytes: 20,
    };
    stats.update_from_message(&completed);
    check_count(&stats, 1, 20);
}

#[test]
fn incremental_version_acknowledgements_do_not_count_entries_before_group_completion() {
    let entry = history_entry();
    let mut consumer = retention_consumer();
    consumer.stats = StatsKind::Incremental(IncrementalStats::new(
        JobType::IncrementalCopy,
        "delta".into(),
        String::new(),
        String::new(),
    ));
    consumer.progress_bar = ProgressBar::new();
    for item in ObservedItem::all(&entry) {
        consumer.update_statistics(&StorageEntryMessage::New(item));
    }
    assert!(matches!(
        consumer.to_report(false).detail,
        ProgressDetail::Incremental {
            new_count: 0,
            changed_count: 0,
            ..
        }
    ));
    consumer.update_statistics(&StorageEntryMessage::CopyEntryDeltaCompleted {
        entry,
        change: task_model::EntryChange::New,
        logical_bytes: 210,
    });
    assert!(matches!(
        consumer.to_report(true).detail,
        ProgressDetail::Incremental {
            new_count: 1,
            new_size: 210,
            changed_count: 0,
            error_count: 0,
            ..
        }
    ));
    let StatsKind::Incremental(stats) = &consumer.stats else {
        panic!("delta counts")
    };
    assert_eq!(stats.new.total_count(), 1);
    assert_eq!(stats.new.total_size(), 210);
}

#[test]
fn incremental_inventory_keeps_entry_counts_and_selected_bytes_across_history_segments() {
    for history_target in [false, true] {
        for cap in [1, 7, 20] {
            let mut consumer = retention_consumer();
            consumer.stats = StatsKind::Incremental(IncrementalStats::new(
                JobType::IncrementalCopy,
                "inventory".into(),
                String::new(),
                String::new(),
            ));
            consumer.progress_bar = ProgressBar::new();
            let mut request = request("inventory", true);
            request.binding.target_history = history_target;
            consumer.migration = Some(
                CopyGeneration {
                    root_snapshot: None,
                    sequence: 1,
                    revision: 2,
                    plan: CopyGenerationPlan::decide(&request, None, false).unwrap(),
                    request,
                    phase: CopyGenerationPhase::Prepared,
                    baseline_prepared: true,
                    target_reconciliation_completed: None,
                }
                .report(),
            );
            for entry in history_entry().as_ref().clone().into_segments(cap) {
                consumer.update_statistics(&StorageEntryMessage::Scanned(Arc::new(entry)));
            }
            let bytes = if history_target { 210 } else { 20 };
            assert!(matches!(consumer.to_report(false).detail, ProgressDetail::Incremental {
                scanned_files:1,scanned_size,error_count:0,..
            } if scanned_size==bytes));
            let StatsKind::Incremental(stats) = &consumer.stats else {
                panic!("incremental inventory")
            };
            assert_eq!(stats.scanned.total_count(), 1);
            assert_eq!(stats.scanned.total_size(), bytes as i64);
            assert_eq!(
                stats
                    .scanned
                    .time_range_stats
                    .values()
                    .map(|value| value.1)
                    .sum::<usize>(),
                1
            );
        }
    }
}

#[test]
fn history_inventory_size_buckets_keep_counts_and_bytes_in_the_selected_scope() {
    let versions: Vec<_> = [("old", 8 * 1024 * 1024), ("latest", 1)]
        .into_iter()
        .map(|(id, size)| {
            observation(
                BackendKind::S3,
                "payload".into(),
                EntryKind::File,
                size,
                [0; 3],
                None,
                None,
                None,
                Some((Some(id.into()), id == "latest", false)),
            )
        })
        .collect();
    let records = versions
        .iter()
        .flat_map(|entry| entry.history().unwrap().records().iter().cloned())
        .collect();
    let whole = versions[1]
        .clone()
        .with_history(Some(Box::new(
            ObjectHistory::whole(records, HistoryOrder::Server).unwrap(),
        )))
        .unwrap();
    for latest_only in [false, true] {
        let mut stats = FullStats::new(JobType::IncrementalCopy, "buckets".into(), String::new(), String::new());
        for segment in whole.clone().into_segments(1) {
            stats.update(&EntryProgress::copy_inventory(&segment, latest_only));
        }
        let bytes = if latest_only { 1 } else { 8 * 1024 * 1024 + 1 };
        assert_eq!(stats.total_count(), 1);
        assert_eq!(stats.total_size(), bytes);
        let nonempty: Vec<_> = stats
            .file_size_range_stats
            .iter()
            .filter(|(_, value)| value.0 != 0 || value.1 != 0)
            .collect();
        assert_eq!(nonempty.len(), 1);
        assert_eq!(
            *nonempty[0].0,
            if latest_only {
                FileSizeRange::LessThan4K
            } else {
                FileSizeRange::Between2MAnd16M
            }
        );
        assert_eq!(*nonempty[0].1, (bytes, 1));
    }
}

#[test]
fn multiple_version_errors_count_one_failed_entry_and_keep_every_version_reason() {
    let entry = history_entry();
    let mut consumer = StatisticConsumer {
        stats: StatsKind::Full(FullStats::new(
            JobType::Copy,
            "failed-versions".into(),
            String::new(),
            String::new(),
        )),
        progress_bar: ProgressBar::new(),
        callback_url: None,
        generation_commit_result: None,
        migration: None,
        scan_snapshot: None,
        callback: CallbackState::default(),
        pb_handle: None,
    };
    for (index, item) in ObservedItem::all(&entry).enumerate() {
        consumer.update_statistics(&StorageEntryMessage::CopyVersionFailed {
            entry: item,
            phase: "source_metadata".into(),
            backend: BackendKind::S3,
            reason: "PermissionDenied: AccessDenied reading object tags".into(),
            first_in_entry: index == 0,
        });
    }
    let mut report = consumer.to_report(true);
    assert!(matches!(
        report.detail,
        ProgressDetail::Full {
            error_count: 1,
            scanned_files: 0,
            ..
        }
    ));
    report.diagnostics = consumer.callback.outbox.prepare_batch();
    let batch = report.diagnostics.as_ref().unwrap();
    assert_eq!(batch.events.len(), 20);
    for (index, event) in batch.events.iter().enumerate() {
        assert_eq!(event.path.as_deref(), Some("payload"));
        assert!(event.message.contains(&format!("version=v{} ", index + 1)));
        assert!(event.message.contains("phase=source_metadata"));
        assert!(event.message.contains("AccessDenied reading object tags"));
    }
    let json = serde_json::to_value(report).unwrap();
    assert_eq!(json["detail"]["error_count"], 1);
    assert_eq!(json["final_stats"]["errors"]["copy"], 1);
    assert_eq!(json["final_stats"]["errors"]["scan"], 0);
    assert_eq!(json["diagnostics"]["events"].as_array().unwrap().len(), 20);
}

#[test]
fn display_and_reports_share_task_counts_and_rate_units() {
    for job in [
        JobType::Scan,
        JobType::IncrementalScan,
        JobType::Copy,
        JobType::IncrementalCopy,
        JobType::IntegrityCheck,
    ] {
        let mut consumer = retention_consumer();
        consumer.stats = StatsKind::new(job.clone(), "progress".into(), String::new(), String::new());
        let copying = matches!(job, JobType::Copy | JobType::IncrementalCopy);
        if copying {
            consumer.get_bytes_tracker().add_published(17);
        }
        let full = match &mut consumer.stats {
            StatsKind::Full(s) => s,
            StatsKind::Incremental(s) => {
                s.renamed.regular_file_count = 2;
                &mut s.scanned
            }
        };
        full.regular_file_count = 5;
        full.symlink_count = 1;
        full.dir_count = 3;
        full.regular_file_size = 100;
        let snapshot = consumer.progress_snapshot();
        assert_eq!(snapshot.rate_bytes(), if copying { 17 } else { 100 });
        let live = consumer.to_report(false);
        let report = consumer.to_report(true);
        assert_eq!(live.detail.totals(), snapshot.detail.totals());
        assert_eq!(report.detail.totals(), snapshot.detail.totals());
        assert_eq!(report.job_type, job.to_callback_name());
        let totals = report.detail.totals();
        assert_eq!(
            (totals.scanned_files, totals.scanned_dirs, totals.total_bytes),
            (6, 3, 100)
        );
        let final_stats = report.final_stats.unwrap();
        assert_eq!(
            (final_stats.regular_files, final_stats.symlinks, final_stats.dirs),
            (5, 1, 3)
        );
        // 本用例未建立扫描快照。只有复制任务在这一阶段有可发布的分布。
        assert_eq!(final_stats.extension_stats.is_some(), copying);
        assert_eq!(final_stats.time_range_stats.is_some(), copying);
        assert_eq!(final_stats.file_size_range_stats.is_some(), copying);
        if matches!(job, JobType::IncrementalCopy | JobType::IncrementalScan) {
            assert!(matches!(
                report.detail,
                ProgressDetail::Incremental { renamed_count: 2, .. }
            ));
            assert_eq!(final_stats.incremental.unwrap().renamed.total_count(), 2);
        } else {
            assert!(final_stats.incremental.is_none());
        }
    }
}

#[test]
fn integrity_outcomes_are_disjoint_and_fixes_do_not_inflate_checked_count() {
    use task_model::integrity::{FixStatus, IntegrityOutcome};
    let mut consumer = retention_consumer();
    consumer.stats = StatsKind::new(JobType::IntegrityCheck, "check".into(), String::new(), String::new());
    let entry = history_entry();
    for outcome in [
        IntegrityOutcome::Passed,
        IntegrityOutcome::Missing,
        IntegrityOutcome::Unverified,
        IntegrityOutcome::Skipped,
        IntegrityOutcome::Mismatch(FixStatus::Fixed),
        IntegrityOutcome::Mismatch(FixStatus::PartiallyFixed),
        IntegrityOutcome::Mismatch(FixStatus::FixFailed),
        IntegrityOutcome::Mismatch(FixStatus::NotAttempted),
    ] {
        consumer.update_statistics(&StorageEntryMessage::IntegrityChecked {
            entry: entry.clone(),
            outcome,
        });
    }
    let report = consumer.to_report(true);
    let summary = report.final_stats.unwrap().integrity.unwrap();
    assert_eq!(summary.checked(), 7);
    assert_eq!(
        (summary.passed, summary.missing, summary.unverified, summary.mismatched),
        (1, 1, 1, 4)
    );
    assert_eq!((summary.fixed, summary.partially_fixed, summary.fix_failed), (1, 1, 1));
    assert_eq!(report.detail.totals().scanned_files, 7);
    assert_eq!((report.skipped_count, summary.skipped), (1, 1));
}

#[test]
fn report_moves_confirmed_ranges_to_published_once() {
    let progress = retention_consumer();
    let totals = progress.get_bytes_tracker();
    let file = totals.track();
    let observer = file.observer();
    observer.confirmed(40, 10);
    observer.confirmed(35, 10);
    observer.confirmed(40, 10);
    observer.checkpoint(50);
    let report = progress.to_report(false);
    assert_eq!(report.in_flight_bytes, 15);
    assert!(matches!(
        report.detail,
        ProgressDetail::Full {
            transferred_bytes: 0,
            ..
        }
    ));

    observer.published(15);
    observer.published(15);
    observer.confirmed(50, 5);
    let report = progress.to_report(false);
    assert_eq!(report.in_flight_bytes, 0);
    assert!(matches!(
        report.detail,
        ProgressDetail::Full {
            transferred_bytes: 15,
            ..
        }
    ));
    drop(file);

    let cancelled = totals.track();
    cancelled.observer().confirmed(0, 20);
    drop(cancelled);
    let report = progress.to_report(false);
    assert_eq!(report.in_flight_bytes, 0);
    assert!(matches!(
        report.detail,
        ProgressDetail::Full {
            transferred_bytes: 15,
            ..
        }
    ));
}
