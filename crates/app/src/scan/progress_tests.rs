//! 检查点只保存完成前缀，半个目录的实际统计可以显示但不能进入持久累计。
#![allow(clippy::unwrap_used)]
use super::*;
use crate::scan::statistics::scan_capabilities;
use crate::{
    config::{ConsoleConfig, ConsumerConfig, JobType},
    consumer::ConsumerManager,
    storage_factory::{StorageRole, create_storage_for_role},
};
use data_mover::{
    model::StoragePath,
    traversal::{Checkpoint, EntryKindCounts, ScanTotals, TraversalCompletion},
};
use db::ClickHouseConfig;
use utils::app_config::DatabaseConfig;

async fn manager() -> Result<ConsumerManager> {
    let config = ConsumerConfig {
        job_id: "prefix".into(),
        job_dir: String::new(),
        job_type: JobType::Scan,
        db_config: DatabaseConfig {
            enabled: false,
            batch_size: 256,
            clickhouse: ClickHouseConfig {
                path_shard_dsns: None,
                mode: Default::default(),
                cluster: None,
                dsn: "http://127.0.0.1:8123".into(),
                dial_timeout: 1,
                read_timeout: 1,
                database: "default".into(),
                username: "default".into(),
                password: None,
            },
        },
        console_config: ConsoleConfig {
            raw_command_line: String::new(),
        },
        progress_callback_url: None,
    };
    let manager = ConsumerManager::new(&config).await?;
    let directory = tempfile::tempdir()?;
    let storage =
        create_storage_for_role(&directory.path().to_string_lossy(), None, false, StorageRole::Source).await?;
    manager
        .task_statistics()
        .initialize_scan_statistics(scan_capabilities(&storage, false), Some(1_700_000_000_000_000_000))
        .await?;
    Ok(manager)
}

#[tokio::test]
async fn resumed_scan_with_an_unnamed_child_in_the_confirmed_prefix_remains_incomplete()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    let manager = manager().await?;
    let statistics = manager.task_statistics();
    let mut progress = ScanProgress::new(TraversalOrder::Blocks, ScanCounts::default(), None);
    let mut directory = block("a", 1, 1, true);
    directory.scanned.unknown = 1;
    directory.failed.unknown = 1;
    progress
        .push(directory, &statistics, &ScanCancellation::new(Default::default()))
        .await?;
    let prefix = progress.checkpoint_counts()?.clone();
    let checkpoint = statistics.checkpoint_for_scan_prefix(&prefix).await?;
    let saved: serde_json::Value = serde_json::from_str(&checkpoint)?;
    assert_eq!(saved["report"]["detail"]["error_count"], 1);
    progress.confirm(vec![1]);

    progress
        .resumed(
            &TraversalResume {
                attempt: 2,
                checkpoint: Some(Checkpoint::from_bytes(vec![1].into())),
            },
            &statistics,
        )
        .await?;
    let resumed: serde_json::Value = serde_json::from_str(&statistics.statistics_checkpoint().await?)?;
    assert_eq!(resumed["report"]["detail"]["error_count"], 1);
    assert_eq!(resumed["stats"]["Full"]["error_stats"]["scan"], 1);
    progress
        .push(
            block("b", 2, 1, true),
            &statistics,
            &ScanCancellation::new(Default::default()),
        )
        .await?;
    let result = progress
        .finish_scan(
            TraversalOutcome::Completed(TraversalCompletion::new(ScanTotals::default())),
            &statistics,
        )
        .await;
    assert!(matches!(
        result,
        Err(AppError::ObservationScanIncomplete { entry_failures: 1 })
    ));
    let snapshot = statistics.snapshot().await.unwrap();
    assert_eq!(snapshot.counts.retained.regular_files, 3);
    assert_eq!(snapshot.counts.failed.total(), 1);
    assert!(!snapshot.complete);
    Ok(())
}
fn block(path: &str, count: u64, revision: u64, complete: bool) -> DirectoryStatistics {
    let kinds = EntryKindCounts {
        regular_files: count,
        ..Default::default()
    };
    DirectoryStatistics {
        path: StoragePath::new(path).unwrap(),
        pass_start: revision == 1,
        revision,
        scanned: kinds,
        retained: kinds,
        filtered: EntryKindCounts::default(),
        failed: EntryKindCounts::default(),
        vanished: EntryKindCounts::default(),
        pruned_dirs: 0,
        truncated_dirs: 0,
        regular_file_bytes: count * 10,
        unknown_file_sizes: 0,
        versions: 0,
        delete_markers: 0,
        all_versions_bytes: count * 10,
        outcome: complete.then_some(ListingOutcome::Complete),
        vanished_listing: false,
    }
}

#[tokio::test]
async fn live_300_checkpoint_200_and_resume_to_1000_preserve_new_errors_and_diagnostics() -> Result<()> {
    let manager = manager().await?;
    let statistics = manager.task_statistics();
    let mut progress = ScanProgress::new(TraversalOrder::Blocks, ScanCounts::default(), None);
    progress
        .push(
            block("a", 200, 1, true),
            &statistics,
            &ScanCancellation::new(Default::default()),
        )
        .await?;
    let prefix = progress.checkpoint_counts()?.clone();
    progress.confirm(vec![1, 2, 3]);
    progress
        .push(
            block("b", 100, 1, false),
            &statistics,
            &ScanCancellation::new(Default::default()),
        )
        .await?;
    assert!(progress.checkpoint_counts().is_err());
    assert_eq!(statistics.snapshot().await.unwrap().scanned_entries, 300);
    let checkpoint = statistics.checkpoint_for_scan_prefix(&prefix).await?;
    let saved: serde_json::Value = serde_json::from_str(&checkpoint)?;
    assert_eq!(saved["stats"]["Full"]["regular_file_count"], 200);
    assert_eq!(saved["report"]["scan"]["scanned_entries"], 200);
    assert_eq!(
        statistics.snapshot().await.unwrap().scanned_entries,
        300,
        "serializing a prefix must not mutate live counters"
    );
    manager
        .record_task_failures(&["new diagnostic after checkpoint".into()])
        .await;
    let before: serde_json::Value = serde_json::from_str(&statistics.statistics_checkpoint().await?)?;
    progress
        .resumed(
            &TraversalResume {
                attempt: 2,
                checkpoint: Some(Checkpoint::from_bytes(vec![1, 2, 3].into())),
            },
            &statistics,
        )
        .await?;
    let after: serde_json::Value = serde_json::from_str(&statistics.statistics_checkpoint().await?)?;
    assert_eq!(before["callback"], after["callback"]);
    assert_eq!(
        before["stats"]["Full"]["error_stats"],
        after["stats"]["Full"]["error_stats"]
    );
    assert_eq!(statistics.snapshot().await.unwrap().scanned_entries, 200);
    progress
        .push(
            block("b", 100, 1, false),
            &statistics,
            &ScanCancellation::new(Default::default()),
        )
        .await?;
    assert_eq!(statistics.snapshot().await.unwrap().scanned_entries, 300);
    progress
        .push(
            block("b", 800, 2, true),
            &statistics,
            &ScanCancellation::new(Default::default()),
        )
        .await?;
    assert_eq!(statistics.snapshot().await.unwrap().scanned_entries, 1000);
    assert_eq!(progress.checkpoint_counts()?.scanned.total(), 1000);
    Ok(())
}

#[tokio::test]
async fn unordered_root_restart_drops_attempt_counts_and_does_not_offer_a_checkpoint() -> Result<()> {
    let manager = manager().await?;
    let statistics = manager.task_statistics();
    let mut progress = ScanProgress::new(TraversalOrder::Unordered, ScanCounts::default(), None);
    progress
        .push(
            block("a", 100, 1, false),
            &statistics,
            &ScanCancellation::new(Default::default()),
        )
        .await?;
    progress
        .push(
            block("b", 200, 1, false),
            &statistics,
            &ScanCancellation::new(Default::default()),
        )
        .await?;
    progress
        .push(
            block("a", 150, 2, true),
            &statistics,
            &ScanCancellation::new(Default::default()),
        )
        .await?;
    assert_eq!(statistics.snapshot().await.unwrap().scanned_entries, 350);
    assert!(progress.checkpoint_counts().is_err());
    progress
        .resumed(
            &TraversalResume {
                attempt: 2,
                checkpoint: None,
            },
            &statistics,
        )
        .await?;
    assert_eq!(statistics.snapshot().await.unwrap().scanned_entries, 0);
    progress
        .push(
            block("a", 500, 1, true),
            &statistics,
            &ScanCancellation::new(Default::default()),
        )
        .await?;
    assert_eq!(statistics.snapshot().await.unwrap().scanned_entries, 500);
    assert_eq!(statistics.snapshot().await.unwrap().restarts, 1);
    Ok(())
}

#[tokio::test]
async fn recovery_marker_must_match_the_confirmed_cursor_and_order() -> Result<()> {
    let manager = manager().await?;
    let statistics = manager.task_statistics();
    let mut progress = ScanProgress::new(TraversalOrder::Blocks, ScanCounts::default(), Some(vec![1]));
    assert!(
        progress
            .resumed(
                &TraversalResume {
                    attempt: 2,
                    checkpoint: None
                },
                &statistics
            )
            .await
            .is_err()
    );
    let marker = TraversalResume {
        attempt: 2,
        checkpoint: Some(Checkpoint::from_bytes(vec![2].into())),
    };
    assert!(progress.resumed(&marker, &statistics).await.is_err());
    let mut unordered = ScanProgress::new(TraversalOrder::Unordered, ScanCounts::default(), None);
    assert!(unordered.resumed(&marker, &statistics).await.is_err());
    progress
        .push(
            block("a", 10, 1, false),
            &statistics,
            &ScanCancellation::new(Default::default()),
        )
        .await?;
    assert!(progress.finish().is_err());
    progress
        .push(
            block("a", 20, 2, true),
            &statistics,
            &ScanCancellation::new(Default::default()),
        )
        .await?;
    progress.finish()
}

#[tokio::test]
async fn cancellation_includes_current_unnamed_failures_but_recovery_discards_them() -> Result<()> {
    let manager = manager().await?;
    let statistics = manager.task_statistics();
    for prior in [0, 1] {
        let mut counts = ScanCounts::default();
        counts.failed.unknown = prior;
        let mut progress = ScanProgress::new(TraversalOrder::Blocks, counts, None);
        progress.observe_unnamed_failure();
        assert_eq!(progress.checkpoint_counts()?.failed.total(), prior);
        assert!(matches!(
            progress.finish_scan(TraversalOutcome::Cancelled, &statistics).await,
            Err(AppError::ObservationScanIncomplete {entry_failures}) if entry_failures == prior + 1
        ));
        let mut directory = block("a", 1, 1, true);
        directory.failed.unknown = 1;
        progress
            .push(directory, &statistics, &ScanCancellation::new(Default::default()))
            .await?;
        assert_eq!(progress.observed_failures(), prior + 1);
        progress
            .resumed(
                &TraversalResume {
                    checkpoint: None,
                    attempt: 2,
                },
                &statistics,
            )
            .await?;
        assert_eq!(progress.observed_failures(), prior);
    }
    Ok(())
}

#[tokio::test]
async fn unread_prefetch_errors_survive_stop_without_claiming_delivery() -> Result<()> {
    let manager = manager().await?;
    let statistics = manager.task_statistics();
    let mut failures = ReadFailures::new(2);
    let mut directory = block("pending", 1, 1, false);
    directory.failed.unknown = 1;
    failures.observe(&ResumableScanItem::Statistics(Box::new(directory)));
    let error = failures
        .settle(Err(AppError::ObservationScanIncomplete { entry_failures: 1 }))
        .unwrap_err();
    assert!(matches!(
        error,
        AppError::ObservationScanIncomplete { entry_failures: 3 }
    ));
    statistics.finish_incomplete_scan(3).await;
    let saved: serde_json::Value = serde_json::from_str(&statistics.statistics_checkpoint().await?)?;
    assert_eq!(saved["callback"]["diagnostics_incomplete"], true);
    Ok(())
}

#[tokio::test]
async fn cancellation_before_statistics_lock_preserves_failed_revision() -> Result<()> {
    let manager = manager().await?;
    let statistics = manager.task_statistics();
    let mut progress = ScanProgress::new(TraversalOrder::Blocks, ScanCounts::default(), None);
    let cancel = ScanCancellation::new(Default::default());
    let mut directory = block("a", 1, 1, false);
    directory.failed.unknown = 1;
    cancel.cancel();
    assert!(
        progress
            .push(directory, &statistics, &cancel)
            .await
            .unwrap_err()
            .is_confirmed_cancellation()
    );
    assert_eq!(progress.observed_failures(), 1);
    assert!(progress.checkpoint_counts().is_err());
    Ok(())
}

#[tokio::test]
async fn incomplete_directory_updates_live_statistics_without_becoming_a_checkpoint() -> Result<()> {
    for outcome in [ListingOutcome::Interrupted, ListingOutcome::Unreadable] {
        let manager = manager().await?;
        let statistics = manager.task_statistics();
        let mut progress = ScanProgress::new(TraversalOrder::Blocks, ScanCounts::default(), None);
        let mut directory = block("a", 1, 1, true);
        directory.outcome = Some(outcome);
        let expected = directory_counts(&directory);
        assert!(
            progress
                .push(directory, &statistics, &ScanCancellation::new(Default::default()))
                .await
                .is_err()
        );
        assert_eq!(statistics.snapshot().await.unwrap().counts, expected);
        assert!(progress.checkpoint_counts().is_err());
    }
    Ok(())
}

#[tokio::test]
async fn replay_of_mixed_entries_matches_uninterrupted_scan_in_every_counter()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    async fn scan(restart: bool) -> Result<ScanCounts> {
        let manager = manager().await?;
        let statistics = manager.task_statistics();
        let mut progress = ScanProgress::new(TraversalOrder::Blocks, ScanCounts::default(), None);
        let mut first = block("a", 190, 1, true);
        first.scanned.symlinks = 9;
        first.retained.symlinks = 7;
        first.filtered.symlinks = 2;
        first.scanned.unknown = 1;
        first.failed.unknown = 1;
        progress
            .push(first, &statistics, &ScanCancellation::new(Default::default()))
            .await?;
        let prefix = progress.checkpoint_counts()?.clone();
        progress.confirm(vec![1]);
        if restart {
            let mut partial = block("b", 90, 1, false);
            partial.scanned.symlinks = 10;
            partial.filtered.symlinks = 10;
            progress
                .push(partial, &statistics, &ScanCancellation::new(Default::default()))
                .await?;
            assert_eq!(statistics.scanned_entries().await, 300);
            assert!(progress.checkpoint_counts().is_err());
            progress
                .resumed(
                    &TraversalResume {
                        attempt: 2,
                        checkpoint: Some(Checkpoint::from_bytes(vec![1].into())),
                    },
                    &statistics,
                )
                .await?;
            assert_eq!(statistics.snapshot().await.unwrap().counts, prefix);
        }
        let mut last = block("b", 780, 1, true);
        last.scanned.symlinks = 20;
        last.filtered.symlinks = 12;
        last.retained.symlinks = 8;
        progress
            .push(last, &statistics, &ScanCancellation::new(Default::default()))
            .await?;
        let counts = statistics.snapshot().await.unwrap().counts;
        assert_eq!(&counts, progress.checkpoint_counts()?);
        Ok(counts)
    }
    let resumed = scan(true).await?;
    assert_eq!(resumed, scan(false).await?);
    assert_eq!(resumed.scanned.total(), 1000);
    assert_eq!(resumed.filtered.symlinks, 14);
    assert_eq!(resumed.retained.symlinks, 15);
    assert_eq!(resumed.failed.unknown, 1);
    Ok(())
}
