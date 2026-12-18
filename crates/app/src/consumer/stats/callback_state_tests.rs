//! 回调只从已确认的数据库 checkpoint 恢复，不读取或写入本地扫描日志。
#![allow(clippy::unwrap_used)]
use super::*;
const ROUND: i64 = 1_700_000_000_000_000_000;

#[test]
fn confirmed_outbox_survives_restart_and_unconfirmed_tail_is_not_mixed_in() -> Result<()> {
    let mut original = CallbackState::default();
    original.initialize_scan("scan", Some(ROUND))?;
    original.outbox.enqueue("scan", "confirmed", "checkpoint error", None);
    let batch = original.outbox.prepare_batch().unwrap();
    let checkpoint = serde_json::to_vec(&original)?;
    original.outbox.enqueue("scan", "tail", "unconfirmed error", None);
    let mut resumed = CallbackState::default();
    let attempt = resumed.identity.attempt_id.clone();
    resumed.restore_checkpoint(serde_json::from_slice(&checkpoint)?)?;
    resumed.initialize_scan("scan", Some(ROUND))?;
    assert_eq!(resumed.identity.attempt_id, attempt);
    let restored = resumed.outbox.prepare_batch().unwrap();
    assert_eq!(restored.batch_id, batch.batch_id);
    assert_eq!(restored.events.len(), 1);
    assert_eq!(restored.events[0].code, "confirmed");
    resumed.outbox.enqueue("scan", "new", "new attempt error", None);
    assert!(resumed.outbox.ack(&restored.batch_id));
    assert_eq!(resumed.outbox.prepare_batch().unwrap().events[0].code, "new");
    Ok(())
}

#[test]
fn new_round_does_not_restore_a_previous_round_queue() -> Result<()> {
    let mut callback = CallbackState::default();
    callback.initialize_scan("scan", Some(ROUND))?;
    callback.outbox.enqueue("scan", "old", "old", None);
    callback.initialize_scan("scan", Some(ROUND + 1))?;
    assert!(callback.outbox.prepare_batch().is_none());
    Ok(())
}

#[test]
fn scan_attempt_cannot_predate_its_persisted_round() -> Result<()> {
    let round_ms = u64::try_from(ROUND / 1_000_000)?;
    // 统计对象先创建，数据库准备完成后才选定新轮次。
    let mut first = CallbackState::default();
    first.identity.attempt_started_at_millis = round_ms - 7;
    let attempt = first.identity.attempt_id.clone();
    first.initialize_scan("scan", Some(ROUND))?;
    assert_eq!(first.identity.round_started_at_millis, round_ms);
    assert_eq!(first.identity.attempt_started_at_millis, round_ms);
    assert_eq!(first.identity.attempt_id, attempt);

    // 恢复时即使墙钟回拨也要生成有效身份；正常重试保留自己的启动时间。
    for started in [round_ms - 1, round_ms + 15] {
        let mut resumed = CallbackState::default();
        resumed.identity.attempt_started_at_millis = started;
        resumed.restore_checkpoint(first.clone())?;
        assert_eq!(resumed.identity.attempt_started_at_millis, started.max(round_ms));
        resumed.initialize_scan("scan", Some(ROUND))?;
        assert_eq!(resumed.identity.attempt_started_at_millis, started.max(round_ms));
        assert_eq!(resumed.identity.round_id, first.identity.round_id);
        assert_ne!(resumed.identity.attempt_id, attempt);
    }
    Ok(())
}

mod bounded_checkpoint_tests {
    use super::*;
    use crate::config::JobType;
    use crate::consumer::stats::{FullStats, StatsKind};
    use task_model::report::ProgressDetail;

    fn report() -> ProgressReport {
        ProgressReport {
            target_preserved_count: 0,
            skipped_count: 0,
            job_id: "legacy".into(),
            job_type: "Scan".into(),
            elapsed_secs: 0.0,
            speed_bytes_per_sec: 0.0,
            detail: ProgressDetail::Full {
                scanned_files: 0,
                scanned_dirs: 0,
                total_bytes: 0,
                transferred_bytes: 0,
                error_count: 0,
            },
            in_flight_bytes: 0,
            is_final: false,
            diagnostics_complete: false,
            task_error_count: 0,
            scan: None,
            callback_identity: None,
            diagnostics: None,
            scan_runtime: None,
            generation_commit_result: None,
            migration: None,
            final_stats: None,
        }
    }

    #[tokio::test]
    async fn restores_legacy_full_checkpoint_without_buffering_unbounded_extension_map() -> Result<()> {
        let stats = StatsKind::Full(FullStats::new(
            JobType::Scan,
            "legacy".into(),
            String::new(),
            String::new(),
        ));
        let saved = StatisticsCheckpoint {
            version: 2,
            stats,
            report: report(),
            callback: CallbackState::default(),
        };
        let json = serde_json::to_string(&saved)?;
        let mut legacy = vec![r#""$extension_stats":[9,2]"#.to_owned()];
        legacy.extend((0..4096).map(|i| format!(r#""bmp{i}":[1,1]"#)));
        legacy.push(format!(r#""{}":[9,2]"#, "z".repeat(1025)));
        let legacy = legacy.join(",");
        let bounded = r#""extension_stats":{"$extension_stats":1,"totals":[0,0],"candidates":{},"approximate":false}"#;
        assert!(json.contains(bounded));
        let mut json = json.replace(bounded, &format!(r#""extension_stats":{{{legacy}}}"#));
        let restored = SavedStatistics::read_bounded(&mut json, &Default::default()).await?;
        assert!(json.len() < 32768);
        assert!(!json.contains(&"z".repeat(1025)));
        let replay: SavedStatistics = serde_json::from_str(&json)?;
        let SavedStatistics::Current(replay) = replay else {
            panic!("expected current checkpoint")
        };
        let StatsKind::Full(full) = replay.stats else {
            panic!("expected full stats")
        };
        assert_eq!(
            full.extension_stats
                .report()
                .iter()
                .map(|entry| entry.total_size)
                .sum::<i64>(),
            4114
        );
        let SavedStatistics::Current(restored) = restored else {
            panic!("expected current checkpoint")
        };
        let StatsKind::Full(stats) = restored.stats else {
            panic!("expected full stats")
        };
        let distribution = stats.extension_stats.report();
        assert_eq!(distribution.iter().map(|entry| entry.count).sum::<usize>(), 4100);
        assert!(distribution.iter().all(|entry| entry.approximate));
        Ok(())
    }
}

#[tokio::test]
async fn cancelled_checkpoint_reader_stops_before_taking_input_and_between_chunks() {
    let token = CancellationToken::new();
    let mut json = String::from("large checkpoint");
    let mut reader = CheckpointReader {
        input: json.as_bytes(),
        cancel: &token,
    };
    let mut buffer = [0; 4];
    assert_eq!(reader.read(&mut buffer).unwrap(), 4);
    token.cancel();
    assert!(reader.read(&mut buffer).is_err());
    assert!(matches!(
        SavedStatistics::read_bounded(&mut json, &token).await,
        Err(AppError::ObservationScanCancelled)
    ));
    assert_eq!(json, "large checkpoint");
}

#[test]
fn cancelling_queued_checkpoint_releases_reader_before_pool_is_free() -> Result<()> {
    use std::{sync::mpsc, time::Duration};
    use tokio::{runtime::Builder, sync::oneshot, task::yield_now, time::timeout};
    static READERS: Semaphore = Semaphore::const_new(1);

    let runtime = Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_time()
        .build()?;
    runtime.block_on(async {
        let (ready, started) = oneshot::channel();
        let (release, waiting) = mpsc::channel::<()>();
        let occupied = spawn_blocking(move || {
            let _ = ready.send(());
            let _ = waiting.recv_timeout(Duration::from_secs(10));
        });
        started.await.unwrap();
        let permit = READERS.try_acquire().unwrap();
        let token = CancellationToken::new();
        let mut json = "x".repeat(128 * 1024);
        let result = {
            let queued = SavedStatistics::read_with_permit(&mut json, &token, permit);
            tokio::pin!(queued);
            select! {
                biased;
                _ = &mut queued => panic!("阻塞线程池占满时不应完成解析"),
                () = yield_now() => {}
            }
            token.cancel();
            timeout(Duration::from_secs(1), queued).await
        };
        assert!(json.is_empty(), "检查点应已进入解析队列");
        assert!(matches!(result, Ok(Err(AppError::ObservationScanCancelled))));
        // 阻塞线程仍未释放，后续恢复必须能取得全部解析许可。
        assert_eq!(READERS.available_permits(), 1);
        drop(release);
        occupied.await?;
        Ok(())
    })
}
