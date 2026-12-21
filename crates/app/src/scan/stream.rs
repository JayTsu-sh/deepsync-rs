//! 不落库扫描的轻量通道；与持久化通道共享取消及故障域。
use super::statistics::scan_capabilities;
use crate::error::StorageError;
use crate::scan::source::{ResumableScan, ResumableScanItem, ScanSourceMode};
use crate::storage_factory::read_policy;
use crate::{
    config::{JobType, initialize_consumer_config},
    consumer::{ConsumerManager, TaskStatistics},
    error::{AppError, Result},
    scan::{
        ScanRequest, ScanStep, ScanType, cancellation::ScanCancellation, progress::ScanProgress, scan_time,
        walk_options,
    },
    storage_factory::{StorageRole, open_existing},
};
use data_mover::{
    model::ObservedEntry,
    traversal::{TraversalOrder, TraversalOutcome},
};
use std::time::Duration;
use tokio::time::{MissedTickBehavior, interval};
use utils::app_config::AppConfig;

pub(super) async fn run(request: ScanRequest<'_>, config: AppConfig) -> Result<()> {
    let cancel = ScanCancellation::new(request.cancel.clone());
    let storage = cancel
        .interrupt(open_existing(
            request.path,
            None,
            StorageRole::Source,
            read_policy(&config.scan).operation_timeout,
            cancel.token(),
        ))
        .await??;
    let mut options = walk_options(
        request.depth,
        request.include.as_deref(),
        request.exclude.as_deref(),
        &config.scan,
    )?;
    options.filter_time_anchor = Some(i64::try_from(scan_time()?.as_secs())?);
    if let Some(startup) = request.startup {
        startup.publish(ScanStep::Plan(ScanType::Full), &cancel).await?;
    }
    let order = streaming_order();
    let mut source = storage.scan_source(&options, ScanSourceMode::Streaming { order }, cancel.token().clone())?;
    let failure = source.failure_signal();
    let _failure_watch = cancel.watch_storage_failure(failure.clone());
    let consumer_config = initialize_consumer_config(
        request.job_id,
        request.job_dir,
        JobType::Scan,
        request.command,
        &config,
        request.callback_url,
    )?;
    let mut manager = ConsumerManager::new(&consumer_config).await?;
    manager
        .task_statistics()
        .initialize_scan_statistics(scan_capabilities(&storage, options.include_tags), None)
        .await?;
    let statistics = manager.task_statistics();
    let recovery_progress = statistics.watch_recovery(source.recovery_status()).await;
    let mut progress = ScanProgress::new(order, Default::default(), None);
    manager.begin_lifecycle().await;
    let outcome = match consume_observed(&mut source, &statistics, &mut progress, &cancel).await {
        Ok(()) => source.finish().await.map_err(AppError::from),
        Err(error) => {
            let stopped = source.stop().await.map_err(AppError::from);
            Err(ScanProgress::stop_cause(error, progress.observed_failures(), stopped))
        }
    };
    if let Some(progress) = recovery_progress {
        progress.finish().await;
    }
    let requested = request.cancel.is_cancelled();
    let result = match scan_result(outcome, failure.failure().map(StorageError::from), requested) {
        Ok(outcome) => progress.finish_scan(outcome, &statistics).await,
        Err(error) => Err(error),
    };
    let cancelled = result
        .as_ref()
        .is_err_and(|error| error.is_user_cancellation(requested));
    match &result {
        Ok(()) => {}
        Err(AppError::ObservationScanIncomplete { entry_failures }) => {
            statistics.finish_incomplete_scan(*entry_failures).await
        }
        Err(error) if !cancelled => manager.record_task_failures(&[error.to_string()]).await,
        Err(_) => {}
    }
    manager.end_lifecycle(cancelled).await;
    result
}

/// 源端故障会停止读取。用户取消只解释遍历明确返回的取消，不覆盖已确认的完成或故障。
fn scan_result(
    outcome: Result<TraversalOutcome>, source_failure: Option<StorageError>, requested: bool,
) -> Result<TraversalOutcome> {
    if let Some(error) = source_failure {
        return Err(error.into());
    }
    match outcome? {
        TraversalOutcome::Completed(value) if value.totals.listing_failures == 0 => {
            Ok(TraversalOutcome::Completed(value))
        }
        TraversalOutcome::Cancelled if requested => Ok(TraversalOutcome::Cancelled),
        _ => Err(AppError::ScanError("Scan did not complete".into())),
    }
}

fn streaming_order() -> TraversalOrder {
    // 仅实验构建可选择 Blocks 不落库基准；产品的非续扫路径始终使用 Unordered。
    #[cfg(feature = "lab-fault-injection")]
    if std::env::var("DEEPSYNC_LAB_SCAN_STREAM_ORDER").as_deref() == Ok("blocks") {
        return TraversalOrder::Blocks;
    }
    TraversalOrder::Unordered
}

async fn consume_observed(
    source: &mut ResumableScan, statistics: &TaskStatistics, progress: &mut ScanProgress, cancel: &ScanCancellation,
) -> Result<()> {
    let mut entries = Vec::<Box<ObservedEntry>>::with_capacity(256);
    let mut tick = interval(Duration::from_millis(100));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        let item = tokio::select! {
            biased;
            ()=cancel.cancelled()=>return Err(AppError::ObservationScanCancelled),
            item=source.next()=>item,
            _=tick.tick(),if !entries.is_empty()=>{
                statistics.record_observations(&entries).await; entries.clear(); continue;
            }
        };
        match item {
            Some(Ok(ResumableScanItem::Resumed(event))) => {
                entries.clear();
                progress.resumed(&event, statistics).await?;
            }
            Some(Ok(ResumableScanItem::Entry(entry))) => {
                entries.push(entry);
                if entries.len() >= 256 {
                    statistics.record_observations(&entries).await;
                    entries.clear();
                }
            }
            Some(Ok(ResumableScanItem::Statistics(value))) => {
                progress.push(*value, statistics, cancel).await?;
            }
            Some(Ok(ResumableScanItem::UnnamedChildFailure(failure))) => {
                progress.record_unnamed(&failure, statistics, cancel).await?;
            }
            Some(Ok(ResumableScanItem::Checkpoint(_))) => {}
            Some(Err(error)) => return Err(error.into()),
            None => break,
        }
    }
    statistics.record_observations(&entries).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use data_mover::traversal::{ScanTotals, TraversalCompletion};
    use tokio_util::sync::CancellationToken;

    fn completed(totals: ScanTotals) -> TraversalOutcome {
        TraversalOutcome::Completed(TraversalCompletion::new(totals))
    }

    #[test]
    fn late_cancellation_keeps_a_confirmed_completion() {
        assert!(scan_result(Ok(completed(ScanTotals::default())), None, true).is_ok());
    }

    #[test]
    fn late_cancellation_cannot_hide_an_incomplete_listing() {
        let mut totals = ScanTotals::default();
        totals.listing_failures = 1;
        assert!(matches!(
            scan_result(Ok(completed(totals)), None, true),
            Err(AppError::ScanError(_))
        ));
    }

    #[test]
    fn a_storage_failure_takes_priority_over_a_cancelled_reader() {
        let result = scan_result(
            Err(AppError::ObservationScanCancelled),
            Some(StorageError::FileNotFound("fixture".into())),
            true,
        );
        assert!(matches!(
            result,
            Err(AppError::StorageError(StorageError::FileNotFound(_)))
        ));
    }

    #[test]
    fn traversal_cancellation_requires_a_user_request() {
        assert!(matches!(
            scan_result(Ok(TraversalOutcome::Cancelled), None, true),
            Ok(TraversalOutcome::Cancelled)
        ));
        assert!(matches!(
            scan_result(Ok(TraversalOutcome::Cancelled), None, false),
            Err(AppError::ScanError(_))
        ));
    }

    #[tokio::test]
    async fn cancellation_interrupts_pending_statistics() {
        let user = CancellationToken::new();
        let cancel = ScanCancellation::new(user.clone());
        let result = tokio::time::timeout(Duration::from_secs(1), async {
            tokio::join!(
                biased;
                cancel.interrupt(std::future::pending::<()>()),
                async { user.cancel() },
            )
            .0
        })
        .await;
        assert!(matches!(result, Ok(Err(AppError::ObservationScanCancelled))));
    }
}
