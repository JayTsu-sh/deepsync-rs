//! 检查点扫描：先确认结果与事件持久化，再将 opaque 游标写入 ClickHouse。
use super::statistics::scan_capabilities;
use crate::consumer::batch::{PathBatch, observation_path_bytes};
use crate::consumer::stats::callback_state::SavedStatistics;
use crate::job_execution::JobLease;
use std::time::{Duration, Instant};

use super::source::{ScanSourceMode, WalkOptions};
use super::{
    ScanRequest, ScanStep, ScanType,
    cancellation::{self, ScanCancellation},
    scan_time, walk_options,
};
use crate::storage_factory::read_policy;
use crate::storage_factory::{StorageContext, canonicalize_path};
use data_mover::traversal::{Resumable, TraversalOrder};
use db::scan::{
    COMPLETED, FINALIZING, RUNNING, ScanEventStatistics, ScanEventSummary, ScanFinalEvent, ScanRecovery,
    ScanResumeState, ScanResumeStatistics, ScanStore,
};
use task_model::GenerationCommitResult;
use tokio::{join, select};
#[cfg(test)]
use tokio_util::sync::CancellationToken;
use tracing::info;
use utils::app_config::AppConfig;

use crate::{
    config::{JobType, initialize_consumer_config},
    consumer::{ConsumerManager, TaskStatistics},
    error::{AppError, Result},
    storage_factory::{StorageRole, open_existing},
};

mod batch;
mod checkpoint;
mod input;
mod pipeline;
mod workers;

pub(super) async fn run_persisted(request: ScanRequest<'_>, config: AppConfig) -> Result<()> {
    let ScanRequest {
        startup,
        job_id,
        job_dir,
        path,
        depth,
        include,
        exclude,
        command,
        cancel,
        callback_url,
        resume,
        ..
    } = request;
    info!(concurrency = config.scan.concurrency, "Using scan task concurrency");
    if !config.database.enabled {
        return Err(AppError::ConfigError(
            "Persisted scanning requires enabled ClickHouse storage".into(),
        ));
    }
    let _lease = JobLease::acquire(Some(&config.database.clickhouse), job_id, job_dir)?;
    let mut database = ScanStore::new(&config.database.clickhouse, job_id)?;
    let queries = database.query_cancellation();
    let cancellation = ScanCancellation::new(cancel.clone());
    let mut consumer_config =
        initialize_consumer_config(job_id, job_dir, JobType::Scan, command, &config, callback_url)?;
    let mut consumers = None;
    let mut outcome = GenerationCommitResult::NotCommitted;
    // 续扫必须先读到并验证轮次，才能给本次尝试附上代次结论。
    let mut report_generation = !resume;
    // 此 future 包含编排与批处理，堆上 pin 避免 CLI 与 Web 调用方嵌套大栈帧。
    let work = Box::pin(async {
        // 单独轮询初始化，避免调试构建中初始化与扫描管道的临时变量叠加占用线程栈。
        let (storage, options, mut state, consumers) = Box::pin(async {
            let source = canonicalize_path(path)?;
            let storage = select! {
                biased;
                _=cancel.cancelled()=>return Err(AppError::ObservationScanCancelled),
                storage = open_existing(&source, None, StorageRole::Source, read_policy(&config.scan).operation_timeout, cancellation.token()) => storage?,
            };
            let mut options = walk_options(depth, include.as_deref(), exclude.as_deref(), &config.scan)?;
            // 只持久化源身份和有效扫描选项的摘要，不保存凭据。
            let identity = storage.storage().identity();
            let request_key = request_key(
                identity.kind().as_str(),
                identity.stable_id(),
                depth,
                include,
                exclude,
                options.include_tags,
                resume,
            )?;
            let initializing = Instant::now();
            cancellation.operation(database.ping()).await?;
            if let Some(startup) = startup.as_ref().filter(|s| s.reset) {
                cancellation.operation(database.reset_scan()).await?;
                startup.publish(ScanStep::ResetCleared, &cancellation).await?;
            }
            let mut old = cancellation.operation(database.load_resume_state()).await?;
            let loaded = Instant::now();
            let resuming = resume && old.as_ref().is_some_and(ScanResumeState::active);
            let incremental = if let Some(state) = old.as_ref().filter(|_| resuming) {
                state.validate(&request_key)?;
                report_generation = true;
                if state.needs_commit_reconciliation() {
                    outcome = GenerationCommitResult::PendingConfirmation;
                }
                state.incremental
            } else {
                report_generation = true;
                settle_previous_generation(&database, old.as_mut(), &cancellation).await?;
                cancellation.operation(database.has_baseline()).await?
            };
            if let Some(startup) = startup {
                let plan = if incremental {
                    ScanType::Incremental
                } else {
                    ScanType::Full
                };
                startup.publish(ScanStep::Plan(plan), &cancellation).await?;
            }
            consumer_config.job_type = if incremental {
                JobType::IncrementalScan
            } else {
                JobType::Scan
            };
            // 扫描管道确认事实，manager 负责统计与终态交付。
            let consumers = consumers.insert(ConsumerManager::statistics_only(&consumer_config)?);

            let state = if let Some(mut state) = old.filter(|_| resuming) {
                initialize_report(consumers, &mut state, &storage, options.include_tags, &cancellation).await?;
                if !cancellation.operation(database.results_exist()).await? {
                    return Err(AppError::ScanError(
                        "Saved scan results are missing; refusing to resume".into(),
                    ));
                }
                let recovery = cancellation
                    .operation(database.recover_scan_generation(&mut state, ScanRecovery::Resume, &mut outcome))
                    .await;
                // 已确认未提交后，恢复快照、清理或取消仍可能返回错误。先撤销本次报告中的旧分布。
                if outcome == GenerationCommitResult::NotCommitted {
                    consumers.task_statistics().invalidate_scan_distributions().await;
                }
                recovery?;
                if state.incremental && outcome == GenerationCommitResult::NotCommitted {
                    cancellation.operation(database.prepare_incremental()).await?;
                }
                info!(
                    entries = state.observed_entries,
                    checkpoint = !state.checkpoint.is_empty(),
                    "Resuming scan from acknowledged ClickHouse progress"
                );
                state
            } else {
                let mut state = begin_generation(&database, request_key, incremental, &cancellation).await?;
                initialize_report(consumers, &mut state, &storage, options.include_tags, &cancellation).await?;
                state
            };
            // 选择条件已校验。用同一基准构建遍历过滤器和断点指纹，根重启复用该请求。
            options.filter_time_anchor = Some(state.filter_time_anchor);
            info!(
                load_ms = (loaded - initializing).as_millis(),
                prepare_ms = loaded.elapsed().as_millis(),
                incremental,
                resuming,
                "Scan generation ready"
            );
            consumers.begin_lifecycle().await;
            Ok::<_, AppError>((storage, options, state, consumers))
        })
        .await?;
        if outcome == GenerationCommitResult::Committed {
            info!("Recovered the previous scan's completed generation commit");
            finish_generation(&database, &mut state, &cancellation).await
        } else {
            run(
                &storage,
                &options,
                &mut database,
                &mut state,
                &consumers.task_statistics(),
                config.database.batch_size.max(1) as usize,
                cancellation.clone(),
                resume,
                &mut outcome,
            )
            .await
        }
    });
    let result = cancellation::scope(queries, cancellation.clone(), work).await;
    let mut consumers = match consumers {
        Some(consumers) => consumers,
        None => ConsumerManager::statistics_only(&consumer_config)?,
    };
    let cancelled = result
        .as_ref()
        .is_err_and(|error| error.is_user_cancellation(cancel.is_cancelled()));
    if let Err(AppError::ObservationScanIncomplete { entry_failures }) = &result {
        consumers
            .task_statistics()
            .finish_incomplete_scan(*entry_failures)
            .await;
    } else if let Err(error) = &result
        && !cancelled
    {
        consumers.record_task_error(error).await;
    }
    if report_generation {
        consumers.set_generation_commit_result(outcome).await;
    }
    let notifying = Instant::now();
    consumers.end_lifecycle(cancelled).await;
    info!(
        notification_ms = notifying.elapsed().as_millis(),
        "Scan lifecycle finished"
    );
    result
}

async fn initialize_report(
    consumers: &ConsumerManager, state: &mut ScanResumeState, storage: &StorageContext, include_tags: bool,
    cancel: &ScanCancellation,
) -> Result<()> {
    let consumers = consumers.task_statistics();
    let restored = consumers
        .restore_statistics(&mut state.statistics, cancel.token())
        .await;
    consumers
        .initialize_scan_statistics(scan_capabilities(storage, include_tags), Some(state.event_time))
        .await?;
    restored?;
    // 累计数与目录贡献必须来自同一已确认检查点。
    if (!state.checkpoint.is_empty() || state.observed_entries > 0)
        && !consumers
            .snapshot()
            .await
            .is_some_and(|scan| scan.valid_checkpoint(state.observed_entries))
    {
        return Err(AppError::ScanError(
            "Saved scan checkpoint lacks consistent directory statistics; reset this job's scan records before starting a new round".into(),
        ));
    }
    Ok(())
}

async fn settle_previous_generation(
    database: &ScanStore, old: Option<&mut ScanResumeState>, cancel: &ScanCancellation,
) -> Result<()> {
    if let Some(state) = old.filter(|state| state.active()) {
        // 重启同一作业也可能回写尚未确认提交的旧轮次。
        if state.needs_commit_reconciliation() && !state.statistics.is_empty() {
            SavedStatistics::read_bounded(&mut state.statistics, cancel.token()).await?;
        }
        let mut outcome = GenerationCommitResult::NotCommitted;
        cancel
            .operation(database.recover_scan_generation(state, ScanRecovery::Restart, &mut outcome))
            .await?;
        if outcome == GenerationCommitResult::Committed {
            complete_manifest(database, state, cancel).await?;
        }
    }
    Ok(())
}

async fn begin_generation(
    database: &ScanStore, request_key: String, incremental: bool, cancel: &ScanCancellation,
) -> Result<ScanResumeState> {
    cancel.operation(database.initialize()).await?;
    cancel.operation(database.prepare_incremental()).await?;
    let baseline_snapshot = cancel.operation(database.capture_scan_baseline()).await?;
    let clock = scan_time()?;
    let now = i64::try_from(clock.as_nanos())?;
    let start = cancel.operation(database.begin_scan_generation(now)).await?;
    let mut fresh = ScanResumeState {
        id: 1,
        schema_version: ScanResumeState::SCHEMA_VERSION,
        version: start.previous_version,
        request_key,
        generation: start.generation,
        incremental,
        phase: RUNNING,
        event_time: start.event_time,
        filter_time_anchor: i64::try_from(clock.as_secs())?,
        observed_entries: 0,
        checkpoint: Vec::new(),
        statistics: String::new(),
        checkpoint_snapshot: baseline_snapshot.clone(),
        baseline_snapshot,
    };
    fresh.advance()?;
    cancel.operation(database.save_resume_state(&fresh)).await?;
    cancel.operation(database.cleanup_scan_snapshots(&fresh)).await?;
    info!("Starting a scan with durable ClickHouse checkpoints");
    Ok(fresh)
}

fn request_key(
    kind: &str, identity: &str, depth: u32, include: &Option<String>, exclude: &Option<String>, tags: bool,
    resume: bool,
) -> Result<String> {
    let bytes = serde_json::to_vec(&(2, kind, identity, depth, include, exclude, tags, resume))?;
    Ok(blake3::hash(&bytes).to_hex().to_string())
}

fn checkpoint_interval() -> Duration {
    #[cfg(feature = "lab-fault-injection")]
    if let Ok(value) = std::env::var("DEEPSYNC_LAB_SCAN_CHECKPOINT_EVERY_MS")
        && let Ok(value) = value.parse::<u64>()
    {
        return Duration::from_millis(value);
    }
    Resumable::DEFAULT_EVERY
}

#[allow(clippy::too_many_arguments)]
async fn run(
    storage: &StorageContext, options: &WalkOptions, database: &mut ScanStore, state: &mut ScanResumeState,
    consumers: &TaskStatistics, batch_size: usize, cancel: ScanCancellation, resume: bool,
    outcome: &mut GenerationCommitResult,
) -> Result<()> {
    if state.phase == RUNNING {
        let mode = if resume {
            ScanSourceMode::Resumable {
                checkpoint: (!state.checkpoint.is_empty()).then(|| state.checkpoint.clone()),
                every: checkpoint_interval(),
            }
        } else {
            ScanSourceMode::Streaming {
                order: TraversalOrder::Unordered,
            }
        };
        let source = storage.scan_source(options, mode, cancel.token().clone())?;
        pipeline::consume(source, database, state, consumers, batch_size, cancel.clone(), resume).await?;
    }
    cancel.check()?;
    let finalizing = Instant::now();
    let (statistics, snapshot) = final_statistics(database, state, consumers, batch_size, &cancel).await?;
    cancel.check()?;
    consumers.reconcile_scan_statistics(statistics).await?;
    cancel.check()?;
    state.statistics = consumers.statistics_checkpoint().await?;
    state.phase = FINALIZING;
    state.advance()?;
    let sealing = Instant::now();
    match snapshot {
        FinalSnapshot::Capture => cancel.operation(database.seal_resume_state(state)).await?,
        FinalSnapshot::Reuse => cancel.operation(database.save_resume_state(state)).await?,
    }
    cancel.check()?;
    let committing = Instant::now();
    cancel
        .operation(database.commit_scan_generation(state, outcome))
        .await?;
    let finishing = Instant::now();
    let result = finish_generation(database, state, &cancel).await;
    info!(
        ?snapshot,
        finalize_ms = (sealing - finalizing).as_millis(),
        seal_ms = (committing - sealing).as_millis(),
        commit_ms = (finishing - committing).as_millis(),
        cleanup_ms = finishing.elapsed().as_millis(),
        "Scan generation committed"
    );
    result
}

async fn complete_manifest(database: &ScanStore, state: &mut ScanResumeState, cancel: &ScanCancellation) -> Result<()> {
    state.phase = COMPLETED;
    state.checkpoint.clear();
    state.advance()?;
    cancel.operation(database.save_resume_state(state)).await
}

async fn finish_generation(database: &ScanStore, state: &mut ScanResumeState, cancel: &ScanCancellation) -> Result<()> {
    complete_manifest(database, state, cancel).await?;
    cancel.operation(database.cleanup_scan_snapshots(state)).await?;
    cancel.await_completion(database.cleanup_resume_batch()).await
}

#[derive(Debug, PartialEq, Eq)]
enum FinalSnapshot {
    Reuse,
    Capture,
}

async fn final_statistics(
    database: &ScanStore, state: &ScanResumeState, consumers: &TaskStatistics, batch_size: usize,
    cancel: &ScanCancellation,
) -> Result<(ScanResumeStatistics, FinalSnapshot)> {
    if !state.incremental {
        let statistics = cancel
            .operation(database.resume_statistics(state.generation, None))
            .await?;
        return Ok((statistics, FinalSnapshot::Reuse));
    }
    // 所有观察已确认；最终化只删除旧代次，当前快照可并发只读汇总。两个分支均等待退出。
    let (events, statistics) = join!(
        cancel.operation(finalize_events(database, state, consumers, batch_size, cancel)),
        cancel.operation(database.resume_statistics(state.generation, None)),
    );
    let confirmed = events?;
    let mut statistics = statistics?;
    cancel.check()?;
    statistics.events = match confirmed {
        Some(events) if events.is_empty() => return Ok((statistics, FinalSnapshot::Reuse)),
        Some(events) => events,
        // 清理后重新汇总，包含中断前已落盘的最终化决定。
        None => {
            cancel
                .operation(database.resume_event_statistics(state.event_time))
                .await?
        }
    };
    Ok((statistics, FinalSnapshot::Capture))
}

/// 返回只读最终化已确认的事件汇总。发生清理时由调用方在两路都完成后读取。
async fn finalize_events(
    database: &ScanStore, state: &ScanResumeState, consumers: &TaskStatistics, batch_size: usize,
    cancel: &ScanCancellation,
) -> Result<Option<ScanEventStatistics>> {
    let mut pages = database.resolve_final_events(state.event_time).await?;
    let mut events = PathBatch::new(batch_size);
    let mut had_events = false;
    loop {
        cancel.check()?;
        let page = pages.next_page().await?;
        if page.is_empty() {
            break;
        }
        had_events = true;
        for entry in page {
            cancel.check()?;
            let bytes = entry.item().relative_path.len().saturating_add(match &entry {
                ScanFinalEvent::Renamed { from_path, .. } => from_path.len(),
                _ => 0,
            });
            if events.push(entry, bytes) {
                flush_final_events(database, state, consumers, &mut events, cancel).await?;
            }
        }
    }
    if !events.rows().is_empty() {
        flush_final_events(database, state, consumers, &mut events, cancel).await?;
    }
    cancel.check()?;
    // 空页不证明没有候选。仅在源末屏障后未写入、汇总为空或全是直接修改时跳过清理。
    if !had_events && state.phase == FINALIZING {
        let summary = database.resume_event_statistics(state.event_time).await?;
        if summary.iter().all(ScanEventSummary::is_direct_change) {
            return Ok(Some(summary));
        }
    }
    database.cleanup_candidates(state.event_time).await?;
    Ok(None)
}

async fn flush_final_events(
    database: &ScanStore, state: &ScanResumeState, consumers: &TaskStatistics, events: &mut PathBatch<ScanFinalEvent>,
    cancel: &ScanCancellation,
) -> Result<()> {
    cancel.check()?;
    database.write_final_events(events.rows(), state.event_time).await?;
    cancel.check()?;
    let keys: Vec<_> = events.rows().iter().filter_map(ScanFinalEvent::deletion_key).collect();
    database.delete_resume_entries(&keys).await?;
    consumers.record_final_events(events.rows()).await;
    events.clear();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clickhouse::test::{Mock, handlers};
    use reqwest::StatusCode;

    fn cleanup_fixture() -> Result<(Mock, ScanStore, ScanResumeState)> {
        let mock = Mock::new();
        let mut config = AppConfig::load(
            Some(include_str!("../../../cli/src/resources/default_config.toml")),
            None,
        )?
        .database
        .clickhouse;
        config.dsn = mock.url().into();
        let database = ScanStore::new(&config, "cleanup")?;
        let state = ScanResumeState {
            id: 1,
            schema_version: ScanResumeState::SCHEMA_VERSION,
            version: 1,
            request_key: "scan".into(),
            generation: 1,
            incremental: false,
            phase: FINALIZING,
            event_time: 1,
            filter_time_anchor: 0,
            observed_entries: 0,
            checkpoint: vec![],
            statistics: String::new(),
            baseline_snapshot: String::new(),
            checkpoint_snapshot: String::new(),
        };
        mock.add(handlers::record_ddl());
        mock.add(handlers::provide(Vec::<String>::new()));
        Ok((mock, database, state))
    }

    #[tokio::test]
    async fn cancellation_during_last_cleanup_acknowledgement_preserves_success() -> Result<()> {
        let (mock, database, mut state) = cleanup_fixture()?;
        mock.add(handlers::record_ddl());
        mock.add(handlers::record_ddl());
        let last = mock.add(handlers::record_ddl());
        let user = CancellationToken::new();
        let cancel = ScanCancellation::new(user.clone());
        let finish = finish_generation(&database, &mut state, &cancel);
        tokio::pin!(finish);
        tokio::select! {
            biased;
            _ = last.query() => user.cancel(),
            result = &mut finish => panic!("cleanup ended before the last acknowledgement: {result:?}"),
        }
        finish.await
    }

    #[tokio::test]
    async fn completed_manifest_does_not_hide_batch_cleanup_failure() -> Result<()> {
        let (mock, database, mut state) = cleanup_fixture()?;
        mock.add(handlers::failure(StatusCode::FORBIDDEN));
        let cancel = ScanCancellation::new(CancellationToken::new());
        let result = finish_generation(&database, &mut state, &cancel).await;
        assert_eq!(state.phase, COMPLETED);
        assert!(matches!(result, Err(AppError::DatabaseError(_))), "{result:?}");
        Ok(())
    }

    #[test]
    fn binds_source_depth_filters_and_tag_policy_but_not_secrets_in_plaintext() -> Result<()> {
        let key = request_key("local", "root", 0, &None, &None, false, true)?;
        assert_eq!(key.len(), 64);
        assert_ne!(key, request_key("local", "other", 0, &None, &None, false, true)?);
        assert_ne!(key, request_key("local", "root", 1, &None, &None, false, true)?);
        assert_ne!(
            key,
            request_key("local", "root", 0, &Some("type==file".into()), &None, false, true)?
        );
        assert_ne!(key, request_key("local", "root", 0, &None, &None, true, true)?);
        Ok(())
    }
}
