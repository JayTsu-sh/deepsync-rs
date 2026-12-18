//! 检查点扫描：先确认结果与事件持久化，再将 opaque 游标写入 ClickHouse。
use super::statistics::scan_capabilities;
use crate::consumer::batch::{PathBatch, observation_path_bytes};
use crate::job_execution::JobLease;
use std::{
    mem::take,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use super::source::{ScanSourceMode, WalkOptions};
use super::{
    ScanRequest,
    cancellation::{self, ScanCancellation},
    read_policy, walk_options,
};
use crate::storage_factory::{StorageContext, canonicalize_path};
use data_mover::model::ObservedEntry;
use data_mover::traversal::{Resumable, TraversalOrder};
use db::scan::{
    COMPLETED, FINALIZING, RUNNING, ScanEventStatistics, ScanEventSummary, ScanFinalEvent, ScanRecovery,
    ScanResumeState, ScanResumeStatistics, ScanStore,
};
use task_model::GenerationCommitResult;
use tokio::{join, select, task::spawn_blocking};
use tracing::{Level, info, warn};
use utils::app_config::{AppConfig, DatabaseConfig};

use crate::{
    config::{JobType, initialize_consumer_config},
    consumer::{ConsumerManager, TaskStatistics},
    error::{AppError, Result},
    storage_factory::{StorageRole, open_existing},
};

mod input;
mod pipeline;
mod workers;

pub(super) async fn run_persisted(request: ScanRequest<'_>, config: AppConfig) -> Result<()> {
    let ScanRequest {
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
    tokio::fs::create_dir_all(job_dir).await?;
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
        let source = canonicalize_path(path)?;
        let storage = select! {
            biased;
            _=cancel.cancelled()=>return Err(AppError::ObservationScanCancelled),
            storage = open_existing(&source, None, StorageRole::Source, read_policy(&config.scan).operation_timeout, cancellation.token()) => storage?,
        };
        let options = walk_options(depth, include.as_deref(), exclude.as_deref(), &config.scan)?;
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
        consumer_config.job_type = if incremental {
            JobType::IncrementalScan
        } else {
            JobType::Scan
        };
        // 扫描管道确认事实，manager 负责统计与终态交付。
        let consumers = consumers.insert(ConsumerManager::statistics_only(&consumer_config)?);

        let mut state = if let Some(state) = old.as_mut().filter(|_| resuming) {
            initialize_report(consumers, state, &storage, options.include_tags).await?;
            if !cancellation.operation(database.results_exist()).await? {
                return Err(AppError::ScanError(
                    "Saved scan results are missing; refusing to resume".into(),
                ));
            }
            cancellation
                .operation(database.recover_scan_generation(state, ScanRecovery::Resume, &mut outcome))
                .await?;
            if state.incremental && outcome == GenerationCommitResult::NotCommitted {
                cancellation.operation(database.prepare_incremental()).await?;
            }
            info!(
                entries = state.observed_entries,
                checkpoint = !state.checkpoint.is_empty(),
                "Resuming scan from acknowledged ClickHouse progress"
            );
            state.clone()
        } else {
            let state = begin_generation(&database, request_key, incremental, &cancellation).await?;
            initialize_report(consumers, &state, &storage, options.include_tags).await?;
            state
        };
        info!(
            load_ms = (loaded - initializing).as_millis(),
            prepare_ms = loaded.elapsed().as_millis(),
            incremental,
            resuming,
            "Scan generation ready"
        );
        consumers.begin_lifecycle().await;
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
    if let Err(AppError::ObservationScanIncomplete { entry_failures }) = &result {
        consumers
            .task_statistics()
            .finish_incomplete_scan(*entry_failures)
            .await;
    } else if let Err(error) = &result
        && !matches!(error, AppError::ObservationScanCancelled)
    {
        consumers.record_task_error(error).await;
    }
    if report_generation {
        consumers.set_generation_commit_result(outcome).await;
    }
    let notifying = Instant::now();
    consumers
        .end_lifecycle(cancel.is_cancelled() && result.as_ref().is_err_and(AppError::is_confirmed_cancellation))
        .await;
    info!(
        notification_ms = notifying.elapsed().as_millis(),
        "Scan lifecycle finished"
    );
    result
}

async fn initialize_report(
    consumers: &ConsumerManager, state: &ScanResumeState, storage: &StorageContext, include_tags: bool,
) -> Result<()> {
    let consumers = consumers.task_statistics();
    let restored = consumers.restore_statistics(&state.statistics).await;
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
    let now = i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos())?;
    let start = cancel.operation(database.begin_scan_generation(now)).await?;
    let mut fresh = ScanResumeState {
        id: 1,
        schema_version: 1,
        version: start.previous_version,
        request_key,
        generation: start.generation,
        incremental,
        phase: RUNNING,
        event_time: start.event_time,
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
    consumers.reconcile_scan_statistics(statistics).await;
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
    if let Err(error) = cancel.operation(database.cleanup_resume_batch()).await {
        warn!(%error, "Completed scan; deferred batch-table cleanup");
    }
    Ok(())
}

async fn flush_batch(
    database: &mut ScanStore, state: &ScanResumeState, consumers: &TaskStatistics, batch: &mut Vec<Arc<ObservedEntry>>,
    cancel: &ScanCancellation,
) -> Result<()> {
    cancel.check()?;
    if batch.is_empty() {
        return Ok(());
    }
    // 与 base 的主键顺序一致；排序只调整本批落盘顺序，不改变检查点推进边界。
    if batch.len() >= 4096 {
        // 大批次排序独占 CPU，将其移出 Tokio 的遍历与网络调度线程。
        let mut sorting = take(batch);
        let mut sorted = spawn_blocking(move || {
            sort_batch(&mut sorting);
            sorting
        });
        *batch = select! {
            biased;
            ()=cancel.cancelled()=>{
                // 排队中的计算可撤销，已经运行的计算仍等待退出。
                sorted.abort();
                let _=sorted.await;
                return Err(AppError::ObservationScanCancelled);
            }
            result=&mut sorted=>result?,
        };
    } else {
        sort_batch(batch);
    }
    cancel.check()?;
    let mut events = Vec::new();
    // 与分发屏障使用相同的路径计量。仅在诊断时统计，不复制路径或快照。
    let path_bytes = tracing::enabled!(Level::DEBUG).then(|| {
        batch.iter().fold(0usize, |bytes, entry| {
            bytes.saturating_add(observation_path_bytes(entry))
        })
    });
    let writing = Instant::now();
    tracing::debug!(
        entries = batch.len(),
        incremental = state.incremental,
        path_bytes,
        "Scan batch started"
    );
    if state.incremental {
        database.begin_resume_batch(batch).await?;
        cancel.check()?;
        let comparing = Instant::now();
        events = database.detect_resume_batch_events(batch).await?;
        cancel.check()?;
        tracing::debug!(
            keys_ms = (comparing - writing).as_millis(),
            compare_ms = comparing.elapsed().as_millis(),
            events = events.len(),
            "Scan batch compared"
        );
        database.write_resume_events(&events, state.event_time).await?;
        cancel.check()?;
        #[cfg(feature = "lab-fault-injection")]
        if !events.is_empty() && std::env::var_os("DEEPSYNC_LAB_SCAN_FAIL_AFTER_EVENTS").is_some() {
            return Err(AppError::ScanError(
                "Lab failure after durable events, before base update".into(),
            ));
        }
        database.write_candidate_observations(batch, &events).await?;
    } else {
        cancel.check()?;
        database.write_observations(batch, false).await?;
    }
    tracing::debug!(
        batch_ms = writing.elapsed().as_millis(),
        entries = batch.len(),
        events = events.len(),
        "Scan batch acknowledged"
    );
    consumers.record_observed_events(&events).await;
    let entries = batch.len();
    drop(events);
    batch.clear();
    tracing::debug!(
        entries,
        elapsed_ms = writing.elapsed().as_millis(),
        path_bytes,
        "Scan batch references released"
    );
    Ok(())
}

fn sort_batch(batch: &mut [Arc<ObservedEntry>]) {
    // 相同路径保留源交付顺序，保证重放或路径复用时最后观察到的记录生效。
    batch.sort_by(|a, b| a.path().as_str().cmp(b.path().as_str()));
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
    use data_mover::model::{BackendIdentity, BackendKind, EntryKind, IdentityStrength, SourceIdentity, StoragePath};

    #[test]
    #[allow(clippy::unwrap_used)]
    fn batch_sort_preserves_delivery_order_when_a_path_is_replayed() {
        let backend = BackendIdentity::new(BackendKind::Nfs, "replayed-path").unwrap();
        let mut batch: Vec<_> = (0_u64..1000)
            .map(|index| {
                let path = if index % 2 == 0 { "a" } else { "b" };
                let identity = SourceIdentity::new(
                    backend.clone(),
                    IdentityStrength::StableWithinBackend,
                    index.to_le_bytes(),
                )
                .unwrap();
                Arc::new(
                    ObservedEntry::new(
                        StoragePath::new(path).unwrap(),
                        EntryKind::File,
                        Some(index),
                        None,
                        identity,
                    )
                    .unwrap(),
                )
            })
            .collect();
        sort_batch(&mut batch);
        for path in ["a", "b"] {
            let observed: Vec<_> = batch
                .iter()
                .filter(|entry| entry.path().as_str() == path)
                .map(|entry| entry.size().unwrap())
                .collect();
            assert!(
                observed.windows(2).all(|pair| pair[0] < pair[1]),
                "same-path observations changed order"
            );
        }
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

/// 清理一个扫描作业的数据；表布局及其他作业隔离由数据库层负责。
pub async fn clear_scan(job_id: &str, config: &DatabaseConfig) -> Result<()> {
    if !config.enabled {
        return Err(AppError::ConfigError("ClickHouse is not enabled".into()));
    }
    let store = ScanStore::new(&config.clickhouse, job_id)?;
    store.clear_job().await?;
    Ok(())
}

/// 根据持久化轮次识别执行类型，不能用作业目录是否存在来区分全量续扫和增量。
pub async fn scan_execution_is_incremental(job_id: &str, config: &DatabaseConfig) -> Result<bool> {
    let store = ScanStore::new(&config.clickhouse, job_id)?;
    Ok(store.resume_execution_is_incremental().await?)
}
