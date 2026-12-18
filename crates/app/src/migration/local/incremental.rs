//! 增量迁移，先确认观察和更新，再判定目标删除与重命名。

use std::{mem, sync::Arc, time::Instant};

use super::pipeline::{CopyConsumers, CopyQos, PipelineConfig, cleanup_check};
use crate::storage_factory::read_policy;
use db::{ClickHouseDatabase, INCREMENTAL_SCAN_TABLE_BASE_NAME};
use task_model::StorageEntryMessage;
use task_model::migration::{MigrationMode, TargetCleanupPolicy};
use tokio::{sync::Mutex, task::JoinHandle};
use tracing::{Instrument, error, info, info_span, trace};
use utils::app_config::AppConfig;

use super::dispatch::{CopyOutput, CopyQueues, PartitionedScan};
#[cfg(windows)]
use super::storage::report_local_privileges;
use super::target_reconciliation::{TargetAccess, apply_deletions_and_renames};
use super::{LocalMigration, incremental_worker};
use crate::broadcast::{BroadcastForwarder, DEFAULT_CHANNEL_CAPACITY};
use crate::consumer::ConsumerManager;
use crate::consumer::batch::{PathBatch, observation_path_bytes};
use crate::dir_walker::DirectoryWalker;
use crate::error::Result;
use crate::migration::catalogue::batch_processing_to_generate_message;
use crate::migration::entry::EntryCopy;
use crate::migration::execution::CopyDatabaseExecution;
use crate::migration::file_copy::CopyOptions;
use crate::migration::history::{HistoryCompletion, HistoryCopyPolicy};
use crate::migration::plan::MigrationPlan;
use crate::migration::root::CopyRootMetadata;
use crate::migration::source_cleanup::ReadyCleanupStage;
use crate::migration::target_absence::SourceAbsenceCheck;
use crate::storage_factory::{StorageContext, StorageRole, open_existing};
use crate::task_stream::finish_copy_phase;

// 分派按路径固定 worker。只合并已完成所有整批的尾部，不拆分历史分段，
// 也不把缺少稳定身份的观察混入另一种比对策略。
fn merge_tail<T>(pending: &mut PathBatch<T>, tail: &mut PathBatch<T>, stable: impl Fn(&T) -> bool) {
    let Some(first) = pending.rows().first().or_else(|| tail.rows().first()) else {
        return;
    };
    let class = stable(first);
    if tail.rows().iter().all(|item| stable(item) == class) {
        pending.append_if_fits(tail);
    }
}

impl LocalMigration {
    /// 先比较并复制，等待事实和就绪清理收束后再按代次策略复核旧目标。
    pub(super) async fn run_incremental_sync(
        &self, observation_plan: Option<MigrationPlan>, app_config: &AppConfig, consumer_manager: &mut ConsumerManager,
        database: ClickHouseDatabase, root_metadata: &CopyRootMetadata,
    ) -> Result<()> {
        let c = &self.config;

        let is_source_reserved = c.source_cleanup.retains_source();
        let PipelineConfig {
            scan: scan_config,
            consumer: consumer_config,
            block_size,
            copy_concurrency,
        } = self
            .prepare_pipeline(MigrationMode::Incremental, observation_plan, app_config)
            .await?;

        database.create_table(INCREMENTAL_SCAN_TABLE_BASE_NAME).await?;
        let generation = database.current_copy_generation().await?;
        let preserve_target = generation.plan.target_cleanup == TargetCleanupPolicy::Preserve;
        let target_history = generation.request.binding.target_history;

        let batch_size = consumer_config.db_config.batch_size as usize;

        // 枚举初始化失败时尚未启动 Phase A 的后台任务。
        let incremental_scan_concurrency = scan_config.concurrency;
        let walking = Instant::now();
        let walkdir_iter = DirectoryWalker::new(scan_config)
            .with_cancellation(
                consumer_manager
                    .copy_database_execution()
                    .map(|execution| execution.token().clone()),
            )
            .with_read_policy(read_policy(&app_config.scan))
            .walk()
            .await?;

        // ── 消费者管理器 + 共享生命周期（跨 Phase A/B 共用同一份统计累积） ──
        let mut consumers = CopyConsumers::begin(
            consumer_manager,
            &consumer_config,
            Some(database.clone()),
            Some(&walkdir_iter),
        )
        .await?;
        let bytes_tracker = consumer_manager.get_bytes_tracker().await;
        let cleanup_check =
            cleanup_check(app_config, consumer_manager).with_content_verification(c.enable_integrity_check);
        let early_cleanup = (!is_source_reserved && !c.packaged && c.file_list.is_none()).then(|| {
            ReadyCleanupStage::start(
                &mut consumers.events,
                copy_concurrency,
                MigrationMode::Incremental,
                None,
            )
        });

        // ── 检测广播器 + MPMC 通道 ──
        // scan workers → detect_broadcaster → dispatch_task → async_channel(MPMC) → N handler workers → broadcaster
        let mut detect_broadcaster = BroadcastForwarder::<StorageEntryMessage>::new(DEFAULT_CHANNEL_CAPACITY);
        let mut file_op_rx = detect_broadcaster.subscribe();
        let (work_queues, handler_inputs) =
            CopyQueues::new(copy_concurrency, DEFAULT_CHANNEL_CAPACITY / copy_concurrency.max(1));

        // ── 并发度 + block_size ──

        info!(
            "Using scan concurrency: {}, copy concurrency: {}, block_size: {:?}",
            incremental_scan_concurrency, copy_concurrency, block_size
        );

        // ── Windows 管理员权限检查 ──
        #[cfg(windows)]
        report_local_privileges(&c.src_path, &c.dest_path);

        // ── QoS + 版本化对象缓冲 ──
        let qos_manager = CopyQos::new(c);

        // ── 启动 dispatch task：detect_broadcaster → async_channel（MPMC） ──
        let dispatch_span = info_span!("inc_dispatch");
        let dispatch_handle: JoinHandle<Result<()>> = tokio::spawn(
            async move {
                while let Some(msg) = file_op_rx.recv().await {
                    work_queues.send(msg).await?;
                }
                info!("Dispatch task completed");
                Ok(())
            }
            .instrument(dispatch_span),
        );

        let handler_handles = incremental_worker::spawn_handlers(
            c,
            handler_inputs,
            consumers.events.clone(),
            CopyOptions {
                transfer_mode: c.transfer_mode,
                qos: qos_manager.worker(),
                bytes_counter: bytes_tracker.clone(),
                enable_integrity_check: c.enable_integrity_check,
                cancel: consumer_manager
                    .copy_database_execution()
                    .map(|execution| execution.token().clone()),
            },
            block_size,
            read_policy(&app_config.scan),
            HistoryCopyPolicy {
                active_entry_limit: incremental_scan_concurrency,
                target_history: Some(target_history),
                completion: HistoryCompletion::Incremental,
                recovering: database.copy_generation_recovering().await,
            },
            early_cleanup.as_ref().map(ReadyCleanupStage::connections),
        )
        .await;

        // ── 启动 N 个 scan worker（walkdir → batch → DB compare → detect_broadcaster） ──
        let pending_tail = Arc::new(Mutex::new(PathBatch::new(batch_size)));
        let mut scan_worker_handles = Vec::new();

        let (scan_inputs, partitions) = PartitionedScan::start(walkdir_iter, incremental_scan_concurrency);
        for (worker_id, worker_walkdir_iter) in scan_inputs.into_iter().enumerate() {
            let database_clone = database.clone();
            let pending_tail = pending_tail.clone();
            let detect_broadcaster = detect_broadcaster.clone();
            let broadcaster = consumers.events.clone();
            let execution = consumer_manager.copy_database_execution();

            let span = info_span!("scan_worker", worker_id = worker_id);
            let handle = tokio::spawn(
                CopyDatabaseExecution::run_optional_child(execution, "incremental_compare", async move {
                    info!("Scan worker {}: Started processing", worker_id);

                    let mut current_batch = PathBatch::new(batch_size);

                    while let Some(msg) = worker_walkdir_iter.next().await {
                        match msg {
                            StorageEntryMessage::Scanned(ref entry) => {
                                trace!(
                                    "Scan worker {}: Received StorageEntry from walkdir: {:?}",
                                    worker_id, entry
                                );

                                broadcaster
                                    .broadcast(StorageEntryMessage::Scanned(entry.clone()))
                                    .await?;

                                if current_batch.push(entry.clone(), observation_path_bytes(entry)) {
                                    batch_processing_to_generate_message(
                                        &database_clone,
                                        current_batch.rows(),
                                        detect_broadcaster.clone(),
                                        false,
                                        false,
                                    )
                                    .await?;
                                    current_batch.clear();
                                }
                            }
                            StorageEntryMessage::Diagnostic { .. } => {
                                broadcaster.broadcast(msg.clone()).await?;
                            }
                            StorageEntryMessage::Error {
                                ref path, ref reason, ..
                            } => {
                                error!(
                                    "Scan worker {}: Walkdir error for {}: {}",
                                    worker_id,
                                    path.display(),
                                    reason
                                );
                                broadcaster.broadcast(msg.clone()).await?;
                            }
                            _ => {}
                        }
                    }

                    info!(
                        walk_and_dispatch_ms = walking.elapsed().as_millis(),
                        tail_entries = current_batch.rows().len(),
                        "Scan worker input exhausted"
                    );
                    {
                        let mut pending = pending_tail.lock().await;
                        merge_tail(&mut pending, &mut current_batch, |entry| {
                            entry.source_identity().stable_bytes().is_some()
                        });
                    }
                    if !current_batch.rows().is_empty() {
                        batch_processing_to_generate_message(
                            &database_clone,
                            current_batch.rows(),
                            detect_broadcaster,
                            true,
                            false,
                        )
                        .await?;
                    }

                    info!("Scan worker {}: Completed processing", worker_id);
                    Ok(())
                })
                .instrument(span),
            );

            scan_worker_handles.push(handle);
        }

        // ── 14. 等待 scan workers 完成 ──
        let mut scan_result = finish_copy_phase(scan_worker_handles).await;
        let tail = mem::replace(&mut *pending_tail.lock().await, PathBatch::new(batch_size));
        if scan_result.is_ok() && !tail.rows().is_empty() {
            scan_result = CopyDatabaseExecution::run_optional_child(
                consumer_manager.copy_database_execution(),
                "incremental_compare",
                batch_processing_to_generate_message(&database, tail.rows(), detect_broadcaster.clone(), true, false),
            )
            .await;
        }
        drop(tail);
        let phase_a = partitions
            .finish(
                scan_result,
                CopyOutput::Incremental {
                    changes: detect_broadcaster,
                    dispatch: dispatch_handle,
                },
                handler_handles,
            )
            .await;
        let early = consumers
            .finish_transfers(phase_a, early_cleanup, cleanup_check.clone(), root_metadata)
            .await?;
        info!(
            phase_a_ms = walking.elapsed().as_millis(),
            "Phase A complete; base table ready for delete/rename detection"
        );
        let reconciling = Instant::now();

        // ── Phase B：在 Phase A 屏障之后，起一轮新的 broadcaster + 同一组 consumer 任务 ──
        // `apply_deletions_and_renames` 只负责「检测 + 执行物理操作 + 广播结果消息」，
        // DatabaseConsumer 走 Deleted/Renamed 分支自动完成 base/incremental 表的批量写入。
        let cancel = consumer_manager
            .copy_database_execution()
            .map_or_else(|| self.cancel.child_token(), |execution| execution.token().clone());
        let policy = read_policy(&app_config.scan);
        let reconciliation = CopyConsumers::start(consumer_manager).await?;

        // dest storage 提升到 async 块外，供后续 update_directory_metadata 复用，避免二次挂载
        let phase_b_dest_storage: Result<Arc<StorageContext>> = async {
            let dest_storage_phase_b = Arc::new(
                open_existing(
                    &c.dest_path,
                    block_size.map(|s| s as u64),
                    StorageRole::Destination,
                    policy.operation_timeout,
                    &cancel,
                )
                .await?,
            );
            let bound = root_metadata.verify_target_binding(&dest_storage_phase_b).await?;
            if !preserve_target {
                let src_storage_phase_b = Arc::new(
                    open_existing(
                        &c.src_path,
                        block_size.map(|s| s as u64),
                        StorageRole::Source,
                        policy.operation_timeout,
                        &cancel,
                    )
                    .await?,
                );

                let source_bound = root_metadata
                    .verify_source_binding(&src_storage_phase_b, &c.src_path)
                    .await?;
                let copy = EntryCopy {
                    job_id: &c.job_id,
                    job_dir: &c.job_dir,
                    enable_acl: false,
                    is_source_reserved: true,
                    events: &reconciliation.events,
                    options: CopyOptions {
                        enable_integrity_check: c.enable_integrity_check,
                        transfer_mode: c.transfer_mode,
                        cancel: Some(cancel.clone()),
                        qos: qos_manager.worker(),
                        bytes_counter: bytes_tracker.clone(),
                    },
                };
                apply_deletions_and_renames(
                    &database,
                    &src_storage_phase_b,
                    &dest_storage_phase_b,
                    if !is_source_reserved {
                        TargetAccess::RetainForMove
                    } else if generation.request.delete_target && bound && source_bound.is_some() {
                        TargetAccess::Exclusive
                    } else {
                        TargetAccess::Shared
                    },
                    copy,
                    SourceAbsenceCheck::for_execution(policy, cancel, &c.src_path, source_bound),
                )
                .await?;
            }

            Ok(dest_storage_phase_b)
        }
        .await;

        // ── 关闭 Phase B 广播器 → 等待 Phase B 消费者完成（incremental 表冲刷完毕） ──
        let flushing = Instant::now();
        let destination = reconciliation.finish_reconciliation(phase_b_dest_storage).await;

        // QoS 在两阶段都走完之后才关闭，保留 Phase B 物理操作期间的限速效果
        drop(qos_manager);

        let completing = Instant::now();
        let destination = destination?;
        // 增量跳过项由清理阶段补齐所选的数据校验。
        let cleanup = (!is_source_reserved).then(|| early.remaining(cleanup_check, block_size));
        self.complete_persisted(&database, destination, consumer_manager, root_metadata, cleanup)
            .await
            .map_err(|error| error.in_copy_phase("incremental_completion"))?;

        info!(
            reconciliation_ms = (flushing - reconciling).as_millis(),
            flush_ms = (completing - flushing).as_millis(),
            completion_ms = completing.elapsed().as_millis(),
            "Incremental sync job {} completed successfully via orchestrator",
            c.job_id
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn batch<T>(values: Vec<T>) -> PathBatch<T> {
        let mut batch = PathBatch::new(32);
        for value in values {
            assert!(!batch.push(value, 1));
        }
        batch
    }

    #[test]
    fn small_worker_tails_share_one_comparison_without_splitting_a_worker() {
        let mut pending = PathBatch::new(32);
        for worker in 0..16 {
            let mut tail = batch(vec![worker * 2, worker * 2 + 1]);
            merge_tail(&mut pending, &mut tail, |_| true);
            assert!(tail.rows().is_empty());
        }
        assert_eq!(pending.rows(), (0..32).collect::<Vec<_>>());
        let mut overflow = batch(vec![32, 33]);
        merge_tail(&mut pending, &mut overflow, |_| true);
        assert_eq!(overflow.rows(), [32, 33]);
        assert_eq!(pending.rows().len(), 32);
    }

    #[test]
    fn tails_with_different_identity_support_keep_separate_comparisons() {
        let mut pending = batch(vec![true]);
        for original in [vec![false], vec![true, false], vec![]] {
            let mut tail = batch(original.clone());
            merge_tail(&mut pending, &mut tail, |stable| *stable);
            assert_eq!(tail.rows(), original);
            assert_eq!(pending.rows(), [true]);
        }
    }
}
