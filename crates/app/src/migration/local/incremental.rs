//! 增量迁移，先确认观察和更新，再判定目标删除与重命名。

use std::{mem, sync::Arc, time::Instant};

use super::pipeline::{PipelineConfig, cleanup_check};
use crate::scan::read_policy;
use db::{ClickHouseDatabase, INCREMENTAL_SCAN_TABLE_BASE_NAME};
use task_model::StorageEntryMessage;
use task_model::migration::{MigrationMode, TargetCleanupPolicy};
use tokio::{sync::Mutex, task::JoinHandle};
use tracing::{Instrument, error, info, info_span, trace};
use utils::app_config::AppConfig;

#[cfg(windows)]
use super::storage::report_local_privileges;
use super::target_reconciliation::apply_deletions_and_renames;
use super::{LocalMigration, incremental_worker};
use crate::broadcast::{BroadcastForwarder, DEFAULT_CHANNEL_CAPACITY};
use crate::consumer::ConsumerManager;
use crate::consumer::batch::{PathBatch, observation_path_bytes};
use crate::dir_walker::DirectoryWalker;
use crate::error::{AppError, Result, StorageError};
use crate::migration::catalogue::batch_processing_to_generate_message;
use crate::migration::entry::EntryCopy;
use crate::migration::execution::CopyDatabaseExecution;
use crate::migration::file_copy::CopyOptions;
use crate::migration::history::{HistoryCompletion, HistoryCopyPolicy};
use crate::migration::local::dispatch::{CopyQueues, partition_scan};
use crate::migration::plan::MigrationPlan;
use crate::migration::root::CopyRootMetadata;
use crate::migration::settings::create_qos_manager;
use crate::migration::source_cleanup::{ReadyCleanupStage, finish_with_ready_cleanup};
use crate::migration::target_absence::SourceAbsenceCheck;
use crate::storage_factory::{StorageContext, StorageRole, create_storage_for_role};
use crate::task_stream::{combine_copy_results, finish_copy_phase};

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
    /// 增量同步 — 双阶段流水线：
    /// - Phase A：scan workers → DB 比对 → handler workers 拷贝 → 通过 `broadcaster_a` 喂给 consumers
    /// - Barrier：`drop(broadcaster_a)` + `await phase_a_handles`（base 表冲刷完毕）
    /// - Phase B：`detect_deleted_items` → 执行 dest 物理删除/重命名 → 通过 `broadcaster_b`
    ///   喂给同一组 consumers（`DatabaseConsumer` 自动完成 incremental 表写入 + base 表修正）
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
        consumer_manager
            .prepare_copy_consumers(&consumer_config, Some(database.clone()))
            .await?;
        consumer_manager.begin_lifecycle().await;
        let bytes_tracker = consumer_manager.get_bytes_tracker().await;

        // ── Phase A 广播器 + 消费者任务 ──
        let mut broadcaster = BroadcastForwarder::new(DEFAULT_CHANNEL_CAPACITY);
        let consumer_handles = consumer_manager.start_consumers(&mut broadcaster).await?;
        let cleanup_check =
            cleanup_check(app_config, consumer_manager).with_content_verification(c.enable_integrity_check);
        let early_cleanup = (!is_source_reserved && !c.packaged && c.file_list.is_none())
            .then(|| ReadyCleanupStage::start(&mut broadcaster, copy_concurrency, MigrationMode::Incremental, None));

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
        let qos_manager = create_qos_manager(c.qos.as_ref(), c.peak_qos_rate, c.iops);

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
            broadcaster.clone(),
            CopyOptions {
                transfer_mode: c.transfer_mode,
                qos: qos_manager.clone(),
                bytes_counter: bytes_tracker.clone(),
                enable_integrity_check: c.enable_integrity_check,
                cancel: consumer_manager
                    .copy_database_execution()
                    .map(|execution| execution.token().clone()),
            },
            block_size,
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

        let (scan_inputs, scan_dispatch) = partition_scan(
            walkdir_iter.clone(),
            incremental_scan_concurrency,
            DEFAULT_CHANNEL_CAPACITY / incremental_scan_concurrency.max(1),
        );
        for (worker_id, worker_walkdir_iter) in scan_inputs.into_iter().enumerate() {
            let database_clone = database.clone();
            let pending_tail = pending_tail.clone();
            let detect_broadcaster = detect_broadcaster.clone();
            let broadcaster = broadcaster.clone();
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
        walkdir_iter.close();
        let scan_dispatch_result = finish_copy_phase(vec![scan_dispatch]).await;
        walkdir_iter.wait_for_producer().await;

        // ── 关闭 detect_broadcaster → dispatch task 的 file_op_rx 耗尽 ──
        // scan workers 已全部退出，其 detect_broadcaster clone 均已 drop；
        // 主 detect_broadcaster clone drop 触发 dispatch task EOF。
        drop(detect_broadcaster);

        // ── 等待 dispatch 与 handler 全部结束，再检查阶段结果 ──
        let dispatch_result = match dispatch_handle.await {
            Ok(result) => result,
            Err(error) => Err(error.into()),
        };
        let handler_result = finish_copy_phase(handler_handles).await;
        info!("All handler workers completed");

        // ── 关闭 Phase A 广播器 → 等待 Phase A 消费者完成（同步屏障） ──
        // handler workers 已全部退出（其 bc clone 均已 drop）；
        // 主 broadcaster clone drop → 消费者通道 EOF → DatabaseConsumer 刷入所有
        // Phase A 的 New/Changed 条目 → base 表完整，detect_deleted_items 才有完整依据。
        drop(broadcaster);
        let enumeration_result = walkdir_iter.take_error().map_or(Ok(()), |error| Err(error.into()));
        // 目标删除和重命名仍依赖完整比较及持久化。就绪窗口只处理本轮已复制的源端文件。
        // 元数据读取诊断已随观察交付；优先返回 worker 已计数的同项失败，避免再记任务错误。
        let (enumeration_result, handler_result) =
            if matches!(
                &enumeration_result,
                Err(AppError::StorageError(StorageError::TraversalObservation(_)))
            ) && handler_result.as_ref().is_err_and(AppError::is_reported_copy_failure)
            {
                (Ok(()), handler_result)
            } else {
                (enumeration_result, handler_result)
            };
        let phase_a = combine_copy_results(
            [
                ("incremental_compare", scan_result),
                ("incremental_enumerate", enumeration_result),
                ("incremental_copy", handler_result),
                ("incremental_dispatch", dispatch_result),
                ("incremental_scan_dispatch", scan_dispatch_result),
            ]
            .map(|(phase, result)| result.map_err(|error| error.in_copy_phase(phase))),
        );
        let early = match finish_with_ready_cleanup(
            consumer_handles,
            phase_a,
            early_cleanup,
            cleanup_check.clone(),
            root_metadata,
        )
        .await
        {
            Ok(completed) => completed,
            Err(error) => {
                if let Some(ref qos_mgr) = qos_manager {
                    qos_mgr.shutdown();
                }
                return Err(error);
            }
        };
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
        let mut broadcaster_b = BroadcastForwarder::new(DEFAULT_CHANNEL_CAPACITY);
        let phase_b_handles = consumer_manager.start_consumers(&mut broadcaster_b).await?;

        // dest storage 提升到 async 块外，供后续 update_directory_metadata 复用，避免二次挂载
        let phase_b_dest_storage: Result<Arc<StorageContext>> = async {
            let dest_storage_phase_b = Arc::new(
                create_storage_for_role(
                    &c.dest_path,
                    block_size.map(|s| s as u64),
                    false,
                    StorageRole::Destination,
                )
                .await?,
            );
            if !preserve_target {
                let src_storage_phase_b = Arc::new(
                    create_storage_for_role(&c.src_path, block_size.map(|s| s as u64), false, StorageRole::Source)
                        .await?,
                );

                let copy = EntryCopy {
                    job_id: &c.job_id,
                    job_dir: &c.job_dir,
                    enable_acl: false,
                    is_source_reserved: true,
                    events: &broadcaster_b,
                    options: CopyOptions {
                        enable_integrity_check: c.enable_integrity_check,
                        transfer_mode: c.transfer_mode,
                        cancel: Some(cancel.clone()),
                        qos: qos_manager.clone(),
                        bytes_counter: bytes_tracker.clone(),
                    },
                };
                apply_deletions_and_renames(
                    &database,
                    &src_storage_phase_b,
                    &dest_storage_phase_b,
                    is_source_reserved,
                    copy,
                    SourceAbsenceCheck::for_execution(read_policy(&app_config.scan), cancel),
                )
                .await?;
            }

            Ok(dest_storage_phase_b)
        }
        .await;

        // ── 关闭 Phase B 广播器 → 等待 Phase B 消费者完成（incremental 表冲刷完毕） ──
        let flushing = Instant::now();
        drop(broadcaster_b);
        let phase_b_consumers = finish_copy_phase(phase_b_handles)
            .await
            .map_err(|error| error.in_copy_phase("incremental_reconciliation_flush"));
        let phase_b_dest_storage =
            phase_b_dest_storage.map_err(|error| error.in_copy_phase("incremental_reconcile_target"));

        // QoS 在两阶段都走完之后才关闭，保留 Phase B 物理操作期间的限速效果
        if let Some(ref qos_mgr) = qos_manager {
            qos_mgr.shutdown();
        }

        let completing = Instant::now();
        let result: Result<()> = async {
            let destination = match (phase_b_dest_storage, phase_b_consumers) {
                (Ok(destination), Ok(())) => destination,
                (Err(source), Err(reporting)) => {
                    return Err(AppError::MigrationReportingFailed {
                        source: Box::new(source),
                        reporting: Box::new(reporting),
                    });
                }
                (Err(error), Ok(())) | (Ok(_), Err(error)) => return Err(error),
            };
            // 增量跳过项由清理阶段补齐所选的数据校验。
            let cleanup = (!is_source_reserved).then(|| early.remaining(cleanup_check, block_size));
            self.complete_persisted(&database, destination, consumer_manager, root_metadata, cleanup)
                .await
                .map_err(|error| error.in_copy_phase("incremental_completion"))?;
            Ok(())
        }
        .await;
        result?;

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
