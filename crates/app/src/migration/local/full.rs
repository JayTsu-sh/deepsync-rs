//! 全量迁移的复制管线和早期源端清理。

use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

use super::pipeline::{PipelineConfig, cleanup_check, read_policy};
use db::ClickHouseDatabase;
use task_model::migration::MigrationMode;
use tokio::sync::Semaphore;
use tracing::{Instrument, info, info_span};
use utils::app_config::AppConfig;

use super::sender::controlled::{self, ControlledCopyCounters, DirectoryBudget};
#[cfg(windows)]
use super::storage::report_local_privileges;
use super::storage::{collect_controlled_receivers, create_storage_pair_with_retry};
use super::{
    LocalMigration,
    storage::{MountProgress, mount_concurrency_for_pair, wait_for_mount_init},
};
use crate::broadcast::{BroadcastForwarder, DEFAULT_CHANNEL_CAPACITY};
use crate::consumer::ConsumerManager;
use crate::dir_walker::DirectoryWalker;
use crate::error::StorageError;
use crate::error::{AppError, Result};
use crate::migration::execution::CopyDatabaseExecution;
use crate::migration::local::dispatch::partition_scan;
use crate::migration::local::receiver::{LocalCopyExecutor, LocalCopyReceiver, ReceiverConfig};
use crate::migration::local::sender::copy_queue::{CopyCommandSink, copy_queue};
use crate::migration::local::sender::{SenderWorkerConfig, sender_worker};
use crate::migration::plan::MigrationPlan;
use crate::migration::root::CopyRootMetadata;
use crate::migration::settings::create_qos_manager;
use crate::migration::source_cleanup::{ReadyCleanupStage, finish_with_ready_cleanup};
use crate::scan::source::WalkOptions;
use crate::storage_factory::{StorageRole, create_storage_for_role};
use crate::task_stream::{combine_copy_results, finish_copy_phase};
use data_mover::model::BackendKind;
use std::{num::NonZeroUsize, time::Duration};
use tokio::task::JoinSet;

/// 大文件日志阈值（512 MiB）
const LARGE_FILE_LOG_THRESHOLD: u64 = 512 * 1024 * 1024;

impl LocalMigration {
    /// 全量同步 — 由本地有界队列调度 sender 和 receiver workers
    pub(super) async fn run_sync(
        &self, observation_plan: Option<MigrationPlan>, app_config: &AppConfig, consumer_manager: &mut ConsumerManager,
        database: Option<ClickHouseDatabase>, root_metadata: &CopyRootMetadata,
    ) -> Result<()> {
        let c = &self.config;

        let target_history = observation_plan.as_ref().map(|plan| !plan.scope.latest_version_only);
        let is_source_reserved = c.source_cleanup.retains_source();
        let PipelineConfig {
            scan: scan_config,
            consumer: consumer_config,
            block_size,
            copy_concurrency,
        } = self
            .prepare_pipeline(MigrationMode::Full, observation_plan, app_config)
            .await?;

        let task_cancel = root_metadata.cancellation();
        let controlled_source = if database.is_none() && is_source_reserved && !c.packaged && c.file_list.is_none() {
            root_metadata.directory_bindings()
        } else {
            None
        };
        // 直接受控扫描没有安全的目录 cursor 续接；不套用 RestartRoot 恢复。
        let controlled_session = controlled_source
            .as_ref()
            .map(|(source, destination)| {
                // 本地文件系统可预取多个有界分支，保持复制 worker 数量独立。
                let window = if cfg!(unix)
                    && source.storage().kind() == BackendKind::Local
                    && destination.storage().kind() == BackendKind::Local
                {
                    copy_concurrency.saturating_mul(4)
                } else {
                    copy_concurrency
                };
                source.consumer_traversal(
                    &WalkOptions {
                        cancel: Some(task_cancel.clone()),
                        filter_time_anchor: scan_config.filter_time_anchor,
                        observation_plan: scan_config.observation_plan,
                        metadata_scope: scan_config.metadata_scope,
                        operation_timeout: Some(Duration::from_secs(app_config.scan.operation_timeout_secs)),
                        match_expressions: scan_config.match_expressions.clone(),
                        exclude_expressions: scan_config.exclude_expressions.clone(),
                        concurrency: scan_config.concurrency,
                        ..WalkOptions::default()
                    },
                    app_config.sync.traversal_budget_bytes,
                    NonZeroUsize::new(window).unwrap_or(NonZeroUsize::MIN),
                )
            })
            .transpose()?;
        // 先建立枚举，再启动后台消费者；其他扫描场景保持现有流水线。
        let walkdir_iter = if controlled_session.is_none() {
            Some(
                DirectoryWalker::new(scan_config)
                    .with_cancellation(Some(task_cancel.clone()))
                    .with_file_list_read_policy(read_policy(app_config))
                    .walk()
                    .await?,
            )
        } else {
            None
        };

        // ── 广播器 + 消费者 ──
        let mut broadcaster = BroadcastForwarder::new(DEFAULT_CHANNEL_CAPACITY);
        consumer_manager
            .prepare_copy_consumers(&consumer_config, database.clone())
            .await?;
        consumer_manager.begin_lifecycle().await;
        let consumer_handles = consumer_manager.start_consumers(&mut broadcaster).await?;
        let cleanup_check = cleanup_check(app_config, consumer_manager);
        let early_cleanup = if !is_source_reserved && database.is_some() {
            let streaming = if c.packaged || c.file_list.is_some() {
                None
            } else {
                consumer_manager
                    .copy_database_execution()
                    .map(|execution| (cleanup_check.clone(), execution))
            };
            Some(ReadyCleanupStage::start(
                &mut broadcaster,
                copy_concurrency,
                MigrationMode::Full,
                streaming,
            ))
        } else {
            None
        };
        let bytes_tracker = consumer_manager.get_bytes_tracker().await;

        // Windows 管理员权限检查
        #[cfg(windows)]
        report_local_privileges(&c.src_path, &c.dest_path);

        let qos_manager = create_qos_manager(c.qos.as_ref(), c.peak_qos_rate, c.iops);

        // ── 原子计数器 + 统计 reporter ──
        let active_entry_counter = Arc::new(AtomicUsize::new(0));
        let entry_counter = Arc::new(AtomicUsize::new(0));
        let size_counter = Arc::new(AtomicU64::new(0));
        let active_tokio_task_counter = Arc::new(AtomicUsize::new(0));
        // mount 完成标志：reporter 在 mount 期间仅打 INFO，避免误报 WARN。
        let mount_completed = Arc::new(AtomicBool::new(false));

        let stats_handle = Self::spawn_stats_reporter(
            active_entry_counter.clone(),
            entry_counter.clone(),
            size_counter.clone(),
            active_tokio_task_counter.clone(),
            copy_concurrency,
            mount_completed.clone(),
        );

        let pipeline_result = if let Some(session) = controlled_session {
            let receiver_config = Arc::new(ReceiverConfig {
                job_id: c.job_id.clone(),
                enable_integrity_check: c.enable_integrity_check,

                job_dir: c.job_dir.clone(),
                transfer_mode: c.transfer_mode,
                cancel: Some(task_cancel.clone()),
            });
            let (source, destination) = controlled_source.ok_or(AppError::CopyWorkProtocol {
                reason: "controlled source bindings missing",
            })?;
            let reporter = LocalCopyExecutor {
                id: 0,
                source,
                destination,
                config: receiver_config.clone(),
                qos: qos_manager.clone(),
                bytes: bytes_tracker.clone(),
                broadcaster: broadcaster.clone(),
                active: active_tokio_task_counter.clone(),
                cleanup: None,
            };
            let mount_semaphore = Arc::new(Semaphore::new(mount_concurrency_for_pair(&c.src_path, &c.dest_path)));
            let mut mounts = JoinSet::new();
            for id in 0..copy_concurrency.max(1) {
                if session.1.failure().is_some() {
                    task_cancel.cancel();
                }
                if task_cancel.is_cancelled() {
                    break;
                }
                let mount = mount_semaphore.clone();
                let source = c.src_path.clone();
                let target = c.dest_path.clone();
                let config = receiver_config.clone();
                let mut executor = reporter.clone();
                mounts.spawn(async move {
                    let pair = create_storage_pair_with_retry(
                        &mount,
                        &source,
                        &target,
                        block_size,
                        &format!("Receiver {id}"),
                        config.cancel.as_ref(),
                    )
                    .await?;
                    executor.id = id;
                    executor.source = pair.get_src_storage().clone();
                    executor.destination = pair.get_dest_storage().clone();
                    Result::Ok(executor)
                });
            }
            let (executors, mount_failure) = collect_controlled_receivers(mounts, &session.1, &task_cancel).await;
            mount_completed.store(true, Ordering::Release);
            let result = controlled::run(
                session,
                executors,
                reporter,
                ControlledCopyCounters {
                    entries: entry_counter.clone(),
                    bytes: size_counter.clone(),
                    active: active_entry_counter.clone(),
                },
                DirectoryBudget {
                    count: app_config.sync.pending_directory_limit.get(),
                    bytes: app_config.sync.pending_directory_bytes.get(),
                },
                task_cancel.clone(),
            )
            .await;
            match (mount_failure, result) {
                (Some(startup), Err(source)) if !source.storage_error().is_some_and(StorageError::is_cancelled) => {
                    Err(AppError::CopyStartupAndTraversalFailed {
                        source: Box::new(source),
                        startup: Box::new(startup),
                    })
                }
                (Some(error), _) => Err(error),
                (None, result) => result,
            }
        } else {
            let walkdir_iter = walkdir_iter.ok_or(AppError::CopyWorkProtocol {
                reason: "missing ordinary full scan",
            })?;
            // ── 创建本地工作队列 ──
            let (command_sender, command_receiver) = copy_queue();
            let command_sender: Arc<dyn CopyCommandSink> = Arc::new(command_sender);

            let receiver_config = Arc::new(ReceiverConfig {
                job_id: c.job_id.clone(),
                enable_integrity_check: c.enable_integrity_check,
                job_dir: c.job_dir.clone(),
                transfer_mode: c.transfer_mode,
                cancel: Some(task_cancel.clone()),
            });

            // ── 创建 mount 限流信号量 + countdown latch 计数器（Sender + Receiver 共享） ──
            // 容量按 storage 类型选择：仅 NFS 因 portmapper / 特权端口冲突需要限速，
            // CIFS/SMB / S3 / 本地放开到 NON_NFS_MOUNT_CONCURRENCY 让 16 个握手并行完成。
            let mount_semaphore = Arc::new(Semaphore::new(mount_concurrency_for_pair(&c.src_path, &c.dest_path)));
            let senders = Arc::new(MountProgress::default());
            let receivers = Arc::new(MountProgress::default());

            // ── 启动 N 个 Receiver worker（每个创建自己的 StoragePair，和原始 sync_inner 一致） ──
            let mut receiver_handles = Vec::new();
            for recv_id in 0..copy_concurrency {
                let commands = command_receiver.clone();
                let src_path = c.src_path.clone();
                let dest_path = c.dest_path.clone();

                let cfg = receiver_config.clone();
                let qos = qos_manager.clone();
                let bt = bytes_tracker.clone();
                let bc = broadcaster.clone();
                let task_counter = active_tokio_task_counter.clone();
                let mount_sem = mount_semaphore.clone();
                let attempt = receivers.attempt();
                let execution = consumer_manager.copy_database_execution();
                let cleanup_connections = early_cleanup.as_ref().map(ReadyCleanupStage::connections);
                let ready_files = early_cleanup.as_ref().and_then(ReadyCleanupStage::ready_files);

                let span = info_span!("receiver_worker", recv_id = recv_id);
                let handle = tokio::spawn(
                    CopyDatabaseExecution::run_optional_child(execution, "full_copy_receive", async move {
                        // 每个 worker 创建自己的 StoragePair（带限流重试，防止 portmapper 过载）
                        let storage_pair = attempt
                            .initialize(
                                &mount_sem,
                                &src_path,
                                &dest_path,
                                block_size,
                                &format!("Receiver {recv_id}"),
                                cfg.cancel.as_ref(),
                            )
                            .await?;
                        let src = storage_pair.get_src_storage().clone();
                        let dest = storage_pair.get_dest_storage().clone();
                        if let Some(connections) = cleanup_connections {
                            let _ = connections.set((src.clone(), dest.clone()));
                        }

                        LocalCopyReceiver {
                            commands,
                            executor: LocalCopyExecutor {
                                id: recv_id,
                                source: src,
                                destination: dest,
                                config: cfg,
                                qos,
                                bytes: bt,
                                broadcaster: bc,
                                active: task_counter,
                                cleanup: ready_files,
                            },
                        }
                        .run()
                        .await
                    })
                    .instrument(span),
                );
                receiver_handles.push(handle);
            }

            // 只有实际 worker 持有接收端；全部挂载失败时生产端能收到关闭错误。
            drop(command_receiver);

            // ── 启动 N 个 Sender worker（S1） ──
            let sender_config = Arc::new(SenderWorkerConfig {
                target_history,
                is_source_reserved,
                large_file_log_threshold: LARGE_FILE_LOG_THRESHOLD,
            });

            let (sender_inputs, source_dispatch) = partition_scan(
                walkdir_iter.clone(),
                copy_concurrency,
                DEFAULT_CHANNEL_CAPACITY / copy_concurrency.max(1),
            );
            let mut sender_handles = Vec::new();

            for (worker_id, wi) in sender_inputs.into_iter().enumerate() {
                let src_path = c.src_path.clone();
                let dest_path = c.dest_path.clone();
                let commands = command_sender.clone();
                let bc = broadcaster.clone();
                let cfg = sender_config.clone();
                let copy_cfg = receiver_config.clone();
                let qos = qos_manager.clone();
                let bt = bytes_tracker.clone();
                let aec = active_entry_counter.clone();
                let ec = entry_counter.clone();
                let sc = size_counter.clone();
                let mount_sem = mount_semaphore.clone();
                let attempt = senders.attempt();
                let execution = consumer_manager.copy_database_execution();

                let span = info_span!("sender_worker", worker_id = worker_id);
                let handle = tokio::spawn(
                    CopyDatabaseExecution::run_optional_child(execution, "full_copy_send", async move {
                        // 每个 Sender worker 创建自己的 StoragePair（带限流重试，防止 portmapper 过载）
                        let storage_pair = attempt
                            .initialize(
                                &mount_sem,
                                &src_path,
                                &dest_path,
                                block_size,
                                &format!("Sender {worker_id}"),
                                copy_cfg.cancel.as_ref(),
                            )
                            .await?;
                        let src = storage_pair.get_src_storage().clone();
                        let dest = storage_pair.get_dest_storage().clone();
                        sender_worker(
                            worker_id, wi, src, dest, commands, &bc, &cfg, qos, bt, &copy_cfg, aec, ec, sc,
                        )
                        .await
                    })
                    .instrument(span),
                );
                sender_handles.push(handle);
            }

            // ── 等待所有 worker 完成 mount 初始化，输出存活汇总 ──
            wait_for_mount_init(&[(&senders, "Sender"), (&receivers, "Receiver")], copy_concurrency).await;
            // 通知 stats_reporter：mount 期已结束，后续 active_tasks 不足才视为异常。
            mount_completed.store(true, Ordering::Release);

            // ── 等待 Sender workers 完成 ──
            let senders_result = finish_copy_phase(sender_handles).await;
            walkdir_iter.close();
            let source_dispatch_result = finish_copy_phase(vec![source_dispatch]).await;
            walkdir_iter.wait_for_producer().await;

            // ── 关闭管线（和原始 sync_inner 一致） ──
            // Sender workers 全部完成 → 不再发 CopyEntry
            // 释放最后一个发送端后，Receiver 排空队列并退出
            drop(command_sender);

            // 等所有 Receiver worker 退出（退出时 broadcaster clone 也 drop）
            let receivers_result = finish_copy_phase(receiver_handles).await;
            let source_result = walkdir_iter.take_error().map_or(Ok(()), |error| Err(error.into()));
            combine_copy_results(
                [
                    ("full_copy_send", senders_result),
                    ("full_copy_receive", receivers_result),
                    ("full_copy_dispatch", source_dispatch_result),
                    ("full_copy_enumerate", source_result),
                ]
                .map(|(phase, result)| result.map_err(|error| error.in_copy_phase(phase))),
            )
        };

        // ── 13. Cleanup ──
        stats_handle.abort();
        let _ = stats_handle.await;

        if let Some(ref qos_mgr) = qos_manager {
            qos_mgr.shutdown();
        }

        drop(broadcaster);
        let early = finish_with_ready_cleanup(
            consumer_handles,
            pipeline_result,
            early_cleanup,
            cleanup_check.clone(),
            root_metadata,
        )
        .await?;
        if let Some(database) = &database {
            let destination = if let Some(destination) = early.destination() {
                destination
            } else {
                Arc::new(
                    create_storage_for_role(
                        &c.dest_path,
                        block_size.map(|size| size as u64),
                        false,
                        StorageRole::Destination,
                    )
                    .await?,
                )
            };
            // 全量已在传输时校验；沿用早期清理的连接和就绪证明。
            let cleanup = (!is_source_reserved).then(|| early.remaining(cleanup_check, block_size));
            self.complete_persisted(database, destination, consumer_manager, root_metadata, cleanup)
                .await?;
        } else if root_metadata.enabled() {
            let destination = create_storage_for_role(&c.dest_path, None, false, StorageRole::Destination).await?;
            root_metadata.finish(&destination).await?;
        }
        info!("Copy job {} completed successfully via orchestrator", c.job_id);
        Ok(())
    }
}
