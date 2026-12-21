//! 全量迁移的复制管线和早期源端清理。

use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

use super::pipeline::{CopyConsumers, CopyQos, PipelineConfig, cleanup_check};
use crate::storage_factory::read_policy;
use db::ClickHouseDatabase;
use task_model::migration::MigrationMode;
use tokio::sync::Semaphore;
use tracing::{Instrument, info, info_span};
use utils::app_config::AppConfig;

use super::dispatch::{CopyOutput, PartitionedScan};
use super::sender::controlled::{self, ControlledCopyCounters, DirectoryBudget};
#[cfg(windows)]
use super::storage::report_local_privileges;
use super::storage::{collect_controlled_receivers, create_storage_pair_with_retry};
use super::{
    LocalMigration,
    storage::{MountOptions, MountProgress, mount_concurrency_for_pair, wait_for_mount_init},
};
use crate::consumer::ConsumerManager;
use crate::dir_walker::DirectoryWalker;
use crate::error::StorageError;
use crate::error::{AppError, Result};
use crate::migration::execution::CopyDatabaseExecution;
use crate::migration::local::receiver::{LocalCopyExecutor, LocalCopyReceiver, ReceiverConfig};
use crate::migration::local::sender::copy_queue::{CopyCommandSink, copy_queue};
use crate::migration::local::sender::{SenderWorkerConfig, sender_worker};
use crate::migration::plan::MigrationPlan;
use crate::migration::root::CopyRootMetadata;
use crate::migration::source_cleanup::ReadyCleanupStage;
use crate::scan::source::{WalkDirAsyncIterator, WalkOptions};
use crate::storage_factory::StorageContext;
use crate::storage_factory::{StorageRole, open_existing};
use crate::task_stream::finish_copy_phase;
use data_mover::model::BackendKind;
use data_mover::traversal::{ScanFailureSignal, TraversalSession};
use std::num::NonZeroUsize;
use tokio::task::JoinSet;

/// 大文件日志阈值（512 MiB）
const LARGE_FILE_LOG_THRESHOLD: u64 = 512 * 1024 * 1024;

enum FullInput {
    Controlled {
        session: (TraversalSession, ScanFailureSignal),
        source: Arc<StorageContext>,
        destination: Arc<StorageContext>,
    },
    Ordinary(WalkDirAsyncIterator),
}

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
        let policy = read_policy(&app_config.scan);
        let mount_options = MountOptions {
            block_size,
            source_timeout: policy.operation_timeout,
        };
        let controlled_source = if database.is_none() && is_source_reserved && !c.packaged && c.file_list.is_none() {
            root_metadata.directory_bindings()
        } else {
            None
        };
        // 受控遍历只在当前会话内恢复源端读取，不重发已经交给复制端的工作。
        let input = if let Some((source, destination)) = controlled_source {
            // 本地文件系统可预取多个有界分支，保持复制 worker 数量独立。
            let window = if cfg!(unix)
                && source.storage().kind() == BackendKind::Local
                && destination.storage().kind() == BackendKind::Local
            {
                copy_concurrency.saturating_mul(4)
            } else {
                copy_concurrency
            };
            let session = source.consumer_traversal(
                &WalkOptions {
                    cancel: Some(task_cancel.clone()),
                    filter_time_anchor: scan_config.filter_time_anchor,
                    observation_plan: scan_config.observation_plan,
                    metadata_scope: scan_config.metadata_scope,
                    operation_timeout: Some(policy.operation_timeout),
                    recovery_window: Some(policy.recovery_window),
                    match_expressions: scan_config.match_expressions.clone(),
                    exclude_expressions: scan_config.exclude_expressions.clone(),
                    concurrency: scan_config.concurrency,
                    ..WalkOptions::default()
                },
                app_config.sync.traversal_budget_bytes,
                NonZeroUsize::new(window).unwrap_or(NonZeroUsize::MIN),
            )?;
            FullInput::Controlled {
                session,
                source,
                destination,
            }
        } else {
            FullInput::Ordinary(
                DirectoryWalker::new(scan_config)
                    .with_cancellation(Some(task_cancel.clone()))
                    .with_read_policy(policy)
                    .walk()
                    .await?,
            )
        };

        // ── 广播器 + 消费者 ──
        let walk = match &input {
            FullInput::Ordinary(source) => Some(source),
            FullInput::Controlled { .. } => None,
        };
        let mut consumers = CopyConsumers::begin(consumer_manager, &consumer_config, database.clone(), walk).await?;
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
                &mut consumers.events,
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

        let qos_manager = CopyQos::new(c);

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

        let receiver_config = Arc::new(ReceiverConfig {
            job_id: c.job_id.clone(),
            enable_integrity_check: c.enable_integrity_check,
            job_dir: c.job_dir.clone(),
            transfer_mode: c.transfer_mode,
            cancel: Some(task_cancel.clone()),
        });
        let mount_semaphore = Arc::new(Semaphore::new(mount_concurrency_for_pair(&c.src_path, &c.dest_path)));
        let pipeline_result = match input {
            FullInput::Controlled {
                session,
                source,
                destination,
            } => {
                let reporter = LocalCopyExecutor {
                    id: 0,
                    source,
                    destination,
                    config: receiver_config.clone(),
                    qos: qos_manager.worker(),
                    bytes: bytes_tracker.clone(),
                    broadcaster: consumers.events.clone(),
                    active: active_tokio_task_counter.clone(),
                    cleanup: None,
                };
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
                            mount_options,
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
            }
            FullInput::Ordinary(walkdir_iter) => {
                // ── 创建本地工作队列 ──
                let (command_sender, command_receiver) = copy_queue();
                let command_sender: Arc<dyn CopyCommandSink> = Arc::new(command_sender);

                let senders = Arc::new(MountProgress::default());
                let receivers = Arc::new(MountProgress::default());

                // ── 启动 N 个 Receiver worker（每个创建自己的 StoragePair，和原始 sync_inner 一致） ──
                let mut receiver_handles = Vec::new();
                for recv_id in 0..copy_concurrency {
                    let commands = command_receiver.clone();
                    let src_path = c.src_path.clone();
                    let dest_path = c.dest_path.clone();

                    let cfg = receiver_config.clone();
                    let qos = qos_manager.worker();
                    let bt = bytes_tracker.clone();
                    let bc = consumers.events.clone();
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
                                    mount_options,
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
                    read_policy: policy,
                    target_history,
                    is_source_reserved,
                    large_file_log_threshold: LARGE_FILE_LOG_THRESHOLD,
                });

                let (sender_inputs, partitions) = PartitionedScan::start(walkdir_iter, copy_concurrency);
                let mut sender_handles = Vec::new();

                for (worker_id, wi) in sender_inputs.into_iter().enumerate() {
                    let src_path = c.src_path.clone();
                    let dest_path = c.dest_path.clone();
                    let commands = command_sender.clone();
                    let bc = consumers.events.clone();
                    let cfg = sender_config.clone();
                    let copy_cfg = receiver_config.clone();
                    let qos = qos_manager.worker();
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
                                    mount_options,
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
                partitions
                    .finish(senders_result, CopyOutput::Full(command_sender), receiver_handles)
                    .await
            }
        };

        // 统计任务和限速器只覆盖全量写入。
        stats_handle.abort();
        let _ = stats_handle.await;

        drop(qos_manager);

        let early = consumers
            .finish_transfers(pipeline_result, early_cleanup, cleanup_check.clone(), root_metadata)
            .await?;
        if let Some(database) = &database {
            let destination = if let Some(destination) = early.destination() {
                destination
            } else {
                Arc::new(
                    open_existing(
                        &c.dest_path,
                        block_size.map(|size| size as u64),
                        StorageRole::Destination,
                        policy.operation_timeout,
                        &task_cancel,
                    )
                    .await?,
                )
            };
            // 全量已在传输时校验；沿用早期清理的连接和就绪证明。
            let cleanup = (!is_source_reserved).then(|| early.remaining(cleanup_check, block_size));
            self.complete_persisted(database, destination, consumer_manager, root_metadata, cleanup)
                .await?;
        } else if root_metadata.enabled() {
            let destination = open_existing(
                &c.dest_path,
                None,
                StorageRole::Destination,
                policy.operation_timeout,
                &task_cancel,
            )
            .await?;
            root_metadata.finish(&destination).await?;
        }
        info!("Copy job {} completed successfully via orchestrator", c.job_id);
        Ok(())
    }
}
