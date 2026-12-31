//! 消费者管理器模块
//!
//! 该模块负责管理和协调多个消费者实例，提供统一的消息广播机制和消费者生命周期管理。
//!
//! 生命周期拆分：
//! - [`ConsumerManager::begin_lifecycle`] / [`ConsumerManager::end_lifecycle`] 包裹整个 pipeline，
//!   启停进度条、HTTP 回调循环，并在最后打印合并统计报告。
//! - [`ConsumerManager::start_consumers`] 可多次调用：增量拷贝两阶段流水线（Phase A/B）共用同一个
//!   `StatisticConsumer` 实例，但每阶段各起一轮 `DatabaseConsumer::start` + `StatisticConsumer::process`。
//! - 单阶段调用方（scan / sync / integrity_check）仍然只调一次 `start_consumers`。

// 标准库
use crate::copy_bytes::CopyBytes;
use std::path::PathBuf;
use std::sync::Arc;

// 外部crate
use db::ClickHouseDatabase;
use task_model::TargetRetention;
#[cfg(test)]
use task_model::TargetRetentionReason;

use task_model::migration::{CopyGenerationPhase, MigrationMode, MigrationReport};
use task_model::{ErrorEvent, GenerationCommitResult, StorageEntryMessage};
use tokio::sync::Mutex;
use tracing::{Instrument, debug, info_span, warn};
use utils::logger::get_current_app_log_path;

// 内部模块
use super::{TaskStatistics, migration_reporting, purge_reporting};
use crate::broadcast::BroadcastForwarder;
use crate::config::{ConsumerConfig, JobType};
use crate::consumer::DatabaseConsumer;
#[cfg(test)]
use crate::consumer::stats::{FullStats, IncrementalStats};
use crate::consumer::stats::{ProgressBar, StatisticConsumer, StatsKind, consumer::CallbackGuard};
use crate::consumer::stats::{callback_state::CallbackState, journal};
use crate::error::{AppError, Result};
use crate::job_execution::CopyDatabaseExecution;
#[cfg(test)]
use task_model::report::ProgressDetail;

/// 消费者管理器 - 负责创建、启动和管理多个消费者实例
pub struct ConsumerManager {
    /// 每次执行最多有一个事实写入端，通知可以单独使用数据库。
    database_consumer: Option<DatabaseConsumer>,
    /// 统计消费者，通过 `Arc<Mutex>` 持有以便任务完成后读取统计结果
    stats_consumer: Option<Arc<Mutex<StatisticConsumer>>>,
    /// `begin_lifecycle()` 启动的周期 HTTP 回调守卫，在 `end_lifecycle()` 中 abort + 复用 client
    callback_guard: Option<CallbackGuard>,
    notification_database: Option<ClickHouseDatabase>,
    copy_pipeline_prepared: bool,
    copy_database_execution: Option<CopyDatabaseExecution>,
}

impl ConsumerManager {
    pub(crate) async fn copy_attempt_id(&self) -> Result<String> {
        let consumer = self
            .stats_consumer
            .as_ref()
            .ok_or_else(|| AppError::ConfigError("迁移通知状态未创建".into()))?;
        Ok(consumer.lock().await.callback.identity.attempt_id.clone())
    }

    pub(crate) async fn set_migration_report(&self, report: MigrationReport) {
        if let Some(consumer) = &self.stats_consumer {
            let mut consumer = consumer.lock().await;
            if !self.copy_pipeline_prepared {
                let job_type = match report.plan.mode {
                    MigrationMode::Full => JobType::Copy,
                    MigrationMode::Incremental => JobType::IncrementalCopy,
                };
                Self::reset_copy_statistics(&mut consumer, job_type);
            }
            consumer.migration = Some(report);
        }
    }

    pub(crate) async fn finish_unpersisted_migration(&self, phase: CopyGenerationPhase) {
        if let Some(consumer) = &self.stats_consumer {
            let mut consumer = consumer.lock().await;
            if let Some(report) = &mut consumer.migration
                && report.generation.is_none()
            {
                report.phase = phase;
            }
        }
    }

    pub(crate) async fn record_target_retention(&self, retention: TargetRetention, message: String) -> Result<()> {
        if let Some(consumer) = &self.stats_consumer {
            StatisticConsumer::record_message(
                consumer,
                &StorageEntryMessage::TargetPreserved {
                    retention: Box::new(retention),
                    reason: message,
                },
            )
            .await?;
        }
        Ok(())
    }

    fn reset_copy_statistics(state: &mut StatisticConsumer, job_type: JobType) {
        let (job_id, command, log_path) = match &state.stats {
            StatsKind::Full(summary) => (
                summary.job_id.clone(),
                summary.command.clone(),
                summary.log_path.clone(),
            ),
            StatsKind::Incremental(summary) => (
                summary.job_id.clone(),
                summary.command.clone(),
                summary.log_path.clone(),
            ),
        };
        state.stats = StatsKind::new(job_type, job_id, command, log_path);
        state.progress_bar = ProgressBar::new();
    }
    pub(crate) fn task_statistics(&self) -> TaskStatistics {
        TaskStatistics {
            inner: self.stats_consumer.clone(),
        }
    }

    /// Create a standalone consumer pipeline with its own catalogue scope.
    pub async fn new(consumer_config: &ConsumerConfig) -> Result<Self> {
        let consumer = if consumer_config.db_config.enabled {
            Some(DatabaseConsumer::connect(consumer_config).await?)
        } else {
            None
        };
        Ok(Self::with_database_consumer(consumer_config, consumer, None))
    }

    /// 扫描管道自行确认事实写入；这里仅管理统计和独立的最终报告归档。
    pub(crate) fn statistics_only(consumer_config: &ConsumerConfig) -> Result<Self> {
        let database = consumer_config
            .db_config
            .enabled
            .then(|| ClickHouseDatabase::new(&consumer_config.db_config.clickhouse, &consumer_config.job_id))
            .transpose()?;
        Ok(Self::with_database_consumer(consumer_config, None, database))
    }

    pub(crate) fn set_copy_database_execution(&mut self, execution: Option<CopyDatabaseExecution>) -> Result<()> {
        if self.copy_pipeline_prepared {
            return Err(AppError::ConfigError("复制事实消费者准备后不能替换执行域".into()));
        }
        self.copy_database_execution = execution;
        Ok(())
    }

    pub(crate) fn copy_database_execution(&self) -> Option<CopyDatabaseExecution> {
        self.copy_database_execution.clone()
    }

    /// 复制准入完成后挂接事实消费者；准入前创建的通知状态继续使用同一身份。
    pub(crate) async fn prepare_copy_consumers(
        &mut self, config: &ConsumerConfig, database: Option<ClickHouseDatabase>,
    ) -> Result<()> {
        if self.copy_pipeline_prepared || self.callback_guard.is_some() || self.database_consumer.is_some() {
            return Err(AppError::ConfigError("复制消费者只能在生命周期开始前准备一次".into()));
        }
        if !matches!(config.job_type, JobType::Copy | JobType::IncrementalCopy) {
            return Err(AppError::ConfigError("复制消费者需要复制任务类型".into()));
        }
        let consumer = match (config.db_config.enabled, database) {
            (true, Some(database)) => Some(
                DatabaseConsumer::with_database(config, database)
                    .await?
                    .with_shared_execution(self.copy_database_execution.clone()),
            ),
            (false, None) => None,
            _ => {
                return Err(AppError::ConfigError(
                    "Consumer catalogue does not match database enablement".into(),
                ));
            }
        };
        if let Some(state) = &self.stats_consumer {
            let mut state = state.lock().await;
            Self::reset_copy_statistics(&mut state, config.job_type.clone());
        }
        self.database_consumer = consumer;
        self.copy_pipeline_prepared = true;
        Ok(())
    }

    fn with_database_consumer(
        consumer_config: &ConsumerConfig, consumer: Option<DatabaseConsumer>,
        notification_database: Option<ClickHouseDatabase>,
    ) -> Self {
        let notification_database = consumer
            .as_ref()
            .map(|consumer| consumer.database().clone())
            .or(notification_database);
        let job_type = consumer_config.job_type.clone();
        let job_id = consumer_config.job_id.clone();
        let command = consumer_config.console_config.raw_command_line.clone();
        let log_path = get_current_app_log_path();
        let stats = StatsKind::new(job_type, job_id, command, log_path);
        let statistics = StatisticConsumer {
            stats,
            progress_bar: ProgressBar::new(),
            callback_url: consumer_config.progress_callback_url.clone(),
            generation_commit_result: None,
            migration: None,
            pb_handle: None,
            scan_snapshot: None,
            callback: CallbackState::with_database(notification_database.clone()),
        };
        Self {
            database_consumer: consumer,
            stats_consumer: Some(Arc::new(Mutex::new(statistics))),
            callback_guard: None,
            notification_database,
            copy_pipeline_prepared: false,
            copy_database_execution: None,
        }
    }

    /// 启动一次性生命周期：进度条 + HTTP 回调循环。必须与 [`end_lifecycle`](Self::end_lifecycle) 成对调用。
    ///
    /// 多阶段 pipeline（如增量拷贝的 Phase A/B）只调用一次 begin + 一次 end；中间可多次
    /// [`start_consumers`](Self::start_consumers) 为每一阶段建立独立的 consumer 任务。
    pub async fn begin_lifecycle(&mut self) {
        if let Some(ref sc) = self.stats_consumer {
            self.callback_guard = StatisticConsumer::begin(sc.clone()).await;
        }
    }

    /// 启动所有已注册的消费者
    ///
    /// 为每个消费者通过 [`BroadcastForwarder`] 订阅独立的 mpsc 通道并启动异步任务。
    /// 可多次调用：每次重新启动事实消费者、给 `StatisticConsumer` 订阅新 rx + 启动
    /// [`StatisticConsumer::process`] 任务，共用同一个 `Arc<Mutex<StatisticConsumer>>` 累计统计。
    pub async fn start_consumers(
        &mut self, broadcaster: &mut BroadcastForwarder<StorageEntryMessage>,
    ) -> Result<Vec<tokio::task::JoinHandle<Result<()>>>> {
        let mut handles = Vec::new();

        if let Some(consumer) = &mut self.database_consumer {
            let receiver = broadcaster.subscribe();
            let consumer_handle = consumer.start(receiver).await?;
            handles.push(consumer_handle);
            debug!("Consumer started successfully");
        }

        // 统计消费者：只负责消费消息累积统计，生命周期由 begin_lifecycle/end_lifecycle 管理
        if let Some(stats_consumer) = &self.stats_consumer {
            let stats_rx = broadcaster.subscribe();
            let stats_consumer_clone = stats_consumer.clone();
            let span = info_span!("consumer", kind = "statistics");
            let stats_handle = tokio::spawn(
                async move { StatisticConsumer::process(stats_consumer_clone, stats_rx).await }.instrument(span),
            );
            handles.push(stats_handle);
            debug!("Statistic consumer process task started successfully");
        }

        debug!("All consumers started successfully");
        Ok(handles)
    }

    /// 获取 per-chunk 实时字节计数器，用于在 `copy_file` 中每个 chunk 写入后更新带宽统计
    pub async fn get_bytes_tracker(&self) -> Option<Arc<CopyBytes>> {
        match &self.stats_consumer {
            Some(sc) => Some(sc.lock().await.get_bytes_tracker()),
            None => None,
        }
    }

    #[cfg(test)]
    pub(crate) fn has_database_consumer(&self) -> bool {
        self.database_consumer.is_some()
    }

    /// 在 consumer 任务已经退出后，把任务级失败写入同一份最终统计。
    pub async fn record_task_failures(&self, failures: &[String]) {
        for reason in failures {
            self.record_task_diagnostic(ErrorEvent::Scan, PathBuf::new(), reason.clone())
                .await;
        }
    }

    pub(crate) async fn record_task_diagnostic(&self, event: ErrorEvent, path: PathBuf, reason: String) {
        let Some(stats_consumer) = &self.stats_consumer else {
            return;
        };
        let mut state = stats_consumer.lock().await;
        state.callback.task_error_count = state.callback.task_error_count.saturating_add(1);
        drop(state);
        let message = StorageEntryMessage::Diagnostic { event, path, reason };
        if let Err(error) = journal::record(stats_consumer, &message).await {
            StatisticConsumer::diagnostic_failure(stats_consumer, error).await;
        }
    }

    pub(crate) async fn record_task_error(&self, error: &AppError) {
        let error = match error {
            AppError::MigrationReportingFailed { source, reporting } if source.is_reported_copy_failure() => {
                reporting.as_ref()
            }
            error => error,
        };
        if (error.stops_event_pipeline() || matches!(error, AppError::DiagnosticJournalStopped { .. }))
            && let Some(consumer) = &self.stats_consumer
            && consumer.lock().await.callback.journal.terminal.is_some()
        {
            return;
        }
        // 已交付的条目失败由对应事件计数，任务收尾不能再增加一次相同失败。
        if !error.is_reported_copy_failure() {
            self.record_task_failures(&[error.to_string()]).await;
            if let Some(consumer) = &self.stats_consumer
                && let Err(reporting) = purge_reporting::record(consumer, error, None).await
            {
                StatisticConsumer::diagnostic_failure(consumer, reporting).await;
            }
        }
    }

    pub(crate) async fn record_migration_error(&self, error: &AppError) {
        if let Some(consumer) = &self.stats_consumer {
            migration_reporting::record(consumer, error).await;
        }
    }

    /// 设置持久化代次在终态报告中的提交结果。
    pub async fn set_generation_commit_result(&self, result: GenerationCommitResult) {
        if let Some(stats_consumer) = &self.stats_consumer {
            stats_consumer.lock().await.generation_commit_result = Some(result);
        }
    }

    /// 结束一次性生命周期：收束周期回调，发送终态回调并回收显示线程。
    ///
    /// 必须在所有 `start_consumers` 产生的任务全部 await 完成之后调用（此时不会再有并发
    /// `update_statistics` 触发锁竞争）。无 `stats_consumer` 时为 no-op。
    pub(crate) async fn end_lifecycle(&mut self, cancelled: bool) {
        if let Some(sc) = self.stats_consumer.clone() {
            let callback = self.callback_guard.take();
            StatisticConsumer::end_with_database(sc, callback, self.notification_database.as_ref(), cancelled).await;
        }
    }
}

/// 未正常收尾时由回调守卫停止轮询，并记录异常退出。
impl Drop for ConsumerManager {
    fn drop(&mut self) {
        if self.callback_guard.take().is_some() {
            warn!("ConsumerManager dropped without end_lifecycle(); aborted callback loop task");
        }
    }
}

#[cfg(test)]
mod resume_tests {
    use super::*;
    use crate::error::{CopyStep, StorageError};
    use crate::migration::source_cleanup;
    use crate::observed_fixtures::observation;
    use crate::task_stream::combine_copy_results;
    use data_mover::model::{BackendKind, EntryKind};
    use data_mover::model::{EntryOperationFailure, FailureClass, MetadataFamily, Operation, StoragePath, Transience};
    use data_mover::storage::{NamespaceReadCause, NamespaceReadFailure, StorageRoleFailure};
    use db::DatabaseError;
    use db::EntrySummary as StorageEntryRecord;
    use db::scan::{ScanEventSummary, ScanFinalEvent, ScanResumeStatistics, ScanResumeSummary};
    use std::path::Path;
    use task_model::{RetentionScope, SourcePresence};

    #[tokio::test]
    async fn source_cleanup_failure_reports_known_paths_and_presence_without_double_entry_errors() -> Result<()> {
        for (present, persistence, purge) in [
            (false, false, None),
            (true, false, None),
            (false, true, None),
            (false, false, Some("source mtime/ctime changed")),
            (false, false, Some("source directory is not empty")),
            (false, false, Some("read-only source filesystem")),
        ] {
            let statistics = StatisticConsumer {
                stats: StatsKind::Full(FullStats::new(
                    JobType::Copy,
                    "source-cleanup-failure".into(),
                    String::new(),
                    String::new(),
                )),
                progress_bar: ProgressBar::new(),
                callback_url: None,
                generation_commit_result: None,
                migration: None,
                pb_handle: None,
                scan_snapshot: None,
                callback: Default::default(),
            };
            let manager = ConsumerManager {
                database_consumer: None,
                stats_consumer: Some(Arc::new(Mutex::new(statistics))),
                callback_guard: None,
                notification_database: None,
                copy_pipeline_prepared: false,
                copy_database_execution: None,
            };
            let path = StoragePath::new("payload").map_err(StorageError::from)?;
            let source = if let Some(diagnostic) = purge {
                StorageError::SourcePurgeRefused {
                    path,
                    source: StorageRoleFailure::Entry(
                        EntryOperationFailure::new(
                            StoragePath::new("payload").map_err(StorageError::from)?,
                            Operation::Namespace,
                            if diagnostic.starts_with("read-only") {
                                FailureClass::PermissionDenied
                            } else {
                                FailureClass::Conflict
                            },
                            Transience::Permanent,
                            diagnostic,
                        )
                        .map_err(StorageError::from)?,
                    )
                    .into(),
                }
            } else if persistence {
                StorageError::TargetPersistenceUnconfirmed {
                    path,
                    source: StorageRoleFailure::Entry(
                        EntryOperationFailure::new(
                            StoragePath::new("payload").map_err(StorageError::from)?,
                            Operation::Publish,
                            FailureClass::Protocol,
                            Transience::Permanent,
                            "injected target sync failure",
                        )
                        .map_err(StorageError::from)?,
                    ),
                }
            } else if present {
                StorageError::SourceMetadataChanged {
                    path,
                    families: vec![MetadataFamily::OwnershipMode],
                }
            } else {
                StorageError::NamespaceRead(NamespaceReadFailure::Operation {
                    path,
                    attempts: 3,
                    first: Box::new(NamespaceReadCause::ObservationTimeout),
                    last: Box::new(NamespaceReadCause::ObservationTimeout),
                })
            };
            let error = AppError::copy_entry_failure(CopyStep::SourceCleanup, Path::new("payload"), source);
            let error = AppError::MigrationFinalizationFailed {
                source: Box::new(error),
                finalization: DatabaseError::ConfigError("injected finalization failure".into()),
            };
            let result = source_cleanup::report_failure(Err(error), &manager).await;
            let error = result
                .err()
                .ok_or_else(|| AppError::ConfigError("cleanup failure disappeared".into()))?;
            manager.record_task_error(&error).await;
            let mut state = manager
                .stats_consumer
                .as_ref()
                .ok_or_else(|| AppError::ConfigError("test statistics missing".into()))?
                .lock()
                .await;
            let report = state.to_report(true);
            assert_eq!(report.task_error_count, 1);
            assert_eq!(report.target_preserved_count, 1);
            assert!(matches!(report.detail, ProgressDetail::Full { error_count: 0, .. }));
            let batch = state
                .callback
                .outbox
                .prepare_batch()
                .ok_or_else(|| AppError::ConfigError("missing cleanup callback details".into()))?;
            let event = batch
                .events
                .iter()
                .find(|event| event.code == "target_preserved")
                .ok_or_else(|| AppError::ConfigError("missing retention event".into()))?;
            if persistence {
                assert!(event.message.contains("injected target sync failure"));
            }
            if let Some(diagnostic) = purge {
                assert!(event.message.contains(diagnostic), "{}", event.message);
            }
            let retention = event
                .retention
                .as_ref()
                .ok_or_else(|| AppError::ConfigError("missing retention context".into()))?;
            assert_eq!(retention.scope, RetentionScope::Entry);
            assert_eq!(retention.source_path.as_deref(), Some("payload"));
            assert_eq!(retention.target_path.as_deref(), Some("payload"));
            assert_eq!(
                retention.source_presence,
                if present {
                    SourcePresence::Present
                } else {
                    SourcePresence::Unknown
                }
            );
            assert_eq!(
                retention.reason,
                if purge.is_some() {
                    TargetRetentionReason::SourceDeletionUnconfirmed
                } else if persistence {
                    TargetRetentionReason::TargetPersistenceUnconfirmed
                } else if present {
                    TargetRetentionReason::StaleEvidence
                } else {
                    TargetRetentionReason::SourceQueryFailed
                }
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn migration_preserves_both_drop_failures_and_suppresses_secondary_cancellation() -> Result<()> {
        use clickhouse::error::Error as ClickHouseError;
        use db::error::TemporaryPart;
        let stats = StatisticConsumer {
            stats: StatsKind::Full(FullStats::new(
                JobType::Copy,
                "temporary-drop".into(),
                String::new(),
                String::new(),
            )),
            progress_bar: ProgressBar::new(),
            callback_url: None,
            generation_commit_result: None,
            migration: None,
            pb_handle: None,
            scan_snapshot: None,
            callback: Default::default(),
        };
        let manager = ConsumerManager {
            database_consumer: None,
            stats_consumer: Some(Arc::new(Mutex::new(stats))),
            callback_guard: None,
            notification_database: None,
            copy_pipeline_prepared: false,
            copy_database_execution: None,
        };
        let error = |code: u32| {
            DatabaseError::ClickHouseError(ClickHouseError::BadResponse(format!("Code: {code}. DB::Exception")))
        };
        let drops = |route, storage| DatabaseError::TemporaryDropsFailed {
            route: Box::new(route),
            storage: Box::new(storage),
        };
        let failure = DatabaseError::CatalogueBatchCleanupFailed {
            source: Box::new(error(60)),
            cleanup: Box::new(drops(error(497), error(516))),
        };
        manager.record_migration_error(&AppError::from(failure)).await;
        manager
            .record_migration_error(&AppError::from(drops(DatabaseError::ScanCancelled, error(241))))
            .await;
        for (part, code) in [(TemporaryPart::Storage, 497), (TemporaryPart::Route, 516)] {
            let failure = DatabaseError::TemporaryDropFailed {
                part,
                source: Box::new(DatabaseError::CatalogueBatchCleanupFailed {
                    source: Box::new(DatabaseError::ScanCancelled),
                    cleanup: Box::new(DatabaseError::RequestFailureInPhase {
                        phase: "incremental_compare",
                        source: Box::new(error(code)),
                    }),
                }),
            };
            manager.record_migration_error(&AppError::from(failure)).await;
        }
        let mut consumer = manager
            .stats_consumer
            .as_ref()
            .ok_or(AppError::ScanWorkerStopped)?
            .lock()
            .await;
        assert_eq!(consumer.to_report(true).task_error_count, 6);
        let batch = consumer
            .callback
            .outbox
            .prepare_batch()
            .ok_or(AppError::DiagnosticDeliveryUnavailable)?;
        let causes: Vec<_> = batch
            .events
            .iter()
            .map(|event| (event.origin.as_str(), event.code.as_str()))
            .collect();
        assert_eq!(
            causes,
            [
                ("migration", "clickhouse_server_60"),
                ("catalogue_route_cleanup", "clickhouse_server_497"),
                ("catalogue_storage_cleanup", "clickhouse_server_516"),
                ("catalogue_storage_cleanup", "clickhouse_server_241"),
                ("catalogue_storage_cleanup", "clickhouse_server_497"),
                ("catalogue_route_cleanup", "clickhouse_server_516"),
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn migration_reports_independent_causes_without_recounting_propagated_or_entry_errors() -> Result<()> {
        let stats = StatisticConsumer {
            stats: StatsKind::Full(FullStats::new(
                JobType::Copy,
                "version-failure".into(),
                String::new(),
                String::new(),
            )),
            progress_bar: ProgressBar::new(),
            callback_url: None,
            generation_commit_result: None,
            migration: None,
            pb_handle: None,
            scan_snapshot: None,
            callback: Default::default(),
        };
        let manager = ConsumerManager {
            database_consumer: None,
            stats_consumer: Some(Arc::new(Mutex::new(stats))),
            callback_guard: None,
            notification_database: None,
            copy_pipeline_prepared: false,
            copy_database_execution: None,
        };
        let source = AppError::CopyError("version v2 upload refused".into());
        let failure = AppError::ReportedCopyFailure {
            source: Box::new(source),
            data_failed: true,
        };
        let entry = observation(
            BackendKind::S3,
            "payload".into(),
            EntryKind::File,
            7,
            [0; 3],
            None,
            None,
            None,
            Some((Some("v2".into()), true, false)),
        );
        manager
            .task_statistics()
            .record_statistics([StorageEntryMessage::CopyVersionFailed {
                entry: Arc::new(entry).into(),
                phase: "Publish".into(),
                backend: BackendKind::S3,
                reason: failure.to_string(),
                first_in_entry: true,
            }])
            .await;
        let first = Arc::new(DatabaseError::RequestFailureInPhase {
            phase: "catalogue_flush",
            source: Box::new(DatabaseError::ConfigError("same failure text".into())),
        });
        let second = Arc::new(DatabaseError::ConfigError("same failure text".into()));
        let propagated = Arc::new(AppError::DatabaseError(DatabaseError::ScanRequestFailed {
            source: Arc::clone(&first),
        }));
        let result = combine_copy_results([
            Err(failure),
            Err(AppError::CopyExecutionStopped {
                phase: "incremental_compare",
                source: Arc::clone(&propagated),
            }
            .in_copy_phase("incremental_compare")),
            Err(AppError::CopyExecutionStopped {
                phase: "catalogue_flush",
                source: propagated,
            }),
            Err(AppError::from(DatabaseError::ScanRequestFailed { source: first })),
            Err(AppError::from(DatabaseError::ScanRequestFailed { source: second })),
            Err(AppError::CopyHandlerChannelClosed),
        ]);
        let error = result.err().ok_or(AppError::ScanWorkerStopped)?;
        manager.record_migration_error(&error).await;
        let mut consumer = manager
            .stats_consumer
            .as_ref()
            .ok_or_else(|| AppError::CopyError("test statistics missing".into()))?
            .lock()
            .await;
        let report = consumer.to_report(true);
        assert!(matches!(report.detail, ProgressDetail::Full { error_count: 1, .. }));
        assert_eq!(report.task_error_count, 2);
        let batch = consumer
            .callback
            .outbox
            .prepare_batch()
            .ok_or(AppError::DiagnosticDeliveryUnavailable)?;
        assert_eq!(batch.events.len(), 3);
        assert_eq!(batch.events[1].origin, "catalogue_flush");
        assert_ne!(batch.events[1].event_id, batch.events[2].event_id);
        Ok(())
    }

    #[tokio::test]
    async fn reconciled_special_events_keep_callback_totals_and_checkpoint_counts() -> Result<()> {
        let stats = StatisticConsumer {
            stats: StatsKind::Incremental(IncrementalStats::new(
                JobType::IncrementalScan,
                "special".into(),
                String::new(),
                String::new(),
            )),
            progress_bar: ProgressBar::new(),
            callback_url: None,
            generation_commit_result: None,
            migration: None,
            pb_handle: None,
            scan_snapshot: None,
            callback: Default::default(),
        };
        let manager = ConsumerManager {
            database_consumer: None,
            stats_consumer: Some(Arc::new(Mutex::new(stats))),
            callback_guard: None,
            notification_database: None,
            copy_pipeline_prepared: false,
            copy_database_execution: None,
        };
        let special: StorageEntryRecord = serde_json::from_value(serde_json::json!({
            "name":"fifo", "relative_path":"fifo", "size":0, "ext":null, "ctime":0, "mtime":0, "atime":0,
            "mode":null, "storage_type":"nas", "is_symlink":false, "is_dir":false, "is_regular_file":false,
            "hard_links":1, "current_state":0, "uid":null, "gid":null, "ino":null, "file_handle":null,
            "version_id":"", "tags":null, "metadata_digests":[]
        }))?;
        manager
            .task_statistics()
            .record_final_events(&[
                ScanFinalEvent::Added(special.clone()),
                ScanFinalEvent::Deleted(special.clone()),
                ScanFinalEvent::Renamed {
                    from_path: "old_fifo".into(),
                    from_version: String::new(),
                    to: special,
                },
            ])
            .await;
        {
            let stats = manager
                .stats_consumer
                .as_ref()
                .ok_or_else(|| AppError::ConfigError("missing statistics".into()))?
                .lock()
                .await;
            let StatsKind::Incremental(values) = &stats.stats else {
                return Err(AppError::ConfigError("wrong statistics kind".into()));
            };
            for delta in [&values.new, &values.deleted, &values.renamed] {
                assert_eq!(
                    (delta.total_count(), delta.regular_file_count, delta.other_entry_count),
                    (1, 0, 1)
                );
            }
        }
        let values = ScanResumeStatistics {
            summary: ScanResumeSummary {
                dirs: 0,
                dir_bytes: 0,
                files: 0,
                file_bytes: 0,
                links: 0,
                link_bytes: 0,
                total_depth: 0,
                max_depth: 0,
                total_name_length: 0,
                max_name_length: 0,
            },
            extensions: Default::default(),
            ages: vec![],
            sizes: vec![],
            events: [
                (true, false, false, 1),
                (false, true, false, 1),
                (false, false, true, 1),
                (false, false, false, 4),
            ]
            .into_iter()
            .map(|(is_dir, is_symlink, is_regular_file, entries)| ScanEventSummary {
                operation_type: "new".into(),
                is_dir,
                is_symlink,
                is_regular_file,
                entries,
                bytes: 0,
            })
            .collect(),
        };
        manager.task_statistics().reconcile_scan_statistics(values).await?;
        let mut checkpoint = manager.task_statistics().statistics_checkpoint().await?;
        manager
            .task_statistics()
            .restore_statistics(&mut checkpoint, &Default::default())
            .await?;
        let stats = manager
            .stats_consumer
            .as_ref()
            .ok_or_else(|| AppError::ConfigError("missing statistics".into()))?
            .lock()
            .await;
        assert!(matches!(
            stats.to_report(true).detail,
            ProgressDetail::Incremental { new_count: 7, .. }
        ));
        let StatsKind::Incremental(values) = &stats.stats else {
            return Err(AppError::ConfigError("wrong statistics kind".into()));
        };
        assert_eq!(
            (
                values.new.total_count(),
                values.new.regular_file_count,
                values.new.other_entry_count
            ),
            (7, 1, 4)
        );
        Ok(())
    }

    #[tokio::test]
    async fn statistics_checkpoint_restores_counts_without_replaying_old_messages() -> Result<()> {
        let mut full = FullStats::new(JobType::Scan, "resume".into(), "redacted".into(), String::new());
        full.regular_file_count = 7;
        full.regular_file_size = 1234;
        full.dir_count = 2;
        full.start_time -= std::time::Duration::from_secs(12);
        let stats = StatisticConsumer {
            stats: StatsKind::Full(full),
            progress_bar: ProgressBar::new(),
            callback_url: None,
            generation_commit_result: None,
            migration: None,
            pb_handle: None,
            scan_snapshot: None,
            callback: Default::default(),
        };
        let manager = ConsumerManager {
            database_consumer: None,
            stats_consumer: Some(Arc::new(Mutex::new(stats))),
            callback_guard: None,
            notification_database: None,
            copy_pipeline_prepared: false,
            copy_database_execution: None,
        };
        let mut json = manager.task_statistics().statistics_checkpoint().await?;
        assert!(
            !json.contains("redacted"),
            "runtime command must not enter durable statistics"
        );
        manager
            .task_statistics()
            .restore_statistics(&mut json, &Default::default())
            .await?;
        let restored = manager
            .stats_consumer
            .as_ref()
            .ok_or_else(|| AppError::ConfigError("fixture".into()))?
            .lock()
            .await;
        let report = restored.to_report(true);
        assert!(report.elapsed_secs >= 12.0);
        assert!(matches!(
            report.detail,
            ProgressDetail::Full {
                scanned_files: 7,
                scanned_dirs: 2,
                total_bytes: 1234,
                ..
            }
        ));
        Ok(())
    }
}

#[cfg(test)]
#[path = "purge_reporting_tests.rs"]
mod purge_reporting_tests;
