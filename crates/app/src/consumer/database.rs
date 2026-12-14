// 标准库
use std::sync::Arc;
use task_model::ObservedEntryExt;
use task_model::observation::ObservedItem;

// 外部crate
use data_mover::model::ObservedEntry;
use db::ClickHouseDatabase;
use db::error::DatabaseError;
use task_model::{CopyCompletion, CopyReadiness, StorageEntryMessage};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, error, info, info_span, trace};

// 内部模块
use super::batch::PathBatch;
use crate::config::{ConsumerConfig, JobType};
use crate::error::Result;
use crate::job_execution::CopyDatabaseExecution;

mod execution;
use execution::ConsumerExecution;
#[cfg(test)]
#[path = "database/recovery_real_tests.rs"]
mod recovery_real_tests;

#[derive(Default)]
struct DatabaseFailures {
    count: usize,
    source: Option<DatabaseError>,
}

impl DatabaseFailures {
    fn record(&mut self, count: usize, source: DatabaseError) {
        self.count += count;
        self.source.get_or_insert(source);
    }
    fn count(&self) -> usize {
        self.count
    }
}

fn database_consumer_result(failures: DatabaseFailures) -> Result<()> {
    match failures.source {
        Some(error) => Err(error.into()),
        None => Ok(()),
    }
}

/// 数据库消费者 - 将扫描结果异步存储到数据库的组件
///
/// 该组件负责接收扫描结果，将其转换为数据库记录，并批量插入到数据库中
#[derive(Clone)]
pub struct DatabaseConsumer {
    /// 数据库实例引用
    db: ClickHouseDatabase,
    /// 批量插入的大小阈值
    batch_size: u32,
    job_type: JobType,
    cancel: CancellationToken,
    shared_execution: Option<CopyDatabaseExecution>,
}

impl DatabaseConsumer {
    /// 启动数据库消费者任务
    ///
    /// 该方法会创建一个异步任务，持续从通道接收者中获取消息，并将其处理后存储到数据库。
    /// 当所有发送端被丢弃时，`recv()` 返回 None，任务刷新剩余批次后退出。
    ///
    /// # 参数
    /// * `receiver` - mpsc 通道接收者，用于接收存储条目消息
    ///
    /// # 返回值
    /// 返回一个异步任务的句柄，该任务负责处理和存储扫描结果
    pub(crate) async fn start(
        &mut self, mut receiver: mpsc::Receiver<StorageEntryMessage>,
    ) -> Result<tokio::task::JoinHandle<Result<()>>> {
        // 获取数据库引用和批量大小的克隆
        let mut db = self.db.clone();
        let batch_size = self.batch_size;
        let job_type = self.job_type.clone();
        let execution = ConsumerExecution::prepare(
            &mut db,
            matches!(job_type, JobType::Copy | JobType::IncrementalCopy),
            self.cancel.clone(),
            self.shared_execution.clone(),
        )?;
        debug!("[DatabaseConsumer] Starting consumer with batch size: {}", batch_size);

        let span = info_span!("consumer", kind = "database");
        let handle = tokio::spawn(
            async move {
                let work = async {
                    // 三类事实各自按条数和路径字节冲刷，避免按最大批量提前分配。
                    let mut current_message_batch = PathBatch::new(batch_size as usize);
                    let mut current_insert_entry_batch = PathBatch::new(batch_size as usize);
                    let mut current_delete_entry_batch = PathBatch::new(batch_size as usize);
                    let mut processed_count = 0;
                    let mut processed_errors = DatabaseFailures::default();

                    while let Some(message) = execution.receive(&mut receiver).await? {
                        match message {
                            StorageEntryMessage::Scanned(entry) => {
                                trace!(path = %entry.get_relative_path().display(), "db: scanned");
                                // 全量扫描场景：将扫描到的条目插入基础表
                                // 其他场景（如增量扫描）Scanned 仅用于统计，无需入库
                                if job_type == JobType::Scan {
                                    for item in ObservedItem::all(&entry) {
                                        DatabaseConsumer::batch_insert_base_record(
                                            &db,
                                            &item,
                                            &mut current_insert_entry_batch,
                                            &mut processed_errors,
                                        )
                                        .await;
                                    }
                                }
                            }
                            StorageEntryMessage::CopyItemCompleted { completion, change } => {
                                if job_type != JobType::Copy && completion.readiness == CopyReadiness::Ready {
                                    Self::batch_insert_incremental_record(
                                        &db,
                                        &change.message(completion.item.clone()),
                                        &mut current_message_batch,
                                        &mut processed_errors,
                                    )
                                    .await;
                                }
                                Self::batch_insert_copy_completion(
                                    &db,
                                    completion,
                                    &mut current_insert_entry_batch,
                                    &mut processed_errors,
                                )
                                .await;
                            }
                            StorageEntryMessage::New(entry) => {
                                trace!(path = %entry.get_relative_path().display(), "db: new entry");

                                // 全量拷贝(Copy)和增量拷贝(IncrementalCopy)都需要插入基础表；
                                // 增量扫描(IncrementalScan)无需插入基础表（临时表导入主表时已处理）。
                                if job_type == JobType::Copy || job_type == JobType::IncrementalCopy {
                                    DatabaseConsumer::batch_insert_base_record(
                                        &db,
                                        &entry,
                                        &mut current_insert_entry_batch,
                                        &mut processed_errors,
                                    )
                                    .await;
                                }

                                // 全量拷贝(Copy)只需入基础表，不需要增量记录。
                                if job_type != JobType::Copy {
                                    DatabaseConsumer::batch_insert_incremental_record(
                                        &db,
                                        &StorageEntryMessage::New(entry),
                                        &mut current_message_batch,
                                        &mut processed_errors,
                                    )
                                    .await;
                                }
                            }
                            StorageEntryMessage::Changed { entry, kind } => {
                                trace!(path = %entry.get_relative_path().display(), kind = %kind, "db: changed entry");

                                // 只有在增量拷贝场景才需要更新数据库里的记录
                                // 在增量扫描场景是不需要更新记录的,是因为在临时表导入主表时就已经更新了。
                                if job_type == JobType::IncrementalCopy {
                                    DatabaseConsumer::batch_insert_base_record(
                                        &db,
                                        &entry,
                                        &mut current_insert_entry_batch,
                                        &mut processed_errors,
                                    )
                                    .await;
                                }

                                DatabaseConsumer::batch_insert_incremental_record(
                                    &db,
                                    &StorageEntryMessage::Changed { entry, kind },
                                    &mut current_message_batch,
                                    &mut processed_errors,
                                )
                                .await;
                            }
                            ref detail @ (StorageEntryMessage::Renamed((ref from_entry, ref to_entry))
                            | StorageEntryMessage::CopyRenameRecovered((ref from_entry, ref to_entry))) => {
                                trace!("[DatabaseConsumer] Renaming entry {:?} to {:?}", from_entry, to_entry);
                                // 在增量拷贝和增量扫描场景均需要更新数据库里的记录
                                DatabaseConsumer::batch_insert_base_record(
                                    &db,
                                    &Arc::clone(to_entry).into(),
                                    &mut current_insert_entry_batch,
                                    &mut processed_errors,
                                )
                                .await;

                                DatabaseConsumer::batch_delete_base_record(
                                    &db,
                                    from_entry,
                                    &mut current_delete_entry_batch,
                                    &mut processed_errors,
                                )
                                .await;

                                DatabaseConsumer::batch_insert_incremental_record(
                                    &db,
                                    detail,
                                    &mut current_message_batch,
                                    &mut processed_errors,
                                )
                                .await;
                            }
                            StorageEntryMessage::Deleted(entry) => {
                                trace!(path = %entry.get_relative_path().display(), "db: deleted entry");
                                // 在增量拷贝和增量扫描场景均需要删除数据库里的记录
                                DatabaseConsumer::batch_delete_base_record(
                                    &db,
                                    &entry,
                                    &mut current_delete_entry_batch,
                                    &mut processed_errors,
                                )
                                .await;

                                DatabaseConsumer::batch_insert_incremental_record(
                                    &db,
                                    &StorageEntryMessage::Deleted(entry),
                                    &mut current_message_batch,
                                    &mut processed_errors,
                                )
                                .await;
                            }
                            ref detail @ (StorageEntryMessage::CopyChangeFailed { .. }
                            | StorageEntryMessage::CopyRenameFailed { .. }) => {
                                Self::batch_insert_incremental_record(
                                    &db,
                                    detail,
                                    &mut current_message_batch,
                                    &mut processed_errors,
                                )
                                .await;
                            }
                            ref detail @ StorageEntryMessage::TargetDeletion { ref entry, outcome, .. } => {
                                if outcome.confirms_absence() {
                                    Self::batch_delete_base_record(
                                        &db,
                                        entry,
                                        &mut current_delete_entry_batch,
                                        &mut processed_errors,
                                    )
                                    .await;
                                }
                                Self::batch_insert_incremental_record(
                                    &db,
                                    detail,
                                    &mut current_message_batch,
                                    &mut processed_errors,
                                )
                                .await;
                            }
                            StorageEntryMessage::IntegrityChecked { .. }
                            | StorageEntryMessage::Packaged(_)
                            | StorageEntryMessage::CopyEntryCompleted { .. }
                            | StorageEntryMessage::CopyEntryBoundary(_)
                            | StorageEntryMessage::CopyEntryDeltaCompleted { .. } => {
                                // 完整性检查/Packaged 操作，不做数据库操作
                            }
                            StorageEntryMessage::TarManifest {
                                ref tar_path,
                                ref entries,
                            } => {
                                trace!("[DatabaseConsumer] Received TarManifest for: {}", tar_path);
                                if let Err(e) = db.batch_insert_tar_manifest(tar_path, entries).await {
                                    error!(
                                        "[DatabaseConsumer] Failed to insert tar manifest for {}: {}",
                                        tar_path, e
                                    );
                                    processed_errors.record(1, e);
                                }
                            }
                            StorageEntryMessage::Error {
                                ref path, ref reason, ..
                            } => {
                                trace!(
                                    path = %path.display(),
                                    reason = %reason,
                                    "db: error entry, skipping"
                                );
                            }
                            StorageEntryMessage::VersionMetadataChanged { .. }
                            | StorageEntryMessage::CopyVersionFailed { .. }
                            | StorageEntryMessage::CopySkipped { .. }
                            | StorageEntryMessage::TargetPreserved { .. }
                            | StorageEntryMessage::Diagnostic { .. } => {}
                        }

                        processed_count += 1;
                        // 允许缺失事实不等于允许脱库继续运行；最终失败后关闭必需消费者。
                        if execution.stops_on_failure() && processed_errors.count() != 0 {
                            return database_consumer_result(processed_errors);
                        }
                    }

                    // 通道已关闭，刷新所有剩余批次
                    info!("[DatabaseConsumer] Channel closed, flushing remaining batches...");
                    if !current_insert_entry_batch.rows().is_empty() {
                        debug!(
                            "[DatabaseConsumer] Flushing {} remaining base insertion records",
                            current_insert_entry_batch.rows().len()
                        );
                        DatabaseConsumer::flush_completions(
                            &db,
                            &mut current_insert_entry_batch,
                            &mut processed_errors,
                        )
                        .await;
                        if execution.stops_on_failure() && processed_errors.count() != 0 {
                            return database_consumer_result(processed_errors);
                        }
                    }
                    if !current_delete_entry_batch.rows().is_empty() {
                        debug!(
                            "[DatabaseConsumer] Flushing {} remaining base deletion records",
                            current_delete_entry_batch.rows().len()
                        );
                        DatabaseConsumer::flush_deletions(&db, &mut current_delete_entry_batch, &mut processed_errors)
                            .await;
                        if execution.stops_on_failure() && processed_errors.count() != 0 {
                            return database_consumer_result(processed_errors);
                        }
                    }
                    if !current_message_batch.rows().is_empty() {
                        debug!(
                            "[DatabaseConsumer] Flushing {} remaining incremental records",
                            current_message_batch.rows().len()
                        );
                        DatabaseConsumer::flush_events(&db, &mut current_message_batch, &mut processed_errors).await;
                    }

                    info!(
                        "[DatabaseConsumer] Consumer task completed, total processed: {}, processed error: {}",
                        processed_count,
                        processed_errors.count()
                    );
                    database_consumer_result(processed_errors)
                };
                execution.run(work).await
            }
            .instrument(span),
        );

        info!("[DatabaseConsumer] Consumer task started successfully");
        Ok(handle)
    }
}

impl DatabaseConsumer {
    pub(crate) fn with_shared_execution(mut self, execution: Option<CopyDatabaseExecution>) -> Self {
        self.shared_execution = execution;
        self
    }

    /// 将复制事实消费者接入任务取消；最终通知继续使用独立目录连接。
    #[must_use]
    #[cfg(test)]
    pub fn with_cancellation(mut self, cancel: CancellationToken) -> Self {
        self.cancel = cancel;
        self
    }

    /// 创建数据库消费者实例
    ///
    /// 根据提供的配置初始化数据库连接并创建消费者实例
    ///
    /// # 参数
    /// * `config` - 消费者配置，包含数据库连接信息和批量大小
    ///
    /// # 返回值
    /// 返回初始化后的数据库消费者实例
    pub async fn connect(config: &ConsumerConfig) -> Result<Self> {
        // 从配置中提取job_id（作为引用使用）
        let job_id = &config.job_id;

        info!("[DatabaseConsumer] Initializing database for job: {}", job_id);
        debug!(
            "[DatabaseConsumer] Database config: batch_size={}, enabled={}",
            config.db_config.batch_size, config.db_config.enabled
        );

        if !config.db_config.enabled {
            return Err(DatabaseError::DatabaseDisabledError().into());
        }
        let database: ClickHouseDatabase = ClickHouseDatabase::connect(&config.db_config.clickhouse, job_id).await?;
        Self::with_database(config, database).await
    }

    pub(crate) fn database(&self) -> &ClickHouseDatabase {
        &self.db
    }

    /// Attach the task-owned catalogue so its generation and write coordination are shared.
    pub(crate) async fn with_database(config: &ConsumerConfig, database: ClickHouseDatabase) -> Result<Self> {
        if matches!(config.job_type, JobType::Scan | JobType::Copy) {
            database.initialize().await?;
        }
        if matches!(config.job_type, JobType::Copy | JobType::IncrementalCopy) {
            database.create_tar_manifest_table().await?;
        }

        Ok(Self {
            db: database,
            batch_size: config.db_config.batch_size,
            job_type: config.job_type.clone(),
            cancel: CancellationToken::new(),
            shared_execution: None,
        })
    }

    async fn batch_insert_base_record(
        database: &ClickHouseDatabase, entry: &ObservedItem, batch: &mut PathBatch<CopyCompletion>,
        failures: &mut DatabaseFailures,
    ) {
        Self::batch_insert_copy_completion(database, entry.clone().into(), batch, failures).await;
    }

    async fn batch_insert_copy_completion(
        database: &ClickHouseDatabase, completion: CopyCompletion, batch: &mut PathBatch<CopyCompletion>,
        failures: &mut DatabaseFailures,
    ) {
        let bytes = completion.item.entry.path().as_str().len();
        if batch.push(completion, bytes) {
            Self::flush_completions(database, batch, failures).await;
        }
    }

    async fn batch_delete_base_record(
        database: &ClickHouseDatabase, entry: &Arc<ObservedEntry>, batch: &mut PathBatch<String>,
        failures: &mut DatabaseFailures,
    ) {
        let path = entry.path().as_str();
        if batch.push(path.to_owned(), path.len()) {
            Self::flush_deletions(database, batch, failures).await;
        }
    }

    async fn batch_insert_incremental_record(
        database: &ClickHouseDatabase, message: &StorageEntryMessage, batch: &mut PathBatch<StorageEntryMessage>,
        failures: &mut DatabaseFailures,
    ) {
        let bytes = match message {
            StorageEntryMessage::New(item)
            | StorageEntryMessage::Changed { entry: item, .. }
            | StorageEntryMessage::CopyChangeFailed { entry: item, .. } => item.entry.path().as_str().len(),
            StorageEntryMessage::Deleted(entry) | StorageEntryMessage::TargetDeletion { entry, .. } => {
                entry.path().as_str().len()
            }
            StorageEntryMessage::Renamed((from, to))
            | StorageEntryMessage::CopyRenameRecovered((from, to))
            | StorageEntryMessage::CopyRenameFailed { from, to, .. } => {
                from.path().as_str().len().saturating_add(to.path().as_str().len())
            }
            _ => 0,
        };
        if batch.push(message.clone(), bytes) {
            Self::flush_events(database, batch, failures).await;
        }
    }

    async fn flush_completions(
        database: &ClickHouseDatabase, batch: &mut PathBatch<CopyCompletion>, failures: &mut DatabaseFailures,
    ) {
        let result = database.batch_insert_copy_completions(batch.rows()).await;
        Self::finish_batch(batch, failures, result);
    }

    async fn flush_deletions(
        database: &ClickHouseDatabase, batch: &mut PathBatch<String>, failures: &mut DatabaseFailures,
    ) {
        let result = database.batch_delete_base_record(batch.rows()).await;
        Self::finish_batch(batch, failures, result);
    }

    async fn flush_events(
        database: &ClickHouseDatabase, batch: &mut PathBatch<StorageEntryMessage>, failures: &mut DatabaseFailures,
    ) {
        let result = database.batch_insert_incremental_record(batch.rows()).await;
        Self::finish_batch(batch, failures, result);
    }

    fn finish_batch<T>(
        batch: &mut PathBatch<T>, failures: &mut DatabaseFailures, result: std::result::Result<(), DatabaseError>,
    ) {
        let records = batch.rows().len();
        if let Err(error) = result {
            error!(records, %error, "Database consumer batch failed");
            failures.record(records, error);
        } else {
            debug!(records, "Database consumer batch acknowledged");
        }
        batch.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::{DatabaseFailures, database_consumer_result};
    use crate::error::AppError;
    use db::DatabaseError;

    #[test]
    fn database_consumer_returns_the_first_typed_error_after_draining_failures() {
        assert!(database_consumer_result(DatabaseFailures::default()).is_ok());
        let mut failures = DatabaseFailures::default();
        failures.record(2, DatabaseError::QueryError("first durable flush failed".into()));
        failures.record(1, DatabaseError::ConnectionError("later failure".into()));
        assert_eq!(failures.count(), 3);
        assert!(
            matches!(database_consumer_result(failures), Err(AppError::DatabaseError(DatabaseError::QueryError(message))) if message=="first durable flush failed")
        );
    }
}
