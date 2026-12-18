//! Web 任务执行用例。负责准入、执行记录、取消、工作线程和终态收尾。
use app::clear_task;
use app::error::{AppError, StorageError};
use app::scan::{ScanStartup, ScanStep, ScanType, ScanUpdate};
use dashmap::{DashMap, mapref::entry::Entry};
use db::cleanup::Cleanup;
use std::{sync::Arc, time::Duration};
use tokio::runtime::Builder;
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::task::spawn_blocking;
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

use crate::domain::endpoint::Endpoint;
use crate::domain::execution::{ExecutionType, TaskExecution};
use crate::domain::repository::{
    ConfigRepository, EndpointRepository, ExecutionRepository, PathRepository, TaskRepository,
};
use crate::domain::storage_failure::StorageFailureDetail;
use crate::domain::task::{MigrationTask, TaskStatus, TaskType};
use crate::error::{Result, WebError};
use crate::infrastructure::clickhouse_config::{database_location, execution_config, preflight_binding};
use crate::infrastructure::db::sanitize_job_id;
use crate::infrastructure::task_adapter::TaskRun;

/// 最大并发任务数。`app::scan`/`sync` 内部使用了非 `Send` 的 `dyn Consumer`，
/// 每个任务需要独立线程+独立 runtime，因此必须限制并发数以控制资源消耗。
const MAX_CONCURRENT_TASKS: usize = 8;

/// 每个任务在执行线程退出前独占运行槽。
pub struct TaskRunner {
    task_repo: Arc<dyn TaskRepository>,
    endpoint_repo: Arc<dyn EndpointRepository>,
    path_repo: Arc<dyn PathRepository>,
    execution_repo: Arc<dyn ExecutionRepository>,
    config_repo: Arc<dyn ConfigRepository>,
    active_tasks: Arc<DashMap<String, Option<CancellationToken>>>,
    concurrency_limit: Arc<Semaphore>,
}

pub(super) struct TaskStorage {
    source: ResolvedEndpoint,
    destination: Option<ResolvedEndpoint>,
}

struct ResolvedEndpoint {
    endpoint: Endpoint,
    sub_path: Option<String>,
}

impl ResolvedEndpoint {
    fn storage_url(&self) -> String {
        self.endpoint.to_storage_url(self.sub_path.as_deref())
    }
}

pub(super) struct TaskGuard {
    task_id: String,
    tasks: Arc<DashMap<String, Option<CancellationToken>>>,
}
impl Drop for TaskGuard {
    fn drop(&mut self) {
        self.tasks.remove(&self.task_id);
    }
}

/// `SQLite` 留在 Web runtime。工作线程持有作业租约，等待写回后才进入下一阶段。
async fn confirm_scan_update(repo: &dyn ExecutionRepository, task_id: &str, execution_id: &str, update: ScanUpdate) {
    let result = match update.step {
        ScanStep::ResetCleared => repo.confirm_scan_reset(task_id, execution_id).await,
        ScanStep::Plan(mode) => {
            let mode = match mode {
                ScanType::Full => ExecutionType::Full,
                ScanType::Incremental => ExecutionType::Incremental,
            };
            repo.record_plan(execution_id, mode).await
        }
    };
    let _ = update
        .confirm
        .send(result.map_err(|error| AppError::ScanStartupWrite(Box::new(error))));
}

fn task_outcome(result: &Result<()>, cancel: &CancellationToken) -> (TaskStatus, Option<String>) {
    match result {
        Ok(()) => (TaskStatus::Completed, None),
        Err(WebError::AppError(error)) if error.is_user_cancellation(cancel.is_cancelled()) => {
            (TaskStatus::Cancelled, None)
        }
        Err(error) => (TaskStatus::Failed, Some(error.to_string())),
    }
}

/// 两份记录共用一次状态转换，回调负责写入统计。
async fn finish_task(
    execution_repo: &dyn ExecutionRepository, task_id: &str, execution_id: &str, result: &Result<()>,
    cancel_token: &CancellationToken,
) {
    let (final_status, error_msg) = task_outcome(result, cancel_token);
    let storage_error = if final_status == TaskStatus::Failed {
        match result {
            Err(WebError::AppError(error)) => match error.storage_error() {
                Some(StorageError::RemoteScan(failure)) => Some(StorageFailureDetail::from(failure.as_ref())),
                _ => None,
            },
            _ => None,
        }
    } else {
        None
    };
    if let Some(message) = &error_msg {
        error!("Task {task_id} failed: {message}");
    }

    if let Err(e) = execution_repo
        .finish(
            task_id,
            execution_id,
            final_status,
            error_msg.as_deref(),
            storage_error.as_ref(),
        )
        .await
    {
        error!("Failed to finish task {task_id} execution {execution_id}: {e}");
    }
}

impl TaskRunner {
    pub fn new(
        task_repo: Arc<dyn TaskRepository>, endpoint_repo: Arc<dyn EndpointRepository>,
        path_repo: Arc<dyn PathRepository>, execution_repo: Arc<dyn ExecutionRepository>,
        config_repo: Arc<dyn ConfigRepository>,
    ) -> Self {
        Self {
            task_repo,
            endpoint_repo,
            path_repo,
            execution_repo,
            config_repo,
            active_tasks: Arc::new(DashMap::new()),
            concurrency_limit: Arc::new(Semaphore::new(MAX_CONCURRENT_TASKS)),
        }
    }

    /// 在读取任务配置之前占用，避免编辑、启动和删除使用不同版本的重置意图。
    pub(super) fn reserve_task(
        &self, id: &str, operation: &str, cancel: Option<CancellationToken>,
    ) -> Result<TaskGuard> {
        match self.active_tasks.entry(id.to_owned()) {
            Entry::Vacant(slot) => {
                slot.insert(cancel);
            }
            Entry::Occupied(_) => {
                return Err(WebError::InvalidTaskState {
                    status: "task is busy".into(),
                    operation: operation.into(),
                });
            }
        }
        Ok(TaskGuard {
            task_id: id.to_owned(),
            tasks: self.active_tasks.clone(),
        })
    }

    pub async fn start_task(&self, id: &str) -> Result<String> {
        let cancel_token = CancellationToken::new();
        let task_guard = self.reserve_task(id, "start", Some(cancel_token.clone()))?;
        let task = self
            .task_repo
            .find_by_id(id)
            .await?
            .ok_or_else(|| WebError::TaskNotFound(id.to_owned()))?;
        if !task.status.can_start() {
            return Err(WebError::InvalidTaskState {
                status: task.status.to_string(),
                operation: "start".to_string(),
            });
        }

        // 检查并发限制：在创建执行记录前获取许可
        let permit = self.concurrency_limit.clone().try_acquire_owned().map_err(|_| {
            WebError::ValidationError(format!(
                "已达最大并发任务数 ({MAX_CONCURRENT_TASKS})，请等待其他任务完成后重试"
            ))
        })?;

        let TaskStorage { source, destination } = self.resolve_storage(&task).await?;

        let job_id = sanitize_job_id(&task.id);
        let job_dir = format!("jobs/{job_id}");
        let config = execution_config(self.config_repo.as_ref()).await?;
        if task.started_at.is_none() {
            preflight_binding(
                &config.database.clickhouse,
                &job_id,
                task.task_type == TaskType::Scan,
                &cancel_token,
            )
            .await?;
        }
        if cancel_token.is_cancelled() {
            return Err(AppError::ObservationScanCancelled.into());
        }
        let execution_type = (task.task_type == TaskType::IntegrityCheck).then_some(ExecutionType::Full);
        let execution = TaskExecution::start(&task, execution_type);
        let location = database_location(&config.database.clickhouse)?;
        let (receipt, started) = oneshot::channel();
        let task_id = task.id.clone();
        let execution_id = execution.id.clone();
        let task_for_run = task;

        let source_url = source.storage_url();
        let dest_url = destination.as_ref().map(ResolvedEndpoint::storage_url);

        let execution_repo = self.execution_repo.clone();

        // 外层持有运行槽并负责写回，独立 runtime 创建失败或执行线程 panic 也会收尾。
        tokio::spawn(async move {
            let _permit = permit;
            let _task_guard = task_guard;
            // COMMIT 交给 SQLite 后，HTTP 断开不能让已提交的执行丢失运行槽和取消令牌。
            let reset = match execution_repo
                .start(
                    &execution,
                    &location,
                    source.endpoint.updated_at,
                    destination.as_ref().map(|dest| dest.endpoint.updated_at),
                )
                .await
            {
                Ok(reset) => reset,
                Err(error) => {
                    let _ = receipt.send(Err(error));
                    return;
                }
            };
            let _ = receipt.send(Ok(execution.id));
            let worker_id = execution_id.clone();
            let worker_cancel = cancel_token.child_token();
            let (plan, chosen) = oneshot::channel();
            let (updates, mut receipts) = mpsc::channel(1);
            let scan_startup = (task_for_run.task_type == TaskType::Scan).then_some(ScanStartup { reset, updates });
            // block_on 在调用线程轮询非 Send 的任务。扫描批次和取消作用域在调试构建中
            // 可超过 Tokio 阻塞池的默认栈，只为持有运行槽的任务分配独立执行栈。
            let worker = std::thread::Builder::new()
                .name("web-task".into())
                .stack_size(8 * 1024 * 1024)
                .spawn(move || -> Result<()> {
                    let rt = Builder::new_multi_thread().enable_all().build()?;
                    rt.block_on(async move {
                        if worker_cancel.is_cancelled() {
                            return Err(AppError::ObservationScanCancelled.into());
                        }
                        Box::pin(
                            TaskRun {
                                scan_startup,
                                plan,
                                task: &task_for_run,
                                execution_id: &worker_id,
                                job_id: &job_id,
                                job_dir: &job_dir,
                                source_url: &source_url,
                                dest_url: dest_url.as_deref(),
                            }
                            .execute(worker_cancel, config),
                        )
                        .await
                    })
                });
            while let Some(update) = receipts.recv().await {
                confirm_scan_update(execution_repo.as_ref(), &task_id, &execution_id, update).await;
            }
            if let Ok(mode) = chosen.await
                && let Err(error) = execution_repo.record_plan(&execution_id, mode.into()).await
            {
                error!(%error, %execution_id, "Failed to record migration plan");
            }
            let result = match worker {
                Ok(handle) => spawn_blocking(move || match handle.join() {
                    Ok(result) => result,
                    Err(panic) => std::panic::resume_unwind(panic),
                })
                .await
                .unwrap_or_else(|error| Err(AppError::from(error).into())),
                Err(error) => Err(error.into()),
            };
            finish_task(execution_repo.as_ref(), &task_id, &execution_id, &result, &cancel_token).await;
        });

        started.await.map_err(std::io::Error::other)?
    }

    /// 取消正在运行的任务
    pub fn cancel_task(&self, task_id: &str) -> Result<()> {
        if let Some(entry) = self.active_tasks.get(task_id)
            && let Some(token) = entry.value()
        {
            token.cancel();
            info!("Task {task_id} cancellation requested");
            Ok(())
        } else {
            Err(WebError::InvalidTaskState {
                status: "not running".to_string(),
                operation: "cancel".to_string(),
            })
        }
    }

    /// 运行槽与数据库租约覆盖清表、本地清理和历史删除。任一阶段失败保留任务以便重试。
    pub(super) async fn delete_task(&self, task: &MigrationTask) -> Result<()> {
        // 尚未启动的任务没有外部状态，即使未配置 ClickHouse 也可以删除。
        if task.started_at.is_none() {
            return self.task_repo.delete(&task.id).await;
        }
        let job_id = sanitize_job_id(&task.id);
        let job_dir = format!("jobs/{job_id}");
        let config = execution_config(self.config_repo.as_ref()).await?;
        self.execution_repo
            .begin_delete(&task.id, &database_location(&config.database.clickhouse)?)
            .await?;
        let scope = match task.task_type {
            TaskType::Scan => Cleanup::Scan,
            TaskType::Sync => Cleanup::Sync,
            TaskType::IntegrityCheck => Cleanup::IntegrityCheck,
        };
        let cleanup = clear_task(&job_id, &job_dir, &config.database, scope).await?;
        cleanup.clear_local_files().await?;
        // 通过外键在同一条 SQLite 语句中级联删除历史和日志。
        self.task_repo.delete(&task.id).await
    }

    pub async fn pause_all_and_wait(&self) {
        for token in self.active_tasks.iter() {
            if let Some(token) = token.value() {
                token.cancel();
            }
        }
        if timeout(Duration::from_secs(60), async {
            while !self.active_tasks.is_empty() {
                sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .is_err()
        {
            error!("Task shutdown timed out; persisted scan checkpoints remain resumable");
        }
    }

    /// 检查任务是否正在运行
    pub fn is_running(&self, task_id: &str) -> bool {
        self.active_tasks.get(task_id).is_some_and(|entry| entry.is_some())
    }

    /// 保存时校验完整配置，启动时重新解析并直接使用已校验的端点和路径。
    pub(super) async fn resolve_storage(&self, task: &MigrationTask) -> Result<TaskStorage> {
        let source = self
            .resolve_endpoint(&task.source_endpoint_id, task.source_path_id.as_deref())
            .await?;
        let destination = match (&task.dest_endpoint_id, &task.dest_path_id) {
            (None, None) if task.task_type == TaskType::Scan => None,
            (None, _) => return Err(WebError::ValidationError("Destination endpoint is required".into())),
            (Some(endpoint_id), path_id) => Some(self.resolve_endpoint(endpoint_id, path_id.as_deref()).await?),
        };
        Ok(TaskStorage { source, destination })
    }

    async fn resolve_endpoint(&self, id: &str, path_id: Option<&str>) -> Result<ResolvedEndpoint> {
        let endpoint = self
            .endpoint_repo
            .find_by_id(id)
            .await?
            .ok_or_else(|| WebError::EndpointNotFound(id.to_string()))?;
        let sub_path = if let Some(path_id) = path_id {
            let path = self
                .path_repo
                .find_by_id(path_id)
                .await?
                .ok_or_else(|| WebError::PathNotFound(path_id.to_string()))?;
            if !path.belongs_to(&endpoint) {
                return Err(WebError::ValidationError("子路径不属于所选端点，请检查任务配置".into()));
            }
            Some(path.sub_path)
        } else {
            None
        };
        Ok(ResolvedEndpoint { endpoint, sub_path })
    }
}

#[cfg(test)]
mod resume_tests {
    use super::*;
    use db::DatabaseError;

    #[test]
    fn cancellation_requires_an_execution_result_and_does_not_replace_success() {
        let token = CancellationToken::new();
        token.cancel();
        assert_eq!(task_outcome(&Ok(()), &token).0, TaskStatus::Completed);
        let failure = Err(WebError::ValidationError("invalid".into()));
        assert_eq!(task_outcome(&failure, &token).0, TaskStatus::Failed);
        for error in [AppError::ObservationScanCancelled, StorageError::Cancelled.into()] {
            let stopped = Err(WebError::AppError(error));
            assert_eq!(task_outcome(&stopped, &token).0, TaskStatus::Cancelled);
            assert_eq!(task_outcome(&stopped, &CancellationToken::new()).0, TaskStatus::Failed);
        }
    }

    #[test]
    fn cancellation_request_does_not_mask_a_database_outage() {
        let token = CancellationToken::new();
        token.cancel();
        let error = DatabaseError::ScanDatabaseUnavailable {
            recovery_window: Duration::from_secs(3),
            source: Arc::new(DatabaseError::ClusterProbeIncomplete),
            termination: None,
        };
        let result = Err(WebError::from(AppError::from(error)));
        let (status, detail) = task_outcome(&result, &token);
        assert_eq!(status, TaskStatus::Failed);
        assert!(detail.is_some_and(|value| value.contains("ClickHouse unavailable")));
    }

    #[test]
    fn active_slot_is_shared_until_the_worker_finishes_draining() {
        let tasks = Arc::new(DashMap::new());
        let token = CancellationToken::new();
        tasks.insert("scan".into(), Some(token.clone()));
        let guard = TaskGuard {
            task_id: "scan".into(),
            tasks: tasks.clone(),
        };
        token.cancel();
        assert!(tasks.contains_key("scan"));
        drop(guard);
        assert!(!tasks.contains_key("scan"));
    }
}

#[cfg(test)]
mod scan_startup_tests;
