//! Web 任务执行用例。负责准入、执行记录、取消、工作线程和终态收尾。
use app::error::{AppError, StorageError};
use app::scan::{clear_scan, scan_execution_is_incremental};
use dashmap::{DashMap, mapref::entry::Entry};
use std::{fs::remove_dir_all, io::ErrorKind, sync::Arc, time::Duration};
use tokio::runtime::Builder;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};
use tokio::task::spawn_blocking;
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

use crate::domain::endpoint::Endpoint;
use crate::domain::execution::{ExecutionType, TaskExecution};
use crate::domain::path::MigrationPath;
use crate::domain::repository::{
    ConfigRepository, EndpointRepository, ExecutionRepository, PathRepository, TaskRepository,
};
use crate::domain::storage_failure::StorageFailureDetail;
use crate::domain::task::{MigrationTask, TaskStatus, TaskType};
use crate::error::{Result, WebError};
use crate::infrastructure::clickhouse_config::execution_config;
use crate::infrastructure::db::sanitize_job_id;
use crate::infrastructure::task_adapter::TaskRun;
use utils::app_config::DatabaseConfig;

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
    running_tasks: Arc<DashMap<String, CancellationToken>>,
    concurrency_limit: Arc<Semaphore>,
}

struct RunningTaskGuard {
    task_id: String,
    tasks: Arc<DashMap<String, CancellationToken>>,
}
impl Drop for RunningTaskGuard {
    fn drop(&mut self) {
        self.tasks.remove(&self.task_id);
    }
}

fn task_outcome(result: &Result<()>, cancel: &CancellationToken) -> (TaskStatus, Option<String>) {
    if cancel.is_cancelled()
        && let Err(WebError::AppError(error)) = result
    {
        match error {
            AppError::ObservationScanCancelled => return (TaskStatus::Cancelled, None),
            AppError::DatabaseError(cause) if cause.is_confirmed_scan_cancellation() => {
                return (TaskStatus::Cancelled, None);
            }
            // 取消时仍保留在途数据库请求的未知结果。
            AppError::DatabaseError(_) | AppError::ScanStorageAndDatabaseFailure { .. } => {
                return (TaskStatus::Cancelled, Some(error.to_string()));
            }
            AppError::CopyExecutionStopped { source } if matches!(source.as_ref(), AppError::DatabaseError(cause) if cause.is_confirmed_scan_cancellation()) =>
            {
                return (TaskStatus::Cancelled, None);
            }
            AppError::StorageError(cause) if cause.is_cancelled() => return (TaskStatus::Cancelled, None),
            AppError::CopyExecutionStopped { source }
                if source.storage_error().is_some_and(StorageError::is_cancelled) =>
            {
                return (TaskStatus::Cancelled, None);
            }
            _ => {}
        }
    }
    match result {
        Ok(()) => (TaskStatus::Completed, None),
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
            running_tasks: Arc::new(DashMap::new()),
            concurrency_limit: Arc::new(Semaphore::new(MAX_CONCURRENT_TASKS)),
        }
    }

    fn reserve_slot(
        &self, task: &MigrationTask,
    ) -> Result<(CancellationToken, RunningTaskGuard, OwnedSemaphorePermit)> {
        let cancel_token = CancellationToken::new();
        match self.running_tasks.entry(task.id.clone()) {
            Entry::Vacant(slot) => {
                slot.insert(cancel_token.clone());
            }
            Entry::Occupied(_) => {
                return Err(WebError::InvalidTaskState {
                    status: "running or saving checkpoint".into(),
                    operation: "start".into(),
                });
            }
        }
        let task_guard = RunningTaskGuard {
            task_id: task.id.clone(),
            tasks: self.running_tasks.clone(),
        };

        // 检查并发限制：在创建执行记录前获取许可
        let permit = self.concurrency_limit.clone().try_acquire_owned().map_err(|_| {
            WebError::ValidationError(format!(
                "已达最大并发任务数 ({MAX_CONCURRENT_TASKS})，请等待其他任务完成后重试"
            ))
        })?;

        Ok((cancel_token, task_guard, permit))
    }

    /// 扫描读取持久化轮次，迁移等待应用实际选定计划，独立校验始终完整遍历。
    async fn execution_type(
        task: &MigrationTask, job_id: &str, database: &DatabaseConfig,
    ) -> Result<Option<ExecutionType>> {
        match task.task_type {
            TaskType::Sync => Ok(None),
            TaskType::Scan if !task.needs_scan_reset() && scan_execution_is_incremental(job_id, database).await? => {
                Ok(Some(ExecutionType::Incremental))
            }
            TaskType::Scan | TaskType::IntegrityCheck => Ok(Some(ExecutionType::Full)),
        }
    }

    /// 启动任务执行
    pub async fn start_task(&self, task: &MigrationTask) -> Result<String> {
        if !task.status.can_start() {
            return Err(WebError::InvalidTaskState {
                status: task.status.to_string(),
                operation: "start".to_string(),
            });
        }

        let (cancel_token, task_guard, permit) = self.reserve_slot(task)?;

        // 查找端点和路径信息
        let source_endpoint = self.get_endpoint(&task.source_endpoint_id).await?;
        let source_path = match &task.source_path_id {
            Some(id) => Some(self.get_path(id).await?),
            None => None,
        };

        let dest_info = if let (Some(dep_id), Some(dp_id)) = (&task.dest_endpoint_id, &task.dest_path_id) {
            let ep = self.get_endpoint(dep_id).await?;
            let path = self.get_path(dp_id).await?;
            Some((ep, path))
        } else {
            None
        };

        let job_id = sanitize_job_id(&task.id);
        let job_dir = format!("jobs/{job_id}");
        let config = execution_config(self.config_repo.as_ref()).await?;
        let execution_type = Self::execution_type(task, &job_id, &config.database).await?;
        let execution = TaskExecution::start(task, execution_type);
        self.execution_repo.start(&execution).await?;

        // 在后台 spawn 任务执行
        let task_id = task.id.clone();
        let execution_id = execution.id.clone();
        let mut task_for_run = task.clone();

        let source_url = source_endpoint.to_storage_url(source_path.as_ref().map(|p| p.sub_path.as_str()));
        let dest_url = dest_info.as_ref().map(|(ep, p)| ep.to_storage_url(Some(&p.sub_path)));

        let task_repo = self.task_repo.clone();
        let execution_repo = self.execution_repo.clone();

        // 外层持有运行槽并负责写回，独立 runtime 创建失败或执行线程 panic 也会收尾。
        tokio::spawn(async move {
            let _permit = permit;
            let _task_guard = task_guard;
            let worker_id = execution_id.clone();
            let worker_cancel = cancel_token.child_token();
            let (plan, chosen) = oneshot::channel();
            let worker = spawn_blocking(move || -> Result<()> {
                let rt = Builder::new_multi_thread().enable_all().build()?;
                rt.block_on(async move {
                    if worker_cancel.is_cancelled() {
                        return Err(AppError::ObservationScanCancelled.into());
                    }
                    if task_for_run.needs_scan_reset() {
                        clear_scan(&job_id, &config.database).await?;
                        task_for_run.config.reset_scan_on_start = false;
                        task_repo.update(&task_for_run).await?;
                    }
                    TaskRun {
                        plan,
                        task: &task_for_run,
                        execution_id: &worker_id,
                        job_id: &job_id,
                        job_dir: &job_dir,
                        source_url: &source_url,
                        dest_url: dest_url.as_deref(),
                    }
                    .execute(worker_cancel, config)
                    .await
                })
            });
            if let Ok(mode) = chosen.await
                && let Err(error) = execution_repo.record_plan(&execution_id, mode.into()).await
            {
                error!(%error, %execution_id, "Failed to record migration plan");
            }
            let result = worker.await.unwrap_or_else(|error| Err(AppError::from(error).into()));
            finish_task(execution_repo.as_ref(), &task_id, &execution_id, &result, &cancel_token).await;
        });

        Ok(execution.id)
    }

    /// 取消正在运行的任务
    pub fn cancel_task(&self, task_id: &str) -> Result<()> {
        if let Some(token) = self.running_tasks.get(task_id) {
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

    /// 清理任务关联的数据（ClickHouse 表 + job 目录）
    pub async fn cleanup_task_data(&self, task_id: &str) {
        let job_id = sanitize_job_id(task_id);
        let job_dir = format!("jobs/{job_id}");

        match remove_dir_all(&job_dir) {
            Ok(()) => info!("[TaskRunner] Removed job dir for deleted task: {}", job_dir),
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => error!("[TaskRunner] Failed to remove job dir {}: {e}", job_dir),
        }

        let result: Result<()> = async {
            let config = execution_config(self.config_repo.as_ref()).await?;
            Ok(clear_scan(&job_id, &config.database).await?)
        }
        .await;
        if let Err(error) = result {
            error!(%error, "Failed to remove scan data");
        }
    }

    pub async fn pause_all_and_wait(&self) {
        for token in self.running_tasks.iter() {
            token.value().cancel();
        }
        if timeout(Duration::from_secs(60), async {
            while !self.running_tasks.is_empty() {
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
        self.running_tasks.contains_key(task_id)
    }

    async fn get_endpoint(&self, id: &str) -> Result<Endpoint> {
        self.endpoint_repo
            .find_by_id(id)
            .await?
            .ok_or_else(|| WebError::EndpointNotFound(id.to_string()))
    }

    async fn get_path(&self, id: &str) -> Result<MigrationPath> {
        self.path_repo
            .find_by_id(id)
            .await?
            .ok_or_else(|| WebError::PathNotFound(id.to_string()))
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
    fn user_cancel_preserves_unconfirmed_database_results_in_execution_history() {
        let token = CancellationToken::new();
        token.cancel();
        let error = DatabaseError::ScanDatabaseUnavailable {
            recovery_window: Duration::from_secs(3),
            source: Arc::new(DatabaseError::ClusterProbeIncomplete),
            termination: None,
        };
        let result = Err(WebError::from(AppError::from(error)));
        let (status, detail) = task_outcome(&result, &token);
        assert_eq!(status, TaskStatus::Cancelled);
        assert!(detail.is_some_and(|value| value.contains("ClickHouse unavailable")));
    }

    #[test]
    fn active_slot_is_shared_until_the_worker_finishes_draining() {
        let tasks = Arc::new(DashMap::new());
        let token = CancellationToken::new();
        tasks.insert("scan".into(), token.clone());
        let guard = RunningTaskGuard {
            task_id: "scan".into(),
            tasks: tasks.clone(),
        };
        token.cancel();
        assert!(tasks.contains_key("scan"));
        drop(guard);
        assert!(!tasks.contains_key("scan"));
    }
}
