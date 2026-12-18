//! Web 到应用任务的适配。按运行环境解析连接和回调，将任务转换为 CLI 共用的请求。
use std::sync::OnceLock;
use task_model::migration::MigrationMode;
use tokio::sync::oneshot;

use app::callback::CallbackEndpoint;
use app::config::SyncJobConfig;
use app::error::AppError;
use app::integrity_check::integrity_check;
use app::migration::sync;
use app::scan::{ScanRequest, ScanStartup, scan};
use task_model::{SourceCleanupPolicy, TransferMode};
use tokio::select;
use tokio_util::sync::CancellationToken;
use utils::app_config::AppConfig;

use super::clickhouse_client;
use crate::domain::task::MigrationTask;
use crate::domain::task::TaskType;
use crate::error::{Result, WebError};

/// 进度回调基础 URL（web 层在绑定端口后设置，CLI 模式不存在此值）
static PROGRESS_CALLBACK_BASE_URL: OnceLock<String> = OnceLock::new();

/// 由 `server.rs` 在 `TcpListener` 绑定成功后调用一次
pub fn set_progress_callback_base_url(url: String) {
    PROGRESS_CALLBACK_BASE_URL.get_or_init(|| url);
}

/// 构造指定任务的完整回调 URL
fn progress_callback_url_for(task_id: &str, execution_id: &str) -> Result<Option<CallbackEndpoint>> {
    PROGRESS_CALLBACK_BASE_URL
        .get()
        .map(|base| {
            let value = format!(
                "{}/tasks/{}/progress?execution_id={}",
                base.trim_end_matches('/'),
                task_id,
                execution_id
            );
            CallbackEndpoint::parse(&value)
                .map_err(AppError::from)
                .map_err(WebError::from)
        })
        .transpose()
}

/// 本轮执行的身份、端点及作业目录在启动时确定。
pub(crate) struct TaskRun<'a> {
    pub plan: oneshot::Sender<MigrationMode>,
    pub scan_startup: Option<ScanStartup>,
    pub task: &'a MigrationTask,
    pub execution_id: &'a str,
    pub job_id: &'a str,
    pub job_dir: &'a str,
    pub source_url: &'a str,
    pub dest_url: Option<&'a str>,
}

impl TaskRun<'_> {
    pub(crate) async fn execute(self, cancel_token: CancellationToken, app_config: AppConfig) -> Result<()> {
        let Self {
            plan,
            scan_startup,
            task,
            execution_id,
            job_id,
            job_dir,
            source_url,
            dest_url,
        } = self;
        let task_id = &task.id;
        let task_config = &task.config;
        let task_type = &task.task_type;
        // 扫描由 app 在租约和取消作用域内探测连接，保留原始数据库错误。
        // 首次绑定前已经检查数据库，已绑定的非扫描任务仅在重试时探测。
        if *task_type != TaskType::Scan && task.started_at.is_some() {
            let ch_cfg = &app_config.database.clickhouse;
            select! {
                biased;
                () = cancel_token.cancelled() => return Err(AppError::ObservationScanCancelled.into()),
                result = clickhouse_client::test_connectivity(
                    &ch_cfg.dsn, &ch_cfg.username, ch_cfg.password.as_deref().unwrap_or(""), &ch_cfg.database,
                ) => result?,
            }
        }
        let callback_url = progress_callback_url_for(task_id, execution_id)?;

        match task_type {
            TaskType::Scan => {
                Box::pin(scan(
                    ScanRequest {
                        startup: scan_startup,
                        resume: task_config.scan_resume,
                        job_id,
                        job_dir,
                        path: source_url,
                        depth: task_config.depth,
                        include: &task_config.match_expr,
                        exclude: &task_config.exclude_expr,
                        command: format!("gui:scan {source_url}"),
                        cancel: cancel_token,
                        callback_url,
                        concurrency: task_config.concurrency,
                    },
                    app_config,
                ))
                .await?;
                Ok(())
            }
            TaskType::Sync => {
                let dest = dest_url
                    .ok_or_else(|| WebError::ValidationError("Sync task requires destination endpoint".to_string()))?;

                // 迁移模式由 app 层读取已持久化的代次策略决定。
                let config = SyncJobConfig {
                    job_id: job_id.to_string(),
                    job_dir: job_dir.to_string(),
                    src_path: source_url.to_string(),
                    dest_path: dest.to_string(),
                    source_cleanup: SourceCleanupPolicy::from_reserved(app_config.sync.is_source_reserved),
                    enable_integrity_check: task_config.enable_integrity_check,
                    enable_acl: task_config.enable_acl,
                    r#match: task_config.match_expr.clone(),
                    exclude: task_config.exclude_expr.clone(),
                    qos: task_config.qos.clone(),
                    peak_qos_rate: task_config.peak_qos_rate,
                    block_size: task_config.block_size.clone(),
                    delta_size_threshold: None,
                    file_list: None,
                    iops: task_config.iops,
                    packaged: false,
                    package_depth: 0,
                    raw_command_line: format!("gui:sync {source_url} {dest}"),
                    progress_callback_url: callback_url,
                    transfer_mode: TransferMode::from_resume(task_config.copy_resume),
                    delete_target: false,
                    concurrency: task_config.concurrency,
                };
                sync(config, cancel_token, &app_config, Some(plan)).await?;
                Ok(())
            }
            TaskType::IntegrityCheck => {
                let dest = dest_url.ok_or_else(|| {
                    WebError::ValidationError("Integrity check requires destination endpoint".to_string())
                })?;

                integrity_check(
                    job_id.to_string(),
                    job_dir.to_string(),
                    source_url,
                    dest,
                    false,
                    false,
                    format!("gui:integrity_check {source_url} {dest}"),
                    callback_url,
                    task_config.concurrency,
                    cancel_token,
                    app_config,
                )
                .await?;
                Ok(())
            }
        }
    }
}
