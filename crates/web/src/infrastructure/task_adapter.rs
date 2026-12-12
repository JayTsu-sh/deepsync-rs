//! Web 到应用任务的适配。按运行环境解析连接和回调，将任务转换为 CLI 共用的请求。
use std::{path::Path, sync::OnceLock};

use app::callback::CallbackEndpoint;
use app::config::SyncJobConfig;
use app::error::AppError;
use app::integrity_check::integrity_check;
use app::migration::sync;
use app::scan::{ScanRequest, scan};
use task_model::{SourceCleanupPolicy, TransferMode};
use tokio::select;
use tokio_util::sync::CancellationToken;
use utils::app_config::AppConfig;

use super::clickhouse_client;
use super::clickhouse_config::apply_db_config_from_sqlite;
use crate::domain::repository::ConfigRepository;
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
    pub task: &'a MigrationTask,
    pub execution_id: &'a str,
    pub job_id: &'a str,
    pub job_dir: &'a str,
    pub source_url: &'a str,
    pub dest_url: Option<&'a str>,
}

impl TaskRun<'_> {
    pub(crate) async fn execute(
        self, cancel_token: CancellationToken, config_repo: &dyn ConfigRepository,
    ) -> Result<()> {
        let Self {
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
        // 从 SQLite 读取 ClickHouse 配置，覆盖 AppConfig 全局配置并校验连通性
        let ch_cfg = select! {
            biased;
            _=cancel_token.cancelled()=>return Err(AppError::ObservationScanCancelled.into()),
            config=apply_db_config_from_sqlite(config_repo)=>config?,
        }
        .ok_or_else(|| WebError::ConnectionTestFailed("ClickHouse 未配置".to_string()))?;
        select! {
            biased;
            _=cancel_token.cancelled()=>return Err(AppError::ObservationScanCancelled.into()),
            result=clickhouse_client::test_connectivity(&ch_cfg.connection.dsn, &ch_cfg.connection.username, ch_cfg.connection.password.as_deref().unwrap_or(""), &ch_cfg.connection.database)=>
                result.map_err(|_| WebError::ConnectionTestFailed("请先在设置中检查 ClickHouse 数据库配置".to_string()))?,
        }

        let callback_url = progress_callback_url_for(task_id, execution_id)?;

        match task_type {
            TaskType::Scan => {
                scan(ScanRequest {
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
                })
                .await?;
                Ok(())
            }
            TaskType::Sync => {
                let dest = dest_url
                    .ok_or_else(|| WebError::ValidationError("Sync task requires destination endpoint".to_string()))?;

                // 工作目录状态与任务请求一起记录，不用它代替数据库代次事实。
                let job_dir_pre_existing = Path::new(job_dir).exists();

                // 迁移模式由 app 层读取已持久化的代次策略决定。
                let config = SyncJobConfig {
                    job_id: job_id.to_string(),
                    job_dir: job_dir.to_string(),
                    job_dir_pre_existing,
                    src_path: source_url.to_string(),
                    dest_path: dest.to_string(),
                    source_cleanup: SourceCleanupPolicy::from_reserved(AppConfig::fetch()?.sync.is_source_reserved),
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
                sync(config, cancel_token).await?;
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
                )
                .await?;
                Ok(())
            }
        }
    }
}
