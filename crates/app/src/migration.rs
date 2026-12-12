//! 文件迁移的任务入口、增量明细查询和双进程会话。
use crate::config::SyncJobConfig;
use crate::error::{Result, StorageError};
use crate::migration::local::LocalMigration;
use data_mover::redact_storage_url;
use db::{ClickHouseDatabase, catalogue::CopyChangePage};
use task_model::migration::MigrationMode;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use tracing::instrument;
use utils::app_config::AppConfig;

mod catalogue;
mod completion;
mod entry;
pub(crate) mod execution;
pub(crate) mod file_copy;
mod history;
#[cfg(test)]
pub(crate) use history::copy_history;
pub(crate) mod local;
pub mod local_transfer;
pub(crate) mod plan;
pub mod remote;
mod root;
mod settings;
pub(crate) mod source_cleanup;
mod target_absence;

/// 执行本地迁移，按本次请求和已有代次选择全量或增量。
#[instrument(skip_all, fields(
    job_id = %config.job_id,
    src = %redact_storage_url(&config.src_path),
    dest = %redact_storage_url(&config.dest_path),
))]
pub async fn sync(
    config: SyncJobConfig, cancel: CancellationToken, app_config: &AppConfig,
    plan: Option<oneshot::Sender<MigrationMode>>,
) -> Result<()> {
    if cancel.is_cancelled() {
        return Err(StorageError::Cancelled.into());
    }
    LocalMigration::for_execution(config, cancel)
        .run_with_config(app_config, plan)
        .await
}

/// 按任务及执行身份读取已归档的增量复制明细。
pub async fn incremental_copy_changes(
    job_id: &str, execution_id: &str, offset: u64, limit: u32,
) -> Result<Option<CopyChangePage>> {
    let config = AppConfig::fetch_database()?;
    let db = ClickHouseDatabase::new(&config.clickhouse, job_id)?;
    Ok(db.incremental_copy_changes(execution_id, offset, limit).await?)
}
