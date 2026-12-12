//! 单进程迁移入口，管理任务通知和执行生命周期。

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use task_model::migration::{CopyGenerationPhase, MigrationMode};
use tokio::sync::oneshot;

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, info, info_span, warn};
use utils::app_config::AppConfig;

use crate::config::{JobType, SyncJobConfig};
use crate::consumer::ConsumerManager;
use crate::error::Result;
use crate::migration::source_cleanup;

mod dispatch;
mod full;
mod incremental;
mod lifecycle;
mod pipeline;
pub(crate) mod receiver;
pub(crate) mod sender;
mod storage;

#[cfg(test)]
mod absence_tests;
mod incremental_worker;
mod target_reconciliation;

#[cfg(test)]
mod rename_tests;

#[cfg(test)]
mod retention_tests;

#[cfg(all(test, unix))]
mod root_error_tests;

/// 统计 reporter 周期（首条 tick 之前若 mount 尚未完成，仅打 INFO 不打 WARN）。
const STATS_REPORT_INTERVAL: Duration = Duration::from_secs(10);

/// 按已提交基线和复制策略编排单进程全量或增量迁移。
pub(crate) struct LocalMigration {
    config: SyncJobConfig,
    cancel: CancellationToken,
    #[cfg(test)]
    filter_time: Option<i64>,
}

impl LocalMigration {
    #[cfg(test)]
    pub(crate) fn with_filter_time(mut self, epoch: i64) -> Self {
        self.filter_time = Some(epoch);
        self
    }
    /// 创建单进程模式的编排器
    #[cfg(test)]
    pub(crate) fn new(config: SyncJobConfig) -> Self {
        Self::for_execution(config, CancellationToken::new())
    }

    pub(super) fn for_execution(config: SyncJobConfig, cancel: CancellationToken) -> Self {
        Self {
            config,
            cancel,
            #[cfg(test)]
            filter_time: None,
        }
    }

    /// 按数据库基线和复制策略执行本地迁移。
    #[cfg(test)]
    pub(crate) async fn run(&self) -> Result<()> {
        self.run_with_config(&AppConfig::fetch()?, None).await
    }

    pub(super) async fn run_with_config(
        &self,
        app_config: &AppConfig,
        plan: Option<oneshot::Sender<MigrationMode>>,
    ) -> Result<()> {
        let mut notifications = self.notifications(app_config, JobType::Copy)?;
        // 此时尚未连接存储或改变基线；准入失败也使用同一最终报告通道。
        let (mut consumers, initialization_error) =
            match ConsumerManager::statistics_only(&notifications) {
                Ok(consumers) => (consumers, None),
                Err(error) => {
                    // 数据库配置无效时仍通知外部；原错误返回，不把无数据库当成迁移降级。
                    notifications.db_config.enabled = false;
                    (
                        ConsumerManager::statistics_only(&notifications)?,
                        Some(error),
                    )
                }
            };
        let result = match initialization_error {
            Some(error) => Err(error),
            None => {
                self.run_local_prepared(app_config, &mut consumers, plan)
                    .await
            }
        };
        let result = source_cleanup::report_failure(result, &consumers).await;
        consumers
            .finish_unpersisted_migration(if result.is_ok() {
                CopyGenerationPhase::Completed
            } else {
                CopyGenerationPhase::Failed
            })
            .await;
        if let Err(error) = &result {
            consumers.record_task_error(error).await;
        }
        consumers.end_lifecycle().await;
        result
    }

    /// 启动统计 reporter task
    ///
    /// `mount_completed` 在所有 worker 完成 mount 初始化后由 orchestrator 置位；
    /// 之前 `active_tasks` 必然小于 `copy_concurrency`（worker 还在握手中），
    /// 不构成异常，仅打 INFO 避免把 "Processed 0 entries in 10s" 误报为 WARN。
    fn spawn_stats_reporter(
        active_entry_counter: Arc<AtomicUsize>,
        entry_counter: Arc<AtomicUsize>,
        size_counter: Arc<AtomicU64>,
        active_tokio_task_counter: Arc<AtomicUsize>,
        copy_concurrency: usize,
        mount_completed: Arc<AtomicBool>,
    ) -> JoinHandle<()> {
        let span = info_span!("stats_reporter");
        tokio::spawn(
            async move {
                let mut interval = tokio::time::interval(STATS_REPORT_INTERVAL);
                loop {
                    interval.tick().await;
                    let active_entries = active_entry_counter.load(Ordering::Relaxed);
                    let count = entry_counter.swap(0, Ordering::Relaxed);
                    let total_size = size_counter.swap(0, Ordering::Relaxed);
                    let active_tasks = active_tokio_task_counter.load(Ordering::Relaxed);
                    let mount_ok = mount_completed.load(Ordering::Acquire);
                    if active_tasks == copy_concurrency || !mount_ok {
                        info!(
                            "Processed {} entries ({} bytes) in 10s, active_tasks: {}, active_entries: {}",
                            count, total_size, active_tasks, active_entries
                        );
                    } else {
                        warn!(
                            "Processed {} entries ({} bytes) in 10s, active_tasks: {}, active_entries: {}",
                            count, total_size, active_tasks, active_entries
                        );
                    }
                }
            }
            .instrument(span),
        )
    }
}

#[cfg(test)]
mod cancellation_tests;
