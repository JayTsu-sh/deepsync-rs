//! 本地迁移的扫描配置、消费者订阅与阶段收尾。
use crate::broadcast::{BroadcastForwarder, DEFAULT_CHANNEL_CAPACITY};
use crate::migration::root::CopyRootMetadata;
use crate::migration::source_cleanup::{EarlyCleanup, ReadyCleanupStage, finish_with_ready_cleanup};
use data_mover::{qos::QosManager, redact_storage_url};
#[cfg(feature = "license")]
use licensing::{get_global_license, verify::quick_verify};
use task_model::StorageEntryMessage;
use task_model::migration::MigrationMode;
use tokio::task::JoinHandle;
use tracing::info;
use utils::app_config::AppConfig;

use super::LocalMigration;
use crate::config::{
    ConsumerConfig, JobType, ScanConfig, SyncJobConfig, initialize_consumer_config, initialize_scan_config,
};
use crate::consumer::ConsumerManager;
use crate::error::{AppError, Result};
#[cfg(feature = "license")]
use crate::integrity_check::verify_storage_time;
use crate::migration::plan::MigrationPlan;
use crate::migration::settings::{create_qos_manager, parse_size};
use crate::migration::source_cleanup::SourceCleanupCheck;
use crate::scan::{ScanType, source::WalkDirAsyncIterator};
use crate::storage_factory::read_policy;
use crate::task_stream::finish_copy_phase;
use db::ClickHouseDatabase;

pub(super) struct PipelineConfig {
    pub(super) scan: ScanConfig,
    pub(super) consumer: ConsumerConfig,
    pub(super) block_size: Option<usize>,
    pub(super) copy_concurrency: usize,
}

pub(super) fn cleanup_check(app: &AppConfig, consumers: &ConsumerManager) -> SourceCleanupCheck {
    let policy = read_policy(&app.scan);
    SourceCleanupCheck::new(
        policy.operation_timeout,
        policy.recovery_window,
        consumers
            .copy_database_execution()
            .map(|execution| execution.token().clone())
            .unwrap_or_default(),
    )
}

impl LocalMigration {
    pub(super) fn notifications(&self, app: &AppConfig, job_type: JobType) -> Result<ConsumerConfig> {
        let c = &self.config;
        initialize_consumer_config(
            &c.job_id,
            &c.job_dir,
            job_type,
            c.raw_command_line.clone(),
            app,
            c.progress_callback_url.clone(),
        )
    }

    pub(super) async fn prepare_pipeline(
        &self, mode: MigrationMode, plan: Option<MigrationPlan>, app: &AppConfig,
    ) -> Result<PipelineConfig> {
        let c = &self.config;
        #[cfg(feature = "license")]
        {
            if let Ok(license) = get_global_license() {
                quick_verify(license)?;
            }
            verify_storage_time(&c.dest_path, read_policy(&app.scan).operation_timeout, &self.cancel).await?;
        }

        let (scan_type, job_type, name) = match mode {
            MigrationMode::Full => (ScanType::Full, JobType::Copy, "sync"),
            MigrationMode::Incremental => (ScanType::Incremental, JobType::IncrementalCopy, "incremental sync"),
        };
        info!(
            "Starting {} via orchestrator: job_id({}), src({}), dest({})",
            name,
            c.job_id,
            redact_storage_url(&c.src_path),
            redact_storage_url(&c.dest_path)
        );
        let block_size = c.block_size.as_deref().map(parse_size).transpose()?;
        let mut scan = initialize_scan_config(
            &c.job_id,
            &c.src_path,
            0,
            scan_type,
            &c.r#match,
            &c.exclude,
            c.concurrency.unwrap_or(app.scan.concurrency),
            false,
            MigrationPlan::selected_list(plan.as_ref(), c.file_list.as_deref())?.cloned(),
            c.packaged,
            c.package_depth,
        )?;
        if let Some(plan) = plan {
            scan.filter_time_anchor = Some(plan.filter_time_anchor);
            scan.observation_plan = Some(plan.observation);
            scan.metadata_scope = plan.scope;
        }
        Ok(PipelineConfig {
            scan,
            consumer: self.notifications(app, job_type)?,
            block_size,
            copy_concurrency: c.concurrency.unwrap_or(app.sync.concurrency),
        })
    }
}

/// 限速器没有后台任务。仅协调方在写入范围结束时汇总一次，包含阶段间的早退。
pub(super) struct CopyQos(Option<QosManager>);

impl CopyQos {
    pub(super) fn new(config: &SyncJobConfig) -> Self {
        Self(create_qos_manager(
            config.qos.as_ref(),
            config.peak_qos_rate,
            config.iops,
        ))
    }

    pub(super) fn worker(&self) -> Option<QosManager> {
        self.0.clone()
    }
}

impl Drop for CopyQos {
    fn drop(&mut self) {
        if let Some(manager) = &self.0 {
            manager.shutdown();
        }
    }
}

/// 同一阶段的最后一个广播发送端和消费者必须一起移交。关闭后才能等待尾批入库。
pub(super) struct CopyConsumers {
    pub(super) events: BroadcastForwarder<StorageEntryMessage>,
    tasks: Vec<JoinHandle<Result<()>>>,
}

impl CopyConsumers {
    pub(super) async fn begin(
        manager: &mut ConsumerManager, config: &ConsumerConfig, database: Option<ClickHouseDatabase>,
        source: Option<&WalkDirAsyncIterator>,
    ) -> Result<Self> {
        let started = async {
            manager.prepare_copy_consumers(config, database).await?;
            manager.begin_lifecycle().await;
            Self::start(manager).await
        }
        .await;
        match (started, source) {
            (Err(startup), Some(source)) => {
                // 普通枚举可能已经被有界队列阻塞。先解除背压，再等待生产者交付终态。
                source.close();
                source.wait_for_producer().await;
                match source.take_error() {
                    Some(error) if !error.is_cancelled() => Err(AppError::CopyStartupAndTraversalFailed {
                        source: Box::new(error.into()),
                        startup: Box::new(startup),
                    }),
                    _ => Err(startup),
                }
            }
            (result, _) => result,
        }
    }

    pub(super) async fn start(manager: &mut ConsumerManager) -> Result<Self> {
        let mut events = BroadcastForwarder::new(DEFAULT_CHANNEL_CAPACITY);
        let tasks = manager.start_consumers(&mut events).await?;
        Ok(Self { events, tasks })
    }

    pub(super) async fn finish_transfers(
        self, result: Result<()>, cleanup: Option<ReadyCleanupStage>, check: SourceCleanupCheck,
        root: &CopyRootMetadata,
    ) -> Result<EarlyCleanup> {
        drop(self.events);
        finish_with_ready_cleanup(self.tasks, result, cleanup, check, root).await
    }

    /// 保留目标操作与上报两个独立故障。只有两者都成功才向后续提交移交目标。
    pub(super) async fn finish_reconciliation<T>(self, target: Result<T>) -> Result<T> {
        drop(self.events);
        let reporting = finish_copy_phase(self.tasks)
            .await
            .map_err(|error| error.in_copy_phase("incremental_reconciliation_flush"));
        let target = target.map_err(|error| error.in_copy_phase("incremental_reconcile_target"));
        match (target, reporting) {
            (Ok(destination), Ok(())) => Ok(destination),
            (Err(source), Err(reporting)) => Err(AppError::MigrationReportingFailed {
                source: Box::new(source),
                reporting: Box::new(reporting),
            }),
            (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
        }
    }
}
