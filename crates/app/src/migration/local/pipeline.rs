//! 从同一份迁移计划派生扫描和消费者配置，避免两个阶段各自决定任务类型和范围。
use data_mover::{redact_storage_url, storage::NamespaceReadPolicy};
#[cfg(feature = "license")]
use licensing::{get_global_license, verify::quick_verify};
use std::time::Duration;
use task_model::migration::MigrationMode;
use tracing::info;
use utils::app_config::AppConfig;

use super::LocalMigration;
use crate::config::{ConsumerConfig, JobType, ScanConfig, initialize_consumer_config, initialize_scan_config};
use crate::consumer::ConsumerManager;
use crate::error::Result;
#[cfg(feature = "license")]
use crate::integrity_check::verify_storage_time;
use crate::migration::plan::MigrationPlan;
use crate::migration::settings::parse_size;
use crate::migration::source_cleanup::SourceCleanupCheck;
use crate::scan::ScanType;

pub(super) struct PipelineConfig {
    pub(super) scan: ScanConfig,
    pub(super) consumer: ConsumerConfig,
    pub(super) block_size: Option<usize>,
    pub(super) copy_concurrency: usize,
}

pub(super) fn read_policy(app: &AppConfig) -> NamespaceReadPolicy {
    NamespaceReadPolicy {
        operation_timeout: Duration::from_secs(app.scan.operation_timeout_secs),
        recovery_window: Duration::from_secs(app.scan.recovery_window_secs),
        retry_interval: Duration::from_millis(100),
    }
}

pub(super) fn cleanup_check(app: &AppConfig, consumers: &ConsumerManager) -> SourceCleanupCheck {
    SourceCleanupCheck::new(
        Duration::from_secs(app.scan.operation_timeout_secs),
        Duration::from_secs(app.scan.recovery_window_secs),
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
            verify_storage_time(&c.dest_path).await?;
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
            &c.file_list,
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
