//! 编译复制请求并开启代次，数据库执行作用域负责监控与取消。

use std::fs::File;

use crate::migration::plan::MigrationPlan;
use crate::storage_factory::StorageContext;
use blake3::Hasher;
use data_mover::{
    DslTraversalFilter,
    filter::{FilterExpression, parse_filter_expression},
};
use db::ClickHouseDatabase;
use db::CopyGenerationStatus;
use task_model::migration::{
    CopyBinding, CopyContract, CopyRequestDescriptor, CopyRuntimeSettings, CopySelection, FileSelection,
    NamespaceBinding, PathMapping, VerificationLevel,
};
use tokio::task::spawn_blocking;
use tracing::info;
use utils::app_config::AppConfig;

use crate::{
    config::SyncJobConfig,
    error::{AppError, Result},
};

pub(super) use crate::job_execution::CopyDatabaseExecution;

/// 选择摘要固定过滤表达式和清单内容，运行时并发与限速不参与计算。
async fn compile_selection(job: &SyncJobConfig, metadata: &MigrationPlan) -> Result<CopySelection> {
    let include = job.r#match.as_deref().map(parse_filter_expression).transpose()?;
    let exclude = job.exclude.as_deref().map(parse_filter_expression).transpose()?;
    let relative_time = include
        .iter()
        .chain(exclude.iter())
        .any(FilterExpression::has_relative_time_condition);
    if job.file_list.is_some()
        && (include.is_some() || exclude.is_some() || job.packaged || !metadata.scope.latest_version_only)
    {
        return Err(AppError::ConfigError(
            "文件清单暂不支持同时使用过滤、打包或历史目标；已拒绝，避免扩大选择或遗漏历史".into(),
        ));
    }
    let native_filter = DslTraversalFilter::new(include, exclude);
    let file_list = if let Some(path) = job.file_list.clone() {
        Some(
            spawn_blocking(move || -> Result<FileSelection> {
                let mut digest = Hasher::new();
                digest.update_reader(File::open(&path)?)?;
                Ok(FileSelection {
                    path,
                    digest: digest.finalize().to_hex().to_string(),
                })
            })
            .await??,
        )
    } else {
        None
    };
    let mut definition = Hasher::new();
    definition.update(b"deepsync/copy-selection/v1\0");
    definition.update(native_filter.selection_key());
    definition.update(&[u8::from(file_list.is_some())]);
    if let Some(list) = &file_list {
        definition.update(list.digest.as_bytes());
    }
    Ok(CopySelection {
        include: job.r#match.clone(),
        exclude: job.exclude.clone(),
        file_list,
        definition_key: definition.finalize().to_hex().to_string(),
        relative_time,
    })
}

pub(crate) async fn compile_copy_request(
    job: &SyncJobConfig, source: &StorageContext, target: &StorageContext, metadata: &MigrationPlan,
    config: &AppConfig, execution_id: String,
) -> Result<CopyRequestDescriptor> {
    let selection = compile_selection(job, metadata).await?;
    let namespace = |storage: &StorageContext| {
        let identity = storage.storage().identity();
        NamespaceBinding {
            backend_kind: identity.kind().as_str().into(),
            namespace: identity.stable_id().into(),
        }
    };
    Ok(CopyRequestDescriptor {
        execution_id,
        binding: CopyBinding {
            source: namespace(source),
            target: namespace(target),
            target_history: !metadata.scope.latest_version_only,
            mapping: if job.packaged {
                PathMapping::Packaged {
                    depth: job.package_depth,
                }
            } else {
                PathMapping::Relative
            },
        },
        source_cleanup: job.source_cleanup,
        selection,
        contract: CopyContract {
            acl: job.enable_acl,
            verification: if job.enable_integrity_check {
                VerificationLevel::Full
            } else {
                VerificationLevel::Quick
            },
        },
        runtime: CopyRuntimeSettings {
            transfer_mode: job.transfer_mode,
            scan_concurrency: job.concurrency.unwrap_or(config.scan.concurrency),
            copy_concurrency: job.concurrency.unwrap_or(config.sync.concurrency),
            block_size: job.block_size.clone(),
            delta_size_threshold: job.delta_size_threshold.clone(),
            qos: job.qos.clone(),
            peak_qos_rate: job.peak_qos_rate,
            iops: job.iops,
        },
        filter_evaluated_at: metadata.filter_time_anchor,
        delete_target: job.delete_target,
    })
}

pub(crate) async fn begin_copy_catalogue(database: &ClickHouseDatabase, request: &CopyRequestDescriptor) -> Result<()> {
    let status = database.begin_copy_generation(request).await?;
    if status == CopyGenerationStatus::Recovering {
        info!("Continuing failed migration with a fresh incremental scan over confirmed copy facts");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job_execution::JobLease;
    use std::fs::OpenOptions;
    use std::path::Path;
    use task_model::{SourceCleanupPolicy, TransferMode};
    use utils::app_config::ClickhouseConfig;

    pub(super) fn job(directory: &Path) -> SyncJobConfig {
        SyncJobConfig {
            job_id: directory.to_string_lossy().into_owned(),
            job_dir: directory.to_string_lossy().into_owned(),
            src_path: String::new(),
            dest_path: String::new(),
            source_cleanup: SourceCleanupPolicy::Retain,
            enable_integrity_check: false,
            enable_acl: false,
            r#match: None,
            exclude: None,
            qos: None,
            peak_qos_rate: 1.0,
            block_size: None,
            delta_size_threshold: None,
            file_list: None,
            iops: None,
            packaged: false,
            package_depth: 0,
            raw_command_line: String::new(),
            progress_callback_url: None,
            transfer_mode: TransferMode::Direct,
            delete_target: false,
            concurrency: None,
        }
    }

    #[tokio::test]
    async fn cancelled_migration_refuses_to_open_the_destination() -> Result<()> {
        use crate::error::StorageError;
        use crate::migration::sync;
        use tokio_util::sync::CancellationToken;
        let directory = tempfile::tempdir()?;
        let token = CancellationToken::new();
        token.cancel();
        let config = AppConfig::load(
            Some(include_str!("../../../cli/src/resources/default_config.toml")),
            None,
        )?;
        let result = sync(job(directory.path()), token, &config, None).await;
        assert!(matches!(result, Err(AppError::StorageError(StorageError::Cancelled))));
        Ok(())
    }

    fn connection() -> ClickhouseConfig {
        ClickhouseConfig {
            mode: Default::default(),
            cluster: None,
            dsn: "http://lease-fixture".into(),
            database: "fixture".into(),
            username: "fixture".into(),
            password: None,
            dial_timeout: 1,
            read_timeout: 1,
        }
    }

    #[test]
    // 此用例断言最后一个描述符关闭后可以立即重取锁，不能与创建子进程的测试重叠。
    #[serial_test::serial(job_lease_fork)]
    fn same_database_job_cannot_be_recovered_while_running_in_another_directory() -> Result<()> {
        let first = tempfile::tempdir()?;
        let second = tempfile::tempdir()?;
        let mut job = job(first.path());
        let lease = JobLease::acquire(Some(&connection()), &job.job_id, &job.job_dir)?;
        job.job_dir = second.path().to_string_lossy().into_owned();
        assert!(JobLease::acquire(Some(&connection()), &job.job_id, &job.job_dir).is_err());
        let mut other_user = connection();
        other_user.username = "another-database-user".into();
        assert!(JobLease::acquire(Some(&other_user), &job.job_id, &job.job_dir).is_err());
        drop(lease);
        assert!(JobLease::acquire(Some(&connection()), &job.job_id, &job.job_dir).is_ok());
        Ok(())
    }

    #[test]
    #[serial_test::serial(job_lease_fork)]
    fn directory_lock_failure_releases_the_job_identity_lock() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let job = job(directory.path());
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(directory.path().join("job.lock"))?;
        file.try_lock().map_err(|source| AppError::CopyJobLock {
            job_id: job.job_id.clone(),
            source,
        })?;
        assert!(matches!(
            JobLease::acquire(Some(&connection()), &job.job_id, &job.job_dir),
            Err(AppError::JobExecutionBusy { .. })
        ));
        drop(file);
        assert!(JobLease::acquire(Some(&connection()), &job.job_id, &job.job_dir).is_ok());
        Ok(())
    }
}

#[cfg(all(test, unix))]
mod directory_cancel_tests;
#[cfg(all(test, unix))]
mod directory_completion_tests;
#[cfg(test)]
mod mutable_tests;
#[cfg(all(test, unix))]
mod object_cleanup_tests;
#[cfg(test)]
mod plan_tests;
#[cfg(all(test, unix))]
mod ready_cleanup_nfs_tests;
#[cfg(all(test, unix))]
mod ready_cleanup_tests;
#[cfg(test)]
mod request_tests;
#[cfg(all(test, unix))]
mod root_metadata_tests;
#[cfg(all(test, unix))]
mod source_content_tests;
#[cfg(test)]
mod version_metadata_tests;
#[cfg(test)]
mod version_tests;
