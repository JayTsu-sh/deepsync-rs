//! 本地迁移的准入、代次选择和持久化收尾。

use std::sync::Arc;

use crate::storage_factory::read_policy;
use db::ClickHouseDatabase;
use futures::FutureExt;
use task_model::TransferMode;
use task_model::migration::{
    CopyGenerationPhase, CopyGenerationPlan, CopyRequestDescriptor, MigrationMode, MigrationReport,
};

use tokio::sync::oneshot;
use tracing::info;
use utils::app_config::AppConfig;

use super::LocalMigration;
use crate::config::FileList;
use crate::consumer::ConsumerManager;
use crate::error::{AppError, Result, StorageError};
use crate::job_execution::JobLease;
use crate::migration::completion;
use crate::migration::execution::{
    CopyDatabaseExecution, begin_copy_catalogue, compile_copy_request, validate_file_list_options,
};
use crate::migration::file_copy::transfer as copy_transfer;
use crate::migration::plan::MigrationPlan;
use crate::migration::root::CopyRootMetadata;
use crate::migration::source_cleanup::RemainingSourceCleanup;
use crate::storage_factory::{StorageContext, StorageRole, create_storage_for_role, open_existing};

pub(super) fn terminal_phase(result: &Result<()>, requested: bool) -> CopyGenerationPhase {
    match result {
        Ok(()) => CopyGenerationPhase::Completed,
        Err(error) if error.is_user_cancellation(requested) => CopyGenerationPhase::Cancelled,
        Err(_) => CopyGenerationPhase::Failed,
    }
}

impl LocalMigration {
    pub(super) async fn run_local_prepared(
        &self, app_config: &AppConfig, consumers: &mut ConsumerManager,
        selected: Option<oneshot::Sender<MigrationMode>>,
    ) -> Result<()> {
        let c = &self.config;
        if self.cancel.is_cancelled() {
            return Err(StorageError::Cancelled.into());
        }
        info!(transfer_mode = ?c.transfer_mode, "Sync transfer mode selected");
        if c.packaged && c.transfer_mode != TransferMode::Direct {
            return Err(AppError::ConfigError(
                "Packaged sync supports Direct only; generated archives do not support --resume".into(),
            ));
        }
        validate_file_list_options(c)?;
        let file_list = match &c.file_list {
            Some(path) => Some(FileList::load_for_copy(path, &self.cancel, [&c.src_path, &c.dest_path]).await?),
            None => None,
        };
        let (observation_plan, request, root_source, root_destination) = {
            let destination =
                Arc::new(create_storage_for_role(&c.dest_path, None, true, StorageRole::Destination).await?);
            let source = Arc::new(
                open_existing(
                    &c.src_path,
                    None,
                    StorageRole::Source,
                    read_policy(&app_config.scan).operation_timeout,
                    &self.cancel,
                )
                .await?,
            );
            if !c.source_cleanup.retains_source() && source.storage().identity() == destination.storage().identity() {
                return Err(AppError::ConfigError("移动任务的源端和目标端不能是同一存储根".into()));
            }
            copy_transfer::validate_transfer_mode(&destination, c.transfer_mode)?;
            let mut plan = MigrationPlan::compile(&source, &destination, c.enable_acl).await?;
            plan.file_list = file_list;
            #[cfg(test)]
            {
                if let Some(epoch) = self.filter_time {
                    plan.filter_time_anchor = epoch;
                }
            }
            plan.log();
            let request = compile_copy_request(
                c,
                &source,
                &destination,
                &plan,
                app_config,
                consumers.copy_attempt_id().await?,
            )?;
            (plan, request, source, destination)
        };

        // 模式选择与代次准备共用独占权，避免读取旧策略后被另一执行切换代次。
        let connection = app_config.database.enabled.then_some(&app_config.database.clickhouse);
        let _lease = JobLease::acquire(connection, &c.job_id, &c.job_dir)?;
        if !c.source_cleanup.retains_source() && !app_config.database.enabled {
            return Err(AppError::ConfigError(
                "当前移动任务要求启用 ClickHouse 目录和代次记录".into(),
            ));
        }
        if c.packaged && !c.source_cleanup.retains_source() {
            return Err(AppError::ConfigError(
                "打包移动需要逐项清单确认与校验，当前拒绝提前删除源目录".into(),
            ));
        }
        // database.enabled=true 时必须成功构造；false 时忽略错误（未启用），走文件系统兜底
        let db_instance = if app_config.database.enabled {
            Some(ClickHouseDatabase::connect(&app_config.database.clickhouse, &c.job_id).await?)
        } else {
            None
        };
        if self.cancel.is_cancelled() {
            return Err(StorageError::Cancelled.into());
        }
        let mut pipeline_database = db_instance.clone();
        let execution = pipeline_database
            .as_mut()
            .map(|database| CopyDatabaseExecution::prepare(database, self.cancel.child_token()))
            .transpose()?;
        consumers.set_copy_database_execution(execution.clone())?;
        let root_metadata = CopyRootMetadata::new(
            root_source,
            root_destination,
            observation_plan.root_metadata,
            observation_plan.observation,
            read_policy(&app_config.scan),
            execution
                .as_ref()
                .map(|execution| execution.token().clone())
                .unwrap_or_else(|| self.cancel.child_token()),
            !c.source_cleanup.retains_source(),
        );
        // 任务边界堆存 future，避免编排状态机与数据库恢复层的 poll 栈叠加。
        let work = self
            .run_planned_local(
                Some(observation_plan),
                &request,
                app_config,
                consumers,
                pipeline_database,
                &root_metadata,
                selected,
            )
            .boxed_local();
        let result = match execution {
            Some(execution) => execution.run(work).await,
            None => work.await,
        };
        match db_instance {
            Some(database) => {
                finish_generation(&database, &root_metadata, consumers, result, self.cancel.is_cancelled()).await
            }
            None => result,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn run_planned_local(
        &self, observation_plan: Option<MigrationPlan>, request: &CopyRequestDescriptor, app_config: &AppConfig,
        consumers: &mut ConsumerManager, database: Option<ClickHouseDatabase>, root_metadata: &CopyRootMetadata,
        selected: Option<oneshot::Sender<MigrationMode>>,
    ) -> Result<()> {
        if self.cancel.is_cancelled() {
            return Err(StorageError::Cancelled.into());
        }
        let report = if let Some(database) = &database {
            let prepared = begin_copy_catalogue(database, request).await;
            // 开启代次后基线准备仍可能失败。只读取本次执行已选定的计划。
            let generation = database.current_copy_generation().await;
            if let (Some(sender), Ok(current)) = (selected, &generation)
                && current.request.execution_id == request.execution_id
            {
                let _ = sender.send(current.plan.mode);
            }
            prepared?;
            generation?.report()
        } else {
            let plan = CopyGenerationPlan::decide(request, None, false)?;
            if let Some(sender) = selected {
                let _ = sender.send(plan.mode);
            }
            MigrationReport {
                generation: None,
                execution_id: request.execution_id.clone(),
                filter_evaluated_at: request.filter_evaluated_at,
                source_cleanup: request.source_cleanup,
                target_history: request.binding.target_history,
                plan,
                phase: CopyGenerationPhase::Prepared,
                baseline_prepared: false,
            }
        };
        info!(mode=?report.plan.mode, target_cleanup=?report.plan.target_cleanup, reasons=?report.plan.reasons,
            filter_evaluated_at=report.filter_evaluated_at, generation=?report.generation, execution_id=%report.execution_id, "Migration execution plan");
        consumers.set_migration_report(report.clone()).await;
        root_metadata.capture().await?;
        let result = async {
            if let Some(retention) = report.plan.target_preservation() {
                consumers
                    .record_target_retention(
                        retention,
                        format!("本轮采用 Preserve，原因 {:?}；未展开的旧目标范围全部保留，不逐项回源查询，也不推断缺失删除或破坏性 rename", report.plan.reasons),
                    )
                    .await?;
            }
            // 任务边界隔离管线状态机的布局，避免继续嵌套到 CLI／Web 入口。
            match report.plan.mode {
                MigrationMode::Full => {
                    self.run_sync(observation_plan, app_config, consumers, database, root_metadata)
                        .boxed_local()
                        .await
                }
                MigrationMode::Incremental => {
                    self.run_incremental_sync(
                        observation_plan,
                        app_config,
                        consumers,
                        database.ok_or_else(|| AppError::ConfigError("增量迁移需要已准备的复制目录".into()))?,
                        root_metadata,
                    )
                    .boxed_local()
                    .await
                }
            }
        }
        .await;
        root_metadata.retain_capture_failure(result)
    }

    /// 先完成目标元数据和目录提交，再按本轮证明清理剩余源项。
    pub(super) async fn complete_persisted(
        &self, database: &ClickHouseDatabase, destination: Arc<StorageContext>, consumers: &ConsumerManager,
        root_metadata: &CopyRootMetadata, cleanup: Option<RemainingSourceCleanup>,
    ) -> Result<()> {
        completion::complete(
            database.clone(),
            destination.clone(),
            Some(consumers.task_statistics()),
            consumers.copy_database_execution(),
            Some(root_metadata),
        )
        .await?;
        if let Some(cleanup) = cleanup {
            cleanup.finish(database, &self.config.src_path, destination).await?;
        }
        Ok(())
    }
}

/// 编码根事实失败时仍提交失败终态，同时保留迁移和最终提交各自的错误。
async fn finish_generation(
    database: &ClickHouseDatabase, root_metadata: &CopyRootMetadata, consumers: &mut ConsumerManager,
    mut result: Result<()>, requested: bool,
) -> Result<()> {
    if let Some(outcome) = database.copy_generation_commit_result().await {
        consumers.set_generation_commit_result(outcome).await;
    }
    let phase = terminal_phase(&result, requested);
    let finalization = match root_metadata.snapshot() {
        Ok(snapshot) => database.finish_copy_generation(phase, snapshot).await,
        Err(error) => {
            // 原值编码错误也必须交付；仍尝试保存失败终态，不伪造根事实。
            result = match result {
                Ok(()) => Err(error),
                Err(source) => Err(AppError::MigrationAndRootMetadataFailed {
                    source: Box::new(source),
                    metadata: Box::new(error),
                }),
            };
            database.finish_copy_generation(CopyGenerationPhase::Failed, None).await
        }
    };
    if let Ok(generation) = database.current_copy_generation().await {
        let mut report = generation.report();
        if finalization.is_err() {
            report.phase = CopyGenerationPhase::Failed;
        }
        consumers.set_migration_report(report).await;
        if let Some(retention) = generation.incomplete_target_preservation()
            && let Err(source) = result
        {
            result = match consumers
                .record_target_retention(
                    retention,
                    "本轮迁移未完整收尾，未展开的旧目标范围全部保留，未逐项确认源缺失".into(),
                )
                .await
            {
                Ok(()) => Err(source),
                Err(reporting) => Err(AppError::MigrationReportingFailed {
                    source: Box::new(source),
                    reporting: Box::new(reporting),
                }),
            };
        }
    }
    match (result, finalization) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(source), Ok(())) => Err(source),
        (Ok(()), Err(source)) => Err(source.into()),
        (Err(source), Err(finalization)) => Err(AppError::MigrationFinalizationFailed {
            source: Box::new(source),
            finalization,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::task_stream::combine_copy_results;

    #[test]
    fn concurrent_phase_cancellation_preserves_independent_failures() {
        let stopped = || AppError::from(StorageError::Cancelled).in_copy_phase("full_copy_send");
        let cancelled = combine_copy_results([Err(stopped()), Err(stopped())]);
        assert_eq!(terminal_phase(&cancelled, true), CopyGenerationPhase::Cancelled);
        assert_eq!(terminal_phase(&cancelled, false), CopyGenerationPhase::Failed);
        let mixed = combine_copy_results([Err(stopped()), Err(AppError::ConfigError("invalid".into()))]);
        assert_eq!(terminal_phase(&mixed, true), CopyGenerationPhase::Failed);
    }

    #[test]
    fn only_confirmed_user_cancellation_changes_generation_phase() {
        let stopped = Err(AppError::CopyExecutionStopped {
            phase: "copy",
            source: Arc::new(StorageError::Cancelled.into()),
        });
        assert_eq!(terminal_phase(&stopped, true), CopyGenerationPhase::Cancelled);
        assert_eq!(terminal_phase(&stopped, false), CopyGenerationPhase::Failed);
        assert_eq!(terminal_phase(&Ok(()), true), CopyGenerationPhase::Completed);
        let failed = Err(AppError::ConfigError("invalid".into()));
        assert_eq!(terminal_phase(&failed, true), CopyGenerationPhase::Failed);
    }
}
