//! 清理本次选中且目标就绪的源项：普通对象可逐项先于入库，其他路线保留窗口及数据库收尾。

use std::{collections::HashMap, path::Path, sync::Arc, time::Duration};

use data_mover::model::{EntryIdentityKey, ObservedEntry, StoragePath};
use data_mover::storage::NamespaceReadPolicy;
use db::{ClickHouseDatabase, catalogue::CopyCatalogueEntry};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::consumer::ConsumerManager;
use crate::error::{AppError, CopyStep, Result, StorageError};
use crate::storage_factory::{StorageContext, StorageRole, open_existing, path};
use crate::task_stream::combine_copy_results;
use task_model::{SourcePresence, TargetRetention, TargetRetentionReason};

mod content;
mod history;
mod ready_files;
mod ready_window;
mod removal;
mod verification;

use history::HistoryCleanup;
pub(crate) use ready_files::{ReadyFileCleanup, can_stream_files};
pub(super) use ready_window::{CleanupConnections, EarlyCleanup, ReadyCleanupStage, finish_with_ready_cleanup};
use removal::remove_entry;

type CompletedChecks = HashMap<StoragePath, EntryIdentityKey>;

#[cfg(all(test, unix))]
mod real_tests;

#[derive(Clone)]
pub(crate) struct SourceCleanupCheck {
    read_policy: NamespaceReadPolicy,
    cancel: CancellationToken,
    verify_content: bool,
    coverage: CleanupCoverage,
}

impl SourceCleanupCheck {
    pub fn new(operation_timeout: Duration, recovery_window: Duration, cancel: CancellationToken) -> Self {
        Self {
            read_policy: NamespaceReadPolicy {
                operation_timeout,
                recovery_window,
                retry_interval: Duration::from_millis(100),
            },
            cancel,
            verify_content: false,
            coverage: CleanupCoverage::None,
        }
    }

    pub(crate) fn with_content_verification(mut self, enabled: bool) -> Self {
        self.verify_content = enabled;
        self
    }

    fn is_prechecked(&self, entry: &ObservedEntry) -> bool {
        match &self.coverage {
            CleanupCoverage::None => false,
            CleanupCoverage::Window(entries) => entries.get(entry.path()) == Some(&entry.identity_key()),
            CleanupCoverage::StreamedFiles => ready_files::ordinary_file(entry),
        }
    }
}

/// 仅本轮完整成功的逐项清理覆盖全部普通文件。窗口只覆盖身份匹配的条目。
#[derive(Clone, Default)]
enum CleanupCoverage {
    #[default]
    None,
    Window(Arc<CompletedChecks>),
    StreamedFiles,
}

/// 目标元数据和代次提交完成后，才允许执行剩余删源。
pub(super) struct RemainingSourceCleanup {
    source: Option<Arc<StorageContext>>,
    block_size: Option<usize>,
    check: SourceCleanupCheck,
}

impl RemainingSourceCleanup {
    pub(super) async fn finish(
        self, database: &ClickHouseDatabase, source_path: &str, destination: Arc<StorageContext>,
    ) -> Result<()> {
        let source = match self.source {
            Some(source) => source,
            None => Arc::new(
                open_existing(
                    source_path,
                    self.block_size.map(|size| size as u64),
                    StorageRole::Source,
                    self.check.read_policy.operation_timeout,
                    &self.check.cancel,
                )
                .await?,
            ),
        };
        remove_confirmed_sources(
            |sender| database.query_current_copy_entries(None, None, None, sender),
            source,
            destination,
            self.check,
        )
        .await
    }
}

/// 调用方必须先排空复制和数据库消费者，并完成目标目录元数据与代次提交。
pub(super) async fn remove_confirmed_sources<F: Future<Output = db::Result<()>>>(
    query_entries: impl FnOnce(mpsc::Sender<CopyCatalogueEntry>) -> F, source: Arc<StorageContext>,
    destination: Arc<StorageContext>, check: SourceCleanupCheck,
) -> Result<()> {
    let target = destination.storage().staged_destination()?;
    let target_history = check
        .cancel
        .run_until_cancelled(target.keeps_history())
        .await
        .ok_or(StorageError::Cancelled)??;
    let (sender, mut receiver) = mpsc::channel(32);
    let mut histories = HistoryCleanup::default();
    // 同一个任务内并发轮询，查询沿用本次复制的数据库恢复预算和取消作用域。
    let stop = check.cancel.child_token();
    let query = Box::pin(async {
        tokio::select! {
            biased;
            result = query_entries(sender) => {
                if result.is_err() {
                    stop.cancel();
                }
                result.map_err(AppError::from)
            }
            () = stop.cancelled() => Ok(()),
        }
    });
    let cleanup = async {
        // 查询失败时中断在途只读核验，已发出的删除仍等待结果。最后一个历史组使用父令牌收尾。
        let check = SourceCleanupCheck {
            cancel: stop.clone(),
            ..check.clone()
        };
        // 清理提前失败时释放阻塞的查询；正常结束也释放子令牌。
        let _guard = stop.clone().drop_guard();
        loop {
            let completion = tokio::select! {
                biased;
                () = stop.cancelled() => break,
                item = receiver.recv() => match item {
                    Some(item) => item,
                    None => break,
                },
            };
            let entry = completion.completion.item.entry.clone();
            if histories.has_other_path(entry.path()) {
                histories.finish(&source, &check).await?;
                if stop.is_cancelled() {
                    break;
                }
            }
            if target_history && entry.history().is_some() {
                histories
                    .observe(completion, &source, &destination, &check)
                    .await
                    .map_err(|source| {
                        AppError::copy_entry_failure(CopyStep::SourceCleanup, Path::new(entry.path().as_str()), source)
                    })?;
                continue;
            }
            if check.is_prechecked(&entry) {
                continue;
            }
            // 一旦清理失败就停止发出新删除，避免断连后继续扩大未知副作用。
            remove_entry(&source, &destination, &entry, &check, None)
                .await
                .map_err(|source| {
                    AppError::copy_entry_failure(CopyStep::SourceCleanup, Path::new(entry.path().as_str()), source)
                })?;
        }
        Ok(())
    };
    let (query, cleanup) = tokio::join!(query, cleanup);
    combine_copy_results([query.map_err(|error| histories.query_failed(error)), cleanup])?;
    if check.cancel.is_cancelled() {
        return Err(histories.query_failed(StorageError::Cancelled.into()));
    }
    histories.finish(&source, &check).await
}

/// 终态保留事件包含已识别路径；未观察到实际存在性的故障仍明确为 Unknown。
pub(crate) async fn report_failure(result: Result<()>, reports: &ConsumerManager) -> Result<()> {
    let Err(source) = result else {
        return result;
    };
    let Some((entry_path, failure)) = source.source_cleanup_entry() else {
        return Err(source);
    };
    let report = async {
        let storage = failure.storage_error().map(|error| match error {
            StorageError::HistoryCleanupVerification { source, .. } => source.as_ref(),
            other => other,
        });
        let reason = match storage {
            Some(StorageError::NamespaceRead(_)) => TargetRetentionReason::SourceQueryFailed,
            Some(StorageError::TargetPersistenceUnconfirmed { .. }) => {
                TargetRetentionReason::TargetPersistenceUnconfirmed
            }
            Some(StorageError::SourcePurgeRefused { .. } | StorageError::SourceHistoryCurrentUnconfirmed { .. }) => {
                TargetRetentionReason::SourceDeletionUnconfirmed
            }
            _ => TargetRetentionReason::StaleEvidence,
        };
        let mut retention = TargetRetention::entry(&path(entry_path)?, reason);
        if matches!(storage, Some(StorageError::SourceMetadataChanged { .. })) {
            retention.source_presence = SourcePresence::Present;
        }
        reports.record_target_retention(retention, source.to_string()).await
    }
    .await;
    match report {
        Ok(()) => Err(source),
        Err(reporting) => Err(AppError::MigrationReportingFailed {
            source: Box::new(source),
            reporting: Box::new(reporting),
        }),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;

#[cfg(all(test, unix))]
#[allow(clippy::unwrap_used)]
mod persistence_tests;

#[cfg(all(test, unix))]
#[allow(clippy::unwrap_used)]
mod purge_tests;

#[cfg(all(test, unix))]
#[allow(clippy::unwrap_used)]
mod content_tests;
