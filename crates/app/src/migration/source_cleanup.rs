//! 清理本次选中且目标就绪的源项：普通对象可逐项先于入库，其他路线保留窗口及数据库收尾。

use std::{collections::HashMap, path::Path, sync::Arc, time::Duration};

use data_mover::model::{EntryIdentityKey, ObservedEntry, StoragePath};
use data_mover::storage::NamespaceReadPolicy;
use db::ClickHouseDatabase;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;

use crate::consumer::ConsumerManager;
use crate::error::{AppError, CopyStep, Result, StorageError};
use crate::storage_factory::{StorageContext, StorageRole, create_storage_for_role, path};
use task_model::{SourcePresence, TargetRetention, TargetRetentionReason};

mod content;
mod history;
mod ready_files;
mod ready_window;
mod removal;
mod verification;

pub(crate) use ready_files::{ReadyFileCleanup, can_stream_files};
pub(super) use ready_window::{EarlyCleanup, FullCleanupStage};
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
    /// 增量跳过项尚未回读内容，删源前仍须执行用户选择的校验。
    pub(super) fn incremental(check: SourceCleanupCheck, block_size: Option<usize>, verify: bool) -> Self {
        Self {
            source: None,
            block_size,
            check: check.with_content_verification(verify),
        }
    }

    pub(super) async fn finish(
        self, database: &ClickHouseDatabase, source_path: &str, destination: Arc<StorageContext>,
    ) -> Result<()> {
        let source = match self.source {
            Some(source) => source,
            None => Arc::new(
                create_storage_for_role(
                    source_path,
                    self.block_size.map(|size| size as u64),
                    false,
                    StorageRole::Source,
                )
                .await?,
            ),
        };
        remove_confirmed_sources(database.clone(), source, destination, self.check).await
    }
}

/// 调用方必须先排空复制和数据库消费者，并完成目标目录元数据与代次提交。
pub(super) async fn remove_confirmed_sources(
    database: ClickHouseDatabase, source: Arc<StorageContext>, destination: Arc<StorageContext>,
    check: SourceCleanupCheck,
) -> Result<()> {
    let (sender, mut receiver) = mpsc::channel(32);
    let query = AbortOnDropHandle::new(tokio::spawn(async move {
        database.query_current_copy_entries(None, None, None, sender).await
    }));
    let target_history = destination.storage().staged_destination()?.keeps_history().await?;
    let mut histories = history::HistoryCleanup::default();
    while let Some(completion) = receiver.recv().await {
        let entry = completion.completion.item.entry.clone();
        if histories.has_other_path(entry.path()) {
            histories.finish(&source, &check).await?;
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
    query
        .await
        .map_err(AppError::from)
        .and_then(|result| result.map_err(AppError::from))
        .map_err(|error| histories.query_failed(error))?;
    histories.finish(&source, &check).await?;
    Ok(())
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
