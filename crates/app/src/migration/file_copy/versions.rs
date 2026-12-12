//! 按目标版本策略发布数据或修复元数据。只有整项复制负责汇总失败，分段路径由历史 worker 汇总。
#[cfg(test)]
use data_mover::model::ObservedEntry;
use data_mover::model::{BackendKind, EntryKind};
use std::sync::Arc;
use task_model::observation::{EntryStatistics, ObservedItem};
use task_model::{
    ChangeKind, CopyCompletion, CopyReadiness, EntryChange, MetadataTargetVersion, StorageEntryMessage,
    TargetRetention, TargetRetentionReason,
};
use tracing::error;

use super::{
    CopyOptions, HdfsCopyContext, VersionFailureContext, metadata, namespace, selection, transfer,
    version_failure::confirmed_target_version,
};
use crate::broadcast::BroadcastForwarder;
use crate::error::{AppError, Result, StorageError};
use crate::storage_factory::StorageContext;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum VersionCopyScope<'a> {
    WholeEntry,
    SelectedVersion {
        change: EntryChange,
        target_history: bool,
        metadata_target: Option<&'a MetadataTargetVersion>,
    },
}

impl<'a> VersionCopyScope<'a> {
    /// 版本化目标的属性更新必须绑定已确认的目标版本。
    fn metadata_version(self, item: &ObservedItem, keep_history: bool) -> Result<Option<&'a str>> {
        let target = match self {
            VersionCopyScope::SelectedVersion { metadata_target, .. } => metadata_target,
            _ => None,
        };
        Ok(match target {
            Some(MetadataTargetVersion::Bound(version)) => Some(version.as_str()),
            Some(MetadataTargetVersion::Unconfirmed) | None if keep_history => {
                return Err(StorageError::TargetVersionUnconfirmed {
                    path: item.view().source_path()?,
                    source_version: item.view().version_id().to_owned(),
                }
                .into());
            }
            _ => None,
        })
    }
}

/// 首次元数据失败不阻断后续版本。数据失败接管最终原因，后续版本只报告被阻断。
#[derive(Default)]
enum VersionFailures {
    #[default]
    None,
    Metadata(StorageError),
    Blocked(StorageError),
}

impl VersionFailures {
    fn record(&mut self, error: StorageError, metadata_only: bool) {
        if !metadata_only {
            *self = Self::Blocked(error);
        } else if matches!(self, Self::None) {
            *self = Self::Metadata(error);
        }
    }

    fn finish(self) -> Result<()> {
        let (error, data_failed) = match self {
            Self::None => return Ok(()),
            Self::Metadata(error) => (error, false),
            Self::Blocked(error) => (error, true),
        };
        Err(AppError::ReportedCopyFailure {
            source: Box::new(AppError::StorageError(error)),
            data_failed,
        })
    }
}

async fn report_publication(
    broadcaster: &BroadcastForwarder<StorageEntryMessage>, item: ObservedItem, target_version: Option<String>,
    readiness: CopyReadiness, change: EntryChange,
) -> Result<()> {
    broadcaster
        .broadcast(StorageEntryMessage::CopyItemCompleted {
            completion: CopyCompletion {
                item,
                target_version,
                readiness,
            },
            change,
        })
        .await?;
    Ok(())
}

/// 全量与增量共用源端确认的逐版本顺序；每个目标版本提交后才发送对应的完成事件。
pub(crate) async fn copy_versions<I: Iterator<Item = ObservedItem> + Send>(
    items: I, from: &StorageContext, to: &StorageContext, options: CopyOptions, job_id: &str,
    broadcaster: &BroadcastForwarder<StorageEntryMessage>, scope: VersionCopyScope<'_>,
) -> Result<()> {
    let mut items = items.peekable();
    if scope == VersionCopyScope::WholeEntry
        && let Some(first) = items.peek()
        && selection::skip_unrepresentable(&first.entry, to, broadcaster).await?
    {
        return Ok(());
    }
    let (change, keep_history) = match scope {
        VersionCopyScope::SelectedVersion {
            change, target_history, ..
        } => (change, target_history),
        VersionCopyScope::WholeEntry => (
            EntryChange::New,
            to.storage().staged_destination()?.keeps_history().await?,
        ),
    };
    let hdfs = if to.storage().kind() == BackendKind::Hdfs {
        Some(HdfsCopyContext::from_job(job_id, options.transfer_mode)?)
    } else {
        None
    };
    let mut completed_entry = None;
    let mut logical_bytes = 0_u64;
    let mut failures = VersionFailures::default();
    for item in items {
        if !retain_version(&item, keep_history) {
            if item
                .view()
                .version()
                .is_some_and(|version| version.is_latest() && version.is_delete_marker())
            {
                let path = item.view().source_path()?;
                broadcaster
                    .broadcast(StorageEntryMessage::TargetPreserved {
                        retention: Box::new(TargetRetention::entry(
                            &path,
                            TargetRetentionReason::SourceDeletionUnconfirmed,
                        )),
                        reason: "源最新记录为删除标记；非版本化目标保留既有数据，未确认目标归属及完整历史缺失".into(),
                    })
                    .await?;
            }
            continue;
        }
        if let VersionFailures::Blocked(cause) = &failures {
            broadcaster
                .broadcast(StorageEntryMessage::CopyVersionFailed {
                    entry: item,
                    phase: "blocked_by_prior_version".into(),
                    backend: to.storage().kind(),
                    reason: format!("此前版本的数据复制失败，未执行此版本：{cause}"),
                    first_in_entry: false,
                })
                .await?;
            continue;
        }
        if scope == VersionCopyScope::WholeEntry
            && completed_entry
                .as_ref()
                .is_some_and(|completed| !Arc::ptr_eq(completed, &item.entry))
        {
            return Err(AppError::CopyError("WholeEntry 复制范围不能混入其他 entry".into()));
        }
        let result = if !to.storage().holds_directory_objects() && item.entry.kind() == EntryKind::Directory {
            namespace::create_dir_all(to.storage(), &item.entry).await.map(|_| None)
        } else if change == EntryChange::Changed(ChangeKind::MetadataOnly) {
            let version = scope.metadata_version(&item, keep_history)?;
            metadata::set_item_metadata(to.storage(), item.view().payload(), version, options.cancel.clone())
                .await
                .map(|_| version.map(str::to_owned))
        } else {
            transfer::copy_item(
                from,
                to,
                &item,
                &options,
                hdfs.as_ref().map(HdfsCopyContext::transfer_identity),
            )
            .await
        };
        let result = confirmed_target_version(
            result,
            item.view(),
            keep_history,
            change == EntryChange::Changed(ChangeKind::MetadataOnly),
        );
        let target_version = match result {
            Ok(version) => version,
            Err(error) => {
                if let Some(data) = error.published_data() {
                    report_publication(
                        broadcaster,
                        item.clone(),
                        data.destination_version.clone(),
                        CopyReadiness::DataOnly,
                        change,
                    )
                    .await?;
                }
                if matches!(scope, VersionCopyScope::SelectedVersion { .. }) {
                    return Err(error.into());
                }
                let context = VersionFailureContext::for_error(&error, from.storage().kind(), to.storage().kind());
                error!(
                    path = %item.entry.path(),
                    version = item.view().version_id(),
                    phase = %context.phase,
                    backend = ?context.backend,
                    error = %error,
                    "版本复制失败"
                );
                broadcaster
                    .broadcast(StorageEntryMessage::CopyVersionFailed {
                        entry: item,
                        phase: context.phase,
                        backend: context.backend,
                        reason: error.to_string(),
                        first_in_entry: matches!(failures, VersionFailures::None),
                    })
                    .await?;
                failures.record(error, context.metadata_only);
                continue;
            }
        };
        logical_bytes = logical_bytes
            .checked_add(item.view().payload().get_size())
            .ok_or_else(|| AppError::CopyError("所选版本的复制字节总量超出统计上限".into()))?;
        completed_entry.get_or_insert_with(|| Arc::clone(&item.entry));
        report_publication(broadcaster, item, target_version, CopyReadiness::Ready, change).await?;
    }
    failures.finish()?;
    if scope == VersionCopyScope::WholeEntry
        && let Some(entry) = completed_entry
    {
        broadcaster
            .broadcast(StorageEntryMessage::CopyEntryCompleted { entry, logical_bytes })
            .await?;
    }
    Ok(())
}

/// 借用原生历史选择目标实际保留的版本，不分配或复制版本列表。
#[cfg(test)]
pub(crate) fn selected_copy_items(
    entry: &Arc<ObservedEntry>, keep_history: bool,
) -> impl Iterator<Item = ObservedItem> + '_ {
    ObservedItem::all(entry).filter(move |item| retain_version(item, keep_history))
}
pub(crate) fn retain_version(item: &ObservedItem, keep_history: bool) -> bool {
    item.view()
        .version()
        .is_none_or(|record| keep_history || (record.is_latest() && !record.is_delete_marker()))
}
