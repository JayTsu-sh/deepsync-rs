//! 发布单个选中版本。历史分段、失败阻断和整项完成由 HistoryCopyWorker 管理。
use super::{CopyOptions, HdfsCopyContext, metadata, namespace, transfer, version_failure::confirmed_target_version};
use crate::broadcast::BroadcastForwarder;
use crate::error::{Result, StorageError};
use crate::storage_factory::StorageContext;
#[cfg(test)]
use data_mover::model::ObservedEntry;
use data_mover::model::{BackendKind, EntryKind};
#[cfg(test)]
use std::sync::Arc;
use task_model::observation::ObservedItem;
use task_model::{
    ChangeKind, CopyCompletion, CopyReadiness, EntryChange, MetadataTargetVersion, StorageEntryMessage,
    TargetRetention, TargetRetentionReason,
};

pub(crate) struct VersionSelection<'a> {
    pub change: EntryChange,
    pub target_history: bool,
    pub metadata_target: Option<&'a MetadataTargetVersion>,
}

impl<'a> VersionSelection<'a> {
    /// 版本化目标的属性更新必须绑定已确认的目标版本。
    fn metadata_version(&self, item: &ObservedItem) -> Result<Option<&'a str>> {
        Ok(match self.metadata_target {
            Some(MetadataTargetVersion::Bound(version)) => Some(version.as_str()),
            Some(MetadataTargetVersion::Unconfirmed) | None if self.target_history => {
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

pub(crate) async fn copy_version(
    item: ObservedItem, from: &StorageContext, to: &StorageContext, options: CopyOptions, job_id: &str,
    broadcaster: &BroadcastForwarder<StorageEntryMessage>, selection: VersionSelection<'_>,
) -> Result<()> {
    let change = selection.change;
    let keep_history = selection.target_history;
    let hdfs = if to.storage().kind() == BackendKind::Hdfs {
        Some(HdfsCopyContext::from_job(job_id, options.transfer_mode)?)
    } else {
        None
    };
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
        return Ok(());
    }
    let result = if !to.storage().holds_directory_objects() && item.entry.kind() == EntryKind::Directory {
        namespace::create_dir_all(to.storage(), item.entry.path(), options.cancel.as_ref())
            .await
            .map(|_| None)
    } else if change == EntryChange::Changed(ChangeKind::MetadataOnly) {
        let version = selection.metadata_version(&item)?;
        metadata::set_item_metadata(
            to.storage(),
            item.view().payload(),
            version,
            None,
            options.cancel.clone(),
        )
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
            return Err(error.into());
        }
    };
    report_publication(broadcaster, item, target_version, CopyReadiness::Ready, change).await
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
