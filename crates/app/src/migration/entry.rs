//! 普通增量条目的写入策略。历史版本由有序复制流程处理。
use data_mover::model::ObservedEntry;
use std::sync::Arc;
use task_model::{ChangeKind, ErrorEvent, ObservedEntryExt, StorageEntryMessage};
use tokio_util::sync::CancellationToken;
use tracing::{error, instrument, trace, warn};

use crate::broadcast::BroadcastForwarder;
use crate::error::{AppError, Result, StorageError};
use crate::migration::file_copy::local::{FileWrite, copy_file_for_job};
use crate::migration::file_copy::{
    CopyOptions, metadata as copy_metadata, namespace as copy_namespace, prepare_directory,
};
use crate::storage_factory::StorageContext;

pub(crate) struct EntryCopy<'a> {
    pub job_id: &'a str,
    pub job_dir: &'a str,
    pub options: CopyOptions,
    pub enable_acl: bool,
    pub is_source_reserved: bool,
    pub events: &'a BroadcastForwarder<StorageEntryMessage>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum EntryScope {
    Content,
    MetadataOnly,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RenameOutcome {
    Moved,
    Copied,
}

impl EntryCopy<'_> {
    /// 目录与软链接始终按命名空间规则处理，普通文件按变更范围选择写入方式。
    #[instrument(name = "process_entry", skip_all, fields(path = %entry.get_relative_path().display()))]
    pub(crate) async fn apply(
        &self, entry: &Arc<ObservedEntry>, src_storage: &StorageContext, dest_storage: &StorageContext,
        scope: EntryScope,
    ) -> Result<()> {
        let relative_path = entry.get_relative_path();
        let skip_data_copy = scope == EntryScope::MetadataOnly;
        if self
            .options
            .cancel
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
        {
            return Err(StorageError::Cancelled.into());
        }
        trace!(
            "Processing entry: {:?} with parameters: enable_integrity_check: {:?}, enable_acl: {:?}, is_source_reserved: {:?}",
            relative_path,
            !skip_data_copy && self.options.enable_integrity_check,
            self.enable_acl,
            self.is_source_reserved
        );
        if entry.history().is_some() && !skip_data_copy {
            return Err(AppError::ConfigError(
                "history must use the ordered version-copy workflow".into(),
            ));
        }
        if prepare_directory(entry, dest_storage).await? {
            trace!("Created directory: {:?}", relative_path);
        } else if entry.get_is_symlink() {
            match copy_namespace::read_symlink(src_storage.storage(), entry).await {
                Ok(target_path) => {
                    copy_namespace::create_symlink(
                        dest_storage.storage(),
                        entry,
                        &target_path,
                        self.options.cancel.as_ref(),
                    )
                    .await?;
                }
                Err(e) => {
                    error!("Failed to read symlink {:?}: {}", relative_path, e);
                    self.events
                        .broadcast(StorageEntryMessage::Error {
                            event: ErrorEvent::SymlinkOp,
                            path: relative_path.to_path_buf(),
                            entry: Some(Arc::clone(entry)),
                            reason: format!("{e}"),
                        })
                        .await?;
                    return Err(e.into());
                }
            }
        } else if skip_data_copy {
            // MetadataOnly 变更：chmod/chown 导致 mode/uid/gid 变了但内容未变，跳过 copy_file
            trace!("Skipping data copy (metadata-only change): {:?}", relative_path);
            copy_metadata::set_entry_metadata(dest_storage.storage(), entry, self.options.cancel.clone()).await?;
        } else {
            copy_file_for_job(
                src_storage,
                dest_storage,
                entry,
                self.options.clone(),
                self.job_id,
                self.job_dir,
                FileWrite::Incremental,
            )
            .await?;
        }
        Ok(())
    }

    /// 物理移动已确认后，只补齐源文件本轮发生的变化。复制回退已写入最新内容。
    pub(super) async fn apply_after_rename(
        &self, kind: ChangeKind, entry: &Arc<ObservedEntry>, source: &StorageContext, target: &StorageContext,
    ) -> Result<()> {
        if kind == ChangeKind::MetadataOnly {
            copy_metadata::set_entry_metadata(target.storage(), entry, self.options.cancel.clone()).await?;
        } else {
            copy_file_for_job(
                source,
                target,
                entry,
                self.options.clone(),
                self.job_id,
                self.job_dir,
                FileWrite::AfterRename,
            )
            .await?;
        }
        Ok(())
    }

    pub(crate) async fn rename_or_copy(
        &self, from: &ObservedEntry, to: &Arc<ObservedEntry>, source: &StorageContext, target: &StorageContext,
    ) -> Result<RenameOutcome> {
        if self.options.cancel.as_ref().is_some_and(|cancel| cancel.is_cancelled()) {
            return Err(StorageError::Cancelled.into());
        }
        match target
            .roles
            .namespace()?
            .rename(from.path(), to.path())
            .await
            .map_err(StorageError::from)
        {
            Ok(()) => return Ok(RenameOutcome::Moved),
            Err(error) if error.is_not_found() => {
                // 前轮可能完成了物理移动但未记账；从当前源复制，避免假定新目标内容可靠。
                warn!(from = %from.path(), to = %to.path(), %error, "Old target path missing; recovering rename by copying current source");
            }
            Err(error) => return Err(error.into()),
        }

        self.apply(to, source, target, EntryScope::Content).await?;
        Ok(RenameOutcome::Copied)
    }
}

#[cfg(test)]
mod completion_tests;
#[cfg(test)]
mod rename_tests;
