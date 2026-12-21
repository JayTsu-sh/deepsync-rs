//! 文件发布、目录准备和目标能力检查。逐版本写入与完成事件由 versions 管理。
use crate::copy_bytes::CopyBytes;
use data_mover::model::{BackendKind, EntryKind, ObservedEntry};
use data_mover::qos::QosManager;
#[cfg(any(feature = "remote", test))]
use data_mover::storage::{CopiedValueTarget, InlineOwnership};
use data_mover::transfer::TransferPolicy;
use std::sync::Arc;
use task_model::{ObservedEntryExt, TransferMode};
use tokio_util::sync::CancellationToken;

use crate::byte_resume::CommitCallback;
use crate::storage_factory::StorageContext;

use crate::error::{AppError, Result};
#[cfg(any(feature = "remote", test))]
use crate::error::{StorageError, storage};

pub(super) mod local;
pub(crate) mod metadata;
pub(crate) mod namespace;
pub(crate) mod selection;
pub(crate) mod transfer;
mod version_failure;
mod versions;

pub(crate) use transfer::CopiedPublication;
pub(super) use version_failure::VersionFailureContext;
#[cfg(test)]
pub(crate) use versions::selected_copy_items;
pub(crate) use versions::{VersionSelection, copy_version, retain_version};

#[cfg(test)]
mod metadata_copy_tests;
#[cfg(test)]
mod transfer_contract_tests;
#[cfg(test)]
mod verification_cancel_tests;

#[derive(Clone, Default)]
pub struct CopyOptions {
    pub transfer_mode: TransferMode,
    pub qos: Option<QosManager>,
    pub enable_integrity_check: bool,
    pub bytes_counter: Option<Arc<CopyBytes>>,
    pub cancel: Option<CancellationToken>,
}

/// 接收端只能复用目录页里见过的链接。属性写入继续绑定该身份，跳过只做只读核验。
#[cfg(any(feature = "remote", test))]
pub(super) async fn reuse_link(
    dest: &StorageContext, source: &ObservedEntry, observed: Option<&ObservedEntry>, update: bool,
    cancel: &CancellationToken,
) -> storage::Result<()> {
    let changed = || StorageError::TargetPublicationChanged {
        path: source.path().clone(),
        source: None,
    };
    let expected = observed.ok_or_else(changed)?;
    let namespace = dest.storage().namespace()?;
    if !update {
        let raw = namespace::read_only(Some(cancel), namespace.read_link(source.path())).await?;
        if Some(&raw) != source.symlink_target() {
            return Err(changed());
        }
    }
    let current = namespace::stat_fresh(namespace.as_ref(), source.path(), Some(cancel)).await?;
    if current.kind != EntryKind::Symlink
        || expected.source_identity().stable_bytes().is_none()
        || current.source_identity.identity_key() != expected.identity_key()
    {
        return Err(changed());
    }
    if update {
        metadata::update_link(dest.storage(), source, &current, cancel).await?;
    } else {
        let modified = current.inline_timestamps().and_then(|time| time.modified);
        let owner = expected.get_uid().zip(expected.get_gid());
        if expected.modified() != modified || owner.is_some_and(|pair| {
            !matches!(current.inline_ownership, Some(InlineOwnership::Known(value)) if pair == (value.uid, value.gid))
        }) {
            return Err(changed());
        }
    }
    Ok(())
}

pub(crate) const fn transfer_policy(mode: TransferMode) -> TransferPolicy {
    match mode {
        TransferMode::Checkpoint => TransferPolicy::Checkpointed,
        TransferMode::Direct => TransferPolicy::Direct,
    }
}

/// 一次 HDFS 目标复制所需的调用方恢复参数。
#[derive(Clone)]
pub(crate) struct HdfsCopyContext {
    transfer_identity: String,
    mode: TransferMode,
    on_committed: CommitCallback,
}

impl HdfsCopyContext {
    pub(crate) fn from_job(job_id: &str, mode: TransferMode) -> Result<Self> {
        if job_id.trim().is_empty() {
            return Err(AppError::ConfigError(
                "HDFS recoverable copy requires a stable job identity".to_string(),
            ));
        }
        Ok(Self {
            transfer_identity: job_id.to_string(),
            mode,
            on_committed: Arc::new(|_, _| {}),
        })
    }

    pub(crate) fn with_commit_callback(mut self, on_committed: CommitCallback) -> Self {
        self.on_committed = on_committed;
        self
    }

    pub(crate) fn transfer_identity(&self) -> &str {
        &self.transfer_identity
    }

    pub(crate) const fn transfer_mode(&self) -> TransferMode {
        self.mode
    }
}

/// 复制契约取决于已连接目标实例的能力，不受扫描展示开关影响。
#[cfg(any(feature = "remote", test))]
pub(crate) fn copied_tags_required(to: &StorageContext) -> storage::Result<bool> {
    Ok(to
        .storage()
        .staged_destination()?
        .copied_metadata_target()
        .is_some_and(|target| target.tags == CopiedValueTarget::Supported))
}

/// 真实目录由 namespace 创建；虚拟目录无需落地，目录标记交给普通文件传输。
pub(crate) async fn prepare_directory(
    entry: &ObservedEntry, to: &StorageContext, cancel: Option<&CancellationToken>,
) -> Result<bool> {
    if entry.kind() != EntryKind::Directory {
        return Ok(false);
    }
    if to.storage().holds_directory_objects() {
        return Ok(entry.directory_marker_object().is_none());
    }
    namespace::create_dir_all(to.storage(), entry.path(), cancel).await?;
    Ok(true)
}

pub(crate) async fn copy_file(
    from: &StorageContext, to: &StorageContext, entry: &Arc<ObservedEntry>, mut options: CopyOptions,
    hdfs: Option<&HdfsCopyContext>,
) -> Result<Option<CopiedPublication>> {
    if to.roles.kind() == BackendKind::Hdfs {
        let context = hdfs
            .ok_or_else(|| AppError::ConfigError("HDFS recoverable copy requires a stable job identity".to_string()))?;
        options.transfer_mode = context.transfer_mode();
        transfer::copy_current(from, to, entry, &options, Some(context.transfer_identity())).await?;
        (context.on_committed)(0, ObservedEntryExt::get_size(entry.as_ref()));
        Ok(None)
    } else {
        Ok(transfer::copy_entry(from, to, entry, options).await?)
    }
}

#[cfg(test)]
mod tests;
