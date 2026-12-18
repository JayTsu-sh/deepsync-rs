use super::metadata::update_link;
use crate::error::storage::{Result, StorageError};
use crate::storage_factory::{path, timestamp};
use async_trait::async_trait;
use data_mover::model::*;
use data_mover::storage::{ListRequest, ListingStream, create_dir::create_directory_all_with_namespace};
use std::path::{Path, PathBuf};
use task_model::ObservedEntryExt;
use tokio_util::sync::CancellationToken;

use data_mover::storage::{self, CreateDirectoryAllFailure, Namespace, SourceDescriptor, Storage, StorageRoleFailure};
#[cfg(unix)]
use std::os::unix::ffi::{OsStrExt, OsStringExt};
#[cfg(windows)]
use std::os::windows::ffi::{OsStrExt, OsStringExt};

// 逐级创建及冲突判定由 data-mover 处理。只在各次调用边界停止发出新写，等待已发出写入完成。
struct DirectoryCreation<'a> {
    inner: &'a dyn Namespace,
    cancel: &'a CancellationToken,
}

fn cancelled(path: &StoragePath, operation: Operation) -> StorageRoleFailure {
    StorageRoleFailure::Entry(
        EntryOperationFailure::new(
            path.clone(),
            operation,
            FailureClass::Cancelled,
            Transience::Transient,
            "目录创建已取消",
        )
        .unwrap_or_else(|_| unreachable!("固定诊断文本合法")),
    )
}

#[async_trait]
impl Namespace for DirectoryCreation<'_> {
    fn list(&self, request: ListRequest) -> ListingStream {
        self.inner.list(request)
    }

    async fn stat(&self, path: &StoragePath, fresh: bool) -> std::result::Result<SourceDescriptor, StorageRoleFailure> {
        tokio::select! {
            biased;
            () = self.cancel.cancelled() => Err(cancelled(path, Operation::Observe)),
            result = self.inner.stat(path, fresh) => result,
        }
    }

    async fn create_directory(&self, path: &StoragePath) -> std::result::Result<(), StorageRoleFailure> {
        if self.cancel.is_cancelled() {
            return Err(cancelled(path, Operation::Namespace));
        }
        self.inner.create_directory(path).await
    }
}

pub(crate) async fn create_dir_all(
    storage: &Storage, path: &StoragePath, cancel: Option<&CancellationToken>,
) -> Result<()> {
    let Some(cancel) = cancel else {
        return Ok(storage::create_directory_all(storage, path).await?);
    };
    let inner = storage
        .mutable_namespace(|caps| caps.create_directory)
        .map_err(CreateDirectoryAllFailure::from)?;
    let namespace = DirectoryCreation {
        inner: inner.as_ref(),
        cancel,
    };
    match create_directory_all_with_namespace(&namespace, path).await {
        Err(CreateDirectoryAllFailure::Role(StorageRoleFailure::Entry(error)))
            if error.class() == FailureClass::Cancelled =>
        {
            Err(StorageError::Cancelled)
        }
        result => result.map_err(StorageError::from),
    }
}

pub(crate) async fn prepare_local_directory(
    storage: &Storage, path: &StoragePath, cancel: Option<&CancellationToken>,
) -> Result<SourceDescriptor> {
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Err(StorageError::Cancelled);
    }
    let namespace = storage
        .mutable_namespace(|caps| caps.create_directory)
        .map_err(CreateDirectoryAllFailure::from)?;
    let refusal = match namespace.create_directory(path).await {
        Ok(()) => None,
        Err(failure) if matches!(&failure, StorageRoleFailure::Entry(entry) if entry.class() == FailureClass::NotFound) =>
        {
            // Linux mkdir 成功后设置权限也可能报 NotFound。先证明当前父路径缺失，
            // 仅对此情形重建路径；其余失败不重新提交叶子写入。
            let Some((parent, _)) = path.as_str().rsplit_once('/') else {
                return Err(CreateDirectoryAllFailure::from(failure).into());
            };
            let parent = StoragePath::new(parent)?;
            match stat_fresh(namespace.as_ref(), &parent, cancel).await {
                Err(error) if error.is_not_found() => {
                    if cancel.is_some_and(CancellationToken::is_cancelled) {
                        return Err(StorageError::Cancelled);
                    }
                    create_dir_all(storage, path, cancel).await?;
                    None
                }
                Err(error) if failed_beyond_entry(&error) => return Err(error),
                _ => return Err(CreateDirectoryAllFailure::from(failure).into()),
            }
        }
        Err(failure) if matches!(&failure, StorageRoleFailure::Entry(entry) if entry.class() == FailureClass::Conflict) => {
            Some(failure)
        }
        Err(failure) => return Err(CreateDirectoryAllFailure::from(failure).into()),
    };
    let current = stat_fresh(namespace.as_ref(), path, cancel).await;
    let Some(refusal) = refusal else {
        return current;
    };
    // 仅复用已存在的真实目录。权限错误可能发生在创建后的 chmod 或同步阶段。
    match &current {
        Ok(descriptor) if descriptor.kind == EntryKind::Directory => current,
        Err(error) if failed_beyond_entry(error) => current,
        _ => Err(CreateDirectoryAllFailure::from(refusal).into()),
    }
}

fn failed_beyond_entry(error: &StorageError) -> bool {
    match error {
        StorageError::Cancelled | StorageError::Role(StorageRoleFailure::Session(_)) => true,
        StorageError::Role(StorageRoleFailure::Entry(entry)) => matches!(
            entry.class(),
            FailureClass::Cancelled
                | FailureClass::Connectivity
                | FailureClass::Authentication
                | FailureClass::Throttled
        ),
        _ => false,
    }
}

pub(crate) async fn stat_fresh(
    namespace: &dyn Namespace, path: &StoragePath, cancel: Option<&CancellationToken>,
) -> Result<SourceDescriptor> {
    read_only(cancel, namespace.stat(path, true)).await
}

/// 仅允许取消无副作用的读取。已提交的写入必须等待结果。
pub(crate) async fn read_only<T>(
    cancel: Option<&CancellationToken>, reading: impl Future<Output = std::result::Result<T, StorageRoleFailure>>,
) -> Result<T> {
    match cancel {
        Some(cancel) => tokio::select! {
            biased;
            () = cancel.cancelled() => Err(StorageError::Cancelled),
            result = reading => result.map_err(StorageError::from),
        },
        None => reading.await.map_err(StorageError::from),
    }
}

/// 只移除目录本身的零字节对象，保留同前缀下所有后代及历史对象。
#[cfg(any(feature = "remote", test))]
pub(crate) async fn remove_directory_marker(storage: &Storage, entry: &ObservedEntry) -> Result<()> {
    if !storage.holds_directory_objects() {
        return Ok(());
    }
    let marker = StoragePath::new(format!("{}/", entry.path().as_str())).map_err(StorageError::from)?;
    let namespace = storage.namespace().map_err(StorageError::from)?;
    let object = match namespace.stat(&marker, false).await.map_err(StorageError::from) {
        Ok(object) => object,
        Err(error) if error.is_not_found() => return Ok(()),
        Err(error) => return Err(error),
    };
    if object.kind == EntryKind::File && object.size == Some(0) {
        namespace.delete(&marker).await.map_err(StorageError::from)?;
    }
    Ok(())
}

#[cfg(any(feature = "remote", test))]
pub(crate) async fn delete_file(storage: &Storage, path: &StoragePath) -> Result<()> {
    Ok(storage.namespace()?.delete(path).await?)
}

fn verify_link_target(entry: &ObservedEntry, target: &SymlinkTarget) -> Result<()> {
    if entry.symlink_target() != Some(target) {
        return Err(StorageError::SymlinkTargetChanged {
            path: entry.path().clone(),
        });
    }
    Ok(())
}

pub(crate) async fn read_symlink(
    storage: &Storage, entry: &ObservedEntry, cancel: Option<&CancellationToken>,
) -> Result<PathBuf> {
    let target = read_only(cancel, storage.namespace()?.read_link(entry.path())).await?;
    verify_link_target(entry, &target)?;
    #[cfg(unix)]
    {
        Ok(std::ffi::OsString::from_vec(target.as_bytes().to_vec()).into())
    }
    #[cfg(windows)]
    {
        if target.encoding() == SymlinkTargetEncoding::WindowsWide {
            let wide: Vec<_> = target
                .as_bytes()
                .chunks_exact(2)
                .map(|v| u16::from_le_bytes([v[0], v[1]]))
                .collect();
            Ok(std::ffi::OsString::from_wide(&wide).into())
        } else {
            Ok(String::from_utf8(target.as_bytes().to_vec())
                .map_err(StorageError::from)?
                .into())
        }
    }
}

pub(crate) fn checked_link_target(entry: &ObservedEntry, target: &Path) -> Result<SymlinkTarget> {
    #[cfg(unix)]
    let bytes = { target.as_os_str().as_bytes().to_vec() };
    #[cfg(windows)]
    let bytes = {
        target
            .as_os_str()
            .encode_wide()
            .flat_map(u16::to_le_bytes)
            .collect::<Vec<_>>()
    };
    let encoding = if cfg!(windows) {
        SymlinkTargetEncoding::WindowsWide
    } else {
        SymlinkTargetEncoding::UnixBytes
    };
    let target = SymlinkTarget::new(encoding, bytes)?;
    verify_link_target(entry, &target)?;
    Ok(target)
}

pub(crate) async fn create_symlink(
    storage: &Storage, entry: &ObservedEntry, target: &Path, cancel: Option<&CancellationToken>,
) -> Result<()> {
    let check_active = || {
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            return Err(StorageError::Cancelled);
        }
        Ok(())
    };
    check_active()?;
    let name = path(entry.get_relative_path())?;
    let target = checked_link_target(entry, target)?;
    if let Some(parent) = entry.get_relative_path().parent() {
        create_dir_all(storage, &path(parent)?, cancel).await?;
    }
    // 原值相同只能绑定写入。后端拒绝时保留原链接，不能退回删除重建。
    check_active()?;
    let namespace = storage.namespace()?;
    match stat_fresh(namespace.as_ref(), &name, cancel).await {
        Ok(current)
            if current.kind == EntryKind::Symlink && read_only(cancel, namespace.read_link(&name)).await? == target =>
        {
            return update_link(storage, entry, &current, &cancel.cloned().unwrap_or_default()).await;
        }
        Ok(_) => {
            check_active()?;
            namespace.delete(&name).await?;
        }
        Err(error) if error.is_not_found() => {}
        Err(error) => return Err(error),
    }
    check_active()?;
    Ok(namespace
        .create_symlink(storage::CreateSymlinkRequest {
            path: name,
            target,
            uid: entry.get_uid(),
            gid: entry.get_gid(),
            accessed: Some(timestamp(entry.get_atime())),
            modified: Some(timestamp(entry.get_mtime())),
        })
        .await?)
}
