use crate::migration::file_copy::CopyOptions;
use crate::scan::observe_path_with_read_policy;
// 标准库
use crate::scan::source::WalkOptions;
use data_mover::model::StoragePath;
use data_mover::tar_pack::{self, TarRequest};
use data_mover::transfer::TransferPolicy;
use std::path::Path;
use std::sync::Arc;
use task_model::ObservedEntryExt;

// 内部模块
use crate::error::StorageError;
use crate::scan::source::WalkDirAsyncIterator;
use crate::storage_factory::StorageContext;
use data_mover::model::ObservedEntry;
use data_mover::storage::NamespaceReadPolicy;
use task_model::StorageEntryMessage;
// 外部crate
use tracing::{debug, info};

use crate::error::{AppError, Result};

/// 将源端目录打包为 .tar 文件写入目标端
///
/// 两阶段流程：
/// 1. 子 walkdir 收集目录下所有条目 + 计算 tar 总大小
/// 2. 使用原生归档引擎流式打包；清单与后续通知共享同一不可变切片
///
/// # 返回值
/// - `tar_entry`: 已发布目标 .tar 文件的原生观察
/// - `manifest_list`: tar 内所有条目的列表（供后续写入 manifest 表）
pub async fn pack_directory(
    src_storage: &StorageContext, dest_storage: &StorageContext, dir_entry: &ObservedEntry, is_source_reserved: bool,
    options: &CopyOptions, policy: NamespaceReadPolicy,
) -> Result<(ObservedEntry, Arc<[Arc<ObservedEntry>]>)> {
    if !is_source_reserved {
        return Err(AppError::ConfigError(
            "打包移动需要逐项清单确认与校验，不能递归删除源目录".into(),
        ));
    }
    let dir_path = dir_entry.get_relative_path();

    info!("Pack directory: {:?}", dir_path);

    // ── 阶段 1：收集子条目 + 计算 tar 大小 ──
    let cancel = options.cancel.clone().unwrap_or_default();
    if cancel.is_cancelled() {
        return Err(StorageError::Cancelled.into());
    }
    let iterator = src_storage
        .walkdir(
            Some(dir_entry.get_relative_path()),
            WalkOptions {
                operation_timeout: Some(policy.operation_timeout),
                cancel: Some(cancel.clone()),
                ..WalkOptions::default()
            },
        )
        .await?;
    let manifest_list: Arc<[Arc<ObservedEntry>]> = collect_entries(iterator).await?.into();

    debug!("Collected {} entries for packing {:?}", manifest_list.len(), dir_path);

    let tar_relative_path =
        StoragePath::new(format!("{}.tar", dir_entry.path().as_str())).map_err(StorageError::from)?;
    let request = TarRequest {
        source: src_storage.storage().clone(),
        destination: dest_storage.storage().clone(),
        entries: Arc::clone(&manifest_list),
        final_path: tar_relative_path.clone(),
        cancel: cancel.child_token(),
        transfer_policy: TransferPolicy::Direct,
        source_qos: options
            .qos
            .as_ref()
            .map(|qos| qos.source_group(src_storage.block_size()))
            .transpose()
            .map_err(StorageError::from)?,
    };
    let outcome = tar_pack::pack(request).await.map_err(StorageError::from)?;
    let tar_size = outcome.transferred_bytes;
    if let Some(counter) = &options.bytes_counter {
        counter.add_published(tar_size);
    }

    info!(
        "Pack complete: {:?} -> {:?} ({} bytes, {} entries)",
        dir_path,
        Path::new(tar_relative_path.as_str()),
        tar_size,
        manifest_list.len()
    );

    // 归档是目标端已经发布的真实文件，读取其原生观察，不能借用源目录身份拼造条目。
    let tar_entry = observe_path_with_read_policy(
        dest_storage.storage(),
        Path::new(tar_relative_path.as_str()),
        None,
        policy,
        &cancel,
    )
    .await?;

    Ok((tar_entry, manifest_list))
}

/// 从 walkdir 迭代器收集所有条目
async fn collect_entries(iterator: WalkDirAsyncIterator) -> Result<Vec<Arc<ObservedEntry>>> {
    let mut entries = Vec::new();
    let mut enumeration_error = None;
    while let Some(message) = iterator.next().await {
        match message {
            StorageEntryMessage::Scanned(entry) => {
                entries.push(entry);
            }
            StorageEntryMessage::Error {
                event, path, reason, ..
            } => {
                enumeration_error.get_or_insert_with(|| {
                    AppError::ScanError(format!(
                        "Subdirectory enumeration failed ({event}) at {}: {reason}",
                        path.display()
                    ))
                });
            }
            _ => {}
        }
    }
    iterator.wait_for_producer().await;
    if let Some(error) = iterator.take_error() {
        return Err(error.into());
    }
    if let Some(error) = enumeration_error {
        return Err(error);
    }
    Ok(entries)
}

#[cfg(test)]
pub(crate) fn test_policy() -> NamespaceReadPolicy {
    use std::time::Duration;
    NamespaceReadPolicy {
        operation_timeout: Duration::from_secs(2),
        recovery_window: Duration::from_secs(3),
        retry_interval: Duration::from_millis(100),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::copy_bytes::CopyBytes;
    use crate::scan::observe_path;
    use crate::storage_factory::{CreateStorageOptions, create_storage};
    use crate::task_stream::AsyncReceiver;
    use task_model::ErrorEvent;
    use tokio::task::yield_now;
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn archive_manifest_requires_a_successful_producer_exit() {
        let (sender, receiver) = async_channel::bounded(1);
        let producer = tokio::spawn(async move {
            drop(sender);
            yield_now().await;
            panic!("manifest worker stopped");
        });
        let iterator = AsyncReceiver::new(receiver).with_producer(producer, CancellationToken::new());
        assert!(collect_entries(iterator).await.is_err());
    }

    #[tokio::test]
    async fn an_enumeration_error_cannot_become_a_successful_tar_manifest() {
        let (sender, receiver) = async_channel::bounded(1);
        sender
            .send(StorageEntryMessage::Error {
                event: ErrorEvent::Scan,
                path: "unreadable".into(),
                entry: None,
                reason: "listing interrupted".into(),
            })
            .await
            .unwrap();
        drop(sender);
        assert!(collect_entries(AsyncReceiver::new(receiver)).await.is_err());
    }

    #[tokio::test]
    async fn packaged_directory_keeps_native_manifest_and_checked_pax_content() -> Result<()> {
        let source_root = tempfile::tempdir()?;
        let target_root = tempfile::tempdir()?;
        std::fs::create_dir(source_root.path().join("tree"))?;
        let name = format!("{}.bin", "long".repeat(35));
        let source_path = source_root.path().join("tree").join(&name);
        std::fs::write(&source_path, b"archive")?;
        let source = create_storage(
            source_root.path().to_str().unwrap(),
            CreateStorageOptions::new(Some(1024), false),
        )
        .await?;
        let target = create_storage(target_root.path().to_str().unwrap(), CreateStorageOptions::default()).await?;
        let directory = observe_path(source.storage(), Path::new("tree")).await?;
        let counter = Arc::new(CopyBytes::default());
        let policy = test_policy();
        let stop = CancellationToken::new();
        stop.cancel();
        let mut options = CopyOptions {
            bytes_counter: Some(Arc::clone(&counter)),
            cancel: Some(stop),
            ..Default::default()
        };
        let stopped = pack_directory(&source, &target, &directory, true, &options, policy).await;
        assert!(stopped.is_err_and(|error| error.is_confirmed_cancellation()));
        assert!(!target_root.path().join("tree.tar").exists());
        options.cancel = None;
        let (tar_entry, manifest) = pack_directory(&source, &target, &directory, true, &options, policy).await?;
        let archive = std::fs::read(target_root.path().join("tree.tar"))?;
        assert_eq!(tar_entry.path().as_str(), "tree.tar");
        assert_eq!(tar_entry.get_size(), archive.len() as u64);
        assert_eq!(counter.published(), archive.len() as u64);
        assert!(archive.len() > 2048);
        assert!(archive.windows(name.len()).any(|bytes| bytes == name.as_bytes()));
        assert!(archive.windows(7).any(|bytes| bytes == b"archive"));
        assert!(
            manifest
                .iter()
                .any(|entry| entry.path().as_str() == format!("tree/{name}"))
        );
        assert_eq!(std::fs::read(source_path)?, b"archive");
        Ok(())
    }
}
