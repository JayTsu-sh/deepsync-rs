use crate::scan::observe_path_with_read_policy;
use data_mover::model::ObservationPlan;
use data_mover::redact_storage_url;
use data_mover::storage::NamespaceReadPolicy;
// 标准库
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::error::StorageError;
use crate::scan::source::{WalkDirAsyncIterator, WalkOptions, deliver};
use crate::storage_factory::StorageContext;
use task_model::{ErrorEvent, StorageEntryMessage};
use tokio_util::sync::CancellationToken;
// 外部crate
use tracing::{Instrument, error, info, info_span};

// 内部模块
use crate::config::{FileList, ScanConfig};
use crate::error::Result;
use crate::storage_factory::{StorageRole, open_existing};

/// 目录遍历器 - 提供通用的目录遍历功能
pub struct DirectoryWalker {
    config: ScanConfig,
    cancel: Option<CancellationToken>,
    read_policy: NamespaceReadPolicy,
}

impl DirectoryWalker {
    /// 创建一个新的目录遍历器
    pub fn new(config: ScanConfig) -> Self {
        Self {
            config,
            cancel: None,
            // 独立调用默认不重试；复制任务显式传入配置中的检测与恢复预算。
            read_policy: NamespaceReadPolicy {
                operation_timeout: Duration::from_secs(30),
                recovery_window: Duration::ZERO,
                retry_interval: Duration::from_millis(100),
            },
        }
    }

    /// 取消本次枚举，不反向取消调用方持有的任务信号。
    pub(crate) fn with_cancellation(mut self, cancel: Option<CancellationToken>) -> Self {
        self.cancel = cancel;
        self
    }

    pub(crate) fn with_read_policy(mut self, policy: NamespaceReadPolicy) -> Self {
        self.read_policy = policy;
        self
    }

    async fn source_storage(&self) -> Result<StorageContext> {
        open_existing(
            &self.config.path,
            None,
            StorageRole::Source,
            self.read_policy.operation_timeout,
            &self.cancel.clone().unwrap_or_default(),
        )
        .await
    }

    /// 开始遍历目录
    pub async fn walk(&self) -> Result<WalkDirAsyncIterator> {
        // 检查是否有file_list参数
        if let Some(list) = &self.config.file_list {
            info!("Using file list from: {}", list.selection().path);

            // 创建存储实例
            let storage = self.source_storage().await?;

            // 从文件列表创建迭代器
            Ok(walkdir_from_file_list(
                storage,
                list.clone(),
                self.config.observation_plan,
                self.read_policy,
                self.cancel
                    .as_ref()
                    .map(CancellationToken::child_token)
                    .unwrap_or_default(),
            ))
        } else {
            // 使用现有的walkdir扫描方式
            let depth = if self.config.depth > 0 {
                Some(self.config.depth as usize)
            } else {
                None
            };

            // 先实例化存储，再调用实例方法遍历目录
            info!(
                "Attempting to create storage for directory walk with concurrency: {}, path: {}",
                self.config.concurrency,
                redact_storage_url(&self.config.path)
            );
            let storage = self.source_storage().await?;
            let walkdir_iter = storage
                .walkdir(
                    None,
                    WalkOptions {
                        cancel: self.cancel.clone(),
                        filter_time_anchor: self.config.filter_time_anchor,
                        observation_plan: self.config.observation_plan,
                        metadata_scope: self.config.metadata_scope,
                        // 目录项可能已触发写入。只有清单点查可以使用同一策略的恢复窗口。
                        operation_timeout: Some(self.read_policy.operation_timeout),
                        recovery_window: None,
                        depth,
                        match_expressions: self.config.match_expressions.clone(),
                        exclude_expressions: self.config.exclude_expressions.clone(),
                        concurrency: self.config.concurrency,
                        include_tags: self.config.include_tags,
                        packaged: self.config.packaged,
                        package_depth: self.config.package_depth,
                    },
                )
                .await?;

            Ok(walkdir_iter)
        }
    }
}

/// 只消费准入阶段固定的路径，执行期间不再打开清单。
fn walkdir_from_file_list(
    storage: StorageContext, list: FileList, plan: Option<ObservationPlan>, policy: NamespaceReadPolicy,
    cancel: CancellationToken,
) -> WalkDirAsyncIterator {
    let (tx, rx) = async_channel::bounded(1000);
    let terminal_error = Arc::new(Mutex::new(None));
    let stored_error = terminal_error.clone();

    // 启动一个异步任务，遍历文件列表并发送StorageEntryMessage
    let span = info_span!("dir_walker");
    let producer_cancel = cancel.clone();
    let task = tokio::spawn(
        async move {
            let cancel_on_drop = producer_cancel.clone().drop_guard();
            for file_path in list.paths() {
                if producer_cancel.is_cancelled() {
                    stored_error
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .get_or_insert(StorageError::Cancelled);
                    break;
                }
                // 尝试获取文件的ObservedEntry
                let observation =
                    observe_path_with_read_policy(storage.storage(), file_path, plan, policy, &producer_cancel).await;
                match observation {
                    Ok(metadata) => {
                        // 发送Scanned消息到通道
                        let msg = StorageEntryMessage::Scanned(std::sync::Arc::new(metadata));
                        if !deliver(&tx, &producer_cancel, msg).await {
                            stored_error
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                .get_or_insert(StorageError::Cancelled);
                            break;
                        }
                    }
                    Err(e) => {
                        error!("Failed to get metadata for file {:?}: {}", file_path, e);
                        let reason = e.to_string();
                        stored_error
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .get_or_insert(e);
                        // 发送错误消息到通道
                        let msg = StorageEntryMessage::Error {
                            event: ErrorEvent::Scan,
                            path: file_path.clone(),
                            entry: None,
                            reason,
                        };
                        deliver(&tx, &producer_cancel, msg).await;
                        break;
                    }
                }
            }
            if producer_cancel.is_cancelled() {
                stored_error
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .get_or_insert(StorageError::Cancelled);
            }
            cancel_on_drop.disarm();
        }
        .instrument(span),
    );

    WalkDirAsyncIterator::new(rx)
        .with_error(terminal_error)
        .with_producer(task, cancel)
}

#[cfg(windows)]
pub async fn walkdir(config: ScanConfig) -> Result<crate::scan::source::WalkDirAsyncIterator> {
    let walker = DirectoryWalker::new(config);
    walker.walk().await
}

#[cfg(all(test, unix))]
#[path = "dir_walker/file_list_real_tests.rs"]
mod file_list_real_tests;

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::error::AppError;
    use crate::{
        config::initialize_scan_config,
        scan::ScanType,
        storage_factory::{StorageRole, create_storage_for_role},
    };
    use std::path::PathBuf;
    use std::time::Duration;
    use std::{
        fs::{File, FileTimes},
        time::UNIX_EPOCH,
    };
    use task_model::ObservedEntryExt;
    use tokio::fs;

    #[tokio::test]
    async fn ordinary_walk_uses_the_selected_read_deadline() -> Result<()> {
        let root = tempfile::tempdir()?;
        let config = initialize_scan_config(
            "deadline",
            root.path().to_str().unwrap(),
            0,
            ScanType::Full,
            &None,
            &None,
            1,
            false,
            None,
            false,
            0,
        )?;
        let walker = DirectoryWalker::new(config).with_read_policy(NamespaceReadPolicy {
            operation_timeout: Duration::ZERO,
            recovery_window: Duration::from_secs(3),
            retry_interval: Duration::from_millis(100),
        });
        assert!(matches!(
            walker.walk().await,
            Err(AppError::StorageError(StorageError::ScanSetup(_)))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn directory_open_preserves_backend_error_and_honours_precancellation() -> Result<()> {
        let config = initialize_scan_config(
            "open",
            "nfs://",
            0,
            ScanType::Full,
            &None,
            &None,
            1,
            false,
            None,
            false,
            0,
        )?;
        let walker = DirectoryWalker::new(config);
        let error = walker.walk().await.err().unwrap();
        assert!(
            matches!(error, AppError::StorageError(StorageError::BackendConnect(_))),
            "{error:?}"
        );
        let stop = CancellationToken::new();
        stop.cancel();
        let error = walker.with_cancellation(Some(stop)).walk().await.err().unwrap();
        assert!(
            matches!(error, AppError::StorageError(StorageError::Cancelled)),
            "{error:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn file_list_metadata_failure_is_not_a_successful_end_of_enumeration() -> Result<()> {
        let root = tempfile::tempdir()?;
        let paths = root.path().join("files.txt");
        fs::write(&paths, b"missing-file\n").await?;
        let storage = create_storage_for_role(root.path().to_str().unwrap(), None, false, StorageRole::Source).await?;
        let iterator = walkdir_from_file_list(
            storage,
            FileList::load(paths.to_str().unwrap(), &CancellationToken::new()).await?,
            None,
            NamespaceReadPolicy {
                operation_timeout: Duration::from_secs(1),
                recovery_window: Duration::from_secs(3),
                retry_interval: Duration::from_millis(100),
            },
            CancellationToken::new(),
        );
        while iterator.next().await.is_some() {}
        assert!(iterator.take_error().is_some_and(|error| error.is_not_found()));
        Ok(())
    }

    #[tokio::test]
    async fn migration_scan_uses_one_explicit_filter_clock() -> Result<()> {
        let root = tempfile::tempdir()?;
        let payload = root.path().join("payload");
        fs::write(&payload, b"window-bound").await?;
        File::options()
            .write(true)
            .open(&payload)?
            .set_times(FileTimes::new().set_modified(UNIX_EPOCH + Duration::from_secs(10 * 86_400)))?;
        // 两种迁移入口共用 DirectoryWalker；时钟远离当前时间，避免实时回退也通过测试。
        for mode in [ScanType::Full, ScanType::Incremental] {
            for (anchor, expected) in [(16 * 86_400, vec![PathBuf::from("payload")]), (18 * 86_400, vec![])] {
                let mut config = initialize_scan_config(
                    "fixed-window",
                    root.path().to_str().unwrap(),
                    0,
                    mode,
                    &Some("modified < 7d".into()),
                    &None,
                    2,
                    false,
                    None,
                    false,
                    0,
                )?;
                config.filter_time_anchor = Some(anchor);
                let iterator = DirectoryWalker::new(config).walk().await?;
                let mut files = Vec::new();
                while let Some(message) = iterator.next().await {
                    match message {
                        StorageEntryMessage::Scanned(entry) if !entry.get_is_dir() => {
                            files.push(entry.get_relative_path().to_path_buf());
                        }
                        StorageEntryMessage::Error { reason, .. } => panic!("{reason}"),
                        _ => {}
                    }
                }
                assert!(iterator.take_error().is_none());
                assert_eq!(files, expected, "{mode:?}, anchor={anchor}");
            }
        }
        Ok(())
    }
}
