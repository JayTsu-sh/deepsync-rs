//! 增量复制 worker 的任务执行与存储连接；编排入口负责扫描、阶段屏障和最终收尾。
use super::storage::{MountOptions, MountProgress, mount_concurrency_for_pair, wait_for_mount_init};
use crate::{
    broadcast::BroadcastForwarder,
    config::SyncJobConfig,
    error::{AppError, Result, StorageError},
    migration::entry::{EntryCopy, EntryScope},
    migration::file_copy::CopyOptions,
    migration::file_copy::selection::SkipTracker,
    migration::history::{HistoryCopyContext, HistoryCopyPolicy, HistoryCopyWorker},
    migration::source_cleanup::CleanupConnections,
    tar_pack,
    task_stream::{AsyncReceiver, combine_copy_results},
};
use data_mover::storage::NamespaceReadPolicy;
use std::sync::Arc;
use task_model::{
    ChangeKind, EntryChange, ErrorEvent, ObservedEntryExt, StorageEntryMessage, TargetRetention, TargetRetentionReason,
};
use tokio::{sync::Semaphore, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, error, info, info_span};

#[cfg(test)]
mod cancellation_tests;

pub(super) async fn spawn_handlers(
    c: &SyncJobConfig, handler_inputs: Vec<AsyncReceiver<StorageEntryMessage>>,
    broadcaster: BroadcastForwarder<StorageEntryMessage>, options: CopyOptions, block_size: Option<usize>,
    read_policy: NamespaceReadPolicy, history_policy: HistoryCopyPolicy,
    cleanup_connections: Option<CleanupConnections>,
) -> Vec<JoinHandle<Result<()>>> {
    let copy_concurrency = handler_inputs.len();
    let is_source_reserved = c.source_cleanup.retains_source();
    // ── 10.5. 创建 mount 限流信号量 + 完成计数器 ──
    // 容量按 storage 类型选择（详见 sync 路径同名注释）。
    let mount_semaphore = Arc::new(Semaphore::new(mount_concurrency_for_pair(&c.src_path, &c.dest_path)));
    let handlers = Arc::new(MountProgress::default());

    // ── 11. 启动 N 个 handler worker（MPMC 竞争消费，每个 worker 独立 StoragePair） ──
    let mut handler_handles = Vec::new();
    let src_path_str = c.src_path.clone();
    let dest_path_str = c.dest_path.clone();

    for (handler_id, rx) in handler_inputs.into_iter().enumerate() {
        let src_path_c = src_path_str.clone();
        let dest_path_c = dest_path_str.clone();
        let bc = broadcaster.clone();
        let transfer_options = options.clone();
        let enable_acl = c.enable_acl;
        let job_id = c.job_id.clone();
        let job_dir = c.job_dir.clone();
        let mount_sem = mount_semaphore.clone();
        let attempt = handlers.attempt();
        let cleanup_connections = cleanup_connections.clone();

        let span = info_span!("inc_handler_worker", handler_id);
        let handle = tokio::spawn(
            async move {
                // 每个 worker 创建独立 StoragePair（带限流重试，防止 portmapper 过载）
                let storage_pair = attempt
                    .initialize(
                        &mount_sem,
                        &src_path_c,
                        &dest_path_c,
                        MountOptions { block_size, source_timeout: read_policy.operation_timeout },
                        &format!("Handler {handler_id}"),
                        transfer_options.cancel.as_ref(),
                    )
                    .await?;
                let src = storage_pair.get_src_storage().clone();
                let dest = storage_pair.get_dest_storage().clone();

                if let Some(connections)=cleanup_connections {let _=connections.set((src.clone(),dest.clone()));}
                let mut failure: Option<AppError> = None;
                let mut skipped = SkipTracker::default();
                let mut history = HistoryCopyWorker::new(
                    HistoryCopyContext {
                        source: src.clone(),
                        destination: dest.clone(),
                        broadcaster: bc.clone(),
                        job_id: job_id.clone(),
                        options: transfer_options.clone(),
                    },
                    history_policy,
                );
                let copy = EntryCopy {
                    job_id: &job_id,
                    job_dir: &job_dir,
                    options: transfer_options,
                    enable_acl,
                    is_source_reserved,
                    events: &bc,
                };
                loop {
                    let next = match copy.options.cancel.as_ref() {
                        Some(cancel) => tokio::select! {
                            biased;
                            () = cancel.cancelled() => {
                                // 释放派发端背压；未开始的排队条目不生成复制失败。
                                rx.close();
                                let history_result = history.finish().await;
                                return combine_copy_results([failure.map_or(Ok(()),Err),history_result]).and(Err(StorageError::Cancelled.into()));
                            }
                            message = rx.next() => message,
                        },
                        None => rx.next().await,
                    };
                    let Some(message) = next else { break };
                    if history.process(&message).await? {
                        continue;
                    }
                    let (entry, change) = match &message {
                        StorageEntryMessage::New(item) => (item, EntryChange::New),
                        StorageEntryMessage::Changed { entry, kind } => (entry, EntryChange::Changed(*kind)),
                        StorageEntryMessage::Deleted(_) | StorageEntryMessage::Renamed(_) => {
                            // 扫描比较只交付 New/Changed；目标变更必须经过 Phase B 的存在性确认。
                            return Err(AppError::ConfigError(
                                "目标删除或重命名只能在源端扫描完成后的统一清理阶段执行".into(),
                            ));
                        }
                        StorageEntryMessage::Packaged(entry) => {
                            info!("Packing directory {:?}", entry.get_relative_path());

                            match tar_pack::pack_directory(
                                &src,
                                &dest,
                                entry,
                                is_source_reserved,
                                &copy.options,
                                read_policy,
                            )
                            .await
                            {
                                Ok((tar_entry, manifest)) => {
                                    let tar_path = tar_entry.get_relative_path().to_string_lossy().to_string();
                                    bc.broadcast(StorageEntryMessage::New(Arc::new(tar_entry).into()))
                                        .await?;
                                    bc.broadcast(StorageEntryMessage::TarManifest {
                                        tar_path,
                                        entries: manifest,
                                    })
                                    .await?;
                                }
                                Err(e) => {
                                    error!(
                                        "Handler {}: Pack failed for {:?}: {}",
                                        handler_id,
                                        entry.get_relative_path(),
                                        e
                                    );
                                    bc.broadcast(StorageEntryMessage::Error {
                                        event: ErrorEvent::Pack,
                                        path: entry.get_relative_path().to_path_buf(),
                                        entry: Some(entry.clone()),
                                        reason: format!("{e}"),
                                    })
                                    .await?;
                                    failure.get_or_insert_with(||e.with_reported_copy_failure(false));
                                }
                            }

                            continue;
                        }
                        _ => continue,
                    };
                    if skipped.skip(&entry.entry, &dest, &bc).await? {
                        continue;
                    }
                    if change == EntryChange::Changed(ChangeKind::DirectoryMarkerRemoved) {
                        bc.broadcast(StorageEntryMessage::TargetPreserved {
                            retention: Box::new(TargetRetention::entry(
                                entry.entry.path(),
                                TargetRetentionReason::SourceDeletionUnconfirmed,
                            )),
                            reason: "目录对象缺失尚无独立的源缺失与目标归属证明，保留目标标记对象及确认事实".into(),
                        })
                        .await?;
                        continue;
                    }
                    let scope = if change == EntryChange::Changed(ChangeKind::MetadataOnly) {
                        EntryScope::MetadataOnly
                    } else {
                        EntryScope::Content
                    };
                    match copy.apply(&entry.entry, &src, &dest, scope).await {
                        Ok(()) => bc.broadcast(message).await?,
                        // 消费者可能已因同一请求退出，已确认取消不再发送条目失败。
                        Err(error) if error.is_confirmed_cancellation()
                            && copy.options.cancel.as_ref().is_some_and(CancellationToken::is_cancelled) =>
                        {
                            rx.close();
                            failure.get_or_insert(error);
                            break;
                        }
                        Err(e) => {
                            if let EntryChange::Changed(kind) = change {
                                error!(
                                    "Handler {}: Failed to process changed entry {:?} (kind={}): {}",
                                    handler_id,
                                    entry.get_relative_path(),
                                    kind,
                                    e
                                );
                            } else {
                                error!(
                                    "Handler {}: Failed to process new entry {:?}: {}",
                                    handler_id,
                                    entry.get_relative_path(),
                                    e
                                );
                            }
                            bc.broadcast(StorageEntryMessage::CopyChangeFailed {
                                entry: entry.clone(), change, reason: e.to_string(),
                            }).await?;
                            failure.get_or_insert_with(|| {
                                e.with_reported_copy_failure(change == EntryChange::Changed(ChangeKind::MetadataOnly))
                            });
                        }
                    }
                }

                info!("Handler worker {} completed", handler_id);
                let history_result = history.finish().await;
                combine_copy_results([failure.map_or(Ok(()),Err),history_result])
            }
            .instrument(span),
        );
        handler_handles.push(handle);
    }
    // drop work_rx 本体（只有 clone 在 worker 手里）

    // ── 11.5. 等待所有 handler worker 完成 mount 初始化，输出存活汇总 ──
    wait_for_mount_init(&[(&handlers, "Handler")], copy_concurrency).await;

    handler_handles
}
