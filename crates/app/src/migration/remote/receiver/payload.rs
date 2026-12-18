//! 路由文件载荷与逐项操作，清单和传输终态由接收循环处理。
use super::{
    AppError, DiskCommitMsg, ObservedEntryExt, Ordering, ReceiverMsg, ReceiverTransport, RemoteReceiverSession,
    RemoteSessionState, Result, Sender, SenderMsg, copy_metadata, copy_namespace, validate_relative_path,
};
use tracing::{error, info, warn};
use transport::acl::decode_acl;

pub(super) enum Route {
    Continue,
    Done,
    // 数据块错误须先由接收循环取消落盘并清理目录状态。删除标记投递失败仍直接返回错误。
    Failed(AppError),
}

impl RemoteReceiverSession {
    pub(super) async fn route_payload(
        &self, transport: &(dyn ReceiverTransport + 'static), state: &mut RemoteSessionState,
        dc_tx: &Sender<DiskCommitMsg>, frame: SenderMsg,
    ) -> Result<Route> {
        let dest_storage = &self.dest_storage;
        let progress = &self.progress;
        match frame {
            // ── 文件开始：标记走全量流式路径，交 disk-commit task 起 resume_prepare + write_chunk_stream ──
            SenderMsg::WriteDeleteMarker { ndx } => {
                if let Some(entry) = state.indexed_entry(ndx).cloned() {
                    dc_tx
                        .send(DiskCommitMsg::WriteDeleteMarker { ndx, entry })
                        .await
                        .map_err(|_| AppError::CopyError("Disk commit task closed before delete marker".into()))?;
                }
            }
            SenderMsg::FileBegin { ndx } => {
                if let Some(entry) = state.indexed_entry(ndx).cloned() {
                    state.begin_full(dc_tx, ndx, entry).await;
                }
            }

            // ── 数据流模式：目录 ──
            SenderMsg::CreateDir { entry } => {
                if let Err(e) = validate_relative_path(entry.get_relative_path()) {
                    warn!("[Receiver Remote] Rejecting unsafe relative path: {}", e);
                    let _ = transport
                        .send(ReceiverMsg::EntryError {
                            entry,
                            reason: format!("{e}"),
                        })
                        .await;
                    return Ok(Route::Continue);
                }
                if let Err(e) = copy_namespace::create_dir_all(dest_storage.storage(), entry.path(), None).await {
                    warn!("[Receiver Remote] create_dir {:?}: {}", entry.get_relative_path(), e);
                }
                let _ = copy_metadata::set_entry_metadata(dest_storage.storage(), &entry, None).await;
                progress.dirs_created.fetch_add(1, Ordering::Relaxed);
                let _ = transport.send(ReceiverMsg::EntrySuccess { entry }).await;
            }

            // ── 数据流模式：符号链接 ──
            SenderMsg::CreateSymlink { entry, target } => {
                if let Err(e) = validate_relative_path(entry.get_relative_path()) {
                    warn!("[Receiver Remote] Rejecting unsafe relative path: {}", e);
                    let _ = transport
                        .send(ReceiverMsg::EntryError {
                            entry,
                            reason: format!("{e}"),
                        })
                        .await;
                    if state.complete_unindexed() {
                        info!("[Receiver Remote] All transfers complete");
                        return Ok(Route::Done);
                    }
                    return Ok(Route::Continue);
                }
                match copy_namespace::create_symlink(dest_storage.storage(), &entry, &target, None).await {
                    Ok(()) => {
                        progress.files_transferred.fetch_add(1, Ordering::Relaxed);
                        let _ = transport.send(ReceiverMsg::EntrySuccess { entry }).await;
                    }
                    Err(e) => {
                        error!(
                            "[Receiver Remote] create_symlink {:?}: {}",
                            entry.get_relative_path(),
                            e
                        );
                        let _ = transport
                            .send(ReceiverMsg::EntryError {
                                entry,
                                reason: format!("{e}"),
                            })
                            .await;
                    }
                }
                if state.complete_unindexed() {
                    info!("[Receiver Remote] All transfers complete");
                    return Ok(Route::Done);
                }
            }

            // ── 数据流模式：文件数据块 → 转发给 disk-commit task 的 write_chunk_stream ──
            SenderMsg::FileData { ndx, chunk } => {
                if let Err(error) = state.accept_full_chunk(transport, dc_tx, ndx, chunk).await {
                    return Ok(Route::Failed(error));
                }
            }

            // ── Delta token 接收：逐 token 转发给 disk-commit task（不再攒整文件 Vec，见
            //    issue #54 阶段 3），首个属于该 ndx 的 token 先触发一次 DeltaBegin ──
            SenderMsg::DeltaMatch { ndx, block_index } => {
                if let Some(entry) = state.indexed_entry(ndx).cloned() {
                    state.push_delta_match(dc_tx, ndx, &entry.entry, block_index).await;
                } else {
                    warn!("[Receiver Remote] DeltaMatch for unknown ndx {}", ndx);
                }
            }
            SenderMsg::DeltaData { ndx, data } => {
                if let Some(entry) = state.indexed_entry(ndx).cloned() {
                    if let Err(error) = state.accept_delta_data(transport, dc_tx, ndx, &entry.entry, data).await {
                        return Ok(Route::Failed(error));
                    }
                } else {
                    warn!("[Receiver Remote] DeltaData for unknown ndx {}", ndx);
                }
            }

            // ── 文件结束：见过 FileBegin → 全量交 disk-commit task 收尾（读回 .part hash 校验 → 原子
            //    rename）；否则是 delta 路径（含零 token 的空文件 delta，session state
            //    幂等补发 DeltaBegin），同样交 disk-commit task 三段式收尾。完成计数统一
            //    在 dc ack 回流时才 +1（session outcome policy 做 redo 决策，全量/delta 共用一份状态机）──
            SenderMsg::EndOfFile { ndx, source_hash } => {
                if let Some(entry) = state.indexed_entry(ndx).cloned()
                    && !state.commit_full(dc_tx, ndx, &entry.entry, &source_hash).await
                {
                    state.commit_delta(dc_tx, ndx, &entry.entry, &source_hash).await;
                }
            }

            // ── ACL 跨进程 ──
            SenderMsg::SetAcl { entry, acl_data } if self.session_config.enable_acl => {
                let result = async {
                    let acl = decode_acl(&acl_data)?;
                    copy_metadata::apply_acl(dest_storage.storage(), entry.get_relative_path(), acl).await?;
                    Ok::<_, AppError>(())
                }
                .await;
                if let Err(e) = result {
                    warn!("[Receiver Remote] set ACL {:?}: {}", entry.get_relative_path(), e);
                }
            }

            // ── Sender 自检失败（源读/符号链接读失败）：中止正在写入的文件（丢弃 .part，
            //    dc 不发 ack）。Sender 已在本地自增 error_count，这里只完成该 ndx 的
            //    计数、不回发 ReceiverMsg::Error（避免与 Sender 自增重复）；按 ndx 去重
            //    防止与 dc task 独立上报的终态重复计数（[1]）──
            SenderMsg::EntryError { path, reason, ndx } => {
                warn!(
                    "[Receiver Remote] Sender EntryError {:?}: {} — 中止该文件",
                    path, reason
                );
                let should_break = state.handle_source_failure(dc_tx, ndx).await;
                if should_break {
                    info!("[Receiver Remote] All transfers complete");
                    return Ok(Route::Done);
                }
            }
            _ => {}
        }
        Ok(Route::Continue)
    }
}
