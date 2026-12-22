//! 清单与差分基准读取共用的文件帧路由。
use super::{
    AppError, CancellationToken, DcAck, Deadline, DiskCommitMsg, FileFinalizationWait, NdxEntry, ObservedEntryExt,
    Ordering, ReceiverEvents, ReceiverMsg, ReceiverTransport, RemoteReceiverSession, RemoteSessionState, Result,
    Sender, SenderMsg, copy_metadata, copy_namespace, disk_worker_stopped, protocol, run_metadata_operation,
    validate_relative_path,
};
use std::future::Future;
use std::time::Duration;
use tracing::{info, warn};

pub(super) enum Route {
    Progress,
    Ignored,
    Done,
}

// 条目观察已由 NdxTable 计费，预读另计队列元素、目录名和页内索引。
const MAX_INVENTORY_BUFFER: usize = 96 * 1024 * 1024;

fn frame_bytes(frame: &SenderMsg) -> usize {
    let extra = match frame {
        SenderMsg::FilePage(page) => {
            page.dir_path.len() + size_of_val(page.files.as_slice()) + size_of_val(page.subdirs.as_slice())
        }
        _ => 0,
    };
    size_of::<SenderMsg>() + extra
}

impl RemoteSessionState {
    fn defer_frame(&mut self, frame: SenderMsg) -> Result<()> {
        let bytes = frame_bytes(&frame);
        if bytes > MAX_INVENTORY_BUFFER - self.inventory_bytes {
            return Err(protocol("Pending inventory frame byte limit exceeded"));
        }
        self.inventory_bytes += bytes;
        self.inventory.push_back(frame);
        // 预读时已接受清单或终态，回发可能跨过上一轮空闲截止时间。
        self.last_activity = Some(Deadline::now());
        Ok(())
    }

    async fn receive_frame(&mut self, transport: &dyn ReceiverTransport) -> Result<Option<SenderMsg>> {
        let frame = transport.recv().await;
        if let Some(SenderMsg::FilePage(page)) = &frame {
            self.ingest_page(page)?;
        }
        Ok(frame)
    }

    pub(super) async fn next_frame(&mut self, transport: &dyn ReceiverTransport) -> Result<Option<SenderMsg>> {
        match self.inventory.pop_front() {
            Some(frame) => {
                self.inventory_bytes -= frame_bytes(&frame);
                Ok(Some(frame))
            }
            None => self.receive_frame(transport).await,
        }
    }
}

impl RemoteReceiverSession {
    pub(super) async fn send_with_payload(
        &self, transport: &dyn ReceiverTransport, state: &mut RemoteSessionState, dc_tx: &Sender<DiskCommitMsg>,
        message: ReceiverMsg,
    ) -> Result<()> {
        self.read_with_payload(transport, state, dc_tx, async { Ok(transport.send(message).await?) })
            .await
    }

    /// 读取目录或差分基准期间也要返还在途数据的信用。只暂存清单，观察立即计入
    /// 会话索引预算，另限制空页和目录路径。读取和网络均由当前任务驱动，无后台读者。
    pub(super) async fn read_with_payload<T>(
        &self, transport: &dyn ReceiverTransport, state: &mut RemoteSessionState, dc_tx: &Sender<DiskCommitMsg>,
        read: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        tokio::pin!(read);
        while state.ledger.receiving()
            && !matches!(
                state.inventory.back(),
                Some(SenderMsg::TransferDone | SenderMsg::MirrorTransferDone)
            )
        {
            let frame = tokio::select! {
                biased;
                result=&mut read=>return result,
                frame=state.receive_frame(transport)=>frame?.ok_or_else(||protocol("Transport closed during classification"))?,
            };
            match frame {
                SenderMsg::FileListError { path, reason } => {
                    return Err(AppError::RemoteAdvertisementPeerFailed {
                        diagnostic: format!("{path}: {reason}"),
                    });
                }
                SenderMsg::TransferDone | SenderMsg::MirrorTransferDone => {
                    if !state.list_done {
                        return Err(protocol("Transfer terminal during classification"));
                    }
                    state.defer_frame(frame)?;
                    break;
                }
                SenderMsg::FilePage(_) | SenderMsg::FileListDone { .. } | SenderMsg::MirrorInventoryDone { .. } => {
                    if matches!(
                        state.inventory.back(),
                        Some(SenderMsg::FileListDone { .. } | SenderMsg::MirrorInventoryDone { .. })
                    ) {
                        return Err(protocol("Inventory after terminal"));
                    }
                    state.defer_frame(frame)?;
                }
                _ => {
                    // 外层回发可能持有共享写锁，当前帧也可能需要回发信用或链接结果。
                    // 只并行推进这两个操作，外层先结束也必须收完已接收的帧。
                    let (result, routed) = {
                        let route = self.route_payload(transport, state, dc_tx, frame);
                        tokio::pin!(route);
                        tokio::select! {
                            biased;
                            result = &mut read => (Some(result), route.await),
                            routed = &mut route => (None, routed),
                        }
                    };
                    // 回发本地快照不续期，等待期间处理的有效帧按实际处理时间续期。
                    let value = result.transpose()?;
                    let routed = routed?;
                    if matches!(routed, Route::Progress) {
                        state.last_activity = Some(Deadline::now());
                        *state
                            .payload_progress
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner) = state.last_activity;
                    }
                    if let Some(value) = value {
                        return Ok(value);
                    }
                    if matches!(routed, Route::Done) {
                        break;
                    }
                }
            }
        }
        read.await
    }

    /// 回发落盘结果时继续路由已经请求的文件数据，避免回执流背压阻塞信用返还。
    pub(super) async fn send_disk_outcome(
        &self, transport: &dyn ReceiverTransport, state: &mut RemoteSessionState, dc_tx: &Sender<DiskCommitMsg>,
        DcAck { ndx, outcome }: DcAck,
    ) -> Result<()> {
        let Some(ack) = state.outcome_ack(&self.progress, ndx, outcome) else {
            return Ok(());
        };
        // 新一轮 Redo 可能在回发完成前收到数据，所以先清除上一轮截止时间和落盘状态。
        if matches!(ack, ReceiverMsg::Redo { .. })
            && let Some(wait) = state.finalizing.as_mut()
            && wait.ndx == ndx
        {
            wait.deadline = None;
        }
        state.ledger.disk_finished(ndx);
        self.send_with_payload(transport, state, dc_tx, ack).await?;
        state.last_activity = Some(Deadline::now());
        Ok(())
    }

    pub(super) async fn wait_for_file_finalization(
        &self, transport: &dyn ReceiverTransport, state: &mut RemoteSessionState, dc_tx: &Sender<DiskCommitMsg>,
        events: &mut ReceiverEvents, ndx: i32, budget: Duration,
    ) -> Result<()> {
        state.finalizing = Some(FileFinalizationWait {
            ndx,
            budget,
            deadline: None,
        });
        state.last_activity = Some(Deadline::now());
        while state.ledger.pending(ndx) {
            let deadline = state
                .finalizing
                .as_ref()
                .and_then(|wait| wait.deadline)
                .unwrap_or_else(|| state.last_activity.unwrap_or_else(Deadline::now) + self.operation_timeout);
            tokio::select! {
                biased;
                () = transport.closed() => return Err(protocol("Transport closed while waiting for file finalization")),
                () = tokio::time::sleep_until(deadline) => return Err(AppError::RemoteSessionIdle { phase: "file finalization" }),
                ack = events.acknowledgements.recv() => {
                    self.send_disk_outcome(transport, state, dc_tx, ack.ok_or_else(disk_worker_stopped)?).await?;
                }
                Some(snapshot) = events.progress.recv() => {
                    self.send_with_payload(transport,state,dc_tx,ReceiverMsg::Progress(snapshot)).await?;
                }
                frame = state.receive_frame(transport) => {
                    let frame = frame?.ok_or_else(|| protocol("Transport closed while waiting for file finalization"))?;
                    match frame {
                        SenderMsg::FileListError { path, reason } => return Err(AppError::RemoteAdvertisementPeerFailed { diagnostic: format!("{path}: {reason}") }),
                        SenderMsg::FilePage(_) | SenderMsg::FileListDone { .. } | SenderMsg::MirrorInventoryDone { .. } => {
                            if matches!(state.inventory.back(), Some(SenderMsg::FileListDone { .. } | SenderMsg::MirrorInventoryDone { .. })) {
                                return Err(protocol("Inventory after terminal"));
                            }
                            state.defer_frame(frame)?;
                        }
                        SenderMsg::TransferDone | SenderMsg::MirrorTransferDone => return Err(protocol("Transfer terminal during file classification")),
                        frame => {
                            if matches!(self.route_payload(transport, state, dc_tx, frame).await?, Route::Progress) {
                                state.last_activity = Some(Deadline::now());
                            }
                        }
                    }
                }
            }
        }
        state.finalizing = None;
        Ok(())
    }

    pub(super) async fn route_payload(
        &self, transport: &dyn ReceiverTransport, state: &mut RemoteSessionState, dc_tx: &Sender<DiskCommitMsg>,
        frame: SenderMsg,
    ) -> Result<Route> {
        let dest_storage = &self.dest_storage;
        let progress = &self.progress;
        match frame {
            // ── 文件开始：标记走全量流式路径，交 disk-commit task 起 resume_prepare + write_chunk_stream ──
            late @ (SenderMsg::FileBegin { ndx }
            | SenderMsg::FileData { ndx, .. }
            | SenderMsg::DeltaMatch { ndx, .. }
            | SenderMsg::DeltaData { ndx, .. }
            | SenderMsg::EndOfFile { ndx, .. }
            | SenderMsg::EntryError { ndx: Some(ndx), .. }
            | SenderMsg::WriteDeleteMarker { ndx }
            | SenderMsg::CreateSymlink { ndx, .. })
                if {
                    if !state.ledger.pending(ndx) && !state.ledger.terminated(ndx) {
                        return Err(protocol("Payload for unrequested index"));
                    }
                    state.ledger.check_payload(ndx)?;
                    state.ledger.terminated(ndx)
                } =>
            {
                if !state.drain_failed_payload(transport, ndx, late).await? {
                    return Ok(Route::Ignored);
                }
            }
            SenderMsg::WriteDeleteMarker { ndx } => {
                let entry = state
                    .indexed_entry(ndx)
                    .cloned()
                    .ok_or_else(|| protocol("Unknown delete marker index"))?;
                dc_tx
                    .send(DiskCommitMsg::WriteDeleteMarker { ndx, entry })
                    .await
                    .map_err(|_| disk_worker_stopped())?;
                state.ledger.submitted(ndx);
            }
            SenderMsg::FileBegin { ndx } => {
                let entry = state
                    .indexed_entry(ndx)
                    .cloned()
                    .ok_or_else(|| protocol("Unknown FileBegin index"))?;
                state.begin_full(dc_tx, ndx, entry).await?;
            }

            // ── 数据流模式：目录 ──
            SenderMsg::CreateDir { entry } => {
                let result = async {
                    validate_relative_path(entry.get_relative_path())?;
                    copy_namespace::create_dir_all(dest_storage.storage(), entry.path(), None).await?;
                    copy_metadata::set_entry_metadata(dest_storage.storage(), &entry, None).await?;
                    Ok::<_, AppError>(())
                }
                .await;
                if let Err(error) = result {
                    state.ledger.fail();
                    transport
                        .send(ReceiverMsg::EntryError {
                            entry,
                            reason: error.to_string(),
                        })
                        .await?;
                } else {
                    progress.dirs_created.fetch_add(1, Ordering::Relaxed);
                    transport.send(ReceiverMsg::EntrySuccess { entry }).await?;
                }
            }
            SenderMsg::CreateSymlink { ndx, target } => {
                let item = state
                    .indexed_entry(ndx)
                    .filter(|item| item.get_is_symlink())
                    .ok_or_else(|| protocol("Unknown symlink index"))?
                    .clone();
                let entry = item.entry.clone();

                validate_relative_path(entry.get_relative_path())?;
                let cancel = CancellationToken::new();
                if let Some((decision, observed)) = state.ledger.take_link(ndx) {
                    copy_namespace::checked_link_target(&entry, &target)?;
                    let reply = state
                        .verify_link(
                            transport,
                            dest_storage,
                            progress,
                            &NdxEntry { ndx, entry: item },
                            decision,
                            &observed,
                        )
                        .await?;
                    transport.send(reply).await?;
                    if state.record_terminal(ndx) && state.is_complete() {
                        return Ok(Route::Done);
                    }
                    return Ok(Route::Progress);
                }
                let create = copy_namespace::create_symlink(dest_storage.storage(), &entry, &target, Some(&cancel));
                match run_metadata_operation(transport, &cancel, create).await? {
                    Ok(()) => {
                        progress.files_transferred.fetch_add(1, Ordering::Relaxed);
                        transport.send(ReceiverMsg::Success { ndx }).await?;
                    }
                    Err(error) => {
                        state.ledger.fail();
                        transport
                            .send(ReceiverMsg::Error {
                                ndx,
                                reason: error.to_string(),
                            })
                            .await?;
                    }
                }
                if state.record_terminal(ndx) && state.is_complete() {
                    return Ok(Route::Done);
                }
            }

            // ── 数据流模式：文件数据块 → 转发给 disk-commit task 的 write_chunk_stream ──
            // 空块没有推进目标写入，不能重置等待回发或下一条消息的时限。
            SenderMsg::FileData { chunk, .. } if chunk.data.is_empty() => return Ok(Route::Ignored),
            SenderMsg::DeltaData { data, .. } if data.is_empty() => return Ok(Route::Ignored),
            SenderMsg::FileData { ndx, chunk } => {
                state.accept_full_chunk(transport, dc_tx, ndx, chunk).await?;
            }

            // ── Delta token 接收：逐 token 转发给 disk-commit task（不再攒整文件 Vec，见
            //    issue #54 阶段 3），首个属于该 ndx 的 token 先触发一次 DeltaBegin ──
            SenderMsg::DeltaMatch { ndx, block_index } => {
                let entry = state
                    .indexed_entry(ndx)
                    .cloned()
                    .ok_or_else(|| protocol("Unknown DeltaMatch index"))?;
                state.push_delta_match(dc_tx, ndx, &entry.entry, block_index).await?;
            }
            SenderMsg::DeltaData { ndx, data } => {
                let entry = state
                    .indexed_entry(ndx)
                    .cloned()
                    .ok_or_else(|| protocol("Unknown DeltaData index"))?;
                state
                    .accept_delta_data(transport, dc_tx, ndx, &entry.entry, data)
                    .await?;
            }

            // ── 文件结束：见过 FileBegin → 全量交 disk-commit task 收尾（读回 .part hash 校验 → 原子
            //    rename）；否则是 delta 路径（含零 token 的空文件 delta，session state
            //    幂等补发 DeltaBegin），同样交 disk-commit task 三段式收尾。完成计数统一
            //    在 dc ack 回流时才 +1（session outcome policy 做 redo 决策，全量/delta 共用一份状态机）──
            SenderMsg::EndOfFile { ndx, source_hash } => {
                let entry = state
                    .indexed_entry(ndx)
                    .cloned()
                    .ok_or_else(|| protocol("Unknown EndOfFile index"))?;
                let submitted = if state.commit_full(dc_tx, ndx, &entry.entry, &source_hash).await? {
                    true
                } else {
                    state.commit_delta(dc_tx, ndx, &entry.entry, &source_hash).await?
                };
                if submitted
                    && let Some(wait) = state.finalizing.as_mut()
                    && wait.ndx == ndx
                    && wait.deadline.is_none()
                {
                    let budget = wait
                        .budget
                        .checked_add(self.operation_timeout)
                        .ok_or_else(|| protocol("Invalid publication wait budget"))?;
                    let deadline = Deadline::now()
                        .checked_add(budget)
                        .ok_or_else(|| protocol("Publication wait deadline overflow"))?;
                    let budget_millis =
                        u64::try_from(budget.as_millis()).map_err(|_| protocol("Publication wait budget overflow"))?;
                    wait.deadline = Some(deadline);
                    tokio::time::timeout(
                        self.operation_timeout,
                        transport.send(ReceiverMsg::FileFinalizing { ndx, budget_millis }),
                    )
                    .await
                    .map_err(|_| AppError::RemoteSessionIdle {
                        phase: "file finalization notification",
                    })??;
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
            _ => return Ok(Route::Ignored),
        }
        Ok(Route::Progress)
    }
}
