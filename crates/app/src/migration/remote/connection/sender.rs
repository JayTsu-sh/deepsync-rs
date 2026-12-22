//! 协商完成后的 Remote Sender 会话 seam。
//!
//! 握手、鉴权、`SessionConfig`、依赖构造和资源关闭由外层 orchestration 负责；本模块
//! 从文件列表发布开始运行到 Receiver 返回 `AllDone`。后续迁移会逐步把会话状态与转换
//! 收入此模块，调用者与测试始终只依赖这里的 interface。

use crate::migration::file_copy::namespace as copy_namespace;
use blake3::Hash;
use data_mover::transfer::{ExpertSourcePayload, ExpertSourceRequest, ExpertSourceSession};
use std::io;
use std::num::NonZeroUsize;
use std::path::Path;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use task_model::ObservedEntryExt;
use task_model::observation::ObservedItem;
use tokio::fs::{self, OpenOptions};
use tokio::io::AsyncWriteExt;
use transport::chunk::DataChunk;

use super::super::MIRROR_CHECK_TIMEOUT;
use super::super::file_diff::{DeltaMatcher, DeltaToken};
use super::super::inventory::{DirectoryPages, NdxEvent, NdxTable};
use super::super::receiver::validate_relative_path;
use crate::error::StorageError;
use crate::error::storage::Result as StorageResult;
use crate::storage_factory::StorageContext;
use crate::storage_factory::path as storage_path;
use data_mover::model::StoragePath;
use data_mover::qos::{QosManager, parse_bandwidth_string};
use data_mover::storage::{NamespaceReadOutcome, NamespaceReadPolicy, read_namespace_entry};
use task_model::{
    ChangeKind, ErrorEvent, RetentionScope, SourcePresence, StorageEntryMessage, TargetRetention, TargetRetentionReason,
};
use tokio::sync::{Mutex as AsyncMutex, Notify};
use tokio::time::{Duration, Instant, sleep_until, timeout};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};
use transport::message::{ProgressSnapshot, ReceiverMsg, SenderMsg, TransferDecision};
use transport::traits::SenderTransport;

use super::{AppError, Result, StatisticConsumer};
use crate::consumer::stats::format_bytes;

/// 构造 negotiated session 所需的既有 adapter 与配置。
pub(super) struct RemoteSenderSessionDeps<'a> {
    pub(super) idle_timeout: Duration,
    pub(super) transport: &'a dyn SenderTransport,
    pub(super) src_storage: &'a Arc<StorageContext>,
    pub(super) mirror: Option<(&'a str, NamespaceReadPolicy)>,
    pub(super) walkdir_iter: &'a DirectoryPages,
    pub(super) qos: Option<&'a QosManager>,
    pub(super) checkpoint_path: &'a Path,
    pub(super) stats_consumer: &'a Arc<AsyncMutex<StatisticConsumer>>,
}

/// 会话完成后交还给外层 orchestration 的终态事实。
#[derive(Debug)]
pub(super) struct RemoteSenderSessionSummary {
    pub(super) page_count: u64,
    pub(super) advertised_entries: usize,
    pub(super) transfer_count: u64,
    pub(super) success_count: u64,
    pub(super) error_count: u64,
}

/// 协商完成后的单个 Remote Sender 会话。
pub(super) struct RemoteSenderSession<'a> {
    deps: RemoteSenderSessionDeps<'a>,
}

/// source-transfer operation 的 typed terminal fact。
#[derive(Debug)]
pub(super) enum SourceTransferOutcome {
    Sent,
    SourceFailed(StorageError),
}

/// negotiated session 的 authoritative request/terminal ledger。
pub(super) struct SenderSessionLedger {
    transfer_count: u64,
    success_count: u64,
    error_count: u64,
    retention_closed: bool,
    lifecycle: RemoteSenderSessionLifecycle,
}

pub(super) struct RequestAckSummary {
    pub(super) transfer_count: u64,
    pub(super) success_count: u64,
    pub(super) error_count: u64,
}

/// 每帧独立限制信用等待和实际写入，源读取、限速和整文件耗时不计入发送预算。
#[derive(Clone, Copy)]
pub(super) struct SessionSender<'a> {
    pub(super) inner: &'a dyn SenderTransport,
    pub(super) idle_timeout: Duration,
}

impl SessionSender<'_> {
    // 不消费请求或回执。先中断当前 I/O，调用方仍持有源生产者并负责等待退出。
    async fn transfer<T>(self, cancel: &CancellationToken, operation: impl Future<Output = Result<T>>) -> Result<T> {
        tokio::select! {
            biased;
            () = cancel.cancelled() => Err(AppError::RemoteSenderInterrupted),
            error = self.inner.closed() => Err(error.into()),
            result = operation => result,
        }
    }

    async fn read<T>(self, operation: impl Future<Output = T>) -> Result<T> {
        timeout(self.idle_timeout, operation)
            .await
            .map_err(|_| AppError::RemoteSessionIdle { phase: "source read" })
    }

    async fn send(self, message: SenderMsg) -> Result<()> {
        timeout(self.idle_timeout, self.inner.send(message))
            .await
            .map_err(|_| AppError::RemoteSessionIdle { phase: "send" })??;
        Ok(())
    }
}

struct SourceTransferContext<'a> {
    transport: SessionSender<'a>,
    src_storage: &'a Arc<StorageContext>,
    qos: Option<&'a QosManager>,
}

impl SourceTransferContext<'_> {
    async fn send_full(
        &self, cancel: &CancellationToken, entry: &ObservedItem, ndx: i32,
    ) -> Result<SourceTransferOutcome> {
        send_full_transfer(self.transport, self.src_storage, entry, ndx, self.qos, cancel).await
    }
}

struct RequestLoopContext<'a> {
    advertised: &'a Notify,
    cancel: &'a CancellationToken,
    mirror: Option<(&'a str, NamespaceReadPolicy)>,
    source: SourceTransferContext<'a>,
    ndx_table: &'a Mutex<NdxTable>,
    checkpoint: &'a mut SenderCheckpoint,
    stats_consumer: &'a Arc<AsyncMutex<StatisticConsumer>>,
    ledger: &'a mut SenderSessionLedger,
}

impl SenderSessionLedger {
    pub(super) fn new() -> Self {
        Self {
            transfer_count: 0,
            success_count: 0,
            error_count: 0,
            retention_closed: false,
            lifecycle: RemoteSenderSessionLifecycle::Advertising,
        }
    }

    /// 正常传输与失败收尾共用编号去重和诊断记账。只有新明细可以延长等待。
    async fn record_diagnostic(
        &mut self, stats: &Arc<AsyncMutex<StatisticConsumer>>, table: &Mutex<NdxTable>, frame: ReceiverMsg,
    ) -> Result<bool> {
        let (path, reason) = match frame {
            ReceiverMsg::TargetPreserved { retention, reason } => {
                if retention.scope == RetentionScope::SourceRange {
                    // 范围帧标志已知项结束，连接收尾统一报告一次未核验范围。
                    self.retention_closed = true;
                } else {
                    StatisticConsumer::record_message(
                        stats,
                        &StorageEntryMessage::TargetPreserved {
                            retention: Box::new(retention),
                            reason,
                        },
                    )
                    .await?;
                }
                return Ok(true);
            }
            ReceiverMsg::EntryError { entry, reason } => (entry.get_relative_path().to_path_buf(), reason),
            ReceiverMsg::Error { ndx, reason } if ndx < 0 => return Err(AppError::CopyError(reason)),
            ReceiverMsg::Error { ndx, reason } => {
                let Some(entry) = table.lock().unwrap_or_else(PoisonError::into_inner).release(ndx) else {
                    return Ok(false);
                };
                (entry.get_relative_path().to_path_buf(), reason)
            }
            _ => return Ok(false),
        };
        error!("[Sender Remote] Entry failed {path:?}: {reason}");
        self.record_entry_error();
        record_copy_error(stats, path, reason).await?;
        Ok(true)
    }

    // 清单失败后不再处理传输请求，收齐已排队的独立错误和保留决定。
    async fn drain_retention(
        &mut self, transport: SessionSender<'_>, stats: &Arc<AsyncMutex<StatisticConsumer>>, table: &Mutex<NdxTable>,
        cancel: &CancellationToken,
    ) -> Result<()> {
        let mut deadline = Instant::now() + transport.idle_timeout;
        while !self.retention_closed {
            let frame = tokio::select! {
                biased;
                () = cancel.cancelled() => break,
                () = sleep_until(deadline) => break,
                frame = transport.inner.recv() => frame,
            };
            let Some(frame) = frame else { break };
            if self.record_diagnostic(stats, table, frame).await? {
                deadline = Instant::now() + transport.idle_timeout;
            }
        }
        Ok(())
    }

    pub(super) fn record_transfer(&mut self) {
        self.transfer_count += 1;
    }

    pub(super) fn transfer_count(&self) -> u64 {
        self.transfer_count
    }

    pub(super) fn record_success(&mut self) -> u64 {
        self.success_count += 1;
        self.success_count
    }

    pub(super) fn record_entry_error(&mut self) {
        self.error_count += 1;
    }

    fn transition(&mut self, next: RemoteSenderSessionLifecycle) {
        debug_assert!(matches!(
            (self.lifecycle, next),
            (
                RemoteSenderSessionLifecycle::Advertising,
                RemoteSenderSessionLifecycle::RequestsOpen
            ) | (
                RemoteSenderSessionLifecycle::RequestsOpen,
                RemoteSenderSessionLifecycle::TransferDoneSent
            ) | (
                RemoteSenderSessionLifecycle::TransferDoneSent,
                RemoteSenderSessionLifecycle::Completed
            ) | (_, RemoteSenderSessionLifecycle::Failed)
        ));
        self.lifecycle = next;
    }

    fn transfer_done_sent(&self) -> bool {
        self.lifecycle == RemoteSenderSessionLifecycle::TransferDoneSent
    }

    pub(super) fn finish(self) -> RequestAckSummary {
        RequestAckSummary {
            transfer_count: self.transfer_count,
            success_count: self.success_count,
            error_count: self.error_count,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RemoteSenderSessionLifecycle {
    Advertising,
    RequestsOpen,
    TransferDoneSent,
    Completed,
    Failed,
}

impl<'a> RemoteSenderSession<'a> {
    pub(super) fn new(deps: RemoteSenderSessionDeps<'a>) -> Self {
        Self { deps }
    }

    pub(super) async fn run(self, cancel: &CancellationToken) -> Result<RemoteSenderSessionSummary> {
        let ndx_table = Mutex::new(NdxTable::default());
        let mut ledger = SenderSessionLedger::new();
        let mut checkpoint = SenderCheckpoint {
            path: self.deps.checkpoint_path.to_path_buf(),
            batch: Vec::new(),
            started: false,
        };
        ledger.transition(RemoteSenderSessionLifecycle::RequestsOpen);
        let advertised = Notify::new();
        let transport = SessionSender {
            inner: self.deps.transport,
            idle_timeout: self.deps.idle_timeout,
        };
        let mut failure_sent = false;
        let advertise = async {
            let pages = advertise_file_list(
                transport,
                self.deps.walkdir_iter,
                self.deps.mirror.is_some(),
                &mut failure_sent,
                &ndx_table,
                self.deps.stats_consumer,
            )
            .await
            .map_err(|source| stage_error("advertising", source))?;
            advertised.notify_one();
            Ok(pages)
        };
        let stop_requests = cancel.child_token();
        let requests = async {
            process_requests_and_acks(RequestLoopContext {
                advertised: &advertised,
                cancel: &stop_requests,
                mirror: self.deps.mirror,
                source: SourceTransferContext {
                    transport,
                    src_storage: self.deps.src_storage,
                    qos: self.deps.qos,
                },
                ndx_table: &ndx_table,
                checkpoint: &mut checkpoint,
                stats_consumer: self.deps.stats_consumer,
                ledger: &mut ledger,
            })
            .await
            .map_err(|source| stage_error("requests/acks", source))
        };
        let joined = {
            tokio::pin!(advertise, requests);
            tokio::select! {
                result = &mut advertise => match result {
                    Ok(pages) => requests.await.map(|()| pages),
                    Err(error) => {
                        // 停止接收新请求和传输，等已开始的诊断记录或 checkpoint 写完。
                        stop_requests.cancel();
                        let _ = requests.await;
                        Err(error)
                    }
                },
                result = &mut requests => match result {
                    Ok(()) => advertise.await,
                    Err(error) => Err(error),
                },
            }
        };
        if joined.is_err() {
            self.deps.walkdir_iter.close();
            if self.deps.mirror.is_some() {
                if failure_sent
                    && let Err(error) = ledger
                        .drain_retention(transport, self.deps.stats_consumer, &ndx_table, cancel)
                        .await
                {
                    warn!(%error, "镜像保留明细收尾失败");
                }
                if !ledger.retention_closed {
                    self.deps.stats_consumer.lock().await.mark_diagnostics_incomplete();
                }
            }
        }
        self.deps.walkdir_iter.wait_for_producer().await;
        let page_count = match joined {
            Ok(result) => result,
            Err(error) => {
                ledger.transition(RemoteSenderSessionLifecycle::Failed);
                checkpoint.finish_partial().await;
                return Err(error);
            }
        };
        let request_summary = ledger.finish();
        if request_summary.error_count == 0 {
            let _ = fs::remove_file(checkpoint.path).await;
        } else {
            checkpoint.finish_partial().await;
        }

        Ok(RemoteSenderSessionSummary {
            page_count,
            advertised_entries: ndx_table
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .advertised(),
            transfer_count: request_summary.transfer_count,
            success_count: request_summary.success_count,
            error_count: request_summary.error_count,
        })
    }
}

/// 发布文件列表并建立本会话唯一的 index correlation ledger。
///
/// 这是 session implementation 的内部操作；生产调用者只使用
/// [`RemoteSenderSession::run`]。
pub(super) async fn advertise_file_list(
    transport: SessionSender<'_>, walkdir_iter: &DirectoryPages, mirror: bool, failure_sent: &mut bool,
    ndx_table: &Mutex<NdxTable>, stats_consumer: &Arc<AsyncMutex<StatisticConsumer>>,
) -> Result<u64> {
    info!("[Sender Remote] Sending file list");
    let mut page_count = 0u64;
    let (path, error) = loop {
        let Some(event) = walkdir_iter.next().await else {
            break (
                String::new(),
                AppError::RemoteAdvertisementProtocol {
                    reason: "Inventory closed without a terminal event".into(),
                },
            );
        };
        match event {
            NdxEvent::Page(page, charges) => {
                {
                    let mut consumer = stats_consumer.lock().await;
                    for file in &page.files {
                        consumer.update_scanned_view(file.entry.view());
                    }
                    for directory in &page.subdirs {
                        consumer.update_scanned_view(directory.entry.view());
                    }
                }
                {
                    let mut table = ndx_table.lock().unwrap_or_else(PoisonError::into_inner);
                    if let Err(error) = table.ingest_measured(&page, charges) {
                        break (page.dir_path, error);
                    }
                    // 普通目录只在接收端建目录和回写属性，只有目录标记对象会请求传输。
                    for directory in &page.subdirs {
                        if directory.entry.entry.directory_marker_object().is_none() {
                            table.release(directory.ndx);
                        }
                    }
                }
                page_count += 1;
                transport.send(SenderMsg::FilePage(page)).await?;
            }
            NdxEvent::Error { path, reason } => break (path, *reason),
            NdxEvent::Done { full_scope } => {
                if mirror && !full_scope {
                    break (
                        String::new(),
                        AppError::RemoteAdvertisementProtocol {
                            reason: "Mirror requires a complete, unfiltered source inventory".into(),
                        },
                    );
                }
                let entries = ndx_table.lock().unwrap_or_else(PoisonError::into_inner).advertised() as u64;
                let terminal = if mirror {
                    SenderMsg::MirrorInventoryDone {
                        pages: page_count,
                        entries,
                    }
                } else {
                    SenderMsg::FileListDone {
                        pages: page_count,
                        entries,
                    }
                };
                transport.send(terminal).await?;
                return Ok(page_count);
            }
        }
    };
    // 对端可能同时断开，仍保留最先观察到的源端故障。
    *failure_sent = transport
        .send(SenderMsg::FileListError {
            path,
            reason: error.to_string(),
        })
        .await
        .is_ok();
    Err(error)
}

/// 发送一个 full entry；目录、符号链接和 bounded file stream 共用一个 typed outcome。
pub(super) async fn send_full_transfer(
    transport: SessionSender<'_>, src_storage: &Arc<StorageContext>, entry: &ObservedItem, ndx: i32,
    qos: Option<&QosManager>, cancel: &CancellationToken,
) -> Result<SourceTransferOutcome> {
    let marker = entry.view().version().is_some_and(|version| version.is_delete_marker());
    let directory =
        entry.entry.history().is_none() && entry.get_is_dir() && entry.entry.directory_marker_object().is_none();
    if !marker && !directory && !entry.get_is_symlink() {
        return send_payload(transport, src_storage, entry, ndx, qos, None, cancel).await;
    }
    transport
        .transfer(cancel, async {
            let outcome = if marker {
                transport.send(SenderMsg::WriteDeleteMarker { ndx }).await?;
                SourceTransferOutcome::Sent
            } else if directory {
                transport
                    .send(SenderMsg::CreateDir {
                        entry: Arc::clone(&entry.entry),
                    })
                    .await?;
                SourceTransferOutcome::Sent
            } else {
                match transport
                    .read(copy_namespace::read_symlink(
                        src_storage.storage(),
                        &entry.entry,
                        Some(cancel),
                    ))
                    .await?
                {
                    Ok(target) => {
                        transport.send(SenderMsg::CreateSymlink { ndx, target }).await?;
                        SourceTransferOutcome::Sent
                    }
                    Err(error) => return report_source_failure(transport, entry, ndx, error).await,
                }
            };
            Ok(outcome)
        })
        .await
}

/// 全量和差分共用源会话与完整性证据，仅编码和分块方式不同。
async fn send_payload(
    transport: SessionSender<'_>, storage: &StorageContext, entry: &ObservedItem, ndx: i32, qos: Option<&QosManager>,
    mut delta: Option<DeltaMatcher<'_>>, cancel: &CancellationToken,
) -> Result<SourceTransferOutcome> {
    let reader = cancel.child_token();
    let open = open_source_payload(storage, entry, qos, transport.idle_timeout, reader.clone());
    let mut payload = match transport.transfer(cancel, transport.read(open)).await? {
        Ok(payload) => payload,
        Err(error) => {
            return transport
                .transfer(cancel, report_source_failure(transport, entry, ndx, error))
                .await;
        }
    };
    let mut token_count = 0;
    let result = transport
        .transfer(cancel, async {
            if delta.is_none() {
                transport.send(SenderMsg::FileBegin { ndx }).await?;
            }
            let mut last_token = Instant::now();
            let mut offset = 0;
            loop {
                let data = match transport.read(payload.next_chunk()).await? {
                    Ok(Some(data)) => data,
                    Ok(None) => break,
                    Err(error) => return Ok(Err(StorageError::from(error))),
                };
                if let Some(matcher) = &mut delta {
                    let mut tokens = matcher.push(&data);
                    // 限速读取可能远慢于累积整段字面量。及时发送已读数据，短于窗口的尾部也可直接按字面量重建。
                    if qos.is_some() && tokens.is_empty() && last_token.elapsed() >= transport.idle_timeout / 3 {
                        tokens = matcher.finish();
                    }
                    if !tokens.is_empty() {
                        last_token = Instant::now();
                    }
                    token_count += tokens.len();
                    send_delta_tokens(transport, ndx, tokens).await?;
                } else {
                    let length = data.len() as u64;
                    transport
                        .send(SenderMsg::FileData {
                            ndx,
                            chunk: DataChunk { offset, data },
                        })
                        .await?;
                    offset += length;
                }
            }
            Ok(Ok(()))
        })
        .await;
    if !matches!(result, Ok(Ok(()))) {
        reader.cancel();
    }
    // 未消费完时 finish 中止并等待生产者，返回的放弃错误不覆盖原始失败。
    let finished = payload.finish().await;
    let source_result = result?;
    transport
        .transfer(cancel, async {
            if let Err(error) = source_result {
                return report_source_failure(transport, entry, ndx, error).await;
            }
            let evidence = match finished {
                Ok(evidence) => evidence,
                Err(error) => return report_source_failure(transport, entry, ndx, error.into()).await,
            };
            if let Some(matcher) = &mut delta {
                let tokens = matcher.finish();
                token_count += tokens.len();
                send_delta_tokens(transport, ndx, tokens).await?;
            }
            transport
                .send(SenderMsg::EndOfFile {
                    ndx,
                    source_hash: Some(Hash::from_bytes(evidence.blake3).to_hex().to_string()),
                })
                .await?;
            if delta.is_some() {
                info!(
                    "[Sender Remote] Delta transfer {:?}: {} tokens",
                    entry.get_relative_path(),
                    token_count
                );
            }
            Ok(SourceTransferOutcome::Sent)
        })
        .await
}

/// 准入成功后才允许目标准备或消费源数据；完整性证据由原生 producer 给出。
async fn open_source_payload(
    storage: &StorageContext, entry: &ObservedItem, qos: Option<&QosManager>, idle: Duration, cancel: CancellationToken,
) -> StorageResult<ExpertSourcePayload> {
    open_observed_source(storage, entry, qos, idle, cancel)
        .await?
        .stream_from(0)
        .map_err(StorageError::from)
}

async fn report_source_failure(
    transport: SessionSender<'_>, entry: &ObservedItem, ndx: i32, reason: StorageError,
) -> Result<SourceTransferOutcome> {
    error!("[Sender Remote] source {:?}: {reason}", entry.get_relative_path());
    transport
        .send(SenderMsg::EntryError {
            path: entry.get_relative_path().to_path_buf(),
            reason: reason.to_string(),
            ndx: Some(ndx),
        })
        .await?;
    Ok(SourceTransferOutcome::SourceFailed(reason))
}

async fn send_delta_tokens(transport: SessionSender<'_>, ndx: i32, tokens: Vec<DeltaToken>) -> Result<()> {
    for token in tokens {
        match token {
            DeltaToken::Match { block_index } => {
                transport.send(SenderMsg::DeltaMatch { ndx, block_index }).await?;
            }
            DeltaToken::Data(data) => {
                // 源读取已按共享预算限速，不能对字面量再次扣费。
                transport.send(SenderMsg::DeltaData { ndx, data }).await?;
            }
        }
    }
    Ok(())
}

/// 只中断传输和网络等待。已开始的诊断记录和 checkpoint 写入必须收尾。
/// 会话中断后无法从本端证明目标是否已发布，不能报告为已确认取消。
async fn session_io<T>(cancel: &CancellationToken, operation: impl Future<Output = T>) -> Result<T> {
    cancel
        .run_until_cancelled(operation)
        .await
        .ok_or(AppError::RemoteSenderInterrupted)
}

/// 唯一的 Receiver-message consumer；完成协议与所有 terminal transitions 在此收口。
async fn process_requests_and_acks(context: RequestLoopContext<'_>) -> Result<()> {
    let RequestLoopContext {
        advertised,
        cancel,
        mirror,
        source,
        ndx_table,
        checkpoint,
        stats_consumer,
        ledger,
    } = context;
    let SourceTransferContext {
        transport, src_storage, ..
    } = &source;
    let idle_timeout = transport.idle_timeout;
    // 所有分支都在等待传输或统计前释放索引锁。
    let table = || ndx_table.lock().unwrap_or_else(PoisonError::into_inner);
    let lookup = |ndx| table().get(ndx).cloned();
    let release = |ndx| table().release(ndx);
    let source_failure = |ledger: &mut SenderSessionLedger, ndx, entry: &ObservedItem, reason: StorageError| {
        ledger.record_entry_error();
        release(ndx);
        record_copy_error(
            stats_consumer,
            entry.get_relative_path().to_path_buf(),
            reason.to_string(),
        )
    };
    let mut last_skipped_start = None;
    info!("[Sender Remote] Processing transfer requests + collecting acks");
    // 清单仍在生成时不能要求对端结束请求。传输、通知和 checkpoint 期间不消耗等待预算。
    let mut inventory_sent = false;
    let mut deadline = Instant::now() + idle_timeout;
    let mut published = 0;
    let mut finalized = 0;
    let mut basis = None;
    let mut listing = 0;
    let mut last_sent_file = None;
    let mut finalizing: Option<(i32, Instant)> = None;
    loop {
        let wait_deadline = finalizing.map_or(deadline, |(_, deadline)| deadline);
        let message = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(AppError::RemoteSenderInterrupted),
            _ = advertised.notified(), if !inventory_sent => {
                inventory_sent = true;
                deadline = Instant::now() + idle_timeout;
                continue;
            }
            _ = sleep_until(wait_deadline), if inventory_sent || finalizing.is_some() => {
                return Err(AppError::RemoteSessionIdle {
                    phase: if finalizing.is_some() { "file finalization" } else if ledger.transfer_done_sent() { "AllDone" } else { "RequestsDone" },
                });
            }
            error = transport.inner.closed(), if finalizing.is_some() => return Err(error.into()),
            message = transport.inner.recv() => message,
        };
        match message {
            Some(request @ (ReceiverMsg::TransferRequest { ndx, .. } | ReceiverMsg::Redo { ndx })) => {
                let entry = lookup(ndx);
                if let Some(entry) = entry {
                    // 复用链接的分类由目标核验成功后的 VerifiedLink 确认。
                    if let ReceiverMsg::TransferRequest { decision, .. } = request
                        && !(entry.get_is_symlink()
                            && matches!(decision, TransferDecision::Skip | TransferDecision::MetadataOnly))
                    {
                        record_classification(stats_consumer, decision, entry.clone()).await?;
                        ledger.record_transfer();
                    }
                    if matches!(request, ReceiverMsg::Redo { .. })
                        && finalizing.is_some_and(|(active, _)| active == ndx)
                    {
                        finalizing = None;
                    }
                    match source.send_full(cancel, &entry, ndx).await? {
                        SourceTransferOutcome::Sent => last_sent_file = Some(ndx),
                        SourceTransferOutcome::SourceFailed(reason) => {
                            last_sent_file = None;
                            source_failure(ledger, ndx, &entry, reason).await?;
                        }
                    }
                } else {
                    error!("[Sender Remote] Unknown NDX {ndx}");
                    continue;
                }
            }
            Some(ReceiverMsg::DeltaTransferRequest {
                ndx,
                block_size,
                signatures,
            }) => {
                let entry = lookup(ndx);
                if let Some(entry) = entry {
                    record_classification(stats_consumer, TransferDecision::DeltaTransfer, entry.clone()).await?;
                    match send_payload(
                        *transport,
                        src_storage,
                        &entry,
                        ndx,
                        source.qos,
                        Some(DeltaMatcher::new(&signatures, block_size)),
                        cancel,
                    )
                    .await?
                    {
                        SourceTransferOutcome::Sent => {
                            last_sent_file = Some(ndx);
                            ledger.record_transfer();
                        }
                        SourceTransferOutcome::SourceFailed(reason) => {
                            last_sent_file = None;
                            source_failure(ledger, ndx, &entry, reason).await?;
                        }
                    }
                } else {
                    error!("[Sender Remote] Unknown NDX {ndx} for delta");
                    continue;
                }
            }
            Some(ReceiverMsg::CopySkipped { ndx, reason }) => {
                let item = release(ndx);
                let item =
                    item.ok_or_else(|| AppError::CopyError(format!("Receiver skipped unknown observation {ndx}")))?;
                // QUIC 把每个版本解码为独立观察。跳过回执在清单流上有序，
                // 用原始版本下标恢复这组连续编号的起点，首个实际跳过才计数。
                let start = usize::try_from(ndx)
                    .ok()
                    .and_then(|index| index.checked_sub(item.version_index.unwrap_or(0)))
                    .ok_or_else(|| AppError::RemoteAdvertisementProtocol {
                        reason: "Invalid skipped version index".into(),
                    })?;
                if last_skipped_start.replace(start) == Some(start) {
                    continue;
                }
                StatisticConsumer::record_message(
                    stats_consumer,
                    &StorageEntryMessage::CopySkipped {
                        entry: item.entry,
                        reason,
                    },
                )
                .await?;
            }
            Some(
                ReceiverMsg::ClassifiedObservation { ndx, decision } | ReceiverMsg::VerifiedLink { ndx, decision },
            ) => {
                // 目录版本本地创建后还会通过 Success 确认路径。
                let item = if decision == TransferDecision::FullTransfer {
                    lookup(ndx)
                } else {
                    release(ndx)
                };
                if let Some(item) = item {
                    record_classification(stats_consumer, decision, item).await?;
                } else {
                    continue;
                }
            }
            Some(ReceiverMsg::Classified { entry, decision }) => {
                record_classification(stats_consumer, decision, entry.into()).await?;
            }
            Some(ReceiverMsg::RequestsDone) => {
                if !ledger.transfer_done_sent() {
                    info!(
                        "[Sender Remote] All requests received, {} files to transfer",
                        ledger.transfer_count()
                    );
                    let terminal = if mirror.is_some() {
                        SenderMsg::MirrorTransferDone
                    } else {
                        SenderMsg::TransferDone
                    };
                    session_io(cancel, transport.send(terminal)).await??;
                    ledger.transition(RemoteSenderSessionLifecycle::TransferDoneSent);
                } else {
                    continue;
                }
            }
            Some(ReceiverMsg::FileFinalizing { ndx, budget_millis }) => {
                if finalizing.is_some() || last_sent_file != Some(ndx) || lookup(ndx).is_none() {
                    // Stale, duplicate, or unassociated messages cannot renew the wait.
                    continue;
                }
                if budget_millis == 0 {
                    return Err(AppError::RemoteAdvertisementProtocol {
                        reason: "Zero file finalization budget".into(),
                    });
                }
                let deadline = Instant::now()
                    .checked_add(Duration::from_millis(budget_millis))
                    .ok_or_else(|| AppError::RemoteAdvertisementProtocol {
                        reason: "File finalization budget overflow".into(),
                    })?;
                finalizing = Some((ndx, deadline));
            }
            Some(ReceiverMsg::Success { ndx }) => {
                if finalizing.is_some_and(|(active, _)| active == ndx) {
                    finalizing = None;
                }
                if last_sent_file == Some(ndx) {
                    last_sent_file = None;
                }
                // 编号只发布一次，首次终态取走观察，迟到的成功和错误均不再计数。
                if let Some(entry) = release(ndx) {
                    let path = entry.get_relative_path().to_string_lossy().into_owned();
                    checkpoint.record(path, ledger).await;
                } else {
                    continue;
                }
            }
            Some(ReceiverMsg::EntrySuccess { ref entry }) => {
                // 仅普通目录使用无编号成功回执。文件和链接必须通过编号取走观察。
                if !entry.get_is_dir() || entry.get_is_symlink() {
                    continue;
                }
                checkpoint
                    .record(entry.get_relative_path().to_string_lossy().into_owned(), ledger)
                    .await;
            }
            Some(ReceiverMsg::ListingProgress { steps }) => {
                if ledger.transfer_done_sent() || steps <= listing {
                    continue;
                }
                listing = steps;
            }
            Some(ReceiverMsg::BasisProgress { ndx, bytes }) => {
                // 分类按清单编号顺序进行，进度和请求同流。只需保留一个高水位。
                if ledger.transfer_done_sent()
                    || bytes == 0
                    || basis >= Some((ndx, bytes))
                    || table().get(ndx).is_none()
                {
                    continue;
                }
                basis = Some((ndx, bytes));
            }
            Some(ReceiverMsg::DirectoriesFinalized { count }) => {
                if !ledger.transfer_done_sent() || count <= finalized {
                    continue;
                }
                finalized = count;
            }
            Some(ReceiverMsg::Progress(snapshot)) => {
                let bytes = snapshot.bytes_transferred;
                apply_progress(stats_consumer, snapshot).await;
                if bytes <= published {
                    continue;
                }
                published = bytes;
            }
            Some(
                frame @ (ReceiverMsg::EntryError { .. }
                | ReceiverMsg::Error { .. }
                | ReceiverMsg::TargetPreserved { .. }),
            ) => {
                if let ReceiverMsg::Error { ndx, .. } = &frame {
                    if finalizing.is_some_and(|(active, _)| active == *ndx) {
                        finalizing = None;
                    }
                    if last_sent_file == Some(*ndx) {
                        last_sent_file = None;
                    }
                }
                if !ledger.record_diagnostic(stats_consumer, ndx_table, frame).await? {
                    continue;
                }
                if ledger.retention_closed {
                    return Err(AppError::RemoteAdvertisementPeerFailed {
                        diagnostic: "镜像清理未启动，接收端已报告保留范围".into(),
                    });
                }
            }
            Some(ReceiverMsg::CheckSource { path }) => {
                let Some((configured, policy)) = mirror.filter(|_| ledger.transfer_done_sent()) else {
                    return Err(AppError::RemoteAdvertisementProtocol {
                        reason: "Unexpected source check".into(),
                    });
                };
                validate_relative_path(Path::new(&path))?;
                let key = storage_path(Path::new(&path))?;
                // 子项、根绑定复核和回执共用一次预算，背压不能重新计时。
                let limit = policy.operation_timeout.min(idle_timeout).min(MIRROR_CHECK_TIMEOUT);
                let check_cancel = cancel.child_token();
                let mut presence = SourcePresence::Unknown;
                let exchange = async {
                    let _guard = check_cancel.clone().drop_guard();
                    let absent = mirror_source_absent(src_storage, configured, &key, policy, &check_cancel).await?;
                    presence = if absent {
                        SourcePresence::Absent
                    } else {
                        SourcePresence::Present
                    };
                    transport.inner.send(SenderMsg::SourceStatus { path, absent }).await?;
                    Ok::<_, AppError>(())
                };
                let result = tokio::select! {
                    biased;
                    () = cancel.cancelled() => Err(AppError::RemoteSenderInterrupted),
                    () = sleep_until(Instant::now() + limit) => Err(AppError::MirrorCheckTimeout { path: key.as_str().into() }),
                    result = exchange => result,
                };
                if let Err(error) = result {
                    let (reason, detail) = match presence {
                        SourcePresence::Unknown => (TargetRetentionReason::SourceQueryFailed, "源端复核未完成"),
                        SourcePresence::Present => (
                            TargetRetentionReason::SourceDeletionUnconfirmed,
                            "源路径仍存在，回执交付未确认",
                        ),
                        SourcePresence::Absent => (
                            TargetRetentionReason::StaleEvidence,
                            "源路径已缺失，回执交付未确认，目标删除结果未知",
                        ),
                    };
                    let mut retention = TargetRetention::entry(&key, reason);
                    retention.source_presence = presence;
                    StatisticConsumer::record_message(
                        stats_consumer,
                        &StorageEntryMessage::TargetPreserved {
                            retention: Box::new(retention),
                            reason: format!("{detail}，停止清理。{error}"),
                        },
                    )
                    .await?;
                    return Err(error);
                }
            }
            Some(ReceiverMsg::AllDone) => {
                if !ledger.transfer_done_sent() {
                    return Err(AppError::CopyError(
                        "Received AllDone before RequestsDone/TransferDone".into(),
                    ));
                }
                let pending = table().pending();
                if pending > 0 {
                    return Err(AppError::RemoteAdvertisementProtocol {
                        reason: format!("AllDone with {pending} missing indexed outcomes"),
                    });
                }
                ledger.transition(RemoteSenderSessionLifecycle::Completed);
                break;
            }
            Some(other) => {
                debug!("[Sender Remote] Ignoring message: {:?}", std::mem::discriminant(&other));
                continue;
            }
            None => return Err(AppError::CopyError("Transport closed during request/ack phase".into())),
        }
        deadline = Instant::now() + idle_timeout;
    }
    Ok(())
}

async fn mirror_source_absent(
    src: &StorageContext, configured: &str, key: &StoragePath, policy: NamespaceReadPolicy, cancel: &CancellationToken,
) -> StorageResult<bool> {
    let status = read_namespace_entry(src.storage(), key, None, policy, cancel).await?;
    if !matches!(status, NamespaceReadOutcome::Descriptor { descriptor: None, .. }) {
        return Ok(false);
    }
    src.confirm_visible_root(configured, key, None, policy, cancel).await?;
    Ok(true)
}

pub(super) async fn record_classification(
    stats_consumer: &Arc<AsyncMutex<StatisticConsumer>>, decision: TransferDecision, entry: ObservedItem,
) -> Result<()> {
    if let Some(message) = classification_to_stats_message(decision, entry) {
        StatisticConsumer::record_message(stats_consumer, &message).await?;
    }
    Ok(())
}

pub(super) async fn record_copy_error(
    stats_consumer: &Arc<AsyncMutex<StatisticConsumer>>, path: PathBuf, reason: String,
) -> Result<()> {
    let message = entry_error_stats_message(path, reason);
    StatisticConsumer::record_message(stats_consumer, &message).await?;
    Ok(())
}

pub(super) async fn apply_progress(stats_consumer: &Arc<AsyncMutex<StatisticConsumer>>, snapshot: ProgressSnapshot) {
    stats_consumer
        .lock()
        .await
        .get_bytes_tracker()
        .restore_published(snapshot.bytes_transferred);
    info!(
        "[Sender Remote] [{}] Progress: {} files ({}) transferred, {} dirs, {} skipped, {} errors, {:.1}s, {}/s",
        snapshot.receiver_id,
        snapshot.files_transferred,
        format_bytes(snapshot.bytes_transferred as f64, true),
        snapshot.dirs_created,
        snapshot.files_skipped,
        snapshot.error_count,
        snapshot.elapsed_secs,
        format_bytes(snapshot.speed_bytes_per_sec, true),
    );
}

pub(super) fn entry_error_stats_message(path: PathBuf, reason: String) -> StorageEntryMessage {
    StorageEntryMessage::Error {
        event: ErrorEvent::Copy,
        path,
        entry: None,
        reason,
    }
}

pub(super) fn classification_to_stats_message(
    decision: TransferDecision, entry: ObservedItem,
) -> Option<StorageEntryMessage> {
    match decision {
        TransferDecision::FullTransfer => Some(StorageEntryMessage::New(entry)),
        TransferDecision::DeltaTransfer => Some(StorageEntryMessage::Changed {
            entry,
            kind: ChangeKind::DataOnly,
        }),
        TransferDecision::MetadataOnly => Some(StorageEntryMessage::Changed {
            entry,
            kind: ChangeKind::MetadataOnly,
        }),
        TransferDecision::Skip => None,
        TransferDecision::Deleted => Some(StorageEntryMessage::Deleted(entry.entry)),
    }
}

// 已完成路径只用于本轮诊断，不作为下轮跳过文件的依据。每行保存一批，避免重读历史。
struct SenderCheckpoint {
    path: PathBuf,
    batch: Vec<String>,
    started: bool,
}

impl SenderCheckpoint {
    // 收尾时只保留本轮的已确认路径；本轮没有成功项时也覆盖上次的明细。
    async fn finish_partial(&mut self) {
        if !self.started || !self.batch.is_empty() {
            self.flush().await;
        }
    }

    async fn record(&mut self, path: String, ledger: &mut SenderSessionLedger) {
        ledger.record_success();
        self.batch.push(path);
        if self.batch.len() == 100 {
            self.flush().await;
        }
    }

    async fn flush(&mut self) {
        if let Err(error) = self.write_batch().await {
            warn!("[Sender Remote] 保存已完成路径失败: {error}");
        }
        self.batch.clear();
    }

    async fn write_batch(&mut self) -> io::Result<()> {
        let mut line = serde_json::to_vec(&self.batch)?;
        line.push(b'\n');
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(!self.started)
            .append(self.started)
            .open(&self.path)
            .await?;
        file.write_all(&line).await?;
        file.flush().await?;
        self.started = true;
        Ok(())
    }
}

fn stage_error(stage: &'static str, source: AppError) -> AppError {
    AppError::SenderSessionStage {
        stage,
        source: Box::new(source),
    }
}

/// 在发送 FileBegin 前由原生 source session 校验观察，并钉住所选源版本。
async fn open_observed_source(
    storage: &StorageContext, item: &ObservedItem, qos: Option<&QosManager>, idle: Duration, cancel: CancellationToken,
) -> StorageResult<ExpertSourceSession> {
    // 按请求限速的后端在读取前等待整个块的额度，给读取及网络传输留出预算。
    let mut chunk = storage.block_size;
    if let Some(qos) = qos
        && let Some(rate) = &qos.config().bandwidth
    {
        let bytes = u128::from(parse_bandwidth_string(rate)?).saturating_mul(idle.as_nanos()) / 3_000_000_000;
        chunk = chunk.min(u64::try_from(bytes).unwrap_or(u64::MAX).max(1));
    }
    let maximum = NonZeroUsize::new(chunk as usize).unwrap_or(NonZeroUsize::MIN);
    let mut request = ExpertSourceRequest::from_shared_observation(
        storage.roles.clone(),
        Arc::clone(&item.entry),
        item.version_index,
        cancel,
    )?
    .with_maximum_chunk_bytes(maximum);
    if let Some(qos) = qos {
        request = request.with_source_qos(qos.source_group(storage.block_size)?);
    }
    Ok(ExpertSourceSession::open(request).await?)
}
