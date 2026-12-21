use super::*;
#[cfg(target_os = "linux")]
use crate::migration::file_copy::metadata::apply_link_metadata;
#[cfg(target_os = "linux")]
use crate::migration::remote::test_file_acl;
#[cfg(target_os = "linux")]
use crate::scan::observe_path;
#[cfg(target_os = "linux")]
use crate::scan::observe_path_with_plan;
#[cfg(target_os = "linux")]
use data_mover::model::{AclMetadata, ObservationMode, ObservationPlan, StoragePath};
#[cfg(target_os = "linux")]
use data_mover::model::{StorageTimestamp, TimePrecision};
#[cfg(target_os = "linux")]
use data_mover::storage::MetadataMutation;
use data_mover::storage::NamespaceReadPolicy;
#[cfg(target_os = "linux")]
use std::{fs::Permissions, os::unix::fs::symlink, path::Path};
use tokio::time::timeout;

// ============================================================
// ndx 级 redo/ack 状态机集成测试（spec 测试计划 b–f）
//
// 用 HashMismatchInjector 包装 Sender 侧 transport，篡改特定 ndx 的
// `EndOfFile.source_hash`，人为制造 hash mismatch（不改动实际传输数据），
// 驱动真实的 Receiver session outcome policy 与 Sender 侧
// Redo/Success/Error 处理——与生产环境走同一套代码路径，只是用 in-process
// channel 代替真实 QUIC。
// ============================================================

/// 测试专用 Sender transport 包装：按 ndx 篡改 `EndOfFile.source_hash`，
/// 人为制造 hash mismatch，用于验证 redo 状态机。`corrupt_remaining`：
/// ndx → 还需损坏几次（每经过一次该 ndx 的 `EndOfFile` 递减，0 = 不再损坏）。
struct HashMismatchInjector {
    inner: InProcessSenderTransport,
    corrupt_remaining: Mutex<HashMap<i32, u32>>,
    remove_before_redo: Option<PathBuf>,
}

impl HashMismatchInjector {
    fn new(inner: InProcessSenderTransport, corrupt_remaining: HashMap<i32, u32>) -> Self {
        Self {
            inner,
            corrupt_remaining: Mutex::new(corrupt_remaining),
            remove_before_redo: None,
        }
    }
}

#[async_trait]
impl SenderTransport for HashMismatchInjector {
    async fn closed(&self) -> TransportError {
        self.inner.closed().await
    }

    async fn send(&self, msg: SenderMsg) -> TransportResult<()> {
        let msg = match msg {
            SenderMsg::EndOfFile { ndx, source_hash } => {
                let mut remaining = self.corrupt_remaining.lock().unwrap_or_else(PoisonError::into_inner);
                let budget = remaining.entry(ndx).or_insert(0);
                let source_hash = if *budget > 0 {
                    *budget -= 1;
                    Some("0".repeat(64))
                } else {
                    source_hash
                };
                SenderMsg::EndOfFile { ndx, source_hash }
            }
            other => other,
        };
        self.inner.send(msg).await
    }

    async fn recv(&self) -> Option<ReceiverMsg> {
        let msg = self.inner.recv().await;
        if matches!(msg, Some(ReceiverMsg::Redo { .. }))
            && let Some(path) = &self.remove_before_redo
        {
            fs::remove_file(path).unwrap();
        }
        msg
    }

    async fn close(&self) -> TransportResult<()> {
        self.inner.close().await
    }
}

/// 在首个实际 transfer request 交给 Sender session 前执行一次故障注入。
/// 这是测试 transport adapter，不暴露 session 私有阶段，也不恢复旧 phase seam。
struct DisruptOnFirstRequest<'a> {
    inner: &'a dyn SenderTransport,
    disrupt: Mutex<Option<Box<dyn FnOnce() + Send + 'a>>>,
}

#[async_trait]
impl SenderTransport for DisruptOnFirstRequest<'_> {
    async fn closed(&self) -> TransportError {
        self.inner.closed().await
    }

    async fn send(&self, msg: SenderMsg) -> TransportResult<()> {
        self.inner.send(msg).await
    }

    async fn recv(&self) -> Option<ReceiverMsg> {
        let message = self.inner.recv().await;
        if matches!(
            message,
            Some(ReceiverMsg::TransferRequest { .. } | ReceiverMsg::DeltaTransferRequest { .. })
        ) && let Some(disrupt) = self.disrupt.lock().unwrap_or_else(PoisonError::into_inner).take()
        {
            disrupt();
        }
        message
    }

    async fn close(&self) -> TransportResult<()> {
        self.inner.close().await
    }
}

/// 起 Receiver（`receive`）+ 跑 Sender 侧握手/鉴权/`SessionConfig` +
/// 文件列表与请求/ack 并发处理，返回 `(success_count, error_count)`。
/// `sender_transport` 可传入包装过的 transport（如 `HashMismatchInjector`），
/// 复用生产代码路径验证 redo 状态机。
async fn run_pipeline(
    sender_transport: &(dyn SenderTransport + 'static), receiver_transport: InProcessReceiverTransport,
    src_dir: &std::path::Path, dest_storage: Arc<StorageContext>, enable_integrity_check: bool,
) -> (u64, u64) {
    run_transfer(
        sender_transport,
        receiver_transport,
        src_dir,
        dest_storage,
        enable_integrity_check,
        false,
    )
    .await
}

async fn run_transfer(
    sender_transport: &(dyn SenderTransport + 'static), receiver_transport: InProcessReceiverTransport,
    src_dir: &std::path::Path, dest_storage: Arc<StorageContext>, enable_integrity_check: bool, enable_acl: bool,
) -> (u64, u64) {
    let src_storage = Arc::new(create_storage(src_dir.to_str().unwrap(), None, false).await.unwrap());
    let walkdir_iter = directory_pages(
        &src_storage,
        WalkOptions {
            concurrency: 4,
            ..Default::default()
        },
        enable_acl,
    )
    .unwrap();

    let receiver_handle =
        tokio::spawn(
            async move { receive(&receiver_transport, dest_storage, None, Duration::from_secs(3), true).await },
        );

    negotiate_handshake(sender_transport).await.unwrap();
    send_and_check_auth(sender_transport, None).await.unwrap();
    sender_transport
        .send(SenderMsg::SessionConfig(SessionConfig {
            transfer_mode: if enable_acl {
                TransferMode::Checkpoint
            } else {
                TransferMode::Direct
            },
            src_path: src_dir.to_string_lossy().to_string(),
            qos: None,
            peak_qos_rate: 1.0,
            iops: None,
            enable_integrity_check,
            enable_acl,
            is_source_reserved: true,
            block_size: None,
            delete_target: true,
            delta_size_threshold: None,
        }))
        .await
        .unwrap();

    let checkpoint_path = src_dir.join("unused_checkpoint.json");
    let stats_consumer = test_stats_consumer();
    let summary = RemoteSenderSession::new(RemoteSenderSessionDeps {
        idle_timeout: Duration::from_secs(30),
        transport: sender_transport,
        src_storage: &src_storage,
        walkdir_iter: &walkdir_iter,
        mirror: Some((
            src_dir.to_str().unwrap(),
            NamespaceReadPolicy {
                operation_timeout: Duration::from_secs(2),
                recovery_window: Duration::from_secs(3),
                retry_interval: Duration::from_millis(100),
            },
        )),
        qos: None,
        checkpoint_path: &checkpoint_path,
        stats_consumer: &stats_consumer,
    })
    .run(&CancellationToken::new())
    .await
    .unwrap();

    sender_transport.close().await.unwrap();
    receiver_handle.await.unwrap().unwrap();
    (summary.success_count, summary.error_count)
}

/// 与 `run_pipeline` 类似，但不用 `tokio::try_join!` 并发跑文件列表与请求处理，
/// 而是先完整跑完 `send_file_list_phase`（此时 `ndx_table` 已确定，size 等元数据
/// 已从源端读到），再执行 `disrupt`（测试在“文件列表已确定、请求处理还没开始”这个
/// 确定的时间点做破坏性操作，如删除源文件模拟源读失败），最后再跑
/// `process_requests_and_acks`。用于确定性地制造 Sender 侧源读失败场景，避免真实
/// 并发下的时序不确定性（见 issue #22 review [0]/[1]/[2]/[3]）。
///
/// 返回值带上 `stats_consumer`（issue #57）：供调用方断言 Sender 自检失败是否已
/// 正确喂入 `ErrorStats`（报表口径），而不只是本地 `error_count` u64。
async fn run_pipeline_with_disruption<'a>(
    sender_transport: &'a (dyn SenderTransport + 'static), receiver_transport: InProcessReceiverTransport,
    src_dir: &std::path::Path, dest_storage: Arc<StorageContext>, disrupt: impl FnOnce() + Send + 'a,
) -> (Arc<AsyncMutex<StatisticConsumer>>, u64, u64) {
    let src_storage = Arc::new(create_storage(src_dir.to_str().unwrap(), None, false).await.unwrap());
    let walkdir_iter = directory_pages(
        &src_storage,
        WalkOptions {
            concurrency: 4,
            ..Default::default()
        },
        false,
    )
    .unwrap();

    let receiver_handle =
        tokio::spawn(
            async move { receive(&receiver_transport, dest_storage, None, Duration::from_secs(3), true).await },
        );

    negotiate_handshake(sender_transport).await.unwrap();
    send_and_check_auth(sender_transport, None).await.unwrap();
    sender_transport
        .send(SenderMsg::SessionConfig(SessionConfig {
            transfer_mode: TransferMode::Direct,
            src_path: src_dir.to_string_lossy().to_string(),
            qos: None,
            peak_qos_rate: 1.0,
            iops: None,
            enable_integrity_check: true,
            enable_acl: false,
            is_source_reserved: true,
            block_size: None,
            delete_target: false,
            delta_size_threshold: None,
        }))
        .await
        .unwrap();

    let stats_consumer = test_stats_consumer();
    let checkpoint_path = src_dir.join("unused_checkpoint.json");
    let disrupting_transport = DisruptOnFirstRequest {
        inner: sender_transport,
        disrupt: Mutex::new(Some(Box::new(disrupt))),
    };
    let summary = RemoteSenderSession::new(RemoteSenderSessionDeps {
        idle_timeout: Duration::from_secs(30),
        transport: &disrupting_transport,
        src_storage: &src_storage,
        walkdir_iter: &walkdir_iter,
        mirror: None,
        qos: None,
        checkpoint_path: &checkpoint_path,
        stats_consumer: &stats_consumer,
    })
    .run(&CancellationToken::new())
    .await
    .unwrap();

    sender_transport.close().await.unwrap();
    receiver_handle.await.unwrap().unwrap();
    (stats_consumer, summary.success_count, summary.error_count)
}

/// (b) 全量·一次 mismatch → Sender 收 Redo 全量重发 → Success，`finalize_run_result` Ok。
#[tokio::test]
async fn full_transfer_redo_recovers_on_first_hash_mismatch() {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    let old = dest_dir.path().join("old");
    fs::write(&old, b"prior").unwrap();
    fs::write(src_dir.path().join("a.txt"), b"full transfer redo content").unwrap();

    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_transport) = create_in_process_pair();
    // 唯一文件的 ndx（root 页首个 entry，可预期为 0）首次 EndOfFile 被篡改一次 hash
    let injector = HashMismatchInjector::new(sender_transport, HashMap::from([(0, 1)]));

    let (success_count, error_count) =
        run_pipeline(&injector, receiver_transport, src_dir.path(), dest_storage, true).await;

    assert!(!old.exists());
    assert_eq!(error_count, 0, "首次 mismatch 应通过 redo 恢复，不应计入 error");
    assert_eq!(success_count, 1, "唯一文件应最终收到 Success{{ndx}}");
    assert!(finalize_run_result(error_count).is_ok());
    assert_eq!(
        fs::read(dest_dir.path().join("a.txt")).unwrap(),
        b"full transfer redo content"
    );
}

/// (c) 全量·连续两次 mismatch → Error 终态（`error_count` 计入，但 `finalize_run_result`
/// 报表驱动恒 Ok，不再是退出路径，见 issue #57）。
#[tokio::test]
async fn full_transfer_redo_second_mismatch_errors() {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    let old = dest_dir.path().join("old");
    fs::write(&old, b"prior").unwrap();
    fs::write(src_dir.path().join("a.txt"), b"always corrupted content").unwrap();

    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_transport) = create_in_process_pair();
    // ndx 0 两次 EndOfFile 都被篡改 → 首次 Redo，二次 Error
    let injector = HashMismatchInjector::new(sender_transport, HashMap::from([(0, 2)]));

    let (success_count, error_count) =
        run_pipeline(&injector, receiver_transport, src_dir.path(), dest_storage, true).await;

    assert_eq!(fs::read(old).unwrap(), b"prior");
    assert_eq!(success_count, 0);
    assert_eq!(error_count, 1, "连续两次 mismatch 应进入 Error 终态");
    assert!(
        src_dir.path().join("unused_checkpoint.json").exists(),
        "部分失败应保留 checkpoint"
    );
    assert!(
        finalize_run_result(error_count).is_ok(),
        "entry 级失败不应再使 finalize_run_result 返回 Err"
    );
    // .part 已清理，无残留最终文件（全量重发失败，目标端应保持无该文件）
    assert!(!dest_dir.path().join("a.txt").exists());
}

// ============================================================
// size 断言（issue #53）：截断注入测试
//
// 与 HashMismatchInjector 篡改 hash 不同，这里截断实际转发的字节，验证 disk_commit.rs
// ::finalize_file / receiver.rs::handle_end_of_file 新增的 size 断言能独立于 hash
// 校验拦截截断的提交并触发 Redo。
// ============================================================

/// 测试专用 Sender transport 包装：按目标文件相对路径截断该文件传输中命中的首个
/// `FileData` chunk 为原长度一半，并丢弃本次 attempt 剩余 chunk，同时把
/// `EndOfFile.source_hash` 改写为对截断后实际转发字节重新计算的自洽 hash——复现
/// 生产环境"同源失明"场景（截断发生在 hash 计算前，hash 与截断内容自洽，hash 校验
/// 拦不住），用于验证 size 断言不依赖 hash 独立拦截。`FileData` 不携带 ndx，测试场景
/// 单文件足够，故按相对路径定位。`truncate_remaining`：还需截断几次（每次目标文件
/// attempt 递减，0 = 之后透传，让 redo 重发成功），语义同
/// `HashMismatchInjector::corrupt_remaining`。
struct SizeTruncationInjector {
    inner: InProcessSenderTransport,
    target_path: PathBuf,
    target_ndx: Mutex<Option<i32>>,
    truncate_remaining: Mutex<u32>,
    /// 本次 attempt 是否已决定截断（`None` = 未决定；首个匹配 chunk 时决定并固定）
    truncating_this_attempt: Mutex<Option<bool>>,
    /// 本次 attempt 是否已发送过截断后的 chunk（发送后剩余 chunk 全部丢弃）
    truncated_once: Mutex<bool>,
    /// 已转发（截断后）的字节，供 `EndOfFile` 重算自洽 hash
    forwarded: Mutex<Vec<u8>>,
}

impl SizeTruncationInjector {
    fn new(inner: InProcessSenderTransport, target_path: PathBuf, truncate_remaining: u32) -> Self {
        Self {
            inner,
            target_path,
            target_ndx: Mutex::new(None),
            truncate_remaining: Mutex::new(truncate_remaining),
            truncating_this_attempt: Mutex::new(None),
            truncated_once: Mutex::new(false),
            forwarded: Mutex::new(Vec::new()),
        }
    }

    /// 本次 attempt 首个匹配 chunk 时决定是否截断（消耗一次预算），之后同一
    /// attempt 内固定；`EndOfFile` 处重置供下次 attempt（redo 重发）重新决定。
    fn is_truncating_this_attempt(&self) -> bool {
        let mut decided = self
            .truncating_this_attempt
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *decided.get_or_insert_with(|| {
            let mut remaining = self.truncate_remaining.lock().unwrap_or_else(PoisonError::into_inner);
            if *remaining > 0 {
                *remaining -= 1;
                true
            } else {
                false
            }
        })
    }
}

#[async_trait]
impl SenderTransport for SizeTruncationInjector {
    async fn closed(&self) -> TransportError {
        self.inner.closed().await
    }

    async fn send(&self, msg: SenderMsg) -> TransportResult<()> {
        match msg {
            SenderMsg::FilePage(page) => {
                for file in &page.files {
                    if file.entry.get_relative_path() == self.target_path.as_path() {
                        *self.target_ndx.lock().unwrap_or_else(PoisonError::into_inner) = Some(file.ndx);
                    }
                }
                self.inner.send(SenderMsg::FilePage(page)).await
            }
            SenderMsg::FileData { ndx, chunk }
                if *self.target_ndx.lock().unwrap_or_else(PoisonError::into_inner) == Some(ndx) =>
            {
                if !self.is_truncating_this_attempt() {
                    return self.inner.send(SenderMsg::FileData { ndx, chunk }).await;
                }
                let already_truncated = {
                    let mut truncated_once = self.truncated_once.lock().unwrap_or_else(PoisonError::into_inner);
                    std::mem::replace(&mut *truncated_once, true)
                };
                if already_truncated {
                    // 已发过截断 chunk：本 attempt 剩余 chunk 全部丢弃
                    return Ok(());
                }
                let half = chunk.data.len() / 2;
                let truncated_data = chunk.data.slice(0..half);
                self.forwarded
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .extend_from_slice(&truncated_data);
                self.inner
                    .send(SenderMsg::FileData {
                        ndx,
                        chunk: DataChunk {
                            offset: chunk.offset,
                            data: truncated_data,
                        },
                    })
                    .await
            }
            SenderMsg::EndOfFile { ndx, source_hash }
                if *self.target_ndx.lock().unwrap_or_else(PoisonError::into_inner) == Some(ndx) =>
            {
                let was_truncating = self
                    .truncating_this_attempt
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take()
                    == Some(true);
                *self.truncated_once.lock().unwrap_or_else(PoisonError::into_inner) = false;
                let source_hash = if was_truncating {
                    let forwarded = std::mem::take(&mut *self.forwarded.lock().unwrap_or_else(PoisonError::into_inner));
                    Some(blake3::hash(&forwarded).to_hex().to_string())
                } else {
                    source_hash
                };
                self.inner.send(SenderMsg::EndOfFile { ndx, source_hash }).await
            }
            other => self.inner.send(other).await,
        }
    }

    async fn recv(&self) -> Option<ReceiverMsg> {
        self.inner.recv().await
    }

    async fn close(&self) -> TransportResult<()> {
        self.inner.close().await
    }
}

/// (g) 全量·size 断言：截断 + 自洽 hash（同源失明复现）→ hash 校验通过但 size 不符
/// → `SizeMismatch` 触发 Redo → 全量重发恢复成功。验证 size 断言不依赖 hash 独立
/// 拦截截断的提交。
#[tokio::test]
async fn full_transfer_size_mismatch_redo_recovers_with_integrity_check() {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    fs::write(src_dir.path().join("a.txt"), b"full transfer size truncation content").unwrap();

    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let injector = SizeTruncationInjector::new(sender_transport, PathBuf::from("a.txt"), 1);

    let (success_count, error_count) =
        run_pipeline(&injector, receiver_transport, src_dir.path(), dest_storage, true).await;

    assert_eq!(error_count, 0, "首次 size mismatch 应通过 redo 恢复，不应计入 error");
    assert_eq!(success_count, 1, "唯一文件应最终收到 Success{{ndx}}");
    assert_eq!(
        fs::read(dest_dir.path().join("a.txt")).unwrap(),
        b"full transfer size truncation content"
    );
}

/// (h) 全量·size 断言：`enable_integrity_check=false` 时同样生效——hash 校验完全
/// 跳过，size 断言仍能独立拦截截断并触发 Redo，全量重发恢复成功。
#[tokio::test]
async fn full_transfer_size_mismatch_redo_recovers_without_integrity_check() {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    fs::write(src_dir.path().join("a.txt"), b"full transfer size truncation content").unwrap();

    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let injector = SizeTruncationInjector::new(sender_transport, PathBuf::from("a.txt"), 1);

    let (success_count, error_count) =
        run_pipeline(&injector, receiver_transport, src_dir.path(), dest_storage, false).await;

    assert_eq!(error_count, 0);
    assert_eq!(success_count, 1);
    assert_eq!(
        fs::read(dest_dir.path().join("a.txt")).unwrap(),
        b"full transfer size truncation content"
    );
}

/// (d) delta·一次 mismatch → Redo → Sender 降级全量重发 → Success。
#[tokio::test]
async fn delta_transfer_redo_downgrades_to_full_and_recovers() {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    let content = vec![b'A'; 4096];
    fs::write(src_dir.path().join("a.txt"), &content).unwrap();
    seed_delta_basis(dest_dir.path(), "a.txt", 4096);

    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let injector = HashMismatchInjector::new(sender_transport, HashMap::from([(0, 1)]));

    let (success_count, error_count) =
        run_pipeline(&injector, receiver_transport, src_dir.path(), dest_storage, true).await;

    assert_eq!(error_count, 0);
    assert_eq!(success_count, 1, "delta redo 降级全量重发后应最终成功");
    assert_eq!(fs::read(dest_dir.path().join("a.txt")).unwrap(), content);
}

/// (e) delta·连续两次 mismatch（首次 delta、redo 后降级全量再次 mismatch）→ Error。
#[tokio::test]
async fn delta_transfer_redo_second_mismatch_errors() {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    let content = vec![b'A'; 4096];
    fs::write(src_dir.path().join("a.txt"), &content).unwrap();
    seed_delta_basis(dest_dir.path(), "a.txt", 4096);

    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let injector = HashMismatchInjector::new(sender_transport, HashMap::from([(0, 2)]));

    let (success_count, error_count) =
        run_pipeline(&injector, receiver_transport, src_dir.path(), dest_storage, true).await;

    assert_eq!(success_count, 0);
    assert_eq!(error_count, 1, "delta 降级全量重发后再次 mismatch 应进入 Error 终态");
}

/// 测试专用 Sender transport 包装：按目标 ndx 丢弃该次传输的首个 delta token
/// （`DeltaMatch`/`DeltaData` 之一），模拟 delta 重建路径的截断，覆盖
/// `receiver.rs::handle_end_of_file` 新增的 size 断言。不改写 hash——配合
/// `enable_integrity_check=false` 使用，验证 hash 校验关闭时 size 断言仍能独立
/// 拦截。`drop_remaining`：还需丢弃几次（每次目标 ndx attempt 递减，0 = 之后
/// 透传），语义同 `HashMismatchInjector::corrupt_remaining`。
struct DeltaTruncationInjector {
    inner: InProcessSenderTransport,
    target_ndx: i32,
    drop_remaining: Mutex<u32>,
    /// 本次 attempt 是否已丢弃过一个 token（丢一个即可制造截断，其余 token 照常转发）
    dropped_this_attempt: Mutex<bool>,
}

impl DeltaTruncationInjector {
    fn new(inner: InProcessSenderTransport, target_ndx: i32, drop_remaining: u32) -> Self {
        Self {
            inner,
            target_ndx,
            drop_remaining: Mutex::new(drop_remaining),
            dropped_this_attempt: Mutex::new(false),
        }
    }

    /// 本次 attempt 遇到的第一个 delta token 是否应丢弃（消耗一次预算），之后同一
    /// attempt 内固定为不再丢。同步函数（无 `.await`），锁可安全跨整个函数体持有。
    fn should_drop(&self) -> bool {
        let mut dropped = self.dropped_this_attempt.lock().unwrap_or_else(PoisonError::into_inner);
        if *dropped {
            return false;
        }
        let mut remaining = self.drop_remaining.lock().unwrap_or_else(PoisonError::into_inner);
        if *remaining == 0 {
            return false;
        }
        *remaining -= 1;
        *dropped = true;
        true
    }
}

#[async_trait]
impl SenderTransport for DeltaTruncationInjector {
    async fn closed(&self) -> TransportError {
        self.inner.closed().await
    }

    async fn send(&self, msg: SenderMsg) -> TransportResult<()> {
        match &msg {
            SenderMsg::DeltaMatch { ndx, .. } | SenderMsg::DeltaData { ndx, .. } if *ndx == self.target_ndx => {
                if self.should_drop() {
                    return Ok(());
                }
            }
            SenderMsg::EndOfFile { ndx, .. } if *ndx == self.target_ndx => {
                *self.dropped_this_attempt.lock().unwrap_or_else(PoisonError::into_inner) = false;
            }
            _ => {}
        }
        self.inner.send(msg).await
    }

    async fn recv(&self) -> Option<ReceiverMsg> {
        self.inner.recv().await
    }

    async fn close(&self) -> TransportResult<()> {
        self.inner.close().await
    }
}

/// (i) delta·size 断言：`enable_integrity_check=false` 时丢弃一个 delta token 制造
/// 重建截断 → size 断言拦截（`handle_end_of_file`）→ Redo → 降级全量重发恢复成功。
#[tokio::test]
async fn delta_transfer_size_mismatch_redo_recovers_without_integrity_check() {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    let content = vec![b'A'; 4096];
    fs::write(src_dir.path().join("a.txt"), &content).unwrap();
    seed_delta_basis(dest_dir.path(), "a.txt", 4096);

    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let injector = DeltaTruncationInjector::new(sender_transport, 0, 1);

    let (success_count, error_count) =
        run_pipeline(&injector, receiver_transport, src_dir.path(), dest_storage, false).await;

    assert_eq!(error_count, 0);
    assert_eq!(success_count, 1, "delta size mismatch redo 降级全量重发后应最终成功");
    assert_eq!(fs::read(dest_dir.path().join("a.txt")).unwrap(), content);
}

/// (f) 计数不重复：文件走 `Success{ndx}`、符号链接走 `EntrySuccess`，
/// 共用同一个 `success_count` 但互不重复计数（无 mismatch 注入的基线场景）。
#[tokio::test]
async fn counts_do_not_double_count_across_ndx_and_entry_acks() {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    fs::write(src_dir.path().join("a.txt"), b"file one").unwrap();
    fs::write(src_dir.path().join("b.txt"), b"file two, slightly longer").unwrap();
    std::os::unix::fs::symlink("a.txt", src_dir.path().join("link")).unwrap();

    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_transport) = create_in_process_pair();

    let (success_count, error_count) = run_pipeline(
        &sender_transport,
        receiver_transport,
        src_dir.path(),
        dest_storage,
        true,
    )
    .await;

    assert_eq!(error_count, 0);
    assert_eq!(
        success_count, 3,
        "2 个文件 Success{{ndx}} + 1 个符号链接 EntrySuccess，共 3，互不重复计数"
    );
}

// ============================================================
// Sender 自检失败 accounting 回归测试（review 轮次 #48 finding [0]/[1]/[2]/[3]）
//
// 用 `run_pipeline_with_disruption` 在“文件列表已确定、请求处理还没开始”这个
// 确定的时间点删除源文件（或预置目标端阻塞路径），确定性地制造 Sender 侧源读
// 失败 / 符号链接读失败 / Receiver 侧 resume_prepare 失败，避免真实并发下的时序
// 不确定性。所有断言「不 hang」的测试都用 tokio::time::timeout 包住，回归时超时
// 失败而不是把整个测试套 hang 死。
// ============================================================

/// [0] 全量源读失败：Sender 自增 error_count，且喂入 `ErrorStats`（issue #57：报表
/// 驱动，`finalize_run_result` 恒 Ok，失败改由终态报表承载），不再是原先的
/// 「仅 completed_count++、exit 0 且目标端静默缺文件」。
#[tokio::test]
async fn full_transfer_source_read_failure_bumps_error_count() {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    let src_file = src_dir.path().join("a.txt");
    fs::write(&src_file, b"will be deleted before Sender reads it").unwrap();

    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_transport) = create_in_process_pair();

    let (stats_consumer, success_count, error_count) = tokio::time::timeout(
        Duration::from_secs(10),
        run_pipeline_with_disruption(
            &sender_transport,
            receiver_transport,
            src_dir.path(),
            dest_storage,
            || {
                fs::remove_file(&src_file).unwrap();
            },
        ),
    )
    .await
    .expect("全量源读失败不应导致流水线 hang");

    assert_eq!(success_count, 0);
    assert_eq!(error_count, 1, "源读失败应使 Sender 自增 error_count");
    assert!(
        finalize_run_result(error_count).is_ok(),
        "entry 级失败不应再使 finalize_run_result 返回 Err"
    );
    assert!(!dest_dir.path().join("a.txt").exists(), "目标端不应静默出现该文件");

    let consumer = stats_consumer.lock().await;
    match &consumer.stats {
        StatsKind::Incremental(s) => {
            assert_eq!(
                s.error_stats.copy, 1,
                "Sender 自检读失败应喂入 ErrorStats.copy（issue #57），报表才能如实反映失败"
            );
        }
        other => panic!("expected StatsKind::Incremental, got {other:?}"),
    }
}

struct SourceAdmissionTrace {
    inner: InProcessSenderTransport,
    begins: AtomicUsize,
    successes: AtomicUsize,
}
#[async_trait]
impl SenderTransport for SourceAdmissionTrace {
    async fn closed(&self) -> TransportError {
        self.inner.closed().await
    }

    async fn send(&self, mut message: SenderMsg) -> TransportResult<()> {
        match &mut message {
            SenderMsg::Handshake(handshake) => handshake.features.delta = false,
            SenderMsg::FileBegin { .. } => {
                self.begins.fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
        self.inner.send(message).await
    }
    async fn recv(&self) -> Option<ReceiverMsg> {
        let message = self.inner.recv().await;
        if matches!(
            message,
            Some(ReceiverMsg::Success { .. } | ReceiverMsg::EntrySuccess { .. })
        ) {
            self.successes.fetch_add(1, Ordering::Relaxed);
        }
        message
    }
    async fn close(&self) -> TransportResult<()> {
        self.inner.close().await
    }
}

#[tokio::test]
async fn replaced_empty_source_is_refused_before_file_begin_and_does_not_publish_or_ack() {
    let source = tempdir().unwrap();
    let destination = tempdir().unwrap();
    fs::write(source.path().join("empty"), []).unwrap();
    fs::write(destination.path().join("empty"), b"published").unwrap();
    let target = Arc::new(
        create_storage(destination.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender, receiver) = create_in_process_pair();
    let trace = SourceAdmissionTrace {
        inner: sender,
        begins: AtomicUsize::new(0),
        successes: AtomicUsize::new(0),
    };
    let (stats, successes, errors) = tokio::time::timeout(
        Duration::from_secs(10),
        run_pipeline_with_disruption(&trace, receiver, source.path(), target, || {
            fs::write(source.path().join("replacement"), []).unwrap();
            fs::rename(source.path().join("replacement"), source.path().join("empty")).unwrap();
        }),
    )
    .await
    .expect("source refusal must terminate the pending NDX");
    assert_eq!((successes, errors), (0, 1));
    assert_eq!(trace.begins.load(Ordering::Relaxed), 0);
    assert_eq!(trace.successes.load(Ordering::Relaxed), 0);
    assert_eq!(fs::read(destination.path().join("empty")).unwrap(), b"published");
    assert!(matches!(&stats.lock().await.stats, StatsKind::Incremental(value) if value.error_stats.copy == 1));
}

/// [2] delta 源读失败：该 ndx 正常完成（不 hang），Sender 自增 error_count 并喂入
/// `ErrorStats`（issue #57）。修复前 `handle_delta_transfer` 读失败只
/// `return Ok(false)`、不发任何消息，Receiver 该 ndx 永不完成，两端 hang。
#[tokio::test]
async fn delta_transfer_source_read_failure_completes_ndx_without_hang() {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    let src_file = src_dir.path().join("a.txt");
    fs::write(&src_file, vec![b'A'; 4096]).unwrap();
    seed_delta_basis(dest_dir.path(), "a.txt", 4096);

    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_transport) = create_in_process_pair();

    let (stats_consumer, success_count, error_count) = tokio::time::timeout(
        Duration::from_secs(10),
        run_pipeline_with_disruption(
            &sender_transport,
            receiver_transport,
            src_dir.path(),
            dest_storage,
            || {
                fs::remove_file(&src_file).unwrap();
            },
        ),
    )
    .await
    .expect("delta 源读失败不应导致该 ndx 永不完成（hang）");

    assert_eq!(success_count, 0);
    assert_eq!(error_count, 1);
    assert!(
        finalize_run_result(error_count).is_ok(),
        "entry 级失败不应再使 finalize_run_result 返回 Err"
    );

    let consumer = stats_consumer.lock().await;
    match &consumer.stats {
        StatsKind::Incremental(s) => {
            assert_eq!(
                s.error_stats.copy, 1,
                "delta 自检读失败应喂入 ErrorStats.copy（issue #57）"
            );
        }
        other => panic!("expected StatsKind::Incremental, got {other:?}"),
    }
}

/// [3] 符号链接读失败：该 ndx 正常完成（不 hang），Sender 自增 error_count。修复前
/// `read_symlink` 失败只记日志、不发任何消息，Receiver 该 ndx 永不完成，两端 hang。
#[tokio::test]
async fn symlink_read_failure_completes_ndx_without_hang() {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    let link_path = src_dir.path().join("link");
    std::os::unix::fs::symlink("target-does-not-matter", &link_path).unwrap();

    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_transport) = create_in_process_pair();

    let (_stats_consumer, success_count, error_count) = tokio::time::timeout(
        Duration::from_secs(10),
        run_pipeline_with_disruption(
            &sender_transport,
            receiver_transport,
            src_dir.path(),
            dest_storage,
            || {
                fs::remove_file(&link_path).unwrap();
            },
        ),
    )
    .await
    .expect("符号链接读失败不应导致该 ndx 永不完成（hang）");

    assert_eq!(success_count, 0);
    assert_eq!(error_count, 1);
    assert!(
        finalize_run_result(error_count).is_ok(),
        "entry 级失败不应再使 finalize_run_result 返回 Err"
    );
}

/// [1] 同一 ndx 上「Sender 源读失败」与「Receiver resume_prepare 失败」并发触发
/// （预置目标端 `.deepsync-part` 路径为目录，令 dc task 的 `FileBegin` 独立上报
/// `HardError`；同时删除源文件令 Sender 自己的 chunk 读取也失败）：这是 redo 期间
/// 两个独立来源可能各自上报同一 ndx 终态/失败的场景。修复前 Receiver 侧
/// completed_count 会被双计，导致主循环在其余在途文件（healthy.txt）到达前就
/// 提前 break、丢消息或 hang；Sender 侧 error_count 也会被复合失败双计（一次
/// 自检 + 一次 Receiver 回传的 Error{ndx}）。修复后两侧都按 ndx 去重：
/// healthy.txt 正常送达、流水线不 hang，error_count 恰好等于故意失败的文件数。
#[tokio::test]
async fn same_ndx_double_failure_does_not_drop_inflight_files() {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    let broken_file = src_dir.path().join("broken.txt");
    fs::write(&broken_file, b"will be deleted before Sender reads it").unwrap();
    fs::write(src_dir.path().join("healthy.txt"), b"should still arrive").unwrap();
    // 让 broken.txt 的 resume_prepare 必然失败（EISDIR）：预先在目标端占用它的
    // .part 路径为目录。
    fs::create_dir_all(dest_dir.path().join("broken.txt.deepsync-part")).unwrap();

    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_transport) = create_in_process_pair();

    let (stats_consumer, success_count, error_count) = tokio::time::timeout(
        Duration::from_secs(10),
        run_pipeline_with_disruption(
            &sender_transport,
            receiver_transport,
            src_dir.path(),
            dest_storage,
            || {
                fs::remove_file(&broken_file).unwrap();
            },
        ),
    )
    .await
    .expect("同一 ndx 的双重终态若未去重会导致 completed_count 打不平、主循环 hang");

    assert_eq!(
        success_count, 1,
        "healthy.txt 不应因 broken.txt 的双重终态被提前 break 而丢失"
    );
    // broken.txt 的失败同时被 Sender 自检（源读失败）与 Receiver 回传
    // （resume_prepare 失败的 Error{ndx}）各自独立上报一次；按 ndx 去重后
    // error_count 应恰好等于故意失败的文件数（1），而不是被复合失败计成 2。
    assert_eq!(
        error_count, 1,
        "同一 ndx 的复合失败（源读失败 + resume_prepare 失败）应只计一次 error_count"
    );
    assert_eq!(
        fs::read(dest_dir.path().join("healthy.txt")).unwrap(),
        b"should still arrive"
    );

    // 报表口径（issue #57）应与本地 error_count 去重结果一致：同一 ndx 的复合失败
    // 只应喂入一次 ErrorStats，不应因两个独立触发源（Sender 自检 + Receiver 回传）
    // 各喂一次而被重复计入 2。
    let consumer = stats_consumer.lock().await;
    match &consumer.stats {
        StatsKind::Incremental(s) => {
            assert_eq!(
                s.error_stats.total(),
                1,
                "同一 ndx 的复合失败应只喂入一次 ErrorStats（与 error_count 去重口径一致）"
            );
        }
        other => panic!("expected StatsKind::Incremental, got {other:?}"),
    }
}

/// [5] `enable_integrity_check=false` 时 delta 重建 hash 不符不应触发 redo、
/// 不应导致非零退出——按原样写入（与全量路径 `disk_commit.rs::finalize_file`
/// 的门控行为一致）。用 `HashMismatchInjector` 篡改 hash（若未正确门控，这会被
/// 误判为 mismatch 触发 redo）。
#[tokio::test]
async fn delta_hash_mismatch_ignored_when_integrity_check_disabled() {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    let content = vec![b'A'; 4096];
    fs::write(src_dir.path().join("a.txt"), &content).unwrap();
    seed_delta_basis(dest_dir.path(), "a.txt", 4096);

    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_transport) = create_in_process_pair();
    // 每次 EndOfFile 都篡改 hash（若门控生效，篡改的 hash 应被直接忽略，不触发 redo）
    let injector = HashMismatchInjector::new(sender_transport, HashMap::from([(0, u32::MAX)]));

    let (success_count, error_count) =
        run_pipeline(&injector, receiver_transport, src_dir.path(), dest_storage, false).await;

    assert_eq!(error_count, 0, "关闭完整性校验时不应因篡改的 hash 而失败");
    assert_eq!(success_count, 1, "应直接按原样写入成功，不触发 redo");
    assert_eq!(fs::read(dest_dir.path().join("a.txt")).unwrap(), content);
}

#[tokio::test]
async fn redo_source_failure_is_reported_exactly_once() {
    let source = tempdir().unwrap();
    let target = tempdir().unwrap();
    let path = source.path().join("retry");
    fs::write(&path, b"redo fail").unwrap();
    let dest = Arc::new(
        create_storage(target.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender, receiver) = create_in_process_pair();
    let mut injector = HashMismatchInjector::new(sender, HashMap::from([(0, 1)]));
    injector.remove_before_redo = Some(path);
    let (stats, successes, errors) = timeout(
        Duration::from_secs(10),
        run_pipeline_with_disruption(&injector, receiver, source.path(), dest, || {}),
    )
    .await
    .unwrap();
    assert_eq!((successes, errors), (0, 1));
    assert!(matches!(&stats.lock().await.stats, StatsKind::Incremental(value) if value.error_stats.copy == 1));
}

#[tokio::test]
async fn symlink_replacement_after_listing_preserves_existing_target() {
    for matching_link in [true, false] {
        let src_dir = tempdir().unwrap();
        let dest_dir = tempdir().unwrap();
        let link_path = src_dir.path().join("link");
        std::os::unix::fs::symlink("a", &link_path).unwrap();

        let destination = dest_dir.path().join("link");
        if matching_link {
            std::os::unix::fs::symlink("a", &destination).unwrap();
        } else {
            fs::write(&destination, b"existing").unwrap();
        }
        let before = fs::symlink_metadata(&destination).unwrap().modified().unwrap();

        let dest_storage = Arc::new(
            create_storage(dest_dir.path().to_str().unwrap(), None, true)
                .await
                .unwrap(),
        );
        let (sender_transport, receiver_transport) = create_in_process_pair();

        let (_stats_consumer, success_count, error_count) = timeout(
            Duration::from_secs(10),
            run_pipeline_with_disruption(
                &sender_transport,
                receiver_transport,
                src_dir.path(),
                dest_storage,
                || {
                    fs::remove_file(&link_path).unwrap();
                    std::os::unix::fs::symlink("./a", &link_path).unwrap();
                },
            ),
        )
        .await
        .expect("替换链接后仍应完成该 ndx");

        assert_eq!(success_count, 0);
        assert_eq!(error_count, 1);
        assert_eq!(fs::symlink_metadata(&destination).unwrap().modified().unwrap(), before);
        if matching_link {
            assert_eq!(fs::read_link(destination).unwrap(), PathBuf::from("a"));
        } else {
            assert_eq!(fs::read(destination).unwrap(), b"existing");
        }
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn matched_links_complete_once_alongside_data_and_a_source_failure() {
    let src = tempdir().unwrap();
    let dst = tempdir().unwrap();
    let target = Arc::new(create_storage(dst.path().to_str().unwrap(), None, true).await.unwrap());
    let source = create_storage(src.path().to_str().unwrap(), None, false).await.unwrap();
    for name in ["skip", "metadata", "failed"] {
        for (root, storage) in [(&src, &source), (&dst, target.as_ref())] {
            symlink("a", root.path().join(name)).unwrap();
            let observed = observe_path(storage.storage(), Path::new(name)).await.unwrap();
            let seconds = if name == "metadata" && root.path() == dst.path() {
                200
            } else {
                100
            };
            apply_link_metadata(
                storage.storage(),
                observed.path(),
                observed.identity_key(),
                None,
                Some(StorageTimestamp::new(seconds * 1_000_000_000, TimePrecision::Seconds).unwrap()),
                &CancellationToken::new(),
            )
            .await
            .unwrap();
        }
    }
    fs::write(src.path().join("payload"), b"copied").unwrap();
    let (sender, receiver) = create_in_process_pair();
    let (stats, successes, errors) = timeout(
        Duration::from_secs(5),
        run_pipeline_with_disruption(&sender, receiver, src.path(), target, || {
            fs::remove_file(src.path().join("failed")).unwrap()
        }),
    )
    .await
    .unwrap();
    assert_eq!((successes, errors), (1, 1));
    assert_eq!(fs::read(dst.path().join("payload")).unwrap(), b"copied");
    for name in ["skip", "metadata", "failed"] {
        let path = dst.path().join(name);
        assert_eq!(fs::read_link(&path).unwrap(), PathBuf::from("a"));
        assert_eq!(
            fs::symlink_metadata(path).unwrap().modified().unwrap(),
            SystemTime::UNIX_EPOCH + Duration::from_secs(100)
        );
    }
    assert!(
        matches!(&stats.lock().await.stats, StatsKind::Incremental(value) if value.changed.symlink_count == 1 && value.new.symlink_count == 0 && value.error_stats.copy == 1)
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn staged_acl_survives_mirror_redo_without_touching_old_inode() -> Result<()> {
    let src = tempdir()?;
    let dst = tempdir()?;
    let held = tempdir()?;
    fs::write(src.path().join("file"), b"replacement contents")?;
    fs::write(dst.path().join("file"), b"prior")?;
    fs::hard_link(dst.path().join("file"), held.path().join("file"))?;
    let source = create_storage(src.path().to_str().unwrap(), None, false).await?;
    let target = Arc::new(create_storage(dst.path().to_str().unwrap(), None, true).await?);
    let prior = create_storage(held.path().to_str().unwrap(), None, false).await?;
    let acl = test_file_acl();
    source
        .storage()
        .metadata()?
        .apply(
            &StoragePath::new("file").unwrap(),
            MetadataMutation::Acl(acl.clone()),
            CancellationToken::new(),
        )
        .await
        .map_err(StorageError::from)?;
    let plan = ObservationPlan::default().with_acl(ObservationMode::BestEffort);
    let path = Path::new("file");
    let before = observe_path_with_plan(prior.storage(), path, plan).await?;
    let (sender, receiver) = create_in_process_pair();
    let injector = HashMismatchInjector::new(sender, HashMap::from([(0, 1)]));
    let counts = run_transfer(&injector, receiver, src.path(), target.clone(), true, true).await;
    assert_eq!(
        observe_path_with_plan(prior.storage(), path, plan)
            .await?
            .metadata()
            .acl(),
        before.metadata().acl()
    );
    assert_eq!(
        observe_path_with_plan(target.storage(), path, plan)
            .await?
            .metadata()
            .acl()
            .value(),
        Some(&acl)
    );
    assert_eq!(fs::read(dst.path().join(path))?, b"replacement contents");
    assert_eq!(counts, (1, 0));
    assert_eq!(injector.corrupt_remaining.lock().unwrap().get(&0), Some(&0));
    // 只改变 ACL，保持数据、mtime 和 mode 不变，第二轮也必须恢复源属性。
    fs::set_permissions(dst.path().join(path), Permissions::from_mode(0o640))?;
    let empty = AclMetadata::new_posix(None, None).unwrap();
    target
        .storage()
        .metadata()?
        .apply(
            &StoragePath::new("file").unwrap(),
            MetadataMutation::Acl(empty),
            CancellationToken::new(),
        )
        .await
        .map_err(StorageError::from)?;
    let (sender, receiver) = create_in_process_pair();
    run_transfer(&sender, receiver, src.path(), target.clone(), true, true).await;
    assert_eq!(
        observe_path_with_plan(target.storage(), path, plan)
            .await?
            .metadata()
            .acl()
            .value(),
        Some(&acl)
    );
    Ok(())
}
