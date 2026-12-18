use super::*;
use bytes::Bytes;
use tokio::time::timeout;

// ============================================================
// Receiver 分类信号正确性（issue #23 测试计划 2）：双端真实 StorageContext +
// receive，验证 New/Changed(含 MetadataOnly)/Skip/Deleted 五类判定
// 各自产生正确的 wire 信号，且执行动作（是否传输/是否本地改元数据/是否删除）与
// 判定一致。
// ============================================================

/// 起 `receive` 并完成握手（`delta_enabled=false` 时构造 delta:false
/// 的本端能力集触发降级协商，走 `TransferRequest{decision:DeltaTransfer}` 而非
/// `DeltaTransferRequest`）+ 鉴权 + `SessionConfig`，返回
/// `(sender_transport, receiver_handle)`。`delta_size_threshold` 恒为 `None`
/// （receiver 侧使用默认 512MiB），需要 override 见
/// `spawn_receiver_and_handshake_with_threshold`。
async fn spawn_receiver_and_handshake(
    dest_storage: Arc<StorageContext>, delete_target: bool, delta_enabled: bool,
) -> (InProcessSenderTransport, JoinHandle<Result<()>>) {
    spawn_receiver_and_handshake_with_threshold(dest_storage, delete_target, delta_enabled, None).await
}

/// 同 `spawn_receiver_and_handshake`，另可指定 `delta_size_threshold`（透传给
/// `SessionConfig`，供 issue #54 阶段 0 的 size 门槛降级测试使用）。
async fn spawn_receiver_and_handshake_with_threshold(
    dest_storage: Arc<StorageContext>, delete_target: bool, delta_enabled: bool, delta_size_threshold: Option<String>,
) -> (InProcessSenderTransport, JoinHandle<Result<()>>) {
    receiver_with_budget(
        dest_storage,
        delete_target,
        delta_enabled,
        delta_size_threshold,
        Duration::from_secs(3),
        128,
    )
    .await
}

async fn receiver_with_budget(
    dest_storage: Arc<StorageContext>, delete_target: bool, delta_enabled: bool, delta_size_threshold: Option<String>,
    budget: Duration, capacity: usize,
) -> (InProcessSenderTransport, JoinHandle<Result<()>>) {
    let (sender_transport, receiver_transport) = create_in_process_pair_with_capacity(capacity);
    let receiver_handle =
        tokio::spawn(async move { receive(&receiver_transport, dest_storage, None, budget, true).await });

    if delta_enabled {
        negotiate_handshake(&sender_transport).await.unwrap();
    } else {
        let handshake = ProtocolHandshake {
            features: FeatureFlags {
                delta: false,
                ..FeatureFlags::current()
            },
            ..ProtocolHandshake::current()
        };
        sender_transport.send(SenderMsg::Handshake(handshake)).await.unwrap();
        match sender_transport.recv().await {
            Some(ReceiverMsg::HandshakeAck(HandshakeResult::Accepted { features, .. })) => {
                assert!(!features.delta, "delta 应协商为 false");
            }
            other => panic!("expected HandshakeAck(Accepted), got {other:?}"),
        }
    }

    send_and_check_auth(&sender_transport, None).await.unwrap();
    sender_transport
        .send(SenderMsg::SessionConfig(SessionConfig {
            transfer_mode: TransferMode::Direct,
            src_path: String::new(),
            qos: None,
            peak_qos_rate: 1.0,
            iops: None,
            enable_integrity_check: true,
            enable_acl: false,
            is_source_reserved: true,
            block_size: None,
            delete_target,
            delta_size_threshold,
        }))
        .await
        .unwrap();

    (sender_transport, receiver_handle)
}

/// 用真实 `directory_pages` 遍历 `dir`（测试前提：目录下恰好一个顶层文件）返回第一页 +
/// 该文件的 ndx。
async fn single_file_page(dir: &std::path::Path) -> (DirPageResult, i32) {
    let storage = Arc::new(create_storage(dir.to_str().unwrap(), None, false).await.unwrap());
    let walkdir_iter = directory_pages(
        &storage,
        WalkOptions {
            concurrency: 4,
            ..Default::default()
        },
        false,
    )
    .unwrap();
    let page = match walkdir_iter.next().await {
        Some(NdxEvent::Page(p, _)) => p,
        other => panic!("expected Page, got {other:?}"),
    };
    assert_eq!(page.files.len(), 1, "测试前提：目录下应恰好一个顶层文件");
    let ndx = page.files[0].ndx;
    (page, ndx)
}

/// 构造一个空的根目录页（`dir_path=""`，无文件/子目录），仅用于驱动 orphan-delete
/// 分支（`DestIndex::orphaned_entries()`），不触发任何 `TransferRequest`。
fn empty_root_page() -> DirPageResult {
    DirPageResult {
        dir_path: String::new(),
        ndx_start: 0,
        files: vec![],
        subdirs: vec![],
        gap_ndx: 0,
    }
}

/// 将 `path` 的 mtime 精确设为 `secs`（Unix 纪元秒）：`data_check` 按 mtime+size
/// 精确比较，两次独立 `fs::write` 之间哪怕微秒级的写入时间差都会被判定为不匹配，
/// 必须显式对齐 src/dest 双方的 mtime 才能可靠触发 `MetadataOnly`/`Skip`。
fn set_mtime(path: &std::path::Path, secs: u64) {
    let f = File::open(path).unwrap();
    f.set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(secs))
        .unwrap();
}

/// 跳过间歇性到达的 `Progress` 快照：`receive` 内 `progress_reporter`
/// 每 5s 上报一次，`tokio::time::interval` 首个 tick 立即触发（tokio 默认行为），
/// 可能与本测试关心的分类信号交错到达，与断言无关，跳过后返回下一条非 `Progress`
/// 消息（真正非预期的消息仍会被调用方的 `other => panic!` 分支捕获，不会被此函数
/// 悄悄吞掉）。
async fn recv_skip_progress(sender_transport: &InProcessSenderTransport) -> Option<ReceiverMsg> {
    loop {
        match sender_transport.recv().await {
            Some(ReceiverMsg::Progress(_) | ReceiverMsg::DirectoriesFinalized { .. }) => continue,
            other => return other,
        }
    }
}

/// 发 `FileListDone`（消费 `RequestsDone`，若此前多出一条非预期消息会在此 panic，
/// 天然验证"没有额外分类信号"）→ 对 `pending_ndx` 逐个发合成 `EntryError` 完成该
/// ndx（测试不需要真实文件传输，只关心分类信号本身）→ `TransferDone` → drain 到
/// `AllDone` → `close` + `join`。
async fn finish_phase(
    sender_transport: &InProcessSenderTransport, receiver_handle: JoinHandle<Result<()>>, pending_ndx: &[i32],
    entries: u64,
) {
    sender_transport
        .send(SenderMsg::FileListDone { pages: 1, entries })
        .await
        .unwrap();
    match recv_skip_progress(sender_transport).await {
        Some(ReceiverMsg::RequestsDone) => {}
        other => panic!("expected RequestsDone, got {other:?}"),
    }
    for &ndx in pending_ndx {
        sender_transport
            .send(SenderMsg::EntryError {
                path: PathBuf::from("synthetic"),
                reason: "test synthetic completion".into(),
                ndx: Some(ndx),
            })
            .await
            .unwrap();
    }
    sender_transport.send(SenderMsg::TransferDone).await.unwrap();
    loop {
        match sender_transport.recv().await {
            Some(ReceiverMsg::AllDone) => break,
            Some(_) => continue,
            None => panic!("transport closed before AllDone"),
        }
    }
    sender_transport.close().await.unwrap();
    receiver_handle.await.unwrap().unwrap();
}

/// dest 缺失该条目 → 发 `TransferRequest{decision: FullTransfer}`，无 `Classified`
#[tokio::test]
async fn recv_file_list_full_transfer_signal() {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    fs::write(src_dir.path().join("a.txt"), b"new file").unwrap();

    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_handle) = spawn_receiver_and_handshake(dest_storage, false, true).await;

    let (page, ndx) = single_file_page(src_dir.path()).await;
    sender_transport.send(SenderMsg::FilePage(page)).await.unwrap();

    match recv_skip_progress(&sender_transport).await {
        Some(ReceiverMsg::TransferRequest {
            ndx: got,
            decision: TransferDecision::FullTransfer,
        }) => assert_eq!(got, ndx),
        other => panic!("expected TransferRequest{{decision:FullTransfer}}, got {other:?}"),
    }

    finish_phase(&sender_transport, receiver_handle, &[ndx], 1).await;
}

/// dest 存在但内容不同 + delta 能力未协商成功 → 降级为整份传输，但 `decision` 仍
/// 携带 `DeltaTransfer`（wire 动作降级，分类判定不变，供 Sender 侧统计为 Changed）
#[tokio::test]
async fn recv_file_list_delta_transfer_downgrade_signal() {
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
    let (sender_transport, receiver_handle) = spawn_receiver_and_handshake(dest_storage, false, false).await;

    let (page, ndx) = single_file_page(src_dir.path()).await;
    sender_transport.send(SenderMsg::FilePage(page)).await.unwrap();

    match recv_skip_progress(&sender_transport).await {
        Some(ReceiverMsg::TransferRequest {
            ndx: got,
            decision: TransferDecision::DeltaTransfer,
        }) => assert_eq!(got, ndx),
        other => panic!("expected TransferRequest{{decision:DeltaTransfer}}（delta 降级）, got {other:?}"),
    }

    finish_phase(&sender_transport, receiver_handle, &[ndx], 1).await;
}

/// dest 存在但内容不同 + delta 协商成功 → 发 `DeltaTransferRequest`（回归：本消息
/// 本身无歧义地代表 Changed，不需要携带 `decision` 字段）
#[tokio::test]
async fn recv_file_list_delta_transfer_negotiated_signal() {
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
    let (sender_transport, receiver_handle) = spawn_receiver_and_handshake(dest_storage, false, true).await;

    let (page, ndx) = single_file_page(src_dir.path()).await;
    sender_transport.send(SenderMsg::FilePage(page)).await.unwrap();

    match recv_skip_progress(&sender_transport).await {
        Some(ReceiverMsg::DeltaTransferRequest { ndx: got, .. }) => assert_eq!(got, ndx),
        other => panic!("expected DeltaTransferRequest, got {other:?}"),
    }

    finish_phase(&sender_transport, receiver_handle, &[ndx], 1).await;
}

/// dest 存在但内容不同 + delta 协商成功，但文件 size 超过 `delta_size_threshold` 门槛
/// → 降级为整份传输，`decision` 仍携带 `DeltaTransfer`（同
/// `recv_file_list_delta_transfer_downgrade_signal`，触发条件不同：这里是 size 门槛而非
/// 能力协商失败，见 issue #54 阶段 0）
#[tokio::test]
async fn recv_file_list_delta_transfer_size_threshold_downgrade_signal() {
    assert_downgrade(4096, 4096, Some("1KiB".into())).await;
    assert_downgrade(32, 4096, Some("1KiB".into())).await;
    assert_downgrade(32, 65_536 * 700 + 1, None).await;
}

async fn assert_downgrade(source_size: usize, basis_size: u64, threshold: Option<String>) {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    let content = vec![b'A'; source_size];
    fs::write(src_dir.path().join("a.txt"), &content).unwrap();
    let basis = fs::File::create(dest_dir.path().join("a.txt")).unwrap();
    basis.set_len(basis_size).unwrap();
    basis.set_modified(SystemTime::UNIX_EPOCH).unwrap();

    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_handle) =
        spawn_receiver_and_handshake_with_threshold(dest_storage, false, true, threshold).await;

    let (page, ndx) = single_file_page(src_dir.path()).await;
    sender_transport.send(SenderMsg::FilePage(page)).await.unwrap();

    match recv_skip_progress(&sender_transport).await {
        Some(ReceiverMsg::TransferRequest {
            ndx: got,
            decision: TransferDecision::DeltaTransfer,
        }) => assert_eq!(got, ndx),
        other => panic!("expected TransferRequest{{decision:DeltaTransfer}}（size 门槛降级）, got {other:?}"),
    }

    finish_phase(&sender_transport, receiver_handle, &[ndx], 1).await;
}

/// dest 存在但内容不同 + delta 协商成功 + 文件 size 未超过 `delta_size_threshold` 门槛
/// → 正常走 `DeltaTransferRequest`，不受 override 阈值影响（回归：低于阈值的文件不应被
/// 误伤，见 issue #54 阶段 0）
#[tokio::test]
async fn recv_file_list_delta_transfer_within_size_threshold_signal() {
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
    // 阈值 1MiB > 文件 4096 字节 → 不应触发降级
    let (sender_transport, receiver_handle) =
        spawn_receiver_and_handshake_with_threshold(dest_storage, false, true, Some("1MiB".to_string())).await;

    let (page, ndx) = single_file_page(src_dir.path()).await;
    sender_transport.send(SenderMsg::FilePage(page)).await.unwrap();

    match recv_skip_progress(&sender_transport).await {
        Some(ReceiverMsg::DeltaTransferRequest { ndx: got, .. }) => assert_eq!(got, ndx),
        other => panic!("expected DeltaTransferRequest（阈值内不受影响）, got {other:?}"),
    }

    finish_phase(&sender_transport, receiver_handle, &[ndx], 1).await;
}

/// dest 存在，仅 mode 不同 → 本地 `set_entry_metadata` + 发
/// `Classified{decision:MetadataOnly}`，不产生任何传输请求
#[tokio::test]
async fn recv_file_list_metadata_only_signal() {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    fs::write(src_dir.path().join("a.txt"), b"same content").unwrap();
    fs::write(dest_dir.path().join("a.txt"), b"same content").unwrap();
    set_mtime(&src_dir.path().join("a.txt"), 1_700_000_000);
    set_mtime(&dest_dir.path().join("a.txt"), 1_700_000_000);
    // 源端 mode 与目标端不同 → metadata_check 不一致，data_check（mtime+size）一致
    fs::set_permissions(src_dir.path().join("a.txt"), fs::Permissions::from_mode(0o640)).unwrap();
    fs::set_permissions(dest_dir.path().join("a.txt"), fs::Permissions::from_mode(0o644)).unwrap();

    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_handle) = spawn_receiver_and_handshake(dest_storage, false, true).await;

    let (page, _ndx) = single_file_page(src_dir.path()).await;
    sender_transport.send(SenderMsg::FilePage(page)).await.unwrap();

    match recv_skip_progress(&sender_transport).await {
        Some(ReceiverMsg::ClassifiedObservation {
            ndx,
            decision: TransferDecision::MetadataOnly,
        }) => assert_eq!(ndx, _ndx),
        other => panic!("expected Classified{{decision:MetadataOnly}}, got {other:?}"),
    }

    // 本地已执行 set_entry_metadata：目标端 mode 应变为源端 mode
    let dest_mode = fs::metadata(dest_dir.path().join("a.txt"))
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(dest_mode, 0o640, "MetadataOnly 应本地更新目标端 mode");

    finish_phase(&sender_transport, receiver_handle, &[], 1).await;
}

/// dest 完全一致（内容+mtime+size+mode）→ 发 `Classified{decision:Skip}`，不产生
/// 任何传输请求，不产生任何写操作
#[tokio::test]
async fn recv_file_list_skip_signal() {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    fs::write(src_dir.path().join("a.txt"), b"identical").unwrap();
    fs::write(dest_dir.path().join("a.txt"), b"identical").unwrap();
    set_mtime(&src_dir.path().join("a.txt"), 1_700_000_000);
    set_mtime(&dest_dir.path().join("a.txt"), 1_700_000_000);
    fs::set_permissions(src_dir.path().join("a.txt"), fs::Permissions::from_mode(0o644)).unwrap();
    fs::set_permissions(dest_dir.path().join("a.txt"), fs::Permissions::from_mode(0o644)).unwrap();

    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_handle) = spawn_receiver_and_handshake(dest_storage, false, true).await;

    let (page, _ndx) = single_file_page(src_dir.path()).await;
    sender_transport.send(SenderMsg::FilePage(page)).await.unwrap();

    match recv_skip_progress(&sender_transport).await {
        Some(ReceiverMsg::ClassifiedObservation {
            ndx,
            decision: TransferDecision::Skip,
        }) => assert_eq!(ndx, _ndx),
        other => panic!("expected Classified{{decision:Skip}}, got {other:?}"),
    }

    finish_phase(&sender_transport, receiver_handle, &[], 1).await;
}

/// `delete_target=true` + dest 孤儿 → 本地删除 + 发 `Classified{decision:Deleted}`
#[tokio::test]
async fn recv_file_list_delete_target_true_emits_classified_deleted() {
    let dest_dir = tempdir().unwrap();
    fs::write(dest_dir.path().join("orphan.txt"), b"stale").unwrap();

    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_handle) = spawn_receiver_and_handshake(dest_storage, true, true).await;

    sender_transport
        .send(SenderMsg::FilePage(empty_root_page()))
        .await
        .unwrap();

    begin_cleanup(&sender_transport, 1, 0).await;
    assert!(dest_dir.path().join("orphan.txt").exists());
    confirm_missing(&sender_transport, "orphan.txt").await;
    match recv_skip_progress(&sender_transport).await {
        Some(ReceiverMsg::Classified {
            entry,
            decision: TransferDecision::Deleted,
        }) => assert_eq!(entry.get_relative_path(), std::path::Path::new("orphan.txt")),
        other => panic!("expected Classified{{decision:Deleted}}, got {other:?}"),
    }
    assert!(!dest_dir.path().join("orphan.txt").exists(), "orphan 应已被删除");

    finish_mirror(&sender_transport, receiver_handle).await;
}

/// `delete_target=false` → 孤儿不删除，无 `Classified`（`finish_phase` 内部期望
/// `FileListDone` 之后紧接着就是 `RequestsDone`，若中间插了 `Classified` 会在此
/// panic，天然验证没有多余的分类信号）
#[tokio::test]
async fn recv_file_list_delete_target_false_keeps_orphan_no_classified() {
    let dest_dir = tempdir().unwrap();
    fs::write(dest_dir.path().join("orphan.txt"), b"stale").unwrap();

    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_handle) = spawn_receiver_and_handshake(dest_storage, false, true).await;

    sender_transport
        .send(SenderMsg::FilePage(empty_root_page()))
        .await
        .unwrap();
    finish_phase(&sender_transport, receiver_handle, &[], 0).await;

    assert!(
        dest_dir.path().join("orphan.txt").exists(),
        "delete_target=false 时孤儿应保留"
    );
}

/// dest 预先存在与源端一致的子目录 + `delete_target=true` → 子目录**不是**孤儿：
/// 不发 `Classified{Deleted}`、不整树删除。回归：`page.subdirs` 走 `create_dir_all`
/// 路径、不经 `DestIndex::check()`，此前从不登记 `matched`，预存子目录被
/// `orphaned_entries()` 误判为孤儿 → `delete_dir_all` 整树误删后按 New 重传。
#[tokio::test]
async fn recv_file_list_delete_target_preserves_existing_subdir() {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    for dir in [src_dir.path(), dest_dir.path()] {
        fs::create_dir_all(dir.join("sub")).unwrap();
        fs::write(dir.join("sub/nested.txt"), b"same content").unwrap();
        set_mtime(&dir.join("sub/nested.txt"), 1_700_000_000);
        fs::set_permissions(dir.join("sub/nested.txt"), fs::Permissions::from_mode(0o644)).unwrap();
    }

    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_handle) = spawn_receiver_and_handshake(dest_storage, true, true).await;

    // 真实 walkdir 逐页下发：根页（subdirs=[sub]，files 空）+ 子页（files=[nested.txt]）
    let src_storage = Arc::new(
        create_storage(src_dir.path().to_str().unwrap(), None, false)
            .await
            .unwrap(),
    );
    let walkdir_iter = directory_pages(
        &src_storage,
        WalkOptions {
            concurrency: 4,
            ..Default::default()
        },
        false,
    )
    .unwrap();
    let mut expected_ndx = None;
    while let Some(event) = walkdir_iter.next().await {
        if let NdxEvent::Page(page, _) = event {
            for file in &page.files {
                if file.entry.get_relative_path() == std::path::Path::new("sub/nested.txt") {
                    expected_ndx = Some(file.ndx);
                }
            }
            sender_transport.send(SenderMsg::FilePage(page)).await.unwrap();
        }
    }

    // 唯一预期信号：nested.txt 完全一致 → Classified{Skip}。若子目录被误判孤儿，
    // 这里会先收到 Classified{Deleted}（或整树误删后 nested.txt 的 TransferRequest）
    match recv_skip_progress(&sender_transport).await {
        Some(ReceiverMsg::ClassifiedObservation {
            ndx,
            decision: TransferDecision::Skip,
        }) => assert_eq!(Some(ndx), expected_ndx),
        other => panic!("expected Classified{{decision:Skip}} for sub/nested.txt, got {other:?}"),
    }

    begin_cleanup(&sender_transport, 2, 2).await;
    finish_mirror(&sender_transport, receiver_handle).await;
    assert!(
        dest_dir.path().join("sub/nested.txt").exists(),
        "预存子目录内容不得被当作孤儿删除"
    );
}

async fn begin_cleanup(sender: &InProcessSenderTransport, pages: u64, entries: u64) {
    sender
        .send(SenderMsg::MirrorInventoryDone { pages, entries })
        .await
        .unwrap();
    assert!(matches!(
        recv_skip_progress(sender).await,
        Some(ReceiverMsg::RequestsDone)
    ));
    sender.send(SenderMsg::MirrorTransferDone).await.unwrap();
}

async fn confirm_missing(sender: &InProcessSenderTransport, expected: &str) {
    let Some(ReceiverMsg::CheckSource { path }) = recv_skip_progress(sender).await else {
        panic!("expected source check");
    };
    assert_eq!(path, expected);
    sender
        .send(SenderMsg::SourceStatus { path, absent: true })
        .await
        .unwrap();
}

async fn finish_mirror(sender: &InProcessSenderTransport, receiver: JoinHandle<Result<()>>) {
    assert!(matches!(recv_skip_progress(sender).await, Some(ReceiverMsg::AllDone)));
    sender.close().await.unwrap();
    receiver.await.unwrap().unwrap();
}

#[tokio::test]
async fn recv_file_list_delete_failure_emits_entry_error() {
    let dest = tempdir().unwrap();
    let root = dest.path();
    let old = root.join("orphan.txt");
    fs::write(&old, b"old").unwrap();
    let storage = Arc::new(create_storage(root.to_str().unwrap(), None, true).await.unwrap());
    let (sender, receiver) = spawn_receiver_and_handshake(storage, true, true).await;
    sender.send(SenderMsg::FilePage(empty_root_page())).await.unwrap();
    begin_cleanup(&sender, 1, 0).await;
    fs::rename(&old, root.join("moved")).unwrap();
    fs::write(&old, b"new").unwrap();
    confirm_missing(&sender, "orphan.txt").await;
    assert!(
        matches!(recv_skip_progress(&sender).await, Some(ReceiverMsg::EntryError { entry, reason })
        if entry.get_relative_path() == Path::new("orphan.txt") && !reason.is_empty())
    );
    assert!(matches!(
        recv_skip_progress(&sender).await,
        Some(ReceiverMsg::TargetPreserved { .. })
    ));
    finish_mirror(&sender, receiver).await;
    assert_eq!(fs::read(old).unwrap(), b"new");
}

#[tokio::test]
async fn mirror_preserves_reappearing_source() {
    let dest = tempdir().unwrap();
    let old = dest.path().join("old");
    fs::write(&old, b"old").unwrap();
    let storage = Arc::new(create_storage(dest.path().to_str().unwrap(), None, true).await.unwrap());
    let (sender, receiver) = spawn_receiver_and_handshake(storage, true, true).await;
    sender.send(SenderMsg::FilePage(empty_root_page())).await.unwrap();
    begin_cleanup(&sender, 1, 0).await;
    let Some(ReceiverMsg::CheckSource { path }) = recv_skip_progress(&sender).await else {
        panic!("missing check");
    };
    sender
        .send(SenderMsg::SourceStatus { path, absent: false })
        .await
        .unwrap();
    assert!(matches!(
        recv_skip_progress(&sender).await,
        Some(ReceiverMsg::TargetPreserved { .. })
    ));
    finish_mirror(&sender, receiver).await;
    assert_eq!(fs::read(old).unwrap(), b"old");
}

#[tokio::test]
async fn mirror_requires_the_matching_complete_inventory_and_a_live_source() {
    for terminal in [
        SenderMsg::FileListDone { pages: 1, entries: 0 },
        SenderMsg::MirrorInventoryDone { pages: 2, entries: 0 },
        SenderMsg::MirrorInventoryDone { pages: 1, entries: 1 },
        SenderMsg::MirrorInventoryDone { pages: 1, entries: 0 },
    ] {
        let dest = tempdir().unwrap();
        let old = dest.path().join("old");
        fs::write(&old, b"old").unwrap();
        let storage = Arc::new(create_storage(dest.path().to_str().unwrap(), None, true).await.unwrap());
        let (sender, receiver) = spawn_receiver_and_handshake(storage, true, true).await;
        sender.send(SenderMsg::FilePage(empty_root_page())).await.unwrap();
        let complete = matches!(terminal, SenderMsg::MirrorInventoryDone { pages: 1, entries: 0 });
        sender.send(terminal).await.unwrap();
        if complete {
            assert!(matches!(
                recv_skip_progress(&sender).await,
                Some(ReceiverMsg::RequestsDone)
            ));
            sender.send(SenderMsg::MirrorTransferDone).await.unwrap();
            assert!(matches!(
                recv_skip_progress(&sender).await,
                Some(ReceiverMsg::CheckSource { .. })
            ));
            sender.close().await.unwrap();
        }
        assert!(
            timeout(Duration::from_secs(3), receiver)
                .await
                .unwrap()
                .unwrap()
                .is_err()
        );
        assert_eq!(fs::read(old).unwrap(), b"old");
    }
}

#[tokio::test]
async fn mirror_only_purges_previously_observed_children() {
    let dest = tempdir().unwrap();
    let dir = dest.path().join("dir");
    fs::create_dir(&dir).unwrap();
    fs::write(dir.join("old"), b"old").unwrap();
    let storage = Arc::new(create_storage(dest.path().to_str().unwrap(), None, true).await.unwrap());
    let (sender, receiver) = spawn_receiver_and_handshake(storage, true, true).await;
    sender.send(SenderMsg::FilePage(empty_root_page())).await.unwrap();
    begin_cleanup(&sender, 1, 0).await;
    fs::write(dir.join("new"), b"new").unwrap();
    confirm_missing(&sender, "dir/old").await;
    assert!(matches!(
        recv_skip_progress(&sender).await,
        Some(ReceiverMsg::Classified {
            decision: TransferDecision::Deleted,
            ..
        })
    ));
    confirm_missing(&sender, "dir").await;
    assert!(matches!(
        recv_skip_progress(&sender).await,
        Some(ReceiverMsg::EntryError { .. })
    ));
    assert!(matches!(
        recv_skip_progress(&sender).await,
        Some(ReceiverMsg::TargetPreserved { .. })
    ));
    finish_mirror(&sender, receiver).await;
    assert_eq!(fs::read(dir.join("new")).unwrap(), b"new");
    assert!(!dir.join("old").exists());
}

#[tokio::test]
async fn ordinary_transfer_cannot_finish_before_inventory() {
    let dest = tempdir().unwrap();
    let storage = Arc::new(create_storage(dest.path().to_str().unwrap(), None, true).await.unwrap());
    let (sender, handle) = spawn_receiver_and_handshake(storage, false, true).await;
    sender.send(SenderMsg::TransferDone).await.unwrap();
    let result = timeout(Duration::from_secs(3), handle).await.unwrap().unwrap();
    assert!(
        matches!(result, Err(AppError::RemoteAdvertisementProtocol { .. })),
        "{result:?}"
    );
}

#[tokio::test]
async fn ordinary_inventory_rejects_missing_pages_or_entries() {
    for (pages, entries) in [(2, 0), (1, 1)] {
        let dest = tempdir().unwrap();
        let storage = Arc::new(create_storage(dest.path().to_str().unwrap(), None, true).await.unwrap());
        let (sender, handle) = spawn_receiver_and_handshake(storage, false, true).await;
        sender.send(SenderMsg::FilePage(empty_root_page())).await.unwrap();
        sender.send(SenderMsg::FileListDone { pages, entries }).await.unwrap();
        let result = timeout(Duration::from_secs(3), handle).await.unwrap().unwrap();
        assert!(
            matches!(result, Err(AppError::RemoteAdvertisementProtocol { .. })),
            "{result:?}"
        );
        assert!(recv_skip_progress(&sender).await.is_none());
    }
}

#[tokio::test]
async fn receiver_rejects_inventory_before_session_config() {
    let dest = tempdir().unwrap();
    let storage = Arc::new(create_storage(dest.path().to_str().unwrap(), None, true).await.unwrap());
    let (sender, receiver) = create_in_process_pair();
    let handle = tokio::spawn(async move { receive(&receiver, storage, None, Duration::from_secs(3), true).await });
    negotiate_handshake(&sender).await.unwrap();
    send_and_check_auth(&sender, None).await.unwrap();
    sender.send(SenderMsg::FilePage(empty_root_page())).await.unwrap();
    let result = timeout(Duration::from_secs(3), handle).await.unwrap().unwrap();
    assert!(
        matches!(result, Err(AppError::RemoteAdvertisementProtocol { .. })),
        "{result:?}"
    );
    assert!(sender.recv().await.is_none());
}

#[tokio::test]
async fn failed_source_must_terminate_before_next_file_starts() {
    for interleaved in [false, true] {
        let src = tempdir().unwrap();
        let dest = tempdir().unwrap();
        for name in ["a", "b"] {
            fs::write(src.path().join(name), b"ok").unwrap();
        }
        let source = create_storage(src.path().to_str().unwrap(), None, false).await.unwrap();
        let listing = directory_pages(&source, WalkOptions::default(), false).unwrap();
        let Some(NdxEvent::Page(page, _)) = listing.next().await else {
            panic!("missing page")
        };
        let [first, second] = page.files.as_slice() else {
            panic!("missing files")
        };
        let (a, b) = (first.ndx, second.ndx);
        let failed = first.entry.get_relative_path().to_path_buf();
        let copied = second.entry.get_relative_path().to_path_buf();
        let storage = Arc::new(create_storage(dest.path().to_str().unwrap(), None, true).await.unwrap());
        let (sender, handle) = spawn_receiver_and_handshake(storage, false, true).await;
        sender.send(SenderMsg::FilePage(page)).await.unwrap();
        sender
            .send(SenderMsg::FileListDone { pages: 1, entries: 2 })
            .await
            .unwrap();
        for expected in [a, b] {
            assert!(
                matches!(recv_skip_progress(&sender).await,Some(ReceiverMsg::TransferRequest{ndx,..}) if ndx==expected)
            );
        }
        assert!(matches!(
            recv_skip_progress(&sender).await,
            Some(ReceiverMsg::RequestsDone)
        ));
        sender.send(SenderMsg::FileBegin { ndx: a }).await.unwrap();
        if !interleaved {
            sender
                .send(SenderMsg::EntryError {
                    ndx: Some(a),
                    path: failed,
                    reason: "source read error".into(),
                })
                .await
                .unwrap();
        }
        sender.send(SenderMsg::FileBegin { ndx: b }).await.unwrap();
        if !interleaved {
            sender
                .send(SenderMsg::FileData {
                    ndx: b,
                    chunk: DataChunk {
                        offset: 0,
                        data: Bytes::from_static(b"ok"),
                    },
                })
                .await
                .unwrap();
            sender
                .send(SenderMsg::EndOfFile {
                    ndx: b,
                    source_hash: Some(blake3::hash(b"ok").to_hex().to_string()),
                })
                .await
                .unwrap();
            sender.send(SenderMsg::TransferDone).await.unwrap();
        }
        let result = timeout(Duration::from_secs(3), handle).await.unwrap().unwrap();
        if interleaved {
            assert!(
                matches!(result, Err(AppError::RemoteAdvertisementProtocol { .. })),
                "{result:?}"
            );
            assert!(recv_skip_progress(&sender).await.is_none());
        } else {
            result.unwrap();
            assert_eq!(fs::read(dest.path().join(copied)).unwrap(), b"ok");
            assert!(matches!(recv_skip_progress(&sender).await,Some(ReceiverMsg::Success{ndx}) if ndx==b));
            assert!(matches!(recv_skip_progress(&sender).await, Some(ReceiverMsg::AllDone)));
        }
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn matched_link_is_confirmed_after_requests_done_before_all_done() {
    use std::os::unix::fs::symlink;

    let src = tempdir().unwrap();
    let dest = tempdir().unwrap();
    for dir in [&src, &dest] {
        symlink("raw", dir.path().join("link")).unwrap();
    }
    let storage = Arc::new(create_storage(dest.path().to_str().unwrap(), None, true).await.unwrap());
    let (sender, handle) = spawn_receiver_and_handshake(storage, false, true).await;
    let (page, ndx) = single_file_page(src.path()).await;
    sender.send(SenderMsg::FilePage(page)).await.unwrap();
    sender
        .send(SenderMsg::FileListDone { pages: 1, entries: 1 })
        .await
        .unwrap();
    let Some(ReceiverMsg::TransferRequest {
        ndx: requested,
        decision,
    }) = recv_skip_progress(&sender).await
    else {
        panic!("expected link request")
    };
    assert_eq!(ndx, requested);
    assert!(matches!(
        decision,
        TransferDecision::Skip | TransferDecision::MetadataOnly
    ));
    assert!(matches!(
        recv_skip_progress(&sender).await,
        Some(ReceiverMsg::RequestsDone)
    ));
    sender
        .send(SenderMsg::CreateSymlink {
            ndx,
            target: "raw".into(),
        })
        .await
        .unwrap();
    sender.send(SenderMsg::TransferDone).await.unwrap();
    timeout(Duration::from_secs(3), handle).await.unwrap().unwrap().unwrap();
    assert!(
        matches!(recv_skip_progress(&sender).await,Some(ReceiverMsg::VerifiedLink{ndx:confirmed,decision:outcome}) if confirmed==ndx && decision==outcome)
    );
    assert!(matches!(recv_skip_progress(&sender).await, Some(ReceiverMsg::AllDone)));
}

#[tokio::test]
async fn ordinary_inventory_rejects_invalid_indexes_before_requesting_files() {
    let src = tempdir().unwrap();
    fs::write(src.path().join("file"), b"ok").unwrap();
    for (start, index, gap) in [(1, 0, 1), (0, 2, 1), (0, 0, 2)] {
        let (mut page, _) = single_file_page(src.path()).await;
        page.ndx_start = start;
        page.files[0].ndx = index;
        page.gap_ndx = gap;
        let dest = tempdir().unwrap();
        let storage = Arc::new(create_storage(dest.path().to_str().unwrap(), None, true).await.unwrap());
        let (sender, handle) = spawn_receiver_and_handshake(storage, false, true).await;
        sender.send(SenderMsg::FilePage(page)).await.unwrap();
        assert!(recv_skip_progress(&sender).await.is_none());
        assert!(matches!(
            timeout(Duration::from_secs(3), handle).await.unwrap().unwrap(),
            Err(AppError::RemoteAdvertisementProtocol { .. })
        ));
    }
}

#[tokio::test]
async fn duplicate_mirror_transfer_done_fails_before_pending_file_can_authorize_cleanup() {
    let src = tempdir().unwrap();
    fs::write(src.path().join("pending"), b"new").unwrap();
    let (page, ndx) = single_file_page(src.path()).await;
    let dest = tempdir().unwrap();
    let old = dest.path().join("old");
    fs::write(&old, b"old").unwrap();
    let storage = Arc::new(create_storage(dest.path().to_str().unwrap(), None, true).await.unwrap());
    let (sender, receiver) = spawn_receiver_and_handshake(storage, true, true).await;
    sender.send(SenderMsg::FilePage(page)).await.unwrap();
    assert!(matches!(
        recv_skip_progress(&sender).await,
        Some(ReceiverMsg::TransferRequest { .. })
    ));
    sender.send(SenderMsg::FileBegin { ndx }).await.unwrap();
    begin_cleanup(&sender, 1, 1).await;
    sender.send(SenderMsg::MirrorTransferDone).await.unwrap();
    let result = timeout(Duration::from_secs(2), receiver).await.unwrap().unwrap();
    assert!(
        matches!(result, Err(AppError::RemoteAdvertisementProtocol { .. })),
        "{result:?}"
    );
    assert_eq!(fs::read(old).unwrap(), b"old");
}

mod basis;

#[tokio::test]
async fn mirror_publishes_directory_times_before_purge_and_restores_them_afterwards() -> Result<()> {
    let src = tempdir()?;
    let dest = tempdir()?;
    fs::create_dir(src.path().join("dir"))?;
    set_mtime(&src.path().join("dir"), 1_000_000);
    let dir = dest.path().join("dir");
    fs::create_dir(&dir)?;
    let untouched = dest.path().join("untouched");
    fs::create_dir(src.path().join("untouched"))?;
    fs::create_dir(&untouched)?;
    fs::write(dir.join("old"), b"old")?;
    let source = create_storage(src.path().to_str().unwrap(), None, false).await?;
    let storage = Arc::new(create_storage(dest.path().to_str().unwrap(), None, true).await?);
    let (sender, receiver) = spawn_receiver_and_handshake(storage, true, true).await;
    let pages = directory_pages(&source, WalkOptions::default(), false)?;
    while let Some(NdxEvent::Page(page, _)) = pages.next().await {
        sender.send(SenderMsg::FilePage(page)).await?;
    }
    begin_cleanup(&sender, 3, 2).await;
    let expected = fs::metadata(src.path().join("dir"))?.modified()?;
    assert!(matches!(recv_skip_progress(&sender).await,Some(ReceiverMsg::CheckSource {path}) if path=="dir/old"));
    assert_eq!(fs::metadata(&dir)?.modified()?, expected);
    set_mtime(&untouched, 2_000_000);
    let marker = fs::metadata(&untouched)?.modified()?;
    sender
        .send(SenderMsg::SourceStatus {
            path: "dir/old".into(),
            absent: true,
        })
        .await?;
    assert!(matches!(
        recv_skip_progress(&sender).await,
        Some(ReceiverMsg::Classified {
            decision: TransferDecision::Deleted,
            ..
        })
    ));
    finish_mirror(&sender, receiver).await;
    assert!(!dir.join("old").exists());
    assert_eq!(fs::metadata(&untouched)?.modified()?, marker);
    assert_eq!(fs::metadata(dir)?.modified()?, expected);
    Ok(())
}
