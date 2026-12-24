use super::super::inventory::{DirectoryPages, NdxEvent};
use super::sender::{SessionSender, SourceTransferOutcome, classification_to_stats_message, entry_error_stats_message};
use crate::callback::CallbackEndpoint;
use crate::migration::file_copy::selection::content_history;
use crate::migration::remote::RemoteSessionState;
use crate::scan::observe_path;
use crate::storage_factory::StorageContext;
use data_mover::model::ObservedEntry;
use std::collections::HashMap;
use std::fs;
use std::fs::File;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, SystemTime};
use task_model::ObservedEntryExt;
use task_model::TransferMode;
use task_model::observation::ObservedItem;
use task_model::{ChangeKind, SourcePresence, TargetRetentionReason};
use tokio::time::{sleep, timeout};
use transport::directory::NdxEntry;
use transport::message::ProgressSnapshot;
use transport::message::TransferDecision;

use crate::storage_factory::{StorageRole, create_storage_for_role};
use async_trait::async_trait;
use tempfile::tempdir;
use tokio::task::JoinHandle;
use transport::chunk::DataChunk;
use transport::directory::DirPageResult;
use transport::error::Result as TransportResult;
use transport::in_process::{
    InProcessReceiverTransport, InProcessSenderTransport, create_in_process_pair, create_in_process_pair_with_capacity,
};
use transport::message::FeatureFlags;
use transport::traits::ReceiverTransport;

use super::*;

async fn create_storage(path: &str, block_size: Option<u64>, ensure_dir: bool) -> Result<StorageContext> {
    let role = if ensure_dir {
        StorageRole::Destination
    } else {
        StorageRole::Source
    };
    create_storage_for_role(path, block_size, ensure_dir, role).await
}
use task_model::report::{JobSummary, ProgressDetail, ProgressReport};

/// 构造测试用 `Arc<AsyncMutex<StatisticConsumer>>`：不设 `callback_url`（不起 HTTP
/// 回调循环），不调用 `begin()`/`end()`（这些测试只关心 `send_file_list_phase`/
/// `process_requests_and_acks` 本身的传输/ack 行为，不测试统计生命周期）。
fn test_stats_consumer() -> Arc<AsyncMutex<StatisticConsumer>> {
    Arc::new(AsyncMutex::new(StatisticConsumer {
        stats: StatsKind::Incremental(IncrementalStats::new(
            JobType::IncrementalCopy,
            "test-job".to_string(),
            "test".to_string(),
            String::new(),
        )),
        progress_bar: ProgressBar::new(),
        callback_url: None,
        generation_commit_result: None,
        migration: None,
        pb_handle: None,
        scan_snapshot: None,
        callback: Default::default(),
    }))
}

// ── finalize_run_result：报表驱动，恒 Ok（issue #57 spec v3：双进程 entry 级失败不再
//    影响退出码，仅记录日志）──

#[test]
fn finalize_run_result_ok_when_no_errors() {
    assert!(finalize_run_result(0).is_ok());
}

#[test]
fn finalize_run_result_ok_even_when_errors_present() {
    assert!(
        finalize_run_result(3).is_ok(),
        "entry 级失败不应再使 finalize_run_result 返回 Err（报表驱动，见 issue #57）"
    );
}

/// 双端联调（in-process transport，不依赖真实 QUIC）：验证多路复用改造后的
/// Sender 侧「文件列表发送」与「请求处理+Ack 收集」并发路径、Receiver 侧合并
/// 后的单一消费者循环，端到端 dest == src，且无消息丢失（success 数与文件+目录
/// 总数一致、error 数为 0）。
#[tokio::test]
async fn sender_receiver_pipeline_roundtrip_in_process() {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();

    // 构造多级目录 + 若干文件，覆盖 CreateDir / 文件全量传输两条路径
    fs::write(src_dir.path().join("a.txt"), b"hello").unwrap();
    fs::create_dir_all(src_dir.path().join("sub")).unwrap();
    fs::write(src_dir.path().join("sub/b.txt"), b"world, nested content").unwrap();
    fs::create_dir_all(src_dir.path().join("sub/deeper")).unwrap();
    fs::write(src_dir.path().join("sub/deeper/c.bin"), vec![7u8; 4096]).unwrap();

    let src_storage = Arc::new(
        create_storage(src_dir.path().to_str().unwrap(), None, false)
            .await
            .unwrap(),
    );
    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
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

    let (sender_transport, receiver_transport) = create_in_process_pair();

    // Receiver 侧：调用公开入口，与生产环境走同一条代码路径
    let receiver_handle =
        tokio::spawn(
            async move { receive(&receiver_transport, dest_storage, None, Duration::from_secs(3), true).await },
        );

    // Sender 侧：握手 + 鉴权 + SessionConfig（顺序不变），随后文件列表与请求/ack 并发
    negotiate_handshake(&sender_transport).await.unwrap();
    send_and_check_auth(&sender_transport, None).await.unwrap();
    sender_transport
        .send(SenderMsg::SessionConfig(SessionConfig {
            transfer_mode: TransferMode::Direct,
            src_path: src_dir.path().to_string_lossy().to_string(),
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

    let checkpoint_path = dest_dir.path().join("unused_checkpoint.json");
    fs::write(&checkpoint_path, r#"["previously-completed.txt"]"#).unwrap();
    let stats_consumer = test_stats_consumer();
    let summary = RemoteSenderSession::new(RemoteSenderSessionDeps {
        idle_timeout: Duration::from_secs(30),
        transport: &sender_transport,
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

    assert!(summary.page_count >= 1, "应至少发送一页文件列表");
    // 子目录（sub, sub/deeper）在文件列表阶段由 Receiver 直接创建，不走 TransferRequest/
    // EntrySuccess（与改造前一致，非本 issue 改动范围）；3 个文件全部走全量传输请求。
    assert_eq!(summary.transfer_count, 3, "应有 3 个文件走全量传输请求");
    assert_eq!(summary.error_count, 0, "不应有任何 EntryError");
    assert!(!checkpoint_path.exists(), "成功会话应清理已有 checkpoint");
    assert_eq!(
        summary.success_count, 3,
        "3 个文件应全部收到 EntrySuccess，证明无消息丢失"
    );

    // dest == src：逐文件比对内容
    assert_eq!(fs::read(dest_dir.path().join("a.txt")).unwrap(), b"hello");
    assert_eq!(
        fs::read(dest_dir.path().join("sub/b.txt")).unwrap(),
        b"world, nested content"
    );
    assert_eq!(
        fs::read(dest_dir.path().join("sub/deeper/c.bin")).unwrap(),
        vec![7u8; 4096]
    );
}

#[tokio::test]
async fn negotiated_sender_session_reports_typed_failure_when_peer_closes_before_all_done() {
    let src_dir = tempdir().unwrap();
    let src_storage = Arc::new(
        create_storage(src_dir.path().to_str().unwrap(), None, false)
            .await
            .unwrap(),
    );
    let walkdir_iter = directory_pages(
        &src_storage,
        WalkOptions {
            concurrency: 1,
            ..Default::default()
        },
        false,
    )
    .unwrap();
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let peer = tokio::spawn(async move {
        while let Some(message) = receiver_transport.recv().await {
            if matches!(message, SenderMsg::FileListDone { .. }) {
                break;
            }
        }
    });
    let stats_consumer = test_stats_consumer();
    let checkpoint_path = src_dir.path().join("unused_checkpoint.json");
    let error = RemoteSenderSession::new(RemoteSenderSessionDeps {
        idle_timeout: Duration::from_secs(30),
        transport: &sender_transport,
        src_storage: &src_storage,
        walkdir_iter: &walkdir_iter,
        mirror: None,
        qos: None,
        checkpoint_path: &checkpoint_path,
        stats_consumer: &stats_consumer,
    })
    .run(&CancellationToken::new())
    .await
    .unwrap_err();
    peer.await.unwrap();

    assert!(matches!(
        error,
        AppError::SenderSessionStage {
            stage: "requests/acks",
            source,
        } if matches!(*source, AppError::CopyError(_))
    ));
}

#[tokio::test]
async fn negotiated_sender_session_sends_transfer_done_once_for_duplicate_requests_done() {
    let src_dir = tempdir().unwrap();
    let src_storage = Arc::new(
        create_storage(src_dir.path().to_str().unwrap(), None, false)
            .await
            .unwrap(),
    );
    let walkdir_iter = directory_pages(
        &src_storage,
        WalkOptions {
            concurrency: 1,
            ..Default::default()
        },
        false,
    )
    .unwrap();
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let peer = tokio::spawn(async move {
        while let Some(message) = receiver_transport.recv().await {
            if matches!(message, SenderMsg::FileListDone { .. }) {
                break;
            }
        }
        receiver_transport.send(ReceiverMsg::RequestsDone).await.unwrap();
        receiver_transport.send(ReceiverMsg::RequestsDone).await.unwrap();
        assert!(matches!(receiver_transport.recv().await, Some(SenderMsg::TransferDone)));
        assert!(
            timeout(Duration::from_millis(50), receiver_transport.recv())
                .await
                .is_err(),
            "duplicate RequestsDone must not emit duplicate TransferDone"
        );
        receiver_transport.send(ReceiverMsg::AllDone).await.unwrap();
    });
    let checkpoint_path = src_dir.path().join("unused_checkpoint.json");
    let stats_consumer = test_stats_consumer();

    RemoteSenderSession::new(RemoteSenderSessionDeps {
        idle_timeout: Duration::from_secs(30),
        transport: &sender_transport,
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
    peer.await.unwrap();
}

#[tokio::test]
async fn negotiated_sender_session_rejects_all_done_before_transfer_done() {
    let src_dir = tempdir().unwrap();
    let src_storage = Arc::new(
        create_storage(src_dir.path().to_str().unwrap(), None, false)
            .await
            .unwrap(),
    );
    let walkdir_iter = directory_pages(
        &src_storage,
        WalkOptions {
            concurrency: 1,
            ..Default::default()
        },
        false,
    )
    .unwrap();
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let peer = tokio::spawn(async move {
        while let Some(message) = receiver_transport.recv().await {
            if matches!(message, SenderMsg::FileListDone { .. }) {
                break;
            }
        }
        receiver_transport.send(ReceiverMsg::AllDone).await.unwrap();
    });
    let checkpoint_path = src_dir.path().join("unused_checkpoint.json");
    let stats_consumer = test_stats_consumer();

    let error = RemoteSenderSession::new(RemoteSenderSessionDeps {
        idle_timeout: Duration::from_secs(30),
        transport: &sender_transport,
        src_storage: &src_storage,
        walkdir_iter: &walkdir_iter,
        mirror: None,
        qos: None,
        checkpoint_path: &checkpoint_path,
        stats_consumer: &stats_consumer,
    })
    .run(&CancellationToken::new())
    .await
    .unwrap_err();
    peer.await.unwrap();

    assert!(matches!(
        error,
        AppError::SenderSessionStage {
            stage: "requests/acks",
            source,
        } if matches!(*source, AppError::CopyError(ref reason) if reason.contains("AllDone"))
    ));
}

/// 构造一个仅用于测试的最小 `NASEntry`（字段值无实际语义，只满足统计消息类型要求）
fn dummy_entry(name: &str, is_dir: bool, size: u64) -> Arc<ObservedEntry> {
    Arc::new({
        let fixture_path: std::path::PathBuf = PathBuf::from(name);
        crate::observed_fixtures::observation(
            data_mover::model::BackendKind::Nfs,
            fixture_path,
            if is_dir {
                data_mover::model::EntryKind::Directory
            } else if false {
                data_mover::model::EntryKind::Symlink
            } else {
                data_mover::model::EntryKind::File
            },
            size,
            [0, 0, 0],
            Some(data_mover::model::OwnershipMode {
                mode: 0o644,
                uid: 0u32,
                gid: 0u32,
            }),
            None,
            None,
            None,
        )
    })
}

/// dest 目录下预置一个与 `name` 同名、同大小但内容不同的文件，并把 mtime 拨到明确
/// 不同的过去时间点——保证 `DestIndex::check` 命中 `TransferDecision::DeltaTransfer`
/// （data_check 仅比较 mtime+size，任一不符即判定不匹配），触发 delta 传输路径。
fn seed_delta_basis(dest_dir: &std::path::Path, name: &str, size: usize) {
    fs::write(dest_dir.join(name), vec![b'B'; size]).unwrap();
    let f = File::open(dest_dir.join(name)).unwrap();
    f.set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000))
        .unwrap();
}

mod classification;
mod reporting;
mod retry;

#[tokio::test]
async fn incomplete_inventory_never_advertises_success() {
    for failed in [false, true] {
        let (sender, receiver) = create_in_process_pair();
        let (tx, pages) = async_channel::bounded(2);
        let pages = DirectoryPages::new(pages);
        if failed {
            tx.send(NdxEvent::Error {
                path: "sub".into(),
                reason: Box::new(AppError::ObservationScanIncomplete { entry_failures: 1 }),
            })
            .await
            .unwrap();
            tx.send(NdxEvent::Done { full_scope: true }).await.unwrap();
        }
        drop(tx);
        let result = sender::advertise_file_list(
            SessionSender {
                inner: &sender,
                idle_timeout: Duration::from_secs(2),
            },
            &pages,
            false,
            &mut false,
            &Mutex::default(),
            &test_stats_consumer(),
        )
        .await;
        assert!(result.is_err());
        assert!(matches!(receiver.recv().await, Some(SenderMsg::FileListError { .. })));
        drop(sender);
        assert!(receiver.recv().await.is_none());
    }
}

#[tokio::test]
async fn closing_numbered_inventory_joins_a_backpressured_producer() {
    let root = tempdir().unwrap();
    for i in 0..16 {
        fs::create_dir(root.path().join(i.to_string())).unwrap();
    }
    let storage = create_storage(root.path().to_str().unwrap(), None, false)
        .await
        .unwrap();
    let parent = CancellationToken::new();
    let pages = directory_pages(
        &storage,
        WalkOptions {
            cancel: Some(parent.clone()),
            operation_timeout: Some(Duration::from_secs(2)),
            ..WalkOptions::default()
        },
        false,
    )
    .unwrap();
    assert!(matches!(pages.next().await, Some(NdxEvent::Page(_, _))));
    pages.close();
    timeout(Duration::from_secs(2), pages.wait_for_producer())
        .await
        .unwrap();
    assert!(pages.next().await.is_none());
    assert!(!parent.is_cancelled());
}

#[tokio::test]
async fn selected_versions_count_one_business_skip_alongside_indexed_error() -> Result<()> {
    let root = tempdir()?;
    let source = Arc::new(create_storage(root.path().to_str().unwrap(), None, false).await?);
    let destination = create_storage(root.path().to_str().unwrap(), None, true).await?;
    let history = content_history();
    let mut files: Vec<_> = ObservedItem::all(&history)
        .enumerate()
        .map(|(i, entry)| NdxEntry { ndx: i as i32, entry })
        .collect();
    files.push(NdxEntry {
        ndx: 20,
        entry: dummy_entry("failed", false, 1).into(),
    });
    let (tx, rx) = async_channel::bounded(2);
    tx.send(
        NdxEvent::measured(DirPageResult {
            dir_path: String::new(),
            ndx_start: 0,
            files,
            subdirs: vec![],
            gap_ndx: 21,
        })
        .unwrap(),
    )
    .await
    .unwrap();
    tx.send(NdxEvent::Done { full_scope: true }).await.unwrap();
    let pages = DirectoryPages::new(rx);
    let (sender, receiver) = create_in_process_pair();
    let peer = tokio::spawn(async move {
        assert!(matches!(receiver.recv().await, Some(SenderMsg::FilePage(_))));
        assert!(matches!(receiver.recv().await, Some(SenderMsg::FileListDone { .. })));
        let mut state = RemoteSessionState::default();
        // QUIC 每个版本解码为独立观察，原始下标只在发送端可见。
        for ndx in 0..20 {
            let snapshot = history.try_encode_version_snapshot(ndx).unwrap();
            let entry =
                ObservedEntry::decode_snapshot(snapshot.as_bytes(), history.source_identity().backend()).unwrap();
            let item = ObservedItem::from(Arc::new(entry));
            assert_eq!(item.version_index, Some(0));
            let reply = state.unrepresentable_reply(&destination, ndx as i32, &item).unwrap();
            receiver.send(reply).await.unwrap();
        }
        receiver
            .send(ReceiverMsg::Error {
                ndx: 20,
                reason: "metadata failed".into(),
            })
            .await
            .unwrap();
        receiver.send(ReceiverMsg::RequestsDone).await.unwrap();
        assert!(matches!(receiver.recv().await, Some(SenderMsg::TransferDone)));
        receiver.send(ReceiverMsg::AllDone).await.unwrap();
    });
    let stats = test_stats_consumer();
    let summary = RemoteSenderSession::new(RemoteSenderSessionDeps {
        idle_timeout: Duration::from_secs(30),
        transport: &sender,
        src_storage: &source,
        walkdir_iter: &pages,
        mirror: None,
        qos: None,
        checkpoint_path: &root.path().join("checkpoint"),
        stats_consumer: &stats,
    })
    .run(&CancellationToken::new())
    .await?;
    peer.await.unwrap();
    assert_eq!(
        (
            summary.advertised_entries,
            summary.transfer_count,
            summary.success_count,
            summary.error_count
        ),
        (21, 0, 0, 1)
    );
    let stats = stats.lock().await;
    assert_eq!(stats.to_report(true).skipped_count, 1);
    assert!(matches!(&stats.stats,StatsKind::Incremental(value) if value.error_stats.copy==1));
    Ok(())
}

#[tokio::test]
async fn sender_counts_only_the_first_indexed_outcome() -> Result<()> {
    indexed_outcome(false, false).await?;
    indexed_outcome(true, false).await?;
    let error = indexed_outcome(true, true).await.unwrap_err();
    assert!(
        matches!(error,AppError::SenderSessionStage{source,..} if matches!(*source,AppError::RemoteAdvertisementProtocol{..}))
    );
    Ok(())
}

async fn indexed_outcome(link: bool, missing: bool) -> Result<()> {
    let root = tempdir()?;
    let source = Arc::new(create_storage(root.path().to_str().unwrap(), None, false).await?);
    let entry = if link {
        let path = PathBuf::from("new-link");
        std::os::unix::fs::symlink("target", root.path().join(&path))?;
        Arc::new(observe_path(source.storage(), &path).await?)
    } else {
        dummy_entry("ok", false, 1)
    };
    let mut files = vec![NdxEntry {
        ndx: 0,
        entry: entry.clone().into(),
    }];
    if missing {
        let path = PathBuf::from("another-link");
        std::os::unix::fs::symlink("target", root.path().join(&path))?;
        files.push(NdxEntry {
            ndx: 1,
            entry: Arc::new(observe_path(source.storage(), &path).await?).into(),
        });
    }
    let (tx, rx) = async_channel::bounded(2);
    tx.send(
        NdxEvent::measured(DirPageResult {
            dir_path: String::new(),
            ndx_start: 0,
            gap_ndx: files.len() as i32,
            files,
            subdirs: vec![],
        })
        .unwrap(),
    )
    .await
    .unwrap();
    tx.send(NdxEvent::Done { full_scope: true }).await.unwrap();
    let pages = DirectoryPages::new(rx);
    let (sender, receiver) = create_in_process_pair();
    let peer = tokio::spawn(async move {
        assert!(matches!(receiver.recv().await, Some(SenderMsg::FilePage(_))));
        assert!(matches!(receiver.recv().await, Some(SenderMsg::FileListDone { .. })));
        if link {
            receiver
                .send(ReceiverMsg::TransferRequest {
                    ndx: 0,
                    decision: TransferDecision::FullTransfer,
                })
                .await
                .unwrap();
            assert!(matches!(
                receiver.recv().await,
                Some(SenderMsg::CreateSymlink { ndx: 0, .. })
            ));
            if missing {
                receiver
                    .send(ReceiverMsg::TransferRequest {
                        ndx: 1,
                        decision: TransferDecision::FullTransfer,
                    })
                    .await
                    .unwrap();
                assert!(matches!(
                    receiver.recv().await,
                    Some(SenderMsg::CreateSymlink { ndx: 1, .. })
                ));
            }
            receiver.send(ReceiverMsg::EntrySuccess { entry }).await.unwrap();
        }
        receiver.send(ReceiverMsg::Success { ndx: 0 }).await.unwrap();
        receiver
            .send(ReceiverMsg::Error {
                ndx: 0,
                reason: "late".into(),
            })
            .await
            .unwrap();
        receiver.send(ReceiverMsg::Success { ndx: 0 }).await.unwrap();
        receiver.send(ReceiverMsg::RequestsDone).await.unwrap();
        assert!(matches!(receiver.recv().await, Some(SenderMsg::TransferDone)));
        receiver.send(ReceiverMsg::AllDone).await.unwrap();
    });
    let summary = RemoteSenderSession::new(RemoteSenderSessionDeps {
        idle_timeout: Duration::from_secs(30),
        transport: &sender,
        src_storage: &source,
        walkdir_iter: &pages,
        mirror: None,
        qos: None,
        checkpoint_path: &root.path().join("checkpoint"),
        stats_consumer: &test_stats_consumer(),
    })
    .run(&CancellationToken::new())
    .await?;
    peer.await.unwrap();
    assert_eq!((summary.success_count, summary.error_count), (1, 0));
    Ok(())
}

#[tokio::test]
async fn partial_sender_checkpoint_contains_only_current_session_batches() -> Result<()> {
    let root = tempdir()?;
    let source = Arc::new(create_storage(root.path().to_str().unwrap(), None, false).await?);
    let checkpoint = root.path().join("checkpoint.jsonl");
    fs::write(&checkpoint, "[\"stale\"]\n")?;
    let (tx, rx) = async_channel::bounded(1);
    tx.send(NdxEvent::Done { full_scope: true }).await.unwrap();
    let pages = DirectoryPages::new(rx);
    let (sender, receiver) = create_in_process_pair();
    let peer = tokio::spawn(async move {
        assert!(matches!(receiver.recv().await, Some(SenderMsg::FileListDone { .. })));
        for i in 0..101 {
            receiver
                .send(ReceiverMsg::EntrySuccess {
                    entry: dummy_entry(&format!("file{i}"), true, 0),
                })
                .await
                .unwrap();
        }
        receiver
            .send(ReceiverMsg::EntryError {
                entry: dummy_entry("failed", false, 0),
                reason: "failed".into(),
            })
            .await
            .unwrap();
        receiver.send(ReceiverMsg::RequestsDone).await.unwrap();
        assert!(matches!(receiver.recv().await, Some(SenderMsg::TransferDone)));
        receiver.send(ReceiverMsg::AllDone).await.unwrap();
    });
    RemoteSenderSession::new(RemoteSenderSessionDeps {
        idle_timeout: Duration::from_secs(30),
        transport: &sender,
        src_storage: &source,
        walkdir_iter: &pages,
        mirror: None,
        qos: None,
        checkpoint_path: &checkpoint,
        stats_consumer: &test_stats_consumer(),
    })
    .run(&CancellationToken::new())
    .await?;
    peer.await.unwrap();
    let batches: Vec<Vec<String>> = fs::read_to_string(checkpoint)?
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(batches.len(), 2);
    assert_eq!(batches[0], (0..100).map(|i| format!("file{i}")).collect::<Vec<_>>());
    assert_eq!(batches[1], ["file100"]);
    Ok(())
}

#[tokio::test]
async fn missing_source_retains_storage_error_and_reports_wire_diagnostic() {
    let dir = tempdir().unwrap();
    let storage = Arc::new(create_storage(dir.path().to_str().unwrap(), None, false).await.unwrap());
    let (sender, peer) = create_in_process_pair();
    let path = PathBuf::from("missing");
    fs::write(dir.path().join(&path), b"file").unwrap();
    let item = ObservedItem::from(Arc::new(observe_path(storage.storage(), &path).await.unwrap()));
    fs::remove_file(dir.path().join(&path)).unwrap();
    let outcome = sender::send_full_transfer(
        SessionSender {
            inner: &sender,
            idle_timeout: Duration::from_secs(2),
        },
        &storage,
        &item,
        7,
        None,
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    let SourceTransferOutcome::SourceFailed(error) = outcome else {
        panic!("missing file sent")
    };
    assert!(
        matches!(peer.recv().await, Some(SenderMsg::EntryError { ndx: Some(7), reason, .. }) if reason == error.to_string())
    );
    assert!(matches!(error, StorageError::Transfer(_)), "{error:?}");
}

#[tokio::test]
async fn missing_requests_done_or_all_done_expires_despite_heartbeats() {
    for requests_done in [false, true] {
        let dir = tempdir().unwrap();
        let storage = Arc::new(create_storage(dir.path().to_str().unwrap(), None, false).await.unwrap());
        let pages = directory_pages(
            &storage,
            WalkOptions {
                concurrency: 1,
                ..Default::default()
            },
            false,
        )
        .unwrap();
        let (sender, peer) = create_in_process_pair();
        let completed = AtomicUsize::new(0);
        let responses = async {
            while let Some(message) = peer.recv().await {
                if matches!(message, SenderMsg::FileListDone { .. }) {
                    break;
                }
            }
            if requests_done {
                peer.send(ReceiverMsg::RequestsDone).await.unwrap();
                assert!(matches!(peer.recv().await, Some(SenderMsg::TransferDone)));
            }
            let mut elapsed_secs = 0.;
            loop {
                elapsed_secs += 1.;
                if requests_done {
                    let count = (completed.load(Ordering::Relaxed) + 1).min(15);
                    peer.send(ReceiverMsg::DirectoriesFinalized { count: count as u64 })
                        .await
                        .unwrap();
                    completed.store(count, Ordering::Relaxed);
                } else {
                    // 空源页没有文件请求，只有目标枚举向前推进才能延长等待。
                    let count = (completed.load(Ordering::Relaxed) + 1).min(15);
                    peer.send(ReceiverMsg::ListingProgress { steps: count as u64 })
                        .await
                        .unwrap();
                    completed.store(count, Ordering::Relaxed);
                }
                peer.send(ReceiverMsg::Success { ndx: 0 }).await.unwrap();
                peer.send(ReceiverMsg::Error {
                    ndx: 0,
                    reason: "late".into(),
                })
                .await
                .unwrap();
                peer.send(ReceiverMsg::Progress(ProgressSnapshot {
                    receiver_id: "peer".into(),
                    files_transferred: 0,
                    dirs_created: 0,
                    bytes_transferred: 0,
                    files_skipped: 0,
                    metadata_only: 0,
                    error_count: 0,
                    elapsed_secs,
                    speed_bytes_per_sec: 0.,
                }))
                .await
                .unwrap();
                sleep(Duration::from_millis(10)).await;
            }
        };
        let checkpoint = dir.path().join("checkpoint");
        let stats = test_stats_consumer();
        let session = RemoteSenderSession::new(RemoteSenderSessionDeps {
            idle_timeout: Duration::from_millis(100),
            transport: &sender,
            src_storage: &storage,
            walkdir_iter: &pages,
            mirror: None,
            qos: None,
            checkpoint_path: &checkpoint,
            stats_consumer: &stats,
        });
        let cancel = CancellationToken::new();
        tokio::select! {
            result = timeout(Duration::from_secs(1), session.run(&cancel)) => {
                let error = result.expect("live receiver stopped advancing the session").unwrap_err();
                assert_eq!(completed.load(Ordering::Relaxed), 15);
                let expected = if requests_done { "AllDone" } else { "RequestsDone" };
                assert!(matches!(&error, AppError::SenderSessionStage { source, .. }
                    if matches!(**source, AppError::RemoteSessionIdle { phase } if phase == expected)), "{error:?}");
            }
            () = responses => unreachable!(),
        }
    }
}

#[tokio::test]
async fn file_finalization_wait_allows_slow_publication_but_duplicate_reports_do_not_extend_it() {
    for complete in [true, false] {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("file"), b"payload").unwrap();
        let storage = Arc::new(create_storage(dir.path().to_str().unwrap(), None, false).await.unwrap());
        let pages = directory_pages(
            &storage,
            WalkOptions {
                concurrency: 1,
                ..Default::default()
            },
            false,
        )
        .unwrap();
        let (sender, peer) = create_in_process_pair();
        let checkpoint = dir.path().join("checkpoint");
        let stats = test_stats_consumer();
        let session = RemoteSenderSession::new(RemoteSenderSessionDeps {
            idle_timeout: Duration::from_millis(250),
            transport: &sender,
            src_storage: &storage,
            walkdir_iter: &pages,
            mirror: None,
            qos: None,
            checkpoint_path: &checkpoint,
            stats_consumer: &stats,
        });
        let cancel = CancellationToken::new();
        let responses = async {
            let mut ndx = None;
            while let Some(message) = peer.recv().await {
                match message {
                    SenderMsg::FilePage(page) => ndx = page.files.first().map(|item| item.ndx).or(ndx),
                    SenderMsg::FileListDone { .. } => break,
                    _ => {}
                }
            }
            let ndx = ndx.unwrap();
            peer.send(ReceiverMsg::TransferRequest {
                ndx,
                decision: TransferDecision::FullTransfer,
            })
            .await
            .unwrap();
            while let Some(message) = peer.recv().await {
                if matches!(message, SenderMsg::EndOfFile { ndx: sent, .. } if sent == ndx) {
                    break;
                }
            }
            peer.send(ReceiverMsg::FileFinalizing {
                ndx,
                budget_millis: 900,
            })
            .await
            .unwrap();
            if complete {
                sleep(Duration::from_millis(500)).await;
                peer.send(ReceiverMsg::Success { ndx }).await.unwrap();
                peer.send(ReceiverMsg::RequestsDone).await.unwrap();
                assert!(matches!(peer.recv().await, Some(SenderMsg::TransferDone)));
                peer.send(ReceiverMsg::AllDone).await.unwrap();
                std::future::pending::<()>().await;
            } else {
                loop {
                    sleep(Duration::from_millis(100)).await;
                    peer.send(ReceiverMsg::FileFinalizing {
                        ndx,
                        budget_millis: 900,
                    })
                    .await
                    .unwrap();
                }
            }
        };
        tokio::select! {
            result = timeout(Duration::from_secs(3), session.run(&cancel)) => {
                let result = result.expect("publication wait must be bounded");
                if complete { assert!(result.is_ok(), "{result:?}"); }
                else {
                    let error = result.unwrap_err();
                    assert!(matches!(&error, AppError::SenderSessionStage { source, .. }
                        if matches!(**source, AppError::RemoteSessionIdle { phase: "file finalization" })), "{error:?}");
                }
            }
            () = responses => unreachable!(),
        }
    }
}

#[tokio::test]
async fn blocked_source_status_expires_within_check_budget() {
    assert_blocked_status(
        SourcePresence::Present,
        TargetRetentionReason::SourceDeletionUnconfirmed,
    )
    .await;
    assert_blocked_status(SourcePresence::Absent, TargetRetentionReason::StaleEvidence).await;
}

async fn assert_blocked_status(presence: SourcePresence, reason: TargetRetentionReason) {
    let dir = tempdir().unwrap();
    use data_mover::storage::NamespaceReadPolicy;
    let storage = Arc::new(create_storage(dir.path().to_str().unwrap(), None, false).await.unwrap());
    let pages = directory_pages(
        &storage,
        WalkOptions {
            concurrency: 1,
            ..Default::default()
        },
        false,
    )
    .unwrap();
    let (sender, peer) = create_in_process_pair_with_capacity(1);
    let stats = test_stats_consumer();
    let cancel = CancellationToken::new();
    let checkpoint = dir.path().join("checkpoint");
    let session = RemoteSenderSession::new(RemoteSenderSessionDeps {
        idle_timeout: Duration::from_secs(3),
        transport: &sender,
        src_storage: &storage,
        walkdir_iter: &pages,
        mirror: Some((
            dir.path().to_str().unwrap(),
            NamespaceReadPolicy {
                operation_timeout: Duration::from_millis(150),
                recovery_window: Duration::from_secs(3),
                retry_interval: Duration::from_millis(10),
            },
        )),
        qos: None,
        checkpoint_path: &checkpoint,
        stats_consumer: &stats,
    });
    let request = async {
        while let Some(message) = peer.recv().await {
            if matches!(message, SenderMsg::MirrorInventoryDone { .. }) {
                break;
            }
        }
        if presence == SourcePresence::Present {
            fs::write(dir.path().join("old"), b"present").unwrap();
        }
        peer.send(ReceiverMsg::RequestsDone).await.unwrap();
        // MirrorTransferDone 占满唯一的槽位，保持连接但停止消费。
        peer.send(ReceiverMsg::CheckSource { path: "old".into() })
            .await
            .unwrap();
    };
    let (result, ()) = tokio::join!(timeout(Duration::from_secs(2), session.run(&cancel)), request);
    let error = result.expect("源端复核回执超时未退出").unwrap_err();
    assert!(
        matches!(&error, AppError::SenderSessionStage { source, .. }
        if matches!(**source, AppError::MirrorCheckTimeout { .. })),
        "{error:?}"
    );
    let mut stats = stats.lock().await;
    assert_eq!(stats.to_report(true).target_preserved_count, 1);
    let batch = stats.callback.outbox.prepare_batch().unwrap();
    assert_eq!(batch.events.len(), 1);
    let event = &batch.events[0];
    assert_eq!(event.code, "target_preserved");
    let retention = event.retention.as_ref().unwrap();
    assert_eq!(retention.source_path.as_deref(), Some("old"));
    assert_eq!(retention.target_path.as_deref(), Some("old"));
    assert_eq!(retention.source_presence, presence);
    assert_eq!(retention.reason, reason);
    assert!(event.message.contains("回执交付未确认"));
}

#[tokio::test]
async fn blocked_payload_send_expires_with_live_peer() {
    let dir = tempdir().unwrap();
    fs::write(dir.path().join("file"), b"content").unwrap();
    let storage = Arc::new(create_storage(dir.path().to_str().unwrap(), None, false).await.unwrap());
    let pages = directory_pages(
        &storage,
        WalkOptions {
            concurrency: 1,
            ..Default::default()
        },
        false,
    )
    .unwrap();
    let (sender, peer) = create_in_process_pair_with_capacity(1);
    let stats = test_stats_consumer();
    let cancel = CancellationToken::new();
    let checkpoint = dir.path().join("checkpoint");
    let session = RemoteSenderSession::new(RemoteSenderSessionDeps {
        idle_timeout: Duration::from_millis(150),
        transport: &sender,
        src_storage: &storage,
        walkdir_iter: &pages,
        mirror: None,
        qos: None,
        checkpoint_path: &checkpoint,
        stats_consumer: &stats,
    });
    let request = async {
        while let Some(message) = peer.recv().await {
            if matches!(message, SenderMsg::FileListDone { .. }) {
                break;
            }
        }
        peer.send(ReceiverMsg::TransferRequest {
            ndx: 0,
            decision: TransferDecision::FullTransfer,
        })
        .await
        .unwrap();
        // FileBegin 占满唯一的槽位，保持连接但停止消费。
    };
    let (result, ()) = tokio::join!(timeout(Duration::from_secs(2), session.run(&cancel)), request);
    let error = result.expect("payload send hung").unwrap_err();
    assert!(
        matches!(&error, AppError::SenderSessionStage { source, .. }
        if matches!(**source, AppError::RemoteSessionIdle { phase: "send" })),
        "{error:?}"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn late_inventory_failure_waits_for_started_checkpoint() -> Result<()> {
    use rustix::fs::OFlags;
    use rustix::fs::{CWD, Mode, mkfifoat};
    use std::io::Read;
    use std::os::unix::fs::OpenOptionsExt;

    let root = tempdir()?;
    let source = Arc::new(create_storage(root.path().to_str().unwrap(), None, false).await?);
    let checkpoint = root.path().join("checkpoint");
    mkfifoat(CWD, &checkpoint, Mode::RUSR | Mode::WUSR).unwrap();
    let (tx, rx) = async_channel::bounded(1);
    let pages = DirectoryPages::new(rx);
    let (sender, receiver) = create_in_process_pair_with_capacity(1);
    let stats = test_stats_consumer();
    let cancel = CancellationToken::new();
    let session = RemoteSenderSession::new(RemoteSenderSessionDeps {
        idle_timeout: Duration::from_secs(2),
        transport: &sender,
        src_storage: &source,
        walkdir_iter: &pages,
        mirror: None,
        qos: None,
        checkpoint_path: &checkpoint,
        stats_consumer: &stats,
    })
    .run(&cancel);
    tokio::pin!(session);
    let peer = async {
        for i in 0..100 {
            receiver
                .send(ReceiverMsg::EntrySuccess {
                    entry: dummy_entry(&format!("file{i}"), true, 0),
                })
                .await
                .unwrap();
        }
        // 单槽队列能继续发送说明第 100 条已取走，写端等待 FIFO 读端打开。
        receiver.send(ReceiverMsg::RequestsDone).await.unwrap();
        tx.send(NdxEvent::Error {
            path: "late".into(),
            reason: Box::new(AppError::ObservationScanIncomplete { entry_failures: 1 }),
        })
        .await
        .unwrap();
        assert!(matches!(receiver.recv().await, Some(SenderMsg::FileListError { .. })));
    };
    let early = tokio::select! {
        result = &mut session => Some(result),
        () = peer => timeout(Duration::from_millis(50), &mut session).await.ok(),
    };
    let mut pipe = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(OFlags::NONBLOCK.bits() as i32)
        .open(&checkpoint)?;
    assert!(early.is_none(), "session returned before checkpoint: {early:?}");
    let error = timeout(Duration::from_secs(2), session).await.unwrap().unwrap_err();
    assert!(
        matches!(&error, AppError::SenderSessionStage { stage: "advertising", source }
        if matches!(**source, AppError::ObservationScanIncomplete { entry_failures: 1 })),
        "{error:?}"
    );
    let mut line = [0; 4096];
    let bytes = pipe.read(&mut line)?;
    let paths: Vec<String> = serde_json::from_slice(&line[..bytes]).unwrap();
    assert_eq!(paths.len(), 100);
    assert_eq!(paths[99], "file99");
    assert!(timeout(Duration::from_millis(50), receiver.recv()).await.is_err());
    Ok(())
}

#[tokio::test]
async fn silent_peer_cannot_hold_receiver_setup_open() -> Result<()> {
    let root = tempdir()?;
    let dest = Arc::new(create_storage(root.path().to_str().unwrap(), None, true).await?);
    for phase in ["Handshake", "Auth", "SessionConfig"] {
        let (sender, peer) = create_in_process_pair();
        let run = receive(&peer, dest.clone(), None, Duration::from_millis(100), false);
        let prepare = async {
            if phase != "Handshake" {
                negotiate_handshake(&sender).await.unwrap();
            }
            if phase == "SessionConfig" {
                send_and_check_auth(&sender, None).await.unwrap();
            }
        };
        let (result, ()) = timeout(Duration::from_secs(2), async { tokio::join!(run, prepare) })
            .await
            .unwrap();
        assert!(
            matches!(result, Err(AppError::RemoteSessionIdle { phase: actual }) if actual == phase),
            "{result:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn direct_callback_task_failure_after_interrupted_spill_is_event_514() {
    use crate::consumer::stats::{
        delivery::tests::{Reply, consumer, server},
        diagnostics::tests::interrupt_direct_append,
    };
    use task_model::report::ProgressReport;
    let sink = server(vec![Reply::Ack; 10]).await;
    let shared = consumer(&sink.endpoint);
    let resume = interrupt_direct_append(&shared).await;
    resume.send(()).unwrap();
    record_remote_task_failure(&shared, "connection failed".into()).await;
    StatisticConsumer::send_final_callback(&shared, None).await;
    let reports = sink
        .bodies
        .lock()
        .await
        .iter()
        .map(|body| serde_json::from_str::<ProgressReport>(body).unwrap())
        .collect::<Vec<_>>();
    let summary = reports.last().unwrap();
    assert_eq!(summary.task_error_count, 1);
    assert!(summary.diagnostics_complete);
    let events = reports
        .iter()
        .filter_map(|report| report.diagnostics.as_ref())
        .flat_map(|batch| batch.events.iter())
        .collect::<Vec<_>>();
    assert!(events.iter().map(|event| event.sequence).eq(1..=514));
    assert_eq!(events.last().unwrap().message, "connection failed");
}

#[tokio::test]
async fn direct_callback_cancel_during_spill_retry_cannot_report_complete() {
    use crate::consumer::stats::{
        delivery::tests::{Reply, consumer, server},
        diagnostics::tests::interrupt_direct_append,
    };
    use task_model::report::ProgressReport;
    let sink = server(vec![Reply::Ack; 10]).await;
    let shared = consumer(&sink.endpoint);
    let resume = interrupt_direct_append(&shared).await;
    tokio::select! {
        biased;
        () = record_remote_task_failure(&shared, "connection failed".into()) => panic!("expected suspended retry"),
        () = std::future::ready(()) => {}
    }
    resume.send(()).unwrap();
    StatisticConsumer::send_final_callback(&shared, None).await;
    let bodies = sink.bodies.lock().await;
    let summary: ProgressReport = serde_json::from_str(bodies.last().unwrap()).unwrap();
    assert_eq!(summary.task_error_count, 1);
    assert!(summary.diagnostics.is_none());
    assert!(!summary.diagnostics_complete);
}

#[tokio::test]
async fn inventory_timeout_preserves_source_and_never_sends_done() {
    use crate::scan::stalled_storage;
    use data_mover::traversal::RemoteScanFailureKind;

    for mirror in [false, true] {
        let (sender, receiver) = create_in_process_pair();
        let pages = directory_pages(
            &stalled_storage(),
            WalkOptions {
                operation_timeout: Some(Duration::from_millis(20)),
                ..WalkOptions::default()
            },
            false,
        )
        .unwrap();
        let mut failure_sent = false;
        let result = timeout(
            Duration::from_secs(2),
            sender::advertise_file_list(
                SessionSender {
                    inner: &sender,
                    idle_timeout: Duration::from_secs(1),
                },
                &pages,
                mirror,
                &mut failure_sent,
                &Mutex::default(),
                &test_stats_consumer(),
            ),
        )
        .await
        .unwrap();
        assert!(
            matches!(&result, Err(AppError::StorageError(StorageError::RemoteScan(error)))
            if error.kind == RemoteScanFailureKind::OperationTimedOut),
            "{result:?}"
        );
        assert!(failure_sent);
        drop(sender);
        assert!(matches!(receiver.recv().await, Some(SenderMsg::FileListError { .. })));
        assert!(receiver.recv().await.is_none());
        timeout(Duration::from_secs(1), pages.wait_for_producer())
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn failed_session_replaces_stale_checkpoint_with_final_partial_batch() -> Result<()> {
    let root = tempdir()?;
    let source = Arc::new(create_storage(root.path().to_str().unwrap(), None, false).await?);
    let checkpoint = root.path().join("checkpoint");
    for count in [0, 3] {
        fs::write(&checkpoint, "[\"stale\"]\n")?;
        let (tx, rx) = async_channel::bounded(1);
        let pages = DirectoryPages::new(rx);
        let (sender, receiver) = create_in_process_pair_with_capacity(1);
        let stats = test_stats_consumer();
        let cancel = CancellationToken::new();
        let session = RemoteSenderSession::new(RemoteSenderSessionDeps {
            idle_timeout: Duration::from_secs(2),
            transport: &sender,
            src_storage: &source,
            walkdir_iter: &pages,
            mirror: None,
            qos: None,
            checkpoint_path: &checkpoint,
            stats_consumer: &stats,
        })
        .run(&cancel);
        let peer = async {
            for i in 0..count {
                receiver
                    .send(ReceiverMsg::EntrySuccess {
                        entry: dummy_entry(&format!("file{i}"), true, 0),
                    })
                    .await
                    .unwrap();
            }
            receiver.send(ReceiverMsg::RequestsDone).await.unwrap();
            tx.send(NdxEvent::Error {
                path: "late".into(),
                reason: Box::new(AppError::ObservationScanIncomplete { entry_failures: 1 }),
            })
            .await
            .unwrap();
        };
        let (result, ()) = tokio::join!(session, peer);
        assert!(result.is_err());
        let paths: Vec<String> = serde_json::from_slice(&fs::read(&checkpoint)?).unwrap();
        assert_eq!(paths, (0..count).map(|i| format!("file{i}")).collect::<Vec<_>>());
    }
    Ok(())
}
