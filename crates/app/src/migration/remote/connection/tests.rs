use super::super::inventory::NdxEvent;
use super::super::receiver::{DestIndex, RemoteSessionState};
use super::sender::{classification_to_stats_message, entry_error_stats_message};
use crate::callback::CallbackEndpoint;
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
use task_model::ChangeKind;
use task_model::ObservedEntryExt;
use task_model::TransferMode;
use transport::message::TransferDecision;

use crate::storage_factory::{StorageRole, create_storage_for_role};
use async_trait::async_trait;
use tempfile::tempdir;
use tokio::task::JoinHandle;
use transport::chunk::DataChunk;
use transport::directory::DirPageResult;
use transport::error::Result as TransportResult;
use transport::in_process::{InProcessReceiverTransport, InProcessSenderTransport, create_in_process_pair};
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
    )
    .unwrap();

    let (sender_transport, receiver_transport) = create_in_process_pair();

    // Receiver 侧：调用公开入口，与生产环境走同一条代码路径
    let receiver_handle = tokio::spawn(async move { receive(&receiver_transport, dest_storage, None).await });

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
        transport: &sender_transport,
        src_storage: &src_storage,
        walkdir_iter: &walkdir_iter,
        qos: None,
        enable_acl: false,
        checkpoint_path: &checkpoint_path,
        stats_consumer: &stats_consumer,
    })
    .run()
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
    )
    .unwrap();
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let peer = tokio::spawn(async move {
        while let Some(message) = receiver_transport.recv().await {
            if matches!(message, SenderMsg::FileListDone) {
                break;
            }
        }
    });
    let stats_consumer = test_stats_consumer();
    let checkpoint_path = src_dir.path().join("unused_checkpoint.json");
    let error = RemoteSenderSession::new(RemoteSenderSessionDeps {
        transport: &sender_transport,
        src_storage: &src_storage,
        walkdir_iter: &walkdir_iter,
        qos: None,
        enable_acl: false,
        checkpoint_path: &checkpoint_path,
        stats_consumer: &stats_consumer,
    })
    .run()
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
    )
    .unwrap();
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let peer = tokio::spawn(async move {
        while let Some(message) = receiver_transport.recv().await {
            if matches!(message, SenderMsg::FileListDone) {
                break;
            }
        }
        receiver_transport.send(ReceiverMsg::RequestsDone).await.unwrap();
        receiver_transport.send(ReceiverMsg::RequestsDone).await.unwrap();
        assert!(matches!(receiver_transport.recv().await, Some(SenderMsg::TransferDone)));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), receiver_transport.recv())
                .await
                .is_err(),
            "duplicate RequestsDone must not emit duplicate TransferDone"
        );
        receiver_transport.send(ReceiverMsg::AllDone).await.unwrap();
    });
    let checkpoint_path = src_dir.path().join("unused_checkpoint.json");
    let stats_consumer = test_stats_consumer();

    RemoteSenderSession::new(RemoteSenderSessionDeps {
        transport: &sender_transport,
        src_storage: &src_storage,
        walkdir_iter: &walkdir_iter,
        qos: None,
        enable_acl: false,
        checkpoint_path: &checkpoint_path,
        stats_consumer: &stats_consumer,
    })
    .run()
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
    )
    .unwrap();
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let peer = tokio::spawn(async move {
        while let Some(message) = receiver_transport.recv().await {
            if matches!(message, SenderMsg::FileListDone) {
                break;
            }
        }
        receiver_transport.send(ReceiverMsg::AllDone).await.unwrap();
    });
    let checkpoint_path = src_dir.path().join("unused_checkpoint.json");
    let stats_consumer = test_stats_consumer();

    let error = RemoteSenderSession::new(RemoteSenderSessionDeps {
        transport: &sender_transport,
        src_storage: &src_storage,
        walkdir_iter: &walkdir_iter,
        qos: None,
        enable_acl: false,
        checkpoint_path: &checkpoint_path,
        stats_consumer: &stats_consumer,
    })
    .run()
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
