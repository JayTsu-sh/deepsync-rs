use crate::scan::observe_path;
use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};

use super::super::inventory::NdxEvent;
use async_trait::async_trait;
use bytes::Bytes;
use transport::directory::{DirPageResult, NdxEntry};

use super::super::inventory::directory_pages;
use crate::scan::source::WalkOptions;
use crate::storage_factory::{StorageRole, create_storage_for_role};
use tempfile::tempdir;
use tokio::sync::{Mutex as TokioMutex, mpsc};
use transport::error::Result as TransportResult;
use transport::in_process::create_in_process_pair;
use transport::traits::{ReceiverTransport, SenderTransport};

use super::*;

async fn create_storage(path: &str, block_size: Option<u64>, ensure_dir: bool) -> Result<StorageContext> {
    let role = if ensure_dir {
        StorageRole::Destination
    } else {
        StorageRole::Source
    };
    create_storage_for_role(path, block_size, ensure_dir, role).await
}

struct RecordingReceiverTransport {
    incoming: TokioMutex<mpsc::Receiver<SenderMsg>>,
    sent: TokioMutex<Vec<ReceiverMsg>>,
    fail_credit: bool,
    closed: AtomicBool,
}

#[async_trait]
impl ReceiverTransport for RecordingReceiverTransport {
    async fn recv(&self) -> Option<SenderMsg> {
        self.incoming.lock().await.recv().await
    }

    async fn send(&self, message: ReceiverMsg) -> TransportResult<()> {
        if self.fail_credit && matches!(message, ReceiverMsg::CreditGrant { .. }) {
            return Err(transport::error::TransportError::ChannelClosed);
        }
        self.sent.lock().await.push(message);
        Ok(())
    }

    async fn close(&self) -> TransportResult<()> {
        self.closed.store(true, Ordering::SeqCst);
        Ok(())
    }
}

fn session_config() -> SessionConfig {
    SessionConfig {
        transfer_mode: TransferMode::Direct,
        src_path: String::new(),
        qos: None,
        peak_qos_rate: 1.0,
        iops: None,
        enable_integrity_check: false,
        enable_acl: false,
        is_source_reserved: true,
        block_size: None,
        delete_target: false,
        delta_size_threshold: None,
    }
}

fn progress_snapshot() -> ProgressSnapshot {
    ProgressSnapshot {
        receiver_id: "characterization".into(),
        files_transferred: 0,
        dirs_created: 0,
        bytes_transferred: 0,
        files_skipped: 0,
        metadata_only: 0,
        error_count: 0,
        elapsed_secs: 0.0,
        speed_bytes_per_sec: 0.0,
    }
}

async fn assert_terminal_path_discards_residual(normal_completion: bool) {
    let dest_dir = tempdir().unwrap();
    let dest = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (incoming_tx, incoming_rx) = mpsc::channel(1);
    if normal_completion {
        incoming_tx.send(SenderMsg::TransferDone).await.unwrap();
    }
    drop(incoming_tx);
    let transport = RecordingReceiverTransport {
        incoming: TokioMutex::new(incoming_rx),
        sent: TokioMutex::new(Vec::new()),
        fail_credit: false,
        closed: AtomicBool::new(false),
    };
    let progress = Arc::new(ReceiverProgress::new());
    let (_progress_tx, progress_rx) = mpsc::channel(1);
    let mut state = RemoteSessionState::default();
    state.credit = ReceiverCreditState::new(8).unwrap();
    state.credit.accepted(&transport, 1).await.unwrap();

    let session = RemoteReceiverSession::new(dest, session_config(), FeatureFlags::current(), u64::MAX, progress);
    let result = session.run_with_state(&transport, progress_rx, &mut state).await;
    if normal_completion {
        result.unwrap();
    } else {
        assert!(result.is_err());
    }

    // 1 residual byte must have been discarded. Otherwise 1 + 3 reaches
    // the half-window threshold and emits a CreditGrant here.
    state.credit.accepted(&transport, 3).await.unwrap();
    assert!(
        !transport
            .sent
            .lock()
            .await
            .iter()
            .any(|message| matches!(message, ReceiverMsg::CreditGrant { .. }))
    );
}

#[tokio::test]
async fn failed_credit_delivery_cancels_and_joins_direct_disk_work() {
    let root = tempdir().unwrap();
    fs::write(root.path().join("file"), b"AAAABBBB").unwrap();
    let dest = Arc::new(
        create_storage(root.path().to_str().unwrap(), None, false)
            .await
            .unwrap(),
    );
    let source_root = tempdir().unwrap();
    fs::write(source_root.path().join("file"), b"AAAAXXXX").unwrap();
    let source = create_storage(source_root.path().to_str().unwrap(), None, false)
        .await
        .unwrap();
    let entry = Arc::new(
        observe_path(source.storage(), std::path::Path::new("file"))
            .await
            .unwrap(),
    );
    let (incoming_tx, incoming_rx) = mpsc::channel(3);
    incoming_tx
        .send(SenderMsg::FilePage(DirPageResult {
            dir_path: String::new(),
            ndx_start: 0,
            files: vec![NdxEntry {
                ndx: 0,
                entry: entry.clone().into(),
            }],
            subdirs: Vec::new(),
            gap_ndx: -1,
        }))
        .await
        .unwrap();
    incoming_tx.send(SenderMsg::FileBegin { ndx: 0 }).await.unwrap();
    incoming_tx
        .send(SenderMsg::FileData {
            ndx: 0,
            chunk: DataChunk {
                offset: 0,
                data: Bytes::from_static(b"AAAAXXXX"),
            },
        })
        .await
        .unwrap();
    let transport = RecordingReceiverTransport {
        incoming: TokioMutex::new(incoming_rx),
        sent: TokioMutex::new(Vec::new()),
        fail_credit: true,
        closed: AtomicBool::new(false),
    };
    let mut config = session_config();
    config.transfer_mode = TransferMode::Direct;
    let progress = Arc::new(ReceiverProgress::new());
    let (_progress_tx, progress_rx) = mpsc::channel(1);
    let mut state = RemoteSessionState::default();
    state.credit = ReceiverCreditState::new(2).unwrap();
    let session = RemoteReceiverSession::new(
        dest.clone(),
        config,
        FeatureFlags::current(),
        u64::MAX,
        progress.clone(),
    );
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        session.run_with_state(&transport, progress_rx, &mut state),
    )
    .await
    .unwrap();
    drop(session);
    assert!(result.is_err());
    assert!(transport.closed.load(Ordering::SeqCst));
    assert_eq!(Arc::strong_count(&dest), 1, "返回前必须等待落盘任务释放目标");
    assert_eq!(progress.files_transferred.load(Ordering::Relaxed), 0);
    assert_eq!(fs::read(root.path().join("file")).unwrap(), b"AAAABBBB");
}

#[tokio::test]
async fn normal_completion_discards_residual_credit() {
    assert_terminal_path_discards_residual(true).await;
}

#[tokio::test]
async fn abrupt_close_discards_residual_credit() {
    assert_terminal_path_discards_residual(false).await;
}

fn nas_entry(_name: &str, relative_path: PathBuf, is_dir: bool) -> Arc<ObservedEntry> {
    Arc::new({
        let fixture_path: std::path::PathBuf = relative_path;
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
            0,
            [0, 0, 0],
            Some(data_mover::model::OwnershipMode {
                mode: if is_dir { 0o755 } else { 0o644 },
                uid: 0u32,
                gid: 0u32,
            }),
            None,
            None,
            None,
        )
    })
}

#[tokio::test]
async fn session_interleaves_progress_and_waits_for_durable_outcome_after_transfer_done() {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    let content = Bytes::from_static(b"session seam characterization");
    fs::write(src_dir.path().join("a.txt"), &content).unwrap();

    let src_storage = create_storage(src_dir.path().to_str().unwrap(), None, false)
        .await
        .unwrap();
    let walk = directory_pages(
        &src_storage,
        WalkOptions {
            concurrency: 4,
            ..Default::default()
        },
    )
    .unwrap();
    let page = match walk.recv().await.ok() {
        Some(NdxEvent::Page(page)) => page,
        Some(NdxEvent::Error { path, reason }) => panic!("listing failed for {path}: {reason}"),
        other => panic!("expected one file page, got {other:?}"),
    };
    let ndx = page.files[0].ndx;

    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let progress = Arc::new(ReceiverProgress::new());
    let (progress_tx, progress_rx) = mpsc::channel(1);
    progress_tx.send(progress_snapshot()).await.unwrap();
    drop(progress_tx);

    let session = RemoteReceiverSession::new(
        dest_storage,
        session_config(),
        FeatureFlags::current(),
        u64::MAX,
        progress,
    );
    let session_handle = tokio::spawn(async move { session.run(&receiver_transport, progress_rx).await });

    sender_transport.send(SenderMsg::FilePage(page)).await.unwrap();
    let mut saw_progress = false;
    let mut saw_request = false;
    while !saw_progress || !saw_request {
        match sender_transport.recv().await {
            Some(ReceiverMsg::Progress(snapshot)) => {
                saw_progress = true;
                assert_eq!(snapshot.receiver_id, "characterization");
            }
            Some(ReceiverMsg::TransferRequest {
                ndx: requested,
                decision,
            }) => {
                assert_eq!(requested, ndx);
                assert_eq!(decision, TransferDecision::FullTransfer);
                saw_request = true;
            }
            other => panic!("expected progress or transfer request, got {other:?}"),
        }
    }

    sender_transport.send(SenderMsg::FileListDone).await.unwrap();
    assert!(matches!(sender_transport.recv().await, Some(ReceiverMsg::RequestsDone)));
    sender_transport.send(SenderMsg::FileBegin { ndx }).await.unwrap();

    // Control-stream completion may overtake data. The session must stay alive until disk commit
    // reports the requested file's durable outcome.
    sender_transport.send(SenderMsg::TransferDone).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !session_handle.is_finished(),
        "TransferDone must not end a session with pending data"
    );

    sender_transport
        .send(SenderMsg::FileData {
            ndx,
            chunk: DataChunk {
                offset: 0,
                data: content.clone(),
            },
        })
        .await
        .unwrap();
    sender_transport
        .send(SenderMsg::EndOfFile { ndx, source_hash: None })
        .await
        .unwrap();

    assert!(matches!(sender_transport.recv().await, Some(ReceiverMsg::Success { ndx: completed }) if completed == ndx));
    tokio::time::timeout(Duration::from_secs(2), session_handle)
        .await
        .expect("session should finish after durable outcome")
        .unwrap()
        .unwrap();
    assert_eq!(fs::read(dest_dir.path().join("a.txt")).unwrap(), content);
}

#[tokio::test]
async fn session_with_no_requested_transfers_finishes_after_transfer_done() {
    let dest_dir = tempdir().unwrap();
    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let (_progress_tx, progress_rx) = mpsc::channel(1);
    let session = RemoteReceiverSession::new(
        dest_storage,
        session_config(),
        FeatureFlags::current(),
        u64::MAX,
        Arc::new(ReceiverProgress::new()),
    );
    let session_handle = tokio::spawn(async move { session.run(&receiver_transport, progress_rx).await });

    sender_transport.send(SenderMsg::FileListDone).await.unwrap();
    assert!(matches!(sender_transport.recv().await, Some(ReceiverMsg::RequestsDone)));
    sender_transport.send(SenderMsg::TransferDone).await.unwrap();

    tokio::time::timeout(Duration::from_secs(2), session_handle)
        .await
        .expect("empty session should finish after TransferDone")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn session_creates_directory_and_symlink_and_acknowledges_both() {
    let src = tempdir().unwrap();
    let dest = tempdir().unwrap();
    let directory_path = PathBuf::from("sub");
    let link_path = PathBuf::from("link.txt");
    let target = PathBuf::from("target.txt");
    fs::create_dir(src.path().join(&directory_path)).unwrap();
    fs::set_permissions(src.path().join(&directory_path), fs::Permissions::from_mode(0o755)).unwrap();
    symlink(&target, src.path().join(&link_path)).unwrap();

    let source = create_storage(src.path().to_str().unwrap(), None, false).await.unwrap();
    let directory = Arc::new(observe_path(source.storage(), &directory_path).await.unwrap());
    let link = Arc::new(observe_path(source.storage(), &link_path).await.unwrap());
    let destination = Arc::new(create_storage(dest.path().to_str().unwrap(), None, true).await.unwrap());
    let (sender, receiver) = create_in_process_pair();
    let (_progress_tx, progress_rx) = mpsc::channel(1);
    let session = RemoteReceiverSession::new(
        destination,
        session_config(),
        FeatureFlags::current(),
        u64::MAX,
        Arc::new(ReceiverProgress::new()),
    );

    let ndx = 7;
    for message in [
        SenderMsg::CreateDir { entry: directory },
        SenderMsg::FilePage(DirPageResult {
            dir_path: String::new(),
            ndx_start: ndx,
            files: vec![NdxEntry {
                ndx,
                entry: link.clone().into(),
            }],
            subdirs: Vec::new(),
            gap_ndx: ndx + 1,
        }),
        SenderMsg::FileListDone,
        SenderMsg::CreateSymlink {
            entry: link,
            target: target.clone(),
        },
        SenderMsg::TransferDone,
    ] {
        sender.send(message).await.unwrap();
    }
    tokio::time::timeout(Duration::from_secs(2), session.run(&receiver, progress_rx))
        .await
        .unwrap()
        .unwrap();
    receiver.close().await.unwrap();

    assert!(matches!(sender.recv().await, Some(ReceiverMsg::EntrySuccess { entry })
        if entry.get_relative_path() == directory_path));
    assert!(
        matches!(sender.recv().await, Some(ReceiverMsg::TransferRequest { ndx: requested, decision: TransferDecision::FullTransfer })
        if requested == ndx)
    );
    assert!(matches!(sender.recv().await, Some(ReceiverMsg::RequestsDone)));
    assert!(matches!(sender.recv().await, Some(ReceiverMsg::EntrySuccess { entry })
        if entry.get_relative_path() == link_path));

    let directory_metadata = fs::metadata(dest.path().join(directory_path)).unwrap();
    assert!(directory_metadata.is_dir());
    assert_eq!(directory_metadata.permissions().mode() & 0o777, 0o755);
    let link = dest.path().join(link_path);
    let metadata = fs::symlink_metadata(&link).unwrap();
    assert!(metadata.file_type().is_symlink());
    let owner = fs::metadata(dest.path()).unwrap();
    assert_eq!((metadata.uid(), metadata.gid()), (owner.uid(), owner.gid()));
    assert_eq!(fs::read_link(link).unwrap(), target);
}

#[tokio::test]
async fn metadata_only_failure_reports_error_without_success_confirmation() {
    let source_root = tempdir().unwrap();
    let target_root = tempdir().unwrap();
    fs::write(source_root.path().join("missing"), b"source").unwrap();
    let source = create_storage(source_root.path().to_str().unwrap(), None, false)
        .await
        .unwrap();
    let target = create_storage(target_root.path().to_str().unwrap(), None, true)
        .await
        .unwrap();
    let entry = Arc::new(
        observe_path(source.storage(), std::path::Path::new("missing"))
            .await
            .unwrap(),
    )
    .into();
    let (sender, receiver) = create_in_process_pair();
    let progress = ReceiverProgress::new();
    let mut state = RemoteSessionState::default();
    assert!(
        state
            .handle_base_classification(&receiver, &target, &progress, 0, &entry, TransferDecision::MetadataOnly)
            .await
    );
    assert!(matches!(sender.recv().await, Some(ReceiverMsg::EntryError { .. })));
    assert_eq!(progress.metadata_only.load(Ordering::Relaxed), 0);
    assert_eq!(state.counts(), (0, 0));
    assert!(!target_root.path().join("missing").exists());
}

#[tokio::test]
async fn mixed_page_base_classifications_share_session_state_and_observable_outputs() {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    fs::write(src_dir.path().join("full.txt"), b"new").unwrap();
    fs::write(src_dir.path().join("meta.txt"), b"same meta content").unwrap();
    fs::write(src_dir.path().join("skip.txt"), b"same skip content").unwrap();
    fs::write(dest_dir.path().join("meta.txt"), b"same meta content").unwrap();
    fs::write(dest_dir.path().join("skip.txt"), b"same skip content").unwrap();
    fs::set_permissions(dest_dir.path().join("meta.txt"), fs::Permissions::from_mode(0o600)).unwrap();

    let src_storage = create_storage(src_dir.path().to_str().unwrap(), None, false)
        .await
        .unwrap();
    let walk = directory_pages(
        &src_storage,
        WalkOptions {
            concurrency: 4,
            ..Default::default()
        },
    )
    .unwrap();
    let page = match walk.recv().await.ok() {
        Some(NdxEvent::Page(page)) => page,
        other => panic!("expected mixed file page, got {other:?}"),
    };
    assert_eq!(page.files.len(), 3);

    let dest_storage = create_storage(dest_dir.path().to_str().unwrap(), None, true)
        .await
        .unwrap();
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let progress = ReceiverProgress::new();
    let mut state = RemoteSessionState::default();
    state.ingest_page(&page);

    for indexed in &page.files {
        let decision = match indexed.entry.get_name() {
            "full.txt" => TransferDecision::FullTransfer,
            "meta.txt" => TransferDecision::MetadataOnly,
            "skip.txt" => TransferDecision::Skip,
            other => panic!("unexpected entry {other}"),
        };
        assert!(
            state
                .handle_base_classification(
                    &receiver_transport,
                    &dest_storage,
                    &progress,
                    indexed.ndx,
                    &indexed.entry,
                    decision,
                )
                .await
        );
    }

    let mut saw_full = false;
    let mut saw_metadata = false;
    let mut saw_skip = false;
    for _ in 0..3 {
        match sender_transport.recv().await {
            Some(ReceiverMsg::TransferRequest {
                decision: TransferDecision::FullTransfer,
                ..
            }) => saw_full = true,
            Some(ReceiverMsg::ClassifiedObservation {
                decision: TransferDecision::MetadataOnly,
                ..
            }) => saw_metadata = true,
            Some(ReceiverMsg::ClassifiedObservation {
                decision: TransferDecision::Skip,
                ..
            }) => saw_skip = true,
            other => panic!("unexpected base classification output: {other:?}"),
        }
    }

    assert!(saw_full && saw_metadata && saw_skip);
    assert_eq!(state.indexed_len(), 3);
    assert_eq!(state.counts(), (0, 1));
    assert_eq!(progress.metadata_only.load(Ordering::Relaxed), 1);
    assert_eq!(progress.files_skipped.load(Ordering::Relaxed), 1);
    assert_eq!(
        fs::metadata(dest_dir.path().join("meta.txt"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o644
    );
    assert_eq!(
        fs::read(dest_dir.path().join("skip.txt")).unwrap(),
        b"same skip content"
    );
}

#[tokio::test]
async fn delta_basis_read_failure_falls_back_to_full_request() {
    let src_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    fs::write(src_dir.path().join("changed.txt"), b"changed content").unwrap();
    let src_storage = create_storage(src_dir.path().to_str().unwrap(), None, false)
        .await
        .unwrap();
    let walk = directory_pages(
        &src_storage,
        WalkOptions {
            concurrency: 4,
            ..Default::default()
        },
    )
    .unwrap();
    let page = match walk.recv().await.ok() {
        Some(NdxEvent::Page(page)) => page,
        other => panic!("expected changed file page, got {other:?}"),
    };
    let indexed = &page.files[0];
    let dest_storage = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let mut state = RemoteSessionState::default();

    assert!(
        state
            .handle_delta_classification(
                &receiver_transport,
                &dest_storage,
                &FeatureFlags::current(),
                u64::MAX,
                indexed.ndx,
                &indexed.entry,
                TransferDecision::DeltaTransfer,
            )
            .await
    );
    assert!(matches!(
        sender_transport.recv().await,
        Some(ReceiverMsg::TransferRequest {
            ndx,
            decision: TransferDecision::DeltaTransfer,
        }) if ndx == indexed.ndx
    ));
    assert_eq!(state.counts(), (0, 1));
}

#[tokio::test]
async fn unsafe_subdirectory_is_rejected_before_storage_mutation() {
    let dest_dir = tempdir().unwrap();
    let dest_storage = create_storage(dest_dir.path().to_str().unwrap(), None, true)
        .await
        .unwrap();
    let escape_name = format!("terrasync-unsafe-{}", std::process::id());
    let escape_path = PathBuf::from("..").join(&escape_name);
    let page = DirPageResult {
        dir_path: String::new(),
        ndx_start: 0,
        files: vec![],
        subdirs: vec![NdxEntry {
            ndx: 0,
            entry: nas_entry(&escape_name, escape_path, true).into(),
        }],
        gap_ndx: -1,
    };
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let mut state = RemoteSessionState::default();
    let mut dest_index = DestIndex::new();

    state
        .handle_directory_lifecycle(&receiver_transport, &dest_storage, &page, &mut dest_index, false)
        .await
        .unwrap();

    assert!(matches!(
        sender_transport.recv().await,
        Some(ReceiverMsg::EntryError { .. })
    ));
    assert!(!dest_dir.path().parent().unwrap().join(escape_name).exists());
}

#[tokio::test]
async fn orphan_part_file_is_preserved_when_target_deletion_is_enabled() {
    let dest_dir = tempdir().unwrap();
    let part_name = "keep.txt.terrasync-part";
    fs::write(dest_dir.path().join(part_name), b"partial").unwrap();
    let dest_storage = create_storage(dest_dir.path().to_str().unwrap(), None, true)
        .await
        .unwrap();
    let page = DirPageResult {
        dir_path: String::new(),
        ndx_start: 0,
        files: vec![],
        subdirs: vec![],
        gap_ndx: -1,
    };
    let (_sender_transport, receiver_transport) = create_in_process_pair();
    let mut state = RemoteSessionState::default();
    let mut dest_index = DestIndex::new();
    dest_index.insert(nas_entry(part_name, PathBuf::from(part_name), false));

    state
        .handle_directory_lifecycle(&receiver_transport, &dest_storage, &page, &mut dest_index, true)
        .await
        .unwrap();

    assert!(dest_dir.path().join(part_name).exists());
}

#[tokio::test]
async fn full_state_routes_valid_sequence_and_rejects_malformed_order() {
    let entry = nas_entry("file.txt", PathBuf::from("file.txt"), false);
    let (dc_tx, mut dc_rx) = mpsc::channel(8);
    let mut state = RemoteSessionState::default();

    assert!(
        !state
            .push_full_chunk(
                &dc_tx,
                1,
                DataChunk {
                    offset: 0,
                    data: Bytes::from_static(b"invalid"),
                },
            )
            .await
    );
    assert!(dc_rx.try_recv().is_err());

    assert!(state.begin_full(&dc_tx, 7, entry.clone().into()).await);
    assert!(matches!(
        dc_rx.recv().await,
        Some(DiskCommitMsg::FileBegin { ndx: 7, .. })
    ));
    assert!(!state.begin_full(&dc_tx, 8, entry.clone().into()).await);
    assert!(dc_rx.try_recv().is_err());

    assert!(
        state
            .push_full_chunk(
                &dc_tx,
                7,
                DataChunk {
                    offset: 0,
                    data: Bytes::from_static(b"valid"),
                },
            )
            .await
    );
    assert!(matches!(dc_rx.recv().await, Some(DiskCommitMsg::FileChunk { .. })));
    assert!(state.commit_full(&dc_tx, 7, &entry, &None).await);
    assert!(matches!(
        dc_rx.recv().await,
        Some(DiskCommitMsg::FileCommit { ndx: 7, .. })
    ));
    assert!(!state.commit_full(&dc_tx, 7, &entry, &None).await);

    state.abort_active_file(&dc_tx).await;
    assert!(matches!(dc_rx.recv().await, Some(DiskCommitMsg::AbortFile)));
}

#[tokio::test]
async fn delta_state_routes_tokens_and_rejects_interleaved_indexes() {
    let entry = nas_entry("file.txt", PathBuf::from("file.txt"), false);
    let other = nas_entry("other.txt", PathBuf::from("other.txt"), false);
    let (dc_tx, mut dc_rx) = mpsc::channel(8);
    let mut state = RemoteSessionState::default();

    assert!(state.push_delta_match(&dc_tx, 7, &entry, 3).await);
    assert!(matches!(
        dc_rx.recv().await,
        Some(DiskCommitMsg::DeltaBegin { ndx: 7, .. })
    ));
    assert!(matches!(
        dc_rx.recv().await,
        Some(DiskCommitMsg::DeltaMatch { block_index: 3, .. })
    ));

    assert!(
        !state
            .push_delta_data(&dc_tx, 8, &other, Bytes::from_static(b"interleaved"))
            .await
    );
    assert!(dc_rx.try_recv().is_err());

    assert!(state.commit_delta(&dc_tx, 7, &entry, &None).await);
    assert!(matches!(
        dc_rx.recv().await,
        Some(DiskCommitMsg::DeltaCommit { ndx: 7, .. })
    ));
}

#[tokio::test]
async fn delta_state_lazily_begins_zero_token_commit() {
    let entry = nas_entry("empty.txt", PathBuf::from("empty.txt"), false);
    let (dc_tx, mut dc_rx) = mpsc::channel(8);
    let mut state = RemoteSessionState::default();

    assert!(state.commit_delta(&dc_tx, 9, &entry, &None).await);
    assert!(matches!(
        dc_rx.recv().await,
        Some(DiskCommitMsg::DeltaBegin { ndx: 9, .. })
    ));
    assert!(matches!(
        dc_rx.recv().await,
        Some(DiskCommitMsg::DeltaCommit { ndx: 9, .. })
    ));

    assert!(state.begin_full(&dc_tx, 10, entry.clone().into()).await);
    assert!(matches!(dc_rx.recv().await, Some(DiskCommitMsg::FileBegin { .. })));
    assert!(
        !state
            .push_delta_data(&dc_tx, 10, &entry, Bytes::from_static(b"invalid"))
            .await
    );
    assert!(dc_rx.try_recv().is_err());
}

#[tokio::test]
async fn accepted_delta_literal_uses_the_same_credit_transition_as_full_data() {
    let entry = nas_entry("delta.txt", PathBuf::from("delta.txt"), false);
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let (dc_tx, mut dc_rx) = mpsc::channel(2);
    let mut state = RemoteSessionState::default();
    state.credit = ReceiverCreditState::new(4).unwrap();

    assert!(
        state
            .accept_delta_data(&receiver_transport, &dc_tx, 7, &entry, Bytes::from_static(b"ab"),)
            .await
            .unwrap()
    );
    assert!(matches!(
        dc_rx.recv().await,
        Some(DiskCommitMsg::DeltaBegin { ndx: 7, .. })
    ));
    assert!(matches!(dc_rx.recv().await, Some(DiskCommitMsg::DeltaData { .. })));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), sender_transport.recv())
            .await
            .is_err(),
        "flow-control grants must not escape the in-process adapter"
    );
}

#[tokio::test]
async fn failed_full_chunk_enqueue_returns_no_credit() {
    let entry = nas_entry("file.txt", PathBuf::from("file.txt"), false);
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let (dc_tx, mut dc_rx) = mpsc::channel(1);
    let mut state = RemoteSessionState::default();
    state.credit = ReceiverCreditState::new(2).unwrap();
    assert!(state.begin_full(&dc_tx, 1, entry.clone().into()).await);
    assert!(matches!(dc_rx.recv().await, Some(DiskCommitMsg::FileBegin { .. })));
    drop(dc_rx);

    assert!(
        !state
            .accept_full_chunk(
                &receiver_transport,
                &dc_tx,
                1,
                DataChunk {
                    offset: 0,
                    data: Bytes::from_static(b"ab"),
                },
            )
            .await
            .unwrap()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(20), sender_transport.recv())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn slow_bounded_sink_stops_accepting_additional_payloads_until_capacity_returns() {
    let entry = nas_entry("slow.bin", PathBuf::from("slow.bin"), false);
    let (_sender_transport, receiver_transport) = create_in_process_pair();
    let (dc_tx, mut dc_rx) = mpsc::channel(1);
    let mut state = RemoteSessionState::default();
    assert!(state.begin_full(&dc_tx, 1, entry.clone().into()).await);
    assert!(matches!(dc_rx.recv().await, Some(DiskCommitMsg::FileBegin { .. })));

    assert!(
        state
            .accept_full_chunk(
                &receiver_transport,
                &dc_tx,
                1,
                DataChunk {
                    offset: 0,
                    data: Bytes::from_static(b"a"),
                },
            )
            .await
            .unwrap()
    );

    let blocked = tokio::spawn(async move {
        state
            .accept_full_chunk(
                &receiver_transport,
                &dc_tx,
                1,
                DataChunk {
                    offset: 1,
                    data: Bytes::from_static(b"b"),
                },
            )
            .await
    });
    tokio::task::yield_now().await;
    assert!(
        !blocked.is_finished(),
        "a full bounded sink must stop accepting additional payloads"
    );

    assert!(matches!(dc_rx.recv().await, Some(DiskCommitMsg::FileChunk { .. })));
    assert!(
        tokio::time::timeout(Duration::from_secs(1), blocked)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    );
    assert!(matches!(dc_rx.recv().await, Some(DiskCommitMsg::FileChunk { .. })));
}

#[tokio::test]
async fn file_outcomes_apply_one_retry_then_one_terminal_result() {
    let (sender_transport, receiver_transport) = create_in_process_pair();
    let progress = ReceiverProgress::default();
    let mut state = RemoteSessionState::default();

    assert!(
        !state
            .handle_file_outcome(&receiver_transport, &progress, 7, FileOutcome::HashMismatch)
            .await
    );
    assert!(matches!(
        sender_transport.recv().await,
        Some(ReceiverMsg::Redo { ndx: 7 })
    ));
    assert_eq!(state.counts(), (0, 0));

    assert!(
        !state
            .handle_file_outcome(&receiver_transport, &progress, 7, FileOutcome::SizeMismatch)
            .await
    );
    assert!(matches!(
        sender_transport.recv().await,
        Some(ReceiverMsg::Error { ndx: 7, .. })
    ));
    assert_eq!(state.counts(), (1, 0));
    assert_eq!(progress.error_count.load(Ordering::Relaxed), 1);

    assert!(
        !state
            .handle_file_outcome(
                &receiver_transport,
                &progress,
                8,
                FileOutcome::HardError("storage".into()),
            )
            .await
    );
    assert!(matches!(
        sender_transport.recv().await,
        Some(ReceiverMsg::Error { ndx: 8, .. })
    ));
    assert!(!state.attempts.contains_key(&8));
}

#[tokio::test]
async fn source_failure_before_file_begin_drops_late_data_stream() {
    let (dc_tx, mut dc_rx) = mpsc::channel(4);
    let mut state = RemoteSessionState::default();
    let ndx = 7;
    state.ledger.record_request();

    // QUIC control stream may deliver EntryError before the data stream's FileBegin.
    assert!(!state.handle_source_failure(&dc_tx, Some(ndx)).await);
    assert_eq!(state.counts(), (1, 1));
    assert!(
        dc_rx.try_recv().is_err(),
        "idle source failure must not enqueue a stray abort"
    );

    let entry = nas_entry("late.bin", PathBuf::from("late.bin"), false);
    assert!(!state.begin_full(&dc_tx, ndx, entry.clone().into()).await);
    assert!(!state.commit_delta(&dc_tx, ndx, &entry, &None).await);
    assert!(
        dc_rx.try_recv().is_err(),
        "late data messages for a terminated ndx must be dropped"
    );

    assert!(state.observe_transfer_done());
}

#[tokio::test]
async fn finish_emits_terminal_snapshot_before_all_done() {
    let dest_dir = tempdir().unwrap();
    let dest = Arc::new(
        create_storage(dest_dir.path().to_str().unwrap(), None, true)
            .await
            .unwrap(),
    );
    let progress = Arc::new(ReceiverProgress::default());
    progress.files_transferred.store(3, Ordering::Relaxed);
    progress.error_count.store(1, Ordering::Relaxed);
    let session = RemoteReceiverSession::new(dest, session_config(), FeatureFlags::current(), u64::MAX, progress);
    let (sender_transport, receiver_transport) = create_in_process_pair();

    session.finish(&receiver_transport, std::time::Instant::now()).await;

    assert!(matches!(
        sender_transport.recv().await,
        Some(ReceiverMsg::Progress(ProgressSnapshot {
            files_transferred: 3,
            error_count: 1,
            ..
        }))
    ));
    assert!(matches!(sender_transport.recv().await, Some(ReceiverMsg::AllDone)));
}

#[tokio::test]
async fn destination_index_distinguishes_a_missing_directory_from_a_failed_listing() -> Result<()> {
    let root = tempfile::tempdir()?;
    tokio::fs::write(root.path().join("not-a-directory"), b"preserve").await?;
    let storage = create_storage_for_role(root.path().to_str().unwrap(), None, false, StorageRole::Destination).await?;
    assert!(read_destination_index(&storage, "not-a-directory").await.is_err());
    assert!(
        read_destination_index(&storage, "missing")
            .await?
            .orphaned_entries()
            .is_empty()
    );
    assert_eq!(tokio::fs::read(root.path().join("not-a-directory")).await?, b"preserve");
    Ok(())
}

#[tokio::test]
async fn failed_source_or_destination_enumeration_closes_the_session_without_success() -> Result<()> {
    for source_failure in [true, false] {
        let root = tempfile::tempdir()?;
        tokio::fs::write(root.path().join("not-a-directory"), b"preserve").await?;
        let storage = Arc::new(
            create_storage_for_role(root.path().to_str().unwrap(), None, false, StorageRole::Destination).await?,
        );
        let (sender, receiver) = create_in_process_pair();
        let message = if source_failure {
            SenderMsg::FileListError {
                path: "source".into(),
                reason: "forced source listing error".into(),
            }
        } else {
            SenderMsg::FilePage(DirPageResult {
                dir_path: "not-a-directory".into(),
                ndx_start: 0,
                files: Vec::new(),
                subdirs: Vec::new(),
                gap_ndx: -1,
            })
        };
        sender.send(message).await?;
        let config = SessionConfig {
            transfer_mode: TransferMode::Direct,
            src_path: "source".into(),
            qos: None,
            peak_qos_rate: 1.0,
            iops: None,
            enable_integrity_check: false,
            enable_acl: false,
            is_source_reserved: true,
            block_size: None,
            delete_target: true,
            delta_size_threshold: None,
        };
        let progress = Arc::new(ReceiverProgress::new());
        let (_progress_tx, progress_rx) = mpsc::channel(1);
        let session = RemoteReceiverSession::new(
            storage,
            config,
            FeatureFlags::current(),
            DEFAULT_DELTA_SIZE_THRESHOLD_BYTES,
            progress.clone(),
        );
        let result = tokio::time::timeout(Duration::from_secs(1), session.run(&receiver, progress_rx))
            .await
            .unwrap();
        assert!(result.is_err());
        assert_eq!(progress.error_count.load(Ordering::Relaxed), 1);
        assert!(
            tokio::time::timeout(Duration::from_secs(1), sender.recv())
                .await
                .unwrap()
                .is_none(),
            "failed enumeration must close the peer without success messages"
        );
        assert_eq!(tokio::fs::read(root.path().join("not-a-directory")).await?, b"preserve");
    }
    Ok(())
}

#[test]
fn validate_relative_path_accepts_normal_paths() {
    assert!(validate_relative_path(Path::new("a.txt")).is_ok());
    assert!(validate_relative_path(Path::new("sub/deeper/b.bin")).is_ok());
    assert!(validate_relative_path(Path::new("")).is_ok());
}

#[test]
fn validate_relative_path_rejects_parent_dir_escape() {
    assert!(validate_relative_path(Path::new("../etc/passwd")).is_err());
    assert!(validate_relative_path(Path::new("sub/../../escape")).is_err());
    assert!(validate_relative_path(Path::new("..")).is_err());
}

#[test]
fn validate_relative_path_rejects_absolute_path() {
    assert!(validate_relative_path(Path::new("/etc/passwd")).is_err());
}

// ── resolve_delta_size_threshold：delta size 门槛解析（issue #54 阶段 0） ──

#[test]
fn resolve_delta_size_threshold_none_uses_default_512mib() {
    let threshold = resolve_delta_size_threshold(&None).unwrap();
    assert_eq!(threshold, 512 * 1024 * 1024);
}

#[test]
fn resolve_delta_size_threshold_parses_valid_override() {
    let threshold = resolve_delta_size_threshold(&Some("1MiB".to_string())).unwrap();
    assert_eq!(threshold, 1024 * 1024);
}

#[test]
fn resolve_delta_size_threshold_rejects_invalid_format() {
    assert!(resolve_delta_size_threshold(&Some("not-a-size".to_string())).is_err());
}
