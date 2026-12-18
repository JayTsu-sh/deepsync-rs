use crate::error::AppError;
#[cfg(feature = "remote")]
use rustls::crypto::ring::default_provider;
#[cfg(feature = "remote")]
use rustls::pki_types::CertificateDer;
use tokio::sync::Mutex;
use tokio::{fs, time};
use transport::error::Result as TransportResult;
use transport::message::{
    RemoteStageDisposition, RemoteTransferFailure, RemoteTransferPhase, RemoteTransferSide, SourceQosSnapshot,
};
#[cfg(feature = "remote")]
use transport::quic::receiver::local_addr;

use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use data_mover::metadata::{
    AclTarget, ApplicationOutcome, MetadataPlanRequest, MetadataPolicies, MetadataTarget, OwnershipTarget,
    TimestampTargetCapability, ValueTarget, compile_metadata_plan,
};
use data_mover::model::{ObservedEntry, StoragePath};
use data_mover::storage::{
    BackendConfig, LocalBackendConfig, SourceQosGroup, SourceQosPolicy, Storage, connect_backend,
};
use data_mover::transfer::{TransferIdentity, TransferPolicy};
use tempfile::tempdir;
use tokio_util::sync::CancellationToken;
#[cfg(feature = "remote")]
use transport::message::{
    AdvertisedObservation, AdvertisementEvent, AdvertisementTerminal, HandshakeResult, ObservationPage,
    ProtocolHandshake,
};
use transport::message::{ReceiverMsg, RemoteSourceEvent, SenderMsg, SessionNdx};
use transport::prelude::create_in_process_pair_with_capacity;
#[cfg(feature = "remote")]
use transport::quic;
use transport::traits::ReceiverTransport;
#[cfg(feature = "remote")]
use transport::traits::SenderTransport;

use super::{
    RemoteExpertDestinationRequest, RemoteExpertSourceRequest, receive_remote_destination, serve_remote_source,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

struct ScriptedReceiver {
    incoming: Mutex<VecDeque<SenderMsg>>,
}

#[async_trait::async_trait]
impl ReceiverTransport for ScriptedReceiver {
    async fn closed(&self) {
        std::future::pending::<()>().await;
    }

    async fn recv(&self) -> Option<SenderMsg> {
        self.incoming.lock().await.pop_front()
    }

    async fn send(&self, _msg: ReceiverMsg) -> TransportResult<()> {
        Ok(())
    }

    async fn close(&self) -> TransportResult<()> {
        Ok(())
    }
}

async fn local_storage(root: &std::path::Path, _stable_id: &str) -> TestResult<Storage> {
    Ok(connect_backend(BackendConfig::Local(LocalBackendConfig {
        rename_context: None,
        read_chunk_bytes: None,
        write_chunk_bytes: None,
        root: root.to_path_buf(),

        read_concurrency: NonZeroUsize::new(2).ok_or("read concurrency")?,
        write_concurrency: NonZeroUsize::new(2).ok_or("write concurrency")?,
    }))
    .await?)
}

async fn observe(storage: &Storage, path: &str) -> TestResult<ObservedEntry> {
    let source = storage.read_source()?;
    let descriptor = source.describe(&StoragePath::new(path)?).await?;
    Ok(ObservedEntry::new(
        descriptor.path,
        descriptor.kind,
        descriptor.size,
        None,
        descriptor.source_identity,
    )?)
}

#[tokio::test]
async fn capacity_one_transport_streams_local_file_through_expert_halves() -> TestResult {
    let source_root = tempdir()?;
    let destination_root = tempdir()?;
    let payload = (0..(256 * 1024 + 7))
        .map(|index| (index % 251) as u8)
        .collect::<Vec<_>>();
    fs::write(source_root.path().join("payload.bin"), &payload).await?;
    let source = local_storage(source_root.path(), "remote-expert-source").await?;
    let destination = local_storage(destination_root.path(), "remote-expert-destination").await?;
    let observation = observe(&source, "payload.bin").await?;
    let metadata_plan = compile_metadata_plan(&MetadataPlanRequest {
        observations: observation.metadata(),
        target: MetadataTarget {
            acl: AclTarget::NotApplicable,
            xattrs: ValueTarget::NotApplicable,
            tags: ValueTarget::NotApplicable,
            ownership_mode: OwnershipTarget::NotApplicable,
            timestamps: TimestampTargetCapability::NotApplicable,
        },
        policies: MetadataPolicies::default(),
        principal_mapper: None,
    })?;
    let identity = TransferIdentity::from_label("remote-expert-capacity-one")?;
    let cancel = CancellationToken::new();
    let (sender_transport, receiver_transport) = create_in_process_pair_with_capacity(1);

    let source_task = tokio::spawn(serve_remote_source(
        Arc::new(sender_transport),
        RemoteExpertSourceRequest::new(
            SessionNdx(4),
            identity.clone(),
            source,
            observation.clone(),
            cancel.clone(),
        )
        .with_source_qos(SourceQosGroup::new(SourceQosPolicy::new(None, 32 * 1024, None)?)),
    ));
    let destination_task = tokio::spawn(receive_remote_destination(
        Arc::new(receiver_transport),
        RemoteExpertDestinationRequest::new(
            SessionNdx(4),
            identity,
            observation,
            destination,
            StoragePath::new("copied.bin")?,
            cancel,
        )
        .with_transfer_policy(TransferPolicy::AtomicReplace)
        .with_metadata_plan(metadata_plan),
    ));

    let source_report = source_task.await??;
    let destination_outcome = destination_task.await??;
    assert_eq!(source_report.transferred_bytes, payload.len() as u64);
    assert_eq!(
        source_report.source_qos.client_streamed_shaped_bytes,
        payload.len() as u64
    );
    assert!(source_report.source_qos.source_read_operations > 1);
    assert_eq!(destination_outcome.transferred_bytes, payload.len() as u64);
    assert_eq!(destination_outcome.source_qos, source_report.source_qos);
    assert!(destination_outcome.metadata.as_ref().is_some_and(|report| {
        report
            .outcomes()
            .iter()
            .all(|item| item.outcome == ApplicationOutcome::OmittedByPolicy)
    }));
    assert_eq!(destination_outcome.blake3, Some(*blake3::hash(&payload).as_bytes()));
    assert_eq!(fs::read(destination_root.path().join("copied.bin")).await?, payload);
    Ok(())
}

#[tokio::test]
async fn source_change_fails_both_processes_without_waiting_for_payload() -> TestResult {
    let source_root = tempdir()?;
    let destination_root = tempdir()?;
    fs::write(source_root.path().join("changed.bin"), b"advertised").await?;
    let source = local_storage(source_root.path(), "remote-changed-source").await?;
    let destination = local_storage(destination_root.path(), "remote-changed-destination").await?;
    let observation = observe(&source, "changed.bin").await?;
    fs::write(source_root.path().join("changed.bin"), b"changed-after-advertisement").await?;
    let identity = TransferIdentity::from_label("remote-source-changed")?;

    let cancel = CancellationToken::new();
    let (sender_transport, receiver_transport) = create_in_process_pair_with_capacity(1);
    let mut source_task = tokio::spawn(serve_remote_source(
        Arc::new(sender_transport),
        RemoteExpertSourceRequest::new(
            SessionNdx(8),
            identity.clone(),
            source,
            observation.clone(),
            cancel.clone(),
        ),
    ));
    let mut destination_task = tokio::spawn(receive_remote_destination(
        Arc::new(receiver_transport),
        RemoteExpertDestinationRequest::new(
            SessionNdx(8),
            identity,
            observation,
            destination,
            StoragePath::new("must-not-exist.bin")?,
            cancel,
        )
        .with_transfer_policy(TransferPolicy::AtomicReplace),
    ));

    let completed = time::timeout(Duration::from_secs(2), async {
        let source_result = (&mut source_task).await;
        let destination_result = (&mut destination_task).await;
        (source_result, destination_result)
    })
    .await;
    let Ok((source_result, destination_result)) = completed else {
        source_task.abort();
        destination_task.abort();
        panic!("source failure did not terminate both remote halves")
    };
    assert!(source_result?.is_err());
    assert!(matches!(
        destination_result?,
        Err(AppError::RemoteExpertPeerFailure { ndx: 8, .. })
    ));
    assert!(!destination_root.path().join("must-not-exist.bin").exists());
    Ok(())
}

#[tokio::test]
async fn cancellation_is_a_typed_peer_terminal_and_never_publishes() -> TestResult {
    let source_root = tempdir()?;
    let destination_root = tempdir()?;
    fs::write(source_root.path().join("cancelled.bin"), vec![1; 128 * 1024]).await?;
    let source = local_storage(source_root.path(), "remote-cancel-source").await?;
    let destination = local_storage(destination_root.path(), "remote-cancel-destination").await?;
    let observation = observe(&source, "cancelled.bin").await?;
    let identity = TransferIdentity::from_label("remote-cancelled")?;

    let cancel = CancellationToken::new();
    cancel.cancel();
    let (sender_transport, receiver_transport) = create_in_process_pair_with_capacity(1);
    let source_task = tokio::spawn(serve_remote_source(
        Arc::new(sender_transport),
        RemoteExpertSourceRequest::new(
            SessionNdx(12),
            identity.clone(),
            source,
            observation.clone(),
            cancel.clone(),
        ),
    ));
    let destination_task = tokio::spawn(receive_remote_destination(
        Arc::new(receiver_transport),
        RemoteExpertDestinationRequest::new(
            SessionNdx(12),
            identity,
            observation,
            destination,
            StoragePath::new("cancelled-output.bin")?,
            cancel,
        )
        .with_transfer_policy(TransferPolicy::AtomicReplace),
    ));

    let (source_result, destination_result) = time::timeout(Duration::from_secs(2), async {
        tokio::join!(source_task, destination_task)
    })
    .await?;
    assert!(source_result?.is_err());
    assert!(matches!(
        destination_result?,
        Err(AppError::RemoteExpertPeerCancelled { ndx: 12 })
    ));
    assert!(!destination_root.path().join("cancelled-output.bin").exists());
    Ok(())
}

#[tokio::test]
async fn checkpointed_remote_transfer_publishes_without_application_recovery_state() -> TestResult {
    let source_root = tempdir()?;
    let destination_root = tempdir()?;
    let payload = vec![0x6d; 192 * 1024 + 3];
    fs::write(source_root.path().join("recoverable.bin"), &payload).await?;
    let source = local_storage(source_root.path(), "remote-recovery-source").await?;
    let destination = local_storage(destination_root.path(), "remote-recovery-destination").await?;
    let observation = observe(&source, "recoverable.bin").await?;
    let identity = TransferIdentity::from_label("remote-recovery")?;

    let cancel = CancellationToken::new();
    let (sender_transport, receiver_transport) = create_in_process_pair_with_capacity(1);

    let source_task = tokio::spawn(serve_remote_source(
        Arc::new(sender_transport),
        RemoteExpertSourceRequest::new(
            SessionNdx(16),
            identity.clone(),
            source,
            observation.clone(),
            cancel.clone(),
        ),
    ));
    let destination_task = tokio::spawn(receive_remote_destination(
        Arc::new(receiver_transport),
        RemoteExpertDestinationRequest::new(
            SessionNdx(16),
            identity,
            observation,
            destination,
            StoragePath::new("recovered.bin")?,
            cancel,
        )
        .with_transfer_policy(TransferPolicy::Checkpointed),
    ));
    let (source_result, destination_result) = tokio::join!(source_task, destination_task);
    source_result??;
    destination_result??;

    assert_eq!(fs::read(destination_root.path().join("recovered.bin")).await?, payload);
    Ok(())
}

#[tokio::test]
async fn mid_payload_peer_failure_retains_recoverable_destination_stage() -> TestResult {
    let source_root = tempdir()?;
    let destination_root = tempdir()?;
    let payload = vec![0x55; 128 * 1024 + 1];
    fs::write(source_root.path().join("interrupted.bin"), &payload).await?;
    let source = local_storage(source_root.path(), "remote-interrupted-source").await?;
    let destination = local_storage(destination_root.path(), "remote-interrupted-destination").await?;
    let observation = observe(&source, "interrupted.bin").await?;
    let peer_failure = RemoteTransferFailure {
        phase: RemoteTransferPhase::Transfer,
        side: RemoteTransferSide::Source,
        stage: RemoteStageDisposition::None,
        final_destination_changed: false,
        source_qos: SourceQosSnapshot::default(),
        diagnostic: "injected source read failure".to_string(),
    };
    let transport: Arc<dyn ReceiverTransport> = Arc::new(ScriptedReceiver {
        incoming: Mutex::new(VecDeque::from([
            SenderMsg::RemoteSource(RemoteSourceEvent::Offer {
                ndx: SessionNdx(22),
                source_size: payload.len() as u64,
                maximum_chunk_bytes: 64 * 1024,
                identity_key: *observation.identity_key().as_bytes(),
            }),
            SenderMsg::RemoteSource(RemoteSourceEvent::Payload {
                ndx: SessionNdx(22),
                offset: 0,
                data: Bytes::copy_from_slice(&payload[..64 * 1024]),
            }),
            SenderMsg::RemoteSource(RemoteSourceEvent::Failed {
                ndx: SessionNdx(22),
                failure: peer_failure,
            }),
        ])),
    });

    let result = receive_remote_destination(
        transport,
        RemoteExpertDestinationRequest::new(
            SessionNdx(22),
            TransferIdentity::from_label("remote-interrupted")?,
            observation,
            destination,
            StoragePath::new("interrupted-output.bin")?,
            CancellationToken::new(),
        )
        .with_transfer_policy(TransferPolicy::Checkpointed),
    )
    .await;
    let Err(AppError::RemoteExpertPayloadInterrupted { peer, destination, .. }) = result else {
        panic!("mid-payload failure must retain both peer and destination errors")
    };
    assert!(matches!(*peer, AppError::RemoteExpertPeerFailure { .. }));
    assert!(destination.has_recoverable_stage());
    assert!(!destination_root.path().join("interrupted-output.bin").exists());
    Ok(())
}

#[tokio::test]
#[cfg(feature = "remote")]
async fn real_quic_runs_the_same_local_expert_state_machine() -> TestResult {
    let _ = default_provider().install_default();
    let source_root = tempdir()?;
    let destination_root = tempdir()?;
    let payload = vec![0x3c; 160 * 1024 + 11];
    fs::write(source_root.path().join("quic.bin"), &payload).await?;
    let source = local_storage(source_root.path(), "remote-quic-source").await?;
    let destination = local_storage(destination_root.path(), "remote-quic-destination").await?;
    let observation = observe(&source, "quic.bin").await?;
    let snapshot = observation.encode_snapshot().as_bytes().to_vec();
    let identity = TransferIdentity::from_label("remote-real-quic")?;

    let cancel = CancellationToken::new();

    let (endpoint, cert) = quic::bind("[::1]:0".parse()?)?;
    let address = local_addr(&endpoint)?;
    let accept = tokio::spawn(async move { quic::accept_connection(&endpoint, Duration::from_secs(5)).await });
    let sender = quic::connect(address, "localhost", Some(CertificateDer::from(cert))).await?;
    sender.send(SenderMsg::Handshake(ProtocolHandshake::current())).await?;
    let receiver = accept.await??;
    let Some(SenderMsg::Handshake(remote_handshake)) = receiver.recv().await else {
        return Err("missing QUIC handshake".into());
    };
    receiver
        .send(ReceiverMsg::HandshakeAck(
            ProtocolHandshake::current().negotiate(&remote_handshake),
        ))
        .await?;
    assert!(matches!(
        sender.recv().await,
        Some(ReceiverMsg::HandshakeAck(HandshakeResult::Accepted { .. }))
    ));
    sender
        .send(SenderMsg::Advertisement(AdvertisementEvent::Page(ObservationPage {
            sequence: 0,
            entries: vec![AdvertisedObservation {
                ndx: SessionNdx(20),
                snapshot,
            }],
        })))
        .await?;
    sender
        .send(SenderMsg::Advertisement(AdvertisementEvent::Terminal(
            AdvertisementTerminal::Completed {
                observed_entries: 1,
                entry_failures: 0,
            },
        )))
        .await?;
    assert!(matches!(
        receiver.recv().await,
        Some(SenderMsg::Advertisement(AdvertisementEvent::Page(_)))
    ));
    assert!(matches!(
        receiver.recv().await,
        Some(SenderMsg::Advertisement(AdvertisementEvent::Terminal(
            AdvertisementTerminal::Completed { .. }
        )))
    ));

    let sender: Arc<dyn SenderTransport> = Arc::new(sender);
    let receiver: Arc<dyn ReceiverTransport> = Arc::new(receiver);
    let source_task = tokio::spawn(serve_remote_source(
        Arc::clone(&sender),
        RemoteExpertSourceRequest::new(
            SessionNdx(20),
            identity.clone(),
            source,
            observation.clone(),
            cancel.clone(),
        ),
    ));
    let destination_task = tokio::spawn(receive_remote_destination(
        Arc::clone(&receiver),
        RemoteExpertDestinationRequest::new(
            SessionNdx(20),
            identity,
            observation,
            destination,
            StoragePath::new("quic-output.bin")?,
            cancel,
        )
        .with_transfer_policy(TransferPolicy::AtomicReplace),
    ));
    source_task.await??;
    destination_task.await??;
    assert_eq!(
        fs::read(destination_root.path().join("quic-output.bin")).await?,
        payload
    );
    sender.close().await?;
    receiver.close().await?;
    Ok(())
}
