//! 远端 expert 传输编排。

use std::sync::Arc;

use bytes::Bytes;
use data_mover::metadata::MetadataPlan;
use data_mover::model::{EntryIdentityKey, ObservedEntry, StoragePath};
use data_mover::storage::{ByteStream, SourceQosGroup, SourceQosStats, Storage, StorageRoleFailure};
use data_mover::transfer::{
    ExpertDestinationRequest, ExpertDestinationSession, ExpertSourceEvidence, ExpertSourceRequest, ExpertSourceSession,
    TransferFailure, TransferIdentity, TransferOutcome, TransferPhase, TransferPolicy, TransferSide,
};
use futures::stream;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use transport::flow_control::{DEFAULT_CREDIT_WINDOW_BYTES, ReceiverCreditState, payload_credit_cost};
use transport::message::{
    ReceiverMsg, RemoteDestinationEvent, RemoteSourceEvent, RemoteStageDisposition, RemoteTransferFailure,
    RemoteTransferPhase, RemoteTransferSide, RemoteTransferTerminal, SenderMsg, SessionNdx, SourceQosSnapshot,
};
use transport::traits::{ReceiverTransport, SenderTransport};

use crate::error::{AppError, Result};

/// 源进程处理一个已选广告观察所需的输入。
pub struct RemoteExpertSourceRequest {
    ndx: SessionNdx,
    source: Storage,
    observation: ObservedEntry,

    cancel: CancellationToken,
    source_qos: Option<SourceQosGroup>,
}

impl RemoteExpertSourceRequest {
    #[must_use]
    pub fn new(
        ndx: SessionNdx, _identity: TransferIdentity, source: Storage, observation: ObservedEntry,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            ndx,
            source,
            observation,

            cancel,
            source_qos: None,
        }
    }

    #[must_use]
    pub fn with_source_qos(mut self, source_qos: SourceQosGroup) -> Self {
        self.source_qos = Some(source_qos);
        self
    }
}

/// 目标进程处理一个已选广告观察所需的输入。
pub struct RemoteExpertDestinationRequest {
    ndx: SessionNdx,
    identity: TransferIdentity,
    observation: ObservedEntry,
    destination: Storage,
    final_path: StoragePath,

    cancel: CancellationToken,

    transfer_policy: TransferPolicy,
    metadata_plan: Option<MetadataPlan>,
}

impl RemoteExpertDestinationRequest {
    #[must_use]
    pub fn new(
        ndx: SessionNdx, identity: TransferIdentity, observation: ObservedEntry, destination: Storage,
        final_path: StoragePath, cancel: CancellationToken,
    ) -> Self {
        Self {
            ndx,
            identity,
            observation,
            destination,
            final_path,

            cancel,

            transfer_policy: TransferPolicy::default(),
            metadata_plan: None,
        }
    }

    #[must_use]
    pub const fn with_transfer_policy(mut self, policy: TransferPolicy) -> Self {
        self.transfer_policy = policy;
        self
    }

    /// 在目标 I/O 前提供从广告观察编译的元数据语义。
    #[must_use]
    pub fn with_metadata_plan(mut self, plan: MetadataPlan) -> Self {
        self.metadata_plan = Some(plan);
        self
    }
}

/// 远端传输完成时的源侧统计。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RemoteExpertSourceReport {
    pub transferred_bytes: u64,
    pub source_qos: SourceQosStats,
}

/// 处理接收方选中的一个 NDX，只流式发送持久化前缀之后的字节。
pub async fn serve_remote_source(
    transport: Arc<dyn SenderTransport>, request: RemoteExpertSourceRequest,
) -> Result<RemoteExpertSourceReport> {
    let ndx = request.ndx;
    let cancel = request.cancel.clone();
    match serve_remote_source_inner(Arc::clone(&transport), request).await {
        Ok(report) => Ok(report),
        Err(error) => {
            if let AppError::RemoteExpertTransferFailure { source, .. } = &error {
                let event = if cancel.is_cancelled() {
                    RemoteSourceEvent::Cancelled { ndx }
                } else {
                    RemoteSourceEvent::Failed {
                        ndx,
                        failure: project_failure(source),
                    }
                };
                let _ = transport.send(SenderMsg::RemoteSource(event)).await;
            }
            Err(error)
        }
    }
}

async fn serve_remote_source_inner(
    transport: Arc<dyn SenderTransport>, request: RemoteExpertSourceRequest,
) -> Result<RemoteExpertSourceReport> {
    expect_transfer_request(transport.recv().await, request.ndx)?;
    let mut source_request = ExpertSourceRequest::new(request.source, request.observation, request.cancel);
    if let Some(source_qos) = request.source_qos {
        source_request = source_request.with_source_qos(source_qos);
    }
    let session = ExpertSourceSession::open(source_request)
        .await
        .map_err(|source| transfer_failure(request.ndx, source))?;
    let offer = session.offer();
    transport
        .send(SenderMsg::RemoteSource(RemoteSourceEvent::Offer {
            ndx: request.ndx,
            source_size: offer.source_size,
            maximum_chunk_bytes: u64::try_from(offer.maximum_chunk_bytes)
                .map_err(|_| protocol(request.ndx, "source chunk ceiling exceeds wire range"))?,
            identity_key: *offer.identity_key.as_bytes(),
        }))
        .await?;
    let (durable_prefix, requested_chunk) =
        expect_payload_request(transport.recv().await, request.ndx, offer.source_size)?;
    let mut payload = session
        .stream_from(durable_prefix)
        .map_err(|source| transfer_failure(request.ndx, source))?;
    let mut offset = durable_prefix;
    while let Some(chunk) = payload
        .next_chunk()
        .await
        .map_err(|source| transfer_failure(request.ndx, source))?
    {
        for part in split_bytes(&chunk, requested_chunk) {
            let length =
                u64::try_from(part.len()).map_err(|_| protocol(request.ndx, "payload length exceeds wire range"))?;
            transport
                .send(SenderMsg::RemoteSource(RemoteSourceEvent::Payload {
                    ndx: request.ndx,
                    offset,
                    data: part,
                }))
                .await?;
            offset = offset
                .checked_add(length)
                .ok_or_else(|| protocol(request.ndx, "payload offset overflow"))?;
        }
    }
    let evidence = payload
        .finish()
        .await
        .map_err(|source| transfer_failure(request.ndx, source))?;
    transport
        .send(SenderMsg::RemoteSource(RemoteSourceEvent::Completed {
            ndx: request.ndx,
            source_size: evidence.source_size,
            blake3: evidence.blake3,
            identity_key: *evidence.identity_key.as_bytes(),
            source_qos: qos_to_wire(evidence.source_qos),
        }))
        .await?;
    expect_destination_terminal(transport.recv().await, request.ndx, &evidence)?;
    Ok(RemoteExpertSourceReport {
        transferred_bytes: evidence.source_size,
        source_qos: evidence.source_qos,
    })
}

/// 将一个源数据流写入目标 stage，验证成功后发布。
pub async fn receive_remote_destination(
    transport: Arc<dyn ReceiverTransport>, request: RemoteExpertDestinationRequest,
) -> Result<TransferOutcome> {
    let ndx = request.ndx;
    let cancel = request.cancel.clone();
    match receive_remote_destination_inner(Arc::clone(&transport), request).await {
        Ok(outcome) => Ok(outcome),
        Err(error) => {
            if let Some(failure) = project_destination_failure(&error) {
                let terminal = if cancel.is_cancelled() {
                    RemoteTransferTerminal::Cancelled { ndx }
                } else {
                    RemoteTransferTerminal::Failed { ndx, failure }
                };
                let _ = transport
                    .send(ReceiverMsg::RemoteDestination(RemoteDestinationEvent::Terminal(
                        terminal,
                    )))
                    .await;
            }
            Err(error)
        }
    }
}

async fn receive_remote_destination_inner(
    transport: Arc<dyn ReceiverTransport>, request: RemoteExpertDestinationRequest,
) -> Result<TransferOutcome> {
    transport
        .send(ReceiverMsg::RemoteDestination(
            RemoteDestinationEvent::TransferRequested { ndx: request.ndx },
        ))
        .await?;
    let (source_size, source_chunk) = expect_offer(transport.recv().await, request.ndx, &request.observation)?;
    let identity_key = request.observation.identity_key();
    let mut destination_request = ExpertDestinationRequest::new(
        request.observation.clone(),
        source_chunk,
        request.destination,
        request.final_path,
        request.cancel,
    )
    .with_identity_override(request.identity)
    .with_transfer_policy(request.transfer_policy);
    if let Some(plan) = request.metadata_plan.clone() {
        destination_request = destination_request.with_metadata_plan(plan);
    }
    let destination = ExpertDestinationSession::prepare(destination_request)
        .await
        .map_err(|source| transfer_failure(request.ndx, source))?;
    let durable_prefix = destination.write_offset();
    let credit_window = usize::try_from(DEFAULT_CREDIT_WINDOW_BYTES)
        .map_err(|_| protocol(request.ndx, "credit window exceeds platform range"))?;
    let destination_chunk = destination.maximum_chunk_bytes().min(credit_window);
    transport
        .send(ReceiverMsg::RemoteDestination(
            RemoteDestinationEvent::PayloadRequested {
                ndx: request.ndx,
                durable_prefix,
                maximum_chunk_bytes: u64::try_from(destination_chunk)
                    .map_err(|_| protocol(request.ndx, "destination chunk ceiling exceeds wire range"))?,
            },
        ))
        .await?;

    let (tx, rx) = mpsc::channel(1);
    let wire_stream: ByteStream = Box::pin(stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    }));
    let write = destination.write(wire_stream);
    let receive = receive_payload(
        Arc::clone(&transport),
        request.ndx,
        source_size,
        durable_prefix,
        destination_chunk,
        identity_key,
        tx,
    );
    let (write_result, receive_result) = tokio::join!(write, receive);
    let (transferred, evidence) = match (write_result, receive_result) {
        (Ok(transferred), Ok(evidence)) => (transferred, evidence),
        (Err(destination), Err(peer)) => {
            return Err(AppError::RemoteExpertPayloadInterrupted {
                ndx: request.ndx.0,
                peer: Box::new(peer),
                destination,
            });
        }
        (Err(source), Ok(_)) => return Err(transfer_failure(request.ndx, source)),
        (Ok(_), Err(peer)) => return Err(peer),
    };
    let outcome = transferred
        .complete(evidence)
        .await
        .map_err(|source| transfer_failure(request.ndx, source))?;
    transport
        .send(ReceiverMsg::RemoteDestination(RemoteDestinationEvent::Terminal(
            RemoteTransferTerminal::Completed {
                ndx: request.ndx,
                transferred_bytes: outcome.transferred_bytes,
                blake3: outcome
                    .blake3
                    .ok_or_else(|| protocol(request.ndx, "completed expert transfer has no digest"))?,
            },
        )))
        .await?;
    Ok(outcome)
}

fn expect_destination_terminal(
    message: Option<ReceiverMsg>, ndx: SessionNdx, evidence: &ExpertSourceEvidence,
) -> Result<()> {
    match message {
        Some(ReceiverMsg::RemoteDestination(RemoteDestinationEvent::Terminal(RemoteTransferTerminal::Completed {
            ndx: received,
            transferred_bytes,
            blake3,
        }))) if received == ndx && transferred_bytes == evidence.source_size && blake3 == evidence.blake3 => Ok(()),
        Some(ReceiverMsg::RemoteDestination(RemoteDestinationEvent::Terminal(RemoteTransferTerminal::Failed {
            ndx: received,
            failure,
        }))) if received == ndx => Err(peer_failure(ndx, failure)),
        Some(ReceiverMsg::RemoteDestination(RemoteDestinationEvent::Terminal(RemoteTransferTerminal::Cancelled {
            ndx: received,
        }))) if received == ndx => Err(AppError::RemoteExpertPeerCancelled { ndx: ndx.0 }),
        _ => Err(protocol(ndx, "expected matching destination terminal")),
    }
}

fn expect_transfer_request(message: Option<ReceiverMsg>, ndx: SessionNdx) -> Result<()> {
    match message {
        Some(ReceiverMsg::RemoteDestination(RemoteDestinationEvent::TransferRequested { ndx: received }))
            if received == ndx =>
        {
            Ok(())
        }
        Some(ReceiverMsg::RemoteDestination(RemoteDestinationEvent::Terminal(RemoteTransferTerminal::Failed {
            ndx: received,
            failure,
        }))) if received == ndx => Err(peer_failure(ndx, failure)),
        Some(ReceiverMsg::RemoteDestination(RemoteDestinationEvent::Terminal(RemoteTransferTerminal::Cancelled {
            ndx: received,
        }))) if received == ndx => Err(AppError::RemoteExpertPeerCancelled { ndx: ndx.0 }),
        _ => Err(protocol(ndx, "expected matching transfer request")),
    }
}

fn expect_payload_request(message: Option<ReceiverMsg>, ndx: SessionNdx, source_size: u64) -> Result<(u64, usize)> {
    if let Some(ReceiverMsg::RemoteDestination(RemoteDestinationEvent::Terminal(terminal))) = message {
        return match terminal {
            RemoteTransferTerminal::Failed { ndx: received, failure } if received == ndx => {
                Err(peer_failure(ndx, failure))
            }
            RemoteTransferTerminal::Cancelled { ndx: received } if received == ndx => {
                Err(AppError::RemoteExpertPeerCancelled { ndx: ndx.0 })
            }
            _ => Err(protocol(ndx, "unexpected destination terminal")),
        };
    }
    let Some(ReceiverMsg::RemoteDestination(RemoteDestinationEvent::PayloadRequested {
        ndx: received,
        durable_prefix,
        maximum_chunk_bytes,
    })) = message
    else {
        return Err(protocol(ndx, "expected matching payload request"));
    };
    if received != ndx || durable_prefix > source_size || maximum_chunk_bytes == 0 {
        return Err(protocol(ndx, "invalid payload request"));
    }
    let maximum_chunk_bytes = usize::try_from(maximum_chunk_bytes)
        .map_err(|_| protocol(ndx, "requested chunk ceiling exceeds platform range"))?;
    Ok((durable_prefix, maximum_chunk_bytes))
}

fn expect_offer(message: Option<SenderMsg>, ndx: SessionNdx, observation: &ObservedEntry) -> Result<(u64, usize)> {
    if let Some(SenderMsg::RemoteSource(event)) = message {
        match event {
            RemoteSourceEvent::Failed { ndx: received, failure } if received == ndx => {
                return Err(peer_failure(ndx, failure));
            }
            RemoteSourceEvent::Cancelled { ndx: received } if received == ndx => {
                return Err(AppError::RemoteExpertPeerCancelled { ndx: ndx.0 });
            }
            RemoteSourceEvent::Offer {
                ndx: received,
                source_size,
                maximum_chunk_bytes,
                identity_key,
            } => {
                return validate_offer(
                    received,
                    source_size,
                    maximum_chunk_bytes,
                    identity_key,
                    ndx,
                    observation,
                );
            }
            _ => return Err(protocol(ndx, "expected matching source offer")),
        }
    }
    Err(protocol(ndx, "expected matching source offer"))
}

fn validate_offer(
    received: SessionNdx, source_size: u64, maximum_chunk_bytes: u64, identity_key: [u8; 32], ndx: SessionNdx,
    observation: &ObservedEntry,
) -> Result<(u64, usize)> {
    if received != ndx
        || Some(source_size) != observation.size()
        || identity_key != *observation.identity_key().as_bytes()
        || maximum_chunk_bytes == 0
    {
        return Err(protocol(ndx, "source offer differs from advertised observation"));
    }
    let maximum_chunk_bytes = usize::try_from(maximum_chunk_bytes)
        .map_err(|_| protocol(ndx, "source chunk ceiling exceeds platform range"))?;
    Ok((source_size, maximum_chunk_bytes))
}

async fn receive_payload(
    transport: Arc<dyn ReceiverTransport>, ndx: SessionNdx, source_size: u64, durable_prefix: u64,
    maximum_chunk_bytes: usize, identity_key: EntryIdentityKey,
    tx: mpsc::Sender<std::result::Result<Bytes, StorageRoleFailure>>,
) -> Result<ExpertSourceEvidence> {
    let mut expected_offset = durable_prefix;
    let mut credit = ReceiverCreditState::default();
    loop {
        match transport.recv().await {
            Some(SenderMsg::RemoteSource(RemoteSourceEvent::Payload {
                ndx: received,
                offset,
                data,
            })) => {
                let length =
                    u64::try_from(data.len()).map_err(|_| protocol(ndx, "payload length exceeds wire range"))?;
                if received != ndx
                    || data.is_empty()
                    || data.len() > maximum_chunk_bytes
                    || offset != expected_offset
                    || offset.checked_add(length).is_none_or(|end| end > source_size)
                {
                    credit.flush(transport.as_ref()).await?;
                    return Err(protocol(ndx, "payload offset, size, or NDX is invalid"));
                }
                let bytes = payload_credit_cost(&data);
                if tx.send(Ok(data)).await.is_err() {
                    credit.flush(transport.as_ref()).await?;
                    return Err(protocol(ndx, "destination stopped accepting payload"));
                }
                credit.accepted(transport.as_ref(), bytes).await?;
                expected_offset += length;
            }
            Some(SenderMsg::RemoteSource(RemoteSourceEvent::Completed {
                ndx: received,
                source_size: completed_size,
                blake3,
                identity_key: completed_identity,
                source_qos,
            })) => {
                if received != ndx
                    || completed_size != source_size
                    || completed_identity != *identity_key.as_bytes()
                    || expected_offset != source_size
                {
                    credit.flush(transport.as_ref()).await?;
                    return Err(protocol(ndx, "source completion evidence is inconsistent"));
                }
                credit.flush(transport.as_ref()).await?;
                drop(tx);
                return Ok(ExpertSourceEvidence {
                    source_size,
                    blake3,
                    identity_key,
                    source_qos: qos_from_wire(source_qos),
                });
            }
            Some(SenderMsg::RemoteSource(RemoteSourceEvent::Failed { ndx: received, failure })) if received == ndx => {
                credit.flush(transport.as_ref()).await?;
                return Err(peer_failure(ndx, failure));
            }
            Some(SenderMsg::RemoteSource(RemoteSourceEvent::Cancelled { ndx: received })) if received == ndx => {
                credit.flush(transport.as_ref()).await?;
                return Err(AppError::RemoteExpertPeerCancelled { ndx: ndx.0 });
            }
            _ => {
                credit.flush(transport.as_ref()).await?;
                return Err(protocol(ndx, "unexpected message while receiving payload"));
            }
        }
    }
}

fn split_bytes(bytes: &Bytes, maximum: usize) -> Vec<Bytes> {
    let mut parts = Vec::with_capacity(bytes.len().div_ceil(maximum));
    let mut start = 0;
    while start < bytes.len() {
        let end = start.saturating_add(maximum).min(bytes.len());
        parts.push(bytes.slice(start..end));
        start = end;
    }
    parts
}

fn qos_to_wire(stats: SourceQosStats) -> SourceQosSnapshot {
    SourceQosSnapshot {
        logical_bytes: stats.logical_bytes,
        client_streamed_shaped_bytes: stats.client_streamed_shaped_bytes,
        native_bytes: stats.native_bytes,
        source_read_operations: stats.source_read_operations,
        native_requests: stats.native_requests,
        native_payload_shaped: stats.native_payload_shaped,
    }
}

fn qos_from_wire(stats: SourceQosSnapshot) -> SourceQosStats {
    SourceQosStats {
        logical_bytes: stats.logical_bytes,
        client_streamed_shaped_bytes: stats.client_streamed_shaped_bytes,
        native_bytes: stats.native_bytes,
        source_read_operations: stats.source_read_operations,
        native_requests: stats.native_requests,
        native_payload_shaped: stats.native_payload_shaped,
    }
}

fn project_failure(failure: &TransferFailure) -> RemoteTransferFailure {
    let stage = if failure.has_pending_cleanup() {
        RemoteStageDisposition::PublishedCleanupPending
    } else if failure.has_recoverable_stage() {
        RemoteStageDisposition::Recoverable
    } else if failure.has_unpublished_stage() {
        RemoteStageDisposition::UnpublishedEphemeral
    } else {
        RemoteStageDisposition::None
    };
    RemoteTransferFailure {
        phase: match failure.phase() {
            TransferPhase::Preflight => RemoteTransferPhase::Preflight,
            TransferPhase::Describe => RemoteTransferPhase::Describe,
            TransferPhase::Prepare => RemoteTransferPhase::Prepare,
            TransferPhase::Transfer => RemoteTransferPhase::Transfer,
            TransferPhase::Checkpoint => RemoteTransferPhase::Checkpoint,
            TransferPhase::Verify => RemoteTransferPhase::Verify,
            TransferPhase::Metadata => RemoteTransferPhase::Metadata,
            TransferPhase::Publish => RemoteTransferPhase::Publish,
        },
        side: match failure.side() {
            TransferSide::Source => RemoteTransferSide::Source,
            TransferSide::Destination => RemoteTransferSide::Destination,
            TransferSide::Orchestration => RemoteTransferSide::Orchestration,
        },
        stage,
        final_destination_changed: failure.final_destination_changed(),
        source_qos: qos_to_wire(failure.source_qos()),
        diagnostic: failure.to_string(),
    }
}

fn project_destination_failure(error: &AppError) -> Option<RemoteTransferFailure> {
    match error {
        AppError::RemoteExpertTransferFailure { source, .. } => Some(project_failure(source)),
        AppError::RemoteExpertPayloadInterrupted { destination, .. } => Some(project_failure(destination)),
        _ => None,
    }
}

fn peer_failure(ndx: SessionNdx, failure: RemoteTransferFailure) -> AppError {
    AppError::RemoteExpertPeerFailure { ndx: ndx.0, failure }
}

fn protocol(ndx: SessionNdx, reason: impl Into<String>) -> AppError {
    AppError::RemoteExpertTransferProtocol {
        ndx: ndx.0,
        reason: reason.into(),
    }
}

fn transfer_failure(ndx: SessionNdx, source: TransferFailure) -> AppError {
    AppError::RemoteExpertTransferFailure { ndx: ndx.0, source }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
