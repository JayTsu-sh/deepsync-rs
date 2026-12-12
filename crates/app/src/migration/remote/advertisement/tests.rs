use data_mover::traversal::{ScanFailure, ScanTotals, TraversalCompletion};
use tokio::task::yield_now;
use transport::in_process::create_in_process_pair_with_capacity;

fn completion(entries: u64, failures: u64) -> TraversalCompletion {
    let mut totals = ScanTotals::default();
    totals.emitted = entries;
    totals.failed_children = failures;
    TraversalCompletion::new(totals)
}

use std::sync::{Arc, Mutex};

use data_mover::model::{
    BackendIdentity, BackendKind, EntryKind, FailureClass, IdentityStrength, Operation, SourceIdentity, StoragePath,
    Transience,
};
use data_mover::traversal::{TraversalItem, TraversalOutcome, TraversalTerminalFailure};
use tokio_util::sync::CancellationToken;
use transport::message::{AdvertisementFailureScope, AdvertisementTerminal};
use transport::traits::ReceiverTransport;

use super::*;

#[derive(Default)]
struct Sink {
    events: Arc<Mutex<Vec<AdvertisementEvent>>>,
}

#[async_trait]
impl RemoteAdvertisementSink for Sink {
    async fn send(&mut self, event: AdvertisementEvent) -> Result<()> {
        self.events.lock().unwrap().push(event);
        Ok(())
    }
}

fn entry(path: &str, size: u64) -> TraversalItem {
    let backend = BackendIdentity::new(BackendKind::Local, "remote-fixture").unwrap();
    let identity = SourceIdentity::new(backend, IdentityStrength::PathScoped, path).unwrap();
    TraversalItem::Entry(Box::new(
        ObservedEntry::new(
            StoragePath::new(path).unwrap(),
            EntryKind::File,
            Some(size),
            None,
            identity,
        )
        .unwrap(),
    ))
}

fn failure(path: &str) -> TraversalItem {
    TraversalItem::Failure(Box::new(ScanFailure::child(
        EntryOperationFailure::new(
            StoragePath::new(path).unwrap(),
            Operation::Observe,
            FailureClass::PermissionDenied,
            Transience::Permanent,
            "denied",
        )
        .unwrap(),
    )))
}

#[tokio::test]
async fn pages_opaque_snapshots_and_assigns_session_local_indexes() {
    let (producer, session) = TraversalSession::bounded(NonZeroUsize::new(1).unwrap(), CancellationToken::new());
    let producer_task = tokio::spawn(async move {
        for (path, size) in [("a", 1), ("b", 2), ("c", 3)] {
            producer.send(entry(path, size)).await.unwrap();
        }
        producer.finish(Ok(TraversalOutcome::Completed(completion(3, 0))));
    });
    let mut sink = Sink::default();

    let result = advertise_remote(session, NonZeroUsize::new(2).unwrap(), &mut sink)
        .await
        .unwrap();
    producer_task.await.unwrap();

    assert_eq!(result.page_count, 2);
    assert_eq!(result.len(), 3);
    assert_eq!(result.get(SessionNdx(0)).unwrap().path().as_str(), "a");
    let events = sink.events.lock().unwrap();
    let AdvertisementEvent::Page(first) = &events[0] else {
        panic!("expected first page")
    };
    assert_eq!(first.sequence, 0);
    assert_eq!(first.entries.len(), 2);
    assert_eq!(first.entries[0].ndx, SessionNdx(0));
    assert_eq!(
        ObservedEntry::decode_snapshot(
            &first.entries[0].snapshot,
            &BackendIdentity::new(BackendKind::Local, "remote-fixture").unwrap()
        )
        .unwrap()
        .path()
        .as_str(),
        "a"
    );
    assert!(matches!(
        events.last(),
        Some(AdvertisementEvent::Terminal(AdvertisementTerminal::Completed {
            observed_entries: 3,
            entry_failures: 0
        }))
    ));
}

#[tokio::test]
async fn entry_failure_is_ordered_and_does_not_hide_completion() {
    let (producer, session) = TraversalSession::bounded(NonZeroUsize::new(2).unwrap(), CancellationToken::new());
    let producer_task = tokio::spawn(async move {
        producer.send(entry("before", 1)).await.unwrap();
        producer.send(failure("denied")).await.unwrap();
        producer.send(entry("after", 2)).await.unwrap();
        producer.finish(Ok(TraversalOutcome::Completed(completion(2, 1))));
    });
    let mut sink = Sink::default();

    let result = advertise_remote(session, NonZeroUsize::new(8).unwrap(), &mut sink)
        .await
        .unwrap();
    producer_task.await.unwrap();

    assert_eq!(result.observed_entries, 2);
    assert_eq!(result.entry_failures, 1);
    assert_eq!(result.failures().len(), 1);
    let events = sink.events.lock().unwrap();
    assert!(matches!(&events[0], AdvertisementEvent::Page(page) if page.entries.len() == 1));
    assert!(matches!(
        &events[1],
        AdvertisementEvent::EntryFailure(failure)
            if failure.scope == AdvertisementFailureScope::Entry
                && failure.path.as_deref() == Some("denied")
    ));
    assert!(matches!(&events[2], AdvertisementEvent::Page(page) if page.entries.len() == 1));
    assert!(matches!(
        &events[3],
        AdvertisementEvent::Terminal(AdvertisementTerminal::Completed {
            observed_entries: 2,
            entry_failures: 1
        })
    ));
}

#[tokio::test]
async fn cancellation_emits_a_non_success_terminal() {
    let (producer, session) = TraversalSession::bounded(NonZeroUsize::new(1).unwrap(), CancellationToken::new());
    producer.finish(Ok(TraversalOutcome::Cancelled));
    let mut sink = Sink::default();

    let error = advertise_remote(session, NonZeroUsize::new(1).unwrap(), &mut sink)
        .await
        .unwrap_err();

    assert!(matches!(
        error,
        AppError::RemoteAdvertisementCancelled {
            observed_entries: 0,
            entry_failures: 0
        }
    ));
    assert!(matches!(
        sink.events.lock().unwrap().last(),
        Some(AdvertisementEvent::Terminal(AdvertisementTerminal::Cancelled { .. }))
    ));
}

#[tokio::test]
async fn backend_session_failure_is_terminal_and_keeps_failure_scope() {
    let (producer, session) = TraversalSession::bounded(NonZeroUsize::new(1).unwrap(), CancellationToken::new());
    producer.finish(Err(TraversalTerminalFailure::Session(
        BackendSessionFailure::new(
            Operation::Traverse,
            FailureClass::Connectivity,
            Transience::Transient,
            "session unavailable",
        )
        .unwrap(),
    )));
    let mut sink = Sink::default();

    let error = advertise_remote(session, NonZeroUsize::new(1).unwrap(), &mut sink)
        .await
        .unwrap_err();

    assert!(matches!(error, AppError::TraversalTerminal(_)));
    assert!(matches!(
        sink.events.lock().unwrap().last(),
        Some(AdvertisementEvent::Terminal(AdvertisementTerminal::Failed { failure, .. }))
            if failure.scope == AdvertisementFailureScope::BackendSession
                && failure.path.is_none()
    ));
}

#[tokio::test]
async fn inconsistent_completion_evidence_sends_failed_terminal() {
    let (producer, session) = TraversalSession::bounded(NonZeroUsize::new(1).unwrap(), CancellationToken::new());
    producer.finish(Ok(TraversalOutcome::Completed(completion(1, 0))));
    let mut sink = Sink::default();

    let error = advertise_remote(session, NonZeroUsize::new(1).unwrap(), &mut sink)
        .await
        .unwrap_err();

    assert!(matches!(error, AppError::RemoteAdvertisementCountMismatch { .. }));
    assert!(matches!(
        sink.events.lock().unwrap().last(),
        Some(AdvertisementEvent::Terminal(AdvertisementTerminal::Failed { failure, .. }))
            if failure.scope == AdvertisementFailureScope::Runtime
    ));
}

#[tokio::test]
async fn bounded_transport_applies_backpressure_until_each_page_is_received() {
    let (producer, session) = TraversalSession::bounded(NonZeroUsize::new(1).unwrap(), CancellationToken::new());
    let producer_task = tokio::spawn(async move {
        producer.send(entry("a", 1)).await.unwrap();
        producer.send(entry("b", 2)).await.unwrap();
        producer.finish(Ok(TraversalOutcome::Completed(completion(2, 0))));
    });
    let (sender, receiver) = create_in_process_pair_with_capacity(1);
    let advertise_task = tokio::spawn(async move {
        let mut sink = TransportAdvertisementSink::new(&sender);
        advertise_remote(session, NonZeroUsize::new(1).unwrap(), &mut sink).await
    });

    yield_now().await;
    assert!(!advertise_task.is_finished());
    assert!(matches!(
        receiver.recv().await,
        Some(SenderMsg::Advertisement(AdvertisementEvent::Page(page)))
            if page.sequence == 0
    ));
    assert!(!advertise_task.is_finished());
    assert!(matches!(
        receiver.recv().await,
        Some(SenderMsg::Advertisement(AdvertisementEvent::Page(page)))
            if page.sequence == 1
    ));
    assert!(matches!(
        receiver.recv().await,
        Some(SenderMsg::Advertisement(AdvertisementEvent::Terminal(
            AdvertisementTerminal::Completed { .. }
        )))
    ));
    let result = advertise_task.await.unwrap().unwrap();
    producer_task.await.unwrap();
    assert_eq!(result.observed_entries, 2);
}

#[test]
fn receiver_reconstructs_only_from_opaque_snapshots_and_validates_terminal() {
    let a = match entry("a", 1) {
        TraversalItem::Entry(entry) => *entry,
        _ => unreachable!(),
    };
    let b = match entry("b", 2) {
        TraversalItem::Entry(entry) => *entry,
        _ => unreachable!(),
    };
    let events = vec![
        AdvertisementEvent::Page(ObservationPage {
            sequence: 0,
            entries: vec![
                AdvertisedObservation {
                    ndx: SessionNdx(0),
                    snapshot: a.encode_snapshot().as_bytes().to_vec(),
                },
                AdvertisedObservation {
                    ndx: SessionNdx(1),
                    snapshot: b.encode_snapshot().as_bytes().to_vec(),
                },
            ],
        }),
        AdvertisementEvent::Terminal(AdvertisementTerminal::Completed {
            observed_entries: 2,
            entry_failures: 0,
        }),
    ];

    let received = RemoteAdvertisementReceiver::new(
        NonZeroUsize::new(2).unwrap(),
        BackendIdentity::new(BackendKind::Local, "remote-fixture").unwrap(),
    )
    .receive(events)
    .unwrap();

    assert_eq!(received.get(SessionNdx(0)).unwrap(), &a);
    assert_eq!(received.get(SessionNdx(1)).unwrap(), &b);
    assert!(received.failures().is_empty());
}

#[test]
fn receiver_yields_a_bounded_page_before_file_list_terminal() {
    let observed = match entry("early", 1) {
        TraversalItem::Entry(entry) => *entry,
        _ => unreachable!(),
    };
    let mut receiver = RemoteAdvertisementReceiver::new(
        NonZeroUsize::new(1).unwrap(),
        BackendIdentity::new(BackendKind::Local, "remote-fixture").unwrap(),
    );

    let receipt = receiver
        .accept(AdvertisementEvent::Page(ObservationPage {
            sequence: 0,
            entries: vec![AdvertisedObservation {
                ndx: SessionNdx(0),
                snapshot: observed.encode_snapshot().as_bytes().to_vec(),
            }],
        }))
        .unwrap();

    let AdvertisementReceipt::Page(page) = receipt else {
        panic!("expected an immediately consumable page")
    };
    assert_eq!(page.entries[0].1, observed);
    assert!(matches!(
        receiver
            .accept(AdvertisementEvent::Terminal(AdvertisementTerminal::Completed {
                observed_entries: 1,
                entry_failures: 0,
            }))
            .unwrap(),
        AdvertisementReceipt::Completed(RemoteAdvertisementSummary {
            page_count: 1,
            observed_entries: 1,
            entry_failures: 0
        })
    ));
}

#[test]
fn receiver_rejects_invalid_snapshot_sequence_and_completion_evidence() {
    let observed = match entry("a", 1) {
        TraversalItem::Entry(entry) => *entry,
        _ => unreachable!(),
    };
    let valid = AdvertisedObservation {
        ndx: SessionNdx(0),
        snapshot: observed.encode_snapshot().as_bytes().to_vec(),
    };
    let receiver = || {
        RemoteAdvertisementReceiver::new(
            NonZeroUsize::new(2).unwrap(),
            BackendIdentity::new(BackendKind::Local, "remote-fixture").unwrap(),
        )
    };

    let malformed = receiver()
        .receive([
            AdvertisementEvent::Page(ObservationPage {
                sequence: 0,
                entries: vec![AdvertisedObservation {
                    ndx: SessionNdx(0),
                    snapshot: vec![1, 2, 3],
                }],
            }),
            AdvertisementEvent::Terminal(AdvertisementTerminal::Completed {
                observed_entries: 1,
                entry_failures: 0,
            }),
        ])
        .unwrap_err();
    assert!(matches!(malformed, AppError::RemoteAdvertisementSnapshotDecode { .. }));

    let out_of_sequence = receiver()
        .receive([
            AdvertisementEvent::Page(ObservationPage {
                sequence: 1,
                entries: vec![valid.clone()],
            }),
            AdvertisementEvent::Terminal(AdvertisementTerminal::Completed {
                observed_entries: 1,
                entry_failures: 0,
            }),
        ])
        .unwrap_err();
    assert!(matches!(out_of_sequence, AppError::RemoteAdvertisementProtocol { .. }));

    let false_completion = receiver()
        .receive([
            AdvertisementEvent::Page(ObservationPage {
                sequence: 0,
                entries: vec![valid.clone()],
            }),
            AdvertisementEvent::Terminal(AdvertisementTerminal::Completed {
                observed_entries: 2,
                entry_failures: 0,
            }),
        ])
        .unwrap_err();
    assert!(matches!(
        false_completion,
        AppError::RemoteAdvertisementCountMismatch { .. }
    ));

    let missing_terminal = receiver()
        .receive([AdvertisementEvent::Page(ObservationPage {
            sequence: 0,
            entries: vec![valid],
        })])
        .unwrap_err();
    assert!(matches!(missing_terminal, AppError::RemoteAdvertisementProtocol { .. }));
}
