//! 确认检查点时，有界预读后续遍历项；交付仍保持原始检查点顺序。
use crate::consumer::batch::MAX_PATH_BYTES;
use crate::error::StorageError;
use crate::error::{AppError, Result};
use crate::scan::progress::{ReadFailures, ScanProgress};
use crate::scan::source::{ResumableScan, ResumableScanItem};
use data_mover::traversal::{ScanFailureSignal, TraversalOutcome};
use std::{
    future::{Future, poll_fn},
    pin::pin,
    sync::Arc,
    task::Poll,
    time::Duration,
    vec::IntoIter,
};
use tokio::sync::mpsc::error::TrySendError;
use tokio::{
    select,
    sync::{OwnedSemaphorePermit, Semaphore, mpsc},
    task::unconstrained,
    time::sleep,
};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

const PREFETCH_CHUNK: usize = 256;

// 每批按条数和实际路径字节占用中较大者预留。允许一个超大块独占队列，避免永久等待。
fn prefetch_permits(items: usize, path_bytes: usize, capacity: usize) -> u32 {
    let bytes_per_permit = (MAX_PATH_BYTES / capacity).max(1);
    items.max(path_bytes.div_ceil(bytes_per_permit)).min(capacity) as u32
}

pub(super) struct ScanBatch {
    pub(super) items: Vec<ResumableScanItem>,
    pub(super) failure: Option<AppError>,
}

pub(super) struct PrefetchedBatch {
    items: Vec<ResumableScanItem>,
    permit: OwnedSemaphorePermit,
}

pub(super) enum ScanInput {
    Direct(Option<ResumableScan>),
    Finishing(Option<AbortOnDropHandle<Result<TraversalOutcome>>>),
    Prefetched {
        receiver: mpsc::Receiver<PrefetchedBatch>,
        current: IntoIter<ResumableScanItem>,
        permit: Option<OwnedSemaphorePermit>,
        reader: Option<AbortOnDropHandle<Result<TraversalOutcome>>>,
        discard: CancellationToken,
        failure: ScanFailureSignal,
    },
}

impl ScanInput {
    async fn prefetch_chunk(&mut self, limit: usize, failures: &mut ReadFailures) -> Option<ScanBatch> {
        let limit = limit.clamp(1, PREFETCH_CHUNK);
        let mut batch = ScanBatch {
            items: Vec::with_capacity(limit),
            failure: None,
        };
        let deadline = sleep(Duration::from_millis(100));
        tokio::pin!(deadline);
        loop {
            let part = select! {
                // 有限读取减少就绪数据的中途让出；整个读取仍受外层停止分支控制。
                part=unconstrained(self.next_batch(limit-batch.items.len()))=>part,
                ()=&mut deadline, if !batch.items.is_empty()=>return Some(batch),
            };
            let Some(mut part) = part else {
                return (!batch.items.is_empty()).then_some(batch);
            };
            for item in &part.items {
                failures.observe(item);
            }
            let checkpoint = part
                .items
                .iter()
                .any(|item| matches!(item, ResumableScanItem::Checkpoint(_)));
            batch.items.append(&mut part.items);
            batch.failure = part.failure;
            // 检查点及失败前缀立即发送，绝不等待下一批条目来凑满。
            if checkpoint || batch.failure.is_some() || batch.items.len() >= limit {
                return Some(batch);
            }
        }
    }
    /// 一次取走已就绪的小批次；源端等待时立即交付尾部，不等待凑满批次。
    /// 每次 poll 内要么不取条目，要么返回整批，因此外层定时器取消等待不会丢条目。
    pub(super) async fn next_batch(&mut self, limit: usize) -> Option<ScanBatch> {
        if let Self::Prefetched {
            receiver,
            current,
            permit,
            failure,
            ..
        } = self
            && limit >= PREFETCH_CHUNK
            && current.len() == 0
            && receiver.len() <= 1
        {
            // 稳态直接移交原缓冲区，避免为每个源端小批次再次分配和逐项 poll。
            permit.take();
            let batch = select! {
                biased;
                ()=failure.failed()=>return failure.failure().map(|error| ScanBatch { items:Vec::new(), failure:Some(StorageError::from(error).into()) }),
                batch=receiver.recv()=>batch?,
            };
            return Some(ScanBatch {
                items: batch.items,
                failure: None,
            });
        }
        poll_fn(|cx| {
            let mut batch = ScanBatch {
                items: Vec::with_capacity(limit.clamp(1, 16)),
                failure: None,
            };
            loop {
                let mut next = pin!(self.next());
                match next.as_mut().poll(cx) {
                    Poll::Ready(Some(Ok(item))) => batch.items.push(item),
                    Poll::Ready(Some(Err(error))) => {
                        batch.failure = Some(error);
                        break;
                    }
                    Poll::Ready(None) | Poll::Pending if !batch.items.is_empty() => break,
                    Poll::Ready(None) => return Poll::Ready(None),
                    Poll::Pending => return Poll::Pending,
                }
                if batch.items.len() >= limit.max(1) {
                    break;
                }
            }
            Poll::Ready(Some(batch))
        })
        .await
    }

    pub(super) fn prefetched_batches(&self) -> Option<usize> {
        match self {
            Self::Prefetched { receiver, .. } => Some(receiver.len()),
            _ => None,
        }
    }
    pub(super) fn new(source: ResumableScan, capacity: Option<usize>, initial_failures: u64) -> Self {
        let Some(capacity) = capacity else {
            return Self::Direct(Some(source));
        };
        // 以实际条目数限流，部分就绪的小批次也能充分利用同一预读预算。
        let capacity = capacity.clamp(1, Semaphore::MAX_PERMITS.min(MAX_PATH_BYTES));
        let room = Arc::new(Semaphore::new(capacity));
        let (sender, receiver) = mpsc::channel(capacity);
        let discard = CancellationToken::new();
        let stop = discard.clone();
        let failure = source.failure_signal();
        let reader = AbortOnDropHandle::new(tokio::spawn(async move {
            let mut failures = ReadFailures::new(initial_failures);
            let result = async {
                let mut source = Self::Direct(Some(source));
                loop {
                    let items = select! {
                        biased;
                        ()=stop.cancelled()=>{
                            return Err(source.stop(AppError::ObservationScanCancelled, 0).await);
                        }
                        items=source.prefetch_chunk(PREFETCH_CHUNK.min(capacity),&mut failures)=>items,
                    };
                    let Some(ScanBatch { items: batch, failure }) = items else {
                        break;
                    };
                    let sent = if batch.is_empty() {
                        Ok(())
                    } else {
                        let path_bytes = batch.iter().fold(0usize, |bytes, item| match item {
                            ResumableScanItem::Entry(entry) => bytes.saturating_add(entry.path().as_str().len()),
                            _ => bytes,
                        });
                        let permits = prefetch_permits(batch.len(), path_bytes, capacity);
                        let permit = select! {
                            biased;
                            ()=stop.cancelled()=>None,
                            permit=Arc::clone(&room).acquire_many_owned(permits)=>permit.ok(),
                        };
                        let Some(permit) = permit else {
                            return Err(source
                                .stop(failure.unwrap_or(AppError::ObservationScanCancelled), 0)
                                .await);
                        };
                        let batch = PrefetchedBatch { items: batch, permit };
                        match sender.try_send(batch) {
                            Ok(()) => Ok(()),
                            Err(TrySendError::Full(batch)) => select! {
                                biased;
                                ()=stop.cancelled()=>Err(AppError::ObservationScanCancelled),
                                result=sender.send(batch)=>result.map_err(|_| consumer_stopped()),
                            },
                            Err(TrySendError::Closed(_)) => Err(consumer_stopped()),
                        }
                    };
                    if let Some(error) = failure {
                        return Err(source.stop(error, 0).await);
                    }
                    if let Err(error) = sent {
                        return Err(source.stop(error, 0).await);
                    }
                }
                source.finish().await
            }
            .await;
            failures.settle(result)
        }));
        Self::Prefetched {
            receiver,
            current: Vec::new().into_iter(),
            permit: None,
            reader: Some(reader),
            discard,
            failure,
        }
    }

    pub(super) async fn next(&mut self) -> Option<Result<ResumableScanItem>> {
        match self {
            Self::Direct(Some(source)) => source.next().await.map(|item| item.map_err(AppError::from)),
            Self::Direct(None) => None,
            Self::Finishing(_) => None,
            Self::Prefetched {
                receiver,
                current,
                permit,
                failure,
                ..
            } => loop {
                if let Some(error) = failure.failure() {
                    break Some(Err(StorageError::from(error).into()));
                }
                if let Some(item) = current.next() {
                    break Some(Ok(item));
                }
                permit.take();
                let batch = select! {
                    biased;
                    ()=failure.failed()=>break failure.failure().map(|error| Err(StorageError::from(error).into())),
                    batch=receiver.recv()=>batch?,
                };
                *current = batch.items.into_iter();
                *permit = Some(batch.permit);
            },
        }
    }

    pub(super) async fn finish(&mut self) -> Result<TraversalOutcome> {
        if let Self::Direct(source) = self {
            let source = source.take().ok_or_else(missing_outcome)?;
            *self = Self::Finishing(Some(AbortOnDropHandle::new(tokio::spawn(async move {
                source.finish().await.map_err(AppError::from)
            }))));
        }
        match self {
            Self::Direct(_) => Err(missing_outcome()),
            Self::Prefetched { reader, .. } | Self::Finishing(reader) => {
                // await 时保留所有权；finish future 被取消后，stop 仍能等待同一个任务。
                let result = reader.as_mut().ok_or_else(missing_outcome)?.await;
                reader.take();
                result?
            }
        }
    }

    /// 取消只停止后续预读。已经观察到的独立故障仍决定任务终态。
    pub(super) async fn stop(&mut self, cause: AppError, observed: u64) -> AppError {
        let result = match self {
            Self::Direct(source) => match source.take() {
                Some(source) => source.stop().await.map_err(AppError::from),
                None => Ok(TraversalOutcome::Cancelled),
            },
            Self::Finishing(reader) | Self::Prefetched { reader, .. } => {
                let reader = reader.take();
                // 保留接收端直到预读退出，避免主动关闭制造额外错误。
                if let Self::Prefetched { discard, .. } = self {
                    discard.cancel();
                }
                match reader {
                    Some(reader) => reader.await.map_err(AppError::from).and_then(|result| result),
                    None => Ok(TraversalOutcome::Cancelled),
                }
            }
        };
        ScanProgress::stop_cause(cause, observed, result)
    }
}

fn consumer_stopped() -> AppError {
    AppError::ConsumerError("Scan traversal consumer stopped".into())
}

fn missing_outcome() -> AppError {
    AppError::ConsumerError("Scan traversal outcome already consumed".into())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    async fn failure_signal() -> ScanFailureSignal {
        let directory = tempfile::tempdir().unwrap();
        let storage = create_storage_for_role(&directory.path().to_string_lossy(), None, false, StorageRole::Source)
            .await
            .unwrap();
        ScanFailureSignal::source(storage.storage(), None).unwrap().1
    }

    use crate::scan::source::{ScanSourceMode, WalkOptions};
    use crate::storage_factory::{StorageRole, create_storage_for_role};
    use data_mover::model::{
        BackendIdentity, BackendKind, EntryKind, IdentityStrength, ObservedEntry, SourceIdentity, StoragePath,
    };
    use data_mover::traversal::{ScanTotals, TraversalCompletion, TraversalOrder};
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    use tokio::{
        sync::{Notify, oneshot},
        time::{Duration, sleep, timeout},
    };

    #[test]
    fn sparse_long_paths_do_not_reduce_short_path_prefetch() {
        assert_eq!(prefetch_permits(256, 255 * 64 + 4096, 100_000), 256);
        assert!(prefetch_permits(256, 256 * 4096, 100_000) > 6000);
        assert_eq!(prefetch_permits(1, MAX_PATH_BYTES + 1, 512), 512);
    }

    #[tokio::test]
    async fn stopping_a_real_source_with_a_full_prefetch_budget_joins_the_reader() {
        let directory = tempfile::tempdir().unwrap();
        for index in 0..100 {
            std::fs::write(directory.path().join(index.to_string()), []).unwrap();
        }
        let storage = create_storage_for_role(&directory.path().to_string_lossy(), None, false, StorageRole::Source)
            .await
            .unwrap();
        let parent = CancellationToken::new();
        let source = storage
            .scan_source(
                &WalkOptions::default(),
                ScanSourceMode::Streaming {
                    order: TraversalOrder::Unordered,
                },
                parent.clone(),
            )
            .unwrap();
        let mut input = ScanInput::new(source, Some(1), 0);
        timeout(Duration::from_secs(2), async {
            loop {
                if matches!(&input, ScanInput::Prefetched { receiver, .. } if receiver.len() == 1) {
                    break;
                }
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        timeout(
            Duration::from_millis(500),
            input.stop(AppError::ObservationScanCancelled, 0),
        )
        .await
        .unwrap();
        assert!(matches!(input, ScanInput::Prefetched { reader: None, .. }));
        assert!(!parent.is_cancelled());
    }

    fn buffered(items: Vec<ResumableScanItem>) -> PrefetchedBatch {
        let room = Arc::new(Semaphore::new(items.len()));
        let permit = room.try_acquire_many_owned(items.len() as u32).unwrap();
        PrefetchedBatch { items, permit }
    }

    #[tokio::test]
    async fn prefetch_coalesces_small_batches_but_flushes_the_tail_and_checkpoints() {
        let backend = BackendIdentity::new(BackendKind::Local, "prefetch-test").unwrap();
        let identity = SourceIdentity::new(backend, IdentityStrength::PathScoped, b"file").unwrap();
        let entry = ObservedEntry::new(
            StoragePath::new("file").unwrap(),
            EntryKind::File,
            Some(1),
            None,
            identity,
        )
        .unwrap();
        let (sender, receiver) = mpsc::channel(4);
        let mut input = ScanInput::Prefetched {
            failure: failure_signal().await,
            receiver,
            current: Vec::new().into_iter(),
            permit: None,
            reader: None,
            discard: CancellationToken::new(),
        };
        sender
            .send(buffered(vec![ResumableScanItem::Entry(Box::new(entry.clone()))]))
            .await
            .unwrap();
        {
            let mut failures = ReadFailures::default();
            let chunk = input.prefetch_chunk(PREFETCH_CHUNK, &mut failures);
            tokio::pin!(chunk);
            assert!(
                timeout(Duration::from_millis(20), &mut chunk).await.is_err(),
                "partial data should wait briefly for coalescing"
            );
            sender
                .send(buffered(vec![ResumableScanItem::Entry(Box::new(entry))]))
                .await
                .unwrap();
            let batch = timeout(Duration::from_millis(200), &mut chunk).await.unwrap().unwrap();
            assert_eq!(batch.items.len(), 2);
        }
        sender
            .send(buffered(vec![ResumableScanItem::Checkpoint(vec![9])]))
            .await
            .unwrap();
        let batch = timeout(
            Duration::from_millis(20),
            input.prefetch_chunk(PREFETCH_CHUNK, &mut ReadFailures::default()),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(matches!(&batch.items[0], ResumableScanItem::Checkpoint(bytes) if bytes == &[9]));
    }

    #[tokio::test]
    async fn ready_batches_preserve_checkpoints_across_a_cancelled_empty_wait() {
        let (sender, receiver) = mpsc::channel(4);
        let mut input = ScanInput::Prefetched {
            failure: failure_signal().await,
            receiver,
            current: Vec::new().into_iter(),
            permit: None,
            reader: None,
            discard: CancellationToken::new(),
        };
        sender
            .send(buffered(vec![
                ResumableScanItem::Checkpoint(vec![1]),
                ResumableScanItem::Checkpoint(vec![2]),
            ]))
            .await
            .unwrap();
        // 尾部两项已就绪，不能因上限为八项而等待仍未到达的源端数据。
        let batch = timeout(Duration::from_millis(200), input.next_batch(PREFETCH_CHUNK))
            .await
            .unwrap()
            .unwrap();
        let markers: Vec<_> = batch
            .items
            .into_iter()
            .map(|item| match item {
                ResumableScanItem::Checkpoint(bytes) => bytes[0],
                ResumableScanItem::Entry(_)
                | ResumableScanItem::Statistics(_)
                | ResumableScanItem::Resumed(_)
                | ResumableScanItem::UnnamedChildFailure(_) => {
                    panic!("unexpected entry")
                }
            })
            .collect();
        assert_eq!(markers, [1, 2]);
        assert!(
            timeout(Duration::from_millis(10), input.next_batch(PREFETCH_CHUNK))
                .await
                .is_err()
        );
        for marker in [3, 4] {
            sender
                .send(buffered(vec![ResumableScanItem::Checkpoint(vec![marker])]))
                .await
                .unwrap();
        }
        drop(sender);
        for marker in [3, 4] {
            let batch = input.next_batch(1).await.unwrap();
            assert_eq!(batch.items.len(), 1);
            assert!(batch.failure.is_none());
            assert!(matches!(&batch.items[0], ResumableScanItem::Checkpoint(bytes) if bytes == &[marker]));
        }
        assert!(input.next_batch(8).await.is_none());
    }

    #[tokio::test]
    async fn prefetch_budget_is_released_only_after_the_buffered_batch_is_consumed() {
        let room = Arc::new(Semaphore::new(2));
        let permit = Arc::clone(&room).acquire_many_owned(2).await.unwrap();
        let (sender, receiver) = mpsc::channel(2);
        sender
            .send(PrefetchedBatch {
                items: vec![
                    ResumableScanItem::Checkpoint(vec![1]),
                    ResumableScanItem::Checkpoint(vec![2]),
                ],
                permit,
            })
            .await
            .unwrap();
        let mut input = ScanInput::Prefetched {
            failure: failure_signal().await,
            receiver,
            current: Vec::new().into_iter(),
            permit: None,
            reader: None,
            discard: CancellationToken::new(),
        };
        for marker in [1, 2] {
            assert!(matches!(input.next().await, Some(Ok(ResumableScanItem::Checkpoint(bytes))) if bytes == [marker]));
            assert_eq!(room.available_permits(), 0);
        }
        assert!(timeout(Duration::from_millis(10), input.next()).await.is_err());
        assert_eq!(room.available_permits(), 2);
    }

    #[tokio::test]
    async fn cancellation_keeps_reader_completion_failures() {
        for (children, listings, prefix) in [(1, 0, 0), (0, 1, 0), (0, 0, 1)] {
            let mut totals = ScanTotals::default();
            totals.failed_children = children;
            totals.listing_failures = listings;
            let reader = AbortOnDropHandle::new(tokio::spawn(async move {
                Ok(TraversalOutcome::Completed(TraversalCompletion::new(totals)))
            }));
            let mut input = ScanInput::Finishing(Some(reader));
            let cause = input.stop(AppError::ObservationScanCancelled, prefix).await;
            if children + prefix > 0 {
                assert!(matches!(
                    cause,
                    AppError::ObservationScanIncomplete { entry_failures: 1 }
                ));
            } else {
                assert!(matches!(cause, AppError::ScanError(_)));
            }
        }
    }

    #[tokio::test]
    async fn stopping_preserves_independent_reader_failure() {
        let (_sender, receiver) = mpsc::channel(1);
        let reader = AbortOnDropHandle::new(tokio::spawn(async { Err(AppError::ScanError("source denied".into())) }));
        let mut input = ScanInput::Prefetched {
            failure: failure_signal().await,
            receiver,
            current: Vec::new().into_iter(),
            permit: None,
            reader: Some(reader),
            discard: CancellationToken::new(),
        };
        assert!(
            matches!(input.stop(AppError::ObservationScanCancelled, 0).await, AppError::ScanError(reason) if reason == "source denied")
        );
    }

    #[tokio::test]
    async fn interrupted_finish_retains_the_reader_until_stop_has_joined_it() {
        let release = Arc::new(Notify::new());
        let allow = release.clone();
        let dropped = Arc::new(AtomicBool::new(false));
        let flag = dropped.clone();
        let (sender, receiver) = mpsc::channel(1);
        let reader = AbortOnDropHandle::new(tokio::spawn(async move {
            let _sender = sender;
            let _guard = Dropped(flag);
            allow.notified().await;
            Err(AppError::ObservationScanCancelled)
        }));
        let mut input = ScanInput::Prefetched {
            failure: failure_signal().await,
            receiver,
            current: Vec::new().into_iter(),
            permit: None,
            reader: Some(reader),
            discard: CancellationToken::new(),
        };
        assert!(timeout(Duration::from_millis(10), input.finish()).await.is_err());
        let stopping = input.stop(AppError::ObservationScanCancelled, 0);
        tokio::pin!(stopping);
        assert!(timeout(Duration::from_millis(10), &mut stopping).await.is_err());
        assert!(!dropped.load(Ordering::SeqCst));
        release.notify_one();
        assert!(stopping.await.is_confirmed_cancellation());
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn buffered_items_keep_order_and_reader_failure_is_not_completion() {
        let (sender, receiver) = mpsc::channel(2);
        let reader = AbortOnDropHandle::new(tokio::spawn(async move {
            sender
                .send(buffered(vec![ResumableScanItem::Checkpoint(vec![1])]))
                .await
                .unwrap();
            sender
                .send(buffered(vec![ResumableScanItem::Checkpoint(vec![2])]))
                .await
                .unwrap();
            Err(AppError::ScanError("reader failed".into()))
        }));
        let mut input = ScanInput::Prefetched {
            failure: failure_signal().await,
            receiver,
            current: Vec::new().into_iter(),
            permit: None,
            reader: Some(reader),
            discard: CancellationToken::new(),
        };
        for expected in [1, 2] {
            assert!(
                matches!(input.next().await,Some(Ok(ResumableScanItem::Checkpoint(bytes))) if bytes==vec![expected])
            );
        }
        assert!(input.next().await.is_none());
        assert!(matches!(input.finish().await,Err(AppError::ScanError(message)) if message=="reader failed"));
    }

    struct Dropped(Arc<AtomicBool>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn stopping_waits_for_the_prefetch_task_to_exit() {
        let (sender, receiver) = mpsc::channel(1);
        let dropped = Arc::new(AtomicBool::new(false));
        let flag = dropped.clone();
        let (started, ready) = oneshot::channel();
        let discard = CancellationToken::new();
        let stop = discard.clone();
        let reader = AbortOnDropHandle::new(tokio::spawn(async move {
            let _sender = sender;
            let _guard = Dropped(flag);
            started.send(()).unwrap();
            stop.cancelled().await;
            Err(AppError::ObservationScanCancelled)
        }));
        let mut input = ScanInput::Prefetched {
            failure: failure_signal().await,
            receiver,
            current: Vec::new().into_iter(),
            permit: None,
            reader: Some(reader),
            discard,
        };
        ready.await.unwrap();
        input.stop(AppError::ObservationScanCancelled, 0).await;
        assert!(dropped.load(Ordering::SeqCst));
    }
}
