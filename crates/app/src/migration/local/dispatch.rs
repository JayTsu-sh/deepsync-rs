//! 复制流水线按对象路径分派：同一对象的历史分段和操作保持源顺序，队列总量有界。
use std::hash::{DefaultHasher, Hash, Hasher};

use super::sender::copy_queue::CopyCommandSink;
use crate::{
    broadcast::{BroadcastForwarder, DEFAULT_CHANNEL_CAPACITY},
    scan::source::WalkDirAsyncIterator,
    task_stream::{AsyncReceiver, combine_copy_results, finish_copy_phase},
};
use async_channel::Sender;
use std::sync::Arc;
use task_model::StorageEntryMessage;
use tokio::task::JoinHandle;

use crate::error::{AppError, Result, StorageError};

pub(crate) struct CopyQueues {
    senders: Vec<Sender<StorageEntryMessage>>,
}
impl CopyQueues {
    pub(crate) fn new(workers: usize, capacity: usize) -> (Self, Vec<AsyncReceiver<StorageEntryMessage>>) {
        let (senders, receivers) = (0..workers.max(1))
            .map(|_| {
                let (sender, receiver) = async_channel::bounded(capacity.max(1));
                (sender, AsyncReceiver::new(receiver))
            })
            .unzip();
        (Self { senders }, receivers)
    }

    pub(crate) async fn send(&self, message: StorageEntryMessage) -> Result<()> {
        let mut hash = DefaultHasher::new();
        match &message {
            StorageEntryMessage::TargetPreserved { retention, .. } => {
                retention.source_path.as_deref().unwrap_or_default().hash(&mut hash)
            }
            StorageEntryMessage::Scanned(entry)
            | StorageEntryMessage::CopyEntryBoundary(entry)
            | StorageEntryMessage::CopySkipped { entry, .. }
            | StorageEntryMessage::CopyEntryCompleted { entry, .. }
            | StorageEntryMessage::CopyEntryDeltaCompleted { entry, .. }
            | StorageEntryMessage::Packaged(entry)
            | StorageEntryMessage::TargetDeletion { entry, .. }
            | StorageEntryMessage::Deleted(entry)
            | StorageEntryMessage::IntegrityChecked { entry, .. } => entry.path().as_str().hash(&mut hash),
            StorageEntryMessage::CopyItemCompleted { completion, .. } => {
                completion.item.entry.path().as_str().hash(&mut hash)
            }
            StorageEntryMessage::New(item)
            | StorageEntryMessage::VersionMetadataChanged { entry: item, .. }
            | StorageEntryMessage::CopyChangeFailed { entry: item, .. }
            | StorageEntryMessage::Changed { entry: item, .. }
            | StorageEntryMessage::CopyVersionFailed { entry: item, .. } => item.entry.path().as_str().hash(&mut hash),
            StorageEntryMessage::Renamed((_, to))
            | StorageEntryMessage::CopyRenameRecovered((_, to))
            | StorageEntryMessage::CopyRenameFailed { to, .. } => to.path().as_str().hash(&mut hash),
            StorageEntryMessage::Error { path, .. } | StorageEntryMessage::Diagnostic { path, .. } => {
                path.hash(&mut hash)
            }
            StorageEntryMessage::TarManifest { tar_path, .. } => tar_path.hash(&mut hash),
        }
        let index = hash.finish() as usize % self.senders.len();
        self.senders[index]
            .send(message)
            .await
            .map_err(|_| AppError::CopyHandlerChannelClosed)
    }
}

/// 生产者及按路径分派的任务一起移交，避免调用方持有多余的接收端。
pub(super) struct PartitionedScan {
    source: WalkDirAsyncIterator,
    dispatch: JoinHandle<Result<()>>,
}

/// 全量直接关闭命令队列，增量还要排空比较结果到各路径的执行队列。
pub(super) enum CopyOutput {
    Full(Arc<dyn CopyCommandSink>),
    Incremental {
        changes: BroadcastForwarder<StorageEntryMessage>,
        dispatch: JoinHandle<Result<()>>,
    },
}

impl PartitionedScan {
    pub(super) fn start(source: WalkDirAsyncIterator, workers: usize) -> (Vec<WalkDirAsyncIterator>, Self) {
        let (queues, receivers) = CopyQueues::new(workers, DEFAULT_CHANNEL_CAPACITY / workers.max(1));
        let input = source.clone();
        let dispatch = tokio::spawn(async move {
            while let Some(message) = input.next().await {
                queues.send(message).await?;
            }
            Ok(())
        });
        (receivers, Self { source, dispatch })
    }

    /// 分区生产任务及增量尾批结束后调用。任一失败都须等到执行者释放广播副本。
    pub(super) async fn finish(
        self, produced: Result<()>, output: CopyOutput, executors: Vec<JoinHandle<Result<()>>>,
    ) -> Result<()> {
        self.source.close();
        let scan_dispatch = finish_copy_phase(vec![self.dispatch]).await;
        self.source.wait_for_producer().await;
        let changes = match output {
            CopyOutput::Full(commands) => {
                drop(commands);
                None
            }
            CopyOutput::Incremental { changes, dispatch } => {
                drop(changes);
                Some(match dispatch.await {
                    Ok(result) => result,
                    Err(error) => Err(error.into()),
                })
            }
        };
        let executed = finish_copy_phase(executors).await;
        let mut enumeration = self.source.take_error().map_or(Ok(()), |error| Err(error.into()));
        if let Some(changes) = changes {
            tracing::info!("All handler workers completed");
            // 同一元数据错误随观察交付后已由增量执行者计数，不能再记作任务错误。
            if matches!(
                &enumeration,
                Err(AppError::StorageError(StorageError::TraversalObservation(_)))
            ) && executed.as_ref().is_err_and(AppError::is_reported_copy_failure)
            {
                enumeration = Ok(());
            }
            combine_copy_results(
                [
                    ("incremental_compare", produced),
                    ("incremental_enumerate", enumeration),
                    ("incremental_copy", executed),
                    ("incremental_dispatch", changes),
                    ("incremental_scan_dispatch", scan_dispatch),
                ]
                .map(|(phase, result)| result.map_err(|error| error.in_copy_phase(phase))),
            )
        } else {
            combine_copy_results(
                [
                    ("full_copy_send", produced),
                    ("full_copy_receive", executed),
                    ("full_copy_dispatch", scan_dispatch),
                    ("full_copy_enumerate", enumeration),
                ]
                .map(|(phase, result)| result.map_err(|error| error.in_copy_phase(phase))),
            )
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::observed_fixtures::observation;
    use data_mover::model::{BackendKind, EntryKind};
    use std::sync::Arc;
    use task_model::ObservedEntryExt;

    #[tokio::test]
    async fn a_path_keeps_delivery_order_and_other_paths_can_run_in_parallel() {
        let (queues, receivers) = CopyQueues::new(4, 64);
        let mut tasks = Vec::new();
        for receiver in receivers {
            tasks.push(tokio::spawn(async move {
                let mut received = Vec::new();
                while let Some(StorageEntryMessage::Scanned(entry)) = receiver.next().await {
                    received.push((entry.path().as_str().to_owned(), entry.get_size()));
                }
                received
            }));
        }
        for index in 0..100 {
            for path in ["a", "b", "c", "d"] {
                let entry = Arc::new(observation(
                    BackendKind::S3,
                    path.into(),
                    EntryKind::File,
                    index,
                    [0; 3],
                    None,
                    None,
                    None,
                    None,
                ));
                queues.send(StorageEntryMessage::Scanned(entry)).await.unwrap();
            }
        }
        drop(queues);
        let mut all = Vec::new();
        for task in tasks {
            all.extend(task.await.unwrap());
        }
        for path in ["a", "b", "c", "d"] {
            assert_eq!(
                all.iter()
                    .filter(|(key, _)| key == path)
                    .map(|(_, value)| *value)
                    .collect::<Vec<_>>(),
                (0..100).collect::<Vec<_>>()
            );
        }
    }

    #[tokio::test]
    async fn a_failed_worker_stops_dispatch_without_retaining_a_source_history() {
        let (queues, receivers) = CopyQueues::new(2, 1);
        drop(receivers);
        let entry = Arc::new(observation(
            BackendKind::Local,
            "file".into(),
            EntryKind::File,
            1,
            [0; 3],
            None,
            None,
            None,
            None,
        ));
        assert!(queues.send(StorageEntryMessage::Scanned(entry)).await.is_err());
    }
}
