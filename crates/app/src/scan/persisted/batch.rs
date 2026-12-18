//! 串行写入者和每个分区共用同一批次边界。只有串行写入者兼管检查点命令。
use super::{checkpoint::SaveState, pipeline::Entries};
use crate::{
    consumer::{TaskStatistics, batch::observation_path_bytes, observed::Delivery},
    error::{AppError, Result},
    scan::cancellation::ScanCancellation,
};
use data_mover::model::ObservedEntry;
use db::scan::{ObservationTarget, ScanResumeState, ScanStore};
use std::{mem::take, sync::Arc, time::Instant};
use tokio::{select, sync::mpsc, task::spawn_blocking};
use tracing::Level;

pub(super) struct BatchSettings {
    pub size: usize,
    pub resume: bool,
}

pub(super) async fn write(
    database: &mut ScanStore, state: ScanResumeState, statistics: &TaskStatistics,
    mut receiver: mpsc::Receiver<Delivery<Entries>>, mut control: Option<mpsc::Receiver<SaveState>>,
    settings: BatchSettings, cancel: &ScanCancellation,
) -> Result<()> {
    let batch_size = settings.size;
    let target = if settings.resume {
        ObservationTarget::Checkpointed
    } else {
        ObservationTarget::Full
    };
    let mut batch = Vec::with_capacity(batch_size);
    loop {
        let delivery = if let Some(commands) = &mut control {
            select! {
                biased;
                () = cancel.cancelled() => return Err(AppError::ObservationScanCancelled),
                command = commands.recv() => {
                    match command {
                        Some(command) => command.execute(database).await?,
                        None => control = None,
                    }
                    continue;
                }
                delivery = receiver.recv() => delivery,
            }
        } else {
            cancel.interrupt(receiver.recv()).await?
        };
        match delivery {
            Some(Delivery::Data(entries)) => {
                for entry in entries.iter() {
                    batch.push(Arc::clone(entry));
                    if batch.len() >= batch_size {
                        flush_batch(database, &state, statistics, &mut batch, target, cancel).await?;
                    }
                }
            }
            Some(Delivery::Barrier(ack)) => {
                flush_batch(database, &state, statistics, &mut batch, target, cancel).await?;
                let _ = ack.send(());
            }
            None => return flush_batch(database, &state, statistics, &mut batch, target, cancel).await,
        }
    }
}

async fn flush_batch(
    database: &mut ScanStore, state: &ScanResumeState, consumers: &TaskStatistics, batch: &mut Vec<Arc<ObservedEntry>>,
    target: ObservationTarget<'_>, cancel: &ScanCancellation,
) -> Result<()> {
    cancel.check()?;
    if batch.is_empty() {
        return Ok(());
    }
    // 与 base 的主键顺序一致；排序只调整本批落盘顺序，不改变检查点推进边界。
    if batch.len() >= 4096 {
        // 大批次排序独占 CPU，将其移出 Tokio 的遍历与网络调度线程。
        let mut sorting = take(batch);
        let mut sorted = spawn_blocking(move || {
            sort_batch(&mut sorting);
            sorting
        });
        *batch = select! {
            biased;
            ()=cancel.cancelled()=>{
                // 排队中的计算可撤销，已经运行的计算仍等待退出。
                sorted.abort();
                let _=sorted.await;
                return Err(AppError::ObservationScanCancelled);
            }
            result=&mut sorted=>result?,
        };
    } else {
        sort_batch(batch);
    }
    cancel.check()?;
    let mut events = Vec::new();
    // 与分发屏障使用相同的路径计量。仅在诊断时统计，不复制路径或快照。
    let path_bytes = tracing::enabled!(Level::DEBUG).then(|| {
        batch.iter().fold(0usize, |bytes, entry| {
            bytes.saturating_add(observation_path_bytes(entry))
        })
    });
    let writing = Instant::now();
    tracing::debug!(
        entries = batch.len(),
        incremental = state.incremental,
        path_bytes,
        "Scan batch started"
    );
    if state.incremental {
        database.begin_resume_batch(batch).await?;
        cancel.check()?;
        let comparing = Instant::now();
        events = database.detect_resume_batch_events(batch).await?;
        cancel.check()?;
        tracing::debug!(
            keys_ms = (comparing - writing).as_millis(),
            compare_ms = comparing.elapsed().as_millis(),
            events = events.len(),
            "Scan batch compared"
        );
        database.write_resume_events(&events, state.event_time).await?;
        cancel.check()?;
        #[cfg(feature = "lab-fault-injection")]
        if !events.is_empty() && std::env::var_os("DEEPSYNC_LAB_SCAN_FAIL_AFTER_EVENTS").is_some() {
            return Err(AppError::ScanError(
                "Lab failure after durable events, before base update".into(),
            ));
        }
        database
            .write_observations(batch, ObservationTarget::Incremental(&events))
            .await?;
    } else {
        cancel.check()?;
        database.write_observations(batch, target).await?;
    }
    tracing::debug!(
        batch_ms = writing.elapsed().as_millis(),
        entries = batch.len(),
        events = events.len(),
        "Scan batch acknowledged"
    );
    consumers.record_observed_events(&events).await;
    let entries = batch.len();
    drop(events);
    batch.clear();
    tracing::debug!(
        entries,
        elapsed_ms = writing.elapsed().as_millis(),
        path_bytes,
        "Scan batch references released"
    );
    Ok(())
}

fn sort_batch(batch: &mut [Arc<ObservedEntry>]) {
    // 相同路径保留源交付顺序，保证重放或路径复用时最后观察到的记录生效。
    batch.sort_by(|a, b| a.path().as_str().cmp(b.path().as_str()));
}

#[cfg(test)]
mod tests {
    use super::*;
    use data_mover::model::{BackendIdentity, BackendKind, EntryKind, IdentityStrength, SourceIdentity, StoragePath};

    #[test]
    #[allow(clippy::unwrap_used)]
    fn batch_sort_preserves_delivery_order_when_a_path_is_replayed() {
        let backend = BackendIdentity::new(BackendKind::Nfs, "replayed-path").unwrap();
        let mut batch: Vec<_> = (0_u64..1000)
            .map(|index| {
                let path = if index % 2 == 0 { "a" } else { "b" };
                let identity = SourceIdentity::new(
                    backend.clone(),
                    IdentityStrength::StableWithinBackend,
                    index.to_le_bytes(),
                )
                .unwrap();
                Arc::new(
                    ObservedEntry::new(
                        StoragePath::new(path).unwrap(),
                        EntryKind::File,
                        Some(index),
                        None,
                        identity,
                    )
                    .unwrap(),
                )
            })
            .collect();
        sort_batch(&mut batch);
        for path in ["a", "b"] {
            let observed: Vec<_> = batch
                .iter()
                .filter(|entry| entry.path().as_str() == path)
                .map(|entry| entry.size().unwrap())
                .collect();
            assert!(
                observed.windows(2).all(|pair| pair[0] < pair[1]),
                "same-path observations changed order"
            );
        }
    }
}
