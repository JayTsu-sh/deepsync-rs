use super::record::ClusterNativeScanRecord;
use super::*;
use crate::scan::ObservationTarget;
use crate::scan::candidate_cache::CandidateMetadataCache;
use crate::scan::compare::NativeScanAccess;
use crate::scan::rows::{
    NativeScanKey, OBSERVED_COLUMNS, RequestLimits, event_records, native_request_with_limits, native_views,
};
use crate::scan::rows::{final_event_records, incremental_record};
use crate::scan::{ScanFinalEvent, ScanFinalEvents};
use crate::schema::records::IncrementalStorageEntryRecord;
use clickhouse::error::Result as ClickHouseResult;
use data_mover::model::ObservedEntry;
use std::borrow::Cow;
use task_model::observation::{ObservedScanEvent, ObservedView};
use tokio::sync::MutexGuard;

#[derive(Serialize, clickhouse::Row)]
struct ClusterNativeScanKey<'a> {
    job_id: &'a str,
    batch_id: u64,
    relative_path: Cow<'a, str>,
    version_id: &'a str,
    file_handle: Option<String>,
}

// 扩大请求只用于无检查点的集群全量。增量即使没有候选事件也沿用原边界。
fn cluster_request_limits(target: ObservationTarget<'_>) -> RequestLimits {
    match target {
        ObservationTarget::Full => RequestLimits::CLUSTER_FULL,
        ObservationTarget::Checkpointed | ObservationTarget::Temporary | ObservationTarget::Incremental(_) => {
            RequestLimits::STANDARD
        }
    }
}

impl ClusterScanStore {
    async fn write_guard<'a>(
        &self, gate: &'a Mutex<()>, operation: &'static str, entries: usize,
    ) -> MutexGuard<'a, ()> {
        let queued = Instant::now();
        let guard = gate.lock().await;
        tracing::debug!(
            batch_id = self.batch_id,
            operation,
            entries,
            queue_ms = queued.elapsed().as_millis(),
            "Cluster scan write admitted"
        );
        guard
    }

    async fn finish_write(
        &self, operation: &'static str, started: Instant, end: impl Future<Output = ClickHouseResult<()>>,
    ) -> Result<()> {
        let finishing = Instant::now();
        end.await?;
        tracing::debug!(
            batch_id = self.batch_id,
            operation,
            upload_ms = (finishing - started).as_millis(),
            finish_ms = finishing.elapsed().as_millis(),
            "Cluster scan insert acknowledged"
        );
        Ok(())
    }

    pub(super) async fn write_native_keys(&self, entries: &[Arc<ObservedEntry>]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let _guard = self.write_guard(&self.writes.temporary, "keys", entries.len()).await;
        let client = idempotent_insert_client(&self.write_client().await?).with_validation(false);
        retry_quorum(RequestSafety::IdempotentWrite, || async {
            let started = Instant::now();
            let mut insert = client.insert::<ClusterNativeScanKey>("scan_resume_batch").await?;
            for entry in entries {
                for view in ObservedView::all(entry) {
                    let key = NativeScanKey::capture(view);
                    insert
                        .write(&ClusterNativeScanKey {
                            job_id: &self.job_id,
                            batch_id: self.batch_id,
                            relative_path: key.relative_path,
                            version_id: key.version_id,
                            file_handle: key.file_handle,
                        })
                        .await?;
                }
            }
            self.finish_write("keys", started, insert.end()).await
        })
        .await
    }

    fn native_access(&self) -> Result<NativeScanAccess<'_>> {
        let database = identifier(&self.database)?;
        Ok(NativeScanAccess {
            client: &self.client,
            base: format!("{database}.base"),
            stage: format!("{database}.scan_resume_batch"),
            events: format!("{database}.incremental"),
            scope: format!("job_id='{}'", self.job_id),
            stage_scope: format!("job_id='{}' AND batch_id={}", self.job_id, self.batch_id),
            active: format!("epoch={}", self.epoch.load(Ordering::Relaxed)),
            live: "is_deleted=0",
            final_clause: "FINAL",
            typed_handles: true,
        })
    }
    pub(crate) async fn write_native(
        &self, entries: &[Arc<ObservedEntry>], target: ObservationTarget<'_>,
    ) -> Result<()> {
        let temporary = matches!(target, ObservationTarget::Temporary);
        let limits = cluster_request_limits(target);
        let cache = CandidateMetadataCache::new(target.candidates()).await?;
        let gate = if temporary {
            &self.writes.temporary
        } else {
            &self.writes.base
        };
        let table = if temporary { "scan_resume_batch" } else { "base" };
        let endpoint = match (target, self.shards.as_ref(), entries.first()) {
            (ObservationTarget::Full, Some(shards), Some(entry)) => Some(shards.endpoint(entry)),
            _ => None,
        };
        // 普通全量按路径固定到串行 worker。其余写入仍共用顺序 quorum 门闩。
        let _guard = if endpoint.is_some() {
            None
        } else {
            Some(self.write_guard(gate, table, entries.len()).await)
        };
        let epoch = self.epoch.load(Ordering::Relaxed);
        let generation = self.generation.load(Ordering::Relaxed);
        let mut views = native_views(entries).peekable();
        while views.peek().is_some() {
            check_scan_cancellation()?;
            let writer = match endpoint {
                Some(client) => client.clone(),
                None => self.write_client().await?,
            };
            let client = idempotent_insert_client(&writer).with_validation(false);
            views = retry_quorum(RequestSafety::IdempotentWrite, || async {
                let started = Instant::now();
                let mut attempt = views.clone();
                let mut insert = client.insert::<ClusterNativeScanRecord>(table).await?;
                for row in native_request_with_limits(&mut attempt, generation, limits) {
                    let mut row = row?;
                    cache.apply(&mut row);
                    insert
                        .write(&ClusterNativeScanRecord::new(
                            &self.job_id,
                            epoch,
                            if temporary { self.batch_id } else { 0 },
                            &row,
                        ))
                        .await?;
                }
                self.finish_write(table, started, insert.end()).await?;
                Ok(attempt)
            })
            .await?;
        }
        Ok(())
    }
    pub(crate) async fn compare_native(&mut self, entries: &[Arc<ObservedEntry>]) -> Result<Vec<ObservedScanEvent>> {
        let compared = self.native_access()?.compare(entries).await?;
        if !compared.displaced.is_empty() {
            let time = self.epoch.load(Ordering::Relaxed) as i64;
            let records = compared
                .displaced
                .iter()
                .map(|row| Ok(incremental_record(row.clone(), "displaced_old", None, time)));
            self.write_native_events(records, time).await?;
        }
        Ok(compared.events)
    }
    pub(crate) async fn resolve_final_events_native(&self, time: i64) -> Result<ScanFinalEvents> {
        let mut access = self.native_access()?;
        // 同一身份的别名、旧路径与新路径可能分居不同分片。
        let global;
        if self.shards.is_some() {
            global = self.client.clone().with_option("distributed_product_mode", "global");
            access.client = &global;
        }
        access.final_events(time).await
    }
    pub(crate) async fn cleanup_candidates(&self, time: i64) -> Result<()> {
        let database = identifier(&self.database)?;
        let cluster = identifier(&self.cluster)?;
        self.client.clone().with_option("mutations_sync","2").query(&format!("ALTER TABLE {database}.incremental_local ON CLUSTER {cluster} DELETE WHERE job_id=? AND epoch=? AND operation_type IN ('candidate_new','displaced_old')")).bind(&self.job_id).bind(time as u64).execute_scan().await?;
        Ok(())
    }
    pub(crate) async fn merge_native(&self) -> Result<()> {
        let _guard = self.writes.base.lock().await;
        let client = self.write_client().await?;
        retry_quorum(RequestSafety::UnconfirmedWrite, ||async {
            let database=identifier(&self.database)?;
            client.query(&format!("INSERT INTO {database}.base (job_id,epoch,ver,{OBSERVED_COLUMNS}) SELECT job_id,epoch,ver,{OBSERVED_COLUMNS} FROM {database}.scan_resume_batch WHERE job_id=? AND batch_id=?")).bind(&self.job_id).bind(self.batch_id).execute_scan().await?;
            Ok(())
        }).await
    }
    pub(crate) async fn events_native(&self, events: &[ObservedScanEvent], time: i64) -> Result<()> {
        self.write_native_events(event_records(events, time), time).await
    }
    pub(crate) async fn write_final_events_native(&self, events: &[ScanFinalEvent], time: i64) -> Result<()> {
        self.write_native_events(final_event_records(events, time).map(Ok), time)
            .await
    }
    // 等待同表 quorum 时仅借用事件；重试从同一批的首行重新投影。
    async fn write_native_events(
        &self, records: impl ExactSizeIterator<Item = Result<IncrementalStorageEntryRecord>> + Clone, time: i64,
    ) -> Result<()> {
        check_scan_cancellation()?;
        if records.len() == 0 {
            return Ok(());
        }
        let _guard = self.write_guard(&self.writes.events, "events", records.len()).await;
        let client = idempotent_insert_client(&self.write_client().await?);
        retry_quorum(RequestSafety::IdempotentWrite, || async {
            let started = Instant::now();
            let mut insert = client
                .insert::<ClusterIncrementalStorageEntryRecord>("incremental")
                .await?;
            for record in records.clone() {
                check_scan_cancellation()?;
                let record = record?;
                insert
                    .write(&ClusterIncrementalStorageEntryRecord::new(
                        &self.job_id,
                        time as u64,
                        &record,
                    ))
                    .await?;
            }
            self.finish_write("events", started, insert.end()).await
        })
        .await
    }
}

#[cfg(test)]
mod request_tests {
    use super::*;

    #[test]
    fn only_plain_full_scans_expand_the_cluster_request() {
        assert_eq!(
            cluster_request_limits(ObservationTarget::Full),
            RequestLimits::CLUSTER_FULL
        );
        for target in [
            ObservationTarget::Checkpointed,
            ObservationTarget::Temporary,
            ObservationTarget::Incremental(&[]),
        ] {
            assert_eq!(cluster_request_limits(target), RequestLimits::STANDARD);
        }
    }
}
