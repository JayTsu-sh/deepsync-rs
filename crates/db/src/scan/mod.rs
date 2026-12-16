//! 扫描持久化接口：单机按作业分表；集群使用按 job_id 隔离的共享表。
use crate::execution::queries::check_scan_cancellation;
use crate::execution::read::QuorumRead;
use crate::scan::cluster::ClusterScanStore;
use crate::schema::entry::EntrySummary as StorageEntryRecord;
use crate::{
    ClickHouseConfig, ClickHouseDatabase, DatabaseError, INCREMENTAL_SCAN_TABLE_BASE_NAME, Result,
    get_scan_base_table_name,
};
use clickhouse::Client;
use data_mover::model::ObservedEntry;
use std::{future::Future, sync::Arc, time::Instant};
use task_model::observation::ObservedScanEvent;
use tokio_util::sync::CancellationToken;

pub mod analysis;
mod checkpoint;
mod commit;
mod extensions;
pub use extensions::ExtensionSummary;
pub(crate) use extensions::extension_summary;
pub(crate) mod model;
pub use cluster::layout::FullScanPlan;
pub use model::*;
pub(crate) mod candidate_cache;
pub(crate) mod cluster;
pub(crate) mod compare;
pub use compare::ScanFinalEvents;
pub(crate) mod rows;
pub use crate::execution::{ConnectivityWatch, ScanDatabaseExecution, ScanQueryCancellation, with_scan_cancellation};
use checkpoint::ScanCuts;

// 只记录阶段和结果。计时覆盖现有恢复等待，不改变请求的取消、重试和错误语义。
async fn startup_stage<T>(stage: &'static str, operation: impl Future<Output = Result<T>>) -> Result<T> {
    let started = Instant::now();
    let result = operation.await;
    tracing::info!(
        stage,
        elapsed_ms = started.elapsed().as_millis(),
        success = result.is_ok(),
        "Scan startup stage finished"
    );
    result
}

enum Store {
    Single(ClickHouseDatabase),
    Cluster(ClusterScanStore),
}
/// 数据库派生的轮次最终事件，保留实际查询事实，不伪造原生身份或链接目标。
#[derive(Clone, Debug)]
pub enum ScanFinalEvent {
    Added(StorageEntryRecord),
    Deleted(StorageEntryRecord),
    Renamed {
        from_path: String,
        from_version: String,
        to: StorageEntryRecord,
    },
}
impl ScanFinalEvent {
    pub fn item(&self) -> &StorageEntryRecord {
        match self {
            Self::Added(row) | Self::Deleted(row) => row,
            Self::Renamed { to, .. } => to,
        }
    }
    pub fn operation(&self) -> &'static str {
        match self {
            Self::Added(_) => "new",
            Self::Deleted(_) => "deleted",
            Self::Renamed { .. } => "rename",
        }
    }
    pub fn previous_path(&self) -> Option<String> {
        match self {
            Self::Renamed { from_path, .. } => Some(from_path.clone()),
            _ => None,
        }
    }
    pub fn deletion_key(&self) -> Option<(String, String)> {
        match self {
            Self::Added(_) => None,
            Self::Deleted(row) => Some((row.relative_path.clone(), row.version_id.clone())),
            Self::Renamed {
                from_path,
                from_version,
                ..
            } => Some((from_path.clone(), from_version.clone())),
        }
    }
}

pub struct ScanStore {
    inner: Store,
    job_id: String,
    queries: ScanQueryCancellation,
    cuts: ScanCuts,
}

/// 区分全量、检查点、临时表和增量写入，空候选集也保留增量语义。
#[derive(Clone, Copy)]
pub enum ObservationTarget<'a> {
    Full,
    Checkpointed,
    Temporary,
    /// 候选事件已持久化，随当前基线保存这些候选的可校验摘要。
    Incremental(&'a [ObservedScanEvent]),
}

impl<'a> ObservationTarget<'a> {
    pub(crate) fn candidates(self) -> &'a [ObservedScanEvent] {
        match self {
            Self::Incremental(events) => events,
            _ => &[],
        }
    }
}

macro_rules! delegate {
    ($($name:ident($($param:ident:$ty:ty),*) -> $ret:ty;)*) => {$ (
        pub async fn $name(&self,$($param:$ty),*) -> $ret {
            match &self.inner { Store::Single(store)=>store.$name($($param),*).await, Store::Cluster(store)=>store.$name($($param),*).await }
        }
    )*};
}
impl ScanStore {
    /// 普通元数据入口不能把活动扫描的 working 表当作已发布结果。
    pub(crate) async fn ensure_metadata_available(config: &ClickHouseConfig, job: &str) -> Result<()> {
        ScanCuts::ensure_metadata_available(config, job).await
    }
    /// 仅在普通全量使用分片入口期间探测它们，守卫随流水线收尾释放。
    pub fn begin_full_scan(&self) -> Option<(FullScanPlan, impl Drop + use<>)> {
        let Store::Cluster(store) = &self.inner else {
            return None;
        };
        let plan = store.full_scan_plan()?;
        Some((plan, self.queries.execution().monitor_path_shards()))
    }

    /// 集群批次独享临时分区，连接池与扫描轮次共享；单机串行写入。
    pub fn batch_writer(&self) -> Option<Self> {
        match &self.inner {
            Store::Cluster(store) => Some(Self {
                inner: Store::Cluster(store.batch_writer()),
                job_id: self.job_id.clone(),
                queries: self.queries.clone(),
                cuts: self.cuts.clone(),
            }),
            Store::Single(_) => None,
        }
    }

    pub fn new(config: &ClickHouseConfig, job_id: &str) -> Result<Self> {
        Self::build(config, job_id).map(|(store, _)| store)
    }

    fn build(config: &ClickHouseConfig, job_id: &str) -> Result<(Self, Client)> {
        let cluster = config.cluster_name()?;
        let queries = ScanQueryCancellation::new(config, cluster, job_id)?;
        let client = queries.data_client(config)?;
        let inner = match cluster.filter(|value| !value.is_empty()) {
            Some(cluster) => Store::Cluster(ClusterScanStore::with_client(config, cluster, job_id, client.clone())?),
            None => Store::Single(ClickHouseDatabase::with_client(config, job_id, client.clone())?),
        };
        let store = Self {
            cuts: ScanCuts::with_client(config, job_id, queries.comment(), client.clone())?,
            inner,
            job_id: job_id.into(),
            queries,
        };
        Ok((store, client))
    }

    /// 绑定前先构造清理所需的存储，再只读验证数据库、集群和可选的扫描布局。
    pub fn preflight_binding(
        config: &ClickHouseConfig, job_id: &str, check_scan_layout: bool,
    ) -> Result<impl Future<Output = Result<()>>> {
        let (store, client) = Self::build(config, job_id)?;
        let database = client
            .query("SELECT count() FROM system.databases WHERE name=currentDatabase() AND name=?")
            .bind(&config.database);
        let execution = check_scan_layout.then(|| store.queries.execution());
        let check = with_scan_cancellation(CancellationToken::new(), execution.clone(), async move {
            if database.fetch_quorum_one::<u64>().await? != 1 {
                return Err(DatabaseError::ConfigError(
                    "Configured ClickHouse database does not exist".into(),
                ));
            }
            if let Store::Cluster(cluster) = &store.inner {
                cluster.ping().await?;
                if check_scan_layout {
                    cluster.validate_layout().await?;
                }
            }
            Ok(())
        });
        Ok(async move {
            let Some(execution) = execution else {
                return check.await;
            };
            // 首次绑定只读，不启动周期探测。重试静默时从首次失败起执行同一恢复截止时间。
            tokio::select! {
                biased;
                () = execution.wait_for_end() => match execution.failure() {
                    Some(source) => Err(DatabaseError::ScanRequestFailed { source }),
                    None => Err(DatabaseError::ScanCancelled),
                },
                result = check => result,
            }
        })
    }

    pub fn query_cancellation(&self) -> ScanQueryCancellation {
        self.queries.clone()
    }
    pub async fn ping(&self) -> Result<()> {
        match &self.inner {
            Store::Single(store) => startup_stage("preflight", store.ping()).await,
            Store::Cluster(store) => startup_stage("preflight", store.ping()).await,
        }
    }
    /// 先排空前次执行的 DDL/mutation，再读取恢复状态；旧 reset 也必须先完成。
    pub async fn load_resume_state(&self) -> Result<Option<ScanResumeState>> {
        startup_stage("drain", self.cuts.ensure_prior_execution_quiescent()).await?;
        match &self.inner {
            Store::Single(store) => startup_stage("manifest", store.load_resume_state()).await,
            Store::Cluster(store) => store.load_resume_state().await,
        }
    }
    /// 已加载启动状态、处理旧轮次并保存基线后调用。单机 begin 可能推进旧 manifest。
    pub async fn begin_scan_generation(&self, now: i64) -> Result<ScanGenerationStart> {
        match &self.inner {
            Store::Cluster(store) => store.begin_scan_generation(now).await,
            Store::Single(store) => {
                let generation = store.begin_scan_generation().await?;
                check_scan_cancellation()?;
                let previous = store.load_resume_state().await?;
                let mut start = ScanGenerationStart::from_manifest(generation, previous, now)?;
                // 单机事件表可能包含 manifest 之外的时间戳。
                check_scan_cancellation()?;
                start.event_time = store.resume_event_epoch(start.event_time).await?;
                Ok(start)
            }
        }
    }
    /// 在 generation 的回标、旧状态失效等操作之前封存本轮原始基线。
    pub async fn capture_scan_baseline(&self) -> Result<String> {
        self.cuts.capture().await
    }
    /// 调用方已经过 writer 屏障；不可变快照 ACK 之后才提交统计与源游标。
    pub async fn seal_resume_state(&self, state: &mut ScanResumeState) -> Result<()> {
        let start = Instant::now();
        state.checkpoint_snapshot = self.cuts.capture().await?;
        let saving = Instant::now();
        self.save_resume_state(state).await?;
        let saved = Instant::now();
        // 源末和增量最终化都需独立恢复点。只合并回收，提交确认且 COMPLETED 持久化后统一清理。
        if state.phase != FINALIZING {
            self.cleanup_scan_snapshots(state).await?;
        }
        tracing::debug!(
            phase = state.phase,
            capture_ms = (saving - start).as_millis(),
            manifest_ms = (saved - saving).as_millis(),
            collection_ms = saved.elapsed().as_millis(),
            "Scan snapshot sealed"
        );
        Ok(())
    }
    /// 中间快照清理可延后。提交后的快照清理错误交由任务终态报告。
    pub async fn cleanup_scan_snapshots(&self, state: &ScanResumeState) -> Result<()> {
        let keep = if state.active() {
            vec![state.baseline_snapshot.as_str(), state.checkpoint_snapshot.as_str()]
        } else {
            Vec::new()
        };
        if let Err(error) = self.cuts.cleanup(&keep).await {
            if state.phase == COMPLETED || matches!(error, DatabaseError::ScanCancelled) {
                return Err(error);
            }
            tracing::warn!(%error, "Deferred scan metadata snapshot cleanup");
        }
        Ok(())
    }
    pub async fn initialize(&self) -> Result<()> {
        match &self.inner {
            Store::Single(store) => store.initialize().await,
            Store::Cluster(_) => Ok(()),
        }
    }
    /// 表布局及清理 SQL 由具体数据库实现负责，上层只指定作业。
    pub(crate) async fn await_prior_operations(&self) -> Result<()> {
        self.cuts.await_prior_operations().await
    }

    pub async fn reset_scan(&self) -> Result<()> {
        self.await_prior_operations().await?;
        match &self.inner {
            Store::Cluster(store) => store.clear_job().await,
            Store::Single(_) => {
                let job = utils::sanitize_job_id(&self.job_id);
                for prefix in [
                    "base",
                    "state",
                    "scan_state",
                    "incremental",
                    "scan_resume",
                    "scan_resume_batch",
                    "scan_resume_event_keys",
                    "scan_resume_delete_keys",
                ] {
                    self.cuts.drop_single_scan_table(&format!("{prefix}_{job}")).await?;
                }
                Ok(())
            }
        }?;
        self.cuts.cleanup(&[]).await
    }
    pub async fn prepare_incremental(&self) -> Result<()> {
        match &self.inner {
            Store::Single(store) => store.create_table(INCREMENTAL_SCAN_TABLE_BASE_NAME).await,
            Store::Cluster(store) => store.prepare_incremental().await,
        }
    }
    pub async fn has_baseline(&self) -> Result<bool> {
        match &self.inner {
            Store::Single(store) => store.has_committed_baseline().await,
            Store::Cluster(store) => store.has_baseline().await,
        }
    }
    pub async fn results_exist(&self) -> Result<bool> {
        match &self.inner {
            Store::Single(store) => store.table_exists(&get_scan_base_table_name(&self.job_id)).await,
            Store::Cluster(store) => store.results_exist().await,
        }
    }
    /// 初始化本批暂存并写入比较键。两项都确认后才允许比较；空切片仅准备暂存。
    pub async fn begin_resume_batch(&mut self, keys: &[Arc<ObservedEntry>]) -> Result<()> {
        match &mut self.inner {
            Store::Single(store) => {
                store.begin_resume_batch().await?;
                store.write_native_keys(keys).await
            }
            Store::Cluster(store) => store.begin_resume_batch(keys).await,
        }
    }
    pub async fn detect_resume_batch_events(
        &mut self, entries: &[Arc<ObservedEntry>],
    ) -> Result<Vec<ObservedScanEvent>> {
        match &mut self.inner {
            Store::Single(store) => store.compare_native(entries).await,
            Store::Cluster(store) => store.compare_native(entries).await,
        }
    }
    pub async fn write_observations(
        &self, entries: &[Arc<ObservedEntry>], target: ObservationTarget<'_>,
    ) -> Result<()> {
        match &self.inner {
            Store::Single(store) => store.write_native(entries, target).await,
            Store::Cluster(store) => store.write_native(entries, target).await,
        }
    }
    pub async fn write_resume_events(&self, events: &[ObservedScanEvent], time: i64) -> Result<()> {
        match &self.inner {
            Store::Single(store) => store.events_native(events, time).await,
            Store::Cluster(store) => store.events_native(events, time).await,
        }
    }
    pub async fn resolve_final_events(&self, time: i64) -> Result<ScanFinalEvents> {
        match &self.inner {
            Store::Single(store) => store.resolve_final_events_native(time).await,
            Store::Cluster(store) => store.resolve_final_events_native(time).await,
        }
    }
    pub async fn write_final_events(&self, events: &[ScanFinalEvent], time: i64) -> Result<()> {
        match &self.inner {
            Store::Single(store) => store.write_final_events_native(events, time).await,
            Store::Cluster(store) => store.write_final_events_native(events, time).await,
        }
    }
    pub async fn delete_resume_entries(&self, entries: &[(String, String)]) -> Result<()> {
        match &self.inner {
            Store::Single(store) => store.delete_previous_scan_entries(entries).await,
            Store::Cluster(store) => store.delete_resume_entries(entries).await,
        }
    }
    pub async fn cleanup_candidates(&self, time: i64) -> Result<()> {
        match &self.inner {
            Store::Single(store) => store.cleanup_candidates(time).await,
            Store::Cluster(store) => store.cleanup_candidates(time).await,
        }
    }
    pub async fn merge_observations(&self) -> Result<()> {
        match &self.inner {
            Store::Single(store) => store.merge_native().await,
            Store::Cluster(store) => store.merge_native().await,
        }
    }
    delegate! {
        save_resume_state(state:&ScanResumeState)->Result<()>;
        cleanup_resume_batch()->Result<()>;






        resume_statistics(generation:u8,event_time:Option<i64>)->Result<ScanResumeStatistics>;
        resume_event_statistics(epoch:i64)->Result<ScanEventStatistics>;
    }
}
