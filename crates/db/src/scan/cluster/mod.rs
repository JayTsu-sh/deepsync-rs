//! 共享表的集群扫描存储。所有读写在这里绑定 job_id，业务层不拼接集群 SQL。
use crate::execution::queries::{ScanExecute, check_scan_cancellation, scan_retry_delay};
use crate::execution::read::QuorumRead;
use crate::execution::{
    queries::{execute_request, execution_active, idempotent_insert_client},
    recovery::RequestSafety,
};
use crate::schema::identifier;
use data_mover::model::ObservedEntry;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, OnceCell};

use clickhouse::error::Error as ClickHouseError;
use clickhouse::{Client, query::Query};
use serde::{Deserialize, Serialize};
use utils::sanitize_job_id;

use self::record::{ClusterIncrementalStorageEntryRecord, ClusterScanResumeState};
use crate::config::ClickHouseConfig;
use crate::error::{DatabaseError, Result};
#[cfg(test)]
use crate::execution::base_client;
#[cfg(test)]
use crate::scan::FINALIZING;
use crate::scan::ScanResumeStatistics;
use crate::scan::{ScanGenerationStart, ScanResumeState, startup_stage};
use crate::schema::columns::FILE_SCAN_COLUMNS_LIST;
use crate::schema::columns::{FILE_INCREMENTAL_SCAN_COLUMNS_DEFINITION, FILE_SCAN_COLUMNS_DEFINITION};
#[cfg(test)]
use crate::schema::entry::EntrySummary as StorageEntryRecord;

mod record;
mod statistics;

static NEXT_BATCH_ID: AtomicU64 = AtomicU64::new(0);

fn next_batch_id() -> Result<u64> {
    let now = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos())?;
    let previous = NEXT_BATCH_ID
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |previous| {
            previous.checked_add(1).map(|next| next.max(now))
        })
        .map_err(|_| DatabaseError::ConversionError("Scan batch identifier overflow".into()))?;
    Ok(now.max(previous + 1))
}

pub(crate) struct ClusterScanStore {
    client: Client,
    cluster: String,
    database: String,
    job_id: String,
    epoch: AtomicU64,
    generation: AtomicU8,
    batch_id: u64,
    writes: Arc<NativeWriteGates>,
    schema_ready: Arc<OnceCell<()>>,
}

/// 同一作业内的顺序 quorum 写入按表协调，避免并行 worker 重传整批数据。
#[derive(Default)]
struct NativeWriteGates {
    base: Mutex<()>,
    temporary: Mutex<()>,
    events: Mutex<()>,
}

#[derive(Serialize, Deserialize, clickhouse::Row)]
struct CommittedScan {
    job_id: String,
    generation: u8,
    epoch: u64,
    ver: i64,
}

#[derive(Serialize, clickhouse::Row)]
struct EntryKey {
    job_id: String,
    batch_id: u64,
    relative_path: String,
    version_id: String,
}

/// 顺序 quorum 写入遇到其他任务尚未完成的 quorum 时退避重试；所有目标行均可幂等重放。
pub(crate) async fn retry_quorum<T, F, Fut>(safety: RequestSafety, mut operation: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    if execution_active() {
        return execute_request(safety, operation).await;
    }
    let start = Instant::now();
    loop {
        check_scan_cancellation()?;
        match operation().await {
            Err(DatabaseError::ClickHouseError(ClickHouseError::BadResponse(ref message)))
                if message.contains("UNSATISFIED_QUORUM_FOR_PREVIOUS_WRITE")
                    && start.elapsed() < Duration::from_secs(30) =>
            {
                scan_retry_delay(Duration::from_millis(50)).await?;
            }
            result => return result,
        }
    }
}

impl ClusterScanStore {
    pub(crate) fn batch_writer(&self) -> Self {
        Self {
            client: self.client.clone(),
            cluster: self.cluster.clone(),
            database: self.database.clone(),
            job_id: self.job_id.clone(),
            epoch: AtomicU64::new(self.epoch.load(Ordering::Relaxed)),
            generation: AtomicU8::new(self.generation.load(Ordering::Relaxed)),
            batch_id: 0,
            writes: Arc::clone(&self.writes),
            schema_ready: Arc::clone(&self.schema_ready),
        }
    }

    #[cfg(test)]
    pub(crate) fn new(config: &ClickHouseConfig, cluster: &str, job_id: &str) -> Result<Self> {
        Self::with_client(config, cluster, job_id, base_client(config)?)
    }

    pub(crate) fn with_client(config: &ClickHouseConfig, cluster: &str, job_id: &str, client: Client) -> Result<Self> {
        identifier(cluster)?;
        identifier(&config.database)?;
        let client = client
            .with_option("insert_distributed_sync", "1")
            .with_option("async_insert", "0")
            .with_option("insert_quorum", "auto")
            .with_option("insert_quorum_parallel", "0")
            .with_option("select_sequential_consistency", "1")
            .with_option("load_balancing", "in_order")
            .with_option("prefer_localhost_replica", "0")
            .with_option("skip_unavailable_shards", "0")
            .with_option("optimize_skip_unused_shards", "1")
            .with_option("distributed_product_mode", "local")
            .with_option("distributed_ddl_output_mode", "throw")
            .with_option("distributed_ddl_task_timeout", "60");
        Ok(Self {
            client,
            cluster: cluster.into(),
            database: config.database.clone(),
            job_id: sanitize_job_id(job_id),
            epoch: AtomicU64::new(0),
            generation: AtomicU8::new(0),
            batch_id: 0,
            writes: Arc::new(NativeWriteGates::default()),
            schema_ready: Arc::new(OnceCell::new()),
        })
    }

    pub(crate) async fn ping(&self) -> Result<()> {
        // 集群配置查询本身已经验证连接，执行中的故障探测仍由独立监控负责。
        let count: u64 = self
            .client
            .query("SELECT count() FROM system.clusters WHERE cluster=?")
            .bind(&self.cluster)
            .fetch_quorum_one()
            .await?;
        if count == 0 {
            return Err(DatabaseError::ConfigError(
                "Configured ClickHouse cluster does not exist".into(),
            ));
        }
        Ok(())
    }

    /// 一个 job 固定归属一个 shard，与 DeepSync 一致；不同 job 在 shard 间分布。
    /// 对同一 job 的基线、事件和批次执行本地 JOIN，不跨任务构建全局集合。
    async fn create_table(&self, name: &str, columns: &str, engine: &str, partition: &str, order: &str) -> Result<()> {
        let cluster = identifier(&self.cluster)?;
        let database = identifier(&self.database)?;
        let local = format!("{name}_local");
        let path = format!("/clickhouse/terrasync/{}/{local}/{{shard}}", self.database);
        let sql = format!(
            "CREATE TABLE IF NOT EXISTS {database}.{local} ON CLUSTER {cluster} ({columns}) ENGINE = {engine}('{path}', '{{replica}}') PARTITION BY {partition} ORDER BY {order} SETTINGS allow_nullable_key=1,replicated_deduplication_window=10000"
        );
        self.client.query(&sql).execute_idempotent_scan().await?;
        self.client.query(&format!("CREATE TABLE IF NOT EXISTS {database}.{name} ON CLUSTER {cluster} AS {database}.{local} ENGINE = Distributed({cluster}, {database}, {local}, cityHash64(job_id))")).execute_idempotent_scan().await?;
        Ok(())
    }

    pub(crate) async fn initialize(&self) -> Result<()> {
        // 同一执行及其 writer 共享就绪状态；失败不缓存，后续调用仍可重试。
        self.schema_ready.get_or_try_init(|| self.initialize_schema()).await?;
        Ok(())
    }

    async fn initialize_schema(&self) -> Result<()> {
        let columns = self
            .client
            .query("SELECT name FROM system.columns WHERE database=? AND table='base_local'")
            .bind(&self.database)
            .fetch_quorum_all::<String>()
            .await?;
        if !columns.is_empty()
            && !["job_id", "epoch", "batch_id", "current_state", "is_deleted"]
                .iter()
                .all(|name| columns.iter().any(|column| column == name))
        {
            return Err(DatabaseError::ConfigError(
                "ClickHouse base table belongs to an incompatible schema; use a dedicated TerraSync database".into(),
            ));
        }

        if !columns.is_empty() && self.schema_present_on_all_replicas().await? {
            return Ok(());
        }

        let columns = format!(
            "job_id String, epoch UInt64, batch_id UInt64 DEFAULT 0, ver DateTime64(9) DEFAULT now64(9), is_deleted UInt8 DEFAULT 0, {FILE_SCAN_COLUMNS_DEFINITION}"
        );
        self.create_versioned_table(
            "base",
            &format!("{columns}, INDEX file_handle_idx file_handle TYPE bloom_filter(0.01) GRANULARITY 1"),
            "job_id",
            "(job_id,relative_path,version_id)",
            true,
        )
        .await?;
        self.create_table(
            "scan_resume_batch",
            &columns,
            "ReplicatedMergeTree",
            "(job_id,batch_id)",
            "(job_id,relative_path,version_id)",
        )
        .await?;
        self.create_table(
            "scan_resume_keys",
            "job_id String,batch_id UInt64,relative_path String,version_id String",
            "ReplicatedMergeTree",
            "(job_id,batch_id)",
            "(job_id,relative_path,version_id)",
        )
        .await?;
        let events = format!(
            "job_id String,epoch UInt64,ver DateTime64(9) DEFAULT now64(9),{FILE_INCREMENTAL_SCAN_COLUMNS_DEFINITION}"
        );
        self.create_versioned_table(
            "incremental",
            &events,
            "job_id",
            "(job_id,epoch,operation_type,relative_path,version_id)",
            false,
        )
        .await?;
        self.create_versioned_table(
            "state",
            "job_id String,generation UInt8,epoch UInt64,ver DateTime64(9) DEFAULT now64(9)",
            "job_id",
            "job_id",
            false,
        )
        .await?;
        self.create_checkpoint_table().await?;
        Ok(())
    }

    async fn schema_present_on_all_replicas(&self) -> Result<bool> {
        let tables = [
            "base",
            "base_local",
            "scan_resume_batch",
            "scan_resume_batch_local",
            "scan_resume_keys",
            "scan_resume_keys_local",
            "incremental",
            "incremental_local",
            "state",
            "state_local",
            "scan_resume",
            "scan_resume_local",
        ];
        // 每个副本的同一库内表名唯一。按配置的副本总数核对，避免只检查入口节点。
        let (present, replicas): (u64, u64) = self
            .client
            .query(
                "SELECT count(), ifNull((SELECT count() FROM system.clusters WHERE cluster=?),0) \
             FROM clusterAllReplicas(?,system.tables) WHERE database=? AND name IN ?",
            )
            .bind(&self.cluster)
            .bind(&self.cluster)
            .bind(&self.database)
            .bind(tables)
            .fetch_quorum_one()
            .await?;
        Ok(replicas > 0 && present == replicas * tables.len() as u64)
    }

    async fn create_versioned_table(
        &self, name: &str, columns: &str, partition: &str, order: &str, tombstones: bool,
    ) -> Result<()> {
        let cluster = identifier(&self.cluster)?;
        let database = identifier(&self.database)?;
        let local = format!("{name}_local");
        let deleted = if tombstones { ",is_deleted" } else { "" };
        let path = format!("/clickhouse/terrasync/{}/{local}/{{shard}}", self.database);
        self.client.query(&format!("CREATE TABLE IF NOT EXISTS {database}.{local} ON CLUSTER {cluster} ({columns}) ENGINE = ReplicatedReplacingMergeTree('{path}','{{replica}}',ver{deleted}) PARTITION BY {partition} ORDER BY {order} SETTINGS allow_nullable_key=1")).execute_scan().await?;
        self.client.query(&format!("CREATE TABLE IF NOT EXISTS {database}.{name} ON CLUSTER {cluster} AS {database}.{local} ENGINE = Distributed({cluster},{database},{local},cityHash64(job_id))")).execute_scan().await?;
        Ok(())
    }

    async fn create_checkpoint_table(&self) -> Result<()> {
        let columns = "job_id String,id UInt8,schema_version UInt8,version UInt64,request_key String,generation UInt8,incremental Bool,phase UInt8,event_time Int64,observed_entries UInt64,checkpoint Array(UInt8),statistics String DEFAULT '',baseline_snapshot String DEFAULT '',checkpoint_snapshot String DEFAULT ''";
        let cluster = identifier(&self.cluster)?;
        let database = identifier(&self.database)?;
        let path = format!("/clickhouse/terrasync/{}/scan_resume_local/{{shard}}", self.database);
        self.client.query(&format!("CREATE TABLE IF NOT EXISTS {database}.scan_resume_local ON CLUSTER {cluster} ({columns}) ENGINE = ReplicatedReplacingMergeTree('{path}','{{replica}}',version) PARTITION BY job_id ORDER BY job_id")).execute_scan().await?;
        self.client.query(&format!("CREATE TABLE IF NOT EXISTS {database}.scan_resume ON CLUSTER {cluster} AS {database}.scan_resume_local ENGINE = Distributed({cluster},{database},scan_resume_local,cityHash64(job_id))")).execute_scan().await?;
        Ok(())
    }

    pub(crate) async fn clear_job(&self) -> Result<()> {
        let database = identifier(&self.database)?;
        let cluster = identifier(&self.cluster)?;
        for table in ["base_local", "incremental_local", "state_local", "scan_resume_local"] {
            let exists: u64 = self
                .client
                .query("SELECT count() FROM clusterAllReplicas(?,system.tables) WHERE database=? AND name=?")
                .bind(&self.cluster)
                .bind(&self.database)
                .bind(table)
                .fetch_quorum_one()
                .await?;
            if exists > 0 {
                self.client
                    .query(&format!(
                        "ALTER TABLE {database}.{table} ON CLUSTER {cluster} DROP PARTITION ?"
                    ))
                    .bind(&self.job_id)
                    .execute_scan()
                    .await?;
            }
        }
        self.cleanup_abandoned_batches().await
    }

    async fn cleanup_abandoned_batches(&self) -> Result<()> {
        let database = identifier(&self.database)?;
        let tables = ["scan_resume_batch", "scan_resume_keys"];
        // 正常扫描已核对两张暂存表。清除未初始化或只建了一部分表的作业时才探测表名。
        let present = if self.schema_ready.get().is_some() {
            None
        } else {
            Some(
                self.client
                    .query("SELECT name FROM system.tables WHERE database=? AND name IN ?")
                    .bind(&self.database)
                    .bind(tables)
                    .fetch_quorum_all::<String>()
                    .await?,
            )
        };
        let mut selects = Vec::new();
        for (index, table) in tables.iter().enumerate() {
            if present
                .as_ref()
                .is_some_and(|names| !names.iter().any(|name| name == table))
            {
                continue;
            }
            selects.push(format!(
                "SELECT DISTINCT toUInt8({index}) AS stage, batch_id FROM {database}.{table} WHERE job_id=?"
            ));
        }
        if selects.is_empty() {
            return Ok(());
        }
        let mut query = self.client.query(&selects.join(" UNION ALL "));
        for _ in &selects {
            query = query.bind(&self.job_id);
        }
        let partitions = query.fetch_quorum_all::<(u8, u64)>().await?;
        // 各分区独立且不再有写入者。只并发清理一组，失败后等齐在途请求再返回。
        for group in partitions.chunks(4) {
            let mut batches = [Vec::new(), Vec::new()];
            for &(stage, batch) in group {
                batches
                    .get_mut(usize::from(stage))
                    .ok_or_else(|| DatabaseError::ConversionError("Unknown scan staging table".into()))?
                    .push(batch);
            }
            let (a, b) = tokio::join!(
                self.drop_staging_partitions(tables[0], &batches[0]),
                self.drop_staging_partitions(tables[1], &batches[1])
            );
            // 同组的取消不能掩盖实际数据库错误。
            if let Some(error) = [a, b]
                .into_iter()
                .filter_map(Result::err)
                .min_by_key(DatabaseError::is_confirmed_scan_cancellation)
            {
                return Err(error);
            }
        }
        Ok(())
    }

    pub(crate) async fn load_resume_state(&self) -> Result<Option<ScanResumeState>> {
        startup_stage("schema", self.initialize()).await?;
        startup_stage("staging", self.cleanup_abandoned_batches()).await?;
        startup_stage("manifest", self.read_resume_state()).await
    }

    async fn read_resume_state(&self) -> Result<Option<ScanResumeState>> {
        let database = identifier(&self.database)?;
        let row = self
            .client
            .query(&format!(
                "SELECT id,schema_version,version,request_key,generation,incremental,phase,event_time,\
             observed_entries,checkpoint,statistics,baseline_snapshot,checkpoint_snapshot \
             FROM {database}.scan_resume FINAL WHERE job_id=?"
            ))
            .bind(&self.job_id)
            .fetch_quorum_one::<ScanResumeState>()
            .await;
        match row {
            Ok(state) => {
                state.validate(&state.request_key)?;
                if state.event_time < 0 {
                    return Err(DatabaseError::ConversionError("Negative scan epoch".into()));
                }
                self.epoch.store(state.event_time as u64, Ordering::Relaxed);
                Ok(Some(state))
            }
            Err(DatabaseError::ClickHouseError(ClickHouseError::RowNotFound)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    pub(crate) async fn save_resume_state(&self, state: &ScanResumeState) -> Result<()> {
        let client = idempotent_insert_client(&self.client);
        retry_quorum(RequestSafety::IdempotentWrite, || async {
            self.epoch.store(state.event_time as u64, Ordering::Relaxed);
            self.generation.store(state.generation, Ordering::Relaxed);
            let mut insert = client.insert::<ClusterScanResumeState>("scan_resume").await?;
            insert
                .write(&ClusterScanResumeState::new(self.job_id.clone(), state.clone()))
                .await?;
            insert.end().await?;
            Ok(())
        })
        .await
    }

    async fn committed(&self) -> Result<Option<CommittedScan>> {
        let database = identifier(&self.database)?;
        match self
            .client
            .query(&format!(
                "SELECT job_id,generation,epoch,ver FROM {database}.state FINAL WHERE job_id=?"
            ))
            .bind(&self.job_id)
            .fetch_quorum_one::<CommittedScan>()
            .await
        {
            Ok(row) => Ok(Some(row)),
            Err(DatabaseError::ClickHouseError(ClickHouseError::RowNotFound)) => Ok(None),
            Err(e) => Err(e),
        }
    }
    pub(crate) async fn resume_execution_is_incremental(&self) -> Result<bool> {
        let database = identifier(&self.database)?;
        let exists: u64 = self
            .client
            .query("SELECT count() FROM system.tables WHERE database=? AND name='scan_resume'")
            .bind(&self.database)
            .fetch_quorum_one()
            .await?;
        if exists == 0 {
            return Ok(false);
        }
        match self
            .client
            .query(&format!(
                "SELECT incremental,phase FROM {database}.scan_resume FINAL WHERE job_id=?"
            ))
            .bind(&self.job_id)
            .fetch_quorum_one::<(bool, u8)>()
            .await
        {
            Ok((incremental, phase)) if ScanResumeState::is_active_phase(phase) => return Ok(incremental),
            Ok(_) | Err(DatabaseError::ClickHouseError(ClickHouseError::RowNotFound)) => {}
            Err(error) => return Err(error),
        }
        self.has_baseline().await
    }
    pub(crate) async fn has_baseline(&self) -> Result<bool> {
        Ok(self.committed().await?.is_some())
    }
    pub(crate) async fn results_exist(&self) -> Result<bool> {
        let database = identifier(&self.database)?;
        // 共享表不能按表是否存在判定 job 是否已有基线。
        let count: u64 = self
            .client
            .query(&format!(
                "SELECT count() FROM {database}.scan_resume FINAL WHERE job_id=?"
            ))
            .bind(&self.job_id)
            .fetch_quorum_one()
            .await?;
        Ok(count > 0)
    }
    pub(super) async fn begin_scan_generation(&self, now: i64) -> Result<ScanGenerationStart> {
        let committed = self.committed().await?.map_or(0, |state| state.generation);
        let generation = 1u8.checked_sub(committed).ok_or_else(|| {
            DatabaseError::ConversionError(format!(
                "Invalid committed scan generation {committed}; expected 0 or 1"
            ))
        })?;
        check_scan_cancellation()?;
        // 启动时已清理遗留分区。按 job_id 分片且 FINAL 后只剩一行，时间和版本取自同一行。
        let previous = self.read_resume_state().await?;
        ScanGenerationStart::from_manifest(generation, previous, now)
    }
    pub(crate) async fn restore_resume_generation(&self, state: &ScanResumeState) -> Result<bool> {
        self.epoch.store(state.event_time as u64, Ordering::Relaxed);
        self.generation.store(state.generation, Ordering::Relaxed);
        self.persisted_scan_matches_commit(state).await
    }

    pub(crate) async fn persisted_scan_matches_commit(&self, state: &ScanResumeState) -> Result<bool> {
        match self.committed().await? {
            Some(committed) => state.matches_commit(committed.generation, i64::try_from(committed.epoch)?),
            None => Ok(false),
        }
    }

    pub(crate) fn persisted_scan_commit_query(&self, state: &ScanResumeState) -> Query {
        let client = idempotent_insert_client(&self.client);
        client
            .query(
                "INSERT INTO state (job_id,generation,epoch,ver) \
                 SELECT ?,?,?,fromUnixTimestamp64Nano(?) WHERE throwIf((SELECT argMax(tuple(event_time,generation,phase,version),version) \
                 FROM scan_resume WHERE job_id=?) != tuple(?,?,?,?), 'Scan manifest changed before commit')=0",
            )
            .bind(&self.job_id)
            .bind(state.generation)
            .bind(state.event_time)
            .bind(state.event_time)
            .bind(&self.job_id)
            .bind(state.event_time)
            .bind(state.generation)
            .bind(state.phase)
            .bind(state.version)
    }

    pub(crate) async fn prepare_incremental(&self) -> Result<()> {
        Ok(())
    }

    pub(crate) async fn begin_resume_batch(&mut self, keys: &[Arc<ObservedEntry>]) -> Result<()> {
        check_scan_cancellation()?;
        let previous = self.batch_id;
        self.batch_id = next_batch_id()?;
        if previous == 0 {
            return self.write_native_keys(keys).await;
        }
        // 旧分区已完成比较，新键写入独立分区。即使一项失败也等待另一项收尾。
        let previous = [previous];
        let (cleanup, staged) = tokio::join!(
            self.drop_staging_partitions("scan_resume_batch", &previous),
            self.write_native_keys(keys)
        );
        match (cleanup, staged) {
            // 清理被取消时，保留同时发生的实际写入错误。
            (Err(error), Err(write)) if error.is_confirmed_scan_cancellation() => Err(write),
            (cleanup, staged) => cleanup.and(staged),
        }
    }
    async fn drop_staging_partitions(&self, table: &str, batches: &[u64]) -> Result<()> {
        if batches.is_empty() {
            return Ok(());
        }
        let database = identifier(&self.database)?;
        let cluster = identifier(&self.cluster)?;
        // 启动时排空旧执行后再清理；轮换时已分配独立编号。重试始终限定到同一作业、表和分区集合。
        let drops = vec!["DROP PARTITION (?,?)"; batches.len()].join(", ");
        let mut query = self.client.query(&format!(
            "ALTER TABLE {database}.{table}_local ON CLUSTER {cluster} {drops}"
        ));
        for &batch in batches {
            query = query.bind(&self.job_id).bind(batch);
        }
        query.execute_idempotent_scan().await?;
        Ok(())
    }
    pub(crate) async fn cleanup_resume_batch(&self) -> Result<()> {
        self.cleanup_abandoned_batches().await
    }

    pub(crate) async fn delete_resume_entries(&self, entries: &[(String, String)]) -> Result<()> {
        retry_quorum(RequestSafety::UnconfirmedWrite, || async move {

        let database = identifier(&self.database)?;
        if entries.is_empty() {
            return Ok(());
        }
        let keys_id = u64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                ?
                .as_nanos(),
        )
        ?;
        let mut insert = self.client.insert::<EntryKey>("scan_resume_keys").await?;
        for (path, version) in entries {
            insert
                .write(&EntryKey {
                    job_id: self.job_id.clone(),
                    batch_id: keys_id,
                    relative_path: path.clone(),
                    version_id: version.clone(),
                })
                .await?;
        }
        insert.end().await?;
        let columns = FILE_SCAN_COLUMNS_LIST;
        self.client.query(&format!("INSERT INTO {database}.base (job_id,epoch,ver,is_deleted,{columns}) SELECT job_id,?,fromUnixTimestamp64Nano(?),1,{columns} FROM {database}.base FINAL WHERE job_id=? AND is_deleted=0 AND epoch!=? AND (relative_path,version_id) IN (SELECT relative_path,version_id FROM {database}.scan_resume_keys WHERE job_id=? AND batch_id=?)")).bind(self.epoch.load(Ordering::Relaxed)).bind(self.epoch.load(Ordering::Relaxed) as i64).bind(&self.job_id).bind(self.epoch.load(Ordering::Relaxed)).bind(&self.job_id).bind(keys_id).execute_scan().await?;
        self.client
            .query(&format!(
                "ALTER TABLE {database}.scan_resume_keys_local ON CLUSTER {} DROP PARTITION (?,?)",
                identifier(&self.cluster)?
            ))
            .bind(&self.job_id)
            .bind(keys_id)
            .execute_scan()
            .await?;
        Ok(())

        }).await
    }
}

#[cfg(test)]
mod tests;

mod native;
