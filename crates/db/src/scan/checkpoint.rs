//! 扫描检查点的不可变元数据快照。先确认 base/events，最后提交引用二者的 manifest。
//! 所有暂存均位于 ClickHouse；恢复两表可重试，恢复结束前不得开始新的扫描写入。
#[cfg(test)]
mod tests;

use crate::execution::queries::{
    ScanExecute, check_scan_cancellation, current_execution, job_query_prefix, scan_retry_delay,
};
use crate::execution::{ScanDatabaseExecution, queries::execute_request, recovery::RequestSafety};
use crate::execution::{
    read::QuorumRead,
    serving::{self, ReplicaSync},
};
use crate::scan::ScanResumeState;
use crate::{ClickHouseConfig, DatabaseError, Result, execution::base_client, schema::identifier};
use clickhouse::{
    Client,
    error::Error as ClickHouseError,
    query::Query,
    sql::{Bind, Identifier},
};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::Mutex, time::timeout};
use utils::sanitize_job_id;
use uuid::Uuid;

#[derive(Clone)]
pub(super) struct ScanCuts {
    client: Client,
    database: String,
    job: String,
    prefix: String,
    cluster: Option<String>,
    comment: String,
    prior_execution: Arc<Mutex<Option<ScanDatabaseExecution>>>,
}

impl ScanCuts {
    pub(super) async fn ensure_metadata_available(config: &ClickHouseConfig, job: &str) -> Result<()> {
        let cuts = Self::new(config, job, "")?;
        let table = if cuts.cluster.is_some() {
            "scan_resume".into()
        } else {
            format!("scan_resume_{}", cuts.job)
        };
        if !cuts.table_exists(&table).await? {
            return Ok(());
        }
        let scope = if cuts.cluster.is_some() { "job_id=?" } else { "id=1" };
        let client = cuts
            .client
            .clone()
            .with_option("select_sequential_consistency", "1")
            .with_option("insert_quorum_parallel", "0");
        let query = client.query(&format!(
            "SELECT phase FROM {} FINAL WHERE {scope} ORDER BY version DESC LIMIT 1",
            cuts.qualified(&table)?
        ));
        let query = if cuts.cluster.is_some() {
            query.bind(&cuts.job)
        } else {
            query
        };
        match query.fetch_quorum_one::<u8>().await {
            Ok(phase) if ScanResumeState::is_active_phase(phase) => Err(DatabaseError::TransactionError(
                "This database job has an unfinished scan; resume or reset it before other metadata operations".into(),
            )),
            Err(DatabaseError::ClickHouseError(ClickHouseError::RowNotFound)) | Ok(_) => Ok(()),
            Err(error) => Err(error),
        }
    }
    pub(super) fn new(config: &ClickHouseConfig, job: &str, comment: &str) -> Result<Self> {
        Self::with_client(config, job, comment, base_client(config)?)
    }

    pub(super) fn with_client(config: &ClickHouseConfig, job: &str, comment: &str, client: Client) -> Result<Self> {
        let job = sanitize_job_id(job);
        let prefix = format!("scan_cut_{}_", &blake3::hash(job.as_bytes()).to_hex()[..16]);
        Ok(Self {
            client: client
                .with_option("log_comment", comment)
                .with_option("distributed_ddl_task_timeout", "60")
                .with_option("distributed_ddl_output_mode", "throw")
                .with_option("skip_unavailable_shards", "0"),
            database: config.database.clone(),
            cluster: config
                .cluster_name()?
                .filter(|name| !name.is_empty())
                .map(str::to_owned),
            job,
            prefix,
            comment: comment.to_owned(),
            prior_execution: Arc::new(Mutex::new(None)),
        })
    }

    fn name(&self, token: &str, events: bool) -> Result<String> {
        if token.len() != 32 || !token.bytes().all(|value| value.is_ascii_hexdigit()) {
            return Err(DatabaseError::TransactionError(
                "Missing or invalid scan metadata snapshot".into(),
            ));
        }
        // 封存、存在性检查和恢复只操作物理表，集群无需为每个快照创建 Distributed 表。
        let kind = if events { "events" } else { "base" };
        let suffix = if self.cluster.is_some() { "_local" } else { "" };
        Ok(format!("{}{token}_{kind}{suffix}", self.prefix))
    }

    fn qualified(&self, table: &str) -> Result<String> {
        let mut database = String::new();
        Identifier(&self.database)
            .write(&mut database)
            .map_err(DatabaseError::ConfigError)?;
        // 这是 Query 的模板片段；库名中的问号须保留为字面量，而非 bind 占位符。
        Ok(format!("{}.{}", database.replace('?', "??"), identifier(table)?))
    }

    fn owns_snapshot(&self, table: &str) -> bool {
        let Some(rest) = table.strip_prefix(&self.prefix) else {
            return false;
        };
        let suffixes = if self.cluster.is_some() {
            ["_base_local", "_events_local"]
        } else {
            ["_base", "_events"]
        };
        suffixes.iter().any(|suffix| {
            rest.strip_suffix(suffix)
                .is_some_and(|token| token.len() == 32 && token.bytes().all(|value| value.is_ascii_hexdigit()))
        })
    }

    fn source(&self, events: bool) -> String {
        let table = if events { "incremental" } else { "base" };
        match self.cluster {
            Some(_) => format!("{table}_local"),
            None => format!("{table}_{}", self.job),
        }
    }

    fn on_cluster(&self) -> Result<String> {
        self.cluster.as_deref().map_or_else(
            || Ok(String::new()),
            |name| Ok(format!(" ON CLUSTER {}", identifier(name)?)),
        )
    }

    async fn synchronize(&self, table: &str, partition: Option<&str>, budget: &mut ReplicaSync) -> Result<()> {
        if let Some(cluster) = &self.cluster {
            serving::synchronize(
                &self.client,
                cluster,
                &self.database,
                table,
                partition,
                &self.qualified(table)?,
                budget,
            )
            .await?;
        }
        Ok(())
    }

    /// 调用方已排空所有 writer；两个快照确认后才允许保存游标和统计。
    pub(super) async fn capture(&self) -> Result<String> {
        // 读取先按自身语义恢复；确认成功后，正常的快照构造不再消耗该读取的恢复窗口。
        self.ensure_prior_execution_quiescent().await?;
        // writer 屏障保持 working 不变；失败尝试只留下未发布的独立 UUID 快照，可整体重启。
        // 同时封存两张表，包含各自的同步和复制检查。每次封存只分配一次，
        // 避免两个并行 Future 的大小沿请求重试和扫描启动链逐层放大。
        // 外层请求按顺序重试。锁只属于这次封存，让每次异步调用独占上次的状态。
        let tables = Mutex::new([ReplicaSync::default(), ReplicaSync::default()]);
        execute_request(RequestSafety::IsolatedRestart, || Box::pin(self.capture_once(&tables))).await
    }

    pub(super) async fn ensure_prior_execution_quiescent(&self) -> Result<()> {
        let Some(execution) = current_execution() else {
            return self.await_prior_operations().await;
        };
        let mut prior = self.prior_execution.lock().await;
        if !prior
            .as_ref()
            .is_some_and(|previous| previous.same_execution(&execution))
        {
            // 只复用当前执行已成功取得的前次执行排空证明；恢复内部仍实时排空。
            self.await_prior_operations().await?;
            *prior = Some(execution);
        }
        Ok(())
    }

    async fn capture_once(&self, tables: &Mutex<[ReplicaSync; 2]>) -> Result<String> {
        let mut tables = tables.lock().await;
        let [base, events] = &mut *tables;
        // 到期只阻止整轮重入。报告上次真正失败的源表或 UUID 快照，不能假定源表落后。
        if base.expired() || events.expired() {
            Self::check_pair(base.check_restart(), events.check_restart())?;
        }
        let token = Uuid::new_v4().simple().to_string();
        let (base_cut, events_cut) = (self.name(&token, false)?, self.name(&token, true)?);
        let (source_base, source_events) = (self.source(false), self.source(true));
        let (left, right) = tokio::join!(
            self.clone_table(&source_base, &base_cut, false, base),
            self.clone_table(&source_events, &events_cut, true, events),
        );
        Self::check_pair(left, right)?;
        Ok(token)
    }

    // 并行两侧必须分别保留。只有两侧都允许重试或都确认取消，才能按相应状态处理。
    fn check_pair(base: Result<()>, events: Result<()>) -> Result<()> {
        match (base, events) {
            (Err(base), Err(events)) => {
                // 诊断分类和标准错误链使用相同的主因。先报告实际请求的确定失败，
                // 再报告连接故障。未发出同步或同伴取消都不能掩盖实际请求的错误。
                let secondary = |error: &DatabaseError| {
                    (
                        error.is_confirmed_scan_cancellation(),
                        matches!(error, DatabaseError::ReplicaSyncNotStarted { .. }),
                        error.is_transient_connectivity_failure(),
                    )
                };
                let (side, source, other) = if secondary(&base) <= secondary(&events) {
                    ("base", base, events)
                } else {
                    ("events", events, base)
                };
                Err(DatabaseError::SnapshotPairFailed {
                    side,
                    source: Box::new(source),
                    other: Box::new(other),
                })
            }
            (left, right) => left.and(right),
        }
    }

    async fn clone_table(&self, source: &str, cut: &str, events: bool, state: &mut ReplicaSync) -> Result<()> {
        let ready = self.synchronize(source, Some(&self.job), state).await;
        state.observe(source, ready)?;
        state.observe(cut, self.copy_partition(source, cut, events).await)
    }

    async fn copy_partition(&self, source: &str, cut: &str, events: bool) -> Result<()> {
        if self.cluster.is_none() {
            let (source, cut) = (self.qualified(source)?, self.qualified(cut)?);
            self.client
                .query(&format!("CREATE TABLE {cut} AS {source}"))
                .execute_scan()
                .await?;
            self.client
                .query(&format!("ALTER TABLE {cut} ATTACH PARTITION ALL FROM {source}"))
                .execute_scan()
                .await?;
            return Ok(());
        }
        let (target, original) = (self.qualified(cut)?, self.qualified(source)?);
        let path = format!("/clickhouse/deepsync/{}/{cut}/{{shard}}", self.database);
        let tombstone = if events { "" } else { ",is_deleted" };
        self.client
            .query(&format!(
                "CREATE TABLE {target}{} AS {original} ENGINE=ReplicatedReplacingMergeTree('{path}','{{replica}}',ver{tombstone})",
                self.on_cluster()?
            ))
            .execute_scan()
            .await?;
        // 共享表只克隆当前 job 的分区；绝不能克隆其他任务或交换整张共享表。
        self.client
            .query(&format!(
                "ALTER TABLE {target}{} ATTACH PARTITION ? FROM {original}",
                self.on_cluster()?
            ))
            .bind(&self.job)
            .execute_scan()
            .await?;
        self.synchronize(cut, None, &mut ReplicaSync::default()).await
    }

    async fn table_exists(&self, table: &str) -> Result<bool> {
        let count: u64 = self
            .client
            .query("SELECT count() FROM system.tables WHERE database=? AND name=?")
            .bind(&self.database)
            .bind(table)
            .fetch_quorum_one()
            .await?;
        Ok(count == 1)
    }

    /// 先验证两个快照均存在再修改 working；任一阶段失败后再次调用可恢复到同一事实。
    pub(super) async fn restore(&self, token: &str) -> Result<()> {
        self.await_prior_operations().await?;
        let pair = [self.name(token, false)?, self.name(token, true)?];
        for table in &pair {
            if !self.table_exists(table).await? {
                return Err(DatabaseError::TransactionError(
                    "Saved scan metadata snapshot is missing; refusing partial recovery".into(),
                ));
            }
            self.synchronize(table, None, &mut ReplicaSync::default()).await?;
        }
        for (events, table) in [false, true].into_iter().zip(pair) {
            self.restore_table(&table, &self.source(events)).await?;
        }
        Ok(())
    }

    async fn restore_table(&self, cut: &str, source_local: &str) -> Result<()> {
        let source = self.qualified(source_local)?;
        let cut = self.qualified(cut)?;
        // 不依赖新版本的空分区 REPLACE 选项；恢复期间 working 仅供本执行访问。
        // 中途失败再次从同一不可变 cut 重建，空快照也可以准确清除未确认尾部。
        let partition = if self.cluster.is_some() { "?" } else { "tuple()" };
        let drop_client = self.client.clone().with_option("max_partition_size_to_drop", "0");
        let query = drop_client.query(&format!(
            "ALTER TABLE {source}{} DROP PARTITION {partition}",
            self.on_cluster()?
        ));
        let query = if self.cluster.is_some() {
            query.bind(&self.job)
        } else {
            query
        };
        serving::execute_strict(&self.client, self.cluster.as_deref(), query).await?;
        self.await_prior_operations().await?;
        let partition = if self.cluster.is_some() { "?" } else { "ALL" };
        let query = self.client.query(&format!(
            "ALTER TABLE {source}{} ATTACH PARTITION {partition} FROM {cut}",
            self.on_cluster()?
        ));
        let query = if self.cluster.is_some() {
            query.bind(&self.job)
        } else {
            query
        };
        serving::execute_strict(&self.client, self.cluster.as_deref(), query).await?;
        self.await_prior_operations().await?;
        self.synchronize(source_local, Some(&self.job), &mut ReplicaSync::default())
            .await
    }

    /// HTTP 查询退出后，DDL/mutation 仍可能在服务端执行。跨执行按稳定 job 标签排空，
    /// 旧 reset 及最终化 DELETE 也必须先结束，不能只等待分区恢复语句。
    pub(super) async fn await_prior_operations(&self) -> Result<()> {
        let start = Instant::now();
        let mut wait = Duration::ZERO;
        let mut poll = 0_u32;
        loop {
            check_scan_cancellation()?;
            poll += 1;
            let remaining = Duration::from_secs(30).saturating_sub(start.elapsed());
            // 旧提交者可能产生 DDL，DDL 又可能产生 mutation。上游未排空时，
            // 下游结果无法作为排空证明，留到下一轮从提交者开始重新检查。
            let mut stage = "submitters";
            let checks = async {
                let started = Instant::now();
                let submitters = self.pending_submitters().await?;
                stage = "ddl";
                let submitted = Instant::now();
                let ddl_checked = submitters == 0 && self.cluster.is_some();
                let ddl = if ddl_checked { self.pending_ddl().await? } else { 0 };
                stage = "mutations";
                let queued = Instant::now();
                let mutations_checked = submitters == 0 && ddl == 0;
                let mutations = if mutations_checked {
                    self.pending_mutations().await?
                } else {
                    0
                };
                tracing::debug!(
                    poll,
                    wait_ms = wait.as_millis(),
                    submitters_ms = (submitted - started).as_millis(),
                    ddl_ms = if ddl_checked {
                        (queued - submitted).as_millis()
                    } else {
                        0
                    },
                    mutations_ms = if mutations_checked {
                        queued.elapsed().as_millis()
                    } else {
                        0
                    },
                    submitters,
                    ddl,
                    mutations,
                    ddl_checked,
                    mutations_checked,
                    "Scan drain poll"
                );
                Ok::<_, DatabaseError>(submitters.saturating_add(ddl).saturating_add(mutations))
            };
            let pending = timeout(remaining.min(Duration::from_secs(5)), checks)
                .await
                .map_err(|_| {
                    DatabaseError::TransactionError("Timed out checking previous scan database operations".into())
                })
                .flatten()
                .inspect_err(|_| {
                    tracing::debug!(
                        poll,
                        stage,
                        elapsed_ms = start.elapsed().as_millis(),
                        "Scan drain failed"
                    );
                })?;
            if pending == 0 {
                return Ok(());
            }
            if start.elapsed() >= Duration::from_secs(30) {
                return Err(DatabaseError::TransactionError(
                    "Previous scan database operations are still pending; refusing new writes".into(),
                ));
            }
            let waiting = Instant::now();
            scan_retry_delay(Duration::from_millis(50)).await?;
            wait = waiting.elapsed();
        }
    }

    fn pending_query(&self, source: &str) -> Query {
        match &self.cluster {
            Some(cluster) => serving::count_query(&self.client, cluster, source),
            None => self.client.query(&format!("SELECT count() FROM {source}")),
        }
    }

    async fn pending_count(&self, query: Query) -> Result<u64> {
        match &self.cluster {
            Some(_) => serving::full_count(query).await,
            None => query.fetch_quorum_one().await,
        }
    }

    async fn pending_submitters(&self) -> Result<u64> {
        let query = self
            .pending_query(
                "system.processes WHERE startsWith(Settings['log_comment'],?) AND Settings['log_comment']!=?",
            )
            .bind(job_query_prefix(&self.database, &self.job))
            .bind(&self.comment);
        self.pending_count(query).await
    }

    async fn pending_ddl(&self) -> Result<u64> {
        let Some(cluster) = &self.cluster else {
            return Ok(0);
        };
        // 标签已包含库和作业身份。没有标签的旧 DDL 还要匹配完整库名及作业字面量；
        // 队列可能已去掉库名反引号，裸名左侧要保留边界，不能误匹配同后缀的库。
        self.client
            .query(
                "SELECT count() FROM system.distributed_ddl_queue
                 WHERE cluster=? AND (status IS NULL OR status NOT IN ('Finished','Removing'))
                   AND (startsWith(settings['log_comment'],?)
                        OR ((position(query,?)>0 OR position(query,?)>0) AND position(query,?)>0))",
            )
            .bind(cluster)
            .bind(job_query_prefix(&self.database, &self.job))
            .bind(format!("{}.", identifier(&self.database)?))
            .bind(format!(" {}.", self.database))
            .bind(format!("'{}'", self.job))
            .fetch_quorum_one()
            .await
    }

    async fn pending_mutations(&self) -> Result<u64> {
        let scope = if self.cluster.is_some() {
            " AND position(command,?)>0"
        } else {
            ""
        };
        let query = self
            .pending_query(&format!(
                "system.mutations WHERE database=? AND table IN (?,?) AND NOT is_done{scope}"
            ))
            .bind(&self.database)
            .bind(self.source(false))
            .bind(self.source(true));
        let query = if self.cluster.is_some() {
            query.bind(format!("'{}'", self.job))
        } else {
            query
        };
        self.pending_count(query).await
    }

    /// manifest 确认之后清理未引用对象；清理失败不允许撤销已经确认的 checkpoint。
    pub(super) async fn cleanup(&self, keep: &[&str]) -> Result<()> {
        check_scan_cancellation()?;
        let source = match &self.cluster {
            Some(cluster) => format!("clusterAllReplicas({}, system.tables)", identifier(cluster)?),
            None => "system.tables".to_owned(),
        };
        let tables = self
            .client
            .query(&format!(
                "SELECT DISTINCT name FROM {source} WHERE database=? AND startsWith(name,?)"
            ))
            .bind(&self.database)
            .bind(&self.prefix)
            .fetch_quorum_all::<String>()
            .await?;
        let mut statements = Vec::new();
        for table in tables {
            if !self.owns_snapshot(&table) {
                continue;
            }
            if keep
                .iter()
                .any(|token| !token.is_empty() && table.starts_with(&format!("{}{token}_", self.prefix)))
            {
                continue;
            }
            statements.push(format!(
                "DROP TABLE IF EXISTS {}{} SYNC",
                self.qualified(&table)?,
                self.on_cluster()?
            ));
        }
        // 这些表已无 manifest 引用，最多四个独立 DROP 并行；任一失败也等待同组全部结束。
        for group in statements.chunks(4) {
            let (first, second, third, fourth) = tokio::join!(
                self.drop_snapshot(group.first()),
                self.drop_snapshot(group.get(1)),
                self.drop_snapshot(group.get(2)),
                self.drop_snapshot(group.get(3)),
            );
            first?;
            second?;
            third?;
            fourth?;
        }
        Ok(())
    }
    async fn drop_snapshot(&self, statement: Option<&String>) -> Result<()> {
        if let Some(statement) = statement {
            // 仅处理无 manifest 引用且名称永不复用的 UUID 对象；重复 DROP 不会影响新 cut。
            self.client
                .clone()
                .with_option("max_table_size_to_drop", "0")
                .query(statement)
                .execute_idempotent_scan()
                .await?;
        }
        Ok(())
    }

    pub(super) async fn drop_single_scan_table(&self, table: &str) -> Result<()> {
        self.client
            .clone()
            .with_option("max_table_size_to_drop", "0")
            .query(&format!("DROP TABLE IF EXISTS {}", self.qualified(table)?))
            .execute_idempotent_scan()
            .await?;
        Ok(())
    }
}
