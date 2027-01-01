//! 通用目录的部署差异：业务查询复用同一投影，集群 DDL 和物理表名只在这里出现。

use clickhouse::Client;
use std::{collections::HashSet, time::Duration};
use tokio::{sync::MutexGuard, time::Instant};
use uuid::Uuid;

use super::ClickHouseDatabase;
use super::lifecycle::CopyFactRange;
use crate::config::ClickHouseConfig;
use crate::error::{DatabaseError, Result, TemporaryPart};
use crate::execution::queries::{ScanExecute, check_scan_cancellation, current_execution};
use crate::execution::read::QuorumRead;
use crate::execution::recovery::drop_before;
use crate::execution::{WriteQuorum, serving};
use crate::schema::identifier;
use crate::schema::records::ExcludeRecord;

// 普通请求默认禁用去重；只有显式 token 的写入启用该建表能力。
pub(super) const SINGLE_WRITE_SETTINGS: &str = "non_replicated_deduplication_window=10000";

#[derive(Clone)]
pub(super) struct ClusterCatalogue {
    cluster: String,
    database: String,
    job_id: String,
}

#[derive(Clone, Copy)]
pub(super) enum CatalogueEngine {
    Replacing,
    ReplacingVersion(&'static str),
    Temporary,
}

impl CatalogueEngine {
    fn name(self, replicated: bool) -> &'static str {
        match (self, replicated) {
            (Self::Replacing | Self::ReplacingVersion(_), false) => "ReplacingMergeTree",
            (Self::Replacing | Self::ReplacingVersion(_), true) => "ReplicatedReplacingMergeTree",
            (Self::Temporary, false) => "MergeTree",
            (Self::Temporary, true) => "ReplicatedMergeTree",
        }
    }

    fn version(self) -> Result<String> {
        match self {
            Self::ReplacingVersion(column) => identifier(column),
            Self::Replacing | Self::Temporary => Ok(String::new()),
        }
    }
}

impl ClusterCatalogue {
    pub(super) fn from_config(config: &ClickHouseConfig, job_id: &str) -> Result<Option<Self>> {
        let cluster = config.cluster_name()?;
        cluster
            .map(|cluster| {
                identifier(&config.database)?;
                Ok(Self {
                    cluster: cluster.into(),
                    database: config.database.clone(),
                    job_id: job_id.into(),
                })
            })
            .transpose()
    }

    pub(super) fn client(&self, client: Client) -> Client {
        client
            .with_option("insert_distributed_sync", "1")
            .with_option("async_insert", "0")
            .with_option("insert_quorum", "auto")
            .with_option("insert_quorum_parallel", "0")
            .with_option("select_sequential_consistency", "1")
            .with_option("prefer_localhost_replica", "0")
            .with_option("load_balancing", "in_order")
            .with_option("skip_unavailable_shards", "0")
            .with_option("distributed_product_mode", "global")
            .with_option("distributed_ddl_task_timeout", "60")
            .with_option("distributed_ddl_output_mode", "throw")
    }

    fn local(table: &str) -> Result<String> {
        identifier(&format!("__catalogue_{table}"))
    }

    fn on_cluster(&self) -> Result<String> {
        Ok(format!("ON CLUSTER {}", identifier(&self.cluster)?))
    }

    async fn check_pending_ddl(&self, client: &Client, table: &str) -> Result<()> {
        // 旧请求可能仍在入口执行，尚未向 Keeper 排队。先检查可见提交者，
        // 再查队列，最后核对布局。只匹配本程序使用的目标表和集群。
        // 只读取程序生成的 DDL 头部。AS 来源、引擎参数和作业字符串均可能含有相同表名。
        // 库、表和集群名只包含字母、数字和下划线。队列会补齐库名并去掉 ON CLUSTER。
        const TARGET: &str = r"^(?:CREATE|DROP|TRUNCATE) TABLE (?:IF (?:NOT )?EXISTS )?([a-zA-Z0-9_.]+)";
        let local = format!("__catalogue_{table}");
        let submitters = serving::metadata(
            client,
            &self.cluster,
            "view(SELECT count() AS pending FROM system.processes
                WHERE is_initial_query AND current_database=?
                AND extract(replaceAll(query,'`',''), ?) IN (?,?))",
            "toUInt8(covered),sum(pending)",
        )
        .bind(&self.database)
        .bind(format!("{TARGET} ON CLUSTER {}(?: |$)", self.cluster))
        .bind(table)
        .bind(&local);
        let (_, pending) = serving::checked::<(u8, u64)>(submitters, |row| row.0).await?;
        if pending != 0 {
            return Err(DatabaseError::CatalogueDdlPending { table: table.into() });
        }
        // 队列保存补齐库名的规范化 SQL。完整标识符匹配，不能阻塞同前缀作业和 UUID 暂存表。
        let pending = client
            .query(
                "SELECT count() FROM system.distributed_ddl_queue
                 WHERE cluster=? AND (status IS NULL OR status NOT IN ('Finished','Removing'))
                 AND extract(replaceAll(query,'`',''), ?) IN (?,?)",
            )
            .bind(&self.cluster)
            .bind(format!("{TARGET}(?: |$)"))
            .bind(format!("{}.{table}", self.database))
            .bind(format!("{}.__catalogue_{table}", self.database))
            .fetch_quorum_one::<u64>()
            .await?;
        if pending != 0 {
            return Err(DatabaseError::CatalogueDdlPending { table: table.into() });
        }
        Ok(())
    }

    pub(super) fn legacy_keeper_id(&self, identity: &str) -> String {
        let mut hash = blake3::Hasher::new();
        hash.update(b"deepsync/persistent-table/v1\0");
        hash.update(&(self.cluster.len() as u64).to_le_bytes());
        hash.update(self.cluster.as_bytes());
        hash.update(identity.as_bytes());
        hash.finalize().to_hex().to_string()
    }

    pub(super) fn owner_id(&self, table: &str) -> String {
        // 表名经过清洗，不能单独证明作业归属。路径的上一级已经隔离数据库。
        let mut hash = blake3::Hasher::new();
        hash.update(b"deepsync/persistent-table/v2\0");
        for field in [&*self.cluster, table, &self.job_id] {
            hash.update(&(field.len() as u64).to_le_bytes());
            hash.update(field.as_bytes());
        }
        hash.finalize().to_hex().to_string()
    }

    fn create_statements(
        &self, table: &str, columns: &str, order: &str, engine: CatalogueEngine, table_id: &str, resume: bool,
    ) -> Result<[String; 2]> {
        let local = Self::local(table)?;
        let public = identifier(table)?;
        let on_cluster = self.on_cluster()?;
        let path = format!("/deepsync/catalogue/{}/{}/{{shard}}", self.database, table_id);
        let version = engine.version()?;
        let version = if version.is_empty() {
            version
        } else {
            format!(", {version}")
        };
        // 首次建表必须排他成功。仅为已核实归属的残表补建缺失副本时允许同名。
        let create = if resume {
            "CREATE TABLE IF NOT EXISTS"
        } else {
            "CREATE TABLE"
        };
        let engine = engine.name(true);
        let local_sql = format!(
            "{create} {local} {on_cluster} ({columns}) ENGINE = {engine}('{path}', '{{replica}}'{version}) \
             ORDER BY {order} SETTINGS allow_nullable_key = 1"
        );
        // 同一 job 的所有目录表落在同一 shard，跨表比较不会拆散相同路径或硬链接。
        let public_sql = format!(
            "{create} {public} {on_cluster} AS {local} \
             ENGINE = Distributed(?, ?, ?, cityHash64(?))"
        );
        Ok([local_sql, public_sql])
    }
}

struct CatalogueLayout {
    configured: u64,
    live: u64,
    physical: u64,
    routes: u64,
    wrong: u64,
    keeper_id: String,
}

impl CatalogueLayout {
    fn verify(&self, cluster: &ClusterCatalogue, table: &str, stable: bool) -> Result<()> {
        let owner = cluster.owner_id(table);
        let uuid = |id: &str| id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit());
        let (matches_job, legacy) = if stable {
            (
                self.keeper_id == owner,
                self.keeper_id == cluster.legacy_keeper_id(table),
            )
        } else {
            (
                self.keeper_id
                    .split_once('-')
                    .is_some_and(|(prefix, id)| prefix == owner && uuid(id)),
                uuid(&self.keeper_id),
            )
        };
        // 旧版路径不含原始作业 ID，只有核验过的路由才能为旧表证明归属。
        if self.wrong != 0 || (self.physical != 0 && !(matches_job || (legacy && self.routes > 0))) {
            return Err(DatabaseError::ConfigError(format!(
                "ClickHouse cluster catalogue {table} already exists with a different layout or route or registered replica identity, or ownership is unproven; use a separate database or migrate it before enabling cluster mode"
            )));
        }
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct CatalogueWrites {
    quorum: WriteQuorum,
    // 仅记录作业的固定目录表。每批新建的临时表不进入缓存。
    verified: HashSet<String>,
}

// 写入策略与建表共享同一把锁，避免并发写入沿用建表前的副本信息。
pub(super) struct CatalogueWrite<'a>(Option<(&'a ClusterCatalogue, MutexGuard<'a, CatalogueWrites>)>);

impl CatalogueWrite<'_> {
    pub(super) async fn client(&mut self, client: &Client, table: &str) -> Result<Client> {
        let resolved = self.quorum_client(client).await?;
        if let Some((cluster, writes)) = &mut self.0
            && writes.quorum.is_single_replica()
            && !writes.verified.contains(table)
        {
            // IF NOT EXISTS 可能接入其他 Keeper 路径，必须正向核实实际落表的每个分片。
            let (expected, rows, nodes, paths, invalid) = client
                .query(
                    "SELECT ifNull((SELECT count() FROM system.clusters WHERE cluster=?),0), count(), \
                 uniqExact(_shard_num), uniqExact(zookeeper_path), \
                 countIf(total_replicas != 1 OR NOT startsWith(zookeeper_path, ?)) \
                 FROM clusterAllReplicas(?, system.replicas) WHERE database=? AND table=?",
                )
                .bind(&cluster.cluster)
                .bind(format!("/deepsync/catalogue/{}/", cluster.database))
                .bind(&cluster.cluster)
                .bind(&cluster.database)
                .bind(format!("__catalogue_{table}"))
                .fetch_quorum_one::<(u64, u64, u64, u64, u64)>()
                .await?;
            if expected == 0 || rows != expected || nodes != expected || paths != expected || invalid != 0 {
                return Err(DatabaseError::ConfigError(format!(
                    "ClickHouse catalogue {table} requires one registered replica per shard on distinct catalogue Keeper paths"
                )));
            }
            writes.verified.insert(table.to_owned());
        }
        Ok(resolved)
    }

    pub(super) async fn quorum_client(&self, client: &Client) -> Result<Client> {
        let Some((cluster, writes)) = &self.0 else {
            return Ok(client.clone());
        };
        // 0/1 代次会复用相同 payload，但新一轮确认不能被历史 block 去重吞掉。
        Ok(writes
            .quorum
            .client(client, &cluster.cluster, &cluster.database)
            .await?
            .with_option("insert_deduplication_token", Uuid::new_v4().to_string()))
    }
}

// 两条请求共用同一截止时间，分别结算。对整个 join 计时会丢掉先返回的一侧。
pub(super) fn cleanup_deadline() -> Instant {
    Instant::now() + Duration::from_millis(500)
}

#[derive(Clone, Copy)]
pub(super) enum DropTargets {
    Both,
    Only(TemporaryPart),
}

impl DropTargets {
    pub fn includes(self, part: TemporaryPart) -> bool {
        match self {
            Self::Both => true,
            Self::Only(target) => target == part,
        }
    }
}

pub(super) struct TemporaryDrops {
    pub route: Result<()>,
    pub storage: Result<()>,
}

impl TemporaryDrops {
    pub fn finish(self, database: &ClickHouseDatabase) -> Result<()> {
        // 单机只有一张表，不把它误报为集群路由。
        if database.catalogue_cluster.is_none() {
            return self.route;
        }
        match (self.route, self.storage) {
            (Ok(()), Ok(())) => Ok(()),
            (Err(source), Ok(())) => Err(DatabaseError::TemporaryDropFailed {
                part: TemporaryPart::Route,
                source: Box::new(source),
            }),
            (Ok(()), Err(source)) => Err(DatabaseError::TemporaryDropFailed {
                part: TemporaryPart::Storage,
                source: Box::new(source),
            }),
            (Err(route), Err(storage)) => Err(DatabaseError::TemporaryDropsFailed {
                route: Box::new(route),
                storage: Box::new(storage),
            }),
        }
    }
}

impl ClickHouseDatabase {
    pub(super) async fn catalogue_write_guard(&self) -> CatalogueWrite<'_> {
        CatalogueWrite(match &self.catalogue_cluster {
            Some(cluster) => Some((cluster, self.generation_lifecycle.writes.lock().await)),
            None => None,
        })
    }

    pub(super) async fn create_catalogue_exclusions(&self, table: &str) -> Result<()> {
        if self.catalogue_cluster.is_none() {
            self.execute(
                &format!(
                    "CREATE TABLE {table} (relative_path String, version_id String,data_unchanged Bool) ENGINE = Memory"
                ),
                &[],
            )
            .await?;
            return Ok(());
        }
        self.create_catalogue_table(
            table,
            "relative_path String, version_id String,data_unchanged Bool",
            "(relative_path, version_id)",
            CatalogueEngine::Temporary,
        )
        .await
    }

    pub(super) async fn write_catalogue_exclusions(&self, table: &str, paths: &[(String, String, bool)]) -> Result<()> {
        let write = self.catalogue_write_guard().await;
        let client = write.quorum_client(&self.sync_client).await?;
        let mut insert = client.insert::<ExcludeRecord<'_>>(table).await?;
        for (path, version, data_unchanged) in paths {
            insert
                .write(&ExcludeRecord {
                    relative_path: path.as_str(),
                    version_id: version.as_str(),
                    data_unchanged: *data_unchanged,
                })
                .await?;
        }
        insert.end().await?;
        Ok(())
    }

    pub(super) async fn create_catalogue_table(
        &self, table: &str, columns: &str, order: &str, engine: CatalogueEngine,
    ) -> Result<()> {
        let Some(cluster) = &self.catalogue_cluster else {
            self.execute(&format!(
                "CREATE TABLE IF NOT EXISTS {table} ({columns}) ENGINE = {}({}) ORDER BY {order} SETTINGS allow_nullable_key = 1, {SINGLE_WRITE_SETTINGS}",
                engine.name(false), engine.version()?
            ), &[]).await?;
            return Ok(());
        };
        let temporary = matches!(engine, CatalogueEngine::Temporary);
        check_scan_cancellation()?;
        // 与同一目录的删除串行，检查到建表之间不能插入另一轮本地 DDL。
        let mut writes = self.generation_lifecycle.writes.lock().await;
        let stable = self.stable_catalogue(table);
        let (id, resume) = if temporary {
            (Uuid::new_v4().simple().to_string(), false)
        } else {
            // 先查未决操作，再读表状态。反序查询会在 DROP 刚完成时复用删除前的布局。
            Box::pin(cluster.check_pending_ddl(&self.sync_client, table)).await?;
            let layout = Box::pin(self.catalogue_layout(cluster, table)).await?;
            layout.verify(cluster, table, stable)?;
            if layout.physical == layout.live && layout.routes == layout.live {
                return Ok(());
            }
            Box::pin(self.check_interrupted_create(cluster, table, stable, &layout)).await?;
            let owner = cluster.owner_id(table);
            let id = if stable {
                owner
            } else {
                format!("{owner}-{}", Uuid::new_v4().simple())
            };
            (id, layout.physical != 0)
        };
        let [local, public] = cluster.create_statements(table, columns, order, engine, &id, resume)?;
        // CREATE 可能接入已有 Keeper 路径。即使 DDL 超时或取消，后续写入也必须重新核对注册副本。
        if !temporary {
            *writes = CatalogueWrites::default();
        }
        self.sync_client.query(&local).execute_scan().await?;
        if resume {
            // 并发作业可能先建成同名表。IF NOT EXISTS 成功不证明实际采用了本作业的路径。
            let layout = Box::pin(self.catalogue_layout(cluster, table)).await?;
            layout.verify(cluster, table, stable)?;
            if layout.physical != layout.configured {
                return Err(DatabaseError::ClusterTableIncomplete { table: table.into() });
            }
        }
        self.sync_client
            .query(&public)
            .bind(&cluster.cluster)
            .bind(&cluster.database)
            .bind(format!("__catalogue_{table}"))
            .bind(&cluster.job_id)
            .execute_scan()
            .await?;
        Ok(())
    }

    fn stable_catalogue(&self, table: &str) -> bool {
        table == self.notification_table() || table == self.copy_runs_table()
    }

    async fn catalogue_layout(&self, cluster: &ClusterCatalogue, table: &str) -> Result<CatalogueLayout> {
        // 让 ClickHouse 自己生成带括号的字符串字面量。驱动绑定用的转义与
        // engine_full 的规范拼写不同，不能按原始 SQL 比较或删掉作业名中的字符。
        let route_prefix = format!(
            "Distributed('{}', '{}', '__catalogue_{table}', cityHash64",
            cluster.cluster, cluster.database
        );
        let local = format!("__catalogue_{table}");
        let query = serving::metadata(
            &self.sync_client,
            &cluster.cluster,
            "view(SELECT countIf(name=?) AS local_n, countIf(name=?) AS routes,
                getMacro('shard') AS shard_id,
                anyIf(splitByChar('/',zookeeper_path)[5], name=?) AS keeper_id,
                countIf((name=? AND (engine!=? OR replica_name!=getMacro('replica')
                    OR zookeeper_path!=concat(?,splitByChar('/',zookeeper_path)[5], '/',getMacro('shard'))))
                    OR (name=? AND engine_full!=concat(?,toString(tuple(?)),')'))) AS wrong
             FROM system.tables AS t LEFT JOIN
                (SELECT database,table,zookeeper_path,replica_name FROM system.replicas WHERE database=? AND table=?) AS r
             ON t.database=r.database AND t.name=r.table
             WHERE t.database=? AND name IN (?,?))",
            "toUInt8(covered),length(cfg),count(),sum(local_n),sum(routes),
             sum(wrong)+toUInt64(uniqExactIf(keeper_id,local_n>0)>1
                 OR uniqExact((cfg[_shard_num].1,shard_id))!=uniqExact(cfg[_shard_num].1)
                 OR uniqExact(shard_id)!=uniqExact(cfg[_shard_num].1)),anyIf(keeper_id,local_n>0)",
        )
        .bind(&local)
        .bind(table)
        .bind(&local)
        .bind(&local)
        .bind(CatalogueEngine::Replacing.name(true))
        .bind(format!("/deepsync/catalogue/{}/",cluster.database))
        .bind(table)
        .bind(route_prefix)
        .bind(&cluster.job_id)
        .bind(&cluster.database)
        .bind(&local)
        .bind(&cluster.database)
        .bind(&local)
        .bind(table);
        let (_, configured, live, physical, routes, wrong, keeper_id) =
            serving::checked::<(u8, u64, u64, u64, u64, u64, String)>(query, |row| row.0).await?;
        Ok(CatalogueLayout {
            configured,
            live,
            physical,
            routes,
            wrong,
            keeper_id,
        })
    }

    async fn check_interrupted_create(
        &self, cluster: &ClusterCatalogue, table: &str, stable: bool, layout: &CatalogueLayout,
    ) -> Result<()> {
        let incomplete = || DatabaseError::ClusterTableIncomplete { table: table.into() };
        let CatalogueLayout {
            configured,
            live,
            physical,
            routes,
            ..
        } = *layout;
        if live != configured {
            return Err(incomplete());
        }
        if physical == 0 && routes == 0 {
            return Ok(());
        }
        // CREATE 先建物理表，再发布路由。随机 Keeper 路径无法续建部分物理表。
        if physical != configured && (!stable || routes != 0 || physical == 0) {
            return Err(incomplete());
        }
        // DROP 顺序相反。仅在可证明所有遗留物理表为空时续建，不能重新发布旧任务数据。
        let nonempty = serving::count_query(
            &self.sync_client,
            &cluster.cluster,
            "system.tables WHERE database=? AND name=? AND ifNull(total_rows,1)!=0",
        )
        .bind(&cluster.database)
        .bind(format!("__catalogue_{table}"));
        // 只让中断恢复分配这次读取。常规通知归档的 Future 不再内嵌另一套完整重试状态。
        if Box::pin(serving::full_count(nonempty)).await? != 0 {
            return Err(incomplete());
        }
        Ok(())
    }

    pub(super) fn catalogue_storage_table(&self, table: &str) -> Result<String> {
        match &self.catalogue_cluster {
            Some(cluster) => Ok(format!("{} {}", ClusterCatalogue::local(table)?, cluster.on_cluster()?)),
            None => identifier(table),
        }
    }

    pub(super) fn catalogue_sorting_table(&self, table: &str) -> String {
        if self.catalogue_cluster.is_some() {
            format!("__catalogue_{table}")
        } else {
            table.into()
        }
    }

    pub(super) fn catalogue_query_table(&self, table: &str) -> Result<String> {
        match &self.catalogue_cluster {
            Some(cluster) => Ok(format!("{}.{}", identifier(&cluster.database)?, identifier(table)?)),
            None => Ok(table.into()),
        }
    }

    pub(super) fn catalogue_delete_statement(
        &self, table: &str, placeholders: &str, facts: Option<CopyFactRange>,
    ) -> Result<String> {
        // 已对账删除的路径一并清理更早事实，避免删去新版本后旧行重新成为 FINAL 的结果。
        let through = facts.map_or_else(String::new, |facts| format!(" AND copy_sequence<={}", facts.last));
        let condition = format!("relative_path IN ({placeholders}){through}");
        match &self.catalogue_cluster {
            Some(_) => Ok(format!(
                "ALTER TABLE {} DELETE WHERE {condition} SETTINGS mutations_sync = 2",
                self.catalogue_storage_table(table)?
            )),
            None => Ok(format!("DELETE FROM {} WHERE {condition}", identifier(table)?)),
        }
    }

    /// 只接收本批已建成的 UUID 暂存表。离线实例回归时补执行不会删除下一批数据。
    pub(super) async fn drop_temporary(&self, table: &str) -> Result<()> {
        let (first, _) = self.drop_temporary_parts(table, DropTargets::Both, None).await?;
        first.finish(self)
    }

    /// 将剩余预算交给同一张表的补偿操作。单机首次 DROP 沿用普通请求时限。
    pub(super) async fn drop_temporary_parts(
        &self, table: &str, targets: DropTargets, deadline: Option<Instant>,
    ) -> Result<(TemporaryDrops, Instant)> {
        let public = identifier(table)?;
        let Some(cluster) = &self.catalogue_cluster else {
            let route = if targets.includes(TemporaryPart::Route) {
                let sql = format!("DROP TABLE IF EXISTS {public}");
                let request = self.execute(&sql, &[]);
                match deadline {
                    Some(end) => drop_before(end, request).await,
                    None => request.await,
                }
            } else {
                Ok(())
            };
            let first = TemporaryDrops { route, storage: Ok(()) };
            return Ok((first, deadline.unwrap_or_else(cleanup_deadline)));
        };
        let deadline = deadline.unwrap_or_else(cleanup_deadline);
        let local = ClusterCatalogue::local(table)?;
        let on_cluster = cluster.on_cluster()?;
        let client = serving::active_ddl(&self.sync_client);
        // 清理有独立超时预算。两个名字均不再复用，即使一个响应丢失也要提交另一个。
        let drop_table = async |name: String, requested: bool| {
            if !requested {
                return Ok(());
            }
            let query = client.query(&format!("DROP TABLE IF EXISTS {name} {on_cluster} SYNC"));
            match current_execution() {
                Some(execution) => execution.drop_temporary_once(query, deadline).await,
                None => drop_before(deadline, query.execute_scan()).await,
            }
        };
        let (route, storage) = tokio::join!(
            drop_table(public, targets.includes(TemporaryPart::Route)),
            drop_table(local, targets.includes(TemporaryPart::Storage))
        );
        Ok((TemporaryDrops { route, storage }, deadline))
    }

    pub(super) async fn drop_catalogue_table(&self, table: &str) -> Result<()> {
        let public = identifier(table)?;
        // 路由删除可能部分生效或丢失响应，所有 worker 都要放弃旧的初始化证明。
        let archive_guard = if table == self.notification_table() {
            let mut initialized = self.notifications_initialized.lock().await;
            *initialized = false;
            Some(initialized)
        } else {
            None
        };
        if let Some(cluster) = &self.catalogue_cluster {
            let local = ClusterCatalogue::local(table)?;
            let on_cluster = cluster.on_cluster()?;
            check_scan_cancellation()?;
            let mut writes = self.generation_lifecycle.writes.lock().await;
            // 删除可部分生效。只撤销目标表的证明。
            writes.verified.remove(table);
            if archive_guard.is_some() || self.copy_catalogue_tables().iter().any(|name| name == table) {
                let layout = Box::pin(self.catalogue_layout(cluster, table)).await?;
                if layout.live != layout.configured {
                    return Err(DatabaseError::ClusterMembersMissing);
                }
                layout.verify(cluster, table, self.stable_catalogue(table))?;
            }
            for name in [public, local] {
                let query = self
                    .sync_client
                    .query(&format!("DROP TABLE IF EXISTS {name} {on_cluster} SYNC"));
                serving::execute_strict(&self.sync_client, Some(&cluster.cluster), query).await?;
            }
        } else {
            self.execute(&format!("DROP TABLE IF EXISTS {public}"), &[]).await?;
        }
        Ok(())
    }
}
