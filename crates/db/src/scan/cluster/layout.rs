//! 路径分片只在显式配置的独立库启用。任务状态仍按 `job_id` 分片。
use super::{
    ClusterScanStore, KEY_COLUMNS, SCAN_RESUME_COLUMNS_DEFINITION, STATE_COLUMNS, TABLES, base_columns, event_columns,
};
use crate::{
    error::{DatabaseError, Result},
    execution::read::QuorumRead,
};
use clickhouse::{Client, Row};
use data_mover::model::ObservedEntry;
use serde::{Deserialize, Serialize};
use siphasher::sip::SipHasher24;
use std::collections::BTreeSet;
use std::hash::Hasher;
use task_model::observation::ObservedView;

const SHARDS: usize = 3;
const PATH_KEY: &str = "sipHash64(concat(job_id, '/', relative_path))";
const JOB_KEY: &str = "cityHash64(job_id)";

/// 路由由数据库层决定。每条路径的版本和重放进入同一路写入者。
#[derive(Clone, Copy)]
pub struct FullScanPlan(SipHasher24);

impl FullScanPlan {
    pub const WRITERS: usize = SHARDS * 2;
    pub const MAX_BATCH: usize = 32_768;

    fn new(job: &str) -> Self {
        let mut hash = SipHasher24::new();
        hash.write(job.as_bytes());
        hash.write(b"/");
        Self(hash)
    }

    fn hash(self, path: &str) -> u64 {
        let mut hash = self.0;
        hash.write(path.as_bytes());
        hash.finish()
    }

    pub fn writer(self, entry: &ObservedEntry) -> usize {
        (self.hash(&ObservedView::entry_path_key(entry)) % Self::WRITERS as u64) as usize
    }
}

pub(super) struct PathShards {
    pub(super) plan: FullScanPlan,
    endpoints: [Client; SHARDS],
}

impl PathShards {
    pub(super) fn new(client: &Client, job: &str, dsns: &[String; SHARDS]) -> Self {
        let endpoints = dsns.each_ref().map(|dsn| {
            client
                .clone()
                .with_url(dsn)
                .with_option("prefer_localhost_replica", "1")
                .with_option("insert_quorum_parallel", "1")
        });
        Self {
            plan: FullScanPlan::new(job),
            endpoints,
        }
    }

    /// 只选择就近入口，仍由 Distributed 表按每一行的键路由。
    pub(super) fn endpoint(&self, entry: &ObservedEntry) -> &Client {
        &self.endpoints[self.plan.writer(entry) % SHARDS]
    }
}

#[derive(Row, Deserialize, Serialize)]
pub(super) struct TableColumns {
    pub(super) table: String,
    pub(super) columns: Vec<String>,
}

impl ClusterScanStore {
    pub(in crate::scan) fn full_scan_plan(&self) -> Option<FullScanPlan> {
        self.shards.as_ref().map(|s| s.plan)
    }

    // 即使所有 Distributed 表都丢失，物理表也必须能独立证明所属布局。
    pub(super) fn keeper_path(&self, table: &str) -> String {
        let root = if self.shards.is_some() {
            "deepsync_path"
        } else {
            "deepsync"
        };
        format!("/clickhouse/{root}/{}/{table}_local/{{shard}}", self.database)
    }

    pub(super) fn sharding_key(&self, name: &str) -> &'static str {
        if self.shards.is_some() && matches!(name, "base" | "incremental" | "scan_resume_batch" | "scan_resume_keys") {
            PATH_KEY
        } else {
            JOB_KEY
        }
    }

    pub(super) async fn check_endpoints(&self) -> Result<()> {
        const TOPOLOGY: &str = "sipHash64(arraySort(groupArray((shard_num, replica_num, host_name, port, shard_weight, internal_replication))))";
        let Some(shards) = &self.shards else { return Ok(()) };
        // 入口还必须属于主连接配置的同一个集群，避免在同名异地集群中写入。
        let (signature, primary): (u64, String) = self
            .client
            .query(&format!(
                "SELECT {TOPOLOGY}, toString(serverUUID()) FROM system.clusters WHERE cluster=?"
            ))
            .bind(&self.cluster)
            .fetch_quorum_one()
            .await?;
        // 同名集群可能有完全相同的地址配置。按主连接实际访问到的服务器身份核对每个入口。
        let replicas = self
            .client
            .query(
                "SELECT toUInt64(_shard_num), toString(serverUUID())
                 FROM clusterAllReplicas(?,system.one) ORDER BY _shard_num",
            )
            .bind(&self.cluster)
            .fetch_quorum_all::<(u64, String)>()
            .await?;
        let mut identities = BTreeSet::new();
        if replicas.len() != SHARDS * 2
            || replicas.iter().enumerate().any(|(index, (node, id))| {
                *node != index as u64 + 1 || id == "00000000-0000-0000-0000-000000000000" || !identities.insert(id)
            })
        {
            return Err(DatabaseError::ConfigError(
                "路径分片主集群必须返回六个不同的服务器 UUID".into(),
            ));
        }
        if !identities.contains(&primary) {
            return Err(DatabaseError::ConfigError(
                "路径分片主连接必须属于配置的六个副本".into(),
            ));
        }
        let query = format!(
            "SELECT toUInt8({TOPOLOGY} = ?
                AND arraySort(groupArray(shard_num)) = [1,1,2,2,3,3]
                AND countIf(shard_weight != 1 OR NOT internal_replication) = 0
                AND groupArrayIf(shard_num, is_local) = [?]), toString(serverUUID())
             FROM system.clusters WHERE cluster=?"
        );
        for (index, (endpoint, pair)) in shards.endpoints.iter().zip(replicas.chunks_exact(2)).enumerate() {
            let (valid, server): (u8, String) = endpoint
                .query(&query)
                .bind(signature)
                .bind(index + 1)
                .bind(&self.cluster)
                .fetch_quorum_one()
                .await?;
            if valid == 0 || !pair.iter().any(|(_, id)| *id == server) {
                return Err(DatabaseError::ConfigError(format!(
                    "路径分片入口 {} 与三等权分片、每片两副本的集群配置不符",
                    index + 1
                )));
            }
        }
        Ok(())
    }

    async fn check_replica_pairs(&self, physical_tables: usize) -> Result<()> {
        // clusterAllReplicas 按集群顺序展开副本，每两个相邻节点属于同一分片。
        // 检查展开宏后的 Keeper 路径，避免同片副本各自建成单副本组或与其他分片混组。
        let paired: u64 = self
            .client
            .query(
                "SELECT count() FROM (
                SELECT table, zookeeper_path FROM clusterAllReplicas(?,system.replicas)
                WHERE database=? AND table IN ?
                GROUP BY table, zookeeper_path
                HAVING count()=2 AND uniqExact(_shard_num)=2
                    AND uniqExact(intDiv(_shard_num-1,2))=1
                    AND uniqExact(replica_name)=2 AND countIf(total_replicas!=2)=0
            )",
            )
            .bind(&self.cluster)
            .bind(&self.database)
            .bind(TABLES)
            .fetch_quorum_one()
            .await?;
        if paired * 2 != physical_tables as u64 {
            return Err(DatabaseError::ConfigError(
                "路径分片扫描表的实际 Keeper 副本组与每片两个副本的配置不符".into(),
            ));
        }
        Ok(())
    }

    pub(super) async fn check_layout(&self) -> Result<BTreeSet<String>> {
        // 所有副本都可能收到 ON CLUSTER 删除。即使分布式表缺失，也必须核对物理表。
        let tables = self
            .client
            .query(
                "SELECT name, engine_full, partition_key, sorting_key FROM clusterAllReplicas(?,system.tables)
             WHERE database=? AND name IN ?",
            )
            .bind(&self.cluster)
            .bind(&self.database)
            .bind(TABLES)
            .fetch_quorum_all::<(String, String, String, String)>()
            .await?;
        if tables.is_empty() {
            return Ok(BTreeSet::new());
        }
        for (name, engine, partition, order) in &tables {
            let valid = match name.strip_suffix("_local") {
                Some(table) => matches_physical(table, &self.keeper_path(table), engine, partition, order),
                None => matches_layout(engine, &self.cluster, &self.database, name, self.sharding_key(name)),
            };
            if !valid {
                return Err(DatabaseError::ConfigError(format!(
                    "扫描表 {name} 的引擎或键与配置不符，请使用独立数据库"
                )));
            }
        }

        if self.shards.is_some() {
            self.check_replica_pairs(tables.iter().filter(|row| row.0.ends_with("_local")).count())
                .await?;
        }

        // clusterAllReplicas 将各副本视作独立分片，禁止跨副本合并列掩盖缺列。
        let columns = self
            .client
            .query(
                "SELECT table, arrayMap(x -> concat(x.2,' ',x.3), arraySort(groupArray((position,name,type)))) AS columns
             FROM clusterAllReplicas(?,system.columns) WHERE database=? AND table IN ?
             GROUP BY _shard_num,table",
            )
            .bind(&self.cluster)
            .bind(&self.database)
            .bind(TABLES)
            .fetch_quorum_all::<TableColumns>()
            .await?;
        for name in TABLES {
            let expected = tables.iter().filter(|row| row.0 == name).count();
            let mut actual = columns.iter().filter(|row| row.table == name);
            if actual.clone().count() != expected || !actual.all(|row| matches_columns(name, &row.columns)) {
                return Err(DatabaseError::ConfigError(format!(
                    "扫描表 {name} 列与配置不符，请使用独立数据库"
                )));
            }
        }
        Ok(tables.into_iter().map(|row| row.0).collect())
    }
}

fn matches_physical(table: &str, path: &str, engine: &str, partition: &str, order: &str) -> bool {
    let (kind, version, key, sort) = match table {
        "base" => (
            "ReplicatedReplacingMergeTree",
            ", ver, is_deleted",
            "job_id",
            "job_id, relative_path, version_id",
        ),
        "incremental" => (
            "ReplicatedReplacingMergeTree",
            ", ver",
            "job_id",
            "job_id, epoch, operation_type, relative_path, version_id",
        ),
        "state" => ("ReplicatedReplacingMergeTree", ", ver", "job_id", "job_id"),
        "scan_resume" => ("ReplicatedReplacingMergeTree", ", version", "job_id", "job_id"),
        "scan_resume_batch" | "scan_resume_keys" => (
            "ReplicatedMergeTree",
            "",
            "(job_id, batch_id)",
            "job_id, relative_path, version_id",
        ),
        _ => return false,
    };
    let prefix = format!("{kind}('{path}', '{{replica}}'{version}) PARTITION BY ");
    engine.starts_with(&prefix) && partition == key && order == sort
}

// 本仓库的列声明均为名称、无空格的类型和可选默认值，索引不属于 system.columns。
fn matches_columns(table: &str, columns: &[String]) -> bool {
    let definition = match table.strip_suffix("_local").unwrap_or(table) {
        "base" | "scan_resume_batch" => base_columns(),
        "incremental" => event_columns(),
        "scan_resume_keys" => KEY_COLUMNS.to_owned(),
        "state" => STATE_COLUMNS.to_owned(),
        "scan_resume" => format!("job_id String,{SCAN_RESUME_COLUMNS_DEFINITION}"),
        _ => return false,
    };
    definition
        .split(',')
        .map(str::trim)
        .filter(|item| !item.is_empty() && !item.starts_with("INDEX "))
        .map(|item| item.split_ascii_whitespace().take(2).collect::<Vec<_>>().join(" "))
        .eq(columns.iter().cloned())
}

// 只接受建表语句生成的两种键。按完整标识符及字面量匹配，不能删除引号内的字符。
fn matches_layout(engine: &str, cluster: &str, database: &str, name: &str, key: &str) -> bool {
    let Some(args) = engine.strip_prefix("Distributed(").and_then(|s| s.strip_suffix(')')) else {
        return false;
    };
    let mut args = args.splitn(4, ',').map(str::trim);
    for expected in [cluster, database, &format!("{name}_local")] {
        let Some(arg) = args.next() else { return false };
        if arg != expected && arg != format!("`{expected}`") && arg != format!("'{expected}'") {
            return false;
        }
    }
    let Some(expr) = args.next() else { return false };
    // 列名可以带反引号，但不可用字符串常量替代。
    let mut columns = expr
        .replace("`job_id`", "job_id")
        .replace("`relative_path`", "relative_path");
    // 仅忽略分隔参数的空白，保留分片键内的字符串原值。
    columns = columns.split(',').map(str::trim).collect::<Vec<_>>().join(", ");
    columns == key
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distributed_layout_preserves_literals_and_checks_destination() {
        let valid = |sql: &str| matches_layout(sql, "c", "db", "base", PATH_KEY);
        let sql = "Distributed(`c`, 'db', base_local, sipHash64(concat(`job_id`, '/', relative_path)))";
        assert!(valid(sql));
        for wrong in ["'/ '", "'/`'", "' /'", "''"] {
            assert!(!valid(&sql.replace("'/'", wrong)));
        }
        for wrong in ["other, db, base_local", "c, other, base_local", "c, db, other_local"] {
            assert!(!valid(&sql.replace("`c`, 'db', base_local", wrong)));
        }
        assert!(!valid(&sql.replace("job_id", "job id")));
        assert!(!valid(&sql.replace("relative_path", "'relative_path'")));
        assert!(matches_layout(
            "Distributed(c,db,base_local,cityHash64(job_id))",
            "c",
            "db",
            "base",
            JOB_KEY
        ));
    }

    #[test]
    fn siphash_matches_clickhouse_concat_for_utf8_and_nested_paths() {
        let plan = FullScanPlan::new("case");
        for (path, hash) in [
            ("a", 8_077_057_535_190_623_406),
            ("a/b", 7_234_415_401_256_271_711),
            ("文档/三", 4_528_445_369_239_517_926),
            ("", 14_774_389_784_642_572_673),
        ] {
            assert_eq!(plan.hash(path), hash);
        }
    }
}
