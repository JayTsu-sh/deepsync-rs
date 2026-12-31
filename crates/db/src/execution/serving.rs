//! 只对元数据广播允许跳过失联实例。业务读写始终使用部署的完整集群。
use super::{
    queries::{ScanExecute, check_scan_cancellation, execute_request, execution_active, scan_retry_delay},
    read::read_quorum,
    recovery::RequestSafety,
};
use crate::{DatabaseError, Result};
use clickhouse::{Client, Row, RowOwned, RowRead, query::Query};
use serde::Deserialize;
use std::time::Duration;
use tokio::time::Instant;

/// 元数据广播每个目标只尝试一次。断电导致 TCP 静默时，默认三次连接重试会耗尽排空预算。
fn broadcast(query: Query) -> Query {
    query
        .with_option("skip_unavailable_shards", "1")
        .with_option("connect_timeout_with_failover_ms", "200")
        .with_option("connect_timeout_with_failover_secure_ms", "200")
        .with_option("connections_with_failover_max_tries", "1")
}

/// 每个实例必须返回一行，空表也要用无 GROUP BY 的聚合返回零。
/// `clusterAllReplicas` 的 `_shard_num` 是展开后的序号，不能当成业务分片号。
/// 使用同一次查询的响应集合校验覆盖，禁止用先前成功的探针为本次空结果背书。
pub(crate) fn metadata(client: &Client, cluster: &str, source: &str, projection: &str) -> Query {
    broadcast(
        client
            .query(&format!(
            "WITH (SELECT arraySort(groupArray((shard_num, replica_num))) FROM system.clusters WHERE cluster=?) AS cfg,
         groupUniqArray(toUInt64(_shard_num)) AS live,
         if(uniqExact(serverUUID())!=count() OR length(live)!=count()
          OR arrayExists(i -> i=0 OR i>length(cfg),live), 2,
          length(cfg)>0 AND arrayAll(s -> 2*arrayCount(i -> cfg[i].1=s AND has(live,i), arrayEnumerate(cfg))
                       > arrayCount(x -> x.1=s,cfg), arrayDistinct(cfg.1))) AS covered
         SELECT {projection} FROM clusterAllReplicas(?, {source})"
        ))
            .bind(cluster)
            .bind(cluster),
    )
}

pub(crate) fn probe(client: &Client, cluster: &str) -> Query {
    metadata(client, cluster, "system.one", "toUInt8(covered)")
}

/// 1 表示逐片多数，0 表示覆盖不足，2 表示配置成员与实际实例不能一一对应。
pub(super) fn check_coverage(value: u8) -> Result<()> {
    match value {
        1 => Ok(()),
        0 => Err(DatabaseError::ClusterProbeIncomplete),
        _ => Err(DatabaseError::ConfigError(
            "ClickHouse cluster has duplicate or invalid member identities".into(),
        )),
    }
}

/// 解析覆盖结果也属于读取尝试，避免无多数派的 HTTP 200 重置故障窗口。
pub(crate) async fn checked<T: RowOwned + RowRead>(query: Query, covered: fn(&T) -> u8) -> Result<T> {
    read_quorum(query, |request| async move {
        let result = request.fetch_one::<T>().await?;
        check_coverage(covered(&result))?;
        Ok(result)
    })
    .await
}

pub(crate) async fn ping(client: &Client, cluster: &str) -> Result<()> {
    checked(probe(client, cluster), |value| *value).await?;
    Ok(())
}

fn require_full(full: u8) -> Result<()> {
    if full != 1 {
        return Err(DatabaseError::ClusterMembersMissing);
    }
    Ok(())
}

/// 每次重试都重新验证。探针自己出错时 DDL 一定没有发出；发送后响应不明则禁止重放。
pub(crate) async fn execute_strict(client: &Client, cluster: Option<&str>, query: Query) -> Result<()> {
    let Some(cluster) = cluster else {
        return query.execute_scan().await;
    };
    let guard = metadata(
        client,
        cluster,
        "system.one",
        "toUInt8(covered),toUInt8(count()=length(cfg))",
    );
    let query = query.with_option("distributed_ddl_output_mode", "throw");
    execute_request(RequestSafety::UnconfirmedWrite, || async {
        check_scan_cancellation()?;
        // 与写请求共用一次恢复预算，不为探针启动嵌套重试。
        let proof = async {
            let (coverage, full) = guard.clone().fetch_one::<(u8, u8)>().await?;
            check_coverage(coverage)?;
            require_full(full)
        }
        .await;
        if let Err(source) = proof {
            return Err(if source.is_transient_connectivity_failure() && execution_active() {
                DatabaseError::DdlGuardFailed {
                    source: Box::new(source),
                }
            } else {
                source
            });
        }
        query.clone().execute_scan().await
    })
    .await
}

/// 每个成员即使没有匹配项也必须返回一行。缺员时不能把局部的零当作全局的零。
pub(crate) fn count_query(client: &Client, cluster: &str, source: &str) -> Query {
    metadata(
        client,
        cluster,
        &format!("view(SELECT count() AS n FROM {source})"),
        "toUInt8(covered),toUInt8(count()=length(cfg)),sum(n)",
    )
}

pub(crate) async fn full_count(query: Query) -> Result<u64> {
    let (_, full, count) = checked::<(u8, u8, u64)>(query, |row| row.0).await?;
    require_full(full)?;
    Ok(count)
}

/// 仅用于可安全延迟的同步、执行独占对象或有代次边界的变更。
pub(crate) fn active_ddl(client: &Client) -> Client {
    client
        .clone()
        .with_option("distributed_ddl_output_mode", "throw_only_active")
}

#[derive(Row, Deserialize)]
struct ReplicaBarrier {
    coverage: u8,
    present: u64,
    positions: Vec<(String, u64)>,
}

/// 先独立核实物理表存在，避免 SYNC 的多节点错误行掩盖缺表。各 Keeper 组分别固定日志水位。
pub(crate) async fn synchronize(
    client: &Client, cluster: &str, database: &str, table: &str, partition: Option<&str>, sync: Query,
) -> Result<()> {
    let before = metadata(
        client,
        cluster,
        "view(SELECT count() AS n, any(zookeeper_path) AS path, max(log_max_index) AS idx
         FROM system.replicas WHERE database=? AND table=?)",
        "toUInt8(covered) AS coverage,min(n) AS present,groupArray((path,idx)) AS positions",
    )
    .bind(database)
    .bind(table);
    let barrier = checked::<ReplicaBarrier>(before, |proof| proof.coverage).await?;
    if barrier.present != 1 {
        return Err(DatabaseError::ClusterTableIncomplete { table: table.into() });
    }
    sync.execute_scan().await?;
    // 共享表只需本作业分区的复制操作完成。空部件名无法证明属于其他分区，保守等待。
    // 独占 UUID 快照没有其他写者，必须整表追齐。
    let condition = if partition.is_some() {
        "arrayExists(x -> x.1=zookeeper_path, ?) AND arrayAll(x -> x.1!=zookeeper_path OR x.2=0 OR log_pointer>x.2, ?)
         AND (SELECT count() FROM system.replication_queue WHERE database=? AND table=?
             AND (empty(new_part_name) OR startsWith(new_part_name,concat(partitionID(?),'_'))))=0"
    } else {
        "(log_pointer>log_max_index OR log_max_index=0) AND inserts_in_queue=0 AND part_mutations_in_queue=0"
    };
    let query = metadata(
        client,
        cluster,
        &format!(
            "view(SELECT count() AS n, countIf(NOT is_readonly AND NOT is_session_expired
          AND active_replicas*2>total_replicas AND {condition}) AS ready
          FROM system.replicas WHERE database=? AND table=?)"
        ),
        "toUInt8(covered),min(n),min(ready)",
    );
    let query = if let Some(job) = partition {
        query
            .bind(&barrier.positions)
            .bind(&barrier.positions)
            .bind(database)
            .bind(table)
            .bind(job)
    } else {
        query
    };
    await_replica(query.bind(database).bind(table), table).await
}

/// 复制追赶与网络故障分别计时。缺少多数派时直接交给读取的恢复域。
async fn await_replica(query: Query, table: &str) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        let (_, rows, ready): (u8, u64, u64) = checked::<(u8, u64, u64)>(query.clone(), |row| row.0).await?;
        if rows != 1 {
            return Err(DatabaseError::ClusterTableIncomplete { table: table.into() });
        }
        if ready == 1 {
            return Ok(());
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        scan_retry_delay(remaining.min(Duration::from_millis(100))).await?;
    }
    Err(DatabaseError::ReplicaNotReady { table: table.into() })
}

#[cfg(test)]
mod tests {
    use super::*;
    use clickhouse::{
        Compression,
        test::{Mock, handlers},
    };

    #[tokio::test]
    async fn duplicate_server_identity_is_a_permanent_configuration_error() {
        let mock = Mock::new();
        let client = Client::default()
            .with_url(mock.url())
            .with_validation(false)
            .with_compression(Compression::None);
        mock.add(handlers::provide([2u8]));
        assert!(matches!(ping(&client, "c").await, Err(DatabaseError::ConfigError(_))));
    }

    #[tokio::test]
    async fn only_replication_lag_retries_in_the_queue_wait_loop() -> Result<()> {
        let mock = Mock::new();
        let client = Client::default()
            .with_url(mock.url())
            .with_validation(false)
            .with_compression(Compression::None);
        mock.add(handlers::provide([(1u8, 1u64, 0u64)]));
        mock.add(handlers::provide([(1u8, 1u64, 1u64)]));
        await_replica(client.query("SELECT 1"), "t").await?;
        mock.add(handlers::provide([(1u8, 0u64, 0u64)]));
        assert!(matches!(
            await_replica(client.query("SELECT 1"), "t").await,
            Err(DatabaseError::ClusterTableIncomplete { .. })
        ));
        mock.add(handlers::provide([(0u8, 1u64, 1u64)]));
        assert!(matches!(
            await_replica(client.query("SELECT 1"), "t").await,
            Err(DatabaseError::ClusterProbeIncomplete)
        ));
        assert!(!DatabaseError::ClusterMembersMissing.is_transient_connectivity_failure());
        assert!(!DatabaseError::ReplicaNotReady { table: "t".into() }.is_transient_connectivity_failure());
        Ok(())
    }
}
