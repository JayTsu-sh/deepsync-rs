//! 只对元数据广播允许跳过失联实例。业务读写始终使用部署的完整集群。
use super::{
    queries::{ScanExecute, check_scan_cancellation, current_execution, execute_unconfirmed, scan_retry_delay},
    read::read_quorum_until,
    recovery::ReplicaDeadline,
};
use crate::{DatabaseError, Result, schema::identifier};
use clickhouse::{Client, Row, RowOwned, RowRead, query::Query};
use serde::Deserialize;
use std::{future::Future, sync::Arc, time::Duration};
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
pub(crate) fn checked<T: RowOwned + RowRead>(query: Query, covered: fn(&T) -> u8) -> impl Future<Output = Result<T>> {
    checked_until(query, covered, None)
}

fn checked_until<T: RowOwned + RowRead>(
    query: Query, covered: fn(&T) -> u8, deadline: Option<ReplicaDeadline<'_>>,
) -> impl Future<Output = Result<T>> {
    // 目录广播嵌套在扫描和恢复路径中，隔离重试状态，避免回调线程栈随外层状态机膨胀。
    Box::pin(read_quorum_until(query, deadline, move |request| async move {
        let result = request.fetch_one::<T>().await?;
        check_coverage(covered(&result))?;
        Ok(result)
    }))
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
    execute_unconfirmed(|| async {
        check_scan_cancellation()?;
        // 与写请求共用一次恢复预算，不为探针启动嵌套重试。
        let proof = async {
            let (coverage, full) = guard.clone().fetch_one::<(u8, u8)>().await?;
            check_coverage(coverage)?;
            require_full(full)
        };
        if let Some(execution) = current_execution() {
            execution.confirm_ddl(proof).await?;
        } else {
            proof.await?;
        }
        check_scan_cancellation()?;
        query.clone().execute().await.map_err(DatabaseError::from)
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

/// 源表追赶期限跨整轮封存的重试保留。新 UUID 表独立计时。
#[derive(Default)]
pub(crate) struct ReplicaSync {
    deadline: Option<Instant>,
    interrupted: Option<(String, Arc<DatabaseError>)>,
}

impl ReplicaSync {
    pub(crate) fn expired(&self) -> bool {
        self.deadline.is_some_and(|at| Instant::now() >= at)
    }

    // 只记录阻止本轮封存完成的步骤。源表同步、UUID 表建表与复制都可能触发重入。
    pub(crate) fn observe(&mut self, table: &str, result: Result<()>) -> Result<()> {
        self.interrupted = match &result {
            Err(DatabaseError::ScanRequestFailed { source }) => Some((table.into(), source.clone())),
            _ => None,
        };
        result
    }

    pub(crate) fn check_restart(&self) -> Result<()> {
        if let Some((table, cause)) = &self.interrupted {
            return Err(ReplicaDeadline::expired(table.clone(), Some(cause)));
        }
        Ok(())
    }

    fn not_started(&self, table: &str) -> DatabaseError {
        self.check_restart()
            .err()
            .unwrap_or_else(|| DatabaseError::ReplicaSyncNotStarted { table: table.into() })
    }

    fn start(&mut self, table: &str) -> Result<Instant> {
        let at = *self
            .deadline
            .get_or_insert_with(|| Instant::now() + Duration::from_secs(30));
        // 重入后重新读取布局也可能耗尽剩余预算。仅当不能发出新一轮同步时沿用中断证据。
        if Instant::now() >= at {
            return Err(self.not_started(table));
        }
        self.interrupted = None;
        Ok(at)
    }
}

/// 先独立核实物理表存在，避免 SYNC 的多节点错误行掩盖缺表。各 Keeper 组分别固定日志水位。
pub(crate) async fn synchronize(
    client: &Client, cluster: &str, database: &str, table: &str, partition: Option<&str>, qualified: &str,
    budget: &mut ReplicaSync,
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
    // 初次布局读取不占用追赶时间。整轮重入时，重新固定日志水位的每次尝试都受原期限约束。
    let limit = budget.deadline.map(|at| ReplicaDeadline { at, table });
    let barrier = match checked_until::<ReplicaBarrier>(before, |proof| proof.coverage, limit).await {
        // 未取得布局就无法发出 SYNC，此时没有副本积压的证据。
        Err(DatabaseError::ReplicaNotReady { .. }) => return Err(budget.not_started(table)),
        result => result?,
    };
    if barrier.present != 1 {
        return Err(DatabaseError::ClusterTableIncomplete { table: table.into() });
    }
    // 先独立证明日志已拉入，再读取队列。标量子查询可能在读取 log_pointer
    // 前执行，回归副本可能先返回空队列，随后才把水位以内的部件加入队列。
    let (mode, condition, queue) = match partition {
        Some(job) => (
            "PULL",
            "arrayExists(x -> x.1=zookeeper_path, ?) AND arrayAll(x -> x.1!=zookeeper_path OR x.2=0 OR log_pointer>x.2, ?)",
            Some(
                metadata(
                    client,
                    cluster,
                    "view(SELECT count() AS pending FROM system.replication_queue WHERE database=? AND table=?
                    AND (empty(new_part_name) OR startsWith(new_part_name,concat(partitionID(?),'_'))))",
                    "toUInt8(covered),sum(pending),toString(arraySort(groupArray((_shard_num,serverUUID()))))",
                )
                .bind(database)
                .bind(table)
                .bind(job),
            ),
        ),
        None => (
            "LIGHTWEIGHT",
            "(log_pointer>log_max_index OR log_max_index=0) AND inserts_in_queue=0 AND part_mutations_in_queue=0",
            None,
        ),
    };
    let query = metadata(
        client,
        cluster,
        &format!(
            "view(SELECT count() AS n, countIf(NOT is_readonly AND NOT is_session_expired
          AND active_replicas*2>total_replicas AND {condition}) AS ready
          FROM system.replicas WHERE database=? AND table=?)"
        ),
        "toUInt8(covered),min(n),min(ready),toString(arraySort(groupArray((_shard_num,serverUUID()))))",
    );
    let query = if queue.is_some() {
        query.bind(&barrier.positions).bind(&barrier.positions)
    } else {
        query
    };
    let sync = active_ddl(client).query(&format!(
        "SYSTEM SYNC REPLICA ON CLUSTER {} {qualified} {mode}",
        identifier(cluster)?
    ));
    let deadline = budget.start(table)?;
    sync.execute_scan().await?;
    await_replica(query.bind(database).bind(table), queue, table, deadline).await
}

/// 同步与后续轮询共用截止时间。两次证明必须来自同一组响应成员。
async fn await_replica(query: Query, queue: Option<Query>, table: &str, deadline: Instant) -> Result<()> {
    let limit = Some(ReplicaDeadline { at: deadline, table });
    while Instant::now() < deadline {
        let (_, rows, ready, members) =
            checked_until::<(u8, u64, u64, String)>(query.clone(), |row| row.0, limit).await?;
        if rows != 1 {
            return Err(DatabaseError::ClusterTableIncomplete { table: table.into() });
        }
        if ready == 1 {
            let Some(queue) = &queue else {
                return Ok(());
            };
            if Instant::now() >= deadline {
                break;
            }
            let (_, pending, responders) =
                checked_until::<(u8, u64, String)>(queue.clone(), |row| row.0, limit).await?;
            if pending == 0 && members == responders {
                return Ok(());
            }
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
    use tokio::time::advance;

    #[tokio::test(start_paused = true)]
    async fn a_recovered_peer_cannot_turn_a_missed_restart_into_replica_lag() -> Result<()> {
        let mut slow = ReplicaSync::default();
        let mut peer = ReplicaSync::default();
        slow.start("slow")?;
        advance(Duration::from_millis(500)).await;
        peer.start("peer")?;
        let interrupted = Err(DatabaseError::ScanRequestFailed {
            source: Arc::new(DatabaseError::ClusterProbeIncomplete),
        });
        assert!(peer.observe("snapshot", interrupted).is_err());
        advance(Duration::from_millis(29450)).await;
        assert!(!slow.expired() && !peer.expired());
        advance(Duration::from_millis(100)).await;
        let late = slow.start("slow").map(|_| ());
        let recovered = peer.start("peer").map(|_| ());
        assert!(recovered.is_ok() && peer.check_restart().is_ok());

        assert!(matches!(late, Err(DatabaseError::ReplicaSyncNotStarted { table }) if table=="slow"));
        Ok(())
    }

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
        let deadline = Instant::now() + Duration::from_secs(30);
        mock.add(handlers::provide([(1u8, 1u64, 0u64, String::new())]));
        mock.add(handlers::provide([(1u8, 1u64, 1u64, String::new())]));
        await_replica(client.query("SELECT 1"), None, "t", deadline).await?;
        mock.add(handlers::provide([(1u8, 0u64, 0u64, String::new())]));
        assert!(matches!(
            await_replica(client.query("SELECT 1"), None, "t", deadline).await,
            Err(DatabaseError::ClusterTableIncomplete { .. })
        ));
        mock.add(handlers::provide([(0u8, 1u64, 1u64, String::new())]));
        assert!(matches!(
            await_replica(client.query("SELECT 1"), None, "t", deadline).await,
            Err(DatabaseError::ClusterProbeIncomplete)
        ));
        assert!(!DatabaseError::ClusterMembersMissing.is_transient_connectivity_failure());
        assert!(!DatabaseError::ReplicaNotReady { table: "t".into() }.is_transient_connectivity_failure());
        Ok(())
    }

    #[tokio::test]
    async fn partition_queue_must_follow_the_watermark_on_the_same_members() -> Result<()> {
        let mock = Mock::new();
        let client = Client::default()
            .with_url(mock.url())
            .with_validation(false)
            .with_compression(Compression::None);
        let wait = |deadline| {
            await_replica(
                client.query("SELECT pointer"),
                Some(client.query("SELECT queue")),
                "t",
                deadline,
            )
        };
        // 同步已经用完预算，不应再发起第一轮探测。
        assert!(matches!(
            wait(Instant::now()).await,
            Err(DatabaseError::ReplicaNotReady { .. })
        ));
        let members = "[(1,a),(2,b)]";
        mock.add(handlers::provide([(1u8, 1u64, 0u64, members.to_owned())]));
        for (pending, responders) in [(0u64, "[(1,a),(2,c)]"), (1, members), (0, members)] {
            mock.add(handlers::provide([(1u8, 1u64, 1u64, members.to_owned())]));
            mock.add(handlers::provide([(1u8, pending, responders.to_owned())]));
        }
        wait(Instant::now() + Duration::from_secs(5)).await?;
        // 空队列也必须有多数派，不能沿用上次指针查询的覆盖。
        mock.add(handlers::provide([(1u8, 1u64, 1u64, members.to_owned())]));
        mock.add(handlers::provide([(0u8, 0u64, members.to_owned())]));
        assert!(matches!(
            wait(Instant::now() + Duration::from_secs(5)).await,
            Err(DatabaseError::ClusterProbeIncomplete)
        ));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn replica_deadline_stops_retries_and_releases_the_recovery_ticket() -> Result<()> {
        use crate::execution::{
            queries::with_scan_cancellation, recovery::ScanDatabaseExecution, transport::tests::Blackhole,
        };
        use tokio_util::sync::CancellationToken;
        let server = Blackhole::start(false).await;
        let execution = ScanDatabaseExecution::new(&server.config)?;
        for queue in [false, true] {
            let mock = Mock::new();
            let client = Client::default()
                .with_url(mock.url())
                .with_validation(false)
                .with_compression(Compression::None);
            if queue {
                mock.add(handlers::provide([(1u8, 1u64, 1u64, "x".to_owned())]));
                mock.add(handlers::provide([(0u8, 0u64, "x".to_owned())]));
            } else {
                mock.add(handlers::provide([(0u8, 1u64, 1u64, "x".to_owned())]));
            }
            // 退避 50 ms 后才可重试。下一份有效响应只能由新的读取消费。
            mock.add(handlers::provide([(1u8, 1u64, 1u64, "x".to_owned())]));
            let result = with_scan_cancellation(
                CancellationToken::new(),
                Some(execution.clone()),
                await_replica(
                    client.query("SELECT pointer"),
                    queue.then(|| client.query("SELECT queue")),
                    "t",
                    Instant::now() + Duration::from_millis(25),
                ),
            )
            .await;
            assert!(
                matches!(&result,Err(DatabaseError::ReplicaReadDeadline{table,source}) if table=="t" && matches!(source.as_ref(), DatabaseError::ClusterProbeIncomplete)),
                "{result:?}"
            );
            assert!(execution.recovery_started().await.is_none());
            with_scan_cancellation(
                CancellationToken::new(),
                Some(execution.clone()),
                await_replica(
                    client.query("SELECT fresh"),
                    None,
                    "t",
                    Instant::now() + Duration::from_secs(1),
                ),
            )
            .await?;
        }
        server.stop().await;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn replica_deadline_also_bounds_quorum_retries_without_an_execution() {
        use crate::execution::read::tests::server;
        let (url, requests) = server(vec![(500, b"Code: 289. REPLICA_IS_NOT_IN_QUORUM".to_vec())]).await;
        let client = Client::default()
            .with_url(url)
            .with_validation(false)
            .with_compression(Compression::None);
        let result = await_replica(
            client.query("SELECT pointer"),
            None,
            "t",
            Instant::now() + Duration::from_millis(25),
        )
        .await;
        assert!(
            matches!(&result, Err(error @ DatabaseError::ReplicaReadDeadline { .. })
            if error.diagnostic_class() == ("server_response", Some(289)) && !error.is_transient_connectivity_failure()),
            "{result:?}"
        );
        assert!(matches!(requests.await, Ok(rows) if rows.len() == 1));
    }
}
