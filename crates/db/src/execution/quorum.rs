//! 单副本分片在 `ClickHouse` 26.3 使用 auto 会等待不存在的副本确认。
//! 核对分片配置和表注册副本数，不能因多副本暂时离线而降低确认要求。
use super::read::QuorumRead;
use crate::{DatabaseError, Result};
use clickhouse::Client;
use std::sync::Arc;
use tokio::sync::OnceCell;

#[derive(Clone, Default)]
pub(crate) struct WriteQuorum(Arc<OnceCell<&'static str>>);

impl WriteQuorum {
    pub(crate) fn is_single_replica(&self) -> bool {
        self.0.get() == Some(&"1")
    }

    pub(crate) async fn client(&self, client: &Client, cluster: &str, database: &str) -> Result<Client> {
        // 同一执行只共享查询成功的策略，不共享可取消连接或批次去重身份。
        let setting = self.0.get_or_try_init(|| resolve(client, cluster, database)).await?;
        Ok(client.clone().with_option("insert_quorum", *setting))
    }
}

async fn resolve(client: &Client, cluster: &str, database: &str) -> Result<&'static str> {
    let (min, max) = client
        .query(
            "SELECT min(n), max(n) FROM (SELECT count() AS n FROM system.clusters WHERE cluster=? GROUP BY shard_num)",
        )
        .bind(cluster)
        .fetch_quorum_one::<(u64, u64)>()
        .await?;
    let setting = policy(min, max)?;
    if setting == "1" {
        // 同库其他服务可使用不同副本布局。只核对本产品的 Keeper 路径，不能按在线数降级。
        let conflicts = client
            .query(
                "SELECT count() FROM clusterAllReplicas(?, system.replicas) WHERE database=? \
                 AND (startsWith(zookeeper_path, ?) OR startsWith(zookeeper_path, ?)) AND total_replicas != 1",
            )
            .bind(cluster)
            .bind(database)
            .bind(format!("/clickhouse/deepsync/{database}/"))
            .bind(format!("/deepsync/catalogue/{database}/"))
            .fetch_quorum_one::<u64>()
            .await?;
        if conflicts != 0 {
            return Err(DatabaseError::ConfigError(
                "ClickHouse single-replica topology conflicts with the registered DeepSync replicas".into(),
            ));
        }
    }
    Ok(setting)
}

fn policy(min: u64, max: u64) -> Result<&'static str> {
    match (min, max) {
        (1, 1) => Ok("1"),
        (2.., _) if min <= max => Ok("auto"),
        (1, 2..) => Err(DatabaseError::ConfigError(
            "ClickHouse cluster mixes single-replica and replicated shards; cannot select a safe write quorum".into(),
        )),
        _ => Err(DatabaseError::ConfigError(
            "ClickHouse cluster has no valid shard topology".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clickhouse::test::{Mock, handlers};
    use std::error::Error;
    use std::future::{pending, ready};
    use std::result::Result as TestResult;
    use std::time::Duration;
    use tokio::time::timeout;

    #[test]
    fn only_uniformly_single_replica_shards_use_one() -> Result<()> {
        assert_eq!(policy(1, 1)?, "1");
        assert_eq!(policy(2, 2)?, "auto");
        assert_eq!(policy(2, 3)?, "auto");
        assert!(policy(0, 0).is_err());
        assert!(policy(1, 2).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn topology_failure_is_not_cached_and_workers_share_success() -> Result<()> {
        let mock = Mock::new();
        let client = Client::default().with_url(mock.url());
        let quorum = WriteQuorum::default();
        mock.add(handlers::provide([(0u64, 0u64)]));
        assert!(quorum.client(&client, "test", "db").await.is_err());
        mock.add(handlers::provide([(1u64, 1u64)]));
        mock.add(handlers::provide([1u64]));
        assert!(quorum.client(&client, "test", "db").await.is_err());
        mock.add(handlers::provide([(1u64, 1u64)]));
        mock.add(handlers::provide([0u64]));
        quorum.client(&client, "test", "db").await?;
        quorum.clone().client(&client, "test", "db").await?;
        assert_eq!(quorum.0.get(), Some(&"1"));
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_workers_resolve_topology_once() -> Result<()> {
        let mock = Mock::new();
        let client = Client::default().with_url(mock.url());
        let quorum = WriteQuorum::default();
        // 所有并发调用只允许消费一组拓扑响应。
        mock.add(handlers::provide([(1u64, 1u64)]));
        mock.add(handlers::provide([0u64]));
        let worker = |shared: WriteQuorum| {
            let client = client.clone();
            async move { shared.client(&client, "test", "db").await }
        };
        tokio::try_join!(worker(quorum.clone()), worker(quorum.clone()), worker(quorum))?;
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_initializer_releases_waiting_worker() -> TestResult<(), Box<dyn Error>> {
        let mock = Mock::new();
        let client = Client::default().with_url(mock.url());
        let quorum = WriteQuorum::default();
        let mut initializer = Box::pin(quorum.0.get_or_init(pending));
        let mut waiter = Box::pin(quorum.client(&client, "test", "db"));
        // 依次轮询初始化和等待任务，不依赖定时延迟。
        tokio::select! {
            biased;
            _ = &mut initializer => panic!("pending initializer completed"),
            _ = &mut waiter => panic!("worker bypassed initialization"),
            () = ready(()) => {}
        }
        mock.add(handlers::provide([(2u64, 2u64)]));
        drop(initializer);
        timeout(Duration::from_secs(5), waiter).await??;
        assert_eq!(quorum.0.get(), Some(&"auto"));
        Ok(())
    }
}
