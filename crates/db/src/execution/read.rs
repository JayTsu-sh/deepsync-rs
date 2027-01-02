//! 保留原有一致性设置；副本尚未到达已确认 quorum 时切换副本重试读取。
use crate::execution::{
    queries::current_execution,
    recovery::{ReplicaDeadline, RequestSafety},
};
use crate::{
    error::{DatabaseError, Result},
    execution::queries::{check_scan_cancellation, scan_retry_delay},
};
use clickhouse::{RowOwned, RowRead, error::Error, query::Query};
use std::{
    future::Future,
    time::{Duration, Instant},
};
use tracing::warn;

pub(crate) trait QuorumRead {
    async fn fetch_quorum_one<T: RowOwned + RowRead>(self) -> Result<T>;
    async fn fetch_quorum_all<T: RowOwned + RowRead>(self) -> Result<Vec<T>>;
}

impl QuorumRead for Query {
    async fn fetch_quorum_one<T: RowOwned + RowRead>(self) -> Result<T> {
        read_quorum(self, |query| async move { Ok(query.fetch_one::<T>().await?) }).await
    }
    async fn fetch_quorum_all<T: RowOwned + RowRead>(self) -> Result<Vec<T>> {
        read_quorum(self, |query| async move { Ok(query.fetch_all::<T>().await?) }).await
    }
}

/// 每次尝试独立消费整个响应，读取中断后丢弃本次结果并从查询起点重试。
pub(crate) fn read_quorum<T, F, Fut>(query: Query, operation: F) -> impl Future<Output = Result<T>>
where
    F: FnMut(Query) -> Fut,
    Fut: Future<Output = Result<T>>,
{
    read_quorum_until(query, None, operation)
}

pub(super) async fn read_quorum_until<T, F, Fut>(
    query: Query, deadline: Option<ReplicaDeadline<'_>>, mut operation: F,
) -> Result<T>
where
    F: FnMut(Query) -> Fut,
    Fut: Future<Output = Result<T>>,
{
    if let Some(execution) = current_execution() {
        check_scan_cancellation()?;
        let mut retried = false;
        return execution
            .request_until(RequestSafety::ReadOnly, deadline, || {
                let request = if retried {
                    query.clone().with_option("load_balancing", "random")
                } else {
                    query.clone()
                };
                retried = true;
                operation(request)
            })
            .await;
    }
    let started = Instant::now();
    let mut first_failure = None;
    loop {
        check_scan_cancellation()?;
        if let Some(limit) = deadline {
            limit.check(first_failure.as_ref())?;
        }
        let request = if first_failure.is_some() {
            query.clone().with_option("load_balancing", "random")
        } else {
            query.clone()
        };
        match operation(request).await {
            Err(error)
                if matches!(&error, DatabaseError::ClickHouseError(Error::BadResponse(message))
                if message.contains("REPLICA_IS_NOT_IN_QUORUM"))
                    && started.elapsed() < Duration::from_secs(30) =>
            {
                if first_failure.is_none() {
                    first_failure = Some(error.into());
                    warn!(
                        "Replica has not reached the acknowledged quorum; retrying the consistent read on another replica"
                    );
                }
                let delay = Duration::from_millis(50);
                scan_retry_delay(deadline.map_or(delay, |limit| limit.backoff(delay))).await?;
            }
            result => return result,
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
pub(crate) mod tests {
    use super::*;
    use crate::{DatabaseError, scan::with_scan_cancellation};
    use clickhouse::{Client, Compression};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        task::JoinHandle,
        time::timeout,
    };
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn cancellation_during_replica_backoff_does_not_issue_another_request() {
        let (url, server) = server(vec![(500, b"Code: 289. REPLICA_IS_NOT_IN_QUORUM".to_vec())]).await;
        let client = Client::default()
            .with_url(url)
            .with_validation(false)
            .with_compression(Compression::None);
        let cancel = CancellationToken::new();
        let token = cancel.clone();
        let request = tokio::spawn(async move {
            with_scan_cancellation(token, None, client.query("SELECT 42").fetch_quorum_one::<u64>()).await
        });
        let requests = server.await.unwrap();
        cancel.cancel();
        let result = timeout(Duration::from_millis(200), request).await.unwrap().unwrap();
        assert!(matches!(result, Err(DatabaseError::ScanCancelled)));
        assert_eq!(requests.len(), 1);
    }

    pub(crate) async fn server(responses: Vec<(u16, Vec<u8>)>) -> (String, JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let mut requests = Vec::with_capacity(responses.len());
            for (status, body) in responses {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut bytes = Vec::with_capacity(4096);
                let mut chunk = [0; 4096];
                loop {
                    let count = socket.read(&mut chunk).await.unwrap();
                    assert!(count > 0);
                    bytes.extend_from_slice(&chunk[..count]);
                    if let Some(end) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
                        let headers = String::from_utf8_lossy(&bytes[..end]);
                        let length = headers
                            .lines()
                            .find_map(|line| {
                                line.to_ascii_lowercase()
                                    .strip_prefix("content-length:")
                                    .and_then(|value| value.trim().parse::<usize>().ok())
                            })
                            .unwrap_or(0);
                        if bytes.len() >= end + 4 + length {
                            requests.push(headers.lines().next().unwrap().to_owned());
                            break;
                        }
                    }
                }
                let header = format!(
                    "HTTP/1.1 {status} Test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                socket.write_all(header.as_bytes()).await.unwrap();
                socket.write_all(&body).await.unwrap();
            }
            requests
        });
        (format!("http://{address}"), task)
    }

    #[tokio::test]
    async fn retries_replica_lag_without_weakening_consistency() {
        let (url, server) = server(vec![
            (500, b"Code: 289. REPLICA_IS_NOT_IN_QUORUM".to_vec()),
            (200, 42_u64.to_le_bytes().to_vec()),
        ])
        .await;
        let client = Client::default()
            .with_url(url)
            .with_validation(false)
            .with_compression(Compression::None)
            .with_option("select_sequential_consistency", "1")
            .with_option("load_balancing", "in_order");
        let result = client.query("SELECT 42").fetch_quorum_one::<u64>().await;
        if result.is_err() {
            server.abort();
        }
        assert_eq!(result.unwrap(), 42);
        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 2);
        assert!(
            requests
                .iter()
                .all(|request| request.contains("select_sequential_consistency=1"))
        );
        assert!(requests[1].contains("load_balancing=random"));
    }

    #[tokio::test]
    async fn other_database_failures_are_not_retried() {
        let (url, server) = server(vec![(403, b"permission denied".to_vec())]).await;
        let client = Client::default()
            .with_url(url)
            .with_validation(false)
            .with_compression(Compression::None);
        assert!(client.query("SELECT 42").fetch_quorum_one::<u64>().await.is_err());
        assert_eq!(server.await.unwrap().len(), 1);
    }
}
