//! SQL failure boundaries are exercised through the actual catalogue session and HTTP client.

use std::sync::Arc;

use clickhouse::error::Error as ClickHouseError;
use clickhouse::test::{Mock, handlers};
use clickhouse::{Client, Compression};
use data_mover::model::{BackendKind, EntryKind, ObservedEntry};
use hyper::StatusCode;
use serde::{Deserialize, Serialize};

use super::{ClickHouseDatabase, ComparisonMode};
use crate::catalogue::lifecycle::ScanGenerationLifecycle;
use crate::execution::with_scan_cancellation;
use crate::{ClickHouseConfig, DatabaseError, Result};
use uuid::Uuid;

fn config(mock: &Mock) -> ClickHouseConfig {
    ClickHouseConfig {
        path_shard_dsns: None,
        mode: Default::default(),
        cluster: None,
        dsn: mock.url().into(),
        database: "default".into(),
        username: "default".into(),
        password: None,
        dial_timeout: 1,
        read_timeout: 1,
    }
}

async fn catalogue(mock: &Mock) -> Result<ClickHouseDatabase> {
    let config = config(mock);
    let client = Client::default()
        .with_url(mock.url())
        .with_validation(false)
        .with_compression(Compression::None);
    let database = ClickHouseDatabase::with_client(&config, "batch_fault", client)?;
    // An initialized recovery generation classifies in one query, without schema discovery.
    *database.generation_lifecycle.lock().await = ScanGenerationLifecycle {
        working: Some(1),
        copy_recovery: true,
        ..Default::default()
    };
    Ok(database)
}

#[derive(Debug, Deserialize, PartialEq, Eq, clickhouse::Row)]
struct ExclusionReply {
    relative_path: String,
    version_id: String,
    data_unchanged: bool,
}

#[tokio::test]
async fn borrowed_exclusion_keys_preserve_the_rowbinary_wire_shape() -> Result<()> {
    let mock = Mock::new();
    let database = catalogue(&mock).await?;
    let recorded = mock.add(handlers::record::<ExclusionReply>());
    let keys = vec![
        ("目录/文件".to_owned(), String::new(), true),
        ("other".to_owned(), "v1".to_owned(), false),
    ];
    database.write_catalogue_exclusions("owned_exclusions", &keys).await?;
    let actual: Vec<ExclusionReply> = recorded.collect().await;
    let expected: Vec<_> = keys
        .into_iter()
        .map(|(relative_path, version_id, data_unchanged)| ExclusionReply {
            relative_path,
            version_id,
            data_unchanged,
        })
        .collect();
    assert_eq!(actual, expected);
    Ok(())
}

fn entry() -> Arc<ObservedEntry> {
    Arc::new(crate::observed_fixtures::observation(
        BackendKind::Nfs,
        "present".into(),
        EntryKind::File,
        1,
        [0; 3],
        None,
        None,
        None,
        None,
    ))
}

#[tokio::test]
async fn failed_insert_cleans_staging_and_a_later_batch_can_finish() -> Result<()> {
    let mock = Mock::new();
    let database = catalogue(&mock).await?;
    mock.add(handlers::record_ddl());
    mock.add(handlers::failure(StatusCode::SERVICE_UNAVAILABLE));
    let failed_cleanup = mock.add(handlers::record_ddl());
    let first = database
        .compare_catalogue_batch(&[entry()], ComparisonMode::PublishObserved)
        .await;
    assert!(matches!(
        first,
        Err(DatabaseError::ClickHouseError(ClickHouseError::BadResponse(_)))
    ));
    assert!(failed_cleanup.query().await.starts_with("DROP TABLE"));

    mock.add(handlers::record_ddl());
    mock.add(handlers::provide(Vec::<u8>::new()));
    let merge = mock.add(handlers::record_ddl());
    let cleanup = mock.add(handlers::record_ddl());
    assert!(
        database
            .compare_catalogue_batch(&[], ComparisonMode::PublishObserved)
            .await?
            .is_empty()
    );
    assert!(merge.query().await.starts_with("INSERT INTO"));
    assert!(cleanup.query().await.starts_with("DROP TABLE"));
    Ok(())
}

#[tokio::test]
async fn failed_classification_cleans_staging_without_publishing() -> Result<()> {
    let mock = Mock::new();
    let database = catalogue(&mock).await?;
    mock.add(handlers::record_ddl());
    mock.add(handlers::provide(Vec::<u8>::new()));
    mock.add(handlers::failure(StatusCode::SERVICE_UNAVAILABLE));
    let cleanup = mock.add(handlers::record_ddl());
    let result = database
        .compare_catalogue_batch(&[entry()], ComparisonMode::PublishObserved)
        .await;
    assert!(matches!(
        result,
        Err(DatabaseError::ClickHouseError(ClickHouseError::BadResponse(_)))
    ));
    assert!(cleanup.query().await.starts_with("DROP TABLE"));
    Ok(())
}

#[tokio::test]
async fn classification_and_cleanup_failures_are_both_retained() -> Result<()> {
    let mock = Mock::new();
    let database = catalogue(&mock).await?;
    mock.add(handlers::record_ddl());
    mock.add(handlers::provide(Vec::<u8>::new()));
    mock.add(handlers::failure(StatusCode::BAD_GATEWAY));
    mock.add(handlers::failure(StatusCode::SERVICE_UNAVAILABLE));
    let result = database
        .compare_catalogue_batch(&[entry()], ComparisonMode::PublishObserved)
        .await;
    match result {
        Err(DatabaseError::CatalogueBatchCleanupFailed { source, cleanup }) => {
            assert!(
                matches!(*source, DatabaseError::ClickHouseError(ClickHouseError::BadResponse(ref message)) if message.contains("Bad Gateway"))
            );
            assert!(
                matches!(*cleanup, DatabaseError::ClickHouseError(ClickHouseError::BadResponse(ref message)) if message.contains("Service Unavailable"))
            );
        }
        _ => panic!("both the operation and cleanup failures must survive"),
    }
    Ok(())
}

#[derive(Serialize, clickhouse::Row)]
struct DifferenceReply<'a> {
    relative_path: &'a str,
    version_id: &'a str,
    change_code: u8,
    target_version: Option<&'a str>,
}

#[tokio::test]
async fn an_invalid_classification_cannot_publish_a_partial_plan() -> Result<()> {
    let mock = Mock::new();
    let database = catalogue(&mock).await?;
    mock.add(handlers::record_ddl());
    mock.add(handlers::provide(Vec::<u8>::new()));
    mock.add(handlers::provide(["present", "absent"].map(|relative_path| {
        DifferenceReply {
            relative_path,
            version_id: "",
            change_code: 0,
            target_version: None,
        }
    })));
    let cleanup = mock.add(handlers::record_ddl());
    let result = database
        .compare_catalogue_batch(&[entry()], ComparisonMode::PublishObserved)
        .await;
    assert!(matches!(
        result,
        Err(DatabaseError::ObservationProjectionMismatch {
            field: "catalogue classification key"
        })
    ));
    assert!(cleanup.query().await.starts_with("DROP TABLE"));
    Ok(())
}

#[tokio::test]
async fn owned_cleanup_submits_both_drops_and_retries_under_independent_cancellation() -> Result<()> {
    use tokio_util::sync::CancellationToken;
    use utils::app_config::ClickHouseMode;
    let mock = Mock::new();
    let mut config = config(&mock);
    config.mode = ClickHouseMode::Cluster;
    config.cluster = Some("cluster".into());
    let database = ClickHouseDatabase::new(&config, "batch_fault")?;
    let table = format!("exclude_{}", Uuid::new_v4().simple());
    for failed_first in [true, false] {
        if failed_first {
            mock.add(handlers::failure(StatusCode::FORBIDDEN));
            mock.add(handlers::record_ddl());
        } else {
            mock.add(handlers::record_ddl());
            mock.add(handlers::failure(StatusCode::FORBIDDEN));
        }
        assert!(database.drop_comparison_table(&table, true, false).await.is_err());
        let first = mock.add(handlers::record_ddl());
        let second = mock.add(handlers::record_ddl());
        let cancelled = CancellationToken::new();
        cancelled.cancel();
        with_scan_cancellation(cancelled, None, database.drop_comparison_table(&table, true, true)).await?;
        let drops = [first.query().await, second.query().await];
        assert!(
            drops
                .iter()
                .all(|q| q.starts_with("DROP TABLE IF EXISTS") && q.contains(&table))
        );
        assert_eq!(drops.iter().filter(|q| q.contains("__catalogue_")).count(), 1);
    }
    Ok(())
}

#[tokio::test]
async fn concurrent_drop_failures_keep_both_typed_causes() -> Result<()> {
    use utils::app_config::ClickHouseMode;
    let mock = Mock::new();
    let mut config = config(&mock);
    config.mode = ClickHouseMode::Cluster;
    config.cluster = Some("cluster".into());
    let database = ClickHouseDatabase::new(&config, "batch_fault")?;
    mock.add(handlers::failure(StatusCode::FORBIDDEN));
    mock.add(handlers::failure(StatusCode::UNAUTHORIZED));
    let result = database.drop_comparison_table("exclude_batch", true, false).await;
    let Err(DatabaseError::TemporaryDropsFailed { route, storage }) = result else {
        panic!("expected both drop failures: {result:?}");
    };
    let statuses = [route, storage].map(|error| match *error {
        DatabaseError::ClickHouseError(ClickHouseError::BadResponse(message)) => message,
        error => panic!("unexpected cause: {error:?}"),
    });
    assert!(statuses.contains(&"Forbidden".to_owned()) && statuses.contains(&"Unauthorized".to_owned()));
    Ok(())
}

#[tokio::test]
async fn only_interrupted_drop_is_retried_without_hiding_permission_failure() -> Result<()> {
    use super::TemporaryDrops;
    use utils::app_config::ClickHouseMode;
    let mock = Mock::new();
    let mut config = config(&mock);
    config.mode = ClickHouseMode::Cluster;
    config.cluster = Some("cluster".into());
    let database = ClickHouseDatabase::new(&config, "batch_fault")?;
    for storage in [false, true] {
        let retry = mock.add(handlers::record_ddl());
        let permanent = Err(DatabaseError::ClickHouseError(ClickHouseError::BadResponse(
            "403 Forbidden".into(),
        )));
        let pending = Err(DatabaseError::ScanRequestFailed {
            source: Arc::new(DatabaseError::ClusterProbeIncomplete),
        });
        let (route, local) = if storage {
            (permanent, pending)
        } else {
            (pending, permanent)
        };
        let result = database
            .retry_temporary_drops("exclude_batch", TemporaryDrops { route, storage: local })
            .await;
        assert!(matches!(
            result,
            Err(DatabaseError::ClickHouseError(ClickHouseError::BadResponse(_)))
        ));
        assert_eq!(retry.query().await.contains("__catalogue_"), storage);
    }
    Ok(())
}

#[tokio::test]
async fn bounded_cleanup_preserves_a_completed_failure_when_its_peer_stalls() -> Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use utils::app_config::ClickHouseMode;

    for stalled_storage in [true, false] {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let mut config = config(&Mock::new());
        config.dsn = format!("http://{}", listener.local_addr()?);
        config.mode = ClickHouseMode::Cluster;
        config.cluster = Some("cluster".into());
        let database = ClickHouseDatabase::new(&config, "batch_fault")?;
        let server = async {
            let mut pending = None;
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().await?;
                let mut bytes = Vec::new();
                while !String::from_utf8_lossy(&bytes).contains(" SYNC") {
                    assert!(stream.read_buf(&mut bytes).await? > 0);
                }
                if String::from_utf8_lossy(&bytes).contains("__catalogue_") == stalled_storage {
                    pending = Some(stream);
                } else {
                    stream
                        .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 9\r\nConnection: close\r\n\r\nForbidden")
                        .await?;
                }
            }
            std::io::Result::Ok(pending)
        };
        // 若实现遗漏其中一侧，不能永久等待第二个连接。
        let accept = tokio::time::timeout(std::time::Duration::from_secs(3), server);
        let (pending, result) = tokio::join!(accept, database.drop_comparison_table("exclude_batch", true, true));
        assert!(pending.map_err(std::io::Error::other)??.is_some());
        let Err(DatabaseError::TemporaryDropsFailed { route, storage }) = result else {
            panic!("expected refusal and timeout: {result:?}");
        };
        let (denied, expired) = if stalled_storage {
            (route, storage)
        } else {
            (storage, route)
        };
        assert!(matches!(
            *denied,
            DatabaseError::ClickHouseError(ClickHouseError::BadResponse(_))
        ));
        assert!(matches!(*expired, DatabaseError::ComparisonCleanupTimeout { .. }));
    }
    Ok(())
}

#[test]
fn dual_drop_cancellation_requires_both_confirmations() {
    let both = |storage| DatabaseError::TemporaryDropsFailed {
        route: Box::new(DatabaseError::ScanCancelled),
        storage: Box::new(storage),
    };
    assert!(both(DatabaseError::ScanCancelled).is_confirmed_scan_cancellation());
    assert!(!both(DatabaseError::ClusterProbeIncomplete).is_confirmed_scan_cancellation());
}
