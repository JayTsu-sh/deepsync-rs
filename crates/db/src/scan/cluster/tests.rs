//! 真正经过六个副本的读写，验证共享表不会跨 job 比较或删除。
use super::*;
use crate::DatabaseExecutionMonitor;
use crate::scan::ObservationTarget;
use crate::scan::{COMPLETED, RUNNING};
use crate::scan::{ScanFinalEvent, extension_summary};
use crate::scan::{ScanStore, with_scan_cancellation};
use clickhouse::test::{Mock, handlers};
use data_mover::model::{
    BackendIdentity, BackendKind, EntryKind, IdentityStrength, ObservedEntry, SourceIdentity, StoragePath,
    StorageTimestamp, SymlinkTarget, SymlinkTargetEncoding, TimePrecision,
};
use std::sync::atomic::AtomicUsize;
use std::{env, error::Error, result::Result as TestResult};
use task_model::ChangeKind;
use task_model::observation::{ObservedItem, ObservedScanEvent};
use tokio::{join, sync::Barrier, task::JoinSet};
use tokio::{signal::ctrl_c, time::timeout};
use tokio_util::sync::CancellationToken;
use utils::app_config::ClickHouseMode;

fn mock_config(mock: &Mock) -> ClickHouseConfig {
    ClickHouseConfig {
        path_shard_dsns: None,
        mode: ClickHouseMode::Cluster,
        cluster: Some("clickhouse".into()),
        dsn: mock.url().into(),
        database: "schema_once".into(),
        username: "default".into(),
        password: None,
        dial_timeout: 1,
        read_timeout: 1,
    }
}

fn mock_schema_store(mock: &Mock) -> Result<ClusterScanStore> {
    ClusterScanStore::new(&mock_config(mock), "clickhouse", "job")
}

fn provide_scan_layout(mock: &Mock) {
    mock.add(handlers::provide([(
        "state".to_owned(),
        "Distributed(clickhouse, schema_once, state_local, cityHash64(job_id))".to_owned(),
        String::new(),
        String::new(),
    )]));
    mock.add(handlers::provide([layout::TableColumns {
        table: "state".to_owned(),
        columns: ["job_id String", "generation UInt8", "epoch UInt64", "ver DateTime64(9)"]
            .map(String::from)
            .to_vec(),
    }]));
}

#[tokio::test]
async fn reset_rechecks_membership_after_successful_layout_validation() -> Result<()> {
    let mock = Mock::new();
    let store = mock_schema_store(&mock)?;
    mock.add(handlers::provide([(
        "state_local".to_owned(),
        format!(
            "ReplicatedReplacingMergeTree('{}', '{{replica}}', ver) PARTITION BY job_id",
            store.keeper_path("state")
        ),
        "job_id".to_owned(),
        "job_id".to_owned(),
    )]));
    mock.add(handlers::provide([layout::TableColumns {
        table: "state_local".to_owned(),
        columns: ["job_id String", "generation UInt8", "epoch UInt64", "ver DateTime64(9)"]
            .map(String::from)
            .to_vec(),
    }]));
    mock.add(handlers::provide([(1u8, 0u8)]));
    assert!(matches!(
        store.clear_job().await,
        Err(DatabaseError::ClusterMembersMissing)
    ));
    Ok(())
}

#[tokio::test]
async fn layout_rejects_a_manifest_routed_to_another_database() -> Result<()> {
    let mock = Mock::new();
    mock.add(handlers::provide([(
        "scan_resume".to_owned(),
        "Distributed(clickhouse, other, scan_resume_local, cityHash64(job_id))".to_owned(),
        String::new(),
        String::new(),
    )]));
    assert!(matches!(
        mock_schema_store(&mock)?.initialize().await,
        Err(DatabaseError::ConfigError(_))
    ));
    Ok(())
}

#[tokio::test]
async fn binding_requires_database_and_configured_cluster_even_without_scan_layout() -> Result<()> {
    let mock = Mock::new();
    let mut config = mock_config(&mock);
    mock.add(handlers::provide([1u64]));
    mock.add(handlers::provide([0u8]));
    assert!(matches!(
        ScanStore::preflight_binding(&config, "job", false)?.await,
        Err(DatabaseError::ClusterProbeIncomplete)
    ));
    mock.add(handlers::provide([1u64]));
    mock.add(handlers::provide([1u8]));
    ScanStore::preflight_binding(&config, "job", false)?.await?;

    config.mode = ClickHouseMode::Single;
    config.cluster = None;
    mock.add(handlers::provide([0u64]));
    assert!(matches!(
        ScanStore::preflight_binding(&config, "job", true)?.await,
        Err(DatabaseError::ConfigError(_))
    ));
    mock.add(handlers::provide([1u64]));
    ScanStore::preflight_binding(&config, "job", true)?.await
}

#[tokio::test]
async fn cluster_ping_checks_connectivity_and_membership_in_one_request() -> Result<()> {
    let mock = Mock::new();
    let store = mock_schema_store(&mock)?;
    mock.add(handlers::provide([1u8]));
    store.ping().await?;
    mock.add(handlers::provide([0u8]));
    assert!(matches!(store.ping().await, Err(DatabaseError::ClusterProbeIncomplete)));
    Ok(())
}

#[tokio::test]
async fn generation_start_rejects_invalid_committed_generation() -> Result<()> {
    let mock = Mock::new();
    let store = mock_schema_store(&mock)?;
    mock.add(handlers::provide([CommittedScan {
        job_id: "job".into(),
        generation: 2,
        epoch: 31,
        ver: 31,
    }]));
    assert!(matches!(
        store.begin_scan_generation(32).await,
        Err(DatabaseError::ConversionError(_))
    ));
    Ok(())
}

#[tokio::test]
async fn generation_start_rejects_epoch_overflow() -> Result<()> {
    let mock = Mock::new();
    let store = crate::scan::ScanStore::new(&mock_config(&mock), "job")?;
    mock.add(handlers::provide::<CommittedScan>([]));
    mock.add(handlers::provide([state(i64::MAX, false, 1)]));
    assert!(matches!(
        store.begin_scan_generation(12).await,
        Err(DatabaseError::ConversionError(message)) if message.contains("epoch overflow")
    ));
    Ok(())
}

#[tokio::test]
async fn generation_start_reads_latest_manifest_once_after_startup_cleanup() -> Result<()> {
    let mock = Mock::new();
    let store = crate::scan::ScanStore::new(&mock_config(&mock), "job")?;
    mock.add(handlers::provide([(1u8, 1u8, 0u64)]));
    mock.add(handlers::provide([0u64]));
    mock.add(handlers::provide([(1u8, 1u8, 0u64)]));
    provide_scan_layout(&mock);
    mock.add(handlers::provide([(72u64, 6u64)]));
    mock.add(handlers::provide::<(u8, u64)>([]));
    mock.add(handlers::provide([state(31, false, 1)]));
    assert_eq!(store.load_resume_state().await?.map(|s| s.version), Some(31));

    // 恢复旧轮次可能推进 manifest。新轮次只需读已提交代次和最新 manifest。
    mock.add(handlers::provide([CommittedScan {
        job_id: "job".into(),
        generation: 1,
        epoch: 31,
        ver: 31,
    }]));
    let mut latest = state(41, true, 0);
    latest.version = 53;
    latest.phase = crate::scan::ABANDONED;
    mock.add(handlers::provide([latest]));
    let start = store.begin_scan_generation(20).await?;
    assert_eq!(start.generation, 0);
    assert_eq!(start.previous_version, 53);
    assert_eq!(start.event_time, 42);
    Ok(())
}

#[tokio::test]
async fn initialized_scan_discovers_both_staging_partitions_in_one_read() -> Result<()> {
    let mock = Mock::new();
    let store = mock_schema_store(&mock)?;
    provide_scan_layout(&mock);
    mock.add(handlers::provide([(72u64, 6u64)]));
    mock.add(handlers::provide([(0u8, 41u64), (1u8, 42u64)]));
    let batch = mock.add(handlers::record_ddl());
    let keys = mock.add(handlers::record_ddl());
    mock.add(handlers::provide::<ScanResumeState>([]));
    assert!(store.load_resume_state().await?.is_none());
    let drops = [batch.query().await, keys.query().await];
    for (table, id) in [("scan_resume_batch_local", 41), ("scan_resume_keys_local", 42)] {
        assert!(
            drops
                .iter()
                .any(|query| { query.contains(table) && query.contains(&format!("DROP PARTITION ('job',{id})")) })
        );
    }
    Ok(())
}

#[tokio::test]
async fn cleanup_before_initialization_accepts_missing_staging_tables() -> Result<()> {
    let mock = Mock::new();
    let store = mock_schema_store(&mock)?;
    mock.add(handlers::provide::<(String, String, String, String)>([]));
    store.cleanup_resume_batch().await?;
    mock.add(handlers::provide([(
        "scan_resume_keys_local".to_string(),
        "ReplicatedMergeTree('/clickhouse/deepsync/schema_once/scan_resume_keys_local/{shard}', '{replica}') PARTITION BY (job_id, batch_id) ORDER BY (job_id, relative_path, version_id)".to_string(),
        "(job_id, batch_id)".to_string(),
        "job_id, relative_path, version_id".to_string(),
    )]));
    mock.add(handlers::provide([layout::TableColumns {
        table: "scan_resume_keys_local".to_string(),
        columns: [
            "job_id String",
            "batch_id UInt64",
            "relative_path String",
            "version_id String",
        ]
        .map(String::from)
        .to_vec(),
    }]));
    mock.add(handlers::provide([(1u8, 43u64)]));
    let keys = mock.add(handlers::record_ddl());
    store.cleanup_resume_batch().await?;
    let query = keys.query().await;
    assert!(query.contains("scan_resume_keys_local") && query.contains("'job'") && query.contains("43"));
    Ok(())
}

#[tokio::test]
#[allow(clippy::unwrap_used)]
async fn staging_cleanup_groups_four_partitions_by_table_and_stops_before_next_group_on_error() -> Result<()> {
    use crate::execution::transport::tests::receive;
    use clickhouse::Compression;
    use tokio::{
        io::AsyncWriteExt,
        net::TcpListener,
        time::{sleep, timeout},
    };

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut store = mock_schema_store(&Mock::new())?;
    store.client = store
        .client
        .with_url(format!("http://{}", listener.local_addr().unwrap()))
        .with_compression(Compression::None)
        .with_validation(false);
    store.schema_ready.set(()).unwrap();
    let cleanup = store.cleanup_resume_batch();
    tokio::pin!(cleanup);
    let requests = async {
        let (mut query, _) = listener.accept().await.unwrap();
        assert!(String::from_utf8_lossy(&receive(&mut query).await).contains("UNION ALL"));
        // RowBinary，每个分区由表编号 UInt8 和批次 UInt64 标识。
        let mut rows = Vec::new();
        for id in 41u64..=45 {
            rows.push(u8::from(id % 2 == 0));
            rows.extend_from_slice(&id.to_le_bytes());
        }
        query
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    rows.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        query.write_all(&rows).await.unwrap();
        let mut drops = Vec::new();
        let mut expected = vec![("scan_resume_batch_local", 41, 43), ("scan_resume_keys_local", 42, 44)];
        while !expected.is_empty() {
            let (mut socket, _) = listener.accept().await.unwrap();
            let sql = String::from_utf8(receive(&mut socket).await).unwrap();
            assert_eq!(sql.matches("DROP PARTITION").count(), 2);
            let matched = expected.iter().position(|(table, _, _)| sql.contains(table)).unwrap();
            let (_, first, second) = expected.swap_remove(matched);
            assert!(sql.contains(&format!(
                "DROP PARTITION ('job',{first}), DROP PARTITION ('job',{second})"
            )));
            drops.push(socket);
        }
        drops
    };
    let mut drops = tokio::select! {
        requests=timeout(Duration::from_secs(2), requests)=>requests.unwrap(),
        result=&mut cleanup=>panic!("分区清理提前返回 {result:?}"),
    };
    drops
        .pop()
        .unwrap()
        .write_all(b"HTTP/1.1 500 Test\r\nContent-Length: 6\r\nConnection: close\r\n\r\nfailed")
        .await
        .unwrap();
    tokio::select! {
        _=listener.accept()=>panic!("上一组未完成就开始清理第五个分区"),
        result=&mut cleanup=>panic!("未等待其他分区清理完成 {result:?}"),
        ()=sleep(Duration::from_millis(50))=>{},
    }
    for mut socket in drops {
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
    }
    assert!(matches!(
        cleanup.await,
        Err(DatabaseError::ClickHouseError(ClickHouseError::BadResponse(_)))
    ));
    Ok(())
}

#[tokio::test]
#[allow(clippy::unwrap_used)]
async fn next_keys_overlap_the_old_drop_and_wait_for_both_responses() -> Result<()> {
    use crate::execution::transport::tests::receive;
    use tokio::{io::AsyncWriteExt, net::TcpListener, time::timeout};

    for fail_drop in [true, false] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut store = mock_schema_store(&Mock::new())?;
        store.client = store
            .client
            .with_url(format!("http://{}", listener.local_addr().unwrap()));
        store.batch_id = 41;
        let entries = [native_entry(&"a".repeat(4096), 1, None)?];
        let stage = store.begin_resume_batch(&entries);
        tokio::pin!(stage);
        let requests = async {
            let (mut first, _) = listener.accept().await.unwrap();
            let (mut second, _) = listener.accept().await.unwrap();
            let (one, two) = join!(receive(&mut first), receive(&mut second));
            let is_drop = |bytes: &[u8]| String::from_utf8_lossy(bytes).contains("DROP PARTITION ('job',41)");
            assert_ne!(is_drop(&one), is_drop(&two));
            if is_drop(&one) == fail_drop {
                (first, second)
            } else {
                (second, first)
            }
        };
        let (mut failure, mut pending) = tokio::select! {
            requests=timeout(Duration::from_secs(1), requests)=>requests.unwrap(),
            result=&mut stage=>panic!("批次未等待两个请求 {result:?}"),
        };
        failure
            .write_all(b"HTTP/1.1 500 Test\r\nContent-Length: 6\r\nConnection: close\r\n\r\nfailed")
            .await
            .unwrap();
        assert!(timeout(Duration::from_millis(30), &mut stage).await.is_err());
        pending
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        assert!(matches!(
            stage.await,
            Err(DatabaseError::ClickHouseError(ClickHouseError::BadResponse(_)))
        ));
    }
    Ok(())
}

#[tokio::test]
async fn ordinary_batch_releases_only_its_staging_partition() -> Result<()> {
    let mock = Mock::new();
    let statement = mock.add(handlers::record_ddl());
    let mut store = mock_schema_store(&mock)?;
    store.batch_id = 41;
    store.begin_resume_batch(&[]).await?;
    let query = statement.query().await;
    assert!(query.contains("scan_resume_batch_local"));
    assert!(query.contains("41"));
    assert!(!query.contains("scan_resume_keys_local"));
    assert_ne!(store.batch_id, 41);
    Ok(())
}

#[tokio::test]
async fn empty_events_do_not_wait_for_an_unrelated_quorum_gate() -> Result<()> {
    let mock = Mock::new();
    let store = mock_schema_store(&mock)?;
    let _in_flight = store.writes.events.lock().await;
    tokio::time::timeout(std::time::Duration::from_millis(100), store.events_native(&[], 17))
        .await
        .map_err(|error| DatabaseError::TransactionError(error.to_string()))??;
    Ok(())
}

#[tokio::test]
async fn cancelled_empty_events_still_report_cancellation() -> Result<()> {
    let mock = Mock::new();
    let store = mock_schema_store(&mock)?;
    let cancel = CancellationToken::new();
    cancel.cancel();
    let result = with_scan_cancellation(cancel, None, store.events_native(&[], 17)).await;
    assert!(matches!(result, Err(DatabaseError::ScanCancelled)));
    Ok(())
}

#[tokio::test]
async fn existing_cluster_schema_skips_ddl_only_when_every_replica_is_ready() -> Result<()> {
    for ready in [true, false] {
        let mock = Mock::new();
        provide_scan_layout(&mock);
        mock.add(handlers::provide([(if ready { 72u64 } else { 71 }, 6u64)]));
        let ddl: Vec<_> = (0..if ready { 0 } else { 12 })
            .map(|_| mock.add(handlers::record_ddl()))
            .collect();
        if !ready {
            provide_scan_layout(&mock);
        }
        mock_schema_store(&mock)?.initialize().await?;
        for statement in ddl {
            assert!(statement.query().await.contains("ON CLUSTER"));
        }
    }
    Ok(())
}

#[tokio::test]
async fn schema_initialization_is_shared_by_concurrent_store_and_writer_calls() -> Result<()> {
    let mock = Mock::new();
    mock.add(handlers::provide::<(String, String, String, String)>([]));
    mock.add(handlers::provide([(0u64, 6u64)]));
    let statements: Vec<_> = (0..12).map(|_| mock.add(handlers::record_ddl())).collect();
    provide_scan_layout(&mock);
    let store = mock_schema_store(&mock)?;
    let writer = store.batch_writer();
    let (first, concurrent) = join!(store.initialize(), writer.initialize());
    first?;
    concurrent?;
    store.initialize().await?;
    writer.initialize().await?;
    for statement in statements {
        assert!(statement.query().await.contains("ON CLUSTER `clickhouse`"));
    }
    Ok(())
}

#[tokio::test]
async fn schema_initialization_failure_can_retry_before_becoming_ready() -> Result<()> {
    let mock = Mock::new();
    mock.add(handlers::provide::<(String, String, String, String)>([]));
    mock.add(handlers::provide([(0u64, 6u64)]));
    mock.add(handlers::exception(42));
    let store = mock_schema_store(&mock)?;
    assert!(store.initialize().await.is_err());
    mock.add(handlers::provide::<(String, String, String, String)>([]));
    mock.add(handlers::provide([(0u64, 6u64)]));
    for _ in 0..12 {
        mock.add(handlers::record_ddl());
    }
    provide_scan_layout(&mock);
    store.initialize().await?;
    store.batch_writer().initialize().await?;
    Ok(())
}

#[tokio::test]
async fn cancelled_quorum_write_does_not_start_another_attempt() {
    let cancel = CancellationToken::new();
    let attempts = AtomicUsize::new(0);
    let result: Result<()> = with_scan_cancellation(
        cancel.clone(),
        None,
        retry_quorum(RequestSafety::UnconfirmedWrite, || {
            attempts.fetch_add(1, Ordering::SeqCst);
            cancel.cancel();
            async {
                Err(DatabaseError::ClickHouseError(ClickHouseError::BadResponse(
                    "UNSATISFIED_QUORUM_FOR_PREVIOUS_WRITE".into(),
                )))
            }
        }),
    )
    .await;
    assert!(matches!(result, Err(DatabaseError::ScanCancelled)));
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

struct DatabaseGuard {
    config: ClickHouseConfig,
    name: String,
    cluster: String,
}
impl Drop for DatabaseGuard {
    fn drop(&mut self) {
        let config = self.config.clone();
        let name = self.name.clone();
        let cluster = self.cluster.clone();
        let _ = std::thread::spawn(move || {
            if let Ok(runtime) = tokio::runtime::Builder::new_current_thread().enable_all().build()
                && let Ok(admin) = base_client(&config)
            {
                let _ = runtime.block_on(
                    admin
                        .query(&format!("DROP DATABASE IF EXISTS {name} ON CLUSTER {cluster} SYNC"))
                        .execute(),
                );
            }
        })
        .join();
    }
}
fn entry(path: &str, size: u64, handle: Option<&str>) -> Arc<ObservedEntry> {
    Arc::new(crate::observed_fixtures::observation(
        data_mover::model::BackendKind::Nfs,
        path.into(),
        data_mover::model::EntryKind::File,
        size,
        [1_000_000_000; 3],
        Some(data_mover::model::OwnershipMode {
            uid: 1000,
            gid: 1000,
            mode: 420,
        }),
        handle.map(|value| hex::decode(value).unwrap_or_else(|error| panic!("fixture handle: {error}"))),
        None,
        None,
    ))
}
fn state(epoch: i64, incremental: bool, generation: u8) -> ScanResumeState {
    ScanResumeState {
        id: 1,
        schema_version: ScanResumeState::SCHEMA_VERSION,
        version: epoch as u64,
        request_key: "fixture".into(),
        generation,
        incremental,
        phase: RUNNING,
        event_time: epoch,
        filter_time_anchor: 0,
        observed_entries: 0,
        checkpoint: vec![],
        statistics: String::new(),
        baseline_snapshot: String::new(),
        checkpoint_snapshot: String::new(),
    }
}

async fn fixture() -> Result<(ClickHouseConfig, Client, DatabaseGuard, String, i64)> {
    let epoch = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| DatabaseError::ConfigError(e.to_string()))?
            .as_nanos(),
    )
    .map_err(|e| DatabaseError::ConfigError(e.to_string()))?;
    let name = format!("ts_cluster_scan_{epoch}");
    let config = ClickHouseConfig {
        path_shard_dsns: None,
        mode: Default::default(),
        cluster: None,
        dsn: std::env::var("LAB_CLICKHOUSE_DSN").unwrap_or_else(|_| "http://127.0.0.1:8123".into()),
        database: name.clone(),
        username: std::env::var("LAB_CLICKHOUSE_USER").unwrap_or_else(|_| "default".into()),
        password: std::env::var("LAB_CLICKHOUSE_PASSWORD").ok(),
        dial_timeout: 10,
        read_timeout: 60,
    };
    let cluster = std::env::var("LAB_CLICKHOUSE_CLUSTER").unwrap_or_else(|_| "clickhouse".into());
    identifier(&cluster)?;
    let admin = base_client(&ClickHouseConfig {
        database: "default".into(),
        ..config.clone()
    })?;
    admin
        .query(&format!("CREATE DATABASE {name} ON CLUSTER {cluster}"))
        .execute()
        .await?;
    let _guard = DatabaseGuard {
        config: ClickHouseConfig {
            database: "default".into(),
            ..config.clone()
        },
        name: name.clone(),
        cluster: cluster.clone(),
    };
    Ok((config, admin, _guard, cluster, epoch))
}

#[tokio::test]
#[ignore = "requires a real multi-shard ClickHouse cluster"]
async fn cluster_shared_tables_isolate_jobs_and_resume_rounds() -> Result<()> {
    let (config, admin, _guard, cluster, epoch) = fixture().await?;
    let name = config.database.clone();
    let a = ClusterScanStore::new(&config, &cluster, "a")?;
    assert!(a.load_resume_state().await?.is_none());
    let b = ClusterScanStore::new(&config, &cluster, "b")?;
    assert!(b.load_resume_state().await?.is_none());
    assert!(!a.has_baseline().await? && !b.has_baseline().await?);
    let mut full = state(epoch, false, 1);
    a.save_resume_state(&full).await?;
    a.write_resume_base_records(&[
        entry("same", 100, None),
        entry("victim", 9, None),
        entry("old/renamed", 5, Some("5453493401")),
    ])
    .await?;
    b.save_resume_state(&state(epoch + 1, false, 1)).await?;
    b.write_resume_base_records(&[entry("same", 999, None), entry("victim", 888, None)])
        .await?;
    let mut a = ClusterScanStore::new(&config, &cluster, "a")?;
    let saved = a
        .load_resume_state()
        .await?
        .ok_or_else(|| DatabaseError::ConfigError("checkpoint missing".into()))?;
    assert!(!saved.incremental);
    assert!(!a.restore_resume_generation(&saved).await?);
    assert!(!a.has_baseline().await?, "an incomplete full scan is not a baseline");
    a.write_resume_base_records(&[entry("same", 100, None)]).await?;
    full.phase = FINALIZING;
    full.version += 1;
    a.save_resume_state(&full).await?;
    a.persisted_scan_commit_query(&full)
        .await?
        .execute_idempotent_scan()
        .await?;
    assert!(
        a.restore_resume_generation(&full).await?,
        "recover committed finalization"
    );
    full.phase = COMPLETED;
    full.version += 1;
    a.save_resume_state(&full).await?;
    assert!(a.has_baseline().await?);
    let mut incremental = state(epoch + 10, true, 0);
    a.save_resume_state(&incremental).await?;
    a.begin_resume_batch(&[]).await?;
    let entries = vec![entry("same", 101, None), entry("added", 1, None)];
    a.write_resume_temp_records(&entries).await?;
    let events = a.detect_resume_batch_events(&entries).await?;
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, ObservedScanEvent::New(_)))
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(
                event,
                ObservedScanEvent::Changed {
                    kind: ChangeKind::DataOnly,
                    ..
                }
            ))
            .count(),
        1
    );
    a.write_resume_events(&events, incremental.event_time).await?;
    // 模拟 events 已确认、base 未更新即崩溃后的重放。
    a.write_resume_events(&events, incremental.event_time).await?;
    a.insert_temp_to_base_table(&[]).await?;
    a.cleanup_resume_batch().await?;
    let mut resumed = ClusterScanStore::new(&config, &cluster, "a")?;
    let saved = resumed
        .load_resume_state()
        .await?
        .ok_or_else(|| DatabaseError::ConfigError("incremental checkpoint missing".into()))?;
    assert!(saved.incremental);
    assert_eq!(saved.event_time, incremental.event_time);
    assert!(!resumed.restore_resume_generation(&saved).await?);
    resumed.begin_resume_batch(&[]).await?;
    resumed.write_resume_temp_records(&entries).await?;
    assert!(
        resumed.detect_resume_batch_events(&entries).await?.is_empty(),
        "base replay should be unchanged"
    );
    resumed.insert_temp_to_base_table(&[]).await?;
    let deleted: Vec<_> = resumed.detect_deleted_items().await?.collect();
    assert_eq!(deleted.len(), 2);
    let keys: Vec<_> = deleted.iter().filter_map(ScanFinalEvent::deletion_key).collect();
    resumed
        .write_final_events_native(&deleted, incremental.event_time)
        .await?;
    resumed.delete_resume_entries(&keys).await?;
    let summary = resumed.resume_statistics(0, Some(incremental.event_time)).await?;
    assert_eq!(summary.summary.files, 2);
    let events: u64 = resumed
        .client
        .query("SELECT count() FROM incremental FINAL WHERE job_id='a'")
        .fetch_one()
        .await?;
    assert_eq!(events, 4, "new + changed + 2 deleted, without replay duplicates");
    let other_files: u64 = b
        .client
        .query("SELECT count() FROM base FINAL WHERE job_id='b' AND is_deleted=0")
        .fetch_one()
        .await?;
    let other_size: u64 = b
        .client
        .query("SELECT sum(size) FROM base FINAL WHERE job_id='b' AND is_deleted=0")
        .fetch_one()
        .await?;
    assert_eq!((other_files, other_size), (2, 1887));
    incremental.phase = FINALIZING;
    incremental.version += 1;
    resumed.save_resume_state(&incremental).await?;
    resumed
        .persisted_scan_commit_query(&incremental)
        .await?
        .execute_idempotent_scan()
        .await?;
    resumed.cleanup_resume_batch().await?;
    let tables: u64 = admin
        .clone()
        .with_database(name.clone())
        .query("SELECT count() FROM clusterAllReplicas(?,system.tables) WHERE database=? AND name='base_local'")
        .bind(&cluster)
        .bind(&name)
        .fetch_one()
        .await?;
    assert_eq!(tables, 6, "one replicated local table on every node");
    eprintln!(
        "shared cluster: 6 replicas, two isolated jobs, full/incremental resume, replay deduplication and final statistics verified"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires a real multi-shard ClickHouse cluster"]
async fn cluster_shared_batch_prunes_base_and_supports_concurrent_jobs() -> Result<()> {
    let (config, admin, _guard, cluster, epoch) = fixture().await?;
    let name = &config.database;
    let mut store = ClusterScanStore::new(&config, &cluster, "a")?;
    store.load_resume_state().await?;
    store.client.query(&format!("INSERT INTO {name}.base (job_id,epoch,ver,name,relative_path,size,mtime,mode,uid,gid,is_regular_file,current_state) SELECT if(number<500000,'a','b'),{epoch},fromUnixTimestamp64Nano({epoch}),toString(n),leftPad(toString(n),9,'0'),if(number<500000,100,999),toDateTime64(1,9),420,1000,1000,1,1 FROM (SELECT number,number%500000 AS n FROM numbers(1000000))")).execute().await?;
    store.save_resume_state(&state(epoch + 10, true, 0)).await?;
    store.begin_resume_batch(&[]).await?;
    let batch = store.batch_id;
    store.client.query(&format!("INSERT INTO {name}.scan_resume_batch (job_id,epoch,ver,batch_id,name,relative_path,size,mtime,mode,uid,gid,is_regular_file,current_state) SELECT 'a',{},fromUnixTimestamp64Nano({}),{batch},toString(n),leftPad(toString(n),9,'0'),101,toDateTime64(1,9),420,1000,1000,1,0 FROM (SELECT number+100000 AS n FROM numbers(200))",epoch+10,epoch+10)).execute().await?;
    let records = store
        .client
        .query(&format!(
            "SELECT {} FROM {name}.scan_resume_batch WHERE job_id='a' AND batch_id={batch}",
            FILE_SCAN_COLUMNS_LIST
        ))
        .fetch_all::<StorageEntryRecord>()
        .await?;
    let entries: Vec<_> = records
        .iter()
        .map(|record| entry(&record.relative_path, record.size, None))
        .collect();
    // 一百万行基线下，相关批次的读取必须少于十万行；恢复全表聚合会直接触发限制。
    store.client = store.client.clone().with_option("max_rows_to_read", "100000");
    let started = Instant::now();
    let events = store.detect_resume_batch_events(&entries).await?;
    assert_eq!(events.len(), 200);
    assert!(events.iter().all(|event| matches!(
        event,
        ObservedScanEvent::Changed {
            kind: ChangeKind::DataOnly,
            ..
        }
    )));
    eprintln!(
        "cluster bounded compare: 200 entries against 1,000,000 baseline rows in {:.3}s, hard read limit 100,000",
        started.elapsed().as_secs_f64()
    );
    let native_entries = records
        .iter()
        .map(|row| native_entry(&row.relative_path, row.size, None))
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(
        store.compare_native(&native_entries).await?.len(),
        200,
        "native comparison must also remain within the 100,000-row read limit"
    );
    store.cleanup_resume_batch().await?;

    // rename 源路径在范围外，另一个 job 的相同身份也不能吞掉本 job 的新增。
    let mut nfs = ClusterScanStore::new(&config, &cluster, "nfs")?;
    let other = ClusterScanStore::new(&config, &cluster, "other_nfs")?;
    nfs.save_resume_state(&state(epoch + 20, false, 1)).await?;
    nfs.write_resume_base_records(&[entry("a/old", 1, Some("5453493401"))])
        .await?;
    other.save_resume_state(&state(epoch + 21, false, 1)).await?;
    other
        .write_resume_base_records(&[entry("outside", 1, Some("5453493402"))])
        .await?;
    nfs.save_resume_state(&state(epoch + 22, true, 0)).await?;
    nfs.begin_resume_batch(&[]).await?;
    let entries = vec![
        entry("z/renamed", 1, Some("5453493401")),
        entry("z/added", 1, Some("5453493402")),
    ];
    nfs.write_resume_temp_records(&entries).await?;
    let events = nfs.detect_resume_batch_events(&entries).await?;
    assert_eq!(events.len(), 2);
    assert!(
        events
            .iter()
            .all(|event| matches!(event, ObservedScanEvent::Candidate(_)))
    );
    nfs.write_resume_events(&events, epoch + 22).await?;
    nfs.insert_temp_to_base_table(&[]).await?;
    let final_events: Vec<_> = nfs.detect_deleted_items().await?.collect();
    assert_eq!(
        final_events
            .iter()
            .filter(|event| matches!(event, ScanFinalEvent::Renamed { .. }))
            .count(),
        1
    );
    assert!(
        final_events
            .iter()
            .any(|event| matches!(event, ScanFinalEvent::Added(row) if row.relative_path == "z/added"))
    );
    nfs.write_final_events_native(&final_events, epoch + 22).await?;
    let keys: Vec<_> = final_events.iter().filter_map(ScanFinalEvent::deletion_key).collect();
    nfs.delete_resume_entries(&keys).await?;
    nfs.cleanup_candidates(epoch + 22).await?;
    nfs.begin_resume_batch(&[]).await?;
    let entries = vec![entry("z/hardlink", 1, Some("5453493401"))];
    nfs.write_resume_temp_records(&entries).await?;
    let events = nfs.detect_resume_batch_events(&entries).await?;
    assert!(matches!(events.as_slice(), [ObservedScanEvent::Candidate(_)]));
    nfs.write_resume_events(&events, epoch + 22).await?;
    nfs.write_native(&entries, ObservationTarget::Full).await?;
    let final_events = nfs.collect_final_events(epoch + 22).await?;
    assert!(
        final_events
            .iter()
            .any(|event| matches!(event, ScanFinalEvent::Added(row) if row.relative_path == "z/hardlink"))
    );
    nfs.cleanup_resume_batch().await?;

    let jobs = admin
        .clone()
        .with_database(name.clone())
        .query("SELECT concat('parallel_',toString(number)) AS job FROM numbers(100) WHERE cityHash64(job)%2=0 LIMIT 2")
        .fetch_all::<String>()
        .await?;
    let left = ClusterScanStore::new(&config, &cluster, &jobs[0])?;
    let right = ClusterScanStore::new(&config, &cluster, &jobs[1])?;
    left.save_resume_state(&state(epoch + 30, false, 1)).await?;
    right.save_resume_state(&state(epoch + 31, false, 1)).await?;
    for round in 0..5 {
        let entries: Vec<_> = (0..5000)
            .map(|n| entry(&format!("parallel/{n:06}"), 100 + round, None))
            .collect();
        let (a, b) = tokio::join!(
            left.write_resume_base_records(&entries),
            right.write_resume_base_records(&entries)
        );
        a?;
        b?;
    }
    let rows: u64 = left
        .client
        .query(&format!(
            "SELECT count() FROM {name}.base FINAL WHERE job_id IN ? AND is_deleted=0"
        ))
        .bind(&jobs)
        .fetch_one()
        .await?;
    assert_eq!(rows, 10000, "concurrent quorum writes cannot lose either job");
    Ok(())
}

#[derive(Deserialize, clickhouse::Row)]
struct NativeSnapshotRow {
    relative_path: String,
    entry_snapshot: Vec<u8>,
    identity_key: String,
}

fn native_entry(path: &str, size: u64, stable: Option<&[u8]>) -> Result<Arc<ObservedEntry>> {
    let backend = BackendIdentity::new(BackendKind::Nfs, "native-cluster-fixture")?;
    let identity = SourceIdentity::new(
        backend,
        if stable.is_some() {
            IdentityStrength::StableWithinBackend
        } else {
            IdentityStrength::PathScoped
        },
        stable.unwrap_or(path.as_bytes()),
    )?;
    Ok(Arc::new(ObservedEntry::new(
        StoragePath::new(path)?,
        EntryKind::File,
        Some(size),
        None,
        identity,
    )?))
}

#[tokio::test]
#[ignore = "requires a real multi-shard ClickHouse cluster"]
async fn cluster_native_candidate_cache_rechecks_content_state_and_tombstones() -> Result<()> {
    let (config, _admin, _guard, cluster, epoch) = fixture().await?;
    let store = ClusterScanStore::new(&config, &cluster, "candidate_cache")?;
    store.load_resume_state().await?;
    store.save_resume_state(&state(epoch, true, 1)).await?;
    let added = native_entry("added", 17, Some(b"cache-id"))?;
    let candidate = |entry: Arc<ObservedEntry>| {
        ObservedScanEvent::Candidate(ObservedItem {
            entry,
            version_index: None,
        })
    };
    let candidates = [candidate(added.clone())];
    store.events_native(&candidates, epoch).await?;
    store
        .write_native(&[added], ObservationTarget::Incremental(&candidates))
        .await?;
    let hash = store
        .client
        .query("SELECT metadata_hash FROM base FINAL WHERE job_id='candidate_cache' AND relative_path='added'")
        .fetch_one::<Option<String>>()
        .await?;
    assert!(hash.is_some_and(|digest| digest.len() == 64));
    let events = store.collect_final_events(epoch).await?;
    assert!(matches!(events.as_slice(), [ScanFinalEvent::Added(row)] if row.size==17 && row.current_state==1));

    // 同一轮再次观察到不同内容，缓存必须让位于当前基线。
    store
        .write_native(
            &[native_entry("added", 99, Some(b"cache-id"))?],
            ObservationTarget::Incremental(&candidates),
        )
        .await?;
    let events = store.collect_final_events(epoch).await?;
    assert!(matches!(events.as_slice(), [ScanFinalEvent::Added(row)] if row.size==99));
    store
        .write_native(
            &[native_entry("added", 99, Some(b"cache-id"))?],
            ObservationTarget::Full,
        )
        .await?;
    let hash = store
        .client
        .query("SELECT metadata_hash FROM base FINAL WHERE job_id='candidate_cache' AND relative_path='added'")
        .fetch_one::<Option<String>>()
        .await?;
    assert!(hash.is_none(), "非候选原生写入必须清空旧摘要");
    let events = store.collect_final_events(epoch).await?;
    assert!(matches!(events.as_slice(), [ScanFinalEvent::Added(row)] if row.size==99));
    store.write_resume_base_records(&[entry("added", 123, None)]).await?;
    let hash = store
        .client
        .query("SELECT metadata_hash FROM base FINAL WHERE job_id='candidate_cache' AND relative_path='added'")
        .fetch_one::<Option<String>>()
        .await?;
    assert!(hash.is_none(), "普通写入必须清空缓存摘要");
    let events = store.collect_final_events(epoch).await?;
    assert!(matches!(events.as_slice(), [ScanFinalEvent::Added(row)] if row.size==123));

    store.cleanup_candidates(epoch).await?;
    let doomed = native_entry("doomed", 7, Some(b"doomed-id"))?;
    let candidates = [candidate(doomed.clone())];
    store.events_native(&candidates, epoch).await?;
    store
        .write_native(&[doomed], ObservationTarget::Incremental(&candidates))
        .await?;
    let columns = FILE_SCAN_COLUMNS_LIST;
    store.client.query(&format!("INSERT INTO base (job_id,epoch,ver,is_deleted,{columns}) SELECT job_id,epoch,fromUnixTimestamp64Nano(?),1,{columns} FROM base FINAL WHERE job_id='candidate_cache' AND relative_path='doomed'"))
        .bind(epoch+1).execute_scan().await?;
    let live: u64 = store
        .client
        .query("SELECT count() FROM base FINAL WHERE job_id='candidate_cache' AND relative_path='doomed'")
        .fetch_quorum_one()
        .await?;
    assert_eq!(live, 0, "测试墓碑必须覆盖基线行");
    assert!(
        store.collect_final_events(epoch).await?.is_empty(),
        "缓存不能复活最新墓碑隐藏的旧行"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires a real multi-shard ClickHouse cluster"]
async fn cluster_fresh_schema_includes_candidate_hash_on_every_replica() -> Result<()> {
    let (config, _admin, _guard, cluster, _) = fixture().await?;
    let store = ClusterScanStore::new(&config, &cluster, "cache_schema")?;
    store.load_resume_state().await?;
    let tables = ["base", "base_local", "scan_resume_batch", "scan_resume_batch_local"];
    let columns:u64 = store.client.query("SELECT count() FROM clusterAllReplicas(?,system.columns) WHERE database=? AND table IN ? AND name='metadata_hash'")
        .bind(&store.cluster).bind(&config.database).bind(tables).fetch_one().await?;
    let nodes: u64 = store
        .client
        .query("SELECT count() FROM clusterAllReplicas(?,system.one)")
        .bind(&store.cluster)
        .fetch_one()
        .await?;
    assert_eq!(columns, nodes * 4);
    assert!(store.schema_present_on_all_replicas().await?);
    store.client.query("DROP TABLE scan_resume_keys SYNC").execute().await?;
    assert!(!store.schema_present_on_all_replicas().await?);
    ClusterScanStore::new(&config, &cluster, "cache_schema")?
        .initialize()
        .await?;
    assert!(store.schema_present_on_all_replicas().await?);
    Ok(())
}

#[tokio::test]
#[ignore = "requires a real multi-shard ClickHouse cluster"]
async fn cluster_native_key_stage_replays_events_before_direct_base_write() -> Result<()> {
    let (config, _admin, _guard, cluster, epoch) = fixture().await?;
    let mut store = ClusterScanStore::new(&config, &cluster, "native_keys")?;
    store.load_resume_state().await?;
    let ascii_path = "a".repeat(4096);
    let mut full = state(epoch, false, 1);
    store.save_resume_state(&full).await?;
    store
        .write_native(
            &[
                native_entry(&ascii_path, 19, None)?,
                native_entry("same", 10, None)?,
                native_entry("changed", 20, None)?,
                native_entry("old", 30, Some(b"rename"))?,
            ],
            ObservationTarget::Full,
        )
        .await?;
    full.phase = FINALIZING;
    full.version += 1;
    store.save_resume_state(&full).await?;
    store
        .persisted_scan_commit_query(&full)
        .await?
        .execute_idempotent_scan()
        .await?;
    let incremental = state(epoch + 10, true, 0);
    store.save_resume_state(&incremental).await?;
    // 四字节字符的 4K 路径加上 SQL 定界符已超出稀疏查询预算，必须能回退到暂存表。
    let long_path = "🦀".repeat(4096);
    let entries = vec![
        native_entry(&long_path, 2, None)?,
        native_entry(&ascii_path, 19, None)?,
        native_entry("same", 10, None)?,
        native_entry("changed", 21, None)?,
        native_entry("added", 1, None)?,
        native_entry("renamed", 30, Some(b"rename"))?,
    ];
    store.begin_resume_batch(&entries[..1]).await?;
    let previous = store.batch_id;
    store.begin_resume_batch(&entries).await?;
    assert_ne!(previous, store.batch_id);
    let staged = store
        .client
        .query("SELECT batch_id,count() FROM scan_resume_batch WHERE job_id='native_keys' GROUP BY batch_id")
        .fetch_all::<(u64, u64)>()
        .await?;
    assert_eq!(staged, [(store.batch_id, entries.len() as u64)]);
    let snapshots: u64 = store
        .client
        .query("SELECT sum(length(entry_snapshot)) FROM scan_resume_batch WHERE job_id='native_keys'")
        .fetch_one()
        .await?;
    assert_eq!(snapshots, 0);
    let events = store.compare_native(&entries).await?;
    assert_eq!(events.len(), 4);
    store.events_native(&events, incremental.event_time).await?;
    let old_size: u64 = store
        .client
        .query("SELECT size FROM base FINAL WHERE job_id='native_keys' AND relative_path='changed'")
        .fetch_one()
        .await?;
    assert_eq!(old_size, 20);

    // 模拟事件已持久化、base 尚未更新时重启；检查点之前的批次必须可幂等重放。
    let mut resumed = ClusterScanStore::new(&config, &cluster, "native_keys")?;
    let loaded = resumed.load_resume_state().await?;
    assert!(loaded.is_some_and(|saved| saved.incremental && saved.event_time == incremental.event_time));
    resumed.begin_resume_batch(&entries).await?;
    let replayed = resumed.compare_native(&entries).await?;
    assert_eq!(replayed.len(), events.len());
    resumed.events_native(&replayed, incremental.event_time).await?;
    resumed
        .write_native(&entries, ObservationTarget::Incremental(&replayed))
        .await?;
    assert!(resumed.compare_native(&entries).await?.is_empty());
    let final_events = resumed.collect_final_events(incremental.event_time).await?;
    assert_eq!(final_events.len(), 1);
    assert!(
        matches!(&final_events[0], ScanFinalEvent::Renamed { from_path, to, .. } if from_path=="old" && to.relative_path=="renamed")
    );
    resumed
        .write_final_events_native(&final_events, incremental.event_time)
        .await?;
    let keys: Vec<_> = final_events.iter().filter_map(ScanFinalEvent::deletion_key).collect();
    resumed.delete_resume_entries(&keys).await?;
    let rows = resumed.client.query("SELECT relative_path,entry_snapshot,identity_key FROM base FINAL WHERE job_id='native_keys' AND is_deleted=0 ORDER BY relative_path").fetch_all::<NativeSnapshotRow>().await?;
    assert_eq!(rows.len(), entries.len());
    for row in rows {
        let observation = ObservedEntry::decode_snapshot(&row.entry_snapshot, entries[0].source_identity().backend())?;
        assert!(entries.iter().any(|entry| entry.as_ref() == &observation));
    }
    let changes: u64 = resumed.client.query("SELECT count() FROM incremental FINAL WHERE job_id='native_keys' AND operation_type IN ('new','data_changed','rename')").fetch_one().await?;
    assert_eq!(changes, 4);
    Ok(())
}

async fn apply_native_key_batch(store: &mut ClusterScanStore, entries: &[Arc<ObservedEntry>], time: i64) -> Result<()> {
    store.begin_resume_batch(entries).await?;
    let events = store.compare_native(entries).await?;
    store.events_native(&events, time).await?;
    store
        .write_native(entries, ObservationTarget::Incremental(&events))
        .await
}

#[tokio::test]
#[ignore = "requires a real multi-shard ClickHouse cluster"]
async fn cluster_native_parallel_unchanged_batches_never_create_candidates() -> Result<()> {
    let (config, _admin, _guard, cluster, epoch) = fixture().await?;
    let store = ClusterScanStore::new(&config, &cluster, "parallel_unchanged")?;
    store.load_resume_state().await?;
    store.save_resume_state(&state(epoch, false, 1)).await?;
    let entries = (0..40_000)
        .map(|index| {
            let key = format!("path/{index:08}");
            native_entry(&key, 17, Some(key.as_bytes()))
        })
        .collect::<Result<Vec<_>>>()?;
    store.write_native(&entries, ObservationTarget::Full).await?;
    let mut full = state(epoch, false, 1);
    full.phase = FINALIZING;
    full.advance()?;
    store.save_resume_state(&full).await?;
    store
        .persisted_scan_commit_query(&full)
        .await?
        .execute_idempotent_scan()
        .await?;
    store.save_resume_state(&state(epoch + 10, true, 0)).await?;
    let barrier = Arc::new(Barrier::new(4));
    let mut workers: JoinSet<Result<()>> = JoinSet::new();
    for worker in 0..4 {
        let mut writer = store.batch_writer();
        let entries: Vec<_> = entries.iter().skip(worker).step_by(4).cloned().collect();
        let barrier = Arc::clone(&barrier);
        workers.spawn(async move {
            for round in 0..64 {
                // 每次写入独立 epoch，避免服务端幂等去重使并发压力退化为空写入。
                writer
                    .epoch
                    .store(epoch as u64 + 20 + round * 4 + worker as u64, Ordering::Relaxed);
                writer.begin_resume_batch(&entries).await?;
                barrier.wait().await;
                let events = writer.compare_native(&entries).await?;
                assert!(
                    events.is_empty(),
                    "unchanged batch produced {} events in worker {worker}, round {round}",
                    events.len()
                );
                writer
                    .write_native(&entries, ObservationTarget::Incremental(&events))
                    .await?;
            }
            Ok(())
        });
    }
    while let Some(worker) = workers.join_next().await {
        worker??;
    }
    store.cleanup_resume_batch().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a real multi-shard ClickHouse cluster"]
async fn cluster_native_parallel_batches_preserve_reused_paths_and_hardlinks() -> Result<()> {
    let (config, _admin, _guard, cluster, epoch) = fixture().await?;
    let store = ClusterScanStore::new(&config, &cluster, "parallel_native")?;
    store.load_resume_state().await?;
    let mut full = state(epoch, false, 1);
    store.save_resume_state(&full).await?;
    store
        .write_native(
            &[
                native_entry("reuse", 10, Some(b"old-object"))?,
                native_entry("rename_old", 30, Some(b"rename"))?,
                native_entry("keep_link", 40, Some(b"hardlink"))?,
                native_entry("remove_link", 40, Some(b"hardlink"))?,
            ],
            ObservationTarget::Full,
        )
        .await?;
    full.phase = FINALIZING;
    full.version += 1;
    store.save_resume_state(&full).await?;
    store
        .persisted_scan_commit_query(&full)
        .await?
        .execute_idempotent_scan()
        .await?;
    let incremental = state(epoch + 10, true, 0);
    store.save_resume_state(&incremental).await?;
    let first = vec![
        native_entry("reuse", 11, Some(b"replacement"))?,
        native_entry("keep_link", 40, Some(b"hardlink"))?,
        native_entry("added", 3, Some(b"new-object"))?,
    ];
    let second = vec![
        native_entry("rename_new", 30, Some(b"rename"))?,
        native_entry("rescued", 10, Some(b"old-object"))?,
        native_entry("new_link", 40, Some(b"hardlink"))?,
    ];
    let mut a = store.batch_writer();
    let mut b = store.batch_writer();
    let (first_result, second_result) = tokio::join!(
        apply_native_key_batch(&mut a, &first, incremental.event_time),
        apply_native_key_batch(&mut b, &second, incremental.event_time),
    );
    first_result?;
    second_result?;
    assert_ne!(a.batch_id, b.batch_id);
    let before_finalize = store.resume_statistics(incremental.generation, None).await?;
    let events = store.collect_final_events(incremental.event_time).await?;
    assert_eq!(events.len(), 6);
    for path in ["reuse", "added"] {
        assert!(
            events
                .iter()
                .any(|event| matches!(event,ScanFinalEvent::Added(row) if row.relative_path==path))
        );
    }
    assert!(events.iter().any(|event|matches!(event,ScanFinalEvent::Renamed{from_path,to,..} if from_path=="reuse" && to.relative_path=="rescued")));
    assert!(events.iter().any(|event|matches!(event,ScanFinalEvent::Renamed{from_path,to,..} if from_path=="rename_old" && to.relative_path=="rename_new")));
    assert!(
        events
            .iter()
            .any(|event| matches!(event,ScanFinalEvent::Added(row) if row.relative_path=="new_link"))
    );
    assert!(
        events
            .iter()
            .any(|event| matches!(event,ScanFinalEvent::Deleted(row) if row.relative_path=="remove_link"))
    );
    store.write_final_events_native(&events, incremental.event_time).await?;
    let keys: Vec<_> = events.iter().filter_map(ScanFinalEvent::deletion_key).collect();
    store.delete_resume_entries(&keys).await?;
    let after_finalize = store
        .resume_statistics(incremental.generation, Some(incremental.event_time))
        .await?;
    assert_eq!(before_finalize.summary, after_finalize.summary);
    assert_eq!(before_finalize.extensions, after_finalize.extensions);
    assert_eq!(before_finalize.ages, after_finalize.ages);
    assert_eq!(before_finalize.sizes, after_finalize.sizes);
    assert_eq!(
        store.resume_event_statistics(incremental.event_time).await?,
        after_finalize.events
    );
    let rows = store.client.query("SELECT relative_path,entry_snapshot,identity_key FROM base FINAL WHERE job_id='parallel_native' AND is_deleted=0").fetch_all::<NativeSnapshotRow>().await?;
    assert_eq!(rows.len(), first.len() + second.len());
    for row in rows {
        let observation = ObservedEntry::decode_snapshot(&row.entry_snapshot, first[0].source_identity().backend())?;
        assert!(first.iter().chain(&second).any(|entry| entry.as_ref() == &observation));
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires a real multi-shard ClickHouse cluster"]
async fn cluster_native_replayed_path_restoring_original_identity_is_not_deleted() -> Result<()> {
    let (config, _admin, _guard, cluster, epoch) = fixture().await?;
    let mut store = ClusterScanStore::new(&config, &cluster, "restored_identity")?;
    store.load_resume_state().await?;
    let mut full = state(epoch, false, 1);
    store.save_resume_state(&full).await?;
    store
        .write_native(&[native_entry("p", 10, Some(b"original"))?], ObservationTarget::Full)
        .await?;
    full.phase = FINALIZING;
    full.version += 1;
    store.save_resume_state(&full).await?;
    store
        .persisted_scan_commit_query(&full)
        .await?
        .execute_idempotent_scan()
        .await?;
    let incremental = state(epoch + 10, true, 0);
    store.save_resume_state(&incremental).await?;
    let entries = vec![
        native_entry("p", 10, Some(b"temporary"))?,
        native_entry("p", 10, Some(b"original"))?,
    ];
    store.begin_resume_batch(&entries).await?;
    let events = store.compare_native(&entries).await?;
    store.events_native(&events, incremental.event_time).await?;
    store
        .write_native(&entries, ObservationTarget::Incremental(&events))
        .await?;
    let final_events = store.collect_final_events(incremental.event_time).await?;
    assert!(
        final_events.is_empty(),
        "restored original identity must not generate a deletion"
    );
    assert!(
        events.is_empty(),
        "the final same-key observation matches the original baseline"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires a real multi-shard ClickHouse cluster"]
async fn cluster_shared_native_observations_roundtrip_merge_replay_and_deletions() -> Result<()> {
    let (config, _admin, _guard, cluster, epoch) = fixture().await?;
    let mut store = ClusterScanStore::new(&config, &cluster, "native_a")?;
    let other = ClusterScanStore::new(&config, &cluster, "native_b")?;
    store.load_resume_state().await?;
    let mut full = state(epoch, false, 1);
    store.save_resume_state(&full).await?;
    let initial = vec![
        native_entry("same", 100, None)?,
        native_entry("changed", 100, None)?,
        native_entry("victim", 7, None)?,
        native_entry("a/old", 5, Some(b"rename"))?,
        native_entry("missing", 3, None)?,
    ];

    store.write_native(&initial, ObservationTarget::Full).await?;
    other.save_resume_state(&state(epoch + 1, false, 1)).await?;
    other
        .write_native(&[native_entry("same", 999, None)?], ObservationTarget::Full)
        .await?;
    full.phase = FINALIZING;
    full.version += 1;
    store.save_resume_state(&full).await?;
    store
        .persisted_scan_commit_query(&full)
        .await?
        .execute_idempotent_scan()
        .await?;
    let incremental = state(epoch + 10, true, 0);
    store.save_resume_state(&incremental).await?;
    store.begin_resume_batch(&[]).await?;
    let entries = vec![
        native_entry("same", 100, None)?,
        native_entry("changed", 101, None)?,
        native_entry("added", 1, None)?,
        native_entry("z/new", 5, Some(b"rename"))?,
    ];
    store.write_native(&entries, ObservationTarget::Temporary).await?;
    let events = store.compare_native(&entries).await?;
    assert_eq!(
        events
            .iter()
            .filter(|event| !matches!(event, ObservedScanEvent::Candidate(_)))
            .count(),
        2
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, ObservedScanEvent::Candidate(_)))
            .count(),
        1
    );
    assert!(
        events
            .iter()
            .any(|event| matches!(event,ObservedScanEvent::New(item) if item.view().path_key()=="added"))
    );
    store.events_native(&events, incremental.event_time).await?;
    store.events_native(&events, incremental.event_time).await?;
    store.merge_native().await?;
    assert!(store.compare_native(&entries).await?.is_empty());
    let deleted = store.collect_final_events(incremental.event_time).await?;
    assert_eq!(deleted.len(), 3);
    assert!(deleted.iter().any(|event|matches!(event,ScanFinalEvent::Renamed{from_path,to,..} if from_path=="a/old" && to.relative_path=="z/new")));
    store
        .write_final_events_native(&deleted, incremental.event_time)
        .await?;
    let keys: Vec<_> = deleted.iter().filter_map(ScanFinalEvent::deletion_key).collect();
    store.delete_resume_entries(&keys).await?;
    let rows=store.client.query("SELECT relative_path,entry_snapshot,identity_key FROM base FINAL WHERE job_id='native_a' AND is_deleted=0 ORDER BY relative_path").fetch_all::<NativeSnapshotRow>().await?;
    assert_eq!(rows.len(), 4);
    for row in rows {
        let entry = ObservedEntry::decode_snapshot(&row.entry_snapshot, entries[0].source_identity().backend())?;
        assert_eq!(entry.path().as_str(), row.relative_path);
        assert_eq!(hex::encode(entry.identity_key().as_bytes()), row.identity_key);
    }
    store.cleanup_candidates(incremental.event_time).await?;
    let event_count: u64 = store
        .client
        .query("SELECT count() FROM incremental FINAL WHERE job_id='native_a'")
        .fetch_one()
        .await?;
    assert_eq!(
        event_count, 5,
        "new + changed + 2 deleted + renamed; replay remains idempotent"
    );
    assert_eq!(
        store
            .resume_statistics(0, Some(incremental.event_time))
            .await?
            .summary
            .files,
        4
    );
    let other_size: u64 = other
        .client
        .query("SELECT sum(size) FROM base FINAL WHERE job_id='native_b' AND is_deleted=0")
        .fetch_one()
        .await?;
    assert_eq!(other_size, 999);
    store.cleanup_resume_batch().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a real multi-shard ClickHouse cluster"]
async fn cluster_shared_native_hardlinks_survive_finalization_replay() -> Result<()> {
    let (config, _admin, _guard, cluster, epoch) = fixture().await?;
    let mut store = ClusterScanStore::new(&config, &cluster, "native_links")?;
    store.load_resume_state().await?;
    store.save_resume_state(&state(epoch, false, 1)).await?;
    store
        .write_native(
            &[
                native_entry("a", 1, Some(b"shared"))?,
                native_entry("b", 1, Some(b"shared"))?,
                native_entry("c", 1, Some(b"shared"))?,
            ],
            ObservationTarget::Full,
        )
        .await?;
    let round = epoch + 10;
    store.save_resume_state(&state(round, true, 0)).await?;
    store.begin_resume_batch(&[]).await?;
    let entries = vec![
        native_entry("a", 1, Some(b"shared"))?,
        native_entry("new", 1, Some(b"shared"))?,
    ];
    store.write_native(&entries, ObservationTarget::Temporary).await?;
    let events = store.compare_native(&entries).await?;
    assert!(matches!(events.as_slice(), [ObservedScanEvent::Candidate(_)]));
    store.events_native(&events, round).await?;
    store.merge_native().await?;
    let final_events = store.collect_final_events(round).await?;
    assert_eq!(final_events.len(), 3);
    assert!(!final_events.iter().any(|event| event.operation() == "rename"));
    let first: Vec<_> = final_events
        .iter()
        .filter(|event| event.operation() == "new" || event.deletion_key().is_some_and(|(path, _)| path == "b"))
        .cloned()
        .collect();
    store.write_final_events_native(&first, round).await?;
    let keys: Vec<_> = first.iter().filter_map(ScanFinalEvent::deletion_key).collect();
    store.delete_resume_entries(&keys).await?;
    // 模拟只删掉一条旧别名后中断；重启仍是新增链接和删除，不能漂移成 rename。
    let replay = store.collect_final_events(round).await?;
    assert_eq!(replay.len(), 2);
    assert!(!replay.iter().any(|event| event.operation() == "rename"));
    store.write_final_events_native(&replay, round).await?;
    let keys: Vec<_> = replay.iter().filter_map(ScanFinalEvent::deletion_key).collect();
    store.delete_resume_entries(&keys).await?;
    store.cleanup_candidates(round).await?;
    assert!(store.collect_final_events(round).await?.is_empty());
    let summary = store.resume_statistics(0, Some(round)).await?;
    assert_eq!(summary.summary.files, 2);
    let count: u64 = store
        .client
        .query("SELECT count() FROM incremental FINAL WHERE job_id='native_links'")
        .fetch_one()
        .await?;
    assert_eq!(count, 3);
    // 两个剩余别名同时消失：都必须删除，不能互相当成 rename 的目标。
    store.save_resume_state(&state(round + 10, true, 1)).await?;
    let removed = store.collect_final_events(round + 10).await?;
    assert_eq!(removed.len(), 2);
    assert!(removed.iter().all(|event| event.operation() == "deleted"));
    store.cleanup_resume_batch().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a real multi-shard ClickHouse cluster"]
async fn cluster_shared_native_large_identity_lookup_keeps_sql_bounded() -> Result<()> {
    let (config, _admin, _guard, cluster, epoch) = fixture().await?;
    let mut store = ClusterScanStore::new(&config, &cluster, "native_bounded")?;
    store.load_resume_state().await?;
    store.save_resume_state(&state(epoch, false, 1)).await?;
    let mut initial = vec![native_entry("old", 1, Some(b"old-identity"))?];
    initial.extend(
        (0..1_000)
            .map(|n| native_entry(&format!("old/{n:04}"), 1, Some(format!("identity-{n}").as_bytes())))
            .collect::<Result<Vec<_>>>()?,
    );
    store.write_native(&initial, ObservationTarget::Full).await?;
    store.save_resume_state(&state(epoch + 10, true, 0)).await?;
    store.begin_resume_batch(&[]).await?;
    let entries = (0..1_000)
        .map(|n| native_entry(&format!("new/{n:04}"), 1, Some(format!("new-identity-{n}").as_bytes())))
        .collect::<Result<Vec<_>>>()?;
    store.write_native(&entries, ObservationTarget::Temporary).await?;
    store.client = store.client.clone().with_option("max_query_size", "50000");
    let events = store.compare_native(&entries).await?;
    assert_eq!(events.len(), 1_000);
    assert!(
        events
            .iter()
            .all(|event| matches!(event, ObservedScanEvent::Candidate(_)))
    );
    store.begin_resume_batch(&[]).await?;
    let renamed = (0..1_000)
        .map(|n| native_entry(&format!("renamed/{n:04}"), 1, Some(format!("identity-{n}").as_bytes())))
        .collect::<Result<Vec<_>>>()?;
    store.write_native(&renamed, ObservationTarget::Temporary).await?;
    let candidates = store.compare_native(&renamed).await?;
    assert_eq!(candidates.len(), 1_000);
    assert!(
        candidates
            .iter()
            .all(|event| matches!(event, ObservedScanEvent::Candidate(_)))
    );
    store.events_native(&candidates, epoch + 10).await?;
    store.merge_native().await?;
    let final_events = store.collect_final_events(epoch + 10).await?;
    assert_eq!(
        final_events
            .iter()
            .filter(|event| event.operation() == "rename")
            .count(),
        1_000
    );
    assert_eq!(
        final_events
            .iter()
            .filter(|event| event.operation() == "deleted")
            .count(),
        1
    );
    store.cleanup_resume_batch().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a real multi-shard ClickHouse cluster"]
async fn cluster_shared_native_rename_keeps_recreated_source_path() -> Result<()> {
    let (config, _admin, _guard, cluster, epoch) = fixture().await?;
    let mut store = ClusterScanStore::new(&config, &cluster, "native_reused")?;
    store.load_resume_state().await?;
    store.save_resume_state(&state(epoch, false, 1)).await?;
    store
        .write_native(&[native_entry("a", 17, Some(b"original"))?], ObservationTarget::Full)
        .await?;
    let round = epoch + 10;
    store.save_resume_state(&state(round, true, 0)).await?;
    store.begin_resume_batch(&[]).await?;
    let entries = vec![
        native_entry("a", 29, Some(b"replacement"))?,
        native_entry("b", 17, Some(b"original"))?,
    ];
    let mut events = Vec::new();
    // 先覆盖 a，再在后一批观察 b；判定不能依赖两个路径恰好落在同批。
    for entry in entries {
        store.begin_resume_batch(&[]).await?;
        let batch = vec![entry];
        store.write_native(&batch, ObservationTarget::Temporary).await?;
        let batch_events = store.compare_native(&batch).await?;
        store.events_native(&batch_events, round).await?;
        store.merge_native().await?;
        events.extend(batch_events);
    }
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, ObservedScanEvent::New(_)))
            .count(),
        0
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, ObservedScanEvent::Candidate(_)))
            .count(),
        2
    );
    // 原路径已被新身份覆盖；旧事实必须仍可从已确认日志恢复。
    let final_events = store.collect_final_events(round).await?;
    assert!(final_events.iter().any(
        |event| matches!(event,ScanFinalEvent::Renamed{from_path,to,..} if from_path=="a" && to.relative_path=="b")
    ));
    assert_eq!(final_events.len(), 2);
    assert!(
        final_events
            .iter()
            .any(|event| matches!(event,ScanFinalEvent::Added(item) if item.relative_path=="a"))
    );
    store.write_final_events_native(&final_events, round).await?;
    let keys: Vec<_> = final_events.iter().filter_map(ScanFinalEvent::deletion_key).collect();
    store.delete_resume_entries(&keys).await?;
    let current=store.client.query("SELECT relative_path,size FROM base FINAL WHERE job_id='native_reused' AND is_deleted=0 ORDER BY relative_path").fetch_all::<(String,u64)>().await?;
    assert_eq!(
        current,
        vec![("a".into(), 29), ("b".into(), 17)],
        "old source cleanup must not remove its replacement"
    );
    // 最终化中断后重放同一决定，公开事件不重复。
    let replay = store.collect_final_events(round).await?;
    store.write_final_events_native(&replay, round).await?;
    store.delete_resume_entries(&keys).await?;
    store.cleanup_candidates(round).await?;
    assert!(store.collect_final_events(round).await?.is_empty());
    let count: u64 = store
        .client
        .query("SELECT count() FROM incremental FINAL WHERE job_id='native_reused'")
        .fetch_one()
        .await?;
    assert_eq!(count, 2);
    store.cleanup_resume_batch().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a real multi-shard ClickHouse cluster"]
async fn aggregate_statistics_keep_unique_rows_histograms_and_job_scope() -> Result<()> {
    let (config, _admin, _guard, cluster, epoch) = fixture().await?;
    let store = ClusterScanStore::new(&config, &cluster, "aggregate_stats")?;
    store.initialize().await?;
    store.save_resume_state(&state(epoch, false, 0)).await?;
    let mut entries = vec![
        native_entry("a.TXT", 1, None)?,
        native_entry("b.txt", 4096, None)?,
        native_entry("no-extension", 65536, None)?,
    ];
    let backend = entries[0].source_identity().backend().clone();
    for (path, kind, size) in [
        ("nested/dir", EntryKind::Directory, 1024),
        ("link", EntryKind::Symlink, 0),
    ] {
        let identity = SourceIdentity::new(backend.clone(), IdentityStrength::PathScoped, path.as_bytes())?;
        let entry = if kind == EntryKind::Symlink {
            ObservedEntry::new_symlink(
                StoragePath::new(path)?,
                None,
                identity,
                SymlinkTarget::new(SymlinkTargetEncoding::UnixBytes, b"target".to_vec())?,
            )?
        } else {
            ObservedEntry::new(StoragePath::new(path)?, kind, Some(size), None, identity)?
        };
        entries.push(Arc::new(entry));
    }
    store.write_native(&entries, ObservationTarget::Full).await?;
    store.write_native(&entries, ObservationTarget::Full).await?;
    let other = ClusterScanStore::new(&config, &cluster, "other_stats")?;
    other.save_resume_state(&state(epoch, false, 0)).await?;
    other
        .write_native(&[native_entry("other.txt", 999999, None)?], ObservationTarget::Full)
        .await?;
    let statistics = store.resume_statistics(0, None).await?;
    assert_eq!((statistics.summary.files, statistics.summary.file_bytes), (3, 69633));
    assert_eq!((statistics.summary.dirs, statistics.summary.dir_bytes), (1, 1024));
    assert_eq!((statistics.summary.links, statistics.summary.link_bytes), (1, 0));
    assert_eq!((statistics.summary.total_depth, statistics.summary.max_depth), (2, 2));
    assert_eq!(
        (statistics.summary.total_name_length, statistics.summary.max_name_length),
        (29, 12)
    );
    assert_eq!(
        statistics.extensions.top_extensions,
        vec![(String::new(), 65536, 1), ("txt".into(), 4097, 2)]
    );
    assert_eq!(
        (statistics.extensions.total_files, statistics.extensions.total_bytes),
        (3, 69633)
    );
    assert!(!statistics.extensions.approximate);
    assert_eq!(statistics.ages, vec![(5, 70657, 5)]);
    assert_eq!(statistics.sizes, vec![(0, 1, 1), (1, 4096, 1), (2, 65536, 1)]);
    assert!(statistics.events.is_empty());

    // 新轮次只汇总当前 epoch，未被再次观察的旧路径不能混入实时校准。
    store.save_resume_state(&state(epoch + 10, true, 1)).await?;
    store
        .write_native(&entries[..1], ObservationTarget::Checkpointed)
        .await?;
    let next = store.resume_statistics(0, None).await?;
    assert_eq!(
        (next.summary.files, next.summary.file_bytes, next.summary.dirs),
        (1, 1, 0)
    );
    assert_eq!(next.extensions.top_extensions, vec![("txt".into(), 1, 1)]);
    let empty = ClusterScanStore::new(&config, &cluster, "empty_stats")?;
    empty.save_resume_state(&state(epoch + 20, false, 0)).await?;
    let empty = empty.resume_statistics(0, None).await?;
    assert_eq!(
        (empty.summary.files, empty.summary.dirs, empty.summary.links),
        (0, 0, 0)
    );
    assert!(empty.extensions.top_extensions.is_empty() && empty.ages.is_empty() && empty.sizes.is_empty());
    Ok(())
}

#[tokio::test]
#[ignore = "requires a real multi-shard ClickHouse cluster"]
async fn extension_ranking_uses_global_bytes_with_stable_ties_and_exact_totals() -> Result<()> {
    let (config, admin, _guard, cluster, epoch) = fixture().await?;
    // 真实表按作业分片。用独立分片数据额外验证每片第 21 名在全局成为第一名。
    let name = identifier(&cluster)?;
    let scope = format!(
        "FROM (SELECT if(number=0, 'JPG', concat(toString(_shard_num),'-',toString(number))) AS ext,
        if(number=0,60,100) AS size, 1 AS is_regular_file
        FROM cluster({name}, view(SELECT number FROM numbers(21))) WHERE _shard_num<=2) WHERE 1"
    );
    let global = extension_summary(&admin, &scope).await?;
    assert_eq!(global.top_extensions[0], ("jpg".into(), 120, 2));
    assert_eq!((global.total_files, global.total_bytes), (42, 4120));
    let store = ClusterScanStore::new(&config, &cluster, "extension_rank")?;
    store.initialize().await?;
    store.save_resume_state(&state(epoch, false, 0)).await?;
    let mut entries = (0..32)
        .map(|i| native_entry(&format!("item.x{i:02}"), 10, None))
        .collect::<Result<Vec<_>>>()?;
    entries.push(native_entry("late.JPG", 7, None)?);
    entries.push(native_entry("more.jpg", 8, None)?);
    entries.push(native_entry("no-extension", 1000, None)?);
    entries.push(native_entry(&format!("item.{}", "z".repeat(1025)), 2000, None)?);
    entries.push(native_entry(&format!("small.{}", "K".repeat(342)), 3000, None)?);
    entries.push(native_entry(&format!("large.{}", "İ".repeat(342)), 4000, None)?);
    store.write_native(&entries, ObservationTarget::Full).await?;
    let stats = store.resume_statistics(0, None).await?;
    assert_eq!(
        (stats.extensions.total_bytes, stats.extensions.total_files),
        (10335, 38)
    );
    assert_eq!(stats.extensions.top_extensions.len(), 20);
    assert_eq!(stats.extensions.top_extensions[0], (String::new(), 1000, 1));
    assert_eq!(stats.extensions.top_extensions[1], ("jpg".into(), 15, 2));
    assert_eq!(stats.extensions.top_extensions[19], ("x17".into(), 10, 1));
    assert!(stats.extensions.approximate);
    Ok(())
}

#[tokio::test]
#[ignore = "requires a real multi-shard ClickHouse cluster"]
async fn aggregate_statistics_cover_every_size_and_age_bucket() -> Result<()> {
    let (config, _admin, _guard, cluster, epoch) = fixture().await?;
    let store = ClusterScanStore::new(&config, &cluster, "histogram_stats")?;
    store.initialize().await?;
    store.save_resume_state(&state(epoch, false, 0)).await?;
    let backend = BackendIdentity::new(BackendKind::Nfs, "histogram-fixture")?;
    let sizes = [
        0_u64, 4096, 65536, 131072, 262144, 524288, 1048576, 2097152, 16777216, 67108864, 134217728, 536870912,
    ];
    let days = [0_i128, 3, 14, 90, 270, 730];
    let mut entries = Vec::with_capacity(sizes.len());
    for (index, size) in sizes.into_iter().enumerate() {
        let path = format!("bucket_{index}.dat");
        let identity = SourceIdentity::new(backend.clone(), IdentityStrength::PathScoped, path.as_bytes())?;
        let modified = StorageTimestamp::new(
            i128::from(epoch) - days[index % days.len()] * 86400000000000,
            TimePrecision::Nanoseconds,
        )?;
        entries.push(Arc::new(ObservedEntry::new(
            StoragePath::new(path)?,
            EntryKind::File,
            Some(size),
            Some(modified),
            identity,
        )?));
    }
    store.write_native(&entries, ObservationTarget::Full).await?;
    let statistics = store.resume_statistics(0, None).await?;
    let expected_sizes: Vec<_> = sizes
        .into_iter()
        .enumerate()
        .map(|(bucket, size)| (bucket as u8, size as i64, 1))
        .collect();
    assert_eq!(statistics.sizes, expected_sizes);
    let expected_ages: Vec<_> = (0..6)
        .map(|bucket| (bucket as u8, (sizes[bucket] + sizes[bucket + 6]) as i64, 2))
        .collect();
    assert_eq!(statistics.ages, expected_ages);
    assert_eq!(
        statistics.extensions.top_extensions,
        vec![("dat".into(), sizes.iter().sum::<u64>() as i64, 12)]
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires a real multi-shard ClickHouse cluster"]
async fn cluster_native_path_scoped_unchanged_batches_never_create_events() -> Result<()> {
    let (config, _admin, _guard, cluster, epoch) = fixture().await?;
    let store = ClusterScanStore::new(&config, &cluster, "path_scoped_unchanged")?;
    store.load_resume_state().await?;
    store.save_resume_state(&state(epoch, false, 1)).await?;
    let entries = (0..1_024)
        .map(|index| {
            let key = format!("path/{index:08}");
            native_entry(&key, 17, None)
        })
        .collect::<Result<Vec<_>>>()?;
    store.write_native(&entries, ObservationTarget::Full).await?;
    let mut full = state(epoch, false, 1);
    full.phase = FINALIZING;
    full.advance()?;
    store.save_resume_state(&full).await?;
    store
        .persisted_scan_commit_query(&full)
        .await?
        .execute_idempotent_scan()
        .await?;
    store.save_resume_state(&state(epoch + 10, true, 0)).await?;
    let mut workers: JoinSet<Result<()>> = JoinSet::new();
    for worker in 0..4 {
        let mut writer = store.batch_writer();
        let entries: Vec<_> = entries.iter().skip(worker).step_by(4).cloned().collect();
        workers.spawn(async move {
            for round in 0..128 {
                // 每次写入独立 epoch，避免服务端幂等去重使并发压力退化为空写入。
                writer
                    .epoch
                    .store(epoch as u64 + 20 + round * 4 + worker as u64, Ordering::Relaxed);
                writer.begin_resume_batch(&entries).await?;
                let events = writer.compare_native(&entries).await?;
                assert!(
                    events.is_empty(),
                    "unchanged batch produced {} events in worker {worker}, round {round}",
                    events.len()
                );
                writer
                    .write_native(&entries, ObservationTarget::Incremental(&events))
                    .await?;
            }
            Ok(())
        });
    }
    while let Some(worker) = workers.join_next().await {
        worker??;
    }
    store.cleanup_resume_batch().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a real multi-shard ClickHouse cluster"]
async fn cluster_native_key_prefilter_never_revives_a_tombstoned_identity() -> Result<()> {
    let (config, _admin, _guard, cluster, epoch) = fixture().await?;
    let mut store = ClusterScanStore::new(&config, &cluster, "native_tombstone")?;
    store.load_resume_state().await?;
    store.save_resume_state(&state(epoch, false, 1)).await?;
    store
        .write_native(
            &[native_entry("reused", 17, Some(b"old-object"))?],
            ObservationTarget::Full,
        )
        .await?;
    let removed_round = epoch + 10;
    store.save_resume_state(&state(removed_round, true, 0)).await?;
    let deleted = store.collect_final_events(removed_round).await?;
    assert!(matches!(deleted.as_slice(),[ScanFinalEvent::Deleted(item)] if item.relative_path=="reused"));
    store.write_final_events_native(&deleted, removed_round).await?;
    let keys: Vec<_> = deleted.iter().filter_map(ScanFinalEvent::deletion_key).collect();
    store.delete_resume_entries(&keys).await?;

    let round = epoch + 20;
    store.save_resume_state(&state(round, true, 1)).await?;
    let current = vec![native_entry("reused", 29, Some(b"new-object"))?];
    store.begin_resume_batch(&current).await?;
    let events = store.compare_native(&current).await?;
    assert!(matches!(events.as_slice(), [ObservedScanEvent::Candidate(_)]));
    store.events_native(&events, round).await?;
    store
        .write_native(&current, ObservationTarget::Incremental(&events))
        .await?;
    let final_events = store.collect_final_events(round).await?;
    assert!(
        matches!(final_events.as_slice(),[ScanFinalEvent::Added(item)] if item.relative_path=="reused" && item.size==29),
        "the superseded live row behind a tombstone must not create another deletion"
    );
    let rows = store
        .client
        .query("SELECT relative_path,size FROM base FINAL WHERE job_id='native_tombstone' AND is_deleted=0")
        .fetch_all::<(String, u64)>()
        .await?;
    assert_eq!(rows, vec![("reused".into(), 29)]);
    store.cleanup_resume_batch().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a real multi-shard ClickHouse cluster"]
async fn cluster_native_partial_candidate_cleanup_does_not_invent_a_deleted_rename_source() -> Result<()> {
    let (config, _admin, _guard, cluster, epoch) = fixture().await?;
    let mut store = ClusterScanStore::new(&config, &cluster, "partial_cleanup")?;
    store.load_resume_state().await?;
    store.save_resume_state(&state(epoch, false, 1)).await?;
    store
        .write_native(&[native_entry("a", 1, Some(b"original"))?], ObservationTarget::Full)
        .await?;
    let round = epoch + 10;
    store.save_resume_state(&state(round, true, 0)).await?;
    let current = vec![
        native_entry("a", 2, Some(b"replacement"))?,
        native_entry("b", 1, Some(b"original"))?,
    ];
    store.begin_resume_batch(&current).await?;
    let events = store.compare_native(&current).await?;
    store.events_native(&events, round).await?;
    store
        .write_native(&current, ObservationTarget::Incremental(&events))
        .await?;
    let final_events = store.collect_final_events(round).await?;
    assert_eq!(final_events.len(), 2);
    store.write_final_events_native(&final_events, round).await?;
    let keys: Vec<_> = final_events.iter().filter_map(ScanFinalEvent::deletion_key).collect();
    store.delete_resume_entries(&keys).await?;
    // 模拟清理候选的部分 mutation 已完成，旧身份事实所在 part 尚未清理就中断。
    store.client.clone().with_option("mutations_sync","2").query(&format!("ALTER TABLE {}.incremental_local ON CLUSTER {} DELETE WHERE job_id='partial_cleanup' AND epoch=? AND operation_type='candidate_new'",identifier(&store.database)?,identifier(&store.cluster)?)).bind(round as u64).execute().await?;
    let replay = store.collect_final_events(round).await?;
    assert!(
        replay.is_empty(),
        "a recorded rename cannot become a new deletion when only displaced facts survive cleanup"
    );
    let rows=store.client.query("SELECT relative_path,size FROM base FINAL WHERE job_id='partial_cleanup' AND is_deleted=0 ORDER BY relative_path").fetch_all::<(String,u64)>().await?;
    assert_eq!(rows, vec![("a".into(), 2), ("b".into(), 1)]);
    store.cleanup_candidates(round).await?;
    Ok(())
}

// 造数及旧用例迁移只调用真实原生入口，不保留独立比较／删除算法。
impl ClusterScanStore {
    async fn collect_final_events(&self, time: i64) -> Result<Vec<ScanFinalEvent>> {
        self.resolve_final_events_native(time).await?.collect_all().await
    }
    async fn write_resume_base_records(&self, entries: &[Arc<ObservedEntry>]) -> Result<()> {
        self.write_native(entries, ObservationTarget::Checkpointed).await
    }
    async fn write_resume_temp_records(&self, entries: &[Arc<ObservedEntry>]) -> Result<()> {
        self.write_native(entries, ObservationTarget::Temporary).await
    }
    async fn insert_temp_to_base_table(&self, excluded: &[(String, String)]) -> Result<()> {
        assert!(excluded.is_empty());
        self.merge_native().await
    }
    async fn detect_resume_batch_events(&mut self, entries: &[Arc<ObservedEntry>]) -> Result<Vec<ObservedScanEvent>> {
        self.compare_native(entries).await
    }
    async fn write_resume_events(&self, events: &[ObservedScanEvent], time: i64) -> Result<()> {
        self.events_native(events, time).await
    }
    async fn detect_deleted_items(&self) -> Result<Box<dyn Iterator<Item = ScanFinalEvent> + Send>> {
        Ok(Box::new(
            self.collect_final_events(self.epoch.load(Ordering::Relaxed) as i64)
                .await?
                .into_iter(),
        ))
    }
}

#[tokio::test]
#[ignore = "requires LAB_CLICKHOUSE_PATH_SHARD_DSNS for three shards with two replicas each"]
async fn path_layout_replays_cross_shard_rename_and_streams_deletions() -> Result<()> {
    let (mut config, _admin, _guard, cluster, epoch) = fixture().await?;
    let endpoints = std::env::var("LAB_CLICKHOUSE_PATH_SHARD_DSNS")
        .map_err(|_| DatabaseError::ConfigError("missing shard endpoints".into()))?;
    config.mode = ClickHouseMode::Cluster;
    config.cluster = Some(cluster.clone());
    let mut dsns: [String; 3] = endpoints
        .split(',')
        .map(String::from)
        .collect::<Vec<_>>()
        .try_into()
        .map_err(|_| DatabaseError::ConfigError("expected three shard endpoints".into()))?;
    config.path_shard_dsns = Some(dsns.clone());
    let (mut legacy, _legacy_admin, _legacy_guard, _, _) = fixture().await?;
    legacy.mode = ClickHouseMode::Cluster;
    legacy.cluster = Some(cluster.clone());
    ClusterScanStore::new(&legacy, &cluster, "legacy")?.initialize().await?;
    legacy.path_shard_dsns = Some(dsns.clone());
    let incompatible = ClusterScanStore::new(&legacy, &cluster, "legacy")?;
    assert!(matches!(
        incompatible.initialize().await,
        Err(DatabaseError::ConfigError(_))
    ));
    assert!(matches!(
        incompatible.clear_job().await,
        Err(DatabaseError::ConfigError(_))
    ));
    reject_rebinding_without_distributed_tables(&incompatible).await?;
    let mut reversed = config.clone();
    dsns.swap(0, 2);
    reversed.path_shard_dsns = Some(dsns);
    let invalid = ClusterScanStore::new(&reversed, &cluster, "path_layout")?;
    assert!(matches!(invalid.initialize().await, Err(DatabaseError::ConfigError(_))));
    let mut store = ClusterScanStore::new(&config, &cluster, "path_layout")?;
    store.load_resume_state().await?;
    let plan = store
        .full_scan_plan()
        .ok_or_else(|| DatabaseError::ConfigError("missing routing plan".into()))?;
    let source = native_entry("old", 7, Some(b"moved"))?;
    let dest = (0..64)
        .map(|i| native_entry(&format!("dest/{i}"), 7, Some(b"moved")))
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .find(|e| plan.writer(e) % 3 != plan.writer(&source) % 3)
        .ok_or_else(|| DatabaseError::ConfigError("no cross-shard pair".into()))?;
    let mut entries = (0..4097)
        .map(|i| native_entry(&format!("gone/{i:06}"), 1, None))
        .collect::<Result<Vec<_>>>()?;
    entries.push(source);
    let mut full = state(epoch, false, 1);
    store.save_resume_state(&full).await?;
    store.write_native(&entries, ObservationTarget::Full).await?;
    let (count, shards): (u64, u64) = store
        .client
        .query("SELECT count(),uniqExact(_shard_num) FROM base WHERE job_id='path_layout'")
        .fetch_one()
        .await?;
    assert_eq!((count, shards), (4098, 3));
    full.phase = FINALIZING;
    full.advance()?;
    store.save_resume_state(&full).await?;
    store
        .persisted_scan_commit_query(&full)
        .await?
        .execute_idempotent_scan()
        .await?;
    let next = state(epoch + 10, true, 0);
    store.save_resume_state(&next).await?;
    let current = [dest];
    apply_native_key_batch(&mut store, &current, next.event_time).await?;
    let resumed = ClusterScanStore::new(&config, &cluster, "path_layout")?;
    resumed.load_resume_state().await?;
    let events = resumed.collect_final_events(next.event_time).await?;
    assert_eq!(events.len(), 4098);
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, ScanFinalEvent::Deleted(_)))
            .count(),
        4097
    );
    assert!(events.iter().any(|e| matches!(
        e, ScanFinalEvent::Renamed { from_path, to, .. }
        if from_path == "old" && to.relative_path == current[0].path().as_str()
    )));
    resumed.write_final_events_native(&events, next.event_time).await?;
    let keys: Vec<_> = events.iter().filter_map(ScanFinalEvent::deletion_key).collect();
    resumed.delete_resume_entries(&keys).await?;
    let live: Vec<String> = resumed
        .client
        .query("SELECT relative_path FROM base FINAL WHERE job_id='path_layout' AND is_deleted=0")
        .fetch_all()
        .await?;
    assert_eq!(live, [current[0].path().as_str()]);
    // system.clusters 不变，但实际 Keeper 组多出第三个副本。
    resumed.client.query(&format!(
        "CREATE TABLE extra_replica AS scan_resume_keys_local ENGINE=ReplicatedMergeTree('{}','unexpected') PARTITION BY (job_id,batch_id) ORDER BY (job_id,relative_path,version_id)",
        resumed.keeper_path("scan_resume_keys")
    )).execute().await?;
    assert!(matches!(
        resumed.validate_layout().await,
        Err(DatabaseError::ConfigError(_))
    ));
    resumed.client.query("DROP TABLE extra_replica SYNC").execute().await?;
    resumed.validate_layout().await?;
    let quorum: String = resumed
        .client
        .query("SELECT toString(getSetting('insert_quorum'))")
        .fetch_one()
        .await?;
    assert_eq!(quorum, "2");
    config.path_shard_dsns = None;
    let wrong = ClusterScanStore::new(&config, &cluster, "path_layout")?;
    assert!(matches!(wrong.initialize().await, Err(DatabaseError::ConfigError(_))));
    assert!(matches!(wrong.clear_job().await, Err(DatabaseError::ConfigError(_))));
    reject_rebinding_without_distributed_tables(&wrong).await?;
    Ok(())
}

async fn reject_rebinding_without_distributed_tables(wrong: &ClusterScanStore) -> Result<()> {
    for table in TABLES.into_iter().filter(|name| !name.ends_with("_local")) {
        wrong
            .client
            .query(&format!("DROP TABLE {table} ON CLUSTER {} SYNC", wrong.cluster))
            .execute()
            .await?;
    }
    assert!(matches!(wrong.clear_job().await, Err(DatabaseError::ConfigError(_))));
    assert!(matches!(wrong.initialize().await, Err(DatabaseError::ConfigError(_))));
    Ok(())
}

#[tokio::test]
#[ignore = "requires a real multi-shard ClickHouse cluster"]
async fn cluster_rejects_unrelated_physical_table_before_binding_and_cleanup() -> Result<()> {
    let (config, _, _guard, cluster, _) = fixture().await?;
    let store = ClusterScanStore::new(&config, &cluster, "victim")?;
    store.client.query(&format!(
        "CREATE TABLE base_local ON CLUSTER {cluster} (owner String,val UInt64) ENGINE=MergeTree PARTITION BY owner ORDER BY owner"
    )).execute().await?;
    store
        .client
        .query("INSERT INTO base_local VALUES ('victim',42)")
        .execute()
        .await?;
    let admission = store.validate_layout().await;
    let cleanup = store.clear_job().await;
    let rows: u64 = store
        .client
        .query("SELECT count() FROM base_local WHERE owner='victim' AND val=42")
        .fetch_one()
        .await?;
    assert_eq!(rows, 1);
    assert!(matches!(admission, Err(DatabaseError::ConfigError(_))));
    assert!(matches!(cleanup, Err(DatabaseError::ConfigError(_))));
    Ok(())
}

#[tokio::test]
#[ignore = "requires a real multi-shard ClickHouse cluster"]
async fn clear_job_removes_only_owned_staging_partitions_without_distributed_tables() -> Result<()> {
    let (config, _, _guard, cluster, _) = fixture().await?;
    let store = ClusterScanStore::new(&config, &cluster, "abandoned")?;
    store.initialize().await?;
    let tables = ["scan_resume_batch", "scan_resume_keys"];
    for table in tables {
        store
            .client
            .query(&format!(
                "INSERT INTO {table} (job_id,batch_id) VALUES ('abandoned',42),('other',42)"
            ))
            .execute()
            .await?;
        store
            .client
            .query(&format!("DROP TABLE {table} ON CLUSTER {cluster} SYNC"))
            .execute()
            .await?;
    }
    ClusterScanStore::new(&config, &cluster, "abandoned")?
        .clear_job()
        .await?;
    for table in tables {
        let owners = store
            .client
            .query(&format!(
                "SELECT DISTINCT job_id FROM clusterAllReplicas(?, ?, '{table}_local')"
            ))
            .bind(&cluster)
            .bind(&config.database)
            .fetch_all::<String>()
            .await?;
        assert_eq!(owners, ["other"]);
    }
    Ok(())
}

#[tokio::test]
async fn path_shard_topology_mismatch_stops_before_schema_access() -> Result<()> {
    // 第二个入口分别模拟拓扑不符、同名异地集群、同集群其他分片。
    for (valid, server) in [(0u8, "c"), (1, "foreign"), (1, "e")] {
        let primary = Mock::new();
        let shards = [Mock::new(), Mock::new(), Mock::new()];
        let mut config = mock_config(&primary);
        config.path_shard_dsns = Some(shards.each_ref().map(|mock| mock.url().into()));
        primary.add(handlers::provide([(19u64, "a".to_owned())]));
        primary.add(handlers::provide(
            ["a", "b", "c", "d", "e", "f"]
                .into_iter()
                .enumerate()
                .map(|(i, id)| (i as u64 + 1, id.to_owned()))
                .collect::<Vec<_>>(),
        ));
        shards[0].add(handlers::provide([(1u8, "b".to_owned())]));
        shards[1].add(handlers::provide([(valid, server.to_owned())]));
        let store = ClusterScanStore::new(&config, "clickhouse", "job")?;
        assert!(
            matches!(store.initialize().await, Err(DatabaseError::ConfigError(message)) if message.contains("入口 2"))
        );
        assert!(store.schema_ready.get().is_none());
    }
    Ok(())
}

#[tokio::test]
async fn path_layout_rejects_external_coordinator_before_admission() -> Result<()> {
    let primary = Mock::new();
    let mut config = mock_config(&primary);
    config.path_shard_dsns = Some(std::array::from_fn(|_| primary.url().into()));
    primary.add(handlers::provide([(19u64, "outside".to_owned())]));
    primary.add(handlers::provide(
        ["a", "b", "c", "d", "e", "f"]
            .into_iter()
            .enumerate()
            .map(|(i, id)| (i as u64 + 1, id.to_owned()))
            .collect::<Vec<_>>(),
    ));
    let store = ClusterScanStore::new(&config, "clickhouse", "job")?;
    assert!(
        matches!(store.validate_layout().await, Err(DatabaseError::ConfigError(message)) if message.contains("主连接"))
    );
    Ok(())
}

#[tokio::test]
async fn first_binding_does_not_wait_for_a_silent_or_late_retry() -> Result<()> {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        time::{Duration, Instant, sleep, timeout},
    };
    for late in [false, true] {
        let server = TcpListener::bind("127.0.0.1:0").await?;
        let mut config = mock_config(&Mock::new());
        config.mode = ClickHouseMode::Single;
        config.cluster = None;
        config.dsn = format!("http://{}", server.local_addr()?);
        config.read_timeout = 10;
        let reply = async {
            let (mut first, _) = server.accept().await?;
            first.read_exact(&mut [0; 8]).await?;
            drop(first);
            let (mut retry, _) = server.accept().await?;
            retry.read_exact(&mut [0; 8]).await?;
            if late {
                sleep(Duration::from_millis(4100)).await;
                retry
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\n\x01\0\0\0\0\0\0\0")
                    .await?;
            }
            std::future::pending::<std::io::Result<()>>().await
        };
        let start = Instant::now();
        let result = tokio::select! {
            result = timeout(Duration::from_secs(5), ScanStore::preflight_binding(&config, "bind_retry", true)?) => result.map_err(|_| DatabaseError::ConfigError("retry exceeded recovery window".into()))?,
            result = reply => panic!("unexpected server exit {result:?}"),
        };
        assert!(
            matches!(result, Err(DatabaseError::ScanRequestFailed { .. })),
            "{result:?}"
        );
        assert!((Duration::from_millis(2700)..Duration::from_millis(4000)).contains(&start.elapsed()));
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires LAB_CLICKHOUSE_CLUSTER with one replica per shard"]
async fn single_replica_manifest_is_visible_after_acknowledgement() -> Result<()> {
    let (config, admin, _guard, cluster, epoch) = fixture().await?;
    let replicas: u64 = admin
        .query("SELECT max(n) FROM (SELECT count() AS n FROM system.clusters WHERE cluster=? GROUP BY shard_num)")
        .bind(&cluster)
        .fetch_one()
        .await?;
    assert_eq!(replicas, 1);
    let client = base_client(&config)?.with_option("insert_quorum_timeout", "2000");
    let store = ClusterScanStore::with_client(&config, &cluster, "single_replica", client)?;
    store.initialize().await?;
    let saved = state(epoch, false, 0);
    store.save_resume_state(&saved).await?;
    assert_eq!(store.load_resume_state().await?.map(|row| row.event_time), Some(epoch));
    Ok(())
}

// 首次写入由真实 ClickHouse 代理暂停，后续执行仍需重新核对拓扑。
#[tokio::test]
#[ignore = "requires the scan quorum fault relay and isolated ClickHouse"]
async fn stalled_quorum_probe_releases_all_writers_before_retry() -> TestResult<(), Box<dyn Error>> {
    let fault = env::var("LAB_QUORUM_FAULT")?;
    let (read_timeout, detection_window, writer_window) = match fault.as_str() {
        "offline" => (1, Some(0.0..0.8), 2.9..4.0),
        "timeout" => (1, Some(0.9..1.8), 2.9..4.0),
        "cancel" => (10, None, 0.0..2.0),
        _ => return Err(format!("invalid LAB_QUORUM_FAULT={fault}, expected offline, timeout or cancel").into()),
    };
    let (mut config, _, _guard, cluster, epoch) = fixture().await?;
    let job = "quorum_probe";
    let observer = ClusterScanStore::new(&config, &cluster, job)?;
    observer.initialize().await?;
    config.mode = ClickHouseMode::Cluster;
    config.cluster = Some(cluster);
    config.dsn = env::var("LAB_QUORUM_PROXY")?;
    config.read_timeout = read_timeout;
    let store = ScanStore::new(&config, job)?;
    let worker = store.batch_writer().ok_or("missing cluster writer")?;
    let saved = state(epoch, false, 0);
    let cancel = CancellationToken::new();
    let queries = store.query_cancellation();
    let execution = queries.execution();
    let monitor = DatabaseExecutionMonitor::start(queries, cancel.clone(), None)?;
    let started = Instant::now();
    // 分别记录两路完成时间。只测 join! 返回时刻会漏掉提前报错的等待者。
    let save = async |target: &ScanStore| {
        let result = target.save_resume_state(&saved).await;
        (Instant::now(), result)
    };
    let writes = with_scan_cancellation(cancel.clone(), Some(execution.clone()), async {
        join!(save(&store), save(&worker))
    });
    tokio::pin!(writes);
    let (results, trigger) = if detection_window.is_none() {
        // 代理收到探测后再发信号，确保取消时两个写入都在等同一决策。
        tokio::select! {
            biased;
            signal = ctrl_c() => signal?,
            _ = &mut writes => panic!("writers returned before cancellation"),
        }
        let stopping = Instant::now();
        cancel.cancel();
        let results = timeout(Duration::from_secs(2), &mut writes).await?;
        assert!(execution.failure().is_none());
        (results, stopping)
    } else {
        let results = timeout(Duration::from_secs(6), &mut writes).await?;
        let detected = execution.recovery_started().await.ok_or("no recovery")?.into_std();
        let detection = detected.duration_since(started);
        println!("quorum {fault} detection={detection:?}");
        assert_eq!(execution.recovery_window(), Duration::from_secs(3));
        let expected = detection_window.ok_or("missing detection window")?;
        assert!(expected.contains(&detection.as_secs_f64()), "{detection:?}");
        let cause = execution.failure().ok_or("missing terminal network failure")?;
        assert!(cause.is_transient_connectivity_failure(), "{cause:?}");
        (results, detected)
    };
    monitor.finish().await?;
    for (index, (stopped, result)) in [results.0, results.1].into_iter().enumerate() {
        let elapsed = stopped
            .checked_duration_since(trigger)
            .ok_or("writer exited before cancellation or detection")?;
        println!("quorum {fault} writer={index} elapsed={elapsed:?}");
        assert!(
            writer_window.contains(&elapsed.as_secs_f64()),
            "writer {index}: {elapsed:?}"
        );
        let error = result.err().ok_or("a writer proceeded without a quorum")?;
        let cancelled =
            error.is_confirmed_scan_cancellation() || matches!(error, DatabaseError::ScanTerminationUnconfirmed { .. });
        assert!(
            cancelled || (fault != "cancel" && error.is_transient_connectivity_failure()),
            "{error:?}"
        );
    }
    let retry = ScanStore::new(&config, job)?;
    retry.save_resume_state(&saved).await?;
    assert_eq!(
        observer.read_resume_state().await?.map(|row| row.event_time),
        Some(epoch)
    );
    Ok(())
}
