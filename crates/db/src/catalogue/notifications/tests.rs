#![allow(clippy::unwrap_used)]

use std::env;
use std::thread;
use std::time::{Duration, Instant};

use clickhouse::test::{Mock, handlers};
use clickhouse::{Client, Compression};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::runtime::Builder;
use utils::app_config::ClickHouseMode;
use uuid::Uuid;

use super::*;
use crate::cleanup::{Cleanup, TaskData};
use crate::execution::base_client;
use crate::scan::ScanStore;
use crate::{ClickHouseConfig, get_scan_state_table_name};

fn record(sequence: u64) -> Result<NotificationRecord> {
    NotificationRecord::new(
        "round".into(),
        "attempt".into(),
        sequence,
        NotificationKind::Diagnostic,
        format!("{{\"version\":\"v{sequence}\",\"cause\":\"AccessDenied\"}}"),
    )
}

fn archive_id(db: &ClickHouseDatabase) -> String {
    db.catalogue_cluster
        .as_ref()
        .unwrap()
        .owner_id(&db.notification_table())
}

fn provide_archive(mock: &Mock, db: &ClickHouseDatabase, routes: u64) {
    let id = archive_id(db);
    mock.add(handlers::provide([(1u8, 6u64, 6u64, 6u64, routes, 0u64, id)]));
}

fn mocked_database(mock: &Mock) -> Result<ClickHouseDatabase> {
    mocked_catalogue(mock, None)
}

fn mocked_catalogue(mock: &Mock, cluster: Option<String>) -> Result<ClickHouseDatabase> {
    let config = ClickHouseConfig {
        path_shard_dsns: None,
        mode: if cluster.is_some() {
            ClickHouseMode::Cluster
        } else {
            ClickHouseMode::Single
        },
        cluster,
        dsn: mock.url().into(),
        database: "default".into(),
        username: "default".into(),
        password: None,
        dial_timeout: 1,
        read_timeout: 1,
    };
    ClickHouseDatabase::with_client(
        &config,
        "notification-test",
        Client::default()
            .with_url(mock.url())
            .with_validation(false)
            .with_compression(Compression::None),
    )
}

#[tokio::test]
async fn notification_ddl_invalidates_cached_single_replica_registration() -> Result<()> {
    for cached in [false, true] {
        let mock = Mock::new();
        let database = mocked_catalogue(&mock, Some("solo".into()))?;
        if cached {
            mock.add(handlers::provide([(1u64, 1u64)]));
            mock.add(handlers::provide([0u64]));
            let mut write = database.catalogue_write_guard().await;
            mock.add(handlers::provide([(1u64, 1u64, 1u64, 1u64, 0u64)]));
            write.client(&database.sync_client, "state").await?;
        }
        mock.add(handlers::provide([(1u8, 0u64)]));
        mock.add(handlers::provide([0u64]));
        mock.add(handlers::provide([(1u8, 1u64, 1u64, 0u64, 0u64, 0u64, String::new())]));
        let local = mock.add(handlers::record_ddl());
        let public = mock.add(handlers::record_ddl());
        mock.add(handlers::provide([(1u64, 1u64)]));
        mock.add(handlers::provide([1u64]));
        let result = database.clone().archive_notifications(&[record(1)?]).await;
        assert!(
            matches!(result, Err(DatabaseError::ConfigError(ref message)) if message.contains("registered")),
            "{result:?}"
        );
        let local = local.query().await;
        let public = public.query().await;
        assert!(local.contains("ReplicatedReplacingMergeTree") && !local.contains("IF NOT EXISTS"));
        assert!(public.contains("Distributed(") && !public.contains("IF NOT EXISTS"));

        // 冲突不能被缓存。注册恢复后重新探测，后续 ACK 复用成功的决策。
        mock.add(handlers::provide([(1u64, 1u64)]));
        mock.add(handlers::provide([0u64]));
        mock.add(handlers::provide([(1u64, 1u64, 1u64, 1u64, 0u64)]));
        let archived = mock.add(handlers::record::<NotificationRecord>());
        let acked = mock.add(handlers::record::<NotificationRecord>());
        database.archive_notifications(&[record(1)?]).await?;
        database.acknowledge_notifications(&[record(1)?]).await?;
        let rows: Vec<NotificationRecord> = archived.collect().await;
        assert_eq!(rows.len(), 1);
        let rows: Vec<NotificationRecord> = acked.collect().await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].delivery_revision, 1);
    }
    Ok(())
}

#[tokio::test]
async fn single_replica_writes_require_registration_for_the_target_on_every_shard() -> Result<()> {
    let mock = Mock::new();
    let database = mocked_catalogue(&mock, Some("solo".into()))?;
    let mut write = database.catalogue_write_guard().await;
    mock.add(handlers::provide([(1u64, 1u64)]));
    mock.add(handlers::provide([0u64]));
    // 全库探测没有发现冲突也不能证明目标存在、分片完整、路径独立且副本数正确。
    for evidence in [
        (0u64, 0u64, 0u64, 0u64, 0u64),
        (2, 1, 1, 1, 0),
        (2, 2, 1, 2, 0),
        (2, 2, 2, 1, 0),
        (2, 2, 2, 2, 1),
    ] {
        mock.add(handlers::provide([evidence]));
        assert!(matches!(
            write.client(&database.sync_client, "state").await,
            Err(DatabaseError::ConfigError(_))
        ));
    }
    mock.add(handlers::provide([(2u64, 2u64, 2u64, 2u64, 0u64)]));
    write.client(&database.sync_client, "state").await?;
    write.client(&database.sync_client, "state").await?;
    mock.add(handlers::provide([(2u64, 2u64, 2u64, 2u64, 1u64)]));
    assert!(write.client(&database.sync_client, "base").await.is_err());
    drop(write);
    for _ in 0..2 {
        mock.add(handlers::provide([(1u8, 1u8)]));
        mock.add(handlers::record_ddl());
    }
    database.drop_catalogue_table("state").await?;
    mock.add(handlers::provide([(2u64, 1u64, 1u64, 1u64, 0u64)]));
    let mut write = database.catalogue_write_guard().await;
    assert!(write.client(&database.sync_client, "state").await.is_err());
    Ok(())
}

#[tokio::test]
async fn drop_checks_all_members_and_temporary_tables_reuse_topology() -> Result<()> {
    let mock = Mock::new();
    let database = mocked_catalogue(&mock, Some("solo".into()))?;
    for table in ["exclude_a", "exclude_b"] {
        mock.add(handlers::provide([(1u8, 1u8)]));
        let public = mock.add(handlers::record_ddl());
        mock.add(handlers::provide([(1u8, 1u8)]));
        let local = mock.add(handlers::record_ddl());
        database.drop_catalogue_table(table).await?;
        assert!(public.query().await.contains("DROP TABLE IF EXISTS"));
        assert!(local.query().await.contains("__catalogue_"));
        let local = mock.add(handlers::record_ddl());
        let public = mock.add(handlers::record_ddl());
        database.create_catalogue_exclusions(table).await?;
        assert!(!local.query().await.contains("IF NOT EXISTS"));
        assert!(!public.query().await.contains("IF NOT EXISTS"));
        if table == "exclude_a" {
            mock.add(handlers::provide([(1u64, 1u64)]));
            mock.add(handlers::provide([0u64]));
        }
        database.write_catalogue_exclusions(table, &[]).await?;
    }
    Ok(())
}

#[test]
fn content_identity_covers_original_scope_and_exact_json_and_rejects_corruption() -> Result<()> {
    let original = record(1)?;
    assert_eq!(original.record_id(), record(1)?.record_id());
    assert_ne!(original.record_id(), record(2)?.record_id());
    let mut changed = original.clone();
    changed.payload_json.push(' ');
    assert!(matches!(
        changed.validate(),
        Err(DatabaseError::NotificationRecordInvalid {
            field: "content_digest"
        })
    ));
    assert!(
        NotificationRecord::new(
            String::new(),
            "attempt".into(),
            1,
            NotificationKind::Diagnostic,
            "{}".into()
        )
        .is_err()
    );
    assert!(
        NotificationRecord::new(
            "round".into(),
            "attempt".into(),
            0,
            NotificationKind::Diagnostic,
            "{}".into()
        )
        .is_err()
    );
    assert!(
        NotificationRecord::new(
            "round".into(),
            "attempt".into(),
            1,
            NotificationKind::Diagnostic,
            "not JSON".into()
        )
        .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn oversize_archive_batches_fail_before_any_request_and_empty_batches_do_not_create_tables() -> Result<()> {
    let mock = Mock::new();
    let database = mocked_database(&mock)?;
    let records = vec![record(1)?; MAX_NOTIFICATION_BATCH_RECORDS + 1];
    assert!(matches!(
        database.archive_notifications(&records).await,
        Err(DatabaseError::NotificationBatchTooLarge { .. })
    ));
    let large = format!("\"{}\"", "x".repeat(MAX_NOTIFICATION_RECORD_BYTES - 2));
    let records = (1..=5)
        .map(|sequence| {
            NotificationRecord::new(
                "round".into(),
                "attempt".into(),
                sequence,
                NotificationKind::Diagnostic,
                large.clone(),
            )
        })
        .collect::<Result<Vec<_>>>()?;
    assert!(matches!(database.archive_notifications(&records).await,
        Err(DatabaseError::NotificationBatchTooLarge { bytes, .. }) if bytes == 5 * MAX_NOTIFICATION_RECORD_BYTES));
    database.archive_notifications(&[]).await?;
    database.acknowledge_notifications(&[]).await?;
    assert!(matches!(
        database
            .pending_notifications_after("other-round", NotificationKind::Diagnostic, Some(&record(1)?.cursor()))
            .await,
        Err(DatabaseError::NotificationRecordInvalid { field: "cursor_scope" })
    ));
    assert!(!*database.notifications_initialized.lock().await);
    assert!(matches!(
        database.final_report("round", "attempt", 0).await,
        Err(DatabaseError::NotificationRecordInvalid { field: "sequence" })
    ));
    assert!(!*database.notifications_initialized.lock().await);
    Ok(())
}

#[tokio::test]
#[ignore = "requires explicit isolated ClickHouse service; verifies byte-bounded pending reads"]
async fn real_archive_pending_batches_respect_payload_bytes_without_truncation() -> Result<()> {
    let (config, _guard) = isolated_database().await?;
    let database = ClickHouseDatabase::new(&config, "large-errors")?;
    let raw = format!("{{\"cause\":\"{}\"}}", "x".repeat(800_000));
    let records = (1..=7)
        .map(|sequence| {
            NotificationRecord::new(
                "round".into(),
                "attempt".into(),
                sequence,
                NotificationKind::Diagnostic,
                raw.clone(),
            )
        })
        .collect::<Result<Vec<_>>>()?;
    for batch in records.chunks(4) {
        database.archive_notifications(batch).await?;
    }
    let mut counts = Vec::new();
    loop {
        let batch = database
            .pending_notifications("round", NotificationKind::Diagnostic)
            .await?;
        if batch.is_empty() {
            break;
        }
        assert!(batch.iter().map(|record| record.payload_json().len()).sum::<usize>() <= MAX_NOTIFICATION_BATCH_BYTES);
        assert!(batch.iter().all(|record| record.payload_json() == raw));
        counts.push(batch.len());
        database.acknowledge_notifications(&batch).await?;
    }
    assert_eq!(counts, [5, 2]);
    println!("raw_payload_bytes={} batch_counts=5,2 truncation=0", raw.len());
    Ok(())
}

#[tokio::test]
async fn archive_and_ack_write_exactly_the_same_identity_and_payload_with_monotonic_revision() -> Result<()> {
    let mock = Mock::new();
    let database = mocked_database(&mock)?;
    let ddl = mock.add(handlers::record_ddl());
    let archived = mock.add(handlers::record::<NotificationRecord>());
    let expected = vec![record(1)?, record(2)?];
    database.archive_notifications(&expected).await?;
    let ddl = ddl.query().await;
    assert!(ddl.contains("ReplacingMergeTree(`delivery_revision`)"), "{ddl}");
    let rows: Vec<NotificationRecord> = archived.collect().await;
    assert_eq!(rows.len(), 2);
    for (row, expected) in rows.iter().zip(&expected) {
        assert_eq!(row.record_id(), expected.record_id());
        assert_eq!(row.payload_json(), expected.payload_json());
        assert_eq!(row.delivery_revision, 0);
    }
    let acked = mock.add(handlers::record::<NotificationRecord>());
    database.acknowledge_notifications(&expected).await?;
    let rows: Vec<NotificationRecord> = acked.collect().await;
    assert_eq!(rows.len(), 2);
    for (row, expected) in rows.iter().zip(&expected) {
        assert_eq!(row.record_id(), expected.record_id());
        assert_eq!(row.payload_json(), expected.payload_json());
        assert_eq!(row.delivery_revision, 1);
    }
    Ok(())
}

struct DatabaseGuard {
    config: ClickHouseConfig,
    database: String,
}

impl Drop for DatabaseGuard {
    fn drop(&mut self) {
        let config = self.config.clone();
        let database = self.database.clone();
        let _ = thread::spawn(move || {
            if let Ok(runtime) = Builder::new_current_thread().enable_all().build() {
                let _ = runtime.block_on(async {
                    let admin = base_client(&config)?;
                    let cluster = config
                        .cluster_name()?
                        .map(|name| format!(" ON CLUSTER `{name}`"))
                        .unwrap_or_default();
                    admin
                        .query(&format!("DROP DATABASE IF EXISTS {database}{cluster} SYNC"))
                        .execute()
                        .await?;
                    Ok::<_, DatabaseError>(())
                });
            }
        })
        .join();
    }
}

async fn isolated_database() -> Result<(ClickHouseConfig, DatabaseGuard)> {
    let dsn = env::var("LAB_NOTIFICATION_CLICKHOUSE_DSN").map_err(|_| {
        DatabaseError::ConfigError("LAB_NOTIFICATION_CLICKHOUSE_DSN must explicitly select a test service".into())
    })?;
    let cluster = env::var("LAB_NOTIFICATION_CLICKHOUSE_CLUSTER").ok();
    let mut config = ClickHouseConfig {
        path_shard_dsns: None,
        mode: if cluster.is_some() {
            ClickHouseMode::Cluster
        } else {
            ClickHouseMode::Single
        },
        cluster,
        dsn,
        database: "default".into(),
        username: env::var("LAB_NOTIFICATION_CLICKHOUSE_USER").unwrap_or_else(|_| "default".into()),
        password: env::var("LAB_NOTIFICATION_CLICKHOUSE_PASSWORD").ok(),
        dial_timeout: 1,
        read_timeout: 2,
    };
    let admin = base_client(&config)?;
    let name = format!("ts_notifications_{}", Uuid::new_v4().simple());
    let cluster = config
        .cluster_name()?
        .map(|name| format!(" ON CLUSTER `{name}`"))
        .unwrap_or_default();
    admin
        .query(&format!("CREATE DATABASE {name}{cluster}"))
        .execute()
        .await?;
    let guard = DatabaseGuard {
        config: config.clone(),
        database: name.clone(),
    };
    config.database = name;
    Ok((config, guard))
}

async fn control_proxy(mode: &str) -> Result<()> {
    let address = env::var("LAB_NOTIFICATION_PROXY_ADDR").map_err(|_| {
        DatabaseError::ConfigError("LAB_NOTIFICATION_PROXY_ADDR is required for real fault injection".into())
    })?;
    let mut stream = TcpStream::connect(&address).await?;
    stream
        .write_all(format!("GET /control?mode={mode} HTTP/1.0\r\nHost: {address}\r\n\r\n").as_bytes())
        .await?;
    let mut reply = Vec::new();
    stream.read_to_end(&mut reply).await?;
    if !reply.starts_with(b"HTTP/1.0 200") {
        return Err(DatabaseError::ConfigError(
            "notification fault proxy control failed".into(),
        ));
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires isolated ClickHouse and controlled network proxy"]
async fn real_archive_faults_keep_unknown_outcomes_and_replay_without_losing_events() -> Result<()> {
    let (config, _guard) = isolated_database().await?;
    let database = ClickHouseDatabase::new(&config, "archive-faults")?;
    database.ensure_notification_archive().await?;
    let mut proxy_config = config.clone();
    proxy_config.dsn = format!(
        "http://{}",
        env::var("LAB_NOTIFICATION_PROXY_ADDR")
            .map_err(|_| DatabaseError::ConfigError("fault proxy address missing".into()))?
    );
    proxy_config.read_timeout = 1;
    let proxy = ClickHouseDatabase::new(&proxy_config, "archive-faults")?;
    proxy.ensure_notification_archive().await?;
    for (index, mode) in ["disconnect", "lost_ack", "stall"].into_iter().enumerate() {
        let event = record(10_000 + index as u64)?;
        control_proxy(mode).await?;
        let started = Instant::now();
        let failure = proxy.archive_notifications(std::slice::from_ref(&event)).await;
        assert!(
            matches!(&failure, Err(DatabaseError::RequestOutcomeUnconfirmed { .. })),
            "{mode}: {failure:?}"
        );
        assert!(started.elapsed() < Duration::from_secs(3));
        control_proxy("normal").await?;
        let before = database
            .pending_notifications("round", NotificationKind::Diagnostic)
            .await?;
        assert_eq!(
            before.iter().any(|found| found.record_id() == event.record_id()),
            mode == "lost_ack"
        );
        proxy.archive_notifications(std::slice::from_ref(&event)).await?;
        let pending = database
            .pending_notifications("round", NotificationKind::Diagnostic)
            .await?;
        assert_eq!(
            pending
                .iter()
                .filter(|found| found.record_id() == event.record_id())
                .count(),
            1
        );
        control_proxy("lost_ack").await?;
        let ack = proxy.acknowledge_notifications(&pending).await;
        assert!(
            matches!(ack, Err(DatabaseError::RequestOutcomeUnconfirmed { .. })),
            "{ack:?}"
        );
        control_proxy("normal").await?;
        assert!(
            database
                .pending_notifications("round", NotificationKind::Diagnostic)
                .await?
                .is_empty()
        );
        proxy.acknowledge_notifications(&pending).await?;
        println!(
            "archive_fault={mode} archive_unknown=confirmed ack_unknown=confirmed replay_duplicates=0 elapsed_ms={}",
            started.elapsed().as_millis()
        );
    }
    let mut readonly = ClickHouseDatabase::new(&config, "archive-faults")?;
    readonly.notifications_initialized = database.notifications_initialized.clone();
    readonly.sync_client = readonly.sync_client.with_option("readonly", "1");
    let refusal = readonly.archive_notifications(&[record(20_000)?]).await;
    assert!(
        matches!(&refusal, Err(DatabaseError::ClickHouseError(_))),
        "{refusal:?}"
    );
    assert!(
        database
            .pending_notifications("round", NotificationKind::Diagnostic)
            .await?
            .is_empty()
    );
    println!("readonly_archive=confirmed_refusal network_classification=false");
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated ClickHouse cluster with one replica per shard"]
async fn real_archive_rejects_a_preexisting_physical_table_on_an_unrelated_keeper_path() -> Result<()> {
    let (config, _guard) = isolated_database().await?;
    let cluster = config
        .cluster_name()?
        .ok_or_else(|| DatabaseError::ConfigError("cluster required".into()))?;
    let database = ClickHouseDatabase::new(&config, "foreign")?;
    let table = database.notification_table();
    let local = format!("__catalogue_{table}");
    database
        .sync_client
        .query(&format!(
            "CREATE TABLE {local} ON CLUSTER `{cluster}` ({DEFINITION}) \
         ENGINE = ReplicatedReplacingMergeTree('/foreign/{}/{{shard}}', '{{replica}}', delivery_revision) \
         ORDER BY (round_id, attempt_id, sequence, kind, record_id)",
            config.database
        ))
        .execute()
        .await?;
    let result = database.archive_notifications(&[record(1)?]).await;
    assert!(
        matches!(result, Err(DatabaseError::ConfigError(ref message)) if message.contains("registered replica")),
        "{result:?}"
    );
    let rows = database
        .sync_client
        .query("SELECT count() FROM system.tables WHERE database=currentDatabase() AND name=?")
        .bind(&table)
        .fetch_one::<u64>()
        .await?;
    assert_eq!(rows, 0);
    // 故意建立的外来表由测试数据库守卫回收，作业本身无权清除。
    assert!(matches!(
        database.drop_catalogue_table(&table).await,
        Err(DatabaseError::ConfigError(_))
    ));
    Ok(())
}

#[tokio::test]
#[ignore = "requires explicit isolated ClickHouse service; creates and removes its own database"]
async fn real_archive_reopens_beyond_memory_limit_and_late_inserts_cannot_revoke_acks() -> Result<()> {
    let (config, _guard) = isolated_database().await?;
    let database = ClickHouseDatabase::new(&config, "history-errors")?;
    let records: Vec<_> = (1..=1024).map(record).collect::<Result<_>>()?;
    for batch in records.chunks(MAX_NOTIFICATION_BATCH_RECORDS) {
        database.archive_notifications(batch).await?;
    }
    // 模拟确认丢失后的整批重放，不依赖物理 block 去重窗口来保证逻辑去重。
    database
        .archive_notifications(&records[..MAX_NOTIFICATION_BATCH_RECORDS])
        .await?;
    drop(database);
    let reopened = ClickHouseDatabase::new(&config, "history-errors")?;
    let mut delivered = Vec::new();
    let mut cursor = None;
    loop {
        let pending = reopened
            .pending_notifications_after("round", NotificationKind::Diagnostic, cursor.as_ref())
            .await?;
        if pending.is_empty() {
            break;
        }
        assert!(pending.len() <= MAX_NOTIFICATION_BATCH_RECORDS);
        for record in &pending {
            assert_eq!(
                record.payload_json(),
                records[(record.sequence() - 1) as usize].payload_json()
            );
            delivered.push(record.sequence());
        }
        reopened.acknowledge_notifications(&pending).await?;
        cursor = pending.last().map(NotificationRecord::cursor);
        // 迟到的旧请求只允许重复保存原值，不能让已 ACK 的事件回到待投递状态。
        // 使用不同批次身份，强制产生迟到写入，不能只靠插入去重跳过此断言。
        reopened.archive_notifications(&pending[..1]).await?;
    }
    assert_eq!(delivered, (1..=1024).collect::<Vec<_>>());
    // 未确认旧请求可能稍后才到达，空尾页不能替代整轮的最终待投递检查。
    let late = NotificationRecord::new(
        "round".into(),
        "0-delayed-attempt".into(),
        1,
        NotificationKind::Diagnostic,
        "{\"cause\":\"late original request\"}".into(),
    )?;
    reopened.archive_notifications(std::slice::from_ref(&late)).await?;
    assert!(
        reopened
            .pending_notifications_after("round", NotificationKind::Diagnostic, cursor.as_ref())
            .await?
            .is_empty()
    );
    let late_pending = reopened
        .pending_notifications("round", NotificationKind::Diagnostic)
        .await?;
    assert_eq!(late_pending.len(), 1);
    assert_eq!(late_pending[0].record_id(), late.record_id());
    reopened.acknowledge_notifications(&late_pending).await?;
    assert!(
        reopened
            .pending_notifications("other-round", NotificationKind::Diagnostic)
            .await?
            .is_empty()
    );
    let isolated = ClickHouseDatabase::new(&config, "another-job")?;
    assert!(
        isolated
            .pending_notifications("round", NotificationKind::Diagnostic)
            .await?
            .is_empty()
    );
    let exact = " {\"is_final\": true, \"job_id\": \"example-job\"} \n";
    let final_failure = NotificationRecord::new(
        "round".into(),
        "attempt".into(),
        1025,
        NotificationKind::FinalReport,
        exact.into(),
    )?;
    reopened.archive_notifications(&[final_failure]).await?;
    assert!(
        reopened
            .pending_notifications("round", NotificationKind::Diagnostic)
            .await?
            .is_empty()
    );
    let pending = reopened
        .pending_notifications("round", NotificationKind::FinalReport)
        .await?;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].payload_json(), exact);
    let report = reopened.final_report("round", "attempt", 1025).await?.unwrap();
    assert!(!report.is_delivered());
    reopened
        .acknowledge_notifications(std::slice::from_ref(&report))
        .await?;
    assert!(
        reopened
            .pending_notifications("round", NotificationKind::FinalReport)
            .await?
            .is_empty()
    );
    let saved = reopened.final_report("round", "attempt", 1025).await?.unwrap();
    assert!(saved.is_delivered());
    assert_eq!(saved.record_id(), report.record_id());
    assert_eq!(saved.payload_json(), exact);
    let client = base_client(&config)?;
    let table = reopened.notification_table();
    let (events, acked): (u64, u64) = client
        .query(&format!(
            "SELECT count(), countIf(delivery_revision=1) FROM {table} FINAL WHERE kind=1"
        ))
        .fetch_one()
        .await?;
    assert_eq!((events, acked), (1025, 1025));
    let raw: String = client
        .query(&format!("SELECT payload_json FROM {table} FINAL WHERE kind=2"))
        .fetch_one()
        .await?;
    assert_eq!(raw, exact);
    println!("durable_errors=1024 replay_duplicates=0 late_insert_ack_regressions=0 exact_final_payload=verified");
    Ok(())
}

#[tokio::test]
async fn degraded_catalogue_reuses_only_complete_matching_routes() -> Result<()> {
    for (covered, physical, routes, wrong, ready) in [
        (1u8, 4u64, 4u64, 0u64, true),
        (0, 4, 4, 0, false),
        (1, 3, 4, 0, false),
        (1, 4, 3, 0, false),
        (1, 4, 4, 1, false),
    ] {
        let mock = Mock::new();
        let database = mocked_catalogue(&mock, Some("clickhouse".into()))?;
        mock.add(handlers::provide([(1u8, 0u64)]));
        mock.add(handlers::provide([0u64]));
        mock.add(handlers::provide([(
            covered,
            6u64,
            4u64,
            physical,
            routes,
            wrong,
            archive_id(&database),
        )]));
        // 没有为 CREATE 安装 handler，缺表时不能向只有部分响应的集群补建永久表。
        let result = database.ensure_notification_archive().await;
        if ready {
            result?;
        } else if covered == 1 && wrong == 0 {
            assert!(matches!(result, Err(DatabaseError::ClusterTableIncomplete { .. })));
        } else if wrong > 0 {
            assert!(matches!(result, Err(DatabaseError::ConfigError(_))));
        } else {
            assert!(matches!(result, Err(DatabaseError::ClusterProbeIncomplete)));
        }
    }
    Ok(())
}

#[tokio::test]
async fn permanent_drop_refuses_partial_membership_before_any_ddl() -> Result<()> {
    for copy in [true, false] {
        let mock = Mock::new();
        let database = mocked_catalogue(&mock, Some("cluster".into()))?;
        mock.add(handlers::provide([(1u8, 6u64, 4u64, 0u64, 0u64, 0u64, String::new())]));
        assert!(matches!(
            database.clear_task_catalogue(copy).await,
            Err(DatabaseError::ClusterMembersMissing)
        ));
    }
    Ok(())
}

#[tokio::test]
async fn permanent_drop_rechecks_members_before_physical_table() -> Result<()> {
    let mock = Mock::new();
    let database = mocked_catalogue(&mock, Some("cluster".into()))?;
    mock.add(handlers::provide([(1u8, 1u8)]));
    let first = mock.add(handlers::record_ddl());
    mock.add(handlers::provide([(1u8, 0u8)]));
    assert!(matches!(
        database.drop_catalogue_table("state").await,
        Err(DatabaseError::ClusterMembersMissing)
    ));
    assert!(first.query().await.contains("DROP TABLE IF EXISTS"));
    Ok(())
}

#[tokio::test]
#[ignore = "仅供 tests/lab/clickhouse_degraded_local.py 的六实例回环集群调用"]
async fn isolated_membership_and_catalogue_drop() -> Result<()> {
    let database = env::var("LAB_CH_DATABASE").unwrap();
    assert!(
        database.starts_with("isolated_")
            && database.len() == 41
            && database[9..].bytes().all(|b| b.is_ascii_hexdigit())
    );
    let config = ClickHouseConfig {
        path_shard_dsns: None,
        mode: ClickHouseMode::Cluster,
        cluster: Some("notification_cluster".into()),
        dsn: "http://127.0.0.1:28123".into(),
        database,
        username: "default".into(),
        password: None,
        dial_timeout: 1,
        read_timeout: 8,
    };
    let mut db = ClickHouseDatabase::new(&config, "probe")?;
    let task = TaskData::new(&config, "probe")?;
    match env::var("LAB_CH_STAGE").unwrap().as_str() {
        "ownership" => {
            let owner = ClickHouseDatabase::new(&config, "a-b")?;
            let other = ClickHouseDatabase::new(&config, "a_b")?;
            owner.ensure_notification_archive().await?;
            owner.create_copy_runs_table().await?;
            owner.create_scan_state_table().await?;
            for table in [
                owner.notification_table(),
                owner.copy_runs_table(),
                get_scan_state_table_name("a-b"),
            ] {
                db.sync_client
                    .query(&format!("DROP TABLE {table} ON CLUSTER notification_cluster SYNC"))
                    .execute()
                    .await?;
            }
            assert!(matches!(
                other.ensure_notification_archive().await,
                Err(DatabaseError::ConfigError(_))
            ));
            assert!(matches!(
                other.create_copy_runs_table().await,
                Err(DatabaseError::ConfigError(_))
            ));
            assert!(matches!(
                other.create_scan_state_table().await,
                Err(DatabaseError::ConfigError(_))
            ));
            assert!(matches!(
                other.clear_task_catalogue(false).await,
                Err(DatabaseError::ConfigError(_))
            ));
            let retry = ClickHouseDatabase::new(&config, "a-b")?;
            retry.ensure_notification_archive().await?;
            retry.create_copy_runs_table().await?;
            retry.create_scan_state_table().await?;
            retry.clear_task_catalogue(true).await?;
        }
        "job_literals" => {
            for name in ["H`I", "F\tG", "G\nH", "L\rM", "D'E", "A\\B", "a?b", "空 格"] {
                for _ in 0..2 {
                    ClickHouseDatabase::new(&config, name)?
                        .ensure_notification_archive()
                        .await?;
                }
                let collision = ClickHouseDatabase::new(&config, &utils::sanitize_job_id(name))?;
                assert!(matches!(
                    collision.ensure_notification_archive().await,
                    Err(DatabaseError::ConfigError(_))
                ));
                let original = ClickHouseDatabase::new(&config, name)?;
                original.clear_task_catalogue(false).await?;
            }
        }
        "healthy" => {
            db.ping().await?;
            db.ensure_notification_archive().await?;
            db.create_scan_base_table().await?;
        }
        "foreign" => {
            let result = db.ensure_notification_archive().await;
            assert!(matches!(result, Err(DatabaseError::ConfigError(_))), "{result:?}");
        }
        "pending" => {
            let result = db.ensure_notification_archive().await;
            assert!(
                matches!(result, Err(DatabaseError::CatalogueDdlPending { .. })),
                "{result:?}"
            );
        }
        "archive" => db.ensure_notification_archive().await?,
        "interrupted" => {
            assert!(matches!(
                db.create_scan_base_table().await,
                Err(DatabaseError::ClusterTableIncomplete { .. })
            ));
            for _ in 0..2 {
                db.drop_table_by_name("base_probe").await?;
            }
            db.create_scan_base_table().await?;
            db.create_scan_temporary_table().await?;
            let exclude = format!("exclude_{}", Uuid::new_v4().simple());
            db.create_catalogue_exclusions(&exclude).await?;
            std::fs::write("temporary-ready", "").unwrap();
            let mut signal = String::new();
            std::io::stdin().read_line(&mut signal).unwrap();
            assert_eq!(signal.trim(), "offline");
            db.drop_scan_temporary_table().await?;
            db.drop_scan_temporary_table().await?;
            db.drop_temporary(&exclude).await?;
        }
        "offline" => {
            db.ping().await?;
            db.ensure_notification_archive().await?;
            db.archive_notifications(&[record(1)?]).await?;
            for scope in [Cleanup::Scan, Cleanup::Sync, Cleanup::IntegrityCheck] {
                let result = task.clear(scope).await;
                assert!(
                    matches!(result, Err(DatabaseError::ClusterMembersMissing)),
                    "{result:?}"
                );
            }
            assert!(matches!(
                db.clear_task_catalogue(false).await,
                Err(DatabaseError::ClusterMembersMissing)
            ));
        }
        "restored" => {
            task.clear(Cleanup::Sync).await?;
        }
        "initialize_scan" => {
            ScanStore::new(&config, "probe")?.load_resume_state().await?;
        }
        stage @ ("capture" | "own_queue" | "missing") => {
            let result = ScanStore::new(&config, "probe")?.capture_scan_baseline().await;
            match stage {
                "capture" => {
                    result?;
                }
                "own_queue" => assert!(
                    matches!(&result, Err(DatabaseError::ReplicaNotReady {table}) if table=="base_local"),
                    "{result:?}"
                ),
                _ => assert!(
                    matches!(&result, Err(DatabaseError::ClusterTableIncomplete {table}) if table=="base_local"),
                    "{result:?}"
                ),
            }
        }
        "minority" => {
            assert!(matches!(db.ping().await, Err(DatabaseError::ClusterProbeIncomplete)));
            assert!(matches!(
                task.clear(Cleanup::Sync).await,
                Err(DatabaseError::ClusterProbeIncomplete)
            ));
        }
        stage => panic!("unknown stage {stage}"),
    }
    Ok(())
}

#[tokio::test]
async fn incomplete_catalogue_cannot_republish_rows_left_by_interrupted_drop() -> Result<()> {
    let mock = Mock::new();
    let database = mocked_catalogue(&mock, Some("cluster".into()))?;
    mock.add(handlers::provide([(1u8, 0u64)]));
    mock.add(handlers::provide([0u64]));
    provide_archive(&mock, &database, 0);
    mock.add(handlers::provide([(1u8, 1u8, 1u64)]));
    let result = database.ensure_notification_archive().await;
    assert!(
        matches!(result, Err(DatabaseError::ClusterTableIncomplete { .. })),
        "{result:?}"
    );
    Ok(())
}

#[tokio::test]
async fn interrupted_create_retries_only_proven_empty_and_reconstructible_layouts() -> Result<()> {
    for (physical, routes, stable, can_finish) in [
        (0u64, 1u64, true, false),
        (5, 0, false, false),
        (5, 1, true, false),
        (5, 0, true, true),
        (6, 0, false, true),
        (6, 5, true, true),
    ] {
        let mock = Mock::new();
        let database = mocked_catalogue(&mock, Some("cluster".into()))?;
        mock.add(handlers::provide([(1u8, 0u64)]));
        mock.add(handlers::provide([0u64]));
        let id = if stable {
            archive_id(&database)
        } else {
            let name = get_scan_state_table_name(&database.job_id);
            format!(
                "{}-{}",
                database.catalogue_cluster.as_ref().unwrap().owner_id(&name),
                Uuid::new_v4().simple()
            )
        };
        mock.add(handlers::provide([(
            1u8,
            6u64,
            6u64,
            physical,
            routes,
            0u64,
            id.clone(),
        )]));
        if can_finish {
            mock.add(handlers::provide([(1u8, 1u8, 0u64)]));
            mock.add(handlers::record_ddl());
            mock.add(handlers::provide([(1u8, 6u64, 6u64, 6u64, routes, 0u64, id)]));
            mock.add(handlers::record_ddl());
        }
        let result = if stable {
            database.ensure_notification_archive().await
        } else {
            database.create_scan_state_table().await
        };
        if can_finish {
            result?;
        } else {
            assert!(matches!(result, Err(DatabaseError::ClusterTableIncomplete { .. })));
        }
    }
    Ok(())
}

#[tokio::test]
async fn physical_ownership_must_survive_route_removal() -> Result<()> {
    // cluster 下 notifications_notification_test 的旧表路径只包含集群和表名。
    let unowned = "1baca08b0f969de7ed3b5d67ec6c98e2fb93803368124cbb985fb42d021be989";
    for stable in [true, false] {
        for (live, routes) in [(6u64, 6u64), (6, 1), (6, 0), (4, 4)] {
            let mock = Mock::new();
            let db = mocked_catalogue(&mock, Some("cluster".into()))?;
            let (table, id) = if stable {
                (db.notification_table(), unowned.to_owned())
            } else {
                (
                    get_scan_state_table_name(&db.job_id),
                    Uuid::new_v4().simple().to_string(),
                )
            };
            let layout = (1u8, 6u64, live, live, routes, 0u64, id);
            mock.add(handlers::provide([(1u8, 0u64)]));
            mock.add(handlers::provide([0u64]));
            mock.add(handlers::provide([layout.clone()]));
            let result = if stable {
                db.ensure_notification_archive().await
            } else {
                db.create_scan_state_table().await
            };
            assert!(matches!(result, Err(DatabaseError::ConfigError(_))));
            if live == 6 {
                for _ in 0..2 {
                    mock.add(handlers::provide([layout.clone()]));
                    assert!(matches!(
                        db.drop_catalogue_table(&table).await,
                        Err(DatabaseError::ConfigError(_))
                    ));
                }
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn concurrent_physical_create_must_prove_ownership_before_publishing() -> Result<()> {
    let mock = Mock::new();
    let database = mocked_catalogue(&mock, Some("cluster".into()))?;
    for (live, id) in [
        (6u64, "a".repeat(64)),
        (4, archive_id(&database)),
        (6, archive_id(&database)),
    ] {
        mock.add(handlers::provide([(1u8, 0u64)]));
        mock.add(handlers::provide([0u64]));
        let owner = archive_id(&database);
        mock.add(handlers::provide([(1u8, 6u64, 6u64, 1u64, 0u64, 0u64, owner)]));
        mock.add(handlers::provide([(1u8, 1u8, 0u64)]));
        let create = mock.add(handlers::record_ddl());
        mock.add(handlers::provide([(1u8, 6u64, live, live, 0u64, 0u64, id.clone())]));
        if live < 6 {
            assert!(matches!(
                database.ensure_notification_archive().await,
                Err(DatabaseError::ClusterTableIncomplete { .. })
            ));
        } else if id != archive_id(&database) {
            assert!(matches!(
                database.ensure_notification_archive().await,
                Err(DatabaseError::ConfigError(_))
            ));
        } else {
            let route = mock.add(handlers::record_ddl());
            database.ensure_notification_archive().await?;
            assert!(route.query().await.contains("Distributed("));
        }
        assert!(create.query().await.contains("IF NOT EXISTS"));
    }
    Ok(())
}

#[tokio::test]
async fn partial_create_losing_a_member_does_not_cache_readiness() -> Result<()> {
    let mock = Mock::new();
    let database = mocked_catalogue(&mock, Some("cluster".into()))?;
    mock.add(handlers::provide([(1u8, 0u64)]));
    mock.add(handlers::provide([0u64]));
    provide_archive(&mock, &database, 0);
    mock.add(handlers::provide([(1u8, 0u8, 0u64)]));
    assert!(matches!(
        database.ensure_notification_archive().await,
        Err(DatabaseError::ClusterMembersMissing)
    ));
    mock.add(handlers::provide([(1u8, 0u64)]));
    mock.add(handlers::provide([0u64]));
    provide_archive(&mock, &database, 6);
    tokio::try_join!(
        database.ensure_notification_archive(),
        database.ensure_notification_archive()
    )?;
    Ok(())
}

#[tokio::test]
async fn reusable_resume_batch_never_gets_uuid_cleanup_privileges() -> Result<()> {
    let mock = Mock::new();
    let mut database = mocked_catalogue(&mock, Some("cluster".into()))?;
    mock.add(handlers::record_ddl());
    mock.add(handlers::record_ddl());
    database.begin_resume_batch().await?;
    mock.add(handlers::provide([(1u8, 0u8)]));
    let result = database.drop_scan_temporary_table().await;
    assert!(
        matches!(result, Err(DatabaseError::ClusterMembersMissing)),
        "{result:?}"
    );
    assert!(database.scan_temp_table_name.is_some());
    Ok(())
}

#[tokio::test]
async fn only_workers_in_the_same_execution_share_a_live_archive() -> Result<()> {
    let mock = Mock::new();
    let db = mocked_catalogue(&mock, Some("cluster".into()))?;
    mock.add(handlers::provide([(1u8, 0u64)]));
    mock.add(handlers::provide([0u64]));
    provide_archive(&mock, &db, 6);
    db.ensure_notification_archive().await?;
    let worker = db.clone();
    worker.ensure_notification_archive().await?;
    mock.add(handlers::provide([(1u8, 0u64)]));
    mock.add(handlers::provide([1u64]));
    assert!(matches!(
        db.new_execution_scope().ensure_notification_archive().await,
        Err(DatabaseError::CatalogueDdlPending { .. })
    ));
    provide_archive(&mock, &db, 6);
    mock.add(handlers::provide([(1u8, 1u8)]));
    mock.add(handlers::record_ddl());
    mock.add(handlers::provide([(1u8, 0u8)]));
    assert!(matches!(
        db.drop_catalogue_table(&db.notification_table()).await,
        Err(DatabaseError::ClusterMembersMissing)
    ));
    mock.add(handlers::provide([(1u8, 0u64)]));
    mock.add(handlers::provide([1u64]));
    assert!(matches!(
        worker.ensure_notification_archive().await,
        Err(DatabaseError::CatalogueDdlPending { .. })
    ));
    Ok(())
}

#[tokio::test]
async fn a_pending_submitter_blocks_reuse_before_the_ddl_queue_is_read() -> Result<()> {
    let mock = Mock::new();
    let db = mocked_catalogue(&mock, Some("cluster".into()))?;
    let first = mock.add(handlers::record_ddl());
    assert!(db.ensure_notification_archive().await.is_err());
    let query = first.query().await;
    assert!(query.contains("system.processes"), "{query}");
    let mock = Mock::new();
    let db = mocked_catalogue(&mock, Some("cluster".into()))?;
    mock.add(handlers::provide([(1u8, 1u64)]));
    let result = db.ensure_notification_archive().await;
    assert!(
        matches!(result, Err(DatabaseError::CatalogueDdlPending { .. })),
        "{result:?}"
    );
    Ok(())
}
