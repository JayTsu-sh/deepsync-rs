#![allow(clippy::unwrap_used, clippy::expect_used)]
use super::super::callback_state::CallbackState;
use super::super::callback_state::errors;
use super::super::{FullStats, ProgressBar, StatsKind};
use super::*;
use crate::config::JobType;
use clickhouse::Client as DatabaseClient;
use data_mover::model::StoragePath;
use db::ClickHouseConfig;
use std::time::SystemTime;
use std::{env, thread};
#[cfg(target_os = "linux")]
use std::{fs, process::Command};
use task_model::diagnostics::{CallbackAck, DiagnosticBatch};
use task_model::report::ProgressReport;
use task_model::{ErrorEvent, StorageEntryMessage, TargetRetention, TargetRetentionReason};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    runtime::Builder,
    sync::{Notify, mpsc},
    task::JoinHandle,
};
use utils::app_config::ClickHouseMode;
use uuid::Uuid;

#[tokio::test]
async fn http_2xx_clears_only_current_details_and_keeps_cumulative_errors_without_ack_body() {
    let server = server(vec![Reply::NoContent, Reply::Accepted, Reply::WrongAck]).await;
    let consumer = consumer(&server.endpoint);
    {
        let mut state = consumer.lock().await;
        let batch = state.callback.outbox.prepare_batch().unwrap();
        state.callback.outbox.ack(&batch.batch_id);
    }
    let client = StatisticConsumer::build_callback_client(&server.endpoint).unwrap();
    for index in 1..=3 {
        consumer.lock().await.update_statistics(&StorageEntryMessage::Error {
            event: ErrorEvent::Copy,
            path: format!("file-{index}").into(),
            entry: None,
            reason: format!("failure-{index}"),
        });
        assert!(
            StatisticConsumer::post_callback(&consumer, &client, &server.endpoint, false)
                .await
                .is_some()
        );
        let mut state = consumer.lock().await;
        assert!(state.callback.outbox.prepare_batch().is_none());
        assert_eq!(errors(&state.stats).total(), index);
    }
    StatisticConsumer::send_final_callback(&consumer, Some(&client)).await;
    let bodies = server.bodies.lock().await;
    assert_eq!(bodies.len(), 4);
    let summary: ProgressReport = serde_json::from_str(&bodies[3]).unwrap();
    assert!(summary.is_final && summary.diagnostics_complete && summary.diagnostics.is_none());
    for (index, raw) in bodies[..3].iter().enumerate() {
        let report: ProgressReport = serde_json::from_str(raw).unwrap();
        let events = report.diagnostics.unwrap().events;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].message, format!("failure-{}", index + 1));
    }
}

#[derive(Clone)]
pub(crate) enum Reply {
    Wait(Arc<Notify>),
    Disconnect,
    Refuse,
    WrongAck,
    Redirect,
    NoContent,
    Accepted,
    Ack,
    Stall,
}

pub(crate) struct Server {
    received: Arc<Notify>,
    pub(crate) endpoint: CallbackEndpoint,
    pub(crate) bodies: Arc<Mutex<Vec<String>>>,
    pub(crate) received_at: Arc<Mutex<Vec<SystemTime>>>,
    handle: JoinHandle<()>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

async fn body(stream: &mut TcpStream) -> Option<String> {
    let mut bytes = Vec::new();
    loop {
        let mut chunk = [0; 4096];
        let count = stream.read(&mut chunk).await.unwrap();
        if count == 0 {
            return None;
        }
        bytes.extend_from_slice(&chunk[..count]);
        if let Some(end) = bytes.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
            let header = String::from_utf8_lossy(&bytes[..end]);
            let length = header
                .lines()
                .find_map(|line| {
                    line.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .map(|value| value.trim().parse::<usize>().unwrap())
                })
                .unwrap();
            if bytes.len() >= end + 4 + length {
                return Some(String::from_utf8(bytes[end + 4..end + 4 + length].to_vec()).unwrap());
            }
        }
    }
}

pub(crate) async fn server(mut replies: Vec<Reply>) -> Server {
    if replies
        .last()
        .is_some_and(|reply| matches!(reply, Reply::Ack | Reply::WrongAck | Reply::NoContent | Reply::Accepted))
    {
        replies.extend([Reply::Ack, Reply::Ack]);
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = CallbackEndpoint::parse(&format!(
        "http://user-canary:secret-canary@{}/private?token=token-canary",
        listener.local_addr().unwrap()
    ))
    .unwrap();
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let recorded = bodies.clone();
    let received = Arc::new(Notify::new());
    let arrival = received.clone();
    let received_at = Arc::new(Mutex::new(Vec::new()));
    let timestamps = Arc::clone(&received_at);
    let handle = tokio::spawn(async move {
        // 每个连接独立处理，静默连接不能阻塞后续重试的 accept。
        let mut connections = Vec::new();
        for reply in replies {
            // 周期回调取消时可能留下尚未发出请求的连接。
            let (mut stream, raw) = loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                if let Some(raw) = body(&mut stream).await {
                    break (stream, raw);
                }
            };
            timestamps.lock().await.push(SystemTime::now());
            let report: ProgressReport = serde_json::from_str(&raw).unwrap();
            recorded.lock().await.push(raw);
            arrival.notify_one();
            if matches!(reply, Reply::Disconnect) {
                continue;
            }
            connections.push(tokio::spawn(async move {
                if let Reply::Wait(release) = &reply {
                    release.notified().await;
                }
                if matches!(reply, Reply::Stall) {
                    let mut buffer = [0; 1];
                    let _ = stream.read(&mut buffer).await;
                    return;
                }
                let batch = report.diagnostics.map(|batch| batch.batch_id);
                let batch_id = if matches!(reply, Reply::WrongAck) { Some("wrong".into()) } else { batch };
                let raw = match reply {
                    Reply::NoContent => String::new(),
                    Reply::Accepted => "not-json".into(),
                    _ => serde_json::to_string(&CallbackAck { batch_id }).unwrap(),
                };
                let status = match reply { Reply::Refuse => "500 Internal Server Error", Reply::Redirect => "302 Found", Reply::NoContent => "204 No Content", Reply::Accepted => "202 Accepted", _ => "200 OK" };
                let location = if matches!(reply, Reply::Redirect) { "Location: /redirected\r\n" } else { "" };
                let response = format!("HTTP/1.1 {status}\r\n{location}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{raw}", raw.len());
                let _ = stream.write_all(response.as_bytes()).await;
            }));
        }
        for connection in connections {
            connection.await.unwrap();
        }
    });
    Server {
        received,
        endpoint,
        bodies,
        received_at,
        handle,
    }
}

pub(crate) fn consumer(endpoint: &CallbackEndpoint) -> Arc<Mutex<StatisticConsumer>> {
    let mut callback = CallbackState::default();
    callback.outbox.enqueue(
        "copy",
        "copy_version_failed",
        "version=v7 HTTP=403 code=AccessDenied",
        Some("payload"),
    );
    Arc::new(Mutex::new(StatisticConsumer {
        stats: StatsKind::Full(FullStats::new(
            JobType::Copy,
            "callback-final".into(),
            String::new(),
            String::new(),
        )),
        progress_bar: ProgressBar::new(),
        callback_url: Some(endpoint.clone()),
        generation_commit_result: None,
        migration: None,
        scan_snapshot: None,
        callback,
        pb_handle: None,
    }))
}

#[tokio::test]
#[cfg(target_os = "linux")]
// fork 到 exec 之间可能短暂继承其他线程持有的作业锁。
#[serial_test::serial(job_lease_fork)]
async fn callback_client_initialization_failure_keeps_diagnostics_pending() {
    // 仅在子进程中清空系统根证书来源，避免影响并行测试的 HTTP 客户端。
    const CHILD: &str = "DEEPSYNC_TEST_EMPTY_ROOTS";
    if env::var_os(CHILD).is_none() {
        let empty = tempfile::tempdir().unwrap();
        let output = Command::new(env::current_exe().unwrap())
            .arg("callback_client_initialization_failure_keeps_diagnostics_pending")
            .env(CHILD, "1")
            .env("SSL_CERT_FILE", "/dev/null")
            .env("SSL_CERT_DIR", empty.path())
            .output()
            .unwrap();
        let log = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success() && log.contains("1 passed"), "{log}");
        return;
    }
    let server = server(vec![Reply::NoContent]).await;
    let consumer = consumer(&server.endpoint);
    let guard = StatisticConsumer::begin(consumer.clone()).await;
    assert!(guard.is_none());
    StatisticConsumer::end_with_database(consumer.clone(), guard, None, true).await;
    assert!(server.bodies.lock().await.is_empty());
    let mut state = consumer.lock().await;
    assert!(state.pb_handle.is_none());
    assert!(state.callback.outbox.prepare_batch().is_some());
}

#[tokio::test]
async fn shutdown_accepts_inflight_progress_before_sending_the_final_summary() {
    let release = Arc::new(Notify::new());
    let server = server(vec![Reply::Wait(release.clone()), Reply::NoContent]).await;
    let consumer = consumer(&server.endpoint);
    let guard = StatisticConsumer::begin(consumer.clone()).await;
    timeout(Duration::from_secs(2), server.received.notified())
        .await
        .unwrap();

    // 先轮询收尾，再允许服务端响应已收到的周期请求。
    tokio::join!(biased;
        StatisticConsumer::end_with_database(consumer, guard, None, false),
        async { release.notify_one() }
    );
    let bodies = server.bodies.lock().await;
    assert_eq!(bodies.len(), 2);
    let progress: ProgressReport = serde_json::from_str(&bodies[0]).unwrap();
    let summary: ProgressReport = serde_json::from_str(&bodies[1]).unwrap();
    assert!(!progress.is_final && progress.diagnostics.is_some());
    assert!(summary.is_final && summary.diagnostics_complete && summary.diagnostics.is_none());
}

#[tokio::test]
async fn cancelled_shutdown_replays_only_unconfirmed_progress_with_the_same_identity() {
    let server = server(vec![Reply::Stall, Reply::NoContent, Reply::NoContent]).await;
    let consumer = consumer(&server.endpoint);
    let guard = StatisticConsumer::begin(consumer.clone()).await;
    timeout(Duration::from_secs(2), server.received.notified())
        .await
        .unwrap();

    // 首次请求不返回响应。收尾不能等满客户端的两秒超时，也不能假定已送达。
    timeout(
        Duration::from_secs(1),
        StatisticConsumer::end_with_database(consumer, guard, None, true),
    )
    .await
    .unwrap();
    let bodies = server.bodies.lock().await;
    assert_eq!(bodies.len(), 3);
    let progress: ProgressReport = serde_json::from_str(&bodies[0]).unwrap();
    let replay: ProgressReport = serde_json::from_str(&bodies[1]).unwrap();
    let summary: ProgressReport = serde_json::from_str(&bodies[2]).unwrap();
    assert!(!progress.is_final && progress.diagnostics.is_some());
    assert!(replay.is_final && !replay.diagnostics_complete);
    assert_eq!(progress.diagnostics, replay.diagnostics);
    assert!(summary.is_final && summary.diagnostics_complete && summary.diagnostics.is_none());
}

#[tokio::test]
async fn final_retries_same_bytes_across_disconnect_refusal_redirect_then_success() {
    let server = server(vec![
        Reply::Disconnect,
        Reply::Refuse,
        Reply::Redirect,
        Reply::NoContent,
    ])
    .await;
    let consumer = consumer(&server.endpoint);
    let original = consumer.lock().await.callback.outbox.prepare_batch().unwrap();
    let client = StatisticConsumer::build_callback_client(&server.endpoint).unwrap();
    send_final(
        &consumer,
        Some(&client),
        Some(&server.endpoint),
        None,
        Duration::from_secs(2),
        Duration::from_secs(1),
    )
    .await;
    let bodies = server.bodies.lock().await;
    assert_eq!(bodies.len(), 5);
    assert!(bodies[..4].iter().all(|body| body == &bodies[0]));
    let summary: ProgressReport = serde_json::from_str(&bodies[4]).unwrap();
    assert!(summary.is_final && summary.diagnostics_complete && summary.diagnostics.is_none());
    let report: ProgressReport = serde_json::from_str(&bodies[0]).unwrap();
    assert!(report.is_final);
    assert_eq!(report.diagnostics, Some(original));
    assert!(consumer.lock().await.callback.outbox.prepare_batch().is_none());
    assert_eq!(consumer.lock().await.callback.identity.sequence, 2);
}

#[tokio::test]
async fn stalled_requests_have_four_bounded_attempts_and_leave_errors_unacknowledged() {
    let server = server(vec![Reply::Stall; 4]).await;
    let consumer = consumer(&server.endpoint);
    let client = StatisticConsumer::build_callback_client(&server.endpoint).unwrap();
    let started = Instant::now();
    send_final(
        &consumer,
        Some(&client),
        Some(&server.endpoint),
        None,
        Duration::from_millis(500),
        Duration::from_millis(500),
    )
    .await;
    assert!(started.elapsed() < Duration::from_secs(1));
    let bodies = server.bodies.lock().await;
    assert_eq!(bodies.len(), 4);
    assert!(bodies.iter().all(|body| body == &bodies[0]));
    assert!(consumer.lock().await.callback.outbox.prepare_batch().is_some());
}

#[tokio::test]
async fn stalled_cluster_initialization_is_bounded_once_and_keeps_http_diagnostics() {
    for (cancelled, restored, failed) in [
        (true, false, false),
        (false, false, false),
        (true, true, false),
        (false, true, false),
        (true, true, true),
        (true, false, true),
    ] {
        let limit_ms = if cancelled { 500 } else { 1000 };
        // 仅监听，不回任何元数据响应。客户端读超时长于预期的初始化时限。
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = ClickHouseConfig {
            dsn: format!("http://{}", listener.local_addr().unwrap()),
            mode: ClickHouseMode::Cluster,
            cluster: Some("notification_cluster".into()),
            database: "test_archive".into(),
            username: "default".into(),
            password: None,
            path_shard_dsns: None,
            dial_timeout: 1,
            read_timeout: 10,
        };
        let database = ClickHouseDatabase::new(&config, "callback-final").unwrap();
        let server = server(vec![Reply::Ack]).await;
        let consumer = consumer(&server.endpoint);
        if restored {
            // 已获 HTTP 2xx，数据库回执仍待确认。冷启动收尾不得重发原明细。
            let mut state = consumer.lock().await;
            state.callback.journal.database = Some(database.clone());
            let prepared = PreparedCallback::new(&mut state, false).unwrap();
            drop(state);
            prepared.received(&consumer).await;
            let mut state = consumer.lock().await;
            let saved = serde_json::to_string(&state.callback).unwrap();
            state.callback = CallbackState::with_database(Some(database.new_execution_scope()));
            state
                .callback
                .restore_checkpoint(serde_json::from_str(&saved).unwrap())
                .unwrap();
            assert_eq!(state.callback.pending_acknowledgements.len(), 1);
        }
        if failed {
            if !restored {
                // 已尝试归档但响应丢失。后续 HTTP 成功只确认原记录，不为本地错误伪造回执。
                let mut state = consumer.lock().await;
                state.callback.unconfirmed_archive = journal::records(&state.callback.outbox.archive_prefix()).unwrap();
            }
            StatisticConsumer::diagnostic_failure(&consumer, DatabaseError::ClusterMembersMissing.into()).await;
        }
        let started = Instant::now();
        let limit = Duration::from_millis(limit_ms);
        timeout(
            limit + Duration::from_secs(1),
            StatisticConsumer::end_with_database(consumer.clone(), None, Some(&database), cancelled),
        )
        .await
        .unwrap();
        assert!(started.elapsed() >= limit);
        let _first = timeout(Duration::from_millis(100), listener.accept())
            .await
            .unwrap()
            .unwrap();
        assert!(timeout(Duration::from_millis(50), listener.accept()).await.is_err());
        let bodies = server.bodies.lock().await;
        assert_eq!(bodies.len(), 2);
        assert_eq!(bodies.iter().any(|body| body.contains("AccessDenied")), !restored);
        assert_eq!(
            consumer.lock().await.callback.pending_acknowledgements.len(),
            usize::from(restored || failed)
        );
        if failed && !restored {
            let state = consumer.lock().await;
            assert_eq!(
                state.callback.pending_acknowledgements[0].record_id(),
                state.callback.unconfirmed_archive[0].record_id()
            );
        }
        let reports: Vec<ProgressReport> = bodies.iter().map(|body| serde_json::from_str(body).unwrap()).collect();
        assert!(
            reports
                .iter()
                .all(|r| r.is_final && !r.diagnostics_complete && r.task_error_count == 1)
        );
        assert_eq!(
            bodies
                .iter()
                .filter(|body| body.contains("journal_unavailable"))
                .count(),
            1
        );
    }
}

pub(crate) struct LiveDatabase {
    pub(crate) config: ClickHouseConfig,
}
impl Drop for LiveDatabase {
    fn drop(&mut self) {
        let config = self.config.clone();
        thread::spawn(move || {
            Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let mut client = DatabaseClient::default()
                        .with_url(&config.dsn)
                        .with_user(&config.username);
                    if let Some(password) = &config.password {
                        client = client.with_password(password);
                    }
                    let cluster = config
                        .cluster_name()
                        .unwrap()
                        .map(|name| format!(" ON CLUSTER `{name}`"))
                        .unwrap_or_default();
                    timeout(
                        Duration::from_secs(5),
                        client
                            .query(&format!("DROP DATABASE {}{cluster} SYNC", config.database))
                            .execute(),
                    )
                    .await
                    .unwrap()
                    .unwrap();
                });
        })
        .join()
        .unwrap();
    }
}

pub(crate) async fn live_database() -> LiveDatabase {
    let cluster = env::var("LAB_NOTIFICATION_CLICKHOUSE_CLUSTER").ok();
    let mut config = ClickHouseConfig {
        path_shard_dsns: None,
        dsn: env::var("LAB_NOTIFICATION_CLICKHOUSE_DSN").expect("explicit isolated service required"),
        mode: if cluster.is_some() {
            ClickHouseMode::Cluster
        } else {
            ClickHouseMode::Single
        },
        cluster,
        database: format!("ts_callback_{}", Uuid::new_v4().simple()),
        username: env::var("LAB_NOTIFICATION_CLICKHOUSE_USER").unwrap_or_else(|_| "default".into()),
        password: env::var("LAB_NOTIFICATION_CLICKHOUSE_PASSWORD").ok(),
        dial_timeout: 1,
        read_timeout: 1,
    };
    let mut client = DatabaseClient::default()
        .with_url(&config.dsn)
        .with_user(&config.username);
    if let Some(password) = &config.password {
        client = client.with_password(password);
    }
    let cluster = config
        .cluster_name()
        .unwrap()
        .map(|name| format!(" ON CLUSTER `{name}`"))
        .unwrap_or_default();
    client
        .query(&format!("CREATE DATABASE {}{cluster}", config.database))
        .execute()
        .await
        .unwrap();
    // 仅归档写入走受控代理，最终事实查询绕过代理核验真实结果。
    config.dsn = format!("http://{}", env::var("LAB_NOTIFICATION_PROXY_ADDR").unwrap());
    LiveDatabase { config }
}

pub(crate) async fn fault(mode: &str) {
    let address = env::var("LAB_NOTIFICATION_PROXY_ADDR").unwrap();
    let mut stream = TcpStream::connect(&address).await.unwrap();
    stream
        .write_all(format!("GET /control?mode={mode} HTTP/1.0\r\nHost: {address}\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    assert!(raw.starts_with(b"HTTP/1.0 200"));
}

#[tokio::test]
#[ignore = "explicit isolated ClickHouse single/cluster service and fault proxy required"]
async fn real_final_delivery_archives_exact_payload_without_delivery_error_or_duplicate_counting() {
    let live = live_database().await;
    let database = ClickHouseDatabase::new(&live.config, "callback-final").unwrap();
    for (mode, replies, should_archive, delivered) in [
        (
            "normal",
            vec![Reply::Disconnect, Reply::Refuse, Reply::Redirect, Reply::NoContent],
            true,
            true,
        ),
        ("normal", vec![Reply::Refuse; 4], true, false),
        ("lost_ack", vec![Reply::Disconnect; 4], true, false),
        ("normal", vec![Reply::Stall; 4], true, false),
        ("disconnect", vec![Reply::Refuse; 4], true, false),
        ("stall", vec![Reply::Refuse; 4], true, false),
        ("disconnect", vec![Reply::Ack], true, true),
        ("stall", vec![Reply::Ack], true, true),
        ("ack_lost_reply", vec![Reply::Ack], true, true),
        ("normal", vec![], true, false),
    ] {
        let callback_configured = !replies.is_empty();
        let initial_attempts = replies.len();
        let expected_attempts = initial_attempts + usize::from(delivered) * (1 + usize::from(mode == "stall"));
        fault(mode).await;
        let server = server(replies).await;
        let consumer = consumer(&server.endpoint);
        if !callback_configured {
            consumer.lock().await.callback_url = None;
        }
        let identity = consumer.lock().await.callback.identity.clone();
        let round = identity.round_id.clone();
        let original: DiagnosticBatch = consumer.lock().await.callback.outbox.prepare_batch().unwrap();
        let started = Instant::now();
        // 与任务取消收尾相同的预算；取消的数据库作用域不阻止独立归档。
        let cancel = CancellationToken::new();
        cancel.cancel();
        with_scan_cancellation(
            cancel,
            None,
            StatisticConsumer::end_with_database(consumer.clone(), None, Some(&database), true),
        )
        .await;
        let elapsed = started.elapsed();
        assert!(elapsed < Duration::from_secs(2), "{mode}: {elapsed:?}");
        fault("normal").await;
        let saved_record = database.final_report(&round, &identity.attempt_id, 1).await.unwrap();
        assert_eq!(saved_record.is_some(), should_archive, "{mode}");
        let pending = database
            .pending_notifications(&round, NotificationKind::FinalReport)
            .await
            .unwrap();
        assert_eq!(pending.len(), usize::from(should_archive && !delivered), "{mode}");
        let bodies = server.bodies.lock().await;
        assert_eq!(bodies.len(), expected_attempts);
        assert!(bodies[..initial_attempts].iter().all(|body| body == &bodies[0]));
        if should_archive {
            let record = saved_record.as_ref().unwrap();
            assert_eq!(record.is_delivered(), delivered);
            let raw = record.payload_json();
            let saved: FinalCallbackReport = serde_json::from_str(raw).unwrap();
            if callback_configured {
                assert_eq!(saved.payload_json, bodies[0]);
            }
            let report: ProgressReport = serde_json::from_str(&saved.payload_json).unwrap();
            assert!(report.is_final);
            assert_eq!(saved.job_id, "callback-final");
            let mut first_identity = identity.clone();
            first_identity.sequence = 1;
            assert_eq!(saved.identity, first_identity);
            let envelope: serde_json::Value = serde_json::from_str(raw).unwrap();
            assert!(envelope.get("failure").is_none());
            assert!(envelope.get("error").is_none());
            // 原始迁移错误保留；callback 认证和发送失败原因不入库。
            assert!(raw.contains("AccessDenied"));
            for canary in [
                "user-canary",
                "secret-canary",
                "token-canary",
                "Internal Server Error",
                "callback HTTP request failed",
            ] {
                assert!(!raw.contains(canary), "{canary}");
            }
            let pending = consumer.lock().await.callback.outbox.prepare_batch();
            let archived = database
                .pending_notifications(&round, NotificationKind::Diagnostic)
                .await
                .unwrap();
            if delivered {
                assert!(pending.is_none() && archived.is_empty());
            } else {
                assert!(pending.is_some() || !archived.is_empty());
            }
            assert!(!report.diagnostics_complete, "包含诊断明细的批次不能提前声明交付完成");
            if mode == "normal" {
                let summary = database.final_report(&round, &identity.attempt_id, 2).await.unwrap();
                if delivered {
                    let summary = summary.expect("明细被接收后应归档无明细终态");
                    assert!(summary.is_delivered());
                    let envelope: FinalCallbackReport = serde_json::from_str(summary.payload_json()).unwrap();
                    let summary: ProgressReport = serde_json::from_str(&envelope.payload_json).unwrap();
                    assert!(summary.is_final && summary.diagnostics_complete && summary.diagnostics.is_none());
                } else {
                    assert!(summary.is_none(), "未配置回调或未确认明细时不应生成完成汇总");
                }
            }
            let events = report.diagnostics.unwrap().events;
            assert_eq!(
                events
                    .iter()
                    .filter(|event| event.code != "journal_unavailable")
                    .cloned()
                    .collect::<Vec<_>>(),
                original.events
            );
            if mode == "stall" {
                assert_eq!(report.task_error_count, 1);
                assert!(!report.diagnostics_complete);
                let sent: Vec<ProgressReport> = bodies.iter().map(|body| serde_json::from_str(body).unwrap()).collect();
                // 首批已冻结；收尾超时的新原因在后续成功批次发送，或仍在待发尾部。
                let retained = consumer.lock().await.callback.outbox.archive_prefix();
                assert!(
                    sent.iter()
                        .filter_map(|report| report.diagnostics.as_ref())
                        .flat_map(|batch| &batch.events)
                        .chain(&retained)
                        .any(|event| { event.code == "journal_unavailable" && event.message.contains("timed out") })
                );
            }
        }
        assert_eq!(
            consumer.lock().await.callback.identity.sequence,
            if delivered { 2 + u64::from(mode == "stall") } else { 1 }
        );
        println!(
            "callback_final mode={mode} configured={callback_configured} archived={} attempts={expected_attempts} elapsed_ms={} payload_changed=0 delivery_error_stored=0",
            usize::from(saved_record.is_some()),
            elapsed.as_millis()
        );
    }
}

#[tokio::test]
async fn refused_direct_callback_does_not_turn_planned_retention_into_task_failure() {
    verify_direct_callback_retention(66, vec![Reply::Refuse; 100], 66).await;
}

#[tokio::test]
async fn recovered_direct_callback_drains_backlog_before_overflow() {
    let mut replies = vec![Reply::Ack; 12];
    replies[0] = Reply::Refuse;
    verify_direct_callback_retention(578, replies, 66).await;
}

#[tokio::test]
async fn full_direct_callback_queue_can_recover_without_omissions() {
    let mut replies = vec![Reply::Refuse; 7];
    replies.push(Reply::Ack);
    verify_direct_callback_retention(513, replies, 449).await;
}

async fn verify_direct_callback_retention(count: usize, replies: Vec<Reply>, pending: usize) {
    let sink = server(replies).await;
    let shared = consumer(&sink.endpoint);
    shared.lock().await.callback = CallbackState::remote();
    record_retention(&shared, count).await;
    let state = shared.lock().await;
    assert_eq!(state.callback.target_preserved_count, count as u64);
    assert_eq!(state.callback.task_error_count, 0);
    assert_eq!(state.callback.outbox.pending_len(), pending);
    assert!(!state.callback.outbox.has_omissions());
    let requests = sink.bodies.lock().await;
    assert!(!requests.is_empty());
    let report: ProgressReport = serde_json::from_str(&requests[0]).unwrap();
    assert!(!report.diagnostics_complete);

    if requests.len() > 1 {
        let retry: ProgressReport = serde_json::from_str(&requests[1]).unwrap();
        assert!(report.diagnostics.is_some());
        assert_eq!(report.diagnostics, retry.diagnostics);
    }
    drop(requests);
    drop(state);
    let (tx, rx) = mpsc::channel(1);
    drop(tx);
    StatisticConsumer::process(shared.clone(), rx).await.unwrap();
    let state = shared.lock().await;
    assert_eq!(state.callback.task_error_count, 0);
    assert_eq!(state.callback.outbox.pending_len(), pending);
}

async fn record_retention(shared: &Arc<Mutex<StatisticConsumer>>, count: usize) {
    for index in 0..count {
        let item = StoragePath::new(format!("old-{index}")).unwrap();
        StatisticConsumer::record_message(
            shared,
            &StorageEntryMessage::TargetPreserved {
                retention: Box::new(TargetRetention::entry(&item, TargetRetentionReason::FilteredSelection)),
                reason: "filtered target".into(),
            },
        )
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn direct_callback_replays_overflow_in_order_after_eight_refusals() {
    let mut replies = vec![Reply::Refuse; 8];
    replies.extend(vec![Reply::Ack; 12]);
    let sink = server(replies).await;
    let shared = consumer(&sink.endpoint);
    shared.lock().await.callback = CallbackState::remote();
    record_retention(&shared, 641).await;
    StatisticConsumer::send_final_callback(&shared, None).await;
    let reports = sink
        .bodies
        .lock()
        .await
        .iter()
        .map(|raw| serde_json::from_str::<ProgressReport>(raw).unwrap())
        .collect::<Vec<_>>();
    assert!(reports.last().unwrap().diagnostics_complete);
    assert!(reports[..9].iter().all(|r| r.diagnostics == reports[0].diagnostics));
    let events = reports[8..]
        .iter()
        .filter_map(|r| r.diagnostics.as_ref())
        .flat_map(|batch| {
            assert_eq!(batch.omitted_count, 0);
            &batch.events
        })
        .collect::<Vec<_>>();
    assert_eq!(events.len(), 641);
    for (index, event) in events.iter().enumerate() {
        assert_eq!(event.sequence, index as u64 + 1);
        assert_eq!(event.path.as_deref(), Some(format!("old-{index}").as_str()));
    }
    let state = shared.lock().await;
    assert_eq!(state.callback.target_preserved_count, 641);
    assert_eq!(state.callback.task_error_count, 0);
}

#[tokio::test]
async fn direct_callback_preserves_entire_overflow_after_final_rejection() {
    let mut replies = vec![Reply::Refuse; 12];
    replies.extend(vec![Reply::Ack; 10]);
    let sink = server(replies).await;
    let shared = consumer(&sink.endpoint);
    shared.lock().await.callback = CallbackState::remote();
    record_retention(&shared, 513).await;
    StatisticConsumer::send_final_callback(&shared, None).await;
    {
        let state = shared.lock().await;
        assert!(state.callback.outbox.has_spooled());
        assert_eq!(state.callback.outbox.pending_len(), 0);
        assert_eq!(state.callback.task_error_count, 0);
    }
    StatisticConsumer::send_final_callback(&shared, None).await;
    let requests = sink.bodies.lock().await;
    assert!(requests[8..12].iter().all(|raw| raw == &requests[8]));
    let reports = requests[12..]
        .iter()
        .map(|raw| serde_json::from_str::<ProgressReport>(raw).unwrap())
        .collect::<Vec<_>>();
    assert!(reports.last().unwrap().diagnostics_complete);
    assert!(
        reports
            .iter()
            .filter_map(|r| r.diagnostics.as_ref())
            .flat_map(|b| b.events.iter().map(|event| event.sequence))
            .eq(1..=513)
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::serial(job_lease_fork)]
async fn rejected_remote_final_preserves_files_after_consumer_drop() {
    const CHILD: &str = "DEEPSYNC_TEST_REMOTE_FILES";
    let Ok(case) = env::var(CHILD) else {
        for case in ["1", "66", "512", "stall", "success", "disabled", "scan"] {
            let root = tempfile::tempdir().unwrap();
            let output = Command::new(env::current_exe().unwrap())
                .arg("rejected_remote_final_preserves_files_after_consumer_drop")
                .env(CHILD, case)
                .env("TMPDIR", root.path())
                .output()
                .unwrap();
            let log = String::from_utf8_lossy(&output.stdout);
            assert!(output.status.success() && log.contains("1 passed"), "{case}: {log}");
        }
        return;
    };
    let stalled = case == "stall";
    if let Ok(count) = if stalled { Ok(1) } else { case.parse::<usize>() } {
        let attempts = count / 64 + 4;
        let sink = server(vec![if stalled { Reply::Stall } else { Reply::Refuse }; attempts]).await;
        let shared = consumer(&sink.endpoint);
        shared.lock().await.callback = CallbackState::remote();
        record_retention(&shared, count).await;
        StatisticConsumer::end_with_database(shared, None, None, stalled).await;
        let bodies = sink.bodies.lock().await;
        assert_eq!(bodies.len(), attempts);
        let last = bodies.last().unwrap();
        assert!(bodies.iter().rev().take(4).all(|body| body == last));
        let report: ProgressReport = serde_json::from_str(last).unwrap();
        let directory = fs::read_dir(env::temp_dir())
            .unwrap()
            .next()
            .expect("missing remote diagnostics")
            .unwrap()
            .path();
        let manifest: serde_json::Value =
            serde_json::from_slice(&fs::read(directory.join("manifest.json")).unwrap()).unwrap();
        assert_eq!(manifest["first_pending"], 0);
        assert_eq!(manifest["end_exclusive"], count.div_ceil(64));
        let mut sequence = Vec::new();
        for index in 0..count.div_ceil(64) {
            let batch: DiagnosticBatch =
                serde_json::from_slice(&fs::read(directory.join(format!("{index:020}.json"))).unwrap()).unwrap();
            if index == 0 {
                assert_eq!(Some(&batch), report.diagnostics.as_ref());
            }
            sequence.extend(batch.events.iter().map(|event| event.sequence));
        }
        assert!(sequence.into_iter().eq(1..=count as u64));
    } else {
        let sink = server(vec![if case == "success" { Reply::Ack } else { Reply::Refuse }; 4]).await;
        let shared = consumer(&sink.endpoint);
        {
            let mut state = shared.lock().await;
            if case == "scan" {
                state.stats = StatsKind::Full(FullStats::new(
                    JobType::Scan,
                    "scan".into(),
                    String::new(),
                    String::new(),
                ));
            } else {
                state.callback = CallbackState::remote();
                if case == "disabled" {
                    state.callback_url = None;
                }
            }
        }
        if case != "scan" {
            record_retention(&shared, 1).await;
        }
        StatisticConsumer::send_final_callback(&shared, None).await;
        assert!(fs::read_dir(env::temp_dir()).unwrap().next().is_none());
    }
}
