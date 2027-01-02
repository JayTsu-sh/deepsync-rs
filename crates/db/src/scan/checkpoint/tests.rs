//! 两个 HTTP CREATE 都到达后才放行，验证真实捕获链路并行且不会提前发布 token。
#![allow(clippy::unwrap_used)]

use super::ScanCuts;
use crate::scan::{COMPLETED, FINALIZING, RUNNING, ScanResumeState, ScanStore};
use crate::{ClickHouseConfig, DatabaseError};
use crate::{
    execution::transport::build_client,
    scan::{ScanDatabaseExecution, with_scan_cancellation},
};
use clickhouse::{
    Client, Compression,
    error::Error as ClickHouseError,
    test::{Mock, handlers},
};
use std::{
    error::Error as _,
    net::SocketAddr,
    str::from_utf8,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Barrier, Notify},
    task::JoinSet,
    time::{advance, sleep, timeout},
};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use utils::app_config::ClickHouseMode;

struct Gates {
    creates: Barrier,
    events_attached: Notify,
    release_events: Notify,
    fail_base: bool,
}

async fn request(socket: &mut TcpStream) -> String {
    let mut bytes = Vec::new();
    let mut chunk = [0; 4096];
    loop {
        let count = socket.read(&mut chunk).await.unwrap();
        assert!(count > 0);
        bytes.extend_from_slice(&chunk[..count]);
        if let Some(end) = bytes.windows(4).position(|value| value == b"\r\n\r\n") {
            let headers = from_utf8(&bytes[..end]).unwrap();
            let length = headers
                .lines()
                .find_map(|line| {
                    line.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .and_then(|value| value.trim().parse::<usize>().ok())
                })
                .unwrap_or(0);
            if bytes.len() >= end + 4 + length {
                return String::from_utf8(bytes).unwrap();
            }
        }
    }
}

async fn respond(mut socket: TcpStream, gates: Arc<Gates>) {
    let sql = request(&mut socket).await;
    let create = sql.contains("CREATE TABLE");
    if create {
        gates.creates.wait().await;
    }
    let failing = create && gates.fail_base && sql.contains("_base");
    if sql.contains("ALTER TABLE") && sql.contains("_events") {
        gates.events_attached.notify_one();
        gates.release_events.notified().await;
    }
    let body = if failing {
        b"capture failed".to_vec()
    } else if sql.contains("SELECT") {
        0_u64.to_le_bytes().to_vec()
    } else {
        Vec::new()
    };
    let status = if failing { 500 } else { 200 };
    let header = format!(
        "HTTP/1.1 {status} Test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    socket.write_all(header.as_bytes()).await.unwrap();
    socket.write_all(&body).await.unwrap();
}

fn single_config(address: SocketAddr) -> ClickHouseConfig {
    ClickHouseConfig {
        path_shard_dsns: None,
        mode: ClickHouseMode::Single,
        cluster: None,
        dsn: format!("http://{address}"),
        database: "capture_test".into(),
        username: "default".into(),
        password: None,
        dial_timeout: 1,
        read_timeout: 1,
    }
}

fn single_cuts(address: SocketAddr) -> ScanCuts {
    let mut cuts = ScanCuts::new(&single_config(address), "job", "owner").unwrap();
    cuts.client = cuts.client.with_validation(false).with_compression(Compression::None);
    cuts
}

#[test]
fn cleanup_accepts_only_its_own_well_formed_snapshot_names() {
    let mut cuts = single_cuts("127.0.0.1:8123".parse().unwrap());
    let token = "a".repeat(32);
    for suffix in ["_base", "_events"] {
        assert!(cuts.owns_snapshot(&format!("{}{token}{suffix}", cuts.prefix)));
    }
    for name in [
        format!("{}not_a_snapshot", cuts.prefix),
        format!("{}{token}_base_backup", cuts.prefix),
        format!("{}{}_base", cuts.prefix, "z".repeat(32)),
        format!("{}{}_base", cuts.prefix, "a".repeat(31)),
        format!("other_{token}_base"),
    ] {
        assert!(!cuts.owns_snapshot(&name), "unexpected snapshot: {name}");
    }
    cuts.cluster = Some("clickhouse".into());
    assert!(!cuts.owns_snapshot(&format!("{}{token}_base", cuts.prefix)));
    for suffix in ["_base_local", "_events_local"] {
        assert!(cuts.owns_snapshot(&format!("{}{token}{suffix}", cuts.prefix)));
    }
}

#[tokio::test]
async fn cluster_cleanup_discovers_snapshots_on_every_replica() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cuts = single_cuts(listener.local_addr().unwrap());
    cuts.cluster = Some("clickhouse".into());
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let sql = request(&mut socket).await;
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        sql
    });
    cuts.cleanup(&[]).await.unwrap();
    let sql = server.await.unwrap();
    assert!(sql.contains("clusterAllReplicas"));
    assert!(sql.contains("DISTINCT"));
}

#[tokio::test]
async fn single_scan_table_drop_uses_request_scoped_size_limit() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cuts = single_cuts(listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let sql = request(&mut socket).await;
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        sql
    });
    cuts.drop_single_scan_table("base_job").await.unwrap();
    let sql = server.await.unwrap();
    assert!(sql.contains("max_table_size_to_drop=0"));
    assert!(sql.contains("DROP TABLE IF EXISTS"));
}

async fn capture_case(fail_base: bool) {
    let gates = Arc::new(Gates {
        creates: Barrier::new(2),
        events_attached: Notify::new(),
        release_events: Notify::new(),
        fail_base,
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server_gates = gates.clone();
    let _server = AbortOnDropHandle::new(tokio::spawn(async move {
        let mut requests = JoinSet::new();
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            requests.spawn(respond(socket, server_gates.clone()));
        }
    }));
    let cuts = single_cuts(address);
    let mut capture = AbortOnDropHandle::new(tokio::spawn(async move { cuts.capture().await }));
    // 串行复制到不了 events ATTACH；提前返回 token 或提前丢弃另一复制也必须失败。
    timeout(Duration::from_secs(3), gates.events_attached.notified())
        .await
        .unwrap();
    assert!(timeout(Duration::from_millis(100), &mut capture).await.is_err());
    gates.release_events.notify_one();
    let result = timeout(Duration::from_secs(3), capture).await.unwrap().unwrap();
    if fail_base {
        assert!(result.is_err());
    } else {
        let token = result.unwrap();
        assert_eq!(token.len(), 32);
        assert!(token.bytes().all(|value| value.is_ascii_hexdigit()));
    }
}

#[tokio::test]
async fn capture_waits_for_both_tables_before_returning_a_token() {
    capture_case(false).await;
}

#[tokio::test]
async fn capture_finishes_the_other_clone_before_returning_failure() {
    capture_case(true).await;
}

#[tokio::test]
async fn prior_operations_recheck_submitters_before_querying_ddl_and_mutations() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cuts = single_cuts(listener.local_addr().unwrap());
    cuts.cluster = Some("scan_cluster".into());
    // 旧提交者仍在运行时不能证明 DDL 已排空，未完成的 DDL 也可能继续创建 mutation。
    let expected = [
        ("system.processes", 1_u64),
        ("system.processes", 0),
        ("system.distributed_ddl_queue", 1),
        ("system.processes", 0),
        ("system.distributed_ddl_queue", 0),
        ("system.mutations", 1),
        ("system.processes", 0),
        ("system.distributed_ddl_queue", 0),
        ("system.mutations", 0),
    ];
    let server = async {
        for (table, pending) in expected {
            let (mut socket, _) = listener.accept().await.unwrap();
            let sql = request(&mut socket).await;
            assert!(sql.contains(table), "expected {table} in {sql}");
            let header = if table == "system.distributed_ddl_queue" {
                b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\nConnection: close\r\n\r\n".as_slice()
            } else {
                assert!(sql.contains("toUInt8(covered)"));
                b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\n\x01\x01"
            };
            socket.write_all(header).await.unwrap();
            socket.write_all(&pending.to_le_bytes()).await.unwrap();
        }
    };
    timeout(Duration::from_secs(3), async {
        tokio::join!(cuts.await_prior_operations(), server).0.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn manifest_and_baseline_share_only_the_current_execution_drain() {
    let mock = Mock::new();
    let mut config = single_config("127.0.0.1:1".parse().unwrap());
    config.dsn = mock.url().into();
    let store = ScanStore::new(&config, "job").unwrap();
    for _ in 0..2 {
        mock.add(handlers::provide([0u64]));
        mock.add(handlers::provide([0u64]));
        mock.add(handlers::record_ddl());
        mock.add(handlers::provide::<ScanResumeState>([]));
        let clones: Vec<_> = (0..4).map(|_| mock.add(handlers::record_ddl())).collect();
        let execution = ScanDatabaseExecution::new(&config).unwrap();
        with_scan_cancellation(CancellationToken::new(), Some(execution), async {
            assert!(store.load_resume_state().await.unwrap().is_none());
            store.capture_scan_baseline().await.unwrap();
        })
        .await;
        for clone in clones {
            let sql = clone.query().await;
            assert!(sql.contains("CREATE TABLE") || sql.contains("ATTACH PARTITION"));
        }
    }
}

#[tokio::test]
async fn finalizing_seals_publish_each_cut_and_defer_collection_until_completion() {
    let mock = Mock::new();
    let mut config = single_config("127.0.0.1:1".parse().unwrap());
    config.dsn = mock.url().into();
    let store = ScanStore::new(&config, "job").unwrap();
    let mut state = ScanResumeState {
        id: 1,
        schema_version: ScanResumeState::SCHEMA_VERSION,
        version: 1,
        request_key: "checkpoint".into(),
        generation: 1,
        incremental: true,
        phase: RUNNING,
        event_time: 41,
        filter_time_anchor: 0,
        observed_entries: 10,
        checkpoint: vec![1],
        statistics: String::new(),
        baseline_snapshot: "a".repeat(32),
        checkpoint_snapshot: "a".repeat(32),
    };
    mock.add(handlers::provide([0u64]));
    mock.add(handlers::provide([0u64]));
    let execution = ScanDatabaseExecution::new(&config).unwrap();
    with_scan_cancellation(CancellationToken::new(), Some(execution), async {
        // 周期检查点仍回收旧快照。源末和提交前的两次封存只应写入新的恢复记录。
        for phase in [RUNNING, FINALIZING, FINALIZING] {
            state.phase = phase;
            state.advance().unwrap();
            let previous = state.checkpoint_snapshot.clone();
            for _ in 0..4 {
                mock.add(handlers::record_ddl());
            }
            let saved = mock.add(handlers::record::<ScanResumeState>());
            let cleanup = (phase == RUNNING).then(|| mock.add(handlers::record_ddl()));
            store.seal_resume_state(&mut state).await.unwrap();
            let records = saved.collect::<Vec<_>>().await;
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].phase, phase);
            assert_eq!(records[0].version, state.version);
            assert_eq!(records[0].checkpoint_snapshot, state.checkpoint_snapshot);
            assert_ne!(state.checkpoint_snapshot, previous);
            assert_eq!(records[0].baseline_snapshot, "a".repeat(32));
            if let Some(query) = cleanup {
                assert!(query.query().await.contains("startsWith(name,"));
            }
        }
        state.phase = COMPLETED;
        let cleanup = mock.add(handlers::record_ddl());
        store.cleanup_scan_snapshots(&state).await.unwrap();
        assert!(cleanup.query().await.contains("startsWith(name,"));
    })
    .await;
}

#[tokio::test]
async fn prior_execution_drain_is_shared_by_cuts_but_not_by_new_executions() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let reads = Arc::new(AtomicUsize::new(0));
    let creates = Arc::new(AtomicUsize::new(0));
    let arrived = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let server_reads = reads.clone();
    let server_creates = creates.clone();
    let server_arrived = arrived.clone();
    let server_release = release.clone();
    let _server = AbortOnDropHandle::new(tokio::spawn(async move {
        let mut tasks = JoinSet::new();
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let reads = server_reads.clone();
            let creates = server_creates.clone();
            let arrived = server_arrived.clone();
            let release = server_release.clone();
            tasks.spawn(async move {
                let sql = request(&mut socket).await;
                if sql.contains("system.processes") {
                    reads.fetch_add(1, Ordering::SeqCst);
                    arrived.notify_one();
                    release.notified().await;
                }
                if sql.contains("CREATE TABLE") {
                    creates.fetch_add(1, Ordering::SeqCst);
                }
                let body = if sql.contains("SELECT") { vec![0; 8] } else { vec![] };
                let header = format!(
                    "HTTP/1.1 200 Test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                socket.write_all(header.as_bytes()).await.unwrap();
                socket.write_all(&body).await.unwrap();
            });
        }
    }));
    let cuts = single_cuts(address);
    let execution = ScanDatabaseExecution::new(&single_config(address)).unwrap();
    let first = cuts.clone();
    let first_execution = execution.clone();
    let mut drain = AbortOnDropHandle::new(tokio::spawn(async move {
        with_scan_cancellation(CancellationToken::new(), Some(first_execution), first.capture()).await
    }));
    timeout(Duration::from_secs(1), arrived.notified()).await.unwrap();
    assert!(timeout(Duration::from_millis(20), &mut drain).await.is_err());
    assert_eq!(creates.load(Ordering::SeqCst), 0);
    release.notify_one();
    drain.await.unwrap().unwrap();

    // 同一执行的后续检查点只克隆已排空的 working；旧执行检查不能再次阻塞它。
    let captured = timeout(
        Duration::from_millis(500),
        with_scan_cancellation(CancellationToken::new(), Some(execution), cuts.clone().capture()),
    )
    .await;
    assert!(captured.is_ok(), "a later checkpoint repeated the old-execution drain");
    captured.unwrap().unwrap();
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    assert_eq!(creates.load(Ordering::SeqCst), 4);

    // 同一 job 的新执行必须重新排空，不能跨执行复用成功证明。
    let fresh = cuts.clone();
    let next_execution = ScanDatabaseExecution::new(&single_config(address)).unwrap();
    let mut drain = AbortOnDropHandle::new(tokio::spawn(async move {
        with_scan_cancellation(CancellationToken::new(), Some(next_execution), fresh.capture()).await
    }));
    timeout(Duration::from_secs(1), arrived.notified()).await.unwrap();
    assert!(timeout(Duration::from_millis(20), &mut drain).await.is_err());
    release.notify_one();
    drain.await.unwrap().unwrap();
    assert_eq!(reads.load(Ordering::SeqCst), 2);

    // 无执行域的公共调用也不能使用前一个扫描的缓存。
    let mut drain = AbortOnDropHandle::new(tokio::spawn(async move { cuts.capture().await }));
    timeout(Duration::from_secs(1), arrived.notified()).await.unwrap();
    assert!(timeout(Duration::from_millis(20), &mut drain).await.is_err());
    release.notify_one();
    drain.await.unwrap().unwrap();
    assert_eq!(reads.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn failed_prior_execution_drain_is_not_cached() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let reads = Arc::new(AtomicUsize::new(0));
    let server_reads = reads.clone();
    let _server = AbortOnDropHandle::new(tokio::spawn(async move {
        let mut tasks = JoinSet::new();
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let reads = server_reads.clone();
            tasks.spawn(async move {
                let sql = request(&mut socket).await;
                let failed = sql.contains("system.processes") && reads.fetch_add(1, Ordering::SeqCst) == 0;
                let (status, body) = if failed {
                    (500, b"Code: 516. AUTHENTICATION_FAILED".to_vec())
                } else {
                    (200, vec![0; 8])
                };
                let header = format!(
                    "HTTP/1.1 {status} Test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                socket.write_all(header.as_bytes()).await.unwrap();
                socket.write_all(&body).await.unwrap();
            });
        }
    }));
    let cuts = single_cuts(address);
    let execution = ScanDatabaseExecution::new(&single_config(address)).unwrap();
    with_scan_cancellation(CancellationToken::new(), Some(execution), async {
        assert!(cuts.capture().await.is_err());
        cuts.capture().await.unwrap();
        cuts.clone().capture().await.unwrap();
    })
    .await;
    assert_eq!(reads.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn recovered_preflight_read_does_not_charge_healthy_capture_to_its_recovery_window() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let failed = Arc::new(AtomicBool::new(false));
    let server = AbortOnDropHandle::new(tokio::spawn(async move {
        let mut tasks = JoinSet::new();
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let failed = failed.clone();
            tasks.spawn(async move {
                let sql = request(&mut socket).await;
                let first_read = sql.contains("system.processes") && !failed.swap(true, Ordering::SeqCst);
                if sql.contains("CREATE TABLE") {
                    sleep(Duration::from_millis(3100)).await;
                }
                let body = if first_read {
                    b"Code: 210. NETWORK_ERROR".to_vec()
                } else if sql.contains("SELECT 1") {
                    vec![1]
                } else if sql.contains("SELECT") {
                    vec![0; 8]
                } else {
                    vec![]
                };
                let status = if first_read { 503 } else { 200 };
                let header = format!(
                    "HTTP/1.1 {status} Test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = socket.write_all(header.as_bytes()).await;
                let _ = socket.write_all(&body).await;
            });
        }
    }));
    let config = ClickHouseConfig {
        path_shard_dsns: None,
        mode: ClickHouseMode::Single,
        cluster: None,
        dsn: format!("http://{address}"),
        database: "capture_test".into(),
        username: "default".into(),
        password: None,
        dial_timeout: 1,
        read_timeout: 10,
    };
    let execution = ScanDatabaseExecution::new(&config).unwrap();
    let client = build_client(&config, Some(execution.transport()))
        .unwrap()
        .with_validation(false)
        .with_compression(Compression::None);
    let cuts = ScanCuts::with_client(&config, "job", "owner", client).unwrap();
    let monitor = execution.start_monitor().unwrap();
    let stop = execution.clone();
    let stopper = AbortOnDropHandle::new(tokio::spawn(async move {
        stop.failed().await;
        stop.begin_stop();
    }));
    let result = timeout(
        Duration::from_secs(6),
        with_scan_cancellation(CancellationToken::new(), Some(execution.clone()), cuts.capture()),
    )
    .await
    .unwrap();
    stopper.abort();
    let _ = stopper.await;
    monitor.finish().await.unwrap();
    server.abort();
    let _ = server.await;
    assert!(
        result.is_ok(),
        "a recovered read must not time out unrelated healthy capture work: {result:?}"
    );
    assert!(execution.failure().is_none());
}

struct CleanupGates {
    names: Vec<String>,
    keep: String,
    slow: String,
    failing: Option<String>,
    arrived: Barrier,
    slow_started: Notify,
    release: Notify,
    drops: AtomicUsize,
}

async fn cleanup_request(mut socket: TcpStream, gates: Arc<CleanupGates>) {
    let sql = request(&mut socket).await;
    let mut status = 200;
    let mut body = Vec::new();
    if sql.contains("SELECT") {
        assert!(!sql.contains("max_table_size_to_drop"));
        for name in &gates.names {
            assert!(name.len() < 128);
            body.push(name.len() as u8);
            body.extend_from_slice(name.as_bytes());
        }
    } else {
        assert!(sql.contains("DROP TABLE"));
        assert!(sql.contains("max_table_size_to_drop=0"));
        assert!(!sql.contains("not_a_snapshot"));
        assert!(!sql.contains(&gates.keep));
        gates.drops.fetch_add(1, Ordering::SeqCst);
        gates.arrived.wait().await;
        if sql.contains(&gates.slow) {
            gates.slow_started.notify_one();
            gates.release.notified().await;
        }
        if gates.failing.as_ref().is_some_and(|name| sql.contains(name)) {
            status = 500;
            body.extend_from_slice(b"cleanup failed");
        }
    }
    let header = format!(
        "HTTP/1.1 {status} Test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    socket.write_all(header.as_bytes()).await.unwrap();
    socket.write_all(&body).await.unwrap();
}

async fn cleanup_case(fail: bool) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cuts = single_cuts(listener.local_addr().unwrap());
    let keep = "a".repeat(32);
    let mut names = Vec::new();
    for token in ['a', 'b', 'c', 'd', 'e'] {
        for suffix in ["base", "events"] {
            names.push(format!("{}{}_{suffix}", cuts.prefix, token.to_string().repeat(32)));
        }
    }
    names.push(format!("{}not_a_snapshot", cuts.prefix));
    let gates = Arc::new(CleanupGates {
        slow: format!("{}_events", "c".repeat(32)),
        failing: fail.then(|| format!("{}_base", "b".repeat(32))),
        names,
        keep: keep.clone(),
        arrived: Barrier::new(4),
        slow_started: Notify::new(),
        release: Notify::new(),
        drops: AtomicUsize::new(0),
    });
    let server_gates = gates.clone();
    let _server = AbortOnDropHandle::new(tokio::spawn(async move {
        let mut requests = JoinSet::new();
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            requests.spawn(cleanup_request(socket, server_gates.clone()));
        }
    }));
    let mut cleanup = AbortOnDropHandle::new(tokio::spawn(async move { cuts.cleanup(&[&keep]).await }));
    timeout(Duration::from_secs(3), gates.slow_started.notified())
        .await
        .unwrap();
    assert_eq!(gates.drops.load(Ordering::SeqCst), 4);
    assert!(timeout(Duration::from_millis(100), &mut cleanup).await.is_err());
    assert_eq!(
        gates.drops.load(Ordering::SeqCst),
        4,
        "next group must wait for every started DROP"
    );
    gates.release.notify_one();
    let result = timeout(Duration::from_secs(3), cleanup).await.unwrap().unwrap();
    assert_eq!(result.is_err(), fail);
    assert_eq!(gates.drops.load(Ordering::SeqCst), if fail { 4 } else { 8 });
}

#[tokio::test]
async fn cleanup_keeps_referenced_cuts_and_drops_unreferenced_tables_in_bounded_groups() {
    cleanup_case(false).await;
}

#[tokio::test]
async fn cleanup_waits_for_every_started_drop_before_returning_failure() {
    cleanup_case(true).await;
}

#[tokio::test]
async fn strict_drain_reports_missing_members_at_either_broadcast() {
    for lost_at_mutations in [false, true] {
        let mock = Mock::new();
        let mut cuts = single_cuts("127.0.0.1:1".parse().unwrap());
        cuts.client = cuts.client.with_url(mock.url());
        cuts.cluster = Some("cluster".into());
        if lost_at_mutations {
            mock.add(handlers::provide([(1u8, 1u8, 0u64)]));
            mock.add(handlers::provide([0u64]));
        }
        mock.add(handlers::provide([(1u8, 0u8, 0u64)]));
        let result = cuts.await_prior_operations().await;
        assert!(
            matches!(result, Err(DatabaseError::ClusterMembersMissing)),
            "{result:?}"
        );
    }
}

#[tokio::test]
async fn restore_checks_membership_immediately_before_each_partition_change() {
    for lost_before_attach in [false, true] {
        let mock = Mock::new();
        let mut cuts = single_cuts("127.0.0.1:1".parse().unwrap());
        cuts.client = cuts.client.with_url(mock.url());
        cuts.cluster = Some("cluster".into());
        let drop = lost_before_attach.then(|| {
            mock.add(handlers::provide([(1u8, 1u8)]));
            let drop = mock.add(handlers::record_ddl());
            mock.add(handlers::provide([(1u8, 1u8, 0u64)]));
            mock.add(handlers::provide([0u64]));
            mock.add(handlers::provide([(1u8, 1u8, 0u64)]));
            drop
        });
        mock.add(handlers::provide([(1u8, 0u8)]));
        let result = cuts.restore_table("cut", "base_local").await;
        assert!(
            matches!(result, Err(DatabaseError::ClusterMembersMissing)),
            "{result:?}"
        );
        if let Some(drop) = drop {
            assert!(drop.query().await.contains("DROP PARTITION"));
        }
    }
}

/// 用完整封存路径验证读取重试和整轮重启。水位或队列丢多数派只重试原查询，
/// SYNC 失败则以新 UUID 重新封存。两种情况都不能越过源表的初始截止点。
#[tokio::test(start_paused = true)]
async fn capture_retries_share_the_original_source_deadline() {
    for table in ["base_local", "incremental_local", "_events_local", "_base_local"] {
        let snapshot = table.starts_with('_');
        for queue in [false, true] {
            if snapshot && queue {
                continue;
            }
            for (delay, layout_loss) in [
                (100, false),
                (29400, false),
                (29900, false),
                (29900, true),
                (29980, false),
                (29990, false),
            ] {
                let during_layout = delay == 29900;
                let restart = during_layout || delay == 29990;
                let late = delay >= 29980;
                if restart && queue {
                    continue;
                }
                let backlog = delay == 29400;
                if backlog && !queue {
                    continue;
                }
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let address = listener.local_addr().unwrap();
                let mut cuts = single_cuts(address);
                cuts.cluster = Some("ch".into());
                cuts.client = Client::default()
                    .with_url(format!("http://{address}"))
                    .with_validation(false)
                    .with_compression(Compression::None);
                let execution = ScanDatabaseExecution::new(&single_config(address)).unwrap();
                *cuts.prior_execution.lock().await = Some(execution.clone());
                let probes = Arc::new(AtomicUsize::new(0));
                let count = probes.clone();
                let layouts = Arc::new(AtomicUsize::new(0));
                let layout_count = layouts.clone();
                let _server = AbortOnDropHandle::new(tokio::spawn(async move {
                    loop {
                        let (mut socket, _) = listener.accept().await.unwrap();
                        let sql = request(&mut socket).await;
                        let mut body = Vec::new();
                        if restart
                            && sql.contains("SYSTEM SYNC")
                            && sql.contains(table)
                            && sql.contains("scan_cut_") == snapshot
                            && count.fetch_add(1, Ordering::Relaxed) == 0
                        {
                            advance(Duration::from_millis(delay)).await;
                            let body = b"Code: 279. ALL_CONNECTION_TRIES_FAILED";
                            let header = format!(
                                "HTTP/1.1 500 Error\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                body.len()
                            );
                            socket.write_all(header.as_bytes()).await.unwrap();
                            socket.write_all(body).await.unwrap();
                            continue;
                        }
                        if sql.contains("AS positions") {
                            let mut covered = true;
                            if during_layout
                                && count.load(Ordering::Relaxed) != 0
                                && (sql.contains("'base_local'") || sql.contains("'incremental_local'"))
                            {
                                let n = layout_count.fetch_add(1, Ordering::Relaxed);
                                covered = !layout_loss || n >= 2;
                                advance(Duration::from_millis(110)).await;
                            }
                            // RowBinary，单组水位 (z, 1)。
                            body.push(u8::from(covered));
                            body.extend(1u64.to_le_bytes());
                            body.extend([1, 1, b'z']);
                            body.extend(1u64.to_le_bytes());
                        } else if sql.contains("min(ready)") || sql.contains("replication_queue") {
                            let is_queue = sql.contains("replication_queue");
                            let target = if snapshot {
                                sql.contains(&format!("{table}'"))
                            } else {
                                sql.contains(&format!("'{table}'"))
                            };
                            let fail =
                                !restart && target && queue == is_queue && count.fetch_add(1, Ordering::Relaxed) == 0;
                            if fail {
                                advance(Duration::from_millis(delay)).await;
                            }
                            let pending = !fail && backlog && target && is_queue;
                            if pending {
                                // 恢复后已取得完整覆盖，但队列仍有积压。在途读取结束时刚好越过原截止点。
                                advance(Duration::from_millis(600)).await;
                            }
                            body.push(u8::from(!fail));
                            if !is_queue {
                                body.extend(1u64.to_le_bytes());
                            }
                            body.extend(u64::from(!is_queue || pending).to_le_bytes());
                            body.extend([1, b'x']);
                        }
                        let header = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        socket.write_all(header.as_bytes()).await.unwrap();
                        socket.write_all(&body).await.unwrap();
                    }
                }));
                let result =
                    with_scan_cancellation(CancellationToken::new(), Some(execution.clone()), cuts.capture()).await;
                assert_eq!(
                    probes.load(Ordering::Relaxed),
                    if late || during_layout { 1 } else { 2 },
                    "queue={queue} late={late} {result:?}"
                );
                if layout_loss {
                    assert_eq!(layouts.load(Ordering::Relaxed), 2, "{result:?}");
                    assert_eq!(result.unwrap_err().diagnostic_class().0, "cluster_unavailable");
                } else if during_layout {
                    let error = result.unwrap_err();
                    assert!(
                        matches!(&error, DatabaseError::SnapshotPairFailed { source, other, .. }
                        if matches!(source.as_ref(), DatabaseError::ReplicaReadDeadline {table: actual, ..} if actual.ends_with(table))
                        && matches!(other.as_ref(), DatabaseError::ReplicaSyncNotStarted { .. })),
                        "{error:?}"
                    );
                    assert_eq!(error.diagnostic_class(), ("server_response", Some(279)), "{error:?}");
                } else if backlog {
                    assert!(
                        matches!(&result, Err(DatabaseError::ReplicaNotReady { table: actual }) if actual == table),
                        "{result:?}"
                    );
                } else if late {
                    assert!(
                        matches!(result, Err(DatabaseError::ReplicaReadDeadline { table: ref actual, ref source })
                    if actual.ends_with(table) && source.diagnostic_class().0 == if restart { "server_response" } else { "cluster_unavailable" }),
                        "{result:?}"
                    );
                } else {
                    assert!(result.is_ok(), "{result:?}");
                }
                assert!(execution.recovery_started().await.is_none());
            }
        }
    }
}

#[test]
fn capture_does_not_retry_a_definitive_failure_on_either_side() {
    for missing_base in [true, false] {
        let missing = Err(DatabaseError::ClusterTableIncomplete {
            table: "missing".into(),
        });
        let transient = Err(DatabaseError::ClusterProbeIncomplete);
        let result = if missing_base {
            ScanCuts::check_pair(missing, transient)
        } else {
            ScanCuts::check_pair(transient, missing)
        };
        let error = result.unwrap_err();
        assert_eq!(error.diagnostic_class().0, "cluster_table_incomplete");
        assert!(!error.is_transient_connectivity_failure());
        assert!(error.source().is_some());
        assert!(matches!(error, DatabaseError::SnapshotPairFailed { .. }));
    }
}

#[test]
fn capture_cancellation_cannot_hide_a_lost_write_response() {
    for cancel_base in [true, false] {
        for code in [None, Some(394), Some(735)] {
            let cancelled = Err(match code {
                Some(code) => DatabaseError::from(ClickHouseError::BadResponse(format!("Code: {code}. cancelled"))),
                None => DatabaseError::ScanCancelled,
            });
            let lost = Err(DatabaseError::ScanRequestFailed {
                source: Arc::new(DatabaseError::RequestOutcomeUnconfirmed {
                    source: ClickHouseError::BadResponse("unknown".into()),
                }),
            });
            let result = if cancel_base {
                ScanCuts::check_pair(cancelled, lost)
            } else {
                ScanCuts::check_pair(lost, cancelled)
            };
            let error = result.unwrap_err();
            assert!(!error.is_confirmed_scan_cancellation(), "{error:?}");
            assert!(!error.is_transient_connectivity_failure(), "{error:?}");
            assert_eq!(error.diagnostic_class().0, "request_unconfirmed");
        }
    }
}
