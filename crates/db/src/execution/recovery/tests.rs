#![allow(clippy::unwrap_used)]
use super::*;
use crate::execution::transport::tests::Blackhole;
use clickhouse::error::Error as ClickHouseError;
use std::{
    future::pending,
    io::{Error as IoError, ErrorKind},
    sync::atomic::AtomicUsize,
};
use tokio::{sync::Barrier, task::yield_now, time::advance};
use utils::app_config::ClickHouseMode;

fn disconnected() -> DatabaseError {
    DatabaseError::from(ClickHouseError::Network(
        IoError::new(ErrorKind::ConnectionReset, "link reset").into(),
    ))
}

#[tokio::test(start_paused = true)]
async fn peer_observes_the_original_phase_of_an_exhausted_request() {
    let server = Blackhole::start(false).await;
    let execution = ScanDatabaseExecution::new(&server.config).unwrap();
    let original = execution
        .clone()
        .with_request_phase("catalogue_flush")
        .request(RequestSafety::UnconfirmedWrite, || async {
            Err::<(), _>(disconnected())
        })
        .await;
    let peer = execution
        .clone()
        .with_request_phase("incremental_compare")
        .request(RequestSafety::ReadOnly, || async { Ok(()) })
        .await;
    assert!(matches!(
        (original, peer),
        (Err(DatabaseError::ScanRequestFailed { source: origin }), Err(DatabaseError::ScanRequestFailed { source: observed }))
            if Arc::ptr_eq(&origin, &observed)
                && matches!(origin.as_ref(), DatabaseError::RequestFailureInPhase { phase: "catalogue_flush", .. })
    ));
    server.stop().await;
}

#[tokio::test(start_paused = true)]
async fn simultaneous_unrecovered_requests_return_their_own_causes() {
    let server = Blackhole::start(false).await;
    let execution = ScanDatabaseExecution::new(&server.config).unwrap();
    let both_started = Barrier::new(2);
    let run = |phase| {
        let execution = execution.clone().with_request_phase(phase);
        let both_started = &both_started;
        async move {
            let calls = AtomicUsize::new(0);
            execution
                .request(RequestSafety::ReadOnly, || async {
                    if calls.fetch_add(1, Ordering::Relaxed) == 0 {
                        both_started.wait().await;
                    }
                    Err::<(), _>(disconnected())
                })
                .await
        }
    };
    let (flush, comparison) = tokio::join!(run("catalogue_flush"), run("incremental_compare"));
    assert!(matches!(
        (flush, comparison),
        (Err(DatabaseError::ScanRequestFailed { source: left }), Err(DatabaseError::ScanRequestFailed { source: right }))
            if !Arc::ptr_eq(&left, &right)
                && matches!(left.as_ref(), DatabaseError::RequestFailureInPhase { phase: "catalogue_flush", .. })
                && matches!(right.as_ref(), DatabaseError::RequestFailureInPhase { phase: "incremental_compare", .. })
    ));
    server.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_retry_with_unknown_write_outcome_supersedes_the_earlier_connect_refusal() {
    let server = Blackhole::start(false).await;
    let execution = ScanDatabaseExecution::new(&server.config)
        .unwrap()
        .with_request_phase("catalogue_flush");
    let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", closed.local_addr().unwrap());
    drop(closed);
    let client = Client::default().with_url(url);
    let first = DatabaseError::from(client.query("SELECT 1").execute().await.unwrap_err());
    assert!(first.request_was_not_sent());
    let mut first = Some(first);
    let final_result = execution
        .request(RequestSafety::UnconfirmedWrite, || {
            let source = first
                .take()
                .unwrap_or_else(|| DatabaseError::RequestOutcomeUnconfirmed {
                    source: ClickHouseError::BadResponse("owned unconfirmed outcome".into()),
                });
            async { Err::<(), _>(source) }
        })
        .await;
    assert!(matches!(
        final_result,
        Err(DatabaseError::ScanRequestFailed { source })
            if matches!(source.as_ref(), DatabaseError::RequestFailureInPhase { source, .. }
                if matches!(source.as_ref(), DatabaseError::RequestOutcomeUnconfirmed { .. }))
            && Arc::ptr_eq(&source, &execution.failure().unwrap())
    ));
    server.stop().await;
}

#[tokio::test(start_paused = true)]
async fn transient_reads_recover_and_release_the_shared_write_gate() {
    let server = Blackhole::start(false).await;
    let execution = ScanDatabaseExecution::new(&server.config).unwrap();
    let attempts = AtomicUsize::new(0);
    let value = execution
        .request(RequestSafety::ReadOnly, || {
            let attempt = attempts.fetch_add(1, Ordering::SeqCst);
            async move { if attempt < 2 { Err(disconnected()) } else { Ok(7) } }
        })
        .await
        .unwrap();
    assert_eq!(value, 7);
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert!(!execution.inner.recovering.load(Ordering::Acquire));
    assert!(execution.failure().is_none());
    execution
        .request(RequestSafety::UnconfirmedWrite, || async { Ok(()) })
        .await
        .unwrap();
    server.stop().await;
}

#[tokio::test(start_paused = true)]
async fn nested_steps_retry_as_one_logical_operation_without_deadlocking() {
    let server = Blackhole::start(false).await;
    let execution = ScanDatabaseExecution::new(&server.config).unwrap();
    let attempts = AtomicUsize::new(0);
    execution
        .request(RequestSafety::IsolatedRestart, || async {
            execution
                .request(RequestSafety::UnconfirmedWrite, || async {
                    if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                        Err(disconnected())
                    } else {
                        Ok(())
                    }
                })
                .await
        })
        .await
        .unwrap();
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert!(!execution.inner.recovering.load(Ordering::Acquire));
    server.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_nested_failure_starts_the_budget_before_its_sibling_finishes() {
    let server = Blackhole::start(false).await;
    let execution = ScanDatabaseExecution::new(&server.config).unwrap();
    let running = execution.clone();
    let task = AbortOnDropHandle::new(tokio::spawn(async move {
        running
            .request(RequestSafety::IsolatedRestart, || async {
                let (failed, drained) = tokio::join!(
                    running.request(RequestSafety::UnconfirmedWrite, || async {
                        Err::<(), _>(disconnected())
                    }),
                    async {
                        running.failed().await;
                        true
                    },
                );
                assert!(drained);
                failed
            })
            .await
    }));
    while !execution.inner.recovering.load(Ordering::Acquire) {
        yield_now().await;
    }
    assert!(!task.is_finished());
    execution.recovered(0).await;
    advance(RECOVERY_WINDOW).await;
    execution.expire_if_due().await;
    assert!(execution.failure().is_some());
    assert!(task.await.unwrap().is_err());
    server.stop().await;
}

#[tokio::test(start_paused = true)]
async fn permission_failure_does_not_enter_the_network_recovery_window() {
    let server = Blackhole::start(false).await;
    let execution = ScanDatabaseExecution::new(&server.config).unwrap();
    let started = Instant::now();
    let attempts = AtomicUsize::new(0);
    let result = execution
        .request(RequestSafety::ReadOnly, || {
            attempts.fetch_add(1, Ordering::SeqCst);
            async {
                Err::<(), _>(DatabaseError::from(ClickHouseError::BadResponse(
                    "Code: 497. ACCESS_DENIED".into(),
                )))
            }
        })
        .await;
    assert!(result.is_err());
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert!(!execution.inner.recovering.load(Ordering::Acquire));
    server.stop().await;
}

#[tokio::test]
async fn a_short_probe_outage_recovers_without_stopping_the_execution() {
    let server = Blackhole::start(false).await;
    let execution = ScanDatabaseExecution::new(&server.config).unwrap();
    let watch = execution.start_monitor().unwrap();
    timeout(Duration::from_secs(4), async {
        while !execution.inner.recovering.load(Ordering::Acquire) {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    server.responsive.store(true, Ordering::SeqCst);
    timeout(Duration::from_secs(3), async {
        while execution.inner.recovering.load(Ordering::Acquire) {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(execution.failure().is_none());
    watch.finish().await.unwrap();
    server.stop().await;
}

#[tokio::test(start_paused = true)]
async fn concurrent_failures_share_the_first_deadline() {
    let server = Blackhole::start(false).await;
    let execution = ScanDatabaseExecution::new(&server.config).unwrap();
    let both_started = Arc::new(Barrier::new(2));
    let started = Instant::now();
    let mut tasks = Vec::new();
    for delay in [Duration::ZERO, Duration::from_secs(1)] {
        let execution = execution.clone();
        let both_started = both_started.clone();
        tasks.push(AbortOnDropHandle::new(tokio::spawn(async move {
            let mut first = true;
            execution
                .request(RequestSafety::ReadOnly, || {
                    let first_attempt = std::mem::replace(&mut first, false);
                    let both_started = both_started.clone();
                    async move {
                        if first_attempt {
                            both_started.wait().await;
                            sleep(delay).await;
                        }
                        Err::<(), _>(disconnected())
                    }
                })
                .await
        })));
    }
    for task in tasks {
        assert!(task.await.unwrap().is_err());
    }
    assert!(started.elapsed() >= RECOVERY_WINDOW);
    assert!(started.elapsed() <= RECOVERY_WINDOW + RETRY_DELAY);
    server.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_successful_probe_cannot_clear_an_unconfirmed_write() {
    let server = Blackhole::start(false).await;
    let execution = ScanDatabaseExecution::new(&server.config).unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let counted = attempts.clone();
    let running = execution.clone();
    let mut task = AbortOnDropHandle::new(tokio::spawn(async move {
        running
            .request(RequestSafety::UnconfirmedWrite, || {
                counted.fetch_add(1, Ordering::SeqCst);
                async { Err::<(), _>(disconnected()) }
            })
            .await
    }));
    while !execution.inner.recovering.load(Ordering::Acquire) {
        yield_now().await;
    }
    execution.recovered(0).await;
    assert!(execution.inner.recovering.load(Ordering::Acquire));
    advance(Duration::from_millis(2900)).await;
    assert!(!task.is_finished());
    advance(Duration::from_millis(100)).await;
    assert!(matches!(
        timeout(Duration::from_millis(50), &mut task).await.unwrap().unwrap(),
        Err(DatabaseError::ScanRequestFailed { .. })
    ));
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        1,
        "unconfirmed writes must not be blindly replayed"
    );
    server.stop().await;
}

#[tokio::test]
async fn silent_frontend_failure_is_detected_without_any_business_batch() {
    let server = Blackhole::start(false).await;
    let execution = ScanDatabaseExecution::new(&server.config).unwrap();
    let watch = execution.start_monitor().unwrap();
    let detected = timeout(Duration::from_secs(4), async {
        loop {
            let changed = execution.inner.changed.notified();
            if let Some(started) = execution.inner.recovery.lock().await.started {
                break started;
            }
            changed.await;
        }
    })
    .await
    .unwrap();
    let failure = timeout(Duration::from_secs(4), execution.failed()).await.unwrap();
    assert!(failure.is_some());
    assert!(detected.elapsed() >= Duration::from_millis(2900));
    assert!(detected.elapsed() < Duration::from_millis(3400));
    watch.finish().await.unwrap();
    server.stop().await;
}

#[tokio::test]
async fn frequent_business_acks_avoid_additional_probe_requests() {
    let server = Blackhole::start(false).await;
    let execution = ScanDatabaseExecution::new(&server.config).unwrap();
    let watch = execution.start_monitor().unwrap();
    for _ in 0..5 {
        execution.acknowledged();
        sleep(Duration::from_millis(450)).await;
    }
    assert_eq!(server.requests.load(Ordering::SeqCst), 0);
    watch.finish().await.unwrap();
    server.stop().await;
}

#[tokio::test]
async fn monitor_exit_failure_is_not_silently_detached() {
    let server = Blackhole::start(false).await;
    let execution = ScanDatabaseExecution::new(&server.config).unwrap();
    let guard = MonitorExit {
        execution: execution.clone(),
        done: CancellationToken::new(),
    };
    drop(guard);
    assert!(matches!(
        execution.failure().as_deref(),
        Some(DatabaseError::ConnectivityMonitorStopped)
    ));
    server.stop().await;
}

#[tokio::test(start_paused = true)]
async fn cancellation_releases_new_requests_waiting_at_the_recovery_gate() {
    let server = Blackhole::start(false).await;
    let execution = ScanDatabaseExecution::new(&server.config).unwrap();
    execution.failed_operation(99, Arc::new(disconnected())).await;
    let running = execution.clone();
    let mut request = AbortOnDropHandle::new(tokio::spawn(async move {
        running
            .request(RequestSafety::ReadOnly, || pending::<Result<()>>())
            .await
    }));
    yield_now().await;
    execution.begin_stop();
    assert!(matches!(
        timeout(Duration::from_millis(50), &mut request).await.unwrap().unwrap(),
        Err(DatabaseError::ScanCancelled)
    ));
    server.stop().await;
}

#[tokio::test]
async fn one_stalled_path_endpoint_exhausts_the_shared_window_despite_other_acks() {
    let primary = Blackhole::start(false).await;
    let second = Blackhole::start(false).await;
    let silent = Blackhole::start(false).await;
    primary.responsive.store(true, Ordering::SeqCst);
    second.responsive.store(true, Ordering::SeqCst);
    let mut config = primary.config.clone();
    config.mode = ClickHouseMode::Cluster;
    config.cluster = Some("test".into());
    config.path_shard_dsns = Some([config.dsn.clone(), second.config.dsn.clone(), silent.config.dsn.clone()]);
    let execution = ScanDatabaseExecution::new(&config).unwrap();
    let watch = execution.start_monitor().unwrap();
    sleep(PROBE_INTERVAL + Duration::from_millis(200)).await;
    assert_eq!(silent.requests.load(Ordering::SeqCst), 0);
    let _guard = execution.monitor_path_shards();
    let cause = timeout(Duration::from_secs(8), async {
        loop {
            execution.acknowledged();
            select! {
                error = execution.failed() => break error,
                () = sleep(Duration::from_millis(200)) => {}
            }
        }
    })
    .await
    .unwrap()
    .unwrap();
    assert!(cause.is_transient_connectivity_failure());
    assert_eq!(execution.recovery_window(), RECOVERY_WINDOW);
    assert!(silent.requests.load(Ordering::SeqCst) > 0);
    assert!(second.requests.load(Ordering::SeqCst) > 0);
    watch.finish().await.unwrap();
    primary.stop().await;
    second.stop().await;
    silent.stop().await;
}

#[tokio::test]
async fn shard_writes_cannot_mask_a_stalled_independent_primary_endpoint() {
    let primary = Blackhole::start(false).await;
    let shards = [
        Blackhole::start(false).await,
        Blackhole::start(false).await,
        Blackhole::start(false).await,
    ];
    let mut config = primary.config.clone();
    config.mode = ClickHouseMode::Cluster;
    config.cluster = Some("test".into());
    config.path_shard_dsns = Some(shards.each_ref().map(|server| {
        server.responsive.store(true, Ordering::SeqCst);
        server.config.dsn.clone()
    }));
    let execution = ScanDatabaseExecution::new(&config).unwrap();
    let _guard = execution.monitor_path_shards();
    let watch = execution.start_monitor().unwrap();
    timeout(Duration::from_secs(4), async {
        while !execution.inner.recovering.load(Ordering::Acquire) {
            execution.acknowledged();
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    assert!(primary.requests.load(Ordering::SeqCst) > 0);
    watch.finish().await.unwrap();
    primary.stop().await;
    for server in shards {
        server.stop().await;
    }
}

#[tokio::test(start_paused = true)]
async fn dropping_last_shard_guard_releases_only_path_probe_failures() {
    let server = Blackhole::start(false).await;
    let mut config = server.config.clone();
    config.mode = ClickHouseMode::Cluster;
    config.cluster = Some("test".into());
    config.path_shard_dsns = Some([1, 2, 3].map(|id| format!("http://shard{id}:8123")));
    let execution = ScanDatabaseExecution::new(&config).unwrap();
    let first = execution.monitor_path_shards();
    let last = execution.monitor_path_shards();
    let write = execution.inner.next_operation.fetch_add(1, Ordering::Relaxed);
    for id in [0, 1, 2, 3, write] {
        execution.failed_operation(id, Arc::new(disconnected())).await;
    }
    let watch = execution.start_monitor().unwrap();
    drop(first);
    sleep(Duration::from_millis(1)).await;
    assert_eq!(execution.inner.recovery.lock().await.failed.len(), 5);
    drop(last);
    sleep(Duration::from_millis(1)).await;
    {
        let state = execution.inner.recovery.lock().await;
        assert_eq!(state.failed.len(), 2);
        assert!(state.failed.contains_key(&0));
        assert!(state.failed.contains_key(&write));
    }
    watch.finish().await.unwrap();
    server.stop().await;
}

#[tokio::test]
async fn strict_ddl_rechecks_members_after_refusal_and_releases_the_gate() {
    use crate::execution::{serving, with_scan_cancellation};
    use clickhouse::{
        Compression,
        test::{Mock, handlers},
    };
    use tokio::net::TcpListener;

    let server = Blackhole::start(false).await;
    let execution = ScanDatabaseExecution::new(&server.config).unwrap();
    let mock = Mock::new();
    let guard = Client::default()
        .with_url(mock.url())
        .with_validation(false)
        .with_compression(Compression::None);
    let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = Client::default().with_url(format!("http://{}", closed.local_addr().unwrap()));
    drop(closed);
    mock.add(handlers::provide([(0u8, 0u8)]));
    mock.add(handlers::provide([(1u8, 1u8)]));
    mock.add(handlers::provide([(1u8, 0u8)]));
    let result = with_scan_cancellation(
        CancellationToken::new(),
        Some(execution.clone()),
        serving::execute_strict(&guard, Some("c"), target.query("DROP TABLE t")),
    )
    .await;
    assert!(
        matches!(result, Err(DatabaseError::ClusterMembersMissing)),
        "{result:?}"
    );
    assert!(execution.recovery_started().await.is_none());
    server.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_guard_cannot_authorize_ddl_after_the_shared_recovery_deadline() {
    let server = Blackhole::start(false).await;
    let execution = ScanDatabaseExecution::new(&server.config).unwrap();
    let attempts = AtomicUsize::new(0);
    let sent = AtomicBool::new(false);
    let result = execution
        .request(RequestSafety::UnconfirmedWrite, || async {
            let attempt = attempts.fetch_add(1, Ordering::Relaxed);
            execution
                .confirm_ddl(async {
                    if attempt == 0 {
                        return Err(DatabaseError::ClusterProbeIncomplete);
                    }
                    sleep(RECOVERY_WINDOW).await;
                    Ok(())
                })
                .await?;
            sent.store(true, Ordering::Relaxed);
            Ok(())
        })
        .await;
    assert!(matches!(result, Err(DatabaseError::ScanRequestFailed { .. })));
    assert_eq!(attempts.load(Ordering::Relaxed), 2);
    assert!(!sent.load(Ordering::Relaxed));
    assert_eq!(execution.recovery_window(), RECOVERY_WINDOW);
    server.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_stalled_guard_wakes_when_a_peer_exhausts_the_execution_window() {
    let server = Blackhole::start(false).await;
    let execution = ScanDatabaseExecution::new(&server.config).unwrap();
    let guard = execution.confirm_ddl(pending());
    let peer = async {
        yield_now().await;
        execution.settle_failure(DatabaseError::ClusterProbeIncomplete).await
    };
    let (result, failure) = tokio::join!(timeout(RECOVERY_WINDOW * 2, guard), peer);
    assert!(matches!((result,failure),
        (Ok(Err(DatabaseError::ScanRequestFailed {source: left})),
         DatabaseError::ScanRequestFailed {source: right}) if Arc::ptr_eq(&left,&right)));
    server.stop().await;
}

#[tokio::test(start_paused = true)]
async fn guard_survives_a_recovered_peer_and_observes_the_next_window() {
    let server = Blackhole::start(false).await;
    for fail_again in [false, true] {
        let execution = ScanDatabaseExecution::new(&server.config).unwrap();
        let result = execution
            .request(RequestSafety::UnconfirmedWrite, || async {
                // 同伴在本请求通过入口后才开始恢复，第一次窗口结束时探针仍在运行。
                execution.failed_operation(998, Arc::new(disconnected())).await;
                let peer = async {
                    sleep(Duration::from_millis(100)).await;
                    execution.recovered(998).await;
                    if fail_again {
                        sleep(Duration::from_millis(100)).await;
                        execution.failed_operation(999, Arc::new(disconnected())).await;
                    }
                };
                let proof = execution.confirm_ddl(async {
                    sleep(RECOVERY_WINDOW * 2).await;
                    Ok(())
                });
                let (result, ()) = tokio::join!(proof, peer);
                result
            })
            .await;
        if fail_again {
            assert!(
                matches!(result, Err(DatabaseError::ScanRequestFailed { .. })),
                "{result:?}"
            );
        } else {
            assert!(result.is_ok(), "{result:?}");
        }
    }
    server.stop().await;
}

#[tokio::test(start_paused = true)]
async fn replica_deadline_limits_peer_wait_but_allows_an_in_flight_read_to_finish() {
    let server = Blackhole::start(false).await;
    let execution = ScanDatabaseExecution::new(&server.config).unwrap();
    let limit = || {
        Some(ReplicaDeadline {
            at: Instant::now() + Duration::from_millis(25),
            table: "t",
        })
    };
    execution.failed_operation(0, Arc::new(disconnected())).await;
    let started = execution.recovery_started().await;
    let waiting = execution
        .request_until(RequestSafety::ReadOnly, limit(), || async { Ok(()) })
        .await;
    assert!(matches!(waiting, Err(DatabaseError::ReplicaNotReady { .. })));
    assert_eq!(execution.recovery_started().await, started);
    assert!(execution.failure().is_none());
    execution.recovered(0).await;
    let completed = execution
        .request_until(RequestSafety::ReadOnly, limit(), || async {
            sleep(Duration::from_millis(50)).await;
            Ok(42)
        })
        .await;
    assert_eq!(completed.unwrap(), 42);
    server.stop().await;
}

#[tokio::test(start_paused = true)]
async fn isolated_restart_releases_its_ticket_after_terminal_failure() {
    let server = Blackhole::start(false).await;
    for simultaneous in [false, true] {
        let execution = ScanDatabaseExecution::new(&server.config).unwrap();
        let attempts = AtomicUsize::new(0);
        let result = execution
            .request(RequestSafety::IsolatedRestart, || async {
                let first = attempts.fetch_add(1, Ordering::Relaxed) == 0;
                let (base, events) = tokio::join!(
                    async {
                        if simultaneous || !first {
                            return Err(DatabaseError::ClusterTableIncomplete {
                                table: "base_local".into(),
                            });
                        }
                        Ok(())
                    },
                    execution.request(RequestSafety::UnconfirmedWrite, || async {
                        if first {
                            Err(DatabaseError::ClusterProbeIncomplete)
                        } else {
                            Ok(())
                        }
                    })
                );
                base.and(events)
            })
            .await;
        assert!(matches!(result, Err(DatabaseError::ClusterTableIncomplete { .. })));
        let peer = execution.request(RequestSafety::ReadOnly, || async { Ok(()) });
        assert!(
            matches!(timeout(RETRY_DELAY, peer).await, Ok(Ok(()))),
            "simultaneous={simultaneous}"
        );
        assert!(execution.recovery_started().await.is_none());
    }
    server.stop().await;
}

#[tokio::test(start_paused = true)]
async fn read_only_rejection_releases_a_previous_majority_failure() {
    let server = Blackhole::start(false).await;
    let execution = ScanDatabaseExecution::new(&server.config).unwrap();
    let attempts = AtomicUsize::new(0);
    let result = execution
        .request(RequestSafety::ReadOnly, || async {
            if attempts.fetch_add(1, Ordering::Relaxed) == 0 {
                Err::<(), _>(DatabaseError::ClusterProbeIncomplete)
            } else {
                Err(DatabaseError::ConfigError("duplicate member".into()))
            }
        })
        .await;
    assert!(matches!(result, Err(DatabaseError::ConfigError(_))));
    let peer = execution.request(RequestSafety::ReadOnly, || async { Ok(()) });
    assert!(matches!(timeout(RETRY_DELAY, peer).await, Ok(Ok(()))));
    server.stop().await;
}

#[tokio::test]
async fn a_recovered_snapshot_read_does_not_charge_replication_lag_to_the_monitor() {
    let server = Blackhole::start(false).await;
    server.responsive.store(true, Ordering::SeqCst);
    let execution = ScanDatabaseExecution::new(&server.config).unwrap();
    let watch = execution.start_monitor().unwrap();
    let reads = AtomicUsize::new(0);
    let captures = AtomicUsize::new(0);
    let deadline = ReplicaDeadline {
        at: Instant::now() + Duration::from_secs(30),
        table: "base_local",
    };
    let result = execution
        .request(RequestSafety::IsolatedRestart, || async {
            captures.fetch_add(1, Ordering::Relaxed);
            loop {
                let pending = execution
                    .request_until(RequestSafety::ReadOnly, Some(deadline), || async {
                        match reads.fetch_add(1, Ordering::Relaxed) {
                            0 => Err(DatabaseError::ClusterProbeIncomplete),
                            1 => Ok(true),
                            _ => Ok(false),
                        }
                    })
                    .await?;
                if !pending {
                    return Ok(());
                }
                // 同一队列恢复完整覆盖，却仍有积压。消化积压需要超过一个网络恢复窗口。
                sleep(RECOVERY_WINDOW + PROBE_INTERVAL).await;
            }
        })
        .await;
    watch.finish().await.unwrap();
    assert!(execution.failure().is_none(), "{:?}", execution.failure());
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(reads.load(Ordering::Relaxed), 3);
    assert_eq!(captures.load(Ordering::Relaxed), 1);
    assert!(execution.recovery_started().await.is_none());
    server.stop().await;
}
