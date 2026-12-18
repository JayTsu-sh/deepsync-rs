use super::*;
use data_mover::storage::NamespaceReadPolicy;

#[test]
fn classification_to_stats_message_maps_full_transfer_to_new() {
    let entry = dummy_entry("a.txt", false, 10);
    match classification_to_stats_message(TransferDecision::FullTransfer, entry.into()) {
        Some(StorageEntryMessage::New(_)) => {}
        other => panic!("expected New, got {other:?}"),
    }
}

#[test]
fn classification_to_stats_message_maps_delta_transfer_to_changed_data_only() {
    let entry = dummy_entry("a.txt", false, 10);
    match classification_to_stats_message(TransferDecision::DeltaTransfer, entry.into()) {
        Some(StorageEntryMessage::Changed {
            kind: ChangeKind::DataOnly,
            ..
        }) => {}
        other => panic!("expected Changed{{kind:DataOnly}}, got {other:?}"),
    }
}

#[test]
fn classification_to_stats_message_maps_metadata_only_to_changed_metadata_only() {
    let entry = dummy_entry("a.txt", false, 10);
    match classification_to_stats_message(TransferDecision::MetadataOnly, entry.into()) {
        Some(StorageEntryMessage::Changed {
            kind: ChangeKind::MetadataOnly,
            ..
        }) => {}
        other => panic!("expected Changed{{kind:MetadataOnly}}, got {other:?}"),
    }
}

#[test]
fn classification_to_stats_message_skip_produces_no_message() {
    let entry = dummy_entry("a.txt", false, 10);
    assert!(classification_to_stats_message(TransferDecision::Skip, entry.into()).is_none());
}

#[test]
fn classification_to_stats_message_maps_deleted_to_deleted() {
    let entry = dummy_entry("a.txt", false, 10);
    match classification_to_stats_message(TransferDecision::Deleted, entry.into()) {
        Some(StorageEntryMessage::Deleted(_)) => {}
        other => panic!("expected Deleted, got {other:?}"),
    }
}

/// `entry_error_stats_message`：双进程 entry 级失败统一映射为 `ErrorEvent::Copy`，
/// path/reason 原样保留（issue #57：报表补齐所依赖的翻译逻辑）。
#[test]
fn entry_error_stats_message_maps_to_copy_error_event() {
    let path = PathBuf::from("sub/broken.txt");
    match entry_error_stats_message(path.clone(), "boom".to_string()) {
        StorageEntryMessage::Error {
            event, path: p, reason, ..
        } => {
            assert_eq!(event, ErrorEvent::Copy);
            assert_eq!(p, path);
            assert_eq!(reason, "boom");
        }
        other => panic!("expected StorageEntryMessage::Error, got {other:?}"),
    }
}

/// 五类分类输入分别落到 `IncrementalStats.new`/`changed`（含 MetadataOnly 子类）/
/// `deleted`，`Skip` 不产生任何计数变化；`renamed` 恒为 0（远端从不产生 Renamed）。
#[tokio::test]
async fn stats_bridging_updates_incremental_stats_new_changed_deleted() {
    let stats_consumer = test_stats_consumer();
    let events = [
        (TransferDecision::FullTransfer, dummy_entry("new.txt", false, 100)),
        (TransferDecision::DeltaTransfer, dummy_entry("changed.txt", false, 200)),
        (TransferDecision::MetadataOnly, dummy_entry("meta.txt", false, 50)),
        (TransferDecision::Skip, dummy_entry("skip.txt", false, 999)),
        (TransferDecision::Deleted, dummy_entry("gone.txt", false, 30)),
    ];
    for (decision, entry) in events {
        if let Some(msg) = classification_to_stats_message(decision, entry.into()) {
            stats_consumer.lock().await.update_statistics(&msg);
        }
    }

    let consumer = stats_consumer.lock().await;
    match &consumer.stats {
        StatsKind::Incremental(s) => {
            assert_eq!(s.new.regular_file_count, 1, "FullTransfer 应计入 new");
            assert_eq!(s.new.regular_file_size, 100);
            // DeltaTransfer + MetadataOnly 都落在 changed（与本地口径对齐，
            // MetadataOnly 是 Changed 的子类型，不是独立顶层分类）
            assert_eq!(
                s.changed.regular_file_count, 2,
                "DeltaTransfer+MetadataOnly 应合计计入 changed"
            );
            assert_eq!(s.changed.regular_file_size, 250);
            assert_eq!(s.deleted.regular_file_count, 1, "Deleted 应计入 deleted");
            assert_eq!(s.deleted.regular_file_size, 30);
            assert_eq!(s.renamed.regular_file_count, 0, "远端从不产生 Renamed，应恒为 0");
            // Skip 不产生任何 StorageEntryMessage，因此不应体现在 new/changed/deleted 任何一项，
            // 上面三个断言的计数总和（1+2+1=4）已隐含验证：5 个事件中只有 Skip 未被计入。
        }
        other => panic!("expected StatsKind::Incremental, got {other:?}"),
    }
}
/// 结构化报表与本地口径一致性：混合 New/Changed(content)/Changed(MetadataOnly)/
/// Skip/Deleted 场景后，`to_final_stats()`/`to_job_result()` 产出的字段值与预期
/// 计数逐一匹配（New/Changed 合计含 MetadataOnly、Deleted、Renamed 恒 0）。
#[tokio::test]
async fn structured_report_matches_expected_classification_counts() {
    let stats_consumer = test_stats_consumer();
    let events = [
        (TransferDecision::FullTransfer, dummy_entry("n1.txt", false, 10)),
        (TransferDecision::FullTransfer, dummy_entry("n2.txt", false, 20)),
        (TransferDecision::DeltaTransfer, dummy_entry("c1.txt", false, 30)),
        (TransferDecision::MetadataOnly, dummy_entry("c2.txt", false, 40)),
        (TransferDecision::Skip, dummy_entry("s1.txt", false, 50)),
        (TransferDecision::Deleted, dummy_entry("d1.txt", false, 60)),
    ];
    for (decision, entry) in events {
        if let Some(msg) = classification_to_stats_message(decision, entry.into()) {
            stats_consumer.lock().await.update_statistics(&msg);
        }
    }

    let consumer = stats_consumer.lock().await;
    let final_stats = consumer.stats.to_final_stats();
    let incremental = final_stats.incremental.as_ref().expect("增量报表应带 incremental 字段");
    assert_eq!(incremental.new.regular_file_count, 2, "2 个 FullTransfer 应计入 new");
    assert_eq!(
        incremental.changed.regular_file_count, 2,
        "DeltaTransfer+MetadataOnly 应合计计入 changed"
    );
    assert_eq!(incremental.deleted.regular_file_count, 1);
    assert_eq!(incremental.renamed.regular_file_count, 0, "远端从不产生 Renamed");

    let job_result = consumer.stats.to_job_result();
    match job_result.summary {
        JobSummary::Incremental {
            new,
            changed,
            deleted,
            renamed,
            ..
        } => {
            assert_eq!(new.regular_file_count, 2);
            assert_eq!(changed.regular_file_count, 2);
            assert_eq!(deleted.regular_file_count, 1);
            assert_eq!(renamed.regular_file_count, 0);
        }
        other => panic!("expected JobSummary::Incremental, got {other:?}"),
    }
}

// ============================================================
// callback payload/频率（issue #23 测试计划 6）
// ============================================================

/// 起一个最小的本地 HTTP mock server（raw TCP + 手写 HTTP/1.1 帧解析，避免引入新
/// 依赖），返回 `(base_url,收到的请求体集合)`。
async fn spawn_mock_callback_server() -> (String, Arc<AsyncMutex<Vec<String>>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let bodies: Arc<AsyncMutex<Vec<String>>> = Arc::new(AsyncMutex::new(Vec::new()));
    let bodies_for_server = bodies.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let bodies = bodies_for_server.clone();
            tokio::spawn(async move {
                use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
                let mut reader = BufReader::new(&mut stream);
                let mut content_length = 0usize;
                let mut line = String::new();
                loop {
                    line.clear();
                    match reader.read_line(&mut line).await {
                        Ok(0) | Err(_) => return,
                        Ok(_) => {}
                    }
                    if line == "\r\n" || line == "\n" {
                        break;
                    }
                    if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        content_length = v.trim().parse().unwrap_or(0);
                    }
                }
                let mut body = vec![0u8; content_length];
                if content_length > 0 && reader.read_exact(&mut body).await.is_err() {
                    return;
                }
                bodies.lock().await.push(String::from_utf8_lossy(&body).to_string());
                let _ = stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .await;
            });
        }
    });
    (format!("http://{addr}"), bodies)
}

/// callback payload 结构 + 频率：`StatisticConsumer` 按 `remote::send()` 的同一套
/// 构造方式（`JobType::IncrementalCopy`）跑一轮 begin → 喂消息 → 等待跨过一个周期
/// 回调间隔 → end，断言周期性(非 final) + 恰好一次 final 回调都送达，payload 结构为
/// `ProgressReport`/`ProgressDetail::Incremental`/`FinalStats`（与本地 `IncrementalCopy`
/// 任务完全同构——同一 Rust 类型，天然保证）。
///
/// 不经真实 QUIC/`remote::send()`：callback 机制完全活在 `StatisticConsumer` 内部，
/// 与 transport 无关；`run()` 到这里的唯一接线是一行
/// `callback_url: config.progress_callback_url.clone()`（类型检查即可保证正确），
/// 双进程整条链路已由 `tests/remote_process_e2e.rs` + 本文件的分类信号测试覆盖，
/// 这里只聚焦 callback 本身此前完全没有测试覆盖的行为。
#[tokio::test]
async fn statistic_consumer_progress_callback_matches_local_incremental_copy_payload() {
    let (callback_url, bodies) = spawn_mock_callback_server().await;

    let stats_consumer = Arc::new(AsyncMutex::new(StatisticConsumer {
        stats: StatsKind::Incremental(IncrementalStats::new(
            JobType::IncrementalCopy,
            "callback-test".to_string(),
            "test callback".to_string(),
            String::new(),
        )),
        progress_bar: ProgressBar::new(),
        callback_url: Some(CallbackEndpoint::parse(&callback_url).unwrap()),
        generation_commit_result: None,
        migration: None,
        pb_handle: None,
        scan_snapshot: None,
        callback: Default::default(),
    }));
    let callback_guard = StatisticConsumer::begin(stats_consumer.clone()).await;

    {
        let mut c = stats_consumer.lock().await;
        c.update_statistics(&StorageEntryMessage::New(dummy_entry("a.txt", false, 10).into()));
        c.update_statistics(&StorageEntryMessage::Changed {
            entry: dummy_entry("b.txt", false, 20).into(),
            kind: ChangeKind::DataOnly,
        });
    }

    // 等待 mock server 确认收到周期回调。不能只 sleep 到 interval 边界后立即
    // abort：调度繁忙时 HTTP 请求可能已经发出、但 server task 尚未来得及记录。
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if !bodies.lock().await.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("应在超时前收到周期性回调");

    StatisticConsumer::end_with_database(stats_consumer, callback_guard, None, false).await;
    // 给 mock server 处理最后一次请求的时间（写响应发生在 POST 之后短暂延迟内）
    tokio::time::sleep(Duration::from_millis(200)).await;

    let collected = bodies.lock().await;
    let reports: Vec<ProgressReport> = collected
        .iter()
        .filter_map(|b| serde_json::from_str::<ProgressReport>(b).ok())
        .collect();
    assert_eq!(
        reports.len(),
        collected.len(),
        "所有收到的回调 body 都应能反序列化为 ProgressReport"
    );

    let non_final: Vec<_> = reports.iter().filter(|r| !r.is_final).collect();
    let final_reports: Vec<_> = reports.iter().filter(|r| r.is_final).collect();
    assert!(!non_final.is_empty(), "应至少收到一次周期性(非 final)回调");
    assert_eq!(final_reports.len(), 1, "应恰好收到一次 final 回调");
    assert!(final_reports[0].final_stats.is_some(), "final 回调应带 final_stats");

    for report in &reports {
        assert_eq!(report.job_type, "incremental_copy");
        match &report.detail {
            ProgressDetail::Incremental { .. } => {}
            other => panic!("expected ProgressDetail::Incremental, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn failed_advertisement_collects_retained_entries_before_returning() -> Result<()> {
    let dir = tempdir()?;
    let root = dir.path().to_str().unwrap();
    let source = Arc::new(create_storage(root, None, false).await?);
    let checkpoint = dir.path().join("checkpoint");
    let (tx, rx) = async_channel::bounded(1);
    tx.send(NdxEvent::Error {
        path: "sub".into(),
        reason: Box::new(AppError::ObservationScanIncomplete { entry_failures: 1 }),
    })
    .await
    .unwrap();
    let pages = DirectoryPages::new(rx);
    let (sender, peer) = create_in_process_pair();
    let stats = test_stats_consumer();
    let cancel = CancellationToken::new();
    let session = RemoteSenderSession::new(RemoteSenderSessionDeps {
        idle_timeout: Duration::from_secs(2),
        transport: &sender,
        src_storage: &source,
        walkdir_iter: &pages,
        mirror: Some((
            root,
            NamespaceReadPolicy {
                operation_timeout: Duration::from_secs(2),
                recovery_window: Duration::ZERO,
                retry_interval: Duration::from_millis(100),
            },
        )),
        qos: None,
        checkpoint_path: &checkpoint,
        stats_consumer: &stats,
    });
    let reply = async {
        assert!(matches!(peer.recv().await, Some(SenderMsg::FileListError { .. })));
        peer.send(ReceiverMsg::EntryError {
            entry: dummy_entry("failed", false, 3),
            reason: "destination write failed".into(),
        })
        .await
        .unwrap();
        let code = TargetRetentionReason::IncompleteEnumeration;
        for retention in [
            TargetRetention::entry(dummy_entry("old", false, 3).path(), code),
            TargetRetention::source_range(code),
        ] {
            peer.send(ReceiverMsg::TargetPreserved {
                retention,
                reason: "inventory failed".into(),
            })
            .await
            .unwrap();
        }
    };
    let (result, ()) = tokio::join!(session.run(&cancel), reply);
    assert!(matches!(result, Err(AppError::SenderSessionStage { source, .. })
        if matches!(*source, AppError::ObservationScanIncomplete { entry_failures: 1 })));
    let mut stats = stats.lock().await;
    assert_eq!(stats.to_report(true).target_preserved_count, 1);
    let batch = stats.callback.outbox.prepare_batch().unwrap();
    assert!(
        batch
            .events
            .iter()
            .any(|event| event.message.contains("destination write failed"))
    );
    assert!(!stats.callback.diagnostics_incomplete);
    Ok(())
}
