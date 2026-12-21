//! 真实目录按页交付时，已消费的路径会从 base 消失。
use super::*;

async fn incremental(fixture: &Fixture, job: &str, old: &[Arc<ObservedEntry>]) -> Result<ClickHouseDatabase> {
    let first = fixture.open(job).await?;
    first.begin_copy_generation(&request("same", true)).await?;
    first.batch_insert_base_record(old).await?;
    first.commit_scan_generation().await?;
    first
        .finish_copy_generation(CopyGenerationPhase::Completed, None)
        .await?;
    let next = first.new_execution_scope();
    next.begin_copy_generation(&request("same", true)).await?;
    Ok(next)
}

async fn delete_while_reading(fixture: &Fixture) -> Result<()> {
    let mut old: Vec<_> = (0..257).map(|i| rename_entry(&format!("dir/{i:03}"), false)).collect();
    old.push(rename_entry("dir", true));
    let database = incremental(fixture, "pages", &old).await?;
    // 服务端硬限制验证宽记录有界；已交付路径在翻页之前从目录移除。
    let mut reader = database.clone();
    reader.sync_client = reader.sync_client.with_option("max_result_rows", "256");
    let mut candidates = reader.detect_deleted_items().await?;
    let mut batch = Vec::new();
    for entry in old {
        assert!(matches!(candidates.next().await?, Some(DeletionStatus::Deleted(actual)) if actual == *entry));
        batch.push(entry.path().as_str().to_owned());
        if batch.len() == 128 {
            database.batch_delete_base_record(&batch).await?;
            batch.clear();
        }
    }
    assert!(candidates.next().await?.is_none());
    database.batch_delete_base_record(&batch).await?;
    assert_eq!(database.get_count("base").await?, 0);
    Ok(())
}

#[tokio::test]
#[ignore = "需使用隔离的 ClickHouse 单机和双副本集群"]
async fn real_deletion_pages_keep_unprocessed_candidates() -> Result<()> {
    for cluster in [false, true] {
        let fixture = Fixture::new(cluster).await?;
        let result = async {
            delete_while_reading(&fixture).await?;
            late_rename(&fixture, false).await?;
            late_rename(&fixture, true).await?;
            multiple_rename_pages(&fixture, "move_pages", EntryKind::File).await?;
            multiple_rename_pages(&fixture, "directory_pages", EntryKind::Directory).await?;
            second_page_faults(&fixture).await
        }
        .await;
        let cleanup = fixture.cleanup().await;
        result?;
        cleanup?;
    }
    Ok(())
}

async fn late_rename(fixture: &Fixture, ambiguous: bool) -> Result<()> {
    let mut old: Vec<Arc<ObservedEntry>> = (0..256)
        .map(|i| {
            Arc::new(observation(
                BackendKind::Nfs,
                format!("b{i:03}").into(),
                EntryKind::File,
                7,
                [0, 11, 0],
                None,
                Some(format!("other-{i}").into_bytes()),
                None,
                None,
            ))
        })
        .collect();
    old.push(rename_entry("z", false));
    if ambiguous {
        old.push(rename_entry("a", false));
    }
    let mut database = incremental(fixture, &format!("late_{ambiguous}"), &old).await?;
    let changes = database
        .compare_catalogue_batch(&[rename_entry("new", false)], ComparisonMode::AwaitCopyAcknowledgement)
        .await?;
    assert!(changes.is_empty());
    database.sync_client = database.sync_client.with_option("max_result_rows", "256");
    let result = database.detect_deleted_items().await;
    if ambiguous {
        assert!(matches!(
            result,
            Err(DatabaseError::RenameAssociationInvalid {
                confirmed_paths: 2,
                observed_paths: 1,
                ..
            })
        ));
    } else {
        let mut candidates = result?;
        for entry in &old[..256] {
            assert!(matches!(candidates.next().await?, Some(DeletionStatus::Deleted(actual)) if actual == **entry));
        }
        assert!(
            matches!(candidates.next().await?, Some(DeletionStatus::Renamed(from, to))
            if from.path().as_str() == "z" && to.path().as_str() == "new")
        );
        assert!(candidates.next().await?.is_none());
    }
    Ok(())
}

async fn multiple_rename_pages(fixture: &Fixture, job: &str, kind: EntryKind) -> Result<()> {
    let entries = |prefix: &str| {
        (0..257)
            .map(|index| {
                Arc::new(observation(
                    BackendKind::Nfs,
                    format!("{prefix}/{index:03}").into(),
                    kind,
                    7,
                    [0, 11, 0],
                    None,
                    Some(format!("move-{index:03}").into_bytes()),
                    None,
                    None,
                ))
            })
            .collect::<Vec<_>>()
    };
    let old = entries("old");
    let new = entries("new");
    let mut database = incremental(fixture, job, &old).await?;
    for batch in new.chunks(128) {
        assert!(
            database
                .compare_catalogue_batch(batch, ComparisonMode::AwaitCopyAcknowledgement)
                .await?
                .is_empty()
        );
    }
    database.sync_client = database.sync_client.with_option("max_result_rows", "256");
    let mut candidates = database.detect_deleted_items().await?;
    // 处理文件前已能查询末页目录。翻页和排除已计划目录不能消耗这份映射。
    let plan = candidates.directory_moves();
    if kind == EntryKind::Directory {
        assert_eq!(plan.len(), 257);
        assert_eq!(plan.get("old/256"), Some(new[256].path()));
    } else {
        assert!(plan.is_empty());
    }
    for (old, new) in old.iter().zip(new.iter()) {
        assert!(
            matches!(candidates.next().await?,Some(DeletionStatus::Renamed(from,to)) if *from==**old && *to==**new)
        );
    }
    assert!(candidates.next().await?.is_none());
    if kind == EntryKind::Directory {
        assert_eq!(plan.get("old/000"), Some(new[0].path()));
    }
    Ok(())
}

async fn second_page_faults(fixture: &Fixture) -> Result<()> {
    let old: Vec<_> = (0..257).map(|i| rename_entry(&format!("file{i:03}"), false)).collect();
    let database = incremental(fixture, "page_fault", &old).await?;
    for mode in ["flash", "disconnect", "stall", "cancel"] {
        let (reader, queries) = database.with_query_cancellation()?;
        let execution = queries.execution();
        let token = CancellationToken::new();
        let monitor = DatabaseExecutionMonitor::start(queries, token.clone(), None)?;
        let mut candidates = with_scan_cancellation(token.clone(), Some(execution.clone()), async {
            let mut candidates = reader.detect_deleted_items().await?;
            for entry in &old[..256] {
                assert!(matches!(candidates.next().await?, Some(DeletionStatus::Deleted(actual)) if actual == **entry));
            }
            Ok::<_, DatabaseError>(candidates)
        })
        .await?;
        fixture
            .fault(match mode {
                "flash" | "disconnect" => "disconnect",
                _ => "stall",
            })
            .await?;
        let control = async {
            sleep(Duration::from_millis(250)).await;
            if mode == "flash" {
                fixture.fault("normal").await?;
            } else if mode == "cancel" {
                token.cancel();
            }
            Ok::<_, DatabaseError>(())
        };
        let started = Instant::now();
        let (result, controlled) = tokio::join!(
            timeout(
                Duration::from_secs(6),
                with_scan_cancellation(token.clone(), Some(execution.clone()), candidates.next())
            ),
            control
        );
        let elapsed = started.elapsed();
        fixture.fault("normal").await?;
        monitor.finish().await?;
        controlled?;
        let result = result.map_err(|_| DatabaseError::ConfigError("deletion page timed out".into()))?;
        eprintln!(
            "deletion-page cluster={} mode={mode} elapsed={elapsed:?}",
            fixture.config.cluster.is_some()
        );
        if mode == "flash" {
            assert!(matches!(result?, Some(DeletionStatus::Deleted(entry)) if entry == *old[256]));
            assert!(candidates.next().await?.is_none());
        } else {
            assert!(
                matches!(&result, Err(error) if error.is_confirmed_scan_cancellation()
                || error.is_transient_connectivity_failure()
                || matches!(error, DatabaseError::ScanTerminationUnconfirmed { .. })),
                "{result:?}"
            );
            if mode == "cancel" {
                assert!(elapsed < Duration::from_secs(1));
            } else {
                assert_eq!(execution.recovery_window(), Duration::from_secs(3));
                let detection = if mode == "stall" {
                    Duration::from_secs(1)
                } else {
                    Duration::ZERO
                };
                assert!(elapsed < detection + execution.recovery_window() + Duration::from_millis(750));
            }
        }
        assert_eq!(
            database
                .current_copy_generation()
                .await?
                .target_reconciliation_completed,
            Some(false)
        );
        assert_eq!(database.get_count("base").await?, 257);
    }
    Ok(())
}

async fn recover_versions(fixture: &Fixture) -> Result<()> {
    let descriptor = || {
        let mut descriptor = request("versions", true);
        descriptor.binding.target_history = true;
        descriptor
    };
    let version = |path: &str, i| {
        Arc::new(observation(
            BackendKind::S3,
            path.into(),
            EntryKind::File,
            1,
            [1; 3],
            None,
            None,
            None,
            Some((Some(format!("v{i:03}")), i == 256, false)),
        ))
    };
    let first = fixture.open("page_versions").await?;
    first.begin_copy_generation(&descriptor()).await?;
    let mut old = Vec::new();
    for path in ["active", "gone"] {
        old.extend((0..257).map(|i| version(path, i)));
    }
    old.push(version("tail", 0));
    first.batch_insert_base_record(&old).await?;
    first.commit_scan_generation().await?;
    first
        .finish_copy_generation(CopyGenerationPhase::Completed, None)
        .await?;
    let failed = first.new_execution_scope();
    failed.begin_copy_generation(&descriptor()).await?;
    let mut database = failed.new_execution_scope();
    assert_eq!(
        database.begin_copy_generation(&descriptor()).await?,
        CopyGenerationStatus::Recovering
    );
    database.batch_insert_base_record(&[version("active", 999)]).await?;
    database.sync_client = database.sync_client.with_option("max_result_rows", "256");

    // 接续失败代次仍要返回每个未处理版本，不能把路径当作唯一游标。
    let mut candidates = database.detect_deleted_items().await?;
    for entry in old {
        assert!(matches!(candidates.next().await?, Some(DeletionStatus::Deleted(actual)) if actual == *entry));
    }
    assert!(candidates.next().await?.is_none());

    // 单独验证重放模式。第一页全部退役，第二页和第三页的同一路径只交付一次。
    database.generation_lifecycle.lock().await.copy_recovery = true;
    let mut candidates = database.detect_deleted_items().await?;
    for path in ["gone", "tail"] {
        assert!(
            matches!(candidates.next().await?, Some(DeletionStatus::Deleted(actual)) if actual == *version(path, 0))
        );
    }
    assert!(candidates.next().await?.is_none());
    assert_eq!(database.get_count("base").await?, 259);
    let active: Vec<String> = database
        .sync_client
        .query("SELECT version_id FROM base_page_versions FINAL WHERE relative_path='active'")
        .fetch_all()
        .await?;
    assert_eq!(active, ["v999"]);
    Ok(())
}

#[tokio::test]
#[ignore = "需使用隔离的 ClickHouse 单机和双副本集群"]
async fn real_deletion_pages_retire_only_replayed_versions() -> Result<()> {
    for cluster in [false, true] {
        let fixture = Fixture::new(cluster).await?;
        let result = recover_versions(&fixture).await;
        let cleanup = fixture.cleanup().await;
        result?;
        cleanup?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "需使用隔离的 ClickHouse 单机和集群"]
async fn real_catalogue_roundtrips_and_deletes_4096_character_paths() -> Result<()> {
    for cluster in [false, true] {
        let fixture = Fixture::with_read_timeout(cluster, 15).await?;
        let result = async {
            let mut paths = Vec::new();
            for ch in ['a', '界', '🦀'] {
                for index in 0..4 {
                    let suffix = format!("/a'\\?{index}");
                    let path = format!("{}{suffix}", ch.to_string().repeat(4096 - suffix.chars().count()));
                    assert_eq!(path.chars().count(), 4096);
                    paths.push(path);
                }
            }
            paths.sort();
            let old: Vec<_> = paths.iter().map(|path| rename_entry(path, false)).collect();
            let mut database = incremental(&fixture, "long_paths", &old).await?;
            let mut candidates = database.detect_deleted_items().await?;
            for entry in old {
                assert!(matches!(candidates.next().await?, Some(DeletionStatus::Deleted(actual)) if actual == *entry));
            }
            assert!(candidates.next().await?.is_none());
            database.sync_client = database.sync_client.with_option("max_query_size", "65536");
            database.batch_delete_base_record(&paths[1..]).await?;
            let mut remaining = database.detect_deleted_items().await?;
            assert!(matches!(remaining.next().await?, Some(DeletionStatus::Deleted(actual)) if actual.path().as_str() == paths[0]));
            assert!(remaining.next().await?.is_none());
            Ok::<_, DatabaseError>(())
        }.await;
        let cleanup = fixture.cleanup().await;
        result?;
        cleanup?;
    }
    Ok(())
}
