// 集成测试代码：豁免 unwrap/expect deny
#![allow(clippy::unwrap_used, clippy::expect_used)]

#[path = "../../../tests/support/migration.rs"]
mod migration_fixtures;
#[path = "../../../tests/support/observed.rs"]
mod observed_fixtures;
#[cfg(test)]
mod clickhouse_integration_tests {
    // 标准库
    use super::migration_fixtures;
    use db::scan::ObservationTarget;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    // 外部crate
    use bytes::Bytes;
    use clickhouse::Client;
    use clickhouse::error::Error as ClickHouseError;
    // 内部模块
    use data_mover::model::{
        BackendIdentity, BackendKind, EntryKind, HistoryOrder, IdentityStrength, ObjectHistory, ObservedEntry,
        SourceIdentity, StoragePath,
    };
    use db::catalogue::ClickHouseDatabase;
    use db::scan::ScanResumeState;
    use db::scan::{ScanFinalEvent, ScanStore};
    use db::{ClickHouseConfig, DatabaseError, DeletionStatus};
    use task_model::observation::{ObservedItem, ObservedScanEvent};
    use task_model::{ChangeKind, GenerationCommitResult, ObservedEntryExt};
    use tokio::sync::mpsc;

    // 使用原子计数器确保每个测试用例都有唯一的job_id
    static TEST_COUNTER: AtomicUsize = AtomicUsize::new(0);

    async fn collect_final_events(store: &ScanStore, time: i64) -> db::Result<Vec<ScanFinalEvent>> {
        let mut pages = store.resolve_final_events(time).await?;
        let mut events = Vec::new();
        loop {
            let page = pages.next_page().await?;
            if page.is_empty() {
                return Ok(events);
            }
            events.extend(page);
        }
    }

    async fn deleted_items(database: &ClickHouseDatabase) -> Vec<DeletionStatus> {
        let mut candidates = database.detect_deleted_items().await.unwrap();
        let mut items = Vec::new();
        while let Some(status) = candidates.next().await.unwrap() {
            items.push(status);
        }
        items
    }

    fn generate_unique_job_id(prefix: &str) -> String {
        let counter = TEST_COUNTER.fetch_add(1, Ordering::SeqCst);
        let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
        format!("{}_{}_{}", prefix, counter, timestamp)
    }

    fn setup_test_db_with_job_id(job_id: &str) -> ClickHouseDatabase {
        let config = ClickHouseConfig {
            path_shard_dsns: None,
            mode: Default::default(),
            cluster: None,
            dsn: std::env::var("LAB_CLICKHOUSE_DSN").unwrap_or_else(|_| "http://10.131.9.11:8123".to_string()),
            dial_timeout: 10,
            read_timeout: 30,
            database: std::env::var("LAB_CLICKHOUSE_DATABASE").unwrap_or_else(|_| "default".to_string()),
            username: std::env::var("LAB_CLICKHOUSE_USER").unwrap_or_else(|_| "default".to_string()),
            password: std::env::var("LAB_CLICKHOUSE_PASSWORD")
                .ok()
                .filter(|value| !value.is_empty()),
        };

        ClickHouseDatabase::new(&config, job_id).unwrap()
    }

    fn lab_clickhouse_config(database: String) -> ClickHouseConfig {
        ClickHouseConfig {
            path_shard_dsns: None,
            mode: Default::default(),
            cluster: None,
            dsn: std::env::var("LAB_CLICKHOUSE_DSN").unwrap_or_else(|_| "http://10.131.9.11:8123".to_string()),
            dial_timeout: 10,
            read_timeout: 30,
            database,
            username: std::env::var("LAB_CLICKHOUSE_USER").unwrap_or_else(|_| "default".to_string()),
            password: std::env::var("LAB_CLICKHOUSE_PASSWORD")
                .ok()
                .filter(|value| !value.is_empty()),
        }
    }

    fn clickhouse_client(config: &ClickHouseConfig) -> Client {
        let mut client = Client::default()
            .with_url(&config.dsn)
            .with_database(config.database.clone())
            .with_user(config.username.clone());
        if let Some(password) = &config.password {
            client = client.with_password(password);
        }
        client
    }

    async fn table_names(config: &ClickHouseConfig) -> Vec<String> {
        clickhouse_client(config)
            .query("SELECT name FROM system.tables WHERE database=currentDatabase() ORDER BY name")
            .fetch_all::<String>()
            .await
            .unwrap()
    }

    async fn created_table_name(config: &ClickHouseConfig, before: &[String]) -> String {
        let mut added: Vec<_> = table_names(config)
            .await
            .into_iter()
            .filter(|name| !before.contains(name))
            .collect();
        assert_eq!(added.len(), 1, "one owned staging table must be created");
        added.pop().unwrap()
    }

    struct IsolatedDatabase {
        name: String,
        active: bool,
    }

    impl IsolatedDatabase {
        async fn cleanup(mut self) {
            self.active = false;
            cleanup_isolated_database(&self.name).await.unwrap();
        }
    }

    impl Drop for IsolatedDatabase {
        fn drop(&mut self) {
            if !self.active {
                return;
            }
            let database = self.name.clone();
            let _ = std::thread::spawn(move || {
                let Ok(runtime) = tokio::runtime::Builder::new_current_thread().enable_all().build() else {
                    return;
                };
                let _ = runtime.block_on(cleanup_isolated_database(&database));
            })
            .join();
        }
    }

    async fn setup_isolated_state_db(prefix: &str) -> (ClickHouseDatabase, ClickHouseConfig, String, IsolatedDatabase) {
        let database = generate_unique_job_id(prefix);
        let job_id = generate_unique_job_id("state_job");
        let admin_config = lab_clickhouse_config("default".to_string());
        clickhouse_client(&admin_config)
            .query(&format!("CREATE DATABASE `{database}`"))
            .execute()
            .await
            .unwrap();

        let config = lab_clickhouse_config(database.clone());
        let db = ClickHouseDatabase::new(&config, &job_id).unwrap();
        (
            db,
            config,
            job_id,
            IsolatedDatabase {
                name: database,
                active: true,
            },
        )
    }

    async fn cleanup_isolated_database(database: &str) -> std::result::Result<(), clickhouse::error::Error> {
        let config = lab_clickhouse_config("default".to_string());
        clickhouse_client(&config)
            .query(&format!("DROP DATABASE IF EXISTS `{database}`"))
            .execute()
            .await
    }

    // 测试清理辅助函数
    async fn cleanup_test_tables(db: &ClickHouseDatabase, job_id: &str) -> Result<(), DatabaseError> {
        let base_table = format!("{}_{}", db::SCAN_BASE_TABLE_BASE_NAME, job_id);
        let state_table = format!("{}_{}", db::SCAN_STATE_TABLE_BASE_NAME, job_id);
        let incremental_table = format!("{}_{}", db::INCREMENTAL_SCAN_TABLE_BASE_NAME, job_id);

        let _ = db.drop_table_by_name(&base_table).await;
        let _ = db.drop_table_by_name(&state_table).await;
        let _ = db.drop_table_by_name(&incremental_table).await;

        // 清理临时表（如果有）
        let _ = db
            .drop_tables_with_prefix(&format!("{}_{}", db::SCAN_TEMP_TABLE_BASE_NAME, job_id))
            .await;
        let _ = db.drop_tables_with_prefix("temp_files_").await;
        let _ = db.drop_tables_with_prefix("exclude_").await;

        Ok(())
    }

    /// 构造 NASEntry 的 ObservedEntry，只需指定差异字段
    fn make_nas(rel_path: &str, size: u64, mtime: i64, fh: Option<&[u8]>) -> ObservedEntry {
        {
            let fixture_path: std::path::PathBuf = PathBuf::from(rel_path);
            crate::observed_fixtures::observation(
                data_mover::model::BackendKind::Nfs,
                fixture_path,
                data_mover::model::EntryKind::File,
                size,
                [mtime, mtime, mtime],
                Some(data_mover::model::OwnershipMode {
                    mode: 0o644,
                    uid: 1000,
                    gid: 1000,
                }),
                (fh.map(Bytes::copy_from_slice)).map(|handle| handle.to_vec()),
                None,
                None,
            )
        }
    }

    /// 构造 S3Entry 的 ObservedEntry
    fn make_s3(rel_path: &str, size: u64, mtime: i64, version_id: Option<&str>) -> ObservedEntry {
        {
            let fixture_path: std::path::PathBuf = (rel_path.to_string()).into();
            crate::observed_fixtures::observation(
                data_mover::model::BackendKind::S3,
                fixture_path,
                data_mover::model::EntryKind::File,
                size,
                [0, mtime, 0],
                None,
                None,
                None,
                Some((version_id.map(String::from), true, false)),
            )
        }
    }

    #[tokio::test]
    #[ignore = "requires a real ClickHouse service"]
    async fn scan_resume_persists_cursor_generation_and_idempotent_events() {
        use db::scan::{ABANDONED, FINALIZING, RUNNING, ScanResumeState};
        use task_model::StorageEntryMessage;
        let (database, config, job, cleanup) = setup_isolated_state_db("resume_state").await;
        database.initialize().await.unwrap();
        database
            .create_table(db::INCREMENTAL_SCAN_TABLE_BASE_NAME)
            .await
            .unwrap();
        let generation = database.begin_scan_generation().await.unwrap();
        let mut state = ScanResumeState {
            id: 1,
            schema_version: ScanResumeState::SCHEMA_VERSION,
            version: 1,
            request_key: "binding".into(),
            generation,
            incremental: true,
            phase: RUNNING,
            event_time: 123_456_789,
            filter_time_anchor: 0,
            observed_entries: 10,
            checkpoint: vec![1, 2, 3],
            statistics: r#"{"extension_stats":{"txt":[7,1]}}"#.into(),
            baseline_snapshot: String::new(),
            checkpoint_snapshot: String::new(),
        };
        assert!(database.load_resume_state().await.unwrap().is_none());
        database.save_resume_state(&state).await.unwrap();
        drop(database);
        let database = ClickHouseDatabase::new(&config, &job).unwrap();
        let loaded = database.load_resume_state().await.unwrap().unwrap();
        assert_eq!(loaded.checkpoint, state.checkpoint);
        assert_eq!(loaded.statistics, state.statistics);
        assert!(!database.restore_resume_generation(&loaded).await.unwrap());
        let event = StorageEntryMessage::New(Arc::new(make_nas("file", 3, 0, None)).into());
        database
            .write_resume_events(&[event.clone()], state.event_time)
            .await
            .unwrap();
        database.write_resume_events(&[event], state.event_time).await.unwrap();
        let count = clickhouse_client(&config)
            .query(&format!(
                "SELECT count() FROM incremental_{} FINAL",
                utils::sanitize_job_id(&job)
            ))
            .fetch_one::<u64>()
            .await
            .unwrap();
        assert_eq!(count, 1);
        let versions = [
            StorageEntryMessage::New(Arc::new(make_s3("history-key", 1, 0, Some("v1"))).into()),
            StorageEntryMessage::New(Arc::new(make_s3("history-key", 2, 0, Some("v2"))).into()),
        ];
        database.write_resume_events(&versions, state.event_time).await.unwrap();
        database
            .write_resume_events(&versions[1..], state.event_time)
            .await
            .unwrap();
        let version_count = clickhouse_client(&config)
            .query(&format!(
                "SELECT count() FROM incremental_{} FINAL WHERE relative_path='history-key'",
                utils::sanitize_job_id(&job)
            ))
            .fetch_one::<u64>()
            .await
            .unwrap();
        assert_eq!(version_count, 2, "S3 versions must not collapse or duplicate on replay");
        let large: Vec<_> = (0..600)
            .map(|index| {
                StorageEntryMessage::New(
                    Arc::new(make_nas(&format!("bulk_{index}_{}", "x".repeat(1024)), 1, 0, None)).into(),
                )
            })
            .collect();
        database.write_resume_events(&large, state.event_time).await.unwrap();
        database
            .write_resume_events(&large[300..], state.event_time)
            .await
            .unwrap();
        let count = clickhouse_client(&config)
            .query(&format!(
                "SELECT count() FROM incremental_{} FINAL WHERE startsWith(relative_path, 'bulk_')",
                utils::sanitize_job_id(&job)
            ))
            .fetch_one::<u64>()
            .await
            .unwrap();
        assert_eq!(
            count, 600,
            "large batches must use bounded SQL and replay without duplicates"
        );
        let entries: Vec<_> = large
            .iter()
            .filter_map(|message| match message {
                StorageEntryMessage::New(entry) => Some(entry.clone()),
                _ => None,
            })
            .collect();
        database.batch_insert_completed_records(&entries).await.unwrap();
        let paths: Vec<_> = entries
            .iter()
            .map(|entry| entry.get_relative_path().to_string_lossy().into_owned())
            .collect();
        database
            .delete_resume_entries(&paths.into_iter().map(|path| (path, String::new())).collect::<Vec<_>>())
            .await
            .unwrap();
        assert_eq!(database.get_count(db::SCAN_BASE_TABLE_BASE_NAME).await.unwrap(), 0);
        // 同 key 删除一个历史版本，必须保留另一个存活版本，重放删除也必须幂等。
        let history = vec![
            Arc::new(make_s3("history-key", 1, 0, Some("v1"))),
            Arc::new(make_s3("history-key", 2, 0, Some("v2"))),
        ];
        database.write_resume_base_records(&history).await.unwrap();
        for _ in 0..2 {
            database
                .delete_resume_entries(&[("history-key".into(), "v1".into())])
                .await
                .unwrap();
        }
        let remaining = clickhouse_client(&config)
            .query(&format!(
                "SELECT version_id FROM base_{} FINAL WHERE relative_path='history-key'",
                utils::sanitize_job_id(&job)
            ))
            .fetch_all::<String>()
            .await
            .unwrap();
        assert_eq!(remaining, vec!["v2"]);
        assert!(database.resume_event_epoch(0).await.unwrap() > state.event_time);
        state.phase = FINALIZING;
        state.advance().unwrap();
        database.save_resume_state(&state).await.unwrap();
        ScanStore::new(&config, &job)
            .unwrap()
            .commit_scan_generation(&state, &mut GenerationCommitResult::NotCommitted)
            .await
            .unwrap();
        drop(database);
        let database = ClickHouseDatabase::new(&config, &job).unwrap();
        assert!(database.restore_resume_generation(&state).await.unwrap());
        database.abandon_scan_resume().await.unwrap();
        let abandoned = database.load_resume_state().await.unwrap().unwrap();
        assert_eq!(abandoned.phase, ABANDONED);
        assert!(abandoned.checkpoint.is_empty());
        assert!(abandoned.statistics.is_empty());
        cleanup.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn native_single_candidate_cache_keeps_current_content_and_deletions() {
        let (_database, config, job, cleanup) = setup_isolated_state_db("candidate_cache").await;
        let store = ScanStore::new(&config, &job).unwrap();
        store.initialize().await.unwrap();
        store.prepare_incremental().await.unwrap();
        store.load_resume_state().await.unwrap();
        let generation = store.begin_scan_generation(10).await.unwrap().generation;
        let state = ScanResumeState {
            id: 1,
            schema_version: ScanResumeState::SCHEMA_VERSION,
            version: 1,
            request_key: "cache".into(),
            generation,
            incremental: true,
            phase: 0,
            event_time: 10,
            filter_time_anchor: 0,
            observed_entries: 0,
            checkpoint: Vec::new(),
            statistics: String::new(),
            baseline_snapshot: String::new(),
            checkpoint_snapshot: String::new(),
        };
        store.save_resume_state(&state).await.unwrap();
        let backend = BackendIdentity::new(BackendKind::Nfs, "single-cache").unwrap();
        let observation = |size| {
            Arc::new(
                ObservedEntry::new(
                    StoragePath::new("added").unwrap(),
                    EntryKind::File,
                    Some(size),
                    None,
                    SourceIdentity::new(backend.clone(), IdentityStrength::StableWithinBackend, b"cache-id").unwrap(),
                )
                .unwrap(),
            )
        };
        let added = observation(17);
        let candidates = [ObservedScanEvent::Candidate(ObservedItem {
            entry: added.clone(),
            version_index: None,
        })];
        store.write_resume_events(&candidates, 10).await.unwrap();
        store
            .write_observations(&[added], ObservationTarget::Incremental(&candidates))
            .await
            .unwrap();
        let hash = clickhouse_client(&config)
            .query(&format!(
                "SELECT metadata_hash FROM {} FINAL WHERE relative_path='added'",
                format!("base_{}", utils::sanitize_job_id(&job))
            ))
            .fetch_one::<Option<String>>()
            .await
            .unwrap();
        assert!(hash.is_some_and(|digest| digest.len() == 64));
        let events = collect_final_events(&store, 10).await.unwrap();
        assert!(
            matches!(events.as_slice(),[ScanFinalEvent::Added(row)] if row.size==17 && row.current_state==generation)
        );
        store
            .write_observations(&[observation(99)], ObservationTarget::Incremental(&candidates))
            .await
            .unwrap();
        let events = collect_final_events(&store, 10).await.unwrap();
        assert!(matches!(events.as_slice(),[ScanFinalEvent::Added(row)] if row.size==99));
        store
            .write_observations(&[observation(99)], ObservationTarget::Checkpointed)
            .await
            .unwrap();
        let hash = clickhouse_client(&config)
            .query(&format!(
                "SELECT metadata_hash FROM {} FINAL WHERE relative_path='added'",
                format!("base_{}", utils::sanitize_job_id(&job))
            ))
            .fetch_one::<Option<String>>()
            .await
            .unwrap();
        assert!(hash.is_none(), "非候选原生写入必须清空旧摘要");
        let events = collect_final_events(&store, 10).await.unwrap();
        assert!(matches!(events.as_slice(),[ScanFinalEvent::Added(row)] if row.size==99));
        clickhouse_client(&config)
            .with_option("mutations_sync", "2")
            .query(&format!(
                "ALTER TABLE {} DELETE WHERE relative_path='added'",
                format!("base_{}", utils::sanitize_job_id(&job))
            ))
            .execute()
            .await
            .unwrap();
        assert!(collect_final_events(&store, 10).await.unwrap().is_empty());
        cleanup.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn native_single_fresh_schema_includes_candidate_hash_on_all_tables() {
        let (_database, config, job, cleanup) = setup_isolated_state_db("cache_schema").await;
        let mut store = ScanStore::new(&config, &job).unwrap();
        store.load_resume_state().await.unwrap();
        store.initialize().await.unwrap();
        store.prepare_incremental().await.unwrap();
        store.begin_resume_batch(&[]).await.unwrap();
        let client = clickhouse_client(&config);
        let count = client
            .query("SELECT count() FROM system.columns WHERE database=currentDatabase() AND name='metadata_hash'")
            .fetch_one::<u64>()
            .await
            .unwrap();
        assert_eq!(count, 3);
        let definitions = client
            .query("SELECT create_table_query FROM system.tables WHERE database=currentDatabase() AND engine IN ('MergeTree','ReplacingMergeTree')")
            .fetch_all::<String>()
            .await
            .unwrap();
        assert_eq!(definitions.len(), 5);
        for definition in definitions {
            assert!(
                definition
                    .replace(' ', "")
                    .contains("non_replicated_deduplication_window=10000"),
                "原生写入表必须由建表契约提供去重窗口: {definition}"
            );
        }
        cleanup.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn native_single_key_prefilters_keep_rename_addition_and_deletion_facts() {
        let (_database, config, job, cleanup) = setup_isolated_state_db("native_key_filter").await;
        let backend = BackendIdentity::new(BackendKind::Nfs, "single-native-keys").unwrap();
        let observation = |path: &str, size: u64, identity: &[u8]| {
            Arc::new(
                ObservedEntry::new(
                    StoragePath::new(path).unwrap(),
                    EntryKind::File,
                    Some(size),
                    None,
                    SourceIdentity::new(backend.clone(), IdentityStrength::StableWithinBackend, identity).unwrap(),
                )
                .unwrap(),
            )
        };
        let mut store = ScanStore::new(&config, &job).unwrap();
        store.initialize().await.unwrap();
        store.prepare_incremental().await.unwrap();
        store.load_resume_state().await.unwrap();
        let mut state = ScanResumeState {
            id: 1,
            schema_version: ScanResumeState::SCHEMA_VERSION,
            version: 1,
            request_key: "native-single".into(),
            generation: store.begin_scan_generation(10).await.unwrap().generation,
            incremental: false,
            phase: 0,
            event_time: 10,
            filter_time_anchor: 0,
            observed_entries: 0,
            checkpoint: Vec::new(),
            statistics: String::new(),
            baseline_snapshot: String::new(),
            checkpoint_snapshot: String::new(),
        };
        store.save_resume_state(&state).await.unwrap();
        store
            .write_observations(
                &[
                    observation("old", 17, b"rename"),
                    observation("gone", 23, b"deleted"),
                    observation("keep", 1, b"keep"),
                ],
                ObservationTarget::Checkpointed,
            )
            .await
            .unwrap();
        state.phase = 1;
        state.advance().unwrap();
        store.save_resume_state(&state).await.unwrap();
        store
            .commit_scan_generation(&state, &mut GenerationCommitResult::NotCommitted)
            .await
            .unwrap();
        let next = store.begin_scan_generation(20).await.unwrap();
        // 单机 begin 会把旧的 FINALIZING 标记为已放弃，必须从回读的新版本继续。
        assert_eq!(next.previous_version, state.version + 1);
        assert_eq!(next.event_time, 20);
        state.version = next.previous_version;
        state.generation = next.generation;
        state.incremental = true;
        state.phase = 0;
        state.event_time = next.event_time;
        state.advance().unwrap();
        store.save_resume_state(&state).await.unwrap();
        let current = vec![
            observation("renamed", 17, b"rename"),
            observation("added", 2, b"new"),
            observation("keep", 1, b"keep"),
        ];
        store.begin_resume_batch(&current).await.unwrap();
        let events = store.detect_resume_batch_events(&current).await.unwrap();
        store.write_resume_events(&events, state.event_time).await.unwrap();
        store
            .write_observations(&current, ObservationTarget::Checkpointed)
            .await
            .unwrap();
        state.phase = 1;
        state.advance().unwrap();
        store.save_resume_state(&state).await.unwrap();
        let before_finalize = store.resume_statistics(state.generation, None).await.unwrap();
        let final_events = collect_final_events(&store, state.event_time).await.unwrap();
        assert_eq!(final_events.len(), 3);
        assert!(final_events.iter().any(|event|matches!(event,ScanFinalEvent::Renamed{from_path,to,..} if from_path=="old" && to.relative_path=="renamed" && to.size==17)));
        assert!(
            final_events.iter().any(
                |event| matches!(event,ScanFinalEvent::Added(item) if item.relative_path=="added" && item.size==2)
            )
        );
        assert!(
            final_events.iter().any(
                |event| matches!(event,ScanFinalEvent::Deleted(item) if item.relative_path=="gone" && item.size==23)
            )
        );
        store.write_final_events(&final_events, state.event_time).await.unwrap();
        let keys: Vec<_> = final_events.iter().filter_map(ScanFinalEvent::deletion_key).collect();
        store.delete_resume_entries(&keys).await.unwrap();
        store.cleanup_candidates(state.event_time).await.unwrap();
        assert!(collect_final_events(&store, state.event_time).await.unwrap().is_empty());
        let rows = clickhouse_client(&config)
            .query(&format!(
                "SELECT relative_path,size FROM base_{} FINAL ORDER BY relative_path",
                utils::sanitize_job_id(&job)
            ))
            .fetch_all::<(String, u64)>()
            .await
            .unwrap();
        assert_eq!(
            rows,
            vec![("added".into(), 2), ("keep".into(), 1), ("renamed".into(), 17)]
        );
        assert_eq!(
            store
                .resume_statistics(state.generation, Some(state.event_time))
                .await
                .unwrap()
                .summary
                .files,
            3
        );
        let after_finalize = store
            .resume_statistics(state.generation, Some(state.event_time))
            .await
            .unwrap();
        assert_eq!(before_finalize.summary, after_finalize.summary);
        assert_eq!(before_finalize.extensions, after_finalize.extensions);
        assert_eq!(before_finalize.ages, after_finalize.ages);
        assert_eq!(before_finalize.sizes, after_finalize.sizes);
        assert_eq!(
            store.resume_event_statistics(state.event_time).await.unwrap(),
            after_finalize.events
        );
        state.phase = db::scan::FINALIZING;
        state.advance().unwrap();
        store.save_resume_state(&state).await.unwrap();
        store
            .commit_scan_generation(&state, &mut GenerationCommitResult::NotCommitted)
            .await
            .unwrap();
        store.cleanup_resume_batch().await.unwrap();
        cleanup.cleanup().await;
    }

    /// 批量生成 NASEntry（用于模拟大 base 表场景）
    fn make_nas_batch(prefix: &str, count: usize, mtime: i64) -> Vec<Arc<ObservedEntry>> {
        (0..count)
            .map(|i| Arc::new(make_nas(&format!("{}/{}.dat", prefix, i), 1024, mtime, None)))
            .collect()
    }

    // ═══ 2.1 基础 CRUD ═══

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn query_scan_state_returns_none_when_state_table_is_empty() {
        let (db, _, _, database) = setup_isolated_state_db("state_empty").await;
        db.create_scan_state_table().await.unwrap();

        assert_eq!(db.query_scan_state().await.unwrap(), None);

        database.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn query_scan_state_returns_persisted_zero_and_one_from_new_adapters() {
        let (db, config, job_id, database) = setup_isolated_state_db("state_values").await;
        db.create_scan_state_table().await.unwrap();
        db.insert_scan_state(0).await.unwrap();

        let fresh_db = ClickHouseDatabase::new(&config, &job_id).unwrap();
        assert_eq!(fresh_db.query_scan_state().await.unwrap(), Some(0));
        assert_eq!(fresh_db.begin_scan_generation().await.unwrap(), 1);

        db.insert_scan_state(1).await.unwrap();
        let fresh_db = ClickHouseDatabase::new(&config, &job_id).unwrap();
        assert_eq!(fresh_db.query_scan_state().await.unwrap(), Some(1));

        database.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn begin_from_committed_one_returns_zero_without_persisting() {
        let (db, config, job_id, database) = setup_isolated_state_db("begin_one").await;
        db.create_scan_base_table().await.unwrap();
        db.create_scan_state_table().await.unwrap();
        db.insert_scan_state(1).await.unwrap();

        assert_eq!(db.begin_scan_generation().await.unwrap(), 0);
        let fresh_db = ClickHouseDatabase::new(&config, &job_id).unwrap();
        assert_eq!(fresh_db.query_scan_state().await.unwrap(), Some(1));

        database.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn an_identity_sorted_scan_table_is_rejected_without_removing_its_records() {
        let (database, config, job, isolated) = setup_isolated_state_db("old_identity_key").await;
        let table = format!("base_{job}");
        let client = clickhouse_client(&config);
        client.query(&format!("CREATE TABLE {table} (relative_path String,version_id String,identity_key String,size UInt64) ENGINE=ReplacingMergeTree ORDER BY(relative_path,version_id,identity_key)")).execute().await.unwrap();
        client
            .query(&format!("INSERT INTO {table} VALUES ('kept','','old-source',4096)"))
            .execute()
            .await
            .unwrap();
        database.load_resume_state().await.unwrap();
        let state = ScanResumeState {
            id: 1,
            schema_version: ScanResumeState::SCHEMA_VERSION,
            version: 1,
            request_key: "old-active".into(),
            generation: 1,
            incremental: false,
            phase: 0,
            event_time: 123,
            filter_time_anchor: 0,
            observed_entries: 1,
            checkpoint: vec![1],
            statistics: String::new(),
            baseline_snapshot: String::new(),
            checkpoint_snapshot: String::new(),
        };
        database.save_resume_state(&state).await.unwrap();
        let saved = database.load_resume_state().await.unwrap().unwrap();
        assert!(saved.active());
        let resumed_error = database.restore_resume_generation(&saved).await.unwrap_err();
        assert!(
            matches!(resumed_error, DatabaseError::ConfigError(message) if message.contains("clear this scan job"))
        );
        let error = database.create_scan_base_table().await.unwrap_err();
        assert!(matches!(error, DatabaseError::ConfigError(message) if message.contains("clear this scan job")));
        assert_eq!(
            client
                .query(&format!("SELECT count() FROM {table} FINAL"))
                .fetch_one::<u64>()
                .await
                .unwrap(),
            1
        );
        isolated.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn a_replaced_source_identity_does_not_duplicate_the_current_path() {
        let (database, config, job, isolated) = setup_isolated_state_db("replaced_identity").await;
        database.create_scan_base_table().await.unwrap();
        database.create_scan_state_table().await.unwrap();
        database.insert_scan_state(0).await.unwrap();
        let backend = BackendIdentity::new(BackendKind::Cifs, "identity-reconnect-fixture").unwrap();
        let mut observations = Vec::new();
        for (identity, size) in [(b"original".as_slice(), 4096), (b"replacement".as_slice(), 8192)] {
            let source = SourceIdentity::new(backend.clone(), IdentityStrength::StableWithinBackend, identity).unwrap();
            let entry = ObservedEntry::new(
                StoragePath::new("nested/file").unwrap(),
                EntryKind::File,
                Some(size),
                None,
                source,
            )
            .unwrap();
            let entry = Arc::new(entry);
            database
                .batch_insert_base_record(std::slice::from_ref(&entry))
                .await
                .unwrap();
            observations.push(entry);
        }
        let table = format!("base_{job}");
        let rows = clickhouse_client(&config)
            .query(&format!("SELECT count(),sum(size) FROM {table} FINAL"))
            .fetch_one::<(u64, u64)>()
            .await
            .unwrap();
        assert_eq!(
            rows,
            (1, 8192),
            "one live path/version must keep the latest observation after identity changes"
        );
        let stored = catalogue_entries(&database).await;
        assert_eq!(stored.len(), 1);
        assert_eq!(&stored[0], observations[1].as_ref());
        assert_ne!(stored[0].identity_key(), observations[0].identity_key());
        isolated.cleanup().await;
    }

    async fn catalogue_entries(database: &ClickHouseDatabase) -> Vec<ObservedEntry> {
        let (sender, mut receiver) = mpsc::channel(4);
        database.query_storage_entry(None, None, None, sender).await.unwrap();
        let mut entries = Vec::new();
        while let Some(entry) = receiver.recv().await {
            entries.push(entry);
        }
        entries
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn native_catalogue_round_trips_updated_and_empty_generations() {
        let (mut database, _, _, isolated) = setup_isolated_state_db("native_generations").await;
        database.initialize().await.unwrap();
        let backend = BackendIdentity::new(BackendKind::Local, "clickhouse-fixture").unwrap();
        let identity = SourceIdentity::new(backend, IdentityStrength::PathScoped, b"nested/file").unwrap();
        let entry = Arc::new(
            ObservedEntry::new(
                StoragePath::new("nested/file").unwrap(),
                EntryKind::File,
                Some(4096),
                None,
                identity.clone(),
            )
            .unwrap(),
        );
        database.begin_scan_generation().await.unwrap();
        database
            .batch_insert_base_record(std::slice::from_ref(&entry))
            .await
            .unwrap();
        database.commit_scan_generation().await.unwrap();
        assert_eq!(catalogue_entries(&database).await, vec![entry.as_ref().clone()]);

        let changed = Arc::new(
            ObservedEntry::new(
                StoragePath::new("nested/file").unwrap(),
                EntryKind::File,
                Some(8192),
                None,
                identity,
            )
            .unwrap(),
        );
        database.begin_scan_generation().await.unwrap();
        database.create_scan_temporary_table().await.unwrap();
        database
            .batch_insert_temp_record(std::slice::from_ref(&changed))
            .await
            .unwrap();
        let changes: Vec<_> = database.detect_changed_items().await.unwrap().collect();
        assert_eq!(changes, vec![(changed.as_ref().clone(), ChangeKind::DataOnly)]);
        database.insert_temp_to_base_table(&[]).await.unwrap();
        database.commit_scan_generation().await.unwrap();
        database.drop_scan_temporary_table().await.unwrap();
        assert_eq!(catalogue_entries(&database).await, vec![changed.as_ref().clone()]);

        database.begin_scan_generation().await.unwrap();
        database.create_scan_temporary_table().await.unwrap();
        let deleted: Vec<_> = deleted_items(&database).await;
        assert!(matches!(&deleted[..], [DeletionStatus::Deleted(entry)] if entry == changed.as_ref()));
        database
            .batch_delete_base_record(&["nested/file".into()])
            .await
            .unwrap();
        database.commit_scan_generation().await.unwrap();
        database.drop_scan_temporary_table().await.unwrap();
        assert!(catalogue_entries(&database).await.is_empty());
        isolated.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn uncommitted_adapter_retry_reuses_working_generation() {
        let (adapter_a, config, job_id, database) = setup_isolated_state_db("begin_retry").await;
        adapter_a.initialize().await.unwrap();
        assert_eq!(adapter_a.begin_scan_generation().await.unwrap(), 1);
        drop(adapter_a);

        let adapter_b = ClickHouseDatabase::new(&config, &job_id).unwrap();
        assert_eq!(adapter_b.begin_scan_generation().await.unwrap(), 1);
        drop(adapter_b);
        let adapter_c = ClickHouseDatabase::new(&config, &job_id).unwrap();
        assert_eq!(adapter_c.query_scan_state().await.unwrap(), Some(0));
        let physical_rows = clickhouse_client(&config)
            .query(&format!("SELECT count() FROM state_{job_id}"))
            .fetch_one::<u64>()
            .await
            .unwrap();
        assert_eq!(physical_rows, 1);

        database.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn retry_rebases_uncommitted_rows_before_detecting_deletions() {
        let (adapter_a, config, job_id, database) = setup_isolated_state_db("retry_rebase").await;
        adapter_a.initialize().await.unwrap();
        let survivor = Arc::new(make_nas("survivor.dat", 10, 1_700_000_000, None));
        let deleted = Arc::new(make_nas("deleted.dat", 20, 1_700_000_000, None));
        adapter_a
            .batch_insert_base_record(&[Arc::clone(&survivor), Arc::clone(&deleted)])
            .await
            .unwrap();

        assert_eq!(adapter_a.begin_scan_generation().await.unwrap(), 1);
        adapter_a
            .batch_insert_base_record(&[Arc::clone(&survivor), Arc::clone(&deleted)])
            .await
            .unwrap();
        drop(adapter_a);

        let adapter_b = ClickHouseDatabase::new(&config, &job_id).unwrap();
        assert_eq!(adapter_b.begin_scan_generation().await.unwrap(), 1);
        adapter_b.batch_insert_base_record(&[survivor]).await.unwrap();
        let detected: Vec<_> = deleted_items(&adapter_b).await;

        assert_eq!(detected.len(), 1);
        assert!(matches!(
            &detected[0],
            DeletionStatus::Deleted(entry) if entry.get_relative_path() == PathBuf::from("deleted.dat")
        ));
        assert_eq!(adapter_b.query_scan_state().await.unwrap(), Some(0));

        database.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn begun_batch_uses_working_generation_and_commit_is_idempotent() {
        let (mut db, config, job_id, database) = setup_isolated_state_db("begin_batch_commit").await;
        db.initialize().await.unwrap();
        assert_eq!(db.begin_scan_generation().await.unwrap(), 1);

        let record = Arc::new(make_nas("working.dat", 9, 1_700_000_000, None));
        db.batch_insert_base_record(&[record]).await.unwrap();
        let client = clickhouse_client(&config);
        let stamped_generation = client
            .query(&format!(
                "SELECT current_state FROM base_{job_id} FINAL WHERE relative_path = 'working.dat'"
            ))
            .fetch_one::<u8>()
            .await
            .unwrap();
        assert_eq!(stamped_generation, 1);
        let before = table_names(&config).await;
        db.create_scan_temporary_table().await.unwrap();
        let temp_table = created_table_name(&config, &before).await;
        let temp_record = Arc::new(make_nas("temp-working.dat", 11, 1_700_000_001, None));
        db.batch_insert_temp_record(&[temp_record]).await.unwrap();
        let temp_generation = client
            .query(&format!(
                "SELECT current_state FROM {temp_table} WHERE relative_path = 'temp-working.dat'"
            ))
            .fetch_one::<u8>()
            .await
            .unwrap();
        assert_eq!(temp_generation, 1);
        let fresh_db = ClickHouseDatabase::new(&config, &job_id).unwrap();
        assert_eq!(fresh_db.query_scan_state().await.unwrap(), Some(0));

        let rows_before_commit = client
            .query(&format!("SELECT count() FROM state_{job_id}"))
            .fetch_one::<u64>()
            .await
            .unwrap();
        let (first_commit, second_commit) = tokio::join!(db.commit_scan_generation(), db.commit_scan_generation());
        first_commit.unwrap();
        second_commit.unwrap();
        assert_eq!(fresh_db.query_scan_state().await.unwrap(), Some(1));
        let rows_after_commit = client
            .query(&format!("SELECT count() FROM state_{job_id}"))
            .fetch_one::<u64>()
            .await
            .unwrap();
        assert_eq!(rows_after_commit, rows_before_commit + 1);
        db.commit_scan_generation().await.unwrap();
        let rows_after_repeat = client
            .query(&format!("SELECT count() FROM state_{job_id}"))
            .fetch_one::<u64>()
            .await
            .unwrap();
        assert_eq!(rows_after_repeat, rows_after_commit);

        database.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn commit_before_begin_is_rejected_without_persisting() {
        let (db, config, job_id, database) = setup_isolated_state_db("commit_without_begin").await;
        db.initialize().await.unwrap();

        let error = db.commit_scan_generation().await.unwrap_err();
        assert!(matches!(error, DatabaseError::TransactionError(_)));
        let fresh_db = ClickHouseDatabase::new(&config, &job_id).unwrap();
        assert_eq!(fresh_db.query_scan_state().await.unwrap(), Some(0));
        let physical_rows = clickhouse_client(&config)
            .query(&format!("SELECT count() FROM state_{job_id}"))
            .fetch_one::<u64>()
            .await
            .unwrap();
        assert_eq!(physical_rows, 1);

        database.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn invalid_persisted_generation_rejects_begin_and_commit() {
        let (db, config, job_id, database) = setup_isolated_state_db("begin_invalid_generation").await;
        db.create_scan_state_table().await.unwrap();
        db.insert_scan_state(2).await.unwrap();

        let error = db.begin_scan_generation().await.unwrap_err();
        assert!(matches!(error, DatabaseError::ConversionError(_)));
        let error = db.commit_scan_generation().await.unwrap_err();
        assert!(matches!(error, DatabaseError::TransactionError(_)));
        let fresh_db = ClickHouseDatabase::new(&config, &job_id).unwrap();
        assert_eq!(fresh_db.query_scan_state().await.unwrap(), Some(2));

        database.cleanup().await;
    }

    #[tokio::test]
    async fn failed_begin_does_not_enable_commit() {
        let config = ClickHouseConfig {
            path_shard_dsns: None,
            mode: Default::default(),
            cluster: None,
            dsn: "http://127.0.0.1:1".to_string(),
            dial_timeout: 1,
            read_timeout: 1,
            database: "default".to_string(),
            username: "default".to_string(),
            password: None,
        };
        let db = ClickHouseDatabase::new(&config, "failed_begin").unwrap();

        assert!(matches!(
            db.begin_scan_generation().await.unwrap_err(),
            DatabaseError::ClickHouseError(ClickHouseError::Network(_))
        ));
        assert!(matches!(
            db.commit_scan_generation().await.unwrap_err(),
            DatabaseError::TransactionError(_)
        ));
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn failed_rebegin_clears_previous_working_generation() {
        let (db, _, job_id, database) = setup_isolated_state_db("failed_rebegin").await;
        db.initialize().await.unwrap();
        assert_eq!(db.begin_scan_generation().await.unwrap(), 1);
        db.drop_table_by_name(&format!("state_{job_id}")).await.unwrap();

        assert!(matches!(
            db.begin_scan_generation().await.unwrap_err(),
            DatabaseError::ClickHouseError(ClickHouseError::BadResponse(ref message)) if message.contains("UNKNOWN_TABLE")
        ));
        assert!(matches!(
            db.commit_scan_generation().await.unwrap_err(),
            DatabaseError::TransactionError(_)
        ));

        database.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn query_scan_state_preserves_missing_table_as_database_error() {
        let (db, _, _, database) = setup_isolated_state_db("state_missing_table").await;

        let error = db.query_scan_state().await.unwrap_err();
        assert!(
            matches!(error, DatabaseError::ClickHouseError(ClickHouseError::BadResponse(ref message)) if message.contains("UNKNOWN_TABLE"))
        );

        database.cleanup().await;
    }

    #[tokio::test]
    async fn query_scan_state_preserves_connection_error() {
        let config = ClickHouseConfig {
            path_shard_dsns: None,
            mode: Default::default(),
            cluster: None,
            dsn: "http://127.0.0.1:1".to_string(),
            dial_timeout: 1,
            read_timeout: 1,
            database: "default".to_string(),
            username: "default".to_string(),
            password: None,
        };
        let db = ClickHouseDatabase::new(&config, "unreachable").unwrap();

        let error = db.query_scan_state().await.unwrap_err();
        assert!(matches!(
            error,
            DatabaseError::ClickHouseError(ClickHouseError::Network(_))
        ));
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn query_scan_state_preserves_authentication_error() {
        let mut config = lab_clickhouse_config("default".to_string());
        config.password = Some("definitely-wrong-password".to_string());
        let db = ClickHouseDatabase::new(&config, "auth_failure").unwrap();

        let error = db.query_scan_state().await.unwrap_err();
        assert!(
            matches!(error, DatabaseError::ClickHouseError(ClickHouseError::BadResponse(ref message)) if message.contains("AUTHENTICATION_FAILED") || message.contains("REQUIRED_PASSWORD"))
        );
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn failed_query_does_not_create_default_state() {
        let (db, config, job_id, database) = setup_isolated_state_db("state_recovery").await;
        let record = Arc::new(make_nas("recovery.dat", 7, 1_700_000_000, None));

        assert!(db.batch_insert_base_record(&[record.clone()]).await.is_err());

        db.create_scan_state_table().await.unwrap();
        db.create_scan_base_table().await.unwrap();
        db.insert_scan_state(1).await.unwrap();
        db.batch_insert_base_record(&[record]).await.unwrap();

        let stored_state = clickhouse_client(&config)
            .query(&format!(
                "SELECT current_state FROM base_{job_id} FINAL WHERE relative_path = 'recovery.dat'"
            ))
            .fetch_one::<u8>()
            .await
            .unwrap();
        assert_eq!(stored_state, 1, "失败查询不得把默认状态 0 写入缓存");

        database.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn initialize_preserves_existing_generation_one_without_appending_state() {
        let (db, config, job_id, database) = setup_isolated_state_db("initialize_existing_one").await;
        db.create_scan_state_table().await.unwrap();
        db.insert_scan_state(1).await.unwrap();

        let fresh_db = ClickHouseDatabase::new(&config, &job_id).unwrap();
        fresh_db.initialize().await.unwrap();

        assert_eq!(fresh_db.query_scan_state().await.unwrap(), Some(1));
        let physical_rows = clickhouse_client(&config)
            .query(&format!("SELECT count() FROM state_{job_id}"))
            .fetch_one::<u64>()
            .await
            .unwrap();
        assert_eq!(physical_rows, 1, "已有 generation 时初始化不得追加默认状态");

        database.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn initialize_creates_one_zero_state_and_is_idempotent_across_adapters() {
        let (db, config, job_id, database) = setup_isolated_state_db("initialize_empty").await;

        db.initialize().await.unwrap();
        let fresh_db = ClickHouseDatabase::new(&config, &job_id).unwrap();
        assert_eq!(fresh_db.query_scan_state().await.unwrap(), Some(0));

        fresh_db.initialize().await.unwrap();
        let newest_db = ClickHouseDatabase::new(&config, &job_id).unwrap();
        assert_eq!(newest_db.query_scan_state().await.unwrap(), Some(0));
        let physical_rows = clickhouse_client(&config)
            .query(&format!("SELECT count() FROM state_{job_id}"))
            .fetch_one::<u64>()
            .await
            .unwrap();
        assert_eq!(physical_rows, 1, "重复初始化不得追加 generation 0");

        database.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn initialize_propagates_state_decode_error_without_writing_default() {
        let (db, config, job_id, database) = setup_isolated_state_db("initialize_invalid_state").await;
        let client = clickhouse_client(&config);
        client
            .query(&format!(
                "CREATE TABLE state_{job_id} (id UInt8, scan_state String) \
                 ENGINE = ReplacingMergeTree() ORDER BY id"
            ))
            .execute()
            .await
            .unwrap();
        client
            .query(&format!(
                "INSERT INTO state_{job_id} (id, scan_state) VALUES (1, 'broken')"
            ))
            .execute()
            .await
            .unwrap();

        let error = db.initialize().await.unwrap_err();
        assert!(matches!(
            error,
            DatabaseError::ClickHouseError(ClickHouseError::SchemaMismatch(_))
        ));

        let stored_values = client
            .query(&format!("SELECT scan_state FROM state_{job_id} FINAL WHERE id = 1"))
            .fetch_all::<String>()
            .await
            .unwrap();
        assert_eq!(stored_values, vec!["broken"]);

        database.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn begin_from_committed_zero_returns_one_without_persisting() {
        let (db, config, job_id, database) = setup_isolated_state_db("begin_zero").await;
        db.initialize().await.unwrap();

        assert_eq!(db.begin_scan_generation().await.unwrap(), 1);

        let fresh_db = ClickHouseDatabase::new(&config, &job_id).unwrap();
        assert_eq!(fresh_db.query_scan_state().await.unwrap(), Some(0));
        let physical_rows = clickhouse_client(&config)
            .query(&format!("SELECT count() FROM state_{job_id}"))
            .fetch_one::<u64>()
            .await
            .unwrap();
        assert_eq!(physical_rows, 1);

        database.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn cloned_catalogue_batch_uses_shared_working_generation() {
        let (adapter_a, config, job_id, database) = setup_isolated_state_db("shared_adapter_batch").await;
        adapter_a.initialize().await.unwrap();
        assert_eq!(adapter_a.begin_scan_generation().await.unwrap(), 1);

        let mut adapter_b = adapter_a.clone();
        let record = Arc::new(make_nas("shared.dat", 13, 1_700_000_000, None));
        adapter_b.batch_insert_base_record(&[record]).await.unwrap();
        let client = clickhouse_client(&config);
        let current_state = client
            .query(&format!(
                "SELECT current_state FROM base_{job_id} FINAL WHERE relative_path = 'shared.dat'"
            ))
            .fetch_one::<u8>()
            .await
            .unwrap();
        assert_eq!(current_state, 1);

        let before = table_names(&config).await;
        adapter_b.create_scan_temporary_table().await.unwrap();
        let temp_table = created_table_name(&config, &before).await;
        let temp_record = Arc::new(make_nas("shared-temp.dat", 19, 1_700_000_001, None));
        adapter_b.batch_insert_temp_record(&[temp_record]).await.unwrap();
        let temp_state = client
            .query(&format!(
                "SELECT current_state FROM {temp_table} WHERE relative_path = 'shared-temp.dat'"
            ))
            .fetch_one::<u8>()
            .await
            .unwrap();
        assert_eq!(temp_state, 1);

        database.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn cloned_adapter_uses_shared_working_generation() {
        let (adapter, config, job_id, database) = setup_isolated_state_db("shared_clone_batch").await;
        adapter.initialize().await.unwrap();
        let cloned = adapter.clone();
        assert_eq!(adapter.begin_scan_generation().await.unwrap(), 1);

        let record = Arc::new(make_nas("cloned.dat", 17, 1_700_000_000, None));
        cloned.batch_insert_base_record(&[record]).await.unwrap();
        let current_state = clickhouse_client(&config)
            .query(&format!(
                "SELECT current_state FROM base_{job_id} FINAL WHERE relative_path = 'cloned.dat'"
            ))
            .fetch_one::<u8>()
            .await
            .unwrap();
        assert_eq!(current_state, 1);

        database.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn catalogue_clones_commit_once_across_concurrent_and_repeated_calls() {
        let (adapter_a, config, job_id, database) = setup_isolated_state_db("shared_commit").await;
        adapter_a.initialize().await.unwrap();
        assert_eq!(adapter_a.begin_scan_generation().await.unwrap(), 1);
        let adapter_b = adapter_a.clone();
        let adapter_c = adapter_a.clone();
        let client = clickhouse_client(&config);
        let rows_before = client
            .query(&format!("SELECT count() FROM state_{job_id}"))
            .fetch_one::<u64>()
            .await
            .unwrap();

        let (commit_b, commit_c) = tokio::join!(adapter_b.commit_scan_generation(), adapter_c.commit_scan_generation());
        commit_b.unwrap();
        commit_c.unwrap();
        adapter_a.commit_scan_generation().await.unwrap();

        let rows_after = client
            .query(&format!("SELECT count() FROM state_{job_id}"))
            .fetch_one::<u64>()
            .await
            .unwrap();
        assert_eq!(rows_after, rows_before + 1);
        assert_eq!(adapter_a.query_scan_state().await.unwrap(), Some(1));

        database.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn failed_begin_clears_working_generation_for_all_clones() {
        let (adapter_a, _config, job_id, database) = setup_isolated_state_db("shared_failed_begin").await;
        adapter_a.initialize().await.unwrap();
        assert_eq!(adapter_a.begin_scan_generation().await.unwrap(), 1);
        let adapter_b = adapter_a.clone();
        adapter_b.drop_table_by_name(&format!("state_{job_id}")).await.unwrap();

        assert!(matches!(
            adapter_b.begin_scan_generation().await.unwrap_err(),
            DatabaseError::ClickHouseError(ClickHouseError::BadResponse(ref message)) if message.contains("UNKNOWN_TABLE")
        ));
        assert!(matches!(
            adapter_a.commit_scan_generation().await.unwrap_err(),
            DatabaseError::TransactionError(_)
        ));

        database.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn independent_catalogues_keep_working_state_isolated_from_other_tasks() {
        let (adapter_a, config, job_id, database) = setup_isolated_state_db("shared_isolation").await;
        adapter_a.initialize().await.unwrap();
        assert_eq!(adapter_a.begin_scan_generation().await.unwrap(), 1);

        let other_job_id = generate_unique_job_id("other_job");
        let other_job = ClickHouseDatabase::new(&config, &other_job_id).unwrap();
        other_job.initialize().await.unwrap();
        assert!(matches!(
            other_job.commit_scan_generation().await.unwrap_err(),
            DatabaseError::TransactionError(_)
        ));

        // A separately constructed task cannot commit another live task's in-memory generation.
        let independent = ClickHouseDatabase::new(&config, &job_id).unwrap();
        assert!(matches!(
            independent.commit_scan_generation().await.unwrap_err(),
            DatabaseError::TransactionError(_)
        ));

        drop(adapter_a);
        let recreated = ClickHouseDatabase::new(&config, &job_id).unwrap();
        assert!(matches!(
            recreated.commit_scan_generation().await.unwrap_err(),
            DatabaseError::TransactionError(_)
        ));
        assert_eq!(recreated.query_scan_state().await.unwrap(), Some(0));

        database.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn successful_rebegin_updates_all_clones_from_persisted_state() {
        let (adapter_a, config, job_id, database) = setup_isolated_state_db("shared_rebegin").await;
        adapter_a.initialize().await.unwrap();
        assert_eq!(adapter_a.begin_scan_generation().await.unwrap(), 1);
        adapter_a.insert_scan_state(1).await.unwrap();

        let adapter_b = adapter_a.clone();
        assert_eq!(adapter_b.begin_scan_generation().await.unwrap(), 0);
        let record = Arc::new(make_nas("rebegin.dat", 23, 1_700_000_000, None));
        adapter_a.batch_insert_base_record(&[record]).await.unwrap();
        let current_state = clickhouse_client(&config)
            .query(&format!(
                "SELECT current_state FROM base_{job_id} FINAL WHERE relative_path = 'rebegin.dat'"
            ))
            .fetch_one::<u8>()
            .await
            .unwrap();
        assert_eq!(current_state, 0);

        database.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires lab ClickHouse"]
    async fn shared_lifecycle_is_isolated_by_database_for_the_same_job() {
        let (_, config_a, _, database_a) = setup_isolated_state_db("shared_database_a").await;
        let (_, config_b, _, database_b) = setup_isolated_state_db("shared_database_b").await;
        let job_id = generate_unique_job_id("same_job");
        let adapter_a = ClickHouseDatabase::new(&config_a, &job_id).unwrap();
        let adapter_b = ClickHouseDatabase::new(&config_b, &job_id).unwrap();
        adapter_a.initialize().await.unwrap();
        adapter_b.initialize().await.unwrap();

        assert_eq!(adapter_a.begin_scan_generation().await.unwrap(), 1);
        assert!(matches!(
            adapter_b.commit_scan_generation().await.unwrap_err(),
            DatabaseError::TransactionError(_)
        ));
        assert_eq!(adapter_b.query_scan_state().await.unwrap(), Some(0));

        database_a.cleanup().await;
        database_b.cleanup().await;
    }

    #[tokio::test]
    #[ignore]
    async fn test_initialize_creates_tables() {
        let job_id = generate_unique_job_id("init");
        let db = setup_test_db_with_job_id(&job_id);

        let result = db.initialize().await;
        assert!(result.is_ok());

        let count = db.get_count(db::SCAN_BASE_TABLE_BASE_NAME).await;
        assert!(count.is_ok());

        cleanup_test_tables(&db, &job_id).await.unwrap();
    }

    #[tokio::test]
    #[ignore]
    async fn test_batch_insert_and_count() {
        let job_id = generate_unique_job_id("insert");
        let db = setup_test_db_with_job_id(&job_id);
        db.initialize().await.unwrap();

        let batch = make_nas_batch("dir", 1000, 1000000);
        db.batch_insert_base_record(&batch).await.unwrap();

        let count = db.get_count(db::SCAN_BASE_TABLE_BASE_NAME).await.unwrap();
        assert_eq!(count, 1000);

        cleanup_test_tables(&db, &job_id).await.unwrap();
    }

    #[tokio::test]
    #[ignore]
    async fn test_temp_table_lifecycle() {
        let (mut db, config, _job_id, database) = setup_isolated_state_db("temp").await;
        db.initialize().await.unwrap();

        let before = table_names(&config).await;
        db.create_scan_temporary_table().await.unwrap();
        let temp_table = created_table_name(&config, &before).await;

        let batch: Vec<Arc<ObservedEntry>> = (0..100)
            .map(|i| Arc::new(make_nas(&format!("dir/{}.txt", i), 512, 100, None)))
            .collect();
        db.batch_insert_temp_record(&batch).await.unwrap();

        db.drop_scan_temporary_table().await.unwrap();
        assert!(!table_names(&config).await.contains(&temp_table));
        assert_eq!(table_names(&config).await, before);

        database.cleanup().await;
    }

    // ═══ 2.2 detect_new_items（优化 1: NOT IN）═══

    #[tokio::test]
    #[ignore]
    async fn test_detect_new_path_join() {
        let job_id = generate_unique_job_id("new_path");
        let mut db = setup_test_db_with_job_id(&job_id);
        db.initialize().await.unwrap();

        // base: 1000 条
        let base_batch = make_nas_batch("dir", 1000, 1000000);
        db.batch_insert_base_record(&base_batch).await.unwrap();

        // temp: 前 90 条已有 + 10 条全新
        db.create_scan_temporary_table().await.unwrap();
        let mut temp_items: Vec<Arc<ObservedEntry>> = (0..90)
            .map(|i| Arc::new(make_nas(&format!("dir/{}.dat", i), 1024, 1000000, None)))
            .collect();
        for i in 0..10 {
            temp_items.push(Arc::new(make_nas(&format!("new/{}.dat", i), 2048, 2000000, None)));
        }
        db.batch_insert_temp_record(&temp_items).await.unwrap();

        let new_items: Vec<_> = db.detect_new_items().await.unwrap().collect();
        assert_eq!(new_items.len(), 10);

        db.drop_scan_temporary_table().await.unwrap();
        cleanup_test_tables(&db, &job_id).await.unwrap();
    }

    #[tokio::test]
    #[ignore]
    async fn test_detect_new_file_handle_join() {
        let job_id = generate_unique_job_id("new_fh");
        let mut db = setup_test_db_with_job_id(&job_id);
        db.initialize().await.unwrap();

        // base: 1000 条带 fh
        let base_batch: Vec<Arc<ObservedEntry>> = (0..1000)
            .map(|i| {
                let fh = format!("{:04x}", i);
                Arc::new(make_nas(&format!("dir/{}.dat", i), 1024, 1000000, Some(fh.as_bytes())))
            })
            .collect();
        db.batch_insert_base_record(&base_batch).await.unwrap();

        // temp: 90 条已有 fh + 10 条新 fh
        db.create_scan_temporary_table().await.unwrap();
        let mut temp_items: Vec<Arc<ObservedEntry>> = (0..90)
            .map(|i| {
                let fh = format!("{:04x}", i);
                Arc::new(make_nas(&format!("dir/{}.dat", i), 1024, 1000000, Some(fh.as_bytes())))
            })
            .collect();
        for i in 0..10 {
            let fh = format!("ff{:02x}", i);
            temp_items.push(Arc::new(make_nas(
                &format!("new/{}.dat", i),
                2048,
                2000000,
                Some(fh.as_bytes()),
            )));
        }
        db.batch_insert_temp_record(&temp_items).await.unwrap();

        let new_items: Vec<_> = db.detect_new_items().await.unwrap().collect();
        assert_eq!(new_items.len(), 10);

        db.drop_scan_temporary_table().await.unwrap();
        cleanup_test_tables(&db, &job_id).await.unwrap();
    }

    // ═══ 2.3 detect_changed_items（优化 1: LIMIT 1 BY）═══

    #[tokio::test]
    #[ignore]
    async fn test_detect_changed_path_join() {
        let job_id = generate_unique_job_id("changed_path");
        let mut db = setup_test_db_with_job_id(&job_id);
        db.initialize().await.unwrap();

        // base: 1000 条 (size=1024)
        let base_batch = make_nas_batch("dir", 1000, 1000000);
        db.batch_insert_base_record(&base_batch).await.unwrap();

        // temp: 100 条（其中 5 条 size=9999 变更）
        db.create_scan_temporary_table().await.unwrap();
        let mut temp_items: Vec<Arc<ObservedEntry>> = (0..95)
            .map(|i| Arc::new(make_nas(&format!("dir/{}.dat", i), 1024, 1000000, None)))
            .collect();
        for i in 95..100 {
            temp_items.push(Arc::new(make_nas(&format!("dir/{}.dat", i), 9999, 1000000, None)));
        }
        db.batch_insert_temp_record(&temp_items).await.unwrap();

        let changed: Vec<_> = db.detect_changed_items().await.unwrap().collect();
        assert_eq!(changed.len(), 5);

        db.drop_scan_temporary_table().await.unwrap();
        cleanup_test_tables(&db, &job_id).await.unwrap();
    }

    // ═══ 2.4 detect_deleted_items（优化 2: 批量查询）═══

    #[tokio::test]
    #[ignore]
    async fn test_detect_deleted_simple() {
        let job_id = generate_unique_job_id("deleted");
        let mut db = setup_test_db_with_job_id(&job_id);
        db.initialize().await.unwrap();

        // 第一轮: base 插入 1000 条 (state=0)
        let base_batch = make_nas_batch("dir", 1000, 1000000);
        db.batch_insert_base_record(&base_batch).await.unwrap();

        // begin_copy_generation
        db.insert_scan_state(0).await.unwrap();
        db.begin_copy_generation(&migration_fixtures::request("catalogue-fixture-v1", true))
            .await
            .unwrap();

        // 第二轮: temp 插入 990 条（10 条消失）
        db.create_scan_temporary_table().await.unwrap();
        let temp_batch: Vec<Arc<ObservedEntry>> = (0..990)
            .map(|i| Arc::new(make_nas(&format!("dir/{}.dat", i), 1024, 1000000, None)))
            .collect();
        db.batch_insert_temp_record(&temp_batch).await.unwrap();
        db.insert_temp_to_base_table(&[]).await.unwrap();
        db.drop_scan_temporary_table().await.unwrap();

        // detect_deleted
        let deleted: Vec<_> = deleted_items(&db).await;
        assert_eq!(deleted.len(), 10);
        for status in &deleted {
            assert!(matches!(status, DeletionStatus::Deleted(_)));
        }

        cleanup_test_tables(&db, &job_id).await.unwrap();
    }

    // ═══ 2.5 insert_temp_to_base_table（优化 3: Memory 排除表）═══

    #[tokio::test]
    #[ignore]
    async fn test_insert_no_exclusions() {
        let job_id = generate_unique_job_id("no_excl");
        let mut db = setup_test_db_with_job_id(&job_id);
        db.initialize().await.unwrap();

        db.create_scan_temporary_table().await.unwrap();
        let batch: Vec<Arc<ObservedEntry>> = (0..100)
            .map(|i| Arc::new(make_nas(&format!("dir/{}.txt", i), 512, 100, None)))
            .collect();
        db.batch_insert_temp_record(&batch).await.unwrap();

        db.insert_temp_to_base_table(&[]).await.unwrap();

        let count = db.get_count(db::SCAN_BASE_TABLE_BASE_NAME).await.unwrap();
        assert_eq!(count, 100);

        db.drop_scan_temporary_table().await.unwrap();
        cleanup_test_tables(&db, &job_id).await.unwrap();
    }

    #[tokio::test]
    #[ignore]
    async fn test_insert_with_exclusions() {
        let job_id = generate_unique_job_id("with_excl");
        let mut db = setup_test_db_with_job_id(&job_id);
        db.initialize().await.unwrap();

        db.create_scan_temporary_table().await.unwrap();
        let batch: Vec<Arc<ObservedEntry>> = (0..100)
            .map(|i| Arc::new(make_nas(&format!("dir/{}.txt", i), 512, 100, None)))
            .collect();
        db.batch_insert_temp_record(&batch).await.unwrap();

        // 排除前 20 条
        let excluded: Vec<(String, String, bool)> = (0..20)
            .map(|i| (format!("dir/{}.txt", i), String::new(), false))
            .collect();
        db.insert_temp_to_base_table(&excluded).await.unwrap();

        let count = db.get_count(db::SCAN_BASE_TABLE_BASE_NAME).await.unwrap();
        assert_eq!(count, 80);

        db.drop_scan_temporary_table().await.unwrap();
        cleanup_test_tables(&db, &job_id).await.unwrap();
    }

    #[tokio::test]
    #[ignore]
    async fn test_insert_all_excluded() {
        let job_id = generate_unique_job_id("all_excl");
        let mut db = setup_test_db_with_job_id(&job_id);
        db.initialize().await.unwrap();

        db.create_scan_temporary_table().await.unwrap();
        let batch: Vec<Arc<ObservedEntry>> = (0..100)
            .map(|i| Arc::new(make_nas(&format!("dir/{}.txt", i), 512, 100, None)))
            .collect();
        db.batch_insert_temp_record(&batch).await.unwrap();

        let excluded: Vec<(String, String, bool)> = (0..100)
            .map(|i| (format!("dir/{}.txt", i), String::new(), false))
            .collect();
        db.insert_temp_to_base_table(&excluded).await.unwrap();

        let count = db.get_count(db::SCAN_BASE_TABLE_BASE_NAME).await.unwrap();
        assert_eq!(count, 0);

        db.drop_scan_temporary_table().await.unwrap();
        cleanup_test_tables(&db, &job_id).await.unwrap();
    }

    #[tokio::test]
    #[ignore]
    async fn test_insert_s3_version_id_exclusion() {
        let job_id = generate_unique_job_id("s3_excl");
        let mut db = setup_test_db_with_job_id(&job_id);
        db.initialize().await.unwrap();

        db.create_scan_temporary_table().await.unwrap();
        let batch: Vec<Arc<ObservedEntry>> = vec![
            Arc::new(make_s3("a.txt", 100, 100, Some("v1"))),
            Arc::new(make_s3("a.txt", 100, 100, Some("v2"))),
            Arc::new(make_s3("a.txt", 100, 100, Some("v3"))),
        ];
        db.batch_insert_temp_record(&batch).await.unwrap();

        // 只排除 v2
        let excluded = vec![("a.txt".to_string(), "v2".to_string(), false)];
        db.insert_temp_to_base_table(&excluded).await.unwrap();

        let count = db.get_count(db::SCAN_BASE_TABLE_BASE_NAME).await.unwrap();
        assert_eq!(count, 2); // v1 和 v3

        db.drop_scan_temporary_table().await.unwrap();
        cleanup_test_tables(&db, &job_id).await.unwrap();
    }

    // ═══ 2.6 端到端增量流程 ═══

    #[tokio::test]
    #[ignore]
    async fn test_incremental_scan_e2e() {
        let job_id = generate_unique_job_id("inc_scan");
        let mut db = setup_test_db_with_job_id(&job_id);
        db.initialize().await.unwrap();

        // 第一轮：base 插入 1000 条 NASEntry
        let base_batch = make_nas_batch("dir", 1000, 1000000);
        db.batch_insert_base_record(&base_batch).await.unwrap();

        // begin_copy_generation
        db.insert_scan_state(0).await.unwrap();
        db.begin_copy_generation(&migration_fixtures::request("catalogue-fixture-v1", true))
            .await
            .unwrap();

        // 第二轮：temp 100 条（80 已有其中 5 变更 + 20 新增）
        db.create_scan_temporary_table().await.unwrap();
        let mut temp_items: Vec<Arc<ObservedEntry>> = Vec::with_capacity(100);
        // 75 条未变更
        for i in 0..75 {
            temp_items.push(Arc::new(make_nas(&format!("dir/{}.dat", i), 1024, 1000000, None)));
        }
        // 5 条变更（size 不同）
        for i in 75..80 {
            temp_items.push(Arc::new(make_nas(&format!("dir/{}.dat", i), 9999, 1000000, None)));
        }
        // 20 条全新
        for i in 0..20 {
            temp_items.push(Arc::new(make_nas(&format!("new/{}.dat", i), 2048, 2000000, None)));
        }
        db.batch_insert_temp_record(&temp_items).await.unwrap();

        // detect_new
        let new_items: Vec<_> = db.detect_new_items().await.unwrap().collect();
        assert_eq!(new_items.len(), 20);

        // detect_changed
        let changed_items: Vec<_> = db.detect_changed_items().await.unwrap().collect();
        assert_eq!(changed_items.len(), 5);

        // insert_temp_to_base（增量扫描：全量插入）
        db.insert_temp_to_base_table(&[]).await.unwrap();
        db.drop_scan_temporary_table().await.unwrap();

        // detect_deleted: base 中 920 条 old-state 未被覆盖
        let deleted: Vec<_> = deleted_items(&db).await;
        assert_eq!(deleted.len(), 920);

        cleanup_test_tables(&db, &job_id).await.unwrap();
    }

    #[tokio::test]
    #[ignore]
    async fn test_incremental_copy_e2e() {
        let job_id = generate_unique_job_id("inc_copy");
        let mut db = setup_test_db_with_job_id(&job_id);
        db.initialize().await.unwrap();

        // 第一轮
        let base_batch = make_nas_batch("dir", 1000, 1000000);
        db.batch_insert_base_record(&base_batch).await.unwrap();

        db.insert_scan_state(0).await.unwrap();
        db.begin_copy_generation(&migration_fixtures::request("catalogue-fixture-v1", true))
            .await
            .unwrap();

        // 第二轮
        db.create_scan_temporary_table().await.unwrap();
        let mut temp_items: Vec<Arc<ObservedEntry>> = Vec::with_capacity(100);
        for i in 0..75 {
            temp_items.push(Arc::new(make_nas(&format!("dir/{}.dat", i), 1024, 1000000, None)));
        }
        for i in 75..80 {
            temp_items.push(Arc::new(make_nas(&format!("dir/{}.dat", i), 9999, 1000000, None)));
        }
        for i in 0..20 {
            temp_items.push(Arc::new(make_nas(&format!("new/{}.dat", i), 2048, 2000000, None)));
        }
        db.batch_insert_temp_record(&temp_items).await.unwrap();

        // detect
        let new_items: Vec<_> = db.detect_new_items().await.unwrap().collect();
        let changed_items: Vec<_> = db.detect_changed_items().await.unwrap().collect();

        // 收集 excluded_paths（模拟 app 层 keep_item=false 行为）
        let mut excluded: Vec<(String, String, bool)> = Vec::new();
        for item in &new_items {
            excluded.push((
                item.get_relative_path().to_string_lossy().into_owned(),
                item.get_version_id().unwrap_or_default().to_string(),
                false,
            ));
        }
        for (item, _kind) in &changed_items {
            excluded.push((
                item.get_relative_path().to_string_lossy().into_owned(),
                item.get_version_id().unwrap_or_default().to_string(),
                false,
            ));
        }

        assert_eq!(excluded.len(), 25); // 20 new + 5 changed
        db.insert_temp_to_base_table(&excluded).await.unwrap();
        db.drop_scan_temporary_table().await.unwrap();

        cleanup_test_tables(&db, &job_id).await.unwrap();
    }

    // ═══ 2.7 原生版本顺序与已完成版本排除 ═══

    #[tokio::test]
    #[ignore]
    async fn test_native_version_order_and_existing_version_exclusion() {
        let job_id = generate_unique_job_id("vc");
        let mut db = setup_test_db_with_job_id(&job_id);
        db.initialize().await.unwrap();

        // base: S3Entry("a.txt", vid="v1") + ("a.txt", vid="v2")
        let base_batch = vec![
            Arc::new(make_s3("a.txt", 100, 100, Some("v1"))),
            Arc::new(make_s3("a.txt", 100, 100, Some("v2"))),
        ];
        db.batch_insert_base_record(&base_batch).await.unwrap();

        // 临时观察包含五个真实版本；已存在的两个版本应按版本键排除。
        db.create_scan_temporary_table().await.unwrap();
        let versions: Vec<_> = ["v1", "v2", "v5", "v3", "v4"]
            .into_iter()
            .map(|version| make_s3("a.txt", 100, 100, Some(version)))
            .flat_map(|entry| entry.history().unwrap().records().to_vec())
            .collect();
        let entry = make_s3("a.txt", 100, 100, Some("v5"))
            .with_history(Some(Box::new(
                ObjectHistory::whole(versions, HistoryOrder::Server).unwrap(),
            )))
            .unwrap();
        db.batch_insert_temp_record(&[Arc::new(entry)]).await.unwrap();

        let new_items: Vec<_> = db.detect_new_items().await.unwrap().collect();
        assert_eq!(new_items.len(), 3);
        let ids: Vec<_> = new_items.iter().map(|entry| entry.get_version_id().unwrap()).collect();
        assert_eq!(ids, ["v5", "v3", "v4"]);
        assert!(
            new_items
                .iter()
                .all(|entry| entry.history().unwrap().records().len() == 1)
        );

        db.drop_scan_temporary_table().await.unwrap();
        cleanup_test_tables(&db, &job_id).await.unwrap();
    }
}
