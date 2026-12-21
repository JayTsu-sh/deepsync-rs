//! 对真实单机或集群验证扫描元数据的 cut 恢复和 job 隔离。
use clickhouse::{Client, sql::Identifier};
use data_mover::model::{
    BackendIdentity, BackendKind, EntryKind, IdentityStrength, ObservedEntry, SourceIdentity, SpecialFileKind,
    StoragePath, SymlinkTarget, SymlinkTargetEncoding,
};
use db::scan::ObservationTarget;
use db::{
    ClickHouseConfig, ClickHouseDatabase, Result,
    scan::ScanStore,
    scan::{COMPLETED, FINALIZING, RUNNING, ScanFinalEvent, ScanRecovery, ScanResumeState},
};
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use task_model::GenerationCommitResult;
use task_model::observation::{ObservedItem, ObservedScanEvent};
use tokio::time::sleep;
use utils::app_config::ClickHouseMode;
use uuid::Uuid;

struct Fixture {
    config: ClickHouseConfig,
    client: Client,
    admin: Client,
    cluster: Option<String>,
}
impl Fixture {
    async fn new() -> Result<Self> {
        let cluster = std::env::var("LAB_CLICKHOUSE_CLUSTER").ok();
        let config = ClickHouseConfig {
            path_shard_dsns: None,
            mode: if cluster.is_some() {
                ClickHouseMode::Cluster
            } else {
                ClickHouseMode::Single
            },
            cluster: cluster.clone(),
            dsn: std::env::var("LAB_CLICKHOUSE_DSN").unwrap_or_else(|_| "http://10.131.9.11:8123".into()),
            database: format!(
                "{}{}",
                if cluster.is_some() {
                    "ts_scan_cuts_"
                } else {
                    "ts-scan-cuts?`_"
                },
                Uuid::new_v4().simple()
            ),
            username: std::env::var("LAB_CLICKHOUSE_USER").unwrap_or_else(|_| "default".into()),
            password: std::env::var("LAB_CLICKHOUSE_PASSWORD").ok(),
            dial_timeout: 5,
            read_timeout: 60,
        };
        let admin = Client::default()
            .with_url(&config.dsn)
            .with_user(&config.username)
            .with_password(config.password.as_deref().unwrap_or_default())
            .with_option("async_insert", "0")
            .with_option("insert_distributed_sync", "1")
            .with_option("insert_quorum", "auto")
            .with_option("insert_quorum_parallel", "0")
            .with_option("insert_quorum_timeout", "1000");
        let on_cluster = cluster
            .as_ref()
            .map_or(String::new(), |name| format!(" ON CLUSTER `{name}`"));
        admin
            .query(&format!("CREATE DATABASE ?{on_cluster}"))
            .bind(Identifier(&config.database))
            .execute()
            .await?;
        Ok(Self {
            client: admin.clone().with_database(&config.database),
            admin,
            config,
            cluster,
        })
    }
    fn table(&self, name: &str, job: &str) -> String {
        if self.cluster.is_some() {
            name.into()
        } else {
            format!("{name}_{job}")
        }
    }
    async fn write(&self, job: &str, path: &str, size: u64) -> Result<()> {
        let (columns, values) = if self.cluster.is_some() {
            (
                "job_id,relative_path,name,size,current_state",
                format!("'{job}','{path}','{path}',{size},1"),
            )
        } else {
            (
                "relative_path,name,size,current_state",
                format!("'{path}','{path}',{size},1"),
            )
        };
        self.client
            .query(&format!(
                "INSERT INTO {} ({columns}) VALUES ({values})",
                self.table("base", job)
            ))
            .execute()
            .await?;
        Ok(())
    }
    async fn event(&self, job: &str, path: &str) -> Result<()> {
        let (columns, values) = if self.cluster.is_some() {
            (
                "job_id,relative_path,operation_type",
                format!("'{job}','{path}','data_changed'"),
            )
        } else {
            ("relative_path,operation_type", format!("'{path}','data_changed'"))
        };
        self.client
            .query(&format!(
                "INSERT INTO {} ({columns}) VALUES ({values})",
                self.table("incremental", job)
            ))
            .execute()
            .await?;
        Ok(())
    }
    async fn rows(&self, table: &str, job: &str) -> Result<Vec<String>> {
        let scope = if self.cluster.is_some() {
            format!(" WHERE job_id='{job}'")
        } else {
            String::new()
        };
        Ok(self
            .client
            .query(&format!(
                "SELECT relative_path FROM {} FINAL{scope} ORDER BY relative_path",
                self.table(table, job)
            ))
            .fetch_all()
            .await?)
    }
    async fn cleanup(&self) -> Result<()> {
        let cluster = self
            .cluster
            .as_ref()
            .map_or(String::new(), |name| format!(" ON CLUSTER `{name}`"));
        self.admin
            .query(&format!("DROP DATABASE IF EXISTS ?{cluster} SYNC"))
            .bind(Identifier(&self.config.database))
            .execute()
            .await?;
        Ok(())
    }
    async fn store(&self, job: &str) -> Result<ScanStore> {
        let store = ScanStore::new(&self.config, job)?;
        store.load_resume_state().await?;
        store.initialize().await?;
        store.prepare_incremental().await?;
        Ok(store)
    }
}

#[tokio::test]
#[ignore = "requires an isolated writable ClickHouse database"]
async fn idle_scan_monitor_stays_healthy_in_the_configured_deployment() -> Result<()> {
    let fixture = Fixture::new().await?;
    let execution = ScanStore::new(&fixture.config, "healthy_probe")?
        .query_cancellation()
        .execution();
    let monitor = execution.start_monitor()?;
    // 没有业务 ACK，至少跨过一次完整的探测 + 恢复窗口，不能把 NULL 标记读成 UInt8 零。
    sleep(Duration::from_millis(4500)).await;
    let failure = execution.failure();
    let drained = monitor.finish().await;
    let cleanup = fixture.cleanup().await;
    drained?;
    cleanup?;
    assert!(
        failure.is_none(),
        "healthy ClickHouse was reported unavailable: {failure:?}"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated writable ClickHouse database"]
async fn checkpoint_restores_metadata_and_events_after_merges_and_keeps_other_jobs() -> Result<()> {
    let fixture = Fixture::new().await?;
    let result = exercise(&fixture).await;
    let cleanup = fixture.cleanup().await;
    result?;
    cleanup
}

async fn exercise(fixture: &Fixture) -> Result<()> {
    let job = "scan_a";
    let store = fixture.store(job).await?;
    let _other = fixture.store("scan_b").await?;
    eprintln!("stage: empty baseline");
    let empty = store.capture_scan_baseline().await?;
    fixture.write(job, "old", 10).await?;
    fixture.event(job, "old").await?;
    eprintln!("stage: populated baseline");
    let baseline = store.capture_scan_baseline().await?;
    let mut state = ScanResumeState {
        id: 1,
        schema_version: ScanResumeState::SCHEMA_VERSION,
        version: 1,
        request_key: "cut-test".into(),
        generation: 1,
        incremental: false,
        phase: RUNNING,
        event_time: 1,
        filter_time_anchor: 0,
        observed_entries: 0,
        checkpoint: vec![],
        statistics: String::new(),
        baseline_snapshot: baseline.clone(),
        checkpoint_snapshot: baseline,
    };
    store.save_resume_state(&state).await?;
    fixture.write(job, "prefix", 20).await?;
    fixture.event(job, "prefix").await?;
    state.advance()?;
    eprintln!("stage: seal");
    store.seal_resume_state(&mut state).await?;
    fixture.write(job, "old", 999).await?;
    fixture.write(job, "ghost", 30).await?;
    fixture.event(job, "ghost").await?;
    fixture.write("scan_b", "unrelated", 40).await?;
    let local = if fixture.cluster.is_some() {
        "base_local".into()
    } else {
        fixture.table("base", job)
    };
    let cluster = fixture
        .cluster
        .as_ref()
        .map_or(String::new(), |name| format!(" ON CLUSTER `{name}`"));
    fixture
        .client
        .query(&format!("OPTIMIZE TABLE {local}{cluster} FINAL"))
        .execute()
        .await?;
    eprintln!("stage: restore checkpoint");
    store
        .recover_scan_generation(
            &mut state,
            ScanRecovery::Resume,
            &mut GenerationCommitResult::NotCommitted,
        )
        .await?;
    assert_eq!(fixture.rows("base", job).await?, ["old", "prefix"]);
    assert_eq!(fixture.rows("incremental", job).await?, ["old", "prefix"]);
    assert_eq!(fixture.rows("base", "scan_b").await?, ["unrelated"]);
    if fixture.cluster.is_none() {
        let definition = fixture
            .client
            .query("SELECT create_table_query FROM system.tables WHERE database=currentDatabase() AND name=?")
            .bind(format!("base_{job}"))
            .fetch_one::<String>()
            .await?;
        assert!(
            definition
                .replace(' ', "")
                .contains("non_replicated_deduplication_window=10000"),
            "恢复分区不能丢失 working 表的写入去重能力"
        );
    }
    let scope = if fixture.cluster.is_some() {
        " AND job_id='scan_a'"
    } else {
        ""
    };
    let old_size: u64 = fixture
        .client
        .query(&format!(
            "SELECT size FROM {} FINAL WHERE relative_path='old'{scope}",
            fixture.table("base", job)
        ))
        .fetch_one()
        .await?;
    assert_eq!(old_size, 10);
    if fixture.cluster.is_some() {
        eprintln!("stage: outstanding old DDL");
        // 模拟发起查询已经返回/被取消，但旧 DELETE 仍在分布式 DDL 队列里执行。
        let client = fixture
            .client
            .clone()
            .with_option("distributed_ddl_task_timeout", "0")
            .with_option("allow_nondeterministic_mutations", "1")
            .with_option("mutations_sync", "2");
        client
            .query(&format!(
                "ALTER TABLE `{}`.base_local{cluster} DELETE WHERE job_id='scan_a' AND sleep(2)=0",
                fixture.config.database
            ))
            .execute()
            .await?;
        let pending: u64 = fixture.client.query("SELECT count() FROM system.distributed_ddl_queue WHERE position(query,?)>0 AND position(query,'sleep')>0 AND (status IS NULL OR status!='Finished')")
            .bind(&fixture.config.database).fetch_one().await?;
        assert!(pending > 0, "the fixture must leave an old destructive DDL outstanding");
        eprintln!("stage: restore checkpoint");
        store
            .recover_scan_generation(
                &mut state,
                ScanRecovery::Resume,
                &mut GenerationCommitResult::NotCommitted,
            )
            .await?;
        fixture.write(job, "after_restore", 1).await?;
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        assert_eq!(fixture.rows("base", job).await?, ["after_restore", "old", "prefix"]);
    }
    assert!(ClickHouseDatabase::connect(&fixture.config, job).await.is_err());
    store
        .recover_scan_generation(
            &mut state,
            ScanRecovery::Restart,
            &mut GenerationCommitResult::NotCommitted,
        )
        .await?;
    assert_eq!(fixture.rows("base", job).await?, ["old"]);
    assert_eq!(fixture.rows("incremental", job).await?, ["old"]);
    // 合法空快照必须清除尾部；快照缺失与空快照不能混为一谈。
    let mut empty_state = state.clone();
    empty_state.checkpoint_snapshot = empty;
    // empty 已被 seal 后的 GC 回收，缺失必须 fail closed，且不能改动 working。
    assert!(
        store
            .recover_scan_generation(
                &mut empty_state,
                ScanRecovery::Resume,
                &mut GenerationCommitResult::NotCommitted
            )
            .await
            .is_err()
    );
    assert_eq!(fixture.rows("base", job).await?, ["old"]);
    let empty_store = fixture.store("empty_job").await?;
    let empty = empty_store.capture_scan_baseline().await?;
    fixture.write("empty_job", "ghost", 1).await?;
    empty_state.checkpoint_snapshot = empty;
    empty_store
        .recover_scan_generation(
            &mut empty_state,
            ScanRecovery::Resume,
            &mut GenerationCommitResult::NotCommitted,
        )
        .await?;
    assert!(fixture.rows("base", "empty_job").await?.is_empty());
    assert_eq!(fixture.rows("base", "scan_b").await?, ["unrelated"]);
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated writable ClickHouse database"]
async fn special_entries_remain_persisted_without_inflating_regular_statistics() -> Result<()> {
    let fixture = Fixture::new().await?;
    let result = exercise_special_statistics(&fixture).await;
    let cleanup = fixture.cleanup().await;
    result?;
    cleanup
}

async fn exercise_special_statistics(fixture: &Fixture) -> Result<()> {
    let store = fixture.store("special_types").await?;
    let epoch = i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos())?;
    let state = ScanResumeState {
        id: 1,
        schema_version: ScanResumeState::SCHEMA_VERSION,
        version: 1,
        request_key: "typed-statistics".into(),
        generation: 1,
        incremental: true,
        phase: RUNNING,
        event_time: epoch,
        filter_time_anchor: 0,
        observed_entries: 0,
        checkpoint: vec![],
        statistics: String::new(),
        baseline_snapshot: String::new(),
        checkpoint_snapshot: String::new(),
    };
    store.save_resume_state(&state).await?;
    let next = store.begin_scan_generation(epoch).await?;
    assert!(next.previous_version >= state.version);
    assert!(next.event_time > epoch);
    let backend = BackendIdentity::new(BackendKind::Nfs, "special-statistics")?;
    let mut entries = Vec::new();
    for (index, kind) in [
        EntryKind::File,
        EntryKind::Directory,
        EntryKind::Symlink,
        EntryKind::Special(SpecialFileKind::BlockDevice),
        EntryKind::Special(SpecialFileKind::CharacterDevice),
        EntryKind::Special(SpecialFileKind::Fifo),
        EntryKind::Special(SpecialFileKind::Socket),
    ]
    .into_iter()
    .enumerate()
    {
        let path = format!("entry_{index}.dat");
        let identity = SourceIdentity::new(backend.clone(), IdentityStrength::StableWithinBackend, path.as_bytes())?;
        let entry = if kind == EntryKind::Symlink {
            ObservedEntry::new_symlink(
                StoragePath::new(path)?,
                None,
                identity,
                SymlinkTarget::new(SymlinkTargetEncoding::UnixBytes, b"target".to_vec())?,
            )?
        } else {
            ObservedEntry::new(StoragePath::new(path)?, kind, Some(17), None, identity)?
        };
        entries.push(Arc::new(entry));
    }
    store
        .write_observations(&entries, ObservationTarget::Checkpointed)
        .await?;
    let events = entries
        .into_iter()
        .map(|entry| {
            ObservedScanEvent::New(ObservedItem {
                entry,
                version_index: None,
            })
        })
        .collect::<Vec<_>>();
    store.write_resume_events(&events, epoch).await?;
    let statistics = store.resume_statistics(1, Some(epoch)).await?;
    assert_eq!((statistics.summary.files, statistics.summary.file_bytes), (1, 17));
    assert_eq!((statistics.summary.dirs, statistics.summary.links), (1, 1));
    assert_eq!(statistics.sizes.iter().map(|(_, _, count)| count).sum::<u64>(), 1);
    assert_eq!(statistics.events.iter().map(|event| event.entries).sum::<u64>(), 7);
    assert_eq!(
        statistics
            .events
            .iter()
            .filter(|event| !event.is_dir && !event.is_symlink && !event.is_regular_file)
            .map(|event| event.entries)
            .sum::<u64>(),
        4
    );
    for table in ["base", "incremental"] {
        let actual = fixture
            .client
            .query(&format!(
                "SELECT count(),countIf(is_regular_file) FROM {} FINAL",
                fixture.table(table, "special_types")
            ))
            .fetch_one::<(u64, u64)>()
            .await?;
        assert_eq!(actual, (7, 1), "all typed entries must remain in persisted facts");
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated writable ClickHouse database"]
async fn final_pages_preserve_identity_history_and_reused_paths_on_replay() -> Result<()> {
    let fixture = Fixture::new().await?;
    let result = exercise_final_pages(&fixture).await;
    let cleanup = fixture.cleanup().await;
    result?;
    cleanup
}

async fn exercise_final_pages(fixture: &Fixture) -> Result<()> {
    let mut store = fixture.store("pages").await?;
    let epoch = i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos())?;
    let backend = BackendIdentity::new(BackendKind::Nfs, "final-pages")?;
    let file = |path: &str, id: &str| -> Result<Arc<ObservedEntry>> {
        let identity = SourceIdentity::new(backend.clone(), IdentityStrength::StableWithinBackend, id.as_bytes())?;
        Ok(Arc::new(ObservedEntry::new(
            StoragePath::new(path)?,
            EntryKind::File,
            Some(17),
            None,
            identity,
        )?))
    };
    let first = store.begin_scan_generation(epoch).await?;
    assert_eq!(first.previous_version, 0);
    assert_eq!(first.event_time, epoch);
    let mut state = ScanResumeState {
        id: 1,
        schema_version: ScanResumeState::SCHEMA_VERSION,
        version: 1,
        request_key: "pages".into(),
        generation: first.generation,
        incremental: false,
        phase: RUNNING,
        event_time: epoch,
        filter_time_anchor: 0,
        observed_entries: 0,
        checkpoint: vec![],
        statistics: String::new(),
        baseline_snapshot: String::new(),
        checkpoint_snapshot: String::new(),
    };
    store.save_resume_state(&state).await?;
    let mut old = vec![
        file("reuse", "move")?,
        file("stay", "survivor")?,
        file("remove", "survivor")?,
        file("before", "many-new")?,
        file("left", "ambiguous")?,
        file("right", "ambiguous")?,
    ];
    for index in 0..4097 {
        old.push(file(&format!("old/{index:04}"), "many-old")?);
    }
    store.write_observations(&old, ObservationTarget::Checkpointed).await?;
    state.phase = FINALIZING;
    state.advance()?;
    store.save_resume_state(&state).await?;
    store
        .commit_scan_generation(&state, &mut GenerationCommitResult::NotCommitted)
        .await?;
    state.phase = COMPLETED;
    state.advance()?;
    store.save_resume_state(&state).await?;
    let next = store.begin_scan_generation(epoch + 10).await?;
    assert_eq!(next.previous_version, state.version);
    state.generation = next.generation;
    state.incremental = true;
    state.phase = RUNNING;
    state.event_time = next.event_time;
    state.advance()?;
    store.save_resume_state(&state).await?;
    let time = state.event_time;
    let mut current = vec![
        file("reuse", "replacement")?,
        file("moved", "move")?,
        file("stay", "survivor")?,
        file("added", "survivor")?,
        file("single", "many-old")?,
        file("remaining", "ambiguous")?,
    ];
    for index in 0..4097 {
        current.push(file(&format!("new/{index:04}"), "many-new")?);
    }
    store.begin_resume_batch(&current).await?;
    let candidates = store.detect_resume_batch_events(&current).await?;
    store.write_resume_events(&candidates, time).await?;
    store
        .write_observations(&current, ObservationTarget::Incremental(&candidates))
        .await?;

    // 只确认一个旧别名的删除和一次改名，模拟其余候选尚未发布就中断。
    let mut pages = store.resolve_final_events(time).await?;
    let mut selected = Vec::new();
    let mut total = 0;
    loop {
        let page = pages.next_page().await?;
        if page.is_empty() {
            break;
        }
        assert!(page.len() <= 4096);
        total += page.len();
        selected.extend(
            page.into_iter()
                .filter(|event| matches!(event.item().relative_path.as_str(), "left" | "moved")),
        );
    }
    assert_eq!(total, 8203);
    assert_eq!(selected.len(), 2);
    assert!(
        selected
            .iter()
            .any(|event| event.previous_path().as_deref() == Some("reuse"))
    );
    store.write_final_events(&selected, time).await?;
    let keys = selected
        .iter()
        .filter_map(ScanFinalEvent::deletion_key)
        .collect::<Vec<_>>();
    store.delete_resume_entries(&keys).await?;

    let mut replay = store.resolve_final_events(time).await?;
    let mut seen = BTreeMap::new();
    loop {
        let page = replay.next_page().await?;
        if page.is_empty() {
            break;
        }
        for event in &page {
            assert!(
                seen.insert(event.item().relative_path.clone(), event.operation())
                    .is_none()
            );
        }
        store.write_final_events(&page, time).await?;
        let keys = page.iter().filter_map(ScanFinalEvent::deletion_key).collect::<Vec<_>>();
        store.delete_resume_entries(&keys).await?;
    }
    assert_eq!(seen.len(), total - 1);
    assert_eq!(seen["remaining"], "new");
    assert_eq!(seen["right"], "deleted");
    assert_eq!(seen["moved"], "rename");
    assert_eq!(seen["reuse"], "new");
    assert_eq!(seen["single"], "new");
    assert_eq!(seen["added"], "new");
    assert_eq!(seen["remove"], "deleted");
    assert_eq!(seen["before"], "deleted");
    for index in 0..4097 {
        assert_eq!(seen[&format!("new/{index:04}")], "new");
        assert_eq!(seen[&format!("old/{index:04}")], "deleted");
    }
    // 旧基线已清除，只有候选集合超出上限。事件已确认、候选清理前重放仍须一致。
    let mut published = store.resolve_final_events(time).await?;
    let mut count = 0;
    loop {
        let page = published.next_page().await?;
        if page.is_empty() {
            break;
        }
        for event in page {
            count += 1;
            assert_eq!(event.operation(), seen[&event.item().relative_path]);
            assert_ne!(event.operation(), "deleted");
        }
    }
    assert_eq!(count, 4102);
    store.cleanup_candidates(time).await?;
    assert!(store.resolve_final_events(time).await?.next_page().await?.is_empty());
    let persisted = store.resume_statistics(state.generation, Some(time)).await?;
    assert_eq!(persisted.summary.files, 4103);
    assert_eq!(
        persisted.events.iter().map(|summary| summary.entries).sum::<u64>(),
        8203
    );
    Ok(())
}
