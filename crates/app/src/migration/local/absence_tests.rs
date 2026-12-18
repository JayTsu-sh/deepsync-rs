//! 真实 CH 与 Local：漏扫、缺失、未知后代及硬链接的目标收尾。
use crate::migration_fixtures::request;
use std::{fs, path::Path, sync::Arc, time::Duration};
use task_model::migration::CopyGenerationPhase;

use async_trait::async_trait;
use clickhouse::Client;
use data_mover::model::{
    BackendKind, EntryKind, EntryOperationFailure, FailureClass, ObservedEntry, Operation, SourceIdentity, StoragePath,
    Transience,
};
use data_mover::storage::{
    ByteStream, ListRequest, ListingStream, Namespace, PurgeFailure, PurgeOutcome, ReadRequest, ReadSource,
    SourceDescriptor, StorageBuilder, StorageRoleFailure,
};
use db::catalogue::ComparisonMode;
use db::{ClickHouseConfig, ClickHouseDatabase, DatabaseError, DeletionStatus, INCREMENTAL_SCAN_TABLE_BASE_NAME};
use task_model::{SourcePresence, StorageEntryMessage, TargetDeletionOutcome, TargetRetentionReason, TransferMode};
use tokio_util::sync::CancellationToken;
use utils::app_config::{ClickHouseMode, DatabaseConfig};
use uuid::Uuid;

use super::target_reconciliation::{TargetAccess, apply_deletions_and_renames};
use crate::broadcast::BroadcastForwarder;
use crate::config::{ConsoleConfig, ConsumerConfig, JobType};
use crate::consumer::DatabaseConsumer;
use crate::error::{AppError, Result, StorageError};
use crate::migration::entry::{EntryCopy, EntryScope};
use crate::migration::file_copy::CopyOptions;
use crate::migration::target_absence::SourceAbsenceCheck;
use crate::observed_fixtures::observation;
use crate::scan::observe_path;
use crate::storage_factory::{CreateStorageOptions, StorageContext, create_storage};

pub(super) fn consumer_config(job: &str, config: &ClickHouseConfig) -> ConsumerConfig {
    ConsumerConfig {
        job_id: job.into(),
        job_type: JobType::IncrementalCopy,
        job_dir: String::new(),
        db_config: DatabaseConfig {
            enabled: true,
            batch_size: 8,
            clickhouse: config.clone(),
        },
        console_config: ConsoleConfig {
            raw_command_line: String::new(),
        },
        progress_callback_url: None,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TargetFixture {
    Matching,
    NonEmptyDirectory,
    Replaced,
    LostReply,
}

struct LostReply(Arc<dyn Namespace>);

#[async_trait]
impl Namespace for LostReply {
    async fn stat(&self, path: &StoragePath, fresh: bool) -> std::result::Result<SourceDescriptor, StorageRoleFailure> {
        self.0.stat(path, fresh).await
    }
    fn list(&self, request: ListRequest) -> ListingStream {
        self.0.list(request)
    }
    async fn purge_observed(
        &self, entry: &ObservedEntry, cancel: CancellationToken,
    ) -> std::result::Result<PurgeOutcome, PurgeFailure> {
        self.0.purge_observed(entry, cancel).await?;
        let error = EntryOperationFailure::new(
            entry.path().clone(),
            Operation::Namespace,
            FailureClass::Timeout,
            Transience::Unknown,
            "purge reply lost",
        )
        .unwrap_or_else(|e| panic!("{e}"));
        Err(StorageRoleFailure::Entry(error).into())
    }
}

async fn deletion_case(
    config: &ClickHouseConfig, present: bool, directory: bool, known_child: bool, target_fixture: TargetFixture,
) -> Result<()> {
    let conflicts = target_fixture == TargetFixture::NonEmptyDirectory;
    let replaced = target_fixture == TargetFixture::Replaced;
    let unknown = target_fixture == TargetFixture::LostReply;
    let job = format!("absence_{present}_{directory}_{known_child}_{target_fixture:?}");
    let database = ClickHouseDatabase::connect(config, &job).await?;
    database.initialize().await?;
    database.create_table(INCREMENTAL_SCAN_TABLE_BASE_NAME).await?;
    database.begin_copy_generation(&request("same", true)).await?;
    let source_root = tempfile::tempdir()?;
    let target_root = tempfile::tempdir()?;
    for root in [source_root.path(), target_root.path()] {
        if directory {
            std::fs::create_dir(root.join("entry"))?;
        } else {
            std::fs::write(root.join("entry"), b"payload")?;
        }
    }
    if known_child {
        for root in [source_root.path(), target_root.path()] {
            std::fs::write(root.join("entry/known"), b"known child")?;
        }
    } else if directory {
        std::fs::write(target_root.path().join("entry/unknown"), b"unowned child")?;
    }
    let source =
        Arc::new(create_storage(&source_root.path().to_string_lossy(), CreateStorageOptions::default()).await?);
    let mut target = create_storage(&target_root.path().to_string_lossy(), CreateStorageOptions::default()).await?;
    if unknown {
        target.roles = StorageBuilder::new(target.roles.identity().clone(), target.roles.capabilities().clone())
            .read_source(target.roles.read_source()?)
            .metadata(target.roles.metadata()?)
            .staged_destination(target.roles.staged_destination()?)
            .namespace(Arc::new(LostReply(target.roles.namespace()?)))
            .build()
            .unwrap_or_else(|error| panic!("构造丢失回执的存储失败: {error}"));
    }
    let mut old = vec![Arc::new(observe_path(source.storage(), Path::new("entry")).await?)];
    if known_child {
        old.push(Arc::new(
            observe_path(source.storage(), Path::new("entry/known")).await?,
        ));
    }
    database.batch_insert_base_record(&old).await?;
    database.commit_scan_generation().await?;
    database
        .finish_copy_generation(CopyGenerationPhase::Completed, None)
        .await?;
    let database = database.new_execution_scope();
    let run = request("same", true);
    database.begin_copy_generation(&run).await?;
    if !present {
        if known_child {
            std::fs::remove_file(source_root.path().join("entry/known"))?;
        }
        if directory {
            std::fs::remove_dir(source_root.path().join("entry"))?;
        } else {
            std::fs::remove_file(source_root.path().join("entry"))?;
        }
    }
    if replaced {
        let path = target_root.path().join("entry");
        std::fs::rename(&path, target_root.path().join("previous"))?;
        std::fs::write(path, b"foreign")?;
    }
    if conflicts {
        let target_path = target_root.path().join("entry");
        std::fs::remove_file(&target_path)?;
        std::fs::create_dir(&target_path)?;
        std::fs::write(target_path.join("child"), b"keep")?;
    }
    // 本轮未给 compare_catalogue_batch 交付 entry，模拟过滤或未命中的旧确认事实。
    let mut events = BroadcastForwarder::new(8);
    let mut received = events.subscribe();
    let mut consumer = DatabaseConsumer::with_database(&consumer_config(&job, config), database.clone()).await?;
    let writer = consumer.start(events.subscribe()).await?;
    let result = apply_deletions_and_renames(
        &database,
        &source,
        &target,
        if replaced {
            TargetAccess::Shared
        } else {
            TargetAccess::Exclusive
        },
        EntryCopy {
            job_id: &job,
            job_dir: "",
            events: &events,
            enable_acl: false,
            is_source_reserved: true,
            options: CopyOptions {
                transfer_mode: TransferMode::Direct,
                ..Default::default()
            },
        },
        SourceAbsenceCheck::new(Duration::from_secs(1), Duration::from_secs(3)),
    )
    .await;
    assert_eq!(
        result.is_ok(),
        !unknown && (present || !directory || known_child),
        "{result:?}"
    );
    let messages: Vec<_> = std::iter::from_fn(|| received.try_recv().ok())
        .filter_map(|message| match message {
            StorageEntryMessage::TargetDeletion {
                entry,
                outcome: TargetDeletionOutcome::Deleted,
                ..
            } => Some(StorageEntryMessage::Deleted(entry)),
            StorageEntryMessage::TargetDeletion { .. } => None,
            message => Some(message),
        })
        .collect();
    if present {
        assert!(
            matches!(messages.as_slice(), [StorageEntryMessage::TargetPreserved { retention, .. }] if retention.source_presence == SourcePresence::Present)
        );
    } else if known_child {
        assert!(
            matches!(messages.as_slice(), [StorageEntryMessage::Deleted(child), StorageEntryMessage::Deleted(parent)] if child.path().as_str() == "entry/known" && parent.path().as_str() == "entry")
        );
    } else if unknown {
        assert!(matches!(messages.as_slice(), [StorageEntryMessage::Error { .. }]));
    } else if directory || conflicts || replaced {
        assert!(messages.iter().any(|message| matches!(message, StorageEntryMessage::TargetPreserved { retention, .. } if retention.source_presence == SourcePresence::Absent)));
        assert!(
            !messages
                .iter()
                .any(|message| matches!(message, StorageEntryMessage::Deleted(_)))
        );
    } else {
        assert!(matches!(messages.as_slice(), [StorageEntryMessage::Deleted(_)]));
    }
    drop(events);
    writer.await??;
    let page = database
        .incremental_copy_changes(&run.execution_id, 0, 10)
        .await?
        .ok_or(DatabaseError::CopyExecutionUnavailable)?;
    assert_eq!(page.changes.len(), 1 + usize::from(known_child));
    if !directory || known_child {
        let change = &page.changes[usize::from(known_child)];
        assert_eq!(change.path, if known_child { "entry/known" } else { "entry" });
        if present {
            assert_eq!(change.kind, "deletion_unconfirmed");
            assert_eq!(change.source_presence.as_deref(), Some("present"));
            assert_eq!(change.target_outcome.as_deref(), Some("preserved"));
        } else {
            assert_eq!(change.kind, "source_deleted");
            assert_eq!(change.source_presence.as_deref(), Some("absent"));
            assert_eq!(
                change.target_outcome.as_deref(),
                Some(if unknown {
                    "unknown"
                } else if conflicts || replaced {
                    "preserved"
                } else {
                    "deleted"
                })
            );
            if conflicts {
                assert!(change.reason.as_ref().is_some_and(|reason| !reason.is_empty()));
            }
        }
    }
    if directory {
        let change = &page.changes[0];
        assert_eq!(change.path, "entry");
        assert_eq!(
            change.target_outcome.as_deref(),
            Some(if present {
                "preserved"
            } else if known_child {
                "deleted"
            } else {
                "failed"
            })
        );
    }
    if replaced {
        assert_eq!(std::fs::read(target_root.path().join("entry"))?, b"foreign");
    }
    let retained = present || conflicts || replaced || (directory && !known_child);
    assert_eq!(database.get_count("base").await?, u64::from(retained || unknown));
    assert_eq!(target_root.path().join("entry").exists(), retained);
    if directory && !known_child {
        assert_eq!(
            std::fs::read(target_root.path().join("entry/unknown"))?,
            b"unowned child"
        );
    }
    if conflicts {
        assert_eq!(std::fs::read(target_root.path().join("entry/child"))?, b"keep");
    }
    eprintln!(
        "source-absence cluster={} present={present} directory={directory} known_child={known_child} target_conflict={conflicts} target_retained={retained} recursive_delete=false",
        config.cluster.is_some()
    );
    Ok(())
}

// 适配器仅在测试中提供跨轮稳定身份；读取仍交由真实 Local role 校验并执行。
struct StableSource {
    inner: Arc<dyn ReadSource>,
    identity: SourceIdentity,
}

#[async_trait]
impl ReadSource for StableSource {
    async fn describe(&self, path: &StoragePath) -> std::result::Result<SourceDescriptor, StorageRoleFailure> {
        let mut descriptor = self.inner.describe(path).await?;
        descriptor.source_identity = self.identity.clone();
        Ok(descriptor)
    }
    async fn read(&self, mut request: ReadRequest) -> std::result::Result<ByteStream, StorageRoleFailure> {
        request.expected_source = Some(self.inner.describe(&request.path).await?.source_identity);
        self.inner.read(request).await
    }
}

async fn stable_source(root: &Path, handle: &[u8]) -> Result<StorageContext> {
    let original = create_storage(&root.to_string_lossy(), CreateStorageOptions::default()).await?;
    let identity = observation(
        BackendKind::Nfs,
        "old".into(),
        EntryKind::File,
        7,
        [0; 3],
        None,
        Some(handle.to_vec()),
        None,
        None,
    )
    .source_identity()
    .clone();
    let roles = StorageBuilder::new(identity.backend().clone(), original.roles.capabilities().clone())
        .read_source(Arc::new(StableSource {
            inner: original.roles.read_source()?,
            identity,
        }))
        .staged_destination(original.roles.staged_destination()?)
        .namespace(original.roles.namespace()?)
        .metadata(original.roles.metadata()?)
        .build()
        .map_err(|error| AppError::ConfigError(error.to_string()))?;
    Ok(StorageContext {
        roles,
        block_size: original.block_size,
        reconnect_config: None,
    })
}

async fn stable_entry(source: &StorageContext, path: &str) -> Result<Arc<ObservedEntry>> {
    let actual = observe_path(source.storage(), Path::new(path)).await?;
    let descriptor = source.roles.read_source()?.describe(actual.path()).await?;
    Ok(Arc::new(
        ObservedEntry::new(
            actual.path().clone(),
            actual.kind(),
            actual.size(),
            actual.modified(),
            descriptor.source_identity,
        )
        .map_err(StorageError::from)?
        .with_metadata(actual.metadata().clone()),
    ))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LinkCase {
    RenameAndLink,
    SharedRename,
    SharedAdditional,
    OldNotObserved,
    BothObserved,
}

fn link_copy<'a>(
    job: &'a str, events: &'a BroadcastForwarder<StorageEntryMessage>, cancel: Option<CancellationToken>,
) -> EntryCopy<'a> {
    EntryCopy {
        job_id: job,
        job_dir: "",
        events,
        enable_acl: false,
        is_source_reserved: true,
        options: CopyOptions {
            transfer_mode: TransferMode::Direct,
            cancel,
            ..Default::default()
        },
    }
}

// 旧路径被另一文件占用时，旧身份可能在新路径完成比较之后才从基线消失。
async fn reused_path_case(config: &ClickHouseConfig, job: &str, batches: &[&[usize]]) -> Result<()> {
    let database = ClickHouseDatabase::connect(config, job).await?;
    database.initialize().await?;
    database.create_table(INCREMENTAL_SCAN_TABLE_BASE_NAME).await?;
    database.begin_copy_generation(&request("same", true)).await?;
    let root = tempfile::tempdir()?;
    let dest = tempfile::tempdir()?;
    fs::write(root.path().join("old"), b"payload")?;
    fs::write(dest.path().join("old"), b"payload")?;
    let source = Arc::new(stable_source(root.path(), b"original").await?);
    database
        .batch_insert_base_record(&[stable_entry(&source, "old").await?])
        .await?;
    database.commit_scan_generation().await?;
    database
        .finish_copy_generation(CopyGenerationPhase::Completed, None)
        .await?;

    fs::rename(root.path().join("old"), root.path().join("new"))?;
    fs::write(root.path().join("old"), b"another")?;
    let replacement = stable_source(root.path(), b"replacement").await?;
    let entries = [
        stable_entry(&source, "new").await?,
        stable_entry(&replacement, "old").await?,
    ];
    let target = Arc::new(create_storage(&dest.path().to_string_lossy(), CreateStorageOptions::default()).await?);
    let database = database.new_execution_scope();
    database.begin_copy_generation(&request("same", true)).await?;
    let mut events = BroadcastForwarder::new(8);
    let mut received = events.subscribe();
    let mut published = 0;
    for batch in batches {
        let items: Vec<_> = batch.iter().map(|&index| entries[index].clone()).collect();
        let changes = database
            .compare_catalogue_batch(&items, ComparisonMode::AwaitCopyAcknowledgement)
            .await?;
        for change in changes {
            let entry = &change.item.entry;
            let storage = if entry.path().as_str() == "old" {
                &replacement
            } else {
                &*source
            };
            link_copy(job, &events, None)
                .apply(entry, storage, &target, EntryScope::Content)
                .await?;
            database.batch_insert_completed_records(&[change.item]).await?;
            published += 1;
        }
    }
    let mut consumer = DatabaseConsumer::with_database(&consumer_config(job, config), database.clone()).await?;
    let writer = consumer.start(events.subscribe()).await?;
    apply_deletions_and_renames(
        &database,
        &source,
        &target,
        TargetAccess::Shared,
        link_copy(job, &events, None),
        SourceAbsenceCheck::new(Duration::from_secs(1), Duration::from_secs(3)),
    )
    .await?;
    drop(events);
    writer.await??;
    published += std::iter::from_fn(|| received.try_recv().ok())
        .filter(|m| matches!(m, StorageEntryMessage::New(_)))
        .count();
    database.commit_scan_generation().await?;
    database
        .finish_copy_generation(CopyGenerationPhase::Completed, None)
        .await?;
    assert_eq!(fs::read(dest.path().join("old"))?, b"another");
    assert_eq!(published, 2, "{job}");
    assert_eq!(fs::read(dest.path().join("new"))?, b"payload");
    eprintln!(
        "source-absence cluster={} case={job} both_published=true",
        config.cluster.is_some()
    );
    Ok(())
}

async fn retained_link_under_renamed_directory(config: &ClickHouseConfig, into_directory: bool) -> Result<()> {
    let (job, old, after_move, first, second) = if into_directory {
        ("link_into_rename", "a", "a", "E/b", "E/c")
    } else {
        ("link_under_rename", "D/a", "E/a", "b", "c")
    };
    let db = ClickHouseDatabase::connect(config, job).await?;
    db.initialize().await?;
    db.begin_copy_generation(&request("same", true)).await?;
    let source_root = tempfile::tempdir()?;
    let target_root = tempfile::tempdir()?;
    for root in [&source_root, &target_root] {
        fs::create_dir(root.path().join("D"))?;
        fs::write(root.path().join(old), b"payload")?;
        fs::write(root.path().join("D/other"), b"sibling")?;
    }
    let source = stable_source(source_root.path(), b"link").await?;
    let item = |path: &str, kind: EntryKind, handle: &[u8]| {
        Arc::new(observation(
            BackendKind::Nfs,
            path.into(),
            kind,
            7,
            [0; 3],
            None,
            Some(handle.to_vec()),
            None,
            None,
        ))
    };
    db.batch_insert_base_record(&[
        item("D", EntryKind::Directory, b"dir"),
        item("D/other", EntryKind::File, b"sibling"),
        stable_entry(&source, old).await?,
    ])
    .await?;
    db.commit_scan_generation().await?;
    db.finish_copy_generation(CopyGenerationPhase::Completed, None).await?;
    fs::rename(source_root.path().join("D"), source_root.path().join("E"))?;
    fs::rename(source_root.path().join(after_move), source_root.path().join(first))?;
    fs::hard_link(source_root.path().join(first), source_root.path().join(second))?;
    let db = db.new_execution_scope();
    db.begin_copy_generation(&request("same", true)).await?;
    assert!(
        db.compare_catalogue_batch(
            &[
                item("E", EntryKind::Directory, b"dir"),
                item("E/other", EntryKind::File, b"sibling"),
                stable_entry(&source, first).await?,
                stable_entry(&source, second).await?,
            ],
            ComparisonMode::AwaitCopyAcknowledgement
        )
        .await?
        .is_empty()
    );
    let target = create_storage(&target_root.path().to_string_lossy(), CreateStorageOptions::default()).await?;
    let mut events = BroadcastForwarder::new(32);
    let mut received = events.subscribe();
    Box::pin(apply_deletions_and_renames(
        &db,
        &source,
        &target,
        TargetAccess::Exclusive,
        link_copy(job, &events, None),
        SourceAbsenceCheck::new(Duration::from_secs(1), Duration::from_secs(3)),
    ))
    .await?;
    assert!(!target_root.path().join("E/a").exists());
    for path in [old, first, second] {
        assert_eq!(fs::read(target_root.path().join(path))?, b"payload");
    }
    assert_eq!(fs::read(target_root.path().join("E/other"))?, b"sibling");
    let messages: Vec<_> = std::iter::from_fn(|| received.try_recv().ok()).collect();
    for path in ["D", old] {
        assert!(messages.iter().any(|message| matches!(
            message, StorageEntryMessage::TargetPreserved { retention, .. }
            if retention.target_path.as_deref() == Some(path)
                && retention.reason == TargetRetentionReason::AmbiguousIdentity
        )));
    }
    Ok(())
}

async fn hardlink_case(config: &ClickHouseConfig, case: LinkCase) -> Result<()> {
    let shared_rename = matches!(case, LinkCase::SharedRename | LinkCase::SharedAdditional);
    let job = match case {
        LinkCase::RenameAndLink => "rename_and_link",
        LinkCase::SharedRename => "shared_rename",
        LinkCase::SharedAdditional => "shared_additional",
        LinkCase::OldNotObserved => "hardlink",
        LinkCase::BothObserved => "hardlink_both",
    };
    let database = ClickHouseDatabase::connect(config, job).await?;
    database.initialize().await?;
    database.create_table(INCREMENTAL_SCAN_TABLE_BASE_NAME).await?;
    database.begin_copy_generation(&request("same", true)).await?;
    let source_root = tempfile::tempdir()?;
    let target_root = tempfile::tempdir()?;
    fs::write(source_root.path().join("old"), b"payload")?;
    fs::hard_link(source_root.path().join("old"), source_root.path().join("new"))?;
    fs::write(target_root.path().join("old"), b"payload")?;
    let source = Arc::new(stable_source(source_root.path(), b"same-inode").await?);
    database
        .batch_insert_base_record(&[stable_entry(&source, "old").await?])
        .await?;
    database.commit_scan_generation().await?;
    database
        .finish_copy_generation(CopyGenerationPhase::Completed, None)
        .await?;
    let split = case == LinkCase::RenameAndLink;
    if split {
        fs::hard_link(source_root.path().join("new"), source_root.path().join("last"))?;
    }
    if shared_rename || split {
        fs::remove_file(source_root.path().join("old"))?;
    }
    let database = database.new_execution_scope();
    database.begin_copy_generation(&request("same", true)).await?;
    assert!(
        database
            .compare_catalogue_batch(
                &[stable_entry(&source, "new").await?],
                ComparisonMode::AwaitCopyAcknowledgement
            )
            .await?
            .is_empty()
    );
    if split {
        assert!(
            database
                .compare_catalogue_batch(
                    &[stable_entry(&source, "last").await?],
                    ComparisonMode::AwaitCopyAcknowledgement
                )
                .await?
                .is_empty()
        );
    }
    if case == LinkCase::BothObserved {
        // 新路径先到，旧路径跨批次随后到达，不能依赖单批次内看齐所有硬链接。
        assert!(
            database
                .compare_catalogue_batch(
                    &[stable_entry(&source, "old").await?],
                    ComparisonMode::AwaitCopyAcknowledgement
                )
                .await?
                .is_empty()
        );
    }
    let target =
        Arc::new(create_storage(&target_root.path().to_string_lossy(), CreateStorageOptions::default()).await?);
    let mut events = BroadcastForwarder::new(8);
    let mut received = events.subscribe();
    let mut consumer = DatabaseConsumer::with_database(&consumer_config(job, config), database.clone()).await?;
    let writer = consumer.start(events.subscribe()).await?;
    let check = || SourceAbsenceCheck::new(Duration::from_secs(1), Duration::from_secs(3));
    if case == LinkCase::BothObserved {
        // 仅子操作被停止，任务并未取消，须发出失败事件。下一次复核仍可重试。
        let child = CancellationToken::new();
        child.cancel();
        assert!(
            apply_deletions_and_renames(
                &database,
                &source,
                &target,
                TargetAccess::Exclusive,
                link_copy(job, &events, Some(child)),
                check()
            )
            .await
            .is_err()
        );
        assert!(matches!(
            received.try_recv(),
            Ok(StorageEntryMessage::CopyChangeFailed { .. })
        ));
        assert!(!target_root.path().join("new").exists());
    }
    apply_deletions_and_renames(
        &database,
        &source,
        &target,
        if shared_rename {
            TargetAccess::Shared
        } else {
            TargetAccess::Exclusive
        },
        link_copy(job, &events, None),
        check(),
    )
    .await?;
    let messages: Vec<_> = std::iter::from_fn(|| received.try_recv().ok()).collect();
    if case != LinkCase::BothObserved {
        let expected = if shared_rename || split {
            SourcePresence::Absent
        } else {
            SourcePresence::Present
        };
        assert!(messages.iter().any(|message| matches!(message, StorageEntryMessage::TargetPreserved { retention, .. } if retention.source_presence == expected)));
    }
    assert!(
        messages
            .iter()
            .any(|message| matches!(message, StorageEntryMessage::New(_)))
    );
    assert!(!messages.iter().any(|message| matches!(
        message,
        StorageEntryMessage::CopyRenameRecovered(_) | StorageEntryMessage::Renamed(_) | StorageEntryMessage::Deleted(_)
    )));
    drop(events);
    writer.await??;
    assert_eq!(database.get_count("base").await?, if split { 3 } else { 2 });
    if split {
        assert_eq!(fs::read(target_root.path().join("last"))?, b"payload");
    }
    for path in ["old", "new"] {
        assert_eq!(fs::read(target_root.path().join(path))?, b"payload");
    }
    if case != LinkCase::OldNotObserved {
        database.commit_scan_generation().await?;
        database
            .finish_copy_generation(CopyGenerationPhase::Completed, None)
            .await?;
        let database = database.new_execution_scope();
        let mut next = request("same", true);
        next.delete_target = case != LinkCase::SharedRename;
        database.begin_copy_generation(&next).await?;
        let paths: &[&str] = match case {
            LinkCase::SharedRename => {
                fs::rename(source_root.path().join("new"), source_root.path().join("last"))?;
                &["last"]
            }
            LinkCase::RenameAndLink => &["new", "last"],
            LinkCase::SharedAdditional => {
                fs::hard_link(source_root.path().join("new"), source_root.path().join("last"))?;
                fs::write(target_root.path().join("old"), b"foreign")?;
                &["new", "last"]
            }
            _ => &["new", "old"],
        };
        for path in paths {
            assert!(
                database
                    .compare_catalogue_batch(
                        &[stable_entry(&source, path).await?],
                        ComparisonMode::AwaitCopyAcknowledgement
                    )
                    .await?
                    .is_empty()
            );
        }
        let mut candidates = database.detect_deleted_items().await?;
        if case == LinkCase::SharedAdditional {
            assert!(
                matches!(candidates.next().await?, Some(DeletionStatus::AdditionalPath(last)) if last.path().as_str() == "last")
            );
        }
        if shared_rename || split {
            assert!(
                matches!(candidates.next().await?, Some(DeletionStatus::Deleted(old)) if old.path().as_str() == "old")
            );
        }
        if case == LinkCase::SharedRename {
            assert!(
                matches!(candidates.next().await?, Some(DeletionStatus::Renamed(from, to)) if from.path().as_str() == "new" && to.path().as_str() == "last")
            );
        }
        assert!(candidates.next().await?.is_none());
        if shared_rename {
            let mut events = BroadcastForwarder::new(8);
            let mut consumer = DatabaseConsumer::with_database(&consumer_config(job, config), database.clone()).await?;
            let writer = consumer.start(events.subscribe()).await?;
            let access = if next.delete_target {
                TargetAccess::Exclusive
            } else {
                TargetAccess::Shared
            };
            apply_deletions_and_renames(
                &database,
                &source,
                &target,
                access,
                link_copy(job, &events, None),
                check(),
            )
            .await?;
            drop(events);
            writer.await??;
            for name in ["new", "last"] {
                assert_eq!(fs::read(target_root.path().join(name))?, b"payload");
            }
            if case == LinkCase::SharedRename {
                assert_eq!(fs::read(target_root.path().join("old"))?, b"payload");
                assert_eq!(database.get_count("base").await?, 3);
            }
        }
    }
    eprintln!(
        "source-absence cluster={} case={case:?} copied_new=true second_round_old_target_and_fact_retained=true",
        config.cluster.is_some()
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires owned ClickHouse pair from run-notification-archive-local.py --source-absence"]
async fn real_source_absence_guards_target_mutations() -> Result<()> {
    let dsn = std::env::var("LAB_COPY_GENERATION_DSN")
        .map_err(|_| AppError::ConfigError("isolated ClickHouse URL required".into()))?;
    let admin = Client::default().with_url(&dsn).with_user("default");
    for cluster in [false, true] {
        let config = ClickHouseConfig {
            path_shard_dsns: None,
            mode: if cluster {
                ClickHouseMode::Cluster
            } else {
                ClickHouseMode::Single
            },
            cluster: cluster.then(|| "notification_cluster".into()),
            dsn: dsn.clone(),
            database: format!("ts_source_absence_{}", Uuid::new_v4().simple()),
            username: "default".into(),
            password: None,
            dial_timeout: 10,
            read_timeout: 60,
        };
        let on_cluster = if cluster {
            " ON CLUSTER notification_cluster"
        } else {
            ""
        };
        admin
            .query(&format!("CREATE DATABASE {}{on_cluster}", config.database))
            .execute()
            .await
            .map_err(DatabaseError::from)?;
        let result: Result<()> = Box::pin(async {
            for into_directory in [true, false] {
                Box::pin(retained_link_under_renamed_directory(&config, into_directory)).await?;
            }
            hardlink_case(&config, LinkCase::RenameAndLink).await?;
            reused_path_case(&config, "new_first", &[&[0], &[1]]).await?;
            reused_path_case(&config, "replacement_first", &[&[1], &[0]]).await?;
            reused_path_case(&config, "same_batch", &[&[0, 1]]).await?;
            for present in [false, true] {
                for directory in [false, true] {
                    deletion_case(&config, present, directory, false, TargetFixture::Matching).await?;
                }
            }
            deletion_case(&config, false, true, true, TargetFixture::Matching).await?;
            deletion_case(&config, false, false, false, TargetFixture::NonEmptyDirectory).await?;
            deletion_case(&config, false, false, false, TargetFixture::Replaced).await?;
            deletion_case(&config, false, false, false, TargetFixture::LostReply).await?;
            hardlink_case(&config, LinkCase::BothObserved).await?;
            hardlink_case(&config, LinkCase::SharedRename).await?;
            hardlink_case(&config, LinkCase::SharedAdditional).await?;
            hardlink_case(&config, LinkCase::OldNotObserved).await
        })
        .await;
        let cleanup = admin
            .query(&format!("DROP DATABASE {}{on_cluster} SYNC", config.database))
            .execute()
            .await
            .map_err(DatabaseError::from);
        result?;
        cleanup?;
    }
    Ok(())
}

#[tokio::test]
async fn already_absent_targets_do_not_increase_deletion_totals() -> Result<()> {
    use crate::consumer::stats::IncrementalStats;

    let root = tempfile::tempdir()?;
    std::fs::create_dir(root.path().join("dir"))?;
    std::fs::write(root.path().join("file"), b"old")?;
    #[cfg(unix)]
    std::os::unix::fs::symlink("file", root.path().join("link"))?;
    let storage = create_storage(&root.path().to_string_lossy(), CreateStorageOptions::default()).await?;
    let mut stats = IncrementalStats::new(JobType::IncrementalCopy, String::new(), String::new(), String::new());
    for name in [
        "dir",
        "file",
        #[cfg(unix)]
        "link",
    ] {
        let entry = Arc::new(observe_path(storage.storage(), Path::new(name)).await?);
        stats.update_from_message(&StorageEntryMessage::TargetDeletion {
            entry,
            source: SourcePresence::Absent,
            outcome: TargetDeletionOutcome::AlreadyAbsent,
            reason: None,
        });
    }
    assert_eq!(stats.deleted.total_count(), 0);
    Ok(())
}
