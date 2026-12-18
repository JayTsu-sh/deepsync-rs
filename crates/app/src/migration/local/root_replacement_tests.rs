//! 在首项真实删除已完成、下一项尚未授权时替换源根。
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use data_mover::model::{ObservedEntry, StoragePath};
use data_mover::storage::{
    ListRequest, ListingStream, Namespace, PurgeFailure, PurgeOutcome, SourceDescriptor, StorageBuilder,
    StorageRoleFailure,
};
use db::DeletionStatus;

use super::*;
use crate::consumer::DatabaseConsumer;
use crate::migration::local::absence_tests::consumer_config;
use crate::scan::observe_path;

struct ReplaceAfterFirst {
    target: Arc<dyn Namespace>,
    source: PathBuf,
}

#[async_trait]
impl Namespace for ReplaceAfterFirst {
    async fn stat(&self, path: &StoragePath, fresh: bool) -> std::result::Result<SourceDescriptor, StorageRoleFailure> {
        self.target.stat(path, fresh).await
    }

    fn list(&self, request: ListRequest) -> ListingStream {
        self.target.list(request)
    }

    async fn purge_observed(
        &self, entry: &ObservedEntry, cancel: CancellationToken,
    ) -> std::result::Result<PurgeOutcome, PurgeFailure> {
        let result = self.target.purge_observed(entry, cancel).await?;
        assert_eq!(entry.path().as_str(), "first");
        let replace = || -> std::io::Result<()> {
            fs::rename(&self.source, self.source.with_file_name("original"))?;
            fs::create_dir(&self.source)?;
            fs::write(self.source.join("second"), b"restored")
        };
        replace().unwrap_or_else(|error| panic!("替换源根失败: {error}"));
        Ok(result)
    }
}

pub(super) async fn after_first_deletion(config: &ClickHouseConfig) -> Result<()> {
    let job = "root_replacement";
    let database = ClickHouseDatabase::connect(config, job).await?;
    database.initialize().await?;
    database.create_table(INCREMENTAL_SCAN_TABLE_BASE_NAME).await?;
    database.begin_copy_generation(&request("same", true)).await?;
    let parent = tempdir()?;
    let target_dir = tempdir()?;
    let source_dir = parent.path().join("source");
    fs::create_dir(&source_dir)?;
    let configured = source_dir.to_string_lossy();
    let source = create_storage(&configured, CreateStorageOptions::default()).await?;
    let mut target = create_storage(&target_dir.path().to_string_lossy(), CreateStorageOptions::default()).await?;
    let mut old = Vec::new();
    for name in ["first", "second"] {
        fs::write(source_dir.join(name), b"old")?;
        fs::write(target_dir.path().join(name), b"old")?;
        old.push(Arc::new(observe_path(source.storage(), Path::new(name)).await?));
    }
    database.batch_insert_base_record(&old).await?;
    database.commit_scan_generation().await?;
    database
        .finish_copy_generation(CopyGenerationPhase::Completed, None)
        .await?;
    let database = database.new_execution_scope();
    database.begin_copy_generation(&request("same", true)).await?;
    for name in ["first", "second"] {
        fs::remove_file(source_dir.join(name))?;
    }
    let root = source
        .roles
        .namespace()?
        .stat(&StoragePath::root(), true)
        .await
        .map_err(StorageError::from)?;
    let policy = SourceAbsenceCheck::new(Duration::from_secs(1), Duration::from_secs(3)).read_policy();
    let check = SourceAbsenceCheck::for_execution(
        policy,
        CancellationToken::new(),
        &configured,
        Some(root.source_identity),
    );
    target.roles = StorageBuilder::new(target.roles.identity().clone(), target.roles.capabilities().clone())
        .read_source(target.roles.read_source()?)
        .metadata(target.roles.metadata()?)
        .staged_destination(target.roles.staged_destination()?)
        .namespace(Arc::new(ReplaceAfterFirst {
            target: target.roles.namespace()?,
            source: source_dir.clone(),
        }))
        .build()
        .unwrap_or_else(|error| panic!("构造目标存储失败: {error}"));
    let mut events = BroadcastForwarder::new(8);
    let mut consumer = DatabaseConsumer::with_database(&consumer_config(job, config), database.clone()).await?;
    let writer = consumer.start(events.subscribe()).await?;
    let result = apply_deletions_and_renames(
        &database,
        &source,
        &target,
        TargetAccess::Exclusive,
        EntryCopy {
            job_id: job,
            job_dir: "",
            events: &events,
            enable_acl: false,
            is_source_reserved: true,
            options: CopyOptions::default(),
        },
        check,
    )
    .await;
    drop(events);
    writer.await??;
    assert!(
        matches!(
            result,
            Err(AppError::StorageError(StorageError::MirrorRootUnconfirmed { .. }))
        ),
        "{result:?}"
    );
    assert!(!target_dir.path().join("first").try_exists()?);
    assert_eq!(fs::read(source_dir.join("second"))?, b"restored");
    assert_eq!(fs::read(target_dir.path().join("second"))?, b"old");
    assert_eq!(
        database
            .current_copy_generation()
            .await?
            .target_reconciliation_completed,
        Some(false)
    );
    let mut candidates = database.detect_deleted_items().await?;
    assert!(
        matches!(candidates.next().await?, Some(DeletionStatus::Deleted(entry)) if entry.path().as_str() == "second")
    );
    assert!(candidates.next().await?.is_none());
    Ok(())
}
