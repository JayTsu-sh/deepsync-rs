//! 用真实悬空链接验证原值比较、修复及逐项结论。
use super::*;
use async_trait::async_trait;
use data_mover::model::{EntryIdentityKey, EntryKind, MetadataObservations, ObservationPlan};
use data_mover::model::{StorageTimestamp, SymlinkTarget, SymlinkTargetEncoding, TimePrecision};
use data_mover::storage::CreateSymlinkRequest;
use data_mover::storage::{ListRequest, ListingStream, Namespace, SourceDescriptor, StorageBuilder};
use data_mover::storage::{Metadata, MetadataBatchFailure, MetadataMutation};
use std::future::pending;
use std::os::unix::fs::{MetadataExt, symlink};
use std::result::Result as StdResult;
use tokio::io::{AsyncReadExt, duplex};
use tokio::time::timeout;

async fn link(storage: &StorageContext, bytes: &[u8], seconds: i128) -> Result<()> {
    let request = CreateSymlinkRequest {
        path: StoragePath::new("link").unwrap(),
        target: SymlinkTarget::new(SymlinkTargetEncoding::UnixBytes, bytes).unwrap(),
        accessed: None,
        modified: Some(StorageTimestamp::new(seconds * 1_000_000_000, TimePrecision::Seconds).unwrap()),
        uid: None,
        gid: None,
    };
    storage
        .storage()
        .namespace()
        .unwrap()
        .create_symlink(request)
        .await
        .map_err(StorageError::from)?;
    Ok(())
}

#[tokio::test]
async fn full_checks_exact_link_bytes_without_resolving_targets() -> Result<()> {
    for (left, right) in [
        (b"alpha".as_slice(), b"bravo".as_slice()),
        (b"a", b"./a"),
        (b"missing", b"missing"),
        (b"\xff", b"\xfe"),
    ] {
        let source = tempfile::tempdir()?;
        let target = tempfile::tempdir()?;
        let path = Path::new("link");
        let mut ctx = local_check(source.path(), target.path()).await?;
        link(&ctx.src_storage, left, 100).await?;
        link(&ctx.dest_storage, right, 100).await?;
        let entry = observe_path(ctx.src_storage.storage(), path).await?;
        assert_eq!(
            ctx.process_entry(&entry, path, "symlink").await?.0,
            IntegrityOutcome::Passed
        );
        ctx.options.mode = IntegrityCheckMode::Full;
        let expected = if left == right {
            IntegrityOutcome::Passed
        } else {
            IntegrityOutcome::Mismatch(FixStatus::NotAttempted)
        };
        assert_eq!(ctx.process_entry(&entry, path, "symlink").await?.0, expected);
        if expected != IntegrityOutcome::Passed {
            assert!(ctx.issues.text().await.contains("content"));
        }
    }
    Ok(())
}

#[tokio::test]
async fn auto_fix_never_mutates_a_link_referent() -> Result<()> {
    let source = tempfile::tempdir()?;
    let target = tempfile::tempdir()?;
    let path = Path::new("link");
    let referent = target.path().join("bravo");
    fs::write(&referent, b"keep")?;
    let before = fs::metadata(&referent)?.modified()?;
    let mut ctx = local_check(source.path(), target.path()).await?;
    ctx.options.mode = IntegrityCheckMode::Full;
    link(&ctx.src_storage, b"alpha", 100).await?;
    link(&ctx.dest_storage, b"bravo", 200).await?;
    let entry = observe_path(ctx.src_storage.storage(), path).await?;
    let original = fs::symlink_metadata(target.path().join(path))?;
    let outcome = ctx.process_entry(&entry, path, "symlink").await?.0;
    assert_eq!(fs::metadata(&referent)?.modified()?, before);
    let updated = fs::symlink_metadata(target.path().join(path))?;
    assert_eq!(original.ino(), updated.ino());
    if cfg!(target_os = "linux") {
        assert_eq!(outcome, IntegrityOutcome::Mismatch(FixStatus::PartiallyFixed));
        assert_eq!(updated.mtime(), 100);
    } else {
        assert_eq!(outcome, IntegrityOutcome::Mismatch(FixStatus::NotAttempted));
    }
    assert!(ctx.issues.text().await.contains("content, mtime"));
    assert_eq!(fs::read_link(target.path().join(path))?, Path::new("bravo"));
    fs::remove_file(target.path().join(path))?;
    link(&ctx.dest_storage, b"bravo", 100).await?;
    assert_eq!(
        ctx.process_entry(&entry, path, "symlink").await?.0,
        IntegrityOutcome::Mismatch(FixStatus::NotAttempted)
    );
    Ok(())
}

#[tokio::test]
async fn missing_wrong_kind_and_stale_source_are_distinct() -> Result<()> {
    let source = tempfile::tempdir()?;
    let target = tempfile::tempdir()?;
    let path = Path::new("link");
    let mut ctx = local_check(source.path(), target.path()).await?;
    ctx.options.mode = IntegrityCheckMode::Full;
    symlink("missing", source.path().join(path))?;
    let entry = observe_path(ctx.src_storage.storage(), path).await?;
    assert_eq!(
        ctx.process_entry(&entry, path, "symlink").await?.0,
        IntegrityOutcome::Missing
    );
    fs::write(target.path().join(path), b"file")?;
    assert_eq!(
        ctx.process_entry(&entry, path, "symlink").await?.0,
        IntegrityOutcome::Mismatch(FixStatus::NotAttempted)
    );
    fs::remove_file(source.path().join(path))?;
    assert_eq!(
        ctx.process_entry(&entry, path, "symlink").await?.0,
        IntegrityOutcome::Unverified
    );
    Ok(())
}

struct LinkFault {
    inner: Arc<dyn Namespace>,
    cancel: Option<CancellationToken>,
}

#[async_trait]
impl Namespace for LinkFault {
    async fn stat(&self, path: &StoragePath, fresh: bool) -> StdResult<SourceDescriptor, StorageRoleFailure> {
        self.inner.stat(path, fresh).await
    }

    fn list(&self, request: ListRequest) -> ListingStream {
        self.inner.list(request)
    }

    async fn read_link(&self, path: &StoragePath) -> StdResult<SymlinkTarget, StorageRoleFailure> {
        if let Some(cancel) = &self.cancel {
            cancel.cancel();
            return pending().await;
        }
        Err(StorageRoleFailure::Entry(
            EntryOperationFailure::new(
                path.clone(),
                Operation::Namespace,
                FailureClass::PermissionDenied,
                Transience::Permanent,
                "read link denied",
            )
            .unwrap(),
        ))
    }
}

#[tokio::test]
async fn failed_and_cancelled_link_reads_do_not_report_missing() -> Result<()> {
    for cancel in [false, true] {
        let source = tempfile::tempdir()?;
        let target = tempfile::tempdir()?;
        let mut ctx = local_check(source.path(), target.path()).await?;
        ctx.options.mode = IntegrityCheckMode::Full;
        link(&ctx.src_storage, b"a", 100).await?;
        link(&ctx.dest_storage, b"a", 100).await?;
        let roles = &mut Arc::make_mut(&mut ctx.dest_storage).roles;
        *roles = StorageBuilder::new(roles.identity().clone(), roles.capabilities().clone())
            .read_source(roles.read_source().unwrap())
            .staged_destination(roles.staged_destination().unwrap())
            .metadata(roles.metadata().unwrap())
            .namespace(Arc::new(LinkFault {
                inner: roles.namespace().unwrap(),
                cancel: cancel.then(|| ctx.cancel.clone()),
            }))
            .build()
            .unwrap();
        let path = Path::new("link");
        let entry = observe_path(ctx.src_storage.storage(), path).await?;
        let result = timeout(Duration::from_secs(2), ctx.process_entry(&entry, path, "symlink"))
            .await
            .unwrap();
        if cancel {
            assert!(result.unwrap_err().is_confirmed_cancellation());
            assert!(ctx.issues.text().await.is_empty());
        } else {
            let (outcome, reason) = result?;
            assert_eq!(outcome, IntegrityOutcome::Unverified);
            assert!(reason.unwrap().to_string().contains("Destination"));
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn both_modes_repair_only_the_dangling_link_and_reject_a_replacement() -> Result<()> {
    for mode in [IntegrityCheckMode::Full, IntegrityCheckMode::Quick] {
        let source = tempfile::tempdir()?;
        let target = tempfile::tempdir()?;
        let mut ctx = local_check(source.path(), target.path()).await?;
        ctx.options.mode = mode;
        link(&ctx.src_storage, b"absent", 100).await?;
        link(&ctx.dest_storage, b"absent", 200).await?;
        let path = Path::new("link");
        let current = target.path().join(path);
        let entry = observe_path(ctx.src_storage.storage(), path).await?;
        let before = fs::symlink_metadata(&current)?;
        let outcome = ctx.process_entry(&entry, path, "symlink").await?.0;
        assert_eq!(outcome, IntegrityOutcome::Mismatch(FixStatus::Fixed));
        let after = fs::symlink_metadata(&current)?;
        assert_eq!(before.ino(), after.ino());
        assert_eq!(after.mtime(), 100);
        assert_eq!(
            ctx.process_entry(&entry, path, "symlink").await?.0,
            IntegrityOutcome::Passed
        );
        let observed = observe_path(ctx.dest_storage.storage(), path).await?;
        fs::rename(&current, target.path().join("old"))?;
        link(&ctx.dest_storage, b"absent", 300).await?;
        let result = ctx
            .apply_auto_fix(
                &entry,
                &[],
                &[MismatchMetaField::Mtime { src: 100, dest: 300 }],
                Some(&observed),
            )
            .await;
        assert!(
            matches!(result, Err(StorageError::LinkMetadataWrite { source: StorageRoleFailure::Entry(error), .. })
            if error.class() == FailureClass::Conflict)
        );
        assert_eq!(fs::symlink_metadata(&current)?.mtime(), 300);
    }
    Ok(())
}

struct FailedWrite(Arc<dyn Metadata>, FailureClass);

#[async_trait]
impl Metadata for FailedWrite {
    async fn observe(
        &self, path: &StoragePath, plan: ObservationPlan,
    ) -> StdResult<MetadataObservations, StorageRoleFailure> {
        self.0.observe(path, plan).await
    }

    async fn apply(
        &self, path: &StoragePath, mutation: MetadataMutation, cancel: CancellationToken,
    ) -> StdResult<(), StorageRoleFailure> {
        self.0.apply(path, mutation, cancel).await
    }

    fn supports_bound_metadata(&self, kind: EntryKind) -> bool {
        kind == EntryKind::Symlink
    }

    async fn apply_bound_entry(
        &self, _: EntryKind, path: &StoragePath, _: EntryIdentityKey, _: Vec<MetadataMutation>,
        cancel: CancellationToken,
    ) -> StdResult<(), MetadataBatchFailure> {
        let interrupted = self.1 == FailureClass::Cancelled;
        if interrupted {
            cancel.cancel();
        }
        Err(MetadataBatchFailure {
            failed_index: 0,
            completed: 0,
            write_unconfirmed: interrupted,
            error: Some(StorageRoleFailure::Entry(
                EntryOperationFailure::new(
                    path.clone(),
                    Operation::Metadata,
                    self.1,
                    if interrupted {
                        Transience::Unknown
                    } else {
                        Transience::Permanent
                    },
                    "SETATTR failed",
                )
                .unwrap(),
            )),
        })
    }
}

async fn failed_repair(source: &Path, target: &Path, class: FailureClass) -> Result<CheckContext<Vec<u8>>> {
    let mut ctx = local_check(source, target).await?;
    link(&ctx.src_storage, b"absent", 100).await?;
    link(&ctx.dest_storage, b"absent", 200).await?;
    let roles = &mut Arc::make_mut(&mut ctx.dest_storage).roles;
    *roles = StorageBuilder::new(roles.identity().clone(), roles.capabilities().clone())
        .read_source(roles.read_source().unwrap())
        .staged_destination(roles.staged_destination().unwrap())
        .namespace(roles.namespace().unwrap())
        .metadata(Arc::new(FailedWrite(roles.metadata().unwrap(), class)))
        .build()
        .unwrap();
    Ok(ctx)
}

#[tokio::test]
async fn interrupted_link_repair_keeps_unconfirmed_write_even_when_output_is_cancelled() -> Result<()> {
    let source = tempfile::tempdir()?;
    let target = tempfile::tempdir()?;
    let ctx = failed_repair(source.path(), target.path(), FailureClass::Cancelled).await?;
    let path = Path::new("link");
    let entry = observe_path(ctx.src_storage.storage(), path).await?;
    let err = ctx.process_entry(&entry, path, "symlink").await.unwrap_err();
    assert!(ctx.cancel.is_cancelled());
    assert!(!err.is_confirmed_cancellation());
    assert!(matches!(
        err.storage_error(),
        Some(StorageError::LinkMetadataWrite { unconfirmed: true, .. })
    ));
    Ok(())
}

#[tokio::test]
async fn cancel_during_blocked_output_preserves_link_repair_denial() -> Result<()> {
    let source = tempfile::tempdir()?;
    let target = tempfile::tempdir()?;
    let ctx = failed_repair(source.path(), target.path(), FailureClass::PermissionDenied).await?;
    let path = Path::new("link");
    let entry = observe_path(ctx.src_storage.storage(), path).await?;
    let (writer, mut reader) = duplex(1);
    let ctx = CheckContext {
        issues: Arc::new(IssueOutput::new(writer)),
        cancel: ctx.cancel,
        src_storage: ctx.src_storage,
        dest_storage: ctx.dest_storage,
        options: ctx.options,
        auto_fix: ctx.auto_fix,
    };
    let cancel = ctx.cancel.clone();
    let worker = tokio::spawn(async move { ctx.dispatch(Arc::new(entry), &BroadcastForwarder::new(1)).await });
    timeout(Duration::from_secs(2), reader.read_u8()).await.unwrap()?;
    cancel.cancel();
    let error = timeout(Duration::from_secs(2), worker)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(!error.is_user_cancellation(true));
    assert!(matches!(error.storage_error(), Some(StorageError::LinkMetadataWrite {
        source: StorageRoleFailure::Entry(cause), unconfirmed: false, ..
    }) if cause.class() == FailureClass::PermissionDenied));
    Ok(())
}
