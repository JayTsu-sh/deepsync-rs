//! 使用真实本地文件，仅替换权限身份表示，验证命名身份从比较到任务结论的完整路径。
use super::*;
use async_trait::async_trait;
use data_mover::model::{MetadataObservations, ObservationPlan, PermissionFacts, PrincipalIdentity};
use data_mover::storage::{Metadata, MetadataMutation, SourceDescriptor, StorageBuilder};
use std::os::unix::fs::PermissionsExt;
use std::result::Result as StdResult;

struct NamedPermissions {
    inner: Arc<dyn Metadata>,
    owner: &'static str,
    group: &'static str,
    ignore_writes: bool,
}

#[async_trait]
impl Metadata for NamedPermissions {
    async fn observe(
        &self, path: &StoragePath, plan: ObservationPlan,
    ) -> StdResult<MetadataObservations, StorageRoleFailure> {
        self.inner.observe(path, plan).await
    }

    async fn permissions(&self, descriptor: &SourceDescriptor) -> StdResult<PermissionFacts, StorageRoleFailure> {
        let mut facts = self.inner.permissions(descriptor).await?;
        facts.owner = Some(PrincipalIdentity::Named(self.owner.into()));
        facts.group = Some(PrincipalIdentity::Named(self.group.into()));
        Ok(facts)
    }

    async fn apply(
        &self, path: &StoragePath, mutation: MetadataMutation, cancel: CancellationToken,
    ) -> StdResult<(), StorageRoleFailure> {
        if self.ignore_writes {
            return Ok(());
        }
        self.inner.apply(path, mutation, cancel).await
    }
}

fn named(storage: &mut Arc<StorageContext>, owner: &'static str, group: &'static str, ignore_writes: bool) {
    let roles = &mut Arc::make_mut(storage).roles;
    let metadata = NamedPermissions {
        inner: roles.metadata().unwrap(),
        owner,
        group,
        ignore_writes,
    };
    *roles = StorageBuilder::new(roles.identity().clone(), roles.capabilities().clone())
        .read_source(roles.read_source().unwrap())
        .staged_destination(roles.staged_destination().unwrap())
        .namespace(roles.namespace().unwrap())
        .metadata(Arc::new(metadata))
        .build()
        .unwrap();
}

fn write_file(root: &Path, contents: &[u8], mode: u32) -> std::io::Result<()> {
    let mut file = fs::File::create(root.join("file"))?;
    std::io::Write::write_all(&mut file, contents)?;
    file.set_permissions(fs::Permissions::from_mode(mode))?;
    file.set_modified(std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_000))
}

#[tokio::test]
async fn named_owner_and_group_are_not_silently_passed_or_fixed() -> Result<()> {
    let source = tempfile::tempdir()?;
    let target = tempfile::tempdir()?;
    write_file(source.path(), b"same", 0o600)?;
    write_file(target.path(), b"same", 0o600)?;
    let mut ctx = local_check(source.path(), target.path()).await?;
    let path = Path::new("file");
    let entry = observe_path(ctx.src_storage.storage(), path).await?;
    named(&mut ctx.src_storage, "alice", "staff", false);
    named(&mut ctx.dest_storage, "bob", "other", false);
    let (outcome, _) = ctx.process_entry(&entry, path, "file").await?;
    assert_eq!(outcome, IntegrityOutcome::Mismatch(FixStatus::NotAttempted));
    assert!(ctx.issues.text().await.contains("(hdfs_owner, hdfs_group)"));
    Ok(())
}

#[tokio::test]
async fn mixed_mode_and_named_group_are_only_partially_fixed() -> Result<()> {
    let source = tempfile::tempdir()?;
    let target = tempfile::tempdir()?;
    write_file(source.path(), b"same", 0o600)?;
    write_file(target.path(), b"same", 0o644)?;
    let mut ctx = local_check(source.path(), target.path()).await?;
    let path = Path::new("file");
    let entry = observe_path(ctx.src_storage.storage(), path).await?;
    named(&mut ctx.src_storage, "alice", "staff", false);
    named(&mut ctx.dest_storage, "alice", "other", false);
    let (outcome, _) = ctx.process_entry(&entry, path, "file").await?;
    assert_eq!(outcome, IntegrityOutcome::Mismatch(FixStatus::PartiallyFixed));
    assert!(ctx.issues.text().await.contains("(mode, hdfs_group)"));
    assert_eq!(
        fs::metadata(target.path().join(path))?.permissions().mode() & 0o7777,
        0o600
    );
    Ok(())
}

#[tokio::test]
async fn successful_noop_cannot_confirm_mode_repair() -> Result<()> {
    let source = tempfile::tempdir()?;
    let target = tempfile::tempdir()?;
    write_file(source.path(), b"same", 0o600)?;
    write_file(target.path(), b"same", 0o644)?;
    let mut ctx = local_check(source.path(), target.path()).await?;
    let path = Path::new("file");
    let entry = observe_path(ctx.src_storage.storage(), path).await?;
    named(&mut ctx.dest_storage, "alice", "staff", true);
    let (outcome, reason) = ctx.process_entry(&entry, path, "file").await?;
    assert_eq!(outcome, IntegrityOutcome::Mismatch(FixStatus::FixFailed));
    assert!(reason.is_some_and(|reason| reason.to_string().contains("Mode")));
    Ok(())
}

#[tokio::test]
async fn full_task_only_counts_verified_mode_repairs_and_preserves_content() -> Result<()> {
    let source = tempfile::tempdir()?;
    let target = tempfile::tempdir()?;
    for (name, contents, mode) in [
        ("mode", b"same", 0o644),
        ("mixed", b"diff", 0o644),
        ("content", b"diff", 0o600),
    ] {
        write_file(source.path(), b"same", 0o600)?;
        write_file(target.path(), contents, mode)?;
        for root in [source.path(), target.path()] {
            fs::rename(root.join("file"), root.join(name))?;
        }
    }
    let mut config = AppConfig::load(
        Some(include_str!("../../../../cli/src/resources/default_config.toml")),
        None,
    )?;
    config.database.enabled = false;
    let report = integrity_check(
        "check-fixes".into(),
        String::new(),
        &source.path().to_string_lossy(),
        &target.path().to_string_lossy(),
        false,
        true,
        String::new(),
        None,
        Some(1),
        CancellationToken::new(),
        config,
    )
    .await?;
    assert_eq!(
        (
            report.checked(),
            report.mismatched,
            report.fixed,
            report.partially_fixed,
            report.fix_failed
        ),
        (3, 3, 1, 1, 0)
    );
    for name in ["mode", "mixed", "content"] {
        assert_eq!(
            fs::metadata(target.path().join(name))?.permissions().mode() & 0o7777,
            0o600
        );
    }
    assert_eq!(fs::read(target.path().join("mixed"))?, b"diff");
    Ok(())
}
