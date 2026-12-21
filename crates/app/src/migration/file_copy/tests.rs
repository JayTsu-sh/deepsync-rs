#[cfg(target_os = "linux")]
use super::metadata::set_entry_metadata;
use crate::scan::observe_path;
use data_mover::model::BackendKind;
#[cfg(target_os = "linux")]
use std::os::unix::fs::MetadataExt;
use tokio::fs;

use std::{path::Path, sync::Arc};

use crate::storage_factory::{CreateStorageOptions, create_storage};

use super::{CopyOptions, HdfsCopyContext, TransferMode};

#[test]
fn checkpoint_mode_keeps_stable_job_identity_and_uses_auto_recovery() {
    let first = HdfsCopyContext::from_job("persistent-job", TransferMode::Checkpoint)
        .unwrap_or_else(|error| panic!("valid job identity rejected: {error}"));
    let restarted = HdfsCopyContext::from_job("persistent-job", TransferMode::Checkpoint)
        .unwrap_or_else(|error| panic!("valid job identity rejected: {error}"));

    assert_eq!(first.transfer_identity(), "persistent-job");
    assert_eq!(first.transfer_identity(), restarted.transfer_identity());
    assert_eq!(first.transfer_mode(), TransferMode::Checkpoint);
}

#[test]
fn direct_mode_does_not_use_hdfs_recovery() {
    let context = HdfsCopyContext::from_job("persistent-job", TransferMode::Direct)
        .unwrap_or_else(|error| panic!("valid Direct context rejected: {error}"));
    assert_eq!(context.transfer_mode(), TransferMode::Direct);
}

#[test]
fn hdfs_context_rejects_missing_stable_job_identity() {
    assert!(HdfsCopyContext::from_job("", TransferMode::Checkpoint).is_err());
    assert!(HdfsCopyContext::from_job("   ", TransferMode::Checkpoint).is_err());
}

#[tokio::test]
async fn ordinary_copy_applies_metadata_inside_data_mover() {
    let source_root = tempfile::tempdir().unwrap_or_else(|error| panic!("source tempdir: {error}"));
    let destination_root = tempfile::tempdir().unwrap_or_else(|error| panic!("destination tempdir: {error}"));
    fs::write(source_root.path().join("payload.bin"), b"legacy route")
        .await
        .unwrap_or_else(|error| panic!("write source: {error}"));
    let modified = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_001);
    std::fs::File::open(source_root.path().join("payload.bin"))
        .and_then(|file| file.set_modified(modified))
        .unwrap_or_else(|error| panic!("set source mtime: {error}"));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(
            source_root.path().join("payload.bin"),
            std::fs::Permissions::from_mode(0o640),
        )
        .unwrap_or_else(|error| panic!("set source permissions: {error}"));
    }
    let source = create_storage(
        source_root
            .path()
            .to_str()
            .unwrap_or_else(|| panic!("source path is not UTF-8")),
        CreateStorageOptions::new(None, false),
    )
    .await
    .unwrap_or_else(|error| panic!("create source storage: {error}"));
    let destination = create_storage(
        destination_root
            .path()
            .to_str()
            .unwrap_or_else(|| panic!("destination path is not UTF-8")),
        CreateStorageOptions::new(None, false),
    )
    .await
    .unwrap_or_else(|error| panic!("create destination storage: {error}"));
    let entry = observe_path(source.storage(), Path::new("payload.bin"))
        .await
        .unwrap_or_else(|error| panic!("source metadata: {error}"));
    let entry = Arc::new(entry);

    super::copy_file(&source, &destination, &entry, CopyOptions::default(), None)
        .await
        .unwrap_or_else(|error| panic!("legacy local copy: {error}"));

    let metadata = std::fs::metadata(destination_root.path().join("payload.bin"))
        .unwrap_or_else(|error| panic!("read destination metadata: {error}"));
    assert_eq!(
        metadata.modified().unwrap_or_else(|error| panic!("mtime: {error}")),
        modified
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(metadata.permissions().mode() & 0o7777, 0o640);
    }
    assert_eq!(destination.storage().kind(), BackendKind::Local);
    assert_eq!(
        fs::read(destination_root.path().join("payload.bin"))
            .await
            .unwrap_or_else(|error| panic!("read destination: {error}")),
        b"legacy route"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn matching_symlink_metadata_preserves_change_time() -> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("link");
    std::os::unix::fs::symlink("../missing", &path)?;
    let target = create_storage(&root.path().to_string_lossy(), CreateStorageOptions::default()).await?;
    let entry = observe_path(target.storage(), Path::new("link")).await?;
    let before = path.symlink_metadata()?;
    set_entry_metadata(target.storage(), &entry, None).await?;
    let after = path.symlink_metadata()?;
    assert_eq!(after.ino(), before.ino());
    assert_eq!(
        (after.ctime(), after.ctime_nsec()),
        (before.ctime(), before.ctime_nsec())
    );
    Ok(())
}
