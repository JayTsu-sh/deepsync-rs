use super::*;
use crate::scan::observe_path;
use crate::storage_factory::{CreateStorageOptions, create_storage};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use task_model::TransferMode;
use tempfile::tempdir;

#[tokio::test]
async fn already_moved_but_unrecorded_target_is_recovered_from_current_source() -> Result<()> {
    let source_root = tempdir()?;
    let target_root = tempdir()?;
    std::fs::write(source_root.path().join("current"), b"current source payload")?;
    std::fs::write(target_root.path().join("old"), b"previous payload")?;
    let source =
        Arc::new(create_storage(&source_root.path().to_string_lossy(), CreateStorageOptions::default()).await?);
    let target =
        Arc::new(create_storage(&target_root.path().to_string_lossy(), CreateStorageOptions::default()).await?);
    let from = Arc::new(observe_path(target.storage(), Path::new("old")).await?);
    let to = Arc::new(observe_path(source.storage(), Path::new("current")).await?);
    std::fs::rename(target_root.path().join("old"), target_root.path().join("intermediate"))?;
    std::fs::write(target_root.path().join("current"), b"unconfirmed or partial data")?;
    let events = BroadcastForwarder::new(4);
    let bytes = Arc::new(AtomicU64::new(0));
    let result = EntryCopy {
        job_id: "",
        job_dir: "",
        enable_acl: false,
        is_source_reserved: true,
        options: CopyOptions {
            enable_integrity_check: true,
            bytes_counter: Some(Arc::clone(&bytes)),
            transfer_mode: TransferMode::Direct,
            ..Default::default()
        },
        events: &events,
    }
    .rename_or_copy(&from, &to, &source, &target)
    .await?;
    assert_eq!(result, RenameOutcome::Copied);
    assert_eq!(
        std::fs::read(target_root.path().join("current"))?,
        b"current source payload"
    );
    assert_eq!(
        std::fs::read(source_root.path().join("current"))?,
        b"current source payload"
    );
    assert_eq!(
        std::fs::read(target_root.path().join("intermediate"))?,
        b"previous payload"
    );
    assert_eq!(bytes.load(Ordering::Relaxed), 22);
    Ok(())
}

#[tokio::test]
async fn a_confirmed_old_target_is_moved_without_copying_data() -> Result<()> {
    let source_root = tempdir()?;
    let target_root = tempdir()?;
    std::fs::write(source_root.path().join("new"), b"payload")?;
    std::fs::write(target_root.path().join("old"), b"payload")?;
    let source =
        Arc::new(create_storage(&source_root.path().to_string_lossy(), CreateStorageOptions::default()).await?);
    let target =
        Arc::new(create_storage(&target_root.path().to_string_lossy(), CreateStorageOptions::default()).await?);
    let from = Arc::new(observe_path(target.storage(), Path::new("old")).await?);
    let to = Arc::new(observe_path(source.storage(), Path::new("new")).await?);
    let events = BroadcastForwarder::new(4);
    let bytes = Arc::new(AtomicU64::new(0));
    let result = EntryCopy {
        job_id: "",
        job_dir: "",
        enable_acl: false,
        is_source_reserved: true,
        options: CopyOptions {
            enable_integrity_check: false,
            bytes_counter: Some(Arc::clone(&bytes)),
            ..Default::default()
        },
        events: &events,
    }
    .rename_or_copy(&from, &to, &source, &target)
    .await?;
    assert_eq!(result, RenameOutcome::Moved);
    assert!(!target_root.path().join("old").exists());
    assert_eq!(std::fs::read(target_root.path().join("new"))?, b"payload");
    assert!(source_root.path().join("new").exists());
    assert_eq!(bytes.load(Ordering::Relaxed), 0);
    Ok(())
}

#[tokio::test]
async fn moved_file_applies_metadata_without_rewriting_data_then_refreshes_changed_content() -> Result<()> {
    let source_dir = tempdir()?;
    let target_dir = tempdir()?;
    let path = Path::new("moved");
    std::fs::write(source_dir.path().join(path), b"current")?;
    std::fs::write(target_dir.path().join(path), b"earlier")?;
    let source = create_storage(&source_dir.path().to_string_lossy(), CreateStorageOptions::default()).await?;
    let target = create_storage(&target_dir.path().to_string_lossy(), CreateStorageOptions::default()).await?;
    let entry = Arc::new(observe_path(source.storage(), path).await?);
    let bytes = Arc::new(AtomicU64::new(0));
    let events = BroadcastForwarder::new(4);
    let copy = EntryCopy {
        job_id: "moved",
        job_dir: "",
        enable_acl: false,
        is_source_reserved: true,
        events: &events,
        options: CopyOptions {
            bytes_counter: Some(bytes.clone()),
            ..Default::default()
        },
    };
    copy.apply_after_rename(ChangeKind::MetadataOnly, &entry, &source, &target)
        .await?;
    assert_eq!(std::fs::read(target_dir.path().join(path))?, b"earlier");
    assert_eq!(bytes.load(Ordering::Relaxed), 0);
    copy.apply_after_rename(ChangeKind::Both, &entry, &source, &target)
        .await?;
    assert_eq!(std::fs::read(target_dir.path().join(path))?, b"current");
    assert_eq!(bytes.load(Ordering::Relaxed), 7);
    assert_eq!(std::fs::read(source_dir.path().join(path))?, b"current");
    Ok(())
}
