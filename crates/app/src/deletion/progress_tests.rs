#![allow(clippy::unwrap_used)]

use super::*;
use crate::storage_factory::{CreateStorageOptions, create_storage};
use data_mover::model::{EntryOperationFailure, FailureClass, Operation, StoragePath, Transience};
use std::fs;

#[test]
fn deletion_failures_keep_their_typed_entry_cause() -> Result<()> {
    for class in [
        FailureClass::PermissionDenied,
        FailureClass::NotFound,
        FailureClass::Cancelled,
    ] {
        let source = EntryOperationFailure::new(
            StoragePath::new("blocked")?,
            Operation::Namespace,
            class,
            Transience::Permanent,
            "deletion denied",
        )?;
        let mut counts = DeleteTreeCompletion {
            deleted_entries: 0,
            deleted_directories: 0,
            entry_failures: 0,
        };
        let error = record(&mut counts, DeleteTreeItem::EntryFailure(source.clone())).unwrap_err();
        assert_eq!(
            (
                counts.deleted_entries,
                counts.deleted_directories,
                counts.entry_failures
            ),
            (0, 0, 1)
        );
        assert!(matches!(&error, StorageError::Role(StorageRoleFailure::Entry(actual)) if actual == &source));
        assert_eq!(error.is_cancelled(), class == FailureClass::Cancelled);
        assert_eq!(error.is_not_found(), class == FailureClass::NotFound);
    }
    Ok(())
}

fn empty() -> DeleteTreeCompletion {
    DeleteTreeCompletion {
        deleted_entries: 0,
        deleted_directories: 0,
        entry_failures: 0,
    }
}

#[test]
fn unfinished_deletions_cannot_be_counted_as_deleted_paths() {
    assert!(
        finish(empty(), None, Ok(DeleteTreeOutcome::Cancelled))
            .unwrap_err()
            .is_cancelled()
    );
    assert!(
        !finish(empty(), None, Err(DeleteTreeTerminalFailure::Internal))
            .unwrap_err()
            .is_cancelled()
    );
    let receipt = DeleteTreeCompletion {
        deleted_entries: 1,
        ..empty()
    };
    assert!(
        matches!(finish(empty(), None, Ok(DeleteTreeOutcome::Completed(receipt))),
        Err(StorageError::DeleteIncomplete { confirmed, source, .. }) if confirmed == empty() && matches!(*source, StorageError::DeleteReceiptMismatch(_)))
    );
}

#[test]
fn deletion_retains_partial_success_and_both_failures() -> Result<()> {
    let mut counts = empty();
    record(
        &mut counts,
        DeleteTreeItem::Deleted {
            path: StoragePath::new("gone")?,
            kind: EntryKind::File,
        },
    )?;
    let entry = EntryOperationFailure::new(
        StoragePath::new("kept")?,
        Operation::Namespace,
        FailureClass::PermissionDenied,
        Transience::Permanent,
        "denied",
    )?;
    let first = record(&mut counts, DeleteTreeItem::EntryFailure(entry.clone())).err();
    let error = finish(counts, first, Err(DeleteTreeTerminalFailure::Internal)).unwrap_err();
    assert!(!error.is_cancelled());
    assert!(
        matches!(error, StorageError::DeleteIncomplete { confirmed, source, additional: Some(terminal) }
        if confirmed.deleted_entries == 1 && confirmed.entry_failures == 1 &&
        matches!(*source, StorageError::Role(StorageRoleFailure::Entry(ref cause)) if cause == &entry)
        && matches!(*terminal, StorageError::DeleteTraversal(DeleteTreeTerminalFailure::Internal)))
    );
    Ok(())
}

#[tokio::test]
async fn cancellation_after_first_delete_awaits_session_and_preserves_remaining_files() -> Result<()> {
    let root = tempfile::tempdir()?;
    for index in 0..256 {
        fs::write(root.path().join(index.to_string()), b"keep")?;
    }
    let storage = create_storage(&root.path().to_string_lossy(), CreateStorageOptions::default()).await?;
    let cancel = CancellationToken::new();
    let result = remove_tree(storage.storage(), None, 1, &cancel, |_| cancel.cancel()).await;
    let error = result.unwrap_err();
    assert!(error.is_cancelled());
    assert!(matches!(error, StorageError::DeleteIncomplete { confirmed, .. } if confirmed.deleted_entries == 1));
    let remaining = fs::read_dir(root.path())?.count();
    assert!((1..256).contains(&remaining));
    Ok(())
}
