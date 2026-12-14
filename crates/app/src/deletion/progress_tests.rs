#![allow(clippy::unwrap_used)]

use super::*;
use data_mover::model::{EntryOperationFailure, FailureClass, Operation, StoragePath, Transience};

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

#[test]
fn unfinished_deletions_cannot_be_counted_as_deleted_paths() {
    assert!(finish(Ok(DeleteTreeOutcome::Cancelled)).unwrap_err().is_cancelled());
    assert!(
        !finish(Err(DeleteTreeTerminalFailure::Internal))
            .unwrap_err()
            .is_cancelled()
    );
}
