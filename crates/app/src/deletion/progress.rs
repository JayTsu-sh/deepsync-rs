//! 逐项报告已确认的删除，排空会话后才返回完成回执。
use crate::error::storage::{Result, StorageError};
use crate::storage_factory::path;
use data_mover::model::EntryKind;
use data_mover::storage::{
    DeleteTreeCompletion, DeleteTreeItem, DeleteTreeOutcome, DeleteTreeRequest, DeleteTreeTerminalFailure, Storage,
    StorageRoleFailure, delete_tree,
};
use std::{num::NonZeroUsize, path::Path};
use tokio_util::sync::CancellationToken;
use tracing::debug;

pub(crate) async fn remove_tree(
    storage: &Storage, sub: Option<&Path>, concurrency: usize, mut progress: impl FnMut(&DeleteTreeCompletion),
) -> Result<DeleteTreeCompletion> {
    let mut session = delete_tree(
        storage,
        DeleteTreeRequest {
            root: path(sub.unwrap_or(Path::new("")))?,
            delete_root: true,
            max_inflight_operations: NonZeroUsize::new(concurrency).unwrap_or(NonZeroUsize::MIN),
            max_buffered_items: NonZeroUsize::new(128).unwrap_or(NonZeroUsize::MIN),
            cancel: CancellationToken::new(),
        },
    )
    .map_err(StorageError::from)?;
    let mut counts = DeleteTreeCompletion {
        deleted_entries: 0,
        deleted_directories: 0,
        entry_failures: 0,
    };
    let mut failure = None;
    while let Some(item) = session.next_item().await {
        if let Err(error) = record(&mut counts, item) {
            failure.get_or_insert(error);
        }
        progress(&counts);
    }
    let result = finish(session.finish().await);
    if let Some(error) = failure {
        return Err(error);
    }
    result
}

fn record(counts: &mut DeleteTreeCompletion, item: DeleteTreeItem) -> Result<()> {
    match item {
        DeleteTreeItem::Deleted { path, kind } => {
            debug!(path=%path.as_str(),"已确认删除条目");
            if kind == EntryKind::Directory {
                counts.deleted_directories += 1;
            } else {
                counts.deleted_entries += 1;
            }
            Ok(())
        }
        DeleteTreeItem::EntryFailure(source) => {
            counts.entry_failures += 1;
            Err(StorageRoleFailure::Entry(source).into())
        }
    }
}

fn finish(outcome: std::result::Result<DeleteTreeOutcome, DeleteTreeTerminalFailure>) -> Result<DeleteTreeCompletion> {
    match outcome? {
        DeleteTreeOutcome::Cancelled => Err(StorageError::Cancelled),
        DeleteTreeOutcome::Completed(receipt) => Ok(receipt),
    }
}

#[cfg(test)]
#[path = "progress_tests.rs"]
mod tests;
