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
    storage: &Storage, sub: Option<&Path>, concurrency: usize, cancel: &CancellationToken,
    mut progress: impl FnMut(&DeleteTreeCompletion),
) -> Result<DeleteTreeCompletion> {
    if cancel.is_cancelled() {
        return Err(StorageError::Cancelled);
    }
    let stop = cancel.child_token();
    let _guard = stop.clone().drop_guard();
    let mut session = delete_tree(
        storage,
        DeleteTreeRequest {
            root: path(sub.unwrap_or(Path::new("")))?,
            delete_root: true,
            max_inflight_operations: NonZeroUsize::new(concurrency).unwrap_or(NonZeroUsize::MIN),
            max_buffered_items: NonZeroUsize::new(128).unwrap_or(NonZeroUsize::MIN),
            cancel: stop,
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
    // 取消后原生层会丢弃尚未交付的回执，已收到的成功数只能作为下界。
    finish(counts, failure, session.finish().await)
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

fn finish(
    confirmed: DeleteTreeCompletion, first: Option<StorageError>,
    outcome: std::result::Result<DeleteTreeOutcome, DeleteTreeTerminalFailure>,
) -> Result<DeleteTreeCompletion> {
    let terminal = match outcome {
        Err(error) => Some(StorageError::from(error)),
        Ok(DeleteTreeOutcome::Cancelled) => Some(StorageError::Cancelled),
        Ok(DeleteTreeOutcome::Completed(receipt))
            if receipt != confirmed || (receipt.entry_failures > 0 && first.is_none()) =>
        {
            Some(StorageError::DeleteReceiptMismatch(receipt))
        }
        Ok(DeleteTreeOutcome::Completed(_)) => None,
    };
    let (source, additional) = match (first, terminal) {
        (None, None) => return Ok(confirmed),
        (None, Some(error)) => (error, None),
        (Some(entry), terminal) => (entry, terminal.map(Box::new)),
    };
    Err(StorageError::DeleteIncomplete {
        confirmed,
        source: Box::new(source),
        additional,
    })
}

#[cfg(test)]
#[path = "progress_tests.rs"]
mod tests;
