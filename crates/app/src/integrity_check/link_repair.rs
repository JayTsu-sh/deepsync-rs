//! 只授权写入比较时确认的软链接，完成后再次按名称核对原值与身份。
use data_mover::integrity::IntegritySide;
use data_mover::model::{EntryKind, ObservedEntry};
use task_model::ObservedEntryExt;
use tokio_util::sync::CancellationToken;

use super::{IntegrityCheckOptions, MismatchMetaField, comparison};
use crate::error::storage::{Result, StorageError};
use crate::migration::file_copy::metadata as copy_metadata;
use crate::storage_factory::StorageContext;

pub(super) async fn repair(
    dest: &StorageContext, source: &ObservedEntry, target: &ObservedEntry, fields: &[MismatchMetaField],
    options: IntegrityCheckOptions, cancel: &CancellationToken,
) -> Result<Option<ObservedEntry>> {
    let role = dest.storage().metadata()?;
    if target.kind() != EntryKind::Symlink || !role.supports_bound_metadata(EntryKind::Symlink) {
        return Ok(None);
    }
    let owner = if fields
        .iter()
        .any(|field| matches!(field, MismatchMetaField::Uid { .. } | MismatchMetaField::Gid { .. }))
        && let (Some(uid), Some(gid)) = (source.get_uid(), source.get_gid())
        && dest.storage().staged_destination()?.may_set_owner(uid, gid)
    {
        Some((uid, gid))
    } else {
        None
    };
    let modified = source.modified().filter(|_| {
        fields
            .iter()
            .any(|field| matches!(field, MismatchMetaField::Mtime { .. }))
    });
    if owner.is_none() && modified.is_none() {
        return Ok(None);
    }
    copy_metadata::apply_link_metadata(
        dest.storage(),
        source.path(),
        target.identity_key(),
        owner,
        modified,
        cancel,
    )
    .await?;
    let current = comparison::link_destination(dest, source, options, cancel).await?;
    current
        .filter(|entry| {
            entry.identity_key() == target.identity_key() && entry.symlink_target() == target.symlink_target()
        })
        .map(Some)
        .ok_or_else(|| StorageError::IntegrityLinkUnavailable {
            path: source.path().clone(),
            side: IntegritySide::Destination,
        })
}
