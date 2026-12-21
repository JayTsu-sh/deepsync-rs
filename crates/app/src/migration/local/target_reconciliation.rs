//! 复制完成后的目标清理与 rename；任务调度和通知生命周期仍由父模块负责。
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use crate::scan::observation_plan;
use data_mover::model::{EntryKind, ObservedEntry, StoragePath};
use data_mover::storage::{NamespaceReadOutcome, PurgeOutcome, read_namespace_entry};
use db::{ClickHouseDatabase, DeletionStatus};
use task_model::{
    ChangeKind, EntryChange, ErrorEvent, ObservedEntryExt, SourcePresence, StorageEntryMessage, TargetDeletionOutcome,
    TargetRetention, TargetRetentionReason,
};
use tracing::error;

use crate::broadcast::BroadcastForwarder;
use crate::error::{AppError, Result, StorageError, storage};
use crate::migration::entry::{EntryCopy, EntryScope, RenameOutcome};
use crate::migration::file_copy::namespace as copy_namespace;
use crate::migration::target_absence::{SourceAbsenceCheck, preserve};
use crate::storage_factory::StorageContext;
use crate::task_stream::combine_copy_failures;

async fn publish_target_deletion(
    broadcaster: &BroadcastForwarder<StorageEntryMessage>, entry: &Arc<ObservedEntry>, source: SourcePresence,
    outcome: TargetDeletionOutcome, reason: Option<String>,
) -> Result<()> {
    if entry.history().is_none() {
        broadcaster
            .broadcast(StorageEntryMessage::TargetDeletion {
                entry: Arc::clone(entry),
                source,
                outcome,
                reason,
            })
            .await?;
    }
    Ok(())
}

async fn target_kind(
    destination: &StorageContext, path: &StoragePath, check: &SourceAbsenceCheck,
) -> Result<Option<EntryKind>> {
    let namespace = destination.roles.namespace()?;
    match copy_namespace::stat_fresh(namespace.as_ref(), path, Some(check.cancellation())).await {
        Ok(entry) => Ok(Some(entry.kind)),
        Err(error) if error.is_not_found() => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// 已确认旧源缺失后按优先级选择保留原因。仅在仍可整体移动时核对新目录。
async fn move_retention(
    destination: &StorageContext, entry: &ObservedEntry, check: &SourceAbsenceCheck, retained: bool,
    access: TargetAccess, skip_physical: bool,
) -> Result<Option<(TargetRetentionReason, &'static str)>> {
    if retained {
        return Ok(Some((
            TargetRetentionReason::AmbiguousIdentity,
            "目录移动与硬链接保留或补拷冲突，保留旧目录并独立创建新目录",
        )));
    }
    if access != TargetAccess::Exclusive {
        return Ok(Some((
            TargetRetentionReason::TargetNotExclusive,
            "缺少跨轮独占声明或稳定根身份，保留旧路径并从源复制新路径",
        )));
    }
    if skip_physical || !entry.get_is_dir() {
        return Ok(None);
    }
    // 比较阶段可能已发布新子项，目录也可能来自上轮部分成功。不能用旧树覆盖它。
    match target_kind(destination, entry.path(), check).await? {
        None => Ok(None),
        Some(EntryKind::Directory) => Ok(Some((
            TargetRetentionReason::StaleEvidence,
            "新目录已存在，保留旧目录并逐项迁移子项，避免覆盖已发布内容",
        ))),
        Some(_) => Err(StorageError::TargetPublicationChanged {
            path: entry.path().clone(),
            source: None,
        }
        .into()),
    }
}

/// 上轮可能已移动父目录但未记账。只凭路径不能认领中间目标，必须保留并报告。
async fn preserve_unconfirmed_move(
    destination: &StorageContext, source: &Arc<ObservedEntry>, target: &StoragePath,
    events: &BroadcastForwarder<StorageEntryMessage>, check: &SourceAbsenceCheck,
) -> Result<bool> {
    match target_kind(destination, target, check).await {
        Ok(None) => return Ok(false),
        Ok(Some(_)) => {}
        Err(error) => return Err(target_read_failure(events, source, target, error).await),
    }
    preserve(
        events,
        source.path(),
        target,
        SourcePresence::Absent,
        TargetRetentionReason::StaleEvidence,
        "旧目标缺失，父目录移动未经确认，保留可能随迁的目标",
    )
    .await?;
    Ok(true)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum TargetAccess {
    RetainForMove,
    Shared,
    Exclusive,
}

/// 源已确认缺失。目标复核失败要撤销旧的内容确认，但不能当作已发出删除。
async fn target_read_failure(
    events: &BroadcastForwarder<StorageEntryMessage>, entry: &Arc<ObservedEntry>, target: &StoragePath,
    failure: AppError,
) -> AppError {
    if failure.is_confirmed_cancellation() {
        return failure;
    }
    let reason = format!("源路径已确认缺失，目标复核失败，保留目标: {failure}");
    let retained = preserve(
        events,
        entry.path(),
        target,
        SourcePresence::Absent,
        TargetRetentionReason::StaleEvidence,
        reason.clone(),
    )
    .await;
    let recorded = publish_target_deletion(
        events,
        entry,
        SourcePresence::Absent,
        TargetDeletionOutcome::Failed,
        Some(reason),
    )
    .await;
    combine_copy_failures(failure, [retained, recorded].into_iter().filter_map(Result::err))
}

/// 目标清理复用既有缺失证明和错误传播，逐项结果随原广播批处理。
async fn reconcile_target_deletion(
    source: &StorageContext, destination: &StorageContext, entry: &Arc<ObservedEntry>, access: TargetAccess,
    events: &BroadcastForwarder<StorageEntryMessage>, source_absence: &SourceAbsenceCheck,
    directories: &DirectoryRenames<'_>,
) -> Result<Option<AppError>> {
    let parent = directories.ancestors(entry.path()).next();
    let projected = parent.map(DirectoryRename::descendant).transpose()?;
    let renamed_source = projected.as_ref();
    let target = renamed_source
        .filter(|_| parent.is_some_and(|dir| dir.moved))
        .unwrap_or(entry.path());
    // 搬迁不将源缺失反向删除目标；rename 仍需推进，不能跳过整个阶段。
    if access == TargetAccess::RetainForMove {
        let reason = "源端删除迁移保留目标；本轮未观察到该源项，未核验其存在性";
        events
            .broadcast(StorageEntryMessage::TargetPreserved {
                retention: Box::new(TargetRetention::entry(
                    target,
                    TargetRetentionReason::SourceCleanupPolicy,
                )),
                reason: reason.into(),
            })
            .await?;
        publish_target_deletion(
            events,
            entry,
            SourcePresence::Unknown,
            TargetDeletionOutcome::Preserved,
            Some(reason.into()),
        )
        .await?;
        return Ok(None);
    }
    let source_presence = match source_absence
        .confirm(source, entry, target, renamed_source, events)
        .await
    {
        Ok(presence) => presence,
        Err(error) => {
            if !source_absence.cancellation().is_cancelled() {
                let _ = publish_target_deletion(
                    events,
                    entry,
                    SourcePresence::Unknown,
                    TargetDeletionOutcome::Failed,
                    Some(error.to_string()),
                )
                .await;
            }
            return Err(error);
        }
    };
    if source_presence != SourcePresence::Absent {
        publish_target_deletion(
            events,
            entry,
            source_presence,
            TargetDeletionOutcome::Preserved,
            Some("源端缺失未获确认，保留目标".into()),
        )
        .await?;
        return Ok(None);
    }
    source_absence.check_active()?;
    // 目录库保存的是源快照。目标的当前身份只能用于保护本次操作，跨轮归属依赖独占声明。
    let observation = read_namespace_entry(
        destination.storage(),
        target,
        Some(observation_plan(false)),
        source_absence.read_policy(),
        source_absence.cancellation(),
    )
    .await
    .map_err(StorageError::from)
    .and_then(|outcome| match outcome {
        NamespaceReadOutcome::Observation { entry, .. } => Ok(entry),
        NamespaceReadOutcome::Descriptor { .. } => Err(StorageError::TargetPublicationChanged {
            path: target.clone(),
            source: None,
        }),
    });
    let current = match observation {
        Ok(current) => current,
        Err(error) => return Err(target_read_failure(events, entry, target, error.into()).await),
    };
    let result = if let Some(current) = current {
        let refusal = if access != TargetAccess::Exclusive {
            Some((
                TargetRetentionReason::TargetNotExclusive,
                "缺少跨轮独占声明或稳定根身份，保留已有条目",
            ))
        } else if current.kind() != entry.kind()
            || current.source_identity().stable_bytes().is_none()
            || current.history().is_some()
            || current.directory_marker_object().is_some()
            || target.names_directory_object()
            || destination.storage().holds_directory_objects()
            || (entry.get_is_regular_file() && current.size() != entry.size())
            || (entry.get_is_symlink() && current.symlink_target() != entry.symlink_target())
        {
            Some((
                TargetRetentionReason::StaleEvidence,
                "目标与基线不符或缺少可核验身份，保留当前条目",
            ))
        } else {
            None
        };
        if let Some((reason, detail)) = refusal {
            preserve(events, entry.path(), target, source_presence, reason, detail).await?;
            publish_target_deletion(
                events,
                entry,
                source_presence,
                TargetDeletionOutcome::Preserved,
                Some(detail.into()),
            )
            .await?;
            return Ok(None);
        }
        source_absence.check_active()?;
        destination
            .roles
            .namespace()?
            .purge_observed(&current, source_absence.cancellation().clone())
            .await
    } else {
        Ok(PurgeOutcome::AlreadyAbsent)
    };
    let outcome = match result {
        Ok(PurgeOutcome::Deleted { .. }) => TargetDeletionOutcome::Deleted,
        Ok(PurgeOutcome::VirtualDirectory) => {
            preserve(
                events,
                entry.path(),
                target,
                source_presence,
                TargetRetentionReason::AmbiguousIdentity,
                "虚拟目录没有独立删除证据，保留目标",
            )
            .await?;
            TargetDeletionOutcome::Preserved
        }
        Ok(PurgeOutcome::AlreadyAbsent) => {
            if let Some(projected) = renamed_source
                && projected != target
                && preserve_unconfirmed_move(destination, entry, projected, events, source_absence).await?
            {
                publish_target_deletion(
                    events,
                    entry,
                    source_presence,
                    TargetDeletionOutcome::Preserved,
                    Some("旧目标缺失，无法证明迁移后的位置属于原条目".into()),
                )
                .await?;
                return Ok(None);
            }
            TargetDeletionOutcome::AlreadyAbsent
        }
        Err(source) => {
            let error = StorageError::TargetPurgeInterrupted {
                path: target.clone(),
                source,
            };
            if error.is_cancelled() && source_absence.cancellation().is_cancelled() {
                return Err(error.into());
            }
            let outcome = if error.purge_result_unknown() {
                TargetDeletionOutcome::Unknown
            } else {
                TargetDeletionOutcome::Failed
            };
            if outcome == TargetDeletionOutcome::Failed {
                preserve(
                    events,
                    entry.path(),
                    target,
                    SourcePresence::Absent,
                    TargetRetentionReason::StaleEvidence,
                    format!("源路径已确认缺失，目标删除失败，保留尚存部分: {error}"),
                )
                .await?;
            }
            publish_target_deletion(events, entry, source_presence, outcome, Some(error.to_string())).await?;
            error!("Phase B: Failed to delete {:?}: {}", entry.get_relative_path(), error);
            events
                .broadcast(StorageEntryMessage::Error {
                    event: ErrorEvent::Delete,
                    path: entry.get_relative_path().to_path_buf(),
                    entry: Some(Arc::clone(entry)),
                    reason: error.to_string(),
                })
                .await?;
            return Ok(Some(AppError::from(error).with_reported_copy_failure(false)));
        }
    };
    publish_target_deletion(events, entry, source_presence, outcome, None).await?;
    Ok(None)
}

/// 只有本轮已收到停止请求并且操作确认取消时才跳过失败明细。
async fn record_copy_failure(
    copy: &EntryCopy<'_>, check: &SourceAbsenceCheck, from: Option<Arc<ObservedEntry>>, to: Arc<ObservedEntry>,
    error: AppError,
) -> Result<AppError> {
    if error.is_user_cancellation(check.cancellation().is_cancelled()) {
        return Err(error);
    }
    error!(path = %to.path().as_str(), %error, "增量复核期间发布目标失败");
    let reason = error.to_string();
    let event = match from {
        Some(from) => StorageEntryMessage::CopyRenameFailed {
            from,
            to,
            change: None,
            reason,
        },
        None => StorageEntryMessage::CopyChangeFailed {
            entry: to.into(),
            change: EntryChange::New,
            reason,
        },
    };
    copy.events.broadcast(event).await?;
    Ok(error.with_reported_copy_failure(false))
}

/// DB 写入由 [`DatabaseConsumer`](crate::consumer::DatabaseConsumer) 在收到 `Deleted` / `Renamed` /
/// `Error` 消息后自动完成（走和 handler workers 同一套批量重试逻辑）；本函数只负责
/// 「物理操作 + 广播结果消息」。保留首个类型化错误，处理完当前阶段后返回。
///
/// 混合轮次先清理文件，再从父到子执行 rename，最后清理空目录，避免提前删除仍有待移动子项的目录。
/// 目录计划只用于补充源端核验。只有父目录移动成功，才能跳过随它到达目标路径的子项。
///
/// 移动后补齐普通文件的内容和属性变化，并绑定复核软链接自身的属性。
pub(super) async fn apply_deletions_and_renames(
    db: &ClickHouseDatabase, src_storage: &StorageContext, dest_storage: &StorageContext, access: TargetAccess,
    copy: EntryCopy<'_>, source_absence: SourceAbsenceCheck,
) -> Result<()> {
    let broadcaster = copy.events;
    source_absence.check_active()?;
    let mut candidates = db.detect_deleted_items().await?;
    let mut failure: Option<AppError> = None;

    let plan = candidates.directory_moves();
    let mut renamed_dirs = DirectoryRenames {
        planned: &plan,
        moved: HashSet::new(),
        retained: HashSet::new(),
        by_destination: HashMap::new(),
    };

    // 无句柄的源历史按 path/version 连续返回；同一 key 的保留决定只交付一次。
    let mut last_preserved_path = None;
    let processing = async {
        while let Some(status) = candidates.next().await? {
            source_absence.check_active()?;
            match status {
                DeletionStatus::AmbiguousLink(entry) => {
                    renamed_dirs.retain_ancestors(entry.path().as_str());
                    let entry = Arc::new(entry);
                    let presence = source_absence
                        .confirm(src_storage, &entry, entry.path(), None, broadcaster)
                        .await?;
                    let reason = "同一身份对应多个新路径，保留旧目标并独立复制新路径";
                    if presence == SourcePresence::Absent {
                        preserve(
                            broadcaster,
                            entry.path(),
                            entry.path(),
                            presence,
                            TargetRetentionReason::AmbiguousIdentity,
                            reason,
                        )
                        .await?;
                    }
                    publish_target_deletion(
                        broadcaster,
                        &entry,
                        presence,
                        TargetDeletionOutcome::Preserved,
                        Some(reason.into()),
                    )
                    .await?;
                }
                DeletionStatus::AdditionalPath(entry) => {
                    renamed_dirs.protect_publication(entry.path());
                    let entry = Arc::new(entry);
                    if let Err(error) = copy.apply(&entry, src_storage, dest_storage, EntryScope::Content).await {
                        // 新路径未发布时不能进入旧目标清理。
                        return Err(record_copy_failure(&copy, &source_absence, None, entry, error).await?);
                    }
                    broadcaster.broadcast(StorageEntryMessage::New(entry.into())).await?;
                }
                DeletionStatus::Deleted(entry) => {
                    if last_preserved_path.as_ref() == Some(entry.path()) {
                        continue;
                    }
                    last_preserved_path = Some(entry.path().clone());
                    let entry = Arc::new(entry);
                    if let Some(error) = reconcile_target_deletion(
                        src_storage,
                        dest_storage,
                        &entry,
                        access,
                        broadcaster,
                        &source_absence,
                        &renamed_dirs,
                    )
                    .await?
                    {
                        failure.get_or_insert(error);
                    }
                }
                DeletionStatus::Renamed(from, to) => {
                    let from_arc = Arc::new(*from);
                    let to_arc = Arc::new(*to);
                    // 只跟随已确认的物理移动。子目录也改名时，原条目仍用于基线及通知。
                    let moved_path = renamed_dirs
                        .ancestors(from_arc.path())
                        .find(|dir| dir.moved)
                        .map(DirectoryRename::descendant)
                        .transpose()?;
                    let physical_from = moved_path.as_ref().unwrap_or(from_arc.path());
                    let skip_physical = physical_from == to_arc.path();
                    // 若还要移动，随父目录到达的中间路径也可能已在源端重建。
                    let intermediate = moved_path.as_ref().filter(|_| !skip_physical);
                    let old_source_absent = source_absence
                        .confirm(src_storage, &from_arc, physical_from, intermediate, broadcaster)
                        .await?
                        == SourcePresence::Absent;
                    source_absence.check_active()?;

                    let retention = if old_source_absent {
                        let retained = renamed_dirs.retained.contains(from_arc.path().as_str());
                        match move_retention(dest_storage, &to_arc, &source_absence, retained, access, skip_physical)
                            .await
                        {
                            Ok(value) => value,
                            Err(error) => {
                                return Err(target_read_failure(broadcaster, &from_arc, physical_from, error).await);
                            }
                        }
                    } else {
                        None
                    };
                    let can_move = old_source_absent && retention.is_none();
                    if let Some((reason, detail)) = retention {
                        preserve(
                            broadcaster,
                            from_arc.path(),
                            physical_from,
                            SourcePresence::Absent,
                            reason,
                            detail,
                        )
                        .await?;
                        // 旧路径仍是后续清理候选，但源已缺失，恢复时不能再复用旧内容。
                        publish_target_deletion(
                            broadcaster,
                            &from_arc,
                            SourcePresence::Absent,
                            TargetDeletionOutcome::Preserved,
                            Some(detail.into()),
                        )
                        .await?;
                    }
                    let dest_op_result = if !can_move {
                        // 同一身份也可能是硬链接；旧源仍在或证据不足时复制新路径并保留旧事实。
                        copy.apply(&to_arc, src_storage, dest_storage, EntryScope::Content)
                            .await
                            .map(|()| RenameOutcome::Copied)
                    } else if skip_physical {
                        Ok(RenameOutcome::Moved)
                    } else {
                        copy.rename_or_copy(physical_from, &to_arc, src_storage, dest_storage)
                            .await
                    };
                    match dest_op_result {
                        Ok(outcome) => {
                            if outcome == RenameOutcome::Copied
                                && old_source_absent
                                && let Some(dir) = renamed_dirs.ancestors(from_arc.path()).next()
                                && !dir.moved
                            {
                                let projected = dir.descendant()?;
                                if projected != *to_arc.path() {
                                    preserve_unconfirmed_move(
                                        dest_storage,
                                        &from_arc,
                                        &projected,
                                        broadcaster,
                                        &source_absence,
                                    )
                                    .await?;
                                }
                            }
                            if outcome == RenameOutcome::Moved {
                                renamed_dirs.confirm(from_arc.path());
                            }
                            // 链接的 mtime 属于链接自身属性。即使无变化也要验证移动后的原值与身份，
                            // 但只为实际变化广播 Changed。目录由目录收尾流程处理。
                            let change = ChangeKind::from_entry_diff(&from_arc, &to_arc);
                            let update = if from_arc.get_is_symlink() {
                                Some(ChangeKind::MetadataOnly)
                            } else {
                                change.filter(|_| from_arc.get_is_regular_file())
                            };
                            if can_move && let Some(kind) = update {
                                let result = if outcome == RenameOutcome::Moved {
                                    copy.apply_after_rename(kind, &to_arc, src_storage, dest_storage).await
                                } else {
                                    // 回退已经复制当前源内容并完成属性，无需重复写入。
                                    Ok(())
                                };
                                if let Err(error) = result {
                                    broadcaster
                                        .broadcast(StorageEntryMessage::CopyRenameFailed {
                                            from: from_arc,
                                            to: to_arc,
                                            change: Some(kind),
                                            reason: format!("目标已移动，后续内容或属性更新未完成: {error}"),
                                        })
                                        .await?;
                                    failure.get_or_insert_with(|| {
                                        error.with_reported_copy_failure(kind == ChangeKind::MetadataOnly)
                                    });
                                    continue;
                                }
                                if change.is_some() {
                                    broadcaster
                                        .broadcast(StorageEntryMessage::Changed {
                                            entry: to_arc.clone().into(),
                                            kind,
                                        })
                                        .await?;
                                }
                            }

                            if can_move {
                                let paths = (from_arc, to_arc);
                                let event = match outcome {
                                    RenameOutcome::Moved => StorageEntryMessage::Renamed(paths),
                                    RenameOutcome::Copied => StorageEntryMessage::CopyRenameRecovered(paths),
                                };
                                broadcaster.broadcast(event).await?;
                            } else {
                                broadcaster.broadcast(StorageEntryMessage::New(to_arc.into())).await?;
                            }
                        }
                        Err(e) => {
                            let from = can_move.then_some(from_arc);
                            let reported = record_copy_failure(&copy, &source_absence, from, to_arc, e).await?;
                            failure.get_or_insert(reported);
                        }
                    }
                }
            }
        }
        db.mark_copy_target_reconciliation_completed()
            .await
            .map_err(AppError::from)
    }
    .await;
    match processing {
        Err(error) if source_absence.cancellation().is_cancelled() => Err(failure.unwrap_or(error)),
        Err(error) => Err(error),
        Ok(()) => failure.map_or(Ok(()), Err),
    }
}

/// 计划用于复核源路径。只有实际移动成功的目录才能改变后续子项的物理位置。
struct DirectoryRenames<'a> {
    planned: &'a HashMap<String, StoragePath>,
    // 借用整轮计划中的旧路径，避免复制路径或持有已消费的宽行。
    moved: HashSet<&'a str>,
    retained: HashSet<&'a str>,
    by_destination: HashMap<&'a str, &'a str>,
}

impl DirectoryRenames<'_> {
    // 歧义硬链接先于目录移动交付。只拦住会带走保留路径的祖先，兄弟项仍按自己的计划处理。
    fn retain_ancestors(&mut self, path: &str) {
        for (offset, _) in path.rmatch_indices('/') {
            if let Some((parent, _)) = self.planned.get_key_value(&path[..offset]) {
                self.retained.insert(parent.as_str());
            }
        }
    }

    // 补拷先于移动，不能再把旧目录整体移入已经发布子项的新目录。
    // 只在两种操作并存时反查移动计划，同时防止旧目录被它自己的祖先带走。
    fn protect_publication(&mut self, path: &StoragePath) {
        if self.planned.is_empty() {
            return;
        }
        let path = path.as_str();
        for (offset, _) in path.rmatch_indices('/') {
            if self.by_destination.is_empty() {
                self.by_destination
                    .extend(self.planned.iter().map(|(old, new)| (new.as_str(), old.as_str())));
            }
            if let Some(&old) = self.by_destination.get(&path[..offset])
                && self.retained.insert(old)
            {
                self.retain_ancestors(old);
            }
        }
    }

    fn confirm(&mut self, path: &StoragePath) {
        if let Some((old, _)) = self.planned.get_key_value(path.as_str()) {
            self.moved.insert(old.as_str());
        }
    }

    /// 从近到远按完整路径分量匹配，保留原始后缀。
    fn ancestors<'a>(&'a self, path: &'a StoragePath) -> impl Iterator<Item = DirectoryRename<'a>> {
        let path = path.as_str();
        path.rmatch_indices('/').filter_map(move |(offset, _)| {
            let (parent, suffix) = path.split_at(offset);
            self.planned.get(parent).map(|to| DirectoryRename {
                to,
                suffix,
                moved: self.moved.contains(parent),
            })
        })
    }
}

#[derive(Clone, Copy)]
struct DirectoryRename<'a> {
    to: &'a StoragePath,
    suffix: &'a str,
    moved: bool,
}

impl DirectoryRename<'_> {
    fn descendant(self) -> storage::Result<StoragePath> {
        StoragePath::new(format!("{}{}", self.to, self.suffix)).map_err(StorageError::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scan::observe_path;
    use crate::storage_factory::{CreateStorageOptions, create_storage};
    use std::{fs, path::Path, time::Duration};

    #[tokio::test]
    async fn additional_path_retains_ambiguous_directory_without_target_probe() -> Result<()> {
        let src = tempfile::tempdir()?;
        let dst = tempfile::tempdir()?;
        fs::create_dir(src.path().join("new"))?;
        fs::write(src.path().join("new/link"), b"link")?;
        fs::hard_link(src.path().join("new/link"), src.path().join("other"))?;
        let source = create_storage(&src.path().to_string_lossy(), CreateStorageOptions::default()).await?;
        let target = create_storage(&dst.path().to_string_lossy(), CreateStorageOptions::default()).await?;
        let check = SourceAbsenceCheck::new(Duration::from_secs(2), Duration::ZERO);
        let dir = observe_path(source.storage(), Path::new("new")).await?;
        let link = observe_path(source.storage(), Path::new("new/link")).await?;
        let plan = HashMap::from([("old".to_owned(), dir.path().clone())]);
        let mut dirs = DirectoryRenames {
            planned: &plan,
            moved: HashSet::new(),
            retained: HashSet::new(),
            by_destination: HashMap::new(),
        };
        dirs.protect_publication(link.path());
        fs::create_dir(dst.path().join("new"))?;
        fs::copy(src.path().join("new/link"), dst.path().join("new/link"))?;
        let retained = dirs.retained.contains("old");
        for conflict in [false, true] {
            if conflict {
                // 若仍探测目标，此处会返回类型冲突错误。
                fs::rename(dst.path().join("new"), dst.path().join("saved"))?;
                fs::write(dst.path().join("new"), b"conflict")?;
                assert!(
                    move_retention(&target, &dir, &check, false, TargetAccess::Exclusive, false)
                        .await
                        .is_err()
                );
            }
            assert!(matches!(
                move_retention(&target, &dir, &check, retained, TargetAccess::Exclusive, false).await?,
                Some((TargetRetentionReason::AmbiguousIdentity, _))
            ));
        }
        Ok(())
    }

    #[tokio::test]
    async fn phase_a_publication_keeps_new_directory_and_allows_child_move() -> Result<()> {
        let src = tempfile::tempdir()?;
        let dst = tempfile::tempdir()?;
        fs::create_dir(src.path().join("new"))?;
        fs::create_dir(dst.path().join("old"))?;
        fs::write(src.path().join("new/keep"), b"existing")?;
        fs::write(dst.path().join("old/keep"), b"existing")?;
        fs::write(src.path().join("new/fresh"), b"fresh")?;
        let source = create_storage(&src.path().to_string_lossy(), CreateStorageOptions::default()).await?;
        let target = create_storage(&dst.path().to_string_lossy(), CreateStorageOptions::default()).await?;
        let check = SourceAbsenceCheck::new(Duration::from_secs(2), Duration::ZERO);
        let events = BroadcastForwarder::new(4);
        let copy = EntryCopy {
            job_id: "move",
            job_dir: "",
            enable_acl: false,
            is_source_reserved: true,
            events: &events,
            options: Default::default(),
        };
        let dir = Arc::new(observe_path(source.storage(), Path::new("new")).await?);
        let keep = Arc::new(observe_path(source.storage(), Path::new("new/keep")).await?);
        let fresh = Arc::new(observe_path(source.storage(), Path::new("new/fresh")).await?);
        assert!(
            move_retention(&target, &dir, &check, false, TargetAccess::Exclusive, false)
                .await?
                .is_none()
        );
        copy.apply(&fresh, &source, &target, EntryScope::Content).await?;
        assert!(matches!(
            move_retention(&target, &dir, &check, false, TargetAccess::Exclusive, false).await?,
            Some((TargetRetentionReason::StaleEvidence, _))
        ));
        copy.apply(&dir, &source, &target, EntryScope::Content).await?;
        assert!(
            move_retention(&target, &keep, &check, false, TargetAccess::Exclusive, false)
                .await?
                .is_none()
        );
        assert_eq!(
            copy.rename_or_copy(
                &StoragePath::new("old/keep").map_err(StorageError::from)?,
                &keep,
                &source,
                &target
            )
            .await?,
            RenameOutcome::Moved
        );
        assert_eq!(fs::read(dst.path().join("new/fresh"))?, b"fresh");
        assert_eq!(fs::read(dst.path().join("new/keep"))?, b"existing");
        assert!(dst.path().join("old").is_dir());
        Ok(())
    }
}
