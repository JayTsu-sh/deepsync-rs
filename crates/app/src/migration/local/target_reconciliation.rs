//! 复制完成后的目标清理与 rename；任务调度和通知生命周期仍由父模块负责。
use std::{collections::HashMap, sync::Arc};

use data_mover::model::{ObservedEntry, StoragePath};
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

async fn publish_target_deletion(
    broadcaster: &BroadcastForwarder<StorageEntryMessage>, entry: &Arc<ObservedEntry>, source: SourcePresence,
    outcome: TargetDeletionOutcome, reason: Option<String>,
) -> Result<()> {
    if entry.get_is_regular_file() && entry.history().is_none() {
        broadcaster
            .broadcast(StorageEntryMessage::TargetDeletion {
                entry: Arc::clone(entry),
                source,
                outcome,
                reason,
            })
            .await?;
    } else if outcome.confirms_absence() {
        broadcaster
            .broadcast(StorageEntryMessage::Deleted(Arc::clone(entry)))
            .await?;
    }
    Ok(())
}

/// 目标清理复用既有缺失证明和错误传播，逐项结果随原广播批处理。
async fn reconcile_target_deletion(
    source: &StorageContext, destination: &StorageContext, entry: &Arc<ObservedEntry>, is_source_reserved: bool,
    events: &BroadcastForwarder<StorageEntryMessage>, source_absence: &SourceAbsenceCheck,
    renamed_source: Option<&StoragePath>,
) -> Result<Option<AppError>> {
    // 搬迁不将源缺失反向删除目标；rename 仍需推进，不能跳过整个阶段。
    if !is_source_reserved {
        let reason = "源端删除迁移保留目标；本轮未观察到该源项，未核验其存在性";
        events
            .broadcast(StorageEntryMessage::TargetPreserved {
                retention: Box::new(TargetRetention::entry(
                    entry.path(),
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
        .confirm(source, entry, entry.path(), renamed_source, events)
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
    // 仅删除本条目或空目录；未核验的后代不能据此授权删除。
    source_absence.check_active()?;
    let outcome = match copy_namespace::delete_file(destination.storage(), entry).await {
        Ok(()) => TargetDeletionOutcome::Deleted,
        Err(error) if error.is_not_found() => TargetDeletionOutcome::AlreadyAbsent,
        Err(error) => {
            preserve(
                events,
                entry.path(),
                entry.path(),
                SourcePresence::Absent,
                TargetRetentionReason::StaleEvidence,
                format!("源路径已确认缺失，但目标删除未获成功确认；保留尚存部分，删除结果可能未知: {error}"),
            )
            .await?;
            publish_target_deletion(
                events,
                entry,
                source_presence,
                TargetDeletionOutcome::Failed,
                Some(error.to_string()),
            )
            .await?;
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

/// DB 写入由 [`DatabaseConsumer`](crate::consumer::DatabaseConsumer) 在收到 `Deleted` / `Renamed` /
/// `Error` 消息后自动完成（走和 handler workers 同一套批量重试逻辑）；本函数只负责
/// 「物理操作 + 广播结果消息」。保留首个类型化错误，处理完当前阶段后返回。
///
/// 先按深度清理待移动目录中的删除候选，再从父到子执行 rename，最后清理其余旧项和空目录。
/// 目录计划只用于补充源端核验。只有父目录移动成功，才能跳过随它到达目标路径的子项。
///
/// 对于 rename 成功后检测到内容或元数据也同时变化的普通文件，额外执行内容拷贝
/// 或元数据更新（处理「rename + data/metadata changed」复合场景）。
pub(super) async fn apply_deletions_and_renames(
    db: &ClickHouseDatabase, src_storage: &StorageContext, dest_storage: &StorageContext, is_source_reserved: bool,
    copy: EntryCopy<'_>, source_absence: SourceAbsenceCheck,
) -> Result<()> {
    let broadcaster = copy.events;
    source_absence.check_active()?;
    let mut candidates = db.detect_deleted_items().await?;
    let mut failure: Option<AppError> = None;

    let statuses = candidates.rename_plan();
    let mut renamed_dirs = HashMap::new();
    for status in statuses.iter() {
        if let DeletionStatus::Renamed(from, to) = status
            && from.get_is_dir()
        {
            renamed_dirs.insert(
                from.path().as_str().to_owned(),
                DirectoryRename {
                    to: to.path().clone(),
                    moved: false,
                },
            );
        }
    }
    statuses.sort_unstable_by(|left, right| {
        reconciliation_order(left, &renamed_dirs).cmp(&reconciliation_order(right, &renamed_dirs))
    });

    // 无句柄的源历史按 path/version 连续返回；同一 key 的保留决定只交付一次。
    let mut last_preserved_path = None;
    let processing = async {
        while let Some(status) = candidates.next().await? {
            source_absence.check_active()?;
            match status {
                DeletionStatus::Deleted(entry) => {
                    if last_preserved_path.as_ref() == Some(entry.path()) {
                        continue;
                    }
                    last_preserved_path = Some(entry.path().clone());
                    let renamed_source = ancestor_renames(entry.path(), &renamed_dirs)
                        .next()
                        .map(|(dir, suffix)| dir.descendant(suffix))
                        .transpose()?;
                    if let Some(error) = reconcile_target_deletion(
                        src_storage,
                        dest_storage,
                        &Arc::new(entry),
                        is_source_reserved,
                        broadcaster,
                        &source_absence,
                        renamed_source.as_ref(),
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
                    let moved_path = ancestor_renames(from_arc.path(), &renamed_dirs)
                        .find(|(dir, _)| dir.moved)
                        .map(|(dir, suffix)| dir.descendant(suffix))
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

                    let dest_op_result = if !old_source_absent {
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
                            if outcome == RenameOutcome::Moved
                                && let Some(dir) = renamed_dirs.get_mut(from_arc.path().as_str())
                            {
                                dir.moved = true;
                            }
                            // Phase A 不再把路径已变的文件判为 Changed（Fix 2a），
                            // 此处补足 rename+changed 文件的内容/元数据同步，并广播 Changed 消息供消费者统计。
                            if old_source_absent
                                && from_arc.get_is_regular_file()
                                && let Some(kind) = ChangeKind::from_entry_diff(&from_arc, &to_arc)
                            {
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
                                broadcaster
                                    .broadcast(StorageEntryMessage::Changed {
                                        entry: to_arc.clone().into(),
                                        kind,
                                    })
                                    .await?;
                            }

                            if old_source_absent {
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
                            if source_absence.cancellation().is_cancelled()
                                && e.storage_error().is_some_and(StorageError::is_cancelled)
                            {
                                return Err(e);
                            }
                            error!(
                                "Phase B: Failed to rename {:?} → {:?}: {}",
                                from_arc.get_relative_path(),
                                to_arc.get_relative_path(),
                                e
                            );
                            let reason = e.to_string();
                            let event = if old_source_absent {
                                StorageEntryMessage::CopyRenameFailed {
                                    from: from_arc,
                                    to: to_arc,
                                    change: None,
                                    reason,
                                }
                            } else {
                                StorageEntryMessage::CopyChangeFailed {
                                    entry: to_arc.into(),
                                    change: EntryChange::New,
                                    reason,
                                }
                            };
                            broadcaster.broadcast(event).await?;
                            failure.get_or_insert_with(|| e.with_reported_copy_failure(false));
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

struct DirectoryRename {
    to: StoragePath,
    moved: bool,
}

impl DirectoryRename {
    fn descendant(&self, suffix: &str) -> storage::Result<StoragePath> {
        StoragePath::new(format!("{}{suffix}", self.to)).map_err(StorageError::from)
    }
}

/// 从近到远列出祖先目录的计划，按完整路径分量匹配，保留原始后缀。
fn ancestor_renames<'a>(
    path: &'a StoragePath, dirs: &'a HashMap<String, DirectoryRename>,
) -> impl Iterator<Item = (&'a DirectoryRename, &'a str)> {
    let path = path.as_str();
    path.rmatch_indices('/').filter_map(move |(offset, _)| {
        let (parent, suffix) = path.split_at(offset);
        dirs.get(parent).map(|dir| (dir, suffix))
    })
}

fn reconciliation_order<'a>(
    status: &'a DeletionStatus, dirs: &HashMap<String, DirectoryRename>,
) -> (u8, usize, &'a str) {
    match status {
        DeletionStatus::Renamed(from, _) => (1, from.path().as_str().split('/').count(), from.path().as_str()),
        DeletionStatus::Deleted(entry) => (
            if !dirs.is_empty() && ancestor_renames(entry.path(), dirs).next().is_some() {
                0
            } else {
                2
            },
            usize::MAX - entry.path().as_str().split('/').count(),
            entry.path().as_str(),
        ),
    }
}
