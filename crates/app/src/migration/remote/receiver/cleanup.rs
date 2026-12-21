//! 远端镜像只登记目标观察。清单完整且传输成功后，由同一会话逐项复核。
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::Sender;

use data_mover::model::ObservedEntry;
use data_mover::storage::{NamespaceReadOutcome, NamespaceReadPolicy, PurgeOutcome, read_namespace_entry};
use task_model::{ObservedEntryExt, SourcePresence, TargetRetention, TargetRetentionReason};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use transport::directory::DirPageResult;
use transport::error::TransportError;
use transport::message::{ReceiverMsg, SenderMsg, TransferDecision};
use transport::traits::ReceiverTransport;

use super::super::MIRROR_CHECK_TIMEOUT;
use super::{DestIndex, DiskCommitMsg, RemoteReceiverSession, RemoteSessionState, protocol, validate_relative_path};
use crate::byte_resume::is_part_file;
use crate::error::{AppError, MirrorPlanFailure, Result, StorageError};
use crate::storage_factory::StorageContext;

const MAX_CANDIDATES: usize = 65_536;
const MAX_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug, Default)]
pub(super) struct MirrorPlan {
    pages: u64,
    closed: bool,
    candidates: Vec<Arc<ObservedEntry>>,
    next_to_expand: usize,
    pub(super) changed_parents: HashSet<PathBuf>,
    bytes: usize,
    failure: Option<MirrorPlanFailure>,
}

impl RemoteReceiverSession {
    pub(super) async fn collect_mirror(
        &self, transport: &dyn ReceiverTransport, state: &mut RemoteSessionState, dc_tx: &Sender<DiskCommitMsg>,
        index: &DestIndex,
    ) -> Result<()> {
        let dest = &self.dest_storage;
        for entry in index.orphaned_entries() {
            state.mirror.push(entry);
            if state.mirror.failure.is_some() {
                return Ok(());
            }
        }
        // 在传输过程中固定旧子项的身份，清理时绝不递归授权后来出现的名字。
        while state.mirror.failure.is_none() && state.mirror.next_to_expand < state.mirror.candidates.len() {
            let entry = state.mirror.candidates[state.mirror.next_to_expand].clone();
            state.mirror.next_to_expand += 1;
            if !entry.get_is_dir() || entry.history().is_some() || dest.storage().holds_directory_objects() {
                continue;
            }
            let items = tokio::select! {
                biased;
                () = transport.closed() => return Err(TransportError::ChannelClosed.into()),
                result = dest.read_directory(entry.get_relative_path(), false, false, self.operation_timeout) => result?,
            };
            self.receive_listing(transport, state, dc_tx, &items, |plan, child| {
                plan.push(&child);
                !plan.failed()
            })
            .await?;
            if state.mirror.failure.is_some() {
                return Ok(());
            }
            if let Some(error) = items.take_error() {
                return Err(error.into());
            }
        }
        Ok(())
    }
}

impl MirrorPlan {
    pub(super) fn failed(&self) -> bool {
        self.failure.is_some()
    }

    pub(super) fn observe(&mut self, page: &DirPageResult) -> Result<()> {
        if self.closed || (self.pages == 0) != page.dir_path.is_empty() {
            return Err(protocol("Unexpected mirror page or missing root"));
        }
        validate_relative_path(Path::new(&page.dir_path))?;
        self.pages += 1;
        Ok(())
    }

    pub(super) fn close(&mut self, pages: u64, entries: u64, indexed: usize) -> Result<()> {
        if self.closed || pages == 0 || self.pages != pages || entries != indexed as u64 {
            return Err(protocol("Invalid mirror inventory terminal or counts"));
        }
        self.closed = true;
        Ok(())
    }

    pub(super) fn push(&mut self, entry: &Arc<ObservedEntry>) {
        if self.failure.is_some() || is_part_file(entry.get_relative_path()) {
            return;
        }
        // 快照计入路径、身份、扩展属性和版本信息，条数另限容器及固定开销。
        if self.candidates.len() >= MAX_CANDIDATES {
            self.failure = Some(MirrorPlanFailure::CountLimit {
                limit: MAX_CANDIDATES,
                path: entry.path().clone(),
            });
            return;
        }
        let snapshot = match entry.try_encode_snapshot() {
            Ok(snapshot) => snapshot,
            Err(source) => {
                self.failure = Some(MirrorPlanFailure::Encode {
                    path: entry.path().clone(),
                    source,
                });
                return;
            }
        };
        self.bytes = self.bytes.saturating_add(snapshot.as_bytes().len());
        if self.bytes > MAX_BYTES {
            self.failure = Some(MirrorPlanFailure::ByteLimit {
                limit: MAX_BYTES,
                path: entry.path().clone(),
            });
            return;
        }
        self.candidates.push(entry.clone());
    }

    /// 失败时不再接受删除授权。已知项按原顺序逆序发送，最后一条范围事件标记明细结束。
    pub(super) async fn report_incomplete(&self, transport: &dyn ReceiverTransport, budget: Duration) {
        let code = TargetRetentionReason::IncompleteEnumeration;
        let cause = self.failure.as_ref().map(ToString::to_string);
        let reason = cause
            .as_deref()
            .unwrap_or("镜像会话在清理前中断，未能核验源端缺失，保留旧目标");
        let known_reason = if matches!(self.failure, Some(MirrorPlanFailure::Encode { .. })) {
            "镜像候选编码失败，未启动本轮清理"
        } else {
            reason
        };
        let known = self
            .candidates
            .iter()
            .rev()
            .map(|entry| (TargetRetention::entry(entry.path(), code), known_reason));
        let overflow = self.failure.as_ref().map(|failure| {
            let path = match failure {
                MirrorPlanFailure::CountLimit { path, .. }
                | MirrorPlanFailure::ByteLimit { path, .. }
                | MirrorPlanFailure::Encode { path, .. } => path,
            };
            (TargetRetention::entry(path, code), reason)
        });
        for (retention, detail) in known
            .chain(overflow)
            .chain([(TargetRetention::source_range(code), reason)])
        {
            if let Err(error) = transport
                .send(ReceiverMsg::TargetPreserved {
                    retention,
                    reason: detail.into(),
                })
                .await
            {
                tracing::warn!(%error, "镜像保留通知发送失败");
                return;
            }
        }
        // QUIC 写入完成时消息可能仍在发送队列。给发送端收完范围并关闭连接的机会。
        let _ = timeout(budget.min(Duration::from_secs(1)), transport.closed()).await;
    }

    pub(super) async fn execute(
        &mut self, transport: &dyn ReceiverTransport, dest: &StorageContext, success: bool, exclusive_target: bool,
        cancel: &CancellationToken, operation_timeout: Duration,
    ) -> Result<()> {
        if !self.closed {
            return Err(protocol("Missing mirror inventory terminal"));
        }
        if let Some(failure) = &self.failure {
            self.report_incomplete(transport, operation_timeout).await;
            return Err(failure.clone().into());
        }
        for entry in self.candidates.iter().rev() {
            if !success {
                preserve(
                    transport,
                    entry,
                    SourcePresence::Unknown,
                    TargetRetentionReason::TargetPersistenceUnconfirmed,
                    "本轮传输未全部成功",
                )
                .await?;
                continue;
            }
            if !exclusive_target {
                preserve(
                    transport,
                    entry,
                    SourcePresence::Unknown,
                    TargetRetentionReason::TargetNotExclusive,
                    "接收端未声明目标独占，保留旧目标",
                )
                .await?;
                continue;
            }
            if entry.source_identity().stable_bytes().is_none()
                || entry.history().is_some()
                || entry.directory_marker_object().is_some()
                || entry.path().names_directory_object()
                || (entry.get_is_dir() && dest.storage().holds_directory_objects())
            {
                preserve(
                    transport,
                    entry,
                    SourcePresence::Unknown,
                    TargetRetentionReason::AmbiguousIdentity,
                    "缺少稳定身份或版本、前缀、目录标记的独立缺失证明",
                )
                .await?;
                continue;
            }
            if !confirm_absent(transport, entry, cancel).await? {
                continue;
            }
            purge_candidate(
                transport,
                dest,
                entry,
                cancel,
                operation_timeout,
                &mut self.changed_parents,
            )
            .await?;
        }
        Ok(())
    }
}

/// 一次删除独立收束在途写入和回执，计划只负责逐项授权。
async fn purge_candidate(
    transport: &dyn ReceiverTransport, dest: &StorageContext, entry: &Arc<ObservedEntry>, cancel: &CancellationToken,
    operation_timeout: Duration, changed_parents: &mut HashSet<PathBuf>,
) -> Result<()> {
    // recv 可以交付断开前缓存的回执。首次轮询删除前再次检查会话。
    let namespace = dest.storage().namespace()?;
    let child = cancel.child_token();
    let mut purge = std::pin::pin!(namespace.purge_observed(entry, child.clone()));
    let mut started = false;
    let result = tokio::select! {
        biased;
        disconnected = async {
            tokio::select! {
                () = transport.closed() => true,
                () = cancel.cancelled() => false,
            }
        } => {
            child.cancel();
            if started {
                // 已经提交的操作必须收尾，不能丢弃仍在运行的删除。
                if let Err(error) = purge.await {
                    return Err(StorageError::TargetPurgeInterrupted { path: entry.path().clone(), source: error }.into());
                }
            }
            return if disconnected {
                Err(TransportError::ChannelClosed.into())
            } else {
                Err(StorageError::Cancelled.into())
            };
        }
        result = async {
            started = true;
            purge.as_mut().await
        } => result,
    };
    match result {
        Ok(PurgeOutcome::Deleted { .. }) => {}
        Ok(PurgeOutcome::AlreadyAbsent) => return Ok(()),
        Ok(PurgeOutcome::VirtualDirectory) => {
            preserve(
                transport,
                entry,
                SourcePresence::Absent,
                TargetRetentionReason::AmbiguousIdentity,
                "虚拟目录没有独立删除回执",
            )
            .await?;
            return Ok(());
        }
        Err(source) => {
            let error = StorageError::TargetPurgeInterrupted {
                path: entry.path().clone(),
                source,
            };
            // 独占目标下只回查一次，不重放删除。回查失败不能推断目标仍在。
            let present = if error.purge_result_unknown() {
                let policy = NamespaceReadPolicy {
                    operation_timeout: operation_timeout.min(MIRROR_CHECK_TIMEOUT),
                    recovery_window: Duration::ZERO,
                    retry_interval: Duration::from_millis(100),
                };
                let check = tokio::select! {
                    biased;
                    () = transport.closed() => return Err(error.into()),
                    () = cancel.cancelled() => return Err(error.into()),
                    result = read_namespace_entry(dest.storage(), entry.path(), None, policy, cancel) => result,
                };
                match check {
                    Ok(NamespaceReadOutcome::Descriptor { descriptor, .. }) => descriptor.is_some(),
                    Ok(NamespaceReadOutcome::Observation { entry, .. }) => entry.is_some(),
                    Err(cause) => {
                        transport
                            .send(ReceiverMsg::EntryError {
                                entry: entry.clone(),
                                reason: format!("{error}，回查失败，删除结果未知，{cause}"),
                            })
                            .await?;
                        return Ok(());
                    }
                }
            } else {
                true
            };
            if present {
                transport
                    .send(ReceiverMsg::EntryError {
                        entry: entry.clone(),
                        reason: error.to_string(),
                    })
                    .await?;
                return preserve(
                    transport,
                    entry,
                    SourcePresence::Absent,
                    TargetRetentionReason::StaleEvidence,
                    "目标删除失败或回查时路径仍存在，停止删除该项",
                )
                .await;
            }
            tracing::warn!(%error, "镜像删除回执丢失，回查确认目标已不存在");
        }
    }
    // 回执失败或下一项中断也不能忘记已改变的父目录。
    if let Some(parent) = entry.get_relative_path().parent() {
        changed_parents.insert(parent.to_owned());
    }
    transport
        .send(ReceiverMsg::Classified {
            entry: entry.clone(),
            decision: TransferDecision::Deleted,
        })
        .await?;
    Ok(())
}

/// 只有相同路径的显式缺失回执才能授权本次操作。断流或超时会停止整个清理阶段。
async fn confirm_absent(
    transport: &dyn ReceiverTransport, entry: &ObservedEntry, cancel: &CancellationToken,
) -> Result<bool> {
    let path = entry.path().as_str();
    validate_relative_path(Path::new(path))?;
    if path.is_empty() {
        return Err(protocol("Cannot check the mirror root"));
    }
    let exchange = async {
        transport
            .send(ReceiverMsg::CheckSource { path: path.to_owned() })
            .await?;
        Ok::<_, AppError>(transport.recv().await)
    };
    let status = tokio::select! {
        biased;
        () = cancel.cancelled() => return Err(StorageError::Cancelled.into()),
        () = transport.closed() => return Err(TransportError::ChannelClosed.into()),
        result = timeout(MIRROR_CHECK_TIMEOUT, exchange) => result.map_err(|_| AppError::MirrorCheckTimeout { path: path.into() })??,
    };
    let Some(SenderMsg::SourceStatus { path: checked, absent }) = status else {
        return Err(protocol("Missing mirror source status"));
    };
    if checked != path {
        return Err(protocol("Mismatched mirror source status"));
    }
    if !absent {
        preserve(
            transport,
            entry,
            SourcePresence::Present,
            TargetRetentionReason::SourceDeletionUnconfirmed,
            "源路径仍存在",
        )
        .await?;
    }
    Ok(absent)
}

async fn preserve(
    transport: &dyn ReceiverTransport, entry: &ObservedEntry, presence: SourcePresence, code: TargetRetentionReason,
    reason: &str,
) -> Result<()> {
    let mut retention = TargetRetention::entry(entry.path(), code);
    retention.source_presence = presence;
    transport
        .send(ReceiverMsg::TargetPreserved {
            retention,
            reason: reason.into(),
        })
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::ReceiverProgress;
    use super::super::tests::{empty_page, oversized_history_entry, session_config};
    use super::*;
    use crate::scan::observe_path;
    use crate::storage_factory::{StorageRole, create_storage_for_role};
    use data_mover::model::ModelValueError;
    use std::error::Error;
    use std::fs;
    use std::time::Duration;
    use tempfile::tempdir;
    use tokio::sync::mpsc;
    use transport::directory::NdxEntry;
    use transport::in_process::create_in_process_pair;
    use transport::message::FeatureFlags;
    use transport::traits::SenderTransport;

    #[tokio::test]
    async fn mirror_requires_exclusive_target_and_a_live_source() -> Result<()> {
        let dir = tempdir()?;
        let file = dir.path().join("old");
        fs::write(&file, b"old")?;
        let dest = create_storage_for_role(&dir.path().to_string_lossy(), None, true, StorageRole::Destination).await?;
        let mut plan = MirrorPlan::default();
        plan.observe(&DirPageResult {
            dir_path: String::new(),
            ndx_start: 0,
            files: vec![],
            subdirs: vec![],
            gap_ndx: 0,
        })?;
        plan.push(&Arc::new(observe_path(dest.storage(), Path::new("old")).await?));
        plan.close(1, 0, 0)?;
        let cancel = CancellationToken::new();
        let (sender, receiver) = create_in_process_pair();
        plan.execute(&receiver, &dest, true, false, &cancel, Duration::from_secs(1))
            .await?;
        assert!(matches!(sender.recv().await, Some(ReceiverMsg::TargetPreserved { .. })));
        assert_eq!(fs::read(&file)?, b"old");

        // 同一轮调度内先缓存缺失回执再断开，接收端恢复时两者都已就绪。
        let reply = async {
            assert!(matches!(sender.recv().await, Some(ReceiverMsg::CheckSource { .. })));
            sender
                .send(SenderMsg::SourceStatus {
                    path: "old".into(),
                    absent: true,
                })
                .await?;
            sender.close().await
        };
        let (result, sent) = tokio::join!(
            plan.execute(&receiver, &dest, true, true, &cancel, Duration::from_secs(1)),
            reply
        );
        sent?;
        assert!(result.is_err());
        assert_eq!(fs::read(&file)?, b"old");
        Ok(())
    }

    #[tokio::test]
    async fn mirror_encoding_failure_reports_path_and_model_error() -> Result<()> {
        let dir = tempdir()?;
        let dest = create_storage_for_role(&dir.path().to_string_lossy(), None, true, StorageRole::Destination).await?;
        let mut plan = MirrorPlan::default();
        plan.observe(&DirPageResult {
            dir_path: String::new(),
            ndx_start: 0,
            files: vec![],
            subdirs: vec![],
            gap_ndx: 0,
        })?;
        plan.push(&Arc::new(oversized_history_entry()));
        plan.close(1, 0, 0)?;
        let (sender, receiver) = create_in_process_pair();
        let Err(error) = plan
            .execute(
                &receiver,
                &dest,
                true,
                true,
                &CancellationToken::new(),
                Duration::from_secs(1),
            )
            .await
        else {
            panic!("未报告镜像候选编码错误")
        };
        assert!(
            error.source().is_some_and(<dyn Error>::is::<ModelValueError>),
            "{error}"
        );
        assert!(
            matches!(sender.recv().await, Some(ReceiverMsg::TargetPreserved { reason, .. }) if reason.contains("file") && reason.contains("history"))
        );
        Ok(())
    }

    #[tokio::test]
    async fn flat_target_enforces_budget_before_classification() -> Result<()> {
        let root = tempdir()?;
        fs::write(root.path().join("old"), b"old")?;
        fs::write(root.path().join("extra"), b"extra")?;
        let dest =
            create_storage_for_role(&root.path().to_string_lossy(), None, true, StorageRole::Destination).await?;
        let mut cfg = session_config();
        cfg.delete_target = true;
        let session = RemoteReceiverSession::new(
            Duration::from_secs(3),
            Arc::new(dest),
            cfg,
            FeatureFlags::current(),
            u64::MAX,
            Arc::new(ReceiverProgress::new()),
        );
        let (_sender, receiver) = create_in_process_pair();
        let mut state = RemoteSessionState::default();
        state.mirror.bytes = MAX_BYTES;
        let mut page = empty_page("");
        state.mirror.observe(&page)?;
        let index = session
            .read_destination_index(&receiver, &mut state, &mpsc::channel(1).0, &page)
            .await?;
        assert!(matches!(
            state.mirror.failure,
            Some(MirrorPlanFailure::ByteLimit { .. })
        ));
        assert_eq!(index.orphaned_entries().count(), 0);
        // 清理预算耗尽不能阻止正常比较。
        let matched = Arc::new(observe_path(session.dest_storage.storage(), Path::new("old")).await?);
        page.files.push(NdxEntry {
            ndx: 0,
            entry: matched.clone().into(),
        });
        let mut index = session
            .read_destination_index(&receiver, &mut state, &mpsc::channel(1).0, &page)
            .await?;
        assert_eq!(index.check(&matched), TransferDecision::Skip);
        assert_eq!(index.orphaned_entries().count(), 0);
        assert_eq!(fs::read(root.path().join("old"))?, b"old");
        assert_eq!(fs::read(root.path().join("extra"))?, b"extra");
        // 同名目录不参与文件比较，应在分类前直接计入候选。
        fs::remove_file(root.path().join("extra"))?;
        fs::remove_file(root.path().join("old"))?;
        fs::create_dir(root.path().join("old"))?;
        let mut state = RemoteSessionState::default();
        state.mirror.bytes = MAX_BYTES;
        let index = session
            .read_destination_index(&receiver, &mut state, &mpsc::channel(1).0, &page)
            .await?;
        assert!(matches!(
            state.mirror.failure,
            Some(MirrorPlanFailure::ByteLimit { .. })
        ));
        assert_eq!(index.orphaned_entries().count(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn exhausted_mirror_budget_preserves_even_the_first_candidate() -> Result<()> {
        let dir = tempdir()?;
        fs::write(dir.path().join("old"), b"old")?;
        let dest = create_storage_for_role(&dir.path().to_string_lossy(), None, true, StorageRole::Destination).await?;
        let old = Arc::new(observe_path(dest.storage(), Path::new("old")).await?);
        fs::write(dir.path().join("overflow"), b"extra")?;
        let overflow = Arc::new(observe_path(dest.storage(), Path::new("overflow")).await?);
        let mut plan = MirrorPlan::default();
        plan.observe(&DirPageResult {
            dir_path: String::new(),
            ndx_start: 0,
            files: vec![],
            subdirs: vec![],
            gap_ndx: 0,
        })?;
        plan.push(&old);
        // 模拟前面各页已耗尽预算，避免创建数万个磁盘对象。
        plan.bytes = MAX_BYTES;
        plan.push(&overflow);
        plan.close(1, 0, 0)?;
        let (sender, receiver) = create_in_process_pair();
        let result = plan
            .execute(
                &receiver,
                &dest,
                true,
                true,
                &CancellationToken::new(),
                Duration::from_secs(1),
            )
            .await;
        assert!(matches!(
            result,
            Err(AppError::MirrorPlanUnavailable(MirrorPlanFailure::ByteLimit { .. }))
        ));
        receiver.close().await?;
        let reason = TargetRetentionReason::IncompleteEnumeration;
        for expected in [
            TargetRetention::entry(old.path(), reason),
            TargetRetention::entry(overflow.path(), reason),
            TargetRetention::source_range(reason),
        ] {
            assert!(matches!(
                sender.recv().await,
                Some(ReceiverMsg::TargetPreserved { retention, reason }) if retention == expected && !reason.is_empty()
            ));
        }
        assert!(sender.recv().await.is_none());
        assert_eq!(fs::read(dir.path().join("overflow"))?, b"extra");
        assert_eq!(fs::read(dir.path().join("old"))?, b"old");
        Ok(())
    }
}
