//! 任务层授权目标清理；数据库的未见记录不是源端已删除的证据。
use std::iter::once;
#[cfg(test)]
use std::time::Duration;

use data_mover::model::{ObservedEntry, SourceIdentity, StoragePath};
use data_mover::storage::{NamespaceReadOutcome, NamespaceReadPolicy, read_namespace_entry};
use task_model::{SourcePresence, StorageEntryMessage, TargetRetention, TargetRetentionReason};
use tokio_util::sync::CancellationToken;

use crate::broadcast::BroadcastForwarder;
use crate::error::{Result, StorageError};
use crate::storage_factory::StorageContext;

#[derive(Clone)]
pub(crate) struct SourceAbsenceCheck {
    read_policy: NamespaceReadPolicy,
    cancel: CancellationToken,
    binding: Option<(String, SourceIdentity)>,
}

impl SourceAbsenceCheck {
    #[cfg(test)]
    pub fn new(operation_timeout: Duration, recovery_window: Duration) -> Self {
        Self {
            read_policy: NamespaceReadPolicy {
                operation_timeout,
                recovery_window,
                retry_interval: Duration::from_millis(100),
            },
            cancel: CancellationToken::new(),
            binding: None,
        }
    }

    pub(crate) fn for_execution(
        read_policy: NamespaceReadPolicy, cancel: CancellationToken, configured: &str, root: Option<SourceIdentity>,
    ) -> Self {
        Self {
            read_policy,
            cancel,
            binding: root.map(|identity| (configured.to_owned(), identity)),
        }
    }
    #[cfg(test)]
    pub fn with_cancellation(mut self, cancel: CancellationToken) -> Self {
        self.cancel = cancel;
        self
    }

    pub fn read_policy(&self) -> NamespaceReadPolicy {
        self.read_policy
    }

    pub fn cancellation(&self) -> &CancellationToken {
        &self.cancel
    }

    pub fn check_active(&self) -> Result<()> {
        if self.cancel.is_cancelled() {
            return Err(StorageError::Cancelled.into());
        }
        Ok(())
    }

    /// 这里只确认被查询的当前路径；历史行与虚拟目录不能升级为整 key／子树删除授权。
    pub async fn confirm(
        &self, source: &StorageContext, entry: &ObservedEntry, target: &StoragePath,
        renamed_source: Option<&StoragePath>, events: &BroadcastForwarder<StorageEntryMessage>,
    ) -> Result<SourcePresence> {
        self.check_active()?;
        if entry.path().as_str().is_empty() || entry.history().is_some() || entry.directory_marker_object().is_some() {
            preserve(
                events,
                entry.path(),
                target,
                SourcePresence::Unknown,
                TargetRetentionReason::SourceDeletionUnconfirmed,
                "未获得根目录、完整版本历史或目录对象的缺失证明，保留目标",
            )
            .await?;
            return Ok(SourcePresence::Unknown);
        }
        // 目录改名时，原路径与待核验的关联路径都缺失，才能清理或继续移动目标。
        for path in once(entry.path()).chain(renamed_source) {
            self.check_active()?;
            match read_namespace_entry(source.storage(), path, None, self.read_policy, &self.cancel).await {
                Ok(NamespaceReadOutcome::Descriptor { descriptor: None, .. }) => {}
                Ok(_) => {
                    preserve(
                        events,
                        path,
                        target,
                        SourcePresence::Present,
                        TargetRetentionReason::SourceDeletionUnconfirmed,
                        "源路径仍存在；本轮未命中不代表源端已删除，保留目标",
                    )
                    .await?;
                    return Ok(SourcePresence::Present);
                }
                Err(error) => {
                    return unconfirmed(events, path, target, "源端存在性确认失败", error.into()).await;
                }
            }
        }
        // 子项可能来自已移走的目录句柄，逐项授权前重新核对当前可见源根。
        if let Some((configured, expected)) = &self.binding
            && let Err(error) = source
                .confirm_visible_root(configured, entry.path(), Some(expected), self.read_policy, &self.cancel)
                .await
        {
            return unconfirmed(events, entry.path(), target, "源根绑定复核失败", error).await;
        }
        Ok(SourcePresence::Absent)
    }
}

async fn unconfirmed(
    events: &BroadcastForwarder<StorageEntryMessage>, source: &StoragePath, target: &StoragePath, reason: &str,
    error: StorageError,
) -> Result<SourcePresence> {
    if !error.is_cancelled() {
        preserve(
            events,
            source,
            target,
            SourcePresence::Unknown,
            TargetRetentionReason::SourceQueryFailed,
            format!("{reason}，保留目标并停止清理: {error}"),
        )
        .await?;
    }
    Err(error.into())
}

pub(crate) async fn preserve(
    events: &BroadcastForwarder<StorageEntryMessage>, source: &StoragePath, target: &StoragePath,
    presence: SourcePresence, reason: TargetRetentionReason, detail: impl Into<String>,
) -> Result<()> {
    let mut retention = TargetRetention::entry(target, reason);
    if source != target {
        retention.source_path = Some(source.as_str().to_owned());
    }
    retention.source_presence = presence;
    events
        .broadcast(StorageEntryMessage::TargetPreserved {
            retention: Box::new(retention),
            reason: detail.into(),
        })
        .await?;
    Ok(())
}
