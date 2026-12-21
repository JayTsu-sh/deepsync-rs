use std::sync::Arc;

use data_mover::{
    storage,
    traversal::{
        ScanFailureSignal, TraversalReconnect, TraversalRecoveryPolicy, TraversalRecoveryResume,
        TraversalRecoveryState, TraversalRecoveryStatus, TraversalRequest, TraversalSession, TraversalSource,
        recoverable_traversal,
    },
};

use crate::error::storage::{Result, StorageError};
use crate::scan::source::WalkOptions;
use crate::storage_factory::StorageContext;

pub(crate) struct TraversalExecution {
    pub session: TraversalSession,
    pub failure: ScanFailureSignal,
    pub recovery: Option<TraversalRecoveryStatus>,
}

impl StorageContext {
    pub(super) fn start_traversal(
        &self, request: TraversalRequest, options: &WalkOptions, resume: Option<TraversalRecoveryResume>,
    ) -> Result<TraversalExecution> {
        // 普通扫描由消费者处理 Resumed，受控遍历由库在原会话内校验前缀并续读。
        let recovery = match (options.recovery_window, resume) {
            (Some(_), None) => {
                return Err(StorageError::ConfigError(
                    "Traversal recovery requires a scan resume consumer".into(),
                ));
            }
            (Some(window), Some(mode)) => Some((window, mode)),
            (None, _) => None,
        };
        let Some(((recovery_window, resume), config)) = recovery.zip(self.reconnect_config.as_ref()) else {
            let (source, failure) = ScanFailureSignal::source(&self.roles, options.operation_timeout)?;
            return Ok(TraversalExecution {
                session: source.traverse(request),
                failure,
                recovery: None,
            });
        };
        let config = Arc::clone(config);
        let reconnect: TraversalReconnect = Arc::new(move || {
            let config = (*config).clone();
            Box::pin(storage::connect_backend(config))
        });
        let policy = TraversalRecoveryPolicy {
            resume,
            operation_timeout: options.operation_timeout,
            recovery_window,
        };
        let (session, recovery) = recoverable_traversal(&self.roles, request, policy, reconnect)?;
        log_recovery(recovery.clone());
        Ok(TraversalExecution {
            session,
            failure: recovery.failure_signal(),
            recovery: Some(recovery),
        })
    }
}

fn log_recovery(status: TraversalRecoveryStatus) {
    let mut updates = status.subscribe();
    tokio::spawn(async move {
        while updates.changed().await.is_ok() {
            let state = updates.borrow_and_update().clone();
            match state {
                TraversalRecoveryState::Recovering { first_failure, attempt } => tracing::warn!(
                    backend = ?first_failure.backend, path = %first_failure.path, attempt,
                    "存储连接暂时中断，正在恢复遍历"
                ),
                TraversalRecoveryState::Running { recoveries } if recoveries > 0 => {
                    tracing::info!(recoveries, "存储连接已恢复，继续遍历");
                }
                _ => {}
            }
        }
    });
}

#[cfg(test)]
#[path = "recovery_tests.rs"]
pub(super) mod tests;
