//! 扫描拥有重置和选轮次的顺序，调用方负责持久化启动回执。
use tokio::sync::{mpsc, oneshot};

use super::{ScanType, cancellation::ScanCancellation};
use crate::error::{AppError, Result};

pub struct ScanStartup {
    pub reset: bool,
    pub updates: mpsc::Sender<ScanUpdate>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ScanStep {
    ResetCleared,
    Plan(ScanType),
}

/// 同时至多一项在途，写回失败或接收端退出时不能启动新轮次。
pub struct ScanUpdate {
    pub step: ScanStep,
    pub confirm: oneshot::Sender<Result<()>>,
}

impl ScanStartup {
    pub(super) async fn publish(&self, step: ScanStep, cancel: &ScanCancellation) -> Result<()> {
        cancel.check()?;
        let (confirm, receipt) = oneshot::channel();
        self.updates
            .send(ScanUpdate { step, confirm })
            .await
            .map_err(|_| AppError::ScanStartupClosed)?;
        // 已提交给调用方的写回必须等到确认，不能把写回失败覆盖为取消。
        receipt.await.map_err(|_| AppError::ScanStartupClosed)??;
        cancel.check()
    }
}
