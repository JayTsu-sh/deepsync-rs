//! 协调检查点命令及写入端的数据库回执。
use crate::{
    consumer::TaskStatistics,
    error::{AppError, Result},
    scan::cancellation::ScanCancellation,
};
use db::scan::{FINALIZING, ScanRecovery, ScanResumeState, ScanStore};
use std::time::Instant;
use task_model::{GenerationCommitResult, report::ScanCounts};
use tokio::sync::{mpsc, oneshot};
use tracing::info;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SaveAction {
    Capture,
    Restore,
    ManifestOnly,
}

pub(super) struct SaveState {
    state: ScanResumeState,
    action: SaveAction,
    ack: oneshot::Sender<ScanResumeState>,
}

impl SaveState {
    pub(super) async fn execute(mut self, database: &ScanStore) -> Result<()> {
        let started = Instant::now();
        match self.action {
            SaveAction::Restore => {
                database
                    .recover_scan_generation(
                        &mut self.state,
                        ScanRecovery::Resume,
                        &mut GenerationCommitResult::NotCommitted,
                    )
                    .await?;
            }
            SaveAction::Capture => database.seal_resume_state(&mut self.state).await?,
            SaveAction::ManifestOnly => database.save_resume_state(&self.state).await?,
        }
        info!(
            action = ?self.action, checkpoint_ms = started.elapsed().as_millis(),
            entries = self.state.observed_entries, "Scan checkpoint persisted"
        );
        let _ = self.ack.send(self.state);
        Ok(())
    }
}

pub(super) enum Boundary<'a> {
    Directory { prefix: &'a ScanCounts },
    SourceEnd,
}

pub(super) struct Checkpoints<'a> {
    state: &'a mut ScanResumeState,
    control: mpsc::Sender<SaveState>,
    statistics: &'a TaskStatistics,
    cancel: &'a ScanCancellation,
    next: SaveAction,
}

impl<'a> Checkpoints<'a> {
    pub(super) fn new(
        state: &'a mut ScanResumeState, control: mpsc::Sender<SaveState>, statistics: &'a TaskStatistics,
        cancel: &'a ScanCancellation,
    ) -> Self {
        Self {
            state,
            control,
            statistics,
            cancel,
            next: SaveAction::Capture,
        }
    }

    pub(super) fn state(&mut self) -> &mut ScanResumeState {
        self.state
    }

    pub(super) fn observed_entry(&mut self) {
        self.next = SaveAction::Capture;
    }

    pub(super) async fn restore(&mut self) -> Result<()> {
        self.save(self.state.clone(), SaveAction::Restore).await
    }

    /// 调用方已排空分发队列并等到所有消费者的屏障回执。普通冲刷没有可发布的边界。
    pub(super) async fn publish(&mut self, boundary: Boundary<'_>) -> Result<()> {
        let candidate = &mut *self.state;
        let prefix = match boundary {
            Boundary::Directory { prefix } => {
                candidate.observed_entries = prefix.scanned.total();
                Some(prefix)
            }
            Boundary::SourceEnd => {
                candidate.phase = FINALIZING;
                candidate.observed_entries = self.statistics.scanned_entries().await;
                None
            }
        };
        candidate.advance()?;
        candidate.statistics = match prefix {
            Some(prefix) => self.statistics.checkpoint_for_scan_prefix(prefix).await?,
            None => self.statistics.statistics_checkpoint().await?,
        };
        self.save(self.state.clone(), self.next).await
    }

    async fn save(&mut self, state: ScanResumeState, action: SaveAction) -> Result<()> {
        let (ack, response) = oneshot::channel();
        let request = async {
            self.control
                .send(SaveState { state, action, ack })
                .await
                .map_err(|_| AppError::ConsumerError("ClickHouse checkpoint consumer stopped".into()))?;
            response
                .await
                .map_err(|_| AppError::ConsumerError("ClickHouse checkpoint was not acknowledged".into()))
        };
        *self.state = self.cancel.interrupt(request).await??;
        self.next = SaveAction::ManifestOnly;
        Ok(())
    }
}
