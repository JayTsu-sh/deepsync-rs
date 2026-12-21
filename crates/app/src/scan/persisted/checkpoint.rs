//! 仅协调方持有已确认的状态。候选游标随命令发给写入端，收到数据库回执后才能替换。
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
    Directory { cursor: &'a [u8], prefix: &'a ScanCounts },
    SourceEnd,
}

pub(super) struct Checkpoints<'a> {
    confirmed: &'a mut ScanResumeState,
    control: mpsc::Sender<SaveState>,
    statistics: &'a TaskStatistics,
    cancel: &'a ScanCancellation,
    next: SaveAction,
}

impl<'a> Checkpoints<'a> {
    pub(super) fn new(
        confirmed: &'a mut ScanResumeState, control: mpsc::Sender<SaveState>, statistics: &'a TaskStatistics,
        cancel: &'a ScanCancellation,
    ) -> Self {
        Self {
            confirmed,
            control,
            statistics,
            cancel,
            next: SaveAction::Capture,
        }
    }

    pub(super) fn confirmed(&self) -> &ScanResumeState {
        self.confirmed
    }

    pub(super) fn observed_entry(&mut self) {
        self.next = SaveAction::Capture;
    }

    pub(super) async fn restore(&mut self) -> Result<()> {
        self.save(self.confirmed.clone(), SaveAction::Restore).await
    }

    /// 调用方已排空分发队列并等到所有消费者的屏障回执。普通冲刷没有可发布的边界。
    pub(super) async fn publish(&mut self, boundary: Boundary<'_>) -> Result<()> {
        let mut candidate = self.confirmed.clone();
        let prefix = match boundary {
            Boundary::Directory { cursor, prefix } => {
                candidate.checkpoint = cursor.to_vec();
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
        self.save(candidate, self.next).await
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
        *self.confirmed = self.cancel.interrupt(request).await??;
        self.next = SaveAction::ManifestOnly;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::{JobType, initialize_consumer_config},
        consumer::ConsumerManager,
    };
    use db::scan::RUNNING;
    use tokio::{
        join,
        time::{Duration, timeout},
    };
    use tokio_util::sync::CancellationToken;
    use utils::app_config::AppConfig;

    #[tokio::test]
    async fn missing_ack_keeps_last_confirmed_cursor_snapshot_and_counters()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let config = AppConfig::load(
            Some(include_str!("../../../../cli/src/resources/default_config.toml")),
            None,
        )?;
        let consumer = initialize_consumer_config("prefix", "", JobType::Scan, String::new(), &config, None)?;
        let statistics = ConsumerManager::statistics_only(&consumer)?.task_statistics();
        let mut state = ScanResumeState {
            id: 1,
            schema_version: ScanResumeState::SCHEMA_VERSION,
            version: 3,
            generation: 0,
            request_key: "prefix".into(),
            incremental: false,
            event_time: 1,
            filter_time_anchor: 0,
            phase: RUNNING,
            observed_entries: 200,
            checkpoint: vec![1],
            statistics: "confirmed counts".into(),
            baseline_snapshot: String::new(),
            checkpoint_snapshot: "confirmed snapshot".into(),
        };
        let cancel = ScanCancellation::new(CancellationToken::new());
        let (control, mut requests) = mpsc::channel(1);
        let mut checkpoints = Checkpoints::new(&mut state, control, &statistics, &cancel);
        let mut prefix = ScanCounts::default();
        prefix.scanned.regular_files = 300;
        let publish = checkpoints.publish(Boundary::Directory {
            cursor: &[2],
            prefix: &prefix,
        });
        let writer = async {
            let Some(command) = requests.recv().await else {
                panic!("missing checkpoint command")
            };
            assert_eq!(command.state.version, 4);
            assert_eq!(command.state.checkpoint, [2]);
            assert_eq!(command.state.observed_entries, 300);
            drop(command.ack);
        };
        let (result, ()) = timeout(Duration::from_secs(2), async { join!(publish, writer) }).await?;
        assert!(matches!(result, Err(AppError::ConsumerError(_))));
        assert_eq!(state.version, 3);
        assert_eq!(state.checkpoint, [1]);
        assert_eq!(state.observed_entries, 200);
        assert_eq!(state.statistics, "confirmed counts");
        assert_eq!(state.checkpoint_snapshot, "confirmed snapshot");
        Ok(())
    }
}
