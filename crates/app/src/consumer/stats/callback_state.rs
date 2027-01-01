//! 回调状态独立于可回退的扫描游标；ACK 只清明细，不清累计错误或恢复状态。
use super::journal::{self, DiagnosticJournal};
use super::{accumulator::StatsKind, diagnostics::DiagnosticOutbox};
use crate::error::{AppError, Result};
use db::{ClickHouseDatabase, NotificationRecord};
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{
        MapAccess, SeqAccess, Visitor,
        value::{MapAccessDeserializer, SeqAccessDeserializer},
    },
};
use std::io::{self, BufReader, Error as IoError, Read};
use std::mem;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};
use std::{fmt, result::Result as StdResult};
use task_model::diagnostics::{CallbackIdentity, MAX_DIAGNOSTIC_BATCH_EVENTS};
use task_model::report::{ErrorStats, ProgressReport, ScanRuntimePhase, ScanRuntimeState};
use tokio::{
    select,
    sync::{Semaphore, SemaphorePermit},
    task::spawn_blocking,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Deserialize, Serialize)]
pub(crate) struct StatisticsCheckpoint {
    pub version: u8,
    pub stats: StatsKind,
    pub report: ProgressReport,
    pub callback: CallbackState,
}

#[derive(Serialize)]
#[serde(untagged)]
pub(crate) enum SavedStatistics {
    Current(StatisticsCheckpoint),
    Previous((StatsKind, ProgressReport)),
}

// 按缓冲块检查取消，避免在解析旧版大映射时阻塞任务退出。
struct CheckpointReader<'a> {
    input: &'a [u8],
    cancel: &'a CancellationToken,
}

impl Read for CheckpointReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.cancel.is_cancelled() {
            return Err(IoError::other("checkpoint read cancelled"));
        }
        self.input.read(buf)
    }
}

impl SavedStatistics {
    /// 首次续扫和遍历回退都可能读到同一份旧格式检查点。
    pub(super) fn into_parts(self) -> Result<(StatsKind, ProgressReport, Option<CallbackState>)> {
        match self {
            Self::Current(saved) if saved.version == 2 => Ok((saved.stats, saved.report, Some(saved.callback))),
            Self::Current(_) => Err(AppError::ScanError(
                "Unsupported statistics checkpoint version; reset this scan job".into(),
            )),
            Self::Previous((stats, report)) => Ok((stats, report, None)),
        }
    }

    /// 在恢复协议首次复制或回写 manifest 前，释放旧 JSON，保留原轮次的通知身份。
    pub(crate) async fn read_bounded(json: &mut String, cancel: &CancellationToken) -> Result<Self> {
        // 每个作业同步等待本次解析完成。限制并行解析数，避免旧大映射占用异步执行线程。
        static READERS: Semaphore = Semaphore::const_new(2);
        let permit = select! {
            biased;
            () = cancel.cancelled() => return Err(AppError::ObservationScanCancelled),
            result = READERS.acquire() => result.map_err(AppError::CheckpointReaderClosed)?,
        };
        Self::read_with_permit(json, cancel, permit).await
    }

    async fn read_with_permit(
        json: &mut String, cancel: &CancellationToken, permit: SemaphorePermit<'static>,
    ) -> Result<Self> {
        // 取消方和解析线程只在领取输入与许可时互斥，解析期间不持锁。
        let pending = Arc::new(Mutex::new(Some((mem::take(json), permit))));
        let claim = move || pending.lock().unwrap_or_else(PoisonError::into_inner).take();
        let start = claim.clone();
        let token = cancel.clone();
        let mut worker = spawn_blocking(move || -> Result<_> {
            let (input, _permit) = start().ok_or(AppError::ObservationScanCancelled)?;
            let mut saved: Self = if input.len() <= 65536 {
                serde_json::from_str(&input)?
            } else {
                serde_json::from_reader(BufReader::new(CheckpointReader {
                    input: input.as_bytes(),
                    cancel: &token,
                }))?
            };
            drop(input);
            let (stats, report) = match &mut saved {
                Self::Current(checkpoint) => (&mut checkpoint.stats, &checkpoint.report),
                Self::Previous((stats, report)) => (stats, &*report),
            };
            if let Some(snapshot) = report
                .scan
                .as_ref()
                .filter(|s| s.distributions_reconciled && s.has_distributions())
            {
                stats.scanned_mut().extension_stats.restore_empty_suffix(
                    snapshot.counts.regular_file_bytes as i64,
                    snapshot.counts.retained.regular_files as usize,
                );
            }
            let bounded = serde_json::to_string(&saved)?;
            Ok((saved, bounded))
        });
        let (saved, bounded) = select! {
            biased;
            () = cancel.cancelled() => {
                if claim().is_some() {
                    // 排队任务即使被中止，也可能要等线程池空闲才能完成。
                    worker.abort();
                } else {
                    // 已开始解析，等待读取器在下一个缓冲块边界退出。
                    let _ = worker.await;
                }
                return Err(AppError::ObservationScanCancelled);
            }
            result = &mut worker => result??,
        };
        *json = bounded;
        Ok(saved)
    }
}

impl<'de> Deserialize<'de> for SavedStatistics {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> StdResult<Self, D::Error> {
        struct SavedVisitor;
        impl<'de> Visitor<'de> for SavedVisitor {
            type Value = SavedStatistics;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a scan statistics checkpoint object or a legacy two-item tuple")
            }
            fn visit_map<A: MapAccess<'de>>(self, map: A) -> StdResult<Self::Value, A::Error> {
                StatisticsCheckpoint::deserialize(MapAccessDeserializer::new(map)).map(SavedStatistics::Current)
            }
            fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> StdResult<Self::Value, A::Error> {
                <(StatsKind, ProgressReport)>::deserialize(SeqAccessDeserializer::new(seq))
                    .map(SavedStatistics::Previous)
            }
        }
        deserializer.deserialize_any(SavedVisitor)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CallbackState {
    pub identity: CallbackIdentity,
    pub outbox: DiagnosticOutbox,
    pub runtime: ScanRuntimeState,
    pub archived_diagnostics: bool,
    pub diagnostics_incomplete: bool,
    pub task_error_count: u64,
    pub target_preserved_count: u64,
    pub pending_acknowledgements: Vec<NotificationRecord>,
    pub unconfirmed_archive: Vec<NotificationRecord>,
    #[serde(skip)]
    pub(crate) journal: DiagnosticJournal,
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |value| value.as_millis().min(u128::from(u64::MAX)) as u64)
}

impl Default for CallbackState {
    fn default() -> Self {
        let round_id = Uuid::new_v4().to_string();
        let attempt_id = Uuid::new_v4().to_string();
        let now = now_millis();
        Self {
            archived_diagnostics: false,
            diagnostics_incomplete: false,
            task_error_count: 0,
            target_preserved_count: 0,
            pending_acknowledgements: Vec::new(),
            unconfirmed_archive: Vec::new(),
            journal: DiagnosticJournal::default(),
            outbox: DiagnosticOutbox::new(round_id.clone(), attempt_id.clone(), 512, 64),
            identity: CallbackIdentity {
                round_id,
                attempt_id,
                round_started_at_millis: now,
                attempt_started_at_millis: now,
                sequence: 0,
            },
            runtime: ScanRuntimeState {
                state: ScanRuntimePhase::Running,
                ..Default::default()
            },
        }
    }
}

impl CallbackState {
    // 恢复后还要查询检查点之后的归档，即使内存队列为空也不能排除尚未交付的明细。
    pub(super) fn may_have_pending_diagnostics(&self) -> bool {
        self.outbox.pending_len() != 0
            || self.archived_diagnostics
            || self.journal.in_flight.is_some()
            || !self.unconfirmed_archive.is_empty()
            || !self.pending_acknowledgements.is_empty()
    }

    // 双进程由发送端汇总并投递，扫描和单进程回调不启用本地暂存。
    #[cfg(any(feature = "remote", test))]
    pub(crate) fn remote() -> Self {
        let mut state = Self::default();
        state.journal.remote_direct = true;
        state
    }

    pub(crate) fn with_database(database: Option<ClickHouseDatabase>) -> Self {
        Self {
            journal: DiagnosticJournal::new(database),
            ..Self::default()
        }
    }
    // 统计对象可能早于数据库选定轮次创建，恢复时本机时钟也可能回拨。
    // 保留持久化的轮次时间和本次尝试 ID，尝试在该轮次内最早从轮次起点开始。
    fn bind_scan_round(&mut self, round_id: String, started: u64) {
        self.identity.round_id = round_id;
        self.identity.round_started_at_millis = started;
        self.identity.attempt_started_at_millis = self.identity.attempt_started_at_millis.max(started);
    }

    pub(crate) fn initialize_scan(&mut self, job_id: &str, round: Option<i64>) -> Result<()> {
        if let Some(round) = round {
            let round_id = format!("{job_id}:{round}");
            if self.identity.round_id != round_id {
                self.archived_diagnostics = false;
                self.diagnostics_incomplete = false;
                self.task_error_count = 0;
                self.target_preserved_count = 0;
                self.pending_acknowledgements.clear();
                self.unconfirmed_archive.clear();
                self.journal.reset_delivery();
                self.outbox = DiagnosticOutbox::new(round_id.clone(), self.identity.attempt_id.clone(), 512, 64);
            }
            self.bind_scan_round(round_id, u64::try_from(round / 1_000_000)?);
        }
        Ok(())
    }

    pub(crate) fn restore_checkpoint(&mut self, saved: Self) -> Result<()> {
        if saved.pending_acknowledgements.len() > journal::MAX_PENDING_CONFIRMATIONS
            || saved.unconfirmed_archive.len() > MAX_DIAGNOSTIC_BATCH_EVENTS
        {
            return Err(AppError::DiagnosticArchiveInvalid {
                field: "checkpoint_record_count",
            });
        }
        for row in saved.pending_acknowledgements.iter().chain(&saved.unconfirmed_archive) {
            row.validate()?;
            if row.round_id() != saved.identity.round_id {
                return Err(AppError::DiagnosticArchiveInvalid {
                    field: "checkpoint_record_round",
                });
            }
        }
        for rows in [&saved.pending_acknowledgements, &saved.unconfirmed_archive] {
            journal::batch(rows)?;
        }
        if !saved
            .outbox
            .validate_identity(&saved.identity.round_id, &saved.identity.attempt_id)
        {
            return Err(AppError::ScanError("Saved callback outbox identity is invalid".into()));
        }
        self.bind_scan_round(saved.identity.round_id, saved.identity.round_started_at_millis);
        self.outbox = saved.outbox;
        self.outbox.set_attempt(self.identity.attempt_id.clone());
        self.runtime = saved.runtime;
        // checkpoint 之后也可能已有明细落库；恢复不能只依据旧快照中的布尔值跳过查询。
        self.archived_diagnostics = saved.archived_diagnostics || self.journal.database.is_some();
        self.diagnostics_incomplete = saved.diagnostics_incomplete;
        self.task_error_count = saved.task_error_count;
        self.target_preserved_count = saved.target_preserved_count;
        self.pending_acknowledgements = saved.pending_acknowledgements;
        self.unconfirmed_archive = saved.unconfirmed_archive;
        self.journal.reset_delivery();
        Ok(())
    }
}

pub(crate) fn errors(stats: &StatsKind) -> &ErrorStats {
    match stats {
        StatsKind::Full(stats) => &stats.error_stats,
        StatsKind::Incremental(stats) => &stats.error_stats,
    }
}

#[cfg(test)]
#[path = "callback_state_tests.rs"]
mod tests;
