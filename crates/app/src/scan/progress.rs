//! Blocks 以完整目录前缀提交；Unordered 仅保留活跃目录，恢复时从根重新开始。
use super::{cancellation::ScanCancellation, source::ResumableScanItem, statistics::directory_counts};
use crate::{
    consumer::TaskStatistics,
    error::{AppError, Result},
};
use data_mover::traversal::{
    Checkpoint, DirectoryStatistics, ListingOutcome, ScanFailure, TraversalOrder, TraversalOutcome, TraversalResume,
};
use std::collections::BTreeMap;
use task_model::report::ScanCounts;

// 预读先于消费者观察失败。只追踪失败数，不移动检查点，也不保存诊断正文。
#[derive(Default)]
pub(super) struct ReadFailures {
    unnamed: u64,
    completed: u64,
    active: BTreeMap<String, u64>,
    checkpoint: u64,
    listing: bool,
}

impl ReadFailures {
    pub(super) fn new(initial: u64) -> Self {
        Self {
            unnamed: initial,
            completed: initial,
            checkpoint: initial,
            ..Self::default()
        }
    }
    pub(super) fn observe(&mut self, item: &ResumableScanItem) {
        match item {
            ResumableScanItem::UnnamedChildFailure(_) => self.unnamed = self.unnamed.saturating_add(1),
            ResumableScanItem::Statistics(value) => {
                let failed = value.failed.total();
                if failed != 0 || !self.active.is_empty() {
                    self.active.remove(value.path.as_str());
                    if value.outcome.is_none() {
                        if failed != 0 {
                            self.active.insert(value.path.as_str().to_owned(), failed);
                        }
                    } else {
                        self.completed = self.completed.saturating_add(failed);
                    }
                }
                self.listing |= matches!(
                    value.outcome,
                    Some(ListingOutcome::Interrupted | ListingOutcome::Unreadable)
                );
            }
            ResumableScanItem::Checkpoint(_) => self.checkpoint = self.completed.max(self.unnamed),
            ResumableScanItem::Resumed(event) => {
                *self = Self::new(if event.checkpoint.is_some() { self.checkpoint } else { 0 });
            }
            ResumableScanItem::Entry(_) => {}
        }
    }
    pub(super) fn settle(&self, result: Result<TraversalOutcome>) -> Result<TraversalOutcome> {
        let observed = self
            .active
            .values()
            .copied()
            .fold(self.completed, u64::saturating_add)
            .max(self.unnamed);
        Self::resolve(result, observed, self.listing)
    }

    fn resolve(result: Result<TraversalOutcome>, observed: u64, listing: bool) -> Result<TraversalOutcome> {
        let failures = match &result {
            Err(AppError::ObservationScanIncomplete { entry_failures }) => observed.max(*entry_failures),
            Err(error) if !error.is_confirmed_cancellation() => return result,
            Ok(TraversalOutcome::Completed(value)) => observed.max(value.totals.failed_children),
            _ => observed,
        };
        if failures > 0 {
            return Err(AppError::ObservationScanIncomplete {
                entry_failures: failures,
            });
        }
        if listing || matches!(&result,Ok(TraversalOutcome::Completed(value)) if value.totals.listing_failures>0) {
            return Err(AppError::ScanError("Scan did not complete".into()));
        }
        result
    }
}

pub(crate) struct ScanProgress {
    order: TraversalOrder,
    active: BTreeMap<String, (ScanCounts, u64)>,
    complete_prefix: ScanCounts,
    unnamed_failures: u64,
    confirmed: ScanCounts,
    cursor: Option<Vec<u8>>,
}

impl ScanProgress {
    pub(crate) fn new(order: TraversalOrder, initial: ScanCounts, cursor: Option<Vec<u8>>) -> Self {
        Self {
            order,
            active: BTreeMap::new(),
            complete_prefix: initial.clone(),
            unnamed_failures: initial.failed.total(),
            confirmed: initial,
            cursor,
        }
    }
    pub(crate) async fn push(
        &mut self, value: DirectoryStatistics, statistics: &TaskStatistics, cancel: &ScanCancellation,
    ) -> Result<()> {
        let key = value.path.as_str();
        if self.order == TraversalOrder::Blocks && self.active.keys().any(|path| path != key) {
            return Err(AppError::ScanError(
                "Blocks traversal interleaved two directory blocks".into(),
            ));
        }
        let previous = self.active.remove(key);
        if value.pass_start != previous.is_none()
            || previous
                .as_ref()
                .is_some_and(|(_, revision)| value.revision <= *revision)
        {
            return Err(AppError::ScanError(
                "Directory statistics revision is out of order".into(),
            ));
        }
        let old = previous.map_or_else(ScanCounts::default, |(counts, _)| counts);
        let new = directory_counts(&value);
        let contribution = [(old, new.clone())];
        match value.outcome {
            Some(ListingOutcome::Complete) => {
                self.complete_prefix.replace(&ScanCounts::default(), &new);
            }
            None => {
                self.active.insert(value.path.into_string(), (new, value.revision));
            }
            _ => {
                self.active.insert(value.path.into_string(), (new, value.revision));
                statistics.replace_directory_contributions(&contribution).await;
                return Err(AppError::ScanError(
                    "Incomplete directory cannot advance the scan checkpoint".into(),
                ));
            }
        }
        cancel
            .interrupt(statistics.replace_directory_contributions(&contribution))
            .await?;
        Ok(())
    }
    pub(crate) fn checkpoint_counts(&self) -> Result<&ScanCounts> {
        if self.order != TraversalOrder::Blocks {
            return Err(AppError::ScanError(
                "Unordered scan cannot publish a resumable checkpoint".into(),
            ));
        }
        if !self.active.is_empty() {
            return Err(AppError::ScanError(
                "Checkpoint arrived inside a directory block".into(),
            ));
        }
        Ok(&self.complete_prefix)
    }
    pub(crate) fn confirm(&mut self, cursor: Vec<u8>) {
        self.cursor = Some(cursor);
        self.confirmed = self.complete_prefix.clone();
    }
    pub(crate) fn finish(&self) -> Result<()> {
        if !self.active.is_empty() {
            return Err(AppError::ScanError(
                "Traversal ended with an unfinished directory block".into(),
            ));
        }
        Ok(())
    }
    // 无法解码的条目先于目录汇总到达。两种事件记录同一失败，不能相加。
    pub(super) async fn record_unnamed(
        &mut self, failure: &ScanFailure, statistics: &TaskStatistics, cancel: &ScanCancellation,
    ) -> Result<()> {
        self.observe_unnamed_failure();
        cancel.interrupt(statistics.record_unnamed_child(failure)).await
    }
    fn observe_unnamed_failure(&mut self) {
        self.unnamed_failures = self.unnamed_failures.saturating_add(1);
    }

    pub(super) fn observed_failures(&self) -> u64 {
        self.active
            .values()
            .fold(self.complete_prefix.failed.total(), |total, (counts, _)| {
                total.saturating_add(counts.failed.total())
            })
            .max(self.unnamed_failures)
    }

    pub(super) fn stop_cause(cause: AppError, observed: u64, result: Result<TraversalOutcome>) -> AppError {
        if !cause.is_confirmed_cancellation() {
            return cause;
        }
        ReadFailures::resolve(result, observed, false).err().unwrap_or(cause)
    }

    pub(super) async fn finish_scan(&self, outcome: TraversalOutcome, statistics: &TaskStatistics) -> Result<()> {
        let outcome = ReadFailures::resolve(Ok(outcome), self.observed_failures(), false)?;
        if matches!(outcome, TraversalOutcome::Cancelled) {
            return Err(AppError::ObservationScanCancelled);
        }
        self.finish()?;
        statistics.complete_scan().await;
        Ok(())
    }
    pub(crate) async fn resumed(&mut self, event: &TraversalResume, statistics: &TaskStatistics) -> Result<()> {
        let selected = event.checkpoint.as_ref().map(Checkpoint::as_bytes);
        let counts = if self.order == TraversalOrder::Blocks {
            if selected != self.cursor.as_deref() {
                return Err(AppError::ScanError(
                    "Recovery checkpoint differs from confirmed scan statistics".into(),
                ));
            }
            self.confirmed.clone()
        } else {
            if selected.is_some() {
                return Err(AppError::ScanError(
                    "Unordered recovery must restart from the root".into(),
                ));
            }
            ScanCounts::default()
        };
        self.active.clear();
        self.unnamed_failures = counts.failed.total();
        self.complete_prefix = counts.clone();
        self.confirmed = counts.clone();
        statistics.restore_scan_counts(counts).await;
        Ok(())
    }
}

#[cfg(test)]
#[path = "progress_tests.rs"]
mod tests;
