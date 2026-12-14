//! 明细逐条交付，汇总只保留按条目类型分类的固定数量计数。
use super::{FixStatus, IntegrityIssue, IntegritySummary, IssueKind};
use crate::consumer::stats::fmt_pct;
use crate::error::{Result, StorageError};
use tokio::io::{AsyncWrite, AsyncWriteExt, Stdout};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

#[derive(Default, Clone, Copy)]
struct EntryCounts {
    files: usize,
    dirs: usize,
    symlinks: usize,
}

#[derive(Default, Clone, Copy)]
pub(super) struct IssueCounts {
    missing: EntryCounts,
    mismatch: EntryCounts,
    errors: EntryCounts,
}

impl IssueCounts {
    fn record(&mut self, issue: &IntegrityIssue) {
        let counts = match issue.kind {
            IssueKind::Missing => &mut self.missing,
            IssueKind::Mismatch => &mut self.mismatch,
            IssueKind::Error => &mut self.errors,
        };
        match issue.entry_type {
            "dir" => counts.dirs += 1,
            "symlink" => counts.symlinks += 1,
            _ => counts.files += 1,
        }
    }
}

pub(super) struct IssueOutput<W = Stdout> {
    state: Mutex<(W, IssueCounts)>,
}

#[cfg(test)]
impl IssueOutput<Vec<u8>> {
    pub(super) async fn text(&self) -> String {
        String::from_utf8_lossy(&self.state.lock().await.0).into_owned()
    }
}

impl<W: AsyncWrite + Unpin> IssueOutput<W> {
    pub(super) fn new(writer: W) -> Self {
        Self {
            state: Mutex::new((writer, IssueCounts::default())),
        }
    }

    pub(super) async fn counts(&self) -> IssueCounts {
        self.state.lock().await.1
    }

    /// 每个 worker 最多持有一条待输出明细。慢输出提供背压，取消可中断锁和写入等待。
    pub(super) async fn record(&self, issue: &IntegrityIssue, cancel: &CancellationToken) -> Result<()> {
        let write = async {
            let mut state = self.state.lock().await;
            let label = match issue.kind {
                IssueKind::Missing => "MISSING IN DESTINATION",
                IssueKind::Mismatch => "METADATA/CONTENT MISMATCH",
                IssueKind::Error => "ERRORS — UNABLE TO VERIFY",
            };
            let fix = match issue.fix_status {
                FixStatus::Fixed => " [FIXED]",
                FixStatus::PartiallyFixed => " [PARTIALLY FIXED]",
                FixStatus::FixFailed => " [UNFIXED]",
                FixStatus::NotAttempted => "",
            };
            let fields = if issue.mismatches.is_empty() {
                String::new()
            } else {
                format!(" ({})", issue.mismatches.join(", "))
            };
            let line = format!("{label} [{}] {}{fields}{fix}\n", issue.entry_type, issue.path);
            state.0.write_all(line.as_bytes()).await?;
            state.0.flush().await?;
            state.1.record(issue);
            Ok(())
        };
        tokio::select! {
            biased;
            () = cancel.cancelled() => Err(StorageError::Cancelled.into()),
            result = write => result,
        }
    }
}

pub(super) fn print_integrity_check_result(
    counts: IssueCounts, summary: IntegritySummary, quick: bool, auto_fix: bool,
) {
    let checked = summary.checked();
    let issues = summary.missing + summary.mismatched + summary.unverified;
    let mode = if quick { "Quick" } else { "Full" };
    let fix_label = if auto_fix { "On" } else { "Off" };
    println!("  Integrity Check Results:               Mode: {mode}, Auto-Fix: {fix_label}");
    if summary.skipped > 0 {
        println!("   ├─ Skipped:       {:>12}", summary.skipped);
    }
    println!("   ├─ Checked:       {checked:>12}");
    if issues == 0 {
        println!("   └─ Passed:        {:>12}", summary.passed);
    } else {
        let percentage = |n: usize| fmt_pct(n as f64 / checked as f64 * 100.0);
        println!(
            "   ├─ Passed:        {:>12}  ({})",
            summary.passed,
            percentage(summary.passed)
        );
        println!("   └─ Issues:        {issues:>12}  ({})", percentage(issues));
        for (label, total, by_type) in [
            ("Missing", summary.missing, counts.missing),
            ("Mismatch", summary.mismatched, counts.mismatch),
            ("Errors", summary.unverified, counts.errors),
        ] {
            if total > 0 {
                println!(
                    "      {label}: {total:>8}  (files: {}, dirs: {}, symlinks: {})",
                    by_type.files, by_type.dirs, by_type.symlinks
                );
            }
        }
        if auto_fix {
            println!(
                "      Auto-Fixed: {:>8}  (unfixed: {})",
                summary.fixed,
                summary.mismatched - summary.fixed
            );
        }
    }
    println!();
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, duplex};
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn details_are_delivered_before_the_summary_and_backpressure_is_cancellable() {
        let (out, mut reader) = duplex(128);
        let output = IssueOutput::new(out);
        let cancel = CancellationToken::new();
        let mut issue = IntegrityIssue {
            path: "one".into(),
            entry_type: "file",
            kind: IssueKind::Mismatch,
            mismatches: vec!["mode".into()],
            fix_status: FixStatus::Fixed,
        };
        output.record(&issue, &cancel).await.unwrap();
        let mut line = [0; 128];
        let count = reader.read(&mut line).await.unwrap();
        let text = std::str::from_utf8(&line[..count]).unwrap();
        assert!(text.contains("one") && text.contains("mode") && text.contains("[FIXED]"));
        assert_eq!(output.counts().await.mismatch.files, 1);

        issue.path = "x".repeat(256);
        let pending = output.record(&issue, &cancel);
        tokio::pin!(pending);
        assert!(futures::poll!(&mut pending).is_pending());
        cancel.cancel();
        assert!(pending.await.unwrap_err().is_confirmed_cancellation());
        assert_eq!(output.counts().await.mismatch.files, 1);
    }
}
