//! 终端只在刷新时读取任务快照。传输中的字节由工作线程按块提交。
use crate::copy_bytes::CopyBytes;
use std::fmt::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use indicatif::{ProgressBar as IndicatifBar, ProgressStyle};
use task_model::report::ProgressDetail;
use tracing::info;

use super::projection::ProgressSnapshot;
use super::terminal::{fmt_elapsed, format_bytes};
use crate::config::JobType;

/// 进度条 display 线程刷新间隔（秒）
const DISPLAY_INTERVAL_SECS: u64 = 2;
/// 进度信息写入日志的节流间隔（秒）
const LOG_INTERVAL_SECS: u64 = 30;
/// 未主动唤醒时，结束状态的兜底检查间隔（毫秒）。
const FINISH_POLL_MS: u64 = 100;

/// 等待固定刷新期限，结束时可由 owner 唤醒；重复或伪唤醒不能提前刷新。
fn sleep_interruptible(checks: u64, is_finished: impl Fn() -> bool) {
    sleep_interruptible_with(checks, is_finished, Instant::now, thread::park_timeout);
}

fn sleep_interruptible_with(
    checks: u64, is_finished: impl Fn() -> bool, now: impl Fn() -> Instant, mut wait: impl FnMut(Duration),
) {
    let deadline = now() + Duration::from_millis(checks * FINISH_POLL_MS);
    while !is_finished() {
        let remaining = deadline.saturating_duration_since(now());
        if remaining.is_zero() {
            break;
        }
        wait(remaining.min(Duration::from_millis(FINISH_POLL_MS)));
    }
}

#[cfg(test)]
#[path = "progress_wakeup_tests.rs"]
pub(crate) mod wakeup_tests;

#[derive(Debug, Clone)]
#[allow(clippy::struct_field_names)]
struct RateTracker {
    last_update_time: Option<Instant>,
    last_count: u64,
    last_bytes: u64,
    last_log_time: Instant,
}

#[derive(Debug, Clone)]
pub struct ProgressBar {
    pb: IndicatifBar,
    real_time_bytes: Arc<CopyBytes>,
    rate: RateTracker,
}

impl ProgressBar {
    pub fn new() -> Self {
        let now = Instant::now();
        let pb = {
            let bar = IndicatifBar::new_spinner();
            // 模板只解析一次；数据通过 set_message() 更新，避免每次刷新重复调用
            // Template::from_str（火焰图中的热点）
            if let Ok(style) = ProgressStyle::default_spinner().template("{spinner}{msg}") {
                bar.set_style(style);
            }
            bar
        };

        Self {
            pb,
            real_time_bytes: Arc::new(CopyBytes::default()),
            rate: RateTracker {
                last_update_time: None,
                last_count: 0,
                last_bytes: 0,
                last_log_time: now,
            },
        }
    }

    /// 获取 `real_time_bytes` 原子计数器（Copy job 使用 chunk 粒度带宽）
    pub fn get_real_time_bytes_counter(&self) -> Arc<CopyBytes> {
        self.real_time_bytes.clone()
    }

    pub(super) fn transfer_snapshot(&self) -> (u64, u64) {
        self.real_time_bytes.snapshot()
    }

    pub(super) fn restore_bytes(&self, bytes: u64) {
        self.real_time_bytes.restore_published(bytes);
    }

    fn display(&mut self, snapshot: &ProgressSnapshot) {
        let totals = snapshot.detail.totals();
        let count = snapshot.scan.map_or_else(
            || totals.scanned_files.saturating_add(totals.scanned_dirs),
            |scan| scan.retained_entries,
        );
        let bytes = snapshot.rate_bytes();
        let now = Instant::now();
        let (items, speed) = self.compute_rate(now, count, bytes, self.rate.last_bytes, snapshot.elapsed_secs);
        self.rate.last_update_time = Some(now);
        self.rate.last_count = count;
        self.rate.last_bytes = bytes;
        self.pb.set_position(count);
        self.log_and_set_msg(&render(snapshot, count, items, speed));
    }

    /// 共享的速率计算逻辑
    fn compute_rate(
        &self, current_time: Instant, current_count: u64, current_bytes: u64, last_bytes: u64, elapsed: f64,
    ) -> (f64, f64) {
        match self.rate.last_update_time {
            Some(last_time) => {
                let dt = current_time.duration_since(last_time).as_secs_f64();
                let dc = (current_count.saturating_sub(self.rate.last_count)) as f64;
                let db = (current_bytes.saturating_sub(last_bytes)) as f64;
                if dt > 0.1 && db > 0.0 {
                    (dc / dt, db / dt)
                } else if elapsed > 0.0 {
                    // 回退到平均速率
                    (current_count as f64 / elapsed, current_bytes as f64 / elapsed)
                } else {
                    (0.0, 0.0)
                }
            }
            None if elapsed > 0.0 => (current_count as f64 / elapsed, current_bytes as f64 / elapsed),
            None => (0.0, 0.0),
        }
    }

    /// 共享的日志输出 + 进度条消息更新（模板已在 `new()` 中解析过一次，此处只更新消息内容）
    fn log_and_set_msg(&mut self, msg: &str) {
        let now = Instant::now();
        if now.duration_since(self.rate.last_log_time).as_secs() >= LOG_INTERVAL_SECS {
            info!("{}", msg);
            self.rate.last_log_time = now;
        }
        self.pb.set_message(msg.to_string());
    }

    // ─── 生命周期 ───

    pub(super) fn start(&self, read: impl Fn() -> Option<ProgressSnapshot> + Send + 'static) -> thread::JoinHandle<()> {
        let mut bar = self.clone();
        thread::spawn(move || {
            while !bar.pb.is_finished() {
                if let Some(snapshot) = read() {
                    bar.display(&snapshot);
                }
                sleep_interruptible(DISPLAY_INTERVAL_SECS * 1000 / FINISH_POLL_MS, || bar.pb.is_finished());
            }
        })
    }

    pub(super) fn finish(&mut self, snapshot: &ProgressSnapshot) {
        self.display(snapshot);
        self.pb.finish();
    }
}

fn render(snapshot: &ProgressSnapshot, count: u64, items: f64, speed: f64) -> String {
    let totals = snapshot.detail.totals();
    let mut message = match snapshot.scan {
        Some(scan) => format!(
            "Scanned: {} | Filtered: {} | Retained: {}",
            scan.scanned_entries, scan.filtered_entries, scan.retained_entries
        ),
        None => format!("{}: {count}", snapshot.job_type.to_operation_name()),
    };
    let _ = write!(
        message,
        " (files {}, dirs {}) | Size: {}",
        totals.scanned_files,
        totals.scanned_dirs,
        format_bytes(totals.total_bytes as f64, true)
    );
    if matches!(snapshot.job_type, JobType::Copy | JobType::IncrementalCopy) {
        let _ = write!(
            message,
            " | Transferred: {} | In flight: {}",
            format_bytes(totals.transferred_bytes as f64, true),
            format_bytes(snapshot.in_flight_bytes as f64, true)
        );
    }
    let _ = write!(
        message,
        " | {items:.0} items/sec | {}/sec | Errors: {} | Runtime: {}",
        format_bytes(speed, true),
        totals.error_count,
        fmt_elapsed(snapshot.elapsed_secs)
    );
    if let ProgressDetail::Incremental {
        new_count,
        new_size,
        changed_count,
        changed_size,
        deleted_count,
        renamed_count,
        ..
    } = snapshot.detail
    {
        let _ = write!(
            message,
            "\n         ↳ New {new_count} ({}) | Changed {changed_count} ({}) | Deleted {deleted_count} | Renamed {renamed_count}",
            format_bytes(new_size as f64, true),
            format_bytes(changed_size as f64, true)
        );
    }
    message
}

// ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
// DirectoryMetadataProgressBar（保持原有实现不变）
// ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

#[derive(Debug, Clone)]
pub struct DirectoryMetadataProgressBar {
    pb: IndicatifBar,
    total_dir_count: Arc<AtomicU64>,
}

impl Default for DirectoryMetadataProgressBar {
    fn default() -> Self {
        Self::new()
    }
}

impl DirectoryMetadataProgressBar {
    pub fn new() -> Self {
        let pb = IndicatifBar::new_spinner();
        if let Ok(style) = ProgressStyle::with_template(
            "Updating dir metadata: {spinner} [{elapsed_precise}] \u{5df2}\u{5904}\u{7406} {msg} \u{4e2a}\u{76ee}\u{5f55}",
        ) {
            pb.set_style(style);
        }
        pb.set_message("0");
        Self {
            pb,
            total_dir_count: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn start(&self) -> std::thread::JoinHandle<()> {
        // 首帧立即渲染，避免短任务（空 DB 或极少目录）在首个 tick 之前就 finish
        self.pb.tick();
        let progress_bar_c = self.clone();
        std::thread::spawn(move || {
            loop {
                if progress_bar_c.pb.is_finished() {
                    break;
                }
                progress_bar_c.pb.tick();
                sleep_interruptible(5, || progress_bar_c.pb.is_finished());
            }
        })
    }

    pub fn increment_dir_count(&self) -> u64 {
        let count = self.total_dir_count.fetch_add(1, Ordering::Relaxed) + 1;
        self.pb.set_message(count.to_string());
        count
    }

    pub fn finish(&mut self) {
        self.pb.finish();
    }
}
