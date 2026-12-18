//! 已累计任务的终端汇总与分布表。
use super::accumulator::{FileSizeRange, FullStats, IncrementalStats, StatsKind, TimeRange};
use crate::config::{JobType, redact_command_line};
use std::{collections::HashMap, fmt};
use task_model::report::{DeltaCounts, ErrorStats};

pub fn format_bytes(bytes: f64, with_decimals: bool) -> String {
    const UNITS: &[&str] = &["B", "KiB", "MiB", "GiB", "TiB"];
    let mut size = bytes;
    let mut unit_index = 0;
    while size >= 1024.0 && unit_index < UNITS.len() - 1 {
        size /= 1024.0;
        unit_index += 1;
    }
    if with_decimals {
        format!("{:.2} {}", size, UNITS[unit_index])
    } else {
        format!("{:.0} {}", size, UNITS[unit_index])
    }
}

impl fmt::Display for FullStats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let elapsed = self.start_time.elapsed().as_secs_f64();
        let avg_file_size = if self.regular_file_count > 0 {
            self.regular_file_size as f64 / self.regular_file_count as f64
        } else {
            0.0
        };
        let avg_name_len = if self.total_count() > 0 {
            self.total_name_length as f64 / self.total_count() as f64
        } else {
            0.0
        };
        let avg_dir_depth = if self.dir_count > 0 {
            self.total_dir_depth as f64 / self.dir_count as f64
        } else {
            0.0
        };

        writeln!(f, "{:=<80}", "")?;
        writeln!(f, "{:^80}", "Job Completion Summary")?;
        writeln!(f, "{:=<80}", "")?;
        writeln!(f, "  Job Information:")?;
        writeln!(f, "   ├─ Command:    {}", redact_command_line(&self.command))?;
        writeln!(f, "   ├─ Job ID:     {}", self.job_id)?;
        writeln!(f, "   ├─ Log Path:   {}", self.log_path)?;
        writeln!(f, "   └─ Total Time: {elapsed:.1}s")?;
        writeln!(f)?;

        writeln!(f, "  Skipped entries: {}", self.skipped_count)?;
        writeln!(f, "  Basic Statistics:")?;
        #[rustfmt::skip]
        writeln!(f, "   ├─ Dirs:          {:>12}  ({})", self.dir_count, format_bytes(self.dir_size as f64, true))?;
        #[rustfmt::skip]
        writeln!(f, "   ├─ Regular Files: {:>12}  ({})", self.regular_file_count, format_bytes(self.regular_file_size as f64, true))?;
        #[rustfmt::skip]
        writeln!(f, "   ├─ Symlinks:      {:>12}  ({})", self.symlink_count, format_bytes(self.symlink_size as f64, true))?;
        #[rustfmt::skip]
        writeln!(f, "   ├─ Total Files:   {:>12}  ({})", self.total_file_count(), format_bytes(self.total_file_size() as f64, true))?;
        #[rustfmt::skip]
        writeln!(f, "   └─ Total:         {:>12}  ({})", self.total_count(), format_bytes(self.total_size() as f64, true))?;
        writeln!(f)?;

        fmt_error_stats(f, &self.error_stats)?;

        // IntegrityCheck 不需要 Extended Statistics 和分布表格
        if !matches!(self.job_type, JobType::IntegrityCheck) {
            writeln!(f, "  Extended Statistics:")?;
            writeln!(f, "   ├─ Avg File Size: {:>19}", format_bytes(avg_file_size, true))?;
            writeln!(f, "   ├─ Max Name Len:  {:>15}", self.max_name_length)?;
            writeln!(f, "   ├─ Avg Name Len:  {avg_name_len:>15.1}")?;
            writeln!(f, "   ├─ Max Dir Depth: {:>15}", self.max_dir_depth)?;
            writeln!(f, "   └─ Avg Dir Depth: {avg_dir_depth:>15.1}")?;
            writeln!(f)?;

            fmt_time_range_table(f, &self.time_range_stats, self.total_count(), self.total_size())?;
            fmt_file_size_range_table(
                f,
                &self.file_size_range_stats,
                self.regular_file_count,
                self.regular_file_size,
            )?;
            write!(f, "{}", ExtensionTable(self))?;
        }

        Ok(())
    }
}

impl fmt::Display for IncrementalStats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fn fmt_delta(f: &mut fmt::Formatter<'_>, label: &str, d: &DeltaCounts) -> fmt::Result {
            writeln!(
                f,
                "   ├─ {:8} {:>8} total | dirs {:>6} ({}) | files {:>6} ({}) | symlinks {:>4}",
                label,
                d.total_count(),
                d.dir_count,
                format_bytes(d.dir_size as f64, true),
                d.regular_file_count,
                format_bytes(d.regular_file_size as f64, true),
                d.symlink_count
            )
        }

        let elapsed = self.start_time.elapsed().as_secs_f64();

        writeln!(f, "{:=<80}", "")?;
        writeln!(f, "{:^80}", "Job Completion Summary")?;
        writeln!(f, "{:=<80}", "")?;
        writeln!(f, "  Job Information:")?;
        writeln!(f, "   ├─ Command:    {}", redact_command_line(&self.command))?;
        writeln!(f, "   ├─ Job ID:     {}", self.job_id)?;
        writeln!(f, "   ├─ Log Path:   {}", self.log_path)?;
        writeln!(f, "   └─ Total Time: {elapsed:.1}s")?;
        writeln!(f)?;

        // Scanned 基础统计（复用 FullStats 的 Basic Statistics 部分）
        let s = &self.scanned;
        writeln!(f, "  Scanned Statistics:")?;
        #[rustfmt::skip]
        writeln!(f, "   ├─ Dirs:          {:>12}  ({})", s.dir_count, format_bytes(s.dir_size as f64, true))?;
        #[rustfmt::skip]
        writeln!(f, "   ├─ Regular Files: {:>12}  ({})", s.regular_file_count, format_bytes(s.regular_file_size as f64, true))?;
        #[rustfmt::skip]
        writeln!(f, "   ├─ Symlinks:      {:>12}  ({})", s.symlink_count, format_bytes(s.symlink_size as f64, true))?;
        #[rustfmt::skip]
        writeln!(f, "   └─ Total:         {:>12}  ({})", s.total_count(), format_bytes(s.total_size() as f64, true))?;
        writeln!(f)?;

        // 增量统计
        writeln!(f, "  Incremental Statistics:")?;
        fmt_delta(f, "New:", &self.new)?;
        fmt_delta(f, "Changed:", &self.changed)?;
        fmt_delta(f, "Renamed:", &self.renamed)?;
        writeln!(
            f,
            "   └─ {:8} {:>8} total | dirs {:>6} ({}) | files {:>6} ({}) | symlinks {:>4}",
            "Deleted:",
            self.deleted.total_count(),
            self.deleted.dir_count,
            format_bytes(self.deleted.dir_size as f64, true),
            self.deleted.regular_file_count,
            format_bytes(self.deleted.regular_file_size as f64, true),
            self.deleted.symlink_count
        )?;
        writeln!(f)?;

        fmt_error_stats(f, &self.error_stats)?;

        // Scanned 的分布统计
        let avg_file_size = if s.regular_file_count > 0 {
            s.regular_file_size as f64 / s.regular_file_count as f64
        } else {
            0.0
        };
        let avg_name_len = if s.total_count() > 0 {
            s.total_name_length as f64 / s.total_count() as f64
        } else {
            0.0
        };
        let avg_dir_depth = if s.dir_count > 0 {
            s.total_dir_depth as f64 / s.dir_count as f64
        } else {
            0.0
        };
        writeln!(f, "  Extended Statistics (Scanned):")?;
        writeln!(f, "   ├─ Avg File Size: {:>19}", format_bytes(avg_file_size, true))?;
        writeln!(f, "   ├─ Max Name Len:  {:>15}", s.max_name_length)?;
        writeln!(f, "   ├─ Avg Name Len:  {avg_name_len:>15.1}")?;
        writeln!(f, "   ├─ Max Dir Depth: {:>15}", s.max_dir_depth)?;
        writeln!(f, "   └─ Avg Dir Depth: {avg_dir_depth:>15.1}")?;
        writeln!(f)?;

        writeln!(f, "  Skipped entries: {}", self.skipped_count)?;
        fmt_time_range_table(f, &s.time_range_stats, s.total_count(), s.total_size())?;
        fmt_file_size_range_table(f, &s.file_size_range_stats, s.regular_file_count, s.regular_file_size)?;
        write!(f, "{}", ExtensionTable(s))?;

        Ok(())
    }
}
impl fmt::Display for StatsKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StatsKind::Full(s) => fmt::Display::fmt(s, f),
            StatsKind::Incremental(s) => fmt::Display::fmt(s, f),
        }
    }
}

// ─────────────────────────────────────────────────
// 表格格式化辅助函数
// ─────────────────────────────────────────────────

pub(crate) fn fmt_elapsed(elapsed: f64) -> String {
    let seconds = elapsed as u64;
    let hours = seconds / 3600;
    let minutes = (seconds % 3600) / 60;
    let secs = seconds % 60;
    if hours > 0 {
        format!("{hours}h{minutes}m{secs}s")
    } else if minutes > 0 {
        format!("{minutes}m{secs}s")
    } else {
        format!("{secs}s")
    }
}

fn fmt_time_range_table(
    f: &mut fmt::Formatter<'_>, stats: &HashMap<TimeRange, (i64, usize)>, total_count: usize, total_size: i64,
) -> fmt::Result {
    const C1: usize = 20;
    const C2: usize = 14;
    const C3: usize = 9;
    const C4: usize = 14;
    const C5: usize = 10;
    const C6: usize = 9;

    writeln!(f, "  MODIFICATION TIME DISTRIBUTION:")?;
    writeln!(
        f,
        "    ┌{}┬{}┬{}┬{}┬{}┬{}┐",
        "─".repeat(C1),
        "─".repeat(C2),
        "─".repeat(C3),
        "─".repeat(C4),
        "─".repeat(C5),
        "─".repeat(C6)
    )?;
    writeln!(
        f,
        "    │ {:^18} │ {:^12} │ {:^7} │ {:^12} │ {:^8} │ {:^7} │",
        "Time Range", "Total Size", "Size %", "Avg Size", "Count", "Count %"
    )?;
    writeln!(
        f,
        "    ├{}┼{}┼{}┼{}┼{}┼{}┤",
        "─".repeat(C1),
        "─".repeat(C2),
        "─".repeat(C3),
        "─".repeat(C4),
        "─".repeat(C5),
        "─".repeat(C6)
    )?;

    let ranges = [
        (TimeRange::WithinDay, "<= 1 day"),
        (TimeRange::DayToWeek, "1 day ~ 1 week"),
        (TimeRange::WeekToMonth, "1 week ~ 1 month"),
        (TimeRange::MonthToHalfYear, "1 month ~ 6 months"),
        (TimeRange::HalfYearToYear, "6 months ~ 1 year"),
        (TimeRange::OverYear, ">= 1 year"),
    ];

    for (range, name) in ranges {
        let (sz, cnt) = stats.get(&range).unwrap_or(&(0, 0));
        let avg = if *cnt > 0 { *sz as f64 / *cnt as f64 } else { 0.0 };
        let cnt_pct = if total_count > 0 {
            *cnt as f64 / total_count as f64 * 100.0
        } else {
            0.0
        };
        let sz_pct = if total_size > 0 {
            *sz as f64 / total_size as f64 * 100.0
        } else {
            0.0
        };
        writeln!(
            f,
            "    │ {:^18} │ {:>12} │ {:>7} │ {:>12} │ {:^8} │ {:>7} │",
            name,
            format_bytes(*sz as f64, true),
            fmt_pct(sz_pct),
            format_bytes(avg, true),
            cnt,
            fmt_pct(cnt_pct)
        )?;
    }
    writeln!(
        f,
        "    └{}┴{}┴{}┴{}┴{}┴{}┘",
        "─".repeat(C1),
        "─".repeat(C2),
        "─".repeat(C3),
        "─".repeat(C4),
        "─".repeat(C5),
        "─".repeat(C6)
    )?;
    writeln!(f)
}

fn fmt_file_size_range_table(
    f: &mut fmt::Formatter<'_>, stats: &HashMap<FileSizeRange, (i64, usize)>, total_regular_files: usize,
    total_files_size: i64,
) -> fmt::Result {
    const C1: usize = 25;
    const C2: usize = 14;
    const C3: usize = 9;
    const C4: usize = 14;
    const C5: usize = 10;
    const C6: usize = 9;

    writeln!(f, "  FILE SIZE DISTRIBUTION (regular files only):")?;
    writeln!(
        f,
        "    ┌{}┬{}┬{}┬{}┬{}┬{}┐",
        "─".repeat(C1),
        "─".repeat(C2),
        "─".repeat(C3),
        "─".repeat(C4),
        "─".repeat(C5),
        "─".repeat(C6)
    )?;
    writeln!(
        f,
        "    │ {:^23} │ {:^12} │ {:^7} │ {:^12} │ {:^8} │ {:^7} │",
        "Size Range", "Total Size", "Size %", "Avg Size", "Count", "Count %"
    )?;
    writeln!(
        f,
        "    ├{}┼{}┼{}┼{}┼{}┼{}┤",
        "─".repeat(C1),
        "─".repeat(C2),
        "─".repeat(C3),
        "─".repeat(C4),
        "─".repeat(C5),
        "─".repeat(C6)
    )?;

    let ranges = [
        (FileSizeRange::LessThan4K, "< 4 KiB"),
        (FileSizeRange::Between4KAnd64K, "4 KiB ~ 64 KiB"),
        (FileSizeRange::Between64KAnd128K, "64 KiB ~ 128 KiB"),
        (FileSizeRange::Between128KAnd256K, "128 KiB ~ 256 KiB"),
        (FileSizeRange::Between256KAnd512K, "256 KiB ~ 512 KiB"),
        (FileSizeRange::Between512KAnd1M, "512 KiB ~ 1 MiB"),
        (FileSizeRange::Between1MAnd2M, "1 MiB ~ 2 MiB"),
        (FileSizeRange::Between2MAnd16M, "2 MiB ~ 16 MiB"),
        (FileSizeRange::Between16MAnd64M, "16 MiB ~ 64 MiB"),
        (FileSizeRange::Between64MAnd128M, "64 MiB ~ 128 MiB"),
        (FileSizeRange::Between128MAnd512M, "128 MiB ~ 512 MiB"),
        (FileSizeRange::Over512M, ">= 512 MiB"),
    ];

    for (range, name) in ranges {
        let (sz, cnt) = stats.get(&range).unwrap_or(&(0, 0));
        let avg = if *cnt > 0 { *sz as f64 / *cnt as f64 } else { 0.0 };
        let cnt_pct = if total_regular_files > 0 {
            *cnt as f64 / total_regular_files as f64 * 100.0
        } else {
            0.0
        };
        let sz_pct = if total_files_size > 0 {
            *sz as f64 / total_files_size as f64 * 100.0
        } else {
            0.0
        };
        writeln!(
            f,
            "    │ {:^23} │ {:>12} │ {:>7} │ {:>12} │ {:^8} │ {:>7} │",
            name,
            format_bytes(*sz as f64, true),
            fmt_pct(sz_pct),
            format_bytes(avg, true),
            cnt,
            fmt_pct(cnt_pct)
        )?;
    }
    writeln!(
        f,
        "    └{}┴{}┴{}┴{}┴{}┴{}┘",
        "─".repeat(C1),
        "─".repeat(C2),
        "─".repeat(C3),
        "─".repeat(C4),
        "─".repeat(C5),
        "─".repeat(C6)
    )?;
    writeln!(f)
}

pub(super) struct ExtensionTable<'a>(pub(super) &'a FullStats);

impl fmt::Display for ExtensionTable<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let top = self.0.get_top_extensions();
        let approximate = self.0.extension_stats.approximate();
        let total_regular_files = self.0.regular_file_count;
        let total_files_size = self.0.regular_file_size;
        const C1: usize = 14;
        const C2: usize = 14;
        const C3: usize = 9;
        const C4: usize = 14;
        const C5: usize = 11;
        const C6: usize = 9;

        if top.is_empty() {
            return Ok(());
        }

        writeln!(
            f,
            "  TOP 5 FILE EXTENSIONS{}:",
            if approximate { " (approximate)" } else { "" }
        )?;
        writeln!(
            f,
            "    ┌{}┬{}┬{}┬{}┬{}┬{}┐",
            "─".repeat(C1),
            "─".repeat(C2),
            "─".repeat(C3),
            "─".repeat(C4),
            "─".repeat(C5),
            "─".repeat(C6)
        )?;
        writeln!(
            f,
            "    │ {:^12} │ {:^12} │ {:^7} │ {:^12} │ {:^9} │ {:^7} │",
            "Extension", "Total Size", "Size %", "Avg Size", "Count", "Count %"
        )?;
        writeln!(
            f,
            "    ├{}┼{}┼{}┼{}┼{}┼{}┤",
            "─".repeat(C1),
            "─".repeat(C2),
            "─".repeat(C3),
            "─".repeat(C4),
            "─".repeat(C5),
            "─".repeat(C6)
        )?;

        for (ext, (sz, cnt)) in top {
            let avg = if *cnt > 0 { *sz as f64 / *cnt as f64 } else { 0.0 };
            let cnt_pct = if total_regular_files > 0 {
                *cnt as f64 / total_regular_files as f64 * 100.0
            } else {
                0.0
            };
            let sz_pct = if total_files_size > 0 {
                *sz as f64 / total_files_size as f64 * 100.0
            } else {
                0.0
            };
            let label = if ext.is_empty() {
                "(无扩展名)".to_owned()
            } else {
                // 仅转义终端标签，保留原始统计键和报告内容。
                format!(".{}", ext.escape_debug())
            };
            writeln!(
                f,
                "    │ {:<12} │ {:>12} │ {:>7} │ {:>12} │ {:^9} │ {:>7} │",
                label,
                format_bytes(*sz as f64, true),
                fmt_pct(sz_pct),
                format_bytes(avg, true),
                cnt,
                fmt_pct(cnt_pct)
            )?;
        }
        writeln!(
            f,
            "    └{}┴{}┴{}┴{}┴{}┴{}┘",
            "─".repeat(C1),
            "─".repeat(C2),
            "─".repeat(C3),
            "─".repeat(C4),
            "─".repeat(C5),
            "─".repeat(C6)
        )?;
        writeln!(f)
    }
}

pub(crate) fn fmt_pct(pct: f64) -> String {
    if pct >= 100.0 {
        "100%".to_string()
    } else {
        format!("{pct:>4.1}%")
    }
}

fn fmt_error_stats(f: &mut fmt::Formatter<'_>, error_stats: &ErrorStats) -> fmt::Result {
    const C1: usize = 14;
    const C2: usize = 10;

    if error_stats.is_empty() {
        return Ok(());
    }

    let total = error_stats.total();

    writeln!(f, "  ERROR STATISTICS:")?;
    writeln!(f, "    ┌{}┬{}┐", "─".repeat(C1), "─".repeat(C2))?;
    writeln!(f, "    │ {:^12} │ {:^8} │", "Type", "Count")?;
    writeln!(f, "    ├{}┼{}┤", "─".repeat(C1), "─".repeat(C2))?;

    for (label, count) in [
        ("scan", error_stats.scan),
        ("copy", error_stats.copy),
        ("copy_acl", error_stats.copy_acl),
        ("copy_xattr", error_stats.copy_xattr),
        ("delete", error_stats.delete),
        ("rename", error_stats.rename),
        ("symlink_op", error_stats.symlink_op),
        ("pack", error_stats.pack),
        ("integrity_check", error_stats.integrity_check),
    ] {
        if count > 0 {
            writeln!(f, "    │ {label:<12} │ {count:>8} │")?;
        }
    }

    writeln!(f, "    ├{}┼{}┤", "─".repeat(C1), "─".repeat(C2))?;
    writeln!(f, "    │ {:^12} │ {:>8} │", "total", total)?;
    writeln!(f, "    └{}┴{}┘", "─".repeat(C1), "─".repeat(C2))?;
    writeln!(f)
}
