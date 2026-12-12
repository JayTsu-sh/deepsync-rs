//! 独立校验的缺失、差异和无法验证条目明细。
use super::{FixStatus, IntegrityIssue, IssueKind};
use crate::consumer::stats::fmt_pct;

/// 打印 integrity check 校验结果（结果汇总 + Missing 表格 + Mismatch 表格）
pub(super) fn print_integrity_check_result(
    issues: &[IntegrityIssue], total_checked: usize, _checked_files: usize, _checked_dirs: usize,
    _checked_symlinks: usize, quick: bool, auto_fix: bool,
) {
    let mode = if quick { "Quick" } else { "Full" };
    let fix_label = if auto_fix { "On" } else { "Off" };

    let missing: Vec<_> = issues.iter().filter(|i| matches!(i.kind, IssueKind::Missing)).collect();
    let mismatch: Vec<_> = issues
        .iter()
        .filter(|i| matches!(i.kind, IssueKind::Mismatch))
        .collect();
    let errors: Vec<_> = issues.iter().filter(|i| matches!(i.kind, IssueKind::Error)).collect();

    let total_issues = issues.len();
    let total_passed = total_checked.saturating_sub(total_issues);

    // 结果汇总
    println!("  Integrity Check Results:               Mode: {mode}, Auto-Fix: {fix_label}");
    if total_issues == 0 {
        println!("   ├─ Checked:       {total_checked:>12}");
        println!("   └─ All Passed ✓");
    } else {
        let pass_pct = if total_checked > 0 {
            total_passed as f64 / total_checked as f64 * 100.0
        } else {
            0.0
        };
        let fail_pct = if total_checked > 0 {
            total_issues as f64 / total_checked as f64 * 100.0
        } else {
            0.0
        };

        println!("   ├─ Checked:       {total_checked:>12}");
        println!("   ├─ Passed:        {:>12}  ({})", total_passed, fmt_pct(pass_pct));
        println!("   └─ Issues:        {:>12}  ({})", total_issues, fmt_pct(fail_pct));

        // 分类明细：连接符根据后续是否还有非空分组动态选择
        let has_mismatch = !mismatch.is_empty();
        let has_errors = !errors.is_empty();
        let has_auto_fix_line = auto_fix;

        if !missing.is_empty() {
            let m_files = missing.iter().filter(|i| i.entry_type == "file").count();
            let m_dirs = missing.iter().filter(|i| i.entry_type == "dir").count();
            let m_symlinks = missing.iter().filter(|i| i.entry_type == "symlink").count();
            let connector = if has_mismatch || has_errors || has_auto_fix_line {
                "├"
            } else {
                "└"
            };
            println!(
                "      {}─ Missing:    {:>8}  (files: {}, dirs: {}, symlinks: {})",
                connector,
                missing.len(),
                m_files,
                m_dirs,
                m_symlinks
            );
        }
        if has_mismatch {
            let mm_files = mismatch.iter().filter(|i| i.entry_type == "file").count();
            let mm_dirs = mismatch.iter().filter(|i| i.entry_type == "dir").count();
            let mm_symlinks = mismatch.iter().filter(|i| i.entry_type == "symlink").count();
            let connector = if has_errors || has_auto_fix_line { "├" } else { "└" };
            println!(
                "      {}─ Mismatch:  {:>8}  (files: {}, dirs: {}, symlinks: {})",
                connector,
                mismatch.len(),
                mm_files,
                mm_dirs,
                mm_symlinks
            );
        }
        if has_errors {
            let e_files = errors.iter().filter(|i| i.entry_type == "file").count();
            let e_dirs = errors.iter().filter(|i| i.entry_type == "dir").count();
            let e_symlinks = errors.iter().filter(|i| i.entry_type == "symlink").count();
            let connector = if has_auto_fix_line { "├" } else { "└" };
            println!(
                "      {}─ Errors:    {:>8}  (files: {}, dirs: {}, symlinks: {}) — transient NFS failures",
                connector,
                errors.len(),
                e_files,
                e_dirs,
                e_symlinks
            );
        }
        if auto_fix {
            let fixed = mismatch
                .iter()
                .filter(|i| matches!(i.fix_status, FixStatus::Fixed))
                .count();
            let unfixed = mismatch.len() - fixed;
            println!("      └─ Auto-Fixed: {fixed:>8}  (unfixed: {unfixed})");
        }

        println!();

        // Missing 详情表格
        if !missing.is_empty() {
            print_missing_table(&missing);
        }

        // Mismatch 详情表格
        if !mismatch.is_empty() {
            print_mismatch_table(&mismatch, auto_fix);
        }

        // Errors 详情表格
        if !errors.is_empty() {
            print_errors_table(&errors);
        }
    }

    println!();
}

/// 打印 Errors 条目列表（瞬时 NFS 错误导致无法验证的条目）。
///
/// 与 [`print_missing_table`] 区分：Missing 是确认 ENOENT 的真缺失；
/// Errors 是 LOOKUP 因服务端瞬时故障（`NFS4ERR_DELAY` 重试耗尽、连接断开等）失败，
/// 文件可能存在，仅本次未能验证。建议人工复核或重跑 integrity-check。
fn print_errors_table(errors: &[&IntegrityIssue]) {
    println!("  TRANSIENT ERRORS — UNABLE TO VERIFY ({}):", errors.len());
    println!(
        "   (Files may exist; LOOKUP failed due to NFS server busy or connection issues. Re-run integrity-check to confirm.)"
    );

    for (idx, &entry_type) in ["file", "dir", "symlink"].iter().enumerate() {
        let group: Vec<_> = errors.iter().filter(|i| i.entry_type == entry_type).collect();
        if group.is_empty() {
            continue;
        }

        let remaining_types = ["file", "dir", "symlink"][idx + 1..]
            .iter()
            .any(|t| errors.iter().any(|i| i.entry_type == *t));
        let group_connector = if remaining_types { "├" } else { "└" };
        let child_prefix = if remaining_types { "│" } else { " " };

        println!(
            "   {}─ [{}] ({})",
            group_connector,
            entry_type.to_uppercase(),
            group.len()
        );
        for (i, issue) in group.iter().enumerate() {
            let is_last = i == group.len() - 1;
            let item_connector = if is_last { "└" } else { "├" };
            println!("   {}  {}─ {}", child_prefix, item_connector, issue.path);
        }
    }
    println!();
}

/// 打印 Missing 条目列表（tree 结构，按类型分组）
fn print_missing_table(missing: &[&IntegrityIssue]) {
    println!("  MISSING IN DESTINATION ({}):", missing.len());

    for (idx, &entry_type) in ["file", "dir", "symlink"].iter().enumerate() {
        let group: Vec<_> = missing.iter().filter(|i| i.entry_type == entry_type).collect();
        if group.is_empty() {
            continue;
        }

        // 判断当前类型是否是最后一个非空分组
        let remaining_types = ["file", "dir", "symlink"][idx + 1..]
            .iter()
            .any(|t| missing.iter().any(|i| i.entry_type == *t));
        let group_connector = if remaining_types { "├" } else { "└" };
        let child_prefix = if remaining_types { "│" } else { " " };

        println!(
            "   {}─ [{}] ({})",
            group_connector,
            entry_type.to_uppercase(),
            group.len()
        );
        for (i, issue) in group.iter().enumerate() {
            let is_last = i == group.len() - 1;
            let item_connector = if is_last { "└" } else { "├" };
            println!("   {}  {}─ {}", child_prefix, item_connector, issue.path);
        }
    }
    println!();
}

/// 打印 Mismatch 条目列表（tree 结构，按类型分组，显示 mismatch 详情和修复状态）
fn print_mismatch_table(mismatch: &[&IntegrityIssue], auto_fix: bool) {
    println!("  METADATA/CONTENT MISMATCH ({}):", mismatch.len());

    for (idx, &entry_type) in ["file", "dir", "symlink"].iter().enumerate() {
        let group: Vec<_> = mismatch.iter().filter(|i| i.entry_type == entry_type).collect();
        if group.is_empty() {
            continue;
        }

        let remaining_types = ["file", "dir", "symlink"][idx + 1..]
            .iter()
            .any(|t| mismatch.iter().any(|i| i.entry_type == *t));
        let group_connector = if remaining_types { "├" } else { "└" };
        let child_prefix = if remaining_types { "│" } else { " " };

        if auto_fix {
            let fixed = group
                .iter()
                .filter(|i| matches!(i.fix_status, FixStatus::Fixed))
                .count();
            let unfixed = group.len() - fixed;
            println!(
                "   {}─ [{}] ({}, fixed: {}, unfixed: {})",
                group_connector,
                entry_type.to_uppercase(),
                group.len(),
                fixed,
                unfixed
            );
        } else {
            println!(
                "   {}─ [{}] ({})",
                group_connector,
                entry_type.to_uppercase(),
                group.len()
            );
        }
        for (i, issue) in group.iter().enumerate() {
            let is_last = i == group.len() - 1;
            let item_connector = if is_last { "└" } else { "├" };

            let mut detail = issue.mismatches.join(", ");
            if auto_fix {
                match &issue.fix_status {
                    FixStatus::Fixed => detail.push_str("  [FIXED]"),
                    FixStatus::PartiallyFixed | FixStatus::FixFailed => detail.push_str("  [UNFIXED]"),
                    FixStatus::NotAttempted => {}
                }
            }

            println!("   {}  {}─ {}  ({})", child_prefix, item_connector, issue.path, detail);
        }
    }
    println!();
}
