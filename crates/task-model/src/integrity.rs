//! 逐项校验结论和整次校验的分类统计。
use serde::{Deserialize, Serialize};

/// Auto-fix 结果
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FixStatus {
    /// `auto_fix` 关闭，未尝试修复
    NotAttempted,
    /// 修复成功，无遗留问题
    Fixed,
    /// 元数据已修，但内容（size/hash）仍不匹配
    PartiallyFixed,
    /// `set_metadata` 调用失败
    FixFailed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntegrityOutcome {
    Passed,
    Missing,
    Mismatch(FixStatus),
    Unverified,
    Skipped,
}

/// 修复数是发现差异的子集。跳过项未执行比较，单独记录。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct IntegritySummary {
    pub passed: usize,
    pub missing: usize,
    pub mismatched: usize,
    pub unverified: usize,
    pub skipped: usize,
    pub fixed: usize,
    pub partially_fixed: usize,
    pub fix_failed: usize,
}

impl IntegritySummary {
    pub fn checked(&self) -> usize {
        self.passed + self.missing + self.mismatched + self.unverified
    }

    pub fn record(&mut self, outcome: IntegrityOutcome) {
        match outcome {
            IntegrityOutcome::Passed => self.passed += 1,
            IntegrityOutcome::Missing => self.missing += 1,
            IntegrityOutcome::Unverified => self.unverified += 1,
            IntegrityOutcome::Skipped => self.skipped += 1,
            IntegrityOutcome::Mismatch(status) => {
                self.mismatched += 1;
                match status {
                    FixStatus::NotAttempted => {}
                    FixStatus::Fixed => self.fixed += 1,
                    FixStatus::PartiallyFixed => self.partially_fixed += 1,
                    FixStatus::FixFailed => self.fix_failed += 1,
                }
            }
        }
    }
}
