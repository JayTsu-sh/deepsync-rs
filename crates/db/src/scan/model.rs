//! 扫描持久化与恢复契约，独立于单机和集群布局。
use super::ExtensionSummary;
use crate::{DatabaseError, Result};
use serde::{Deserialize, Serialize};

pub const RUNNING: u8 = 0;
pub const FINALIZING: u8 = 1;
pub const COMPLETED: u8 = 2;
pub const ABANDONED: u8 = 3;
/// 恢复或放弃前暂停发布，直到已到达数据库的旧请求退出。
pub const RECOVERING: u8 = 4;

#[derive(Clone, Copy, Debug)]
pub enum ScanRecovery {
    Resume,
    Restart,
}

/// 从同一次 manifest 回读确定新轮次的版本起点与事件时间。
#[derive(Debug)]
pub struct ScanGenerationStart {
    pub generation: u8,
    pub previous_version: u64,
    pub event_time: i64,
}

impl ScanGenerationStart {
    pub(super) fn from_manifest(generation: u8, previous: Option<ScanResumeState>, now: i64) -> Result<Self> {
        // 即使时钟回拨或没有变更事件，新轮次也必须严格晚于上一轮。
        let (previous_version, last) = previous.map_or((0, 0), |state| (state.version, state.event_time));
        let next = last
            .checked_add(1)
            .ok_or_else(|| DatabaseError::ConversionError("Scan epoch overflow".into()))?;
        Ok(Self {
            generation,
            previous_version,
            event_time: now.max(next),
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, clickhouse::Row)]
pub struct ScanResumeState {
    pub id: u8,
    pub schema_version: u8,
    pub version: u64,
    pub request_key: String,
    pub generation: u8,
    pub incremental: bool,
    pub phase: u8,
    /// 本轮幂等事件日志的时间戳下界，不包含边界。
    pub event_time: i64,
    /// 新轮次读取的 Unix 秒。事件时刻可能被历史事件抬高，不能用于计算文件年龄。
    pub filter_time_anchor: i64,
    pub observed_entries: u64,
    pub checkpoint: Vec<u8>,
    pub statistics: String,
    #[serde(default)]
    pub baseline_snapshot: String,
    #[serde(default)]
    pub checkpoint_snapshot: String,
}

impl ScanResumeState {
    pub const SCHEMA_VERSION: u8 = 2;

    pub(crate) fn validate_envelope(&self) -> Result<()> {
        if self.schema_version != Self::SCHEMA_VERSION || self.id != 1 || self.generation > 1 || self.phase > RECOVERING
        {
            return Err(DatabaseError::ConversionError(
                "Unsupported or invalid scan resume state".into(),
            ));
        }
        if self.event_time < 0 || !(0..=self.event_time / 1_000_000_000).contains(&self.filter_time_anchor) {
            return Err(DatabaseError::ConversionError(
                "Invalid scan filter time anchor or event time".into(),
            ));
        }
        Ok(())
    }

    pub fn validate(&self, request_key: &str) -> Result<()> {
        self.validate_envelope()?;
        if self.request_key != request_key {
            return Err(DatabaseError::ConfigError(
                "Scan resume source/options differ from the saved scan; use the original source/options, reset this job's scan records, or choose a new job id".into(),
            ));
        }
        Ok(())
    }

    /// 恢复和回查都要求轮次身份与代次同时匹配。
    pub(crate) fn matches_commit(&self, generation: u8, epoch: i64) -> Result<bool> {
        self.validate_envelope()?;
        if epoch == self.event_time && self.needs_commit_reconciliation() && generation == self.generation {
            return Ok(true);
        }
        if epoch >= self.event_time || generation != 1 - self.generation {
            return Err(DatabaseError::TransactionError(
                "Saved scan round conflicts with the committed generation".into(),
            ));
        }
        Ok(false)
    }

    pub fn advance(&mut self) -> Result<()> {
        self.version = self
            .version
            .checked_add(1)
            .ok_or_else(|| DatabaseError::ConversionError("Scan resume version overflow".into()))?;
        Ok(())
    }

    pub const fn is_active_phase(phase: u8) -> bool {
        matches!(phase, RUNNING | FINALIZING | RECOVERING)
    }

    pub const fn active(&self) -> bool {
        Self::is_active_phase(self.phase)
    }

    pub const fn needs_commit_reconciliation(&self) -> bool {
        matches!(self.phase, FINALIZING | RECOVERING)
    }
}

#[derive(Debug, Deserialize, PartialEq, Eq, clickhouse::Row)]
pub struct ScanResumeSummary {
    pub dirs: u64,
    pub dir_bytes: i64,
    pub files: u64,
    pub file_bytes: i64,
    pub links: u64,
    pub link_bytes: i64,
    pub total_depth: i64,
    pub max_depth: u64,
    pub total_name_length: i64,
    pub max_name_length: u64,
}
#[derive(Debug, Deserialize, PartialEq, Eq, clickhouse::Row)]
pub struct ScanEventSummary {
    pub operation_type: String,
    pub is_dir: bool,
    pub is_symlink: bool,
    pub is_regular_file: bool,
    pub entries: u64,
    pub bytes: i64,
}

impl ScanEventSummary {
    /// 扫描批次直接确认的修改。候选、最终化决定和未知类型均不能作为只读完成的依据。
    pub fn is_direct_change(&self) -> bool {
        matches!(
            self.operation_type.as_str(),
            "data_changed" | "metadata_changed" | "both_changed" | "directory_marker_removed"
        )
    }
}

pub type ScanEventStatistics = Vec<ScanEventSummary>;

pub struct ScanResumeStatistics {
    pub summary: ScanResumeSummary,
    pub extensions: ExtensionSummary,
    pub ages: Vec<(u8, i64, u64)>,
    pub sizes: Vec<(u8, i64, u64)>,
    pub events: ScanEventStatistics,
}
