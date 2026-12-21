//! 统计信息子模块
//!
//! 职责拆分：
//! - `accumulator` — 累计统计（FullStats / IncrementalStats / StatsKind）
//! - `projection` 生成 `task_model::report` 中定义的可序列化结果
//! - `progress_bar` — 按刷新周期读取统计快照并展示终端进度
//! - `consumer` — StatisticConsumer（聚合以上模块 + HTTP 回调）

pub mod accumulator;
pub(crate) mod callback_state;
pub mod consumer;
pub(crate) mod delivery;
pub mod diagnostics;
mod direct_spool;
pub(crate) mod journal;
pub mod progress_bar;
mod projection;
pub(crate) mod recovery_progress;
pub(super) mod task;
mod terminal;

#[cfg(test)]
mod entry_count_tests;
mod extensions;

// 重新导出：上层只需 `use crate::consumer::stats::*` 即可拿到常用类型
#[cfg(test)]
pub use accumulator::FullStats;
#[cfg(any(feature = "remote", test))]
pub use accumulator::IncrementalStats;
pub use accumulator::{FileSizeRange, StatsKind, TimeRange};
pub use consumer::StatisticConsumer;
pub use progress_bar::{DirectoryMetadataProgressBar, ProgressBar};
#[cfg(test)]
pub(crate) use task_model::report::{ProgressDetail, ProgressReport};
pub(crate) use terminal::fmt_pct;
#[cfg(feature = "remote")]
pub(crate) use terminal::format_bytes;
