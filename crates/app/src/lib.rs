#![recursion_limit = "256"]

//! 产品任务入口。调用方提交扫描或迁移请求，执行、统计和收尾由应用层协调。
//! 共享的任务事实、迁移决策和报告契约见 `task_model`。

// 对外任务用例
#[cfg(windows)]
pub mod ace;
pub mod integrity_check;
pub mod migration;
pub mod rm;
pub mod scan;

// 执行环境与事件交付
pub mod broadcast;
pub mod byte_resume;
pub mod callback;
pub mod config;
pub mod consumer;
pub mod dir_walker;
pub mod error;
mod job_execution;
pub mod storage_factory;
pub mod tar_pack;
pub mod task_stream;

// 单进程迁移的执行及跨用例复用的文件操作
mod copy_dispatch;
mod copy_execution;
mod copy_history;
mod copy_root;
mod file_copy;
mod migration_plan;
mod orchestrator;
pub mod receiver;
pub mod sender;
mod source_cleanup;
mod sync;

/// 公共 API 的 prelude 模块
///
/// 用户可以通过 `use app::prelude::*` 来导入最常用的类型，
/// 简化应用开发过程中的导入语句
pub mod prelude {
    /// `QoS` 带宽解析函数
    pub use data_mover::qos::parse_bandwidth_string;

    /// Windows ACL相关功能（仅Windows平台可用）
    #[cfg(windows)]
    pub use crate::ace::{copy_aces, list_security_info};
    /// 配置类型
    pub use crate::config::{ConsumerConfig, ScanConfig, SyncJobConfig};
    /// 消费者相关类型
    pub use crate::consumer::{Consumer, ConsumerManager, DatabaseConsumer, StatisticConsumer};
    /// 错误处理类型
    pub use crate::error::{AppError, Result};
    /// 完整性检查
    pub use crate::integrity_check::integrity_check;
    /// 文件复制功能
    pub use crate::migration::sync;
    /// 文件删除功能
    pub use crate::rm::rm;
    /// 文件扫描功能
    pub use crate::scan::{ScanRequest, ScanType, scan};
}

#[cfg(test)]
#[path = "../../../tests/support/observed.rs"]
mod observed_fixtures;

#[cfg(test)]
mod storage_tests;

#[cfg(test)]
#[path = "../../../tests/support/migration.rs"]
mod migration_fixtures;
