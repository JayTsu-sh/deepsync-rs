//! 任务事件消费。管理器协调事实写入、累计统计和通知的生命周期。
pub(crate) mod batch;
pub(crate) mod database;
mod manager;
mod migration_reporting;
pub(crate) mod observed;
mod purge_reporting;
pub(crate) mod stats;

pub(crate) use database::DatabaseConsumer;
pub(crate) use manager::ConsumerManager;
pub(crate) use stats::task::TaskStatistics;
