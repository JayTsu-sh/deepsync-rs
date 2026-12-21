//! 按任务类型清理业务数据与通知。扫描参数重置不经过任务删除流程。
use crate::{
    ClickHouseConfig, ClickHouseDatabase, Result,
    scan::{ScanQueryCancellation, ScanStore},
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Cleanup {
    Scan,
    Sync,
    IntegrityCheck,
}

/// 同一任务的扫描分区和目录表共享查询取消范围。
pub struct TaskData<'a> {
    config: &'a ClickHouseConfig,
    job: &'a str,
    scan: ScanStore,
}

impl<'a> TaskData<'a> {
    pub fn new(config: &'a ClickHouseConfig, job: &'a str) -> Result<Self> {
        Ok(Self {
            config,
            job,
            scan: ScanStore::new(config, job)?,
        })
    }

    pub fn query_cancellation(&self) -> ScanQueryCancellation {
        self.scan.query_cancellation()
    }

    pub async fn clear(&self, scope: Cleanup) -> Result<()> {
        match scope {
            Cleanup::Scan => self.scan.reset_scan().await?,
            Cleanup::Sync | Cleanup::IntegrityCheck => self.scan.await_prior_operations().await?,
        }
        let client = self
            .query_cancellation()
            .data_client(self.config)?
            .with_option("max_table_size_to_drop", "0");
        let catalogue = ClickHouseDatabase::with_client(self.config, self.job, client)?;
        catalogue.clear_task_catalogue(scope == Cleanup::Sync).await
    }
}
