//! 进度、图表和存储分析共用历史报告读取预算。
use task_model::report::ProgressReport;
use tokio::{
    sync::{Semaphore, SemaphorePermit},
    task::spawn_blocking,
};

use crate::domain::progress::TaskProgress;
use crate::error::{Result, WebError};

static READERS: Semaphore = Semaphore::const_new(2);

pub(crate) struct StoredReport {
    progress: TaskProgress,
    permit: SemaphorePermit<'static>,
}

impl StoredReport {
    pub(crate) async fn load(fetch: impl Future<Output = Result<Option<TaskProgress>>>) -> Result<Option<Self>> {
        // 在读取 SQLite 之前限流，避免排队请求各自持有一份大型历史 JSON。
        let permit = READERS.acquire().await.map_err(WebError::ReportAdmission)?;
        Ok(fetch.await?.map(|progress| Self { progress, permit }))
    }

    pub(crate) fn is_final(&self) -> bool {
        self.progress.is_final
    }

    pub(crate) async fn parse(self) -> Result<serde_json::Result<ProgressReport>> {
        // 请求提前断开时，解析线程仍持有许可，直到 JSON 释放。
        spawn_blocking(move || {
            let _permit = self.permit;
            let json = self.progress.report_json;
            serde_json::from_str(&json)
        })
        .await
        .map_err(WebError::ReportWorker)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn queued_reader_waits_before_fetching_json() -> Result<()> {
        let permits = READERS.acquire_many(2).await.map_err(WebError::ReportAdmission)?;
        let read = StoredReport::load(async { Ok(None) });
        tokio::pin!(read);
        tokio::select! {
            biased;
            _ = &mut read => panic!("report fetched without a reader permit"),
            () = std::future::ready(()) => {}
        }
        drop(permits);
        assert!(read.await?.is_none());
        Ok(())
    }
}
