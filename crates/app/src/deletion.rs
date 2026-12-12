//! 文件删除模块
//!
//! 该模块提供了删除指定路径下所有文件和目录的功能，支持递归删除并实时显示进度。

mod progress;
pub use data_mover::storage::DeleteTreeCompletion;
#[cfg(any(feature = "remote", test))]
pub(crate) use progress::remove_tree;

use std::time::Duration;

// 外部crate
use data_mover::redact_storage_url;
use indicatif::{ProgressBar, ProgressStyle};
use tracing::info;
use utils::prelude::AppConfig;

use crate::storage_factory::{StorageRole, create_storage_for_role};

// 内部模块
use crate::error::Result;

/// 删除指定路径下的所有文件和目录，并实时显示进度
pub async fn delete_tree(path: &str) -> Result<DeleteTreeCompletion> {
    let path = path.trim();

    info!("开始删除路径: {}", redact_storage_url(path));

    let storage = create_storage_for_role(path, None, false, StorageRole::Destination).await?;

    let pb = ProgressBar::new_spinner();
    pb.set_style(
        ProgressStyle::with_template("{spinner} 删除中: 已删除 {msg} | 耗时 {elapsed_precise}")
            .unwrap_or_else(|_| ProgressStyle::default_spinner()),
    );
    pb.enable_steady_tick(Duration::from_secs(2));

    let concurrency = AppConfig::fetch()?.delete.concurrency;
    let result = progress::remove_tree(storage.storage(), None, concurrency, |counts| {
        pb.set_message(format!(
            "{} 文件, {} 目录, {} 失败",
            counts.deleted_entries, counts.deleted_directories, counts.entry_failures
        ));
    })
    .await;
    match result {
        Ok(receipt) => {
            pb.finish_with_message(format!(
                "完成! 共删除 {} 文件, {} 目录",
                receipt.deleted_entries, receipt.deleted_directories
            ));
            info!("成功删除路径: {}", redact_storage_url(path));
            Ok(receipt)
        }
        Err(error) => {
            pb.abandon_with_message(format!("删除失败，已确认 {}", pb.message()));
            Err(error.into())
        }
    }
}
