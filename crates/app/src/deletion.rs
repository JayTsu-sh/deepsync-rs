//! 文件删除模块
//!
//! 该模块提供了删除指定路径下所有文件和目录的功能，支持递归删除并实时显示进度。

mod progress;
pub use data_mover::storage::DeleteTreeCompletion;
#[cfg(any(feature = "remote", test))]
pub(crate) use progress::remove_tree;

use std::time::Duration;
use tokio_util::sync::CancellationToken;

// 外部crate
use data_mover::redact_storage_url;
use indicatif::{ProgressBar, ProgressStyle};
use tracing::info;
use utils::prelude::AppConfig;

use crate::scan::read_policy;
use crate::storage_factory::{StorageRole, open_existing};

// 内部模块
use crate::error::{AppError, Result, StorageError};

/// 删除指定路径下的所有文件和目录，并实时显示进度
pub async fn delete_tree(path: &str, cancel: &CancellationToken) -> Result<DeleteTreeCompletion> {
    // 本地文件名允许空白。URL 和 Windows 路径可能在解析时丢失首尾空白，拒绝歧义输入。
    let trimmed = path.trim();
    let ambiguous_url =
        path.contains("://") && (trimmed != path || path.contains('#') || path.bytes().any(|b| b.is_ascii_control()));
    if trimmed.is_empty() || ambiguous_url || (cfg!(windows) && trimmed != path) {
        return Err(AppError::ConfigError(
            "删除路径为空或包含无法可靠保留的空白、控制字符或 URL 片段".into(),
        ));
    }

    info!("开始删除路径: {}", redact_storage_url(path));

    if cancel.is_cancelled() {
        return Err(StorageError::Cancelled.into());
    }
    let config = AppConfig::fetch()?;
    let storage = open_existing(
        path,
        None,
        StorageRole::Destination,
        read_policy(&config.scan).operation_timeout,
        cancel,
    )
    .await?;

    let pb = ProgressBar::new_spinner();
    pb.set_style(
        ProgressStyle::with_template("{spinner} 删除中: 已删除 {msg} | 耗时 {elapsed_precise}")
            .unwrap_or_else(|_| ProgressStyle::default_spinner()),
    );
    pb.enable_steady_tick(Duration::from_secs(2));

    let concurrency = config.delete.concurrency;
    let result = progress::remove_tree(storage.storage(), None, concurrency, cancel, |counts| {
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

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    use std::fs;
    #[cfg(unix)]
    use tempfile::tempdir;

    #[tokio::test]
    async fn deletion_refuses_empty_or_ambiguous_locations() {
        for input in [
            "",
            "  ",
            " s3://example/test",
            "nfs://example/test ",
            "nfs://example/report#old",
            "hdfs://example/re\tport",
            "hdfs://example/re\nport",
            "hdfs://example/re\rport",
        ] {
            assert!(matches!(
                delete_tree(input, &CancellationToken::new()).await,
                Err(AppError::ConfigError(_))
            ));
        }
    }

    #[tokio::test]
    async fn pre_cancelled_deletion_never_opens_storage() {
        let stop = CancellationToken::new();
        stop.cancel();
        let result = delete_tree("missing", &stop).await;
        assert!(result.is_err_and(|e| e.is_confirmed_cancellation()));
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial_test::serial]
    async fn deletion_preserves_the_exact_local_path() -> Result<()> {
        if AppConfig::fetch().is_err() {
            AppConfig::init(
                Some(include_str!("../../cli/src/resources/default_config.toml")),
                None,
                Default::default(),
            )?;
        }
        let root = tempdir()?;
        let neighbour = root.path().join("report");
        let requested = root.path().join("report ");
        for dir in [&neighbour, &requested] {
            fs::create_dir(dir)?;
            fs::write(dir.join("item"), b"payload")?;
        }
        let receipt = delete_tree(&requested.to_string_lossy(), &CancellationToken::new()).await?;
        assert_eq!(receipt.deleted_entries, 1);
        assert_eq!(fs::read(neighbour.join("item"))?, b"payload");
        assert!(!requested.join("item").exists());
        Ok(())
    }
}
