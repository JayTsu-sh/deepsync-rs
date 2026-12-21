use app::{
    deletion::delete_tree,
    error::{AppError, StorageError},
    storage_factory::{StorageRole, create_storage_for_role},
};
use data_mover::model::BackendKind;
use std::time::Duration;
use tempfile::NamedTempFile;
use tokio::{net::TcpListener, time::timeout};
use tokio_util::sync::CancellationToken;
use utils::app_config::AppConfig;

#[tokio::test]
async fn existing_remote_mounts_obey_the_deadline() -> Result<(), Box<dyn std::error::Error>> {
    let config = NamedTempFile::with_suffix(".toml")?;
    std::fs::write(config.path(), "[scan]\noperation_timeout_secs = 1")?;
    AppConfig::init(
        Some(include_str!("../../cli/src/resources/default_config.toml")),
        Some(config.path()),
        Default::default(),
    )?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("s3://fixture:fixture-only@deadline.{}/target", listener.local_addr()?);
    let result = timeout(Duration::from_secs(3), delete_tree(&url, &CancellationToken::new())).await?;
    assert!(
        matches!(result, Err(AppError::StorageError(StorageError::StorageOpenTimeout {
        role: StorageRole::Destination, backend: BackendKind::S3, limit
    })) if limit == Duration::from_secs(1))
    );
    timeout(Duration::from_secs(1), listener.accept()).await??;
    let result = timeout(
        Duration::from_secs(3),
        create_storage_for_role(&url, None, false, StorageRole::Source),
    )
    .await?;
    assert!(
        matches!(result, Err(AppError::StorageError(StorageError::StorageOpenTimeout {
        role: StorageRole::Source, backend: BackendKind::S3, limit
    })) if limit == Duration::from_secs(1))
    );
    Ok(())
}
