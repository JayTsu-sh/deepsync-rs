//! 初始化取消覆盖配额等待、连接和退避；连接异常由原有客户端和共享作用域分类。

use std::{env, error::Error, fs, path::Path, result::Result as StdResult, time::Duration};

use tokio::{
    sync::Semaphore,
    task::yield_now,
    time::{Instant, sleep, timeout},
};
use tokio_util::sync::CancellationToken;

use super::storage::{MountOptions, create_storage_pair_with_retry};
use crate::error::{AppError, StorageError};

type TestResult = StdResult<(), Box<dyn Error>>;

#[tokio::test]
async fn initialization_waiting_for_a_mount_slot_is_cancellable() -> TestResult {
    let root = tempfile::tempdir()?;
    fs::write(root.path().join("file"), b"retained source")?;
    let destination = root.path().join("never-created");
    let source_name = root.path().to_string_lossy();
    let destination_name = destination.to_string_lossy();
    let semaphore = Semaphore::new(0);
    let token = CancellationToken::new();
    let operation = create_storage_pair_with_retry(
        &semaphore,
        &source_name,
        &destination_name,
        MountOptions {
            block_size: None,
            source_timeout: Duration::from_secs(10),
        },
        "cancelled slot",
        Some(&token),
    );
    let trigger = async {
        yield_now().await;
        token.cancel();
    };
    let (result, ()) = timeout(Duration::from_millis(500), async { tokio::join!(operation, trigger) }).await?;
    assert!(matches!(result, Err(AppError::StorageError(StorageError::Cancelled))));
    assert!(!destination.exists());
    assert_eq!(fs::read(root.path().join("file"))?, b"retained source");
    Ok(())
}

#[tokio::test]
async fn unsuccessful_initialization_can_stop_before_exhausting_its_retry_waits() -> TestResult {
    let root = tempfile::tempdir()?;
    let source = root.path().join("missing-source");
    let destination = root.path().join("never-created");
    let semaphore = Semaphore::new(1);
    let token = CancellationToken::new();
    let source_name = source.to_string_lossy();
    let destination_name = destination.to_string_lossy();
    let operation = create_storage_pair_with_retry(
        &semaphore,
        &source_name,
        &destination_name,
        MountOptions {
            block_size: None,
            source_timeout: Duration::from_secs(10),
        },
        "cancelled initialization",
        Some(&token),
    );
    let trigger = async {
        sleep(Duration::from_millis(25)).await;
        token.cancel();
    };
    let (result, ()) = timeout(Duration::from_millis(500), async { tokio::join!(operation, trigger) }).await?;
    assert!(matches!(result, Err(AppError::StorageError(StorageError::Cancelled))));
    assert!(!source.exists());
    assert!(!destination.exists());
    assert_eq!(semaphore.available_permits(), 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires run-copy-worker-cancellation-local.py owned RustFS fixture"]
async fn real_storage_initialization_observes_cancellation_without_source_or_object_mutation() -> TestResult {
    let source = env::var("LAB_WORKER_SOURCE_ROOT")?;
    let destination = env::var("LAB_WORKER_TARGET_URL")?;
    let seen = env::var("LAB_WORKER_REQUEST_SEEN")?;
    let fault = env::var("LAB_WORKER_FAULT")?;
    let semaphore = Semaphore::new(1);
    let token = CancellationToken::new();
    let operation = create_storage_pair_with_retry(
        &semaphore,
        &source,
        &destination,
        MountOptions {
            block_size: None,
            source_timeout: Duration::from_secs(10),
        },
        "real S3 initialization",
        Some(&token),
    );
    let trigger = async {
        if fault == "cancel" {
            while !Path::new(&seen).exists() {
                sleep(Duration::from_millis(5)).await;
            }
            sleep(Duration::from_millis(250)).await;
            let sent = Instant::now();
            token.cancel();
            Some(sent)
        } else {
            None
        }
    };
    let started = Instant::now();
    let (result, sent) = timeout(Duration::from_secs(10), async { tokio::join!(operation, trigger) }).await?;
    println!(
        "real storage initialization fault={fault} elapsed_ms={} cancelled={}",
        started.elapsed().as_millis(),
        token.is_cancelled()
    );
    match fault.as_str() {
        "normal" => {
            result?;
        }
        "cancel" => {
            assert!(matches!(result, Err(AppError::StorageError(StorageError::Cancelled))));
            assert!(sent.ok_or("cancellation not sent")?.elapsed() < Duration::from_secs(1));
        }
        _ => return Err("unknown initialization fault".into()),
    }
    assert_eq!(semaphore.available_permits(), 1);
    assert_eq!(fs::read(Path::new(&source).join("file"))?, b"retained source");
    Ok(())
}

#[tokio::test]
async fn consumer_startup_failure_waits_for_enumeration_to_stop() -> TestResult {
    use super::pipeline::CopyConsumers;
    use crate::{
        config::{JobType, initialize_consumer_config},
        consumer::ConsumerManager,
        scan::source::WalkDirAsyncIterator,
    };
    use std::sync::{Arc, Mutex};
    use tokio::sync::oneshot;
    use utils::app_config::AppConfig;

    let mut app = AppConfig::load(
        Some(include_str!("../../../../cli/src/resources/default_config.toml")),
        None,
    )?;
    app.database.enabled = false;
    for (kind, failed) in [
        (JobType::Copy, false),
        (JobType::IncrementalCopy, false),
        (JobType::Copy, true),
        (JobType::IncrementalCopy, true),
    ] {
        let mut config = initialize_consumer_config("startup", "", kind, String::new(), &app, None)?;
        let mut manager = ConsumerManager::statistics_only(&config)?;
        // 已请求持久化，但本次准入没有可用的数据库句柄。
        config.db_config.enabled = true;
        let (sender, receiver) = async_channel::bounded(1);
        let parent = CancellationToken::new();
        let cancel = parent.child_token();
        let (finished, mut stopped) = oneshot::channel();
        let error = Arc::new(Mutex::new(None));
        let terminal = error.clone();
        let producer = tokio::spawn(async move {
            sender.closed().await;
            yield_now().await;
            if failed {
                *terminal.lock().unwrap_or_else(std::sync::PoisonError::into_inner) =
                    Some(StorageError::FileNotFound("selected".into()));
            }
            let _ = finished.send(());
        });
        let source = WalkDirAsyncIterator::new(receiver)
            .with_error(error)
            .with_producer(producer, cancel);
        let result = timeout(
            Duration::from_secs(1),
            CopyConsumers::begin(&mut manager, &config, None, Some(&source)),
        )
        .await?;
        if failed {
            assert!(
                matches!(result, Err(AppError::CopyStartupAndTraversalFailed {source, startup})
                if matches!(*startup, AppError::ConfigError(_))
                   && matches!(*source, AppError::StorageError(StorageError::FileNotFound(_))))
            );
        } else {
            assert!(matches!(result, Err(AppError::ConfigError(_))));
        }
        assert!(
            stopped.try_recv().is_ok(),
            "enumeration outlived failed consumer startup"
        );
        assert!(!parent.is_cancelled());
    }
    Ok(())
}

#[tokio::test]
async fn silent_source_mount_releases_the_slot_without_creating_the_destination() -> TestResult {
    use crate::storage_factory::StorageRole;
    use data_mover::model::BackendKind;
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("s3://fixture:fixture-only@deadline.{}/source", listener.local_addr()?);
    let root = tempfile::tempdir()?;
    let target = root.path().join("never-created");
    let semaphore = Semaphore::new(1);
    let token = CancellationToken::new();
    let limit = Duration::from_millis(500);
    let target_name = target.to_string_lossy();
    let mount = create_storage_pair_with_retry(
        &semaphore,
        &url,
        &target_name,
        MountOptions {
            block_size: None,
            source_timeout: limit,
        },
        "silent",
        Some(&token),
    );
    let result = timeout(Duration::from_secs(2), mount).await?;
    assert!(
        matches!(result, Err(AppError::StorageError(StorageError::StorageOpenTimeout {
        role: StorageRole::Source, backend: BackendKind::S3, limit: actual
    })) if actual == limit)
    );
    timeout(Duration::from_secs(1), listener.accept()).await??;
    assert!(!target.exists());
    assert_eq!(semaphore.available_permits(), 1);
    Ok(())
}

#[tokio::test]
async fn cancellation_interrupts_a_connected_source_and_the_next_mount_can_create_a_target() -> TestResult {
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("s3://fixture:fixture-only@deadline.{}/source", listener.local_addr()?);
    let root = tempfile::tempdir()?;
    let source = root.path().join("source");
    fs::create_dir(&source)?;
    let target = root.path().join("target");
    let target_name = target.to_string_lossy();
    let semaphore = Semaphore::new(1);
    let token = CancellationToken::new();
    let options = MountOptions {
        block_size: None,
        source_timeout: Duration::from_secs(30),
    };
    let mount = create_storage_pair_with_retry(&semaphore, &url, &target_name, options, "cancel", Some(&token));
    tokio::pin!(mount);
    let (_socket, _) = tokio::select! {
        accepted = timeout(Duration::from_secs(3), listener.accept()) => accepted??,
        _ = &mut mount => return Err("mount finished before connecting".into()),
    };
    token.cancel();
    let result = timeout(Duration::from_millis(500), mount).await?;
    assert!(matches!(result, Err(AppError::StorageError(StorageError::Cancelled))));
    assert!(!target.exists());
    assert_eq!(semaphore.available_permits(), 1);
    create_storage_pair_with_retry(
        &semaphore,
        &source.to_string_lossy(),
        &target_name,
        options,
        "ready",
        None,
    )
    .await?;
    assert!(target.is_dir());
    Ok(())
}
