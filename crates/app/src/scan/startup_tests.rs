//! 扫描、复制和清理共享同一作业身份，即使进入了不同的工作目录。
use super::*;
use crate::clear_task;
use crate::job_execution::JobLease;
use db::cleanup::Cleanup;
use std::{env, process::Command};
use tokio::{sync::mpsc, task::yield_now, time::timeout};
use utils::app_config::ClickHouseMode;
use uuid::Uuid;

const DEFAULTS: &str = include_str!("../../../cli/src/resources/default_config.toml");
type TestResult = std::result::Result<(), Box<dyn std::error::Error>>;

#[tokio::test]
async fn cleanup_cannot_clear_a_running_job_from_another_directory() -> TestResult {
    const CHILD: &str = "TS_SCAN_LEASE_CHILD";
    let mut database = AppConfig::load(Some(DEFAULTS), None)?.database;
    database.enabled = true;
    database.clickhouse.dsn = "http://127.0.0.1:1".into();
    if let Ok(id) = env::var(CHILD) {
        let result = clear_task(&utils::sanitize_job_id(&id), "web", &database, Cleanup::Scan).await;
        assert!(matches!(result, Err(AppError::JobExecutionBusy { .. })));
        assert!(!std::path::Path::new("web").exists());
        let _other = JobLease::acquire(Some(&database.clickhouse), &format!("{id}_other"), "other")?;
        return Ok(());
    }
    let root = tempfile::tempdir()?;
    let id = Uuid::new_v4().to_string();
    let first = root.path().join("cli");
    let _active = JobLease::acquire(Some(&database.clickhouse), &id, &first.to_string_lossy())?;
    let status = Command::new(env::current_exe()?)
        .current_dir(root.path())
        .env(CHILD, id)
        .arg("cleanup_cannot_clear_a_running_job_from_another_directory")
        .status()?;
    assert!(status.success());
    assert!(root.path().join("other/job.lock").is_file());
    Ok(())
}

#[tokio::test]
#[ignore = "requires isolated notification_cluster on loopback and TS_SCAN_STARTUP_ROOT"]
async fn real_scan_cancellation_during_reset_ack_keeps_lease_and_prevents_plan() -> TestResult {
    let source = env::var("TS_SCAN_STARTUP_ROOT")?;
    AppConfig::init(Some(DEFAULTS), None, Default::default())?;
    for mode in [ClickHouseMode::Single, ClickHouseMode::Cluster] {
        let mut config = AppConfig::fetch()?;
        config.database.enabled = true;
        let ch = &mut config.database.clickhouse;
        ch.dsn = "http://127.0.0.1:8123".into();
        ch.mode = mode;
        ch.cluster = (mode == ClickHouseMode::Cluster).then(|| "notification_cluster".into());
        let ch = &config.database.clickhouse;
        let root = tempfile::tempdir()?;
        let job_dir = root.path().join("web");
        let other_dir = root.path().join("cli");
        let id = format!("ack_{}", Uuid::new_v4().simple());
        let (updates, mut receive) = mpsc::channel(1);
        let cancel = CancellationToken::new();
        let job_dir = job_dir.to_string_lossy();
        let mut pending = request(&id, &job_dir, &source);
        pending.startup = Some(ScanStartup { reset: true, updates });
        pending.cancel = cancel.clone();
        let confirm = async {
            let update = receive.recv().await.ok_or("reset not received")?;
            assert_eq!(update.step, ScanStep::ResetCleared);
            cancel.cancel();
            yield_now().await;
            let second = JobLease::acquire(Some(ch), &id, &other_dir.to_string_lossy());
            assert!(matches!(second, Err(AppError::JobExecutionBusy { .. })));
            assert!(update.confirm.send(Ok(())).is_ok());
            assert!(receive.recv().await.is_none());
            TestResult::Ok(())
        };
        let (result, ack) = timeout(Duration::from_secs(45), async {
            tokio::join!(Box::pin(scan(pending, config.clone())), confirm)
        })
        .await?;
        assert!(matches!(result, Err(AppError::ObservationScanCancelled)), "{result:?}");
        ack?;
        // Web 先收到重试请求。另一目录先完成全量提交，原请求必须选增量。
        let (updates, mut receive) = mpsc::channel(1);
        let mut retry = request(&id, &job_dir, &source);
        retry.startup = Some(ScanStartup { reset: false, updates });
        let pending = Box::pin(scan(retry, config.clone()));
        let other_dir = other_dir.to_string_lossy();
        Box::pin(scan(request(&id, &other_dir, &source), config.clone())).await?;
        let confirm = async {
            let update = receive.recv().await.ok_or("missing plan")?;
            assert_eq!(update.step, ScanStep::Plan(ScanType::Incremental));
            assert!(matches!(
                JobLease::acquire(Some(ch), &id, &other_dir),
                Err(AppError::JobExecutionBusy { .. })
            ));
            assert!(update.confirm.send(Ok(())).is_ok());
            TestResult::Ok(())
        };
        let (result, ack) = tokio::join!(pending, confirm);
        result?;
        ack?;
        let _cleanup = clear_task(&id, &job_dir, &config.database, Cleanup::Scan).await?;
    }
    Ok(())
}

fn request<'a>(job_id: &'a str, job_dir: &'a str, path: &'a str) -> ScanRequest<'a> {
    ScanRequest {
        startup: None,
        resume: false,
        job_id,
        job_dir,
        path,
        depth: 0,
        include: &None,
        exclude: &None,
        command: "scan startup".into(),
        cancel: CancellationToken::new(),
        callback_url: None,
        concurrency: Some(2),
    }
}

#[tokio::test]
async fn cancellation_waits_for_reset_receipt_and_preserves_write_failure() -> TestResult {
    use super::cancellation::ScanCancellation;
    use std::io;

    for failure in [false, true] {
        let (updates, mut receive) = mpsc::channel(1);
        let startup = ScanStartup { reset: true, updates };
        let cancel = ScanCancellation::new(CancellationToken::new());
        let publish = startup.publish(ScanStep::ResetCleared, &cancel);
        tokio::pin!(publish);
        let update = tokio::select! {
            update = receive.recv() => update.ok_or("missing reset")?,
            result = &mut publish => panic!("reset returned without a receipt: {result:?}"),
        };
        cancel.cancel();
        tokio::select! {
            biased;
            result = &mut publish => panic!("cancel dropped an outstanding receipt: {result:?}"),
            () = yield_now() => {}
        }
        if failure {
            let error = AppError::ScanStartupWrite(Box::new(io::Error::other("write failed")));
            assert!(update.confirm.send(Err(error)).is_ok());
            assert!(matches!(publish.await, Err(AppError::ScanStartupWrite(_))));
        } else {
            assert!(update.confirm.send(Ok(())).is_ok());
            assert!(matches!(publish.await, Err(AppError::ObservationScanCancelled)));
        }
    }
    Ok(())
}
