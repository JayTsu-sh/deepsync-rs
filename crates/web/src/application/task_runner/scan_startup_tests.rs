//! 用独占 `ClickHouse` 和文件 `SQLite` 观察真实执行历史，不检查工作线程内部状态。
use chrono::Utc;
use std::{env, path::Path, time::Duration};
use tokio::sync::oneshot;

use super::WebError;
use axum::{body::to_bytes, http::StatusCode, response::IntoResponse};
use reqwest::Client;
use sqlx::{SqlitePool, sqlite::SqlitePoolOptions};
use tokio::time::{sleep, timeout};
use utils::app_config::AppConfig;
use uuid::Uuid;

use crate::api::state::AppState;
use crate::application::{endpoint_service::CreateEndpointRequest, task_service::CreateTaskRequest};
use crate::domain::repository::DatabaseLocation;
use crate::domain::{
    endpoint::{EndpointConfig, EndpointType},
    execution::{ExecutionType, TaskExecution},
    task::{TaskConfig, TaskEdit, TaskStatus, TaskType},
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn init_config() -> TestResult {
    static INIT: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _guard = INIT.lock().map_err(|_| "测试配置初始化锁已中毒")?;
    if AppConfig::fetch().is_err() {
        AppConfig::init(
            Some(include_str!("../../../../cli/src/resources/default_config.toml")),
            None,
            Default::default(),
        )?;
    }
    Ok(())
}

async fn run(app: &AppState, id: &str) -> TestResult<TaskExecution> {
    let execution = app.task_service.start_task(id).await?;
    timeout(Duration::from_secs(75), async {
        loop {
            let current = app.task_service.get_execution(&execution).await?;
            if current.status != TaskStatus::Running {
                return Ok(current);
            }
            sleep(Duration::from_millis(30)).await;
        }
    })
    .await?
}

async fn fixture(pool: &SqlitePool, mode: &str, root: &Path) -> TestResult<(AppState, String)> {
    sqlx::raw_sql(include_str!("../../migrations/001_init.sql"))
        .execute(pool)
        .await?;
    for (key, value) in [
        ("clickhouse_host", "127.0.0.1"),
        ("clickhouse_mode", mode),
        (
            "clickhouse_cluster",
            if mode == "cluster" { "notification_cluster" } else { "" },
        ),
    ] {
        sqlx::query("INSERT INTO system_config (key,value_json) VALUES (?,?)")
            .bind(key)
            .bind(serde_json::to_string(value)?)
            .execute(pool)
            .await?;
    }
    let app = AppState::new(pool.clone());
    let ep = app
        .endpoint_service
        .create_endpoint(CreateEndpointRequest {
            name: "source".into(),
            endpoint_type: EndpointType::Local,
            config: EndpointConfig::Local {
                path: root.to_string_lossy().into_owned(),
            },
        })
        .await?;
    let task = app
        .task_service
        .create_task(CreateTaskRequest {
            name: "scan".into(),
            task_type: TaskType::Scan,
            source_endpoint_id: ep.id,
            source_path_id: None,
            dest_endpoint_id: None,
            dest_path_id: None,
            config: TaskConfig {
                concurrency: Some(2),
                ..Default::default()
            },
        })
        .await?;
    Ok((app, task.id))
}

#[tokio::test]
async fn late_cancel_keeps_the_worker_outcome_in_both_records() -> TestResult {
    use super::{AppError, CancellationToken, ExecutionRepository, StorageError, finish_task};
    use crate::infrastructure::execution_repo::SqliteExecutionRepo;
    use db::DatabaseError;

    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    let (app, id) = fixture(&pool, "single", &env::current_dir()?).await?;
    let repo = SqliteExecutionRepo::new(pool);
    for (result, expected) in [
        (Ok(()), TaskStatus::Completed),
        (Err(AppError::from(DatabaseError::ScanCancelled)), TaskStatus::Cancelled),
        (
            Err(DatabaseError::CopyGenerationCommitUnconfirmed.into()),
            TaskStatus::Failed,
        ),
        (
            Err(AppError::ScanStorageAndDatabaseFailure {
                source: Box::new(StorageError::FileNotFound("source-file".into())),
                database: Box::new(DatabaseError::ClusterProbeIncomplete),
            }),
            TaskStatus::Failed,
        ),
    ] {
        let task = app.task_service.get_task(&id).await?;
        let entry = TaskExecution::start(&task, Some(ExecutionType::Full));
        repo.start(
            &entry,
            &DatabaseLocation("fixture".into()),
            app.endpoint_service
                .get_endpoint(&task.source_endpoint_id)
                .await?
                .updated_at,
            None,
        )
        .await?;
        let result = result.map_err(WebError::from);
        let cancel = CancellationToken::new();
        cancel.cancel();
        finish_task(&repo, &id, &entry.id, &result, &cancel).await;
        let task = app.task_service.get_task(&id).await?;
        let saved = app.task_service.get_execution(&entry.id).await?;
        assert_eq!(task.status, expected, "{result:?}");
        assert_eq!(saved.status, expected);
        assert_eq!(saved.error_message, task.error_message);
        if expected == TaskStatus::Failed {
            assert_eq!(saved.error_message, result.err().map(|error| error.to_string()));
        } else {
            assert!(saved.error_message.is_none());
        }
    }
    Ok(())
}

#[tokio::test]
async fn unstarted_task_deletion_needs_no_database_connection() -> TestResult {
    init_config()?;
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    let (app, id) = fixture(&pool, "single", &env::current_dir()?).await?;
    sqlx::query("DELETE FROM system_config").execute(&pool).await?;
    assert_start_failure(
        app.task_service.start_task(&id).await,
        StatusCode::BAD_REQUEST,
        "ClickHouse",
    )
    .await?;
    assert!(app.task_service.get_executions(&id).await?.is_empty());
    app.task_service.delete_task(&id).await?;
    assert!(app.task_service.get_task(&id).await.is_err());
    Ok(())
}

#[tokio::test]
#[ignore = "requires isolated notification_cluster and TS_WEB_DB_PREFIX_history_{single,cluster} on TS_WEB_PORT and TS_SCAN_STARTUP_ROOT in a disposable working directory"]
async fn real_scan_history_follows_the_locked_generation_and_reset_acknowledgement() -> TestResult {
    let root = env::var("TS_SCAN_STARTUP_ROOT")?;
    init_config()?;
    for mode in ["single", "cluster"] {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect(&format!("sqlite://{}.sqlite?mode=rwc", Uuid::new_v4()))
            .await?;
        let (app, id) = fixture(&pool, mode, Path::new(&root)).await?;
        let port = env::var("TS_WEB_PORT")?.parse::<u16>()?;
        let database = format!("{}_history_{mode}", env::var("TS_WEB_DB_PREFIX")?);
        sqlx::query("INSERT INTO system_config(key,value_json) VALUES ('clickhouse_port',?),('clickhouse_database',?)")
            .bind(port.to_string())
            .bind(serde_json::to_string(&database)?)
            .execute(&pool)
            .await?;
        for expected in [ExecutionType::Full, ExecutionType::Incremental] {
            let entry = run(&app, &id).await?;
            assert_eq!(entry.status, TaskStatus::Completed, "{mode} {:?}", entry.error_message);
            assert_eq!(entry.execution_type, Some(expected));
        }
        let task = app.task_service.get_task(&id).await?;
        app.task_service
            .update_task(
                &id,
                TaskEdit {
                    name: None,
                    source_endpoint_id: None,
                    source_path_id: None,
                    config: Some(TaskConfig {
                        depth: 1,
                        ..task.config
                    }),
                },
            )
            .await?;
        // 数据库位置改变时不创建执行，也不清表。
        sqlx::query("UPDATE system_config SET value_json='1' WHERE key='clickhouse_port'")
            .execute(&pool)
            .await?;
        assert!(app.task_service.start_task(&id).await.is_err());
        assert!(app.task_service.get_task(&id).await?.needs_scan_reset());
        assert!(app.task_service.delete_task(&id).await.is_err());
        assert_eq!(app.task_service.get_executions(&id).await?.len(), 2);
        sqlx::query("UPDATE system_config SET value_json=? WHERE key='clickhouse_port'")
            .bind(port.to_string())
            .execute(&pool)
            .await?;

        sqlx::query("CREATE TRIGGER reject_reset BEFORE UPDATE OF config_json ON migration_tasks BEGIN SELECT RAISE(ABORT,'reset refused'); END").execute(&pool).await?;
        let failed = run(&app, &id).await?;
        assert_eq!(failed.status, TaskStatus::Failed);
        assert!(
            failed
                .error_message
                .as_deref()
                .is_some_and(|e| e.contains("reset refused"))
        );
        assert!(app.task_service.get_task(&id).await?.needs_scan_reset());
        assert_eq!(failed.execution_type, None);
        sqlx::query("DROP TRIGGER reject_reset").execute(&pool).await?;
        sqlx::query("CREATE TRIGGER reject_plan BEFORE UPDATE OF execution_type ON task_executions BEGIN SELECT RAISE(ABORT,'plan refused'); END").execute(&pool).await?;
        let unplanned = run(&app, &id).await?;
        assert_eq!(unplanned.status, TaskStatus::Failed);
        assert!(
            unplanned
                .error_message
                .as_deref()
                .is_some_and(|e| e.contains("plan refused"))
        );
        assert_eq!(unplanned.execution_type, None);
        assert!(!app.task_service.get_task(&id).await?.needs_scan_reset());
        sqlx::query("DROP TRIGGER reject_plan").execute(&pool).await?;
        let restarted = run(&app, &id).await?;
        assert_eq!(restarted.status, TaskStatus::Completed, "{:?}", restarted.error_message);
        assert_eq!(restarted.execution_type, Some(ExecutionType::Full));
        assert!(!app.task_service.get_task(&id).await?.needs_scan_reset());
        let dir = Path::new("jobs").join(utils::sanitize_job_id(&id));
        let lock = dir.join("job.lock");
        let handle = std::fs::File::open(&lock)?;
        std::fs::write(dir.join("old-checkpoint"), b"stale")?;
        app.task_service.delete_task(&id).await?;
        assert!(app.task_service.get_execution(&restarted.id).await.is_err());
        assert!(!dir.join("old-checkpoint").exists());
        // 旧句柄和保留下来的路径必须仍锁定同一个文件。
        handle.try_lock()?;
        assert!(matches!(
            std::fs::File::open(lock)?.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
    }
    Ok(())
}

#[tokio::test]
async fn changed_database_blocks_retry_and_delete_after_restart() -> TestResult {
    use super::ExecutionRepository;
    use crate::infrastructure::{db::recover_interrupted_tasks, execution_repo::SqliteExecutionRepo};
    init_config()?;
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    let (app, id) = fixture(&pool, "single", &env::current_dir()?).await?;
    sqlx::query("INSERT INTO system_config(key,value_json) VALUES ('clickhouse_port','1')")
        .execute(&pool)
        .await?;
    let task = app.task_service.get_task(&id).await?;
    let entry = TaskExecution::start(&task, None);
    let repo = SqliteExecutionRepo::new(pool.clone());
    repo.start(
        &entry,
        &DatabaseLocation("original".into()),
        app.endpoint_service
            .get_endpoint(&task.source_endpoint_id)
            .await?
            .updated_at,
        None,
    )
    .await?;
    recover_interrupted_tasks(&pool).await?;
    sqlx::query("INSERT INTO system_config(key,value_json) VALUES ('clickhouse_database','other')")
        .execute(&pool)
        .await?;
    let app = AppState::new(pool);
    assert!(matches!(
        app.storage_analysis_service.get_tree(&id, &Default::default()).await,
        Err(WebError::InvalidTaskState { operation, .. }) if operation == "analysis"
    ));
    assert!(app.task_service.start_task(&id).await.is_err());
    assert!(matches!(
        app.task_service.delete_task(&id).await,
        Err(WebError::InvalidTaskState { .. })
    ));
    assert_eq!(
        app.task_service.get_execution(&entry.id).await?.status,
        TaskStatus::Cancelled
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable working directory and isolated TS_WEB_DB_PREFIX_{single,cluster} databases on TS_WEB_PORT"]
async fn real_task_deletion_clears_owned_tables_and_history() -> TestResult {
    use std::fs;

    init_config()?;
    let port: u16 = env::var("TS_WEB_PORT")?.parse()?;
    let prefix = env::var("TS_WEB_DB_PREFIX")?;
    assert!(prefix.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'));
    let client = Client::new();
    let sql = |query: String| {
        let client = client.clone();
        async move {
            client
                .post(format!("http://127.0.0.1:{port}"))
                .body(query)
                .send()
                .await?
                .error_for_status()?
                .text()
                .await
        }
    };
    for mode in ["single", "cluster"] {
        let database = format!("{prefix}_{mode}");
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await?;
        let root = env::current_dir()?.join(Uuid::new_v4().simple().to_string());
        fs::create_dir_all(root.join("src"))?;
        fs::create_dir_all(root.join("dest/files"))?;
        fs::write(root.join("src/file"), "test")?;
        let (app, scan) = fixture(&pool, mode, &root.join("src")).await?;
        sqlx::query("INSERT INTO system_config(key,value_json) VALUES ('clickhouse_port',?),('clickhouse_database',?)")
            .bind(port.to_string())
            .bind(&database)
            .execute(&pool)
            .await?;
        for (kind, id) in deletion_tasks(&app, &root, &scan, mode == "cluster").await? {
            let entry = run(&app, &id).await?;
            assert_eq!(
                entry.status,
                TaskStatus::Completed,
                "{mode} {kind:?} {:?}",
                entry.error_message
            );
            if kind == TaskType::Sync {
                let expected = if mode == "cluster" {
                    "dest/files/file"
                } else {
                    "dest/file"
                };
                assert_eq!(fs::read(root.join(expected))?, b"test");
            }
            if kind == TaskType::Scan {
                app.storage_analysis_service.get_tree(&id, &Default::default()).await?;
            }
            let job = utils::sanitize_job_id(&id);
            let tables = || {
                sql(format!(
                    "SELECT DISTINCT name FROM clusterAllReplicas(notification_cluster,system.tables) WHERE database='{database}' AND endsWith(name,'_{job}')"
                ))
            };
            let before = tables().await?;
            assert!(before.contains("notifications_"), "{mode} {kind:?} {before}");
            if kind == TaskType::Sync {
                assert!(before.contains("generations_"), "{before}");
                if mode == "cluster" {
                    assert!(before.contains("__catalogue_base_"), "{before}");
                }
            }
            let other = format!("{database}.generations_{job}_other");
            sql(format!("CREATE TABLE {other} (n UInt8) ENGINE=Memory")).await?;
            sqlx::query("UPDATE system_config SET value_json=? WHERE key='clickhouse_database'")
                .bind(format!("{prefix}_other"))
                .execute(&pool)
                .await?;
            assert!(app.task_service.start_task(&id).await.is_err());
            assert!(app.task_service.delete_task(&id).await.is_err());
            assert!(app.task_service.get_execution(&entry.id).await.is_ok());
            sqlx::query("UPDATE system_config SET value_json=? WHERE key='clickhouse_database'")
                .bind(&database)
                .execute(&pool)
                .await?;
            if kind == TaskType::Sync {
                // 身份验证失败不能删除历史。恢复后即使清表成功，也要允许重试未提交的 SQLite 删除。
                sqlx::query(
                    "INSERT INTO system_config(key,value_json) VALUES ('clickhouse_user','unknown_web_test_user')",
                )
                .execute(&pool)
                .await?;
                assert!(app.task_service.delete_task(&id).await.is_err());
                assert!(app.task_service.get_execution(&entry.id).await.is_ok());
                assert!(tables().await?.contains("generations_"));
                sqlx::query("DELETE FROM system_config WHERE key='clickhouse_user'")
                    .execute(&pool)
                    .await?;
                sqlx::query("CREATE TRIGGER refuse_delete BEFORE DELETE ON migration_tasks BEGIN SELECT RAISE(ABORT,'retry'); END").execute(&pool).await?;
                assert!(app.task_service.delete_task(&id).await.is_err());
                assert!(app.task_service.get_execution(&entry.id).await.is_ok());
                assert_eq!(tables().await?, "");
                let restarted = AppState::new(pool.clone());
                assert!(matches!(
                    restarted.task_service.start_task(&id).await,
                    Err(WebError::InvalidTaskState { .. })
                ));
                sqlx::query("DROP TRIGGER refuse_delete").execute(&pool).await?;
            }
            app.task_service.delete_task(&id).await?;
            assert!(app.task_service.get_execution(&entry.id).await.is_err());
            if mode == "cluster" && kind == TaskType::Scan {
                for table in ["base_local", "state_local", "incremental_local", "scan_resume_local"] {
                    let count = sql(format!("SELECT count() FROM clusterAllReplicas(notification_cluster,{database}.{table}) WHERE job_id='{job}'")).await?;
                    assert_eq!(count, "0\n");
                }
            }
            assert_eq!(tables().await?, "", "{mode} {kind:?} before {before}");
            assert_eq!(sql(format!("EXISTS TABLE {other}")).await?, "1\n");
            sql(format!("DROP TABLE {other} SYNC")).await?;
        }
        fs::remove_dir_all(root)?;
    }
    Ok(())
}

async fn deletion_tasks(
    app: &AppState, root: &Path, scan: &str, use_sub_path: bool,
) -> TestResult<Vec<(TaskType, String)>> {
    use crate::application::path_service::CreatePathRequest;

    let ep = app
        .endpoint_service
        .create_endpoint(CreateEndpointRequest {
            name: "dest".into(),
            endpoint_type: EndpointType::Local,
            config: EndpointConfig::Local {
                path: root.join("dest").to_string_lossy().into_owned(),
            },
        })
        .await?;
    let dest = app
        .path_service
        .add_path(
            &ep.id,
            CreatePathRequest {
                sub_path: "files".into(),
                description: None,
            },
        )
        .await?;
    let source = app.task_service.get_task(scan).await?.source_endpoint_id;
    let mut tasks = Vec::new();
    for kind in [TaskType::Sync, TaskType::IntegrityCheck, TaskType::Scan] {
        let id = if kind == TaskType::Scan {
            scan.to_owned()
        } else {
            app.task_service
                .create_task(CreateTaskRequest {
                    name: format!("{kind:?}"),
                    task_type: kind.clone(),
                    source_endpoint_id: source.clone(),
                    source_path_id: None,
                    dest_endpoint_id: Some(ep.id.clone()),
                    dest_path_id: use_sub_path.then(|| dest.id.clone()),
                    config: TaskConfig {
                        concurrency: Some(2),
                        ..Default::default()
                    },
                })
                .await?
                .id
        };
        tasks.push((kind, id));
    }
    Ok(tasks)
}

#[tokio::test]
async fn lost_start_response_keeps_committing_execution_cancellable() -> TestResult {
    use super::{ExecutionRepository, database_location, execution_config};
    use crate::infrastructure::{
        config_repo::SqliteConfigRepo, db::recover_interrupted_tasks, execution_repo::SqliteExecutionRepo,
    };
    init_config()?;
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    let (app, id) = fixture(&pool, "single", &env::current_dir()?).await?;
    sqlx::query("INSERT INTO system_config(key,value_json) VALUES ('clickhouse_port','1')")
        .execute(&pool)
        .await?;
    let config = execution_config(&SqliteConfigRepo::new(pool.clone())).await?;
    let location = database_location(&config.database.clickhouse)?;
    let entry = TaskExecution::start(&app.task_service.get_task(&id).await?, None);
    let repo = SqliteExecutionRepo::new(pool.clone());
    let version = app
        .endpoint_service
        .get_endpoint(&app.task_service.get_task(&id).await?.source_endpoint_id)
        .await?
        .updated_at;
    repo.start(&entry, &location, version, None).await?;
    recover_interrupted_tasks(&pool).await?;
    let (entered, waiting) = oneshot::channel();
    let (release, proceed) = std::sync::mpsc::channel();
    let mut once = Some(entered);
    pool.acquire().await?.lock_handle().await?.set_commit_hook(move || {
        if let Some(sender) = once.take() {
            let _ = sender.send(());
            return proceed.recv_timeout(Duration::from_secs(5)).is_ok();
        }
        true
    });
    {
        let start = app.task_service.start_task(&id);
        tokio::pin!(start);
        tokio::select! {
            result = &mut start => panic!("unexpected start result {result:?}"),
            ready = timeout(Duration::from_secs(3), waiting) => ready??,
        }
    }
    let cancelled = app.task_service.cancel_task(&id).await;
    release.send(())?;
    cancelled?;
    timeout(Duration::from_secs(5), async {
        loop {
            let entries = app.task_service.get_executions(&id).await?;
            if entries.len() == 2 && entries.iter().any(|entry| entry.status == TaskStatus::Cancelled) {
                return Ok::<_, WebError>(());
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn interrupted_cleanup_survives_restart_and_only_allows_retry() -> TestResult {
    use super::{ExecutionRepository, database_location, execution_config};
    use crate::infrastructure::{
        config_repo::SqliteConfigRepo, db::recover_interrupted_tasks, execution_repo::SqliteExecutionRepo,
    };
    init_config()?;
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    let (app, id) = fixture(&pool, "single", &env::current_dir()?).await?;
    sqlx::query("INSERT INTO system_config(key,value_json) VALUES ('clickhouse_port','1')")
        .execute(&pool)
        .await?;
    let config = execution_config(&SqliteConfigRepo::new(pool.clone())).await?;
    let location = database_location(&config.database.clickhouse)?;
    let entry = TaskExecution::start(&app.task_service.get_task(&id).await?, None);
    let repo = SqliteExecutionRepo::new(pool.clone());
    let version = app
        .endpoint_service
        .get_endpoint(&app.task_service.get_task(&id).await?.source_endpoint_id)
        .await?
        .updated_at;
    repo.start(&entry, &location, version, None).await?;
    recover_interrupted_tasks(&pool).await?;
    assert!(app.task_service.delete_task(&id).await.is_err());
    drop(app);
    recover_interrupted_tasks(&pool).await?;
    let app = AppState::new(pool);
    let task = app.task_service.get_task(&id).await?;
    assert_eq!(task.status.to_string(), "deleting");
    assert!(!task.status.can_edit());
    assert!(task.status.can_delete());
    assert!(matches!(
        app.task_service.start_task(&id).await,
        Err(WebError::InvalidTaskState { .. })
    ));
    assert!(
        repo.start(&TaskExecution::start(&task, None), &location, version, None)
            .await
            .is_err()
    );
    assert!(matches!(
        app.task_service.delete_execution(&entry.id).await,
        Err(WebError::InvalidTaskState { .. })
    ));
    assert!(app.task_service.get_execution(&entry.id).await.is_ok());
    Ok(())
}

async fn assert_start_failure(result: Result<String, WebError>, status: StatusCode, hint: &str) -> TestResult {
    use std::error::Error;
    let Err(error) = result else {
        panic!("预检失败时不能启动任务");
    };
    if !matches!(error, WebError::ValidationError(_)) {
        assert!(error.source().is_some());
    }
    let response = error.into_response();
    assert_eq!(response.status(), status);
    let body = to_bytes(response.into_body(), 4096).await?;
    let value: serde_json::Value = serde_json::from_slice(&body)?;
    assert!(
        value["error"].as_str().is_some_and(|text| text.contains(hint)),
        "{value}"
    );
    if status == StatusCode::CONFLICT {
        assert_eq!(value["code"], "task_start_cancelled");
    }
    assert!(!value.to_string().contains("private-test"));
    assert!(!value.to_string().contains("127.0.0.1"));
    Ok(())
}

#[tokio::test]
#[ignore = "requires isolated TS_WEB_DB_PREFIX_topology and three ordered TS_WEB_SHARD_PORTS on loopback"]
async fn real_task_deletion_after_correcting_first_shard_order() -> TestResult {
    use crate::application::config_service::ConfigUpdate;
    use std::fs;
    init_config()?;
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    let root = tempfile::tempdir()?;
    fs::write(root.path().join("file"), "test")?;
    let (app, id) = fixture(&pool, "cluster", root.path()).await?;
    let ports: Vec<u16> = env::var("TS_WEB_SHARD_PORTS")?
        .split(',')
        .map(str::parse)
        .collect::<Result<_, _>>()?;
    let [a, b, c]: [u16; 3] = ports.try_into().map_err(|_| "three ports required")?;
    let update = |ports: [u16; 3]| ConfigUpdate {
        key: "clickhouse_path_shard_dsns".into(),
        value: serde_json::json!(ports.map(|p| format!("http://127.0.0.1:{p}"))),
    };
    app.config_service
        .update_config(&[
            ConfigUpdate {
                key: "clickhouse_port".into(),
                value: env::var("TS_WEB_PORT")?.parse::<u16>()?.into(),
            },
            ConfigUpdate {
                key: "clickhouse_database".into(),
                value: format!("{}_topology", env::var("TS_WEB_DB_PREFIX")?).into(),
            },
            update([b, a, c]),
        ])
        .await?;
    assert_start_failure(
        app.task_service.start_task(&id).await,
        StatusCode::BAD_REQUEST,
        "分片入口顺序",
    )
    .await?;
    assert!(app.task_service.get_task(&id).await?.started_at.is_none());
    assert!(app.task_service.get_executions(&id).await?.is_empty());
    app.config_service.update_config(&[update([a, b, c])]).await?;
    // 分片顺序修复后，另一个库中单个节点的同名物理表仍须阻止首次绑定。
    let wrong = format!("wrong_layout_{}", Uuid::new_v4().simple());
    let database = |name: String| ConfigUpdate {
        key: "clickhouse_database".into(),
        value: name.into(),
    };
    let client = Client::new();
    for ddl in [
        format!("CREATE DATABASE {wrong} ON CLUSTER notification_cluster"),
        format!("CREATE TABLE {wrong}.base_local (owner String) ENGINE=MergeTree PARTITION BY owner ORDER BY owner"),
    ] {
        client
            .post(format!("http://127.0.0.1:{c}"))
            .body(ddl)
            .send()
            .await?
            .error_for_status()?;
    }
    app.config_service.update_config(&[database(wrong.clone())]).await?;
    let refused = app.task_service.start_task(&id).await;
    client
        .post(format!("http://127.0.0.1:{c}"))
        .body(format!("DROP DATABASE {wrong} ON CLUSTER notification_cluster SYNC"))
        .send()
        .await?
        .error_for_status()?;
    assert_start_failure(refused, StatusCode::BAD_REQUEST, "表布局").await?;
    assert!(app.task_service.get_task(&id).await?.started_at.is_none());
    assert!(app.task_service.get_executions(&id).await?.is_empty());
    app.config_service
        .update_config(&[database(format!("{}_topology", env::var("TS_WEB_DB_PREFIX")?))])
        .await?;
    let execution = run(&app, &id).await?;
    assert_eq!(execution.status, TaskStatus::Completed, "{:?}", execution.error_message);
    app.task_service.delete_task(&id).await?;
    Ok(())
}

#[tokio::test]
async fn invalid_shard_address_reports_index_without_credentials_before_binding() -> TestResult {
    init_config()?;
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    let (app, id) = fixture(&pool, "cluster", &env::current_dir()?).await?;
    sqlx::query("INSERT INTO system_config(key,value_json) VALUES ('clickhouse_path_shard_dsns',?)")
        .bind(r#"["http://one:8123","http://user:private-test@[bad","http://three:8123"]"#)
        .execute(&pool)
        .await?;
    assert_start_failure(
        app.task_service.start_task(&id).await,
        StatusCode::BAD_REQUEST,
        "第 2 个入口",
    )
    .await?;
    assert!(app.task_service.get_task(&id).await?.started_at.is_none());
    assert!(app.task_service.get_executions(&id).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn first_binding_rechecks_corrected_port_for_every_task() -> TestResult {
    use axum::{Router, serve};
    use tokio::net::TcpListener;

    init_config()?;
    for mode in ["single", "cluster"] {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await?;
        let root = tempfile::tempdir()?;
        let (app, scan) = fixture(&pool, mode, root.path()).await?;
        let tasks = deletion_tasks(&app, root.path(), &scan, false).await?;
        for (_, id) in tasks {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            sqlx::query("INSERT OR REPLACE INTO system_config(key,value_json) VALUES ('clickhouse_port','1')")
                .execute(&pool)
                .await?;
            assert_start_failure(app.task_service.start_task(&id).await, StatusCode::BAD_GATEWAY, "网络").await?;
            sqlx::query("UPDATE system_config SET value_json=? WHERE key='clickhouse_port'")
                .bind(listener.local_addr()?.port().to_string())
                .execute(&pool)
                .await?;
            let server = Router::new().fallback(|| async {
                (
                    StatusCode::NOT_FOUND,
                    "Code: 81. DB::Exception: private-test (UNKNOWN_DATABASE)",
                )
            });
            let retry = tokio::select! {
                result = app.task_service.start_task(&id) => result,
                result = serve(listener, server) => panic!("unexpected server exit {result:?}"),
            };
            assert_start_failure(retry, StatusCode::BAD_REQUEST, "数据库").await?;
            assert!(app.task_service.get_task(&id).await?.started_at.is_none());
            assert!(app.task_service.get_executions(&id).await?.is_empty());
            assert!(
                sqlx::query("SELECT 1 FROM task_databases WHERE task_id=?")
                    .bind(&id)
                    .fetch_optional(&pool)
                    .await?
                    .is_none()
            );
            app.task_service.delete_task(&id).await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn first_cluster_check_distinguishes_access_denied_from_connection_failure() -> TestResult {
    use axum::{Router, serve};
    use tokio::net::TcpListener;

    init_config()?;
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    let (app, id) = fixture(&pool, "cluster", &env::current_dir()?).await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    sqlx::query("INSERT INTO system_config(key,value_json) VALUES ('clickhouse_port',?)")
        .bind(listener.local_addr()?.port().to_string())
        .execute(&pool)
        .await?;
    let server = Router::new().fallback(|| async {
        (
            StatusCode::FORBIDDEN,
            "Code: 516. DB::Exception: private-test: Authentication failed. (AUTHENTICATION_FAILED)",
        )
    });
    let refused = tokio::select! {
        result = app.task_service.start_task(&id) => result,
        result = serve(listener, server) => panic!("unexpected server exit {result:?}"),
    };
    assert_start_failure(refused, StatusCode::BAD_GATEWAY, "账号").await?;
    // 服务端已退出，同一入口再次启动时应报告网络问题，不复用认证错误。
    assert_start_failure(app.task_service.start_task(&id).await, StatusCode::BAD_GATEWAY, "网络").await?;
    assert!(app.task_service.get_task(&id).await?.started_at.is_none());
    assert!(app.task_service.get_executions(&id).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn cancellation_during_first_database_check_leaves_task_unbound() -> TestResult {
    use tokio::net::TcpListener;
    init_config()?;
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    let root = tempfile::tempdir()?;
    let (app, scan) = fixture(&pool, "cluster", root.path()).await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    sqlx::query("INSERT INTO system_config(key,value_json) VALUES ('clickhouse_port',?)")
        .bind(listener.local_addr()?.port().to_string())
        .execute(&pool)
        .await?;
    for (_, id) in deletion_tasks(&app, root.path(), &scan, false).await? {
        let start = app.task_service.start_task(&id);
        tokio::pin!(start);
        let (_connection, _) = tokio::select! {
            result=&mut start=>panic!("unexpected start result {result:?}"),
            connection=timeout(Duration::from_secs(3),listener.accept())=>connection??,
        };
        app.task_service.cancel_task(&id).await?;
        assert_start_failure(
            timeout(Duration::from_secs(2), start).await?,
            StatusCode::CONFLICT,
            "已取消",
        )
        .await?;
        assert!(app.task_service.get_task(&id).await?.started_at.is_none());
        assert!(app.task_service.get_executions(&id).await?.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn endpoint_roots_reach_preflight_for_both_destination_task_types() -> TestResult {
    init_config()?;
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    let (app, id) = fixture(&pool, "single", &env::current_dir()?).await?;
    sqlx::query("INSERT INTO system_config(key,value_json) VALUES ('clickhouse_port','1')")
        .execute(&pool)
        .await?;
    let source = app.task_service.get_task(&id).await?.source_endpoint_id;
    let target = app
        .endpoint_service
        .create_endpoint(CreateEndpointRequest {
            name: "target".into(),
            endpoint_type: EndpointType::Local,
            config: EndpointConfig::Local {
                path: env::temp_dir().to_string_lossy().into_owned(),
            },
        })
        .await?;
    for task_type in [TaskType::Sync, TaskType::IntegrityCheck] {
        let request = |dest_path_id| CreateTaskRequest {
            name: task_type.to_string(),
            task_type: task_type.clone(),
            source_endpoint_id: source.clone(),
            source_path_id: None,
            dest_endpoint_id: Some(target.id.clone()),
            dest_path_id,
            config: TaskConfig::default(),
        };
        assert!(matches!(
            app.task_service.create_task(request(Some("missing".into()))).await,
            Err(WebError::PathNotFound(_))
        ));
        let task = app.task_service.create_task(request(None)).await?;
        assert_start_failure(
            app.task_service.start_task(&task.id).await,
            StatusCode::BAD_GATEWAY,
            "网络",
        )
        .await?;
        assert!(app.task_service.get_task(&task.id).await?.started_at.is_none());
        assert!(app.task_service.get_executions(&task.id).await?.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn non_scan_retry_connection_errors_keep_http_status_without_echoing_response() -> TestResult {
    use super::{CancellationToken, oneshot};
    use crate::infrastructure::task_adapter::TaskRun;
    use reqwest::StatusCode;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    init_config()?;
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    let (app, id) = fixture(&pool, "single", &env::current_dir()?).await?;
    let mut task = app.task_service.get_task(&id).await?;
    task.started_at = Some(Utc::now());
    for task_type in [TaskType::Sync, TaskType::IntegrityCheck] {
        task.task_type = task_type;
        let server = TcpListener::bind("127.0.0.1:0").await?;
        let mut config = AppConfig::fetch()?;
        config.database.clickhouse.dsn = format!("http://{}", server.local_addr()?);
        let reply = tokio::spawn(async move {
            let (mut socket, _) = server.accept().await?;
            socket.read_exact(&mut [0; 8]).await?;
            socket
                .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 6\r\n\r\nsecret")
                .await
        });
        let run = TaskRun {
            task: &task,
            plan: oneshot::channel().0,
            scan_startup: None,
            execution_id: "trial",
            job_id: &id,
            job_dir: "unused",
            source_url: "/source",
            dest_url: Some("/target"),
        };
        let result = run.execute(CancellationToken::new(), config).await;
        reply.await??;
        assert!(
            matches!(result, Err(WebError::ClickHouseRequestFailed { source, message })
            if source.status() == Some(StatusCode::FORBIDDEN) && !message.contains("secret"))
        );
    }
    Ok(())
}

#[tokio::test]
async fn endpoint_edit_and_start_are_serialized_in_both_orders() -> TestResult {
    use super::{EndpointRepository, ExecutionRepository};
    use crate::infrastructure::{endpoint_repo::SqliteEndpointRepo, execution_repo::SqliteExecutionRepo};
    use chrono::TimeDelta;
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    let (app, id) = fixture(&pool, "single", &env::current_dir()?).await?;
    let task = app.task_service.get_task(&id).await?;
    let endpoints = SqliteEndpointRepo::new(pool.clone());
    let executions = SqliteExecutionRepo::new(pool.clone());
    let mut endpoint = app.endpoint_service.get_endpoint(&task.source_endpoint_id).await?;
    let stale_version = endpoint.updated_at;
    let stale = TaskExecution::start(&task, None);
    endpoint.name = "changed".into();
    endpoint.updated_at += TimeDelta::seconds(1);
    endpoints.update(&endpoint).await?;
    assert!(matches!(
        executions
            .start(&stale, &DatabaseLocation("fixture".into()), stale_version, None)
            .await,
        Err(WebError::InvalidTaskState { .. })
    ));
    assert!(executions.find_by_id(&stale.id).await?.is_none());
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM task_databases")
            .fetch_one(&pool)
            .await?,
        0
    );
    let fresh = TaskExecution::start(&task, None);
    executions
        .start(&fresh, &DatabaseLocation("fixture".into()), endpoint.updated_at, None)
        .await?;
    assert!(executions.matches_scan_source(&task, &endpoint).await?);
    endpoint.name = "late".into();
    endpoint.updated_at += TimeDelta::seconds(1);
    assert!(matches!(
        endpoints.update(&endpoint).await,
        Err(WebError::EndpointInUseByRunningTask(_))
    ));
    assert_eq!(app.endpoint_service.get_endpoint(&endpoint.id).await?.name, "changed");
    Ok(())
}

#[tokio::test]
async fn invalid_host_leaves_all_task_types_unbound() -> TestResult {
    init_config()?;
    let root = tempfile::tempdir()?;
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    let (app, scan) = fixture(&pool, "single", root.path()).await?;
    let tasks = deletion_tasks(&app, root.path(), &scan, false).await?;
    for host in ["bad host", "localhost:8123", "db\\private-test", "[:::]"] {
        sqlx::query("UPDATE system_config SET value_json=? WHERE key='clickhouse_host'")
            .bind(serde_json::to_string(host)?)
            .execute(&pool)
            .await?;
        for (_, id) in &tasks {
            assert_start_failure(app.task_service.start_task(id).await, StatusCode::BAD_REQUEST, "主机").await?;
            assert!(app.task_service.get_task(id).await?.started_at.is_none());
            assert!(app.task_service.get_executions(id).await?.is_empty());
        }
    }
    Ok(())
}

#[tokio::test]
async fn invalid_host_rejects_settings_without_replacing_previous_host() -> TestResult {
    use crate::application::config_service::ConfigUpdate;

    init_config()?;
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    let (app, _) = fixture(&pool, "single", &env::current_dir()?).await?;
    let host = |name: &str| ConfigUpdate {
        key: "clickhouse_host".into(),
        value: name.into(),
    };
    for invalid in ["bad host", "localhost:8123", "db\\private-test", "[:::]"] {
        let result = app.config_service.update_config(&[host(invalid)]).await;
        assert_eq!(result.into_response().status(), StatusCode::BAD_REQUEST);
        let config = app.config_service.get_config().await?;
        assert!(
            config
                .items
                .iter()
                .any(|item| item.key == "clickhouse_host" && item.value == "127.0.0.1")
        );
    }
    Ok(())
}

#[tokio::test]
async fn source_edit_marks_reset_even_when_start_or_edit_read_the_task_beforehand() -> TestResult {
    use super::{ExecutionRepository, TaskRepository};
    use crate::application::endpoint_service::UpdateEndpointRequest;
    use crate::infrastructure::{execution_repo::SqliteExecutionRepo, task_repo::SqliteTaskRepo};

    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    let (app, id) = fixture(&pool, "single", &env::current_dir()?).await?;
    let repo = SqliteExecutionRepo::new(pool.clone());
    let task = app.task_service.get_task(&id).await?;
    let location = DatabaseLocation("fixture".into());
    let first = TaskExecution::start(&task, None);
    let source = app.endpoint_service.get_endpoint(&task.source_endpoint_id).await?;
    repo.start(&first, &location, source.updated_at, None).await?;
    repo.finish(&id, &first.id, TaskStatus::Completed, None, None).await?;
    let stale = app.task_service.get_task(&id).await?;
    let edit = |name: &str, config| UpdateEndpointRequest {
        name: Some(name.into()),
        config,
        force: true,
    };
    app.endpoint_service
        .update_endpoint(&source.id, edit("renamed", None), true)
        .await?;
    let renamed = app.endpoint_service.get_endpoint(&source.id).await?;
    assert!(repo.matches_scan_source(&stale, &renamed).await?);
    assert!(!app.task_service.get_task(&id).await?.needs_scan_reset());

    let other = tempfile::tempdir()?;
    let change = || {
        edit(
            "changed",
            Some(EndpointConfig::Local {
                path: other.path().to_string_lossy().into_owned(),
            }),
        )
    };
    sqlx::query("CREATE TRIGGER fail_reset BEFORE UPDATE ON migration_tasks BEGIN SELECT RAISE(ABORT,'reset'); END")
        .execute(&pool)
        .await?;
    assert!(
        app.endpoint_service
            .update_endpoint(&source.id, change(), true)
            .await
            .is_err()
    );
    assert_eq!(app.endpoint_service.get_endpoint(&source.id).await?.name, "renamed");
    sqlx::query("DROP TRIGGER fail_reset").execute(&pool).await?;
    app.endpoint_service.update_endpoint(&source.id, change(), true).await?;
    let changed = app.endpoint_service.get_endpoint(&source.id).await?;
    assert!(!repo.matches_scan_source(&stale, &changed).await?);
    assert!(SqliteTaskRepo::new(pool).update(&stale).await.is_err());
    assert!(app.task_service.get_task(&id).await?.needs_scan_reset());
    let retry = TaskExecution::start(&stale, None);
    assert!(repo.start(&retry, &location, changed.updated_at, None).await?);
    repo.confirm_scan_reset(&id, &retry.id).await?;
    assert!(!app.task_service.get_task(&id).await?.needs_scan_reset());
    Ok(())
}
