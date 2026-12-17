#![allow(clippy::unwrap_used)]

use crate::application::analytics_service::AnalyticsService;
use serde_json::json;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use task_model::integrity::IntegritySummary;
use task_model::report::{DeltaCounts, ErrorStats, FinalStats};

use app::callback::DiagnosticOutbox;
use axum::Router;
use axum::http::StatusCode;
use axum::routing::post;
use chrono::{DateTime, Utc};
use sqlx::SqlitePool;
use sqlx::sqlite::SqlitePoolOptions;
use task_model::diagnostics::{CallbackAck, CallbackIdentity, DiagnosticBatch};
use tokio::net::TcpListener;
use tokio_util::task::AbortOnDropHandle;

use super::progress_repo::SqliteProgressRepo;
use crate::api::state::AppState;
use crate::api::task_handler;
use crate::domain::execution::TaskExecution;
use crate::domain::progress::{ProgressSubmission, TaskProgress};
use crate::domain::repository::{DatabaseLocation, ExecutionRepository, ProgressRepository};
use crate::domain::task::TaskStatus;
use crate::error::Result;
use crate::infrastructure::execution_repo::SqliteExecutionRepo;
use task_model::report::ProgressReport;

async fn fixture() -> Result<(SqlitePool, SqliteProgressRepo)> {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    sqlx::raw_sql(include_str!("../migrations/001_init.sql"))
        .execute(&pool)
        .await?;
    sqlx::raw_sql("INSERT INTO endpoints(id,name,endpoint_type,config_json) VALUES ('ep','ep','local','{}');
        INSERT INTO migration_tasks(id,name,task_type,source_endpoint_id,config_json,status) VALUES ('task','task','scan','ep','{}','running');
        INSERT INTO task_executions(id,task_id,execution_type,status) VALUES ('execution','task','full','running');")
        .execute(&pool).await?;
    Ok((pool.clone(), SqliteProgressRepo::new(pool)))
}

fn identity(round: &str, attempt: &str, round_time: u64, attempt_time: u64, sequence: u64) -> CallbackIdentity {
    CallbackIdentity {
        round_id: round.into(),
        attempt_id: attempt.into(),
        round_started_at_millis: round_time,
        attempt_started_at_millis: attempt_time,
        sequence,
    }
}

fn progress(json: &str, is_final: bool) -> TaskProgress {
    TaskProgress {
        task_id: "task".into(),
        report_json: json.into(),
        is_final,
        updated_at: Utc::now(),
    }
}

fn batch(identity: &CallbackIdentity) -> DiagnosticBatch {
    let mut outbox = DiagnosticOutbox::new(identity.round_id.clone(), identity.attempt_id.clone(), 4, 2);
    outbox.enqueue(
        "scan",
        "connectivity",
        "failed s3://user:secret@server/bucket?token=hidden",
        None,
    );
    outbox.prepare_batch().unwrap()
}

#[tokio::test]
async fn duplicate_delivery_is_durable_and_cannot_replace_newer_progress() -> Result<()> {
    let (pool, repo) = fixture().await?;
    let first = identity("round", "attempt", 1, 2, 1);
    let batch = batch(&first);
    let old = progress("first", false);
    let receipt = repo
        .receive(ProgressSubmission {
            progress: &old,
            identity: Some(&first),
            diagnostics: Some(&batch),
            execution_id: None,
            final_stats: None,
        })
        .await?;
    assert!(receipt.accepted);
    assert_eq!(receipt.ack.batch_id.as_deref(), Some(batch.batch_id.as_str()));
    let newer = CallbackIdentity {
        sequence: 2,
        ..first.clone()
    };
    let latest = progress("recovering", false);
    repo.receive(ProgressSubmission {
        progress: &latest,
        identity: Some(&newer),
        diagnostics: None,
        execution_id: None,
        final_stats: None,
    })
    .await?;
    let restarted_receiver = SqliteProgressRepo::new(pool.clone());
    let duplicate = restarted_receiver
        .receive(ProgressSubmission {
            progress: &old,
            identity: Some(&first),
            diagnostics: Some(&batch),
            execution_id: None,
            final_stats: None,
        })
        .await?;
    assert!(!duplicate.accepted);
    assert_eq!(duplicate.ack, receipt.ack);
    assert_eq!(repo.find_by_task_id("task").await?.unwrap().report_json, "recovering");
    let events: Vec<String> = sqlx::query_scalar("SELECT event_json FROM task_diagnostic_events")
        .fetch_all(&pool)
        .await?;
    assert_eq!(events.len(), 1);
    assert!(!events[0].contains("secret"));
    assert!(!events[0].contains("hidden"));
    Ok(())
}

#[tokio::test]
async fn failed_transaction_returns_no_ack_and_retry_keeps_every_event() -> Result<()> {
    let (pool, repo) = fixture().await?;
    sqlx::raw_sql("CREATE TRIGGER reject_progress BEFORE INSERT ON task_progress BEGIN SELECT RAISE(ABORT,'injected failure'); END;")
        .execute(&pool).await?;
    let identity = identity("round", "attempt", 1, 2, 1);
    let batch = batch(&identity);
    let report = progress("first", false);
    let failed = repo
        .receive(ProgressSubmission {
            progress: &report,
            identity: Some(&identity),
            diagnostics: Some(&batch),
            execution_id: None,
            final_stats: None,
        })
        .await;
    assert!(failed.is_err());
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM task_diagnostic_events")
        .fetch_one(&pool)
        .await?;
    assert_eq!(count, 0);
    sqlx::query("DROP TRIGGER reject_progress").execute(&pool).await?;
    let retried = repo
        .receive(ProgressSubmission {
            progress: &report,
            identity: Some(&identity),
            diagnostics: Some(&batch),
            execution_id: None,
            final_stats: None,
        })
        .await?;
    assert_eq!(retried.ack.batch_id.as_deref(), Some(batch.batch_id.as_str()));
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM task_diagnostic_events")
        .fetch_one(&pool)
        .await?;
    assert_eq!(count, 1);
    Ok(())
}

#[tokio::test]
async fn rounds_attempts_and_final_reports_cannot_move_progress_backwards() -> Result<()> {
    let (_pool, repo) = fixture().await?;
    for (id, text, accepted, is_final) in [
        (identity("r1", "a1", 1, 2, 1), "first", true, false),
        (identity("r1", "a2", 1, 3, 1), "resumed", true, false),
        (identity("r1", "a1", 1, 2, 99), "old final", false, true),
        (identity("r2", "a3", 4, 5, 1), "new round", true, false),
        (identity("r1", "a2", 1, 3, 100), "old round final", false, true),
        (
            identity("conflict", "a3", 4, 5, 100),
            "same millisecond round conflict",
            false,
            true,
        ),
        (
            identity("r2", "conflict", 4, 5, 100),
            "same millisecond attempt conflict",
            false,
            true,
        ),
        (identity("r2", "a3", 4, 5, 2), "finished", true, true),
        (identity("r2", "a3", 4, 5, 3), "late periodic", false, false),
        (identity("r2", "a3", 4, 5, 4), "final detail page", true, true),
        (identity("r2", "a3", 4, 5, 5), "complete summary", true, true),
        (identity("r2", "a3", 4, 5, 4), "late detail page", false, true),
    ] {
        let report = progress(text, is_final);
        let receipt = repo
            .receive(ProgressSubmission {
                progress: &report,
                identity: Some(&id),
                diagnostics: None,
                execution_id: None,
                final_stats: None,
            })
            .await?;
        assert_eq!(receipt.accepted, accepted, "{text}");
    }
    assert_eq!(
        repo.find_by_task_id("task").await?.unwrap().report_json,
        "complete summary"
    );
    Ok(())
}

#[tokio::test]
async fn old_execution_is_acknowledged_without_updating_current_execution() -> Result<()> {
    let (pool, repo) = fixture().await?;
    sqlx::raw_sql("UPDATE task_executions SET status='completed' WHERE id='execution';
        INSERT INTO task_executions(id,task_id,execution_type,status) VALUES ('new-execution','task','full','running');")
        .execute(&pool).await?;
    let old_identity = identity("round", "attempt", 1, 2, 1);
    let batch = batch(&old_identity);
    let report = progress("old final", true);
    let receipt = repo
        .receive(ProgressSubmission {
            progress: &report,
            identity: Some(&old_identity),
            diagnostics: Some(&batch),
            execution_id: Some("execution"),
            final_stats: None,
        })
        .await?;
    assert!(!receipt.accepted);
    assert!(receipt.ack.batch_id.is_some());
    assert!(repo.find_by_task_id("task").await?.is_none());
    let stats: Option<String> = sqlx::query_scalar("SELECT stats_json FROM task_executions WHERE id='new-execution'")
        .fetch_one(&pool)
        .await?;
    assert!(stats.is_none());
    Ok(())
}

#[tokio::test]
async fn unknown_or_other_task_execution_cannot_store_details_or_receive_an_ack() -> Result<()> {
    let (pool, repo) = fixture().await?;
    sqlx::raw_sql("INSERT INTO migration_tasks(id,name,task_type,source_endpoint_id,config_json,status) VALUES ('other','other','scan','ep','{}','running');
        INSERT INTO task_executions(id,task_id,execution_type,status) VALUES ('other-execution','other','full','running');")
        .execute(&pool).await?;
    let identity = identity("round", "attempt", 1, 2, 1);
    let batch = batch(&identity);
    let report = progress("wrong execution", false);
    for execution in ["unknown", "other-execution"] {
        assert!(
            repo.receive(ProgressSubmission {
                progress: &report,
                identity: Some(&identity),
                diagnostics: Some(&batch),
                execution_id: Some(execution),
                final_stats: None,
            })
            .await
            .is_err()
        );
    }
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM task_diagnostic_events")
        .fetch_one(&pool)
        .await?;
    assert_eq!(count, 0);
    assert!(repo.find_by_task_id("task").await?.is_none());
    Ok(())
}

#[tokio::test]
async fn conflicting_replayed_batch_is_rejected_without_overwriting_durable_event() -> Result<()> {
    let (pool, repo) = fixture().await?;
    let identity = identity("round", "attempt", 1, 2, 1);
    let mut batch = batch(&identity);
    let report = progress("first", false);
    repo.receive(ProgressSubmission {
        progress: &report,
        identity: Some(&identity),
        diagnostics: Some(&batch),
        execution_id: None,
        final_stats: None,
    })
    .await?;
    batch.events[0].message = "different payload".into();
    assert!(
        repo.receive(ProgressSubmission {
            progress: &report,
            identity: Some(&identity),
            diagnostics: Some(&batch),
            execution_id: None,
            final_stats: None,
        })
        .await
        .is_err()
    );
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM task_diagnostic_events")
        .fetch_one(&pool)
        .await?;
    assert_eq!(count, 1);
    Ok(())
}

#[tokio::test]
async fn legacy_reports_still_work_but_cannot_overwrite_an_identified_attempt() -> Result<()> {
    let (_pool, repo) = fixture().await?;
    let report = progress("legacy", false);
    assert!(
        repo.receive(ProgressSubmission {
            progress: &report,
            identity: None,
            diagnostics: None,
            execution_id: None,
            final_stats: None,
        })
        .await?
        .accepted
    );
    let identity = identity("round", "attempt", 1, 2, 1);
    let current = progress("current", false);
    repo.receive(ProgressSubmission {
        progress: &current,
        identity: Some(&identity),
        diagnostics: None,
        execution_id: None,
        final_stats: None,
    })
    .await?;
    assert!(
        !repo
            .receive(ProgressSubmission {
                progress: &report,
                identity: None,
                diagnostics: None,
                execution_id: None,
                final_stats: None,
            })
            .await?
            .accepted
    );
    assert_eq!(repo.find_by_task_id("task").await?.unwrap().report_json, "current");
    Ok(())
}

#[tokio::test]
async fn diagnostics_are_paged_and_omissions_count_only_unique_batches() -> Result<()> {
    let (_pool, repo) = fixture().await?;
    let identity = identity("round", "attempt", 1, 2, 1);
    let mut outbox = DiagnosticOutbox::new("round".into(), "attempt".into(), 2, 2);
    outbox.enqueue("scan", "reset", "first", None);
    outbox.enqueue("scan", "reset", "second", None);
    assert!(!outbox.enqueue("scan", "reset", "omitted", None));
    let batch = outbox.prepare_batch().unwrap();
    let report = progress("first", false);
    for _ in 0..2 {
        repo.receive(ProgressSubmission {
            progress: &report,
            identity: Some(&identity),
            diagnostics: Some(&batch),
            execution_id: None,
            final_stats: None,
        })
        .await?;
    }
    let first = repo.diagnostics("task", 0, 1).await?;
    assert_eq!(first.events.len(), 1);
    assert_eq!(first.omitted_count, 1);
    assert_eq!(first.next_offset, Some(1));
    let second = repo.diagnostics("task", 1, 1).await?;
    assert_eq!(second.events.len(), 1);
    assert_ne!(first.events[0].event_id, second.events[0].event_id);
    assert_eq!(second.next_offset, None);
    assert_eq!(second.omitted_count, 1);
    Ok(())
}

#[tokio::test]
async fn callback_http_failure_retries_same_batch_and_only_acknowledges_committed_details() {
    let (pool, _repo) = fixture().await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let router = Router::new()
        .route("/tasks/{id}/progress", post(task_handler::update_progress))
        .with_state(AppState::new(pool.clone()));
    let _server = AbortOnDropHandle::new(tokio::spawn(async move {
        axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>()).await
    }));
    let identity = identity("round", "attempt", 1, 2, 1);
    let mut outbox = DiagnosticOutbox::new("round".into(), "attempt".into(), 4, 2);
    outbox.enqueue("scan", "reset", "first", None);
    let batch = outbox.prepare_batch().unwrap();
    let report = serde_json::json!({
        "target_preserved_count":0, "job_id":"task", "job_type":"FullScan", "elapsed_secs":1.0, "speed_bytes_per_sec":0.0,
        "is_final":false, "callback_identity":identity, "diagnostics":batch,
        "detail":{"kind":"Full","scanned_files":0,"scanned_dirs":0,"total_bytes":0,"transferred_bytes":0,"error_count":1}
    });
    let url = format!("http://{address}/tasks/task/progress?execution_id=execution");
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    sqlx::raw_sql("CREATE TRIGGER reject_progress BEFORE INSERT ON task_progress BEGIN SELECT RAISE(ABORT,'injected failure'); END;")
        .execute(&pool).await.unwrap();
    assert_eq!(
        client.post(&url).json(&report).send().await.unwrap().status(),
        StatusCode::INTERNAL_SERVER_ERROR
    );
    assert_eq!(outbox.prepare_batch(), Some(batch.clone()));
    outbox.enqueue("scan", "reset", "arrived during retry", None);
    sqlx::query("DROP TRIGGER reject_progress")
        .execute(&pool)
        .await
        .unwrap();
    for _ in 0..2 {
        let response = client.post(&url).json(&report).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let ack: CallbackAck = response.json().await.unwrap();
        assert_eq!(ack.batch_id.as_deref(), Some(batch.batch_id.as_str()));
    }
    assert!(outbox.ack(&batch.batch_id));
    assert_eq!(
        outbox.prepare_batch().unwrap().events[0].message,
        "arrived during retry"
    );
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM task_diagnostic_events")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 1);
}

#[tokio::test]
async fn a_conflicting_event_id_inside_one_batch_rolls_back_all_details() -> Result<()> {
    let (pool, repo) = fixture().await?;
    let identity = identity("round", "attempt", 1, 2, 1);
    let mut batch = batch(&identity);
    let mut conflict = batch.events[0].clone();
    conflict.message = "a different actual event".into();
    batch.events.push(conflict);
    assert!(
        repo.receive(ProgressSubmission {
            progress: &progress("conflict", false),
            identity: Some(&identity),
            diagnostics: Some(&batch),
            execution_id: Some("execution"),
            final_stats: None,
        })
        .await
        .is_err()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count() FROM task_diagnostic_events")
            .fetch_one(&pool)
            .await?,
        0
    );
    Ok(())
}

async fn restart_fixture() -> Result<(AppState, SqliteProgressRepo, SqliteExecutionRepo, DateTime<Utc>)> {
    let (pool, repo) = fixture().await?;
    let app = AppState::new(pool.clone());
    let version = Utc::now();
    sqlx::query("UPDATE endpoints SET updated_at=?")
        .bind(version.to_rfc3339())
        .execute(&pool)
        .await?;
    sqlx::query("UPDATE migration_tasks SET created_at=?")
        .bind(version.to_rfc3339())
        .execute(&pool)
        .await?;
    Ok((app, repo, SqliteExecutionRepo::new(pool), version))
}

#[tokio::test]
async fn restart_clears_progress_analytics_and_cursor_but_keeps_diagnostics() -> Result<()> {
    let (app, repo, executions, version) = restart_fixture().await?;
    let old = identity("first", "old", 1, 2, 1);
    let details = batch(&old);
    let report = progress("old report", true);
    let submission = ProgressSubmission {
        progress: &report,
        identity: Some(&old),
        diagnostics: Some(&details),
        execution_id: Some("execution"),
        final_stats: None,
    };
    assert!(repo.receive(submission).await?.accepted);
    executions
        .finish("task", "execution", TaskStatus::Completed, None, None)
        .await?;
    let task = app.task_service.get_task("task").await?;
    let next = TaskExecution::start(&task, None);
    let location = DatabaseLocation("fixture".into());
    assert!(
        executions
            .start(&next, &location, version, Some(version))
            .await
            .is_err()
    );
    assert!(app.task_service.get_progress("task").await?.is_some());
    executions.start(&next, &location, version, None).await?;
    assert!(app.task_service.get_progress("task").await?.is_none());
    assert_eq!(
        app.analytics_service.get_analytics("task").await?.db_error.as_deref(),
        Some("任务尚未产生统计数据")
    );
    let late = identity("late", "late", 100, 101, 1);
    for execution_id in [None, Some("execution")] {
        let receipt = repo
            .receive(ProgressSubmission {
                progress: &report,
                identity: Some(&late),
                diagnostics: None,
                execution_id,
                final_stats: None,
            })
            .await?;
        assert!(!receipt.accepted);
    }
    assert!(app.task_service.get_progress("task").await?.is_none());
    assert_eq!(repo.diagnostics("task", 0, 10).await?.events.len(), 1);
    let current = identity("second", "new", 3, 4, 1);
    for (execution_id, identity, accepted) in [
        ("execution", &old, false),
        (next.id.as_str(), &current, true),
        (next.id.as_str(), &current, false),
    ] {
        let receipt = repo
            .receive(ProgressSubmission {
                progress: &progress("new report", false),
                identity: Some(identity),
                diagnostics: None,
                execution_id: Some(execution_id),
                final_stats: None,
            })
            .await?;
        assert_eq!(receipt.accepted, accepted);
    }
    assert_eq!(repo.find_by_task_id("task").await?.unwrap().report_json, "new report");
    Ok(())
}

#[tokio::test]
async fn resumed_scan_after_an_early_failure_accepts_the_older_round_and_deduplicates_details() -> Result<()> {
    let (app, repo, executions, version) = restart_fixture().await?;
    let location = DatabaseLocation("fixture".into());
    let a = identity("checkpoint", "a", 10, 10, 1);
    let details = batch(&a);
    let report = |identity, diagnostics| -> Result<ProgressReport> {
        Ok(serde_json::from_value(serde_json::json!({
            "target_preserved_count":0,"job_id":"task","job_type":"FullScan","elapsed_secs":1.0,
            "speed_bytes_per_sec":0.0,"is_final":true,"callback_identity":identity,"diagnostics":diagnostics,
            "detail":{"kind":"Full","scanned_files":17,"scanned_dirs":0,"total_bytes":0,"transferred_bytes":0,"error_count":1}
        }))?)
    };
    app.task_service
        .update_progress("task", report(a, Some(&details))?, Some("execution"))
        .await?;
    executions
        .finish("task", "execution", TaskStatus::Cancelled, None, None)
        .await?;
    let task = app.task_service.get_task("task").await?;
    // B 在打开源时失败，尚未读到 A 的断点，以自己的较晚时间报告。
    let b = TaskExecution::start(&task, None);
    executions.start(&b, &location, version, None).await?;
    let failure = identity("startup", "b", 20, 20, 1);
    app.task_service
        .update_progress("task", report(failure, None)?, Some(&b.id))
        .await?;
    executions.finish("task", &b.id, TaskStatus::Failed, None, None).await?;
    assert!(app.task_service.get_execution(&b.id).await?.stats.is_some());

    let c = TaskExecution::start(&task, None);
    executions.start(&c, &location, version, None).await?;
    let resumed = identity("checkpoint", "c", 10, 30, 1);
    let ack = app
        .task_service
        .update_progress("task", report(resumed.clone(), Some(&details))?, Some(&c.id))
        .await?;
    assert_eq!(ack.batch_id, Some(details.batch_id));
    assert_eq!(repo.diagnostics("task", 0, 10).await?.events.len(), 1);
    let final_report = app.task_service.get_progress("task").await?.unwrap();
    assert_eq!(
        serde_json::from_str::<ProgressReport>(&final_report.report_json)?.callback_identity,
        Some(resumed)
    );
    assert_eq!(
        app.task_service
            .get_execution(&c.id)
            .await?
            .stats
            .unwrap()
            .scanned_files,
        17
    );
    Ok(())
}

#[tokio::test]
async fn analytics_bounds_legacy_extensions_and_preserves_the_empty_suffix() -> Result<()> {
    let (pool, repo) = fixture().await?;
    let mut entries: Vec<_> = (1..=100)
        .map(|i| json!({"extension":format!("x{i}"),"count":1,"total_size":i}))
        .collect();
    // 旧格式把尾点计为空串，普通无后缀文件只计入父级总量。
    entries.push(json!({"extension":"","count":1,"total_size":0}));
    let report = json!({
        "job_id":"task","job_type":"Scan","target_preserved_count":0,"is_final":true,
        "elapsed_secs":1,"speed_bytes_per_sec":0,
        "detail":{"kind":"Full","scanned_files":102,"scanned_dirs":0,"total_bytes":5151,
                  "transferred_bytes":0,"error_count":0},
        "final_stats":{"dirs":0,"regular_files":102,"regular_file_size":5151,"symlinks":0,
                       "errors":ErrorStats::default(),"extension_stats":entries}
    });
    sqlx::query("INSERT INTO task_progress(task_id,report_json,is_final,updated_at) VALUES('task',?,1,?)")
        .bind(report.to_string())
        .bind(Utc::now().to_rfc3339())
        .execute(&pool)
        .await?;
    let data = AnalyticsService::new(Arc::new(repo)).get_analytics("task").await?;
    assert_eq!(data.db_error, None);
    let types = data.file_type_distribution;
    assert_eq!(types.len(), 21);
    assert_eq!((&*types[0].ext, types[0].count), ("", 2));
    assert_eq!(types[19].ext, "x82");
    assert!(types[20].is_other && !types[20].approximate);
    assert_eq!((types[20].count, types[20].total_size), (81, 3321));
    Ok(())
}

#[test]
fn legacy_extension_ties_follow_suffix_order_even_without_truncation() -> Result<()> {
    for size in [0, 5] {
        let stats: FinalStats = serde_json::from_value(json!({
            "dirs":0, "regular_files":2, "regular_file_size":size * 2, "symlinks":0,
            "errors":ErrorStats::default(),
            "extension_stats":[
                {"extension":"z","total_size":size,"count":1},
                {"extension":"a","total_size":size,"count":1}
            ]
        }))?;
        let entries = stats.extension_stats.unwrap();
        assert_eq!(
            entries.iter().map(|e| e.extension.as_str()).collect::<Vec<_>>(),
            ["a", "z"]
        );
    }
    Ok(())
}

#[test]
fn final_stats_round_trip_preserves_all_fields_and_estimated_order() -> Result<()> {
    let delta = |regular_file_count| DeltaCounts {
        regular_file_count,
        ..Default::default()
    };
    let report = json!({
        "integrity":IntegritySummary { passed: 2, ..Default::default() }, "skipped_count":8,
        "dirs":2, "dir_size":21, "regular_files":3, "regular_file_size":20, "symlinks":1, "symlink_size":4,
        "errors":ErrorStats { scan: 3, ..Default::default() },
        "time_range_stats":[{"range":"today","total_size":20,"count":3}],
        "file_size_range_stats":[{"range":"small","total_size":20,"count":3}],
        "incremental":{"new":delta(1),"changed":delta(2),"deleted":delta(3),"renamed":delta(4)},
        "extension_stats":[
            {"extension":"late","total_size":1,"count":1,"approximate":true,"is_other":false},
            {"extension":"early","total_size":12,"count":1,"approximate":true,"is_other":false},
            {"extension":"(others)","total_size":7,"count":1,"approximate":true,"is_other":true}
        ]
    });
    let read = |value| serde_json::from_value::<FinalStats>(value);
    let stats = read(report.clone())?;
    assert_eq!(serde_json::to_value(&stats)?, report);
    let entries = stats.extension_stats.unwrap();
    assert_eq!(entries[0].extension, "late");
    assert_eq!(entries[1].extension, "early");
    assert!(entries[2].is_other && entries.iter().all(|e| e.approximate));
    // 新格式即使收到不完整的输入，也不能按旧查询的 NULL 规则凭空补出无后缀类别。
    let mut partial = report;
    partial["extension_stats"].as_array_mut().unwrap().pop();
    let entries = read(partial)?.extension_stats.unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].extension, "late");
    Ok(())
}

#[test]
fn legacy_reports_distinguish_missing_empty_and_oversized_extensions() -> Result<()> {
    let mut report = json!({
        "dirs":0, "regular_files":1, "regular_file_size":8, "symlinks":0,
        "errors":ErrorStats::default()
    });
    let read = |value| serde_json::from_value::<FinalStats>(value);
    assert!(read(report.clone())?.extension_stats.is_none());
    report["extension_stats"] = json!([]);
    let entries = read(report.clone())?.extension_stats.unwrap();
    assert_eq!((entries[0].extension.as_str(), entries[0].total_size), ("", 8));
    report["extension_stats"] = json!([{"extension":"x".repeat(1025),"count":1,"total_size":8}]);
    let entries = read(report)?.extension_stats.unwrap();
    assert_eq!(entries.len(), 1);
    assert!(entries[0].is_other && entries[0].approximate);
    assert_eq!((entries[0].count, entries[0].total_size), (1, 8));
    Ok(())
}

#[test]
fn legacy_extension_keys_merge_before_ranking_and_obey_the_lowercase_byte_limit() -> Result<()> {
    let mut report = json!({
        "dirs":0, "regular_files":3, "regular_file_size":18, "symlinks":0,
        "errors":ErrorStats::default(),
        "extension_stats":[
            {"extension":"b","total_size":8,"count":1},
            {"extension":"Ä","total_size":5,"count":1},
            {"extension":"ä","total_size":5,"count":1}
        ]
    });
    let read = |value| serde_json::from_value::<FinalStats>(value);
    let entries = read(report.clone())?.extension_stats.unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(
        (entries[0].extension.as_str(), entries[0].count, entries[0].total_size),
        ("ä", 2, 10)
    );
    assert!(!entries[0].approximate);

    report["extension_stats"][0]["extension"] = json!("İ".repeat(342));
    let entries = read(report)?.extension_stats.unwrap();
    assert_eq!(entries.len(), 2);
    assert!(entries[1].is_other && entries.iter().all(|entry| entry.approximate));
    assert_eq!((entries[1].count, entries[1].total_size), (1, 8));
    Ok(())
}

#[test]
fn legacy_case_fold_after_eviction_keeps_totals_and_marks_uncertainty() -> Result<()> {
    let mut entries: Vec<_> = (0..20)
        .map(|i| json!({"extension":format!("x{i}"),"count":1,"total_size":5}))
        .collect();
    entries.push(json!({"extension":"ä","count":1,"total_size":4}));
    entries.push(json!({"extension":"Ä","count":1,"total_size":4}));
    let stats: FinalStats = serde_json::from_value(json!({
        "dirs":0, "regular_files":22, "regular_file_size":108, "symlinks":0,
        "errors":ErrorStats::default(), "extension_stats":entries
    }))?;
    let items = stats.extension_stats.unwrap();
    assert_eq!(items.len(), 21);
    assert!(items[20].is_other && items.iter().all(|item| item.approximate));
    assert_eq!(items.iter().map(|item| item.count).sum::<usize>(), 22);
    assert_eq!(items.iter().map(|item| item.total_size).sum::<i64>(), 108);
    Ok(())
}
