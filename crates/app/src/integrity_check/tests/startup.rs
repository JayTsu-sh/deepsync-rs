use super::*;
use crate::consumer::stats::ProgressReport;
use crate::consumer::stats::delivery::FinalCallbackReport;
use clickhouse::Client;
use std::result::Result as StdResult;
use uuid::Uuid;

#[tokio::test]
#[ignore = "需要独占单机 LAB_CLICKHOUSE_DSN"]
async fn missing_integrity_source_archives_failure_without_callback() -> StdResult<(), Box<dyn Error>> {
    let directory = tempfile::tempdir()?;
    let missing = directory.path().join("missing-source");
    let mut config = AppConfig::load(
        Some(include_str!("../../../../cli/src/resources/default_config.toml")),
        None,
    )?;
    config.database.enabled = true;
    let database = format!("ts_integrity_{}", Uuid::new_v4().simple());
    let dsn = std::env::var("LAB_CLICKHOUSE_DSN").unwrap();
    config.database.clickhouse.dsn = dsn.clone();
    config.database.clickhouse.database = database.clone();
    let client = Client::default().with_url(&dsn).with_user("default");
    client
        .query(&format!("CREATE DATABASE {database}"))
        .execute()
        .await
        .unwrap();
    let result = integrity_check(
        "startup".into(),
        directory.path().to_string_lossy().into_owned(),
        &missing.to_string_lossy(),
        &directory.path().to_string_lossy(),
        true,
        false,
        String::new(),
        None,
        Some(1),
        CancellationToken::new(),
        config,
    )
    .await;
    let rows = client
        .query(&format!(
            "SELECT payload_json FROM {database}.notifications_startup FINAL WHERE kind=2"
        ))
        .fetch_all::<String>()
        .await;
    client
        .query(&format!("DROP DATABASE {database} SYNC"))
        .execute()
        .await
        .unwrap();

    let error = result.unwrap_err();
    assert!(
        matches!(error.storage_error(), Some(StorageError::BackendConnect(_))),
        "{error:?}"
    );
    let rows = rows.unwrap();
    assert_eq!(rows.len(), 1);
    let saved: FinalCallbackReport = serde_json::from_str(&rows[0])?;
    let report: ProgressReport = serde_json::from_str(&saved.payload_json)?;
    assert_eq!(report.job_id, "startup");
    assert_eq!(report.job_type, "integrity_check");
    assert!(report.is_final);
    assert_eq!(report.task_error_count, 1);
    assert!(!saved.identity.attempt_id.is_empty());
    assert_eq!(report.callback_identity.as_ref(), Some(&saved.identity));
    let diagnostics = report.diagnostics.unwrap();
    assert_eq!(diagnostics.events.len(), 1);
    assert_eq!(diagnostics.events[0].attempt_id, saved.identity.attempt_id);
    assert_eq!(diagnostics.events[0].message, error.to_string());
    Ok(())
}

#[tokio::test]
async fn concurrent_unconfirmed_writes_reach_final_callback_once_each() -> StdResult<(), Box<dyn Error>> {
    use crate::consumer::stats::delivery::tests::{Reply, server};

    let callback = server(vec![Reply::NoContent; 4]).await;
    let mut config = AppConfig::load(
        Some(include_str!("../../../../cli/src/resources/default_config.toml")),
        None,
    )?;
    config.database.enabled = false;
    let mut manager = ConsumerManager::statistics_only(&initialize_consumer_config(
        "integrity",
        "",
        JobType::IntegrityCheck,
        String::new(),
        &config,
        Some(callback.endpoint.clone()),
    )?)?;
    let cancel = CancellationToken::new();
    let mut workers = vec![tokio::spawn(async { Err(StorageError::Cancelled.into()) })];
    for name in ["first", "second"] {
        workers.push(tokio::spawn(async move {
            let path = StoragePath::new(name).unwrap();
            let source = EntryOperationFailure::new(
                path.clone(),
                Operation::Metadata,
                FailureClass::Cancelled,
                Transience::Unknown,
                format!("SETATTR interrupted on {name}"),
            )
            .unwrap();
            Err(StorageError::LinkMetadataWrite {
                path,
                completed: 0,
                unconfirmed: true,
                source: StorageRoleFailure::Entry(source),
            }
            .into())
        }));
    }
    cancel.cancel();
    let failures = drain_phase(workers).await;
    finish_check(&mut manager, &failures, &cancel).await;
    let failure = primary_failure(failures).unwrap();
    assert!(!failure.is_user_cancellation(true));
    let reports = callback
        .bodies
        .lock()
        .await
        .iter()
        .map(|body| serde_json::from_str::<ProgressReport>(body))
        .collect::<StdResult<Vec<_>, _>>()?;
    let summary = reports.last().unwrap();
    assert!(summary.is_final && summary.diagnostics_complete);
    assert_eq!(summary.task_error_count, 2);
    let events = reports
        .iter()
        .filter_map(|r| r.diagnostics.as_ref())
        .flat_map(|batch| &batch.events)
        .collect::<Vec<_>>();
    assert_eq!(events.len(), 2);
    for name in ["first", "second"] {
        assert!(events.iter().any(|e| e.code == "IntegrityCheck"
            && e.path.as_deref() == Some(name)
            && e.message.contains(&format!("SETATTR interrupted on {name}"))));
    }
    Ok(())
}
