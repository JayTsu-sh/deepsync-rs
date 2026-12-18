//! 扫描统一入口：落库使用持久化检查点，不落库使用轻量流式统计。
#[cfg(feature = "lab-fault-injection")]
use std::env;
use std::{
    num::NonZeroUsize,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use data_mover::filter::parse_filter_expression;
use data_mover::storage::NamespaceReadPolicy;
#[cfg(feature = "license")]
use licensing::{get_global_license, verify::quick_verify};
use tokio_util::sync::CancellationToken;
use utils::app_config::{AppConfig, ScanConfig};

use self::source::WalkOptions;
use crate::callback::CallbackEndpoint;
use crate::error::{AppError, Result};

mod observation;
pub use observation::observe_path;
#[cfg(test)]
pub(crate) use observation::observe_path_with_plan;
pub(crate) use observation::{observation_plan, observe_path_with_read_policy};
mod packaging;
mod persisted;
mod recovery;
#[cfg(all(test, feature = "remote"))]
pub(crate) use recovery::tests::storage as stalled_storage;
pub mod source;

pub(crate) mod cancellation;
pub(crate) mod progress;
mod startup;
pub(crate) mod statistics;
mod stream;
pub use startup::{ScanStartup, ScanStep, ScanUpdate};

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ScanType {
    Full,
    Incremental,
}

impl std::fmt::Display for ScanType {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Full => "full",
            Self::Incremental => "incremental",
        })
    }
}

/// CLI 与 GUI 共用的扫描请求；持久化及全量／增量选择由扫描模块负责。
pub struct ScanRequest<'a> {
    pub startup: Option<ScanStartup>,
    pub resume: bool,
    pub job_id: &'a str,
    pub job_dir: &'a str,
    pub path: &'a str,
    pub depth: u32,
    pub include: &'a Option<String>,
    pub exclude: &'a Option<String>,
    pub command: String,
    pub cancel: CancellationToken,
    pub callback_url: Option<CallbackEndpoint>,
    pub concurrency: Option<usize>,
}

pub async fn scan(request: ScanRequest<'_>, mut config: AppConfig) -> Result<()> {
    #[cfg(feature = "license")]
    if let Ok(license) = get_global_license() {
        quick_verify(license)?;
    }
    if !config.database.enabled && request.startup.as_ref().is_some_and(|s| s.reset) {
        return Err(AppError::ConfigError("扫描重置需要启用 ClickHouse".into()));
    }
    if request.resume && !config.database.enabled {
        return Err(AppError::ConfigError("扫描 --resume 需要启用 ClickHouse".into()));
    }
    if let Some(concurrency) = request.concurrency {
        if concurrency == 0 {
            return Err(AppError::ConfigError("扫描并发数必须大于 0".into()));
        }
        config.scan.concurrency = concurrency;
    }
    if config.database.enabled {
        persisted::run_persisted(request, config).await
    } else {
        stream::run(request, config).await
    }
}

pub(crate) fn read_policy(config: &ScanConfig) -> NamespaceReadPolicy {
    NamespaceReadPolicy {
        operation_timeout: Duration::from_secs(config.operation_timeout_secs),
        recovery_window: Duration::from_secs(config.recovery_window_secs),
        retry_interval: Duration::from_millis(100),
    }
}

/// 仅在新轮次取一次墙钟。续扫使用已验证的轮次记录，不重新取时。
fn scan_time() -> Result<Duration> {
    #[cfg(feature = "lab-fault-injection")]
    if let Some(seconds) = env::var_os("DEEPSYNC_LAB_SCAN_CLOCK_SECS") {
        return seconds
            .to_str()
            .and_then(|s| s.parse().ok())
            .map(Duration::from_secs)
            .ok_or_else(|| AppError::ConfigError("Invalid DEEPSYNC_LAB_SCAN_CLOCK_SECS".into()));
    }
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?)
}

fn walk_options(depth: u32, include: Option<&str>, exclude: Option<&str>, config: &ScanConfig) -> Result<WalkOptions> {
    let policy = read_policy(config);
    Ok(WalkOptions {
        depth: NonZeroUsize::new(depth as usize).map(NonZeroUsize::get),
        match_expressions: include.map(parse_filter_expression).transpose()?,
        exclude_expressions: exclude.map(parse_filter_expression).transpose()?,
        concurrency: config.concurrency,
        include_tags: config.include_tags,
        operation_timeout: Some(policy.operation_timeout),
        recovery_window: Some(policy.recovery_window),
        ..WalkOptions::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    use crate::consumer::stats::delivery::tests::{Reply, server};
    #[cfg(unix)]
    use std::{collections::HashMap, ffi::OsStr, os::unix::ffi::OsStrExt};
    use std::{fs, time::Duration};
    #[cfg(unix)]
    use task_model::report::{ProgressDetail, ProgressReport, ScanRuntimePhase};
    use tokio::time::timeout;

    fn initialize_config() -> utils::error::Result<()> {
        if AppConfig::fetch().is_err() {
            AppConfig::init(
                Some(include_str!("../../cli/src/resources/default_config.toml")),
                None,
                Default::default(),
            )?;
        }
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial_test::serial]
    async fn standalone_scan_reports_each_undecodable_name_and_keeps_other_files()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        initialize_config()?;
        let database_enabled = AppConfig::fetch()?.database.enabled;
        AppConfig::override_with(|config| config.database.enabled = false)?;
        let source = tempfile::tempdir()?;
        let job = tempfile::tempdir()?;
        fs::write(source.path().join(OsStr::from_bytes(b"invalid-\xfe")), b"one")?;
        fs::write(source.path().join(OsStr::from_bytes(b"invalid-\xff")), b"two")?;
        fs::create_dir(source.path().join("readable"))?;
        fs::write(source.path().join("before.txt"), b"three")?;
        fs::write(source.path().join("readable/after.txt"), b"four")?;
        let callback = server(vec![Reply::NoContent; 3]).await;
        let result = scan(
            ScanRequest {
                startup: None,
                resume: false,
                job_id: "unnamedchildren",
                job_dir: &job.path().to_string_lossy(),
                path: &source.path().to_string_lossy(),
                depth: 0,
                include: &None,
                exclude: &None,
                command: "scan fixture".into(),
                cancel: CancellationToken::new(),
                callback_url: Some(callback.endpoint.clone()),
                concurrency: Some(1),
            },
            AppConfig::fetch()?,
        )
        .await;
        AppConfig::override_with(|config| config.database.enabled = database_enabled)?;
        assert!(
            matches!(result, Err(AppError::ObservationScanIncomplete { entry_failures: 2 })),
            "{result:?}"
        );
        let reports = callback
            .bodies
            .lock()
            .await
            .iter()
            .map(|report| serde_json::from_str::<ProgressReport>(report))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let Some(report) = reports.last() else {
            panic!("missing final scan report")
        };
        assert!(report.is_final && report.diagnostics_complete);
        assert_eq!(report.task_error_count, 0);
        assert!(
            report
                .scan_runtime
                .as_ref()
                .is_some_and(|runtime| runtime.state == ScanRuntimePhase::Failed)
        );
        assert!(matches!(
            report.detail,
            ProgressDetail::Full {
                scanned_files: 2,
                error_count: 2,
                ..
            }
        ));
        // 响应丢失时允许重投同一批，不能改变批次内容或给同一事件分配新身份。
        let mut batches = HashMap::new();
        for batch in reports.iter().filter_map(|report| report.diagnostics.as_ref()) {
            assert_eq!(batch.omitted_count, 0);
            if let Some(previous) = batches.insert(&batch.batch_id, batch) {
                assert_eq!(previous, batch);
            }
        }
        let diagnostics: Vec<_> = batches.values().flat_map(|batch| &batch.events).collect();
        assert_eq!(diagnostics.len(), 2);
        assert_ne!(diagnostics[0].event_id, diagnostics[1].event_id);
        assert!(diagnostics.iter().any(|event| event.message.contains(r"invalid-\xfe")));
        assert!(diagnostics.iter().any(|event| event.message.contains(r"invalid-\xff")));
        Ok(())
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn public_gateway_repeats_streaming_scans_and_never_falls_back_from_a_database_error() -> Result<()> {
        initialize_config()?;
        AppConfig::override_with(|config| config.database.enabled = false)?;
        let directory = tempfile::tempdir()?;
        let source = directory.path().join("source");
        let job = directory.path().join("job");
        fs::create_dir_all(&source)?;
        fs::create_dir_all(&job)?;
        fs::write(source.join("fixture.txt"), "fixture")?;
        let source = source.to_string_lossy();
        let job = job.to_string_lossy();
        for _ in 0..2 {
            scan(
                ScanRequest {
                    startup: None,
                    resume: false,
                    job_id: "gateway",
                    job_dir: &job,
                    path: &source,
                    depth: 0,
                    include: &None,
                    exclude: &None,
                    command: "fixture".into(),
                    cancel: CancellationToken::new(),
                    callback_url: None,
                    concurrency: Some(2),
                },
                AppConfig::fetch()?,
            )
            .await?;
        }
        assert!(!directory.path().join("job/job.lock").exists());
        AppConfig::override_with(|config| {
            config.database.enabled = true;
            config.database.clickhouse.dsn = "http://127.0.0.1:1".into();
            config.database.clickhouse.dial_timeout = 1;
            config.database.clickhouse.read_timeout = 1;
        })?;
        let persisted = timeout(
            Duration::from_secs(5),
            scan(
                ScanRequest {
                    startup: None,
                    resume: false,
                    job_id: "gateway",
                    job_dir: &job,
                    path: &source,
                    depth: 0,
                    include: &None,
                    exclude: &None,
                    command: "fixture".into(),
                    cancel: CancellationToken::new(),
                    callback_url: None,
                    concurrency: None,
                },
                AppConfig::fetch()?,
            ),
        )
        .await;
        assert!(matches!(persisted, Ok(Err(AppError::DatabaseError(_)))));
        assert!(directory.path().join("job/job.lock").exists());
        Ok(())
    }
}

#[cfg(test)]
mod startup_tests;
