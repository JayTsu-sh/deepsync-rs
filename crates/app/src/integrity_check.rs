//! 完整性检查模块
//!
//! 该模块提供源/目标存储之间的一致性验证：
//! 1. 扫描源路径全部条目
//! 2. 由 data-mover 统一解析目标 metadata、重试并归因错误
//! 3. 使用结构化 mismatch 比对类型、size、mtime、数字或命名身份、mode
//! 4. quick 模式跳过内容读取，full 模式比较文件内容摘要及软链接原值
//! 5. 可选 auto-fix：仅修可修的元数据字段（mode/uid/gid 等）
//!
//! 与 [`crate::migration::sync`] 解耦：此处不依赖 sync 主流程，仅复用通用 storage / broadcast / consumer 设施。
//!
//! S3 目标没有真实目录对象，因此目录 entry 跳过目标 metadata 查询；文件的
//! POSIX 元数据跳过策略由 data-mover 统一处理。

use crate::callback::CallbackEndpoint;
use crate::migration::file_copy::metadata as copy_metadata;
#[cfg(feature = "license")]
use data_mover::probes::probe_server_time;
use task_model::metadata::MetadataScope;
mod comparison;
mod link_repair;
mod summary;
#[cfg(feature = "license")]
use crate::storage_factory::backend_kind_from_location;
#[cfg(feature = "license")]
use chrono::DateTime;
pub use comparison::{
    IntegrityCheckMode, IntegrityCheckOptions, IntegrityEntryKind, IntegritySide, MismatchDataField, MismatchMetaField,
    MtimePrecision, compare_entry,
};
#[cfg(feature = "license")]
use data_mover::model::BackendKind;
use std::mem::discriminant;
use std::path::Path;
use std::slice;
use std::sync::Arc;
use std::time::Duration;
use summary::IssueOutput;
use task_model::ErrorEvent;
use task_model::ObservedEntryExt;
use task_model::integrity::IntegrityOutcome;
pub use task_model::integrity::{FixStatus, IntegritySummary};
use tokio::io::{AsyncWrite, Stdout, stdout};

use crate::error::{StorageError, storage};
use crate::storage_factory::StorageContext;
use data_mover::model::ObservedEntry;
use data_mover::redact_storage_url;
use task_model::StorageEntryMessage;
#[cfg(feature = "license")]
use tracing::warn;
use tracing::{Instrument, debug, error, info, info_span, instrument};

use crate::broadcast::{BroadcastForwarder, DEFAULT_CHANNEL_CAPACITY};
use crate::config::{JobType, ScanConfig, initialize_consumer_config};
use crate::consumer::ConsumerManager;
use crate::dir_walker::DirectoryWalker;
use crate::error::{AppError, Result};
use crate::scan::ScanType;
#[cfg(test)]
use crate::storage_factory::create_storage_for_role;
use crate::storage_factory::read_policy;
use crate::storage_factory::{StorageRole, open_existing};
use crate::task_stream::{drain_phase, finish_phase, primary_failure};
use tokio_util::sync::CancellationToken;
use utils::app_config::AppConfig;

// ─────────────────────────────────────────────────
// Integrity Check 数据模型
// ─────────────────────────────────────────────────

/// 不一致条目类型
#[derive(Debug, Clone)]
pub enum IssueKind {
    /// 目标不存在（确认 ENOENT）
    Missing,
    /// 元数据/内容不匹配
    Mismatch,
    /// 源端观察失效或查询失败，无法确认校验结果。
    Error,
}

/// 单条 integrity check 不一致记录
#[derive(Debug, Clone)]
pub struct IntegrityIssue {
    /// 相对路径
    pub path: String,
    /// 条目类型："file" / "dir" / "symlink"
    pub entry_type: &'static str,
    /// Missing / Mismatch / Error
    pub kind: IssueKind,
    /// 不匹配的字段标签，例如 `["size", "mtime", "uid"]`
    pub mismatches: Vec<String>,
    /// 修复状态
    pub fix_status: FixStatus,
}

/// 判断 integrity-check 期间 dest 元数据查询失败是否为"目标确实不存在"。
///
/// 比较错误保留端别，源端缺失不计入目标缺失。
fn is_truly_missing(err: &StorageError) -> bool {
    err.is_not_found()
}

// ─────────────────────────────────────────────────
// Auto-fix 与 issue 构造辅助函数
// ─────────────────────────────────────────────────

fn mismatch_fields(error: &StorageError) -> Option<(&[MismatchDataField], &[MismatchMetaField])> {
    match error {
        StorageError::MismatchData(data) => Some((data, &[])),
        StorageError::MismatchMeta(metadata) => Some((&[], metadata)),
        StorageError::MismatchDataAndMeta { data, metadata } => Some((data, metadata)),
        _ => None,
    }
}

fn structured_mismatch_labels(data: &[MismatchDataField], metadata: &[MismatchMetaField]) -> Vec<String> {
    let data = data.iter().map(|field| match field {
        MismatchDataField::EntryKind { .. } => "entry_kind",
        MismatchDataField::Size { .. } => "size",
        MismatchDataField::ReadLength { .. } => "read_length",
        MismatchDataField::StreamOffset { .. } => "stream_offset",
        MismatchDataField::Content { .. } => "content",
    });
    let metadata = metadata.iter().map(|field| match field {
        MismatchMetaField::Mtime { .. } => "mtime",
        MismatchMetaField::Uid { .. } => "uid",
        MismatchMetaField::Gid { .. } => "gid",
        MismatchMetaField::Mode { .. } => "mode",
        MismatchMetaField::HdfsOwner { .. } => "hdfs_owner",
        MismatchMetaField::HdfsGroup { .. } => "hdfs_group",
    });
    data.chain(metadata).map(str::to_string).collect()
}

/// 把瞬时错误 / `NotFound` 错误归类为 `IssueKind` 并记录 error log。
fn classify_lookup_error(entry_type: &'static str, relative_path: &Path, err: &StorageError) -> IssueKind {
    if is_truly_missing(err) {
        error!("{} missing in destination {:?}: {}", entry_type, relative_path, err);
        IssueKind::Missing
    } else {
        error!("Unable to verify {} {:?}: {}", entry_type, relative_path, err);
        IssueKind::Error
    }
}

/// 构造一条 missing/error issue。
fn build_lookup_issue(entry_type: &'static str, relative_path: &Path, err: &StorageError) -> IntegrityIssue {
    IntegrityIssue {
        path: relative_path.display().to_string(),
        entry_type,
        kind: classify_lookup_error(entry_type, relative_path, err),
        mismatches: vec![],
        fix_status: FixStatus::NotAttempted,
    }
}

// ─────────────────────────────────────────────────
// Worker 上下文 + 单条目处理函数
// ─────────────────────────────────────────────────

/// 输出或广播失败时保留独立的校验或修复故障。已确认的目标缺失属于校验结果。
fn diagnostic_failure(outcome: IntegrityOutcome, failure: Option<StorageError>, delivery: AppError) -> AppError {
    failure
        .filter(|_| outcome != IntegrityOutcome::Missing)
        .map_or(delivery, AppError::from)
}

/// 单个 worker 的运行时上下文（避免 16 个 Arc 在每个 helper 之间逐个传递）。
struct CheckContext<W = Stdout> {
    cancel: CancellationToken,
    src_storage: Arc<StorageContext>,
    dest_storage: Arc<StorageContext>,
    issues: Arc<IssueOutput<W>>,
    options: IntegrityCheckOptions,
    auto_fix: bool,
}

impl<W: AsyncWrite + Unpin> CheckContext<W> {
    async fn repair_file_or_directory(
        &self, entry: &ObservedEntry, metadata: &[MismatchMetaField],
    ) -> storage::Result<bool> {
        let mut mtime = None;
        let mut mode = None;
        let mut ownership = false;
        for field in metadata {
            match field {
                MismatchMetaField::Mtime { src, .. } if entry.get_is_dir() => {
                    mtime = Some(*src);
                }
                MismatchMetaField::Mode { src, .. } => mode = Some(*src),
                MismatchMetaField::Uid { .. } | MismatchMetaField::Gid { .. } => ownership = true,
                // 无命名身份映射，不能用数字 uid/gid 代替。
                _ => {}
            }
        }
        let (uid, gid) = if ownership {
            mode = mode.or_else(|| entry.get_mode());
            (entry.get_uid(), entry.get_gid())
        } else {
            (None, None)
        };
        if mtime.is_none() && mode.is_none() {
            return Ok(false);
        }
        let path = entry.get_relative_path();
        if self.cancel.is_cancelled() {
            return Err(StorageError::Cancelled);
        }
        copy_metadata::set_metadata(
            self.dest_storage.storage(),
            path,
            mtime,
            uid,
            gid,
            mode,
            self.cancel.clone(),
        )
        .await?;

        Ok(true)
    }

    /// 只写入可修复的差异，并按原校验精度回读元数据。内容差异始终保留。
    async fn apply_auto_fix(
        &self, entry: &ObservedEntry, data: &[MismatchDataField], metadata: &[MismatchMetaField],
        observed: Option<&ObservedEntry>,
    ) -> storage::Result<FixStatus> {
        if !self.auto_fix
            || metadata.is_empty()
            || data
                .iter()
                .any(|field| matches!(field, MismatchDataField::EntryKind { .. }))
        {
            return Ok(FixStatus::NotAttempted);
        }
        let verified_target = if entry.get_is_symlink() {
            let Some(target) = observed else {
                return Ok(FixStatus::NotAttempted);
            };
            let Some(current) =
                link_repair::repair(&self.dest_storage, entry, target, metadata, self.options, &self.cancel).await?
            else {
                return Ok(FixStatus::NotAttempted);
            };
            Some(current)
        } else {
            if !self.repair_file_or_directory(entry, metadata).await? {
                return Ok(FixStatus::NotAttempted);
            }
            None
        };
        // 元数据接口可因权限或目标能力跳过字段，写入返回成功不等于差异消失。
        let options = IntegrityCheckOptions {
            mode: IntegrityCheckMode::Quick,
            ..self.options
        };
        let verified = comparison::compare_with_required_metadata(
            &self.src_storage,
            &self.dest_storage,
            entry,
            options,
            &self.cancel,
            metadata,
            verified_target.as_ref(),
        )
        .await;
        match verified {
            Ok(()) if data.is_empty() => Ok(FixStatus::Fixed),
            Ok(()) => Ok(FixStatus::PartiallyFixed),
            Err(error) => {
                if let Some((_, remaining)) = mismatch_fields(&error)
                    && metadata
                        .iter()
                        .any(|field| !remaining.iter().any(|other| discriminant(field) == discriminant(other)))
                {
                    return Ok(FixStatus::PartiallyFixed);
                }
                Err(error)
            }
        }
    }

    async fn process_entry(
        &self, entry: &ObservedEntry, relative_path: &Path, entry_type: &'static str,
    ) -> Result<(IntegrityOutcome, Option<StorageError>)> {
        // 修复必须绑定本次比较的目标。目标消失时由原生比较先复核源端。
        let mut observed = None;
        let checked = async {
            if entry.get_is_symlink() && (self.auto_fix || self.options.mode == IntegrityCheckMode::Full) {
                observed = comparison::link_destination(&self.dest_storage, entry, self.options, &self.cancel).await?;
            }
            comparison::compare_with_required_metadata(
                &self.src_storage,
                &self.dest_storage,
                entry,
                self.options,
                &self.cancel,
                &[],
                observed.as_ref(),
            )
            .await
        }
        .await;
        match checked {
            Ok(()) => {
                debug!("Integrity check passed for {:?}", relative_path);
                Ok((IntegrityOutcome::Passed, None))
            }
            Err(error) => {
                if let Some((data, metadata)) = mismatch_fields(&error) {
                    error!("Integrity mismatch for {:?}: {:?}", relative_path, error);
                    let (fix_status, failure) = match self
                        .apply_auto_fix(entry, data, metadata, observed.as_ref())
                        .await
                    {
                        Ok(status) => (status, None),
                        // SETATTR 已发出时，取消诊断输出不能掩盖写入结果未知的事实。
                        Err(error @ StorageError::LinkMetadataWrite { unconfirmed: true, .. }) => {
                            return Err(error.into());
                        }
                        Err(error) if error.is_cancelled() || self.cancel.is_cancelled() => return Err(error.into()),
                        Err(error) => {
                            error!("Auto-fix failed for {:?}: {}", relative_path, error);
                            (FixStatus::FixFailed, Some(error))
                        }
                    };
                    let outcome = IntegrityOutcome::Mismatch(fix_status);
                    if let Err(output) = self
                        .issues
                        .record(
                            &IntegrityIssue {
                                path: relative_path.display().to_string(),
                                entry_type,
                                kind: IssueKind::Mismatch,
                                mismatches: structured_mismatch_labels(data, metadata),
                                fix_status,
                            },
                            &self.cancel,
                        )
                        .await
                    {
                        return Err(diagnostic_failure(outcome, failure, output));
                    }
                    Ok((outcome, failure))
                } else if error.is_cancelled() {
                    Err(error.into())
                } else {
                    let issue = build_lookup_issue(entry_type, relative_path, &error);
                    let outcome = if matches!(issue.kind, IssueKind::Missing) {
                        IntegrityOutcome::Missing
                    } else {
                        IntegrityOutcome::Unverified
                    };
                    if let Err(output) = self.issues.record(&issue, &self.cancel).await {
                        return Err(diagnostic_failure(outcome, Some(error), output));
                    }
                    Ok((outcome, Some(error)))
                }
            }
        }
    }

    /// 处理一条 walkdir 消息：根据 entry 类型分派到对应 helper，并增加计数 + 广播。
    async fn dispatch(
        &self, entry: Arc<ObservedEntry>, broadcaster: &BroadcastForwarder<StorageEntryMessage>,
    ) -> Result<()> {
        let relative_path = entry.get_relative_path().to_path_buf();
        let (outcome, failure) = if entry.get_is_symlink() {
            self.process_entry(&entry, &relative_path, "symlink").await?
        } else if entry.get_is_dir() {
            if self.dest_storage.storage().holds_directory_objects() {
                (IntegrityOutcome::Skipped, None)
            } else {
                self.process_entry(&entry, &relative_path, "dir").await?
            }
        } else {
            self.process_entry(&entry, &relative_path, "file").await?
        };
        // 两次广播均完成前保留原始错误。
        let delivery = async {
            broadcaster
                .broadcast(StorageEntryMessage::IntegrityChecked {
                    entry: entry.clone(),
                    outcome,
                })
                .await?;
            if let Some(error) = &failure {
                let reason = if outcome == IntegrityOutcome::Mismatch(FixStatus::FixFailed) {
                    format!("Auto-fix failed: {error}")
                } else {
                    error.to_string()
                };
                broadcaster
                    .broadcast(StorageEntryMessage::Error {
                        event: ErrorEvent::IntegrityCheck,
                        path: relative_path,
                        entry: Some(entry),
                        reason,
                    })
                    .await?;
            }
            Ok(())
        }
        .await;
        delivery.map_err(|error| diagnostic_failure(outcome, failure, error))
    }
}

// ─────────────────────────────────────────────────
// 公开入口 integrity_check
// ─────────────────────────────────────────────────

/// 执行完整性检查（哈希比对）
///
/// 扫描源路径的所有文件，逐一与目标路径对比哈希值，报告不一致的文件。
///
/// # 参数
/// - `job_id`: 任务ID
/// - `job_dir`: 任务目录
/// - `src_path`: 源路径，指定要检查的源文件位置
/// - `dest_path`: 目标路径，指定要检查的目标文件位置
/// - `quick`: 是否启用快速模式（跳过内容哈希，只比对元数据）
/// - `auto_fix`: 是否自动修复可修的元数据，只有复核通过的修复才计入修复数
/// - `raw_command_line`: 原始命令行，用于记录和调试
/// - `progress_callback_url`: 进度回调 URL（web 层传入，CLI 传 `None`）
#[instrument(skip_all, fields(
    job_id = %job_id,
    src = %redact_storage_url(src_path),
    dest = %redact_storage_url(dest_path),
))]
#[allow(clippy::too_many_arguments)]
pub async fn integrity_check(
    job_id: String, job_dir: String, src_path: &str, dest_path: &str, quick: bool, auto_fix: bool,
    raw_command_line: String, progress_callback_url: Option<CallbackEndpoint>, concurrency: Option<usize>,
    cancel: CancellationToken, mut app_config: AppConfig,
) -> Result<IntegritySummary> {
    if cancel.is_cancelled() {
        return Err(StorageError::Cancelled.into());
    }
    info!(
        "Starting integrity check between {} and {}",
        redact_storage_url(src_path),
        redact_storage_url(dest_path)
    );

    if let Some(value) = concurrency {
        app_config.scan.concurrency = value;
        app_config.integrity_check.concurrency = value;
    }

    let consumer_config = Arc::new(initialize_consumer_config(
        &job_id,
        &job_dir,
        JobType::IntegrityCheck,
        raw_command_line,
        &app_config,
        progress_callback_url,
    )?);

    let scan_config = ScanConfig {
        filter_time_anchor: None,
        job_id: job_id.clone(),
        path: src_path.to_string(),
        depth: 0,
        scan_type: ScanType::Full,
        concurrency: app_config.scan.concurrency,
        r#match: String::new(),
        exclude: String::new(),
        match_expressions: None,
        exclude_expressions: None,
        include_tags: false,
        observation_plan: None,
        metadata_scope: MetadataScope::default(),
        file_list: None,
        packaged: false,
        package_depth: 0,
    };

    let check_concurrency = app_config.integrity_check.concurrency;
    let mtime_precision = match app_config.integrity_check.mtime_precision {
        utils::app_config::IntegrityMtimePrecision::Exact => MtimePrecision::Exact,
        utils::app_config::IntegrityMtimePrecision::Auto => MtimePrecision::Auto,
    };
    let mut check_options = IntegrityCheckOptions::new(if quick {
        IntegrityCheckMode::Quick
    } else {
        IntegrityCheckMode::Full
    })
    .with_mtime_precision(mtime_precision)
    .with_mtime_tolerance(Duration::from_millis(app_config.integrity_check.mtime_tolerance_ms));
    let policy = read_policy(&app_config.scan);
    check_options.operation_timeout = policy.operation_timeout;
    check_options.recovery_window = policy.recovery_window;
    info!(
        "Integrity check configuration: scan_concurrency={}, check_concurrency={}, mtime_precision={:?}, mtime_tolerance_ms={}",
        app_config.scan.concurrency, check_concurrency, mtime_precision, app_config.integrity_check.mtime_tolerance_ms
    );

    let walkdir_iter = match DirectoryWalker::new(scan_config)
        .with_read_policy(policy)
        .with_cancellation(Some(cancel.clone()))
        .walk()
        .await
    {
        Ok(iter) => iter,
        Err(e) => {
            error!("Failed to start directory walker: {}", e);
            // 尚无事实需要消费，沿用扫描启动失败时的统计与归档路径。
            match ConsumerManager::statistics_only(&consumer_config) {
                Ok(mut manager) => finish_check(&mut manager, slice::from_ref(&e), &cancel).await,
                Err(reporting) => error!(%reporting, "Failed to prepare integrity failure report"),
            }
            return Err(e);
        }
    };

    let mut broadcaster = BroadcastForwarder::new(DEFAULT_CHANNEL_CAPACITY);
    let mut consumer_manager = ConsumerManager::new(consumer_config.as_ref()).await?;
    consumer_manager.begin_lifecycle().await;
    let consumer_handles = consumer_manager.start_consumers(&mut broadcaster).await?;

    let issues = Arc::new(IssueOutput::new(stdout()));

    let mut worker_handles = Vec::new();
    for worker_id in 0..check_concurrency {
        let src_path = src_path.to_string();
        let dest_path = dest_path.to_string();
        let walkdir_iter = walkdir_iter.clone();
        let broadcaster = broadcaster.clone();
        let issues = issues.clone();

        let cancel = cancel.clone();
        let span = info_span!("integrity_check_worker", worker_id = worker_id);
        let handle = tokio::spawn(
            async move {
                let src_storage = Arc::new(
                    open_existing(&src_path, None, StorageRole::Source, policy.operation_timeout, &cancel).await?,
                );
                let dest_storage = Arc::new(
                    open_existing(
                        &dest_path,
                        None,
                        StorageRole::Destination,
                        policy.operation_timeout,
                        &cancel,
                    )
                    .await?,
                );
                let ctx = CheckContext {
                    cancel: cancel.clone(),
                    src_storage,
                    dest_storage,
                    issues,
                    options: check_options,
                    auto_fix,
                };

                while let Some(msg) = walkdir_iter.next().await {
                    if cancel.is_cancelled() {
                        return Err(StorageError::Cancelled.into());
                    }
                    match msg {
                        StorageEntryMessage::Scanned(entry) => ctx.dispatch(entry, &broadcaster).await?,
                        StorageEntryMessage::Error {
                            path, entry, reason, ..
                        } => {
                            error!(
                                "[IntegrityCheck] Worker {}: Walkdir error for {}: {}",
                                worker_id,
                                path.display(),
                                reason
                            );
                            broadcaster
                                .broadcast(StorageEntryMessage::Error {
                                    event: ErrorEvent::IntegrityCheck,
                                    path,
                                    entry,
                                    reason,
                                })
                                .await?;
                        }
                        _ => {}
                    }
                }
                Ok(())
            }
            .instrument(span),
        );

        worker_handles.push(handle);
    }

    let mut failures = drain_phase(worker_handles).await;
    if !failures.is_empty() || cancel.is_cancelled() {
        walkdir_iter.close();
    }
    walkdir_iter.wait_for_producer().await;

    drop(broadcaster);

    // 丢弃缓冲由遍历流报告，已取出但未处理的条目由 worker 报告。末批完成后的请求不改写成功。
    failures.extend(finish_phase(consumer_handles).await.err());
    failures.extend(walkdir_iter.take_error().map(AppError::from));
    finish_check(&mut consumer_manager, &failures, &cancel).await;
    if let Some(error) = primary_failure(failures) {
        return Err(error);
    }

    let summary = consumer_manager.task_statistics().integrity_summary().await?;
    summary::print_integrity_check_result(issues.counts().await, summary, quick, auto_fix);

    info!("Integrity check completed");
    Ok(summary)
}

async fn finish_check(manager: &mut ConsumerManager, failures: &[AppError], cancel: &CancellationToken) {
    // 每个 worker 最多留下一个终止错误。每笔未确认写入都需保留路径，不能被主错误或取消遮蔽。
    let mut reported = false;
    for error in failures.iter().filter(|error| !error.is_confirmed_cancellation()) {
        if let AppError::StorageError(StorageError::LinkMetadataWrite { path, .. }) = error {
            manager
                .record_task_diagnostic(ErrorEvent::IntegrityCheck, path.as_str().into(), error.to_string())
                .await;
        } else if !reported {
            manager.record_task_error(error).await;
        }
        reported = true;
    }
    let cancelled = !reported
        && failures
            .first()
            .is_some_and(|error| error.is_user_cancellation(cancel.is_cancelled()));
    if !reported
        && !cancelled
        && let Some(error) = failures.first()
    {
        manager.record_task_error(error).await;
    }
    manager.end_lifecycle(cancelled).await;
}

/// 远程存储时间校验
///
/// 在目标远程存储上写入临时文件 → 读取 mtime → 删除 → 和 license_clock 比较差值。
/// 存储端 mtime 由服务端设置，客户端无法伪造，可作为可信外部时钟源。
/// 仅对远程存储（NFS/S3/CIFS）启用，本地存储自动跳过。
#[cfg(feature = "license")]
pub(crate) async fn verify_storage_time(dest_path: &str, limit: Duration, cancel: &CancellationToken) -> Result<()> {
    if cancel.is_cancelled() {
        return Err(StorageError::Cancelled.into());
    }
    if matches!(backend_kind_from_location(dest_path), BackendKind::Local) {
        return Ok(());
    }

    let license = match licensing::get_global_license() {
        Ok(l) => l,
        Err(_) => return Ok(()),
    };

    let license_clock = match license.license_clock {
        Some(clock) => clock,
        None => return Ok(()),
    };

    let dest_storage = match open_existing(dest_path, None, StorageRole::Destination, limit, cancel).await {
        Ok(s) => s,
        Err(error) if error.is_confirmed_cancellation() => return Err(error),
        Err(e) => {
            warn!("Storage time check: failed to create storage: {}", e);
            return Ok(());
        }
    };

    if cancel.is_cancelled() {
        return Err(StorageError::Cancelled.into());
    }
    // 探测会写入并清理临时文件，启动后必须等待收尾。
    let probe = probe_server_time(dest_storage.storage()).await;
    if let Err(error) = &probe {
        warn!(%error, path = ?error.path, cleanup = ?error.cleanup, "Storage time check: probe failed");
    }
    if cancel.is_cancelled() {
        return Err(StorageError::Cancelled.into());
    }
    let server_time = match probe {
        Ok(Some(mtime)) => match DateTime::from_timestamp((mtime.unix_nanos() / 1_000_000_000) as i64, 0) {
            Some(dt) => dt,
            None => return Ok(()),
        },
        Ok(None) | Err(_) => return Ok(()),
    };

    let gap = server_time.signed_duration_since(license_clock);
    let threshold = chrono::Duration::minutes(5);

    if gap > threshold || gap < -threshold {
        warn!("License verification failed");
        return Err(AppError::LicenseError(licensing::error::LicenseError::ClockRegression));
    }

    Ok(())
}

// ─────────────────────────────────────────────────
// 单元测试（H4：纯函数 helpers）
// ─────────────────────────────────────────────────

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    #[cfg(unix)]
    mod permissions;
    mod startup;
    #[cfg(unix)]
    mod symlinks;

    use data_mover::integrity::IntegritySide as NativeSide;
    use data_mover::model::{
        BackendSessionFailure, EntryOperationFailure, FailureClass, Operation, StoragePath, Transience,
    };
    use data_mover::storage::StorageRoleFailure;
    use std::error::Error;

    use super::*;

    use crate::scan::observe_path;
    use std::fs;

    async fn local_check(source: &Path, target: &Path) -> Result<CheckContext<Vec<u8>>> {
        Ok(CheckContext {
            cancel: CancellationToken::new(),
            src_storage: Arc::new(
                create_storage_for_role(&source.to_string_lossy(), None, false, StorageRole::Source).await?,
            ),
            dest_storage: Arc::new(
                create_storage_for_role(&target.to_string_lossy(), None, false, StorageRole::Destination).await?,
            ),
            issues: Arc::new(IssueOutput::new(Vec::new())),
            options: IntegrityCheckOptions::new(IntegrityCheckMode::Quick),
            auto_fix: true,
        })
    }

    #[tokio::test]
    async fn vanished_source_is_unverified_even_if_target_is_missing() -> Result<()> {
        let source = tempfile::tempdir()?;
        let target = tempfile::tempdir()?;
        let ctx = local_check(source.path(), target.path()).await?;
        let path = Path::new("file");
        fs::write(source.path().join(path), b"original")?;
        let entry = observe_path(ctx.src_storage.storage(), path).await?;
        fs::remove_file(source.path().join(path))?;
        for target_exists in [false, true] {
            if target_exists {
                fs::write(target.path().join(path), b"copy")?;
            }
            let (outcome, reason) = ctx.process_entry(&entry, path, "file").await?;
            assert_eq!(outcome, IntegrityOutcome::Unverified);
            assert!(reason.unwrap().to_string().contains("Source"));
        }
        Ok(())
    }

    #[tokio::test]
    async fn changed_source_invalidates_scan_before_reporting_missing_target() -> Result<()> {
        let source = tempfile::tempdir()?;
        let target = tempfile::tempdir()?;
        let ctx = local_check(source.path(), target.path()).await?;
        let path = Path::new("file");
        fs::write(source.path().join(path), b"original")?;
        let entry = observe_path(ctx.src_storage.storage(), path).await?;
        assert_eq!(
            ctx.process_entry(&entry, path, "file").await?.0,
            IntegrityOutcome::Missing
        );
        fs::write(source.path().join(path), b"new")?;
        assert_eq!(
            ctx.process_entry(&entry, path, "file").await?.0,
            IntegrityOutcome::Unverified
        );
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_quick_comparison_does_not_report_missing() -> Result<()> {
        let source = tempfile::tempdir()?;
        let target = tempfile::tempdir()?;
        let ctx = local_check(source.path(), target.path()).await?;
        let path = Path::new("file");
        fs::write(source.path().join(path), b"original")?;
        let entry = observe_path(ctx.src_storage.storage(), path).await?;
        ctx.cancel.cancel();
        let error = ctx.process_entry(&entry, path, "file").await.unwrap_err();
        assert!(error.is_confirmed_cancellation());
        assert!(ctx.issues.text().await.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_check_does_not_open_either_endpoint() -> Result<()> {
        let cancel = CancellationToken::new();
        cancel.cancel();
        let result = integrity_check(
            "cancel".into(),
            String::new(),
            "",
            "",
            false,
            false,
            String::new(),
            None,
            None,
            cancel,
            AppConfig::load(Some(include_str!("../../cli/src/resources/default_config.toml")), None)?,
        )
        .await;
        assert!(matches!(result, Err(AppError::StorageError(StorageError::Cancelled))));
        Ok(())
    }

    #[tokio::test]
    async fn missing_and_mismatched_targets_both_count_as_checked() -> Result<()> {
        let source = tempfile::tempdir()?;
        let target = tempfile::tempdir()?;
        std::fs::write(source.path().join("missing"), b"hello")?;
        std::fs::write(source.path().join("different"), b"hello")?;
        std::fs::write(target.path().join("different"), b"world!")?;
        let mut config = AppConfig::load(Some(include_str!("../../cli/src/resources/default_config.toml")), None)?;
        config.database.enabled = false;
        let report = integrity_check(
            "check-counts".into(),
            String::new(),
            &source.path().to_string_lossy(),
            &target.path().to_string_lossy(),
            false,
            false,
            String::new(),
            None,
            Some(2),
            CancellationToken::new(),
            config,
        )
        .await?;
        assert_eq!(
            (report.checked(), report.missing, report.mismatched, report.passed),
            (2, 1, 1, 0)
        );
        Ok(())
    }

    #[test]
    fn structured_data_mismatches_map_to_stable_labels() {
        let error = StorageError::MismatchData(vec![
            MismatchDataField::Size { src: 1, dest: 2 },
            MismatchDataField::Content { offset: 7 },
        ]);
        let (data, metadata) = mismatch_fields(&error).unwrap();
        assert_eq!(structured_mismatch_labels(data, metadata), vec!["size", "content"]);
    }

    #[test]
    fn structured_metadata_mismatches_map_to_stable_labels() {
        let error = StorageError::MismatchMeta(vec![
            MismatchMetaField::Mtime { src: 1, dest: 2 },
            MismatchMetaField::Mode {
                src: 0o644,
                dest: 0o755,
            },
        ]);
        let (data, metadata) = mismatch_fields(&error).unwrap();
        assert_eq!(structured_mismatch_labels(data, metadata), vec!["mtime", "mode"]);
    }

    #[test]
    fn mixed_mismatches_retain_both_kinds_of_evidence() {
        let error = StorageError::MismatchDataAndMeta {
            data: vec![MismatchDataField::Content { offset: 0 }],
            metadata: vec![MismatchMetaField::Mode {
                src: 0o600,
                dest: 0o644,
            }],
        };
        let (data, metadata) = mismatch_fields(&error).unwrap();
        assert_eq!(structured_mismatch_labels(data, metadata), ["content", "mode"]);
    }

    #[test]
    fn comparison_preserves_failure_side_and_cancellation() {
        let path = StoragePath::new("file").unwrap();
        for side in [NativeSide::Source, NativeSide::Destination] {
            let missing = side == NativeSide::Destination;
            assert_eq!(
                is_truly_missing(&StorageError::IntegrityMissing {
                    side,
                    path: path.clone()
                }),
                missing
            );
            for class in [
                FailureClass::NotFound,
                FailureClass::Cancelled,
                FailureClass::PermissionDenied,
            ] {
                let cause =
                    EntryOperationFailure::new(path.clone(), Operation::Read, class, Transience::Permanent, "failure")
                        .unwrap();
                let error = StorageError::IntegrityComparison {
                    path: path.clone(),
                    side,
                    source: StorageRoleFailure::Entry(cause),
                };
                assert!(error.source().unwrap().is::<StorageRoleFailure>());
                assert_eq!(is_truly_missing(&error), missing && class == FailureClass::NotFound);
                assert_eq!(error.is_cancelled(), class == FailureClass::Cancelled);
            }
            let cause = BackendSessionFailure::new(
                Operation::Observe,
                FailureClass::Cancelled,
                Transience::Permanent,
                "cancelled",
            )
            .unwrap();
            let error = StorageError::IntegrityComparison {
                path: path.clone(),
                side,
                source: StorageRoleFailure::Session(cause),
            };
            assert!(AppError::from(error).is_confirmed_cancellation());
        }
    }

    #[test]
    fn is_truly_missing_classifies_errors() {
        assert!(is_truly_missing(&StorageError::FileNotFound("/tmp/x".into())));
        assert!(is_truly_missing(&StorageError::DirectoryNotFound("/tmp/x".into())));
        assert!(!is_truly_missing(&StorageError::OperationError("nfs busy".into())));
        for (class, missing) in [(FailureClass::NotFound, true), (FailureClass::PermissionDenied, false)] {
            let native = EntryOperationFailure::new(
                StoragePath::new("file").unwrap(),
                Operation::Observe,
                class,
                Transience::Permanent,
                "native role failure",
            )
            .unwrap();
            assert_eq!(
                is_truly_missing(&StorageError::Role(StorageRoleFailure::Entry(native))),
                missing
            );
        }
    }
}
