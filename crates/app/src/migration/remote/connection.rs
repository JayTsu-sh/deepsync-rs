//! 建立连接、协商协议和鉴权，启动发送或接收会话，并收尾任务通知。

mod sender;

use super::inventory::directory_pages;
use crate::scan::source::WalkOptions;

use sender::{RemoteSenderSession, RemoteSenderSessionDeps};

use std::fs;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;

use crate::storage_factory::{StorageRole, create_storage_for_role, open_existing};
use data_mover::filter::parse_filter_expression;
use data_mover::redact_storage_url;
use data_mover::time_util::now_secs;
use rustls::pki_types::CertificateDer;
use task_model::{ErrorEvent, StorageEntryMessage, TargetRetention, TargetRetentionReason};
use tokio::sync::Mutex as AsyncMutex;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
use transport::error::TransportError;
use transport::message::{HandshakeResult, ProtocolHandshake, ReceiverMsg, SenderMsg, SessionConfig};
use transport::quic;
use transport::traits::SenderTransport;
use utils::app_config::AppConfig;
use utils::logger;

use super::receiver::receive;
use crate::config::{JobType, SyncJobConfig, redact_command_line};
use crate::consumer::stats::callback_state::CallbackState;
use crate::consumer::stats::{IncrementalStats, ProgressBar, StatisticConsumer, StatsKind};
use crate::error::{AppError, Result, StorageError};
use crate::job_execution::JobLease;
use crate::migration::settings::create_qos_manager;
use crate::migration::settings::parse_size;
use crate::storage_factory::read_policy;

/// 监听一个 Sender 连接。写出证书并在成功发送终态后等待连接关闭。
pub async fn serve(
    listen_addr: SocketAddr, dest_path: &str, tls_cert_out: &Path, token: Option<&str>, exclusive_target: bool,
) -> Result<()> {
    if exclusive_target && token.is_none_or(|value| value.trim().is_empty()) {
        return Err(AppError::ConfigError(
            "serve --exclusive-target 需要非空的 --token".into(),
        ));
    }
    let operation_timeout = read_policy(&AppConfig::fetch()?.scan).operation_timeout;
    let dest_storage = Arc::new(create_storage_for_role(dest_path, None, true, StorageRole::Destination).await?);
    info!("Created destination storage for: {}", redact_storage_url(dest_path));

    let (endpoint, cert_der) = quic::bind(listen_addr)?;

    // Sender 连接前需读取证书，因此必须在 accept 前写出。
    if let Err(e) = fs::write(tls_cert_out, &cert_der) {
        warn!(
            "无法写入 TLS 证书到 '{}': {}。Sender 侧将无法验证服务端身份。",
            tls_cert_out.display(),
            e
        );
    } else {
        info!(
            "Server TLS cert written to '{}'. Pass this to Sender: --tls-server-cert {}",
            tls_cert_out.display(),
            tls_cert_out.display()
        );
    }

    let receiver_transport = quic::accept_connection(&endpoint, operation_timeout).await?;
    info!("Accepted QUIC connection");
    receive(
        &receiver_transport,
        dest_storage,
        token,
        operation_timeout,
        exclusive_target,
    )
    .await?;

    // 等待 Sender 收到 AllDone 并关闭连接，避免退出时丢掉仍在发送队列里的终态。
    if timeout(operation_timeout, endpoint.wait_idle()).await.is_err() {
        endpoint.close(0u32.into(), b"session shutdown timeout");
        return Err(AppError::RemoteSessionIdle {
            phase: "connection close",
        });
    }

    info!("Receiver daemon completed");
    Ok(())
}

/// 发送清单前尚未授权目标操作，可以确认取消。已建立的连接仍由 `send` 关闭。
async fn setup_io<T, E: Into<AppError>>(
    cancel: &CancellationToken, budget: Duration, phase: &'static str,
    operation: impl Future<Output = std::result::Result<T, E>>,
) -> Result<T> {
    cancel
        .run_until_cancelled(timeout(budget, operation))
        .await
        .ok_or(StorageError::Cancelled)?
        .map_err(|_| AppError::RemoteSessionIdle { phase })?
        .map_err(Into::into)
}

/// 双进程全量同步，连接远端 Receiver。
///
/// 依次执行：QUIC 连接 → 握手协商 → Token 鉴权 → `SessionConfig`；随后文件列表发送与
/// 请求处理+Ack 收集并发运行（见模块文档）。
pub async fn send(
    config: &SyncJobConfig, remote_addr: &str, tls_cert_bytes: Option<&[u8]>, auth_token: Option<&str>,
    cancel: CancellationToken,
) -> Result<()> {
    let app_config = AppConfig::fetch()?;
    // 双进程只使用任务目录锁和本地检查点，通知直接投递，不依赖全局数据库配置。
    // raw 命令行已经丢失 argv 边界；按实际鉴权值脱敏，包含空格的 token 也不会残留。
    let command = match auth_token.filter(|token| !token.is_empty()) {
        Some(token) => config.raw_command_line.replace(token, "***"),
        None => config.raw_command_line.clone(),
    };
    // 先建立通知生命周期，连接、握手、鉴权及准入错误也进入最终报告。
    // 结构化统计报表（Sender 侧，复用本地 StatisticConsumer/IncrementalStats——
    //    双进程远端不分 full/incremental，报表形状本身就是 delta 语义，与 orchestrator
    //    的 ScanType 路由无关，统一用 JobType::IncrementalCopy）──
    let stats_consumer = Arc::new(AsyncMutex::new(StatisticConsumer {
        stats: StatsKind::Incremental(IncrementalStats::new(
            JobType::IncrementalCopy,
            config.job_id.clone(),
            redact_command_line(&command),
            logger::get_current_app_log_path(),
        )),
        progress_bar: ProgressBar::new(),
        callback_url: config.progress_callback_url.clone(),
        generation_commit_result: None,
        migration: None,
        pb_handle: None,
        scan_snapshot: None,
        callback: CallbackState::remote(),
    }));
    let callback_guard = StatisticConsumer::begin(stats_consumer.clone()).await;

    let qos_manager = create_qos_manager(config.qos.as_ref(), config.peak_qos_rate, config.iops);
    let filter_time_anchor = now_secs();
    info!(
        filter_time_anchor_epoch = filter_time_anchor,
        "Remote migration filter time selected"
    );
    let budget = read_policy(&app_config.scan).operation_timeout;
    let mut connection = None;
    // 收尾前始终保护检查点，抢锁失败也走统一的任务错误与终态通知。
    let mut lease = None;
    let result = async {
        lease = Some(JobLease::acquire(None, &config.job_id, &config.job_dir)?);
        if !config.source_cleanup.retains_source() {
            return Err(AppError::RemoteSourceCleanupUnavailable);
        }
        if config.packaged {
            return Err(AppError::ConfigError("双进程模式不支持打包迁移".into()));
        }
        if config.file_list.is_some() {
            return Err(AppError::ConfigError(
                "双进程模式不支持 --file-list，已拒绝扩大迁移范围".into(),
            ));
        }
        if config.delete_target && (config.r#match.is_some() || config.exclude.is_some()) {
            return Err(AppError::ConfigError(
                "--delete-target 需要完整源清单，不能与 match 或 exclude 过滤条件同时使用".into(),
            ));
        }
        info!("[Sender Remote] Connecting to Receiver at {}", remote_addr);

        // ── 1. 连接 QUIC ──
        let addr: SocketAddr = remote_addr
            .parse()
            .map_err(|e| AppError::CopyError(format!("Invalid remote address '{remote_addr}': {e}")))?;
        let server_cert = tls_cert_bytes.map(|b| CertificateDer::from(b.to_vec()));
        let connected = setup_io(
            &cancel,
            budget,
            "QUIC connect",
            quic::connect(addr, "localhost", server_cert),
        )
        .await?;
        let transport = &*connection.insert(connected);
        info!("[Sender Remote] Connected");

        // ── 2. 握手：协商协议版本与能力，不兼容则在发送任何 FilePage/CopyEntry 前中止 ──
        let copy_tags = setup_io(&cancel, budget, "Handshake", negotiate_handshake(transport)).await?;

        // ── 2.5 Token 鉴权：握手通过后、SessionConfig 之前，鉴权失败则中止连接 ──
        setup_io(&cancel, budget, "Auth", send_and_check_auth(transport, auth_token)).await?;

        // ── 3. 发送 SessionConfig ──
        setup_io(
            &cancel,
            budget,
            "SessionConfig",
            transport.send(SenderMsg::SessionConfig(SessionConfig {
                transfer_mode: config.transfer_mode,
                src_path: config.src_path.clone(),
                qos: config.qos.clone(),
                peak_qos_rate: config.peak_qos_rate,
                iops: config.iops,
                enable_integrity_check: config.enable_integrity_check,
                enable_acl: config.enable_acl,
                is_source_reserved: config.source_cleanup.retains_source(),
                block_size: config.block_size.clone(),
                delete_target: config.delete_target,
                delta_size_threshold: config.delta_size_threshold.clone(),
            })),
        )
        .await?;

        // ── 4. 创建源端 storage + directory_pages ──
        let block_size = match &config.block_size {
            Some(s) => Some(parse_size(s)?),
            None => None,
        };
        let src_storage = Arc::new(
            open_existing(
                &config.src_path,
                block_size.map(|s| s as u64),
                StorageRole::Source,
                read_policy(&app_config.scan).operation_timeout,
                &cancel,
            )
            .await?,
        );
        let match_expr = config.r#match.as_deref().map(parse_filter_expression).transpose()?;
        let exclude_expr = config.exclude.as_deref().map(parse_filter_expression).transpose()?;
        let walkdir_iter = directory_pages(
            &src_storage,
            WalkOptions {
                operation_timeout: Some(read_policy(&app_config.scan).operation_timeout),
                filter_time_anchor: Some(filter_time_anchor),
                match_expressions: match_expr,
                exclude_expressions: exclude_expr,
                concurrency: app_config.scan.concurrency,
                include_tags: app_config.scan.include_tags || copy_tags,
                ..Default::default()
            },
            config.enable_acl,
        )?;

        // ── 5. QoS 管理器；checkpoint lifecycle 由 negotiated session 持有 ──
        let checkpoint_path = std::path::PathBuf::from(&config.job_dir).join("remote_checkpoint.jsonl");

        // ── 6+7+8. 文件列表发送 与 请求处理+Ack收集 并发运行（流水线，无阶段 barrier） ──
        RemoteSenderSession::new(RemoteSenderSessionDeps {
            idle_timeout: budget,
            transport,
            src_storage: &src_storage,
            walkdir_iter: &walkdir_iter,
            mirror: config
                .delete_target
                .then(|| (config.src_path.as_str(), read_policy(&app_config.scan))),
            qos: qos_manager.as_ref(),
            checkpoint_path: &checkpoint_path,
            stats_consumer: &stats_consumer,
        })
        .run(&cancel)
        .await
    }
    .await;
    if let Some(ref qos) = qos_manager {
        qos.shutdown();
    }
    let connection_started = connection.is_some();
    let close = match connection {
        Some(transport) => transport.close().await,
        None => Ok(()),
    };
    if let Err(error) = &result
        && !matches!(error, AppError::DiagnosticJournalStopped { .. })
    {
        if config.delete_target && connection_started {
            let retention = TargetRetention::source_range(TargetRetentionReason::SourceDeletionUnconfirmed);
            let message = StorageEntryMessage::TargetPreserved {
                retention: Box::new(retention),
                reason: "镜像会话中断，尚未核验的范围保留，已发出的操作以实际回执为准".into(),
            };
            if let Err(report_error) = StatisticConsumer::record_message(&stats_consumer, &message).await {
                warn!(%report_error, "无法记录镜像保留范围");
            }
        }
        record_remote_task_failure(&stats_consumer, error.to_string()).await;
    }
    if let Err(error) = &close {
        record_remote_task_failure(&stats_consumer, error.to_string()).await;
    }
    let interrupted = cancel.is_cancelled() && result.is_err();
    StatisticConsumer::end_with_database(stats_consumer, callback_guard, None, interrupted).await;
    drop(lease);
    let summary = result?;
    close?;
    info!(
        "[Sender Remote] File list sent: {} pages, {} entries",
        summary.page_count, summary.advertised_entries
    );
    info!("[Sender Remote] {} transfer requests processed", summary.transfer_count);
    info!(
        "[Sender Remote] Complete: {} success, {} errors",
        summary.success_count, summary.error_count
    );
    finalize_run_result(summary.error_count)
}

async fn record_remote_task_failure(consumer: &Arc<AsyncMutex<StatisticConsumer>>, reason: String) {
    let mut state = consumer.lock().await;
    state.callback.task_error_count = state.callback.task_error_count.saturating_add(1);
    drop(state);
    let message = StorageEntryMessage::Diagnostic {
        event: ErrorEvent::Copy,
        path: Default::default(),
        reason,
    };
    if let Err(error) = StatisticConsumer::record_message(consumer, &message).await {
        warn!(%error, "Remote task diagnostic could not be retained");
    }
}

/// 双进程模式下 entry 级失败（部分或全部）不再影响进程退出码——与单进程语义对齐，
/// 改由终态报表 ERROR STATISTICS 与 HTTP 回调 `error_count` 承载（报表驱动，见 issue
/// #57 spec v3）。保留该函数与 `error_count>0` 时的日志，调用方（`run()`）结构不变。
///
/// ndx 级 redo 二次失败（`ReceiverMsg::Error`）与 Entry 级失败（`EntryError`）都计入
/// `error_count`，任一存在都会记录日志，但不再使 `main.rs` 的 `exit(1)` 生效。
fn finalize_run_result(error_count: u64) -> Result<()> {
    if error_count > 0 {
        warn!(
            "[Sender Remote] {} entry-level error(s) occurred; see ERROR STATISTICS report (exit code unaffected)",
            error_count
        );
    }
    Ok(())
}

// ============================================================
// 握手：协议版本与能力协商
// ============================================================

/// 发送 `Handshake` 并等待 Receiver 的 `HandshakeAck`。
///
/// 不兼容时 Receiver 会回 `Rejected`，此处直接返回错误，
/// 调用方（`run()`）不会再发送 `SessionConfig` 及后续任何 Phase 1 数据。
async fn negotiate_handshake(transport: &(dyn SenderTransport + 'static)) -> Result<bool> {
    transport
        .send(SenderMsg::Handshake(ProtocolHandshake::current()))
        .await?;
    match transport.recv().await {
        Some(ReceiverMsg::HandshakeAck(HandshakeResult::Accepted { features, copy_tags })) => {
            info!(
                "[Sender Remote] Handshake accepted, negotiated features: {:?}",
                features
            );
            Ok(copy_tags)
        }
        Some(ReceiverMsg::HandshakeAck(HandshakeResult::Rejected { reason })) => {
            Err(TransportError::IncompatibleProtocol { reason }.into())
        }
        Some(_) => Err(AppError::CopyError("Unexpected message during handshake".into())),
        None => Err(AppError::CopyError("Transport closed during handshake".into())),
    }
}

// ============================================================
// Token 鉴权
// ============================================================

/// 发送 `Auth` 并等待 Receiver 的 `AuthResult`
///
/// `auth_token` 为 `None` 时发送空字符串 token（兼容 Receiver 未配置 `--token` 的场景）；
/// 鉴权失败时直接返回错误，调用方不会再发送 `SessionConfig` 及后续任何数据。
async fn send_and_check_auth(transport: &(dyn SenderTransport + 'static), auth_token: Option<&str>) -> Result<()> {
    let token = auth_token.unwrap_or_default().to_string();
    transport.send(SenderMsg::Auth { token }).await?;
    match transport.recv().await {
        Some(ReceiverMsg::AuthResult { ok: true, .. }) => {
            info!("[Sender Remote] Auth accepted");
            Ok(())
        }
        Some(ReceiverMsg::AuthResult { ok: false, reason }) => Err(TransportError::AuthFailed {
            reason: reason.unwrap_or_else(|| "unknown reason".into()),
        }
        .into()),
        Some(_) => Err(AppError::CopyError("Unexpected message during auth".into())),
        None => Err(AppError::CopyError("Transport closed during auth".into())),
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests;
