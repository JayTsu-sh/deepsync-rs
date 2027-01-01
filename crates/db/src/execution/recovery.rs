//! 一次扫描内共享的连通性恢复窗口；探测入口可达不等于失败操作已恢复。
#[cfg(test)]
mod tests;
use super::{queries::check_scan_cancellation, serving};
use crate::{
    ClickHouseConfig, DatabaseError, Result,
    execution::transport::{ScanHttpCancellation, build_client},
};
use clickhouse::{Client, query::Query};
use rustc_hash::FxHashMap;
use std::{
    future::{Future, pending},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    select,
    sync::{Mutex, Notify, watch},
    time::{Instant, sleep, sleep_until, timeout, timeout_at},
};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use tracing::{debug, warn};

const PATH_PROBES: std::ops::RangeInclusive<u64> = 1..=3;
const RECOVERY_WINDOW: Duration = Duration::from_secs(3);
const PROBE_INTERVAL: Duration = Duration::from_secs(1);
const PROBE_TIMEOUT: Duration = Duration::from_secs(1);
const RETRY_DELAY: Duration = Duration::from_millis(50);
tokio::task_local! { static REQUEST_SCOPE: (ScanDatabaseExecution, u64, RequestSafety); }

#[derive(Clone, Copy)]
pub(crate) enum RequestSafety {
    ReadOnly,
    IdempotentWrite,
    IsolatedRestart,
    UnconfirmedWrite,
}

/// 水位与队列读取共享表级截止点。只限制发起请求，不取消在途读取。
#[derive(Clone, Copy)]
pub(super) struct ReplicaDeadline<'a> {
    pub(super) at: Instant,
    pub(super) table: &'a str,
}

impl ReplicaDeadline<'_> {
    pub(super) fn backoff(self, delay: Duration) -> Duration {
        delay.min(self.at.saturating_duration_since(Instant::now()))
    }

    pub(super) fn expired(table: String, source: Option<&Arc<DatabaseError>>) -> DatabaseError {
        match source {
            Some(source) => DatabaseError::ReplicaReadDeadline {
                table,
                source: source.clone(),
            },
            None => DatabaseError::ReplicaNotReady { table },
        }
    }

    pub(super) fn check(self, source: Option<&Arc<DatabaseError>>) -> Result<()> {
        if Instant::now() >= self.at {
            return Err(Self::expired(self.table.into(), source));
        }
        Ok(())
    }
}

#[derive(Default)]
struct Recovery {
    started: Option<Instant>,
    failed: FxHashMap<u64, Arc<DatabaseError>>,
    first_operation: Option<u64>,
}

struct Inner {
    origin: Instant,
    last_ack_millis: AtomicU64,
    next_operation: AtomicU64,
    monitoring: AtomicBool,
    recovering: AtomicBool,
    expired: AtomicBool,
    recovery: Mutex<Recovery>,
    changed: Notify,
    terminal: watch::Sender<Option<Arc<DatabaseError>>>,
    stopping: CancellationToken,
    transport: ScanHttpCancellation,
    probe: Client,
    probe_cluster: Option<String>,
    shard_probes: Option<[Client; 3]>,
    shard_users: AtomicU64,
}

#[derive(Clone)]
pub struct ScanDatabaseExecution {
    inner: Arc<Inner>,
    request_phase: Option<&'static str>,
}

pub struct ConnectivityWatch {
    stop: CancellationToken,
    task: AbortOnDropHandle<()>,
}

struct MonitorExit {
    execution: ScanDatabaseExecution,
    done: CancellationToken,
}

impl Drop for MonitorExit {
    fn drop(&mut self) {
        if !self.done.is_cancelled()
            && !self.execution.inner.stopping.is_cancelled()
            && self.execution.failure().is_none()
        {
            self.execution.inner.terminal.send_replace(Some(
                self.execution.recovery_cause(DatabaseError::ConnectivityMonitorStopped),
            ));
        }
    }
}

impl ConnectivityWatch {
    pub async fn finish(self) -> Result<()> {
        self.stop.cancel();
        self.task.await?;
        Ok(())
    }
}

pub(crate) async fn drop_before(deadline: Instant, drop: impl Future<Output = Result<()>>) -> Result<()> {
    // timeout_at 会先轮询内部 future。截止后不能再发起请求，包括等待同伴后才轮到的重试。
    timeout_at(deadline, async {
        if Instant::now() >= deadline {
            return pending().await;
        }
        drop.await
    })
    .await
    .map_err(|source| DatabaseError::ComparisonCleanupTimeout { source })?
}

impl ScanDatabaseExecution {
    /// 在真实请求首次报告失败时保存其阶段，其他 worker 观察到同一失败时沿用原阶段。
    pub fn with_request_phase(mut self, phase: &'static str) -> Self {
        self.request_phase = Some(phase);
        self
    }

    fn recovery_cause(&self, error: DatabaseError) -> Arc<DatabaseError> {
        match (self.request_phase, error) {
            (Some(_), DatabaseError::ScanRequestFailed { source }) => source,
            (Some(phase), error) => Arc::new(DatabaseError::RequestFailureInPhase {
                phase,
                source: Box::new(error),
            }),
            (None, error) => Arc::new(error),
        }
    }

    pub(crate) fn new(config: &ClickHouseConfig) -> Result<Self> {
        let mut probe = config.clone();
        probe.dial_timeout = probe.dial_timeout.min(1);
        probe.read_timeout = probe.read_timeout.min(1);
        let (terminal, _) = watch::channel(None);
        let probe = build_client(&probe, None)?.with_validation(false);
        let shard_probes = config
            .path_shard_dsns
            .as_ref()
            .map(|dsns| dsns.each_ref().map(|dsn| probe.clone().with_url(dsn)));
        Ok(Self {
            request_phase: None,
            inner: Arc::new(Inner {
                origin: Instant::now(),
                last_ack_millis: AtomicU64::new(0),
                // 0 为主入口，1..=3 为路径分片 HTTP 入口。业务请求另用独立编号。
                next_operation: AtomicU64::new(*PATH_PROBES.end() + 1),
                monitoring: AtomicBool::new(false),
                recovering: AtomicBool::new(false),
                expired: AtomicBool::new(false),
                recovery: Mutex::new(Recovery::default()),
                changed: Notify::new(),
                terminal,
                stopping: CancellationToken::new(),
                transport: ScanHttpCancellation::default(),
                probe,
                shard_probes,
                shard_users: AtomicU64::new(0),
                probe_cluster: config.cluster_name()?.map(str::to_owned),
            }),
        })
    }

    pub(crate) fn transport(&self) -> ScanHttpCancellation {
        self.inner.transport.clone()
    }
    pub fn begin_stop(&self) {
        self.inner.stopping.cancel();
        self.inner.transport.begin_stop();
        self.inner.changed.notify_waiters();
    }
    pub fn same_execution(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }
    pub fn failure(&self) -> Option<Arc<DatabaseError>> {
        self.inner.terminal.borrow().clone()
    }
    /// 耗尽窗口时仍未恢复的探测失败，供复制执行与其余独立失败一起交付。
    pub async fn unresolved_probe_failure(&self) -> Option<Arc<DatabaseError>> {
        if self.inner.expired.load(Ordering::Acquire) {
            self.inner.recovery.lock().await.failed.get(&0).cloned()
        } else {
            None
        }
    }
    #[cfg(test)]
    pub(crate) async fn recovery_started(&self) -> Option<Instant> {
        self.inner.recovery.lock().await.started
    }

    pub fn recovery_window(&self) -> Duration {
        if self.inner.expired.load(Ordering::Acquire) {
            RECOVERY_WINDOW
        } else {
            Duration::ZERO
        }
    }

    pub async fn failed(&self) -> Option<Arc<DatabaseError>> {
        let mut receiver = self.inner.terminal.subscribe();
        loop {
            if let Some(error) = receiver.borrow().clone() {
                return Some(error);
            }
            select! {
                () = self.inner.stopping.cancelled() => return self.failure(),
                changed = receiver.changed() => { if changed.is_err() { return None; } }
            }
        }
    }

    pub fn start_monitor(&self) -> Result<ConnectivityWatch> {
        if self.inner.monitoring.swap(true, Ordering::AcqRel) {
            return Err(DatabaseError::ConfigError(
                "ClickHouse execution already has a connectivity monitor".into(),
            ));
        }
        let stop = CancellationToken::new();
        let done = stop.clone();
        let execution = self.clone();
        let task = AbortOnDropHandle::new(tokio::spawn(async move {
            let _exit = MonitorExit {
                execution: execution.clone(),
                done: done.clone(),
            };
            execution.monitor(done).await;
        }));
        Ok(ConnectivityWatch { stop, task })
    }

    pub(crate) fn monitor_path_shards(&self) -> impl Drop + use<> {
        struct Active(Arc<Inner>);
        impl Drop for Active {
            fn drop(&mut self) {
                if self.0.shard_users.fetch_sub(1, Ordering::AcqRel) == 1 {
                    self.0.changed.notify_waiters();
                }
            }
        }
        self.inner.shard_users.fetch_add(1, Ordering::AcqRel);
        Active(self.inner.clone())
    }

    fn acknowledged(&self) {
        self.inner.last_ack_millis.store(
            u64::try_from(self.inner.origin.elapsed().as_millis()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }

    async fn recovered(&self, operation: u64) {
        if !PATH_PROBES.contains(&operation) {
            self.acknowledged();
        }
        self.resolve_operation(operation, true).await;
    }

    async fn resolve_operation(&self, operation: u64, acknowledged: bool) {
        if !self.inner.recovering.load(Ordering::Acquire) {
            return;
        }
        let mut state = self.inner.recovery.lock().await;
        if state.failed.remove(&operation).is_none() {
            return;
        }
        if state.first_operation == Some(operation) {
            state.first_operation = state.failed.keys().copied().min();
        }
        debug!(operation, acknowledged, unresolved_operations = ?state.failed.keys(), "ClickHouse recovery operation closed");
        if state.failed.is_empty() {
            if acknowledged && let Some(started) = state.started {
                tracing::info!(
                    recovery_ms = started.elapsed().as_millis(),
                    "ClickHouse connection recovery finished"
                );
            }
            *state = Recovery::default();
            self.inner.recovering.store(false, Ordering::Release);
            self.inner.changed.notify_waiters();
        }
    }

    async fn failed_operation(&self, operation: u64, error: Arc<DatabaseError>) {
        let mut state = self.inner.recovery.lock().await;
        if state.started.is_none() {
            let (error_class, server_code) = error.diagnostic_class();
            warn!(
                operation,
                execution_elapsed_ms = self.inner.origin.elapsed().as_millis(),
                error_class,
                server_code,
                "ClickHouse connection recovery started"
            );
        }
        state.started.get_or_insert_with(Instant::now);
        let cause = state.failed.entry(operation).or_insert_with(|| error.clone());
        if cause.request_was_not_sent() && !error.request_was_not_sent() {
            // 重试一旦可能已发出，不再用早先的连接拒绝代表这次操作。
            *cause = error;
        }
        state.first_operation.get_or_insert(operation);
        self.inner.recovering.store(true, Ordering::Release);
        self.inner.changed.notify_waiters();
    }

    async fn expire_if_due(&self) -> Option<Instant> {
        let state = self.inner.recovery.lock().await;
        let deadline = state.started.map(|start| start + RECOVERY_WINDOW);
        if deadline.is_some_and(|deadline| Instant::now() >= deadline)
            && self.failure().is_none()
            && let Some(cause) = state.first_operation.and_then(|id| state.failed.get(&id))
        {
            self.inner.expired.store(true, Ordering::Release);
            warn!(
                recovery_ms = state.started.map(|start| start.elapsed().as_millis()),
                unresolved_operations = ?state.failed.keys(),
                "ClickHouse connection recovery window exhausted"
            );
            self.inner.terminal.send_replace(Some(cause.clone()));
            self.inner.changed.notify_waiters();
        }
        deadline
    }

    /// 探针发出时可能仍有预算，返回时却已过期。未提交的 DDL 不得越过停止信号。
    pub(super) async fn confirm_ddl(&self, guard: impl Future<Output = Result<()>>) -> Result<()> {
        let result = select! {
            biased;
            // 同伴可能在探针期间恢复或开启下一轮故障，始终跟随执行域的当前窗口。
            () = self.wait_for_end() => None,
            result = guard => Some(result),
        };
        self.expire_if_due().await;
        if let Some(source) = self.failure() {
            return Err(DatabaseError::ScanRequestFailed { source });
        }
        if self.inner.stopping.is_cancelled() {
            return Err(DatabaseError::ScanCancelled);
        }
        match result {
            Some(Err(source)) if source.is_transient_connectivity_failure() => Err(DatabaseError::DdlGuardFailed {
                source: Box::new(source),
            }),
            Some(result) => result,
            None => Err(DatabaseError::ScanCancelled),
        }
    }

    async fn before_request(&self, operation: u64, snapshot_read: bool) -> Result<()> {
        loop {
            let changed = self.inner.changed.notified();
            if let Some(source) = self.failure() {
                return Err(DatabaseError::ScanRequestFailed { source });
            }
            if self.inner.stopping.is_cancelled() {
                return Err(DatabaseError::ScanCancelled);
            }
            // 已经开始的封存内不能互等。每个只读步骤仍受同一个终止信号和恢复窗口约束。
            if snapshot_read
                || !self.inner.recovering.load(Ordering::Acquire)
                || self.inner.recovery.lock().await.failed.contains_key(&operation)
            {
                return Ok(());
            }
            select! { () = self.inner.stopping.cancelled() => return Err(DatabaseError::ScanCancelled), () = changed => {} }
        }
    }

    /// 独占临时表由调用方在短期限内按对象补偿。沿用执行域的准入与取消，
    /// 但不为可被超时丢弃的 DROP 登记需要 3 秒恢复的操作，否则会阻塞同伴。
    pub(crate) async fn drop_temporary_once(&self, query: Query, deadline: Instant) -> Result<()> {
        check_scan_cancellation()?;
        let id = self.inner.next_operation.fetch_add(1, Ordering::Relaxed);
        drop_before(deadline, self.before_request(id, false)).await?;
        check_scan_cancellation()?;
        match drop_before(deadline, async { query.execute().await.map_err(DatabaseError::from) }).await {
            Ok(()) => {
                self.acknowledged();
                Ok(())
            }
            Err(error) if error.is_transient_connectivity_failure() && !self.inner.stopping.is_cancelled() => {
                Err(DatabaseError::ScanRequestFailed {
                    source: self.recovery_cause(error),
                })
            }
            result => result,
        }
    }

    // 直接返回内部 future，避免在每层嵌套请求中再次保存整份操作状态。
    pub(crate) fn request<T, F, Fut>(&self, safety: RequestSafety, operation: F) -> impl Future<Output = Result<T>>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        self.request_until(safety, None, operation)
    }

    pub(super) async fn request_until<T, F, Fut>(
        &self, safety: RequestSafety, deadline: Option<ReplicaDeadline<'_>>, mut operation: F,
    ) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        // 封存中的完整只读查询可直接重试并以自己的有效响应结算，后续复制积压不占用网络窗口。
        // 其余嵌套步骤仍由外层操作负责，尤其不能对结果未知的写直接重放。
        let parent = REQUEST_SCOPE
            .try_with(|(execution, id, kind)| self.same_execution(execution).then_some((*id, *kind)))
            .ok()
            .flatten();
        let snapshot_read = matches!(
            (parent, safety),
            (Some((_, RequestSafety::IsolatedRestart)), RequestSafety::ReadOnly)
        );
        if let Some((id, _)) = parent
            && !snapshot_read
        {
            if let Some(limit) = deadline {
                limit.check(None)?;
            }
            return match operation().await {
                Err(error) if error.is_transient_connectivity_failure() && !self.inner.stopping.is_cancelled() => {
                    let source = self.recovery_cause(error);
                    self.failed_operation(id, source.clone()).await;
                    Err(DatabaseError::ScanRequestFailed { source })
                }
                result => result,
            };
        }
        let id = self.inner.next_operation.fetch_add(1, Ordering::Relaxed);
        let mut first_failure = None;
        loop {
            let ready = if let Some(limit) = deadline {
                // 同伴恢复可能跨过表级时限。只结束自己的恢复记录，不能替同伴确认成功。
                match timeout_at(limit.at, self.before_request(id, snapshot_read)).await {
                    Ok(Err(error)) => Err(error),
                    Ok(Ok(())) if Instant::now() < limit.at => Ok(()),
                    _ => {
                        self.resolve_operation(id, false).await;
                        return Err(ReplicaDeadline::expired(limit.table.into(), first_failure.as_ref()));
                    }
                }
            } else {
                self.before_request(id, snapshot_read).await
            };
            if let Err(error) = ready {
                return Err(match first_failure {
                    Some(source) if self.request_phase.is_some() => DatabaseError::ScanRequestFailed { source },
                    _ => error,
                });
            }
            if (snapshot_read || deadline.is_some())
                && let Err(error) = check_scan_cancellation()
            {
                self.resolve_operation(id, false).await;
                return Err(error);
            }
            match REQUEST_SCOPE.scope((self.clone(), id, safety), operation()).await {
                Ok(result) => {
                    self.recovered(id).await;
                    return Ok(result);
                }
                Err(error) if error.is_transient_connectivity_failure() && !self.inner.stopping.is_cancelled() => {
                    let not_sent = error.request_was_not_sent();
                    let current = self.recovery_cause(error);
                    let source = first_failure.get_or_insert_with(|| current.clone());
                    if source.request_was_not_sent() && !not_sent {
                        *source = current;
                    }
                    let source = Arc::clone(source);
                    self.failed_operation(id, source.clone()).await;
                    if matches!(safety, RequestSafety::UnconfirmedWrite) && !not_sent {
                        warn!(
                            operation = id,
                            "ClickHouse statement outcome is unconfirmed; automatic replay is disabled"
                        );
                        self.wait_for_end().await;
                        return Err(DatabaseError::ScanRequestFailed { source });
                    }
                    select! {
                        () = self.inner.stopping.cancelled() => return Err(DatabaseError::ScanRequestFailed { source }),
                        () = sleep(deadline.map_or(RETRY_DELAY, |limit| limit.backoff(RETRY_DELAY))) => {},
                    }
                    self.expire_if_due().await;
                }
                Err(error) => {
                    // 只读操作明确结束后不再等待恢复。隔离封存失败后不会发布任何快照。子请求可能已登记同一 id，
                    // 即使并行的另一侧先返回明确错误，封存结束也要释放自己的记录。
                    if matches!(safety, RequestSafety::ReadOnly | RequestSafety::IsolatedRestart)
                        || first_failure.as_ref().is_some_and(|e| e.request_was_not_sent())
                    {
                        self.resolve_operation(id, false).await;
                    }
                    return Err(error);
                }
            }
        }
    }

    pub async fn settle_failure(&self, error: DatabaseError) -> DatabaseError {
        if !error.is_transient_connectivity_failure() || self.inner.stopping.is_cancelled() {
            return error;
        }
        let source = self.recovery_cause(error);
        let id = self.inner.next_operation.fetch_add(1, Ordering::Relaxed);
        self.failed_operation(id, source.clone()).await;
        self.wait_for_end().await;
        DatabaseError::ScanRequestFailed { source }
    }

    pub(crate) async fn wait_for_end(&self) {
        loop {
            let changed = self.inner.changed.notified();
            let deadline = self.expire_if_due().await;
            if self.failure().is_some() || self.inner.stopping.is_cancelled() {
                return;
            }
            let deadline = deadline.unwrap_or_else(|| Instant::now() + RECOVERY_WINDOW);
            select! { () = self.inner.stopping.cancelled() => return, () = sleep_until(deadline) => {}, () = changed => {} }
        }
    }

    async fn monitor(&self, done: CancellationToken) {
        let mut next_probe = Instant::now() + PROBE_INTERVAL;
        loop {
            if self.inner.shard_probes.is_some()
                && self.inner.shard_users.load(Ordering::Acquire) == 0
                && self.inner.recovering.load(Ordering::Acquire)
            {
                // 普通全量写入结束后释放探测票据，不清除业务请求的独立失败。
                for id in PATH_PROBES {
                    self.resolve_operation(id, false).await;
                }
            }
            let deadline = self.expire_if_due().await;
            if self.failure().is_some() || self.inner.stopping.is_cancelled() {
                return;
            }
            let wake = deadline.map_or(next_probe, |deadline| deadline.min(next_probe));
            select! { () = done.cancelled() => return, () = self.inner.stopping.cancelled() => return, () = self.inner.changed.notified() => continue, () = sleep_until(wake) => {} }
            if Instant::now() < next_probe {
                continue;
            }
            self.expire_if_due().await;
            if self.failure().is_some() {
                return;
            }
            let elapsed = u64::try_from(self.inner.origin.elapsed().as_millis()).unwrap_or(u64::MAX);
            let idle = elapsed.saturating_sub(self.inner.last_ack_millis.load(Ordering::Relaxed));
            // 分片写入的业务应答不能证明独立主入口可用。
            let primary = self.inner.shard_users.load(Ordering::Acquire) > 0
                || Duration::from_millis(idle) >= PROBE_INTERVAL
                || self.inner.recovering.load(Ordering::Acquire);
            let remaining = deadline.map_or(PROBE_TIMEOUT, |deadline| {
                deadline.saturating_duration_since(Instant::now()).min(PROBE_TIMEOUT)
            });
            let probes = async {
                let main = async {
                    if primary {
                        self.probe_endpoint(0, self.probe_query(), remaining).await;
                    }
                };
                let paths = async {
                    if self.inner.shard_users.load(Ordering::Acquire) > 0
                        && let Some([a, b, c]) = &self.inner.shard_probes
                    {
                        // 入口可达性独立于集群内部复制链路。三个请求并行，共用同一剩余预算。
                        tokio::join!(
                            self.probe_endpoint(1, a.query("SELECT toUInt8(1)"), remaining),
                            self.probe_endpoint(2, b.query("SELECT toUInt8(1)"), remaining),
                            self.probe_endpoint(3, c.query("SELECT toUInt8(1)"), remaining),
                        );
                    }
                };
                tokio::join!(main, paths);
            };
            select! {
                () = done.cancelled() => return,
                () = self.inner.stopping.cancelled() => return,
                () = probes => {}
            }
            next_probe = Instant::now() + PROBE_INTERVAL;
        }
    }

    async fn probe_endpoint(&self, id: u64, query: Query, remaining: Duration) {
        let started = Instant::now();
        let result = timeout(remaining, query.fetch_one::<u8>()).await;
        if id != 0 && self.inner.shard_users.load(Ordering::Acquire) == 0 {
            return;
        }
        let error = match result {
            Ok(Ok(value)) => match serving::check_coverage(value) {
                Ok(()) => return self.recovered(id).await,
                Err(error) => error,
            },
            Ok(Err(error)) => DatabaseError::from(error),
            Err(source) => DatabaseError::ProbeTimeout { source },
        };
        warn!(
            probe = id,
            probe_ms = started.elapsed().as_millis(),
            "ClickHouse connectivity probe failed"
        );
        if error.is_transient_connectivity_failure() {
            self.failed_operation(id, self.recovery_cause(error)).await;
        } else {
            self.resolve_operation(id, false).await;
            self.inner.terminal.send_if_modified(|current| {
                if current.is_some() {
                    return false;
                }
                *current = Some(self.recovery_cause(error));
                true
            });
        }
    }

    fn probe_query(&self) -> Query {
        match &self.inner.probe_cluster {
            None => self.inner.probe.query("SELECT 1"),
            Some(cluster) => serving::probe(&self.inner.probe, cluster)
                .with_option("receive_timeout", "1")
                .with_option("send_timeout", "1")
                .with_option("max_execution_time", "1"),
        }
    }
}
