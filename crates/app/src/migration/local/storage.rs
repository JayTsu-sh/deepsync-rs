//! 单进程工作线程的存储连接、挂载限流、重试与平台准入。
use super::receiver::LocalCopyExecutor;
use crate::error::{AppError, Result, StorageError};
#[cfg(windows)]
use crate::storage_factory::backend_kind_from_location;
use crate::storage_factory::{StorageContext, StorageRole, create_storage_for_role, open_existing};
#[cfg(windows)]
use data_mover::model::BackendKind;
use data_mover::model::Transience;
use data_mover::traversal::ScanFailureSignal;
use std::sync::Arc;
use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
#[cfg(windows)]
use windows_sys::Win32::Foundation::CloseHandle;
#[cfg(windows)]
use windows_sys::Win32::Security::GetTokenInformation;
#[cfg(windows)]
use windows_sys::Win32::Security::TOKEN_QUERY;
#[cfg(windows)]
use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

/// 同一 worker 持有的一对源和目标存储。
pub(super) struct StoragePair {
    src_storage: Arc<StorageContext>,
    dest_storage: Arc<StorageContext>,
}

#[derive(Clone, Copy)]
pub(super) struct MountOptions {
    pub block_size: Option<usize>,
    pub source_timeout: Duration,
}

impl StoragePair {
    async fn new(src_path: &str, dest_path: &str, options: MountOptions, cancel: &CancellationToken) -> Result<Self> {
        let block_size_u64 = options.block_size.map(|s| s as u64);
        // 根据传入的src_path创建storage pool
        let src_storage = Arc::new(
            open_existing(
                src_path,
                block_size_u64,
                StorageRole::Source,
                options.source_timeout,
                cancel,
            )
            .await?,
        );
        // 根据传入的dest_path创建storage pool，如果目标目录不存在则自动创建
        let dest_storage =
            Arc::new(create_storage_for_role(dest_path, block_size_u64, true, StorageRole::Destination).await?);
        info!(
            "Created source and destination storage, block_size: {:?}",
            options.block_size
        );

        Ok(Self {
            src_storage,
            dest_storage,
        })
    }

    pub fn get_src_storage(&self) -> &Arc<StorageContext> {
        &self.src_storage
    }

    pub fn get_dest_storage(&self) -> &Arc<StorageContext> {
        &self.dest_storage
    }
}
#[cfg(windows)]
pub(super) fn report_local_privileges(source: &str, destination: &str) {
    if matches!(backend_kind_from_location(source), BackendKind::Local)
        && matches!(backend_kind_from_location(destination), BackendKind::Local)
    {
        match check_admin_privileges() {
            Ok(true) => println!("✓ Running with administrator privileges\n"),
            Ok(false) => {
                eprintln!("⚠ Warning: Not running with administrator privileges");
                eprintln!("   It is recommended to rerun this program as an administrator\n");
            }
            Err(e) => eprintln!("⚠ Unable to check privilege status: {}", e),
        }
    }
}

#[cfg(windows)]
fn check_admin_privileges() -> Result<bool> {
    #[allow(unsafe_code)]
    unsafe {
        let mut token_handle = std::ptr::null_mut();

        // 打开当前进程的令牌
        let result = OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token_handle);

        if result == 0 {
            return Err(AppError::CopyError("无法打开进程令牌，可能是权限不足".to_string()));
        }

        let mut elevation = [0u8; 4];
        let mut return_length: u32 = 0;

        const TOKEN_ELEVATION: i32 = 20;

        let result = GetTokenInformation(
            token_handle,
            TOKEN_ELEVATION,
            elevation.as_mut_ptr() as *mut _,
            elevation.len() as u32,
            &mut return_length,
        );

        let _ = CloseHandle(token_handle);

        if result != 0 {
            let is_elevated = u32::from_ne_bytes(elevation) != 0;
            Ok(is_elevated)
        } else {
            Err(AppError::CopyError("无法获取令牌信息，可能是权限不足".to_string()))
        }
    }
}

/// `StoragePair` 创建失败后的最大重试次数
const STORAGE_PAIR_MAX_RETRIES: usize = 3;

/// 同时创建 NFS `StoragePair`（mount）的最大并发数。
/// 设为 2：nfs-rs 在 Windows 上绑定特权端口（<1024）时，并发量过大会导致端口
/// 竞争和 `TIME_WAIT` 积累，最终 WSAEADDRINUSE；限制并发可显著降低冲突概率。
const NFS_MOUNT_CONCURRENCY: usize = 2;

/// 非 NFS 协议（CIFS/SMB、S3、本地）的 mount/connect 阶段并发上限。
/// SMB 无特权端口约束，S3 无握手开销，应远大于典型 `copy_concurrency` 以让所有 worker
/// 的握手并行完成（SMB 协议设计支持上千客户端同时连接，不会被 server 视作压力）。
const NON_NFS_MOUNT_CONCURRENCY: usize = 32;

/// 根据 storage URL 返回 mount/connect 阶段的最大并发数。
///
/// URL scheme 比较按 RFC 3986 是 case-insensitive 的（"NFS://"、"Nfs://"
/// 与 "nfs://" 等价），所以 prefix 比较走 ASCII 不区分大小写，避免上层
/// 配置或 URL 解析器返回非小写时误走 `NON_NFS` 并发上限，进而触发 nfs-rs
/// 特权端口 `TIME_WAIT` 拥塞。
fn mount_concurrency_for(path: &str) -> usize {
    const NFS_PREFIX: &str = "nfs://";
    if path.len() >= NFS_PREFIX.len() && path[..NFS_PREFIX.len()].eq_ignore_ascii_case(NFS_PREFIX) {
        NFS_MOUNT_CONCURRENCY
    } else {
        NON_NFS_MOUNT_CONCURRENCY
    }
}

/// 返回 src 和 dest 的 mount 并发上限的较小值（双方都受限时按更紧的那一侧走）。
pub(super) fn mount_concurrency_for_pair(src_path: &str, dest_path: &str) -> usize {
    std::cmp::min(mount_concurrency_for(src_path), mount_concurrency_for(dest_path))
}

/// 每个角色独立统计启动结果，共用同一个挂载信号量。
#[derive(Default)]
pub(super) struct MountProgress {
    done: AtomicUsize,
    started: AtomicUsize,
}

impl MountProgress {
    pub(super) fn attempt(self: &Arc<Self>) -> MountAttempt {
        MountAttempt(self.clone())
    }
}

/// 在 spawn 前登记，即使任务在首次轮询前退出也能完成计数。
pub(super) struct MountAttempt(Arc<MountProgress>);

impl MountAttempt {
    pub(super) async fn initialize(
        self, semaphore: &Semaphore, src: &str, dest: &str, options: MountOptions, label: &str,
        cancel: Option<&CancellationToken>,
    ) -> Result<StoragePair> {
        let pair = create_storage_pair_with_retry(semaphore, src, dest, options, label, cancel)
            .await
            .inspect_err(|error| tracing::error!("{label}: Failed to create StoragePair: {error}"))?;
        self.0.started.fetch_add(1, Ordering::Relaxed);
        Ok(pair)
    }
}

impl Drop for MountAttempt {
    fn drop(&mut self) {
        self.0.done.fetch_add(1, Ordering::Release);
    }
}

pub(super) async fn wait_for_mount_init(pools: &[(&MountProgress, &str)], expected: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let all_done = pools
            .iter()
            .all(|(pool, _)| pool.done.load(Ordering::Acquire) >= expected);
        if all_done || tokio::time::Instant::now() > deadline {
            let mut all_alive = true;
            for &(pool, label) in pools {
                let count = pool.started.load(Ordering::Acquire);
                if count < expected {
                    warn!("{} startup degraded: {}/{} alive", label, count, expected);
                    all_alive = false;
                } else {
                    info!("All {} started successfully: {}/{}", label, count, expected);
                }
            }
            if all_alive && pools.len() > 1 {
                info!("All workers started successfully");
            }
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// 带限流和退避重试的 `StoragePair` 创建
///
/// 通过 semaphore 限制同时进行 NFS mount 的并发数，
/// 失败时指数退避重试，避免 portmapper 被突发请求打满。
pub(super) async fn create_storage_pair_with_retry(
    semaphore: &Semaphore, src_path: &str, dest_path: &str, options: MountOptions, worker_label: &str,
    cancel: Option<&CancellationToken>,
) -> Result<StoragePair> {
    let cancel = cancel.cloned().unwrap_or_default();
    let initialize = async {
        let mut last_error = None;

        for attempt in 0..=STORAGE_PAIR_MAX_RETRIES {
            let permit = semaphore
                .acquire()
                .await
                .map_err(|_| AppError::ConfigError("Mount semaphore closed".to_string()))?;

            match StoragePair::new(src_path, dest_path, options, &cancel).await {
                Ok(pair) => {
                    if attempt > 0 {
                        info!(
                            "{}: StoragePair created successfully after {} retries",
                            worker_label, attempt
                        );
                    }
                    return Ok(pair);
                }
                // 静默挂载已耗尽检测时限，不能再叠加多轮完整超时和退避。
                Err(
                    error @ AppError::StorageError(
                        StorageError::StorageOpenTimeout { .. } | StorageError::ConfigError(_),
                    ),
                ) => return Err(error),
                Err(AppError::StorageError(StorageError::BackendConnect(error)))
                    if error.is_not_compiled()
                        || error
                            .session_failure()
                            .is_some_and(|failure| failure.transience() == Transience::Permanent) =>
                {
                    return Err(StorageError::BackendConnect(error).into());
                }
                Err(e) => {
                    warn!(
                        "{}: StoragePair creation failed (attempt {}/{}): {}",
                        worker_label,
                        attempt + 1,
                        STORAGE_PAIR_MAX_RETRIES + 1,
                        e
                    );
                    last_error = Some(e);
                    // 显式释放 permit 后再进入退避等待，避免退避期间占用 mount 槽位
                    drop(permit);

                    if attempt < STORAGE_PAIR_MAX_RETRIES {
                        // 使用较长的退避：nfs-rs 绑定特权端口失败后端口进入 TIME_WAIT，
                        // 过短的退避（200ms）无法避开同一端口被再次选中。
                        // 2s/4s/8s 给 nfs-rs 更大概率在下次尝试时随机到可用端口。
                        let backoff_ms = 2000u64 * (1u64 << attempt);
                        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    }
                }
            }
        }

        Err(last_error.unwrap_or_else(|| {
            AppError::ConfigError(format!("{worker_label}: StoragePair creation exhausted all retries"))
        }))
    };
    tokio::select! {
        biased;
        () = cancel.cancelled() => Err(StorageError::Cancelled.into()),
        result = initialize => result,
    }
}

#[cfg(test)]
mod mount_concurrency_tests {
    use super::{NFS_MOUNT_CONCURRENCY, NON_NFS_MOUNT_CONCURRENCY, mount_concurrency_for, mount_concurrency_for_pair};

    #[tokio::test]
    async fn startup_counts_dropped_cancelled_and_ready_attempts_once() -> super::Result<()> {
        use super::{Arc, CancellationToken, MountProgress, Ordering, Semaphore};
        let pool = Arc::new(MountProgress::default());
        let dir = tempfile::tempdir()?;
        let path = dir.path().to_string_lossy();
        let sem = Semaphore::new(1);
        let options = super::MountOptions {
            block_size: None,
            source_timeout: std::time::Duration::from_secs(1),
        };
        drop(pool.attempt());
        let cancelled = CancellationToken::new();
        cancelled.cancel();
        assert!(
            pool.attempt()
                .initialize(&sem, &path, &path, options, "cancelled", Some(&cancelled))
                .await
                .is_err()
        );
        pool.attempt()
            .initialize(&sem, &path, &path, options, "ready", None)
            .await?;
        assert_eq!(pool.done.load(Ordering::Acquire), 3);
        assert_eq!(pool.started.load(Ordering::Acquire), 1);
        Ok(())
    }

    #[test]
    fn nfs_path_uses_nfs_quota() {
        assert_eq!(
            mount_concurrency_for("nfs://10.0.0.1:2049/export"),
            NFS_MOUNT_CONCURRENCY
        );
    }

    #[test]
    fn smb_path_uses_non_nfs_quota() {
        assert_eq!(
            mount_concurrency_for("smb://user:pwd@10.0.0.1/share"),
            NON_NFS_MOUNT_CONCURRENCY
        );
    }

    #[test]
    fn s3_and_local_paths_use_non_nfs_quota() {
        assert_eq!(
            mount_concurrency_for("s3://ak:sk@bucket.host/p"),
            NON_NFS_MOUNT_CONCURRENCY
        );
        assert_eq!(mount_concurrency_for("C:\\path\\to\\dir"), NON_NFS_MOUNT_CONCURRENCY);
        assert_eq!(mount_concurrency_for("/abs/path"), NON_NFS_MOUNT_CONCURRENCY);
    }

    #[test]
    fn nfs_scheme_is_case_insensitive() {
        // RFC 3986: scheme is case-insensitive. Accept upper/mixed case so a
        // config file with "NFS://…" doesn't silently bypass the portmapper guard.
        assert_eq!(mount_concurrency_for("NFS://10.0.0.1/export"), NFS_MOUNT_CONCURRENCY);
        assert_eq!(mount_concurrency_for("Nfs://10.0.0.1/export"), NFS_MOUNT_CONCURRENCY);
        assert_eq!(mount_concurrency_for("nFs://10.0.0.1/export"), NFS_MOUNT_CONCURRENCY);
    }

    #[test]
    fn pair_uses_minimum_of_both_sides() {
        // 同协议：取该协议容量
        assert_eq!(
            mount_concurrency_for_pair("nfs://a/x", "nfs://b/y"),
            NFS_MOUNT_CONCURRENCY
        );
        assert_eq!(
            mount_concurrency_for_pair("smb://u:p@a/x", "smb://u:p@b/y"),
            NON_NFS_MOUNT_CONCURRENCY
        );
        // 混合：取较紧的一侧（NFS）
        assert_eq!(
            mount_concurrency_for_pair("nfs://a/x", "smb://u:p@b/y"),
            NFS_MOUNT_CONCURRENCY
        );
        assert_eq!(
            mount_concurrency_for_pair("smb://u:p@a/x", "nfs://b/y"),
            NFS_MOUNT_CONCURRENCY
        );
    }
}

/// 收束已启动的接收端初始化；源故障必须能打断挂载等待。
pub(super) async fn collect_controlled_receivers(
    mut mounts: JoinSet<Result<LocalCopyExecutor>>, source_guard: &ScanFailureSignal, task_cancel: &CancellationToken,
) -> (Vec<LocalCopyExecutor>, Option<AppError>) {
    let mut executors = Vec::new();
    let mut failure = None;
    let mut source_seen = false;
    while !mounts.is_empty() {
        tokio::select! {
            biased;
            () = source_guard.failed(), if !source_seen => {
                source_seen = true;
                task_cancel.cancel();
            }
            result = mounts.join_next() => {
                let Some(result) = result else { break };
                match result.unwrap_or_else(|error| Err(error.into())) {
                    Ok(executor) => executors.push(executor),
                    // 同一共享取消产生的派生错误不冒充新的挂载原因。
                    Err(error) if error.storage_error().is_some_and(StorageError::is_cancelled) => {}
                    Err(error) => { failure.get_or_insert(error); task_cancel.cancel(); }
                }
            }
        }
    }
    // 即使源故障早于任何mount的准入，也保留同一共享取消事实。
    if source_guard.failure().is_some() {
        task_cancel.cancel();
    }
    (executors, failure)
}
