//! 单进程工作线程的存储连接、挂载限流、重试与平台准入。
use crate::error::{AppError, Result, StorageError};
#[cfg(windows)]
use crate::storage_factory::backend_kind_from_location;
use crate::storage_factory::{StorageContext, StorageRole, create_storage_for_role};
#[cfg(windows)]
use data_mover::model::BackendKind;
use std::sync::Arc;
use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
use tokio::sync::Semaphore;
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

impl StoragePair {
    async fn new(src_path: &str, dest_path: &str, block_size: Option<usize>) -> Result<Self> {
        let block_size_u64 = block_size.map(|s| s as u64);
        // 根据传入的src_path创建storage pool
        let src_storage =
            Arc::new(create_storage_for_role(src_path, block_size_u64, false, StorageRole::Source).await?);
        // 根据传入的dest_path创建storage pool，如果目标目录不存在则自动创建
        let dest_storage =
            Arc::new(create_storage_for_role(dest_path, block_size_u64, true, StorageRole::Destination).await?);
        info!("Created source and destination storage, block_size: {:?}", block_size);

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

/// 等待所有 worker 完成 mount 初始化，输出存活汇总
///
/// 使用 countdown latch：每个 worker mount 完成（无论成功/失败）后 `done_counter` +1，
/// 等到所有 pool 的 done 计数都达到 expected 后汇总。
pub(super) async fn wait_for_mount_init(pools: &[(&AtomicUsize, &AtomicUsize, &str)], expected: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let all_done = pools
            .iter()
            .all(|(done, _, _)| done.load(Ordering::Acquire) >= expected);
        if all_done || tokio::time::Instant::now() > deadline {
            let mut all_alive = true;
            for &(_, alive, label) in pools {
                let count = alive.load(Ordering::Acquire);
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
    semaphore: &Semaphore, src_path: &str, dest_path: &str, block_size: Option<usize>, worker_label: &str,
    cancel: Option<&CancellationToken>,
) -> Result<StoragePair> {
    let initialize = async {
        let mut last_error = None;

        for attempt in 0..=STORAGE_PAIR_MAX_RETRIES {
            let permit = semaphore
                .acquire()
                .await
                .map_err(|_| AppError::ConfigError("Mount semaphore closed".to_string()))?;

            match StoragePair::new(src_path, dest_path, block_size).await {
                Ok(pair) => {
                    if attempt > 0 {
                        info!(
                            "{}: StoragePair created successfully after {} retries",
                            worker_label, attempt
                        );
                    }
                    return Ok(pair);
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
    match cancel {
        Some(cancel) => tokio::select! {
            biased;
            () = cancel.cancelled() => Err(StorageError::Cancelled.into()),
            result = initialize => result,
        },
        None => initialize.await,
    }
}

#[cfg(test)]
mod mount_concurrency_tests {
    use super::{NFS_MOUNT_CONCURRENCY, NON_NFS_MOUNT_CONCURRENCY, mount_concurrency_for, mount_concurrency_for_pair};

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
