//! NFSv4.0 矩阵运行目录的排他创建、归属核验和清理。
use std::fs::File;
use std::io::ErrorKind;
use std::num::NonZeroUsize;
use std::path::Path;

use data_mover::model::{EntryKind, FailureClass, StoragePath};
use data_mover::storage::{
    BackendConfig, DeleteTreeItem, DeleteTreeRequest, DeleteTreeTerminalFailure, Namespace, NfsBackendConfig, Storage,
    StorageRoleFailure, connect_backend, delete_tree,
};
use nfs_rs::{Mount, Nfs4ErrorCode, NfsError, OperationOutcome, parse_url_and_mount};
use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;
use tokio_util::sync::CancellationToken;

use super::diagnostic::{Cause, record};
use super::{MatrixError, check_nfs_cleanup, nfs40_run_path};

const DATA: &str = "single-process-matrix";

#[derive(Serialize, Deserialize)]
struct Receipt {
    mount: String,
    root: String,
    run_handle: Vec<u8>,
    data_handle: Vec<u8>,
}

impl Receipt {
    fn save(&self, path: &Path) -> Result<(), MatrixError> {
        let parent = path.parent().ok_or(MatrixError::Usage)?;
        let mut file = NamedTempFile::new_in(parent)?;
        serde_json::to_writer(file.as_file_mut(), self)?;
        file.as_file().sync_all()?;
        file.persist_noclobber(path).map_err(|error| error.error)?;
        File::open(parent)?.sync_all()?;
        Ok(())
    }

    fn load(path: &Path, mount: &str, root: &StoragePath) -> Result<Self, MatrixError> {
        let receipt: Self = serde_json::from_reader(File::open(path)?)?;
        if receipt.mount != mount
            || receipt.root != root.as_str()
            || receipt.run_handle.is_empty()
            || receipt.data_handle.is_empty()
        {
            return Err(MatrixError::NfsOwnership);
        }
        Ok(receipt)
    }
}

fn native_cause(error: &NfsError) -> Cause {
    let transport = error.transport_error_kind();
    let unreachable = matches!(
        transport,
        Some(
            ErrorKind::NetworkUnreachable
                | ErrorKind::HostUnreachable
                | ErrorKind::NetworkDown
                | ErrorKind::AddrNotAvailable
        )
    );
    let class = match error {
        error if error.is_server_busy() => FailureClass::Throttled,
        error if error.is_exist() => FailureClass::Conflict,
        NfsError::Nfs4(Nfs4ErrorCode::NFS4ERR_NOTEMPTY) => FailureClass::Conflict,
        error if error.is_not_found() => FailureClass::NotFound,
        _ if transport == Some(ErrorKind::TimedOut) => FailureClass::Timeout,
        _ if unreachable || error.is_connection_lost() => FailureClass::Connectivity,
        NfsError::Nfs4(Nfs4ErrorCode::NFS4ERR_ACCESS | Nfs4ErrorCode::NFS4ERR_PERM | Nfs4ErrorCode::NFS4ERR_ROFS) => {
            FailureClass::PermissionDenied
        }
        NfsError::Nfs4(Nfs4ErrorCode::NFS4ERR_NOSPC | Nfs4ErrorCode::NFS4ERR_DQUOT) => FailureClass::Capacity,
        NfsError::InvalidInput(_) => FailureClass::InvalidInput,
        _ => FailureClass::Protocol,
    };
    if error
        .operation_outcome()
        .is_some_and(|outcome| outcome.outcome == OperationOutcome::Uncertain)
    {
        Cause::unknown_outcome(class)
    } else {
        Cause::class(class)
    }
}

fn at<T, E: Into<MatrixError>>(phase: &'static str, result: Result<T, E>) -> Result<T, MatrixError> {
    result.map_err(Into::into).inspect_err(|error| {
        let cause = match error {
            MatrixError::NfsNative(error) => native_cause(error),
            MatrixError::BackendConnect(error) => Cause::connect(error, false),
            MatrixError::Role(error) => Cause::role(error),
            MatrixError::DeleteTree(DeleteTreeTerminalFailure::Session(error)) => Cause::session(error),
            MatrixError::NfsOwnership => Cause::class(FailureClass::Conflict),
            MatrixError::Cancelled => Cause::class(FailureClass::Cancelled),
            _ => Cause::class(FailureClass::Internal),
        };
        // 递归清理可能已删除部分条目。单次请求则由客户端区分确定失败与结果未知。
        let outcome = if phase == "delete_data" {
            "unknown"
        } else {
            "not_indicated"
        };
        record(phase, "destination", None, cause, outcome);
    })
}

fn acknowledged(phase: &str) {
    record(
        phase,
        "destination",
        None,
        Cause::acknowledged_namespace(),
        "acknowledged",
    );
}

async fn claim(client: &dyn Mount, mount: &str, root: &StoragePath, receipt: &Path) -> Result<(), MatrixError> {
    let (parent, name) = root.as_str().split_once('/').ok_or(MatrixError::Usage)?;
    let parent = match client.lookup_path(parent.as_bytes()).await {
        Err(error) if error.is_not_found() => {
            let created = at("create_parent", client.mkdir_path(parent.as_bytes(), 0o700).await)?;
            acknowledged("create_parent");
            created
        }
        result => at("observe_scope", result)?,
    };
    // NFS 的 Namespace::create_directory 接受已有目录。仅凭排他 MKDIR 的成功响应授权清理。
    let run = at("create_scope", client.mkdir(parent.fh, name.as_bytes(), 0o700).await)?;
    acknowledged("create_scope");
    let data = at(
        "create_data",
        client.mkdir(run.fh.clone(), DATA.as_bytes(), 0o700).await,
    )?;
    acknowledged("create_data");
    let owned = Receipt {
        mount: mount.to_owned(),
        root: root.as_str().to_owned(),
        run_handle: run.fh.to_vec(),
        data_handle: data.fh.to_vec(),
    };
    at("persist_receipt", owned.save(receipt))
}

async fn owned_directory(namespace: &dyn Namespace, path: &StoragePath, handle: &[u8]) -> Result<bool, MatrixError> {
    match namespace.stat(path, true).await {
        Err(StorageRoleFailure::Entry(e)) if e.class() == FailureClass::NotFound => Ok(false),
        Err(error) => Err(error.into()),
        // 锁定版本的 NFS 适配器用服务端文件句柄标识目录。
        Ok(entry) if entry.kind == EntryKind::Directory && entry.source_identity.stable_bytes() == Some(handle) => {
            Ok(true)
        }
        Ok(_) => Err(MatrixError::NfsOwnership),
    }
}

async fn delete_data(storage: &Storage, root: StoragePath) -> Result<(), MatrixError> {
    let limit = NonZeroUsize::new(4).ok_or(MatrixError::Usage)?;
    let mut session = delete_tree(
        storage,
        DeleteTreeRequest {
            root,
            delete_root: true,
            max_inflight_operations: limit,
            max_buffered_items: limit,
            cancel: CancellationToken::new(),
        },
    )?;
    let mut first_failure = None;
    while let Some(item) = session.next_item().await {
        if let DeleteTreeItem::EntryFailure(error) = item {
            first_failure.get_or_insert(error);
        }
    }
    check_nfs_cleanup(session.finish().await?, first_failure)
}

// Namespace::delete 会递归清理 .data-mover-* 产物，运行目录只允许原生空目录删除。
async fn remove_empty_run(owned: &Receipt) -> Result<(), MatrixError> {
    let (parent, name) = owned.root.split_once('/').ok_or(MatrixError::Usage)?;
    let client = at("connect", parse_url_and_mount(&owned.mount).await)?;
    let result = async {
        let parent = at("observe_scope", client.lookup_path(parent.as_bytes()).await)?;
        let run = at("observe_scope", client.lookup(parent.fh.clone(), name.as_bytes()).await)?;
        if run.fh.as_ref() != owned.run_handle {
            return at("observe_scope", Err(MatrixError::NfsOwnership));
        }
        at("delete_scope", client.rmdir(parent.fh, name.as_bytes()).await)?;
        acknowledged("delete_scope");
        Ok(())
    }
    .await;
    let closed = at("disconnect", client.umount().await);
    result.and(closed)
}

async fn cleanup(
    storage: &Storage, root: &StoragePath, owned: &Receipt, remove_empty: impl Future<Output = Result<(), MatrixError>>,
) -> Result<(), MatrixError> {
    let namespace = at("observe_scope", storage.namespace())?;
    let namespace = namespace.as_ref();
    if !at(
        "observe_scope",
        owned_directory(namespace, root, &owned.run_handle).await,
    )? {
        return Ok(());
    }
    let data = StoragePath::new(format!("{root}/{DATA}"))?;
    if at(
        "observe_data",
        owned_directory(namespace, &data, &owned.data_handle).await,
    )? {
        at("delete_data", delete_data(storage, data).await)?;
        acknowledged("delete_data");
    }
    remove_empty.await?;
    if at(
        "confirm_absence",
        owned_directory(namespace, root, &owned.run_handle).await,
    )? {
        return at("confirm_absence", Err(MatrixError::NfsCleanup));
    }
    Ok(())
}

pub(super) async fn run(command: &str, mount: &str, run: &str, uid: u32, receipt: &Path) -> Result<(), MatrixError> {
    let root = nfs40_run_path(run, uid).ok_or(MatrixError::Usage)?;
    if command == "--claim-nfs40-run" {
        let client = at("connect", parse_url_and_mount(mount).await)?;
        let result = claim(client.as_ref(), mount, &root, receipt).await;
        let closed = at("disconnect", client.umount().await);
        return result.and(closed);
    }
    let owned = at("load_receipt", Receipt::load(receipt, mount, &root))?;
    let storage = at(
        "connect",
        connect_backend(BackendConfig::Nfs(NfsBackendConfig {
            url: mount.to_owned(),
            block_size: None,
            ensure_dir: false,
            transfer_concurrency: None,
        }))
        .await,
    )?;
    cleanup(&storage, &root, &owned, remove_empty_run(&owned)).await
}

#[cfg(all(test, unix))]
mod tests {
    use std::fs;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::Duration;

    use async_trait::async_trait;
    use data_mover::storage::{ListRequest, ListingStream, SourceDescriptor};
    use nfs_rs::{NFSVersion, RequestContext, RetryExhaustion, ServerBusyError};
    use tempfile::{TempDir, tempdir};

    use super::*;
    use crate::connect;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    #[test]
    fn native_transport_errors_keep_their_class() {
        for kind in [
            ErrorKind::NetworkUnreachable,
            ErrorKind::HostUnreachable,
            ErrorKind::NetworkDown,
            ErrorKind::AddrNotAvailable,
            ErrorKind::ConnectionRefused,
        ] {
            let cause = native_cause(&NfsError::Io(kind.into()));
            assert_eq!(cause.failure_class(), Some(FailureClass::Connectivity), "{kind:?}");
        }
        let timeout = native_cause(&NfsError::Io(ErrorKind::TimedOut.into()));
        assert_eq!(timeout.failure_class(), Some(FailureClass::Timeout));
    }

    #[test]
    fn native_server_backpressure_is_throttling() {
        for code in [Nfs4ErrorCode::NFS4ERR_DELAY, Nfs4ErrorCode::NFS4ERR_GRACE] {
            let error = NfsError::Nfs4(code);
            assert_eq!(native_cause(&error).failure_class(), Some(FailureClass::Throttled));
            let exhausted = NfsError::ServerBusy(Box::new(ServerBusyError {
                context: RequestContext {
                    operation: "lookup".into(),
                    protocol: NFSVersion::NFSv4p0,
                    request_id: None,
                },
                retries: 1,
                elapsed: Duration::from_secs(1),
                reason: RetryExhaustion::RetryLimit,
                source: Box::new(error),
            }));
            assert_eq!(native_cause(&exhausted).failure_class(), Some(FailureClass::Throttled));
        }
    }

    struct Fixture {
        temp: TempDir,
        storage: Storage,
        root: StoragePath,
        owned: Receipt,
    }

    impl Fixture {
        async fn new() -> TestResult<Self> {
            let temp = tempdir()?;
            let root = nfs40_run_path("nightly-1", 1000).unwrap();
            let data = StoragePath::new(format!("{root}/{DATA}"))?;
            fs::create_dir_all(temp.path().join(data.as_str()))?;
            let storage = connect(
                "local",
                "destination",
                temp.path().to_str().unwrap(),
                &CancellationToken::new(),
            )
            .await?;
            let namespace = storage.namespace()?;
            let run = namespace.stat(&root, true).await?;
            let matrix = namespace.stat(&data, true).await?;
            let owned = Receipt {
                mount: "fixture".into(),
                root: root.as_str().into(),
                run_handle: run.source_identity.stable_bytes().unwrap().to_vec(),
                data_handle: matrix.source_identity.stable_bytes().unwrap().to_vec(),
            };
            Ok(Self {
                temp,
                storage,
                root,
                owned,
            })
        }

        async fn cleanup(&self, owned: &Receipt) -> Result<(), MatrixError> {
            cleanup(&self.storage, &self.root, owned, async {
                fs::remove_dir(self.path())?;
                Ok(())
            })
            .await
        }

        fn path(&self) -> PathBuf {
            self.temp.path().join(self.root.as_str())
        }
    }

    #[tokio::test]
    async fn receipt_rejects_changed_mount_run_and_replacement() -> TestResult {
        let f = Fixture::new().await?;
        let path = f.temp.path().join("receipt");
        f.owned.save(&path)?;
        assert!(f.owned.save(&path).is_err());
        assert!(Receipt::load(&path, "different", &f.root).is_err());
        assert!(Receipt::load(&path, "fixture", &StoragePath::new("ci-1000/nightly-2")?).is_err());
        let owned = Receipt::load(&path, "fixture", &f.root)?;
        for target in [f.path().join(DATA), f.path()] {
            fs::rename(&target, target.with_extension("old"))?;
            fs::create_dir(&target)?;
            let sentinel = target.join("sentinel");
            fs::write(&sentinel, "foreign")?;
            assert!(matches!(f.cleanup(&owned).await, Err(MatrixError::NfsOwnership)));
            assert_eq!(fs::read_to_string(sentinel)?, "foreign");
        }
        Ok(())
    }

    #[tokio::test]
    async fn only_matrix_data_is_recursive_and_absence_is_idempotent() -> TestResult {
        let f = Fixture::new().await?;
        let sentinel = f.path().join("sentinel");
        fs::write(&sentinel, "foreign")?;
        fs::write(f.path().join(DATA).join("payload"), "owned")?;
        assert!(f.cleanup(&f.owned).await.is_err());
        assert_eq!(fs::read_to_string(&sentinel)?, "foreign");
        assert!(!f.path().join(DATA).exists());
        fs::remove_file(sentinel)?;
        let other = f.path().join(".data-mover-other-task");
        fs::create_dir(&other)?;
        fs::write(other.join("sentinel"), "foreign")?;
        assert!(f.cleanup(&f.owned).await.is_err());
        assert_eq!(fs::read_to_string(other.join("sentinel"))?, "foreign");
        fs::remove_file(other.join("sentinel"))?;
        fs::remove_dir(other)?;
        // 删除返回成功但同名目录仍在，复查必须拒绝。
        assert!(matches!(
            cleanup(&f.storage, &f.root, &f.owned, async { Ok(()) }).await,
            Err(MatrixError::NfsCleanup)
        ));
        f.cleanup(&f.owned).await?;
        assert!(!f.path().exists());
        f.cleanup(&f.owned).await?;
        Ok(())
    }

    struct Rebound {
        current: Arc<dyn Namespace>,
        cached: SourceDescriptor,
    }

    #[async_trait]
    impl Namespace for Rebound {
        async fn stat(&self, path: &StoragePath, fresh: bool) -> Result<SourceDescriptor, StorageRoleFailure> {
            if fresh {
                self.current.stat(path, true).await
            } else {
                Ok(self.cached.clone())
            }
        }

        fn list(&self, request: ListRequest) -> ListingStream {
            self.current.list(request)
        }
    }

    #[tokio::test]
    async fn ownership_follows_current_ancestor_instead_of_cached_handle() -> TestResult {
        let f = Fixture::new().await?;
        let current = f.storage.namespace()?;
        let cached = current.stat(&f.root, true).await?;
        let namespace = Rebound { current, cached };
        fs::rename(f.path().parent().unwrap(), f.temp.path().join("previous"))?;
        assert!(!owned_directory(&namespace, &f.root, &f.owned.run_handle).await?);
        fs::create_dir_all(f.path())?;
        assert!(matches!(
            owned_directory(&namespace, &f.root, &f.owned.run_handle).await,
            Err(MatrixError::NfsOwnership)
        ));
        Ok(())
    }
}
