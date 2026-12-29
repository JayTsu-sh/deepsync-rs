//! NFSv4.0 矩阵运行目录的排他创建、归属核验和清理。
use std::error::Error;
use std::fs::File;
use std::io::ErrorKind;
use std::num::NonZeroUsize;
use std::path::Path;

use data_mover::model::{
    BackendSessionFailure, EntryKind, EntryOperationFailure, FailureClass, Operation, StoragePath,
};
use data_mover::storage::{
    BackendConfig, DeleteTreeItem, DeleteTreeOutcome, DeleteTreeRequest, DeleteTreeTerminalFailure, Namespace,
    NfsBackendConfig, Storage, StorageRoleFailure, connect_backend, delete_tree,
};
use nfs_rs::{Mount, Nfs4ErrorCode, NfsError, OperationOutcome, parse_url_and_mount};
use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;
use tokio_util::sync::CancellationToken;

use super::diagnostic::{Cause, record};
use super::{MatrixError, nfs40_run_path};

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

fn native_cause(mut error: &NfsError) -> Cause {
    // 复合请求可能已经创建目录，后续操作的拒绝原因与写入是否生效需分别保留。
    let mut uncertain = false;
    while let Some(outcome) = error.operation_outcome() {
        uncertain |= outcome.outcome == OperationOutcome::Uncertain;
        error = &outcome.source;
    }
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
        _ if transport == Some(ErrorKind::PermissionDenied) => FailureClass::PermissionDenied,
        NfsError::Nfs4(Nfs4ErrorCode::NFS4ERR_WRONGSEC) => FailureClass::Authentication,
        NfsError::Nfs4(Nfs4ErrorCode::NFS4ERR_ACCESS | Nfs4ErrorCode::NFS4ERR_PERM | Nfs4ErrorCode::NFS4ERR_ROFS) => {
            FailureClass::PermissionDenied
        }
        NfsError::Nfs4(Nfs4ErrorCode::NFS4ERR_NOSPC | Nfs4ErrorCode::NFS4ERR_DQUOT) => FailureClass::Capacity,
        NfsError::InvalidInput(_) => FailureClass::InvalidInput,
        _ => FailureClass::Protocol,
    };
    if uncertain {
        Cause::unknown_outcome(class)
    } else {
        Cause::class(class)
    }
}

// 挂载、目录核验和递归删除都保留底层类型。只细化适配器兜底的 Protocol。
fn refine_cause(cause: Cause, operation: Operation, error: &dyn Error) -> Cause {
    if cause.failure_class() == Some(FailureClass::Protocol)
        && let Some(native) = error.source().and_then(|source| source.downcast_ref::<NfsError>())
    {
        return native_cause(native).with_operation(operation);
    }
    cause
}

fn entry_cause(error: &EntryOperationFailure) -> Cause {
    refine_cause(Cause::entry(error), error.operation(), error)
}

fn session_cause(error: &BackendSessionFailure) -> Cause {
    refine_cause(Cause::session(error), error.operation(), error)
}

fn at<T, E: Into<MatrixError>>(phase: &'static str, result: Result<T, E>) -> Result<T, MatrixError> {
    result.map_err(Into::into).inspect_err(|error| {
        let cause = match error {
            MatrixError::NfsNative(error) => native_cause(error),
            MatrixError::BackendConnect(error) => error
                .session_failure()
                .map_or_else(|| Cause::connect(error, false), session_cause),
            MatrixError::Role(StorageRoleFailure::Entry(error)) => entry_cause(error),
            MatrixError::Role(StorageRoleFailure::Session(error))
            | MatrixError::DeleteTree(DeleteTreeTerminalFailure::Session(error)) => session_cause(error),
            MatrixError::NfsOwnership => Cause::class(FailureClass::Conflict),
            MatrixError::Cancelled => Cause::class(FailureClass::Cancelled),
            _ => Cause::class(FailureClass::Internal),
        };
        // nfs-rs 的 mkdir 在 CREATE 后再做 SETATTR，失败时不返回补偿删除的结果。
        // 明确的重名冲突未创建目录，其他创建错误不能排除已写入。
        let outcome = match phase {
            "create_parent" | "create_scope" | "create_data"
                if !matches!(error, MatrixError::NfsNative(native) if native.is_exist()) => "unknown",
            "delete_data" => "unknown",
            _ => "not_indicated",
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

#[derive(Default)]
struct DeleteFailures {
    first: Option<EntryOperationFailure>,
    denial: Option<EntryOperationFailure>,
}

impl DeleteFailures {
    fn observe(&mut self, error: EntryOperationFailure) {
        if self.denial.is_some() {
            return;
        }
        let cause = entry_cause(&error);
        if matches!(
            cause.failure_class(),
            Some(FailureClass::Authentication | FailureClass::PermissionDenied)
        ) {
            self.denial = Some(error);
        } else if self.first.is_none() {
            self.first = Some(error);
        } else {
            return;
        }
        // 下一项可能一直阻塞到进程被终止。只即时记录首个错误及后来优先级更高的拒绝。
        record("delete_data", "destination", None, cause, "unknown");
    }

    fn finish(self, result: Result<DeleteTreeOutcome, DeleteTreeTerminalFailure>) -> Result<(), MatrixError> {
        // 条目已在 observe 中记录。此处只补充会话终态，不重复发布条目。
        match at("delete_data", result)? {
            DeleteTreeOutcome::Cancelled => at("delete_data", Err(MatrixError::Cancelled)),
            DeleteTreeOutcome::Completed(done) => match self.denial.or(self.first) {
                Some(error) => Err(StorageRoleFailure::Entry(error).into()),
                None if done.entry_failures == 0 => Ok(()),
                None => at("delete_data", Err(MatrixError::NfsCleanup)),
            },
        }
    }
}

async fn delete_data(storage: &Storage, root: StoragePath) -> Result<(), MatrixError> {
    let limit = NonZeroUsize::new(4).ok_or(MatrixError::Usage)?;
    let request = DeleteTreeRequest {
        root,
        delete_root: true,
        max_inflight_operations: limit,
        max_buffered_items: limit,
        cancel: CancellationToken::new(),
    };
    let mut session = at("delete_data", delete_tree(storage, request))?;
    let mut failures = DeleteFailures::default();
    while let Some(item) = session.next_item().await {
        if let DeleteTreeItem::EntryFailure(error) = item {
            failures.observe(error);
        }
    }
    failures.finish(session.finish().await)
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum CleanupMode {
    Full,
    ScopeOnly,
    VerifyAbsent,
}

async fn cleanup(
    storage: &Storage, root: &StoragePath, owned: &Receipt, mode: CleanupMode,
    remove_empty: impl Future<Output = Result<(), MatrixError>>,
) -> Result<(), MatrixError> {
    let namespace = at("observe_scope", storage.namespace())?;
    let namespace = namespace.as_ref();
    if !at(
        "observe_scope",
        owned_directory(namespace, root, &owned.run_handle).await,
    )? {
        return Ok(());
    }
    // 已确认的删除不可重做。即使句柄仍匹配，目录重现也必须保留现场。
    if mode == CleanupMode::VerifyAbsent {
        return at("observe_scope", Err(MatrixError::NfsOwnership));
    }
    let data = StoragePath::new(format!("{root}/{DATA}"))?;
    if at(
        "observe_data",
        owned_directory(namespace, &data, &owned.data_handle).await,
    )? {
        if mode == CleanupMode::ScopeOnly {
            return at("observe_data", Err(MatrixError::NfsOwnership));
        }
        delete_data(storage, data).await?;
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

pub(super) async fn run(
    command: &str, mount: &str, run: &str, uid: u32, receipt: &Path, options: &[String],
) -> Result<(), MatrixError> {
    let root = nfs40_run_path(run, uid).ok_or(MatrixError::Usage)?;
    if command == "--claim-nfs40-run" && options.is_empty() {
        let client = at("connect", parse_url_and_mount(mount).await)?;
        let result = claim(client.as_ref(), mount, &root, receipt).await;
        let closed = at("disconnect", client.umount().await);
        return result.and(closed);
    }
    let mode = match (command, options) {
        ("--delete-nfs40-run", []) => CleanupMode::Full,
        ("--delete-nfs40-run", [flag]) if flag == "--scope-only" => CleanupMode::ScopeOnly,
        ("--delete-nfs40-run", [flag]) if flag == "--verify-absent" => CleanupMode::VerifyAbsent,
        _ => return Err(MatrixError::Usage),
    };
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
    cleanup(&storage, &root, &owned, mode, remove_empty_run(&owned)).await
}

#[cfg(test)]
mod deletion_tests {
    use data_mover::model::Transience;
    use data_mover::storage::DeleteTreeCompletion;

    use super::*;

    #[test]
    fn nfs_cleanup_preserves_the_failed_entry() -> Result<(), Box<dyn Error>> {
        let denied = EntryOperationFailure::new(
            StoragePath::new("child")?,
            Operation::Namespace,
            FailureClass::PermissionDenied,
            Transience::Permanent,
            "injected NFS child denial",
        )?;
        let outcome = DeleteTreeOutcome::Completed(DeleteTreeCompletion {
            deleted_entries: 1,
            deleted_directories: 0,
            entry_failures: 1,
        });
        let mut failures = DeleteFailures::default();
        failures.observe(denied.clone());
        assert!(matches!(
            failures.finish(Ok(outcome)),
            Err(MatrixError::Role(StorageRoleFailure::Entry(error))) if error == denied
        ));
        assert!(matches!(
            DeleteFailures::default().finish(Ok(outcome)),
            Err(MatrixError::NfsCleanup)
        ));
        assert!(matches!(
            DeleteFailures::default().finish(Ok(DeleteTreeOutcome::Cancelled)),
            Err(MatrixError::Cancelled)
        ));
        Ok(())
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::env;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::Duration;

    use async_trait::async_trait;
    use data_mover::model::{BackendKind, Transience};
    use data_mover::storage::{
        BackendConnectError, DeleteTreeCompletion, ListRequest, ListingStream, SourceDescriptor,
    };
    use nfs_rs::{
        NFSVersion, OperationClass, OperationOutcomeError, RecoveryAction, RequestContext, RetryExhaustion,
        ServerBusyError,
    };
    use tempfile::{TempDir, tempdir};

    use super::*;
    use crate::connect;
    use crate::diagnostic::test_support::{CHILD, diagnostics_from};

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
    fn native_denials_preserve_their_class() {
        let denied = NfsError::Io(ErrorKind::PermissionDenied.into());
        assert_eq!(
            native_cause(&denied).failure_class(),
            Some(FailureClass::PermissionDenied)
        );
        let wrong_security = NfsError::Nfs4(Nfs4ErrorCode::NFS4ERR_WRONGSEC);
        assert_eq!(
            native_cause(&wrong_security).failure_class(),
            Some(FailureClass::Authentication)
        );
    }

    #[derive(Debug, thiserror::Error)]
    #[error("private mount detail")]
    struct MountDiagnostic(#[source] NfsError);

    #[test]
    fn compound_create_preserves_status_and_uncertain_outcome() -> TestResult {
        let cases = [
            (Nfs4ErrorCode::NFS4ERR_ACCESS, "PermissionDenied"),
            (Nfs4ErrorCode::NFS4ERR_WRONGSEC, "Authentication"),
            (Nfs4ErrorCode::NFS4ERR_DQUOT, "Capacity"),
        ];
        if env::var_os(CHILD).is_some() {
            // CREATE 已成功，后续 GETFH 或 GETATTR 失败。客户端保留了失败状态。
            for (code, _) in cases {
                let error = NfsError::OperationOutcome(Box::new(OperationOutcomeError::new(
                    OperationOutcome::Uncertain,
                    OperationClass::ReplaySensitive,
                    RecoveryAction::VerifyThenResume,
                    RequestContext {
                        operation: "mkdir".into(),
                        protocol: NFSVersion::NFSv4p0,
                        request_id: None,
                    },
                    NfsError::Nfs4(code),
                )));
                at::<(), _>("create_scope", Err(error)).unwrap_err();
            }
            return Ok(());
        }
        let events = diagnostics_from("nfs40::tests::compound_create_preserves_status_and_uncertain_outcome")?;
        assert_eq!(events.len(), cases.len());
        for (event, (_, class)) in events.iter().zip(cases) {
            assert_eq!(event["class"], class);
            assert_eq!(event["cause"], "OutcomeUnknown");
            assert_eq!(event["write_outcome"], "unknown");
        }
        Ok(())
    }

    #[test]
    fn delete_reports_entries_before_finish() -> TestResult {
        if env::var_os(CHILD).is_some() {
            // 模拟下一项尚未返回就被监督进程终止，不调用 finish。
            for classes in [
                [
                    FailureClass::Protocol,
                    FailureClass::Protocol,
                    FailureClass::Authentication,
                ],
                [
                    FailureClass::PermissionDenied,
                    FailureClass::Timeout,
                    FailureClass::PermissionDenied,
                ],
            ] {
                let mut failures = DeleteFailures::default();
                for class in classes {
                    failures.observe(EntryOperationFailure::new(
                        StoragePath::new("private-path")?,
                        Operation::Namespace,
                        class,
                        Transience::Unknown,
                        "private entry",
                    )?);
                }
            }
            return Ok(());
        }
        let events = diagnostics_from("nfs40::tests::delete_reports_entries_before_finish")?;
        assert_eq!(
            events
                .iter()
                .map(|event| event["class"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["Protocol", "Authentication", "PermissionDenied"],
        );
        Ok(())
    }

    #[test]
    fn delete_preserves_late_denial_and_terminal_cause() -> TestResult {
        if env::var_os(CHILD).is_some() {
            let lost = BackendSessionFailure::new(
                Operation::Namespace,
                FailureClass::Connectivity,
                Transience::Unknown,
                "private session",
            )?;
            for result in [
                Ok(DeleteTreeOutcome::Completed(DeleteTreeCompletion {
                    deleted_entries: 0,
                    deleted_directories: 0,
                    entry_failures: 3,
                })),
                Err(DeleteTreeTerminalFailure::Session(lost)),
                Ok(DeleteTreeOutcome::Cancelled),
            ] {
                let mut failures = DeleteFailures::default();
                for class in [
                    FailureClass::Protocol,
                    FailureClass::PermissionDenied,
                    FailureClass::Timeout,
                ] {
                    failures.observe(EntryOperationFailure::new(
                        StoragePath::new("private-path")?,
                        Operation::Namespace,
                        class,
                        Transience::Unknown,
                        "private entry",
                    )?);
                }
                failures.finish(result).unwrap_err();
            }
            return Ok(());
        }
        let events = diagnostics_from("nfs40::tests::delete_preserves_late_denial_and_terminal_cause")?;
        assert_eq!(
            events
                .iter()
                .map(|event| event["class"].as_str().unwrap())
                .collect::<Vec<_>>(),
            [
                "Protocol",
                "PermissionDenied",
                "Protocol",
                "PermissionDenied",
                "Connectivity",
                "Protocol",
                "PermissionDenied",
                "Cancelled"
            ],
        );
        for event in events {
            assert_eq!(event["phase"], "delete_data");
            assert_eq!(event["write_outcome"], "unknown");
        }
        Ok(())
    }

    #[test]
    fn claim_and_cleanup_diagnostics_preserve_mutation_and_transport_evidence() -> TestResult {
        if env::var_os(CHILD).is_some() {
            // MKDIR 已创建目录，SETATTR 被拒。客户端不返回补偿删除的结果。
            for phase in ["create_parent", "create_scope", "create_data"] {
                let denied = NfsError::Nfs4(Nfs4ErrorCode::NFS4ERR_ACCESS);
                at::<(), _>(phase, Err(denied)).unwrap_err();
            }
            let collision = NfsError::Nfs4(Nfs4ErrorCode::NFS4ERR_EXIST);
            at::<(), _>("create_scope", Err(collision)).unwrap_err();
            acknowledged("create_scope");
            at::<(), _>("create_data", Err(NfsError::Xdr("private response".into()))).unwrap_err();

            // 锁定适配器在首次挂载时把不可达包装为 Protocol，原始类型仍在诊断链中。
            let session = BackendSessionFailure::new(
                Operation::Connect,
                FailureClass::Protocol,
                Transience::Unknown,
                MountDiagnostic(NfsError::Io(ErrorKind::HostUnreachable.into())),
            )?;
            let mount = BackendConnectError::from_roles(BackendKind::Nfs, &session);
            at::<(), _>("connect", Err(mount)).unwrap_err();
            let entry = EntryOperationFailure::new(
                StoragePath::new("private-path")?,
                Operation::Observe,
                FailureClass::Protocol,
                Transience::Unknown,
                MountDiagnostic(NfsError::Nfs4(Nfs4ErrorCode::NFS4ERR_WRONGSEC)),
            )?;
            at::<(), _>("observe_scope", Err(StorageRoleFailure::Entry(entry))).unwrap_err();
            let lookup = BackendSessionFailure::new(
                Operation::Observe,
                FailureClass::Protocol,
                Transience::Unknown,
                MountDiagnostic(NfsError::Io(ErrorKind::NetworkUnreachable.into())),
            )?;
            at::<(), _>("confirm_absence", Err(StorageRoleFailure::Session(lookup))).unwrap_err();
            at::<(), _>("delete_data", Err(DeleteTreeTerminalFailure::Session(session))).unwrap_err();
            let denied = BackendSessionFailure::new(
                Operation::Namespace,
                FailureClass::PermissionDenied,
                Transience::Permanent,
                MountDiagnostic(NfsError::Io(ErrorKind::HostUnreachable.into())),
            )?;
            at::<(), _>("delete_data", Err(DeleteTreeTerminalFailure::Session(denied))).unwrap_err();
            return Ok(());
        }
        let events =
            diagnostics_from("nfs40::tests::claim_and_cleanup_diagnostics_preserve_mutation_and_transport_evidence")?;
        assert_eq!(events.len(), 11);
        for event in &events[..3] {
            assert_eq!(event["class"], "PermissionDenied");
            assert_eq!(event["write_outcome"], "unknown");
        }
        assert_eq!(events[3]["write_outcome"], "not_indicated");
        assert_eq!(events[4]["write_outcome"], "acknowledged");
        assert_eq!(events[5]["write_outcome"], "unknown");
        assert_eq!(events[6]["class"], "Connectivity");
        assert_eq!(events[6]["operation"], "Connect");
        assert_eq!(events[7]["class"], "Authentication");
        assert_eq!(events[7]["operation"], "Observe");
        assert_eq!(events[8]["class"], "Connectivity");
        assert_eq!(events[8]["operation"], "Observe");
        assert_eq!(events[9]["class"], "Connectivity");
        assert_eq!(events[10]["class"], "PermissionDenied");
        Ok(())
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
            cleanup(&self.storage, &self.root, owned, CleanupMode::Full, async {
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
            cleanup(&f.storage, &f.root, &f.owned, CleanupMode::Full, async { Ok(()) }).await,
            Err(MatrixError::NfsCleanup)
        ));
        f.cleanup(&f.owned).await?;
        assert!(!f.path().exists());
        f.cleanup(&f.owned).await?;
        Ok(())
    }

    #[tokio::test]
    async fn recovery_cannot_remove_an_acknowledged_directory_again() -> TestResult {
        let f = Fixture::new().await?;
        let payload = f.path().join(DATA).join("payload");
        fs::write(&payload, "keep")?;
        for mode in [CleanupMode::ScopeOnly, CleanupMode::VerifyAbsent] {
            let result = cleanup(&f.storage, &f.root, &f.owned, mode, async { Ok(()) }).await;
            assert!(matches!(result, Err(MatrixError::NfsOwnership)));
            assert_eq!(fs::read_to_string(&payload)?, "keep");
        }
        fs::remove_file(payload)?;
        fs::remove_dir(f.path().join(DATA))?;
        let result = cleanup(&f.storage, &f.root, &f.owned, CleanupMode::VerifyAbsent, async {
            fs::remove_dir(f.path())?;
            Ok(())
        })
        .await;
        assert!(matches!(result, Err(MatrixError::NfsOwnership)));
        assert!(f.path().exists());
        cleanup(&f.storage, &f.root, &f.owned, CleanupMode::ScopeOnly, async {
            fs::remove_dir(f.path())?;
            Ok(())
        })
        .await?;
        cleanup(&f.storage, &f.root, &f.owned, CleanupMode::VerifyAbsent, async {
            Err(MatrixError::NfsCleanup)
        })
        .await?;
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
