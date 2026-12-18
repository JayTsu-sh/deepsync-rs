//! 迁移准入时读取一次，代次选择和遍历共享相同的不可变路径序列。
#[cfg(unix)]
use rustix::fs::OFlags;
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
use std::{
    collections::HashSet,
    fmt,
    fs::File,
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
};

use data_mover::model::StoragePath;
use data_mover::storage::{PathLimits, PathLimitsError, artifacts::is_artifact_path};
use task_model::migration::FileSelection;
use tokio::task::spawn_blocking;
use tokio_util::sync::CancellationToken;

use crate::error::{AppError, Result, StorageError};
use crate::storage_factory::backend_kind_from_location;

const MAX_BYTES: usize = 32 * 1024 * 1024;
const MAX_ENTRIES: usize = 262_144;

#[derive(Clone)]
pub(crate) struct FileList {
    selection: FileSelection,
    paths: Arc<[PathBuf]>,
}

impl fmt::Debug for FileList {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileList")
            .field("entries", &self.paths.len())
            .finish_non_exhaustive()
    }
}

impl FileList {
    #[cfg(test)]
    pub(crate) async fn load(path: &str, cancel: &CancellationToken) -> Result<Self> {
        Self::load_for_copy(path, cancel, [".", "."]).await
    }

    pub(crate) async fn load_for_copy(path: &str, cancel: &CancellationToken, locations: [&str; 2]) -> Result<Self> {
        let [source, destination] = locations.map(|root| PathLimits::new(backend_kind_from_location(root), root));
        let endpoint_error = |error| match error {
            PathLimitsError::Storage(source) => AppError::from(StorageError::from(source)),
            PathLimitsError::Endpoint(source) => AppError::FileListEndpoint(source),
        };
        let endpoints = [source.map_err(endpoint_error)?, destination.map_err(endpoint_error)?];
        let path = path.to_owned();
        check_cancel(cancel)?;
        let stop = cancel.child_token();
        let _guard = stop.clone().drop_guard();
        let mut reader = spawn_blocking(move || {
            check_cancel(&stop)?;
            let mut options = File::options();
            options.read(true);
            // FIFO 的 open 也会阻塞。直接检查打开后的句柄，避免路径替换绕过检查。
            #[cfg(unix)]
            options.custom_flags((OFlags::NONBLOCK | OFlags::NOCTTY).bits() as i32);
            let file = options.open(&path)?;
            if !file.metadata()?.is_file() {
                return Err(AppError::ConfigError("文件清单必须是普通文件".into()));
            }
            let mut file = file.take(MAX_BYTES as u64 + 1);
            let mut bytes = Vec::new();
            let mut buffer = [0; 8192];
            loop {
                check_cancel(&stop)?;
                let read = file.read(&mut buffer)?;
                if read == 0 {
                    break;
                }
                bytes.extend_from_slice(&buffer[..read]);
            }
            Self::parse(path, &bytes, &stop, MAX_BYTES, MAX_ENTRIES, &endpoints)
        });
        tokio::select! {
            biased;
            () = cancel.cancelled() => {
                // abort 只会终止尚未启动的阻塞任务。已启动的任务按块检查子令牌。
                reader.abort();
                match reader.await {
                    Ok(Err(error)) => Err(error),
                    Err(error) if !error.is_cancelled() => Err(error.into()),
                    _ => Err(StorageError::Cancelled.into()),
                }
            }
            result = &mut reader => result?,
        }
    }

    fn parse(
        path: String, bytes: &[u8], cancel: &CancellationToken, max_bytes: usize, max_entries: usize,
        endpoints: &[PathLimits],
    ) -> Result<Self> {
        if bytes.len() > max_bytes {
            return Err(AppError::ConfigError(format!("文件清单超过 {max_bytes} 字节")));
        }
        let mut seen = HashSet::new();
        let mut paths = Vec::new();
        let mut entries = 0;
        for (index, raw) in bytes.split_inclusive(|&b| b == b'\n').enumerate() {
            check_cancel(cancel)?;
            let invalid = |reason: &str| AppError::ConfigError(format!("文件清单第 {} 行无效，{reason}", index + 1));
            let line = std::str::from_utf8(raw).map_err(|source| AppError::FileListEncoding {
                line: index + 1,
                source,
            })?;
            let line = line
                .strip_suffix("\r\n")
                .or_else(|| line.strip_suffix('\n'))
                .unwrap_or(line);
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            entries += 1;
            if entries > max_entries {
                return Err(invalid(&format!("超过 {max_entries} 条路径")));
            }
            // 仅为首字符 # 提供转义，拒绝会被文件系统折叠的路径分量。
            let name = if line.starts_with("./#") { &line[2..] } else { line };
            if Path::new(name).has_root()
                || name.split('/').any(|s| matches!(s, "" | "." | ".."))
                || (cfg!(windows) && (name.contains('\\') || name.contains(':')))
            {
                return Err(invalid("需要相对路径，不允许空分量、. 或 .."));
            }
            if seen.insert(name) {
                for endpoint in endpoints {
                    endpoint.validate(name).map_err(|source| AppError::FileListComponent {
                        line: index + 1,
                        source,
                    })?;
                }
                if is_artifact_path(name) {
                    return Err(invalid("路径含传输保留名称"));
                }
                let value = StoragePath::new(name).map_err(|source| AppError::FileListPath {
                    line: index + 1,
                    source,
                })?;
                paths.push(PathBuf::from(value.into_string()));
            }
        }
        let digest = blake3::hash(bytes).to_hex().to_string();
        check_cancel(cancel)?;
        Ok(Self {
            selection: FileSelection { path, digest },
            paths: paths.into(),
        })
    }

    pub(crate) fn selection(&self) -> &FileSelection {
        &self.selection
    }

    pub(crate) fn paths(&self) -> &[PathBuf] {
        &self.paths
    }
}

fn check_cancel(cancel: &CancellationToken) -> Result<()> {
    if cancel.is_cancelled() {
        return Err(StorageError::Cancelled.into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::error::Error;
    use std::fs;
    #[cfg(unix)]
    use std::fs::OpenOptions;
    use std::str::Utf8Error;

    #[tokio::test]
    async fn file_list_cancellation_keeps_completed_read_failure() -> Result<()> {
        use std::future::poll_fn;
        use std::io::ErrorKind;
        use std::pin::pin;

        let root = tempfile::tempdir()?;
        let path = root.path().join("missing");
        let path = path.to_string_lossy();
        let cancel = CancellationToken::new();
        let mut load = pin!(FileList::load(&path, &cancel));
        let mut pending = false;
        let result = poll_fn(|cx| {
            // 读取完成唤醒调用方时，在再次轮询读取结果前发出取消。
            if pending {
                cancel.cancel();
            }
            pending = true;
            load.as_mut().poll(cx)
        })
        .await;
        assert!(matches!(result, Err(AppError::IoError(error)) if error.kind() == ErrorKind::NotFound));
        Ok(())
    }

    #[test]
    fn file_list_preserves_spaces_and_first_occurrence_order() -> Result<()> {
        let list = FileList::parse(
            String::new(),
            b"# comment\r\n\n trailing \r\n./#name\n trailing \n #name",
            &CancellationToken::new(),
            MAX_BYTES,
            MAX_ENTRIES,
            &[],
        )?;
        assert_eq!(list.paths(), [" trailing ", "#name", " #name"].map(PathBuf::from));
        Ok(())
    }

    #[test]
    fn file_list_limits_apply_before_deduplication_and_include_line_numbers() -> Result<()> {
        let token = CancellationToken::new();
        let parse = |bytes: &[u8], size, count| FileList::parse(String::new(), bytes, &token, size, count, &[]);
        let list = parse(b"a\na", 3, 2)?;
        assert_eq!(list.paths(), &[PathBuf::from("a")]);
        assert!(parse(b"abc", 2, 2).is_err());
        assert!(parse(b"a\na", 3, 1).is_err());
        for tail in ["a/../b", "/abs", "a//b", "./b", "a/.", "a/"] {
            assert!(matches!(parse(format!("a\n{tail}").as_bytes(), 100, 2),
                Err(AppError::ConfigError(message)) if message.contains("第 2 行")));
        }
        assert!(matches!(
            parse(b"a\na\0b", 100, 2),
            Err(AppError::FileListPath { line: 2, .. })
        ));
        let Err(error) = parse(b"a\n#\xff", 100, 2) else {
            panic!("清单接受了非法 UTF-8");
        };
        assert!(error.to_string().contains("第 2 行"));
        assert_eq!(
            error
                .source()
                .and_then(|cause| cause.downcast_ref::<Utf8Error>())
                .map(Utf8Error::valid_up_to),
            Some(1)
        );
        assert_ne!(
            parse(b"a\nbc", 4, 2)?.selection().digest,
            parse(b"ab\nc", 4, 2)?.selection().digest
        );
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn file_list_rejects_fifo_without_waiting_for_writer_or_eof() -> Result<()> {
        use rustix::fs::{CWD, Mode, mkfifoat};
        use tokio::time::{Duration, timeout};

        let root = tempfile::tempdir()?;
        let file = root.path().join("list");
        mkfifoat(CWD, &file, Mode::RUSR | Mode::WUSR).map_err(std::io::Error::from)?;
        let path = file.to_string_lossy();
        let cancel = CancellationToken::new();
        let hold_open = || OpenOptions::new().read(true).write(true).open(&file);
        for writer in [true, false] {
            let guard = writer.then(hold_open).transpose()?;
            let result = timeout(Duration::from_secs(3), FileList::load(&path, &cancel)).await;
            // 回归时释放可能卡在 open 或 read 的线程，避免测试运行时退出挂起。
            if result.is_err() && !writer {
                drop(hold_open()?);
            }
            drop(guard);
            assert!(
                matches!(result, Ok(Err(AppError::ConfigError(ref msg))) if msg.contains("普通文件")),
                "{result:?}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn file_list_checks_both_nfs_encodings_and_object_prefixes() -> Result<()> {
        let root = tempfile::tempdir()?;
        let file = root.path().join("list");
        let path = file.to_string_lossy();
        let cancel = CancellationToken::new();
        let gbk = "nfs://host/export:?path-component-encoding=gbk";
        fs::write(&file, "first\ndir/😀")?;
        for locations in [[gbk, "."], [".", gbk]] {
            assert!(matches!(
                FileList::load_for_copy(&path, &cancel, locations).await,
                Err(AppError::FileListComponent { line: 2, .. })
            ));
        }
        // 导出目录后的前缀中 # 属于文件名，不能吞掉后面的编码配置。
        let prefix = "nfs://host/export:dir#name?path-component-encoding=gbk";
        assert!(matches!(
            FileList::load_for_copy(&path, &cancel, [".", prefix]).await,
            Err(AppError::FileListComponent { line: 2, .. })
        ));
        let object = "s3://fixture:fixture@bucket.example.org/prefix";
        fs::write(&file, "a".repeat(1017))?;
        FileList::load_for_copy(&path, &cancel, [object, object]).await?;
        fs::write(&file, "a".repeat(1018))?;
        assert!(
            matches!(FileList::load_for_copy(&path, &cancel, [object, object]).await,
            Err(error @ AppError::FileListComponent { line: 1, .. }) if error.to_string().contains("第 1 行"))
        );
        Ok(())
    }

    #[tokio::test]
    async fn file_list_checks_nas_components_on_both_endpoints_and_decoded_prefixes() -> Result<()> {
        let root = tempfile::tempdir()?;
        let file = root.path().join("list");
        let path = file.to_string_lossy();
        let token = CancellationToken::new();
        let bucket = "s3://fixture:fixture@bucket.example.org";
        let nas_options = "?compat=ontap&bucket_type=nas";
        let nas = format!("{bucket}{nas_options}");
        let object = format!("{bucket}?compat=ontap");
        let limit = "名".repeat(85);
        fs::write(&file, format!("first\ndir/{limit}a/last"))?;
        FileList::load_for_copy(&path, &token, [bucket, &object]).await?;
        for locations in [[bucket, nas.as_str()], [nas.as_str(), bucket]] {
            assert!(matches!(
                FileList::load_for_copy(&path, &token, locations).await,
                Err(error @ AppError::FileListComponent { line: 2, .. })
                    if error.to_string().contains("第 2 行") && error.to_string().contains("255")
            ));
        }
        fs::write(&file, format!("dir/{limit}"))?;
        let valid = format!("{bucket}/{limit}/{nas_options}");
        FileList::load_for_copy(&path, &token, [bucket, &valid]).await?;
        for prefix in [format!("{limit}%61"), "dir/%2e%2e".into(), "dir//sub".into()] {
            let invalid = format!("{bucket}/{prefix}{nas_options}");
            assert!(
                matches!(FileList::load_for_copy(&path, &token, [bucket, &invalid]).await,
                Err(AppError::FileListEndpoint(source)) if source.to_string().contains("前缀"))
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn file_list_digest_and_names_survive_in_place_edit_and_replacement() -> Result<()> {
        let root = tempfile::tempdir()?;
        let file = root.path().join("list");
        let path = file.to_string_lossy();
        let token = CancellationToken::new();
        fs::write(&file, b"first ")?;
        let snapshot = FileList::load(&path, &token).await?;
        fs::write(&file, b"second")?;
        fs::rename(&file, root.path().join("old"))?;
        fs::write(&file, b"third")?;
        assert_eq!(
            snapshot.selection().digest,
            blake3::hash(b"first ").to_hex().to_string()
        );
        assert_eq!(snapshot.paths(), &[PathBuf::from("first ")]);
        token.cancel();
        assert!(matches!(FileList::load(&path, &token).await, Err(error) if error.is_confirmed_cancellation()));
        Ok(())
    }
}
