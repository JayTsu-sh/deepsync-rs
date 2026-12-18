//! 双进程回调暂存。文件操作由单个线程顺序执行，消费者只持有已确认写入的编号范围。
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    fs,
    io::{Error, ErrorKind, Read, Result, Write},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, SyncSender},
    },
    thread,
    time::Duration,
};
#[cfg(unix)]
use std::{fs::Permissions, os::unix::fs::PermissionsExt};
use task_model::diagnostics::{DiagnosticBatch, MAX_DIAGNOSTIC_BATCH_EVENTS};
use tempfile::{Builder, NamedTempFile};
use tokio::{sync::oneshot, time::timeout};
use tracing::warn;
use uuid::Uuid;

pub(super) const IO_BUDGET: Duration = Duration::from_millis(200);
// 每条至多四段 2048 字节的文本，另给 JSON 转义、身份和标签留出空间。
const MAX_FILE_BYTES: usize = MAX_DIAGNOSTIC_BATCH_EVENTS * 32 * 1024;

#[derive(Serialize, Deserialize)]
struct StoredBatch {
    index: u64,
    checksum: String,
    #[serde(flatten)]
    batch: DiagnosticBatch,
}

type Work = Box<dyn FnOnce(&mut Files) + Send>;
type Reply<T> = oneshot::Receiver<Result<T>>;

#[derive(Clone, Debug)]
pub(super) struct DirectSpool {
    worker: SyncSender<Work>,
    head: u64,
    tail: u64,
    in_flight: Option<String>,
    cleanup_failed: Arc<AtomicBool>,
}

// 超时、取消及并发 ACK 均可能让写入失去归属。在生产锁释放前排队清除该编号，
// 避免迟到文件混入下一次写入；已提交的批次只由 HTTP ACK 清除。
pub(super) struct PendingAppend(Option<DirectSpool>);

impl Drop for PendingAppend {
    fn drop(&mut self) {
        if let Some(spool) = &self.0 {
            spool.remove(spool.tail);
        }
    }
}

impl DirectSpool {
    pub(super) fn new() -> Result<Self> {
        // 运行时退出不会等待卡在内核文件操作上的线程。每个暂存目录只有一个写者，
        // 超时的写入也不能越过同一编号的后续重试或清单更新。
        let (worker, receiver) = mpsc::sync_channel::<Work>(4);
        thread::Builder::new().name("diagnostic-spool".into()).spawn(move || {
            let mut files = Files::default();
            for work in receiver {
                work(&mut files);
            }
        })?;
        Ok(Self {
            worker,
            head: 0,
            tail: 0,
            in_flight: None,
            cleanup_failed: Arc::default(),
        })
    }

    #[cfg(test)]
    pub(super) fn block_worker(&self) -> Result<mpsc::Sender<()>> {
        let (resume, blocked) = mpsc::channel();
        self.worker
            .try_send(Box::new(move |_| {
                let _ = blocked.recv_timeout(Duration::from_secs(5));
            }))
            .map_err(|_| Error::other("worker unavailable"))?;
        Ok(resume)
    }

    fn submit<T: Send + 'static>(
        &self, work: impl FnOnce(&mut Files) -> Result<T> + Send + 'static,
    ) -> Result<Reply<T>> {
        let (tx, rx) = oneshot::channel();
        self.worker
            .try_send(Box::new(move |files| {
                if !tx.is_closed() {
                    let _ = tx.send(work(files));
                }
            }))
            .map_err(|_| Error::other("diagnostic spool worker busy or stopped"))?;
        Ok(rx)
    }

    pub(super) async fn wait<T>(reply: Reply<T>) -> Result<T> {
        timeout(IO_BUDGET, reply)
            .await
            .map_err(|_| Error::from(ErrorKind::TimedOut))?
            .map_err(|_| Error::other("diagnostic spool worker stopped"))?
    }

    pub(super) fn write_manifest(&self, job_id: String, unwritten: usize, omitted: u64) -> Result<Reply<()>> {
        let head = self.head;
        let tail = self.tail;
        let failed = self.cleanup_failed.clone();
        self.submit(move |files| {
            let cleanup_failed = failed.load(Ordering::Relaxed);
            let directory = files.directory()?;
            let path = directory.join("manifest.json");
            if head == tail && !cleanup_failed && unwritten == 0 {
                if let Err(error) = fs::remove_file(path)
                    && error.kind() != ErrorKind::NotFound
                {
                    return Err(error);
                }
                fs::remove_dir(directory)?;
                files.directory = None;
                return Ok(());
            }
            warn!(
                ?directory,
                head, tail, unwritten, omitted, cleanup_failed, "Diagnostic spool retained locally"
            );
            let manifest = json!({
                "job_id": job_id,
                "first_pending": head,
                "end_exclusive": tail,
                "unwritten_count": unwritten,
                "omitted_count": omitted,
                "cleanup_failed": cleanup_failed,
            });
            files.publish(path, &serde_json::to_vec(&manifest)?)
        })
    }

    pub(super) fn append(&self, batch: DiagnosticBatch) -> Result<(PendingAppend, Reply<()>)> {
        let index = self.tail;
        let reply = self.submit(move |files| {
            let path = files.path(index)?;
            let checksum = files.checksum(index, &batch)?;
            let bytes = serde_json::to_vec(&StoredBatch { index, checksum, batch })?;
            if bytes.len() > MAX_FILE_BYTES {
                return Err(ErrorKind::InvalidData.into());
            }
            files.publish(path, &bytes)
        })?;
        Ok((PendingAppend(Some(self.clone())), reply))
    }

    pub(super) fn commit(&mut self, mut pending: PendingAppend, id: String) {
        pending.0 = None;
        if self.is_empty() {
            self.in_flight = Some(id);
        }
        self.tail += 1;
    }

    pub(super) fn is_empty(&self) -> bool {
        self.head == self.tail
    }

    pub(super) fn front(&self) -> Result<Reply<DiagnosticBatch>> {
        let index = self.head;
        self.submit(move |files| files.read(index))
    }

    pub(super) fn mark_sent(&mut self, batch: &DiagnosticBatch) {
        self.in_flight = Some(batch.batch_id.clone());
    }

    pub(super) fn ack(&mut self, id: &str) -> bool {
        if self.in_flight.as_deref() != Some(id) {
            return false;
        }
        self.remove(self.head);
        self.head += 1;
        self.in_flight = None;
        true
    }

    fn remove(&self, index: u64) {
        let failed = self.cleanup_failed.clone();
        if self
            .worker
            .try_send(Box::new(move |files| {
                if let Err(error) = files.path(index).and_then(fs::remove_file)
                    && error.kind() != ErrorKind::NotFound
                {
                    failed.store(true, Ordering::Relaxed);
                    warn!(%error, index, "Could not remove diagnostic batch");
                }
            }))
            .is_err()
        {
            self.cleanup_failed.store(true, Ordering::Relaxed);
            warn!(index, "Cannot schedule diagnostic batch cleanup");
        }
    }
}

struct Files {
    directory: Option<PathBuf>,
    key: [u8; 32],
}

impl Default for Files {
    fn default() -> Self {
        Self {
            directory: None,
            key: *blake3::hash(Uuid::new_v4().as_bytes()).as_bytes(),
        }
    }
}

impl Files {
    // 每个工作线程独立密钥，将编号绑定到原批次。无需在内存中保留历史摘要。
    fn checksum(&self, index: u64, batch: &DiagnosticBatch) -> Result<String> {
        if !batch.has_digest_id()
            || batch.events.len() > MAX_DIAGNOSTIC_BATCH_EVENTS
            || !batch.events.iter().all(|event| event.is_bounded())
        {
            return Err(ErrorKind::InvalidData.into());
        }
        let mut digest = blake3::Hasher::new_keyed(&self.key);
        digest.update(&index.to_le_bytes());
        serde_json::to_writer(&mut digest, batch)?;
        Ok(digest.finalize().to_hex().to_string())
    }

    fn read(&mut self, index: u64) -> Result<DiagnosticBatch> {
        let file = fs::File::open(self.path(index)?)?;
        let mut bytes = Vec::new();
        file.take(MAX_FILE_BYTES as u64 + 1).read_to_end(&mut bytes)?;
        if bytes.len() > MAX_FILE_BYTES {
            return Err(ErrorKind::InvalidData.into());
        }
        let stored: StoredBatch = serde_json::from_slice(&bytes)?;
        if stored.index != index || stored.checksum != self.checksum(index, &stored.batch)? {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(stored.batch)
    }

    fn directory(&mut self) -> Result<&PathBuf> {
        if self.directory.is_none() {
            let mut builder = Builder::new();
            #[cfg(unix)]
            builder.permissions(Permissions::from_mode(0o700));
            self.directory = Some(builder.prefix("deepsync-diagnostics-").tempdir()?.keep());
            warn!(directory = ?self.directory, "Using local diagnostic spool");
        }
        self.directory
            .as_ref()
            .ok_or_else(|| Error::other("missing diagnostic spool"))
    }

    fn path(&mut self, index: u64) -> Result<PathBuf> {
        Ok(self.directory()?.join(format!("{index:020}.json")))
    }

    fn publish(&mut self, path: PathBuf, bytes: &[u8]) -> Result<()> {
        let mut file = NamedTempFile::new_in(self.directory()?)?;
        file.write_all(bytes)?;
        file.persist(path).map_err(|error| error.error)?;
        Ok(())
    }
}

impl Drop for Files {
    fn drop(&mut self) {
        if let Some(directory) = &self.directory
            && let Err(error) = fs::remove_dir(directory)
        {
            warn!(%error, ?directory, "Diagnostic spool retained locally");
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::super::diagnostics::DiagnosticOutbox;
    use super::*;

    #[tokio::test]
    async fn direct_callback_rejects_swapped_modified_foreign_and_oversized_files() {
        let mut spool = DirectSpool::new().unwrap();
        let mut outbox = DiagnosticOutbox::new("round".into(), "attempt".into(), 2, 1);
        let mut originals = vec![];
        for message in ["first", "second"] {
            assert!(outbox.enqueue("copy", "failure", message, None));
            let batch = outbox.prepare_batch().unwrap();
            let (pending, reply) = spool.append(batch.clone()).unwrap();
            DirectSpool::wait(reply).await.unwrap();
            spool.commit(pending, batch.batch_id.clone());
            assert!(outbox.ack(&batch.batch_id));
            originals.push(batch);
        }
        let path = DirectSpool::wait(spool.submit(|files| files.path(0)).unwrap())
            .await
            .unwrap();
        let original = fs::read(&path).unwrap();
        let second = path.with_file_name(format!("{:020}.json", 1));
        fs::copy(second, &path).unwrap();
        assert!(DirectSpool::wait(spool.front().unwrap()).await.is_err());
        let mut stored: StoredBatch = serde_json::from_slice(&original).unwrap();
        stored.batch.events[0].message = "changed".into();
        fs::write(&path, serde_json::to_vec(&stored).unwrap()).unwrap();
        assert!(DirectSpool::wait(spool.front().unwrap()).await.is_err());
        stored.batch = originals[0].clone();
        let foreign = Files::default();
        stored.checksum = foreign.checksum(0, &stored.batch).unwrap();
        fs::write(&path, serde_json::to_vec(&stored).unwrap()).unwrap();
        assert!(DirectSpool::wait(spool.front().unwrap()).await.is_err());
        stored.batch.events.resize(65, stored.batch.events[0].clone());
        assert!(foreign.checksum(0, &stored.batch).is_err());
        fs::File::create(&path).unwrap().set_len(1_u64 << 32).unwrap();
        let error = DirectSpool::wait(spool.front().unwrap()).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        fs::write(&path, original).unwrap();
        for expected in originals {
            let batch = DirectSpool::wait(spool.front().unwrap()).await.unwrap();
            assert_eq!(batch, expected);
            spool.mark_sent(&batch);
            assert!(spool.ack(&batch.batch_id));
        }
        DirectSpool::wait(spool.write_manifest("test".into(), 0, 0).unwrap())
            .await
            .unwrap();
        assert!(!path.exists());
    }
}
