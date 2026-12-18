//! 复制预检按句柄升序交付歧义身份。首个分页以内直接查内存，超过一页后使用
//! 匿名临时文件；只索引固定长度身份，不暂存条目或扫描结果。任何 I/O 错误停止清理。
use crate::execution::queries::{check_scan_cancellation, run_blocking_with_cancellation};
use std::{
    collections::HashSet,
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
};

use super::PAGE_ROWS;
use crate::{DatabaseError, Result};

type Key = [u8; 32];

#[derive(Default)]
pub(super) struct LinkIndex {
    memory: Vec<Key>,
    file: Option<File>,
    count: usize,
    last: Option<Key>,
    reported: usize,
}

impl LinkIndex {
    // 等待磁盘操作时若外层取消了 future，不能将已经移交的索引当成空集。
    fn take_file(&mut self) -> Result<Option<File>> {
        if self.count != self.memory.len() && self.file.is_none() {
            return Err(DatabaseError::ConversionError("硬链接索引不可用，停止清理".into()));
        }
        Ok(self.file.take())
    }

    pub(super) fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub(super) fn pending(&self) -> bool {
        self.reported < self.count
    }

    pub(super) async fn append(&mut self, keys: Vec<Key>) -> Result<()> {
        check_scan_cancellation()?;
        let Some(last) = keys.last().copied() else {
            return Ok(());
        };
        if self.last.is_some_and(|prev| prev >= keys[0]) || keys.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(DatabaseError::ConversionError("歧义硬链接身份未按严格升序返回".into()));
        }
        self.last = Some(last);
        self.count += keys.len();
        if self.count <= PAGE_ROWS {
            self.memory.extend(keys);
        } else {
            let file = self.file.take();
            let first = std::mem::take(&mut self.memory);
            self.file = Some(
                run_blocking_with_cancellation(move || -> Result<File> {
                    let mut file = match file {
                        Some(file) => file,
                        None => tempfile::tempfile()?,
                    };
                    check_scan_cancellation()?;
                    file.write_all(first.as_flattened())?;
                    check_scan_cancellation()?;
                    file.write_all(keys.as_flattened())?;
                    Ok(file)
                })
                .await?,
            );
        }
        Ok(())
    }

    pub(super) async fn next_page(&mut self) -> Result<Vec<Key>> {
        check_scan_cancellation()?;
        let start = self.reported;
        let end = self.count.min(start + PAGE_ROWS);
        let result = if let Some(mut file) = self.take_file()? {
            let (file, keys) = run_blocking_with_cancellation(move || -> Result<_> {
                file.seek(SeekFrom::Start(start as u64 * 32))?;
                let mut keys = vec![[0; 32]; end - start];
                check_scan_cancellation()?;
                file.read_exact(keys.as_flattened_mut())?;
                Ok((file, keys))
            })
            .await?;
            self.file = Some(file);
            keys
        } else {
            self.memory[start..end].to_vec()
        };
        self.reported = end;
        Ok(result)
    }

    // 每个候选页只切换一次线程。按查询键二分，避免为每次翻页重新装入整份索引。
    pub(super) async fn matching(&mut self, keys: Vec<Key>) -> Result<HashSet<Key>> {
        check_scan_cancellation()?;
        let Some(mut file) = self.take_file()? else {
            return Ok(keys
                .into_iter()
                .filter(|key| self.memory.binary_search(key).is_ok())
                .collect());
        };
        let count = self.count;
        let (file, found) = run_blocking_with_cancellation(move || -> Result<_> {
            let mut found = HashSet::new();
            // 候选本身最多一页。将查询按中间页分组，多个键共享上层读取。
            let mut keys = keys;
            keys.sort_unstable();
            keys.dedup();
            let mut page = vec![[0; 32]; PAGE_ROWS];
            let mut pending = vec![(0, count.div_ceil(PAGE_ROWS), keys.as_slice())];
            while let Some((lo, hi, group)) = pending.pop() {
                if lo >= hi || group.is_empty() {
                    continue;
                }
                check_scan_cancellation()?;
                let mid = lo + (hi - lo) / 2;
                let start = mid * PAGE_ROWS;
                let rows = &mut page[..PAGE_ROWS.min(count - start)];
                file.seek(SeekFrom::Start(start as u64 * 32))?;
                check_scan_cancellation()?;
                file.read_exact(rows.as_flattened_mut())?;
                let left = group.partition_point(|key| *key < rows[0]);
                let right = group.partition_point(|key| *key <= rows[rows.len() - 1]);
                found.extend(
                    group[left..right]
                        .iter()
                        .copied()
                        .filter(|key| rows.binary_search(key).is_ok()),
                );
                pending.push((lo, mid, &group[..left]));
                pending.push((mid + 1, hi, &group[right..]));
            }
            Ok((file, found))
        })
        .await?;
        self.file = Some(file);
        Ok(found)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::queries::with_scan_cancellation;
    use std::{sync::mpsc, time::Duration};
    use tokio::{
        runtime::Builder,
        sync::oneshot,
        task::{spawn_blocking, yield_now},
        time::timeout,
    };
    use tokio_util::sync::CancellationToken;

    fn key(i: usize) -> Key {
        let mut out = [0; 32];
        out[..8].copy_from_slice(&(i as u64 * 2).to_be_bytes());
        out
    }

    #[tokio::test]
    async fn spill_keeps_order_and_exact_membership_across_pages() -> Result<()> {
        let mut index = LinkIndex::default();
        for page in 0..3 {
            let start = page * PAGE_ROWS;
            index.append((start..start + PAGE_ROWS).map(key).collect()).await?;
            assert!(index.memory.len() <= PAGE_ROWS);
            assert_eq!(index.file.is_some(), page > 0);
        }
        index.append(vec![key(3 * PAGE_ROWS)]).await?;
        assert!(index.append(vec![key(0)]).await.is_err());
        for page in 0..4 {
            let rows = index.next_page().await?;
            let start = page * PAGE_ROWS;
            assert_eq!(
                rows,
                (start..(start + PAGE_ROWS).min(3 * PAGE_ROWS + 1))
                    .map(key)
                    .collect::<Vec<_>>()
            );
            let mut missing = key(start);
            missing[31] = 1;
            assert_eq!(
                index.matching(vec![missing, key(start), key(0)]).await?,
                HashSet::from([key(start), key(0)])
            );
        }
        assert!(!index.pending());
        let keys = (0..PAGE_ROWS).map(|i| key(i * 3)).rev().collect::<Vec<_>>();
        assert_eq!(index.matching(keys.clone()).await?, keys.into_iter().collect());
        index
            .file
            .as_ref()
            .ok_or_else(|| DatabaseError::ConversionError("缺少索引".into()))?
            .set_len(0)?;
        assert!(index.matching(vec![key(0)]).await.is_err());
        assert!(index.matching(vec![key(0)]).await.is_err());
        Ok(())
    }

    #[test]
    fn cancellation_skips_queued_index_io() -> Result<()> {
        let runtime = Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_time()
            .build()?;
        runtime.block_on(async {
            let mut index = LinkIndex::default();
            index.append((0..PAGE_ROWS).map(key).collect()).await?;
            index.append(vec![key(PAGE_ROWS)]).await?;
            let (release, waiting) = mpsc::channel::<()>();
            let occupied = spawn_blocking(move || waiting.recv_timeout(Duration::from_secs(5)));
            let token = CancellationToken::new();
            let queued = with_scan_cancellation(token.clone(), None, index.matching(vec![key(0)]));
            tokio::pin!(queued);
            tokio::select! {
                biased;
                value = &mut queued => panic!("排队期间意外完成 {value:?}"),
                () = yield_now() => {}
            }
            token.cancel();
            let result = timeout(Duration::from_secs(1), &mut queued).await;
            drop(release);
            let _ = occupied.await?;
            assert!(matches!(result, Ok(Err(DatabaseError::ScanCancelled))));
            Ok(())
        })
    }

    #[tokio::test]
    async fn cancellation_joins_started_index_io_and_stops_at_next_boundary() -> Result<()> {
        let token = CancellationToken::new();
        let (notify, started) = oneshot::channel();
        let (release, waiting) = mpsc::channel::<()>();
        let (complete, finished) = oneshot::channel();
        let operation = with_scan_cancellation(
            token.clone(),
            None,
            run_blocking_with_cancellation(move || {
                let _ = notify.send(());
                let _ = waiting.recv_timeout(Duration::from_secs(5));
                let _ = complete.send(());
                check_scan_cancellation()?;
                panic!("取消后不能读取下一页")
            }),
        );
        tokio::pin!(operation);
        tokio::select! {
            result = &mut operation => panic!("操作提前返回 {result:?}"),
            _ = started => {}
        }
        token.cancel();
        tokio::select! {
            biased;
            result = &mut operation => panic!("未等待在途操作 {result:?}"),
            () = yield_now() => {}
        }
        drop(release);
        let result: Result<()> = operation.await;
        assert!(matches!(result, Err(DatabaseError::ScanCancelled)));
        assert!(finished.await.is_ok());
        Ok(())
    }
}
