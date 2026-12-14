//! 业务批次同时受配置行数和实际路径字节限制。单个观察（包括历史分段）不拆开。
use data_mover::model::ObservedEntry;
use std::mem;

pub(crate) const MAX_PATH_BYTES: usize = 16 * 1024 * 1024;

pub(crate) fn observation_path_bytes(entry: &ObservedEntry) -> usize {
    let versions = entry.history().map_or(1, |history| history.records().len().max(1));
    entry.path().as_str().len().saturating_mul(versions)
}

pub(crate) struct PathBatch<T> {
    rows: Vec<T>,
    bytes: usize,
    limit: usize,
}

impl<T> PathBatch<T> {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            rows: Vec::new(),
            bytes: 0,
            limit: limit.max(1),
        }
    }

    pub(crate) fn rows(&self) -> &[T] {
        &self.rows
    }

    #[must_use]
    pub(crate) fn push(&mut self, row: T, path_bytes: usize) -> bool {
        self.rows.push(row);
        self.bytes = self.bytes.saturating_add(path_bytes);
        self.rows.len() >= self.limit || self.bytes >= MAX_PATH_BYTES
    }

    pub(crate) fn clear(&mut self) {
        self.rows.clear();
        self.bytes = 0;
    }

    pub(crate) fn append_if_fits(&mut self, tail: &mut Self) {
        if tail.rows.len() <= self.limit.saturating_sub(self.rows.len())
            && tail.bytes <= MAX_PATH_BYTES.saturating_sub(self.bytes)
        {
            if self.rows.is_empty() {
                mem::swap(&mut self.rows, &mut tail.rows);
            } else {
                self.rows.append(&mut tail.rows);
            }
            self.bytes += mem::take(&mut tail.bytes);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_few_4k_ascii_paths_do_not_shrink_an_ordinary_batch() {
        let long = "a".repeat(4096);
        let mut batch = PathBatch::new(100_000);
        for i in 0..100_000 {
            let path = if i % 10_000 == 0 { long.as_str() } else { "dir/file" };
            assert_eq!(batch.push(path, path.len()), i == 99_999);
        }
        assert_eq!(batch.rows()[90_000], long);
    }

    #[test]
    fn path_bytes_limit_merging_and_reset_on_flush() {
        let mut batch = PathBatch::new(100_000);
        let path = "a".repeat(4096);
        for _ in 0..4095 {
            assert!(!batch.push(&path, path.len()));
        }
        let mut tail = PathBatch::new(100_000);
        assert!(!tail.push(&path, path.len()));
        assert!(!tail.push(&path, path.len()));
        batch.append_if_fits(&mut tail);
        assert_eq!(tail.rows().len(), 2);
        assert!(batch.push(&path, path.len()));
        batch.clear();
        batch.append_if_fits(&mut tail);
        assert_eq!(batch.rows().len(), 2);
        assert!(tail.rows().is_empty());
    }
}
