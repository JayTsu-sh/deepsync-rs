//! 错误事件与增量条目共用的计数口径。
use crate::{ErrorEvent, observation::EntryStatistics};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ErrorStats {
    pub scan: usize,
    pub copy: usize,
    pub copy_acl: usize,
    pub copy_xattr: usize,
    pub delete: usize,
    pub rename: usize,
    pub symlink_op: usize,
    pub pack: usize,
    pub integrity_check: usize,
}

impl ErrorStats {
    pub fn record(&mut self, event: ErrorEvent) {
        match event {
            ErrorEvent::Scan => self.scan += 1,
            ErrorEvent::Copy => self.copy += 1,
            ErrorEvent::CopyAcl => self.copy_acl += 1,
            ErrorEvent::CopyXattr => self.copy_xattr += 1,
            ErrorEvent::Delete => self.delete += 1,
            ErrorEvent::Rename => self.rename += 1,
            ErrorEvent::SymlinkOp => self.symlink_op += 1,
            ErrorEvent::Pack => self.pack += 1,
            ErrorEvent::IntegrityCheck => self.integrity_check += 1,
        }
    }

    pub fn total(&self) -> usize {
        self.scan
            + self.copy
            + self.copy_acl
            + self.copy_xattr
            + self.delete
            + self.rename
            + self.symlink_op
            + self.pack
            + self.integrity_check
    }

    pub fn is_empty(&self) -> bool {
        self.total() == 0
    }
}

/// 增量变化的类型统计；总数包含未归入目录、普通文件、软链接的条目。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DeltaCounts {
    pub dir_count: usize,
    pub dir_size: i64,
    pub regular_file_count: usize,
    pub regular_file_size: i64,
    pub symlink_count: usize,
    pub symlink_size: i64,
    /// 其余类型（含特殊文件）；细分种类见扫描的 typed counts。
    #[serde(default)]
    pub other_entry_count: usize,
    #[serde(default)]
    pub other_entry_size: i64,
}

impl DeltaCounts {
    pub fn total_count(&self) -> usize {
        self.dir_count + self.regular_file_count + self.symlink_count + self.other_entry_count
    }

    pub fn total_file_count(&self) -> usize {
        self.regular_file_count + self.symlink_count + self.other_entry_count
    }

    pub fn total_size(&self) -> i64 {
        self.dir_size + self.regular_file_size + self.symlink_size + self.other_entry_size
    }

    pub fn add(&mut self, entry: &impl EntryStatistics) {
        let size = entry.get_size() as i64;
        if entry.get_is_dir() {
            self.dir_count += entry.entry_count();
            self.dir_size += size;
        } else if entry.get_is_symlink() {
            self.symlink_count += entry.entry_count();
            self.symlink_size += size;
        } else if entry.get_is_regular_file() {
            self.regular_file_count += entry.entry_count();
            self.regular_file_size += size;
        } else {
            self.other_entry_count += entry.entry_count();
            self.other_entry_size += size;
        }
    }
}
