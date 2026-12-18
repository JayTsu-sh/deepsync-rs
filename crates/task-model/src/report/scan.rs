//! 按目录替换贡献，避免重复列举增加累计数。
use data_mover_model::ObservationSupport;
use serde::{Deserialize, Serialize};
use std::fmt;

/// 报告中按逻辑条目类型统计的数量。字段名也是检查点和回调的序列化契约。
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct EntryKindCounts {
    pub directories: u64,
    pub regular_files: u64,
    pub symlinks: u64,
    pub block_devices: u64,
    pub character_devices: u64,
    pub fifos: u64,
    pub sockets: u64,
    pub unknown: u64,
}

impl EntryKindCounts {
    pub fn total(self) -> u64 {
        self.directories
            .saturating_add(self.regular_files)
            .saturating_add(self.symlinks)
            .saturating_add(self.block_devices)
            .saturating_add(self.character_devices)
            .saturating_add(self.fifos)
            .saturating_add(self.sockets)
            .saturating_add(self.unknown)
    }

    fn combine(self, other: Self, op: fn(u64, u64) -> u64) -> Self {
        Self {
            directories: op(self.directories, other.directories),
            regular_files: op(self.regular_files, other.regular_files),
            symlinks: op(self.symlinks, other.symlinks),
            block_devices: op(self.block_devices, other.block_devices),
            character_devices: op(self.character_devices, other.character_devices),
            fifos: op(self.fifos, other.fifos),
            sockets: op(self.sockets, other.sockets),
            unknown: op(self.unknown, other.unknown),
        }
    }
}

/// 每个目录的直属孩子贡献；历史版本与逻辑 entry 分开计数。
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct ScanCounts {
    pub scanned: EntryKindCounts,
    pub filtered: EntryKindCounts,
    pub retained: EntryKindCounts,
    pub failed: EntryKindCounts,
    pub vanished: EntryKindCounts,
    pub pruned_directories: u64,
    pub truncated_directories: u64,
    pub regular_file_bytes: u64,
    pub unknown_file_sizes: u64,
    pub versions: u64,
    pub delete_markers: u64,
    pub all_versions_bytes: u64,
    pub completed_listings: u64,
    pub interrupted_listings: u64,
    pub unreadable_listings: u64,
    pub vanished_listings: u64,
}

impl ScanCounts {
    /// 去掉该目录旧贡献再替换；重放本身不能增加累计计数。
    pub fn replace(&mut self, old: &Self, new: &Self) {
        macro_rules! kinds {
            ($($field:ident),*) => { $(self.$field = self.$field.combine(old.$field, u64::saturating_sub)
                .combine(new.$field, u64::saturating_add);)* };
        }
        kinds!(scanned, filtered, retained, failed, vanished);
        macro_rules! scalars { ($($field:ident),*) => { $(self.$field = self.$field.saturating_sub(old.$field).saturating_add(new.$field);)* }; }
        scalars!(
            pruned_directories,
            truncated_directories,
            regular_file_bytes,
            unknown_file_sizes,
            versions,
            delete_markers,
            all_versions_bytes,
            completed_listings,
            interrupted_listings,
            unreadable_listings,
            vanished_listings
        );
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StatisticSupport {
    Supported,
    Unsupported,
    NotApplicable,
    Unknown,
}

impl From<ObservationSupport> for StatisticSupport {
    fn from(value: ObservationSupport) -> Self {
        match value {
            ObservationSupport::Supported => Self::Supported,
            ObservationSupport::Unsupported => Self::Unsupported,
            ObservationSupport::NotApplicable => Self::NotApplicable,
            ObservationSupport::Unknown => Self::Unknown,
        }
    }
}

/// 只读取连接已经声明的能力；不为统计增加逐文件 RPC。
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ScanCapabilities {
    pub backend: String,
    pub symlinks: StatisticSupport,
    pub special_files: StatisticSupport,
    pub directory_objects: bool,
    pub metadata: Vec<MetadataStatisticCapability>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct MetadataStatisticCapability {
    pub family: String,
    pub support: StatisticSupport,
    pub requested: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ScanSnapshot {
    pub scanned_entries: u64,
    pub filtered_entries: u64,
    pub retained_entries: u64,
    pub counts: ScanCounts,
    pub complete: bool,
    #[serde(default)]
    pub restarts: u64,
    #[serde(default)]
    pub distributions_complete: bool,
    #[serde(default)]
    pub distributions_reconciled: bool,
    pub capabilities: ScanCapabilities,
}

impl ScanSnapshot {
    /// CLI 与最终报告只发布完整且与逻辑条目口径一致的分布。
    pub fn has_distributions(&self) -> bool {
        self.can_reconcile_distributions() && (self.distributions_complete || self.distributions_reconciled)
    }

    /// 多版本和特殊条目的逻辑计数与明细行口径不同，不能直接对比分布。
    pub fn can_reconcile_distributions(&self) -> bool {
        let retained = self.counts.retained;
        let ordinary = retained.directories + retained.regular_files + retained.symlinks;
        self.complete && self.counts.versions == 0 && self.counts.delete_markers == 0 && ordinary == retained.total()
    }

    pub fn valid_checkpoint(&self, observed: u64) -> bool {
        let accounted = self
            .counts
            .filtered
            .combine(self.counts.retained, u64::saturating_add)
            .combine(self.counts.failed, u64::saturating_add)
            .combine(self.counts.vanished, u64::saturating_add);
        self.counts.scanned == accounted
            && self.scanned_entries == self.counts.scanned.total()
            && self.scanned_entries == observed
            && self.filtered_entries == self.counts.filtered.total()
            && self.retained_entries == self.counts.retained.total()
    }
    pub fn new(capabilities: ScanCapabilities) -> Self {
        Self {
            scanned_entries: 0,
            filtered_entries: 0,
            retained_entries: 0,
            counts: ScanCounts::default(),
            complete: false,
            restarts: 0,
            distributions_complete: true,
            distributions_reconciled: false,
            capabilities,
        }
    }

    pub fn replace(&mut self, old: &ScanCounts, new: &ScanCounts) {
        self.counts.replace(old, new);
        self.refresh_totals();
    }

    /// 截取已确认前缀时，实时分布可能含未确认的条目。
    pub fn set_prefix(&mut self, counts: ScanCounts) {
        self.counts = counts;
        self.refresh_totals();
        self.distributions_complete = self.retained_entries == 0;
    }

    pub fn restart_from(&mut self, counts: ScanCounts) {
        self.set_prefix(counts);
        self.restarts = self.restarts.saturating_add(1);
        self.complete = false;
        self.distributions_reconciled = false;
    }

    fn refresh_totals(&mut self) {
        self.scanned_entries = self.counts.scanned.total();
        self.filtered_entries = self.counts.filtered.total();
        self.retained_entries = self.counts.retained.total();
    }
}

impl fmt::Display for ScanSnapshot {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            output,
            "Scanned Entries: {}\nFiltered Entries: {}\nRetained Entries: {}",
            self.scanned_entries, self.filtered_entries, self.retained_entries
        )?;
        writeln!(
            output,
            "{:<20} {:>12} {:>12} {:>12}",
            "Entry type", "Scanned", "Filtered", "Retained"
        )?;
        macro_rules! rows { ($(($name:literal,$field:ident)),*) => { $(writeln!(output,"{:<20} {:>12} {:>12} {:>12}",$name,self.counts.scanned.$field,self.counts.filtered.$field,self.counts.retained.$field)?;)* }; }
        rows!(
            ("Directories", directories),
            ("Regular files", regular_files),
            ("Symlinks", symlinks),
            ("Block devices", block_devices),
            ("Character devices", character_devices),
            ("FIFOs", fifos),
            ("Sockets", sockets),
            ("Unknown", unknown)
        );
        writeln!(
            output,
            "Regular file bytes: {} (unknown sizes: {})",
            self.counts.regular_file_bytes, self.counts.unknown_file_sizes
        )?;
        writeln!(
            output,
            "Versions: {}; delete markers: {}; all version bytes: {}",
            self.counts.versions, self.counts.delete_markers, self.counts.all_versions_bytes
        )?;
        write!(
            output,
            "Complete: {}; symlink support: {:?}; special-file support: {:?}",
            self.complete, self.capabilities.symlinks, self.capabilities.special_files
        )
    }
}
