//! 扫描保留原生观察对象；逐版本视图只用于统计、比较和数据库行投影。
use crate::{ChangeKind, ObservedEntryExt, Result};
use data_mover_model::{
    EntryKind, MetadataObservations, ObjectHistory, ObservedEntry, PrincipalIdentity, SourceIdentity, SourceVersion,
    StoragePath, StorageTimestamp, VersionRecord,
};
use std::{
    borrow::Cow,
    path::Path,
    sync::{Arc, OnceLock},
};

/// 扫描和完成事件共用的统计事实；逐版本视图借用所选记录。
pub trait EntryStatistics {
    fn entry_count(&self) -> usize {
        1
    }
    fn distribution_size(&self) -> u64 {
        self.get_size()
    }
    fn get_size(&self) -> u64;
    fn get_name(&self) -> &str;
    fn get_relative_path(&self) -> &Path;
    fn get_extension(&self) -> Option<&str>;
    fn get_is_dir(&self) -> bool;
    fn get_is_symlink(&self) -> bool;
    fn get_is_regular_file(&self) -> bool;
    fn get_mtime(&self) -> i64;
}

/// entry 阶段计数借用原始观察，字节数使用该阶段实际选择的版本载荷总量。
pub struct EntryProgress<'a> {
    pub entry: &'a ObservedEntry,
    pub logical_bytes: u64,
    pub count_entry: bool,
    pub distribution_bytes: Option<u64>,
}

impl<'a> EntryProgress<'a> {
    /// 完整枚举后计一个 entry；字节按段相加，不保留按总对象数增长的去重集合。
    pub fn copy_inventory(entry: &'a ObservedEntry, latest_only: bool) -> Self {
        let logical_bytes = entry.history().map_or_else(
            || entry.size().unwrap_or_default(),
            |history| {
                history
                    .records()
                    .iter()
                    .filter(|version| !latest_only || version.is_latest())
                    .fold(0u64, |sum, version| {
                        sum.saturating_add(version.size().unwrap_or_default())
                    })
            },
        );
        Self {
            entry,
            logical_bytes,
            count_entry: entry.history().is_none_or(ObjectHistory::is_complete),
            distribution_bytes: Some(entry.history().map_or_else(
                || entry.size().unwrap_or_default(),
                |history| {
                    if latest_only {
                        history.current().and_then(VersionRecord::size).unwrap_or_default()
                    } else {
                        history.largest_version().unwrap_or_default()
                    }
                },
            )),
        }
    }
}

impl EntryStatistics for EntryProgress<'_> {
    fn entry_count(&self) -> usize {
        usize::from(self.count_entry)
    }
    fn distribution_size(&self) -> u64 {
        self.distribution_bytes.unwrap_or(self.logical_bytes)
    }
    fn get_size(&self) -> u64 {
        self.logical_bytes
    }
    fn get_name(&self) -> &str {
        ObservedEntryExt::get_name(self.entry)
    }
    fn get_relative_path(&self) -> &Path {
        ObservedEntryExt::get_relative_path(self.entry)
    }
    fn get_extension(&self) -> Option<&str> {
        ObservedEntryExt::get_extension(self.entry)
    }
    fn get_is_dir(&self) -> bool {
        ObservedEntryExt::get_is_dir(self.entry)
    }
    fn get_is_symlink(&self) -> bool {
        ObservedEntryExt::get_is_symlink(self.entry)
    }
    fn get_is_regular_file(&self) -> bool {
        ObservedEntryExt::get_is_regular_file(self.entry)
    }
    fn get_mtime(&self) -> i64 {
        ObservedEntryExt::get_mtime(self.entry)
    }
}
impl EntryStatistics for ObservedEntry {
    fn get_size(&self) -> u64 {
        ObservedEntryExt::get_size(self)
    }
    fn get_name(&self) -> &str {
        ObservedEntryExt::get_name(self)
    }
    fn get_relative_path(&self) -> &Path {
        ObservedEntryExt::get_relative_path(self)
    }
    fn get_extension(&self) -> Option<&str> {
        ObservedEntryExt::get_extension(self)
    }
    fn get_is_dir(&self) -> bool {
        ObservedEntryExt::get_is_dir(self)
    }
    fn get_is_symlink(&self) -> bool {
        ObservedEntryExt::get_is_symlink(self)
    }
    fn get_is_regular_file(&self) -> bool {
        ObservedEntryExt::get_is_regular_file(self)
    }
    fn get_mtime(&self) -> i64 {
        ObservedEntryExt::get_mtime(self)
    }
}

/// 增量事件选择某个历史版本；多个事件共享原始 ObservedEntry。
#[derive(Clone, Debug)]
pub struct ObservedItem {
    pub entry: Arc<ObservedEntry>,
    pub version_index: Option<usize>,
}
impl ObservedItem {
    pub fn view(&self) -> ObservedView<'_> {
        ObservedView {
            entry: &self.entry,
            version_index: self.version_index,
        }
    }
    pub fn all(entry: &Arc<ObservedEntry>) -> impl Iterator<Item = Self> + '_ {
        let count = entry.history().map_or(1, |history| history.records().len());
        (0..count).map(move |index| Self {
            entry: Arc::clone(entry),
            version_index: entry.history().map(|_| index),
        })
    }
}

impl From<Arc<ObservedEntry>> for ObservedItem {
    fn from(entry: Arc<ObservedEntry>) -> Self {
        let version_index = entry.history().and_then(|history| {
            if history.records().len() == 1 {
                Some(0)
            } else {
                history.records().iter().position(|record| record.is_latest())
            }
        });
        Self { entry, version_index }
    }
}
impl AsRef<ObservedEntry> for ObservedItem {
    fn as_ref(&self) -> &ObservedEntry {
        &self.entry
    }
}

#[derive(Clone, Copy)]
pub struct ObservedView<'a> {
    pub entry: &'a ObservedEntry,
    pub version_index: Option<usize>,
}
#[derive(Clone)]
pub struct ObservedViews<'a> {
    entry: &'a ObservedEntry,
    indices: std::ops::Range<usize>,
}
impl<'a> Iterator for ObservedViews<'a> {
    type Item = ObservedView<'a>;
    fn next(&mut self) -> Option<Self::Item> {
        self.indices.next().map(|index| ObservedView {
            entry: self.entry,
            version_index: self.entry.history().map(|_| index),
        })
    }
}
impl<'a> ObservedView<'a> {
    /// 传输借用真实目录标记对象；逻辑目录仍用于编号、统计和目录生命周期。
    pub fn payload(self) -> Self {
        if self.version_index.is_none()
            && let Some(marker) = self.entry.directory_marker_object()
        {
            Self {
                entry: marker,
                version_index: None,
            }
        } else {
            self
        }
    }
    pub fn all(entry: &'a ObservedEntry) -> ObservedViews<'a> {
        ObservedViews {
            entry,
            indices: 0..entry.history().map_or(1, |history| history.records().len()),
        }
    }
    pub fn version(&self) -> Option<&'a VersionRecord> {
        self.version_index
            .and_then(|index| self.entry.history()?.records().get(index))
    }
    pub fn source_identity(&self) -> &'a SourceIdentity {
        self.version()
            .map_or(self.entry.source_identity(), VersionRecord::identity)
    }
    pub fn source_version(&self) -> Option<SourceVersion> {
        if self.entry.history().is_none() {
            Some(SourceVersion::Current)
        } else {
            self.version()?.source()
        }
    }
    pub fn source_path(&self) -> Result<StoragePath> {
        Ok(self
            .entry
            .history_source_path()?
            .unwrap_or_else(|| self.entry.path().clone()))
    }
    pub fn version_id(&self) -> &'a str {
        self.version()
            .map_or("", |record| record.version_id().unwrap_or("null"))
    }
    /// 同一观察的各版本共用任务路径键。历史段借首条记录保留目录对象的尾斜线，无需查找最新版本。
    pub fn entry_path_key(entry: &'a ObservedEntry) -> Cow<'a, str> {
        Self {
            entry,
            version_index: entry.history().map(|_| 0),
        }
        .path_key()
    }

    /// 普通路径借用原生观察；历史目录对象的任务键保留尾部斜线。
    pub fn path_key(&self) -> Cow<'a, str> {
        if self.version().is_some() && self.entry.kind() == EntryKind::Directory {
            Cow::Owned(format!("{}/", self.entry.path().as_str()))
        } else {
            Cow::Borrowed(self.entry.path().as_str())
        }
    }
    /// Permission facts belong to the selected version, never to the history container.
    pub fn mode(&self) -> Option<u32> {
        self.metadata()
            .ownership_mode()
            .value()
            .map(|owner| owner.mode)
            .or_else(|| {
                self.version_index
                    .is_none()
                    .then(|| self.entry.permissions()?.mode)
                    .flatten()
            })
    }
    pub fn uid(&self) -> Option<u32> {
        self.metadata()
            .ownership_mode()
            .value()
            .map(|owner| owner.uid)
            .or_else(|| {
                if self.version_index.is_some() {
                    return None;
                }
                match self.entry.permissions()?.owner.as_ref()? {
                    PrincipalIdentity::Numeric(uid) => Some(*uid),
                    PrincipalIdentity::Named(_) => None,
                }
            })
    }
    pub fn gid(&self) -> Option<u32> {
        self.metadata()
            .ownership_mode()
            .value()
            .map(|owner| owner.gid)
            .or_else(|| {
                if self.version_index.is_some() {
                    return None;
                }
                match self.entry.permissions()?.group.as_ref()? {
                    PrincipalIdentity::Numeric(gid) => Some(*gid),
                    PrincipalIdentity::Named(_) => None,
                }
            })
    }
    pub fn metadata(&self) -> &'a MetadataObservations {
        if let Some(version) = self.version() {
            static EMPTY: OnceLock<MetadataObservations> = OnceLock::new();
            version
                .metadata()
                .unwrap_or_else(|| EMPTY.get_or_init(MetadataObservations::default))
        } else {
            self.entry.metadata()
        }
    }
}
impl EntryStatistics for ObservedView<'_> {
    fn get_size(&self) -> u64 {
        self.version().map_or_else(
            || self.entry.size().unwrap_or_default(),
            |record| record.size().unwrap_or_default(),
        )
    }
    fn get_name(&self) -> &str {
        self.get_relative_path()
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default()
    }
    fn get_relative_path(&self) -> &Path {
        Path::new(self.entry.path().as_str())
    }
    fn get_extension(&self) -> Option<&str> {
        self.get_relative_path().extension().and_then(|ext| ext.to_str())
    }
    fn get_is_dir(&self) -> bool {
        self.entry.kind() == EntryKind::Directory
    }
    fn get_is_symlink(&self) -> bool {
        self.entry.kind() == EntryKind::Symlink
    }
    fn get_is_regular_file(&self) -> bool {
        self.entry.kind() == EntryKind::File
    }
    fn get_mtime(&self) -> i64 {
        let modified = self.version().map_or_else(
            || {
                self.entry
                    .metadata()
                    .timestamps()
                    .value()
                    .and_then(|times| times.modified)
                    .or(self.entry.modified())
            },
            VersionRecord::modified,
        );
        timestamp_nanos(modified)
    }
}
pub fn timestamp_nanos(time: Option<StorageTimestamp>) -> i64 {
    time.map_or(0, |value| {
        value.unix_nanos().clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
    })
}

#[derive(Clone, Debug)]
pub enum ObservedScanEvent {
    New(ObservedItem),
    /// 带身份的路径未确认匹配；整轮结束后再区分新增、重命名和新增硬链接。
    Candidate(ObservedItem),
    Changed {
        item: ObservedItem,
        kind: ChangeKind,
    },
    Deleted(ObservedItem),
    Renamed {
        from: ObservedItem,
        to: ObservedItem,
    },
}
impl ObservedScanEvent {
    pub fn item(&self) -> &ObservedItem {
        match self {
            Self::Candidate(item) | Self::New(item) | Self::Changed { item, .. } | Self::Deleted(item) => item,
            Self::Renamed { to, .. } => to,
        }
    }
    pub fn operation(&self) -> &'static str {
        match self {
            Self::New(_) => "new",
            Self::Candidate(_) => "candidate_new",
            Self::Changed { kind, .. } => kind.as_state_str(),
            Self::Deleted(_) => "deleted",
            Self::Renamed { .. } => "rename",
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod path_tests {
    use super::*;
    use crate::observed_fixtures::directory_marker;
    use data_mover_model::BackendKind;
    use data_mover_model::{
        BackendIdentity, HistoryOrder, IdentityStrength, ObjectHistory, RecordKind, SourceIdentity, StoragePath,
    };

    #[test]
    fn directory_payload_borrows_marker_without_changing_logical_view() {
        let entry = directory_marker("folder", vec![("tag".into(), "value".into())]);
        let item = ObservedItem::from(Arc::new(entry));
        let logical = item.view();
        let payload = logical.payload();
        assert!(logical.get_is_dir());
        assert_eq!(logical.path_key(), "folder");
        assert_eq!(ObservedView::entry_path_key(&item.entry), "folder");
        assert_eq!(payload.source_path().unwrap().as_str(), "folder/");
        assert!(std::ptr::eq(
            payload.entry,
            item.entry.directory_marker_object().unwrap()
        ));
        assert_eq!(payload.metadata().tags().value().unwrap()[0].value(), "value");
        assert_eq!(Arc::strong_count(&item.entry), 1);
    }

    #[test]
    fn borrowed_projection_keeps_regular_and_versioned_directory_path_keys() {
        let backend = BackendIdentity::new(BackendKind::S3, "sql-path-fixture").unwrap();
        let identity = SourceIdentity::new(backend, IdentityStrength::PathScoped, b"folder").unwrap();
        let history = ObjectHistory::whole(
            vec![
                VersionRecord::from_listing(
                    "v1",
                    true,
                    RecordKind::Object {
                        size: 0,
                        etag: "etag".into(),
                        modified: None,
                    },
                    identity.clone(),
                )
                .unwrap(),
            ],
            HistoryOrder::Server,
        )
        .unwrap();
        let directory = ObservedEntry::new(
            StoragePath::new("folder").unwrap(),
            EntryKind::Directory,
            None,
            None,
            identity,
        )
        .unwrap()
        .with_history(Some(Box::new(history)))
        .unwrap();
        let current = ObservedView {
            entry: &directory,
            version_index: None,
        };
        let historical = ObservedView {
            entry: &directory,
            version_index: Some(0),
        };
        assert_eq!(current.path_key(), "folder");
        assert_eq!(historical.path_key(), "folder/");
        assert_eq!(ObservedView::entry_path_key(&directory), "folder/");
        assert_eq!(historical.version_id(), "v1");
    }
}
