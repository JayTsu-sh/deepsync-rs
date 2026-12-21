//! `ClickHouse` 目录行及事件行的编码；查询和任务入口不暴露 SQL 行 DTO。

use crate::catalogue::CopyCatalogueEntry;

use std::{collections::BTreeMap, path::Path, sync::Arc, time::SystemTime};

use data_mover::model::{BackendIdentity, BackendKind};
use serde::{Deserialize, Serialize};
use serde_json::json;
use task_model::diagnostics::safe_diagnostic_text;
use task_model::observation::{ObservedItem, ObservedView};
use task_model::{CopyCompletion, CopyReadiness, SourcePresence, TargetDeletionOutcome};
use {
    data_mover::model::ObservedEntry,
    task_model::{ObservedEntryExt, StorageEntryMessage},
};

use crate::error::{DatabaseError, Result};
use crate::scan::rows::{capture_summary, incremental_record};
use crate::schema::entry::EntrySummary;

/// Borrowed exclusion keys are serialized while the classification owns their strings.
#[derive(clickhouse::Row, Serialize)]
pub(crate) struct ExcludeRecord<'a> {
    pub relative_path: &'a str,
    pub version_id: &'a str,
    pub data_unchanged: bool,
}

/// 文件扫描记录结构体
/// 统一的数据结构，用于存储文件系统扫描结果
#[derive(Debug, Clone, Serialize, Deserialize, clickhouse::Row)]
pub(crate) struct StorageEntryRecord {
    /// 文件或目录的名称
    pub name: String,
    /// 相对路径(主键)
    pub relative_path: String,
    /// 文件大小（字节）
    pub size: u64,
    /// 文件扩展名（可选）
    pub ext: Option<String>,
    /// 创建时间（时间戳）
    pub ctime: i64,
    /// 修改时间（时间戳）
    pub mtime: i64,
    /// 访问时间（时间戳）
    pub atime: i64,
    /// Unix权限模式（可选，如0o755）
    pub mode: Option<u32>,
    /// 存储类型 ("nas" 或 "s3")
    pub storage_type: String,
    /// 是否为符号链接
    pub is_symlink: bool,
    /// 是否为目录
    pub is_dir: bool,
    /// 是否为普通文件
    pub is_regular_file: bool,
    /// 硬链接数量
    pub hard_links: u32,
    /// 当前扫描状态
    pub current_state: u8,
    /// 用户ID
    pub uid: Option<u32>,
    /// 组ID
    pub gid: Option<u32>,
    /// 索引节点号
    pub ino: Option<u64>,
    /// 文件句柄（NFS file handle / CIFS file ID 等）
    pub file_handle: Option<String>,
    /// 对象版本ID（S3多版本使用）
    pub version_id: String,
    /// 文件标签
    pub tags: Option<String>,
    pub marker_state: Option<String>,
    pub metadata_digests: Vec<String>,
    pub backend_kind: String,
    pub backend_id: String,
    pub entry_snapshot: Vec<u8>,
}

impl StorageEntryRecord {
    #[cfg(test)]
    pub fn capture(entry: &ObservedEntry, generation: u8) -> Result<Self> {
        let fields = capture_summary(
            ObservedView {
                entry,
                version_index: entry.history().map(|_| 0),
            },
            generation,
        )?;
        Ok(Self {
            name: fields.name,
            relative_path: fields.relative_path,
            size: fields.size,
            ext: fields.ext,
            ctime: fields.ctime,
            mtime: fields.mtime,
            atime: fields.atime,
            mode: fields.mode,
            storage_type: fields.storage_type,
            is_symlink: fields.is_symlink,
            is_dir: fields.is_dir,
            is_regular_file: fields.is_regular_file,
            hard_links: fields.hard_links,
            current_state: fields.current_state,
            uid: fields.uid,
            gid: fields.gid,
            ino: fields.ino,
            file_handle: fields.file_handle,
            version_id: fields.version_id,
            tags: fields.tags,
            marker_state: fields.marker_state,
            metadata_digests: fields.metadata_digests,
            backend_kind: entry.backend_kind().as_str().into(),
            backend_id: entry.source_identity().backend().stable_id().into(),
            entry_snapshot: entry.try_encode_snapshot()?.as_bytes().to_vec(),
        })
    }
    /// 目录持久化读取只接受完整原生 snapshot，不从查询列拼造观察。
    pub fn to_observation(&self) -> Result<ObservedEntry> {
        let backend = BackendIdentity::new(self.backend_kind.parse()?, self.backend_id.clone())?;
        decode_observation(&self.relative_path, &self.entry_snapshot, &backend)
    }
}

/// 流式观察回读只取 codec 和路径校验需要的字段。
#[derive(Deserialize, clickhouse::Row)]
pub(crate) struct SnapshotRow {
    relative_path: String,
    backend_kind: String,
    backend_id: String,
    entry_snapshot: Vec<u8>,
}

impl SnapshotRow {
    pub(crate) fn into_observation(self) -> Result<ObservedEntry> {
        let backend = BackendIdentity::new(self.backend_kind.parse()?, self.backend_id)?;
        decode_observation(&self.relative_path, &self.entry_snapshot, &backend)
    }
}

/// 负深度、逻辑路径、持久路径和版本槽，与删除查询的排序元组一致。
pub(crate) type DeletionKey = (i64, String, String, String);

/// 删除页只读取排序键和原生快照，避免同时加载 tags、摘要等重复元数据。
#[derive(Deserialize, clickhouse::Row)]
pub(crate) struct DeletionRow {
    pub deletion_key: DeletionKey,
    backend_kind: String,
    backend_id: String,
    entry_snapshot: Vec<u8>,
}

impl DeletionRow {
    pub(crate) fn path(&self) -> &str {
        &self.deletion_key.2
    }

    pub(crate) fn into_observation(self) -> Result<ObservedEntry> {
        SnapshotRow {
            relative_path: self.deletion_key.2,
            backend_kind: self.backend_kind,
            backend_id: self.backend_id,
            entry_snapshot: self.entry_snapshot,
        }
        .into_observation()
    }
}

/// 每行只含一个已选源版本的快照和对应目标绑定，不重新拼造历史或推断目标版本。
#[derive(Deserialize, clickhouse::Row)]
pub(crate) struct CopySnapshotRow {
    relative_path: String,
    backend_kind: String,
    backend_id: String,
    entry_snapshot: Vec<u8>,
    source_version_id: String,
    copy_target_version: Option<String>,
    history_segment: u32,
    history_index: u32,
    history_records: u32,
    history_complete: bool,
}

impl CopySnapshotRow {
    pub(crate) fn into_completion(self) -> Result<CopyCatalogueEntry> {
        let backend = BackendIdentity::new(self.backend_kind.parse()?, self.backend_id)?;
        let entry = decode_observation(&self.relative_path, &self.entry_snapshot, &backend)?;
        if entry.history().is_some_and(|history| history.records().len() != 1) {
            return Err(DatabaseError::ObservationProjectionMismatch { field: "history" });
        }
        let item = ObservedItem {
            version_index: entry.history().map(|_| 0),
            entry: Arc::new(entry),
        };
        if item.view().version_id() != self.source_version_id {
            return Err(DatabaseError::ObservationProjectionMismatch {
                field: "source_version_id",
            });
        }
        if item.entry.history().is_some() {
            if self.history_records == 0 || self.history_index >= self.history_records {
                return Err(DatabaseError::ObservationProjectionMismatch {
                    field: "history_position",
                });
            }
        } else if self.history_segment != 0
            || self.history_index != 0
            || self.history_records != 0
            || !self.history_complete
        {
            return Err(DatabaseError::ObservationProjectionMismatch {
                field: "history_position",
            });
        }
        Ok(CopyCatalogueEntry {
            completion: CopyCompletion {
                item,
                target_version: self.copy_target_version.filter(|value| !value.is_empty()),
                readiness: CopyReadiness::Ready,
            },
            history_segment: self.history_segment,
            history_index: self.history_index,
            history_records: self.history_records,
            history_complete: self.history_complete,
        })
    }
}

fn decode_observation(relative_path: &str, snapshot: &[u8], backend: &BackendIdentity) -> Result<ObservedEntry> {
    let entry = ObservedEntry::decode_snapshot(snapshot, backend)?;
    if entry.get_relative_path() != Path::new(relative_path)
        && entry
            .history_source_path()?
            .as_ref()
            .is_none_or(|path| path.as_str() != relative_path)
    {
        return Err(DatabaseError::ObservationProjectionMismatch { field: "relative_path" });
    }
    Ok(entry)
}

/// 文件增量扫描记录结构体
/// 对应 `FILE_INCREMENTAL_SCAN_COLUMNS_DEFINITION` 中的列定义
#[derive(Debug, Clone, Serialize, Deserialize, clickhouse::Row)]
pub(crate) struct IncrementalStorageEntryRecord {
    pub copy_execution_id: String,
    pub source_presence: Option<String>,
    pub target_outcome: Option<String>,
    /// 操作类型：new, changed, deleted, rename
    pub operation_type: String,
    /// 文件或目录的名称
    pub name: String,
    /// 相对路径
    pub relative_path: String,
    /// 文件大小（字节）
    pub size: u64,
    /// 文件扩展名（可选）
    pub ext: Option<String>,
    /// 创建时间（纳秒时间戳）
    pub ctime: i64,
    /// 修改时间（纳秒时间戳）
    pub mtime: i64,
    /// 访问时间（纳秒时间戳）
    pub atime: i64,
    /// Unix权限模式（可选，如0o755）
    pub mode: Option<u32>,
    /// 存储类型 ("nas" 或 "s3")
    pub storage_type: String,
    /// 是否为符号链接
    pub is_symlink: bool,
    /// 是否为目录
    pub is_dir: bool,
    /// 是否为普通文件
    pub is_regular_file: bool,
    /// 硬链接数量
    pub hard_links: u32,
    /// 当前扫描状态
    pub current_state: u8,
    /// 用户ID
    pub uid: Option<u32>,
    /// 组ID
    pub gid: Option<u32>,
    /// 索引节点号
    pub ino: Option<u64>,
    /// 文件句柄（hex 字符串格式）
    pub file_handle: Option<String>,
    /// 对象版本ID（S3多版本使用）
    pub version_id: String,
    /// 文件标签
    pub tags: Option<String>,
    pub marker_state: Option<String>,
    pub metadata_digests: Vec<String>,
    /// 记录创建时间
    pub create_at: i64,
    /// 备注信息（如重命名时的源路径）
    pub comment: Option<String>,
}

pub(crate) const COPY_CHANGE_FAILURE_PREFIX: &str = "copy_failed_";

impl IncrementalStorageEntryRecord {
    pub fn from_message(message: &StorageEntryMessage) -> Result<Vec<Self>> {
        let now = i64::try_from(SystemTime::now().duration_since(SystemTime::UNIX_EPOCH)?.as_nanos())?;
        let (entry, operation, comment) = match message {
            StorageEntryMessage::CopyItemCompleted { completion, change } => {
                return Self::from_message(&change.message(completion.item.clone()));
            }
            StorageEntryMessage::VersionMetadataChanged { .. } => return Ok(Vec::new()),
            StorageEntryMessage::CopyEntryBoundary(_) | StorageEntryMessage::CopyEntryDeltaCompleted { .. } => {
                return Ok(Vec::new());
            }
            StorageEntryMessage::TargetPreserved { .. } => return Ok(Vec::new()),
            StorageEntryMessage::CopyEntryCompleted { .. }
            | StorageEntryMessage::CopySkipped { .. }
            | StorageEntryMessage::CopyVersionFailed { .. }
            | StorageEntryMessage::Diagnostic { .. } => {
                return Ok(Vec::new());
            }
            StorageEntryMessage::Scanned(entry) => (entry, "scanned", None),
            StorageEntryMessage::Packaged(entry) => (entry, "packaged", None),
            StorageEntryMessage::New(item) => {
                let row = capture_summary(item.view(), 0)?;
                return Ok(vec![incremental_record(row, "new", None, now)]);
            }
            StorageEntryMessage::Changed { entry, kind } => {
                let row = capture_summary(entry.view(), 0)?;
                return Ok(vec![incremental_record(row, kind.as_state_str(), None, now)]);
            }
            StorageEntryMessage::CopyChangeFailed { entry, change, reason } => {
                let summary = capture_summary(entry.view(), 0)?;
                return Ok(vec![Self::failed_copy_change(
                    summary,
                    change.as_state_str(),
                    safe_diagnostic_text(reason),
                    now,
                )]);
            }
            StorageEntryMessage::CopyRenameFailed {
                from,
                to,
                change,
                reason,
            } => {
                let summary = capture_summary(ObservedItem::from(to.clone()).view(), 0)?;
                let reason = safe_diagnostic_text(reason);
                let comment = json!({ "previous_path": from.path().as_str(), "reason": reason }).to_string();
                let mut rename = Self::failed_copy_change(summary.clone(), "rename", comment, now);
                // 移动已经成功，后续更新错误不撤销这个物理结果，也不确认新的复制基线。
                if change.is_some() {
                    rename.target_outcome = Some("moved_update_failed".into());
                }
                let mut rows = vec![rename];
                if let Some(change) = change {
                    rows.push(Self::failed_copy_change(summary, change.as_state_str(), reason, now));
                }
                return Ok(rows);
            }
            StorageEntryMessage::Deleted(entry) => (entry, "deleted", None),
            StorageEntryMessage::TargetDeletion {
                entry,
                source,
                outcome,
                reason,
            } => {
                let operation = if *source == SourcePresence::Absent {
                    "source_deleted"
                } else {
                    "deletion_unconfirmed"
                };
                let mut rows = Self::observed_rows(entry, operation, reason.as_deref().map(safe_diagnostic_text), now)?;
                for row in &mut rows {
                    row.source_presence = Some(
                        match source {
                            SourcePresence::Unknown => "unverified",
                            SourcePresence::Present => "present",
                            SourcePresence::Absent => "absent",
                        }
                        .into(),
                    );
                    row.target_outcome = Some(
                        match outcome {
                            TargetDeletionOutcome::Deleted => "deleted",
                            TargetDeletionOutcome::AlreadyAbsent => "already_absent",
                            TargetDeletionOutcome::Preserved => "preserved",
                            TargetDeletionOutcome::Failed => "failed",
                            TargetDeletionOutcome::Unknown => "unknown",
                        }
                        .into(),
                    );
                }
                return Ok(rows);
            }
            StorageEntryMessage::IntegrityChecked { entry, .. } => (entry, "integrity_checked", None),
            StorageEntryMessage::Renamed((from, to)) => (to, "rename", Some(from.path().as_str().to_owned())),
            StorageEntryMessage::CopyRenameRecovered((from, to)) => {
                let mut rows = Self::observed_rows(to, "rename", Some(from.path().as_str().to_owned()), now)?;
                for row in &mut rows {
                    row.target_outcome = Some("copied".into());
                }
                return Ok(rows);
            }
            StorageEntryMessage::Error {
                event,
                path,
                entry,
                reason,
            } => {
                let comment = Some(format!("[{event}] {reason}"));
                if let Some(entry) = entry {
                    return Self::observed_rows(entry, "error", comment, now);
                }
                let row = EntrySummary {
                    name: path
                        .file_name()
                        .map_or_else(String::new, |value| value.to_string_lossy().into_owned()),
                    relative_path: path.to_string_lossy().into_owned(),
                    ..Default::default()
                };
                return Ok(vec![incremental_record(row, "error", comment, now)]);
            }
            StorageEntryMessage::TarManifest { .. } => {
                return Err(DatabaseError::ConversionError(
                    "tar manifest must use the manifest writer".into(),
                ));
            }
        };
        Self::observed_rows(entry, operation, comment, now)
    }

    fn failed_copy_change(summary: EntrySummary, kind: &str, comment: String, now: i64) -> Self {
        // 共享事件表也向普通扫描提供历史；失败行不能被识别为一次成功的变更。
        let operation = format!("{COPY_CHANGE_FAILURE_PREFIX}{kind}");
        let mut row = incremental_record(summary, &operation, Some(comment), now);
        row.target_outcome = Some("failed".into());
        row
    }

    fn observed_rows(entry: &ObservedEntry, operation: &str, comment: Option<String>, now: i64) -> Result<Vec<Self>> {
        ObservedView::all(entry)
            .map(|view| {
                let row = capture_summary(view, 0)?;
                Ok(incremental_record(row, operation, comment.clone(), now))
            })
            .collect()
    }
}

/// 仅写入的 manifest 行借用共享观察，只有 tags 的 SQL JSON 需要编码。
#[derive(Serialize, clickhouse::Row)]
pub(crate) struct TarManifestRecord<'a> {
    tar_path: &'a str,
    entry_path: &'a str,
    size: u64,
    ext: Option<&'a str>,
    mtime: i64,
    mode: Option<u32>,
    storage_type: &'static str,
    is_dir: bool,
    is_symlink: bool,
    uid: Option<u32>,
    gid: Option<u32>,
    version_id: &'a str,
    tags: Option<String>,
}

impl<'a> TarManifestRecord<'a> {
    pub(crate) fn from_entry(entry: &'a ObservedEntry, tar_path: &'a str) -> Self {
        let storage_type = match entry.backend_kind() {
            BackendKind::S3 => "s3",
            BackendKind::Hdfs => "hdfs",
            _ => "nas",
        };
        let tags = entry.get_tags().and_then(|tags| {
            serde_json::to_string(
                &tags
                    .iter()
                    .map(|tag| (tag.key(), tag.value()))
                    .collect::<BTreeMap<_, _>>(),
            )
            .ok()
        });
        Self {
            tar_path,
            entry_path: entry.path().as_str(),
            size: entry.get_size(),
            ext: entry.get_extension(),
            mtime: entry.get_mtime(),
            mode: entry.get_mode(),
            storage_type,
            is_dir: entry.get_is_dir(),
            is_symlink: entry.get_is_symlink(),
            uid: entry.get_uid(),
            gid: entry.get_gid(),
            version_id: entry.get_version_id().unwrap_or_default(),
            tags,
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::observed_fixtures::observation;
    use crate::scan::rows::NativeScanRecord;
    use data_mover::model::{EntryKind, HistoryOrder, ObjectHistory};
    use serde_json::json;
    use std::sync::Arc;
    use task_model::observation::ObservedItem;

    fn copied_row(
        entry: &ObservedEntry, version_index: Option<usize>, binding: Option<&str>,
    ) -> Result<CopySnapshotRow> {
        let record = NativeScanRecord::capture(ObservedView { entry, version_index }, 1)?;
        Ok(CopySnapshotRow {
            relative_path: record.relative_path.into_owned(),
            backend_kind: record.backend_kind.into(),
            backend_id: record.backend_id.into(),
            entry_snapshot: record.entry_snapshot.as_bytes().to_vec(),
            source_version_id: record.source_version_id.into(),
            copy_target_version: binding.map(str::to_owned),
            history_segment: record.history_segment,
            history_index: record.history_index,
            history_records: record.history_records,
            history_complete: record.history_complete,
        })
    }

    #[test]
    fn copy_readback_preserves_selected_version_raw_metadata_and_target_binding() -> Result<()> {
        for version in [Some("source-v1"), None] {
            let entry = observation(
                BackendKind::S3,
                "payload".into(),
                EntryKind::File,
                37,
                [0; 3],
                None,
                None,
                Some(vec![("raw".into(), "original".into())]),
                Some((version.map(str::to_owned), true, false)),
            );
            let completion = copied_row(&entry, Some(0), Some("actual-target-v9"))?
                .into_completion()?
                .completion;
            assert_eq!(completion.readiness, CopyReadiness::Ready);
            assert_eq!(completion.target_version.as_deref(), Some("actual-target-v9"));
            assert_eq!(completion.item.version_index, Some(0));
            assert_eq!(completion.item.view().version_id(), version.unwrap_or("null"));
            assert_eq!(
                completion.item.view().metadata(),
                entry.history().unwrap().records()[0].metadata().unwrap()
            );
            assert_eq!(completion.item.entry, Arc::new(entry));
        }
        Ok(())
    }

    #[test]
    fn copy_readback_keeps_original_segment_positions_and_rejects_invalid_lengths() -> Result<()> {
        let records = (0..3)
            .map(|index| {
                observation(
                    BackendKind::S3,
                    "payload".into(),
                    EntryKind::File,
                    7,
                    [0; 3],
                    None,
                    None,
                    None,
                    Some((Some(format!("v{index}")), index == 2, false)),
                )
                .history()
                .unwrap()
                .records()[0]
                    .clone()
            })
            .collect();
        let base = observation(
            BackendKind::S3,
            "payload".into(),
            EntryKind::File,
            7,
            [0; 3],
            None,
            None,
            None,
            None,
        )
        .with_history(Some(Box::new(ObjectHistory::whole(records, HistoryOrder::Server)?)))?;
        for entry in base.into_segments(2) {
            let history = entry.history().unwrap();
            for index in 0..history.records().len() {
                let row = copied_row(&entry, Some(index), Some("target"))?.into_completion()?;
                assert_eq!(row.history_segment, history.segment());
                assert_eq!(row.history_index, index as u32);
                assert_eq!(row.history_records, history.records().len() as u32);
                assert_eq!(row.history_complete, history.is_complete());
                assert_eq!(row.completion.item.entry.history().unwrap().records().len(), 1);
                let mut bad = copied_row(&entry, Some(index), Some("target"))?;
                bad.history_records = 0;
                assert!(matches!(
                    bad.into_completion(),
                    Err(DatabaseError::ObservationProjectionMismatch {
                        field: "history_position"
                    })
                ));
            }
        }
        Ok(())
    }

    #[test]
    fn copy_readback_never_invents_an_absent_target_binding() -> Result<()> {
        let entry = observation(
            BackendKind::Local,
            "payload".into(),
            EntryKind::File,
            7,
            [0; 3],
            None,
            None,
            None,
            None,
        );
        for binding in [None, Some("")] {
            let completion = copied_row(&entry, None, binding)?.into_completion()?.completion;
            assert_eq!(completion.target_version, None);
            assert_eq!(completion.item.version_index, None);
            assert_eq!(completion.item.entry, Arc::new(entry.clone()));
        }
        Ok(())
    }

    #[test]
    fn copy_readback_rejects_mismatched_source_version_and_multi_version_snapshots() -> Result<()> {
        let mut entry = observation(
            BackendKind::S3,
            "payload".into(),
            EntryKind::File,
            7,
            [0; 3],
            None,
            None,
            None,
            Some((Some("source-v1".into()), false, false)),
        );
        let mut wrong = copied_row(&entry, Some(0), Some("target-v1"))?;
        wrong.source_version_id = "other-source-version".into();
        assert!(matches!(
            wrong.into_completion(),
            Err(DatabaseError::ObservationProjectionMismatch {
                field: "source_version_id"
            })
        ));
        let latest = observation(
            BackendKind::S3,
            "payload".into(),
            EntryKind::File,
            9,
            [0; 3],
            None,
            None,
            None,
            Some((Some("source-v2".into()), true, false)),
        );
        let mut records = entry.history().unwrap().records().to_vec();
        records.extend_from_slice(latest.history().unwrap().records());
        entry = entry.with_history(Some(Box::new(ObjectHistory::whole(records, HistoryOrder::Server)?)))?;
        let whole = copied_row(&entry, None, Some("target-v1"))?;
        assert!(matches!(
            whole.into_completion(),
            Err(DatabaseError::ObservationProjectionMismatch { field: "history" })
        ));
        Ok(())
    }

    #[test]
    fn narrow_snapshot_projection_keeps_the_complete_native_observation() -> Result<()> {
        let entry = crate::observed_fixtures::directory_marker("folder", vec![("tag".into(), "kept".into())]);
        let record = StorageEntryRecord::capture(&entry, 1)?;
        let snapshot = SnapshotRow {
            relative_path: record.relative_path,
            backend_kind: record.backend_kind,
            backend_id: record.backend_id,
            entry_snapshot: record.entry_snapshot,
        };
        assert_eq!(snapshot.into_observation()?, entry);
        Ok(())
    }

    #[test]
    fn each_selected_completion_encodes_exactly_one_incremental_version() -> Result<()> {
        let mut observations: Vec<_> = [("old", 7, false), ("null", 11, false), ("latest", 19, true)]
            .into_iter()
            .map(|(id, size, latest)| {
                observation(
                    BackendKind::S3,
                    "object".into(),
                    EntryKind::File,
                    size,
                    [0, 1, 0],
                    None,
                    None,
                    None,
                    Some((if id == "null" { None } else { Some(id.into()) }, latest, false)),
                )
            })
            .collect();
        let versions = observations
            .iter()
            .flat_map(|entry| entry.history().unwrap().records().to_vec())
            .collect();
        let entry = Arc::new(
            observations
                .pop()
                .unwrap()
                .with_history(Some(Box::new(ObjectHistory::whole(versions, HistoryOrder::Server)?)))?,
        );
        for (index, (id, size)) in [("old", 7), ("null", 11), ("latest", 19)].into_iter().enumerate() {
            let message = StorageEntryMessage::New(ObservedItem {
                entry: Arc::clone(&entry),
                version_index: Some(index),
            });
            let rows = IncrementalStorageEntryRecord::from_message(&message)?;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].version_id, id);
            assert_eq!(rows[0].size, size);
        }
        Ok(())
    }

    #[test]
    fn borrowed_tar_manifest_preserves_the_persisted_fields() -> Result<()> {
        let entry = observation(
            BackendKind::S3,
            "nested/目标.dat".into(),
            EntryKind::File,
            37,
            [11, 12, 13],
            None,
            None,
            Some(vec![("b".into(), "2".into()), ("a".into(), "1".into())]),
            Some((Some("v1".into()), true, false)),
        );
        let tar_path = String::from("bundle.tar");
        let row = TarManifestRecord::from_entry(&entry, &tar_path);
        assert_eq!(row.tar_path.as_ptr(), tar_path.as_ptr());
        assert_eq!(row.entry_path.as_ptr(), entry.path().as_str().as_ptr());
        assert_eq!(
            serde_json::to_value(row)?,
            json!({
                "tar_path":"bundle.tar", "entry_path":"nested/目标.dat", "size":37,
                "ext":"dat", "mtime":12, "mode":null, "storage_type":"s3",
                "is_dir":false, "is_symlink":false, "uid":null, "gid":null,
                "version_id":"v1", "tags":"{\"a\":\"1\",\"b\":\"2\"}",
            })
        );
        Ok(())
    }

    #[test]
    fn copy_skip_does_not_create_an_incremental_success_or_deletion_record() -> Result<()> {
        let entry = Arc::new(observation(
            BackendKind::S3,
            "a/".into(),
            EntryKind::File,
            7,
            [0; 3],
            None,
            None,
            None,
            Some((Some("v1".into()), true, false)),
        ));
        let skipped = StorageEntryMessage::CopySkipped {
            entry,
            reason: "target cannot represent object content".into(),
        };
        assert!(IncrementalStorageEntryRecord::from_message(&skipped)?.is_empty());
        Ok(())
    }
}
