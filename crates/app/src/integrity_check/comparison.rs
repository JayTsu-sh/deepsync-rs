use crate::error::storage::operation;
use crate::error::storage::{Result, StorageError};
use crate::scan::observe_path_with_read_policy;
use crate::storage_factory::StorageContext;
use data_mover::integrity::MtimePrecision as NativeMtimePrecision;
use data_mover::integrity::{
    self, IntegrityDifference, IntegrityIgnored, IntegrityInput, IntegrityMode, IntegrityOptions, IntegrityPlan,
    IntegrityRequest, IntegritySide as NativeSide,
};
use data_mover::model::ObservedEntry;
use data_mover::model::{EntryKind, ObservationPlan};
use data_mover::storage::NamespaceReadPolicy;
use data_mover::storage::PrincipalIdentity;
use std::time::Duration;
use task_model::ObservedEntryExt;
use task_model::observation::timestamp_nanos as nanos;
use tokio_util::sync::CancellationToken;
/// 结构化完整性差异中的条目类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntegrityEntryKind {
    File,
    Directory,
    Symlink,
}

/// 完整性比较中返回非预期字节数的一侧。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntegritySide {
    Source,
    Destination,
}

/// 独立完整性检查报告的结构化内容差异。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MismatchDataField {
    EntryKind {
        src: IntegrityEntryKind,
        dest: IntegrityEntryKind,
    },
    Size {
        src: u64,
        dest: u64,
    },
    ReadLength {
        side: IntegritySide,
        expected: u64,
        actual: u64,
    },
    StreamOffset {
        side: IntegritySide,
        expected: u64,
        actual: u64,
    },
    Content {
        offset: u64,
    },
}

/// 完整性检查报告的结构化 POSIX 元数据差异。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MismatchMetaField {
    Mtime { src: i64, dest: i64 },
    Uid { src: u32, dest: u32 },
    Gid { src: u32, dest: u32 },
    Mode { src: u32, dest: u32 },
    HdfsOwner { src: String, dest: String },
    HdfsGroup { src: String, dest: String },
}

/// 独立完整性检查的数据验证范围。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntegrityCheckMode {
    /// 比较条目类型、大小及支持的元数据，不读取文件内容。
    Quick,
    /// 执行全部快速检查，再按对齐的字节流比较文件内容。
    Full,
}

/// 比较前对修改时间戳的规范化方式。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum MtimePrecision {
    /// 比较原始纳秒时间戳。
    #[default]
    Exact,
    /// 推断每个时间戳的精度，并按较粗精度比较。
    Auto,
}

/// 控制独立完整性检查的选项。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IntegrityCheckOptions {
    pub mode: IntegrityCheckMode,
    pub mtime_precision: MtimePrecision,
    pub mtime_tolerance: Duration,
    pub operation_timeout: Duration,
    pub recovery_window: Duration,
}

impl IntegrityCheckOptions {
    #[must_use]
    pub const fn new(mode: IntegrityCheckMode) -> Self {
        Self {
            mode,
            mtime_precision: MtimePrecision::Exact,
            mtime_tolerance: Duration::ZERO,
            operation_timeout: Duration::from_secs(30),
            recovery_window: Duration::from_secs(3),
        }
    }

    #[must_use]
    pub const fn with_mtime_precision(mut self, precision: MtimePrecision) -> Self {
        self.mtime_precision = precision;
        self
    }

    #[must_use]
    pub const fn with_mtime_tolerance(mut self, tolerance: Duration) -> Self {
        self.mtime_tolerance = tolerance;
        self
    }
}

/// 将原生比较结果转换为任务报告。
pub async fn compare_entry(
    src: &StorageContext, dest: &StorageContext, entry: &ObservedEntry, options: IntegrityCheckOptions,
    cancel: Option<&CancellationToken>,
) -> Result<()> {
    let token = cancel.cloned().unwrap_or_default();
    let target = if entry.get_is_symlink() && options.mode == IntegrityCheckMode::Full {
        link_destination(dest, entry, options, &token).await?
    } else {
        None
    };
    compare_with_required_metadata(src, dest, entry, options, &token, &[], target.as_ref()).await
}

/// 点查取得链接原值，原生比较随后复核双方观察的身份。只有初始 stat 缺失才退回路径查询，
/// 让原生比较在报告缺失前先检查源端是否也已变化。
pub(super) async fn link_destination(
    dest: &StorageContext, entry: &ObservedEntry, options: IntegrityCheckOptions, cancel: &CancellationToken,
) -> Result<Option<ObservedEntry>> {
    let policy = NamespaceReadPolicy {
        operation_timeout: options.operation_timeout,
        recovery_window: options.recovery_window,
        retry_interval: Duration::from_millis(100),
    };
    match observe_path_with_read_policy(
        dest.storage(),
        entry.get_relative_path(),
        Some(ObservationPlan::default()),
        policy,
        cancel,
    )
    .await
    {
        Ok(target) => Ok(Some(target)),
        Err(StorageError::FileNotFound(_)) => Ok(None),
        Err(source) => Err(StorageError::IntegrityLinkRead {
            path: entry.path().clone(),
            side: NativeSide::Destination,
            source: Box::new(source),
        }),
    }
}

/// 修复复核时要求原有差异字段仍可比较，不能将缺乏证据当成已一致。
pub(super) async fn compare_with_required_metadata(
    src: &StorageContext, dest: &StorageContext, entry: &ObservedEntry, options: IntegrityCheckOptions,
    cancel: &CancellationToken, required: &[MismatchMetaField], target: Option<&ObservedEntry>,
) -> Result<()> {
    if cancel.is_cancelled() {
        return Err(StorageError::Cancelled);
    }
    let check_link = options.mode == IntegrityCheckMode::Full && entry.kind() == EntryKind::Symlink;
    let link_target = target.and_then(ObservedEntry::symlink_target);
    let destination_path = target
        .cloned()
        .map_or_else(|| IntegrityInput::Path(entry.path().clone()), IntegrityInput::from);
    let report = integrity::compare(IntegrityRequest {
        source: src.storage().clone(),
        // 复核扫描时的源观察，避免把已删除或替换的源项归因到目标。
        source_path: entry.clone(),
        destination: dest.storage().clone(),
        destination_path,
        plan: IntegrityPlan::default(),
        options: IntegrityOptions {
            mode: match options.mode {
                IntegrityCheckMode::Quick => IntegrityMode::Metadata,
                IntegrityCheckMode::Full => IntegrityMode::Content,
            },
            mtime_precision: match options.mtime_precision {
                MtimePrecision::Exact => NativeMtimePrecision::Exact,
                MtimePrecision::Auto => NativeMtimePrecision::Coarsest,
            },
            mtime_tolerance: options.mtime_tolerance,
        },
        cancel: cancel.clone(),
    })
    .await
    .map_err(|failure| StorageError::IntegrityComparison {
        path: entry.path().clone(),
        side: failure.side,
        source: failure.failure,
    })?;
    // 快速校验的元数据查询可能不读取取消令牌。
    if cancel.is_cancelled() {
        return Err(StorageError::Cancelled);
    }
    for field in required {
        let fact = match field {
            MismatchMetaField::Mode { .. } => IntegrityIgnored::Mode,
            MismatchMetaField::Mtime { .. } => IntegrityIgnored::Modified,
            MismatchMetaField::Uid { .. } | MismatchMetaField::HdfsOwner { .. } => IntegrityIgnored::Owner,
            MismatchMetaField::Gid { .. } | MismatchMetaField::HdfsGroup { .. } => IntegrityIgnored::Group,
        };
        if report.ignored().contains(&fact) {
            return Err(StorageError::IntegrityMetadataUnverified {
                path: entry.path().clone(),
                field: fact,
            });
        }
    }
    let mut data = Vec::new();
    let mut metadata = Vec::new();
    for difference in report.differences() {
        match difference {
            IntegrityDifference::Missing { side } => {
                return Err(StorageError::IntegrityMissing {
                    path: entry.path().clone(),
                    side: *side,
                });
            }
            // 目录分配大小取决于文件系统，不代表内容长度。
            IntegrityDifference::Size { .. } if entry.get_is_dir() => {}
            IntegrityDifference::Size { source, destination } => data.push(MismatchDataField::Size {
                src: source.unwrap_or(0),
                dest: destination.unwrap_or(0),
            }),
            IntegrityDifference::Content { .. } => data.push(MismatchDataField::Content { offset: 0 }),
            IntegrityDifference::Kind { source, destination } => data.push(MismatchDataField::EntryKind {
                src: kind(*source),
                dest: kind(*destination),
            }),
            IntegrityDifference::Modified { source, destination } => metadata.push(MismatchMetaField::Mtime {
                src: nanos(*source),
                dest: nanos(*destination),
            }),
            IntegrityDifference::Permissions { source, destination } => {
                if let (Some(src), Some(dest)) = (source.mode, destination.mode)
                    && src != dest
                    && !report.ignored().contains(&IntegrityIgnored::Mode)
                {
                    metadata.push(MismatchMetaField::Mode { src, dest });
                }
                match (&source.owner, &destination.owner) {
                    (Some(PrincipalIdentity::Numeric(src)), Some(PrincipalIdentity::Numeric(dest))) if src != dest => {
                        metadata.push(MismatchMetaField::Uid { src: *src, dest: *dest });
                    }
                    (Some(PrincipalIdentity::Named(src)), Some(PrincipalIdentity::Named(dest))) if src != dest => {
                        metadata.push(MismatchMetaField::HdfsOwner {
                            src: src.clone(),
                            dest: dest.clone(),
                        });
                    }
                    _ => {}
                }
                match (&source.group, &destination.group) {
                    (Some(PrincipalIdentity::Numeric(src)), Some(PrincipalIdentity::Numeric(dest))) if src != dest => {
                        metadata.push(MismatchMetaField::Gid { src: *src, dest: *dest });
                    }
                    (Some(PrincipalIdentity::Named(src)), Some(PrincipalIdentity::Named(dest))) if src != dest => {
                        metadata.push(MismatchMetaField::HdfsGroup {
                            src: src.clone(),
                            dest: dest.clone(),
                        });
                    }
                    _ => {}
                }
            }
            _ => {
                return Err(operation(format!("unsupported integrity difference: {difference:?}")));
            }
        }
    }
    if check_link
        && !data
            .iter()
            .any(|field| matches!(field, MismatchDataField::EntryKind { .. }))
    {
        let unavailable = |side| StorageError::IntegrityLinkUnavailable {
            path: entry.path().clone(),
            side,
        };
        let original = entry.symlink_target().ok_or_else(|| unavailable(NativeSide::Source))?;
        let target = link_target
            .filter(|target| target.encoding() == original.encoding())
            .ok_or_else(|| unavailable(NativeSide::Destination))?;
        if original != target {
            data.push(MismatchDataField::Content { offset: 0 });
        }
    }
    if !data.is_empty() && !metadata.is_empty() {
        return Err(StorageError::MismatchDataAndMeta { data, metadata });
    }
    if !data.is_empty() {
        return Err(StorageError::MismatchData(data));
    }
    if !metadata.is_empty() {
        return Err(StorageError::MismatchMeta(metadata));
    }
    Ok(())
}
fn kind(value: EntryKind) -> IntegrityEntryKind {
    match value {
        EntryKind::Directory => IntegrityEntryKind::Directory,
        EntryKind::Symlink => IntegrityEntryKind::Symlink,
        _ => IntegrityEntryKind::File,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::migration::file_copy::metadata as copy_metadata;
    use crate::migration::file_copy::namespace as copy_namespace;
    use crate::scan::observe_path;
    use crate::storage_factory::{CreateStorageOptions, create_storage};
    use std::path::Path;

    #[tokio::test]
    #[ignore = "requires LAB_CIFS_TEST_URL pointing at an isolated writable root"]
    async fn cifs_directory_allocation_size_is_not_a_content_mismatch()
    -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let source_root = tempfile::tempdir()?;
        std::fs::create_dir(source_root.path().join("nested"))?;
        let source = create_storage(
            source_root.path().to_str().ok_or("source path is not UTF-8")?,
            CreateStorageOptions::new(None, false),
        )
        .await?;
        let destination = create_storage(
            &std::env::var("LAB_CIFS_TEST_URL")?,
            CreateStorageOptions::new(None, true),
        )
        .await?;
        let entry = observe_path(source.storage(), Path::new("nested")).await?;
        copy_namespace::create_dir_all(destination.storage(), entry.path(), None).await?;
        copy_metadata::set_entry_metadata(destination.storage(), &entry, None).await?;
        compare_entry(
            &source,
            &destination,
            &entry,
            IntegrityCheckOptions::new(IntegrityCheckMode::Full).with_mtime_precision(MtimePrecision::Auto),
            None,
        )
        .await?;
        copy_namespace::delete_file(destination.storage(), entry.path()).await?;
        Ok(())
    }
}
