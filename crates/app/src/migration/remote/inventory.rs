//! 源端原生目录块的产品清单：排序、会话编号和有界目录页。
use crate::error::storage::Result as StorageResult;
use crate::error::{AppError, Result, StorageError};
use crate::scan::source::WalkOptions;
use crate::storage_factory::StorageContext;
use crate::task_stream::AsyncReceiver;
use data_mover::model::MetadataObservations;
use data_mover::traversal::{TraversalItem, TraversalOutcome};
use std::collections::HashMap;
use std::sync::Arc;
use task_model::ObservedEntryExt;
use task_model::observation::ObservedItem;
use tokio_util::sync::CancellationToken;
use transport::directory::{DirPageResult, NdxEntry};

pub(super) fn protocol(reason: &str) -> AppError {
    AppError::RemoteAdvertisementProtocol { reason: reason.into() }
}

/// 普通和镜像清单共享同一编号空间，每页末尾的 gap 也占用一个索引。
fn validate_page_indexes(page: &DirPageResult, mut next: i32) -> Result<i32> {
    if page.ndx_start != next {
        return Err(protocol("Unexpected inventory page start"));
    }
    for index in page
        .files
        .iter()
        .chain(&page.subdirs)
        .map(|item| item.ndx)
        .chain([page.gap_ndx])
    {
        if index != next {
            return Err(protocol("Non-contiguous inventory index"));
        }
        next = next
            .checked_add(1)
            .ok_or_else(|| protocol("Inventory index exhausted"))?;
    }
    Ok(next)
}

// 页内等待确认可能阻塞双向消息，超出在途预算时明确中止，不能丢弃 ACL。
const MAX_ACL_BYTES: usize = 48 * 1024 * 1024;
const MAX_SNAPSHOT_BYTES: usize = 96 * 1024 * 1024;
const MAX_PENDING_DIRECTORIES: usize = 65_536;

fn acl_bytes(metadata: &MetadataObservations) -> usize {
    metadata.acl().value().map_or(0, |acl| {
        acl.access().map_or(0, <[u8]>::len) + acl.default_acl().map_or(0, <[u8]>::len)
    })
}

#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct ObservationCharge {
    acl: usize,
    snapshot: usize,
    directories: usize,
}

impl ObservationCharge {
    fn measure(item: &ObservedItem, directory: bool) -> Result<Self> {
        // 与 observation_wire::selected 一致，每个版本只编码自己。
        let snapshot = match item.version_index {
            Some(index) => item.entry.try_encode_version_snapshot(index),
            None => item.entry.try_encode_snapshot(),
        }
        .map_err(StorageError::ModelValue)?;
        let mut acl = acl_bytes(item.view().metadata());
        if item.version_index.is_none()
            && let Some(marker) = item.entry.directory_marker_object()
        {
            acl += acl_bytes(marker.metadata());
        }
        Ok(Self {
            acl,
            snapshot: snapshot.as_bytes().len(),
            directories: usize::from(directory),
        })
    }

    fn page(page: &DirPageResult) -> Result<Vec<Self>> {
        page.files
            .iter()
            .chain(&page.subdirs)
            .enumerate()
            .map(|(i, item)| Self::measure(&item.entry, i >= page.files.len()))
            .collect()
    }

    fn add(&mut self, charge: Self) {
        self.directories += charge.directories;
        self.acl = self.acl.saturating_add(charge.acl);
        self.snapshot = self.snapshot.saturating_add(charge.snapshot);
    }

    /// 目录需延后回写，单独限制数量。普通文件和历史版本按快照字节限制。
    fn reserve(&mut self, charge: Self) -> Result<()> {
        self.add(charge);
        if self.directories > MAX_PENDING_DIRECTORIES {
            return Err(protocol("Pending inventory directory limit exceeded"));
        }
        if self.acl > MAX_ACL_BYTES || self.snapshot > MAX_SNAPSHOT_BYTES {
            return Err(protocol("Pending inventory byte limit exceeded"));
        }
        Ok(())
    }
}

/// NDX → `ObservedEntry` 的映射表
#[derive(Debug, Default)]
pub(crate) struct NdxTable {
    entries: HashMap<i32, (ObservedItem, ObservationCharge)>,
    // 同一历史段需等最后一个持有者释放后再归还整组预算。
    histories: HashMap<usize, (usize, ObservationCharge)>,
    advertised: usize,
    next: i32,
    retained: ObservationCharge,
}

impl NdxTable {
    /// 从 `DirPageResult` 批量插入
    pub(crate) fn ingest_page(&mut self, page: &DirPageResult) -> Result<()> {
        self.ingest_measured(page, ObservationCharge::page(page)?)
    }

    pub(super) fn ingest_measured(&mut self, page: &DirPageResult, charges: Vec<ObservationCharge>) -> Result<()> {
        let next = validate_page_indexes(page, self.next)?;
        if charges.len() != page.files.len() + page.subdirs.len() {
            return Err(protocol("Invalid inventory charge count"));
        }
        let mut retained = self.retained;
        for charge in &charges {
            retained.reserve(*charge)?;
        }
        for (item, charge) in page.files.iter().chain(&page.subdirs).zip(charges) {
            if item.entry.version_index.is_some() {
                let group = self
                    .histories
                    .entry(Arc::as_ptr(&item.entry.entry) as usize)
                    .or_default();
                group.0 += 1;
                group.1.add(charge);
            }
            self.entries.insert(item.ndx, (item.entry.clone(), charge));
        }
        self.next = next;
        self.retained = retained;
        self.advertised += page.files.len() + page.subdirs.len();
        Ok(())
    }

    /// 按 NDX 查找 entry
    pub(crate) fn get(&self, ndx: i32) -> Option<&ObservedItem> {
        self.entries.get(&ndx).map(|(item, _)| item)
    }

    pub(crate) fn release(&mut self, ndx: i32) -> Option<ObservedItem> {
        let (item, mut charge) = self.entries.remove(&ndx)?;
        if item.version_index.is_some() {
            let key = Arc::as_ptr(&item.entry) as usize;
            let group = self.histories.get_mut(&key)?;
            group.0 -= 1;
            if group.0 != 0 {
                return Some(item);
            }
            charge = group.1;
            self.histories.remove(&key);
        }
        self.retained.directories -= charge.directories;
        self.retained.acl -= charge.acl;
        self.retained.snapshot -= charge.snapshot;
        Some(item)
    }

    pub(crate) fn pending(&self) -> usize {
        self.entries.len()
    }

    /// 已发布总数包含已确认并释放的条目。
    pub(crate) fn advertised(&self) -> usize {
        self.advertised
    }
}

/// 远端清单生成器交付的产品事件。
#[derive(Debug)]
pub(crate) enum NdxEvent {
    /// 一整页目录内容，DFS 顺序产出
    Page(DirPageResult, Vec<ObservationCharge>),
    /// 清单失败终态，保留源端的有类型错误。
    Error { path: String, reason: Box<AppError> },
    /// 整棵树遍历完成，对应 rsync `NDX_DONE` = -1
    Done { full_scope: bool },
}

#[cfg(test)]
impl NdxEvent {
    pub(crate) fn measured(page: DirPageResult) -> Result<Self> {
        let charges = ObservationCharge::page(&page)?;
        Ok(Self::Page(page, charges))
    }
}

pub(crate) type DirectoryPages = AsyncReceiver<NdxEvent>;

pub(crate) fn directory_pages(
    storage: &StorageContext, mut options: WalkOptions, enable_acl: bool,
) -> StorageResult<DirectoryPages> {
    // ACL 随编号观察进入快照。全量、差分及重传共享同一份发布计划输入。
    if enable_acl {
        options.capture_acl(storage.storage())?;
    }
    let full_scope = options.depth.is_none()
        && options.match_expressions.is_none()
        && options.exclude_expressions.is_none()
        && !options.packaged;
    let cancel = options
        .cancel
        .as_ref()
        .map(CancellationToken::child_token)
        .unwrap_or_default();
    options.cancel = Some(cancel.clone());
    let mut session = storage.directory_inventory(&options)?;
    let (tx, rx) = async_channel::bounded(2);
    let producer = tokio::spawn(async move {
        let mut files: Vec<(ObservedItem, ObservationCharge)> = Vec::new();
        let mut subdirs: Vec<(ObservedItem, ObservationCharge)> = Vec::new();
        let mut next = 0i32;
        let mut observed = 0u64;
        let mut buffered = ObservationCharge::default();
        let failure = 'inventory: loop {
            let Some(item) = session.next().await else { break None };
            let item = match item {
                Ok(item) => item,
                Err(error) => break Some((String::new(), AppError::from(error))),
            };
            match item {
                TraversalItem::Entry(entry) => {
                    observed += 1;
                    let directory = entry.history().is_none() && entry.get_is_dir();
                    let entry = Arc::new(*entry);
                    let target = if directory { &mut subdirs } else { &mut files };
                    for item in ObservedItem::all(&entry) {
                        let measured = ObservationCharge::measure(&item, directory).and_then(|charge| {
                            buffered.reserve(charge)?;
                            Ok(charge)
                        });
                        match measured {
                            Ok(charge) => target.push((item, charge)),
                            Err(error) => {
                                break 'inventory Some((
                                    entry.get_relative_path().to_string_lossy().into_owned(),
                                    error,
                                ));
                            }
                        }
                    }
                }
                TraversalItem::DirectoryListed(listed) => {
                    buffered = ObservationCharge::default();
                    files.sort_by(|a, b| a.0.get_name().cmp(b.0.get_name()));
                    subdirs.sort_by(|a, b| a.0.get_name().cmp(b.0.get_name()));
                    let start = next;
                    let mut charges = Vec::with_capacity(files.len() + subdirs.len());
                    let mut indexed = |entries: &mut Vec<(ObservedItem, ObservationCharge)>| -> Vec<NdxEntry> {
                        entries
                            .drain(..)
                            .map(|(entry, charge)| {
                                charges.push(charge);
                                let ndx = next;
                                next = next.saturating_add(1);
                                NdxEntry { ndx, entry }
                            })
                            .collect()
                    };
                    let files = indexed(&mut files);
                    let subdirs = indexed(&mut subdirs);
                    let gap_ndx = next;
                    next = next.saturating_add(1);
                    if tx
                        .send(NdxEvent::Page(
                            DirPageResult {
                                dir_path: listed.path.as_str().into(),
                                ndx_start: start,
                                files,
                                subdirs,
                                gap_ndx,
                            },
                            charges,
                        ))
                        .await
                        .is_err()
                    {
                        let _ = session.finish().await;
                        return;
                    }
                }
                TraversalItem::Failure(f) => {
                    let path = f.path.as_str().to_owned();
                    let error = StorageError::TraversalEntry {
                        path: f.path,
                        scope: f.scope,
                        delivered: f.delivered,
                        source: Box::new(f.failure),
                    };
                    break Some((path, error.into()));
                }
                TraversalItem::ObservationFailure(f) => {
                    let path = f.path.as_str().to_owned();
                    let error = StorageError::TraversalObservation(f);
                    break Some((path, error.into()));
                }
                _ => {}
            }
        };
        let outcome = session.finish().await;
        if let Some((path, error)) = failure {
            let _ = tx
                .send(NdxEvent::Error {
                    path,
                    reason: Box::new(error),
                })
                .await;
            return;
        }
        let error = match outcome {
            Ok(TraversalOutcome::Completed(completion)) => {
                let totals = completion.totals;
                let failures = totals.failed_children + totals.listing_failures;
                if failures == 0 && totals.emitted == observed && files.is_empty() && subdirs.is_empty() {
                    let _ = tx
                        .send(NdxEvent::Done {
                            full_scope: full_scope && totals.filtered == 0 && totals.vanished == 0,
                        })
                        .await;
                    return;
                }
                AppError::RemoteAdvertisementProtocol {
                    reason: format!(
                        "Incomplete inventory: {observed}/{} entries, {failures} failures, {} unpaged",
                        totals.emitted,
                        files.len() + subdirs.len()
                    ),
                }
            }
            Ok(TraversalOutcome::Cancelled) => AppError::RemoteAdvertisementCancelled {
                observed_entries: observed,
                entry_failures: 0,
            },
            Err(error) => error.into(),
        };
        let _ = tx
            .send(NdxEvent::Error {
                path: String::new(),
                reason: Box::new(error),
            })
            .await;
    });
    Ok(AsyncReceiver::new(rx).with_producer(producer, cancel))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::migration::file_copy::selection::content_history;
    use data_mover::model::{HistoryOrder, ObjectHistory};

    #[test]
    fn version_charges_follow_wire_and_release_with_last_shared_entry() {
        let source = content_history();
        let records = source
            .history()
            .unwrap()
            .records()
            .iter()
            .cycle()
            .take(512)
            .cloned()
            .collect();
        let history = ObjectHistory::whole(records, HistoryOrder::Server).unwrap();
        let entry = Arc::new((*source).clone().with_history(Some(Box::new(history))).unwrap());
        let files = ObservedItem::all(&entry)
            .enumerate()
            .map(|(i, entry)| NdxEntry { ndx: i as i32, entry })
            .collect();
        let page = DirPageResult {
            dir_path: String::new(),
            files,
            subdirs: vec![],
            ndx_start: 0,
            gap_ndx: 512,
        };
        let mut table = NdxTable::default();
        table.ingest_page(&page).unwrap();
        let expected: usize = (0..512)
            .map(|i| entry.try_encode_version_snapshot(i).unwrap().as_bytes().len())
            .sum();
        assert_eq!(table.retained.snapshot, expected);
        for i in 1..512 {
            table.release(i).unwrap();
        }
        assert_eq!(table.retained.snapshot, expected);
        table.release(0).unwrap();
        assert_eq!(table.retained.snapshot, 0);
        assert!(table.histories.is_empty());
    }
}
