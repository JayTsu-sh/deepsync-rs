//! Catalogue deletion and rename classification.

use std::collections::{HashMap, HashSet};
use std::vec::IntoIter;

use data_mover::model::ObservedEntry;
use tracing::{debug, trace};

use super::ClickHouseDatabase;
use super::comparison::{JoinStrategy, MISSING_TARGET, RENAME_OBSERVATION};
use super::copy_generation::bounded_keys;
use super::lifecycle::CopyFactRange;
use crate::execution::queries::check_scan_cancellation;
use crate::execution::read::QuorumRead;
use crate::get_scan_base_table_name;
use crate::schema::records::{DeletionKey, DeletionRow, StorageEntryRecord};
use crate::{DatabaseError, Result};

/// Represents the status of a deleted item, either a permanent deletion or a rename
///
/// `Deleted` 保持不 box——这是热路径上最常见的变体，每条删除记录都会走这里，
/// 多一次堆分配影响显著。`Renamed` 已 box 双字段以压缩枚举本体 size。
/// 变体间仍有 size 差异，对当前用法可接受，豁免 `large_enum_variant` lint。
#[derive(Clone, Debug)]
#[allow(clippy::large_enum_variant)]
pub enum DeletionStatus {
    /// The item was permanently deleted
    Deleted(ObservedEntry),
    /// The item was renamed, with the old and new entries.
    Renamed(Box<ObservedEntry>, Box<ObservedEntry>),
}

/// 将已确认目标的缺失路径与本轮源观察按稳定身份关联；不按历史行数或 ctime 猜测。
#[allow(clippy::implicit_hasher)]
pub(crate) fn classify_deletion_status(
    no_fh_records: Vec<StorageEntryRecord>, fh_records: Vec<StorageEntryRecord>,
    fh_groups: &HashMap<String, Vec<StorageEntryRecord>>,
) -> Result<Vec<DeletionStatus>> {
    let mut deletion_statuses: Vec<DeletionStatus> = Vec::with_capacity(no_fh_records.len() + fh_records.len());
    let mut old_counts = HashMap::new();
    for record in &fh_records {
        if let Some(identity) = &record.file_handle {
            *old_counts.entry(identity).or_insert(0usize) += 1;
        }
    }
    let old_counts: HashMap<_, _> = old_counts
        .into_iter()
        .map(|(key, count)| (key.clone(), count))
        .collect();

    // 无 file_handle → 全部 Deleted
    for record in no_fh_records {
        deletion_statuses.push(DeletionStatus::Deleted(record.to_observation()?));
    }

    // 有 file_handle → 根据 groups 判断
    for record in fh_records {
        if let Some(fh) = &record.file_handle {
            match fh_groups.get(fh).map(Vec::as_slice) {
                None | Some([]) => {
                    trace!(
                        "file_handle {} has no pending rename observation; retiring old target path",
                        fh
                    );
                    deletion_statuses.push(DeletionStatus::Deleted(record.to_observation()?));
                }
                Some([current])
                    if old_counts.get(fh) == Some(&1)
                        && current.relative_path != record.relative_path
                        && current.is_dir == record.is_dir
                        && current.is_symlink == record.is_symlink =>
                {
                    deletion_statuses.push(DeletionStatus::Renamed(
                        Box::new(record.to_observation()?),
                        Box::new(current.to_observation()?),
                    ));
                }
                Some(entries) => {
                    return Err(DatabaseError::RenameAssociationInvalid {
                        path: record.relative_path.clone(),
                        reason: "stable identity does not uniquely associate a confirmed old path with a different current path of the same kind",
                        confirmed_paths: old_counts.get(fh).copied().unwrap_or_default(),
                        observed_paths: entries.len(),
                    });
                }
            }
        } else {
            // 理论上不应该到达这里，但安全处理
            deletion_statuses.push(DeletionStatus::Deleted(record.to_observation()?));
        }
    }

    Ok(deletion_statuses)
}

const PAGE_ROWS: usize = 256;

/// 只有存在潜在重命名时才一次交付完整计划。纯删除在调用方的执行域内按需取页。
pub struct DeletionCandidates<'a> {
    pending: IntoIter<DeletionStatus>,
    pages: Option<DeletionPages<'a>>,
}

struct DeletionPages<'a> {
    database: &'a ClickHouseDatabase,
    base: String,
    working: u8,
    facts: Option<CopyFactRange>,
    after: Option<DeletionKey>,
    recovery: bool,
    done: bool,
}

impl DeletionCandidates<'_> {
    /// 供任务层在首次消费前排序并建立目录映射。纯删除的顺序已由查询保证。
    pub fn rename_plan(&mut self) -> &mut [DeletionStatus] {
        if self.pages.is_some() {
            return &mut [];
        }
        self.pending.as_mut_slice()
    }

    #[cfg(test)]
    pub(crate) async fn collect(mut self) -> Result<Vec<DeletionStatus>> {
        let mut statuses = Vec::new();
        while let Some(status) = self.next().await? {
            statuses.push(status);
        }
        Ok(statuses)
    }

    pub async fn next(&mut self) -> Result<Option<DeletionStatus>> {
        loop {
            check_scan_cancellation()?;
            if let Some(status) = self.pending.next() {
                return Ok(Some(status));
            }
            let Some(pages) = &mut self.pages else {
                return Ok(None);
            };
            if pages.done {
                return Ok(None);
            }
            self.pending = pages.read().await?.into_iter();
        }
    }
}

impl DeletionPages<'_> {
    async fn read(&mut self) -> Result<Vec<DeletionStatus>> {
        // 消费者会删除已交付的路径。游标取自原始行的严格全序，不能以剩余行的偏移量推进。
        // 历史目录键多一个尾斜线，先按原生路径排序，再用持久键及版本区分同一路径的记录。
        let after = if self.after.is_some() {
            " AND deletion_key > ?"
        } else {
            ""
        };
        let facts = CopyFactRange::and_predicate(self.facts);
        let sql = format!(
            "WITH if(is_dir AND endsWith(relative_path,'/'),substring(relative_path,1,length(relative_path)-1),relative_path) AS item_path,
                  tuple(-toInt64(length(splitByChar('/',item_path))),item_path,relative_path,version_id) AS deletion_key
             SELECT deletion_key,backend_kind,backend_id,entry_snapshot FROM {} FINAL
             WHERE {MISSING_TARGET}{facts}{after}
             ORDER BY deletion_key LIMIT {PAGE_ROWS}", self.base
        );
        let mut query = self.database.sync_client.query(&sql).bind(1 - self.working);
        if let Some(key) = &self.after {
            query = query.bind(key);
        }
        let rows = query.fetch_quorum_all::<DeletionRow>().await?;
        // 整页都可能是已重放的版本。只按原始行判断结束，退役确认前不推进游标。
        let done = rows.len() < PAGE_ROWS;
        let last = rows.last().map(|row| row.deletion_key.clone());
        let statuses = if self.recovery {
            let previous = self.after.as_ref().map(|(_, _, path, _)| path.as_str());
            self.database
                .copy_recovery_deletions(rows, self.working, self.facts, previous)
                .await?
        } else {
            rows.into_iter()
                .map(|row| row.into_observation().map(DeletionStatus::Deleted))
                .collect::<Result<Vec<_>>>()?
        };
        self.after = last;
        self.done = done;
        Ok(statuses)
    }
}

impl ClickHouseDatabase {
    /// 固定本轮工作状态和复制事实范围，先在全局判断是否需要关联重命名，再交付任何删除。
    pub async fn detect_deleted_items(&self) -> Result<DeletionCandidates<'_>> {
        let base = self.catalogue_query_table(&get_scan_base_table_name(&self.job_id))?;
        let working = self.get_cached_scan_state().await?;
        let facts = self.copy_fact_range().await?;
        let recovery = self.is_copy_recovery().await;
        if recovery || !self.has_rename_candidates(&base, working, facts).await? {
            return Ok(DeletionCandidates {
                pending: Vec::new().into_iter(),
                pages: Some(DeletionPages {
                    database: self,
                    base,
                    working,
                    facts,
                    after: None,
                    recovery,
                    done: false,
                }),
            });
        }

        let rows = self
            .sync_client
            .query(&JoinStrategy::build_detect_deleted_sql(&base, facts))
            .bind(1 - working)
            .fetch_quorum_all::<StorageEntryRecord>()
            .await?;
        let statuses = self.classify_deleted_candidates(&base, rows, facts, working).await?;
        debug!("Found {} deleted or renamed entries", statuses.len());
        Ok(DeletionCandidates {
            pending: statuses.into_iter(),
            pages: None,
        })
    }

    async fn has_rename_candidates(&self, base: &str, working: u8, facts: Option<CopyFactRange>) -> Result<bool> {
        // 只探测交集，不能在这里排除多对一、一对多或类型冲突；交由全局分类统一报错。
        let range = CopyFactRange::and_predicate(facts);
        let sql = format!(
            "SELECT count() FROM (SELECT 1 FROM {base} FINAL
             WHERE {MISSING_TARGET}{range} AND file_handle GLOBAL IN
                (SELECT file_handle FROM {base} FINAL WHERE file_handle IS NOT NULL
                 AND {RENAME_OBSERVATION}{range})
             LIMIT 1)"
        );
        Ok(self
            .sync_client
            .query(&sql)
            .bind(1 - working)
            .bind(working)
            .bind(facts.is_none())
            .fetch_quorum_one::<u64>()
            .await?
            != 0)
    }

    /// 同一身份跨批次的旧路径和新观察必须一起判定。
    async fn classify_deleted_candidates(
        &self, base_table_name: &str, rows: Vec<StorageEntryRecord>, facts: Option<CopyFactRange>, current_state: u8,
    ) -> Result<Vec<DeletionStatus>> {
        let (no_fh_records, fh_records): (Vec<_>, Vec<_>) =
            rows.into_iter().partition(|record| record.file_handle.is_none());
        let handles: HashSet<_> = fh_records
            .iter()
            .filter_map(|record| record.file_handle.as_deref())
            .collect();
        let handles: Vec<_> = handles.into_iter().collect();
        let mut fh_groups: HashMap<String, Vec<StorageEntryRecord>> = HashMap::new();
        for chunk in bounded_keys(&handles, |fh| fh.len()) {
            let sql = JoinStrategy::build_batch_fh_query_sql(base_table_name, chunk.len(), facts);
            let mut query = self.sync_client.query(&sql);
            for fh in chunk {
                query = query.bind(*fh);
            }
            // 复制已经确认的新目标不能再被旧路径覆盖；纯扫描仍关联全部当前观察。
            let query = query.bind(current_state).bind(facts.is_none());
            for row in query.fetch_quorum_all::<StorageEntryRecord>().await? {
                if let Some(fh) = &row.file_handle {
                    fh_groups.entry(fh.clone()).or_default().push(row);
                }
            }
        }

        classify_deletion_status(no_fh_records, fh_records, &fh_groups)
    }
}
