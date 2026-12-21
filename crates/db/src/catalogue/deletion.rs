//! Catalogue deletion and rename classification.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;
use std::vec::IntoIter;

use data_mover::model::{ObservedEntry, StoragePath};
use tracing::trace;

mod link_index;
use link_index::LinkIndex;

use super::ClickHouseDatabase;
use super::comparison::{JoinStrategy, MISSING_TARGET, RENAME_OBSERVATION, RENAME_SOURCE};
use super::copy_generation::bounded_keys;
use super::lifecycle::CopyFactRange;
use crate::execution::queries::check_scan_cancellation;
use crate::execution::read::QuorumRead;
use crate::get_scan_base_table_name;
use crate::schema::identity::{decode_handle, encode_handle, encoded_file_handle, has_cross_scan_identity};
use crate::schema::records::{DeletionKey, DeletionRow, StorageEntryRecord};
use crate::{DatabaseError, Result};

/// 全轮枚举结束后才能确定的删除、改名和新增硬链接。
///
/// `Deleted` 保持不 box——这是热路径上最常见的变体，每条删除记录都会走这里，
/// 多一次堆分配影响显著。`Renamed` 已 box 双字段以压缩枚举本体 size。
/// 变体间仍有 size 差异，对当前用法可接受，豁免 `large_enum_variant` lint。
#[derive(Clone, Debug)]
#[allow(clippy::large_enum_variant)]
pub enum DeletionStatus {
    /// 本轮新路径没有可移动的已确认旧目标，需从源独立发布。
    AdditionalPath(ObservedEntry),
    /// 一旧多新无法选择唯一去向，保留旧目标。
    AmbiguousLink(ObservedEntry),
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

/// 整轮只保留改名目录映射和一对多硬链接的句柄。条目及其快照在消费时按页读取。
pub struct DeletionCandidates<'a> {
    pending: IntoIter<DeletionStatus>,
    pages: DeletionPages<'a>,
}

#[derive(serde::Deserialize, clickhouse::Row)]
struct PlanRow {
    move_key: (u64, String, String),
    new_path: String,
    old_count: u64,
    new_count: u64,
    old_kind: u16,
    new_kind: u16,
}

#[derive(Debug, PartialEq, Eq)]
enum Phase {
    Links { moves: bool },
    All,
    Files,
    Moves,
    Directories,
}

struct DeletionPages<'a> {
    database: &'a ClickHouseDatabase,
    base: String,
    working: u8,
    facts: Option<CopyFactRange>,
    after: Option<DeletionKey>,
    recovery: bool,
    done: bool,
    directories: Arc<HashMap<String, StoragePath>>,
    links: LinkIndex,
    phase: Phase,
    last_move: Option<(u64, String, String)>,
}

impl DeletionCandidates<'_> {
    /// 与分页过滤共享整轮目录计划，调用方可在翻页期间持有。移动是否成功由执行方独立确认。
    pub fn directory_moves(&self) -> Arc<HashMap<String, StoragePath>> {
        Arc::clone(&self.pages.directories)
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
            let pages = &mut self.pages;
            if pages.done {
                pages.phase = match pages.phase {
                    Phase::Links { moves: true } => Phase::Files,
                    Phase::Links { moves: false } => Phase::All,
                    Phase::Files => Phase::Moves,
                    Phase::Moves => Phase::Directories,
                    Phase::Directories | Phase::All => return Ok(None),
                };
                pages.done = false;
                pages.after = None;
            }
            let started = Instant::now();
            self.pending = match pages.phase {
                _ if pages.links.pending() => pages.read_links().await?,
                Phase::Moves => pages.read_moves().await?,
                _ => pages.read().await?,
            }
            .into_iter();
            tracing::debug!(
                phase = ?pages.phase, page_ms = started.elapsed().as_millis(),
                candidates = self.pending.len(), "Catalogue deletion page read"
            );
        }
    }
}

impl DeletionPages<'_> {
    async fn read_old(&self, handles: &[&str]) -> Result<Vec<StorageEntryRecord>> {
        let sql = JoinStrategy::build_detect_deleted_sql(&self.base, handles.len(), self.facts);
        let mut query = self.database.sync_client.query(&sql).bind(1 - self.working);
        for key in handles {
            query = query.bind(*key);
        }
        query.fetch_quorum_all::<StorageEntryRecord>().await
    }

    // 先交付旧路径的保留决定。随后补拷的异步确认会改变查询结果，不能再次将其分类为改名或删除。
    async fn read_links(&mut self) -> Result<Vec<DeletionStatus>> {
        let encoded: Vec<_> = self.links.next_page().await?.iter().map(encode_handle).collect();
        let keys: Vec<_> = encoded.iter().map(String::as_str).collect();
        let mut events = Vec::with_capacity(keys.len());
        for handles in bounded_keys(&keys, |key| key.len()) {
            for row in self.read_old(handles).await? {
                events.push(DeletionStatus::AmbiguousLink(row.to_observation()?));
            }
        }
        if events.len() != keys.len() {
            return Err(DatabaseError::ConversionError(
                "Hard link observations changed after planning".into(),
            ));
        }
        Ok(events)
    }

    async fn read_moves(&mut self) -> Result<Vec<DeletionStatus>> {
        let page = self
            .database
            .move_page(&self.base, self.working, self.facts, self.last_move.as_ref(), false)
            .await?;
        let done = page.len() < PAGE_ROWS;
        let last = page.last().map(|row| row.move_key.clone());
        let mut keys: Vec<_> = page.iter().map(|row| row.move_key.2.as_str()).collect();
        if !self.links.is_empty() {
            let handles = keys.iter().map(|key| decode_handle(key)).collect::<Result<Vec<_>>>()?;
            let ambiguous = self.links.matching(handles.clone()).await?;
            keys = keys
                .into_iter()
                .zip(handles)
                .filter_map(|(key, handle)| (!ambiguous.contains(&handle)).then_some(key))
                .collect();
        }
        let mut events = Vec::with_capacity(keys.len());
        for handles in bounded_keys(&keys, |key| key.len()) {
            let rows = self.read_old(handles).await?;
            let matched = self
                .database
                .classify_deleted_candidates(&self.base, rows, self.facts, self.working)
                .await?;
            if matched.len() != handles.len() || matched.iter().any(|item| matches!(item, DeletionStatus::Deleted(_))) {
                return Err(DatabaseError::ConversionError(
                    "Rename observations changed after planning".into(),
                ));
            }
            events.extend(matched);
        }
        self.last_move = last;
        self.done = done;
        Ok(events)
    }

    // 只能排除有改名来源的路径。旧路径仍存在或已被其他身份占用时，新路径都需要复制。
    // 按页查询候选句柄，避免在客户端或服务端收集整个基线。
    async fn additional_paths(&mut self, rows: Vec<DeletionRow>) -> Result<Vec<DeletionStatus>> {
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            let entry = row.into_observation()?;
            let handle = encoded_file_handle(&entry)
                .ok_or_else(|| DatabaseError::ConversionError("新增路径候选缺少稳定身份".into()))?;
            entries.push((handle, entry));
        }
        let mut rename_sources = HashSet::new();
        let facts = CopyFactRange::and_predicate(self.facts);
        for group in bounded_keys(&entries, |(handle, _)| handle.len()) {
            let placeholders = vec!["?"; group.len()].join(",");
            let sql = format!(
                "SELECT DISTINCT assumeNotNull(file_handle) FROM {} FINAL
                 WHERE {RENAME_SOURCE} AND file_handle IN ({placeholders}){facts}",
                self.base
            );
            let mut query = self.database.sync_client.query(&sql).bind(1 - self.working);
            for (handle, _) in group {
                query = query.bind(handle);
            }
            rename_sources.extend(query.fetch_quorum_all::<String>().await?);
        }
        let ambiguous = if self.links.is_empty() {
            HashSet::new()
        } else {
            self.links
                .matching(
                    entries
                        .iter()
                        .map(|(_, entry)| *entry.identity_key().as_bytes())
                        .collect(),
                )
                .await?
        };
        Ok(entries
            .into_iter()
            .filter(|(handle, entry)| {
                ambiguous.contains(entry.identity_key().as_bytes()) || !rename_sources.contains(handle)
            })
            .map(|(_, entry)| DeletionStatus::AdditionalPath(entry))
            .collect())
    }

    async fn read(&mut self) -> Result<Vec<DeletionStatus>> {
        // 消费者会删除已交付的路径。游标取自原始行的严格全序，不能以剩余行的偏移量推进。
        // 历史目录键多一个尾斜线，先按原生路径排序，再用持久键及版本区分同一路径的记录。
        let after = if self.after.is_some() {
            " AND deletion_key > ?"
        } else {
            ""
        };
        let facts = CopyFactRange::and_predicate(self.facts);
        // 混合轮次先删未参与改名的文件，改名完成后再从深到浅删除空目录。
        // 文件阶段尚未发布任何改名，无须在内存中保存整轮的文件身份。
        let filter = match self.phase {
            Phase::Files => format!(
                " AND NOT is_dir AND (NOT copy_data_confirmed OR file_handle IS NULL OR file_handle GLOBAL NOT IN
                (SELECT file_handle FROM {} FINAL WHERE file_handle IS NOT NULL AND {RENAME_OBSERVATION}{facts}))",
                self.base
            ),
            Phase::Directories => " AND is_dir".to_owned(),
            _ => String::new(),
        };
        let (condition, state) = if matches!(self.phase, Phase::Links { .. }) {
            (
                "current_state = ? AND NOT copy_path_confirmed AND NOT copy_data_confirmed AND file_handle IS NOT NULL",
                self.working,
            )
        } else {
            (MISSING_TARGET, 1 - self.working)
        };
        let sql = format!(
            "WITH if(is_dir AND endsWith(relative_path,'/'),substring(relative_path,1,length(relative_path)-1),relative_path) AS item_path,
                  tuple(-toInt64(length(splitByChar('/',item_path))),item_path,relative_path,version_id) AS deletion_key
             SELECT deletion_key,backend_kind,backend_id,entry_snapshot FROM {} FINAL
             WHERE {condition}{facts}{filter}{after}
             ORDER BY deletion_key LIMIT {PAGE_ROWS}", self.base
        );
        let mut query = self.database.sync_client.query(&sql).bind(state);
        if self.phase == Phase::Files {
            query = query.bind(self.working).bind(self.facts.is_none());
        }
        if let Some(key) = &self.after {
            query = query.bind(key);
        }
        let rows = query.fetch_quorum_all::<DeletionRow>().await?;
        // 整页都可能是已重放的版本。只按原始行判断结束，退役确认前不推进游标。
        let done = rows.len() < PAGE_ROWS;
        let last = rows.last().map(|row| row.deletion_key.clone());
        let statuses = if matches!(self.phase, Phase::Links { .. }) {
            self.additional_paths(rows).await?
        } else if self.recovery {
            let previous = self.after.as_ref().map(|(_, _, path, _)| path.as_str());
            self.database
                .copy_recovery_deletions(rows, self.working, self.facts, previous)
                .await?
        } else {
            let mut events = rows
                .into_iter()
                .filter(|row| self.phase != Phase::Directories || !self.directories.contains_key(&row.deletion_key.1))
                .map(|row| row.into_observation().map(DeletionStatus::Deleted))
                .collect::<Result<Vec<_>>>()?;
            if !self.links.is_empty() && self.phase == Phase::Files {
                let ambiguous = self
                    .links
                    .matching(
                        events
                            .iter()
                            .filter_map(|event| match event {
                                DeletionStatus::Deleted(entry) if has_cross_scan_identity(entry) => {
                                    Some(*entry.identity_key().as_bytes())
                                }
                                _ => None,
                            })
                            .collect(),
                    )
                    .await?;
                events.retain(|event| {
                    !matches!(event, DeletionStatus::Deleted(entry)
                        if has_cross_scan_identity(entry) && ambiguous.contains(entry.identity_key().as_bytes()))
                });
            }
            events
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
        let mut links = LinkIndex::default();
        let (phase, plan) = if recovery || !self.has_rename_candidates(&base, working, facts).await? {
            (Phase::All, HashMap::new())
        } else {
            (Phase::Files, self.rename_plan(&base, working, facts, &mut links).await?)
        };
        let phase = if !recovery && facts.is_some() {
            Phase::Links {
                moves: phase == Phase::Files,
            }
        } else {
            phase
        };
        Ok(DeletionCandidates {
            pending: Vec::new().into_iter(),
            pages: DeletionPages {
                database: self,
                base,
                working,
                facts,
                after: None,
                recovery,
                done: false,
                directories: Arc::new(plan),
                links,
                phase,
                last_move: None,
            },
        })
    }

    /// 交付任何物理操作前按身份预检冲突；实际移动仍按父目录优先排序。
    async fn rename_plan(
        &self, base: &str, working: u8, facts: Option<CopyFactRange>, links: &mut LinkIndex,
    ) -> Result<HashMap<String, StoragePath>> {
        let mut plan = HashMap::new();
        let mut after = None;
        loop {
            let rows = self.move_page(base, working, facts, after.as_ref(), true).await?;
            let done = rows.len() < PAGE_ROWS;
            after = rows.last().map(|row| row.move_key.clone());
            let mut ambiguous = Vec::new();
            for PlanRow {
                move_key: (_, old, handle),
                new_path: new,
                old_count: confirmed,
                new_count: observed,
                old_kind,
                new_kind,
            } in rows
            {
                if facts.is_some() && confirmed == 1 && observed > 1 && old_kind == 0 && new_kind == 0 {
                    ambiguous.push(decode_handle(&handle)?);
                    continue;
                }
                if confirmed != 1 || observed != 1 || old == new || old_kind != new_kind {
                    return Err(DatabaseError::RenameAssociationInvalid {
                        path: old,
                        reason: "stable identity does not uniquely associate a confirmed old path with a different current path of the same kind",
                        confirmed_paths: confirmed as usize,
                        observed_paths: observed as usize,
                    });
                }
                if old_kind == 1 {
                    let dest = StoragePath::new(new.trim_end_matches('/'))?;
                    plan.insert(old.trim_end_matches('/').to_owned(), dest);
                }
            }
            links.append(ambiguous).await?;
            if done {
                return Ok(plan);
            }
        }
    }

    async fn move_page(
        &self, base: &str, working: u8, facts: Option<CopyFactRange>, after: Option<&(u64, String, String)>,
        preflight: bool,
    ) -> Result<Vec<PlanRow>> {
        let range = CopyFactRange::and_predicate(facts);
        let criteria = if preflight {
            " AND (old_kind=1 OR old_kind!=new_kind OR old_count!=1 OR new_count!=1 OR old_path=new_path)"
        } else {
            ""
        };
        let order = if preflight { "identity_key" } else { "move_key" };
        let cursor = if after.is_some() {
            format!(" AND {order} > ?")
        } else {
            String::new()
        };
        let sql = format!(
            "SELECT tuple(length(splitByChar('/',old_path)),old_path,identity_key) AS move_key,
                        new_path,old_count,new_count,old_kind,new_kind
                 FROM (
                   SELECT assumeNotNull(file_handle) AS identity_key,
                     countIf(prior) AS old_count,countIf(NOT prior) AS new_count,
                     minIf(relative_path,prior) AS old_path,minIf(relative_path,NOT prior) AS new_path,
                     minIf(kind,prior) AS old_kind,maxIf(kind,NOT prior) AS new_kind
                   FROM (SELECT file_handle,relative_path,toUInt16(toUInt8(is_dir)+2*toUInt8(is_symlink)) AS kind,
                                ({RENAME_SOURCE}) AS prior
                         FROM {base} FINAL WHERE file_handle IS NOT NULL AND (prior OR ({RENAME_OBSERVATION})){range})
                   GROUP BY file_handle
                 ) WHERE old_count>0 AND new_count>0{criteria}{cursor} ORDER BY {order} LIMIT {PAGE_ROWS}"
        );
        let mut q = self
            .sync_client
            .query(&sql)
            .bind(1 - working)
            .bind(working)
            .bind(facts.is_none());
        if let Some(key) = after {
            q = if preflight { q.bind(&key.2) } else { q.bind(key) };
        }
        q.fetch_quorum_all::<PlanRow>().await
    }

    async fn has_rename_candidates(&self, base: &str, working: u8, facts: Option<CopyFactRange>) -> Result<bool> {
        // 只探测交集，不能在这里排除多对一、一对多或类型冲突；交由全局分类处理。
        let range = CopyFactRange::and_predicate(facts);
        let sql = format!(
            "SELECT count() FROM (SELECT 1 FROM {base} FINAL
             WHERE {RENAME_SOURCE}{range} AND file_handle GLOBAL IN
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
