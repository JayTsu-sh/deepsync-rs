//! 轮次最终化。小集合复用候选缓存，大集合由 `ClickHouse` 按整轮身份归约后有序交付。
use super::{NativeScanAccess, PathKey, path_key};
use crate::execution::queries::{check_scan_cancellation, execute_request};
use crate::execution::read::QuorumRead;
use crate::execution::recovery::RequestSafety;
use crate::scan::ScanFinalEvent;
use crate::schema::columns::FILE_SCAN_COLUMNS_LIST;
use crate::schema::entry::EntrySummary;
use crate::{DatabaseError, Result};
use clickhouse::query::{Query, RowCursor};
use std::mem;
use tokio::task::yield_now;

pub(super) const PAGE_SIZE: usize = 4096;
pub(super) const PROBE_LIMIT: usize = PAGE_SIZE + 1;

/// 单个身份的别名也可能超过一页。只保留上一条排序键及当前身份唯一的改名来源。
pub struct ScanFinalEvents {
    small: Vec<ScanFinalEvent>,
    stream: Option<Box<FinalStream>>,
}

impl ScanFinalEvents {
    pub(super) fn small(events: Vec<ScanFinalEvent>) -> Self {
        Self {
            small: events,
            stream: None,
        }
    }

    /// 空页表示所有事件已读完。写入、删除均由调用方按原有顺序确认后再清理候选。
    pub async fn next_page(&mut self) -> Result<Vec<ScanFinalEvent>> {
        check_scan_cancellation()?;
        let Some(stream) = self.stream.as_mut() else {
            return Ok(mem::take(&mut self.small));
        };
        let mut cursor = stream.cursor.take();
        let page = execute_request(RequestSafety::ReadOnly, || {
            FinalStream::read_page(&stream.query, &stream.position, cursor.take())
        })
        .await?;
        if page.cursor.is_none() {
            self.stream = None;
        } else {
            stream.cursor = page.cursor;
            stream.position = page.position;
        }
        Ok(page.events)
    }

    #[cfg(test)]
    pub(crate) async fn collect_all(mut self) -> Result<Vec<ScanFinalEvent>> {
        let mut events = Vec::new();
        loop {
            let page = self.next_page().await?;
            if page.is_empty() {
                return Ok(events);
            }
            events.extend(page);
        }
    }
}

// 0 为当前候选，1 为旧基线，2 为被覆盖的旧事实；同键优先使用基线。
type FinalRow = (EntrySummary, u8, Option<String>, String);
type SortKey = (u8, String, u8, String, String, u8);

#[derive(Clone, Default)]
struct Position {
    key: Option<SortKey>,
    renamed: Option<PathKey>,
}

struct FinalStream {
    query: Query,
    position: Position,
    cursor: Option<RowCursor<FinalRow>>,
}

struct Page {
    events: Vec<ScanFinalEvent>,
    position: Position,
    cursor: Option<RowCursor<FinalRow>>,
}

impl FinalStream {
    async fn read_page(query: &Query, start: &Position, cursor: Option<RowCursor<FinalRow>>) -> Result<Page> {
        // 正常换页沿用同一响应。只有初读或连接失败才开查询，失败页的进度不对外可见。
        let mut position = start.clone();
        let mut cursor = match cursor {
            Some(cursor) => cursor,
            None => query
                .clone()
                .bind(position.key.is_none())
                .bind(position.key.clone().unwrap_or_default())
                .fetch::<FinalRow>()?,
        };
        let mut events = Vec::with_capacity(PAGE_SIZE);
        let mut rows = 0_usize;
        while events.len() < PAGE_SIZE {
            if rows.is_multiple_of(1024) {
                yield_now().await;
                check_scan_cancellation()?;
            }
            let Some(row) = cursor.next().await? else {
                return Ok(Page {
                    events,
                    position,
                    cursor: None,
                });
            };
            rows += 1;
            if let Some(event) = position.advance(row) {
                events.push(event);
            }
        }
        Ok(Page {
            events,
            position,
            cursor: Some(cursor),
        })
    }
}

impl Position {
    fn advance(&mut self, (row, origin, from, version): FinalRow) -> Option<ScanFinalEvent> {
        let key = (
            u8::from(row.file_handle.is_none()),
            row.file_handle.clone().unwrap_or_default(),
            u8::from(origin != 0),
            row.relative_path.clone(),
            row.version_id.clone(),
            origin,
        );
        let previous = self.key.replace(key);
        if let Some((missing, handle, old, path, version, _)) = previous {
            if missing != u8::from(row.file_handle.is_none())
                || handle != row.file_handle.as_deref().unwrap_or_default()
            {
                self.renamed = None;
            } else if old == u8::from(origin != 0) && path == row.relative_path && version == row.version_id {
                return None;
            }
        }
        if origin != 0 {
            return (self.renamed.as_ref() != Some(&path_key(&row.relative_path, &row.version_id)))
                .then_some(ScanFinalEvent::Deleted(row));
        }
        match from {
            Some(from_path) => {
                self.renamed = Some(path_key(&from_path, &version));
                Some(ScanFinalEvent::Renamed {
                    from_path,
                    from_version: version,
                    to: row,
                })
            }
            None => Some(ScanFinalEvent::Added(row)),
        }
    }
}

impl NativeScanAccess<'_> {
    pub(super) async fn stream_final_events(&self, scope: &str) -> Result<ScanFinalEvents> {
        let events = format!("{} FINAL WHERE {scope}", self.events);
        if self
            .read_query(&format!(
                "SELECT count() FROM (SELECT 1 FROM {events} AND operation_type='rename' AND comment IS NULL LIMIT 1)"
            ))
            .fetch_quorum_one::<u64>()
            .await?
            != 0
        {
            return Err(DatabaseError::ConversionError(
                "Recorded rename lacks source path".into(),
            ));
        }
        let query = self
            .read_query(&self.stream_sql(&events))
            .with_option("max_block_size", PAGE_SIZE.to_string());
        Ok(ScanFinalEvents {
            small: Vec::new(),
            stream: Some(Box::new(FinalStream {
                query,
                position: Position::default(),
                cursor: None,
            })),
        })
    }

    fn stream_sql(&self, events: &str) -> String {
        let base = format!("{} {}", self.base, self.final_clause);
        let scope = &self.scope;
        let live = self.live;
        let active = &self.active;
        let columns = FILE_SCAN_COLUMNS_LIST;
        let candidates = format!("{events} AND operation_type='candidate_new'");
        let membership = format!("SELECT file_handle FROM {candidates} AND file_handle IS NOT NULL");
        // 只对候选身份统计存活别名。旧路径可能同时来自基线、覆盖日志及已发布事件；
        // 最小与最大复合键相同即为唯一来源，无需为大量硬链接累积路径数组。
        let unique = format!(
            "SELECT file_handle, minIf((source_path,version_id),current=0) AS first_key
             FROM (
                SELECT file_handle,relative_path AS source_path,version_id,toUInt8({active}) AS current
                FROM {base} WHERE {scope} AND {live}
                UNION ALL
                SELECT file_handle,if(operation_type='rename',assumeNotNull(comment),relative_path),version_id,0
                FROM {events} AND operation_type IN ('displaced_old','deleted','rename')
             ) AS identities
             WHERE file_handle IN ({membership})
             GROUP BY file_handle
             HAVING countIf(current=1)=1 AND countIf(current=0)>0
                AND first_key=maxIf((source_path,version_id),current=0)"
        );
        // 候选路径按 FINAL 后的存活基线取值。已发布决定按目标主键优先；
        // 已发布的来源单独排除，即使清理只留下 displaced_old 也不会变成删除。
        let current = format!(
            "SELECT {columns}, 0 AS origin,
                multiIf(decision='rename',previous,decision='new',NULL,inferred) AS from_path,
                if(decision='rename',version_id,ifNull(source_version,'')) AS from_version
             FROM (
                SELECT {columns} FROM {base} PREWHERE {scope}
                AND (relative_path,version_id) IN (SELECT relative_path,version_id FROM {candidates})
                WHERE {live} AND {active}
             ) AS observed
             LEFT ANY JOIN (
                SELECT file_handle,toNullable(first_key.1) AS inferred,first_key.2 AS source_version FROM ({unique})
             ) AS originals USING (file_handle)
             LEFT ANY JOIN (
                SELECT relative_path,version_id,operation_type AS decision,comment AS previous
                FROM {events} AND (operation_type='rename' OR (operation_type='new' AND file_handle IN ({membership})))
             ) AS history USING (relative_path,version_id)"
        );
        let old = format!(
            "SELECT {columns},origin,NULL AS from_path,'' AS from_version FROM (
                SELECT {columns},1 AS origin FROM {base} WHERE {scope} AND {live} AND NOT ({active})
                UNION ALL
                SELECT {columns},2 AS origin FROM {events} AND operation_type='displaced_old'
             ) AS missing
             WHERE (relative_path,version_id) NOT IN
                (SELECT assumeNotNull(comment),version_id FROM {events} AND operation_type='rename')"
        );
        // 分片按 job_id 固定。全局排序保证同一身份先交付候选，再交付相邻的旧键；
        // 重连只跳过已交付的键，不依赖可能已删除的前缀长度。
        let key = "(isNull(file_handle),ifNull(file_handle,''),toUInt8(origin!=0),relative_path,version_id,origin)";
        format!("SELECT * FROM ({current} UNION ALL {old}) WHERE ? OR {key} > ? ORDER BY {key}")
    }
}
