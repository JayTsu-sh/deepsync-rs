//! 扫描目录分析。探测列和读取数据使用同一个任务范围，路径只作为绑定参数传入。
use std::collections::HashSet;
use task_model::report::AnalysisMetric;
use utils::{error::UtilsError, sanitize_job_id};

use crate::{ClickHouseConfig, SCAN_BASE_TABLE_BASE_NAME, get_scan_base_table_name};

/// 一次只读查询及其 HTTP 绑定参数。
pub struct AnalysisQuery {
    pub sql: String,
    pub parameters: Vec<(&'static str, String)>,
}

pub struct ScanAnalysis {
    table: String,
    job_id: String,
    scope: &'static str,
}

impl ScanAnalysis {
    pub fn for_job(config: &ClickHouseConfig, job_id: &str) -> Result<Self, UtilsError> {
        let (table, scope) = if config.cluster_name()?.is_some() {
            (
                SCAN_BASE_TABLE_BASE_NAME.to_owned(),
                "WHERE job_id={job_id:String} AND is_deleted=0",
            )
        } else {
            (get_scan_base_table_name(job_id), "")
        };
        Ok(Self {
            table,
            job_id: sanitize_job_id(job_id),
            scope,
        })
    }

    pub fn columns(&self) -> AnalysisQuery {
        AnalysisQuery {
            sql: "SELECT name FROM system.columns WHERE database = currentDatabase() AND table = {scan_table:String} FORMAT JSONEachRow".into(),
            parameters: vec![("param_scan_table", self.table.clone())],
        }
    }

    /// 返回前 limit 个子项和一个长尾汇总桶，保持总容量与总数量守恒。
    pub fn children(&self, columns: &HashSet<String>, path: &str, metric: AnalysisMetric, limit: u16) -> AnalysisQuery {
        let observed = ["entry_kind", "size_observed", "modified_unix_nanos", "backend_kind"]
            .iter()
            .all(|name| columns.contains(*name));
        let prefix = if path.is_empty() {
            String::new()
        } else {
            format!("{path}/")
        };
        AnalysisQuery {
            sql: self.children_sql(observed, metric, limit),
            parameters: vec![("param_prefix", prefix), ("param_job_id", self.job_id.clone())],
        }
    }

    fn children_sql(&self, observed: bool, metric: AnalysisMetric, limit: u16) -> String {
        let table = &self.table;
        let scope = self.scope;
        let path = if observed {
            r"if(lower(storage_type) = 's3' OR backend_kind = 's3', relative_path, replaceAll(relative_path, '\\', '/'))"
        } else {
            r"if(lower(storage_type) = 's3', relative_path, replaceAll(relative_path, '\\', '/'))"
        };
        let kind = if observed {
            "if(entry_kind != '', entry_kind, if(is_dir, 'directory', if(is_symlink, 'symlink', 'file')))"
        } else {
            "if(is_dir, 'directory', if(is_symlink, 'symlink', 'file'))"
        };
        let bytes = if observed {
            "if(entry_kind = '' OR size_observed, size, toUInt64(0))"
        } else {
            "size"
        };
        let modified = if observed {
            "if(entry_kind != '', toInt64(intDiv(modified_unix_nanos, 1000000000)), if(mtime = toDateTime64(0, 9), NULL, toInt64(toUnixTimestamp(mtime))))"
        } else {
            "if(mtime = toDateTime64(0, 9), NULL, toInt64(toUnixTimestamp(mtime)))"
        };
        let order = match metric {
            AnalysisMetric::Size => "bytes DESC, file_count DESC",
            AnalysisMetric::Count => "file_count DESC, bytes DESC",
        };
        format!(
            r"
WITH normalized AS (
    SELECT {path} AS entry_path, {kind} AS entry_type,
           {bytes} AS logical_bytes, {modified} AS modified_secs
    FROM {table} FINAL {scope}
), scoped AS (
    SELECT *, substring(entry_path, length({{prefix:String}}) + 1) AS suffix
    FROM normalized
    WHERE startsWith(entry_path, {{prefix:String}})
      AND entry_path != {{prefix:String}} AND entry_path != ''
      AND entry_type IN ('file', 'directory')
), grouped AS (
    SELECT concat({{prefix:String}}, splitByChar('/', suffix)[1]) AS child_path,
           splitByChar('/', suffix)[1] AS child_name,
           if(position(suffix, '/') > 0 OR entry_type = 'directory', 'directory', 'file') AS child_kind,
           sumIf(logical_bytes, entry_type = 'file') AS bytes,
           countIf(entry_type = 'file') AS file_count,
           countIf(entry_type = 'directory') AS directory_count,
           max(modified_secs) AS modified_secs
    FROM scoped
    GROUP BY child_path, child_name, child_kind
), ranked AS (
    SELECT *, row_number() OVER (ORDER BY {order}, child_path, child_kind) AS rank
    FROM grouped
)
SELECT if(rank <= {limit}, child_path, '') AS path,
       if(rank <= {limit}, child_name, '其他') AS name,
       if(rank <= {limit}, child_kind, 'other') AS kind,
       sum(bytes) AS bytes, sum(file_count) AS file_count,
       sum(directory_count) AS directory_count, max(modified_secs) AS modified_secs
FROM ranked
GROUP BY path, name, kind
ORDER BY kind = 'other', {order}, path
FORMAT JSONEachRow
"
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use utils::app_config::ClickHouseMode;

    #[test]
    fn columns_and_children_use_the_same_job_scope() -> Result<(), UtilsError> {
        let mut config = ClickHouseConfig {
            path_shard_dsns: None,
            mode: ClickHouseMode::Single,
            cluster: None,
            dial_timeout: 10,
            read_timeout: 30,
            dsn: String::new(),
            username: String::new(),
            password: None,
            database: String::new(),
        };
        for (cluster, table) in [(false, "base_test_01"), (true, "base")] {
            if cluster {
                config.mode = ClickHouseMode::Cluster;
                config.cluster = Some("lab".into());
            }
            let analysis = ScanAnalysis::for_job(&config, "test-01")?;
            assert_eq!(analysis.columns().parameters, [("param_scan_table", table.to_owned())]);
            let query = analysis.children(&HashSet::new(), "dir/'file", AnalysisMetric::Count, 7);
            assert!(query.sql.contains(&format!("FROM {table} FINAL ")));
            assert_eq!(
                query.sql.contains("WHERE job_id={job_id:String} AND is_deleted=0"),
                cluster
            );
            assert!(!query.sql.contains("dir/'file"));
            assert_eq!(
                query.parameters,
                [
                    ("param_prefix", "dir/'file/".into()),
                    ("param_job_id", "test_01".into())
                ]
            );
        }
        Ok(())
    }
}
