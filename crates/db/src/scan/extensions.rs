//! 单机和集群共用全局排名。限制外部聚合的内存和临时磁盘，只返回有界摘要。
use crate::{Result, execution::read::QuorumRead};
use task_model::report::{EXTENSION_TOP_N, MAX_EXTENSION_KEY_BYTES};

#[derive(Debug, Default, PartialEq, Eq, serde::Deserialize, clickhouse::Row)]
pub struct ExtensionSummary {
    pub top_extensions: Vec<(String, i64, u64)>,
    pub total_bytes: i64,
    pub total_files: u64,
    pub approximate: bool,
}

pub(crate) async fn extension_summary(client: &clickhouse::Client, scope: &str) -> Result<ExtensionSummary> {
    let query = format!(
        "SELECT arrayMap(t -> (t.2, -t.1, t.3),
                        groupArraySortedIf({EXTENSION_TOP_N})((-bytes, suffix, files), rankable=1)) AS top_extensions,
                sum(bytes) AS total_bytes, sum(files) AS total_files,
                toBool(max(toUInt8(rankable=0))) AS approximate
         FROM (
               WITH ifNull(ext,'') AS raw_ext, lowerUTF8(raw_ext) AS normalized_ext
               SELECT if(rankable, normalized_ext, '') AS suffix,
                      toUInt8(length(raw_ext)<={MAX_EXTENSION_KEY_BYTES}
                              AND length(normalized_ext)<={MAX_EXTENSION_KEY_BYTES}) AS rankable,
                      toInt64(sum(size)) AS bytes, count() AS files
               {scope} AND is_regular_file GROUP BY suffix,rankable
         )
         SETTINGS max_bytes_before_external_group_by=134217728, max_memory_usage=1073741824,
                  distributed_aggregation_memory_efficient=1, group_by_overflow_mode='throw',
                  read_overflow_mode='throw', read_overflow_mode_leaf='throw', result_overflow_mode='throw',
                  max_temporary_data_on_disk_size_for_query=17179869184"
    );
    client.query(&query).fetch_quorum_one().await
}
