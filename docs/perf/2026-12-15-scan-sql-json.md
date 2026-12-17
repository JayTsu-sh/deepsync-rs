# 全量与增量扫描 SQL 调研　JSON 能否加速 IN

2026-12-15，TerraSync `271d235`，ClickHouse 26.3.62.3。**保留现有全量写入和增量比较。优先验证单次比较能否省掉暂存表的生命周期操作。** 全量主流程没有批量路径匹配，增量大批次已经使用二进制传键和集合子查询。没有证据表明把这些键转成 JSON 能让整轮更快。

后续[六种方案与单条 IN 对照实测](2026-12-15-scan-key-ab.md)补充了请求次数、传键编码、暂存写入和参数上限的证据。

## 采集范围

用与 `271d235` 运行时代码和依赖相同的 `ff68062` B 二进制，摘要见[上轮构建记录](evidence/2026-12-15-checkpoint/build.sha256)。本地源，单机和一分片两副本，作业 `audit`。三目录、九个普通文件、一个软链接，依次全量、无变化增量、增删改各一文件。变化轮报告新增 1、修改 3、删除 1，其中两处为目录变化。另用独立作业库增加 4097 个文件，分别在全量和增量的首次确认后取消、同轮恢复，增量移除这些文件并修改一个保留文件。两种部署均确认删除 4097 条。功能实验将 Blocks 确认间隔设为零，生产默认值未改。

只读入口节点 `system.query_log` 中执行期间匹配实验数据库的初始查询，按开始时间排列，排除 123 条 `AsyncInsertFlush`。共 20 次执行，16 次提交、4 次受控取消，保留 1858 条记录。表中为本次语句数，含 DDL、状态、归档和清理。并发、输入、基线状态及确认次数都会影响数量。未统计各副本内部执行、每条 SQL 成本或传输耗时。此处未做性能 A/B。

| 部署 | 遍历 | 全量 | 无变化增量 | 变化增量 |
| --- | --- | ---: | ---: | ---: |
| 单机 | Unordered | 53 | 62 | 89 |
| 双副本 | Unordered | 57 | 62 | 85 |
| 单机 | Blocks | 90 | 112 | 149 |
| 双副本 | Blocks | 112 | 138 | 164 |

| 中断恢复 | 全量取消 | 全量恢复 | 增量取消 | 增量恢复 |
| --- | ---: | ---: | ---: | ---: |
| 单机 | 41 | 89 | 39 | 141 |
| 双副本 | 49 | 116 | 38 | 172 |

在三目录样本中，CLI 分类一直显示九个普通文件和一个软链接。归档的全量详情用 `scanned_files=10` 合计，增量详情用 `scanned_files=9` 和 `scanned_symlinks=1` 分列。跨场景核对请统一计数口径。

## 各阶段执行的 SQL

无库扫描走[流式输出](../../crates/app/src/scan/stream.rs)，不执行本表的 ClickHouse 持久化流程。下表省略列清单、限定名和条件，不能直接作为操作脚本。

| 阶段 | 单机 | 集群 | 是否值得试 JSON |
| --- | --- | --- | --- |
| 共同启动 | 查 system 表、未清操作、表结构、scan_resume 和 state，按需 CREATE | 另查分布式 DDL、各副本和遗留批次 | 固定枚举和表名很少，保留 |
| 全量观察 | INSERT INTO base_audit … FORMAT RowBinary | INSERT INTO base …，附作业、代次和版本字段 | 没有本批路径 IN |
| 增量传键 | CREATE IF NOT EXISTS、TRUNCATE、INSERT INTO scan_resume_batch_audit | INSERT INTO scan_resume_batch，按 job_id、batch_id 隔离，清理旧分区 | 可试查询附带外部表，先比较 RowBinary |
| 增量比对 | base_audit FINAL，路径范围和复合键 IN 子查询 | base FINAL，加 job_id、is_deleted 和批次限制 | 大集合已走表，保留集合语义 |
| 稀疏复核 | PREWHERE 复合键 IN 列表 | 同样复核，限制任务及有效行 | 适合对照类型化数组和 JSON 参数 |
| 增量记账 | 写事件键表并查重，写 incremental_audit，再更新 base_audit | 写 incremental、base，按作业和 epoch 区分 | 更应检查重复读写与请求次数 |
| 源末判定 | 取旧代、被替换记录、历史决策及候选，必要时分页 | 同一比较逻辑，按任务和代次过滤 | 键已在库中，避免传回应用再转 JSON |
| 删除旧代 | 用 scan_resume_delete_keys_audit 限定旧代 DELETE | 用 scan_resume_keys 限定 INSERT SELECT，写 is_deleted=1 的新版本 | 保留条件和重放边界 |
| 共同确认与恢复 | CREATE 快照、ATTACH PARTITION、写 scan_resume，恢复时从快照还原 | 还需同步副本、操作作业分区 | 与 JSON 传键无关 |
| 共同收尾 | 统计、提交 state_audit、清理临时表、归档 notifications_audit | 统计、提交 state、清理表及批次分区、归档 | 与 JSON 传键无关 |

实现入口见批次分流（实验分支中的 `crates/app/src/scan/persisted/batch.rs`）、[增量写入顺序](../../crates/db/src/scan/mod.rs)、[单机准备](../../crates/db/src/catalogue/scan_resume.rs)、[集群准备](../../crates/db/src/scan/cluster/mod.rs)、[源末判定](../../crates/app/src/scan/persisted.rs)、[快照](../../crates/db/src/scan/checkpoint.rs)和[提交与恢复](../../crates/db/src/scan/commit.rs)。数据库删除旧代记录不涉及删除源文件。

### 两条容易混淆的 SELECT

以下取自单机普通变化增量，保留本次参数与关键子句，缩短投影。先从暂存表获取本批基线，再对初次未命中的路径做独立复核。

```sql
SELECT relative_path, version_id, size, mtime
FROM base_audit FINAL
WHERE relative_path BETWEEN 'd1' AND 'd3/mod'
  AND (relative_path, version_id) IN (
      SELECT (relative_path, version_id) FROM scan_resume_batch_audit
  )
ORDER BY relative_path, version_id
LIMIT 1 BY relative_path, version_id;

SELECT relative_path, version_id, size, mtime
FROM base_audit FINAL
PREWHERE (relative_path, version_id) IN [('d3/added','')]
ORDER BY relative_path, version_id
LIMIT 1 BY relative_path, version_id;
```

- [批次键](../../crates/db/src/scan/rows.rs)包含路径、版本、可空句柄。[单机](../../crates/db/src/catalogue/native.rs)及[双副本](../../crates/db/src/scan/cluster/native.rs)均关闭该写入的列校验，按 [Rust 客户端 0.14.3 文档](https://docs.rs/clickhouse/0.14.3/clickhouse/struct.Client.html#method.with_validation)使用 RowBinary。读取基线后由 [Rust 对齐源顺序](../../crates/db/src/scan/compare/baseline.rs)并判定变化。
- [confirm_paths](../../crates/db/src/scan/compare.rs) 对普通缺失上限 256 个，对需要核验身份的缺失上限 1024 个。按实际转义大小每组最多 16 KiB，最多四组，超限复用批次表。稳定身份还涉及路径版本二元组 IN 和加句柄三元组 NOT IN，不能只比较路径。此分支的全部后端条件未由本地源触发。
- [最终化](../../crates/db/src/scan/compare/final_pages.rs)中的 4096 是候选页边界，试读 4097 条判断是否溢出。与客户端列出多少个 IN 参数无关。
- 在全部记录中按每条语句的主要用途分类，53 条含批次表 IN 子查询，9 条涉及事件键，6 条涉及删除键，6 条涉及其他 IN 子查询，4 条直接绑定本批路径版本列表，73 条为其他 IN，1707 条不含 IN。一条语句可能包含多个集合判断。四条列表均只复核一个新增路径。语句少也可能耗时长，不能用条数推断耗时占比。

## “SQL 用 JSON”可能指什么

1. **用一个 JSON 参数承载列表。** SQL Server 的 EF Core 8 使用 OPENJSON，主要为减少常量文本变化造成的计划缓存问题，微软也记录了部分查询严重退化的情况。[微软变更说明](https://learn.microsoft.com/en-us/ef/core/what-is-new/ef-core-8.0/breaking-changes#possible-query-performance-regressions-around-contains-in-linq-queries)。ClickHouse 可用 [JSONExtract](https://clickhouse.com/docs/sql-reference/functions/json-functions#JSONExtract) 解析成数组，再用 [arrayJoin](https://clickhouse.com/docs/sql-reference/functions/array-join) 展开，仍可用 IN 做集合判断。
2. **把 JSONEachRow 作为外部表随 SELECT 上传。** 可减少独立建表、清空和写键请求，同一方式也支持二进制输入。ClickHouse 对[大集合](https://clickhouse.com/docs/sql-reference/operators/in)建议用表和子查询，对[多次查询复用大量数据](https://clickhouse.com/docs/engines/table-engines/special/external-data)建议预先入库。每次查询重新传表可能抵消节省的往返。
3. **改用 JSON 格式写入。** ClickHouse [官方插入实验](https://clickhouse.com/blog/clickhouse-input-format-matchup-which-is-fastest-most-efficient)在每批一万行、LZ4 条件下报告整份数据 RowBinary 用时 161 秒、JSONEachRow 266 秒。实验测量数据摄取，无法换算本项目 SELECT 比较的速度。
4. **将 IN 改写成 JOIN。** 这是另一个变量。只检查存在性时，先对照 [LEFT SEMI JOIN](https://clickhouse.com/docs/sql-reference/statements/select/join) 的结果，普通 ALL INNER JOIN 会放大重复匹配。

[驱动源码](https://raw.githubusercontent.com/ClickHouse/clickhouse-rs/v0.14.3/src/query.rs)中 `bind` 和 `param` 的传输方式不同。后者经 URL 的 `param_*` 传递，[ClickHouse HTTP 文档](https://clickhouse.com/docs/interfaces/http)列出的 URL 默认上限为 1 MiB。以 `["d0000/f0000000",""]` 为一项，紧凑 JSON 数组 10 万项为 2,200,001 字节，尚未计 URL 转义。大数组不宜直接塞进 URL。具体部署及代理上限需单独核对。

## 本地语义复核

另用五条基线和五个输入键，覆盖同路径多版本、空版本、重复、中文及未命中。下式只展示集合来源，生产查询仍需作用域和代次保护。

```sql
SELECT id FROM baseline
WHERE (relative_path, version_id) IN (
    SELECT arrayJoin(JSONExtract({payload:String}, 'Array(Tuple(String,String))'))
)
ORDER BY id;
```

| 26.3.62.3 输入或写法 | 匹配的基线 id |
| --- | --- |
| 字面量 IN、表子查询、类型化数组、JSON 字符串、JSONEachRow 外部表、RowBinary 外部表 | 六种均为 1、3、5 |
| LEFT SEMI JOIN / ALL INNER JOIN | 1、3、5 / 1、1、3、5 |
| JSONExtract 接收空数组或非法 JSON 文本 | 均无匹配 |
| JSONExtract 接收 `[["a"]]` 或 `[["a",null]]` | 均命中 1，即路径 a 的空版本 |
| JSONEachRow 外部表缺失 version_id 或该字段为 null | 本实验 String 列均命中 1 |

若试用 JSON，必须在查询前验证结构、行数、版本和空值，任何解码失败均应中止。不得用空集合替代失败，也不能把漏传版本视为合法空版本。上述行为来自合成输入，不代表现有扫描发生了误判。

## 验证优先级

[上轮无变化增量](evidence/2026-12-15-checkpoint/stages.csv)中，单机键准备、比较、宽行写入的累计工作时间中位数分别为 141、267、779 毫秒，双副本分别为 574、728、2134 毫秒。键准备含建表或批次清理与上传，比较含查询、读回和 Rust 判定。没有单独测量 IN，阶段时间不可直接相加推算整轮。

1. 对只需一次查询、无需额外身份复核的批次，对照现有暂存表、RowBinary 外部表、JSONEachRow 外部表。保持相同投影、过滤与 IN 子查询。后两组只改变编码，区分传输格式和少一次暂存的收益。先验证 Rust 客户端接入、重试可重发性及集群分发。
2. 对稀疏未命中键，固定输入与 PREWHERE 条件，比较绑定列表、类型化数组、JSONExtract。覆盖 1、16、256 和身份分支 1024 键，包含长路径及转义。核对读取行、字节、索引裁剪、应用 CPU、两端内存、请求数和整轮耗时。
3. 单机、双副本分别核对完整事件集合、重放、取消和断连后状态，保持[故障预算](../external-dependency-failures.md)。在证据充分之前维持现有暂存表和删除授权。若实施，SQL 与传键逻辑留在 db，应用继续负责确认屏障和提交。
