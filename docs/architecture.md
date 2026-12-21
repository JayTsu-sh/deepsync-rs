# DeepSync 领域与代码导航

一个任务可以执行多次。一次执行可能读写持久化代次，也可能只做流式扫描。双进程迁移还要管理两端的协议会话。定位代码时，先区分要改变的是哪一项状态。

[六场景设计与验收方案](specs/2026-12-15-task-safety-and-recovery.md) 汇总扫描、迁移、校验和删除的行为约定与验收条件。

| 状态 | 谁负责 | 关键约束 |
| --- | --- | --- |
| Web 任务定义 | [MigrationTask](../crates/web/src/domain/task.rs) | `apply_edit` 根据端点、路径和扫描配置判断下次启动是否要重置扫描。修改名称时保留原有的重置请求。 |
| 一次执行 | [TaskExecution](../crates/web/src/domain/execution.rs)、[TaskRunner](../crates/web/src/application/task_runner.rs) 和 [app 执行租约](../crates/app/src/job_execution.rs) | Web 按执行身份关联回调和历史，工作线程退出后释放运行槽。app 负责作业执行期间的租约与取消。 |
| 扫描恢复点 | [持久化扫描](../crates/app/src/scan/persisted.rs) 和 [扫描快照](../crates/task-model/src/report/scan.rs) | 恢复位置、已确认事实和累计统计必须对应。恢复时沿用已确认前缀，重放同一段数据时只计一次。 |
| 复制代次 | [代次策略](../crates/task-model/src/migration.rs) 和 [代次持久化](../crates/db/src/catalogue/copy_generation.rs) | db 开启代次时调用 `CopyGenerationPlan::decide`。上一代选择删源时，本轮重新全量。判断需覆盖已开始后失败或取消的代次。 |
| 远端会话 | [Sender](../crates/app/src/migration/remote/connection/sender.rs) 和 [Receiver](../crates/app/src/migration/remote/receiver.rs) | Receiver 的 [TransferLedger](../crates/app/src/migration/remote/receiver/ledger.rs) 记录请求和终态。收到 `TransferDone` 后仍需等请求完成，带编号的重复终态只计一次。[镜像清理](../crates/app/src/migration/remote/receiver/cleanup.rs) 还要求完整范围、成功终态和逐项复核。 |

代次提交结果描述 ClickHouse 中的事实，任务终态还包括必要的收尾。即使代次已经提交，收尾失败仍可能导致任务失败。持久化扫描与复制按提交回执或数据库回查证据报告 `generation_commit_result`，取值为 `committed`、`not_committed` 或 `pending_confirmation`。流式扫描和未确认续扫身份的尝试省略该字段。[任务统计](../crates/app/src/consumer/stats/task.rs) 管理检查点、恢复与对账。回调确认只覆盖对应的交付批次。相关术语见[领域词汇表](../GLOSSARY.md)。

## 开发入口

- 从 [CLI](../crates/cli/src/commands.rs) 或 [Web](../crates/web/src/application/task_runner.rs) 进入 [扫描](../crates/app/src/scan.rs) 和 [迁移](../crates/app/src/migration.rs)。[消费者管理](../crates/app/src/consumer/manager.rs) 负责统计和数据库写入的生命周期。
- 默认构建启用 `basic` 和 `remote`。可选功能及依赖版本以 [Cargo.toml](../Cargo.toml) 为准。检查和编码要求见[开发规范](development.md)与[前端规范](web-development.md)。
- 复现问题前先看[实验室准备](../tests/lab/README.md)和[回归场景](../tests/lab/regression.md)。查阅过去的测量、设计和取舍时使用[历史资料索引](archive/README.md)。

## 从调用入口跟踪业务

`app` 按扫描、迁移、校验和删除组织用例。只有迁移需要选择执行拓扑。一个进程直接操作两个端点走 `migration::local`，包括 S3 到本地、NFS 到 S3。两个进程通过 Sender 和 Receiver 协作走 `migration::remote`，即使两端都是本地磁盘。后端协议由存储适配层处理。

- **扫描**从 [app::scan::scan](../crates/app/src/scan.rs) 进入。[统计适配](../crates/app/src/scan/statistics.rs) 把存储遍历结果转换成任务模型，[消费者](../crates/app/src/consumer/stats/) 汇总事件。[报告模型](../crates/task-model/src/report.rs) 统一进度和执行历史的计数。全量文件数已包含软链接，增量分别保存两类数量，展示时使用 `ProgressDetail::totals`。
- **单进程迁移**从 [app::migration::sync](../crates/app/src/migration.rs) 进入。[LocalMigration](../crates/app/src/migration/local.rs) 管理通知和执行生命周期，[代次编排](../crates/app/src/migration/local/lifecycle.rs) 持有作业租约，选择全量或增量并收尾。
- **双进程迁移**从 [app::migration::remote](../crates/app/src/migration/remote.rs) 的 `send` 和 `serve` 进入。两端均忽略数据库配置，使用本地文件互斥和检查点，发送端直接投递 HTTP 回调。会话决定清单、请求、写入确认和收尾。[transport](../crates/transport/src/) 负责协议协商、消息、编解码与 QUIC 流控。[file_diff](../crates/app/src/migration/remote/file_diff.rs) 在会话内部计算文件块签名、匹配和重建步骤，直接复用传输消息的块签名。
- **校验**由 [integrity_check](../crates/app/src/integrity_check.rs) 独立比较源和目标。迁移期间的发布后校验直接决定该项能否完成，保留在 [file_copy](../crates/app/src/migration/file_copy.rs)。
- **删除**由 [delete_tree](../crates/app/src/deletion.rs) 执行用户明确指定的路径删除，CLI 沿用 `rm`。迁移后删源和旧目标清理由各自策略授权。双进程镜像逐项复核后使用受保护的单项删除，不能借用主动删除的递归授权。
- **Web 任务执行**由 [TaskRunner](../crates/web/src/application/task_runner.rs) 管理并发准入、取消和终态写回。[TaskRun](../crates/web/src/infrastructure/task_adapter.rs) 把任务和端点转换为 CLI 共用的 `ScanRequest` 或 `SyncJobConfig`。一次执行固定一份数据库配置。同步历史在收到本轮代次计划后记录全量或增量，计划尚未确定时留空。启动和终态写回分别在同一 SQLite 事务中更新任务和执行记录。
- **Web 目录分析**由 [Web 仓储](../crates/web/src/infrastructure/analysis_repo.rs) 发起请求并解析结果。[db::scan::analysis](../crates/db/src/scan/analysis.rs) 根据部署方式选择表和任务范围，生成列探测与聚合查询。目录前缀使用绑定参数。

## 六条流程各自确认什么

| 流程 | 完成与统计口径 | 回归时重点核对 |
| --- | --- | --- |
| 全量扫描 | [流式扫描](../crates/app/src/scan/stream.rs) 只交付观察结果。[持久化扫描](../crates/app/src/scan/persisted.rs) 按数据库回执推进恢复点。 | 末批提交后取消，已确认的前缀和累计数仍然一致。 |
| 增量扫描 | 复用持久化管线和恢复逻辑。和上次记录比较后，单列新增、修改、删除和重命名。 | 中断恢复后，重放前缀不重复计数。扫描发现的删除只描述源端变化。 |
| 全量迁移 | 按逻辑条目计数，逐版本确认发布。区分逻辑容量、[在途写入与已发布传输量](../crates/app/src/copy_bytes.rs)，续传扣除复用的字节。 | 多段历史只计一次。仅数据写入、目标版本无法确认和完整就绪必须区分。 |
| 增量迁移 | 先收束扫描与写入，再按代次策略处理旧目标。共享全量迁移的发布、取消判定与收尾。 | 写入阶段失败不能进入目标清理。用户请求且执行层确认的取消才记录为取消。 |
| 独立校验 | [校验汇总](../crates/task-model/src/integrity.rs) 由任务返回，并随终态回调的 `final_stats.integrity` 发送。已校验数包含通过、缺失、不一致和无法验证。 | 跳过项不计入已校验数。修复、部分修复和修复失败都是不一致项的子集。 |
| 主动删除 | [删除会话](../crates/app/src/deletion/progress.rs) 直接消费存储端逐项结果，成功时返回 `DeleteTreeCompletion`。 | 只展示已确认的删除。逐项失败或会话失败都不能报告成功，不能用已遍历数量推算成功数。 |

扫描、迁移和校验由[统计累加器](../crates/app/src/consumer/stats/accumulator.rs)处理事件。[进度快照](../crates/app/src/consumer/stats/projection.rs)供终端和回调读取，[终端汇总](../crates/app/src/consumer/stats/terminal.rs)负责格式化。新增统计时先确定事件和计数边界，再更新展示。删除沿用原生会话的进度和回执。

## 单进程迁移的修改入口

| 业务问题 | 查阅位置 | 需要保持的约束 |
| --- | --- | --- |
| 哪些文件和元数据属于本次任务 | [观察计划](../crates/app/src/migration/plan.rs)、[复制请求](../crates/app/src/migration/execution.rs)、[管线配置](../crates/app/src/migration/local/pipeline.rs) | 全量和增量共用过滤时间、元数据范围、并发和扫描配置的生成逻辑。扫描类型和消费者任务类型按同一种迁移模式配对。 HDFS 目标根目录受适配器保护，属性复制从其子项开始。 |
| 本轮如何执行 | [全量](../crates/app/src/migration/local/full.rs)、[增量](../crates/app/src/migration/local/incremental.rs)、[本地存储连接](../crates/app/src/migration/local/storage.rs) | 全量协调本地工作队列和早期清理。无数据库、保留源且满足条件的目录任务走[受控分派](../crates/app/src/migration/local/sender/controlled.rs)。增量先收束扫描与写入阶段，再处理目标删除或重命名。 |
| 旧目标可以移动或删除吗 | [代次策略](../crates/task-model/src/migration.rs)、[源端缺失确认](../crates/app/src/migration/target_absence.rs)、[目标处理](../crates/app/src/migration/local/target_reconciliation.rs) | `target_preservation` 解释整段保留策略。即使允许清理目标，仍要逐项确认源端缺失。父目录移动成功后，才能跳过随之移动的子项。 |
| 移动后文件也发生了变化 | [EntryCopy](../crates/app/src/migration/entry.rs)、[本地写入](../crates/app/src/migration/file_copy/local.rs) | 仅属性变化不重传数据。内容变化共用作业写入和 HDFS 提交回调。旧路径缺失时从当前源复制，避免把未知内容当成已移动的内容。 |
| 一个历史版本失败后还能否继续 | [历史分段与顺序](../crates/app/src/migration/history.rs)、[逐版本发布](../crates/app/src/migration/file_copy/versions.rs)、[失败分类](../crates/app/src/migration/file_copy/version_failure.rs) | 元数据失败允许后续数据继续。数据失败阻断后续版本，报告实际阻断原因。仅数据已发布和完整就绪分别记录。 |
| 何时允许删源 | [早期清理](../crates/app/src/migration/source_cleanup/ready_window.rs)、[剩余清理](../crates/app/src/migration/source_cleanup.rs)、[单项检查](../crates/app/src/migration/source_cleanup/removal.rs) | 普通文件逐项清理的证明只覆盖无历史的普通文件。有界窗口按路径与源身份匹配。剩余项在[目标元数据与目录提交](../crates/app/src/migration/completion.rs)后处理，增量跳过项仍按所选策略校验。 |

本地迁移与远端会话共用[块大小与限速配置](../crates/app/src/migration/settings.rs)。本地 sender 和 receiver 的工作队列位于 `migration::local`，远端协议入口位于 `migration::remote`。[实验室脚本](../tests/lab/rust_cases.py)通过测试函数名解析唯一的完整模块路径，再精确执行。测试环境要求见[实验室说明](../tests/lab/README.md)。

## 为什么保留这些 crate

[workspace](../Cargo.toml) 的边界按依赖和业务规则划分。CLI 和 Web 都依赖 app 的任务入口。task-model 保存跨入口复用的事实、纯决策和报告，独立于运行时、HTTP 和数据库。Web 专有的编辑规则留在 Web 领域层。app 通过 db 持久化任务事实，通过 data-mover 访问存储。licensing 管理许可，utils 提供配置等公共设施。

单进程和双进程迁移共享存储上下文、文件操作、错误和取消机制，因此会话放在 app 内部，只有启用 `remote` 时才提供网络入口。把会话单列为 crate 会迫使 app 公开这些内部协作细节。单进程的编排、文件发布与源端清理都由 migration 管理。

更改边界后按[开发规范](development.md)选择验证范围。涉及外部存储、ClickHouse 和通知时，同时核对[故障约束](external-dependency-failures.md)。双进程测试需串行运行，命令见 [CI](../.github/workflows/ci.yml)。

## 扫描恢复和资源边界

扫描依据 ClickHouse 中的代次、阶段和检查点区分全量、增量和续扫。作业目录用于互斥和本地输出，不能证明全量基线已完成。普通扫描使用 Unordered，计划续扫的首次扫描和续扫使用 Blocks。检查点只推进到已确认写入的完整目录或目录块。恢复时避免重复累计已确认的统计和回调。

共享不可变的 `ObservedEntry`，逐版本事件只传索引。SQL 和传输层需要独立字节时再分批编码。热路径使用有界队列提供背压，批量写入数据库，避免在异步执行线程直接运行密集计算。

扫描识别故障后的恢复预算与单次请求超时分开计算。恢复失败时保留原始错误类型，区分内部停止与用户取消。具体规则见[外部依赖故障约束](external-dependency-failures.md)。扫描性能的比较口径和证据见[性能基线](perf/scan-performance-baseline.md)。
