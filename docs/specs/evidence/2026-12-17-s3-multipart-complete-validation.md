# S3 Complete 验证证据

本记录给出实际执行结果。A/B 使用修复前 DeepSync `4ef5571` 和修复后 `cc207db` 的 Release 二进制。后者使用 data-mover `184cb32`。提交号和流水线链接用于区分本机测试、fork 验证及上游 PR 检查。

## 合并主线后的复验

DeepSync 本机复验以主线 `9e7d4a4` 为基线，应用与 `d5f4e89` 相同的 Cargo.toml 和 Cargo.lock 后，用默认特性构建 CLI。锁文件中的 13 个 data-mover 包来自上游 `252d94d`，包含主线 `6b6fdfa` 的受控读取恢复。data-mover PR 后续的 `ae2e6fd` 只修订两个文档。回归脚本见 DeepSync `4564b32`。

### 错误回复与回复丢失

- 在 `1837566` 上预置相同分片的旧目标，丢弃新上传，再回 HTTP 200 内嵌 InternalError，Direct 误报成功。第一轮修复后，省略 Code 的错误 XML 在 `caf2834` 上仍能复现。随后 `1e179ca` 在 200 空正文场景把成功响应解码失败当成了服务拒绝。两版 SDK 都把这些响应包装为 ServiceError，最终按其结构化错误来源区分。
- 锁定 SDK 1.129.0 的 11 项定向回归通过。覆盖即时、44 秒、70 秒、300 秒虚拟等待、普通 GET 和 PUT 响应停滞、重命名保留旧键、缺失成功正文、明确拒绝和丢失回复。S3 后端全套 459 项通过、3 项忽略。SDK 仍负责 XML 解析，测试覆盖空正文、仅空白及取得 ETag 前的截断。若截断发生在 ETag 文本中，SDK 可能已返回该字段，此处没有增加第二套 XML 解析器。
- DeepSync 锁定 SDK 1.144.0。本机真实 CLI 经 Moto 的 Direct 44 秒静默、已提交后丢回复、双进程续传 44 秒静默都只发一次 Complete，12 MiB 目标和源内容校验通过。单独验证双进程两端保持默认 30 秒时，发送端约 31 秒退出，源仍在。双方配置 90 秒后收到最终 XML。所有双进程验证在独立无库环境执行。

### ClickHouse 与删源

在回环网络分别用 RustFS 1.1.0 和 Moto 5.1.17 对接单机 ClickHouse 26.3.81.11，每套执行 Direct、续传各五项。20 项全部通过。每轮都查询 `generations_<job>` 和 `notifications_<job>`，核对执行 ID、代次、提交状态、终态、错误数和字节数，并独立读取源与目标。没有 Kafka 推送路径。临时数据库已清理。

| 故障 | 代次和终态 | 传输字节 | 源、目标 |
| --- | --- | ---: | --- |
| 网关提交后丢整个响应 | 已提交，完成 | 12,582,912 | 删除源，目标内容匹配 |
| 网关提交后仅回 HTTP 200 和空白，关闭连接 | 已提交，完成 | 12,582,912 | 删除源，目标内容匹配 |
| 未提交即断连，旧目标同长但内容不同 | 未提交，失败 | 0 | 保留源和旧目标 |
| 上传消失，旧目标复合 ETag 匹配，200 内嵌 InternalError | 未提交，失败 | 0 | 保留源和旧目标 |
| 同上，Error 省略 Code | 未提交，失败 | 0 | 保留源和旧目标 |

这些任务各发一次 Complete，终态在途字节为零，各自前缀没有遗留上传。应用层定向回归 39 项通过、7 项默认忽略。另用隔离 RustFS 跑通 9 项内容验证和 7 项持久化故障用例。无本轮发布凭据时，quick 和 normal 各读一次固定版本，闪断和超时恢复各读两次。未修改目标旧版本或哨兵。

### 其他实机故障

RustFS 上另跑 12 项真实 CLI 验证，保留源，关闭数据库。Direct、续传各六项，均只尝试一次 Complete。

| 场景 | Direct | 续传 |
| --- | --- | --- |
| 提交后丢响应 | 核验成功 | 核验成功 |
| HTTP 200 内嵌 InvalidPart | 失败，源与旧目标不变 | 同左，保留一个可处置的上传 |
| 未提交断连，旧内容不匹配 | 失败，源与旧目标不变 | 同左 |
| 200 后静默，约 150 ms 发送 SIGINT | 0.24 秒退出 | 0.21 秒退出 |
| 同上，Abort 也静默 | 2.16 秒退出，上传清理未确认 | 2.16 秒退出，上传清理未确认 |
| 显式设置 S3_OPERATION_TIMEOUT=3，响应正文静默 | 3.11 秒失败 | 3.11 秒失败 |

用时从代理接到 Complete 起计。失败和取消场景逐一检查源与已有目标，实验遗留上传按其 ID 单独清理。等待期间没有新增阻塞锁、后台任务或整文件缓冲。延长的等待会让连接、分片清单和并发槽位占用更久。下文 A/B 来自早期版本，没有据此判定当前版本 CPU 或 RSS 不变。

### NFSv3 到 S3 的 4 GiB 复验

本机隔离网络内用 UNFS3 只读导出源文件，经 NFSv3 向 RustFS 1.1.0 执行 `sync --resume --enable-integrity-check`。初次导出因父目录不可穿越，在连接阶段报权限拒绝。改用实验室挂载命名空间内的只读绑定挂载后通过。UNFS3 不支持 READDIRPLUS，本机通过 `--file-list` 指定 payload，未覆盖目录枚举。代理只收到一次 Complete，在 200 后保持静默 70 秒并送达最终 XML。CLI 汇总 1 个文件、0 跳过、0 错误。目标为 4,294,967,296 字节，没有遗留上传。源迁移前后与目标全文 SHA-256 均为 `6f353ad1dfcfe90f483ab7a9f12dacc85dbcf0b25ca6bb5722760b420849685a`。

### 门禁与范围

- data-mover 的架构约束、特性矩阵与严格 Clippy 通过。初次执行 `make ci` 时工作区 2728 项通过、72 项忽略、1 项失败。失败的是 `backend-local` 的 `stale_data_and_replaced_inodes_are_refused` 第 71 行。该后端在本次改动前后无差异。同一测试在早先基线 `9ccdbda` 上 10 次中失败 6 次，本轮独立运行 10 次中失败 3 次。保留原断言，另跑 `make examples e2e-local` 通过。
- [DeepSync 在 d5f4e89 的 CI](https://github.com/JayTsu-sh/deepsync-rs/actions/runs/50727448122) 通过工作区、CLI、无库慢合并、Web、MCP 和实验室脚本检查。ClickHouse 启动探测因连接重置退出，未执行随后的删源测试。已将重试限制在就绪探测，复现首次连接重置、下次成功的情形。迁移命令本身不重试。
- Nightly、Release 的共享锁等待与执行时间分别计时。用本机独占锁验证拿到锁之前不运行、释放后运行且将失败退出码原样返回。未执行本轮完整跨协议矩阵。原 OFS 网关仍待有权访问的环境复验。

## 早期版本本机验证

| 检查 | 结果 |
| --- | --- |
| SDK 回归 | 修复前两个测试失败。修复后等待 44 秒和 70 秒正文、普通 S3 请求原时限、300 秒静默、HTTP 200 内嵌错误、并发和取消用例均通过 |
| data-mover S3 后端 | 452 通过、3 忽略 |
| data-mover 严格 Clippy、架构检查、feature matrix、示例和本地 E2E | 通过 |
| data-mover 全量 Rust | 2707 通过、71 忽略、2 失败。SELinux 扩展属性数量断言和目录遍历 60 秒超时均复现于基线。两项保持原断言并在 GitHub Linux CI 通过 |
| DeepSync 工作区、CLI 和远程进程 E2E | 工作区 864 通过、154 忽略，最终锁定版本的 CLI 和远程进程 E2E 19 通过 |
| DeepSync format、check、Clippy | 通过，Clippy 保留已有警告 |
| 测试脚本 | HDFS 生命周期 60 项通过。单进程矩阵契约首轮 50 项通过，另外 7 项在减少并行构建负载后原时限复跑通过。扫描性能报告脚本 12 项通过 |
| CLI 慢响应 | Moto Direct 12 MiB／44 秒，MinIO 暂存发布 12 MiB／44 秒、Direct 12 MiB／70 秒、暂存发布 4 GiB／70 秒均通过 |

修复前，4 GiB MinIO 对照中目标对象存在、SHA-256 一致、CLI 返回 0，但客户端在最终 XML 到达前断开。修复后，代理记录一次 Complete 且送达最终 XML，源保留、SHA-256 一致且无残留分片。

## Release 性能 A/B

使用同机回环 MinIO、tmpfs 和 Rust 1.97.1。每个正常场景预热后交替运行六组，取中位数。CPU 时间与峰值 RSS 只测量 CLI 进程。

| 场景 | 吞吐 MiB/s | CPU 秒 | 峰值 RSS MiB |
| --- | ---: | ---: | ---: |
| 768 MiB 续传 | 120.1 → 118.3（−1.5%） | 3.53 → 3.61（+2.3%） | 119.0 → 121.4（+2.0%） |
| 8 × 96 MiB 并行直写 | 146.2 → 142.0（−2.9%） | 3.38 → 3.44（+1.9%） | 271.5 → 286.6（+5.6%） |

正常吞吐的逐组相对变化分别为 −6.12% 至 +3.82%、−6.84% 至 +3.97%。单次 4 GiB 慢响应试验中，修复版耗时 116.6 秒，CPU 20.45 秒，峰值 RSS 138.6 MiB。旧版提前断开，两版的 4 GiB 耗时对应不同的完成条件。[逐轮 CSV](2026-12-17-s3-multipart-complete-ab.csv)

## Fork 流水线

| 流水线 | 已验证范围和结果 |
| --- | --- |
| [data-mover CI](https://github.com/charkywj/data-mover-rs/actions/runs/49989924866) | Linux 和 Windows 两项作业均通过，含严格 Clippy、全量测试、HDFS 和本地 ACL 编译／运行契约 |
| [DeepSync 最新 fork main CI](https://github.com/charkywj/deepsync-rs/actions/runs/49998547164) | Rust、Web、MCP、lab-harness 四项全绿，含真实 CLI 经 Moto 的 44 秒慢响应。早一轮 CI 的 Local→Local 权限 E2E 曾超时，重跑及本机非 root 连续 20 次均通过 |
| [DeepSync Nightly](https://github.com/charkywj/deepsync-rs/actions/runs/49989989534) | NFSv3 → RustFS 的 4 GiB／70 秒实机门禁通过。之后的 64 格矩阵因 fork 缺少 CIFS 凭据失败。完整矩阵还需配置 DXN 凭据 |
| [DeepSync Release 首轮](https://github.com/charkywj/deepsync-rs/actions/runs/49993299356) | 全特性 CLI 在运行验收启动时退出。修复流程后保留全特性编译检查，并构建默认特性的 CLI |
| [DeepSync Release 重跑](https://github.com/charkywj/deepsync-rs/actions/runs/49998547918) | 全特性编译、默认 CLI 启动及 NFSv3 → RustFS 的 4 GiB／70 秒实机门禁通过。后续 64 格矩阵同样受 fork 凭据阻塞 |
| [data-mover Nightly](https://github.com/charkywj/data-mover-rs/actions/runs/49989985970) / [Release](https://github.com/charkywj/data-mover-rs/actions/runs/49990175404) | 全量 Rust 测试通过。真实 HDFS 检查和清理报 `No route to host`，Nightly 性能基线步骤未运行 |

Nightly 和 Release 的实机门禁均记录 `verified one Complete, 70s silent body, 4294967296 bytes and SHA-256`。原始 OFS 环境待复验。
