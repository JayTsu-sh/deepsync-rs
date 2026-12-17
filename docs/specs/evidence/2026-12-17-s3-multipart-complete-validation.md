# S3 Complete 验证证据

本记录给出实际执行结果。A/B 使用修复前 DeepSync `4ef5571` 和修复后 `cc207db` 的 Release 二进制。后者使用 data-mover `184cb32`。提交号和流水线链接用于区分本机测试、fork 验证及上游 PR 检查。

## 本机验证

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
