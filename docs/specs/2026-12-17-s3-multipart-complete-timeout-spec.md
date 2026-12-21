# S3 分片合并的响应等待与取消

关联问题见 [GitHub #189](https://github.com/JayTsu-sh/deepsync-rs/issues/189)。

## 问题与范围

NFSv3 迁移大文件到 S3 时，网关可以先返回 HTTP 200，再合并已上传的分片。合并期间响应正文可能静默数十秒。原有 SDK 正文停滞保护和 30 秒操作时限可能提前关闭连接。对象此时可能已发布，单凭 HTTP 200、CLI 退出码或同名对象存在无法确认这次分片合并的结果。

## 行为契约

- S3 backend 为 Direct 和暂存发布的 `CompleteMultipartUpload` 单独配置 300 秒默认操作时限，关闭该请求的响应正文停滞检测。保留连接、首字节和请求上传方向的保护。同桶分片重命名没有取消令牌，保留普通请求的响应停滞保护和 30 秒默认时限，失败后不得删除原键。
- 创建客户端时一次解析超时配置。现有正整数 `S3_OPERATION_TIMEOUT` 继续全局覆盖操作时限，包括 Complete。部署若显式设置了较短的超时，需要相应调整。双进程保留 `scan.operation_timeout_secs` 控制的会话空闲时限，默认 30 秒会先于 44 秒的最终响应中断。双方显式设置 90 秒验证慢合并，不以未增加字节的进度消息延长故障检测。
- SDK 继续读取并解析最终 XML。HTTP 200 中嵌入的 S3 错误仍为失败，即便上传已经消失且旧目标长度、复合 ETag 全部相同。丢失响应时仍按上传状态和目标内容核验，观察到的版本不充当本次创建回执。按 data-mover ADR-0006 C14c，Direct 断连时，若旧对象内容有匹配证据，可满足写入条件。此规则不适用于已解析的错误 XML。禁用 Complete 自动重试，沿用已有的写入证据核验。
- 暂存发布在提交前检查取消。提交在途时取消按结果不确定处理。Direct 分片写入取消后只尝试终止本次持有的上传。取消在途合并后，Abort 和后续清理共用两秒预算。超时保留清理未确认的证据。未确认的结果不能授权删除源或目标。
- 变更仅在 data-mover S3 backend 增加操作配置，并在分片发布路径监视已有取消令牌。等待过程中没有新增互斥锁、轮询、后台任务或整文件缓冲。慢合并期间会继续占用连接和并发槽位，黑洞请求最长等待 300 秒。

## 验收

| 范围 | 判据 | 证据 |
| --- | --- | --- |
| SDK 和并发 | 0、44、70 秒同时完成。普通请求保留原时限。300 秒静默、200 内嵌错误和取消行为有明确结果 | 当前 S3 后端 459 项通过，3 项忽略 |
| CI | CLI Direct、双进程续传分别写入 12 MiB，响应头后静默 44 秒 | 本地两项通过，提交后丢回复也通过 |
| 单机删源 | Direct 和续传各五项，核对 ClickHouse、源与目标 | RustFS 和 Moto 各 10 项通过 |
| Nightly、Release | NFSv3 → RustFS，4 GiB，续传模式，响应头后静默 70 秒 | 本机 UNFS3 单文件列表示例通过，早期 fork 的 Nightly、Release 专项门禁通过 |
| 原网关 | 使用真实 OFS 专用前缀复验接收最终 XML、数据完整性及分片清理 | 待执行 |

CI 另外以单机 ClickHouse 和 12 MiB 文件验收删源，Direct、续传各五项。提交后丢整个响应或仅收到 HTTP 200 和空白就断开，均须核验内容并只记一次传输，代次提交、终态完成、源文件删除。提交前断连且旧目标内容不匹配，或收到内嵌错误（带 Code 与缺 Code 各一项）时须保留源文件与旧目标，代次未提交、终态失败、传输字节为零。各项均通过执行 ID 关联代次和归档报告，在途字节须归零。没有 Kafka 推送变更。

每项慢响应 E2E 要求恰好一次 Complete、最终 XML 送达、源文件保留、目标大小与 SHA-256 一致且无残留上传。测试关闭数据库，验收范围为复制和目标发布。运行入口见 [实验室手册](../../tests/lab/README.md#s3-慢合并)。

data-mover 全量测试初次运行有两项失败，同样复现于基线 `c52c210`。一项是 SELinux 文件系统返回第三个扩展属性，另一项是本地目录遍历超过测试原有的 60 秒期限。相关门禁仍适用。

## 本轮审查

[合并主线后的实测](evidence/2026-12-17-s3-multipart-complete-validation.md#合并主线后的复验)记录 HTTP 200 正文丢失、取消、阻塞清理、删源、计数与门禁状态。SDK 错误分类留在 data-mover 的 S3 协议适配层，Direct 与暂存共用合并结果分类。DeepSync 沿用任务、代次和删源契约。没有新增跨异步等待持有的互斥锁。没有变更分片阈值、并发度或扫描性能门槛。

## 早期 Fork 验证记录

[完整测试结果与逐轮证据](evidence/2026-12-17-s3-multipart-complete-validation.md)记录本机和 fork 的结果。

- [data-mover CI](https://github.com/charkywj/data-mover-rs/actions/runs/49989924866) 在 `4e99d9c` 全绿。上述两项本地基线失败在 GitHub Linux runner 均通过，无需修改断言或测试超时。
- [DeepSync CI](https://github.com/charkywj/deepsync-rs/actions/runs/49998547164) 在 fork `main` 的 `3ce433e` 全绿。该提交通过 fork URL 拉取准确的 data-mover 修复 `184cb32`。该结果对应历史分叉版本。当前依赖从上游仓库锁定到 [data-mover #201](https://github.com/JayTsu-sh/data-mover-rs/pull/201) 的 `252d94d`，合入主线后需核对最终提交。
- [DeepSync Nightly](https://github.com/charkywj/deepsync-rs/actions/runs/49989989534) 的 4 GiB 门禁通过。日志记录一次 Complete、70 秒正文静默、4294967296 字节及 SHA-256 校验。之后的 64 格矩阵因 fork 缺少 CIFS 凭据失败。
- [data-mover Nightly](https://github.com/charkywj/data-mover-rs/actions/runs/49989985970) 的全量 Rust 测试通过。真实 HDFS 连通性检查及清理报 `No route to host`，性能基线步骤未执行。
- [DeepSync Release 首轮](https://github.com/charkywj/deepsync-rs/actions/runs/49993299356) 用全特性 CLI 运行验收，在发送 Complete 前退出。当时单独构建默认特性的 Release CLI 用于运行验收和制品。当前流程先用默认特性验证慢合并，再按主线配置构建全特性制品。
- [DeepSync Release 重跑](https://github.com/charkywj/deepsync-rs/actions/runs/49998547918) 在 `3ce433e` 通过默认 CLI 启动和 NFSv3 → RustFS 4 GiB 门禁，确认一次 Complete、静默 70 秒、目标大小和 SHA-256 一致且无残留上传。之后的 64 格矩阵仍缺 CIFS 凭据。
- [data-mover Release](https://github.com/charkywj/data-mover-rs/actions/runs/49990175404) 的真实 HDFS 步骤和清理同样受连通性阻塞。需要具备相应凭据和网络连通性的 runner 才能完整验收跨协议门禁。

## 历史 Release 性能对比

比较 DeepSync `4ef5571` 与 `cc207db`，分别锁定 data-mover `c52c210` 与 `184cb32`。以 Rust 1.97.1 构建 Release，在同一台 2 核测试机使用回环 MinIO，数据放在 tmpfs。每个正常场景预热后交替运行六组，下表为中位数。CPU 秒为 DeepSync 用户态与系统态时间之和。

| 场景 | 吞吐 MiB/s | CPU 秒 | 峰值 RSS MiB |
| --- | ---: | ---: | ---: |
| 768 MiB 续传 | 120.1 → 118.3（−1.5%） | 3.53 → 3.61（+2.3%） | 119.0 → 121.4（+2.0%） |
| 8 × 96 MiB 并行直写 | 146.2 → 142.0（−2.9%） | 3.38 → 3.44（+1.9%） | 271.5 → 286.6（+5.6%） |

逐组吞吐差值有正有负，RSS 离散度也较高。当前数据可报告开销的量级，尚不足以确定稳定的退化幅度。在 4 GiB、静默 70 秒场景中，修复版耗时 116.6 秒、CPU 20.45 秒、峰值 RSS 138.6 MiB，且收到最终 XML。基线提前断开，虽然退出码为 0 且目标校验成功，却没有收到 XML。两种完成条件的耗时不能作为正常吞吐差值。

[逐轮原始数据](evidence/2026-12-17-s3-multipart-complete-ab.csv)保留预热标记、成功条件及分片清理结果。扫描性能工作流的结论只适用于扫描场景。
