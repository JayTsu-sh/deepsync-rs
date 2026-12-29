# Nightly 故障验收

由 .github/workflows/nightly.yml 在专用 deepsync-isolated-lab runner 上串行运行 nightly.py。需要预装 Rust 和带外控制器。本地 QUIC 分区使用 unshare 创建独立用户、PID 和网络命名空间，要求 runner 支持非特权用户命名空间并安装 ip 与 tc。仅在私有 lo 上操作，核实丢包计数，禁止回退到宿主网络。禁止把共享 VM 104 或共享集群绑定到该 runner。历史工作区副本只用于查阅旧证据。

清单共 360 个编号，含 48 个正常用例、311 个故障用例、1 个元用例。3 个使用本地引擎，其余 357 个走隔离驱动。coverage.py 只统计 manifest 设计，执行状态看本次 CI 日志和 verdict。缺失驱动返回非零。未部署驱动前不可宣称具备集群验收能力。

## Nightly 手动选择

在 workflow_dispatch 中选择 suite。默认 all 和定时触发保留全套流程。smb-lisa 只向 deepsync-isolated-lab 调度新增 156 项。两种预检均在 deepsync-isolated-lab runner 校验这批编号、结构、三种夹具及本机驱动可执行性，不调用驱动，不执行 E2E。缺少驱动时退出码为 2。预检与正式执行使用相同的 runner 标签。

## 项目 Nightly 覆盖索引

运行 `python3 inventory.py > inventory.csv` 汇总现有作业和故障清单。套件汇总行不参与用例计数。索引列出测试入口，运行状态须查询对应作业。详见[覆盖取舍](../../../docs/specs/2026-12-24-fault-injection-test-design.md#82-多协议矩阵)。

## 多协议扩展

[protocol-lisa.json](manifest/protocol-lisa.json) 按 [protocol_cases.py](protocol_cases.py) 展开为 195 条新增用例。按阶段和故障类型检查每个源、目标是否已覆盖，复用原 156 条中的节点角色矩阵及 scan-extensions 的本地扫描。扫描按源端计数，路径中的 local 仅占位。迁移按源、目标有序对计数，同类型两端也要使用独立根目录或前缀。

| 手动选择 | 范围 |
| --- | --- |
| protocol-lisa | 只运行本次新增的 102 条扫描和 93 条迁移 |
| guest-lisa | 来宾机执行的 48 条本地和 NFS 扫描、15 条迁移故障用例 |
| storage-lisa | 在 LiSA 执行节点使用独立存储配置的 48 条断电用例 |
| network-lisa | 独立执行机执行的 48 条涉及 S3、DXN 或 HDFS 的断网用例 |
| protocol-lisa-preflight | 只核对扩展清单、夹具及本机驱动，不注入故障 |
| smb-lisa | 原有 156 条，编号和数据集不变 |
| all 或定时触发 | 上述两组和原有 9 条 |

全套及协议扩展按清单顺序交错拆为 6 个串行批次。用 `--shard 0/6` 可复现第一个批次。单批失败会停止后续批次，未执行的编号不可计作通过。批次各自上传结果。单个隔离环境能否在每晚窗口完成全套仍需实测，禁止为缩短时长在同一集群并发注入。

扩展用例按 stage.profiles 配置源端和目标端。驱动从真实连接独立记录 observed_profiles，按 source 和 target 核对，扫描只有 source。NFS 版本与 S3 Standard、DXN 必须区分。仅实际包含 CIFS 的路径提交 client=smb-rs 和对应端的 smb_sessions。纯本地路径的断网场景针对 LiSA 网络与依赖，保留对照探针，不能伪造源存储错误。

扩展全量与续扫使用 D1，增量使用 D1+D2。续迁使用 D3+D7，D7 为确定性 96 MiB 文件 transfer/large.bin。文件目标观察至少 64 MiB 持久前缀；S3 观察持久化分片检查点（至少 5 MiB、未传完），提交 multipart_checkpoint_persisted=true 及针对本轮前缀的独立残留查询 remaining_uploads=[]。驱动不支持对应端点或缺失证据时须报告阻塞或失败。

## 逐项运行记录

Nightly 通过 FI_SUITE_REPORT 指定本次运行独占的 JSON 文件。Nightly 同时设置 FI_SUITE_RUN_ID 和 FI_SUITE_COMMIT。逐条记录运行编号 run_id 和测试提交 tested_commit，控制机归档时也应提供数字运行编号及对应的 40 位小写提交散列。执行前记录所有已选编号，逐例原子更新 not_run、running、passed、blocked 或 failed。中断留下的 running 和 not_run 均不算通过。CI 只上传编号、状态、计数、时间和提交标志等白名单字段。原始 HTTP、CH、恢复记录及驱动输出保留在隔离环境，不上传共享路径、账号或连接串。

## 查询和运行

在 tests/lab/fault-injection 目录运行以下命令。

```bash
python3 run-fault-case.py --list --keywords phase=scan.incremental,dataset=D6
python3 run-fault-case.py --describe --case FI_PWR-ISYNC_CIFS_LOC-0010
python3 run-fault-case.py --dry-run --case FI_NET-CSCAN_CIFS-0002
python3 run-fault-case.py --run --case FT_STD-FSCAN_CIFS-0001
python3 run-fault-case.py --describe --case FI_NET-ISCAN_HDFS-0101
python3 run-fault-case.py --describe --case FI_PWR-CSYNC_NFS41_NFS3-0110
python3 nightly.py --suite protocol-lisa-preflight
python3 coverage.py --json
python3 -m unittest discover
```

[smb-lisa.json](manifest/smb-lisa.json) 保存全部 156 个独立用例。修改 [smb_cases.py](smb_cases.py) 后运行 `python3 smb_cases.py` 并提交两者。编号由阶段、协议和显式序号决定。加载时检查生成结果是否一致，发现字段遗漏、编号漂移或重复即拒绝运行。单例与 nightly.py 共用清单、执行路径和验收逻辑。隔离驱动读 runner 环境配置，CLI 的 --var 仅适用于本地引擎。

## 隔离驱动协议

runner 预置 LISA_FI_DRIVER 可执行文件路径。调用 DRIVER prepare|run|restore WORKDIR，标准输入为同一 JSON 用例，标准输出仅允许 JSON。prepare 只检查目标隔离、独立控制通道和预置自动恢复，返回 isolated=true、watchdog_armed=true。run 执行测试并采集证据。restore 幂等撤销故障、启动全部节点、检查服务及副本健康，返回 healthy=true。控制器必须在 job 取消、主机退出时独立恢复。禁止在输出中包含凭据。所有用例定义通过 manifest 字段传入，驱动按 steps/checks 执行，返回 id、按 verify 命名的 checks 和 multipart 实际命中次数及残留上传列表。

原 9 条清单中委托外部驱动的 6 条故障用例须返回实际命中次数 `hits`、最终退出码 `exit_code` 及 `exits`。其中 `exits` 以每个 expect-exit 对应的 spawn 名称为键，值为实测整数退出码，覆盖基线、故障及恢复。D5 另报实际 `size_mib`、`part_mib` 和 `CompleteMultipartUpload_503`。缺项、未命中或各轮结果与清单不符均失败。

原始单进程扫描和迁移有四条清单要求 HTTP 证据。调度器为每个标注 `capture_callback` 的 spawn 分配独立回环端口，写入该步骤的 `env.LAB_SINGLE_CALLBACK_PORT`，并将检查项的 `callback_capture` 指向合并记录。外驱须逐步传递 env，使用本次带 `lab-fault-injection` 的 CLI，并确保子进程可访问调度器的回环接收端和检查项指定的文件。跨主机或独立网络命名空间需要控制端提供相应转发。原始 POST 还按步骤分别保存。验收直接读接收记录，逐轮比对作业、尝试、退出码、错误计数和无明细最终汇总，驱动返回的 checks 不能替代实收记录。双进程仍单独使用 `LAB_REMOTE_CALLBACK_PORT`。

单进程外驱须按步骤名提供 ch_attempts，每个值来自独立 CH 查询，包含 job_id、round_id、attempt_id、generation_commit_result、task_error_count、error_count 和 events（原始诊断列表）。这些用例在发布前注入故障，预期失败轮的 HTTP 各批终报与 CH 提交结果均须为 not_committed，成功轮均为 committed。提供 interruption 的续扫要求两次尝试的 round_id 均为 job_id:epoch，epoch 来自中断快照。fault_observation 由注入端记录同一组身份和去重的受影响 paths。仅任务级断电或目标端故障可另记 task_error=true，必须有对应无路径诊断。永久 NFS RPC 错误必须逐路径核对。仅有任务级 ConnectionLost 时仍判失败，保存实际回调，不将任务错误换算为条目错误。成功轮不得有错误，保留和跳过事件按产品语义核对。按序号比较任务错误数、条目错误数及累计保留数，完全相同的重投只计算一次，终报各批计数须一致。

### NFSv3 增量故障

两个 RPC 编号各自执行 reset 和 delay，共用工作预算。两次独立准备、采集和恢复，前一轮失败即停止该编号，恢复未确认还会停止套件。可用 `--keywords fault_mode=delay` 或 `--keywords fault_mode=reset` 单独选取。延迟模式只影响一个请求，保持原任务直至成功，禁止健康重跑替代。两轮的私有回执分别存放在 reset、delay 目录下，套件报告只输出白名单字段。

扫描源使用 LAB_NFS3_SCAN_SOURCE，扫描匹配 READDIRPLUS（过程 17），迁移匹配 READ（过程 6）。外驱须使用隔离的 NFSv3 代理，在动作执行前按 nfs_rpc.matches 核对过程号。rpc_hits 按实际命中逐条记录 header（仅 RPC CALL 前 24 字节的 48 位十六进制，不含认证与业务参数）、path（扫描为相对目录，迁移为 D2 变更文件）和 effect（reset 或 delay）。delay 另报正整数 base_us 和实测 delayed_us，后者至少为前者两倍。不可使用旧版只识别 setattr/remove 的标签推断命中。代理和实际故障动作由 LISA_FI_DRIVER 提供。

## 数据集和驱动返回值

D1 和 D3 命令行构建器在输出目录上串行发布。已有非空 source 必须有匹配的确定性清单，含未知文件或符号链接时拒绝构建，--force 只修复已登记的内容。标准 S3 和 DXN 都需要可确认从未启用版本化的桶，写入前以及清理前后都检查版本状态。开租回执缺失或身份不明时停止套件并保留失败裁决，需由控制端核查可能已创建的会话，不能直接再开一次。

```bash
python3 -m fixtures.smb_tree build --dir /tmp/fi-example/dataset --datasets D1 D2 D6
python3 -m fixtures.smb_tree verify --dir /tmp/fi-example/dataset --datasets D1 D2 D6
```

两组矩阵及原有 D2 用例自动在 WORKDIR/dataset 下生成 baseline 和 manifest.json。D2 另有 after 及 changes，驱动先提交 baseline，按 changes 在原源树上变更，再对照 after。D6 与基础树合并。请求中的 dataset_sha256 为清单摘要，驱动独立校验已部署内容后返回该摘要。工作目录随运行结束删除，证据目录保留 dataset.json。

新增用例的 steps 和 checks 使用 kind=driver。按 steps 顺序执行，prepare/run/restore 共享 manifest，run 返回 id、case（原样的 manifest.scenario）、exit_code（恢复后的最终退出码）、dataset_sha256、observed_paths（独立客户端枚举的最终相对路径，含目录）及下文证据。迁移 source_hashes、target_hashes 为相对路径到 SHA-256 的映射。迁移使用 delete_target=false，D2 目标必须保留删除和重命名前的旧路径及原始内容。引擎用 baseline 叠加 after 校验目标，拒绝其他多余文件。缺少驱动时单例退出码为 2，查看 evidence/<run-id>/<case-id>/verdict.json。

## 新矩阵的执行约定

- 每个实际 SMB 端点均须提交 smb_sessions，以 source 或 target 为键，双端须同时提供。每项从协商和会话观测提取 dialect（2.0.2、2.1、3.0、3.0.2 或 3.1.1）、signing_required（策略是否要求签名）和 signed（会话是否启用签名）。禁止用配置值代替实测协商结果。
- callback 和 ch_report 分别从 HTTP 与归档提取 execution、errors、task_error_count、error_count。每条错误按 category 标为 task 或 entry，分别核对任务累计数与条目累计数。expected_errors 使用同样的分类。
- 涉及 SMB 的阶段都使用产品内置 smb-rs，记录实际 backend，禁止内核挂载替代。原 SMB 专项的源树包含空文件、空目录、中文、空格、深目录、大文件。迁移增加 SMB 目标及双端组合。增量必须先提交基线，再增删改名、同尺寸覆写。续跑先中断形成非零 checkpoint，随后对恢复轮注入。
- 普通场景不注入。业务网和管理网分别隔离，保留另一路探针和带外通道。单节点逐台覆盖启动前下电、执行节点中途下电、非执行节点中途下电，核对实际角色。整集群须同时离线，再恢复至健康后复跑。启动前下电用例必须记录降级启动轮的 degraded_execution 和 degraded_exit_code。该轮须退出成功，execution、callback 和 CH 终报须对应同一轮。恢复后重跑只用于排查，不能覆盖降级启动失败。硬断电以带外电源状态为准。进程突然消失时由外部观察者取证，不要求死进程发送回调。
- SMB 故障由服务端测试共享或隔离代理制造。临时断连恢复不计错，永久权限、共享、配额、发布失败按指定路径和原因计错。共享不可用须为单个任务级错误。来宾先比对 HTTP 和 CH 原始诊断，再将该任务的空路径表示为共享根 `.`。条目错误仍须有实际路径。永久故障的 fault_round 独立提供 execution、exit_code、committed、callback 和 ch_report。迁移还需提供 generation 与 phase，重试前核对对应 ClickHouse 代次为 failed、状态未提交。rounds 按代次记录全部执行，含中断和失败。扫描在重试前保存 fault_round.snapshot 和 round_id。失败轮对照 expected_errors，恢复轮须用不同的执行身份且两类错误均为零。
- run 返回字段以 nightly.verify 为准。expected_errors 来自注入计划与独立观察，按执行 ID 和批次去掉重投，callback 来自 HTTP 捕获，ch_report 和 ch_rows 独立查询 CH，expected_rows 由数据集独立生成活动路径集合。驱动另查 CH 活动状态和代次，增量扫描和迁移都在 rounds 记录基线和变更轮的 generation、source_versions 和 ch_versions。扫描两轮分别保存 epoch 和不同的 attempt。after 的 attempt 和 HTTP/CH 终报 execution 一致，round_id 为 scan_result:<epoch>。after.events 保存从本作业本轮 incremental FINAL 取得的 epoch、relative_path、operation_type、comment。按 D2 逐项对账，改名可以是带原路径的 rename 或一删一增，身份变化的替换可以是同路径的一删一增，目录元数据变化单独核对。迁移在 after 轮的 changed_sequences 记录新增及变更文件的路径与 copy_sequence，代次须晚于基线且与该次执行匹配，允许复用失败轮已确认的新版本。对清单中同名、同尺寸且散列改变的文件，对比源端修改时间与 CH modified_unix_nanos，按整秒对齐。为覆盖仅有秒精度的对象存储，增量扫描和迁移在写入 D2 前等待 1.01 秒，两轮时间相同则不予通过。源目标散列由独立客户端读取。禁用从实际结果反推期望。双进程本地测试不接 CH。

## 真实任务入口

使用 `cargo test --locked -p app --features lab-fault-injection --test scan_resume --test copy_generation_result --no-run` 构建真实任务回调入口。调试版集成测试进程设置 `RUST_MIN_STACK=8388608`，避免增量轮的大型 future 耗尽测试线程栈。

Nightly 从本次 checkout 构建两个测试入口，校验精确测试名，通过 LAB_SCAN_CALLBACK_DRIVER 和 LAB_COPY_RESULT_CALLBACK_DRIVER 向隔离驱动传递路径。驱动启动测试进程时应继承 RUST_MIN_STACK。扫描入口为 scan_generation_callback_entrypoint，仅续扫轮设置 LAB_SCAN_CALLBACK_RESUME。迁移入口为 copy_generation_callback_entrypoint，按 start.transfer_mode 显式选择传输方式。checkpoint 设置 LAB_COPY_RESULT_RESUME=1，direct 应移除此变量。增量基线使用和 start 相同的配置。CIFS 续迁需在专属临时目录预检 READ_CONTROL、WRITE_DAC 以及受保护 DACL 写入和读回一致性，不能保持时报告环境不支持。CIFS、NFS 和 HDFS 目标在本矩阵中统一使用 Checkpoint。是否执行增量由同一作业是否存在已提交基线决定。只有断点续迁用例要求先形成中断证据。使用每个用例独占的 ClickHouse 数据库和工作目录，禁止跨用例混用固定作业 ID。

## 恢复证据与超时

续扫首次中断后返回 interrupted_snapshot。断电重启前返回 restart_snapshot。分步驱动分别通过 checkpoint.snapshot 和 snapshot 步骤提供。每份快照需记录 epoch、checkpoint、durable_rows、generation_before、generation_at_snapshot、delete_detection_started。首次全量无已提交代次时，须明确提供 confirmed_absent_before 和 confirmed_absent_at_snapshot。未完成轮次须处于运行阶段，已发布代次与基线一致，且该轮没有删除记录。独立验收核对恢复轮的 epoch，无序扫描须重启新轮，续扫须沿用原轮。

驱动使用同一观察者的单调时钟，时间字段单位为毫秒。单进程扫描和迁移故障均记录 injected_ms、detected_ms、recovered_or_stopped_ms，三者非负且单调。识别耗时按 detect 验收，原始集群启动前断电清单使用 node_stop。迁移记录识别后的恢复或退出耗时，不套用扫描的 3 秒上限。执行节点断电、整集群断电及 FI_PWR-FSCAN 返回 job_id、execution、resume_ms 和 interruption 对象。对象中 job_id 与恢复轮相同，execution 必须不同，记录 progress、exit_observed、exit_ms、snapshot_ms。扫描另存 epoch、delete_detection_started、generation_before、generation_at_snapshot、checkpoint、durable_rows。整集群离线时由外部记录退出，服务恢复后、任务重启前采集快照。S3 驱动返回 run_prefix、list_operation、upload_pages（逐页保留 Prefix、Uploads、IsTruncated、请求及下一页的 KeyMarker 和 UploadIdMarker，空列表显式写 []），必须遍历本轮前缀所有 ListMultipartUploads 页。

双进程使用 cargo build --locked --features lab-fault-injection --bin deepsync。runner 临时监听回环地址，仅向 Sender 设置 LAB_REMOTE_CALLBACK_PORT，实收请求保存为 callback.jsonl。普通构建不读取该变量。缺失恢复终报时验收失败。

## 证据完整性

本地故障清理与远端 restore 使用同一停跑规则。清理钩子缺失、失败、超时或阻塞时，单案和汇总都写入 failed 和 restore_unconfirmed。同一分片后续用例保留 not_run。普通业务失败且清理成功时仍可执行下一条。

扫描故障按每条清单的 detect 和 scan_recovery_window 分别验收，时间戳为同一观察者的非负单调毫秒。断网扫描只接受 source 或 clickhouse。断电计时从控制器发出请求到带外确认离线，再到观察到执行退出或降级读写探针成功，不计机器启动时长。SMB 会话重置由服务端记录重启请求、原会话消失和首次观察到新连接。永久 SMB 故障记录来宾发出注入请求、首次收到该尝试的错误回调及进程停止。这些观察时间包含采样和通信延迟，不能当作客户端内部耗时。

成功轮和失败轮都核对 HTTP 各批次和 CH 原始诊断、终报。相同投递去重，冲突、遗漏或末批不完整均失败。target_preserved 和 copy_skipped 按产品定义单独核验，不能把合法的保留或跳过事件当作错误。HDFS 观察程序须支持 mtime，控制器及 SMB 服务端脚本须与上述时间字段配套更新。


- 扫描及迁移故障 manifest 都必须给出注入、识别和恢复或停止时间。恢复前后的 execution 均为非空字符串。首次扫描确实没有代次时，只有两次独立查询都确认不存在，才允许两个代次字段为 null，同时提供 confirmed_absent_before 和 confirmed_absent_at_snapshot 为 true。查询失败不能声明不存在。
- LiSA 电源场景由带外观察者记录 power_windows，每个受影响节点提供 node、off_ms、on_ms。三节点断电区间必须有共同交集，全部上电后才能复跑。单节点提供 executor_node、probe_ms 和 degraded_write_ok，启动前关机另给 task_started_ms。原始 FI_PWR-FSYNC_NFS3_LOC-0001 的 run-sync 也须提交降级轮的 execution、degraded_execution、degraded_exit_code、callback 和 ch_report，按同轮零错误核对。写入探针和降级启动须落在下电区间。restore 按实际副本检查结果返回 healthy_replica_nodes，要求覆盖 0、1、2。
- ListMultipartUploads 不设 Delimiter，保留原始 CommonPrefixes，出现未展开分组即失败。HTTP 回调按作业、轮次、尝试和序号核验，同序号仅接受完全一致的重投，最后一批必须交付完整终报。

## 正常扫描与迁移的独立执行

[nfs_scan_driver.py](nfs_scan_driver.py) 支持 NFSv3、v4.0、v4.1 全量扫描、增量扫描、断点续扫及 NFSv3 → NFSv4.1 全量迁移、增量迁移、断点续迁。按编号单独运行。Nightly 的 nfs-lisa、object-lisa、hdfs-lisa 分别选择 12、15、9 条互斥的正常用例。后两组通过独立 S3 客户端和 lab_hdfs_tree 校验数据，包含 S3 Standard、DXN 以及 HDFS 跨协议迁移。所有分组都要求 FI_LEASE_SOCKET。断电和断网用例仍需要单独的 LISA_FI_DRIVER。

执行机需要可用的 systemd 用户服务、独立挂载和限时 ClickHouse 测试会话。控制端每条用例创建一个空库和同名临时账号，在本机回环地址 29123 提供到 LiSA ClickHouse 的受保护转发。会话文件仅允许执行账号读取，首行是 fi8_ 开头加 12 位十六进制的随机库名，第二行是 48 位十六进制随机口令。使用独占测试库，不传入集群管理员凭据。执行结束由控制端删除测试库与临时账号，并移除会话。执行机的清理定时器只负责本次 NFS 目录。

按真实挂载配置 FI_NFS_ROOT，FI_CH_SESSION 指向会话文件，LAB_SCAN_CALLBACK_DRIVER 指向本轮编译的 scan_resume 测试二进制。迁移还需 FI_NFS_TARGET 指向独立目标挂载，LAB_COPY_RESULT_CALLBACK_DRIVER 指向 copy_generation_result 测试二进制。示例命令在本目录运行。

```bash
LISA_FI_DRIVER="$PWD/nfs_scan_driver.py" python3 run-fault-case.py --run --case FT_STD-ISCAN_NFS41-0101
```

驱动通过独立内核挂载部署及复核数据，产品使用 nfs:// 地址。每轮核对 HTTP 终报与同一 attempt 的 CH 归档、两类错误数、基线文件大小、目录和文件清单、状态代次及扫描游标。增量轮另检查代次切换。最终快照无法证明中途从未短暂发布或删除，故障时序仍需独立观察。

续扫首次中断和需要观测故障窗口的执行才设置实验室检查点间隔与暂停钩子。确认 CH 有非空游标后终止该测试进程，恢复轮必须保持原 event_time。续迁在独立目标观察挂载设置 lookupcache=none,actimeo=0，避免负缓存遮蔽短时指针。续迁依赖 b3sum，先校验目标端 DMDPTR02 指针、校验和与持久前缀，再检查最终散列及残留文件。恢复轮传输量作为观测值记录，允许后端整文件重传。增量迁移按当前代次核对活动路径，删除及改名的旧路径须具备 absent/preserved 事件和保留的目标字节。同一执行的多个终报按序号逐一比对，重复投递内容须一致。

### 受控故障执行

手动指定子集时，使用 guest-lisa、storage-lisa 或 network-lisa，case_ids 填入用逗号分隔的清单编号。不得跨组或重复。定时任务不传 case_ids。三组共覆盖 78 条断网和 81 条断电计划。storage-lisa 先检查实际执行节点的专用配置，缺少配置时返回 blocked，不创建会话、不触发断电。只读预检只检查执行入口和清单，无法证明存储配置有效。清单覆盖和实机结果分别统计。

控制机独立保存批准的提交、运行包及用例白名单。切换版本前核对工作流提交与运行包来源。仅允许指定 Nightly 工作流的自托管任务通过 Actions OIDC 提交单个编号。同一运行尝试不能重复提交同一编号。执行机不得指定宿主机、设备、命令或电源操作。故障窗口由带外控制端和独立回滚定时器管理。恢复未确认时停止执行。

来宾机执行时，控制端部署测试进程，用内核挂载独立核对 NFS 结果。独立执行机执行时，存储访问保留在 runner，ClickHouse 链路分别经过业务网或管理网。两种模式都要观测到目标链路不可用、另一条链路可用、任务实际检测到故障，并核对恢复后的 HTTP 终报、CH 归档和数据集。该断网证据针对所选 ClickHouse 依赖，不证明源端和目标端也发生断连。

HDFS 断电场景使用专用 Kerberos 主体 `deepsync-fi-lisa@HDFS.INTERNAL` 和私有根目录 `/tmp/terrasync-nightly/deepsync-fi-lisa`。执行机原有主体只使用自己的目录。测试辅助程序逐对验证主体和目录，不允许交换。来宾机必须通过独立的建目录、写入、回读、删除检查，才可认定数据链路就绪。按租约创建测试树，恢复和清理使用原租约。不要把 keytab、票据缓存或转发私钥放入工作流制品。

### LiSA 执行节点兼容性

在 x86_64 隔离 runner 上构建上述两个测试入口后，运行 `./pack-executor.sh > "$RUNNER_TEMP/executor.tar"`。包中仅有两个测试入口、动态加载器和所需的三个运行库。只在受信任的专用测试节点临时目录内使用。以非特权账号执行 `./ld-linux-x86-64.so.2 --library-path . ./scan --ignored --exact scan_generation_callback_entrypoint --list`，迁移入口用 copy 和 copy_generation_callback_entrypoint。此步骤仅验证可加载性。实际断电需另行采集任务位置、进度、故障窗口、降级写入、重跑和副本恢复证据。禁止对共享集群执行。

### LiSA 分步驱动

针对 protocol-lisa 的 159 条故障计划，LISA_FI_DRIVER 可在 prepare 返回 `protocol=lisa-steps-v1`、`isolated=true` 和 `watchdog_armed=true`。旧驱动仍按 prepare、run、restore 执行。分步驱动的每个动作都使用原来的工作目录和标准输入，每次响应必须带 case_id 和 action。各步骤共用一次运行预算。控制端独立保存窗口凭证，禁止将口令、窗口凭证或原始连接串放入响应。

1. placement 返回实际执行节点。网络用例另由 network-baseline 确认两网连通、实际依赖与承载链路。增量任务先 baseline、delta，断点任务先 checkpoint。
   续迁 checkpoint 回执必须在启动或注入前提供 exit_observed=true、durable（字节数）和 checkpoint_file，S3 另须 multipart_checkpoint_persisted=true。按清单核对文件、最低字节数和 96 MiB 上界，收集结果不得覆盖此前的检查点。暂态恢复和重试成功轮的 HTTP、CH 均应零错误，永久错误只在独立失败轮对账。
2. 启动前断电先 inject 再 start，其他场景先 start、progress，再 inject。单节点必须 degraded-write，启动前断电还必须 degraded-finish。网络用例要求 detect 同时给出另一路可用证据。
3. 执行节点或整集群下电后先确认 exit。退出时间须在带外确认的离线区间内，整集群使用共同离线区间。快照时间不得早于最后一个节点上电，重启时间须晚于快照。recover 结束窗口。网络场景从 recover 或 collect.result 提供 recovered_or_stopped_ms，两处都有时须一致。电源用例在 replicas 证实三节点健康后才允许取 snapshot 和 restart。续扫必须在 restart 前确认快照与首次断点同轮且游标已前进。collect 返回 result，调度器将其与步骤中的作业、执行、时间和故障证据交叉核对，随后执行原有数据集、HTTP、ClickHouse 和目标内容断言。
4. 每个驱动动作独占进程组，结束或超时后收束同组子进程。跨步骤任务由控制端持有。调度器在 prepare 尝试后执行 restore，包括准备超时的情况。分步协议的 prepare 和 restore 也必须返回本次 case_id 及对应 action。断电恢复回执须给出匹配的 case，集群还须给出全部健康副本节点。恢复未确认时停止套件，带外定时器兜底。

字段和调用顺序见 [fault_steps.py](fault_steps.py)。[离线测试](test_fault_steps.py) 使用模拟响应，不计入真实环境的通过数。只有实现这些动作的环境驱动才可声明分步协议。

### 按编号复跑

手动触发 Nightly 时，nfs-lisa、object-lisa、hdfs-lisa、guest-lisa、storage-lisa、network-lisa 可通过 case_ids 指定逗号分隔的完整编号。例如在 object-lisa 选择 FT_STD-CSYNC_S3DXN_NFS3-0101。空值执行整个分组，重复或跨分组编号直接失败。定时任务仍执行完整清单。三组共享隔离 runner 的串行队列和实验室锁。观察 NFS 目标的断点文件时，使用 lookupcache=none,actimeo=0 避免缓存先前查无文件的结果。早退日志只输出固定错误类型、计数和归档比对结果。

### 来宾机降级启动

guest_scan.py 由可信控制端启动，只允许非 root 账号和本轮隔离目录。例如 FI_PWR-FSCAN_LOC-0101 和 FI_PWR-FSCAN_NFS41-0101。控制端通过标准输入传送短期会话、测试计划和清单摘要。来宾机先验证清理定时器和数据集，再等待控制端提供启动许可。探针在存活的指定副本执行独立写入和读回，随后才放行扫描。预演不计为断电通过。正常用例驱动不能自行声明已执行断电。控制端工具位于 labenv 的 cicd_local/deepsync-fi。

### 整集群断电扫描

guest_checkpoint.py 按清单的 start.resume 选择观测方式。全量从空库开始，增量先完成基线再施加 D2。两者保持无序遍历，按当前 epoch 的未删除行数确认部分写入，checkpoint 必须为 0。实验构建支持 DEEPSYNC_LAB_SCAN_PAUSE_AFTER_BATCH_MS，首批写入后暂停一次，最多 15 秒。续扫先中断一次并等待恢复轮超过原断点，用封存快照复核持久游标。断电由带外控制端执行。只有三台同时离线且来宾机启动标识发生变化，才允许将本次运行记为整集群断电。重启后复查快照、代次和扫描轮次，再执行内容与终报比对。未使用 --inject 的预演只停止进程。

### SMB 来宾机执行入口

smb-lisa 的 156 条用例均可通过 FI_GUEST_SOCKET 交给已登记的控制端，支持按 case_ids 指定子集。没有受信控制端时保留外部驱动入口。原编号使用 D6 的 SMB 专项目录和断点文件，与 protocol-lisa 的 D7 区分。SMB 两端同属一个签名共享时，协商信息来自同一服务器与来宾机的树连接，源目录和目标目录通过独立挂载分别核验。

控制器、SMB 故障辅助脚本与驱动须配套更新。本地、NFS 和 SMB 的业务数据位于租约目录的 `data` 子目录，随机归属标记保存在同级，禁止将其纳入扫描清单。缺少归属证据且目录仍存在时停止套件，保留现场。Runner 的 HDFS 看门狗在独立 systemd 运行目录保存辅助程序和隧道脚本，取消后重新获取实验室锁并重建隧道。断电恢复回执必须包含当前用例编号、健康状态和实测的三节点列表。断网恢复未确认时停止后续用例。锁竞争期间 HDFS 看门狗排队等待，获得锁后启动 1200 秒清理时限。该看门狗依赖用户级 systemd 服务存活，不保证 Runner 主机重启后自动补偿。HDFS 辅助程序须支持 claim-v2、rollback-v2 和 remove-owned，旧版本需要重新构建。

驱动在写入和清理前分别核验租约及 data 子目录的身份。观察挂载须支持 Linux 文件句柄或稳定的目录创建时间，否则准备失败。清理先将 data 移至本租约的私有路径，再复核身份并删除。持久化清空状态后，重试仅允许删除空目录。恢复未确认时保留工作目录和归属记录，删除已知临时凭据，停止本轮执行。Runner 的单案裁决与脱敏报告均标记 failed 和 restore_unconfirmed，尚未执行的用例保持 not_run。

SMB 专项在断点或迁移进度确认后触发。永久故障按服务端命中路径、错误码和清单建立预期，核对失败轮、恢复轮以及独立 CH 归档。缺少命中、未撤销、不匹配均保留失败。预检不执行故障，不表示环境具备全部专项能力。实跑必须检查隔离共享的受保护 DACL、独立文件观察器和受限故障窗口配置。

### 恢复身份与断电时序

分步驱动的续跑 placement 先声明 job_id。checkpoint 必须返回同一 job_id 和已退出的 execution，start 必须更换 execution。续迁最终回执包含 job_id、checkpoint_execution 和按 generation 从 1 连续排序的 rounds。首条 interrupted 记录包含 job_id、execution 和 checkpoint_before。执行节点或全集群断电时，恢复前还有一条独立的 interrupted 记录，其 job_id、execution、generation 必须与 interruption 对应。恢复成功轮也记录 job_id。扫描重启快照与 interruption 要求 epoch 一致，续扫二次中断时持久游标须超过首次断点。

单机 D1 断电扫描的 interruption.trigger_rows 是注入时观测的 CH 行数，progress 使用该数除以 D1 总条目数。快照持久行不得少于触发行，exit_ms 必须等于 recovered_or_stopped_ms，同时满足清单退出预算。

### 来宾控制器回执

请求包含清单的 work_seconds 及独立的 restore_seconds（1200 秒）。控制器应在工作截止或连接取消时停止负载并执行带外恢复。完成工作时可先发一行 `{"case":"用例编号","work_done":true}`，此时开始独立恢复预算，下一行必须为原有结果和恢复回执。仅发送合并回执的控制器必须在工作预算内交付。分段传输不延长截止时间，未收到恢复确认时停止套件。

目标为 SMB 的续迁要求控制器在隔离目标临时目录完成 DACL 预检，向来宾 prepare 和 run 提供 checkpoint_dacl。回执包含 case（当前用例编号）、endpoint（target）、read_control、write_dac、protected（三项均为布尔真），以及同一规范化 DACL 写入前后的 written_sha256、read_sha256（相等的 64 位小写十六进制摘要）。来宾任务和独立验收均核验该证据。外部驱动在 prepare 返回同样的证据。控制器确认环境不支持且尚未启动时按 missing_storage、not_started 和 restored 协议报告阻塞。缺失证据不能按成功处理。

observed_profiles 依据实际传给负载的端点 URI 解析 NFS 版本、S3 兼容参数及存储类型，不保存 URI。本矩阵的 SMB profile 为 cifs_fas2750，client 为 smb-rs。协商与签名由控制器另行采集，端点配置本身不能证明服务器已按该配置协商。
