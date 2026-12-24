use crate::chunk::DataChunk;
// 标准库
use std::path::PathBuf;
use std::sync::Arc;
use task_model::{TargetRetention, TransferMode};

// 外部 crate
use bytes::Bytes;
use serde::{Deserialize, Serialize};
// 内部模块
use crate::directory::DirPageResult;
use data_mover_model::ObservedEntry;

/// 会话内临时分配的观察索引。它只用于一次 negotiated session 的关联，不能持久化。
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct SessionNdx(pub u64);

/// 远端文件列表中的一个 opaque observation。
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct AdvertisedObservation {
    pub ndx: SessionNdx,
    pub snapshot: Vec<u8>,
}

/// 有界的远端 observation 页。
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ObservationPage {
    pub sequence: u64,
    pub entries: Vec<AdvertisedObservation>,
}

/// 线上的失败范围；entry failure 不终止遍历，session/runtime failure 会终止。
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum AdvertisementFailureScope {
    Entry,
    BackendSession,
    Runtime,
}

/// data-mover traversal failure 的产品 wire 投影，不携带协议私有事实。
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct AdvertisementFailure {
    pub scope: AdvertisementFailureScope,
    pub path: Option<String>,
    pub identity: Option<[u8; 32]>,
    pub operation: Option<String>,
    pub class: Option<String>,
    pub transience: Option<String>,
    pub diagnostic: String,
}

/// `FileList` 的唯一终止消息。只有 `Completed` 可以作为完整广告证据。
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum AdvertisementTerminal {
    Completed {
        observed_entries: u64,
        entry_failures: u64,
    },
    Cancelled {
        observed_entries: u64,
        entry_failures: u64,
    },
    Failed {
        observed_entries: u64,
        entry_failures: u64,
        failure: AdvertisementFailure,
    },
}

/// 新 remote-advertisement seam 的有序输出。
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum AdvertisementEvent {
    Page(ObservationPage),
    EntryFailure(AdvertisementFailure),
    Terminal(AdvertisementTerminal),
}

/// 作为不可变完成证据传输的源读取统计。
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct SourceQosSnapshot {
    pub logical_bytes: u64,
    pub client_streamed_shaped_bytes: u64,
    pub native_bytes: u64,
    pub source_read_operations: u64,
    pub native_requests: u64,
    pub native_payload_shaped: bool,
}

/// data-mover 传输阶段的稳定 wire 投影。
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum RemoteTransferPhase {
    Preflight,
    Describe,
    Prepare,
    RecoveryRegistration,
    RecoveryCompletion,
    Transfer,
    Checkpoint,
    Verify,
    Publish,
    Metadata,
}

/// 传输失败责任方的稳定 wire 投影。
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum RemoteTransferSide {
    Source,
    Destination,
    Orchestration,
}

/// 向对端报告的互斥 stage 状态所有权。
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum RemoteStageDisposition {
    None,
    UnpublishedEphemeral,
    Recoverable,
    PublishedCleanupPending,
}

/// 发给对端的类型化非敏感失败证据，不包含后端私有状态。
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RemoteTransferFailure {
    pub phase: RemoteTransferPhase,
    pub side: RemoteTransferSide,
    pub stage: RemoteStageDisposition,
    pub final_destination_changed: bool,
    pub source_qos: SourceQosSnapshot,
    pub diagnostic: String,
}

/// 单次远端 expert 传输的有序源侧事件。
///
/// `Offer` 走 `FileList`；`Payload` 和 `Completed` 共用 `Data` 流，
/// 确保完成证据不会先于数据字节到达。
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum RemoteSourceEvent {
    Offer {
        ndx: SessionNdx,
        source_size: u64,
        maximum_chunk_bytes: u64,
        identity_key: [u8; 32],
    },
    Payload {
        ndx: SessionNdx,
        offset: u64,
        data: Bytes,
    },
    Completed {
        ndx: SessionNdx,
        source_size: u64,
        blake3: [u8; 32],
        identity_key: [u8; 32],
        source_qos: SourceQosSnapshot,
    },
    Failed {
        ndx: SessionNdx,
        failure: RemoteTransferFailure,
    },
    Cancelled {
        ndx: SessionNdx,
    },
}

/// 单次远端 expert 传输的目标侧协商事件。
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum RemoteDestinationEvent {
    TransferRequested {
        ndx: SessionNdx,
    },
    PayloadRequested {
        ndx: SessionNdx,
        durable_prefix: u64,
        maximum_chunk_bytes: u64,
    },
    Terminal(RemoteTransferTerminal),
}

/// 单个 NDX 的目标发布终态。
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum RemoteTransferTerminal {
    Completed {
        ndx: SessionNdx,
        transferred_bytes: u64,
        blake3: [u8; 32],
    },
    Failed {
        ndx: SessionNdx,
        failure: RemoteTransferFailure,
    },
    Cancelled {
        ndx: SessionNdx,
    },
}

// ============================================================
// Sender → Receiver 消息
// ============================================================

/// Sender 发给 Receiver 的消息
#[derive(Debug, Serialize, Deserialize)]
pub enum SenderMsg {
    /// 协议握手（协议版本 + 能力协商），Sender 建立连接后最先发送，
    /// 早于 `SessionConfig`，避免不兼容版本之间进行任何数据传输
    Handshake(ProtocolHandshake),

    /// Token 鉴权：握手通过后、`SessionConfig` 之前发送，独立于 `SessionConfig`，
    /// 便于 Receiver 在鉴权失败时第一时间拒绝连接，不进入任何会话配置/数据阶段
    Auth { token: String },

    /// 会话配置（QoS、ACL、完整性校验等参数）
    SessionConfig(SessionConfig),

    // ── File List（双进程模式，复用 directory_pages 的 DirPageResult） ──
    /// 一页目录内容
    FilePage(DirPageResult),
    /// 目录遍历中的错误
    FileListError { path: String, reason: String },
    /// 普通同步文件列表发送完毕，计数不含目录间隔编号。
    FileListDone { pages: u64, entries: u64 },

    // ── 单进程模式：命令模式（Receiver 有 src+dest storage，自己执行 copy） ──
    /// 复制一个 entry（目录/符号链接/文件，Receiver 根据 entry 类型 dispatch）
    /// Receiver 调用 `process_entry(entry, src_storage, dest_storage, ...)` 完成完整复制
    CopyEntry {
        #[serde(with = "crate::observation_wire::shared")]
        entry: Arc<ObservedEntry>,
    },

    // ── 双进程模式：数据流模式（Receiver 只有 dest storage，Sender 流式发送数据） ──
    /// 创建目录（Receiver 调用 `create_dir_all` + `set_metadata` + ACL）
    CreateDir {
        #[serde(with = "crate::observation_wire::shared")]
        entry: Arc<ObservedEntry>,
    },
    /// 创建符号链接（Sender 已读取 target，Receiver 调用 `create_symlink`）
    CreateSymlink { ndx: i32, target: PathBuf },
    /// 文件传输开始（Receiver 用于准备写入上下文）
    FileBegin { ndx: i32 },
    /// 按已广告的原生版本事实创建删除标记，和文件数据共用有序 Data 流。
    WriteDeleteMarker { ndx: i32 },
    /// 文件数据块只携带会话索引；元数据由 FileBegin 确定，接收端拒绝不匹配的索引。
    FileData { ndx: i32, chunk: DataChunk },
    /// 文件传输结束
    EndOfFile { ndx: i32, source_hash: Option<String> },

    // ── 增量传输（chunk 级 delta，Phase 5 实现） ──
    /// Delta token: 原始数据（源文件中目标端没有的部分）
    DeltaData { ndx: i32, data: Bytes },
    /// Delta token: 引用目标端已有 block（Receiver 从 basis file 读取）
    DeltaMatch { ndx: i32, block_index: u32 },

    // ── Packaged（tar 打包模式） ──
    /// 打包目录为 tar（Sender 完成打包后发送结果）
    TarPacked {
        #[serde(with = "crate::observation_wire::shared")]
        tar_entry: Arc<ObservedEntry>,
        #[serde(with = "crate::observation_wire::batch")]
        manifest_entries: Arc<[Arc<ObservedEntry>]>,
    },

    // ── 控制消息 ──
    /// Walkdir 中的错误（非致命，继续处理）；`ndx`：双进程远端模式下 per-ndx 传输
    /// 失败（源读失败 / 符号链接读失败）时携带对应 ndx，供 Receiver 关联并完成该 ndx
    /// 的计数（不重发 `ReceiverMsg::Error`，Sender 已本地自增 `error_count`）；单进程
    /// 模式的 tar 打包失败等无 ndx 概念的场景传 `None`
    EntryError {
        path: PathBuf,
        reason: String,
        ndx: Option<i32>,
    },
    /// 所有传输完成
    TransferDone,

    /// 新架构的 remote-advertisement 事件；page、entry failure 与 terminal 共用有序流。
    Advertisement(AdvertisementEvent),

    /// 新架构的跨进程 source offer、payload 与完成证据。
    RemoteSource(RemoteSourceEvent),
    /// 无过滤镜像专用的清单成功终态，计数包含展开后的版本项。
    MirrorInventoryDone { pages: u64, entries: u64 },
    /// 镜像的发送结束消息与数据、属性在同一有序流上。
    MirrorTransferDone,
    /// 对应一次按路径发起的源端现状复核。
    SourceStatus { path: String, absent: bool },
}

// ============================================================
// Receiver → Sender 消息
// ============================================================

/// Receiver 发给 Sender 的消息（请求 + ack 合一）
#[derive(Debug, Serialize, Deserialize)]
pub enum ReceiverMsg {
    /// 握手协商结果（对 `SenderMsg::Handshake` 的回复）：
    /// 兼容则携带协商后的能力交集，不兼容则携带拒绝原因
    HandshakeAck(HandshakeResult),

    /// 鉴权结果（对 `SenderMsg::Auth` 的回复）：`ok` 为 false 时携带拒绝原因，
    /// Sender 收到失败结果后应立即中止，不得发送 `SessionConfig` 及后续任何数据
    AuthResult { ok: bool, reason: Option<String> },

    // ── 双进程模式：按 NDX 请求传输 ──
    /// 请求全量传输（目标文件不存在）；`decision` 携带 Receiver 的原始判定
    /// （`FullTransfer` 或降级为整份传输的 `DeltaTransfer`），供 Sender 侧统计正确分类
    /// 为 New/Changed，不依赖 wire 动作本身推断（见 issue #23）
    TransferRequest { ndx: i32, decision: TransferDecision },
    /// 请求增量传输（目标文件存在但数据不匹配，附带 block 签名）；收到即视为 Changed，
    /// 判定本身无歧义，不需要额外携带 `decision` 字段
    DeltaTransferRequest {
        ndx: i32,
        block_size: u32,
        signatures: Vec<BlockSignature>,
    },
    /// 仅更新元数据（文件内容一致但 mode/uid/gid/acl/tags 不匹配）
    MetadataUpdateRequest { ndx: i32 },
    /// 不再有新请求（所有 NDX 检查完毕）
    RequestsDone,

    // ── 分类信号（MetadataOnly/Skip/Deleted）：Receiver 本地执行/判定后上行通知 Sender，
    //    此前这三类零 wire 流量，Sender 侧无法据此驱动统计（issue #23）。用 entry 而非
    //    ndx：orphan 条目是 Receiver 端 walkdir 出来的目标端条目，从未出现在 Sender 的
    //    清单里，没有对应 ndx。
    /// 分类判定通知（不产生传输请求的三类：`MetadataOnly`/`Skip`/`Deleted`）
    Classified {
        #[serde(with = "crate::observation_wire::shared")]
        entry: Arc<ObservedEntry>,
        decision: TransferDecision,
    },

    // ── Entry 级别 ack（单进程 + 双进程通用） ──
    /// Entry 写入成功（Receiver 完成写入 + `set_metadata` + ACL 后发送）
    EntrySuccess {
        #[serde(with = "crate::observation_wire::shared")]
        entry: Arc<ObservedEntry>,
    },
    /// Entry 写入失败
    EntryError {
        #[serde(with = "crate::observation_wire::shared")]
        entry: Arc<ObservedEntry>,
        reason: String,
    },
    /// tar 包写入成功
    TarSuccess {
        #[serde(with = "crate::observation_wire::shared")]
        tar_entry: Arc<ObservedEntry>,
        #[serde(with = "crate::observation_wire::batch")]
        manifest_entries: Arc<[Arc<ObservedEntry>]>,
    },

    /// 对已广告的观察完成分类，不重复发送其快照。
    ClassifiedObservation { ndx: i32, decision: TransferDecision },
    /// 目标无法表示此 entry；不产生传输请求或复制成功事实。
    CopySkipped { ndx: i32, reason: String },

    // ── NDX 级别 ack（双进程模式） ──
    /// 文件写入成功
    Success { ndx: i32 },
    /// 请求重传（校验失败）
    Redo { ndx: i32 },
    /// 写入失败
    Error { ndx: i32, reason: String },

    // ── 进度 + 控制 ──
    /// 进度快照
    Progress(ProgressSnapshot),
    /// Receiver 完成所有写入
    AllDone,

    // ── Credit 流控（issue #59，方案 b：应用层字节 credit）──
    /// 补充 credit：Receiver 消费完 Data 类消息（`FileData`/`DeltaData`/`TarPacked`，
    /// 见 `flow_control::credit_cost`）累计达半窗口后批量授信，Sender 收到后更新对应字节数的
    /// 权威账本（见 `flow_control::SenderCreditState`）。`ndx` 预留给未来 per-ndx
    /// 粒度并行化扩展点，当前实现恒为 `None`（全局窗口，不区分具体是哪个 ndx 的数据
    /// 被消费）。
    CreditGrant { bytes: u64, ndx: Option<i32> },

    /// 新架构的跨进程 destination 恢复偏移与 chunk 协商。
    RemoteDestination(RemoteDestinationEvent),
    /// 传输收束后逐项复核，同一时刻只有一个请求在途。
    CheckSource { path: String },
    /// 清理未获得授权时的逐项或范围保留事实。
    TargetPreserved { retention: TargetRetention, reason: String },
    /// 复用链接已按请求完成复核，与 `AllDone` 同流确认最终分类。
    VerifiedLink { ndx: i32, decision: TransferDecision },
    /// 目录属性回写成功的累计数，不产生文件成功或建目录事实。
    DirectoriesFinalized { count: u64 },
    /// 当前差分请求已计算签名的基准字节数，不计入目标写入或传输统计。
    BasisProgress { ndx: i32, bytes: u64 },
    /// 目标枚举已访问条目及已完成目录的累计和，独立于发布统计。
    ListingProgress { steps: u64 },
    /// 当前 NDX 已结束输入，接收端正在有界终结和发布；不代表成功或确认字节。
    FileFinalizing { ndx: i32, budget_millis: u64 },
}

// ============================================================
// 协议版本与能力协商（握手阶段）
// ============================================================

/// 当前 binary 实现的协议版本
///
/// 双进程远端同步（QUIC）协议演进时递增，用于握手阶段判断新旧版本是否兼容。
///
/// 2：`SenderMsg::FileBegin/EndOfFile` 加 `ndx` 字段、`SenderMsg::EntryError` 加
/// `ndx: Option<i32>`（issue #22 ndx 级 redo/ack 状态机），bincode 线格式不兼容 v1。
///
/// 3：`ReceiverMsg::TransferRequest` 加 `decision: TransferDecision` 字段，新增
/// `ReceiverMsg::Classified{entry, decision}` 消息（补齐 MetadataOnly/Skip/Deleted
/// 三类此前从不上行的分类信号），`TransferDecision` 新增 `Deleted` variant 并加上
/// `Serialize`/`Deserialize`（首次跨 wire，见 issue #23），bincode 线格式不兼容 v2。
///
/// 4：`SessionConfig` 加 `delta_size_threshold: Option<String>` 字段（超过该大小的文件即使
/// 数据不匹配也降级为全量传输，避免 delta 重建的整文件内存缓冲，见 issue #54 阶段 0），
/// bincode 线格式不兼容 v3。
///
/// 5：新增 `ReceiverMsg::CreditGrant{bytes, ndx}`（issue #59 应用层字节 credit 流控，
/// 方案 b）：Sender 发送 `FileData`/`DeltaData`/`TarPacked` 前按 payload 字节数扣减
/// credit（不足则等待对端授信），Receiver 消费后半窗批量授信补充，`ReceiverMsg`
/// 新增 variant 导致 bincode 线格式不兼容 v4。
///
/// 6：新增 opaque observation advertisement 事件；NDX 改为 session-local，FileList
/// 以单一 terminal event 结束。新旧 wire 不兼容，不提供双协议解码。
///
/// 7：新增 remote expert transfer 的 source offer、durable-prefix/chunk 协商、带 offset
/// payload 与 source evidence。新旧 wire 不兼容，不提供双协议解码。
///
/// 8：remote expert terminal 新增 staged metadata phase。新旧 wire 不兼容，不提供双协议解码。
/// 13：新增不产生传输成功事实的 CopySkipped 分类，要求对端理解其统计与保留语义。
/// 14：文件传输模式仅保留 Checkpoint／Direct，移除 Atomic 的线格式。
/// 15：镜像需要完整清单与源端缺失复核，软链接按会话编号确认。
/// 16：普通清单终态携带页数和条目数，会话配置与清单同流。
/// 索引错误跟随数据，复核后的链接分类由 `VerifiedLink` 在确认流上回报。
/// 17：ACL 由清单快照承载，普通和镜像结束消息均跟随数据流。
/// 18：确认流增加目录属性回写进度，避免长期收尾误判为空闲。
/// 19：按编号确认新建链接，差分请求前通报基准读取进度。
/// 20：控制流独立授信，清单流增加目标枚举进度。
/// 21：增加按 NDX 绑定的文件终结等待状态。
pub const PROTOCOL_VERSION: u32 = 21;

/// 当前 binary 能接受的最低对端协议版本
///
/// 对端版本低于此值时握手拒绝，避免 bincode schema 不兼容导致反序列化失败
/// 或部分文件已写入、部分未写入的"半执行"不一致状态。
pub const MIN_SUPPORTED_PROTOCOL_VERSION: u32 = 21;

/// 完整性校验使用的 hash 算法
///
/// 当前双进程远端协议硬编码使用 BLAKE3（见 `blake3::hash` 调用点），
/// 枚举形式便于未来扩展并在握手阶段显式声明。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum HashAlgorithm {
    #[default]
    Blake3,
}

/// 协议特性能力标志，握手时双方各自声明本端支持的能力，取交集作为协商结果
///
/// `xattr` / `rename` / `compression` 当前双进程远端协议尚未实现，字段保留
/// （reserved）以便未来扩展，协商时恒为 `false`。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[allow(clippy::struct_excessive_bools)]
pub struct FeatureFlags {
    /// chunk 级增量传输（文件差分）
    pub delta: bool,
    /// ACL 跨进程传输
    pub acl: bool,
    /// `--delete-target`（删除目标端多余文件）
    pub delete: bool,
    /// 断点续传（checkpoint / 字节级 resume）
    pub resume: bool,
    /// 扩展属性传输（reserved，尚未实现）
    pub xattr: bool,
    /// 重命名检测（reserved，尚未实现）
    pub rename: bool,
    /// 压缩传输（reserved，尚未实现）
    pub compression: bool,
}

impl FeatureFlags {
    /// 当前 binary 支持的完整能力集合
    pub fn current() -> Self {
        Self {
            delta: true,
            acl: true,
            delete: true,
            resume: true,
            xattr: false,
            rename: false,
            compression: false,
        }
    }

    /// 与对端能力取交集，作为协商结果（双方均支持才启用）
    #[must_use]
    pub fn intersect(&self, remote: &Self) -> Self {
        Self {
            delta: self.delta && remote.delta,
            acl: self.acl && remote.acl,
            delete: self.delete && remote.delete,
            resume: self.resume && remote.resume,
            // reserved 能力当前协议未实现，协商结果恒为 false
            xattr: false,
            rename: false,
            compression: false,
        }
    }
}

/// 协议握手信息，Sender 建立连接后最先发送（早于 `SessionConfig`）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProtocolHandshake {
    /// 本端协议版本
    pub protocol_version: u32,
    /// 本端能接受的最低对端协议版本
    pub min_supported_version: u32,
    /// 本端支持的能力集合
    pub features: FeatureFlags,
    /// 本端完整性校验使用的 hash 算法
    pub hash_algorithm: HashAlgorithm,
}

impl ProtocolHandshake {
    /// 构造当前 binary 的握手信息
    pub fn current() -> Self {
        Self {
            protocol_version: PROTOCOL_VERSION,
            min_supported_version: MIN_SUPPORTED_PROTOCOL_VERSION,
            features: FeatureFlags::current(),
            hash_algorithm: HashAlgorithm::Blake3,
        }
    }

    /// 校验对端握手信息与本端是否兼容，返回协商结果
    ///
    /// 兼容规则：双方协议版本必须落在彼此声明的最低支持版本范围内。
    /// 兼容时能力取交集；不兼容时返回拒绝原因，调用方（Receiver）应在
    /// 发送任何 `FilePage` / `TransferRequest` / `CopyEntry` 之前中止会话。
    pub fn negotiate(&self, remote: &ProtocolHandshake) -> HandshakeResult {
        if remote.protocol_version < self.min_supported_version {
            return HandshakeResult::Rejected {
                reason: format!(
                    "Peer protocol version {} is older than the minimum supported version {}",
                    remote.protocol_version, self.min_supported_version
                ),
            };
        }
        if self.protocol_version < remote.min_supported_version {
            return HandshakeResult::Rejected {
                reason: format!(
                    "Local protocol version {} is older than the peer's minimum supported version {}",
                    self.protocol_version, remote.min_supported_version
                ),
            };
        }
        HandshakeResult::Accepted {
            features: self.features.intersect(&remote.features),
            copy_tags: false,
        }
    }
}

/// 握手协商结果，Receiver 校验后回发给 Sender
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum HandshakeResult {
    /// 版本兼容，附带协商后的能力交集
    Accepted { features: FeatureFlags, copy_tags: bool },
    /// 版本不兼容，携带原因；Sender 收到后应立即中止，不得发送任何数据
    Rejected { reason: String },
}

/// 会话配置，Sender 建立连接后首先发送
#[derive(Debug, Clone, Serialize, Deserialize)]
#[allow(clippy::struct_excessive_bools)]
pub struct SessionConfig {
    /// 文件写入模式，接收端不得自动降级。
    pub transfer_mode: TransferMode,
    /// 源端存储路径（Receiver 用于创建 `src_storage`，`CopyEntry` 模式需要）
    pub src_path: String,
    /// `QoS` 带宽限制（例如 "1GiB/s"）
    pub qos: Option<String>,
    /// `QoS` 峰值倍率
    pub peak_qos_rate: f32,
    /// IOPS 限制
    pub iops: Option<u32>,
    /// 是否启用完整性校验（BLAKE3）
    pub enable_integrity_check: bool,
    /// 是否启用 ACL 复制
    pub enable_acl: bool,
    /// 是否保留源端文件（false = 复制后删除源端）
    pub is_source_reserved: bool,
    /// 块大小（例如 "4MiB"）
    pub block_size: Option<String>,
    /// 是否启用 --delete-target（删除目标端多余文件）
    pub delete_target: bool,
    /// delta 传输 size 门槛（例如 "512MiB"）：超过该大小的文件即使数据不匹配也降级为
    /// 全量传输，为 `None` 时 Receiver 侧使用默认值（见 issue #54 阶段 0）
    pub delta_size_threshold: Option<String>,
}

/// Block 签名（Receiver 计算并发给 Sender，用于 chunk 级 delta）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlockSignature {
    /// 快速 rolling checksum（Adler32 变体，用于滑动窗口初筛）
    pub rolling: u32,
    /// 强 checksum（BLAKE3 截断为 16 字节）
    pub strong: [u8; 16],
}

/// 进度快照（Receiver → Sender，支持多 Receiver 聚合）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProgressSnapshot {
    /// Receiver 标识（多 Receiver 时用于分桶聚合）
    pub receiver_id: String,
    /// 已传输文件数
    pub files_transferred: u64,
    /// 已创建目录数
    pub dirs_created: u64,
    /// 已传输字节数
    pub bytes_transferred: u64,
    /// 跳过的文件数（mtime+size 匹配）
    pub files_skipped: u64,
    /// 仅元数据更新的文件数
    pub metadata_only: u64,
    /// 错误数
    pub error_count: u64,
    /// 已运行时间（秒）
    pub elapsed_secs: f64,
    /// 传输速率（字节/秒）
    pub speed_bytes_per_sec: f64,
}

/// Receiver 侧比较决策
///
/// 加 `Serialize`/`Deserialize`：issue #23 起需要跨 wire 传输（`ReceiverMsg::
/// TransferRequest`/`Classified` 携带），此前只在 Receiver 本地使用。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TransferDecision {
    /// 目标不存在 → 全量传输
    FullTransfer,
    /// 数据不匹配 → chunk 级增量传输
    DeltaTransfer,
    /// 数据匹配但元数据不匹配 → 仅更新元数据
    MetadataOnly,
    /// 完全匹配 → 跳过
    Skip,
    /// 目标端存在但源端已不存在（由 `--delete-target` 控制的删除）
    Deleted,
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// v1 对端（本 PR 改动 `SenderMsg` bincode 线格式前的协议版本）握手时必须被拒绝：
    /// `ndx` 加入 `FileBegin`/`EndOfFile`/`EntryError` 后 v1 与当前 v2 的 bincode schema
    /// 不兼容，接受 v1 对端会导致错位解码甚至写坏数据。
    #[test]
    fn negotiate_rejects_v1_peer() {
        let current = ProtocolHandshake::current();
        let v1_peer = ProtocolHandshake {
            protocol_version: 1,
            min_supported_version: 1,
            features: FeatureFlags::current(),
            hash_algorithm: HashAlgorithm::Blake3,
        };
        match current.negotiate(&v1_peer) {
            HandshakeResult::Rejected { reason } => assert!(!reason.is_empty()),
            other => panic!("v1 对端应被拒绝，got {other:?}"),
        }
    }

    /// v2 对端（issue #23 改动 `ReceiverMsg` bincode 线格式前的协议版本）握手时必须被
    /// 拒绝：`TransferRequest` 加 `decision` 字段、新增 `Classified` 消息后，v2 与当前
    /// v3 的 bincode schema 不兼容，接受 v2 对端会导致错位解码甚至写坏数据。
    #[test]
    fn negotiate_rejects_v2_peer() {
        let current = ProtocolHandshake::current();
        let v2_peer = ProtocolHandshake {
            protocol_version: 2,
            min_supported_version: 2,
            features: FeatureFlags::current(),
            hash_algorithm: HashAlgorithm::Blake3,
        };
        match current.negotiate(&v2_peer) {
            HandshakeResult::Rejected { reason } => assert!(!reason.is_empty()),
            other => panic!("v2 对端应被拒绝，got {other:?}"),
        }
    }

    /// v3 对端（issue #54 阶段 0 改动 `SessionConfig` bincode 线格式前的协议版本）握手时
    /// 必须被拒绝：`SessionConfig` 加 `delta_size_threshold` 字段后，v3 与当前 v4 的
    /// bincode schema 不兼容，接受 v3 对端会导致错位解码。
    #[test]
    fn negotiate_rejects_v3_peer() {
        let current = ProtocolHandshake::current();
        let v3_peer = ProtocolHandshake {
            protocol_version: 3,
            min_supported_version: 3,
            features: FeatureFlags::current(),
            hash_algorithm: HashAlgorithm::Blake3,
        };
        match current.negotiate(&v3_peer) {
            HandshakeResult::Rejected { reason } => assert!(!reason.is_empty()),
            other => panic!("v3 对端应被拒绝，got {other:?}"),
        }
    }

    /// v4 对端（issue #59 方案 b 新增 `ReceiverMsg::CreditGrant` 前的协议版本）握手时
    /// 必须被拒绝：新增 variant 后，v4 与当前 v5 的 bincode schema 不兼容，接受 v4
    /// 对端会导致错位解码。
    #[test]
    fn negotiate_rejects_v4_peer() {
        let current = ProtocolHandshake::current();
        let v4_peer = ProtocolHandshake {
            protocol_version: 4,
            min_supported_version: 4,
            features: FeatureFlags::current(),
            hash_algorithm: HashAlgorithm::Blake3,
        };
        match current.negotiate(&v4_peer) {
            HandshakeResult::Rejected { reason } => assert!(!reason.is_empty()),
            other => panic!("v4 对端应被拒绝，got {other:?}"),
        }
    }

    /// v5 对端尚不知道 opaque advertisement variant，因此必须被拒绝。
    #[test]
    fn negotiate_rejects_v5_peer() {
        let current = ProtocolHandshake::current();
        let v5_peer = ProtocolHandshake {
            protocol_version: 5,
            min_supported_version: 5,
            features: FeatureFlags::current(),
            hash_algorithm: HashAlgorithm::Blake3,
        };
        match current.negotiate(&v5_peer) {
            HandshakeResult::Rejected { reason } => assert!(!reason.is_empty()),
            other @ HandshakeResult::Accepted { .. } => panic!("v5 对端应被拒绝，got {other:?}"),
        }
    }

    /// v6 对端尚不知道 remote expert transfer variants，因此必须被拒绝。
    #[test]
    fn negotiate_rejects_v6_peer() {
        let current = ProtocolHandshake::current();
        let v6_peer = ProtocolHandshake {
            protocol_version: 6,
            min_supported_version: 6,
            features: FeatureFlags::current(),
            hash_algorithm: HashAlgorithm::Blake3,
        };
        match current.negotiate(&v6_peer) {
            HandshakeResult::Rejected { reason } => assert!(!reason.is_empty()),
            other @ HandshakeResult::Accepted { .. } => panic!("v6 对端应被拒绝，got {other:?}"),
        }
    }

    /// v7 对端尚不知道 staged metadata terminal phase，因此必须被拒绝。
    #[test]
    fn negotiate_rejects_v7_peer() {
        let current = ProtocolHandshake::current();
        let v7_peer = ProtocolHandshake {
            protocol_version: 7,
            min_supported_version: 7,
            features: FeatureFlags::current(),
            hash_algorithm: HashAlgorithm::Blake3,
        };
        match current.negotiate(&v7_peer) {
            HandshakeResult::Rejected { reason } => assert!(!reason.is_empty()),
            other @ HandshakeResult::Accepted { .. } => panic!("v7 对端应被拒绝，got {other:?}"),
        }
    }

    #[test]
    fn negotiate_rejects_v8_snapshot_and_acl_encoding() {
        let current = ProtocolHandshake::current();
        let mut old = ProtocolHandshake::current();
        old.protocol_version = 8;
        old.min_supported_version = 8;
        assert!(matches!(current.negotiate(&old), HandshakeResult::Rejected { .. }));
    }

    #[test]
    fn negotiate_rejects_the_previous_repeated_entry_frame_format() {
        let current = ProtocolHandshake::current();
        let mut old = current.clone();
        old.protocol_version = 10;
        old.min_supported_version = 10;
        assert!(matches!(current.negotiate(&old), HandshakeResult::Rejected { .. }));
    }

    /// 双方均为当前版本时握手应正常通过。
    #[test]
    fn negotiate_accepts_matching_current_peers() {
        let current = ProtocolHandshake::current();
        match current.negotiate(&ProtocolHandshake::current()) {
            HandshakeResult::Accepted { .. } => {}
            other => panic!("相同版本应握手成功，got {other:?}"),
        }
    }

    #[test]
    fn negotiate_rejects_a_peer_without_mirror_confirmation() {
        let current = ProtocolHandshake::current();
        let mut old = current.clone();
        old.protocol_version = 14;
        old.min_supported_version = 14;
        assert!(matches!(current.negotiate(&old), HandshakeResult::Rejected { .. }));
        assert!(matches!(old.negotiate(&current), HandshakeResult::Rejected { .. }));
    }

    #[test]
    fn negotiate_rejects_a_peer_without_copy_skip_support() {
        let current = ProtocolHandshake::current();
        let mut old = current.clone();
        old.protocol_version = 12;
        old.min_supported_version = 12;
        assert!(matches!(current.negotiate(&old), HandshakeResult::Rejected { .. }));
        assert!(matches!(old.negotiate(&current), HandshakeResult::Rejected { .. }));
    }
}
