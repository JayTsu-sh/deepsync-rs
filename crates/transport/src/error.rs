// 外部 crate
#[cfg(feature = "quic")]
use crate::quic::error::QuicTransportError;
use thiserror::Error;

/// Transport 层错误类型
#[derive(Error, Debug)]
pub enum TransportError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// 通道已关闭（发送端或接收端已 drop）
    #[error("Channel closed")]
    ChannelClosed,

    #[cfg(feature = "quic")]
    #[error("QUIC connection closed: {0}")]
    QuicClosed(#[source] quinn::ConnectionError),

    #[cfg(feature = "quic")]
    #[error("QUIC transport failed: {0}")]
    Quic(#[from] QuicTransportError),

    /// 发送消息失败
    #[error("Send failed: {0}")]
    SendFailed(String),

    #[error("Send timed out after {0:?}")]
    SendTimeout(std::time::Duration),

    #[error("QUIC setup timed out after {0:?}")]
    SetupTimeout(std::time::Duration),

    /// 接收消息失败
    #[error("Recv failed: {0}")]
    RecvFailed(String),

    /// 序列化/反序列化错误（双进程模式下使用）
    #[error("Serialization error: {0}")]
    SerializationError(String),

    /// 握手阶段协议版本或能力不兼容（Sender/Receiver 协议版本超出彼此支持范围）
    #[error("Incompatible protocol: {reason}")]
    IncompatibleProtocol { reason: String },

    /// 鉴权失败（token 缺失或与 Receiver 配置的 token 不匹配）
    #[error("Authentication failed: {reason}")]
    AuthFailed { reason: String },

    /// 多路复用逻辑 stream 建立失败（QUIC `open_bi`/`accept_bi`）
    #[error("Stream setup failed: {0}")]
    StreamSetupFailed(String),

    /// Credit window configuration cannot be represented safely by the runtime.
    #[error("Invalid credit configuration: {reason}")]
    InvalidCreditConfiguration { reason: String },

    /// Accepted-byte accumulation exceeded the representable connection total.
    #[error("Credit accounting overflow")]
    CreditAccountingOverflow,

    /// One serialized data frame cannot be admitted without exceeding the window.
    #[error("Credit cost {cost} exceeds configured window {window}")]
    CreditCostExceedsWindow { cost: u64, window: u64 },
}

pub type Result<T> = std::result::Result<T, TransportError>;
