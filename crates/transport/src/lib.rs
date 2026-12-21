pub mod chunk;
pub mod directory;
pub mod error;
pub mod flow_control;
pub mod in_process;
pub mod message;
mod observation_wire;
pub mod traits;

/// QUIC 传输层实现（启用 "quic" feature 时编译）
#[cfg(feature = "quic")]
pub mod quic;

pub mod prelude {
    pub use crate::error::{Result, TransportError};
    pub use crate::in_process::{
        InProcessReceiverTransport, InProcessSenderTransport, create_in_process_pair,
        create_in_process_pair_with_capacity,
    };
    pub use crate::message::{
        AdvertisedObservation, AdvertisementEvent, AdvertisementFailure, AdvertisementFailureScope,
        AdvertisementTerminal, BlockSignature, FeatureFlags, HandshakeResult, HashAlgorithm,
        MIN_SUPPORTED_PROTOCOL_VERSION, ObservationPage, PROTOCOL_VERSION, ProgressSnapshot, ProtocolHandshake,
        ReceiverMsg, RemoteDestinationEvent, RemoteSourceEvent, RemoteStageDisposition, RemoteTransferFailure,
        RemoteTransferPhase, RemoteTransferSide, RemoteTransferTerminal, SenderMsg, SessionConfig, SessionNdx,
        SourceQosSnapshot, TransferDecision,
    };
    #[cfg(feature = "quic")]
    pub use crate::quic::{QuicReceiverTransport, QuicSenderTransport};
    pub use crate::traits::{ReceiverTransport, SenderTransport};
}

#[cfg(test)]
#[path = "../../../tests/support/observed.rs"]
mod observed_fixtures;
