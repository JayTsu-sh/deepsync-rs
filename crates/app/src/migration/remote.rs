//! 双进程迁移。会话拥有清单、请求与落盘结果，跨进程消息和编解码归 transport。
pub mod advertisement;
pub mod expert_transfer;

#[cfg(feature = "remote")]
mod connection;
#[cfg(feature = "remote")]
pub use connection::{send, serve};

#[cfg(any(feature = "remote", test))]
mod disk_commit;
#[cfg(any(feature = "remote", test))]
mod file_commit;
#[cfg(any(feature = "remote", test))]
mod file_diff;
#[cfg(any(feature = "remote", test))]
mod inventory;
#[cfg(any(feature = "remote", test))]
mod receiver;

#[cfg(test)]
pub(crate) use file_commit::stream;
#[cfg(test)]
pub(crate) use receiver::RemoteSessionState;
