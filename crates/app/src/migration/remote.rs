//! 双进程迁移。会话拥有清单、请求与落盘结果，跨进程消息和编解码归 transport。
#[cfg(all(test, target_os = "linux"))]
use data_mover::model::AclMetadata;
#[cfg(any(feature = "remote", test))]
use std::time::Duration;
#[cfg(any(feature = "remote", test))]
const MIRROR_CHECK_TIMEOUT: Duration = Duration::from_secs(30);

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
#[cfg(all(test, feature = "remote"))]
pub(crate) use receiver::RemoteSessionState;

#[cfg(all(test, target_os = "linux"))]
#[allow(clippy::unwrap_used)]
fn test_file_acl() -> AclMetadata {
    let mut bytes = 2u32.to_le_bytes().to_vec();
    for (tag, bits, id) in [
        (1u16, 6u16, u32::MAX),
        (2, 4, 12345),
        (4, 4, u32::MAX),
        (16, 4, u32::MAX),
        (32, 0, u32::MAX),
    ] {
        bytes.extend(tag.to_le_bytes());
        bytes.extend(bits.to_le_bytes());
        bytes.extend(id.to_le_bytes());
    }
    AclMetadata::new_posix(Some(bytes), None).unwrap()
}
