// 启动测试直接等待完整任务的 Future，类型展开深度与 app、cli 一致。
#![cfg_attr(test, recursion_limit = "256")]

pub mod api;
pub mod application;
pub mod domain;
pub mod error;
pub mod infrastructure;
pub mod server;

pub use server::start_web_server;

pub mod prelude {
    pub use crate::error::{Result, WebError};
    pub use crate::server::start_web_server;
}
