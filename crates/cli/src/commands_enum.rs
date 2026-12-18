//! CLI命令枚举模块
//!
//! 该模块定义了CLI应用程序的各种命令枚举，包括：
//! 1. 主命令枚举 Commands
//! 2. ACE子命令枚举 `AceCommands`
//! 3. 校验和类型枚举 `IntegrityCheckType`

// 外部crate
use clap::Subcommand;

// 内部模块
use crate::commands::{
    nonempty_path, validate_block_size, validate_iops, validate_peak_qos_rate, validate_qos_format,
    validate_storage_path,
};

#[cfg(feature = "remote")]
use crate::commands::validate_delta_size_threshold;

/// ACE子命令枚举
#[derive(Subcommand, Debug)]
pub enum AceCommands {
    /// List ACEs (Access Control Entries) for a file or directory
    List {
        /// Job ID for tracking
        #[arg(short, long)]
        id: Option<String>,

        /// Scan depth level (0 for infinite)
        #[arg(short, long, default_value = "0")]
        depth: u32,

        /// Directory or file path to scan
        #[arg(value_parser = validate_storage_path)]
        path: String,

        /// Owner Name to filter ACEs
        #[arg(short, long, value_name = "OWNER")]
        owner: Option<String>,

        /// Filter expression to match files/directories
        /// Examples: 'modified<0.5 and "ntap" in name and type==file'
        #[arg(short, long, value_name = "EXPRESSION")]
        r#match: Option<String>,

        /// Filter expression to exclude files/directories
        /// Examples: 'name=="target" or name==".git"'
        #[arg(short, long, value_name = "EXPRESSION")]
        exclude: Option<String>,

        /// Include inherited ACEs (default is false)
        #[arg(long, default_value_t = false)]
        include_inherited: bool,
    },

    /// Copy ACEs from source to target
    Copy {
        /// Job ID for tracking
        #[arg(short, long)]
        id: Option<String>,

        /// Scan depth level (0 for infinite)
        #[arg(short, long, default_value = "0")]
        depth: u32,

        /// Source file or directory path
        #[arg(value_parser = validate_storage_path)]
        source_path: String,

        /// Target file or directory path
        #[arg(value_parser = validate_storage_path)]
        target_path: String,

        /// Filter expression to match files/directories
        /// Examples: 'modified<0.5 and "ntap" in name and type==file'
        #[arg(short, long, value_name = "EXPRESSION")]
        r#match: Option<String>,

        /// Filter expression to exclude files/directories
        /// Examples: 'name=="target" or name==".git"'
        #[arg(short, long, value_name = "EXPRESSION")]
        exclude: Option<String>,
    },
}

#[derive(Subcommand, Debug)]
pub enum Commands {
    /// List archived changes from one incremental sync execution.
    CopyChanges {
        /// Sync job identifier.
        job_id: String,

        /// Migration execution identity from the progress report or execution log.
        execution_id: String,

        /// First logical change to return.
        #[arg(long, default_value_t = 0)]
        offset: u64,

        /// Number of changes per page (1–200).
        #[arg(long, default_value_t = 50, value_parser = clap::value_parser!(u32).range(1..=200))]
        limit: u32,
    },

    /// Run the replicate operation
    Sync {
        /// Job ID for tracking
        #[arg(short, long)]
        id: Option<String>,

        /// Source directory path to sync
        #[arg(value_parser = validate_storage_path)]
        src_path: String,

        /// Destination directory path to sync
        #[arg(value_parser = validate_storage_path)]
        dest_path: String,

        /// Enable checksum verification for files.
        /// Also configurable in config file under `[sync]` `enable_integrity_check`
        #[arg(long, default_value_t = false)]
        enable_integrity_check: bool,

        /// Enable ACL (Windows only).
        /// Also configurable in config file under `[sync]` `enable_acl`
        #[arg(long, default_value_t = false)]
        enable_acl: bool,

        /// Filter expression to match files/directories.
        /// Also configurable in config file under [scan] match.
        /// Examples: 'modified<0.5 and "ntap" in name and type==file'
        #[arg(short, long, value_name = "EXPRESSION")]
        r#match: Option<String>,

        /// Filter expression to exclude files/directories.
        /// Also configurable in config file under [scan] exclude.
        /// Examples: 'name=="target" or name==".git"'
        #[arg(short, long, value_name = "EXPRESSION")]
        exclude: Option<String>,

        /// Quality of service rate limit, such as 1GiB/s, 100MiB/s, etc.
        /// Also configurable in config file under [sync] qos
        #[arg(long, value_parser = validate_qos_format)]
        qos: Option<String>,

        /// Peak `QoS` rate multiplier.
        /// Also configurable in config file under `[sync]` `peak_qos_rate`
        #[arg(long, default_value_t = 2.0, value_parser = validate_peak_qos_rate)]
        peak_qos_rate: f32,

        /// IO operations per second limit (e.g. 1000)
        #[arg(long, value_parser = validate_iops)]
        iops: Option<u32>,

        /// The block size to flush the data to destination storage, such as 4MiB, 16MiB, etc.
        /// Also configurable in config file under `[sync]` `block_size`
        #[arg(long, value_parser = validate_block_size)]
        block_size: Option<String>,

        /// 超过此大小时跳过 delta 并全量传输，例如 512MiB、1GiB。
        /// Checkpoint 默认 512MiB。Direct 默认无配置门槛，两种模式均检查目标大小，超过 262144 个签名时改用全量。
        /// 仅用于 --remote 双进程模式。
        #[cfg(feature = "remote")]
        #[arg(long, value_parser = validate_delta_size_threshold)]
        delta_size_threshold: Option<String>,

        /// File containing list of files to sync (single-process only)
        #[arg(long, value_name = "FILE")]
        file_list: Option<String>,

        /// Package matched directories into .tar files
        #[arg(long, default_value_t = false)]
        packaged: bool,

        /// Depth below dir_date-matched directory to package (requires --packaged)
        #[arg(long, requires = "packaged")]
        package_depth: Option<usize>,

        /// Connect to a remote Receiver daemon for dual-process sync.
        /// Format: HOST:PORT (e.g. 192.168.1.100:9876)
        #[cfg(feature = "remote")]
        #[arg(long, value_name = "HOST:PORT")]
        remote: Option<String>,

        /// Server TLS certificate file for verifying the Receiver (防 MITM).
        /// Copy from the Receiver's --tls-cert-out output.
        #[cfg(feature = "remote")]
        #[arg(long, value_name = "FILE", requires = "remote")]
        tls_server_cert: Option<String>,

        /// Auth token to present to the Receiver (must match its --token).
        /// Only used together with --remote.
        #[cfg(feature = "remote")]
        #[arg(long, requires = "remote")]
        token: Option<String>,

        /// 启用文件断点续传；不启用时使用 Direct，不恢复扫描位置。
        #[arg(long, default_value_t = false)]
        resume: bool,

        /// 单进程增量声明旧目标自上次发布起一直归本任务独占，允许移除或移动旧目标。
        #[arg(long, requires = "delete_target")]
        #[cfg_attr(feature = "remote", arg(conflicts_with = "remote"))]
        exclusive_target: bool,

        /// 清理已确认源端缺失的旧目标。单进程须同时声明 --exclusive-target，远端由接收端声明。
        #[arg(long, default_value_t = false)]
        delete_target: bool,
    },

    /// Start a Receiver daemon for dual-process sync (destination side).
    /// Listens for incoming QUIC connections from a Sender.
    #[cfg(feature = "remote")]
    Serve {
        /// Listen address and port
        #[arg(long, default_value = "0.0.0.0:9876")]
        listen: String,

        /// Declare that no other writer can modify this destination during the entire session.
        /// Requires a nonblank --token. Without exclusivity, mirror cleanup retains and reports old targets.
        #[arg(long)]
        exclusive_target: bool,

        /// Destination storage path (supports Local/NFS/S3/CIFS URLs)
        #[arg(value_parser = validate_storage_path)]
        dest_path: String,

        /// File path to write the server TLS certificate (DER format).
        /// Copy this file to the Sender side and use --tls-server-cert to prevent MITM attacks.
        #[arg(long, default_value = "server.crt")]
        tls_cert_out: String,

        /// Auth token required from connecting Senders. Only nonexclusive sessions can omit this to allow open access.
        #[arg(long)]
        token: Option<String>,
    },

    /// Run the scan operation
    Scan {
        /// Job ID for tracking
        #[arg(short, long)]
        id: Option<String>,

        /// 启用目录块断点续扫；首次扫描和恢复都需传入，并启用 ClickHouse。
        /// 未传入时使用无序扫描，不保存断点续扫检查点。
        #[arg(long, requires = "id")]
        resume: bool,

        /// Scan depth level (0 for infinite).
        /// Also configurable in config file under [scan] depth
        #[arg(short, long, default_value = "0")]
        depth: u32,

        /// Directory path to scan
        #[arg(value_parser = validate_storage_path)]
        path: String,

        /// Filter expression to match files/directories.
        /// Also configurable in config file under [scan] match.
        /// Examples: 'modified<0.5 and "ntap" in name and type==file'
        #[arg(short, long, value_name = "EXPRESSION")]
        r#match: Option<String>,

        /// Filter expression to exclude files/directories.
        /// Also configurable in config file under [scan] exclude.
        /// Examples: 'name=="target" or name==".git"'
        #[arg(short, long, value_name = "EXPRESSION")]
        exclude: Option<String>,
    },
    #[clap(
        name = "config",
        about = "Show Configuration",
        long_about = None,
    )]
    Config,

    /// 删除指定路径下的所有文件和目录
    Rm {
        /// 要删除的目录或文件路径
        #[arg(value_parser = nonempty_path)]
        path: String,
    },

    /// Run integrity check between source and destination paths
    #[clap(name = "integrity-check")]
    IntegrityCheck {
        /// Job ID for tracking
        #[arg(short, long)]
        id: Option<String>,

        /// 快速校验模式比较可用的元数据，跳过内容读取
        #[arg(long, default_value_t = false)]
        quick: bool,

        /// 尝试修复文件及目录的 uid/gid/mode，以及目录的 mtime 和 Linux 本地软链接自身的 uid/gid/mtime，回读确认结果
        #[arg(long, default_value_t = false)]
        auto_fix: bool,

        /// Source directory or file path
        #[arg(value_parser = validate_storage_path)]
        src_path: String,

        /// Destination directory or file path
        #[arg(value_parser = validate_storage_path)]
        dest_path: String,
    },

    /// Activate license on this machine
    #[cfg(feature = "license")]
    Activate,

    /// Launch the Web GUI management interface
    #[cfg(feature = "gui")]
    Gui {
        /// Host address to bind (default: 0.0.0.0)
        #[arg(long, default_value = "0.0.0.0")]
        host: String,

        /// Port to listen on (default: 9090)
        #[arg(short, long, default_value_t = 9090)]
        port: u16,
    },

    /// Windows ACE (Access Control Entry) operations (Windows only)
    #[cfg(target_os = "windows")]
    Ace {
        #[clap(subcommand)]
        ace_command: AceCommands,
    },
}
