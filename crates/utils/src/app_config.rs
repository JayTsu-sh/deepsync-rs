//! 应用配置管理模块
//!
//! 该模块负责应用程序的配置管理，包括：
//! 1. 配置结构的定义
//! 2. 配置文件的加载和解析
//! 3. 配置的访问和更新
//! 4. 配置验证

// 标准库
use std::collections::HashMap;
use std::fmt;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::{OnceLock, RwLock};

// 外部crate
use config::{Config, File, FileFormat};
use serde::{Deserialize, Serialize};
use url::Url;

// 内部模块
use crate::crypto::CryptoUtil;
use crate::error::{Result, UtilsError};

// 全局配置存储：OnceLock 保证只初始化一次，RwLock 支持 override_with 写入
static CONFIG: OnceLock<RwLock<AppConfig>> = OnceLock::new();

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct LogConfig {
    pub max_size: u64,
    pub max_backups: u32,
    pub level: String,
    #[serde(default)]
    pub enable_json: bool,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ScanConfig {
    /// 每次远程存储操作的时限；不包含统计、数据库写入与消费者背压。
    #[serde(default = "default_scan_operation_timeout_secs")]
    pub operation_timeout_secs: u64,
    /// 连接故障后自动恢复扫描的窗口；耗尽后才报告失败。
    #[serde(default = "default_scan_recovery_window_secs")]
    pub recovery_window_secs: u64,
    pub concurrency: usize,
    pub include_tags: bool,
    #[serde(default)]
    pub depth: Option<u32>,
    #[serde(default)]
    pub r#match: Option<String>,
    #[serde(default)]
    pub exclude: Option<String>,
}

const fn default_scan_recovery_window_secs() -> u64 {
    3
}

const fn default_scan_operation_timeout_secs() -> u64 {
    30
}

// 定义一致性校验类型枚举
#[derive(Debug, Clone, Serialize, Deserialize, Copy)]
pub enum ChecksumType {
    MD5,
    SHA256,
    CRC32,
    CRC64,
}

impl fmt::Display for ChecksumType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ChecksumType::MD5 => write!(f, "MD5"),
            ChecksumType::SHA256 => write!(f, "SHA256"),
            ChecksumType::CRC32 => write!(f, "CRC32"),
            ChecksumType::CRC64 => write!(f, "CRC64"),
        }
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct SyncConfig {
    /// 无库受控复制的原生遍历状态、待收尾目录数量和身份字节预算。
    #[serde(default = "default_traversal_budget_bytes")]
    pub traversal_budget_bytes: NonZeroUsize,
    #[serde(default = "default_pending_directory_limit")]
    pub pending_directory_limit: NonZeroUsize,
    #[serde(default = "default_pending_directory_bytes")]
    pub pending_directory_bytes: NonZeroUsize,
    pub is_source_reserved: bool,
    pub concurrency: usize,
    #[serde(default)]
    pub enable_integrity_check: Option<bool>,
    #[serde(default)]
    pub enable_acl: Option<bool>,
    #[serde(default)]
    pub qos: Option<String>,
    #[serde(default)]
    pub peak_qos_rate: Option<f32>,
    #[serde(default)]
    pub block_size: Option<String>,
}

fn default_traversal_budget_bytes() -> NonZeroUsize {
    NonZeroUsize::new(64 * 1024 * 1024).unwrap_or(NonZeroUsize::MIN)
}

fn default_pending_directory_limit() -> NonZeroUsize {
    NonZeroUsize::new(65_536).unwrap_or(NonZeroUsize::MIN)
}

fn default_pending_directory_bytes() -> NonZeroUsize {
    NonZeroUsize::new(32 * 1024 * 1024).unwrap_or(NonZeroUsize::MIN)
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct IntegrityCheckConfig {
    pub concurrency: usize,
    #[serde(default)]
    pub mtime_precision: IntegrityMtimePrecision,
    #[serde(default)]
    pub mtime_tolerance_ms: u64,
}

#[derive(Debug, Serialize, Deserialize, Clone, Copy, Default)]
#[serde(rename_all = "snake_case")]
pub enum IntegrityMtimePrecision {
    Exact,
    #[default]
    Auto,
}

impl Default for IntegrityCheckConfig {
    fn default() -> Self {
        Self {
            concurrency: 8,
            mtime_precision: IntegrityMtimePrecision::Auto,
            mtime_tolerance_ms: 0,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct DeleteConfig {
    pub concurrency: usize,
}

impl Default for DeleteConfig {
    fn default() -> Self {
        Self { concurrency: 8 }
    }
}

/// 部署模式只在数据库初始化时解析，业务层不根据集群名推断模式。
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClickHouseMode {
    #[default]
    Single,
    Cluster,
}

pub const DEFAULT_DATABASE_BATCH_SIZE: u32 = 100_000;

#[derive(Default, Serialize, Deserialize, Clone)]
pub struct ClickhouseConfig {
    #[serde(default)]
    pub mode: ClickHouseMode,
    /// 集群模式的名称；单机模式不使用此参数。
    #[serde(default)]
    pub cluster: Option<String>,
    /// 指定独立路径分片库的三个 HTTP 入口，顺序与集群分片编号一致。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path_shard_dsns: Option<[String; 3]>,
    pub dsn: String,
    pub dial_timeout: u32,
    pub read_timeout: u32,
    pub database: String,
    pub username: String,
    pub password: Option<String>,
}

impl ClickhouseConfig {
    pub fn cluster_name(&self) -> Result<Option<&str>> {
        if let Some(origins) = &self.path_shard_dsns {
            let mut seen = Vec::new();
            for (index, dsn) in origins.iter().enumerate() {
                let invalid = || {
                    UtilsError::ConfigConversionError(
                        "path_shard_dsns 要求集群模式及三个不同的 HTTP 入口，不能带路径、凭据或参数".into(),
                    )
                };
                let url = Url::parse(dsn).map_err(|source| UtilsError::ShardAddress {
                    index: index + 1,
                    source,
                })?;
                if self.mode != ClickHouseMode::Cluster
                    || url.scheme() != "http"
                    || !url.username().is_empty()
                    || url.password().is_some()
                    || url.path() != "/"
                    || url.query().is_some()
                    || url.fragment().is_some()
                    || seen.contains(&url)
                {
                    return Err(invalid());
                }
                seen.push(url);
            }
        }
        let name = self.cluster.as_deref().map(str::trim).filter(|name| !name.is_empty());
        match (self.mode, name) {
            (ClickHouseMode::Single, None) => Ok(None),
            (ClickHouseMode::Cluster, Some(name))
                if name.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_') =>
            {
                Ok(Some(name))
            }
            (ClickHouseMode::Single, Some(_)) => Err(UtilsError::ConfigConversionError(
                "ClickHouse single 模式不能配置 cluster 名称".into(),
            )),
            _ => Err(UtilsError::ConfigConversionError(
                "ClickHouse cluster 模式必须配置有效的 cluster 名称（字母、数字、下划线）".into(),
            )),
        }
    }
}

impl fmt::Debug for ClickhouseConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClickhouseConfig")
            .field("mode", &self.mode)
            .field("cluster", &self.cluster)
            .field("dsn", &"[REDACTED]")
            .field("dial_timeout", &self.dial_timeout)
            .field("read_timeout", &self.read_timeout)
            .field("database", &self.database)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "[REDACTED]"))
            .finish()
    }
}

#[derive(Debug, Default, Serialize, Deserialize, Clone)]
pub struct DatabaseConfig {
    pub enabled: bool,
    pub batch_size: u32,
    pub clickhouse: ClickhouseConfig,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct LicenseConfig {
    pub path: String,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct HdfsKerberosConfig {
    #[serde(default)]
    pub principal: Option<String>,
    #[serde(default)]
    pub keytab: Option<PathBuf>,
    #[serde(default)]
    pub cache: Option<String>,
}

impl fmt::Debug for HdfsKerberosConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HdfsKerberosConfig")
            .field("principal", &self.principal)
            .field("keytab", &self.keytab.as_ref().map(|_| "<redacted>"))
            .field("cache", &self.cache.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct HdfsClientConfig {
    #[serde(default)]
    pub config_dir: Option<PathBuf>,
    #[serde(default)]
    pub overrides: HashMap<String, String>,
    #[serde(default)]
    pub kerberos: Option<HdfsKerberosConfig>,
    #[serde(default)]
    pub expected_namenode_principals: Option<Vec<String>>,
}

impl fmt::Debug for HdfsClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let override_keys = self.overrides.keys().collect::<Vec<_>>();
        f.debug_struct("HdfsClientConfig")
            .field("config_dir", &self.config_dir)
            .field("override_keys", &override_keys)
            .field("kerberos", &self.kerberos)
            .field(
                "expected_namenode_principals",
                &self.expected_namenode_principals.as_ref().map(Vec::len),
            )
            .finish()
    }
}

impl HdfsClientConfig {
    fn validate(&self, field: &str) -> Result<()> {
        if self.config_dir.as_ref().is_some_and(|path| path.as_os_str().is_empty()) {
            return Err(UtilsError::ConfigConversionError(format!(
                "{field}.config_dir 不能为空"
            )));
        }
        if self
            .overrides
            .iter()
            .any(|(key, value)| key.trim().is_empty() || value.trim().is_empty())
        {
            return Err(UtilsError::ConfigConversionError(format!(
                "{field}.overrides 不能包含空键或空值"
            )));
        }
        if let Some(kerberos) = &self.kerberos {
            if kerberos.principal.as_ref().is_some_and(|value| value.trim().is_empty()) {
                return Err(UtilsError::ConfigConversionError(format!(
                    "{field}.kerberos.principal 不能为空"
                )));
            }
            if kerberos.keytab.as_ref().is_some_and(|path| path.as_os_str().is_empty()) {
                return Err(UtilsError::ConfigConversionError(format!(
                    "{field}.kerberos.keytab 不能为空"
                )));
            }
            if kerberos.cache.as_ref().is_some_and(|value| value.trim().is_empty()) {
                return Err(UtilsError::ConfigConversionError(format!(
                    "{field}.kerberos.cache 不能为空"
                )));
            }
            if kerberos.keytab.is_none() && kerberos.cache.is_none() {
                return Err(UtilsError::ConfigConversionError(format!(
                    "{field}.kerberos 必须配置 keytab 或 cache"
                )));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct StorageRoleConfig {
    #[serde(default)]
    pub hdfs: Option<HdfsClientConfig>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct StorageConfig {
    #[serde(default)]
    pub source: StorageRoleConfig,
    #[serde(default)]
    pub destination: StorageRoleConfig,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct AppConfig {
    pub log: LogConfig,
    pub scan: ScanConfig,
    pub sync: SyncConfig,
    pub database: DatabaseConfig,
    #[serde(default)]
    pub integrity_check: IntegrityCheckConfig,
    #[serde(default)]
    pub delete: DeleteConfig,
    #[serde(default = "default_license_config")]
    pub license: LicenseConfig,
    #[serde(default)]
    pub storage: StorageConfig,
}

fn default_license_config() -> LicenseConfig {
    LicenseConfig {
        path: "license.json".to_string(),
    }
}

/// 只读取当前命令实际使用的配置段。
#[derive(Clone, Copy, Default)]
pub enum ConfigScope {
    #[default]
    All,
    WithoutDatabase,
}

impl AppConfig {
    /// 一步初始化配置：`default_config`(最低优先级) → `config_file`(中优先级) → build → 存入 `OnceLock`
    ///
    /// 调用后通过 `override_with()` 设置 CLI 参数覆盖（最高优先级），
    /// 最终通过 `fetch()` 获取配置快照。
    /// 无库命令忽略整个数据库段，包括字段类型、凭据解密和部署校验。
    pub fn init(default_config: Option<&str>, config_file: Option<&Path>, scope: ConfigScope) -> Result<()> {
        let app_config = Self::load_for(default_config, config_file, scope)?;
        CONFIG
            .set(RwLock::new(app_config))
            .map_err(|_| UtilsError::ConfigConversionError("Config already initialized".to_string()))?;
        Ok(())
    }

    /// 只构建当前调用所需的配置，不修改进程默认值。
    pub fn load(default_config: Option<&str>, config_file: Option<&Path>) -> Result<Self> {
        Self::load_for(default_config, config_file, ConfigScope::All)
    }

    fn load_for(default_config: Option<&str>, config_file: Option<&Path>, scope: ConfigScope) -> Result<Self> {
        let mut builder = Config::builder();

        // 1. 默认配置（最低优先级）
        if let Some(config_contents) = default_config {
            builder = builder.add_source(File::from_str(config_contents, FileFormat::Toml));
        }

        // 2. 用户配置文件（中优先级，覆盖默认值）
        if let Some(config_file_path) = config_file {
            let path_str = config_file_path
                .to_str()
                .ok_or_else(|| UtilsError::ConfigConversionError("Invalid config file path encoding".to_string()))?;
            builder = builder.add_source(File::with_name(path_str));
        }

        let config = builder.build()?;
        let settings = match scope {
            ConfigScope::All => Self::try_from(config)?,
            ConfigScope::WithoutDatabase => Self::from_sections(&config, DatabaseConfig::default())?,
        };
        settings.validate()?;
        Ok(settings)
    }

    /// CLI 参数覆盖配置值（最高优先级）
    ///
    /// 接受闭包直接修改 `AppConfig` 字段，类型安全。
    /// 示例：`AppConfig::override_with(|c| c.log.level = "debug".to_string())?;`
    pub fn override_with<F>(mutator: F) -> Result<()>
    where
        F: FnOnce(&mut AppConfig),
    {
        let lock = CONFIG
            .get()
            .ok_or_else(|| UtilsError::ConfigConversionError("Config not initialized".to_string()))?;
        let mut w = lock.write()?;
        mutator(&mut w);
        Ok(())
    }

    /// 获取配置快照（clone `AppConfig`）
    ///
    /// 相比旧实现（每次 clone `ConfigBuilder` + build），开销大幅降低。
    pub fn fetch() -> Result<AppConfig> {
        Self::snapshot(Self::clone)
    }

    /// 角色挂载每次使用当前存储配置，重试可以看到最新配置。
    pub fn fetch_storage() -> Result<StorageConfig> {
        Self::snapshot(|config| config.storage.clone())
    }

    /// 查询或清理扫描作业前读取当前数据库配置。
    pub fn fetch_database() -> Result<DatabaseConfig> {
        Self::snapshot(|config| config.database.clone())
    }

    fn snapshot<T>(select: impl FnOnce(&Self) -> T) -> Result<T> {
        let lock = CONFIG
            .get()
            .ok_or_else(|| UtilsError::ConfigConversionError("Config not initialized".to_string()))?;
        let config = lock.read()?;
        Ok(select(&config))
    }

    /// 校验配置值的合理性，在 `init()` 中 build 后调用
    pub fn validate(&self) -> Result<()> {
        let check_concurrency = |val: usize, name: &str| -> Result<()> {
            if val == 0 {
                Err(UtilsError::ConfigConversionError(format!("{name} 必须 > 0")))
            } else {
                Ok(())
            }
        };
        check_concurrency(self.scan.concurrency, "scan.concurrency")?;
        if self.scan.recovery_window_secs == 0 {
            return Err(UtilsError::ConfigConversionError(
                "scan.recovery_window_secs 必须 > 0".into(),
            ));
        }
        if self.scan.operation_timeout_secs == 0 {
            return Err(UtilsError::ConfigConversionError(
                "scan.operation_timeout_secs 必须 > 0".into(),
            ));
        }
        check_concurrency(self.sync.concurrency, "sync.concurrency")?;
        check_concurrency(self.integrity_check.concurrency, "integrity_check.concurrency")?;
        check_concurrency(self.delete.concurrency, "delete.concurrency")?;

        // sync 额外校验
        if let Some(rate) = self.sync.peak_qos_rate
            && rate <= 0.0
        {
            return Err(UtilsError::ConfigConversionError(
                "sync.peak_qos_rate 必须 > 0".to_string(),
            ));
        }

        // database 配置校验
        if self.database.enabled {
            self.database.clickhouse.cluster_name()?;
            if self.database.batch_size == 0 {
                return Err(UtilsError::ConfigConversionError(
                    "database.batch_size 必须 > 0".to_string(),
                ));
            }
            if self.database.clickhouse.dsn.is_empty() {
                return Err(UtilsError::ConfigConversionError(
                    "database.clickhouse.dsn 不能为空".to_string(),
                ));
            }
        }

        // log 配置校验
        if self.log.max_size == 0 {
            return Err(UtilsError::ConfigConversionError("log.max_size 必须 > 0".to_string()));
        }

        if let Some(hdfs) = &self.storage.source.hdfs {
            hdfs.validate("storage.source.hdfs")?;
        }
        if let Some(hdfs) = &self.storage.destination.hdfs {
            hdfs.validate("storage.destination.hdfs")?;
        }

        Ok(())
    }
}

// Coerce Config into AppConfig

impl TryFrom<Config> for AppConfig {
    type Error = UtilsError;

    fn try_from(config: Config) -> Result<Self> {
        let mut database = config.get::<DatabaseConfig>("database")?;
        if let Some(password) = &mut database.clickhouse.password {
            *password = CryptoUtil::decrypt_password(password)?;
        }
        Self::from_sections(&config, database)
    }
}

impl AppConfig {
    fn from_sections(config: &Config, database: DatabaseConfig) -> Result<Self> {
        Ok(Self {
            log: config.get::<LogConfig>("log")?,
            scan: config.get::<ScanConfig>("scan")?,
            sync: config.get::<SyncConfig>("sync")?,
            database,
            integrity_check: config
                .get::<IntegrityCheckConfig>("integrity_check")
                .unwrap_or_default(),
            delete: config.get::<DeleteConfig>("delete").unwrap_or_default(),
            license: config
                .get::<LicenseConfig>("license")
                .unwrap_or_else(|_| default_license_config()),
            storage: config.get::<StorageConfig>("storage").unwrap_or_default(),
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::error::Error;
    use url::ParseError;

    const BASE_CONFIG: &str = r#"
[log]
max_size = 10
max_backups = 2
level = "info"

[scan]
concurrency = 4
include_tags = false

[sync]
is_source_reserved = true
concurrency = 4

[database]
enabled = false
batch_size = 100

[database.clickhouse]
dsn = "http://localhost:8123"
dial_timeout = 10
read_timeout = 30
database = "default"
username = "default"
"#;

    #[test]
    fn storage_hdfs_config_is_role_scoped_and_redacted() {
        let source_secret = "/secrets/source.keytab";
        let destination_secret = "FILE:/secrets/destination.ccache";
        let contents = format!(
            "{BASE_CONFIG}\n[storage.source.hdfs]\nconfig_dir = \"/etc/hadoop/source\"\nexpected_namenode_principals = [\"nn/source.example.com@EXAMPLE.COM\"]\n\
             [storage.source.hdfs.kerberos]\nkeytab = \"{source_secret}\"\n\
             [storage.destination.hdfs]\nconfig_dir = \"/etc/hadoop/destination\"\n\
             [storage.destination.hdfs.kerberos]\ncache = \"{destination_secret}\"\n"
        );
        let raw = Config::builder()
            .add_source(File::from_str(&contents, FileFormat::Toml))
            .build()
            .unwrap();
        let config = AppConfig::try_from(raw).unwrap();

        assert_eq!(
            config.storage.source.hdfs.as_ref().unwrap().config_dir.as_deref(),
            Some(Path::new("/etc/hadoop/source"))
        );
        assert_eq!(
            config.storage.destination.hdfs.as_ref().unwrap().config_dir.as_deref(),
            Some(Path::new("/etc/hadoop/destination"))
        );
        assert_eq!(
            config
                .storage
                .source
                .hdfs
                .as_ref()
                .unwrap()
                .expected_namenode_principals
                .as_deref(),
            Some(["nn/source.example.com@EXAMPLE.COM".to_string()].as_slice())
        );
        assert!(
            config
                .storage
                .destination
                .hdfs
                .as_ref()
                .unwrap()
                .expected_namenode_principals
                .is_none()
        );
        let debug = format!("{:?}", config.storage);
        assert!(!debug.contains("nn/source.example.com@EXAMPLE.COM"));
        assert!(!debug.contains(source_secret));
        assert!(!debug.contains(destination_secret));
        assert!(debug.contains("<redacted>"));
    }

    #[test]
    fn storage_config_defaults_to_no_backend_credentials() {
        let raw = Config::builder()
            .add_source(File::from_str(BASE_CONFIG, FileFormat::Toml))
            .build()
            .unwrap();
        let config = AppConfig::try_from(raw).unwrap();

        assert!(config.storage.source.hdfs.is_none());
        assert!(config.storage.destination.hdfs.is_none());
    }

    #[test]
    fn embedded_clickhouse_defaults_and_explicit_modes_are_validated() {
        let raw = Config::builder()
            .add_source(File::from_str(
                include_str!("../../cli/src/resources/default_config.toml"),
                FileFormat::Toml,
            ))
            .build()
            .unwrap();
        let mut config = AppConfig::try_from(raw).unwrap();
        assert_eq!(config.database.batch_size, DEFAULT_DATABASE_BATCH_SIZE);
        assert_eq!(config.database.clickhouse.mode, ClickHouseMode::Single);
        config.database.enabled = true;
        assert!(config.validate().is_ok());
        config.database.clickhouse.cluster = Some("test_cluster".into());
        assert!(config.validate().is_err());
        config.database.clickhouse.mode = ClickHouseMode::Cluster;
        assert!(config.validate().is_ok());
        for name in ["", " ", "x;DROP", "x/y"] {
            config.database.clickhouse.cluster = Some(name.into());
            assert!(config.validate().is_err());
        }
        let invalid = BASE_CONFIG.replace("[database.clickhouse]", "[database.clickhouse]\nmode = \"typo\"");
        let raw = Config::builder()
            .add_source(File::from_str(&invalid, FileFormat::Toml))
            .build()
            .unwrap();
        assert!(AppConfig::try_from(raw).is_err());
    }

    #[test]
    fn path_shards_require_a_cluster_and_three_distinct_http_origins() {
        let load = |mode: &str, third: &str| {
            let source = format!(
                r#"
                {mode}
                dsn="http://one:8123"
                username="u"
                database="new_layout"
                dial_timeout=10
                read_timeout=30
                path_shard_dsns=["http://one:8123","http://two:8123","{third}"]
            "#
            );
            Config::builder()
                .add_source(File::from_str(&source, FileFormat::Toml))
                .build()
                .unwrap()
                .try_deserialize::<ClickhouseConfig>()
                .unwrap()
        };
        let cluster = "mode='cluster'\ncluster='measure'";
        let error = load(cluster, "http://user:secret@[bad").cluster_name().unwrap_err();
        assert!(error.source().is_some_and(|cause| cause.is::<ParseError>()));
        assert!(!error.to_string().contains("secret"));
        assert!(load(cluster, "http://two:8123").cluster_name().is_err());
        assert!(load(cluster, "https://three:8123").cluster_name().is_err());
        let cfg = load(cluster, "http://three:8123");
        assert_eq!(cfg.cluster_name().unwrap(), Some("measure"));
        assert!(!format!("{cfg:?}").contains("three"));
        assert!(load("mode='single'", "http://three:8123").cluster_name().is_err());
    }

    #[test]
    fn clickhouse_debug_redacts_password() {
        let config = ClickhouseConfig {
            path_shard_dsns: None,
            mode: Default::default(),
            cluster: None,
            dsn: "http://dsn-user:dsn-secret@clickhouse.internal".to_string(),
            dial_timeout: 10,
            read_timeout: 30,
            database: "deepsync".to_string(),
            username: "writer".to_string(),
            password: Some("decrypted-secret".to_string()),
        };

        let debug = format!("{config:?}");

        assert!(debug.contains("[REDACTED]"));
        assert!(!debug.contains("decrypted-secret"));
        assert!(!debug.contains("dsn-secret"));
    }

    #[test]
    fn hdfs_kerberos_requires_a_non_empty_credential_source() {
        let contents =
            format!("{BASE_CONFIG}\n[storage.source.hdfs.kerberos]\nprincipal = \"hdfs/user@EXAMPLE.COM\"\n");
        let raw = Config::builder()
            .add_source(File::from_str(&contents, FileFormat::Toml))
            .build()
            .unwrap();
        let config = AppConfig::try_from(raw).unwrap();

        let error = config.validate().unwrap_err().to_string();
        assert!(error.contains("storage.source.hdfs.kerberos"));
        assert!(!error.contains("hdfs/user@EXAMPLE.COM"));
    }

    #[test]
    fn connection_config_reads_updates_while_tasks_keep_their_snapshots() -> Result<()> {
        AppConfig::init(Some(BASE_CONFIG), None, Default::default())?;
        let started_task = AppConfig::fetch()?;
        let current_batch_size = started_task.database.batch_size.saturating_add(1);
        let updated_hdfs = HdfsClientConfig {
            config_dir: Some(PathBuf::from("/etc/role-config")),
            ..HdfsClientConfig::default()
        };

        AppConfig::override_with(|config| {
            config.database.batch_size = current_batch_size;
            config.storage.source.hdfs = Some(updated_hdfs);
        })?;

        assert_ne!(started_task.database.batch_size, current_batch_size);
        assert!(started_task.storage.source.hdfs.is_none());
        assert_eq!(AppConfig::fetch_database()?.batch_size, current_batch_size);
        let latest_storage = AppConfig::fetch_storage()?;
        assert_eq!(
            latest_storage
                .source
                .hdfs
                .as_ref()
                .and_then(|hdfs| hdfs.config_dir.as_deref()),
            Some(Path::new("/etc/role-config"))
        );
        Ok(())
    }

    #[test]
    fn hdfs_validation_never_echoes_secret_values() {
        let secret_keytab = "/private/a-very-secret.keytab";
        let contents = format!(
            "{BASE_CONFIG}\n[storage.destination.hdfs]\nconfig_dir = \"/etc/hadoop\"\n\
             [storage.destination.hdfs.overrides]\nfs_defaultFS = \"secret-namenode.internal\"\n\
             [storage.destination.hdfs.kerberos]\nprincipal = \"\"\nkeytab = \"{secret_keytab}\"\n"
        );
        let raw = Config::builder()
            .add_source(File::from_str(&contents, FileFormat::Toml))
            .build()
            .unwrap();
        let config = AppConfig::try_from(raw).unwrap();

        let error = config.validate().unwrap_err().to_string();
        assert!(error.contains("storage.destination.hdfs.kerberos.principal"));
        assert!(!error.contains(secret_keytab));
        assert!(!error.contains("secret-namenode.internal"));
    }
}
