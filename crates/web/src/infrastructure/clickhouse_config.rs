//! Web 配置到统一 ClickHouse 配置的转换；业务模块不推断部署模式。
use crate::{
    domain::repository::{ConfigRepository, DatabaseLocation},
    error::{Result, WebError},
};
use app::error::AppError;
use db::scan::ScanStore;
use reqwest::Url;
use serde_json::Value;
use sqlx::SqlitePool;
use tokio_util::sync::CancellationToken;
use utils::app_config::{AppConfig, ClickHouseMode, ClickhouseConfig, DEFAULT_DATABASE_BATCH_SIZE};

pub(crate) struct ChConfig {
    pub connection: ClickhouseConfig,
    pub batch_size: u32,
}

fn value(raw: &str) -> String {
    serde_json::from_str::<String>(raw).unwrap_or_else(|_| raw.to_owned())
}

pub(crate) fn parse_ch_config(all: &[(String, String)]) -> Result<Option<ChConfig>> {
    let raw = |key: &str| all.iter().find(|(k, _)| k == key).map(|(_, raw)| raw.as_str());
    let get = |key: &str| raw(key).map(value);
    // 页面用空字符串清除分片入口，其他值必须直接是数组。
    let path_shard_dsns = raw("clickhouse_path_shard_dsns")
        .filter(|text| !value(text).trim().is_empty())
        .map(|text| serde_json::from_str(text).map_err(WebError::InvalidShardDsns))
        .transpose()?;
    let Some(host) = get("clickhouse_host").filter(|host| !host.trim().is_empty()) else {
        if path_shard_dsns.is_some() {
            return Err(WebError::ValidationError("分片入口需要同时配置 ClickHouse 主机".into()));
        }
        return Ok(None);
    };
    let port: u16 = get("clickhouse_port")
        .unwrap_or_else(|| "8123".into())
        .parse()
        .map_err(|_| WebError::ValidationError("clickhouse_port 必须是有效端口号".into()))?;
    if port == 0 {
        return Err(WebError::ValidationError("clickhouse_port 必须大于 0".into()));
    }
    // 驱动首次查询时才解析 URL。绑定前检查完整地址，保留原始大小写和显式端口。
    let dsn = format!("http://{host}:{port}");
    if host.contains(['/', '\\', '?', '#', '@']) || host.chars().any(|ch| ch.is_whitespace() || ch.is_control()) {
        return Err(WebError::ValidationError(
            "请填写有效的 ClickHouse 主机，端口应单独设置".into(),
        ));
    }
    Url::parse(&dsn).map_err(WebError::InvalidClickHouseHost)?;
    let batch_size = get("clickhouse_batch_size")
        .map_or(Ok(DEFAULT_DATABASE_BATCH_SIZE), |size| size.parse::<u32>())
        .map_err(|_| WebError::ValidationError("clickhouse_batch_size 必须是正整数".into()))?;
    if batch_size == 0 {
        return Err(WebError::ValidationError("clickhouse_batch_size 必须大于 0".into()));
    }
    let mode: ClickHouseMode =
        serde_json::from_value(Value::String(get("clickhouse_mode").unwrap_or_else(|| "single".into())))
            .map_err(|_| WebError::ValidationError("clickhouse_mode 必须是 single 或 cluster".into()))?;
    let connection = ClickhouseConfig {
        path_shard_dsns,
        mode,
        cluster: get("clickhouse_cluster")
            .map(|name| name.trim().to_owned())
            .filter(|name| !name.is_empty()),
        dsn,
        username: get("clickhouse_user").unwrap_or_else(|| "default".into()),
        password: get("clickhouse_password").filter(|password| !password.is_empty()),
        database: get("clickhouse_database").unwrap_or_else(|| "default".into()),
        dial_timeout: 10,
        read_timeout: 30,
    };
    for text in [&connection.username, &connection.database] {
        if text.contains(['\n', '\r', '\0']) {
            return Err(WebError::ValidationError(
                "ClickHouse 用户名或数据库包含非法字符".into(),
            ));
        }
    }
    connection.cluster_name().map_err(WebError::ClickHouseConfigInvalid)?;
    Ok(Some(ChConfig { connection, batch_size }))
}

pub(crate) async fn load_ch_config(repository: &dyn ConfigRepository) -> Result<Option<ChConfig>> {
    parse_ch_config(&repository.get_all().await?)
}

pub(crate) async fn apply_db_config_from_sqlite(repository: &dyn ConfigRepository) -> Result<Option<ChConfig>> {
    let Some(config) = load_ch_config(repository).await? else {
        return Ok(None);
    };
    apply_ch_config(&config)?;
    Ok(Some(config))
}

impl ChConfig {
    fn apply(&self, app: &mut AppConfig) {
        app.database.enabled = true;
        app.database.batch_size = self.batch_size;
        app.database.clickhouse = self.connection.clone();
    }
}

/// 只取已验证的定位字段。凭据轮换、批次大小变更不改变数据归属。
pub(crate) fn database_location(config: &ClickhouseConfig) -> serde_json::Result<DatabaseLocation> {
    serde_json::to_string(&(
        &config.dsn,
        &config.database,
        config.mode,
        &config.cluster,
        &config.path_shard_dsns,
    ))
    .map(DatabaseLocation)
}

/// 任务一次性读取 SQLite 配置，不覆盖其他执行看到的进程快照。
pub(crate) async fn execution_config(repository: &dyn ConfigRepository) -> Result<AppConfig> {
    let config = load_ch_config(repository)
        .await?
        .ok_or_else(|| WebError::ValidationError("请先在系统设置中配置 ClickHouse".into()))?;
    let mut snapshot = AppConfig::fetch()?;
    config.apply(&mut snapshot);
    Ok(snapshot)
}

pub(crate) fn apply_ch_config(config: &ChConfig) -> Result<()> {
    AppConfig::override_with(|app| config.apply(app))?;
    Ok(())
}

/// 仅迁移旧 SQLite 配置一次；新配置始终由显式 mode 决定部署方式。
pub(crate) async fn migrate_mode(pool: &SqlitePool) -> Result<()> {
    let cluster: Option<String> =
        sqlx::query_scalar("SELECT value_json FROM system_config WHERE key='clickhouse_cluster'")
            .fetch_optional(pool)
            .await?;
    let mode = if cluster.is_some_and(|raw| !value(&raw).trim().is_empty()) {
        "cluster"
    } else {
        "single"
    };
    sqlx::query("INSERT OR IGNORE INTO system_config (key,value_json) VALUES ('clickhouse_mode',?)")
        .bind(serde_json::to_string(mode)?)
        .execute(pool)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{body::to_bytes, http::StatusCode, response::IntoResponse};
    use sqlx::sqlite::SqlitePoolOptions;
    use std::error::Error as StdError;
    use std::str::FromStr;

    #[test]
    fn task_config_does_not_follow_later_database_changes() -> Result<()> {
        let mut defaults = AppConfig::load(
            Some(include_str!("../../../cli/src/resources/default_config.toml")),
            None,
        )?;
        let mut first = defaults.clone();
        let mut config =
            parse_ch_config(&settings("single", ""))?.ok_or_else(|| WebError::ValidationError("fixture".into()))?;
        config.apply(&mut first);
        config.connection.database = "next".into();
        config.apply(&mut defaults);
        assert_ne!(
            first.database.clickhouse.database,
            defaults.database.clickhouse.database
        );
        assert_eq!(defaults.database.clickhouse.database, "next");
        Ok(())
    }

    fn settings(mode: &str, cluster: &str) -> Vec<(String, String)> {
        [
            ("clickhouse_host", "localhost"),
            ("clickhouse_mode", mode),
            ("clickhouse_cluster", cluster),
        ]
        .into_iter()
        .map(|(key, text)| (key.into(), text.into()))
        .collect()
    }

    #[test]
    fn path_shard_settings_preserve_order_and_require_three_cluster_origins() -> Result<()> {
        let key = "clickhouse_path_shard_dsns";
        let origins = r#"["http://z:8123","http://a:8123","http://b:8123"]"#;
        let mut all = settings("cluster", "test_cluster");
        all.push((key.into(), origins.into()));
        let config = parse_ch_config(&all)?.ok_or_else(|| WebError::ValidationError("missing fixture".into()))?;
        assert_eq!(config.connection.path_shard_dsns, Some(serde_json::from_str(origins)?));
        all.pop();
        all.push((key.into(), r#"["http://a"]"#.into()));
        assert!(parse_ch_config(&all).is_err());
        let mut single = settings("single", "");
        single.push((key.into(), origins.into()));
        assert!(parse_ch_config(&single).is_err());
        Ok(())
    }

    #[test]
    fn mode_and_batch_are_validated_before_applying_settings() -> Result<()> {
        let single = parse_ch_config(&settings("single", ""))?
            .ok_or_else(|| WebError::ValidationError("missing fixture".into()))?;
        assert_eq!(single.batch_size, 100_000);
        assert_eq!(single.connection.cluster_name()?, None);
        let cluster = parse_ch_config(&settings("cluster", "test_cluster"))?
            .ok_or_else(|| WebError::ValidationError("missing fixture".into()))?;
        assert_eq!(cluster.connection.cluster_name()?, Some("test_cluster"));
        for (mode, name) in [
            ("single", "cluster"),
            ("cluster", ""),
            ("cluster", "x;DROP"),
            ("typo", ""),
        ] {
            assert!(parse_ch_config(&settings(mode, name)).is_err());
        }
        for size in ["0", "-1", "wrong"] {
            let mut all = settings("single", "");
            all.push(("clickhouse_batch_size".into(), size.into()));
            assert!(parse_ch_config(&all).is_err());
        }
        Ok(())
    }

    #[tokio::test]
    async fn invalid_host_preserves_parse_error_and_redacts_response()
    -> std::result::Result<(), Box<dyn StdError + Send + Sync>> {
        let Err(error) = parse_ch_config(&[("clickhouse_host".into(), "[:::]".into())]) else {
            panic!("非法 IPv6 主机不能通过校验")
        };
        assert!(error.source().ok_or("缺少 URL 解析错误")?.is::<<Url as FromStr>::Err>());
        let response = error.into_response();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = to_bytes(response.into_body(), 4096).await?;
        let json: Value = serde_json::from_slice(&body)?;
        assert_eq!(
            json["error"],
            "Validation error: 请填写有效的 ClickHouse 主机，端口应单独设置"
        );
        Ok(())
    }

    #[tokio::test]
    async fn invalid_shard_array_preserves_json_source_and_redacts_response()
    -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mut all = settings("cluster", "test_cluster");
        all.push((
            "clickhouse_path_shard_dsns".into(),
            r#""http://user:secret@host""#.into(),
        ));
        let Err(error) = parse_ch_config(&all) else {
            panic!("分片配置必须是数组")
        };
        assert!(StdError::source(&error).is_some_and(|e| e.is::<serde_json::Error>()));
        let response = error.into_response();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = to_bytes(response.into_body(), 4096).await?;
        let json: serde_json::Value = serde_json::from_slice(&body)?;
        assert_eq!(
            json["error"],
            "Validation error: clickhouse_path_shard_dsns 必须是包含三个分片入口的 JSON 数组"
        );
        Ok(())
    }

    #[tokio::test]
    async fn missing_cluster_name_is_an_actionable_bad_request()
    -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let Err(error) = parse_ch_config(&settings("cluster", "")) else {
            panic!("invalid fixture accepted")
        };
        assert!(StdError::source(&error).is_some());
        let response = error.into_response();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = to_bytes(response.into_body(), 4096).await?;
        let json: serde_json::Value = serde_json::from_slice(&body)?;
        assert!(
            json["error"]
                .as_str()
                .is_some_and(|message| message.contains("cluster") && message.contains("名称"))
        );
        Ok(())
    }

    #[tokio::test]
    async fn legacy_mode_migration_runs_once_and_preserves_explicit_selection() -> Result<()> {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await?;
        sqlx::query("CREATE TABLE system_config (key TEXT PRIMARY KEY, value_json TEXT NOT NULL)")
            .execute(&pool)
            .await?;
        sqlx::query("INSERT INTO system_config VALUES ('clickhouse_cluster','\"old_cluster\"')")
            .execute(&pool)
            .await?;
        migrate_mode(&pool).await?;
        let first: String = sqlx::query_scalar("SELECT value_json FROM system_config WHERE key='clickhouse_mode'")
            .fetch_one(&pool)
            .await?;
        assert_eq!(first, "\"cluster\"");
        sqlx::query("UPDATE system_config SET value_json='\"single\"' WHERE key='clickhouse_mode'")
            .execute(&pool)
            .await?;
        migrate_mode(&pool).await?;
        let second: String = sqlx::query_scalar("SELECT value_json FROM system_config WHERE key='clickhouse_mode'")
            .fetch_one(&pool)
            .await?;
        assert_eq!(second, "\"single\"");
        Ok(())
    }
}

/// 绑定前只有只读请求。已返回的服务端错误优先于同时到达的取消。
pub(crate) async fn preflight_binding(
    config: &ClickhouseConfig, job_id: &str, scan: bool, cancel: &CancellationToken,
) -> Result<()> {
    let check = ScanStore::preflight_binding(config, job_id, scan).map_err(WebError::DatabasePreflight)?;
    tokio::select! {
        biased;
        result = check => result.map_err(WebError::DatabasePreflight),
        () = cancel.cancelled() => Err(AppError::ObservationScanCancelled.into()),
    }
}
