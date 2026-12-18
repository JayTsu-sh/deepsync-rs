use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use tracing::warn;

use crate::domain::repository::ConfigRepository;
use crate::error::Result;
use crate::infrastructure::clickhouse_client;
use crate::infrastructure::clickhouse_config::{apply_ch_config, apply_db_config_from_sqlite, parse_ch_config};

#[derive(Debug, Serialize)]
pub struct ConfigView {
    pub items: Vec<ConfigItem>,
}

#[derive(Debug, Serialize)]
pub struct ConfigItem {
    pub key: String,
    pub value: serde_json::Value,
}

#[derive(Debug, Deserialize)]
pub struct ConfigUpdate {
    pub key: String,
    pub value: serde_json::Value,
}

/// 配置管理服务
pub struct ConfigService {
    config_repo: Arc<dyn ConfigRepository>,
    updates: Mutex<()>,
}

impl ConfigService {
    pub fn new(config_repo: Arc<dyn ConfigRepository>) -> Self {
        Self {
            config_repo,
            updates: Mutex::new(()),
        }
    }

    /// 获取所有配置项
    pub async fn get_config(&self) -> Result<ConfigView> {
        let all: Vec<(String, String)> = self.config_repo.get_all().await?;
        let items = all
            .into_iter()
            .map(|(key, value_json)| {
                let value = serde_json::from_str(&value_json).unwrap_or(serde_json::Value::String(value_json));
                ConfigItem { key, value }
            })
            .collect();

        Ok(ConfigView { items })
    }

    /// 批量更新配置项，并处理副作用（日志级别重载、数据库配置应用）
    pub async fn update_config(&self, updates: &[ConfigUpdate]) -> Result<()> {
        let _update = self.updates.lock().await;
        let values: Vec<(String, String)> = updates
            .iter()
            .map(|update| Ok((update.key.clone(), serde_json::to_string(&update.value)?)))
            .collect::<Result<_>>()?;
        let clickhouse_changed = updates.iter().any(|update| update.key.starts_with("clickhouse_"));
        let config = if clickhouse_changed {
            let mut merged = self.config_repo.get_all().await?;
            for (key, value) in &values {
                merged.retain(|(old, _)| old != key);
                merged.push((key.clone(), value.clone()));
            }
            parse_ch_config(&merged)?
        } else {
            None
        };
        self.config_repo.set_many(&values).await?;
        // 应用已经校验并提交的同一快照，不能重读另一轮更新。
        if let Some(config) = config {
            apply_ch_config(&config)?;
        }

        // 如果更新了日志级别，动态应用到运行中的日志系统
        if let Some(log_update) = updates.iter().find(|u| u.key == "log.level")
            && let Some(level) = log_update.value.as_str()
            && let Err(e) = utils::logger::reload_log_level(level)
        {
            warn!("Failed to reload log level: {e}");
        }

        Ok(())
    }

    /// 测试 `ClickHouse` 连通性
    pub async fn test_clickhouse(&self, dsn: &str, username: &str, password: &str, database: &str) -> Result<()> {
        clickhouse_client::test_connectivity(dsn, username, password, database).await
    }

    /// 启动时从 `SQLite` 加载已保存的配置并应用（日志级别 + `ClickHouse` 配置）
    pub async fn apply_saved_config(&self) {
        // 应用日志级别
        if let Ok(Some(level_json)) = self.config_repo.get("log.level").await {
            let level = serde_json::from_str::<String>(&level_json).unwrap_or(level_json);
            if !level.is_empty() {
                match utils::logger::reload_log_level(&level) {
                    Ok(()) => tracing::info!("Applied saved log level from SQLite: {level}"),
                    Err(e) => warn!("Failed to apply saved log level '{level}': {e}"),
                }
            }
        }

        // 应用 ClickHouse 配置
        if let Err(e) = apply_db_config_from_sqlite(self.config_repo.as_ref()).await {
            warn!("Failed to apply saved ClickHouse config: {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::infrastructure::config_repo::SqliteConfigRepo;
    use axum::{http::StatusCode, response::IntoResponse};
    use sqlx::sqlite::SqlitePoolOptions;

    #[tokio::test]
    async fn invalid_host_rejects_entire_settings_update()
    -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await?;
        sqlx::raw_sql(include_str!("../migrations/001_init.sql"))
            .execute(&pool)
            .await?;
        let repo = Arc::new(SqliteConfigRepo::new(pool));
        repo.set_many(&[
            ("clickhouse_host".into(), "\"db.example\"".into()),
            ("clickhouse_port".into(), "8123".into()),
        ])
        .await?;
        let service = ConfigService::new(repo);
        for host in [
            "db\\private-test",
            "bad host",
            "localhost:8123",
            "[:::]",
            "db\tname",
            "db\u{001f}",
        ] {
            let result = service
                .update_config(&[
                    ConfigUpdate {
                        key: "clickhouse_host".into(),
                        value: host.into(),
                    },
                    ConfigUpdate {
                        key: "clickhouse_port".into(),
                        value: 9000.into(),
                    },
                ])
                .await;
            assert_eq!(result.into_response().status(), StatusCode::BAD_REQUEST);
            let config = service.get_config().await?;
            assert!(
                config
                    .items
                    .iter()
                    .any(|item| item.key == "clickhouse_host" && item.value == "db.example")
            );
            assert!(
                config
                    .items
                    .iter()
                    .any(|item| item.key == "clickhouse_port" && item.value == 8123)
            );
        }
        Ok(())
    }
}
