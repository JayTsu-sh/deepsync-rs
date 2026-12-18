use crate::error::{Result, WebError};
use reqwest::{Client, Response, StatusCode};
use std::time::Duration;

fn connection_error(source: reqwest::Error) -> WebError {
    let message = if source.is_timeout() {
        "ClickHouse 连接或响应超时"
    } else if source.is_connect() {
        "无法连接 ClickHouse，请检查网络、地址和端口"
    } else if matches!(source.status(), Some(StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN)) {
        "ClickHouse 认证或授权失败，请检查账号和权限"
    } else {
        "ClickHouse 连通性检查失败，请检查数据库配置和服务状态"
    };
    WebError::ClickHouseRequestFailed {
        message,
        source: source.without_url(),
    }
}

/// 测试 `ClickHouse` 连通性（`SELECT 1`），不读取可能包含敏感信息的错误正文。
pub async fn test_connectivity(dsn: &str, username: &str, password: &str, database: &str) -> Result<()> {
    let client = Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(connection_error)?;
    let query_url = format!("{}/?query=SELECT+1", dsn.trim_end_matches('/'));
    let response = client
        .get(query_url)
        .basic_auth(username, Some(password))
        .header("X-ClickHouse-Database", database)
        .send()
        .await
        .and_then(Response::error_for_status)
        .map_err(connection_error)?;
    if !response.status().is_success() {
        return Err(WebError::ConnectionTestFailed("ClickHouse 返回了非预期的响应".into()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn unreachable_and_silent_servers_keep_distinct_causes() -> io::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let dsn = format!("http://{}", listener.local_addr()?);
        let check = || test_connectivity(&dsn, "default", "", "default");
        assert!(
            matches!(check().await, Err(WebError::ClickHouseRequestFailed { source, message })
            if source.is_timeout() && message.contains("超时"))
        );
        drop(listener);
        assert!(
            matches!(check().await, Err(WebError::ClickHouseRequestFailed { source, message })
            if source.is_connect() && message.contains("网络"))
        );
        Ok(())
    }
}
