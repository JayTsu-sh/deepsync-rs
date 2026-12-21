#![allow(clippy::unwrap_used)]

use axum::{Json, extract::State, http::StatusCode, response::IntoResponse};
use web::{
    api::{
        config_handler::{get_config, update_config},
        state::AppState,
    },
    error::Result,
};

use serde_json::{Value, json};
use sqlx::sqlite::SqlitePoolOptions;
use utils::app_config::AppConfig;

#[tokio::test]
async fn shard_array_round_trips_across_settings_updates() -> Result<()> {
    AppConfig::init(
        Some(include_str!("../../cli/src/resources/default_config.toml")),
        None,
        Default::default(),
    )?;
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    sqlx::raw_sql(include_str!("../src/migrations/001_init.sql"))
        .execute(&pool)
        .await?;
    let state = State(AppState::new(pool));
    let key = "clickhouse_path_shard_dsns";
    let origins = json!(["http://z:8123", "http://a:8123", "http://b:8123"]);
    let save = async |updates: Value| {
        update_config(
            state.clone(),
            Json(serde_json::from_value(json!({"updates": updates}))?),
        )
        .await
        .map(|Json(())| ())
    };
    let duplicate = json!(["http://a:8123", "http://a:8123", "http://a:8123"]);
    let error = save(json!([{"key":key,"value":duplicate}])).await.unwrap_err();
    assert_eq!(error.into_response().status(), StatusCode::BAD_REQUEST);
    assert!(
        !get_config(state.clone())
            .await?
            .0
            .items
            .iter()
            .any(|item| item.key == key)
    );
    let wrapped = json!([{"key":key,"value":origins.to_string()}]);
    let error = save(wrapped.clone()).await.unwrap_err();
    assert_eq!(error.into_response().status(), StatusCode::BAD_REQUEST);
    save(json!([
        {"key":"clickhouse_host","value":"localhost"},
        {"key":"clickhouse_mode","value":"cluster"},
        {"key":"clickhouse_cluster","value":"test_cluster"},
        {"key":key,"value":origins}
    ]))
    .await?;
    let read = || async {
        let Json(view) = get_config(state.clone()).await?;
        Result::Ok(
            view.items
                .into_iter()
                .find(|item| item.key == key)
                .map(|item| item.value),
        )
    };
    assert_eq!(read().await?, Some(origins.clone()));
    let error = save(wrapped).await.unwrap_err();
    assert_eq!(error.into_response().status(), StatusCode::BAD_REQUEST);
    save(json!([{"key":"clickhouse_batch_size","value":1234}])).await?;
    assert_eq!(read().await?, Some(origins));
    save(json!([{"key":key,"value":""}])).await?;
    assert_eq!(read().await?, Some(json!("")));
    Ok(())
}
