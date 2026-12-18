use crate::domain::storage_failure::StorageFailureDetail;
use async_trait::async_trait;
use chrono::Utc;
use sqlx::SqlitePool;

use crate::domain::endpoint::Endpoint;
use crate::domain::execution::{ExecutionStats, ExecutionType, LogLevel, TaskExecution, TaskLog};
use crate::domain::repository::{DatabaseLocation, ExecutionRepository};
use crate::domain::task::{MigrationTask, TaskStatus};
use crate::error::{Result, WebError};
use crate::infrastructure::db::parse_rfc3339;

pub struct SqliteExecutionRepo {
    pool: SqlitePool,
}

impl SqliteExecutionRepo {
    pub fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }
}

pub(super) async fn verify_location(
    connection: &mut sqlx::SqliteConnection, task_id: &str, location: &DatabaseLocation, operation: &str,
) -> Result<()> {
    if sqlx::query("SELECT 1 FROM task_databases WHERE task_id=? AND location=?")
        .bind(task_id)
        .bind(&location.0)
        .fetch_optional(connection)
        .await?
        .is_none()
    {
        return Err(WebError::InvalidTaskState {
            status: "无法确认任务的 ClickHouse 归属，请恢复首次执行的数据库配置".into(),
            operation: operation.into(),
        });
    }
    Ok(())
}

// 首次启动可产生部分结果。后续只有成功收尾才可改变基线归属。
// 端点版本在启动时核验，运行期间更新受同一数据库的写事务保护。
async fn bind_scan_source(connection: &mut sqlx::SqliteConnection, task_id: &str, completed: bool) -> Result<()> {
    sqlx::query(
        "INSERT INTO task_scan_sources(task_id,endpoint_id,path_id,source_version)
         SELECT t.id,e.id,t.source_path_id,e.updated_at
         FROM migration_tasks t JOIN endpoints e ON e.id=t.source_endpoint_id
         WHERE t.id=? AND t.task_type='scan' AND (t.started_at IS NULL OR ?)
         ON CONFLICT(task_id) DO UPDATE SET endpoint_id=excluded.endpoint_id,
         path_id=excluded.path_id,source_version=excluded.source_version",
    )
    .bind(task_id)
    .bind(completed)
    .execute(connection)
    .await?;
    Ok(())
}

#[async_trait]
impl ExecutionRepository for SqliteExecutionRepo {
    async fn matches_scan_source(&self, task: &MigrationTask, endpoint: &Endpoint) -> Result<bool> {
        let version: Option<String> = sqlx::query_scalar(
            "SELECT source_version FROM task_scan_sources WHERE task_id=? AND endpoint_id=? AND path_id IS ?",
        )
        .bind(&task.id)
        .bind(&endpoint.id)
        .bind(&task.source_path_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(version.as_deref().map(parse_rfc3339).transpose()? == Some(endpoint.updated_at))
    }

    async fn begin_delete(&self, task_id: &str, location: &DatabaseLocation) -> Result<()> {
        // 在第一条破坏性语句之前提交。清理结果不明时，重启也只能重试删除。
        let mut tx = self.pool.begin().await?;
        verify_location(&mut tx, task_id, location, "delete").await?;
        let updated = sqlx::query("UPDATE migration_tasks SET status='deleting' WHERE id=? AND status!='running'")
            .bind(task_id)
            .execute(&mut *tx)
            .await?;
        if updated.rows_affected() != 1 {
            return Err(WebError::InvalidTaskState {
                status: "running or missing".into(),
                operation: "delete".into(),
            });
        }
        tx.commit().await?;
        Ok(())
    }

    async fn start(
        &self, execution: &TaskExecution, location: &DatabaseLocation, source_version: chrono::DateTime<chrono::Utc>,
        dest_version: Option<chrono::DateTime<chrono::Utc>>,
    ) -> Result<bool> {
        let started = execution.started_at.to_rfc3339();
        let mut tx = self.pool.begin().await?;
        sqlx::query("INSERT INTO task_databases(task_id,location) SELECT id,? FROM migration_tasks WHERE id=? AND started_at IS NULL")
            .bind(&location.0).bind(&execution.task_id).execute(&mut *tx).await?;
        verify_location(&mut tx, &execution.task_id, location, "start").await?;
        bind_scan_source(&mut tx, &execution.task_id, false).await?;
        sqlx::query(
            "INSERT INTO task_executions (id,task_id,execution_type,status,started_at) VALUES (?,?,?,'running',?)",
        )
        .bind(&execution.id)
        .bind(&execution.task_id)
        .bind(execution.execution_type.as_ref().map(ToString::to_string))
        .bind(&started)
        .execute(&mut *tx)
        .await?;
        // 端点可能在集群预检期间被修改。条件写失败会一并撤销执行记录与首次数据库绑定。
        let reset = sqlx::query_scalar::<_, bool>(
            "UPDATE migration_tasks SET status='running', started_at=?, finished_at=NULL, error_message=NULL, storage_error_json=NULL
             WHERE id=? AND status NOT IN ('running','deleting')
             AND (SELECT updated_at FROM endpoints WHERE id=source_endpoint_id)=?
             AND (SELECT updated_at FROM endpoints WHERE id=dest_endpoint_id) IS ?
             RETURNING task_type='scan' AND coalesce(json_extract(config_json,'$.reset_scan_on_start'),0)"
        )
        .bind(started)
        .bind(&execution.task_id)
        .bind(source_version.to_rfc3339())
        .bind(dest_version.map(|version| version.to_rfc3339()))
        .fetch_optional(&mut *tx).await?
        .ok_or_else(|| WebError::InvalidTaskState {
            status: "running, deleting, missing or endpoint changed".into(),
            operation: "start".into(),
        })?;
        // 续扫可能恢复更早的轮次。进度及排序游标只属于本次执行，诊断批次仍按任务去重。
        sqlx::query("DELETE FROM task_callback_cursor WHERE task_id=?")
            .bind(&execution.task_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM task_progress WHERE task_id=?")
            .bind(&execution.task_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(reset)
    }

    async fn confirm_scan_reset(&self, task_id: &str, execution_id: &str) -> Result<()> {
        // 只更新当前执行的重置位，重复确认幂等，迟到的执行不能清掉下一轮的请求。
        let result = sqlx::query(
            "UPDATE migration_tasks SET config_json=json_set(config_json,'$.reset_scan_on_start',json('false'))
             WHERE id=? AND task_type='scan' AND status='running'
             AND EXISTS(SELECT 1 FROM task_executions e WHERE e.id=? AND e.task_id=migration_tasks.id
                AND e.status='running' AND e.started_at=migration_tasks.started_at AND e.execution_type IS NULL)",
        )
        .bind(task_id)
        .bind(execution_id)
        .execute(&self.pool)
        .await?;
        if result.rows_affected() != 1 {
            return Err(WebError::InvalidTaskState {
                status: "stale or already planned".into(),
                operation: "confirm scan reset".into(),
            });
        }
        Ok(())
    }

    async fn record_plan(&self, id: &str, mode: ExecutionType) -> Result<()> {
        let updated = sqlx::query(
            "UPDATE task_executions SET execution_type=? WHERE id=? AND status='running' AND execution_type IS NULL",
        )
        .bind(mode.to_string())
        .bind(id)
        .execute(&self.pool)
        .await?;
        if updated.rows_affected() == 0 {
            return Err(WebError::InvalidTaskState {
                status: "plan unavailable or already recorded".into(),
                operation: "record plan".into(),
            });
        }
        Ok(())
    }

    async fn find_by_task_id(&self, task_id: &str) -> Result<Vec<TaskExecution>> {
        let rows = sqlx::query_as::<_, ExecutionRow>(
            "SELECT id, task_id, execution_type, status, started_at, finished_at, stats_json, error_message, storage_error_json FROM task_executions WHERE task_id = ? ORDER BY started_at DESC",
        )
        .bind(task_id)
        .fetch_all(&self.pool)
        .await?;

        rows.into_iter().map(TryInto::try_into).collect()
    }

    async fn find_by_id(&self, id: &str) -> Result<Option<TaskExecution>> {
        let row = sqlx::query_as::<_, ExecutionRow>(
            "SELECT id, task_id, execution_type, status, started_at, finished_at, stats_json, error_message, storage_error_json FROM task_executions WHERE id = ?",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;

        row.map(TryInto::try_into).transpose()
    }

    async fn finish(
        &self, task_id: &str, id: &str, status: TaskStatus, error_msg: Option<&str>,
        storage_error: Option<&StorageFailureDetail>,
    ) -> Result<()> {
        if matches!(status, TaskStatus::Pending | TaskStatus::Running | TaskStatus::Deleting) {
            return Err(WebError::InvalidTaskState {
                status: status.to_string(),
                operation: "finish".into(),
            });
        }
        let completed = status == TaskStatus::Completed;
        let status = status.to_string();
        let finished = Utc::now().to_rfc3339();
        let detail = storage_error.map(serde_json::to_string).transpose()?;
        let mut tx = self.pool.begin().await?;
        let task = sqlx::query("UPDATE migration_tasks SET status=?, finished_at=?, error_message=?, storage_error_json=? WHERE id=? AND status='running'")
            .bind(&status).bind(&finished).bind(error_msg).bind(&detail).bind(task_id).execute(&mut *tx).await?;
        if task.rows_affected() != 1 {
            return Err(WebError::InvalidTaskState {
                status: "not running".into(),
                operation: "finish".into(),
            });
        }
        // 不覆盖回调写入的 stats_json。迟到的旧执行必须回滚上面的任务更新。
        let execution = sqlx::query("UPDATE task_executions SET status=?, finished_at=?, error_message=?, storage_error_json=? WHERE id=? AND task_id=? AND status='running'")
            .bind(status).bind(finished).bind(error_msg).bind(detail).bind(id).bind(task_id).execute(&mut *tx).await?;
        if execution.rows_affected() != 1 {
            return Err(WebError::ExecutionNotFound(id.to_owned()));
        }
        if completed {
            bind_scan_source(&mut tx, task_id, true).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn save_log(&self, log: &TaskLog) -> Result<()> {
        let level = log.level.to_string();
        let created_at = log.created_at.to_rfc3339();

        sqlx::query(
            "INSERT INTO task_logs (id, execution_id, level, message, file_path, created_at) VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(&log.id)
        .bind(&log.execution_id)
        .bind(&level)
        .bind(&log.message)
        .bind(&log.file_path)
        .bind(&created_at)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn delete_by_id(&self, id: &str) -> Result<()> {
        let mut tx = self.pool.begin().await?;

        // 父任务状态和执行状态由同一条写语句判断，关联日志通过外键级联删除。
        let result = sqlx::query(
            "DELETE FROM task_executions WHERE id=? AND status!='running'
             AND EXISTS (SELECT 1 FROM migration_tasks WHERE id=task_executions.task_id AND status!='deleting')",
        )
        .bind(id)
        .execute(&mut *tx)
        .await?;
        if result.rows_affected() == 0 {
            let status = sqlx::query_scalar(
                "SELECT CASE WHEN t.status='deleting' THEN t.status ELSE e.status END
                 FROM task_executions e JOIN migration_tasks t ON t.id=e.task_id WHERE e.id=?",
            )
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| WebError::ExecutionNotFound(id.to_string()))?;
            return Err(WebError::InvalidTaskState {
                status,
                operation: "delete execution".into(),
            });
        }

        tx.commit().await?;
        Ok(())
    }

    async fn find_logs(
        &self, execution_id: &str, level: Option<LogLevel>, offset: u32, limit: u32,
    ) -> Result<Vec<TaskLog>> {
        let level_str = level.map(|l| l.to_string());

        let sql = if level_str.is_some() {
            "SELECT id, execution_id, level, message, file_path, created_at FROM task_logs WHERE execution_id = ? AND level = ? ORDER BY created_at ASC LIMIT ? OFFSET ?"
        } else {
            "SELECT id, execution_id, level, message, file_path, created_at FROM task_logs WHERE execution_id = ? ORDER BY created_at ASC LIMIT ? OFFSET ?"
        };

        let rows = if let Some(ref lvl) = level_str {
            sqlx::query_as::<_, LogRow>(sql)
                .bind(execution_id)
                .bind(lvl)
                .bind(limit)
                .bind(offset)
                .fetch_all(&self.pool)
                .await?
        } else {
            sqlx::query_as::<_, LogRow>(sql)
                .bind(execution_id)
                .bind(limit)
                .bind(offset)
                .fetch_all(&self.pool)
                .await?
        };

        rows.into_iter().map(TryInto::try_into).collect()
    }
}

#[derive(sqlx::FromRow)]
struct ExecutionRow {
    id: String,
    task_id: String,
    execution_type: Option<String>,
    status: String,
    started_at: String,
    finished_at: Option<String>,
    stats_json: Option<String>,
    error_message: Option<String>,
    storage_error_json: Option<String>,
}

impl TryFrom<ExecutionRow> for TaskExecution {
    type Error = WebError;

    #[allow(clippy::similar_names)]
    fn try_from(row: ExecutionRow) -> Result<Self> {
        let execution_type = row
            .execution_type
            .as_deref()
            .map(str::parse)
            .transpose()
            .map_err(WebError::ValidationError)?;
        let status: TaskStatus = row.status.parse().map_err(WebError::ValidationError)?;
        let started_at = parse_rfc3339(&row.started_at)?;
        let finished_at = row.finished_at.as_deref().map(parse_rfc3339).transpose()?;
        let stats: Option<ExecutionStats> = row.stats_json.as_deref().map(serde_json::from_str).transpose()?;

        Ok(TaskExecution {
            id: row.id,
            task_id: row.task_id,
            execution_type,
            status,
            started_at,
            finished_at,
            stats,
            error_message: row.error_message,
            storage_error: row
                .storage_error_json
                .as_deref()
                .map(serde_json::from_str)
                .transpose()?,
        })
    }
}

#[derive(sqlx::FromRow)]
struct LogRow {
    id: String,
    execution_id: String,
    level: String,
    message: String,
    file_path: Option<String>,
    created_at: String,
}

impl TryFrom<LogRow> for TaskLog {
    type Error = WebError;

    fn try_from(row: LogRow) -> Result<Self> {
        let level: LogLevel = row.level.parse().map_err(WebError::ValidationError)?;
        let created_at = parse_rfc3339(&row.created_at)?;

        Ok(TaskLog {
            id: row.id,
            execution_id: row.execution_id,
            level,
            message: row.message,
            file_path: row.file_path,
            created_at,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::repository::DatabaseLocation;
    use crate::domain::repository::TaskRepository;
    use crate::infrastructure::task_repo::SqliteTaskRepo;
    use sqlx::sqlite::SqlitePoolOptions;

    #[tokio::test]
    async fn execution_transition_rolls_back_both_rows_and_rejects_late_completion() -> Result<()> {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await?;
        sqlx::raw_sql(include_str!("../migrations/001_init.sql"))
            .execute(&pool)
            .await?;
        sqlx::raw_sql("INSERT INTO endpoints(id,name,endpoint_type,config_json,updated_at) VALUES('e','local','local','{}','2026-11-02T00:00:00+00:00');
          INSERT INTO migration_tasks(id,name,task_type,source_endpoint_id,config_json,created_at) VALUES('t','scan','scan','e','{}','2026-11-02T00:00:00Z');
          CREATE TRIGGER fail_start BEFORE UPDATE ON migration_tasks BEGIN SELECT RAISE(ABORT,'start'); END;").execute(&pool).await?;
        let tasks = SqliteTaskRepo::new(pool.clone());
        let executions = SqliteExecutionRepo::new(pool.clone());
        let task = tasks
            .find_by_id("t")
            .await?
            .ok_or_else(|| WebError::TaskNotFound("t".into()))?;
        let first = TaskExecution::start(&task, Some(ExecutionType::Full));
        assert!(
            executions
                .start(&first, &DatabaseLocation("fixture".into()), task.created_at, None)
                .await
                .is_err()
        );
        assert!(executions.find_by_id(&first.id).await?.is_none());
        sqlx::query("DROP TRIGGER fail_start").execute(&pool).await?;
        executions
            .start(&first, &DatabaseLocation("fixture".into()), task.created_at, None)
            .await?;
        assert!(matches!(
            tasks.update(&task).await,
            Err(WebError::InvalidTaskState { .. })
        ));
        assert!(matches!(
            tasks.delete("t").await,
            Err(WebError::InvalidTaskState { .. })
        ));
        sqlx::query(
            "CREATE TRIGGER fail_finish BEFORE UPDATE ON task_executions BEGIN SELECT RAISE(ABORT,'finish'); END",
        )
        .execute(&pool)
        .await?;
        assert!(
            executions
                .finish("t", &first.id, TaskStatus::Completed, None, None)
                .await
                .is_err()
        );
        assert_eq!(
            tasks.find_by_id("t").await?.map(|t| t.status),
            Some(TaskStatus::Running)
        );
        assert_eq!(
            executions.find_by_id(&first.id).await?.map(|e| e.status),
            Some(TaskStatus::Running)
        );
        sqlx::query("DROP TRIGGER fail_finish").execute(&pool).await?;
        executions
            .finish("t", &first.id, TaskStatus::Completed, None, None)
            .await?;
        let second = TaskExecution::start(&task, None);
        executions
            .start(&second, &DatabaseLocation("fixture".into()), task.created_at, None)
            .await?;
        assert!(
            executions
                .find_by_id(&second.id)
                .await?
                .is_some_and(|e| e.execution_type.is_none())
        );
        sqlx::query("UPDATE migration_tasks SET config_json=json_object('reset_scan_on_start',json('true'),'depth',7)")
            .execute(&pool)
            .await?;
        assert!(executions.confirm_scan_reset("t", &first.id).await.is_err());
        assert!(tasks.find_by_id("t").await?.is_some_and(|task| task.needs_scan_reset()));
        for _ in 0..2 {
            executions.confirm_scan_reset("t", &second.id).await?;
            assert!(
                tasks
                    .find_by_id("t")
                    .await?
                    .is_some_and(|task| !task.needs_scan_reset() && task.config.depth == 7)
            );
        }
        executions.record_plan(&second.id, ExecutionType::Incremental).await?;
        assert!(executions.confirm_scan_reset("t", &second.id).await.is_err());
        assert!(executions.record_plan(&second.id, ExecutionType::Full).await.is_err());
        assert_eq!(
            executions.find_by_id(&second.id).await?.and_then(|e| e.execution_type),
            Some(ExecutionType::Incremental)
        );
        assert!(
            executions
                .finish("t", &first.id, TaskStatus::Failed, None, None)
                .await
                .is_err()
        );
        assert_eq!(
            tasks.find_by_id("t").await?.map(|t| t.status),
            Some(TaskStatus::Running)
        );
        Ok(())
    }
}
