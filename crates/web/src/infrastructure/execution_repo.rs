use crate::domain::storage_failure::StorageFailureDetail;
use async_trait::async_trait;
use chrono::Utc;
use sqlx::SqlitePool;

use crate::domain::execution::{ExecutionStats, ExecutionType, LogLevel, TaskExecution, TaskLog};
use crate::domain::repository::ExecutionRepository;
use crate::domain::task::TaskStatus;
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

#[async_trait]
impl ExecutionRepository for SqliteExecutionRepo {
    async fn start(&self, execution: &TaskExecution) -> Result<()> {
        let started = execution.started_at.to_rfc3339();
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO task_executions (id,task_id,execution_type,status,started_at) VALUES (?,?,?,'running',?)",
        )
        .bind(&execution.id)
        .bind(&execution.task_id)
        .bind(execution.execution_type.as_ref().map(ToString::to_string))
        .bind(&started)
        .execute(&mut *tx)
        .await?;
        let updated = sqlx::query("UPDATE migration_tasks SET status='running', started_at=?, finished_at=NULL, error_message=NULL, storage_error_json=NULL WHERE id=? AND status!='running'")
            .bind(started).bind(&execution.task_id).execute(&mut *tx).await?;
        if updated.rows_affected() != 1 {
            return Err(WebError::InvalidTaskState {
                status: "running or missing".into(),
                operation: "start".into(),
            });
        }
        tx.commit().await?;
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
        if matches!(status, TaskStatus::Pending | TaskStatus::Running) {
            return Err(WebError::InvalidTaskState {
                status: status.to_string(),
                operation: "finish".into(),
            });
        }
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

    async fn delete_by_task_id(&self, task_id: &str) -> Result<()> {
        let mut tx = self.pool.begin().await?;

        // 先删除关联的日志（通过 execution_id 关联）
        sqlx::query("DELETE FROM task_logs WHERE execution_id IN (SELECT id FROM task_executions WHERE task_id = ?)")
            .bind(task_id)
            .execute(&mut *tx)
            .await?;

        // 再删除执行记录
        sqlx::query("DELETE FROM task_executions WHERE task_id = ?")
            .bind(task_id)
            .execute(&mut *tx)
            .await?;

        tx.commit().await?;
        Ok(())
    }

    async fn delete_by_id(&self, id: &str) -> Result<()> {
        let mut tx = self.pool.begin().await?;

        // 先删除关联的日志
        sqlx::query("DELETE FROM task_logs WHERE execution_id = ?")
            .bind(id)
            .execute(&mut *tx)
            .await?;

        // 再删除执行记录
        let result = sqlx::query("DELETE FROM task_executions WHERE id = ?")
            .bind(id)
            .execute(&mut *tx)
            .await?;

        if result.rows_affected() == 0 {
            return Err(WebError::ExecutionNotFound(id.to_string()));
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
        sqlx::raw_sql("INSERT INTO endpoints(id,name,endpoint_type,config_json) VALUES('e','local','local','{}');
          INSERT INTO migration_tasks(id,name,task_type,source_endpoint_id,config_json,created_at) VALUES('t','scan','scan','e','{}','2026-11-02T00:00:00Z');
          CREATE TRIGGER fail_start BEFORE UPDATE ON migration_tasks BEGIN SELECT RAISE(ABORT,'start'); END;").execute(&pool).await?;
        let tasks = SqliteTaskRepo::new(pool.clone());
        let executions = SqliteExecutionRepo::new(pool.clone());
        let task = tasks
            .find_by_id("t")
            .await?
            .ok_or_else(|| WebError::TaskNotFound("t".into()))?;
        let first = TaskExecution::start(&task, Some(ExecutionType::Full));
        assert!(executions.start(&first).await.is_err());
        assert!(executions.find_by_id(&first.id).await?.is_none());
        sqlx::query("DROP TRIGGER fail_start").execute(&pool).await?;
        executions.start(&first).await?;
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
        executions.start(&second).await?;
        assert!(
            executions
                .find_by_id(&second.id)
                .await?
                .is_some_and(|e| e.execution_type.is_none())
        );
        executions.record_plan(&second.id, ExecutionType::Incremental).await?;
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
