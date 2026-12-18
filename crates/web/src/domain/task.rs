use super::storage_failure::StorageFailureDetail;
use serde::{Deserialize, Serialize};

/// 任务类型枚举
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum TaskType {
    Scan,
    Sync,
    IntegrityCheck,
}

impl std::fmt::Display for TaskType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Scan => write!(f, "scan"),
            Self::Sync => write!(f, "sync"),
            Self::IntegrityCheck => write!(f, "integrity_check"),
        }
    }
}

impl std::str::FromStr for TaskType {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "scan" => Ok(Self::Scan),
            "sync" => Ok(Self::Sync),
            "integrity_check" => Ok(Self::IntegrityCheck),
            other => Err(format!("unknown task type: {other}")),
        }
    }
}

/// 任务状态枚举（值对象）
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Pending,
    Running,
    Deleting,
    Completed,
    Failed,
    Cancelled,
}

impl std::fmt::Display for TaskStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Pending => write!(f, "pending"),
            Self::Deleting => write!(f, "deleting"),
            Self::Running => write!(f, "running"),
            Self::Completed => write!(f, "completed"),
            Self::Failed => write!(f, "failed"),
            Self::Cancelled => write!(f, "cancelled"),
        }
    }
}

impl std::str::FromStr for TaskStatus {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "pending" => Ok(Self::Pending),
            "deleting" => Ok(Self::Deleting),
            "running" => Ok(Self::Running),
            "completed" => Ok(Self::Completed),
            "failed" => Ok(Self::Failed),
            "cancelled" => Ok(Self::Cancelled),
            other => Err(format!("unknown task status: {other}")),
        }
    }
}

impl TaskStatus {
    /// 该状态下是否允许启动任务
    pub fn can_start(&self) -> bool {
        !matches!(self, Self::Running | Self::Deleting)
    }

    pub(crate) fn can_edit(&self) -> bool {
        !matches!(self, Self::Running | Self::Deleting)
    }

    /// 该状态下是否允许取消任务
    pub fn can_cancel(&self) -> bool {
        matches!(self, Self::Running)
    }

    /// 该状态下是否允许删除任务
    pub fn can_delete(&self) -> bool {
        !matches!(self, Self::Running)
    }
}

/// 任务配置（值对象）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskConfig {
    #[serde(default)]
    pub scan_resume: bool,
    /// 文件续传不恢复全量扫描位置。
    #[serde(default)]
    pub copy_resume: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub match_expr: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exclude_expr: Option<String>,
    #[serde(default)]
    pub depth: u32,
    #[serde(default)]
    pub enable_integrity_check: bool,
    #[serde(default)]
    pub enable_acl: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub qos: Option<String>,
    #[serde(default = "default_peak_qos_rate")]
    pub peak_qos_rate: f32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub block_size: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub iops: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency: Option<usize>,
    #[serde(default)]
    pub reset_scan_on_start: bool,
}

fn default_peak_qos_rate() -> f32 {
    2.0
}

impl Default for TaskConfig {
    fn default() -> Self {
        Self {
            scan_resume: false,
            copy_resume: false,
            match_expr: None,
            exclude_expr: None,
            depth: 0,
            enable_integrity_check: false,
            enable_acl: false,
            qos: None,
            peak_qos_rate: 2.0,
            block_size: None,
            iops: None,
            concurrency: None,
            reset_scan_on_start: false,
        }
    }
}

/// `MigrationTask` 聚合根
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MigrationTask {
    pub id: String,
    pub name: String,
    pub task_type: TaskType,
    pub source_endpoint_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_path_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dest_endpoint_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dest_path_id: Option<String>,
    pub config: TaskConfig,
    pub status: TaskStatus,
    pub created_at: chrono::DateTime<chrono::Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_error: Option<StorageFailureDetail>,
}

/// 编辑任务。未提供的源路径保留原值，显式空字符串表示清除。
#[derive(Debug, Default, Deserialize)]
pub struct TaskEdit {
    pub name: Option<String>,
    pub source_endpoint_id: Option<String>,
    pub source_path_id: Option<String>,
    pub config: Option<TaskConfig>,
}

impl MigrationTask {
    /// 端点变更时旧路径不再有效。比较编辑后的最终范围，保留尚未执行的重置请求。
    pub(crate) fn apply_edit(&mut self, edit: TaskEdit) {
        if let Some(name) = edit.name {
            self.name = name;
        }
        let endpoint_changed = edit
            .source_endpoint_id
            .as_ref()
            .is_some_and(|id| id != &self.source_endpoint_id);
        let mut scope_changed = endpoint_changed;
        if let Some(id) = edit.source_endpoint_id {
            self.source_endpoint_id = id;
        }
        if let Some(path) = edit.source_path_id {
            let path = (!path.is_empty()).then_some(path);
            scope_changed |= self.source_path_id != path;
            self.source_path_id = path;
        } else if endpoint_changed {
            self.source_path_id = None;
        }
        if let Some(mut config) = edit.config {
            scope_changed |= self.config.scan_resume != config.scan_resume
                || self.config.depth != config.depth
                || self.config.match_expr != config.match_expr
                || self.config.exclude_expr != config.exclude_expr;
            config.reset_scan_on_start = self.config.reset_scan_on_start;
            self.config = config;
        }
        if self.task_type == TaskType::Scan && scope_changed {
            self.config.reset_scan_on_start = true;
        }
    }

    pub(crate) fn needs_scan_reset(&self) -> bool {
        self.task_type == TaskType::Scan && self.config.reset_scan_on_start
    }
}

/// 任务列表过滤条件
#[derive(Debug, Clone, Default)]
pub struct TaskFilter {
    pub status: Option<TaskStatus>,
    pub task_type: Option<TaskType>,
}

#[cfg(test)]
mod config_tests {
    use super::*;
    use task_model::TransferMode;
    #[test]
    fn concurrency_survives_config_roundtrip() -> Result<(), serde_json::Error> {
        let config: TaskConfig = serde_json::from_value(serde_json::json!({"concurrency":32,"depth":3}))?;
        let saved = serde_json::to_value(&config)?;
        assert_eq!(saved.get("concurrency"), Some(&serde_json::json!(32)));
        Ok(())
    }

    #[test]
    fn persisted_file_resume_is_independent_from_scan_resume() -> Result<(), serde_json::Error> {
        for (json, expected) in [
            (r#"{"scan_resume":true}"#, TransferMode::Direct),
            (r#"{"copy_resume":true,"scan_resume":false}"#, TransferMode::Checkpoint),
        ] {
            let config: TaskConfig = serde_json::from_str(json)?;
            let restored: TaskConfig = serde_json::from_str(&serde_json::to_string(&config)?)?;
            assert_eq!(TransferMode::from_resume(restored.copy_resume), expected);
            assert_eq!(restored.scan_resume, config.scan_resume);
        }
        Ok(())
    }
}

#[cfg(test)]
mod edit_tests {
    use super::*;
    use chrono::Utc;

    fn task(task_type: TaskType) -> MigrationTask {
        MigrationTask {
            id: "task".into(),
            name: "before".into(),
            task_type,
            source_endpoint_id: "a".into(),
            source_path_id: Some("dir".into()),
            dest_endpoint_id: None,
            dest_path_id: None,
            config: TaskConfig::default(),
            status: TaskStatus::Pending,
            created_at: Utc::now(),
            started_at: None,
            finished_at: None,
            error_message: None,
            storage_error: None,
        }
    }

    #[test]
    fn endpoint_switch_clears_old_path_and_reset_survives_later_edits() {
        let mut scan = task(TaskType::Scan);
        scan.apply_edit(TaskEdit {
            source_endpoint_id: Some("b".into()),
            ..Default::default()
        });
        assert!(scan.source_path_id.is_none());
        assert!(scan.needs_scan_reset());
        scan.apply_edit(TaskEdit {
            name: Some("after".into()),
            config: Some(TaskConfig {
                concurrency: Some(16),
                ..Default::default()
            }),
            ..Default::default()
        });
        assert!(scan.needs_scan_reset());
        assert_eq!(scan.name, "after");
        assert_eq!(scan.config.concurrency, Some(16));
    }

    #[test]
    fn explicit_path_wins_and_only_scan_tasks_reset() {
        for kind in [TaskType::Scan, TaskType::Sync, TaskType::IntegrityCheck] {
            let mut task = task(kind);
            task.apply_edit(TaskEdit {
                source_endpoint_id: Some("b".into()),
                source_path_id: Some("new".into()),
                ..Default::default()
            });
            assert_eq!(task.source_path_id.as_deref(), Some("new"));
            assert_eq!(task.config.reset_scan_on_start, task.task_type == TaskType::Scan);
        }
    }

    #[test]
    fn editing_options_cannot_forge_a_reset_and_clearing_path_changes_scope() {
        let mut scan = task(TaskType::Scan);
        scan.apply_edit(TaskEdit {
            config: Some(TaskConfig {
                copy_resume: true,
                reset_scan_on_start: true,
                ..Default::default()
            }),
            ..Default::default()
        });
        assert!(!scan.needs_scan_reset());
        scan.apply_edit(TaskEdit {
            source_path_id: Some(String::new()),
            ..Default::default()
        });
        assert!(scan.source_path_id.is_none());
        assert!(scan.needs_scan_reset());
    }
}
