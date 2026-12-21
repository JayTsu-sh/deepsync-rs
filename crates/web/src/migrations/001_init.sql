-- 端点管理
CREATE TABLE IF NOT EXISTS endpoints (
    id            TEXT PRIMARY KEY,
    name          TEXT NOT NULL UNIQUE,
    endpoint_type TEXT NOT NULL CHECK(endpoint_type IN ('local', 'nfs_v3', 's3', 'cifs')),
    config_json   TEXT NOT NULL,
    created_at    TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at    TEXT NOT NULL DEFAULT (datetime('now'))
);

-- 迁移路径
CREATE TABLE IF NOT EXISTS migration_paths (
    id          TEXT PRIMARY KEY,
    endpoint_id TEXT NOT NULL REFERENCES endpoints(id) ON DELETE CASCADE,
    sub_path    TEXT NOT NULL,
    description TEXT,
    created_at  TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE(endpoint_id, sub_path)
);

-- 迁移任务
CREATE TABLE IF NOT EXISTS migration_tasks (
    id                 TEXT PRIMARY KEY,
    name               TEXT NOT NULL,
    task_type          TEXT NOT NULL CHECK(task_type IN ('scan', 'sync', 'integrity_check')),
    source_endpoint_id TEXT NOT NULL REFERENCES endpoints(id),
    source_path_id     TEXT REFERENCES migration_paths(id),
    dest_endpoint_id   TEXT REFERENCES endpoints(id),
    dest_path_id       TEXT REFERENCES migration_paths(id),
    config_json        TEXT NOT NULL,
    status             TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending', 'deleting', 'running', 'completed', 'failed', 'cancelled')),
    created_at         TEXT NOT NULL DEFAULT (datetime('now')),
    started_at         TEXT,
    finished_at        TEXT,
    error_message      TEXT,
    storage_error_json TEXT
);

-- 首次执行绑定已校验的数据库地址与部署信息，不保存凭据。
CREATE TABLE IF NOT EXISTS task_databases (
    task_id TEXT PRIMARY KEY REFERENCES migration_tasks(id) ON DELETE CASCADE,
    location TEXT NOT NULL
);

-- 扫描范围随任务保留，单次执行记录的删除不能改变分析数据归属。
CREATE TABLE IF NOT EXISTS task_scan_sources (
    task_id TEXT PRIMARY KEY REFERENCES migration_tasks(id) ON DELETE CASCADE,
    endpoint_id TEXT NOT NULL,
    path_id TEXT,
    source_version TEXT NOT NULL
);

-- 任务实时进度（ProgressReport 整体存入 report_json）
CREATE TABLE IF NOT EXISTS task_progress (
    task_id     TEXT PRIMARY KEY REFERENCES migration_tasks(id) ON DELETE CASCADE,
    report_json TEXT NOT NULL DEFAULT '{}',
    is_final    INTEGER NOT NULL DEFAULT 0,
    updated_at  TEXT NOT NULL DEFAULT (datetime('now'))
);

-- 明细、批次和快照游标由同一回调事务提交；任务删除时一并清理。
CREATE TABLE IF NOT EXISTS task_diagnostic_events (
    task_id TEXT NOT NULL REFERENCES migration_tasks(id) ON DELETE CASCADE,
    event_id TEXT NOT NULL,
    event_json TEXT NOT NULL,
    PRIMARY KEY (task_id, event_id)
);
CREATE TABLE IF NOT EXISTS task_diagnostic_batches (
    task_id TEXT NOT NULL REFERENCES migration_tasks(id) ON DELETE CASCADE,
    batch_id TEXT NOT NULL,
    batch_json TEXT NOT NULL,
    PRIMARY KEY (task_id, batch_id)
);
CREATE TABLE IF NOT EXISTS task_callback_cursor (
    task_id TEXT PRIMARY KEY REFERENCES migration_tasks(id) ON DELETE CASCADE,
    identity_json TEXT NOT NULL,
    is_final INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS task_diagnostic_summary (
    task_id TEXT PRIMARY KEY REFERENCES migration_tasks(id) ON DELETE CASCADE,
    omitted_count TEXT NOT NULL
);

-- 任务执行历史
CREATE TABLE IF NOT EXISTS task_executions (
    id             TEXT PRIMARY KEY,
    task_id        TEXT NOT NULL REFERENCES migration_tasks(id) ON DELETE CASCADE,
    execution_type TEXT CHECK(execution_type IN ('full', 'incremental')),
    status         TEXT NOT NULL DEFAULT 'running' CHECK(status IN ('running', 'completed', 'failed', 'cancelled')),
    started_at     TEXT NOT NULL DEFAULT (datetime('now')),
    finished_at    TEXT,
    stats_json     TEXT,
    error_message  TEXT,
    storage_error_json TEXT
);
CREATE INDEX IF NOT EXISTS idx_executions_task_id ON task_executions(task_id);

-- 任务执行日志
CREATE TABLE IF NOT EXISTS task_logs (
    id           TEXT PRIMARY KEY,
    execution_id TEXT NOT NULL REFERENCES task_executions(id) ON DELETE CASCADE,
    level        TEXT NOT NULL CHECK(level IN ('info', 'warn', 'error')),
    message      TEXT NOT NULL,
    file_path    TEXT,
    created_at   TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_logs_execution_id ON task_logs(execution_id);

-- 系统配置持久化
CREATE TABLE IF NOT EXISTS system_config (
    key        TEXT PRIMARY KEY,
    value_json TEXT NOT NULL,
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);
