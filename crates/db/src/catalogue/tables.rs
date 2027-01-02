//! 目录表的创建、校验和清理；物理部署细节由 layout 处理。

use clickhouse::error::Error as ClickHouseError;
use tracing::debug;
use tracing::trace;

use super::layout::CatalogueEngine;
use super::{ClickHouseDatabase, ScanStage};
use crate::error::{DatabaseError, Result};
use crate::execution::read::QuorumRead;
use crate::schema::columns::{FILE_INCREMENTAL_SCAN_COLUMNS_DEFINITION, FILE_SCAN_COLUMNS_DEFINITION};
use crate::{
    INCREMENTAL_SCAN_TABLE_BASE_NAME, SCAN_BASE_TABLE_BASE_NAME, SCAN_STATE_TABLE_BASE_NAME,
    TAR_MANIFEST_TABLE_BASE_NAME, generate_scan_temp_table_name,
};
use crate::{
    get_incremental_scan_base_table_name, get_scan_base_table_name, get_scan_state_table_name,
    get_tar_manifest_table_name,
};

impl ClickHouseDatabase {
    pub(super) fn copy_catalogue_tables(&self) -> [String; 5] {
        [
            get_incremental_scan_base_table_name(&self.job_id),
            get_tar_manifest_table_name(&self.job_id),
            get_scan_base_table_name(&self.job_id),
            get_scan_state_table_name(&self.job_id),
            self.copy_runs_table(),
        ]
    }

    /// 只清理作业独占的正式目录表；共享扫描分区和快照由扫描存储负责。
    pub(crate) async fn clear_task_catalogue(&self, copy: bool) -> Result<()> {
        if copy {
            for table in self.copy_catalogue_tables() {
                self.drop_catalogue_table(&table).await?;
            }
        }
        self.drop_catalogue_table(&self.notification_table()).await
    }

    /// 复制事实按代次选择同键最新版本，旧执行的延迟 ACK 不得恢复已撤销的就绪证明。
    /// 普通扫描的 copy_sequence 为零，同代内仍沿用最后写入的状态。
    pub async fn create_scan_base_table(&self) -> Result<()> {
        let table_name = get_scan_base_table_name(&self.job_id);
        self.create_catalogue_table(
            &table_name,
            FILE_SCAN_COLUMNS_DEFINITION,
            "(relative_path, version_id)",
            CatalogueEngine::ReplacingVersion("copy_sequence"),
        )
        .await?;
        self.validate_scan_base_table().await
    }

    /// 检查已有快照键，拒绝续写旧表而保留所有记录。
    pub(crate) async fn validate_scan_base_table(&self) -> Result<()> {
        let table_name = get_scan_base_table_name(&self.job_id);
        let sorting_key = self
            .sync_client
            .query("SELECT sorting_key FROM system.tables WHERE database=currentDatabase() AND name=?")
            .bind(self.catalogue_sorting_table(&table_name))
            .fetch_quorum_one::<String>()
            .await?;
        let normalized = sorting_key.replace([' ', '(', ')', '`'], "");
        if normalized.strip_prefix("tuple").unwrap_or(&normalized) != "relative_path,version_id" {
            return Err(DatabaseError::ConfigError(format!(
                "ClickHouse scan table {table_name} uses an incompatible sorting key; clear this scan job and run a full scan again"
            )));
        }
        Ok(())
    }

    /// 创建扫描状态表（id=1, `scan_state` 0/1）。
    /// 复制版本决定高位顺序，同版本的普通扫描以轮次时间戳排序，迟到的旧发布不能覆盖新基线。
    pub async fn create_scan_state_table(&self) -> Result<()> {
        let table_name = get_scan_state_table_name(&self.job_id);
        self.create_catalogue_table(
            &table_name,
            "id UInt8, scan_state UInt8, baseline_committed Bool DEFAULT false, \
             copy_execution_id String DEFAULT '', state_version UInt64 DEFAULT 0, copy_baseline_sequence UInt64 DEFAULT 0, \
             scan_epoch Int64 DEFAULT 0, \
             commit_order UInt128 MATERIALIZED bitOr(bitShiftLeft(toUInt128(state_version),64),toUInt128(scan_epoch))",
            "id",
            CatalogueEngine::ReplacingVersion("commit_order"),
        )
        .await?;
        Ok(())
    }

    /// 建表不代表首次全量已完成，只有成功提交代次才发布基线。
    pub async fn has_committed_baseline(&self) -> Result<bool> {
        let table = get_scan_state_table_name(&self.job_id);
        if !self.table_exists(&table).await? {
            return Ok(false);
        }
        match self
            .sync_client
            .query(&format!("SELECT baseline_committed FROM {table} FINAL WHERE id=1"))
            .fetch_quorum_one::<bool>()
            .await
        {
            Ok(committed) => Ok(committed),
            Err(DatabaseError::ClickHouseError(ClickHouseError::RowNotFound)) => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// 创建增量扫描表（按 `operation_type` + `relative_path` + `create_at` 排序）
    pub(super) async fn create_incremental_scan_table(&self) -> Result<()> {
        let table_name = get_incremental_scan_base_table_name(&self.job_id);
        self.create_catalogue_table(
            &table_name,
            FILE_INCREMENTAL_SCAN_COLUMNS_DEFINITION,
            "(copy_execution_id, operation_type, relative_path, create_at)",
            CatalogueEngine::Replacing,
        )
        .await?;

        Ok(())
    }

    /// 创建 tar manifest 表
    ///
    /// 记录每个 .tar 文件内部包含的条目清单
    pub async fn create_tar_manifest_table(&self) -> Result<()> {
        let table_name = get_tar_manifest_table_name(&self.job_id);
        self.create_catalogue_table(
            &table_name,
            "tar_path String, entry_path String, size UInt64, ext Nullable(String), mtime Int64, mode Nullable(UInt32),
             storage_type String, is_dir Bool, is_symlink Bool, uid Nullable(UInt32), gid Nullable(UInt32),
             version_id String, tags Nullable(String)",
            "(tar_path, entry_path, version_id)",
            CatalogueEngine::Replacing,
        )
        .await?;

        Ok(())
    }

    /// 删除所有以指定前缀开头的表，返回已删除表名列表
    pub async fn drop_tables_with_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        // 转义 LIKE 通配符，防止 prefix 中含有 % 或 _ 匹配到计划外的表
        let escaped = prefix.replace('\\', "\\\\").replace('%', "\\%").replace('_', "\\_");
        let query = format!(
            "SELECT name FROM system.tables WHERE name LIKE '{escaped}%' ESCAPE '\\\\' AND database = currentDatabase()"
        );

        let table_names: Vec<String> = self.sync_client.query(&query).fetch_quorum_all::<String>().await?;

        let mut dropped_tables = Vec::new();
        for table_name in table_names {
            self.drop_table_by_name(&table_name).await?;
            dropped_tables.push(table_name);
        }

        debug!("Dropped {} tables with prefix '{}'", dropped_tables.len(), prefix);
        Ok(dropped_tables)
    }

    /// 返回上一复制代次的源保留策略；普通扫描不构成可复用的复制基线。
    pub async fn copy_catalogue_source_reserved(&self) -> Result<Option<bool>> {
        Ok(self
            .latest_copy_generation()
            .await?
            .map(|generation| generation.request.source_cleanup.retains_source()))
    }

    /// 检查指定表名是否存在于当前数据库中
    pub async fn table_exists(&self, table_name: &str) -> Result<bool> {
        let count: u64 = self
            .sync_client
            .query("SELECT count() FROM system.tables WHERE name = ? AND database = currentDatabase()")
            .bind(table_name)
            .fetch_quorum_one()
            .await?;
        Ok(count > 0)
    }
}

impl ClickHouseDatabase {
    /// 初始化：创建主扫描表 + 状态表，仅在状态缺失时设置初始 `scan_state=0`
    pub async fn initialize(&self) -> Result<()> {
        self.create_table(SCAN_BASE_TABLE_BASE_NAME).await?;
        self.create_table(SCAN_STATE_TABLE_BASE_NAME).await?;
        if self.query_scan_state().await?.is_none() {
            self.insert_scan_state_with_baseline(0, false, 0).await?;
        }
        Ok(())
    }

    /// 根据表类型名称分派到对应的建表方法
    pub async fn create_table(&self, table_name: &str) -> Result<()> {
        match table_name {
            SCAN_BASE_TABLE_BASE_NAME => self.create_scan_base_table().await,
            SCAN_STATE_TABLE_BASE_NAME => self.create_scan_state_table().await,
            INCREMENTAL_SCAN_TABLE_BASE_NAME => self.create_incremental_scan_table().await,
            TAR_MANIFEST_TABLE_BASE_NAME => self.create_tar_manifest_table().await,
            _ => Err(DatabaseError::TableNotFound(format!("Unknown table: {table_name}"))),
        }
    }

    /// 创建扫描临时表（MergeTree，自动生成唯一表名）
    pub async fn create_scan_temporary_table(&mut self) -> Result<()> {
        let temp_table_name = generate_scan_temp_table_name();
        self.create_catalogue_table(
            &temp_table_name,
            FILE_SCAN_COLUMNS_DEFINITION,
            "(relative_path, version_id, identity_key)",
            CatalogueEngine::Temporary,
        )
        .await?;

        trace!(
            "ClickHouse scan temporary table '{}' created successfully",
            temp_table_name
        );
        self.scan_temp_table_name = Some(ScanStage::Batch(temp_table_name));
        Ok(())
    }

    /// 删除扫描临时表并清空 `scan_temp_table_name`
    pub async fn drop_scan_temporary_table(&mut self) -> Result<()> {
        if let Some(stage) = &self.scan_temp_table_name {
            match stage {
                ScanStage::Batch(name) => self.drop_temporary(name).await?,
                ScanStage::Resume(name) => self.drop_catalogue_table(name).await?,
            }

            let name: &str = stage;
            debug!("ClickHouse scan temporary table '{name}' dropped successfully");

            self.scan_temp_table_name = None;
        } else {
            debug!("No temporary table to drop");
        }
        Ok(())
    }

    /// 删除指定表（IF EXISTS）
    pub async fn drop_table_by_name(&self, table_name: &str) -> Result<()> {
        self.drop_catalogue_table(table_name).await?;
        Ok(())
    }
}
