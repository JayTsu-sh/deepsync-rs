//! 真实目录查询与 Local 命名空间：无过滤保留源迁移确认缺失后执行 rename。
use crate::migration::target_absence::SourceAbsenceCheck;
use crate::migration_fixtures::request;
#[cfg(unix)]
use std::os::unix::fs::symlink;
use std::path::Path;
use std::time::{Duration, UNIX_EPOCH};
use std::{fs, iter, sync::Arc};
use task_model::migration::CopyGenerationPhase;

use clickhouse::Client;
use data_mover::model::{BackendKind, EntryKind};
use db::catalogue::ComparisonMode;
use db::{ClickHouseConfig, ClickHouseDatabase, DatabaseError, INCREMENTAL_SCAN_TABLE_BASE_NAME};
use task_model::{
    ChangeKind, SourcePresence, StorageEntryMessage, TargetDeletionOutcome, TargetRetentionReason, TransferMode,
};
use tempfile::tempdir;
use tokio_util::sync::CancellationToken;
use utils::app_config::ClickHouseMode;
use uuid::Uuid;

use super::target_reconciliation::{TargetAccess, apply_deletions_and_renames};
use crate::broadcast::BroadcastForwarder;
use crate::error::{AppError, Result, StorageError};
use crate::migration::entry::EntryCopy;
use crate::migration::file_copy::CopyOptions;
use crate::migration::file_copy::metadata::set_entry_metadata;
use crate::observed_fixtures::observation;
use crate::storage_factory::{CreateStorageOptions, create_storage};

#[cfg(unix)]
#[path = "root_replacement_tests.rs"]
mod root_replacement_tests;

async fn apply_case(config: &ClickHouseConfig, case: &str) -> Result<()> {
    let reserved = true;
    let directory = case == "directory";
    let link = case == "symlink";
    let changed_failure = case == "change_failed";
    let rename_failure = case == "rename_failed";
    let cancelled = case == "cancelled";
    let job = format!("rename_{case}");
    let database = ClickHouseDatabase::connect(config, &job).await?;
    database.initialize().await?;
    database.begin_copy_generation(&request("same-plan", true)).await?;
    let source_root = tempdir()?;
    let target_root = tempdir()?;
    if link {
        #[cfg(unix)]
        {
            symlink("target", source_root.path().join("new"))?;
            symlink("target", target_root.path().join("old"))?;
        }
    } else if directory {
        std::fs::create_dir(source_root.path().join("new"))?;
        std::fs::create_dir(target_root.path().join("old"))?;
        std::fs::write(source_root.path().join("new/child"), b"payload")?;
        std::fs::write(target_root.path().join("old/child"), b"payload")?;
    } else {
        std::fs::write(source_root.path().join("new"), b"payload")?;
        std::fs::write(target_root.path().join("old"), b"payload")?;
    }
    if rename_failure {
        std::fs::create_dir(target_root.path().join("new"))?;
        std::fs::write(target_root.path().join("new/keep"), b"unowned target")?;
    }
    let kind = if link {
        EntryKind::Symlink
    } else if directory {
        EntryKind::Directory
    } else {
        EntryKind::File
    };
    let entry = |path: &str| {
        observation(
            BackendKind::Nfs,
            path.into(),
            kind,
            if changed_failure && path == "new" { 8 } else { 7 },
            [0, if link && path == "new" { 2_000_000_000 } else { 0 }, 0],
            None,
            Some(b"stable-source".to_vec()),
            None,
            None,
        )
    };
    let source =
        Arc::new(create_storage(&source_root.path().to_string_lossy(), CreateStorageOptions::default()).await?);
    let target =
        Arc::new(create_storage(&target_root.path().to_string_lossy(), CreateStorageOptions::default()).await?);
    set_entry_metadata(target.storage(), &entry("old"), None).await?;
    if link {
        set_entry_metadata(source.storage(), &entry("new"), None).await?;
    }
    database.batch_insert_base_record(&[entry("old").into()]).await?;
    database.commit_scan_generation().await?;
    database
        .finish_copy_generation(CopyGenerationPhase::Completed, None)
        .await?;
    let database = database.new_execution_scope();
    let run = request("same-plan", reserved);
    database.begin_copy_generation(&run).await?;
    assert!(
        database
            .compare_catalogue_batch(&[entry("new").into()], ComparisonMode::AwaitCopyAcknowledgement)
            .await?
            .is_empty()
    );
    let mut events = BroadcastForwarder::new(8);
    let mut received = events.subscribe();
    let cancel = CancellationToken::new();
    if cancelled {
        cancel.cancel();
    }
    let result = apply_deletions_and_renames(
        &database,
        &source,
        &target,
        TargetAccess::Exclusive,
        EntryCopy {
            job_id: &job,
            job_dir: "",
            events: &events,
            enable_acl: false,
            is_source_reserved: true,
            options: CopyOptions {
                transfer_mode: TransferMode::Direct,
                ..Default::default()
            },
        },
        SourceAbsenceCheck::new(Duration::from_secs(1), Duration::from_secs(3)).with_cancellation(cancel),
    )
    .await;
    assert!(
        source_root.path().join("new").symlink_metadata().is_ok(),
        "source purge belongs to target-ready cleanup"
    );
    assert_eq!(
        database
            .current_copy_generation()
            .await?
            .target_reconciliation_completed,
        Some(!cancelled),
    );
    if cancelled {
        assert!(matches!(result, Err(AppError::StorageError(StorageError::Cancelled))));
        assert_eq!(std::fs::read(target_root.path().join("old"))?, b"payload");
        assert!(!target_root.path().join("new").exists());
        assert!(received.try_recv().is_err());
        return Ok(());
    }
    assert_eq!(
        target_root.path().join("old").symlink_metadata().is_ok(),
        rename_failure
    );
    let path = if directory { "new/child" } else { "new" };
    if changed_failure || rename_failure {
        assert!(result.is_err());
        let Ok(event) = received.try_recv() else {
            panic!("failed rename must publish its classified outcome");
        };
        assert!(matches!(
            &event,
            StorageEntryMessage::CopyRenameFailed { from, to, change, reason }
            if from.path().as_str() == "old" && to.path().as_str() == "new"
                && *change == changed_failure.then_some(ChangeKind::DataOnly) && !reason.is_empty()
        ));
        assert!(
            received.try_recv().is_err(),
            "failed follow-up must not publish a baseline success"
        );
        database.create_table(INCREMENTAL_SCAN_TABLE_BASE_NAME).await?;
        database.batch_insert_incremental_record(&[event]).await?;
        let page = database
            .incremental_copy_changes(&run.execution_id, 0, 10)
            .await?
            .ok_or(DatabaseError::CopyExecutionUnavailable)?;
        assert_eq!(page.changes.len(), if changed_failure { 2 } else { 1 });
        let rename = page
            .changes
            .iter()
            .find(|row| row.kind == "rename")
            .ok_or(DatabaseError::CopyExecutionUnavailable)?;
        assert_eq!(rename.previous_path.as_deref(), Some("old"));
        assert_eq!(rename.path, "new");
        assert_eq!(
            rename.target_outcome.as_deref(),
            Some(if changed_failure {
                "moved_update_failed"
            } else {
                "failed"
            })
        );
        assert!(rename.reason.as_ref().is_some_and(|reason| !reason.is_empty()));
        assert!(page.counts.iter().all(|row| row.count == 1));
        if changed_failure {
            assert!(
                page.changes
                    .iter()
                    .any(|row| row.kind == "data_changed" && row.target_outcome.as_deref() == Some("failed"))
            );
        }
    } else {
        result?;
        if link {
            let moved = target_root.path().join(path);
            assert_eq!(fs::read_link(&moved)?, Path::new("target"));
            assert_eq!(
                moved.symlink_metadata()?.modified()?,
                UNIX_EPOCH + Duration::from_secs(2)
            );
            assert!(matches!(
                received.try_recv(),
                Ok(StorageEntryMessage::Changed {
                    kind: ChangeKind::MetadataOnly,
                    ..
                })
            ));
        } else {
            assert_eq!(std::fs::read(target_root.path().join(path))?, b"payload");
        }
        assert!(
            matches!(received.try_recv(), Ok(StorageEntryMessage::Renamed((from, to)))
            if from.path().as_str()=="old" && to.path().as_str()=="new")
        );
    }
    eprintln!(
        "rename-apply cluster={} source_reserved={reserved} case={case} source_not_purged_early=true",
        config.cluster.is_some()
    );
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DirectoryCase {
    Parent,
    Nested,
    RecreatedIntermediate,
    ChildOut,
    ReplayedParent,
    QueryFailure,
}

async fn directory_deletions(config: &ClickHouseConfig, case: DirectoryCase) -> Result<()> {
    let query_failure = case == DirectoryCase::QueryFailure;
    let sub = match case {
        DirectoryCase::Nested | DirectoryCase::RecreatedIntermediate => "new/renamed",
        _ => "new/sub",
    };
    let recreated = format!("{sub}/recreated");
    let job = format!("rename_deletions_{case:?}");
    let database = ClickHouseDatabase::connect(config, &job).await?;
    database.initialize().await?;
    database.begin_copy_generation(&request("same-plan", true)).await?;
    let source_root = tempdir()?;
    let target_root = tempdir()?;
    let source_path = source_root.path();
    let target_path = target_root.path();
    let entry = |path: &str, kind, identity: &str| {
        Arc::new(observation(
            BackendKind::Nfs,
            path.into(),
            kind,
            7,
            [0; 3],
            None,
            Some(identity.as_bytes().to_vec()),
            None,
            None,
        ))
    };
    let mut old = vec![entry("old", EntryKind::Directory, "root")];
    let mut current = vec![entry("new", EntryKind::Directory, "root")];
    fs::create_dir(source_path.join("new"))?;
    fs::create_dir_all(target_path.join("old/sub"))?;
    let child_out = matches!(case, DirectoryCase::ChildOut | DirectoryCase::ReplayedParent);
    if child_out {
        old.push(entry("old/sub", EntryKind::Directory, "sub"));
        if case == DirectoryCase::ReplayedParent {
            old.push(entry("old/sub/f", EntryKind::Directory, "leaf"));
            current.push(entry("new/f", EntryKind::Directory, "leaf"));
            fs::create_dir(source_path.join("new/f"))?;
            fs::create_dir(target_path.join("old/sub/f"))?;
            fs::write(target_path.join("old/sub/f/untracked"), b"payload")?;
            // 模拟上轮物理移动后、确认前中断。当前轮没有重新移动父目录的证据。
            fs::rename(target_path.join("old"), target_path.join("new"))?;
        } else {
            old.push(entry("old/sub/f", EntryKind::File, "leaf"));
            current.push(entry("new/f", EntryKind::File, "leaf"));
            fs::write(source_path.join("new/f"), b"payload")?;
            fs::write(target_path.join("old/sub/f"), b"payload")?;
        }
    } else if query_failure {
        // 用真实 Local 非目录祖先阻断新源路径核验。
        fs::write(source_path.join("new/sub"), b"conflict")?;
        fs::write(target_path.join("old/sub/gone"), b"keep")?;
        old.push(entry("old/sub/gone", EntryKind::File, "gone"));
    } else {
        fs::create_dir(source_path.join(sub))?;
        if case == DirectoryCase::RecreatedIntermediate {
            fs::create_dir(source_path.join("new/sub"))?;
        }
        fs::create_dir(target_path.join("old/sub/removed"))?;
        old.push(entry("old/sub", EntryKind::Directory, "sub"));
        current.push(entry(sub, EntryKind::Directory, "sub"));
        old.push(entry("old/sub/removed", EntryKind::Directory, "removed"));
        for path in ["old/gone", "old/sub/removed/gone", "old/sub/recreated"] {
            fs::write(target_path.join(path), b"payload")?;
            old.push(entry(path, EntryKind::File, path));
        }
        // 比对未命中的同名重建项和无基线的目标项都必须保留。
        fs::write(source_path.join(&recreated), b"new source")?;
        fs::write(target_path.join("old/sub/untracked"), b"untracked")?;
    }
    database.batch_insert_base_record(&old).await?;
    database.commit_scan_generation().await?;
    database
        .finish_copy_generation(CopyGenerationPhase::Completed, None)
        .await?;
    let database = database.new_execution_scope();
    let run = request("same-plan", true);
    database.begin_copy_generation(&run).await?;
    assert!(
        database
            .compare_catalogue_batch(&current, ComparisonMode::AwaitCopyAcknowledgement)
            .await?
            .is_empty()
    );
    let source = create_storage(&source_path.to_string_lossy(), CreateStorageOptions::default()).await?;
    let target = create_storage(&target_path.to_string_lossy(), CreateStorageOptions::default()).await?;
    let mut events = BroadcastForwarder::new(16);
    let mut received = events.subscribe();
    let result = apply_deletions_and_renames(
        &database,
        &source,
        &target,
        TargetAccess::Exclusive,
        EntryCopy {
            job_id: &job,
            job_dir: "",
            events: &events,
            enable_acl: false,
            is_source_reserved: true,
            options: CopyOptions {
                transfer_mode: TransferMode::Direct,
                ..Default::default()
            },
        },
        SourceAbsenceCheck::new(Duration::from_secs(1), Duration::from_secs(3)),
    )
    .await;
    let messages: Vec<_> = iter::from_fn(|| received.try_recv().ok()).collect();
    assert_eq!(
        database
            .current_copy_generation()
            .await?
            .target_reconciliation_completed,
        Some(!query_failure)
    );
    if query_failure {
        assert!(matches!(
            result,
            Err(AppError::StorageError(StorageError::NamespaceRead(_)))
        ));
        assert_eq!(fs::read(target_path.join("old/sub/gone"))?, b"keep");
        assert!(matches!(messages.as_slice(), [
            StorageEntryMessage::TargetPreserved { retention, .. },
            StorageEntryMessage::TargetDeletion { entry, source: SourcePresence::Unknown, outcome: TargetDeletionOutcome::Failed, .. }
        ] if retention.reason == TargetRetentionReason::SourceQueryFailed
            && retention.source_path.as_deref() == Some("new/sub/gone")
            && retention.target_path.as_deref() == Some("old/sub/gone")
            && entry.path().as_str() == "old/sub/gone"));
        return Ok(());
    }
    result?;
    assert!(!target_path.join("old").exists());
    assert!(!target_path.join("new/gone").exists());
    if child_out {
        if case == DirectoryCase::ReplayedParent {
            assert!(target_path.join("new/f").is_dir());
            assert_eq!(fs::read(target_path.join("new/sub/f/untracked"))?, b"payload");
            assert!(messages.iter().any(|msg| matches!(msg,StorageEntryMessage::TargetPreserved{retention,..}
                if retention.target_path.as_deref()==Some("new/sub/f") && retention.reason==TargetRetentionReason::StaleEvidence)));
            assert!(messages.iter().any(|msg| matches!(msg,StorageEntryMessage::TargetPreserved{retention,..}
                if retention.target_path.as_deref()==Some("new/sub") && retention.reason==TargetRetentionReason::StaleEvidence)));
            assert!(
                !messages
                    .iter()
                    .any(|msg| matches!(msg, StorageEntryMessage::Deleted(_)))
            );
        } else {
            assert_eq!(fs::read(target_path.join("new/f"))?, b"payload");
            assert!(!target_path.join("new/sub").try_exists()?);
        }
        return Ok(());
    }
    if case == DirectoryCase::RecreatedIntermediate {
        assert!(target_path.join(sub).is_dir());
        assert_eq!(fs::read(target_path.join("new/sub/untracked"))?, b"untracked");
        assert_eq!(fs::read(target_path.join("new/sub/recreated"))?, b"payload");
        assert!(messages.iter().any(|message| matches!(
            message, StorageEntryMessage::TargetPreserved { retention, .. }
                if retention.source_presence == SourcePresence::Present
                    && retention.source_path.as_deref() == Some("new/sub")
                    && retention.target_path.as_deref() == Some("new/sub")
        )));
        return Ok(());
    }
    if case == DirectoryCase::Nested {
        assert!(
            !target_path.join("new/sub").exists(),
            "子目录必须从父目录移动后的位置继续改名"
        );
    }
    assert!(messages.iter().any(|message| matches!(
        message, StorageEntryMessage::Renamed((from, to))
            if from.path().as_str() == "old/sub" && to.path().as_str() == sub
    )));
    assert!(!target_path.join(sub).join("removed").exists());
    assert_eq!(fs::read(target_path.join(sub).join("untracked"))?, b"untracked");
    assert_eq!(fs::read(target_path.join(&recreated))?, b"payload");
    assert_eq!(fs::read(source_path.join(&recreated))?, b"new source");
    assert!(messages.iter().any(|message| matches!(
        message, StorageEntryMessage::TargetPreserved { retention, .. }
            if retention.source_presence == SourcePresence::Present
                && retention.source_path.as_deref() == Some(recreated.as_str())
                && retention.target_path.as_deref() == Some("old/sub/recreated")
                && retention.reason == TargetRetentionReason::SourceDeletionUnconfirmed
    )));
    database.create_table(INCREMENTAL_SCAN_TABLE_BASE_NAME).await?;
    database.batch_insert_incremental_record(&messages).await?;
    let page = database
        .incremental_copy_changes(&run.execution_id, 0, 10)
        .await?
        .ok_or(DatabaseError::CopyExecutionUnavailable)?;
    let outcomes: Vec<_> = page
        .changes
        .iter()
        .map(|change| {
            (
                change.path.as_str(),
                change.source_presence.as_deref(),
                change.target_outcome.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        outcomes,
        [
            ("old/gone", Some("absent"), Some("deleted")),
            ("old/sub/recreated", Some("present"), Some("preserved")),
            ("old/sub/removed", Some("absent"), Some("deleted")),
            ("old/sub/removed/gone", Some("absent"), Some("deleted")),
        ]
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires owned ClickHouse pair from run-notification-archive-local.py --rename-generations"]
async fn real_retained_incremental_applies_confirmed_rename() -> Result<()> {
    let dsn = std::env::var("LAB_COPY_GENERATION_DSN")
        .map_err(|_| AppError::ConfigError("LAB_COPY_GENERATION_DSN must select an isolated server".into()))?;
    let admin = Client::default().with_url(&dsn).with_user("default");
    for cluster in [false, true] {
        let config = ClickHouseConfig {
            path_shard_dsns: None,
            mode: if cluster {
                ClickHouseMode::Cluster
            } else {
                ClickHouseMode::Single
            },
            cluster: cluster.then(|| "notification_cluster".into()),
            dsn: dsn.clone(),
            database: format!("ts_rename_apply_{}", Uuid::new_v4().simple()),
            username: "default".into(),
            password: None,
            dial_timeout: 10,
            read_timeout: 60,
        };
        let on_cluster = if cluster {
            " ON CLUSTER notification_cluster"
        } else {
            ""
        };
        admin
            .query(&format!("CREATE DATABASE {}{on_cluster}", config.database))
            .execute()
            .await
            .map_err(DatabaseError::from)?;
        let result: Result<()> = async {
            #[cfg(unix)]
            root_replacement_tests::after_first_deletion(&config).await?;
            #[cfg(unix)]
            apply_case(&config, "symlink").await?;
            for case in [
                DirectoryCase::ChildOut,
                DirectoryCase::ReplayedParent,
                DirectoryCase::Parent,
                DirectoryCase::Nested,
                DirectoryCase::RecreatedIntermediate,
                DirectoryCase::QueryFailure,
            ] {
                directory_deletions(&config, case).await?;
            }
            for case in ["file", "directory", "change_failed", "rename_failed", "cancelled"] {
                apply_case(&config, case).await?;
            }
            Ok(())
        }
        .await;
        let cleanup = admin
            .query(&format!("DROP DATABASE {}{on_cluster} SYNC", config.database))
            .execute()
            .await
            .map_err(DatabaseError::from);
        result?;
        cleanup?;
    }
    Ok(())
}
