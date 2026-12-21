//! 回调接收事务：明细去重独立于进度排序，提交后才能返回批次 ACK。

use std::{cmp::Ordering, collections::BTreeMap};

use sqlx::{QueryBuilder, Sqlite, Transaction};
use task_model::diagnostics::{
    CallbackAck, CallbackIdentity, DiagnosticBatch, DiagnosticEvent, MAX_DIAGNOSTIC_BATCH_EVENTS,
};

use crate::domain::progress::{ProgressReceipt, ProgressSubmission};
use crate::error::{Result, WebError};

pub async fn receive(
    transaction: &mut Transaction<'_, Sqlite>, submission: ProgressSubmission<'_>,
) -> Result<ProgressReceipt> {
    let task_id = &submission.progress.task_id;
    let (running, started): (bool, Option<String>) =
        sqlx::query_as("SELECT status='running',started_at FROM migration_tasks WHERE id=?")
            .bind(task_id)
            .fetch_optional(&mut **transaction)
            .await?
            .ok_or_else(|| WebError::TaskNotFound(task_id.clone()))?;
    validate_submission(&submission)?;
    // 历史执行仍可补投明细。启动后只有对应当前执行的回调才能重建进度和统计。
    let current_execution = if let Some(execution_id) = submission.execution_id {
        let (active, version): (bool, String) =
            sqlx::query_as("SELECT status='running',started_at FROM task_executions WHERE id=? AND task_id=?")
                .bind(execution_id)
                .bind(task_id)
                .fetch_optional(&mut **transaction)
                .await?
                .ok_or_else(invalid_callback)?;
        active && started.as_ref().is_none_or(|start| *start == version)
    } else {
        started.is_none()
    };
    if let Some(batch) = submission.diagnostics {
        store_batch(transaction, task_id, batch).await?;
    }
    let current: Option<(String, bool)> =
        sqlx::query_as("SELECT identity_json,is_final FROM task_callback_cursor WHERE task_id=?")
            .bind(task_id)
            .fetch_optional(&mut **transaction)
            .await?;
    let mut accepted = match (submission.identity, current) {
        (Some(identity), Some((json, final_report))) => follows(
            identity,
            &serde_json::from_str(&json)?,
            final_report && !submission.progress.is_final,
        ),
        (Some(_), None) | (None, None) => true,
        (None, Some(_)) => false,
    };
    accepted &= running && current_execution;
    if accepted {
        store_progress(transaction, &submission).await?;
    }
    Ok(ProgressReceipt {
        accepted,
        ack: CallbackAck {
            batch_id: submission.diagnostics.map(|batch| batch.batch_id.clone()),
        },
    })
}

fn validate_submission(submission: &ProgressSubmission<'_>) -> Result<()> {
    if let Some(identity) = submission.identity {
        if !valid_id(&identity.round_id)
            || !valid_id(&identity.attempt_id)
            || identity.round_started_at_millis > identity.attempt_started_at_millis
        {
            return Err(invalid_callback());
        }
    }
    if let Some(batch) = submission.diagnostics {
        if !valid_id(&batch.batch_id) || batch.events.len() > MAX_DIAGNOSTIC_BATCH_EVENTS {
            return Err(invalid_callback());
        }
        for event in &batch.events {
            if !valid_id(&event.event_id)
                || !valid_id(&event.round_id)
                || !valid_id(&event.attempt_id)
                || submission
                    .identity
                    .is_none_or(|identity| identity.round_id != event.round_id)
            {
                return Err(invalid_callback());
            }
        }
        if submission.identity.is_none() {
            return Err(invalid_callback());
        }
    }
    Ok(())
}

fn valid_id(value: &str) -> bool {
    !value.is_empty() && value.len() <= 256 && value.chars().all(|c| c.is_ascii_alphanumeric() || "-_:./".contains(c))
}

fn invalid_callback() -> WebError {
    WebError::ValidationError("Invalid callback diagnostic identity or batch".into())
}

fn follows(next: &CallbackIdentity, current: &CallbackIdentity, periodic_after_final: bool) -> bool {
    match next.round_started_at_millis.cmp(&current.round_started_at_millis) {
        Ordering::Greater => return next.round_id != current.round_id,
        Ordering::Less => return false,
        Ordering::Equal if next.round_id != current.round_id => return false,
        Ordering::Equal => {}
    }
    match next.attempt_started_at_millis.cmp(&current.attempt_started_at_millis) {
        Ordering::Greater => next.attempt_id != current.attempt_id,
        Ordering::Less => false,
        Ordering::Equal => {
            next.attempt_id == current.attempt_id && next.sequence > current.sequence && !periodic_after_final
        }
    }
}

async fn store_batch(transaction: &mut Transaction<'_, Sqlite>, task_id: &str, batch: &DiagnosticBatch) -> Result<()> {
    let mut sanitized = batch.clone();
    for event in &mut sanitized.events {
        event.sanitize();
    }
    let json = serde_json::to_string(&sanitized)?;
    let existing: Option<String> =
        sqlx::query_scalar("SELECT batch_json FROM task_diagnostic_batches WHERE task_id=? AND batch_id=?")
            .bind(task_id)
            .bind(&batch.batch_id)
            .fetch_optional(&mut **transaction)
            .await?;
    if let Some(existing) = existing {
        return if existing == json {
            Ok(())
        } else {
            Err(invalid_callback())
        };
    }
    store_events(transaction, task_id, &sanitized.events).await?;
    sqlx::query("INSERT INTO task_diagnostic_batches(task_id,batch_id,batch_json) VALUES (?,?,?)")
        .bind(task_id)
        .bind(&batch.batch_id)
        .bind(json)
        .execute(&mut **transaction)
        .await?;
    let omitted: Option<String> =
        sqlx::query_scalar("SELECT omitted_count FROM task_diagnostic_summary WHERE task_id=?")
            .bind(task_id)
            .fetch_optional(&mut **transaction)
            .await?;
    let total = parse_omitted(omitted.as_deref())?.saturating_add(batch.omitted_count);
    sqlx::query("INSERT INTO task_diagnostic_summary(task_id,omitted_count) VALUES (?,?) ON CONFLICT(task_id) DO UPDATE SET omitted_count=excluded.omitted_count")
        .bind(task_id).bind(total.to_string()).execute(&mut **transaction).await?;
    Ok(())
}

async fn store_events(
    transaction: &mut Transaction<'_, Sqlite>, task_id: &str, incoming: &[DiagnosticEvent],
) -> Result<()> {
    if incoming.is_empty() {
        return Ok(());
    }
    let mut events = BTreeMap::new();
    for event in incoming {
        let json = serde_json::to_string(event)?;
        if events
            .insert(event.event_id.as_str(), json.clone())
            .is_some_and(|existing| existing != json)
        {
            return Err(invalid_callback());
        }
    }
    let mut select = QueryBuilder::new("SELECT event_id,event_json FROM task_diagnostic_events WHERE task_id=");
    select.push_bind(task_id).push(" AND event_id IN (");
    let mut ids = select.separated(",");
    for id in events.keys() {
        ids.push_bind(*id);
    }
    ids.push_unseparated(")");
    let existing = select
        .build_query_as::<(String, String)>()
        .fetch_all(&mut **transaction)
        .await?;
    for (id, json) in existing {
        if events.get(id.as_str()) != Some(&json) {
            return Err(invalid_callback());
        }
    }
    let mut insert = QueryBuilder::new("INSERT OR IGNORE INTO task_diagnostic_events(task_id,event_id,event_json) ");
    insert.push_values(events.iter(), |mut row, (id, json)| {
        row.push_bind(task_id).push_bind(*id).push_bind(json);
    });
    insert.build().execute(&mut **transaction).await?;
    Ok(())
}

pub(super) fn parse_omitted(value: Option<&str>) -> Result<u64> {
    Ok(value.map(serde_json::from_str).transpose()?.unwrap_or(0))
}

async fn store_progress(transaction: &mut Transaction<'_, Sqlite>, submission: &ProgressSubmission<'_>) -> Result<()> {
    let progress = submission.progress;
    sqlx::query("INSERT INTO task_progress(task_id,report_json,is_final,updated_at) VALUES (?,?,?,?) ON CONFLICT(task_id) DO UPDATE SET report_json=excluded.report_json,is_final=excluded.is_final,updated_at=excluded.updated_at")
        .bind(&progress.task_id).bind(&progress.report_json).bind(progress.is_final).bind(progress.updated_at.to_rfc3339())
        .execute(&mut **transaction).await?;
    if let Some(identity) = submission.identity {
        sqlx::query("INSERT INTO task_callback_cursor(task_id,identity_json,is_final) VALUES (?,?,?) ON CONFLICT(task_id) DO UPDATE SET identity_json=excluded.identity_json,is_final=excluded.is_final")
            .bind(&progress.task_id).bind(serde_json::to_string(identity)?).bind(progress.is_final)
            .execute(&mut **transaction).await?;
    }
    if let Some(stats) = submission.final_stats {
        // 绑定执行 ID 后，旧进程的最终报告不能给新执行记录写统计。
        sqlx::query("UPDATE task_executions SET stats_json=? WHERE id=COALESCE(?,(SELECT id FROM task_executions WHERE task_id=? AND status='running' ORDER BY started_at DESC LIMIT 1)) AND task_id=? AND status='running'")
            .bind(serde_json::to_string(stats)?).bind(submission.execution_id).bind(&progress.task_id).bind(&progress.task_id)
            .execute(&mut **transaction).await?;
    }
    Ok(())
}
