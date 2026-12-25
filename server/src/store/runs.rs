//! Persists Run ownership, status, and provider call progress.
use sqlx::Row;

use crate::{
    model::{
        CheckpointId, ConversationId, CursorRunTraceSummary, LlmCallSummary, PreparedRun, RunId,
        RunKind, Usage,
    },
    Error, Result,
};

use super::{now_ms, Store};

/// Run reports are shared for diagnosis; cap their lists so one long Run
/// cannot turn the console request into a multi-megabyte payload.
const RUN_REPORT_LLM_CALL_LIMIT: i64 = 500;
const RUN_REPORT_TOOL_ROUND_LIMIT: i64 = 200;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunStatus {
    Running,
    Completed,
    Cancelled,
    Failed,
}

impl RunStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Cancelled => "cancelled",
            Self::Failed => "failed",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClaimedRun {
    pub run_id: RunId,
    pub conversation_id: ConversationId,
    pub head_checkpoint_id: CheckpointId,
    pub replaced_run_id: Option<RunId>,
}

/// One Run's diagnostic aggregate returned by `Store::run_report`: ownership,
/// provider calls, tool rounds and the matching Cursor route trace. Request and
/// response bodies, tool arguments and tool results are deliberately omitted so
/// the report can be shared without user content.
#[derive(Clone, Debug, serde::Serialize)]
pub struct RunReport {
    pub run: RunRecord,
    pub invalidated: Option<InvalidatedGeneration>,
    pub llm_calls: Vec<LlmCallSummary>,
    pub llm_calls_truncated: bool,
    pub tool_rounds: Vec<RunToolRound>,
    pub tool_rounds_truncated: bool,
    pub cursor_trace: Option<CursorRunTraceSummary>,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct RunRecord {
    pub run_id: String,
    pub conversation_id: String,
    pub cursor_request_id: Option<String>,
    pub parent_run_id: Option<String>,
    pub parent_tool_call_id: Option<String>,
    pub run_kind: String,
    pub subagent_kind: Option<String>,
    pub status: String,
    pub provider_call_index: i64,
    pub base_checkpoint_id: i64,
    pub head_checkpoint_id: i64,
    pub failure_category: Option<String>,
    pub failure_summary: Option<String>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct InvalidatedGeneration {
    pub reason: String,
    pub invalidated_at_ms: i64,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct RunToolRound {
    pub round_id: String,
    pub status: String,
    pub version: i64,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub calls: Vec<RunToolCallSummary>,
}

/// Summary of one tool call. Arguments, results and the assistant payload stay
/// in the database; only enough metadata for triage is exposed.
#[derive(Clone, Debug, serde::Serialize)]
pub struct RunToolCallSummary {
    pub call_index: i64,
    pub call_id: String,
    pub name: String,
    pub status: String,
    pub has_result: bool,
    pub result_is_error: Option<bool>,
    pub has_argument_error: bool,
    pub completed_at_ms: Option<i64>,
}

impl Store {
    pub async fn claim_run(&self, prepared: &PreparedRun) -> Result<ClaimedRun> {
        let _write = self.writes.lock().await;
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let now = now_ms();
        Self::ensure_conversation_tx(&mut tx, &prepared.conversation_id).await?;
        let belongs: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM conversation_checkpoints
                WHERE checkpoint_id = ? AND conversation_id = ?
             )",
        )
        .bind(prepared.base_checkpoint_id.0)
        .bind(prepared.conversation_id.as_str())
        .fetch_one(&mut *tx)
        .await?;
        if !belongs {
            return Err(Error::Store(format!(
                "base checkpoint {} does not belong to conversation {}",
                prepared.base_checkpoint_id, prepared.conversation_id
            )));
        }

        let replaced: Option<String> =
            sqlx::query_scalar("SELECT active_run_id FROM conversations WHERE conversation_id = ?")
                .bind(prepared.conversation_id.as_str())
                .fetch_one(&mut *tx)
                .await?;
        if let Some(replaced) = replaced.as_deref() {
            if replaced != prepared.run_id.as_str() {
                sqlx::query(
                    "UPDATE runs SET status = 'cancelled', updated_at_ms = ?
                     WHERE run_id = ? AND status = 'running'",
                )
                .bind(now)
                .bind(replaced)
                .execute(&mut *tx)
                .await?;
                sqlx::query(
                    "UPDATE llm_calls SET status = 'cancelled', finished_at_ms = ?,
                     duration_ms = MAX(0, ? - created_at_ms)
                     WHERE run_id = ? AND status = 'running'",
                )
                .bind(now)
                .bind(now)
                .bind(replaced)
                .execute(&mut *tx)
                .await?;
            }
        }

        let (parent_run_id, parent_tool_call_id, run_kind, subagent_kind) =
            run_kind_columns(&prepared.kind);
        sqlx::query(
            "INSERT INTO runs
             (run_id, cursor_request_id, conversation_id, base_checkpoint_id, head_checkpoint_id,
              parent_run_id, parent_tool_call_id, run_kind, subagent_kind,
              status, created_at_ms, updated_at_ms)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'running', ?, ?)",
        )
        .bind(prepared.run_id.as_str())
        .bind(prepared.cursor_request_id.as_deref())
        .bind(prepared.conversation_id.as_str())
        .bind(prepared.base_checkpoint_id.0)
        .bind(prepared.base_checkpoint_id.0)
        .bind(parent_run_id)
        .bind(parent_tool_call_id)
        .bind(run_kind)
        .bind(subagent_kind)
        .bind(now)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "UPDATE conversations
             SET current_checkpoint_id = ?, active_run_id = ?, updated_at_ms = ?
             WHERE conversation_id = ?",
        )
        .bind(prepared.base_checkpoint_id.0)
        .bind(prepared.run_id.as_str())
        .bind(now)
        .bind(prepared.conversation_id.as_str())
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(ClaimedRun {
            run_id: prepared.run_id.clone(),
            conversation_id: prepared.conversation_id.clone(),
            head_checkpoint_id: prepared.base_checkpoint_id,
            replaced_run_id: replaced
                .filter(|run| run != prepared.run_id.as_str())
                .map(RunId),
        })
    }

    pub async fn active_run_for_cursor_request(
        &self,
        cursor_request_id: &str,
    ) -> Result<Option<RunId>> {
        let run_id: Option<String> = sqlx::query_scalar(
            "SELECT run_id FROM runs
             WHERE cursor_request_id = ? AND status = 'running'
             ORDER BY created_at_ms DESC
             LIMIT 1",
        )
        .bind(cursor_request_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(run_id.map(RunId))
    }

    pub async fn begin_provider_call(&self, run_id: &RunId) -> Result<u64> {
        let _write = self.writes.lock().await;
        let index: Option<i64> = sqlx::query_scalar(
            "UPDATE runs SET provider_call_index = provider_call_index + 1, updated_at_ms = ?
             WHERE run_id = ? AND status = 'running'
             RETURNING provider_call_index",
        )
        .bind(now_ms())
        .bind(run_id.as_str())
        .fetch_optional(&self.pool)
        .await?;
        index
            .map(|index| index as u64)
            .ok_or_else(|| Error::Store(format!("run is not active: {run_id}")))
    }

    pub async fn finish_run(
        &self,
        run_id: &RunId,
        status: RunStatus,
        usage: Option<Usage>,
        failure: Option<(&str, &str)>,
    ) -> Result<bool> {
        let usage_json = serde_json::to_string(&usage)?;
        let _write = self.writes.lock().await;
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let row = sqlx::query(
            "SELECT conversation_id, status, failure_category, failure_summary
             FROM runs WHERE run_id = ?",
        )
        .bind(run_id.as_str())
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = row else {
            return Err(Error::RunNotFound(run_id.to_string()));
        };
        let conversation_id: String = row.get("conversation_id");
        let current_status: String = row.get("status");
        let (requested_category, requested_summary) = failure.unzip();
        let terminal_status = if current_status == "running" {
            status.as_str()
        } else {
            current_status.as_str()
        };
        let stored_category: Option<String> = row.get("failure_category");
        let stored_summary: Option<String> = row.get("failure_summary");
        let (category, summary) = if current_status == "running" {
            (requested_category, requested_summary)
        } else {
            (stored_category.as_deref(), stored_summary.as_deref())
        };
        let now = now_ms();
        sqlx::query(
            "UPDATE runs SET status = ?, turn_usage_json = ?, failure_category = ?,
             failure_summary = ?, updated_at_ms = ?
             WHERE run_id = ? AND status = 'running'",
        )
        .bind(status.as_str())
        .bind(usage_json)
        .bind(category)
        .bind(summary)
        .bind(now)
        .bind(run_id.as_str())
        .execute(&mut *tx)
        .await?;
        let (call_status, call_error_kind, call_error_message) = match terminal_status {
            "cancelled" => ("cancelled", None, None),
            "failed" => ("error", category, summary),
            "completed" => (
                "error",
                Some("internal"),
                Some("Run completed before LLM call reached a terminal state"),
            ),
            value => {
                return Err(Error::Store(format!(
                    "cannot finish LLM calls for non-terminal Run status: {value}"
                )))
            }
        };
        sqlx::query(
            "UPDATE llm_calls SET status = ?, finished_at_ms = ?,
             duration_ms = MAX(0, ? - created_at_ms), error_kind = ?, error_message = ?
             WHERE run_id = ? AND status = 'running'",
        )
        .bind(call_status)
        .bind(now)
        .bind(now)
        .bind(call_error_kind)
        .bind(call_error_message)
        .bind(run_id.as_str())
        .execute(&mut *tx)
        .await?;
        let released = sqlx::query(
            "UPDATE conversations SET active_run_id = NULL, updated_at_ms = ?
             WHERE conversation_id = ? AND active_run_id = ?",
        )
        .bind(now)
        .bind(conversation_id)
        .bind(run_id.as_str())
        .execute(&mut *tx)
        .await?
        .rows_affected()
            == 1;
        tx.commit().await?;
        Ok(released)
    }

    /// Records that `run_id` was cancelled or superseded so background task
    /// completions originating from it must not start another model turn. The
    /// in-memory registry already holds the same marker; this survives an
    /// engine restart between the cancel and the late completion.
    pub async fn mark_generation_invalidated(&self, run_id: &RunId, reason: &str) -> Result<()> {
        let _write = self.writes.lock().await;
        sqlx::query(
            "INSERT INTO invalidated_generations (run_id, reason, invalidated_at_ms)
             VALUES (?, ?, ?)
             ON CONFLICT(run_id) DO UPDATE SET
                 reason = excluded.reason,
                 invalidated_at_ms = excluded.invalidated_at_ms",
        )
        .bind(run_id.as_str())
        .bind(reason)
        .bind(now_ms())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn is_generation_invalidated(&self, run_id: &RunId) -> Result<bool> {
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM invalidated_generations WHERE run_id = ?)",
        )
        .bind(run_id.as_str())
        .fetch_one(&self.pool)
        .await?;
        Ok(exists)
    }

    /// Read-only aggregate for one Run used by the bridge console's per-Run
    /// diagnostics export (`GET /__byok-api__/runs/{run_id}`). Returns `None`
    /// when the Run is unknown. Both the on-disk store and the lite in-memory
    /// store share the same schema and queries.
    pub async fn run_report(&self, run_id: &str) -> Result<Option<RunReport>> {
        let Some(row) = sqlx::query(
            "SELECT run_id, conversation_id, cursor_request_id, parent_run_id,
                    parent_tool_call_id, run_kind, subagent_kind, status,
                    provider_call_index, base_checkpoint_id, head_checkpoint_id,
                    failure_category, failure_summary, created_at_ms, updated_at_ms
             FROM runs WHERE run_id = ?",
        )
        .bind(run_id)
        .fetch_optional(&self.pool)
        .await?
        else {
            return Ok(None);
        };
        let run = RunRecord {
            run_id: row.try_get("run_id")?,
            conversation_id: row.try_get("conversation_id")?,
            cursor_request_id: row.try_get("cursor_request_id")?,
            parent_run_id: row.try_get("parent_run_id")?,
            parent_tool_call_id: row.try_get("parent_tool_call_id")?,
            run_kind: row.try_get("run_kind")?,
            subagent_kind: row.try_get("subagent_kind")?,
            status: row.try_get("status")?,
            provider_call_index: row.try_get("provider_call_index")?,
            base_checkpoint_id: row.try_get("base_checkpoint_id")?,
            head_checkpoint_id: row.try_get("head_checkpoint_id")?,
            failure_category: row.try_get("failure_category")?,
            failure_summary: row.try_get("failure_summary")?,
            created_at_ms: row.try_get("created_at_ms")?,
            updated_at_ms: row.try_get("updated_at_ms")?,
        };
        let invalidated = sqlx::query(
            "SELECT reason, invalidated_at_ms FROM invalidated_generations WHERE run_id = ?",
        )
        .bind(run_id)
        .fetch_optional(&self.pool)
        .await?
        .map(|row| -> Result<InvalidatedGeneration> {
            Ok(InvalidatedGeneration {
                reason: row.try_get("reason")?,
                invalidated_at_ms: row.try_get("invalidated_at_ms")?,
            })
        })
        .transpose()?;

        let mut call_rows = sqlx::query(
            "SELECT * FROM llm_calls WHERE run_id = ?
             ORDER BY provider_call_index, created_at_ms LIMIT ?",
        )
        .bind(run_id)
        .bind(RUN_REPORT_LLM_CALL_LIMIT + 1)
        .fetch_all(&self.pool)
        .await?;
        let llm_calls_truncated = call_rows.len() as i64 > RUN_REPORT_LLM_CALL_LIMIT;
        call_rows.truncate(RUN_REPORT_LLM_CALL_LIMIT as usize);
        let llm_calls = call_rows
            .into_iter()
            .map(super::llm_calls::summary_from_row)
            .collect::<Result<Vec<_>>>()?;

        let mut round_rows = sqlx::query(
            "SELECT round_id, status, version, created_at_ms, updated_at_ms
             FROM tool_rounds WHERE run_id = ?
             ORDER BY created_at_ms, round_id LIMIT ?",
        )
        .bind(run_id)
        .bind(RUN_REPORT_TOOL_ROUND_LIMIT + 1)
        .fetch_all(&self.pool)
        .await?;
        let tool_rounds_truncated = round_rows.len() as i64 > RUN_REPORT_TOOL_ROUND_LIMIT;
        round_rows.truncate(RUN_REPORT_TOOL_ROUND_LIMIT as usize);
        let mut tool_rounds = Vec::with_capacity(round_rows.len());
        for row in round_rows {
            let round_id: String = row.try_get("round_id")?;
            let call_rows = sqlx::query(
                "SELECT call_index, call_id, name, status,
                        result_content IS NOT NULL AS has_result,
                        result_is_error, argument_error IS NOT NULL AS has_argument_error,
                        completed_at_ms
                 FROM tool_round_calls WHERE round_id = ? ORDER BY call_index",
            )
            .bind(&round_id)
            .fetch_all(&self.pool)
            .await?;
            let calls = call_rows
                .into_iter()
                .map(|call| -> Result<RunToolCallSummary> {
                    let has_result: i64 = call.try_get("has_result")?;
                    let result_is_error: Option<i64> = call.try_get("result_is_error")?;
                    let has_argument_error: i64 = call.try_get("has_argument_error")?;
                    Ok(RunToolCallSummary {
                        call_index: call.try_get("call_index")?,
                        call_id: call.try_get("call_id")?,
                        name: call.try_get("name")?,
                        status: call.try_get("status")?,
                        has_result: has_result != 0,
                        result_is_error: result_is_error.map(|value| value != 0),
                        has_argument_error: has_argument_error != 0,
                        completed_at_ms: call.try_get("completed_at_ms")?,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            tool_rounds.push(RunToolRound {
                round_id,
                status: row.try_get("status")?,
                version: row.try_get("version")?,
                created_at_ms: row.try_get("created_at_ms")?,
                updated_at_ms: row.try_get("updated_at_ms")?,
                calls,
            });
        }

        let cursor_trace = match run.cursor_request_id.as_deref() {
            Some(request_id) if !request_id.is_empty() => self.cursor_trace(request_id).await?,
            _ => None,
        };

        Ok(Some(RunReport {
            run,
            invalidated,
            llm_calls,
            llm_calls_truncated,
            tool_rounds,
            tool_rounds_truncated,
            cursor_trace,
        }))
    }
}

fn run_kind_columns(kind: &RunKind) -> (Option<&str>, Option<&str>, &'static str, Option<String>) {
    match kind {
        RunKind::Root => (None, None, "root", None),
        RunKind::Subagent {
            parent_run_id,
            parent_tool_call_id,
            kind,
            ..
        } => (
            Some(parent_run_id.as_str()),
            Some(parent_tool_call_id.as_str()),
            "subagent",
            Some(match kind {
                crate::model::SubagentKind::GeneralPurpose => "generalPurpose".into(),
                crate::model::SubagentKind::Named(name) => name.clone(),
            }),
        ),
    }
}
