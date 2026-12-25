//! Compiles non-interrupting runtime information into append-only Messages.
use std::collections::BTreeMap;

use crate::{
    cursor::{protocol::proto::agent::v1 as pb, services::blob_sync::BlobSynchronizer},
    Error, Result,
};

pub(super) const FOLLOW_UP: &str = concat!(
    "Perform any necessary follow-up actions in response to the subagent completion above. ",
    "If no follow-up work is needed, no further action is required. ",
    "If you mention an agent or subagent in your response, link it with the `[Name](id)` ",
    "Don't use generic label such as `[agent]`, `[worker]`, or `[subagent]`. ",
    "For cloud subagents, when the agent has edited code, link to `[Review](bc-id#changes)`, ",
    "or, if you know the exact added and deleted line counts, `[Review +A −D](bc-id#changes)`, ",
    "replacing A and D with those counts. Never write A or D literally. ",
    "Use `[Try Live](bc-id#desktop)` only when the agent used computer use. ",
    "Don't repeat the same confirmation every time."
);

/// Shell completion notifications only need a reply when the result matters.
/// The previous wording ("Briefly inform the user about the task result")
/// forced an extra assistant message on every background shell exit — even an
/// aborted task the model had already moved past — which the client rendered
/// after the conclusion (issue #63).
pub(super) const SHELL_FOLLOW_UP: &str = concat!(
    "Only notify the user about the background shell task result if it changes your conclusions, ",
    "unblocks further work, or requires user action. ",
    "If the task ended as expected without affecting the conversation, ",
    "do not reply to this notification and do not restate the result. ",
    "Perform any follow-up actions the result requires."
);

/// A failed background shell still needs to reach the user: keep an explicit
/// instruction when any finished shell completion reports `status: error`.
pub(super) const SHELL_FOLLOW_UP_FAILED: &str = concat!(
    "The background shell task failed. ",
    "Briefly inform the user about the failure and perform any follow-up actions (if needed)."
);

#[derive(Debug)]
pub(super) struct Projection {
    pub context: String,
    pub turn_user: pb::UserMessage,
}

/// Tool call ids of the entries that actually finish a task. Progress and
/// reparenting notices share the tool call id with the real finish, so they
/// must never consume its deduplication slot.
pub(crate) fn finished_tool_call_ids(action: &pb::BackgroundTaskCompletionAction) -> Vec<&str> {
    action
        .completions
        .iter()
        .filter(|completion| {
            completion.reason == pb::BackgroundTaskCompletionReason::TaskFinished as i32
        })
        .filter_map(|completion| {
            completion
                .tool_call_id
                .as_deref()
                .filter(|id| !id.is_empty())
        })
        .collect()
}

/// Validates the shape of a completion batch without touching conversation
/// state. Runs before any deduplication slot is taken, so a rejected batch
/// never blocks the client's corrected retry.
pub(crate) fn validate_background_completion_structure(
    action: &pb::BackgroundTaskCompletionAction,
) -> Result<()> {
    if action.completions.is_empty() {
        return Err(Error::Protocol(
            "background task completion action contains no completion".into(),
        ));
    }
    let mut seen = std::collections::HashSet::new();
    for completion in &action.completions {
        let kind = pb::BackgroundTaskKind::try_from(completion.kind).map_err(|_| {
            Error::Protocol(format!("unknown background task kind: {}", completion.kind))
        })?;
        if kind == pb::BackgroundTaskKind::Unspecified {
            return Err(Error::Protocol(format!(
                "background task completion has invalid kind: {}",
                kind.as_str_name()
            )));
        }
        let reason =
            pb::BackgroundTaskCompletionReason::try_from(completion.reason).map_err(|_| {
                Error::Protocol(format!(
                    "unknown background task completion reason: {}",
                    completion.reason
                ))
            })?;
        if reason != pb::BackgroundTaskCompletionReason::TaskFinished {
            // Progress and reparenting notifications are informational; the
            // client batches them together with the real finish notification.
            continue;
        }
        if completion.task_id.is_empty() || completion.title.is_empty() {
            return Err(Error::Protocol(
                "background task completion requires task_id and title".into(),
            ));
        }
        let tool_call_id = completion
            .tool_call_id
            .as_deref()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| {
                Error::Protocol("background task completion has no tool_call_id".into())
            })?;
        if !seen.insert((kind.as_str_name(), tool_call_id)) {
            return Err(Error::Protocol(format!(
                "duplicate background task completion: {}:{tool_call_id}",
                kind.as_str_name()
            )));
        }
    }
    Ok(())
}

pub(super) fn project(
    action: &pb::BackgroundTaskCompletionAction,
    mode: i32,
    resolve_subagent_id: impl Fn(&str) -> Option<String>,
) -> Result<Projection> {
    validate_background_completion_structure(action)?;

    let mut completions = BTreeMap::new();
    let mut has_shell = false;
    let mut has_subagent = false;
    for completion in &action.completions {
        let kind = pb::BackgroundTaskKind::try_from(completion.kind).map_err(|_| {
            Error::Protocol(format!("unknown background task kind: {}", completion.kind))
        })?;
        let reason =
            pb::BackgroundTaskCompletionReason::try_from(completion.reason).map_err(|_| {
                Error::Protocol(format!(
                    "unknown background task completion reason: {}",
                    completion.reason
                ))
            })?;
        if reason != pb::BackgroundTaskCompletionReason::TaskFinished {
            continue;
        }
        let tool_call_id = completion
            .tool_call_id
            .as_deref()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| {
                Error::Protocol("background task completion has no tool_call_id".into())
            })?;
        let agent_id = match kind {
            pb::BackgroundTaskKind::Shell => {
                has_shell = true;
                None
            }
            pb::BackgroundTaskKind::Subagent => {
                has_subagent = true;
                // The client may omit the child id on a retry. The parent
                // checkpoint already bound this tool call to a subagent when
                // the Task call was dispatched, so recover it before rejecting
                // the notification.
                let provided = completion
                    .subagent_id
                    .as_deref()
                    .filter(|id| !id.is_empty())
                    .map(str::to_string);
                Some(
                    provided
                        .or_else(|| resolve_subagent_id(tool_call_id))
                        .ok_or_else(|| {
                            Error::Protocol(
                                "background subagent completion has no subagent_id".into(),
                            )
                        })?,
                )
            }
            pb::BackgroundTaskKind::Unspecified => unreachable!(),
        };
        let task_identity = agent_id.as_deref().unwrap_or(&completion.task_id);
        let identity = format!("{}:{task_identity}:{tool_call_id}", kind.as_str_name());
        let context = completion_context(completion, kind, agent_id.as_deref())?;
        if completions
            .insert(identity.clone(), (completion, context))
            .is_some()
        {
            return Err(Error::Protocol(format!(
                "duplicate background task completion: {identity}"
            )));
        }
    }

    let (first, _) = completions.values().next().ok_or_else(|| {
        Error::Protocol("background task notification contains no finished task".into())
    })?;
    let shell_failed = completions.values().any(|(completion, _)| {
        completion.kind == pb::BackgroundTaskKind::Shell as i32
            && completion.status == pb::BackgroundTaskStatus::Error as i32
    });
    let shell_text = if shell_failed {
        SHELL_FOLLOW_UP_FAILED
    } else {
        SHELL_FOLLOW_UP
    };
    let text = match (has_shell, has_subagent) {
        (true, false) => shell_text.into(),
        (false, true) => FOLLOW_UP.into(),
        (true, true) => format!("{shell_text}\n\n{FOLLOW_UP}"),
        (false, false) => unreachable!(),
    };
    Ok(Projection {
        context: completions
            .values()
            .map(|(_, context)| context.as_str())
            .collect::<Vec<_>>()
            .join("\n\n"),
        turn_user: pb::UserMessage {
            text,
            message_id: format!(
                "background-completed:{}",
                completions.keys().cloned().collect::<Vec<_>>().join(":")
            ),
            mode,
            is_simulated_msg: Some(true),
            simulated_msg_reason: Some(pb::SimulatedMsgReason::BackgroundTaskCompletion as i32),
            simulated_message_metadata: Some(pb::user_message::SimulatedMessageMetadata {
                title: Some(first.title.clone()),
                task_id: Some(first.task_id.clone()),
                ..Default::default()
            }),
            ..Default::default()
        },
    })
}

/// Compiles a completion notification into the message pair that resumes the
/// parent conversation: the runtime event identity, the simulated user message
/// Cursor renders, and the canonical message the model consumes.
pub(crate) async fn compile_background_completion(
    action: &pb::BackgroundTaskCompletionAction,
    mode: i32,
    request_context: &pb::RequestContext,
    blobs: &BlobSynchronizer,
    resolve_subagent_id: impl Fn(&str) -> Option<String>,
) -> Result<(String, pb::UserMessage, crate::model::CanonicalMessage)> {
    let projection = project(action, mode, resolve_subagent_id)?;
    let event_id = projection.turn_user.message_id.clone();
    let (message, _) = super::break_messages::compile_background(
        event_id.clone(),
        &projection.turn_user,
        request_context,
        &projection.context,
        blobs,
    )
    .await?;
    Ok((event_id, projection.turn_user, message))
}

fn status(completion: &pb::BackgroundTaskCompletion) -> Result<pb::BackgroundTaskStatus> {
    let status = pb::BackgroundTaskStatus::try_from(completion.status).map_err(|_| {
        Error::Protocol(format!(
            "unknown background task status: {}",
            completion.status
        ))
    })?;
    if status == pb::BackgroundTaskStatus::Unspecified {
        return Err(Error::Protocol(
            "background task completion has unspecified status".into(),
        ));
    }
    Ok(status)
}

fn completion_context(
    completion: &pb::BackgroundTaskCompletion,
    kind: pb::BackgroundTaskKind,
    agent_id: Option<&str>,
) -> Result<String> {
    let status = status(completion)?;
    let mut fields = vec![
        format!(
            "kind: {}",
            match kind {
                pb::BackgroundTaskKind::Shell => "shell",
                pb::BackgroundTaskKind::Subagent => "subagent",
                pb::BackgroundTaskKind::Unspecified => unreachable!(),
            }
        ),
        format!("status: {}", status_name(status)),
        format!("task_id: {}", completion.task_id),
        format!("title: {}", completion.title),
    ];
    optional_field(
        &mut fields,
        "tool_call_id",
        completion.tool_call_id.as_deref(),
    );
    optional_field(&mut fields, "agent_id", agent_id);
    optional_field(&mut fields, "detail", completion.detail.as_deref());
    optional_field(
        &mut fields,
        "output_path",
        completion.output_path.as_deref(),
    );
    optional_field(&mut fields, "thread_id", completion.thread_id.as_deref());
    Ok(format!(
        "<system_notification>\nThe following task has finished. If you were already aware, ignore this notification and do not restate prior responses.\n\n<task>\n{}\n</task>\n</system_notification>",
        fields.join("\n")
    ))
}

fn optional_field(fields: &mut Vec<String>, name: &str, value: Option<&str>) {
    if let Some(value) = value.filter(|value| !value.is_empty()) {
        fields.push(format!("{name}: {value}"));
    }
}

fn status_name(status: pb::BackgroundTaskStatus) -> &'static str {
    match status {
        pb::BackgroundTaskStatus::Success => "success",
        pb::BackgroundTaskStatus::Error => "error",
        pb::BackgroundTaskStatus::Aborted => "aborted",
        pb::BackgroundTaskStatus::Unspecified => unreachable!(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn completion(subagent_id: Option<&str>, tool_call_id: &str) -> pb::BackgroundTaskCompletion {
        pb::BackgroundTaskCompletion {
            task_id: "task-1".into(),
            kind: pb::BackgroundTaskKind::Subagent as i32,
            status: pb::BackgroundTaskStatus::Success as i32,
            title: "Subagent task".into(),
            reason: pb::BackgroundTaskCompletionReason::TaskFinished as i32,
            subagent_id: subagent_id.map(str::to_string),
            tool_call_id: Some(tool_call_id.into()),
            ..Default::default()
        }
    }

    fn action(
        completions: Vec<pb::BackgroundTaskCompletion>,
    ) -> pb::BackgroundTaskCompletionAction {
        pb::BackgroundTaskCompletionAction { completions }
    }

    #[test]
    fn recovers_missing_subagent_id_from_parent_binding() {
        let projection = project(
            &action(vec![completion(None, "call-1")]),
            pb::AgentMode::Agent as i32,
            |tool_call_id| (tool_call_id == "call-1").then(|| "agent-1".into()),
        )
        .expect("the checkpoint binding should recover the child id");
        assert!(projection.context.contains("agent_id: agent-1"));
    }

    #[test]
    fn rejects_missing_subagent_id_without_parent_binding() {
        let error = project(
            &action(vec![completion(None, "call-1")]),
            pb::AgentMode::Agent as i32,
            |_| None,
        )
        .expect_err("an unbound completion must be rejected");
        assert!(error.to_string().contains("no subagent_id"));
    }

    #[test]
    fn only_finished_notifications_consume_the_dedup_slot() {
        let mut progress = completion(Some("agent-1"), "call-1");
        progress.reason = pb::BackgroundTaskCompletionReason::TaskProgress as i32;
        let batch = action(vec![progress, completion(Some("agent-1"), "call-1")]);
        let ids = finished_tool_call_ids(&batch);
        assert_eq!(
            ids,
            vec!["call-1"],
            "a progress notice must not reserve the slot of the real finish"
        );
    }

    #[test]
    fn structure_rejects_duplicate_tool_calls_before_any_dedup_state() {
        let error = validate_background_completion_structure(&action(vec![
            completion(Some("agent-1"), "call-1"),
            completion(Some("agent-1"), "call-1"),
        ]))
        .expect_err("a batch repeating a tool call must be rejected");
        assert!(error
            .to_string()
            .contains("duplicate background task completion"));
    }

    fn shell_completion(
        status: pb::BackgroundTaskStatus,
        tool_call_id: &str,
    ) -> pb::BackgroundTaskCompletion {
        pb::BackgroundTaskCompletion {
            task_id: "task-1".into(),
            kind: pb::BackgroundTaskKind::Shell as i32,
            status: status as i32,
            title: "Shell task".into(),
            reason: pb::BackgroundTaskCompletionReason::TaskFinished as i32,
            tool_call_id: Some(tool_call_id.into()),
            ..Default::default()
        }
    }

    #[test]
    fn shell_completion_only_notifies_when_the_result_matters() {
        for status in [
            pb::BackgroundTaskStatus::Success,
            pb::BackgroundTaskStatus::Aborted,
        ] {
            let projection = project(
                &action(vec![shell_completion(status, "shell-1")]),
                pb::AgentMode::Agent as i32,
                |_| None,
            )
            .unwrap();
            assert_eq!(projection.turn_user.text, SHELL_FOLLOW_UP);
            assert!(
                !projection.turn_user.text.contains("Briefly inform"),
                "routine shell exits must not force a user-facing reply"
            );
            assert!(projection.turn_user.text.contains("Only notify the user"));
        }

        let failed = project(
            &action(vec![shell_completion(
                pb::BackgroundTaskStatus::Error,
                "shell-1",
            )]),
            pb::AgentMode::Agent as i32,
            |_| None,
        )
        .unwrap();
        assert_eq!(failed.turn_user.text, SHELL_FOLLOW_UP_FAILED);
        assert!(failed.turn_user.text.contains("failed"));
        assert!(failed.context.contains("status: error"));
    }

    #[test]
    fn mixed_shell_and_subagent_completion_keeps_both_prompts() {
        let projection = project(
            &action(vec![
                shell_completion(pb::BackgroundTaskStatus::Success, "shell-1"),
                completion(Some("agent-1"), "call-1"),
            ]),
            pb::AgentMode::Agent as i32,
            |_| Some("agent-1".into()),
        )
        .unwrap();
        assert!(projection.turn_user.text.contains(SHELL_FOLLOW_UP));
        assert!(projection.turn_user.text.contains(FOLLOW_UP));

        let failed = project(
            &action(vec![
                shell_completion(pb::BackgroundTaskStatus::Error, "shell-1"),
                completion(Some("agent-1"), "call-1"),
            ]),
            pb::AgentMode::Agent as i32,
            |_| Some("agent-1".into()),
        )
        .unwrap();
        assert!(failed.turn_user.text.contains(SHELL_FOLLOW_UP_FAILED));
        assert!(failed.turn_user.text.contains(FOLLOW_UP));
    }
}
