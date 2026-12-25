//! Verifies message delivery before, during, and after a Run.
#[path = "support/fake_provider.rs"]
mod fake_provider;
#[path = "support/fixtures.rs"]
mod fixtures;
#[path = "support/write_counter.rs"]
mod write_counter;

use std::{collections::HashMap, sync::Arc};

use cursor_server::{
    api::cursor,
    cursor::{
        prompting::{PromptAssets, PromptCompiler},
        protocol::connect,
        protocol::proto::agent::v1 as pb,
        TransportCommand, TransportHandle, TransportRegistry,
    },
    model::{ContentPart, MessageContent, ProjectedContent, ProjectedMessage, Role},
    network::NetworkClients,
    provider::{FinishReason, ModelEvent},
};
use prost::Message;

const FOLLOW_UP: &str = "Perform any necessary follow-up actions in response to the subagent completion above. If no follow-up work is needed, no further action is required. If you mention an agent or subagent in your response, link it with the `[Name](id)` Don't use generic label such as `[agent]`, `[worker]`, or `[subagent]`.";
const SHELL_FOLLOW_UP: &str = "Only notify the user about the background shell task result if it changes your conclusions, unblocks further work, or requires user action. If the task ended as expected without affecting the conversation, do not reply to this notification and do not restate the result. Perform any follow-up actions the result requires.";
const SHELL_FOLLOW_UP_FAILED: &str = "The background shell task failed. Briefly inform the user about the failure and perform any follow-up actions (if needed).";

#[tokio::test]
async fn background_subagent_completion_starts_a_simulated_parent_turn() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push(stop_response("model-call", "followed up"));
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let registry = TransportRegistry::new(
        store.clone(),
        Arc::new(provider.clone()),
        PromptCompiler::new(assets),
    );
    let handle = registry.get_or_create("completion-request").await.unwrap();
    let (checkpoint, blobs) = drive_completion(
        &handle,
        completion_run(
            "child-id",
            "reusable-parent-run",
            pb::ConversationStateStructure {
                mode: Some(pb::AgentMode::Multitask as i32),
                ..Default::default()
            },
        ),
    )
    .await;

    let requests = provider.requests();
    assert_eq!(requests.len(), 1);
    let [runtime] = requests[0].history.as_slice() else {
        panic!("completion Run must add exactly one runtime message")
    };
    assert_eq!(runtime.role, Role::User);
    let ProjectedContent::Parts(parts) = &runtime.content else {
        panic!("completion context must be text")
    };
    let [ContentPart::Text { text }] = parts.as_slice() else {
        panic!("completion context must have one text part")
    };
    assert!(text.contains("kind: subagent"));
    assert!(text.contains("agent_id: child-id"));
    assert!(text.contains("child result"));
    assert!(text.contains(FOLLOW_UP));

    let messages = store
        .load_current_messages(&cursor_server::model::ConversationId::new(
            "parent-conversation",
        ))
        .await
        .unwrap();
    assert!(messages.iter().any(|message| {
        message.runtime_event_id.as_deref()
            == Some("background-completed:BACKGROUND_TASK_KIND_SUBAGENT:child-id:task-call")
            && matches!(&message.content, MessageContent::Parts { parts } if !parts.is_empty())
    }));

    let turn = pb::ConversationTurnStructure::decode(
        blobs
            .get(checkpoint.turns.last().expect("completion Turn"))
            .expect("completion Turn Blob")
            .as_slice(),
    )
    .unwrap();
    let pb::conversation_turn_structure::Turn::AgentConversationTurn(turn) = turn.turn.unwrap()
    else {
        panic!("expected agent conversation Turn")
    };
    let user = pb::UserMessage::decode(
        blobs
            .get(&turn.user_message)
            .expect("simulated UserMessage Blob")
            .as_slice(),
    )
    .unwrap();
    assert!(user.text.contains(FOLLOW_UP));
    assert_eq!(user.is_simulated_msg, Some(true));
    assert_eq!(
        user.simulated_msg_reason,
        Some(pb::SimulatedMsgReason::BackgroundTaskCompletion as i32)
    );
    assert_eq!(
        user.simulated_message_metadata.unwrap().task_id.as_deref(),
        Some("child-id")
    );

    provider.push(stop_response("model-call-2", "followed up again"));
    let second = registry
        .get_or_create("completion-request-2")
        .await
        .unwrap();
    drive_completion(
        &second,
        completion_run_with_tool_call(
            "child-id-2",
            "reusable-parent-run-2",
            checkpoint,
            "task-call-2",
        ),
    )
    .await;

    let requests = provider.requests();
    assert_eq!(requests.len(), 2);
    let runtime_ids = requests[1]
        .history
        .iter()
        .map(|message| message.message_id.as_str())
        .filter(|id| id.starts_with("runtime:"))
        .collect::<Vec<_>>();
    assert_eq!(
        runtime_ids,
        [
            "runtime:background-completed:BACKGROUND_TASK_KIND_SUBAGENT:child-id:task-call",
            "runtime:background-completed:BACKGROUND_TASK_KIND_SUBAGENT:child-id-2:task-call-2"
        ]
    );
}

#[tokio::test]
async fn background_completion_joins_the_active_run_instead_of_replacing_it() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    let first_ready = provider.push_gated(stop_response("model-call-1", "first response"));
    provider.push(stop_response("model-call-2", "processed both completions"));
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let registry = TransportRegistry::new(
        store.clone(),
        Arc::new(provider.clone()),
        PromptCompiler::new(assets),
    );
    let first = registry.get_or_create("active-completion-1").await.unwrap();
    let first_run = tokio::spawn(async move {
        drive_completion(
            &first,
            completion_run(
                "child-1",
                "parent-run-1",
                pb::ConversationStateStructure::default(),
            ),
        )
        .await
    });
    while provider.requests().is_empty() {
        tokio::task::yield_now().await;
    }

    let second = registry.get_or_create("active-completion-2").await.unwrap();
    let second_run = tokio::spawn(async move {
        drive_forwarded_completion(
            &second,
            completion_run_with_tool_call(
                "child-2",
                "parent-run-2",
                pb::ConversationStateStructure::default(),
                "task-call-2",
            ),
        )
        .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    first_ready.notify_one();

    let second_turn_ended = second_run.await.unwrap();
    first_run.await.unwrap();
    // The completion joined the active run on another transport; its own
    // stream must still end with an empty turn end (issue #45).
    assert!(
        second_turn_ended,
        "joined completion must end its own stream with an empty turn end"
    );
    let requests = provider.requests();
    assert_eq!(requests.len(), 2);
    let history = serde_json::to_string(&requests[1].history).unwrap();
    assert!(history.contains("child-1"));
    assert!(history.contains("first response"));
    assert!(history.contains("child-2"));
    let statuses: Vec<String> = sqlx::query_scalar(
        "SELECT status FROM runs WHERE conversation_id = 'parent-conversation' ORDER BY created_at_ms",
    )
    .fetch_all(store.pool())
    .await
    .unwrap();
    assert_eq!(statuses, ["completed"]);
}

#[tokio::test]
async fn retrying_one_background_completion_reuses_its_runtime_message() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push(stop_response("model-call", "followed up"));
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let registry = TransportRegistry::new(
        store.clone(),
        Arc::new(provider.clone()),
        PromptCompiler::new(assets),
    );
    let first = registry.get_or_create("completion-retry-1").await.unwrap();
    let (checkpoint, _) = drive_completion(
        &first,
        completion_run(
            "retry-child",
            "completion-retry-run-1",
            pb::ConversationStateStructure {
                mode: Some(pb::AgentMode::Multitask as i32),
                ..Default::default()
            },
        ),
    )
    .await;

    provider.push(stop_response("model-call-2", "followed up again"));
    let second = registry.get_or_create("completion-retry-2").await.unwrap();
    let duplicate_turn_ended = drive_forwarded_completion(
        &second,
        completion_run("retry-child", "completion-retry-run-2", checkpoint),
    )
    .await;
    assert!(
        duplicate_turn_ended,
        "duplicate completion stream must end with an empty turn end"
    );

    let messages = store
        .load_current_messages(&cursor_server::model::ConversationId::new(
            "parent-conversation",
        ))
        .await
        .unwrap();
    assert_eq!(
        messages
            .iter()
            .filter(|message| {
                message.runtime_event_id.as_deref()
                    == Some(
                        "background-completed:BACKGROUND_TASK_KIND_SUBAGENT:retry-child:task-call",
                    )
            })
            .count(),
        1
    );
    assert_eq!(
        provider.requests().len(),
        1,
        "a resent completion must not start another model turn"
    );
}

#[tokio::test]
async fn background_shell_completion_wakes_the_parent_with_the_captured_notification() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push(stop_response(
        "shell-wakeup",
        "The background server was stopped.",
    ));
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let registry = TransportRegistry::new(
        store,
        Arc::new(provider.clone()),
        PromptCompiler::new(assets),
    );
    let handle = registry
        .get_or_create("shell-completion-request")
        .await
        .unwrap();
    let (checkpoint, blobs) = drive_completion(
        &handle,
        shell_completion_run(pb::ConversationStateStructure {
            mode: Some(pb::AgentMode::Agent as i32),
            ..Default::default()
        }),
    )
    .await;

    let requests = provider.requests();
    let [runtime] = requests[0].history.as_slice() else {
        panic!("Shell completion Run must add exactly one runtime message")
    };
    let ProjectedContent::Parts(parts) = &runtime.content else {
        panic!("Shell completion context must be text")
    };
    let [ContentPart::Text { text }] = parts.as_slice() else {
        panic!("Shell completion context must have one text part")
    };
    assert!(text.contains("<system_notification>"));
    assert!(text.contains("kind: shell"));
    assert!(text.contains("status: aborted"));
    assert!(text.contains("task_id: 977679"));
    assert!(text.contains("detail: terminated_by_user"));
    assert!(text.contains("output_path: /tmp/977679.txt"));
    assert!(text.contains(SHELL_FOLLOW_UP));
    assert!(!text.contains("Briefly inform"));
    assert!(text.starts_with("<timestamp>"));
    assert!(!text.contains("You are still in **Agent Mode**"));
    assert!(text.find("<system_notification>").unwrap() < text.find("<user_query>").unwrap());

    let turn = pb::ConversationTurnStructure::decode(
        blobs
            .get(checkpoint.turns.last().expect("Shell completion Turn"))
            .expect("Shell completion Turn Blob")
            .as_slice(),
    )
    .unwrap();
    let pb::conversation_turn_structure::Turn::AgentConversationTurn(turn) = turn.turn.unwrap()
    else {
        panic!("expected agent conversation Turn")
    };
    let user = pb::UserMessage::decode(
        blobs
            .get(&turn.user_message)
            .expect("simulated Shell UserMessage Blob")
            .as_slice(),
    )
    .unwrap();
    assert_eq!(user.text, *text);
    assert_eq!(user.is_simulated_msg, Some(true));
    assert_eq!(
        user.simulated_msg_reason,
        Some(pb::SimulatedMsgReason::BackgroundTaskCompletion as i32)
    );
    let metadata = user.simulated_message_metadata.unwrap();
    assert_eq!(
        metadata.title.as_deref(),
        Some("Start Python HTTP server on 9000")
    );
    assert_eq!(metadata.task_id.as_deref(), Some("977679"));
}

async fn drive_completion(
    handle: &TransportHandle,
    message: pb::AgentClientMessage,
) -> (pb::ConversationStateStructure, HashMap<Vec<u8>, Vec<u8>>) {
    let mut output = handle.subscribe();
    handle
        .command(TransportCommand::Append {
            seqno: 0,
            message: Box::new(message),
        })
        .await
        .unwrap();

    let mut append_seqno = 1;
    let mut blobs = HashMap::new();
    let mut final_checkpoint = None;
    loop {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), output.recv())
            .await
            .unwrap()
            .unwrap();
        let (flags, payload) = connect::decode_frames(&frame).unwrap().pop().unwrap();
        if flags & connect::END_STREAM_FLAG != 0 {
            break;
        }
        let server = pb::AgentServerMessage::decode(payload).unwrap();
        match server.message {
            Some(pb::agent_server_message::Message::ExecServerMessage(exec)) => {
                assert_eq!(exec.id, 0);
                assert!(matches!(
                    exec.message,
                    Some(pb::exec_server_message::Message::RequestContextArgs(_))
                ));
                handle
                    .command(TransportCommand::Append {
                        seqno: append_seqno,
                        message: Box::new(pb::AgentClientMessage {
                            message: Some(
                                pb::agent_client_message::Message::ExecClientControlMessage(
                                    pb::ExecClientControlMessage {
                                        message: Some(
                                            pb::exec_client_control_message::Message::StreamClose(
                                                pb::ExecClientStreamClose { id: 0 },
                                            ),
                                        ),
                                    },
                                ),
                            ),
                        }),
                    })
                    .await
                    .unwrap();
                append_seqno += 1;
                handle
                    .command(TransportCommand::Append {
                        seqno: append_seqno,
                        message: Box::new(pb::AgentClientMessage {
                            message: Some(pb::agent_client_message::Message::ExecClientMessage(
                                pb::ExecClientMessage {
                                    id: 0,
                                    message: Some(
                                        pb::exec_client_message::Message::RequestContextResult(
                                            pb::RequestContextResult {
                                                result: Some(
                                                    pb::request_context_result::Result::Success(
                                                        pb::RequestContextSuccess {
                                                            request_context: Some(
                                                                pb::RequestContext::default(),
                                                            ),
                                                            ..Default::default()
                                                        },
                                                    ),
                                                ),
                                            },
                                        ),
                                    ),
                                    ..Default::default()
                                },
                            )),
                        }),
                    })
                    .await
                    .unwrap();
                append_seqno += 1;
            }
            Some(pb::agent_server_message::Message::KvServerMessage(kv)) => {
                if let Some(pb::kv_server_message::Message::SetBlobArgs(set)) = &kv.message {
                    blobs.insert(set.blob_id.clone(), set.blob_data.clone());
                }
                handle
                    .command(TransportCommand::Append {
                        seqno: append_seqno,
                        message: Box::new(kv_ack(kv.id)),
                    })
                    .await
                    .unwrap();
                append_seqno += 1;
            }
            Some(pb::agent_server_message::Message::ConversationCheckpointUpdate(state))
                if state.pending_tool_calls.is_empty() =>
            {
                final_checkpoint = Some(state);
            }
            _ => {}
        }
    }
    (
        final_checkpoint.expect("settled completion checkpoint"),
        blobs,
    )
}

async fn drive_forwarded_completion(
    handle: &TransportHandle,
    message: pb::AgentClientMessage,
) -> bool {
    let mut output = handle.subscribe();
    handle
        .command(TransportCommand::Append {
            seqno: 0,
            message: Box::new(message),
        })
        .await
        .unwrap();
    let mut append_seqno = 1;
    let mut turn_ended = false;
    loop {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), output.recv())
            .await
            .unwrap()
            .unwrap();
        let (flags, payload) = connect::decode_frames(&frame).unwrap().pop().unwrap();
        if flags & connect::END_STREAM_FLAG != 0 {
            assert_eq!(payload.as_ref(), b"{}");
            return turn_ended;
        }
        let server = pb::AgentServerMessage::decode(payload).unwrap();
        match server.message {
            Some(pb::agent_server_message::Message::InteractionUpdate(update))
                if matches!(
                    update.message,
                    Some(pb::interaction_update::Message::TurnEnded(_))
                ) =>
            {
                turn_ended = true;
            }
            Some(pb::agent_server_message::Message::ExecServerMessage(exec)) => {
                assert_eq!(exec.id, 0);
                handle
                    .command(TransportCommand::Append {
                        seqno: append_seqno,
                        message: Box::new(pb::AgentClientMessage {
                            message: Some(
                                pb::agent_client_message::Message::ExecClientControlMessage(
                                    pb::ExecClientControlMessage {
                                        message: Some(
                                            pb::exec_client_control_message::Message::StreamClose(
                                                pb::ExecClientStreamClose { id: 0 },
                                            ),
                                        ),
                                    },
                                ),
                            ),
                        }),
                    })
                    .await
                    .unwrap();
                append_seqno += 1;
                handle
                    .command(TransportCommand::Append {
                        seqno: append_seqno,
                        message: Box::new(pb::AgentClientMessage {
                            message: Some(pb::agent_client_message::Message::ExecClientMessage(
                                pb::ExecClientMessage {
                                    id: 0,
                                    message: Some(
                                        pb::exec_client_message::Message::RequestContextResult(
                                            pb::RequestContextResult {
                                                result: Some(
                                                    pb::request_context_result::Result::Success(
                                                        pb::RequestContextSuccess {
                                                            request_context: Some(
                                                                pb::RequestContext::default(),
                                                            ),
                                                            ..Default::default()
                                                        },
                                                    ),
                                                ),
                                            },
                                        ),
                                    ),
                                    ..Default::default()
                                },
                            )),
                        }),
                    })
                    .await
                    .unwrap();
                append_seqno += 1;
            }
            Some(pb::agent_server_message::Message::KvServerMessage(kv)) => {
                handle
                    .command(TransportCommand::Append {
                        seqno: append_seqno,
                        message: Box::new(kv_ack(kv.id)),
                    })
                    .await
                    .unwrap();
                append_seqno += 1;
            }
            _ => {}
        }
    }
}

fn completion_run(
    child_id: &str,
    run_id: &str,
    conversation_state: pb::ConversationStateStructure,
) -> pb::AgentClientMessage {
    completion_run_with_detail(child_id, run_id, conversation_state, "child result")
}

fn completion_run_with_detail(
    child_id: &str,
    run_id: &str,
    conversation_state: pb::ConversationStateStructure,
    detail: &str,
) -> pb::AgentClientMessage {
    completion_run_full(child_id, run_id, conversation_state, detail, "task-call")
}

fn completion_run_with_tool_call(
    child_id: &str,
    run_id: &str,
    conversation_state: pb::ConversationStateStructure,
    tool_call_id: &str,
) -> pb::AgentClientMessage {
    completion_run_full(
        child_id,
        run_id,
        conversation_state,
        "child result",
        tool_call_id,
    )
}

fn completion_run_full(
    child_id: &str,
    run_id: &str,
    conversation_state: pb::ConversationStateStructure,
    detail: &str,
    tool_call_id: &str,
) -> pb::AgentClientMessage {
    pb::AgentClientMessage {
        message: Some(pb::agent_client_message::Message::RunRequest(
            pb::AgentRunRequest {
                action: Some(pb::ConversationAction {
                    action: Some(
                        pb::conversation_action::Action::BackgroundTaskCompletionAction(
                            pb::BackgroundTaskCompletionAction {
                                completions: vec![pb::BackgroundTaskCompletion {
                                    task_id: child_id.into(),
                                    kind: pb::BackgroundTaskKind::Subagent as i32,
                                    status: pb::BackgroundTaskStatus::Success as i32,
                                    title: "Inspect protocol".into(),
                                    detail: Some(detail.into()),
                                    output_path: Some("/tmp/child.jsonl".into()),
                                    reason: pb::BackgroundTaskCompletionReason::TaskFinished as i32,
                                    subagent_id: Some(child_id.into()),
                                    tool_call_id: Some(tool_call_id.into()),
                                    ..Default::default()
                                }],
                            },
                        ),
                    ),
                    ..Default::default()
                }),
                conversation_id: Some("parent-conversation".into()),
                requested_model: Some(pb::RequestedModel {
                    model_id: "test-model".into(),
                    ..Default::default()
                }),
                conversation_state: Some(conversation_state),
                run_id: Some(run_id.into()),
                ..Default::default()
            },
        )),
    }
}

fn shell_completion_run(
    conversation_state: pb::ConversationStateStructure,
) -> pb::AgentClientMessage {
    shell_completion_run_for(
        "parent-conversation",
        pb::BackgroundTaskStatus::Aborted,
        conversation_state,
    )
}

fn shell_completion_run_for(
    conversation_id: &str,
    status: pb::BackgroundTaskStatus,
    conversation_state: pb::ConversationStateStructure,
) -> pb::AgentClientMessage {
    pb::AgentClientMessage {
        message: Some(pb::agent_client_message::Message::RunRequest(
            pb::AgentRunRequest {
                action: Some(pb::ConversationAction {
                    action: Some(
                        pb::conversation_action::Action::BackgroundTaskCompletionAction(
                            pb::BackgroundTaskCompletionAction {
                                completions: vec![pb::BackgroundTaskCompletion {
                                    task_id: "977679".into(),
                                    kind: pb::BackgroundTaskKind::Shell as i32,
                                    status: status as i32,
                                    title: "Start Python HTTP server on 9000".into(),
                                    detail: Some("terminated_by_user".into()),
                                    output_path: Some("/tmp/977679.txt".into()),
                                    reason: pb::BackgroundTaskCompletionReason::TaskFinished as i32,
                                    tool_call_id: Some("shell-call".into()),
                                    ..Default::default()
                                }],
                            },
                        ),
                    ),
                    ..Default::default()
                }),
                conversation_id: Some(conversation_id.into()),
                requested_model: Some(pb::RequestedModel {
                    model_id: "test-model".into(),
                    ..Default::default()
                }),
                conversation_state: Some(conversation_state),
                run_id: Some("shell-parent-run".into()),
                ..Default::default()
            },
        )),
    }
}

fn stop_response(model_call_id: &str, text: &str) -> Vec<ModelEvent> {
    vec![
        ModelEvent::Start {
            model_call_id: model_call_id.into(),
        },
        ModelEvent::TextStart,
        ModelEvent::TextDelta(text.into()),
        ModelEvent::TextEnd,
        ModelEvent::Done(FinishReason::Stop),
    ]
}

fn kv_ack(id: u32) -> pb::AgentClientMessage {
    pb::AgentClientMessage {
        message: Some(pb::agent_client_message::Message::KvClientMessage(
            pb::KvClientMessage {
                id,
                message: Some(pb::kv_client_message::Message::SetBlobResult(
                    pb::SetBlobResult { error: None },
                )),
            },
        )),
    }
}

#[tokio::test]
async fn failed_background_shell_completion_still_asks_to_inform_the_user() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push(stop_response(
        "shell-error-wakeup",
        "The background job failed.",
    ));
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let registry = TransportRegistry::new(
        store,
        Arc::new(provider.clone()),
        PromptCompiler::new(assets),
    );
    let handle = registry.get_or_create("shell-error-request").await.unwrap();
    drive_completion(
        &handle,
        shell_completion_run_for(
            "parent-conversation",
            pb::BackgroundTaskStatus::Error,
            pb::ConversationStateStructure {
                mode: Some(pb::AgentMode::Agent as i32),
                ..Default::default()
            },
        ),
    )
    .await;

    let requests = provider.requests();
    let [runtime] = requests[0].history.as_slice() else {
        panic!("Shell completion Run must add exactly one runtime message")
    };
    let ProjectedContent::Parts(parts) = &runtime.content else {
        panic!("Shell completion context must be text")
    };
    let [ContentPart::Text { text }] = parts.as_slice() else {
        panic!("Shell completion context must have one text part")
    };
    assert!(text.contains("status: error"));
    assert!(text.contains(SHELL_FOLLOW_UP_FAILED));
    assert!(text.contains("inform the user about the failure"));
}

/// Issue #63: a run interrupted twice by injected follow-ups, then completed,
/// and a background Shell completion arriving afterwards. The engine must
/// emit `queued -> delivered -> user_message_appended` per injection in order,
/// put both follow-ups at the tail of the interrupted run's model context, and
/// append the completion after the conclusion in the next run.
#[tokio::test]
async fn steer_followups_then_background_shell_completion_keeps_order() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push_pending(); // A call 1, interrupted by U1
    provider.push_pending(); // A call 2, interrupted by U2
    provider.push(stop_response("steer-model-call-3", "final conclusion"));
    provider.push(stop_response(
        "completion-model-call-4",
        "background follow-up",
    ));
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let registry = TransportRegistry::new(
        store.clone(),
        Arc::new(provider.clone()),
        PromptCompiler::new(assets),
    );
    let handle = registry.get_or_create("steer-request").await.unwrap();
    let mut output = handle.subscribe();
    handle
        .command(TransportCommand::Append {
            seqno: 0,
            message: Box::new(user_run(
                "steer-request",
                "steer-conversation",
                "start the background server",
                "a-user",
            )),
        })
        .await
        .unwrap();
    let mut append_seqno = 1;
    let mut events = Vec::new();
    let mut blobs: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
    let mut state: Option<pb::ConversationStateStructure> = None;
    wait_for_provider_requests(
        &provider,
        1,
        &handle,
        &mut output,
        &mut append_seqno,
        &mut events,
        &mut blobs,
        &mut state,
    )
    .await;
    append_client_message(
        &handle,
        &mut append_seqno,
        inject_followup("inject-u1", "steer-request", "first follow-up", "u1"),
    )
    .await;
    wait_for_provider_requests(
        &provider,
        2,
        &handle,
        &mut output,
        &mut append_seqno,
        &mut events,
        &mut blobs,
        &mut state,
    )
    .await;
    append_client_message(
        &handle,
        &mut append_seqno,
        inject_followup("inject-u2", "steer-request", "second follow-up", "u2"),
    )
    .await;

    loop {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), output.recv())
            .await
            .unwrap()
            .expect("RunSSE closed before EndStream");
        if !consume_run_frame(
            &handle,
            &mut append_seqno,
            &frame,
            &mut events,
            &mut blobs,
            &mut state,
        )
        .await
        {
            break;
        }
    }

    assert_eq!(
        events,
        [
            "queued:inject-u1",
            "delivered:inject-u1:inject-u1",
            "appended:u1:first follow-up",
            "queued:inject-u2",
            "delivered:inject-u2:inject-u2",
            "appended:u2:second follow-up",
            "delta:final conclusion",
        ]
    );

    let requests = provider.requests();
    assert_eq!(requests.len(), 3, "A must have used three model calls");
    let ids = |index: usize| {
        requests[index]
            .history
            .iter()
            .map(|message| message.message_id.as_str())
            .collect::<Vec<_>>()
    };
    let after_u1 = ids(1);
    assert_eq!(
        after_u1.last().copied(),
        Some("runtime:inject-context:inject-u1"),
        "the first follow-up must be the trailing message of A's interrupted context"
    );
    let after_u2 = ids(2);
    assert_eq!(
        &after_u2[after_u2.len() - 2..],
        [
            "runtime:inject-context:inject-u1",
            "runtime:inject-context:inject-u2"
        ],
        "both follow-ups must trail A's last model call in order"
    );

    let a_state = state.expect("A settled checkpoint");
    assert_eq!(
        a_state.turns.len(),
        1,
        "steer follow-ups stay inside A's turn"
    );
    let a_turn = decode_turn(&blobs, &a_state.turns[0]);
    let a_user = decode_user_message(&blobs, &a_turn.user_message);
    assert_eq!(a_user.message_id, "a-user");
    assert!(!a_turn.steps.is_empty(), "A's conclusion must be a step");

    let completion = registry
        .get_or_create("steer-completion-request")
        .await
        .unwrap();
    let (completion_state, completion_blobs) = drive_completion(
        &completion,
        shell_completion_run_for(
            "steer-conversation",
            pb::BackgroundTaskStatus::Aborted,
            a_state.clone(),
        ),
    )
    .await;
    blobs.extend(completion_blobs);

    let requests = provider.requests();
    assert_eq!(requests.len(), 4, "the completion must run one model call");
    let history = &requests[3].history;
    let position = |predicate: &dyn Fn(&ProjectedMessage) -> bool| {
        history
            .iter()
            .position(predicate)
            .unwrap_or_else(|| panic!("message missing from completion context"))
    };
    let u1 = position(&|message| message.message_id == "runtime:inject-context:inject-u1");
    let u2 = position(&|message| message.message_id == "runtime:inject-context:inject-u2");
    let conclusion = position(&|message| message_text(message).contains("final conclusion"));
    let completion_runtime = position(&|message| {
        message
            .message_id
            .starts_with("runtime:background-completed:")
    });
    assert!(
        u1 < u2 && u2 < conclusion && conclusion < completion_runtime,
        "completion context must keep follow-ups, conclusion, then the runtime notification"
    );
    assert_eq!(
        completion_runtime,
        history.len() - 1,
        "the background completion message must be the trailing message"
    );
    let completion_text = message_text(&history[completion_runtime]);
    assert!(completion_text.contains("status: aborted"));
    assert!(completion_text.contains(SHELL_FOLLOW_UP));
    assert!(!completion_text.contains("Briefly inform"));

    assert_eq!(
        completion_state.turns.len(),
        2,
        "the completion must append its own simulated turn"
    );
    let first = decode_turn(&blobs, &completion_state.turns[0]);
    let first_user = decode_user_message(&blobs, &first.user_message);
    assert_eq!(first_user.message_id, "a-user");
    let second = decode_turn(&blobs, &completion_state.turns[1]);
    let second_user = decode_user_message(&blobs, &second.user_message);
    assert_eq!(second_user.is_simulated_msg, Some(true));
    assert_eq!(
        second_user.simulated_msg_reason,
        Some(pb::SimulatedMsgReason::BackgroundTaskCompletion as i32)
    );
    assert!(second_user.message_id.starts_with("background-completed:"));
    assert!(second_user.text.contains(SHELL_FOLLOW_UP));
}

/// Issue #62 A1: numbered follow-ups from two sessions must each be appended
/// exactly once and never cross into the other session's model context.
#[tokio::test]
async fn concurrent_sessions_keep_numbered_followups_isolated() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push_pending(); // A call 1, interrupted by u-a1
    provider.push_pending(); // A call 2, interrupted by u-a2
    provider.push(stop_response("a-final", "conclusion a"));
    provider.push_pending(); // B call 1, interrupted by u-b1
    provider.push(stop_response("b-final", "conclusion b"));
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let registry = TransportRegistry::new(
        store.clone(),
        Arc::new(provider.clone()),
        PromptCompiler::new(assets),
    );
    let writes = write_counter::WriteCounter::default();

    // Session A: two numbered follow-ups while the model call is pending.
    let handle_a = registry.get_or_create("session-a-request").await.unwrap();
    let mut output_a = handle_a.subscribe();
    let mut seqno_a = 1i64;
    let mut events_a = Vec::new();
    let mut blobs_a: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
    let mut state_a: Option<pb::ConversationStateStructure> = None;
    handle_a
        .command(TransportCommand::Append {
            seqno: 0,
            message: Box::new(user_run(
                "session-a-request",
                "session-a-conversation",
                "start",
                "a-user",
            )),
        })
        .await
        .unwrap();
    wait_for_provider_requests(
        &provider,
        1,
        &handle_a,
        &mut output_a,
        &mut seqno_a,
        &mut events_a,
        &mut blobs_a,
        &mut state_a,
    )
    .await;
    append_client_message(
        &handle_a,
        &mut seqno_a,
        inject_followup("inject-a1", "session-a-request", "first follow-up", "u-a1"),
    )
    .await;
    wait_for_provider_requests(
        &provider,
        2,
        &handle_a,
        &mut output_a,
        &mut seqno_a,
        &mut events_a,
        &mut blobs_a,
        &mut state_a,
    )
    .await;
    append_client_message(
        &handle_a,
        &mut seqno_a,
        inject_followup("inject-a2", "session-a-request", "second follow-up", "u-a2"),
    )
    .await;
    wait_for_provider_requests(
        &provider,
        3,
        &handle_a,
        &mut output_a,
        &mut seqno_a,
        &mut events_a,
        &mut blobs_a,
        &mut state_a,
    )
    .await;
    loop {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), output_a.recv())
            .await
            .unwrap()
            .expect("RunSSE closed before EndStream");
        if !consume_run_frame(
            &handle_a,
            &mut seqno_a,
            &frame,
            &mut events_a,
            &mut blobs_a,
            &mut state_a,
        )
        .await
        {
            break;
        }
    }
    for event in &events_a {
        if let Some(rest) = event.strip_prefix("appended:") {
            writes.record("inject-a", rest.split(':').next().unwrap_or(""));
        }
    }

    // Session B: one numbered follow-up while its model call is pending.
    let handle_b = registry.get_or_create("session-b-request").await.unwrap();
    let mut output_b = handle_b.subscribe();
    let mut seqno_b = 1i64;
    let mut events_b = Vec::new();
    let mut blobs_b: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
    let mut state_b: Option<pb::ConversationStateStructure> = None;
    handle_b
        .command(TransportCommand::Append {
            seqno: 0,
            message: Box::new(user_run(
                "session-b-request",
                "session-b-conversation",
                "start",
                "b-user",
            )),
        })
        .await
        .unwrap();
    wait_for_provider_requests(
        &provider,
        4,
        &handle_b,
        &mut output_b,
        &mut seqno_b,
        &mut events_b,
        &mut blobs_b,
        &mut state_b,
    )
    .await;
    append_client_message(
        &handle_b,
        &mut seqno_b,
        inject_followup("inject-b1", "session-b-request", "only follow-up", "u-b1"),
    )
    .await;
    wait_for_provider_requests(
        &provider,
        5,
        &handle_b,
        &mut output_b,
        &mut seqno_b,
        &mut events_b,
        &mut blobs_b,
        &mut state_b,
    )
    .await;
    loop {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), output_b.recv())
            .await
            .unwrap()
            .expect("RunSSE closed before EndStream");
        if !consume_run_frame(
            &handle_b,
            &mut seqno_b,
            &frame,
            &mut events_b,
            &mut blobs_b,
            &mut state_b,
        )
        .await
        {
            break;
        }
    }
    for event in &events_b {
        if let Some(rest) = event.strip_prefix("appended:") {
            writes.record("inject-b", rest.split(':').next().unwrap_or(""));
        }
    }

    // Each numbered follow-up was appended exactly once to its own session.
    writes.assert_all_once("inject-a", &["u-a1", "u-a2"]);
    writes.assert_all_once("inject-b", &["u-b1"]);

    let requests = provider.requests();
    assert_eq!(requests.len(), 5);
    let history = |index: usize| serde_json::to_string(&requests[index].history).unwrap();
    let a_final = history(2);
    assert!(
        a_final.contains("first follow-up") && a_final.contains("second follow-up"),
        "both numbered follow-ups reach A's model context"
    );
    assert!(
        !a_final.contains("only follow-up"),
        "B's follow-up must not leak into A's model context"
    );
    let b_final = history(4);
    assert!(
        b_final.contains("only follow-up"),
        "B's follow-up reaches B's model context"
    );
    assert!(
        !b_final.contains("first follow-up") && !b_final.contains("second follow-up"),
        "A's follow-ups must not leak into B's model context"
    );
    fixtures::assert_database_integrity(&store).await;
}

fn user_run(
    request_id: &str,
    conversation_id: &str,
    text: &str,
    message_id: &str,
) -> pb::AgentClientMessage {
    pb::AgentClientMessage {
        message: Some(pb::agent_client_message::Message::RunRequest(
            pb::AgentRunRequest {
                action: Some(pb::ConversationAction {
                    action: Some(pb::conversation_action::Action::UserMessageAction(
                        pb::UserMessageAction {
                            user_message: Some(pb::UserMessage {
                                text: text.into(),
                                message_id: message_id.into(),
                                mode: pb::AgentMode::Agent as i32,
                                ..Default::default()
                            }),
                            request_context: Some(pb::RequestContext::default()),
                            ..Default::default()
                        },
                    )),
                    ..Default::default()
                }),
                conversation_id: Some(conversation_id.into()),
                requested_model: Some(pb::RequestedModel {
                    model_id: "test-model".into(),
                    ..Default::default()
                }),
                run_id: Some(request_id.into()),
                ..Default::default()
            },
        )),
    }
}

fn inject_followup(
    injection_id: &str,
    expected_run_id: &str,
    text: &str,
    message_id: &str,
) -> pb::AgentClientMessage {
    pb::AgentClientMessage {
        message: Some(pb::agent_client_message::Message::ConversationAction(
            pb::ConversationAction {
                action: Some(pb::conversation_action::Action::InjectContextAction(
                    pb::InjectContextAction {
                        injection_id: injection_id.into(),
                        expected_run_id: expected_run_id.into(),
                        payload: Some(pb::inject_context_action::Payload::UserContext(
                            pb::UserContextInjection {
                                user_message: Some(pb::UserMessage {
                                    text: text.into(),
                                    message_id: message_id.into(),
                                    mode: pb::AgentMode::Agent as i32,
                                    ..Default::default()
                                }),
                                request_context: Some(pb::RequestContext::default()),
                            },
                        )),
                    },
                )),
                ..Default::default()
            },
        )),
    }
}

async fn append_client_message(
    handle: &TransportHandle,
    append_seqno: &mut i64,
    message: pb::AgentClientMessage,
) {
    handle
        .command(TransportCommand::Append {
            seqno: *append_seqno,
            message: Box::new(message),
        })
        .await
        .unwrap();
    *append_seqno += 1;
}

#[allow(clippy::too_many_arguments)]
async fn wait_for_provider_requests(
    provider: &fake_provider::FakeProvider,
    expected: usize,
    handle: &TransportHandle,
    output: &mut tokio::sync::mpsc::UnboundedReceiver<bytes::Bytes>,
    append_seqno: &mut i64,
    events: &mut Vec<String>,
    blobs: &mut HashMap<Vec<u8>, Vec<u8>>,
    state: &mut Option<pb::ConversationStateStructure>,
) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while provider.requests().len() < expected {
        assert!(
            tokio::time::Instant::now() < deadline,
            "provider request {expected} did not start"
        );
        if let Ok(Some(frame)) =
            tokio::time::timeout(std::time::Duration::from_millis(20), output.recv()).await
        {
            assert!(
                consume_run_frame(handle, append_seqno, &frame, events, blobs, state).await,
                "RunSSE ended before provider request {expected}"
            );
        }
    }
}

async fn consume_run_frame(
    handle: &TransportHandle,
    append_seqno: &mut i64,
    frame: &[u8],
    events: &mut Vec<String>,
    blobs: &mut HashMap<Vec<u8>, Vec<u8>>,
    state: &mut Option<pb::ConversationStateStructure>,
) -> bool {
    let (flags, payload) = connect::decode_frames(frame).unwrap().pop().unwrap();
    if flags & connect::END_STREAM_FLAG != 0 {
        assert_eq!(payload.as_ref(), b"{}");
        return false;
    }
    let server = pb::AgentServerMessage::decode(payload).unwrap();
    match server.message {
        Some(pb::agent_server_message::Message::InteractionUpdate(update)) => {
            match update.message {
                Some(pb::interaction_update::Message::ContextInjectionState(update)) => {
                    match update.state.and_then(|state| state.state) {
                        Some(pb::context_injection_state::State::Queued(_)) => {
                            events.push(format!("queued:{}", update.injection_id));
                        }
                        Some(pb::context_injection_state::State::Delivered(delivered)) => {
                            events.push(format!(
                                "delivered:{}:{}",
                                update.injection_id, delivered.delivery_batch_id
                            ));
                        }
                        Some(pb::context_injection_state::State::Rejected(rejected)) => {
                            panic!("injection rejected: {}", rejected.reason);
                        }
                        _ => {}
                    }
                }
                Some(pb::interaction_update::Message::UserMessageAppended(update)) => {
                    let user = update.user_message.expect("appended user message");
                    events.push(format!("appended:{}:{}", user.message_id, user.text));
                }
                Some(pb::interaction_update::Message::TextDelta(delta))
                    if !delta.text.is_empty() =>
                {
                    events.push(format!("delta:{}", delta.text));
                }
                _ => {}
            }
        }
        Some(pb::agent_server_message::Message::KvServerMessage(kv)) => {
            if let Some(pb::kv_server_message::Message::SetBlobArgs(set)) = &kv.message {
                blobs.insert(set.blob_id.clone(), set.blob_data.clone());
            }
        }
        Some(pb::agent_server_message::Message::ConversationCheckpointUpdate(update))
            if update.pending_tool_calls.is_empty() =>
        {
            *state = Some(update);
        }
        _ => {}
    }
    acknowledge_kv(handle, append_seqno, frame).await;
    true
}

async fn acknowledge_kv(handle: &TransportHandle, append_seqno: &mut i64, frame: &[u8]) {
    let (flags, payload) = connect::decode_frames(frame).unwrap().pop().unwrap();
    if flags & connect::END_STREAM_FLAG != 0 {
        return;
    }
    let server = pb::AgentServerMessage::decode(payload).unwrap();
    if let Some(pb::agent_server_message::Message::KvServerMessage(kv)) = server.message {
        handle
            .command(TransportCommand::Append {
                seqno: *append_seqno,
                message: Box::new(kv_ack(kv.id)),
            })
            .await
            .unwrap();
        *append_seqno += 1;
    }
}

fn decode_turn(
    blobs: &HashMap<Vec<u8>, Vec<u8>>,
    raw: &[u8],
) -> pb::AgentConversationTurnStructure {
    let wrapper = pb::ConversationTurnStructure::decode(
        blobs
            .get(raw)
            .unwrap_or_else(|| panic!("missing turn blob {}", hex::encode(raw)))
            .as_slice(),
    )
    .unwrap();
    let Some(pb::conversation_turn_structure::Turn::AgentConversationTurn(turn)) = wrapper.turn
    else {
        panic!("expected agent conversation turn");
    };
    turn
}

fn decode_user_message(blobs: &HashMap<Vec<u8>, Vec<u8>>, raw: &[u8]) -> pb::UserMessage {
    pb::UserMessage::decode(
        blobs
            .get(raw)
            .unwrap_or_else(|| panic!("missing user message blob {}", hex::encode(raw)))
            .as_slice(),
    )
    .unwrap()
}

fn message_text(message: &ProjectedMessage) -> String {
    match &message.content {
        ProjectedContent::Parts(parts) => parts
            .iter()
            .filter_map(|part| match part {
                ContentPart::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n"),
        ProjectedContent::Assistant { text, .. } => text.clone(),
        _ => String::new(),
    }
}

#[tokio::test]
async fn active_runs_endpoint_reports_running_generations() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    let ready = provider.push_gated(stop_response("runs-model-call", "done"));
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let clients = NetworkClients::new(store.clone());
    let registry = TransportRegistry::new(
        store,
        Arc::new(provider.clone()),
        PromptCompiler::new(assets),
    );
    let app = cursor::router(registry.clone(), clients).unwrap();
    let handle = registry.get_or_create("runs-request").await.unwrap();
    let mut output = handle.subscribe();
    handle
        .command(TransportCommand::Append {
            seqno: 0,
            message: Box::new(user_run(
                "runs-request",
                "runs-conversation",
                "hello",
                "runs-user",
            )),
        })
        .await
        .unwrap();
    let mut append_seqno = 1;
    let mut events = Vec::new();
    let mut blobs: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
    let mut state = None;
    wait_for_provider_requests(
        &provider,
        1,
        &handle,
        &mut output,
        &mut append_seqno,
        &mut events,
        &mut blobs,
        &mut state,
    )
    .await;
    assert_eq!(
        get_active_runs(app.clone()).await,
        1,
        "a generation waiting on the provider must be reported active"
    );

    ready.notify_one();
    loop {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), output.recv())
            .await
            .unwrap()
            .expect("RunSSE closed before EndStream");
        if !consume_run_frame(
            &handle,
            &mut append_seqno,
            &frame,
            &mut events,
            &mut blobs,
            &mut state,
        )
        .await
        {
            break;
        }
    }

    let mut active = 1;
    for _ in 0..40 {
        active = get_active_runs(app.clone()).await;
        if active == 0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert_eq!(
        active, 0,
        "a completed generation must stop counting as active"
    );
}

async fn get_active_runs(app: axum::Router) -> u64 {
    use tower::ServiceExt;
    let response = app
        .oneshot(
            axum::http::Request::get("/__byok-api__/runs")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), axum::http::StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    json["active"].as_u64().expect("active run count")
}
