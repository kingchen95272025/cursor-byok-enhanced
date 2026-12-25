//! Multi-window concurrency (issue #62 A5) and interleaved background work
//! ownership (A8). Two client transports drive one conversation (steer from
//! both windows, cancel, fresh resend) and a parent run interleaves with a
//! subagent completion, a background shell completion and a sibling session.
#[path = "support/fake_provider.rs"]
mod fake_provider;
#[path = "support/fixtures.rs"]
mod fixtures;
#[path = "support/nightly.rs"]
mod nightly;
#[path = "support/write_counter.rs"]
mod write_counter;

use std::{sync::Arc, time::Duration};

use cursor_server::{
    api::cursor,
    cursor::{
        prompting::{PromptAssets, PromptCompiler},
        protocol::connect,
        protocol::proto::agent::v1 as pb,
        TransportCommand, TransportHandle, TransportRegistry,
    },
    network::NetworkClients,
    provider::{FinishReason, ModelEvent},
};
use prost::Message;
use serde_json::json;

use self::fake_provider::FakeProvider;
use self::write_counter::WriteCounter;

fn prompt_compiler() -> PromptCompiler {
    PromptCompiler::new(
        PromptAssets::load(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("prompt/cursor")
                .as_path(),
        )
        .unwrap(),
    )
}

fn registry(store: cursor_server::store::Store, provider: FakeProvider) -> TransportRegistry {
    TransportRegistry::new(store, Arc::new(provider), prompt_compiler())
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

fn user_run(
    run_id: &str,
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
                run_id: Some(run_id.into()),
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

fn cancel_action() -> pb::AgentClientMessage {
    pb::AgentClientMessage {
        message: Some(pb::agent_client_message::Message::ConversationAction(
            pb::ConversationAction {
                action: Some(pb::conversation_action::Action::CancelAction(
                    pb::CancelAction::default(),
                )),
                ..Default::default()
            },
        )),
    }
}

fn completion_run(
    child_id: &str,
    run_id: &str,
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
                conversation_state: Some(pb::ConversationStateStructure::default()),
                run_id: Some(run_id.into()),
                ..Default::default()
            },
        )),
    }
}

fn shell_completion(tool_call_id: &str, task_id: &str) -> pb::AgentClientMessage {
    pb::AgentClientMessage {
        message: Some(pb::agent_client_message::Message::RunRequest(
            pb::AgentRunRequest {
                action: Some(pb::ConversationAction {
                    action: Some(
                        pb::conversation_action::Action::BackgroundTaskCompletionAction(
                            pb::BackgroundTaskCompletionAction {
                                completions: vec![pb::BackgroundTaskCompletion {
                                    task_id: task_id.into(),
                                    kind: pb::BackgroundTaskKind::Shell as i32,
                                    status: pb::BackgroundTaskStatus::Success as i32,
                                    title: "Run nightly shell check".into(),
                                    detail: Some("shell-one".into()),
                                    output_path: Some("/tmp/shell.jsonl".into()),
                                    reason: pb::BackgroundTaskCompletionReason::TaskFinished as i32,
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
                conversation_state: Some(pb::ConversationStateStructure::default()),
                run_id: Some("shell-parent-run".into()),
                ..Default::default()
            },
        )),
    }
}

struct SimpleRun {
    text: String,
    terminal: serde_json::Value,
}

async fn run_simple(handle: &TransportHandle, message: pb::AgentClientMessage) -> SimpleRun {
    let mut output = handle.subscribe();
    handle
        .command(TransportCommand::Append {
            seqno: 0,
            message: Box::new(message),
        })
        .await
        .unwrap();
    let mut seqno = 1i64;
    let mut text = String::new();
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(10), output.recv())
            .await
            .unwrap()
            .expect("RunSSE closed before EndStream");
        let (flags, payload) = connect::decode_frames(&frame).unwrap().pop().unwrap();
        if flags & connect::END_STREAM_FLAG != 0 {
            let terminal = serde_json::from_slice(&payload).unwrap_or(serde_json::Value::Null);
            return SimpleRun { text, terminal };
        }
        let server = pb::AgentServerMessage::decode(payload).unwrap();
        match server.message {
            Some(pb::agent_server_message::Message::KvServerMessage(kv)) => {
                handle
                    .command(TransportCommand::Append {
                        seqno,
                        message: Box::new(kv_ack(kv.id)),
                    })
                    .await
                    .unwrap();
                seqno += 1;
            }
            Some(pb::agent_server_message::Message::InteractionUpdate(update)) => {
                if let Some(pb::interaction_update::Message::TextDelta(delta)) = update.message {
                    text.push_str(&delta.text);
                }
            }
            _ => {}
        }
    }
}

/// Drains frames while the run waits on a pending provider call, speaking KV
/// blobs and collecting appended user-message ids.
async fn wait_for_requests(
    provider: &FakeProvider,
    expected: usize,
    handle: &TransportHandle,
    output: &mut tokio::sync::mpsc::UnboundedReceiver<bytes::Bytes>,
    seqno: &mut i64,
    appended: &mut Vec<String>,
) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while provider.requests().len() < expected {
        assert!(
            tokio::time::Instant::now() < deadline,
            "provider request {expected} did not start"
        );
        let Ok(Some(frame)) = tokio::time::timeout(Duration::from_millis(20), output.recv()).await
        else {
            continue;
        };
        let (flags, payload) = connect::decode_frames(&frame).unwrap().pop().unwrap();
        assert_eq!(
            flags & connect::END_STREAM_FLAG,
            0,
            "Run ended before provider request {expected}"
        );
        let server = pb::AgentServerMessage::decode(payload).unwrap();
        match server.message {
            Some(pb::agent_server_message::Message::KvServerMessage(kv)) => {
                handle
                    .command(TransportCommand::Append {
                        seqno: *seqno,
                        message: Box::new(kv_ack(kv.id)),
                    })
                    .await
                    .unwrap();
                *seqno += 1;
            }
            Some(pb::agent_server_message::Message::InteractionUpdate(update)) => {
                if let Some(pb::interaction_update::Message::UserMessageAppended(
                    appended_message,
                )) = update.message
                {
                    if let Some(user) = appended_message.user_message {
                        appended.push(user.message_id);
                    }
                }
            }
            _ => {}
        }
    }
}

async fn finish_run(
    handle: &TransportHandle,
    output: &mut tokio::sync::mpsc::UnboundedReceiver<bytes::Bytes>,
    seqno: &mut i64,
) -> serde_json::Value {
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(10), output.recv())
            .await
            .unwrap()
            .expect("RunSSE closed before EndStream");
        let (flags, payload) = connect::decode_frames(&frame).unwrap().pop().unwrap();
        if flags & connect::END_STREAM_FLAG != 0 {
            return serde_json::from_slice(&payload).unwrap_or(serde_json::Value::Null);
        }
        let server = pb::AgentServerMessage::decode(payload).unwrap();
        if let Some(pb::agent_server_message::Message::KvServerMessage(kv)) = server.message {
            handle
                .command(TransportCommand::Append {
                    seqno: *seqno,
                    message: Box::new(kv_ack(kv.id)),
                })
                .await
                .unwrap();
            *seqno += 1;
        }
    }
}

/// Drives a completion-triggered parent run to its EndStream.
async fn drive_completion(
    handle: &TransportHandle,
    message: pb::AgentClientMessage,
) -> serde_json::Value {
    let mut output = handle.subscribe();
    handle
        .command(TransportCommand::Append {
            seqno: 0,
            message: Box::new(message),
        })
        .await
        .unwrap();
    let mut append_seqno = 1i64;
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(10), output.recv())
            .await
            .unwrap()
            .expect("completion Run closed before EndStream");
        let (flags, payload) = connect::decode_frames(&frame).unwrap().pop().unwrap();
        if flags & connect::END_STREAM_FLAG != 0 {
            return serde_json::from_slice(&payload).unwrap_or(serde_json::Value::Null);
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

/// Drives a completion forwarded from another transport (joins an active run):
/// returns whether the stream received a turn-ended update (issue #45).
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
    let mut append_seqno = 1i64;
    let mut turn_ended = false;
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(10), output.recv())
            .await
            .unwrap()
            .expect("forwarded completion closed before EndStream");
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

fn history_json(request: &cursor_server::model::ModelRequest) -> String {
    serde_json::to_string(&request.history).unwrap()
}

#[tokio::test]
async fn two_windows_steer_cancel_and_retry_one_conversation_without_loss() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = FakeProvider::default();
    provider.push_pending(); // call 1, interrupted by window B steer
    provider.push_pending(); // call 2, interrupted by window A steer
    provider.push_pending(); // call 3, cancelled from window A
    provider.push(stop_response("fresh-call", "fresh after cancel"));
    let registry = registry(store.clone(), provider.clone());
    let app = cursor::router(registry.clone(), NetworkClients::new(store.clone())).unwrap();
    let writes = WriteCounter::default();

    // Window A starts the run on the shared conversation.
    let owner = registry.get_or_create("window-a-request").await.unwrap();
    let mut owner_output = owner.subscribe();
    let mut owner_seqno = 1i64;
    let mut owner_appended = Vec::new();
    owner
        .command(TransportCommand::Append {
            seqno: 0,
            message: Box::new(user_run(
                "window-a-request",
                "multi-window-conversation",
                "seed message w0",
                "u-w0",
            )),
        })
        .await
        .unwrap();
    wait_for_requests(
        &provider,
        1,
        &owner,
        &mut owner_output,
        &mut owner_seqno,
        &mut owner_appended,
    )
    .await;

    // Window B (its own transport) steers the active run.
    let origin = registry.get_or_create("window-b-request").await.unwrap();
    let mut origin_output = origin.subscribe();
    let origin_events = tokio::spawn(async move {
        let mut events = Vec::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while events.is_empty() {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let Ok(Some(frame)) = tokio::time::timeout(remaining, origin_output.recv()).await
            else {
                break;
            };
            let (flags, payload) = connect::decode_frames(&frame).unwrap().pop().unwrap();
            if flags & connect::END_STREAM_FLAG != 0 {
                break;
            }
            let server = pb::AgentServerMessage::decode(payload).unwrap();
            if let Some(pb::agent_server_message::Message::InteractionUpdate(update)) =
                server.message
            {
                if let Some(pb::interaction_update::Message::UserMessageAppended(appended)) =
                    update.message
                {
                    if let Some(user) = appended.user_message {
                        events.push(user.message_id);
                    }
                }
            }
        }
        events
    });
    origin
        .command(TransportCommand::Append {
            seqno: 0,
            message: Box::new(inject_followup(
                "inject-w1",
                "window-a-request",
                "steer from window b w1",
                "u-w1",
            )),
        })
        .await
        .unwrap();
    wait_for_requests(
        &provider,
        2,
        &owner,
        &mut owner_output,
        &mut owner_seqno,
        &mut owner_appended,
    )
    .await;

    // Window A also steers while the model call is pending.
    owner
        .command(TransportCommand::Append {
            seqno: owner_seqno,
            message: Box::new(inject_followup(
                "inject-w2",
                "window-a-request",
                "steer from window a w2",
                "u-w2",
            )),
        })
        .await
        .unwrap();
    owner_seqno += 1;
    wait_for_requests(
        &provider,
        3,
        &owner,
        &mut owner_output,
        &mut owner_seqno,
        &mut owner_appended,
    )
    .await;

    // Window A cancels the pending run; the terminal frame must be canceled.
    owner
        .command(TransportCommand::Append {
            seqno: owner_seqno,
            message: Box::new(cancel_action()),
        })
        .await
        .unwrap();
    owner_seqno += 1;
    let terminal = finish_run(&owner, &mut owner_output, &mut owner_seqno).await;
    assert_eq!(terminal["error"]["code"], "canceled", "{terminal}");

    let origin_appended = origin_events.await.unwrap();
    assert!(
        origin_appended.iter().any(|id| id == "u-w1"),
        "window B must receive the appended echo for its forwarded steer: {origin_appended:?}"
    );
    assert!(
        owner_appended.iter().any(|id| id == "u-w2"),
        "window A must receive the appended echo for its own steer: {owner_appended:?}"
    );

    // Window B retries from its own transport with a fresh message.
    let retry_handle = registry.get_or_create("window-b-retry").await.unwrap();
    let retry = run_simple(
        &retry_handle,
        user_run(
            "window-b-retry",
            "multi-window-conversation",
            "resend after cancel w3",
            "u-w3",
        ),
    )
    .await;
    assert!(
        retry.terminal.get("error").is_none(),
        "{:?}",
        retry.terminal
    );
    assert_eq!(retry.text, "fresh after cancel");
    assert_eq!(
        provider.requests().len(),
        4,
        "the retry is a fresh provider call"
    );

    let final_history = history_json(&provider.requests()[3]);
    let numbered = [
        "seed message w0",
        "steer from window b w1",
        "steer from window a w2",
        "resend after cancel w3",
    ];
    for text in numbered {
        let occurrences = final_history.matches(text).count();
        assert_eq!(
            occurrences, 1,
            "{text} must appear exactly once in the final model history"
        );
        for _ in 0..occurrences {
            writes.record("history", text);
        }
    }
    writes.assert_all_once("history", &numbered);
    let mut active = nightly::active_runs(app.clone()).await;
    for _ in 0..40 {
        if active == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
        active = nightly::active_runs(app.clone()).await;
    }
    assert_eq!(active, 0, "no run may stay active after completion");
    fixtures::assert_database_integrity(&store).await;
    nightly::write_report(
        "multi-window-a5",
        json!({
            "kind": "concurrency",
            "scenario": "two windows steer, cancel and retry one conversation",
            "samples": [{
                "providerCalls": provider.requests().len(),
                "appended": ["u-w1", "u-w2"],
                "cancelCode": terminal["error"]["code"],
                "retryText": retry.text,
            }],
        }),
    );
}

#[tokio::test]
async fn interleaved_background_work_keeps_ownership_and_active_count() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = FakeProvider::default();
    let parent_ready = provider.push_gated(stop_response("parent-call-1", "parent first response"));
    let sibling_ready = provider.push_gated(stop_response("sibling-call", "sibling done"));
    provider.push(stop_response(
        "parent-call-2",
        "parent processed completions",
    ));
    let registry = registry(store.clone(), provider.clone());
    let app = cursor::router(registry.clone(), NetworkClients::new(store.clone())).unwrap();
    let writes = WriteCounter::default();

    // Parent run is started by a subagent completion on transport C1.
    let parent = registry.get_or_create("parent-completion-1").await.unwrap();
    let parent_run = tokio::spawn(async move {
        drive_completion(
            &parent,
            completion_run(
                "child-one",
                "parent-run-1",
                "child-one detail",
                "task-call-1",
            ),
        )
        .await
    });
    while provider.requests().is_empty() {
        tokio::task::yield_now().await;
    }

    // A sibling conversation starts a run on its own transport while the parent
    // is still waiting on the provider.
    let sibling = registry.get_or_create("sibling-request").await.unwrap();
    let sibling_run = tokio::spawn(async move {
        run_simple(
            &sibling,
            user_run(
                "sibling-request",
                "sibling-conversation",
                "sibling prompt w-owned",
                "sibling-user",
            ),
        )
        .await
    });
    while provider.requests().len() < 2 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        nightly::active_runs(app.clone()).await,
        2,
        "both the parent and the sibling generation are active"
    );

    // A background shell completion arrives from a third transport while the
    // parent's first model call is pending; it joins the active parent run.
    let shell = registry.get_or_create("shell-completion-1").await.unwrap();
    let shell_run = tokio::spawn(async move {
        drive_forwarded_completion(&shell, shell_completion("shell-call-1", "shell-one")).await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;

    parent_ready.notify_one();
    let parent_terminal = parent_run.await.unwrap();
    assert!(parent_terminal.get("error").is_none(), "{parent_terminal}");
    let shell_turn_ended = tokio::time::timeout(Duration::from_secs(10), shell_run)
        .await
        .unwrap()
        .unwrap();
    assert!(
        shell_turn_ended,
        "a joined background completion must end its own stream with an empty turn end"
    );
    while provider.requests().len() < 3 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        nightly::active_runs(app.clone()).await,
        1,
        "only the sibling generation remains active once the parent settles"
    );

    sibling_ready.notify_one();
    let sibling_outcome = sibling_run.await.unwrap();
    assert!(
        sibling_outcome.terminal.get("error").is_none(),
        "{:?}",
        sibling_outcome.terminal
    );
    assert_eq!(sibling_outcome.text, "sibling done");

    let requests = provider.requests();
    assert_eq!(requests.len(), 3, "three provider calls in total");
    let parent_first = history_json(&requests[0]);
    assert!(parent_first.contains("child-one detail"), "{parent_first}");
    assert!(!parent_first.contains("sibling prompt w-owned"));
    assert!(!parent_first.contains("shell-one"));
    let sibling_history = history_json(&requests[1]);
    assert!(sibling_history.contains("sibling prompt w-owned"));
    assert!(
        !sibling_history.contains("child-one detail") && !sibling_history.contains("shell-one"),
        "parent completions must not leak into the sibling conversation"
    );
    let parent_final = history_json(&requests[2]);
    assert!(
        parent_final.contains("child-one detail") && parent_final.contains("shell-one"),
        "both background completions join the parent model context: {parent_final}"
    );
    assert!(!parent_final.contains("sibling prompt w-owned"));

    // Every runtime background-completion message is delivered exactly once.
    let runtime_ids: Vec<String> = requests[2]
        .history
        .iter()
        .map(|message| message.message_id.clone())
        .filter(|id| id.starts_with("runtime:background-completed"))
        .collect();
    assert!(
        runtime_ids.len() >= 2,
        "child and shell completions must both be runtime messages: {runtime_ids:?}"
    );
    for id in &runtime_ids {
        writes.record("runtime", id);
    }
    let runtime_refs: Vec<&str> = runtime_ids.iter().map(String::as_str).collect();
    writes.assert_all_once("runtime", &runtime_refs);

    let statuses: Vec<(String, String)> =
        sqlx::query_as("SELECT conversation_id, status FROM runs ORDER BY created_at_ms")
            .fetch_all(store.pool())
            .await
            .unwrap();
    assert!(
        statuses.iter().any(
            |(conversation, status)| conversation == "parent-conversation" && status == "completed"
        ),
        "{statuses:?}"
    );
    assert!(
        statuses.iter().any(
            |(conversation, status)| conversation == "sibling-conversation"
                && status == "completed"
        ),
        "{statuses:?}"
    );

    let mut active = nightly::active_runs(app.clone()).await;
    for _ in 0..40 {
        if active == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
        active = nightly::active_runs(app.clone()).await;
    }
    assert_eq!(active, 0, "all runs settled");
    fixtures::assert_database_integrity(&store).await;
    nightly::write_report(
        "multi-window-a8",
        json!({
            "kind": "concurrency",
            "scenario": "parent subagent + background shell + sibling session interleaved",
            "samples": [{
                "providerCalls": requests.len(),
                "runtimeIds": runtime_ids,
                "runs": statuses,
                "activeRunsAtPeak": 2,
                "activeRunsAtEnd": active,
            }],
        }),
    );
}
