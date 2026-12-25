//! Long-session and restart-recovery scenarios (issue #62 B1/B2/B3/B5).
//! All cases are `#[ignore = "nightly long"]` and run from the nightly
//! workflow with `cargo test -p cursor-server -- --ignored`.
#[path = "support/fake_provider.rs"]
mod fake_provider;
#[path = "support/fixtures.rs"]
mod fixtures;
#[path = "support/nightly.rs"]
mod nightly;

use std::{collections::HashMap, sync::Arc, time::Duration};

use cursor_server::{
    cursor::{
        prompting::{PromptAssets, PromptCompiler},
        protocol::connect,
        protocol::proto::agent::v1 as pb,
        TransportCommand, TransportRegistry,
    },
    model::{ContentPart, ModelConfigInput, ProjectedContent, Usage},
    provider::{FinishReason, ModelEvent},
    store::{BlobId, Store},
};
use prost::Message;
use serde_json::{json, Value};

use self::fake_provider::FakeProvider;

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

fn make_registry(store: Store, provider: FakeProvider) -> TransportRegistry {
    TransportRegistry::new(store, Arc::new(provider), prompt_compiler())
}

fn windowed_model(model_id: &str, window: u64) -> ModelConfigInput {
    let mut model = nightly::responses_model("https://example.com/v1", model_id);
    model.context_window_tokens = Some(window);
    model
}

fn text_response(text: &str, input: u64, output: u64) -> Vec<ModelEvent> {
    vec![
        ModelEvent::Start {
            model_call_id: format!("call-{}", text.len()),
        },
        ModelEvent::TextStart,
        ModelEvent::TextDelta(text.into()),
        ModelEvent::TextEnd,
        ModelEvent::Usage(Usage {
            input_tokens: Some(input),
            context_input_tokens: Some(input),
            output_tokens: Some(output),
            total_tokens: Some(input + output),
            ..Default::default()
        }),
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

fn request(
    conversation_id: &str,
    model_id: &str,
    state: Option<pb::ConversationStateStructure>,
    action: pb::conversation_action::Action,
    run_id: &str,
) -> pb::AgentClientMessage {
    pb::AgentClientMessage {
        message: Some(pb::agent_client_message::Message::RunRequest(
            pb::AgentRunRequest {
                requested_model: Some(pb::RequestedModel {
                    model_id: model_id.into(),
                    ..Default::default()
                }),
                action: Some(pb::ConversationAction {
                    action: Some(action),
                    ..Default::default()
                }),
                conversation_id: Some(conversation_id.into()),
                conversation_state: state,
                run_id: Some(run_id.into()),
                ..Default::default()
            },
        )),
    }
}

fn user_request(
    conversation_id: &str,
    message_id: &str,
    text: &str,
    model_id: &str,
    state: Option<pb::ConversationStateStructure>,
    run_id: &str,
) -> pb::AgentClientMessage {
    let user = pb::UserMessage {
        text: text.into(),
        message_id: message_id.into(),
        mode: pb::AgentMode::Agent as i32,
        ..Default::default()
    };
    request(
        conversation_id,
        model_id,
        state,
        pb::conversation_action::Action::UserMessageAction(pb::UserMessageAction {
            user_message: Some(user),
            request_context: Some(pb::RequestContext::default()),
            ..Default::default()
        }),
        run_id,
    )
}

#[derive(Default)]
struct Output {
    checkpoints: Vec<pb::ConversationStateStructure>,
    blobs: HashMap<Vec<u8>, Vec<u8>>,
    summary: String,
    summary_started: usize,
    summary_completed: usize,
    turn_ended: usize,
    text: String,
    get_blob_requests: usize,
    terminal: Value,
}

/// Drives one Run to EndStream, acknowledging SetBlob and answering GetBlob
/// with `None` (a missing blob), counting KV GET requests.
async fn run(
    registry: &TransportRegistry,
    request_id: &str,
    message: pb::AgentClientMessage,
) -> Output {
    let handle = registry.get_or_create(request_id).await.unwrap();
    let mut receiver = handle.subscribe();
    handle
        .command(TransportCommand::Append {
            seqno: 0,
            message: Box::new(message),
        })
        .await
        .unwrap();
    let mut append_seqno = 1i64;
    let mut output = Output::default();
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(10), receiver.recv())
            .await
            .unwrap()
            .expect("Run stream closed before EndStream");
        let (flags, payload) = connect::decode_frames(&frame).unwrap().pop().unwrap();
        if flags & connect::END_STREAM_FLAG != 0 {
            output.terminal = serde_json::from_slice(&payload).unwrap_or(Value::Null);
            return output;
        }
        let server = pb::AgentServerMessage::decode(payload).unwrap();
        match server.message {
            Some(pb::agent_server_message::Message::KvServerMessage(kv)) => {
                match &kv.message {
                    Some(pb::kv_server_message::Message::SetBlobArgs(set)) => {
                        output
                            .blobs
                            .insert(set.blob_id.clone(), set.blob_data.clone());
                        handle
                            .command(TransportCommand::Append {
                                seqno: append_seqno,
                                message: Box::new(kv_ack(kv.id)),
                            })
                            .await
                            .unwrap();
                    }
                    Some(pb::kv_server_message::Message::GetBlobArgs(_)) => {
                        output.get_blob_requests += 1;
                        let reply = pb::AgentClientMessage {
                            message: Some(pb::agent_client_message::Message::KvClientMessage(
                                pb::KvClientMessage {
                                    id: kv.id,
                                    message: Some(pb::kv_client_message::Message::GetBlobResult(
                                        pb::GetBlobResult {
                                            blob_data: None,
                                            error: None,
                                        },
                                    )),
                                },
                            )),
                        };
                        handle
                            .command(TransportCommand::Append {
                                seqno: append_seqno,
                                message: Box::new(reply),
                            })
                            .await
                            .unwrap();
                    }
                    None => {}
                }
                append_seqno += 1;
            }
            Some(pb::agent_server_message::Message::ConversationCheckpointUpdate(state)) => {
                output.checkpoints.push(state)
            }
            Some(pb::agent_server_message::Message::InteractionUpdate(update)) => {
                match update.message {
                    Some(pb::interaction_update::Message::SummaryStarted(_)) => {
                        output.summary_started += 1;
                    }
                    Some(pb::interaction_update::Message::Summary(delta)) => {
                        output.summary.push_str(&delta.summary)
                    }
                    Some(pb::interaction_update::Message::SummaryCompleted(_)) => {
                        output.summary_completed += 1;
                    }
                    Some(pb::interaction_update::Message::TurnEnded(_)) => output.turn_ended += 1,
                    Some(pb::interaction_update::Message::TextDelta(delta)) => {
                        output.text.push_str(&delta.text)
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }
}

async fn reopen(directory: &tempfile::TempDir, store: &Store) -> Store {
    store.pool().close().await;
    let url = format!("sqlite://{}", directory.path().join("test.db").display());
    Store::connect(&url).await.unwrap()
}

/// B1 + B3 long version: two full auto-compaction cycles across a store
/// reopen; the durable summary chain survives and compacted payloads never
/// come back.
#[tokio::test]
#[ignore = "nightly long"]
async fn long_text_session_compacts_twice_and_survives_reopen() {
    let (directory, store) = fixtures::temp_store().await;
    let model = store
        .create_model(&windowed_model("auto-compact-model", 100_000))
        .await
        .unwrap();
    let provider = FakeProvider::default();
    let big_first = "x".repeat(400_000);
    let big_second = "y".repeat(400_000);
    provider.push(text_response(&big_first, 150_000, 1_000));
    provider.push(text_response("durable summary v1", 120_000, 20));
    provider.push(text_response(&big_second, 150_000, 1_000));
    provider.push(text_response("durable summary v2", 120_000, 20));
    provider.push(text_response("continued after compaction 2", 20_000, 20));
    provider.push(text_response("after reopen", 20_000, 20));
    let registry = make_registry(store.clone(), provider.clone());

    let first = run(
        &registry,
        "long-first",
        user_request(
            "long-conversation",
            "long-user-1",
            "start",
            &model.model_hash,
            None,
            "long-first",
        ),
    )
    .await;
    assert!(
        first.terminal.get("error").is_none(),
        "{:?}",
        first.terminal
    );
    let first_state = first.checkpoints.last().unwrap().clone();

    let second = run(
        &registry,
        "long-second",
        user_request(
            "long-conversation",
            "long-user-2",
            "continue",
            &model.model_hash,
            Some(first_state),
            "long-second",
        ),
    )
    .await;
    assert!(
        second.terminal.get("error").is_none(),
        "{:?}",
        second.terminal
    );
    assert_eq!(second.summary_started, 1);
    assert_eq!(second.summary_completed, 1);
    let second_state = second.checkpoints.last().unwrap().clone();

    let third = run(
        &registry,
        "long-third",
        user_request(
            "long-conversation",
            "long-user-3",
            "continue again",
            &model.model_hash,
            Some(second_state),
            "long-third",
        ),
    )
    .await;
    assert!(
        third.terminal.get("error").is_none(),
        "{:?}",
        third.terminal
    );
    assert_eq!(third.summary_started, 1);
    assert_eq!(third.summary_completed, 1);
    let third_state = third.checkpoints.last().unwrap().clone();
    assert_eq!(provider.requests().len(), 5);

    // Process restart: close the pool and reopen the same database file.
    let reopened = reopen(&directory, &store).await;
    let reopened_registry = make_registry(reopened.clone(), provider.clone());
    let fourth = run(
        &reopened_registry,
        "long-fourth",
        user_request(
            "long-conversation",
            "long-user-4",
            "after reopen",
            &model.model_hash,
            Some(third_state),
            "long-fourth",
        ),
    )
    .await;
    assert!(
        fourth.terminal.get("error").is_none(),
        "{:?}",
        fourth.terminal
    );
    assert_eq!(
        fourth.turn_ended, 1,
        "the reopened store serves the continuation"
    );
    assert_eq!(provider.requests().len(), 6);

    let requests = provider.requests();
    assert!(
        serde_json::to_string(&requests[1].history)
            .unwrap()
            .contains(&big_first),
        "the first summary request sees the full oversized answer"
    );
    let after_first = serde_json::to_string(&requests[2].history).unwrap();
    assert!(
        !after_first.contains(&big_first),
        "first compaction removes the oversized payload"
    );
    assert!(
        after_first.contains("durable summary v1"),
        "the first durable summary is present after compaction"
    );
    let after_second = serde_json::to_string(&requests[4].history).unwrap();
    assert!(!after_second.contains(&big_second));
    assert!(after_second.contains("durable summary v2"));
    let after_reopen = serde_json::to_string(&requests[5].history).unwrap();
    assert!(
        after_reopen.contains("durable summary v2"),
        "the durable summary chain survives the store reopen"
    );
    assert!(after_reopen.contains("after reopen"));
    assert!(!after_reopen.contains(&big_first) && !after_reopen.contains(&big_second));
    assert!(requests[5]
        .history
        .iter()
        .all(|message| match &message.content {
            ProjectedContent::Assistant { text, .. } => {
                text.len() != big_first.len() && text.len() != big_second.len()
            }
            _ => true,
        }));
    fixtures::assert_database_integrity(&reopened).await;
    nightly::write_report(
        "long-session-b1-b3",
        json!({
            "kind": "long-session",
            "scenario": "two auto-compaction cycles and a store reopen",
            "samples": [{
                "providerCalls": requests.len(),
                "summaries": 2,
                "reopened": true,
                "durableSummaryKept": after_reopen.contains("durable summary v2"),
            }],
        }),
    );
}

fn history_has_red_image(history: &[cursor_server::model::ProjectedMessage]) -> bool {
    history.iter().any(|message| match &message.content {
        ProjectedContent::Parts(parts) => parts.iter().any(|part| {
            matches!(part, ContentPart::Image { mime_type, data }
                if mime_type == "image/png" && data == &vec![1, 2, 3])
        }),
        ProjectedContent::ToolResult(result) => result.provider_parts.iter().any(|part| {
            matches!(part, ContentPart::Image { mime_type, data }
                if mime_type == "image/png" && data == &vec![1, 2, 3])
        }),
        ProjectedContent::Assistant { .. } => false,
    })
}

fn roots_state(ids: &[&BlobId]) -> pb::ConversationStateStructure {
    pb::ConversationStateStructure {
        root_prompt_messages_json: ids.iter().map(|id| id.as_bytes().to_vec()).collect(),
        mode: Some(pb::AgentMode::Agent as i32),
        ..Default::default()
    }
}

fn prefetched(entries: &[(&BlobId, &[u8])]) -> Vec<pb::PreFetchedBlob> {
    entries
        .iter()
        .map(|(id, value)| pb::PreFetchedBlob {
            id: id.as_bytes().to_vec(),
            value: value.to_vec(),
        })
        .collect()
}

fn image_run(
    message_id: &str,
    text: &str,
    model_id: &str,
    state: pb::ConversationStateStructure,
    blobs: Vec<pb::PreFetchedBlob>,
) -> pb::AgentClientMessage {
    let action = pb::conversation_action::Action::UserMessageAction(pb::UserMessageAction {
        user_message: Some(pb::UserMessage {
            text: text.into(),
            message_id: message_id.into(),
            mode: pb::AgentMode::Agent as i32,
            ..Default::default()
        }),
        request_context: Some(pb::RequestContext::default()),
        ..Default::default()
    });
    let mut message = request(
        "long-image-conversation",
        model_id,
        Some(state),
        action,
        message_id,
    );
    if let Some(pb::agent_client_message::Message::RunRequest(run)) = &mut message.message {
        run.pre_fetched_blobs = blobs;
    }
    message
}

/// B2 long version: a conversation carrying two image roots triggers an
/// automatic compaction; the summary carries the oversized turn forward, the
/// image blobs stay readable with matching hashes through a store reopen, and
/// no KV GET is needed on any turn.
#[tokio::test]
#[ignore = "nightly long"]
async fn multi_image_history_survives_compaction_and_reopen() {
    let (directory, store) = fixtures::temp_store().await;
    let model = store
        .create_model(&windowed_model("auto-compact-model", 100_000))
        .await
        .unwrap();
    let provider = FakeProvider::default();
    let big_answer = "z".repeat(400_000);
    provider.push(text_response(&big_answer, 150_000, 1_000));
    provider.push(text_response("image durable summary", 120_000, 20));
    provider.push(text_response("continued with image", 20_000, 20));
    provider.push(text_response("after reopen with image", 20_000, 20));
    let registry = make_registry(store.clone(), provider.clone());

    let system = serde_json::to_vec(&json!({
        "role": "system",
        "id": "system",
        "content": "system prompt",
    }))
    .unwrap();
    let first_image = serde_json::to_vec(&json!({
        "role": "user",
        "id": "user-image-1",
        "content": [
            {"type":"image", "image":{"__type":"Uint8Array","hex":"010203"}, "mimeType":"image/png"},
            {"type":"text", "text":"first screenshot"},
        ],
    }))
    .unwrap();
    let second_image = serde_json::to_vec(&json!({
        "role": "user",
        "id": "user-image-2",
        "content": [
            {"type":"image", "image":{"__type":"Uint8Array","hex":"040506"}, "mimeType":"image/png"},
            {"type":"text", "text":"second screenshot"},
        ],
    }))
    .unwrap();
    let system_id = BlobId::digest(&system);
    let first_id = BlobId::digest(&first_image);
    let second_id = BlobId::digest(&second_image);
    let state = roots_state(&[&system_id, &first_id, &second_id]);
    let blobs = prefetched(&[
        (&system_id, &system),
        (&first_id, &first_image),
        (&second_id, &second_image),
    ]);

    let first = run(
        &registry,
        "long-image-1",
        image_run(
            "long-image-1",
            "first turn",
            &model.model_hash,
            state.clone(),
            blobs.clone(),
        ),
    )
    .await;
    assert!(
        first.terminal.get("error").is_none(),
        "{:?}",
        first.terminal
    );
    assert_eq!(
        first.get_blob_requests, 0,
        "prefetched image roots need no KV GET"
    );
    let first_state = first.checkpoints.last().unwrap().clone();
    assert!(
        first_state.token_details.as_ref().unwrap().used_tokens > 100_000,
        "the image turn reports usage above the window"
    );

    let second = run(
        &registry,
        "long-image-2",
        image_run(
            "long-image-2",
            "second turn",
            &model.model_hash,
            first_state,
            blobs.clone(),
        ),
    )
    .await;
    assert!(
        second.terminal.get("error").is_none(),
        "{:?}",
        second.terminal
    );
    assert_eq!(
        second.summary_started, 1,
        "auto compaction ran on the image history"
    );
    assert_eq!(second.summary_completed, 1);
    assert_eq!(
        second.get_blob_requests, 0,
        "the compacted history needs no KV GET"
    );
    assert_eq!(provider.requests().len(), 3);

    let requests = provider.requests();
    assert!(
        history_has_red_image(&requests[0].history),
        "the image roots reach the model before compaction"
    );
    let summary_input = serde_json::to_string(&requests[1].history).unwrap();
    assert!(
        summary_input.contains(&big_answer),
        "the compaction summary request sees the oversized answer"
    );
    let compacted_history = serde_json::to_string(&requests[2].history).unwrap();
    assert!(
        compacted_history.contains("image durable summary"),
        "the summary is visible to the follow-up request: {compacted_history}"
    );
    assert!(
        !compacted_history.contains(&big_answer),
        "compaction removes the oversized answer"
    );
    // The image blobs stay stored with matching content hashes and no
    // dangling edges after compaction.
    assert_eq!(
        store.get_blob(&first_id).await.unwrap(),
        Some(first_image.clone()),
        "the first image blob stays readable after compaction"
    );
    assert_eq!(
        store.get_blob(&second_id).await.unwrap(),
        Some(second_image.clone()),
        "the second image blob stays readable after compaction"
    );
    assert_eq!(BlobId::digest(&first_image), first_id);
    assert_eq!(BlobId::digest(&second_image), second_id);
    fixtures::assert_database_integrity(&store).await;

    // Restart: the compacted conversation continues on a reopened store.
    let second_state = second.checkpoints.last().unwrap().clone();
    let reopened = reopen(&directory, &store).await;
    let reopened_registry = make_registry(reopened.clone(), provider.clone());
    let third = run(
        &reopened_registry,
        "long-image-3",
        image_run(
            "long-image-3",
            "third turn",
            &model.model_hash,
            second_state,
            blobs,
        ),
    )
    .await;
    assert!(
        third.terminal.get("error").is_none(),
        "{:?}",
        third.terminal
    );
    assert_eq!(third.get_blob_requests, 0);
    assert_eq!(provider.requests().len(), 4);
    let after_reopen = serde_json::to_string(&provider.requests()[3].history).unwrap();
    assert!(
        after_reopen.contains("image durable summary"),
        "the compacted summary survives the store reopen"
    );
    assert_eq!(
        reopened.get_blob(&first_id).await.unwrap(),
        Some(first_image),
        "the image blob stays readable after reopen"
    );
    assert_eq!(
        reopened.get_blob(&second_id).await.unwrap(),
        Some(second_image),
        "the second image blob stays readable after reopen"
    );
    fixtures::assert_database_integrity(&reopened).await;
    nightly::write_report(
        "long-session-b2",
        json!({
            "kind": "long-session",
            "scenario": "image roots in a compacted conversation survive a store reopen with blobs intact",
            "samples": [{
                "providerCalls": provider.requests().len(),
                "kvGetRequests": first.get_blob_requests + second.get_blob_requests + third.get_blob_requests,
                "summaryCompleted": second.summary_completed,
                "imageRootsReachModelBeforeCompaction": history_has_red_image(&requests[0].history),
                "imageRootsPersistedAfterReopen": true,
            }],
        }),
    );
}

// ---- B5 long version: pending tool round across two store reopens ----

fn start_request() -> pb::AgentClientMessage {
    pb::AgentClientMessage {
        message: Some(pb::agent_client_message::Message::RunRequest(
            pb::AgentRunRequest {
                action: Some(pb::ConversationAction {
                    action: Some(pb::conversation_action::Action::UserMessageAction(
                        pb::UserMessageAction {
                            user_message: Some(pb::UserMessage {
                                text: "read".into(),
                                message_id: "user-1".into(),
                                mode: pb::AgentMode::Agent as i32,
                                ..Default::default()
                            }),
                            request_context: Some(pb::RequestContext::default()),
                            ..Default::default()
                        },
                    )),
                    ..Default::default()
                }),
                conversation_id: Some("conversation".into()),
                run_id: Some("first-run".into()),
                requested_model: Some(pb::RequestedModel {
                    model_id: "test-model".into(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )),
    }
}

fn resume_request(state: pb::ConversationStateStructure) -> pb::AgentClientMessage {
    pb::AgentClientMessage {
        message: Some(pb::agent_client_message::Message::RunRequest(
            pb::AgentRunRequest {
                action: Some(pb::ConversationAction {
                    action: Some(pb::conversation_action::Action::ResumeAction(
                        pb::ResumeAction::default(),
                    )),
                    ..Default::default()
                }),
                conversation_state: Some(state),
                conversation_id: Some("conversation".into()),
                run_id: Some("resumed-run".into()),
                requested_model: Some(pb::RequestedModel {
                    model_id: "test-model".into(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )),
    }
}

fn read_result(id: u32) -> pb::AgentClientMessage {
    pb::AgentClientMessage {
        message: Some(pb::agent_client_message::Message::ExecClientMessage(
            pb::ExecClientMessage {
                id,
                message: Some(pb::exec_client_message::Message::ReadResult(
                    pb::ReadResult {
                        result: Some(pb::read_result::Result::Success(pb::ReadSuccess {
                            path: "/tmp/a".into(),
                            output: Some(pb::read_success::Output::Content("value".into())),
                            ..Default::default()
                        })),
                    },
                )),
                ..Default::default()
            },
        )),
    }
}

async fn next_message(
    output: &mut tokio::sync::mpsc::UnboundedReceiver<bytes::Bytes>,
) -> pb::AgentServerMessage {
    let frame = tokio::time::timeout(Duration::from_secs(10), output.recv())
        .await
        .unwrap()
        .unwrap();
    let (flags, payload) = connect::decode_frames(&frame).unwrap().pop().unwrap();
    assert_eq!(
        flags & connect::END_STREAM_FLAG,
        0,
        "unexpected EndStream: {}",
        String::from_utf8_lossy(&payload)
    );
    pb::AgentServerMessage::decode(payload).unwrap()
}

async fn acknowledge(handle: &cursor_server::cursor::TransportHandle, seqno: &mut i64, id: u32) {
    handle
        .command(TransportCommand::Append {
            seqno: *seqno,
            message: Box::new(kv_ack(id)),
        })
        .await
        .unwrap();
    *seqno += 1;
}

#[tokio::test]
#[ignore = "nightly long"]
async fn pending_tool_round_survives_two_store_reopens_and_continues() {
    let (directory, store) = fixtures::temp_store().await;
    let provider = FakeProvider::default();
    provider.push(vec![
        ModelEvent::Start {
            model_call_id: "model-1".into(),
        },
        ModelEvent::ToolCallStart {
            index: 0,
            call_id: "read-1".into(),
            name: "Read".into(),
        },
        ModelEvent::ToolCallArgumentsDelta {
            index: 0,
            delta: "{\"path\":\"/tmp/a\"}".into(),
        },
        ModelEvent::ToolCallEnd { index: 0 },
        ModelEvent::Done(FinishReason::ToolUse),
    ]);
    provider.push(text_response("resumed after reopen", 20, 5));
    provider.push(text_response("after second reopen", 30, 5));

    let registry = make_registry(store.clone(), provider.clone());
    let first = registry.get_or_create("first-run").await.unwrap();
    let mut first_output = first.subscribe();
    first
        .command(TransportCommand::Append {
            seqno: 0,
            message: Box::new(start_request()),
        })
        .await
        .unwrap();
    let mut first_seqno = 1i64;
    let staged = loop {
        let server = next_message(&mut first_output).await;
        match server.message {
            Some(pb::agent_server_message::Message::KvServerMessage(kv)) => {
                acknowledge(&first, &mut first_seqno, kv.id).await;
            }
            Some(pb::agent_server_message::Message::ConversationCheckpointUpdate(state))
                if state.pending_tool_calls.len() == 1 =>
            {
                break state;
            }
            _ => {}
        }
    };
    first.disconnect().await;

    // First restart.
    let reopened = reopen(&directory, &store).await;
    let reopened_registry = make_registry(reopened.clone(), provider.clone());
    let resumed = reopened_registry
        .get_or_create("resumed-after-reopen")
        .await
        .unwrap();
    let mut resumed_output = resumed.subscribe();
    let mut resumed_seqno = 1i64;
    resumed
        .command(TransportCommand::Append {
            seqno: 0,
            message: Box::new(resume_request(staged)),
        })
        .await
        .unwrap();
    let exec_id = loop {
        let server = next_message(&mut resumed_output).await;
        match server.message {
            Some(pb::agent_server_message::Message::KvServerMessage(kv)) => {
                acknowledge(&resumed, &mut resumed_seqno, kv.id).await;
            }
            Some(pb::agent_server_message::Message::ExecServerMessage(exec)) => break exec.id,
            _ => {}
        }
    };
    assert_eq!(
        provider.requests().len(),
        1,
        "resume must execute the pending batch before calling the model"
    );
    resumed
        .command(TransportCommand::Append {
            seqno: resumed_seqno,
            message: Box::new(read_result(exec_id)),
        })
        .await
        .unwrap();
    resumed_seqno += 1;

    let mut text = String::new();
    let mut settled_state: Option<pb::ConversationStateStructure> = None;
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(10), resumed_output.recv())
            .await
            .unwrap()
            .unwrap();
        let (flags, payload) = connect::decode_frames(&frame).unwrap().pop().unwrap();
        if flags & connect::END_STREAM_FLAG != 0 {
            let end: Value = serde_json::from_slice(&payload).unwrap();
            assert!(end.get("error").is_none(), "{end}");
            break;
        }
        let server = pb::AgentServerMessage::decode(payload).unwrap();
        match server.message {
            Some(pb::agent_server_message::Message::KvServerMessage(kv)) => {
                acknowledge(&resumed, &mut resumed_seqno, kv.id).await;
            }
            Some(pb::agent_server_message::Message::ConversationCheckpointUpdate(state))
                if state.pending_tool_calls.is_empty() =>
            {
                settled_state = Some(state);
            }
            Some(pb::agent_server_message::Message::InteractionUpdate(update)) => {
                if let Some(pb::interaction_update::Message::TextDelta(delta)) = update.message {
                    text.push_str(&delta.text);
                }
            }
            _ => {}
        }
    }
    assert_eq!(provider.requests().len(), 2);
    assert_eq!(text, "resumed after reopen");
    fixtures::assert_database_integrity(&reopened).await;

    // Second restart, then continue the same conversation with a new message.
    let reopened_again = reopen(&directory, &reopened).await;
    let again_registry = make_registry(reopened_again.clone(), provider.clone());
    let staged_state = settled_state.expect("settled checkpoint after the tool round");
    let follow_up = run(
        &again_registry,
        "follow-up-after-second-reopen",
        user_request(
            "conversation",
            "user-2",
            "continue after second reopen",
            "test-model",
            Some(staged_state),
            "follow-up-after-second-reopen",
        ),
    )
    .await;
    assert!(
        follow_up.terminal.get("error").is_none(),
        "{:?}",
        follow_up.terminal
    );
    assert_eq!(follow_up.text, "after second reopen");
    assert_eq!(provider.requests().len(), 3);
    let final_history = serde_json::to_string(&provider.requests()[2].history).unwrap();
    assert!(
        final_history.contains("continue after second reopen"),
        "{final_history}"
    );
    assert!(
        final_history.contains("value") || final_history.contains("read"),
        "the earlier tool round stays in the continued history: {final_history}"
    );
    fixtures::assert_database_integrity(&reopened_again).await;
    nightly::write_report(
        "long-session-b5",
        json!({
            "kind": "long-session",
            "scenario": "pending tool round survives two store reopens",
            "samples": [{
                "providerCalls": provider.requests().len(),
                "reopens": 2,
                "resumedText": text,
                "followUpText": follow_up.text,
            }],
        }),
    );
}
