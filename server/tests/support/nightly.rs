//! Shared helpers for the issue #62 batch 3 nightly scenario tests: prompt
//! compiler, RunSSE client helpers, active-run probe and structured reports.
#![allow(dead_code)]

use std::{path::PathBuf, sync::Arc, time::Duration};

use cursor_server::{
    cursor::{
        prompting::{PromptAssets, PromptCompiler},
        protocol::connect,
        protocol::proto::agent::v1 as pb,
        TransportCommand, TransportHandle, TransportRegistry,
    },
    model::ModelConfigInput,
    network::NetworkClients,
    plugin::{PluginRegistry, PluginRuntime},
    provider::ProviderRouter,
    store::Store,
};
use prost::Message;
use serde_json::{json, Value};

pub fn prompt_compiler() -> PromptCompiler {
    PromptCompiler::new(PromptAssets::embedded().expect("embedded prompt assets"))
}

/// Builds the real HTTP provider router (records `llm_calls` timings).
pub fn http_provider(
    store: &Store,
    request_timeout: Duration,
    stream_idle_timeout: Duration,
) -> Arc<ProviderRouter> {
    let runtime = PluginRuntime::managed().expect("plugin runtime");
    let plugins = PluginRegistry::managed(store.clone(), runtime, "1.0.1".into()).expect("plugins");
    Arc::new(ProviderRouter::new(
        store.clone(),
        plugins,
        NetworkClients::new(store.clone()),
        request_timeout,
        stream_idle_timeout,
    ))
}

/// Builds a transport registry backed by the real `ProviderRouter` so tests
/// exercise the HTTP provider path and record `llm_calls` timings.
pub fn http_provider_registry(
    store: Store,
    request_timeout: Duration,
    stream_idle_timeout: Duration,
) -> TransportRegistry {
    let provider = http_provider(&store, request_timeout, stream_idle_timeout);
    TransportRegistry::new(store, provider, prompt_compiler())
}

/// OpenAI Responses model pointing at a local mock upstream.
pub fn responses_model(api_base: &str, model_id: &str) -> ModelConfigInput {
    serde_json::from_value(json!({
        "sort_order": 0,
        "display_name": "Nightly Model",
        "group_name": "Nightly",
        "type": "openai",
        "base_url": api_base,
        "api_key": "nightly-key",
        "tooltip_data": format!("Nightly / {model_id}"),
        "model_id": model_id,
        "custom_headers_enabled": false,
        "custom_headers": {}
    }))
    .expect("valid model config")
}

pub fn protocol_client_run(
    conversation_id: &str,
    run_id: &str,
    message_id: &str,
    model_id: &str,
    text: &str,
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
                run_id: Some(run_id.into()),
                requested_model: Some(pb::RequestedModel {
                    model_id: model_id.into(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )),
    }
}

pub fn kv_ack(id: u32) -> pb::AgentClientMessage {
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

pub struct RunOutcome {
    pub text: String,
    pub terminal: Value,
    pub error_code: Option<String>,
    pub turn_ended: bool,
    pub saw_exec: bool,
}

impl RunOutcome {
    pub fn is_error(&self) -> bool {
        self.error_code.is_some() || self.terminal.get("error").is_some()
    }
}

/// Drives one RunSSE stream to its terminal frame, answering KV blob requests.
pub async fn collect_run(
    handle: &TransportHandle,
    output: &mut tokio::sync::mpsc::UnboundedReceiver<bytes::Bytes>,
    seqno: &mut i64,
    timeout: Duration,
) -> RunOutcome {
    let mut text = String::new();
    let mut turn_ended = false;
    let mut saw_exec = false;
    loop {
        let frame = tokio::time::timeout(timeout, output.recv())
            .await
            .expect("RunSSE closed before EndStream")
            .expect("RunSSE closed before EndStream");
        let (flags, payload) = connect::decode_frames(&frame).unwrap().pop().unwrap();
        if flags & connect::END_STREAM_FLAG != 0 {
            let terminal: Value = serde_json::from_slice(&payload).unwrap_or(Value::Null);
            let error_code = terminal
                .pointer("/error/code")
                .and_then(Value::as_str)
                .map(str::to_owned);
            return RunOutcome {
                text,
                terminal,
                error_code,
                turn_ended,
                saw_exec,
            };
        }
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
                match update.message {
                    Some(pb::interaction_update::Message::TextDelta(delta)) => {
                        text.push_str(&delta.text)
                    }
                    Some(pb::interaction_update::Message::TurnEnded(_)) => turn_ended = true,
                    _ => {}
                }
            }
            Some(pb::agent_server_message::Message::ExecServerMessage(_)) => saw_exec = true,
            _ => {}
        }
    }
}

/// Queries `/__byok-api__/runs` in-process.
pub async fn active_runs(app: axum::Router) -> u64 {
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
    let json: Value = serde_json::from_slice(&body).unwrap();
    json["active"].as_u64().expect("active run count")
}

/// Writes a structured nightly report fragment (`NIGHTLY_REPORT_DIR` or
/// `target/nightly-reports`) so the workflow can archive it. Best-effort: the
/// write never fails a test because the report directory is not writable.
pub fn write_report(name: &str, value: Value) -> Option<PathBuf> {
    let dir = std::env::var("NIGHTLY_REPORT_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../target/nightly-reports")
        });
    std::fs::create_dir_all(&dir).ok()?;
    let path = dir.join(format!("{name}.json"));
    let payload = json!({
        "generatedAt": chrono::Utc::now().to_rfc3339(),
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "report": name,
        "result": value,
    });
    std::fs::write(&path, serde_json::to_vec_pretty(&payload).ok()?).ok()?;
    Some(path)
}
