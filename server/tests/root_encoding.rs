//! Verifies root prompt message encoding matches the Cursor client's
//! history-edit matcher and upgrades legacy root Blobs.
#[path = "support/fake_provider.rs"]
mod fake_provider;
#[path = "support/fixtures.rs"]
mod fixtures;

use std::sync::Arc;

use cursor_server::{
    cursor::{
        prompting::{PromptAssets, PromptCompiler},
        protocol::{connect, proto::agent::v1 as pb},
        TransportCommand, TransportRegistry,
    },
    provider::{FinishReason, ModelEvent},
    store::{BlobId, Store},
};
use prost::Message;

fn registry(store: Store, provider: fake_provider::FakeProvider) -> TransportRegistry {
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    TransportRegistry::new(store, Arc::new(provider), PromptCompiler::new(assets))
}

fn user_request(
    conversation_id: &str,
    run_id: &str,
    state: Option<pb::ConversationStateStructure>,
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
                conversation_state: state,
                conversation_id: Some(conversation_id.into()),
                run_id: Some(run_id.into()),
                requested_model: Some(pb::RequestedModel {
                    model_id: "test-model".into(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )),
    }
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

fn text_reply(text: &str) -> Vec<ModelEvent> {
    vec![
        ModelEvent::Start {
            model_call_id: "model-1".into(),
        },
        ModelEvent::TextStart,
        ModelEvent::TextDelta(text.into()),
        ModelEvent::TextEnd,
        ModelEvent::Done(FinishReason::Stop),
    ]
}

/// Runs one turn to completion and returns the emitted checkpoints and the
/// Blob ids the engine pushed to the client with `SetBlobArgs`.
async fn run_turn(
    registry: &TransportRegistry,
    request_id: &str,
    message: pb::AgentClientMessage,
) -> (Vec<pb::ConversationStateStructure>, Vec<Vec<u8>>) {
    let handle = registry.get_or_create(request_id).await.unwrap();
    let mut output = handle.subscribe();
    handle
        .command(TransportCommand::Append {
            seqno: 0,
            message: Box::new(message),
        })
        .await
        .unwrap();
    let mut seqno = 1;
    let mut checkpoints = Vec::new();
    let mut set_blobs = Vec::new();
    loop {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(60), output.recv())
            .await
            .unwrap()
            .unwrap();
        let (flags, payload) = connect::decode_frames(&frame).unwrap().pop().unwrap();
        if flags & connect::END_STREAM_FLAG != 0 {
            break;
        }
        match pb::AgentServerMessage::decode(payload).unwrap().message {
            Some(pb::agent_server_message::Message::KvServerMessage(kv)) => {
                if let Some(pb::kv_server_message::Message::SetBlobArgs(args)) = &kv.message {
                    set_blobs.push(args.blob_id.clone());
                }
                handle
                    .command(TransportCommand::Append {
                        seqno,
                        message: Box::new(kv_ack(kv.id)),
                    })
                    .await
                    .unwrap();
                seqno += 1;
            }
            Some(pb::agent_server_message::Message::ConversationCheckpointUpdate(state)) => {
                checkpoints.push(state);
            }
            _ => {}
        }
    }
    handle.disconnect().await;
    (checkpoints, set_blobs)
}

fn settled_state(states: &[pb::ConversationStateStructure]) -> pb::ConversationStateStructure {
    states
        .iter()
        .rev()
        .find(|state| !state.turns.is_empty() && state.pending_tool_calls.is_empty())
        .expect("completed turn must publish a settled checkpoint")
        .clone()
}

async fn root_bytes(store: &Store, state: &pb::ConversationStateStructure) -> Vec<Vec<u8>> {
    let mut roots = Vec::new();
    for raw in &state.root_prompt_messages_json {
        let id = BlobId::from_bytes(raw).unwrap();
        roots.push(
            store
                .get_blob(&id)
                .await
                .unwrap()
                .expect("checkpoint root Blob must be persisted"),
        );
    }
    roots
}

/// The client matches `<user_query>\n{first 200 UTF-16 units}` with the JSON
/// string escaping of `JSON.stringify` (no surrounding quotes).
fn client_query_needle(query: &str) -> Vec<u8> {
    let prefix: String = query.chars().take(200).collect();
    let quoted = serde_json::to_string(&format!("<user_query>\n{prefix}")).unwrap();
    quoted.as_bytes()[1..quoted.len() - 1].to_vec()
}

#[tokio::test]
async fn root_checkpoints_start_with_role_and_match_client_edit_truncation() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push(text_reply("first reply"));
    let registry = registry(store.clone(), provider);
    let query = "请检查编辑重发 \"引号\" 和英文 path/to/file";

    let (checkpoints, _) = run_turn(
        &registry,
        "first-request",
        user_request("root-encoding", "first-request", None, query, "user-1"),
    )
    .await;
    let state = settled_state(&checkpoints);
    let roots = root_bytes(&store, &state).await;
    assert!(roots.len() >= 2, "expected system and user roots");
    for (index, root) in roots.iter().enumerate() {
        assert!(
            root.starts_with(b"{\"role\":\""),
            "root {index} must start with the role key: {}",
            String::from_utf8_lossy(root)
        );
    }
    assert!(roots[0].starts_with(b"{\"role\":\"system\""));
    let needle = client_query_needle(query);
    assert!(
        roots.iter().any(|root| {
            root.starts_with(b"{\"role\":\"user\"")
                && root.windows(needle.len()).any(|window| window == needle)
        }),
        "client history-edit matcher must find the user root"
    );
    assert!(
        roots
            .iter()
            .any(|root| root.starts_with(b"{\"role\":\"assistant\"")),
        "the settled reply must be an assistant root"
    );
}

#[tokio::test]
async fn legacy_root_blobs_are_reencoded_on_the_next_run() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push(text_reply("first reply"));
    let registry = registry(store.clone(), provider.clone());
    let query = "旧会话中的第一条消息";

    let (checkpoints, _) = run_turn(
        &registry,
        "first-request",
        user_request("legacy-roots", "first-request", None, query, "user-1"),
    )
    .await;
    let state = settled_state(&checkpoints);

    // Re-serialize every root Blob the way the pre-fix engine did: through a
    // sorted `serde_json::Value` map, which puts `content` before `role`.
    let mut legacy = state.clone();
    let mut legacy_ids = Vec::new();
    for raw in &state.root_prompt_messages_json {
        let id = BlobId::from_bytes(raw).unwrap();
        let data = store.get_blob(&id).await.unwrap().unwrap();
        let value: serde_json::Value = serde_json::from_slice(&data).unwrap();
        let legacy_bytes = serde_json::to_vec(&value).unwrap();
        assert!(
            !legacy_bytes.starts_with(b"{\"role\":\""),
            "legacy Blob must not start with the role key"
        );
        let legacy_id = store.put_blob(&legacy_bytes, &[]).await.unwrap();
        legacy_ids.push(legacy_id.as_bytes().to_vec());
    }
    legacy.root_prompt_messages_json = legacy_ids.clone();

    provider.push(text_reply("second reply"));
    let (checkpoints, set_blobs) = run_turn(
        &registry,
        "second-request",
        user_request(
            "legacy-roots",
            "second-request",
            Some(legacy),
            "第二条消息",
            "user-2",
        ),
    )
    .await;
    let migrated = settled_state(&checkpoints);
    assert!(
        migrated.root_prompt_messages_json.len() >= legacy_ids.len(),
        "stable history must not shrink"
    );
    for (index, legacy_id) in legacy_ids.iter().enumerate() {
        assert_ne!(
            &migrated.root_prompt_messages_json[index], legacy_id,
            "legacy root {index} must be re-encoded, not reused"
        );
    }
    let roots = root_bytes(&store, &migrated).await;
    for (index, root) in roots.iter().enumerate() {
        assert!(
            root.starts_with(b"{\"role\":\""),
            "migrated root {index} must start with the role key: {}",
            String::from_utf8_lossy(root)
        );
    }
    let needle = client_query_needle(query);
    assert!(
        roots.iter().any(|root| {
            root.starts_with(b"{\"role\":\"user\"")
                && root.windows(needle.len()).any(|window| window == needle)
        }),
        "migrated history must keep the earlier user query"
    );
    for raw in &migrated.root_prompt_messages_json {
        assert!(
            set_blobs.contains(raw),
            "the client must receive every migrated root Blob via SetBlobArgs"
        );
    }
    for legacy_id in &legacy_ids {
        let id = BlobId::from_bytes(legacy_id).unwrap();
        assert!(store.get_blob(&id).await.unwrap().is_some());
    }
}
