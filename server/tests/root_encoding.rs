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

async fn turn_user_message(
    store: &Store,
    state: &pb::ConversationStateStructure,
    turn_index: usize,
) -> pb::UserMessage {
    let raw_turn = state.turns.get(turn_index).expect("turn must exist");
    let turn_id = BlobId::from_bytes(raw_turn).unwrap();
    let turn_bytes = store
        .get_blob(&turn_id)
        .await
        .unwrap()
        .expect("turn Blob must be persisted");
    let wrapper = pb::ConversationTurnStructure::decode(turn_bytes.as_slice()).unwrap();
    let Some(pb::conversation_turn_structure::Turn::AgentConversationTurn(turn)) = wrapper.turn
    else {
        panic!("expected an agent conversation turn");
    };
    let user_id = BlobId::from_bytes(&turn.user_message).unwrap();
    let user_bytes = store
        .get_blob(&user_id)
        .await
        .unwrap()
        .expect("UserMessage Blob must be persisted");
    pb::UserMessage::decode(user_bytes.as_slice()).unwrap()
}

async fn anchored_state(store: &Store, user: &pb::UserMessage) -> pb::ConversationStateStructure {
    assert!(
        !user.conversation_state_blob_id.is_empty(),
        "UserMessage must carry conversation_state_blob_id"
    );
    let id = BlobId::from_bytes(&user.conversation_state_blob_id).unwrap();
    let bytes = store
        .get_blob(&id)
        .await
        .unwrap()
        .expect("anchored ConversationStateStructure Blob must be persisted");
    pb::ConversationStateStructure::decode(bytes.as_slice()).unwrap()
}

/// Cursor's history-edit fast path (`conversation_state_blob_id` on the edited
/// turn's UserMessage) needs the pre-turn state whose `turns` equal the turns
/// before the edited one. The BYOK engine must anchor every new turn because
/// the official daemon only stamps its own local loop. Older clients (3.35.x)
/// have no Blob-reference fallback for `rootPromptMessagesJson`.
#[tokio::test]
async fn user_message_anchors_pre_turn_state_for_history_edit_fast_path() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push(text_reply("first reply"));
    let registry = registry(store.clone(), provider.clone());

    let (checkpoints, set_blobs) = run_turn(
        &registry,
        "anchor-request-1",
        user_request("state-anchor", "anchor-request-1", None, "第一轮", "user-1"),
    )
    .await;
    let first = settled_state(&checkpoints);
    assert_eq!(first.turns.len(), 1);

    let first_user = turn_user_message(&store, &first, 0).await;
    assert!(
        set_blobs.contains(&first_user.conversation_state_blob_id),
        "the anchor state Blob must reach the client via SetBlobArgs"
    );
    let first_anchor = anchored_state(&store, &first_user).await;
    assert!(
        first_anchor.turns.is_empty(),
        "the first turn anchors the empty pre-turn state"
    );
    // Editing turn 0 (r = 0): `turns.slice(0, 0)` must equal the anchor turns.
    assert_eq!(first_anchor.turns.as_slice(), &first.turns[..0]);

    provider.push(text_reply("second reply"));
    let (checkpoints, set_blobs) = run_turn(
        &registry,
        "anchor-request-2",
        user_request(
            "state-anchor",
            "anchor-request-2",
            Some(first.clone()),
            "第二轮",
            "user-2",
        ),
    )
    .await;
    let second = settled_state(&checkpoints);
    assert_eq!(second.turns.len(), 2);

    let second_user = turn_user_message(&store, &second, 1).await;
    assert!(
        set_blobs.contains(&second_user.conversation_state_blob_id),
        "the anchor state Blob must reach the client via SetBlobArgs"
    );
    let second_anchor = anchored_state(&store, &second_user).await;
    // Client fast path when editing turn 1 (r = 1):
    //   anchor.turns == state.turns.slice(0, 1)
    assert_eq!(second_anchor.turns.as_slice(), &second.turns[..1]);
    assert_eq!(
        second_anchor.root_prompt_messages_json, first.root_prompt_messages_json,
        "the anchor restores the pre-turn roots used as baseHistory"
    );
}

/// Resuming a history conversation whose Turn Blobs only live in the Cursor
/// client must still publish checkpoints. The state anchor references every
/// history Turn id; Blob edges for children the bridge store lacks used to
/// fail the publish with SQLite 787 FOREIGN KEY constraint failed (issue #61).
#[tokio::test]
async fn history_resume_with_missing_local_turn_blob_publishes_checkpoint() {
    let (_directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    provider.push(text_reply("first reply"));
    let registry = registry(store.clone(), provider.clone());

    let (checkpoints, _) = run_turn(
        &registry,
        "history-1",
        user_request(
            "history-missing-blob",
            "history-1",
            None,
            "第一轮",
            "user-1",
        ),
    )
    .await;
    let first = settled_state(&checkpoints);
    assert_eq!(first.turns.len(), 1);

    // The Cursor client still has this Turn Blob in `agentKv:blob:*`, but the
    // bridge database does not (for example a conversation created before
    // takeover, or one whose history Blobs were never hydrated locally).
    let turn_id = BlobId::from_bytes(&first.turns[0]).unwrap();
    sqlx::query("DELETE FROM blob_edges WHERE parent_blob_id = ? OR child_blob_id = ?")
        .bind(turn_id.as_bytes().as_slice())
        .bind(turn_id.as_bytes().as_slice())
        .execute(store.pool())
        .await
        .unwrap();
    sqlx::query("DELETE FROM blobs WHERE blob_id = ?")
        .bind(turn_id.as_bytes().as_slice())
        .execute(store.pool())
        .await
        .unwrap();
    assert!(store.get_blob(&turn_id).await.unwrap().is_none());

    provider.push(text_reply("second reply"));
    let (checkpoints, set_blobs) = run_turn(
        &registry,
        "history-2",
        user_request(
            "history-missing-blob",
            "history-2",
            Some(first.clone()),
            "第二轮",
            "user-2",
        ),
    )
    .await;
    let second = settled_state(&checkpoints);
    assert_eq!(second.turns.len(), 2);
    assert_eq!(
        second.turns[0], first.turns[0],
        "the history Turn id must be carried through unchanged"
    );
    let second_user = turn_user_message(&store, &second, 1).await;
    assert!(
        set_blobs.contains(&second_user.conversation_state_blob_id),
        "the anchor state Blob must reach the client via SetBlobArgs"
    );
    let second_anchor = anchored_state(&store, &second_user).await;
    assert_eq!(second_anchor.turns.as_slice(), &second.turns[..1]);
}
