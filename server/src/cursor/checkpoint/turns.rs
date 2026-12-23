//! Projects buffered steps into Cursor Conversation turns.
use prost::Message;

use crate::{
    cursor::{checkpoint::PendingSteps, protocol::proto::agent::v1 as pb},
    store::{BlobEdge, BlobId},
    Error, Result,
};

use super::CheckpointBuilder;

#[derive(Clone)]
pub(super) struct TurnFrontier {
    pub(super) preceding: Vec<BlobId>,
    pub(super) current_id: Option<BlobId>,
    pub(super) current: pb::AgentConversationTurnStructure,
}

/// Blobs the Step references by ID. Read-tool images are stored as separate
/// Blobs, so without a parent edge trace cleanup could prune an image that a
/// settled Turn still renders.
fn step_blob_edges(step: &pb::ConversationStep) -> Vec<BlobEdge> {
    let Some(pb::conversation_step::Message::ToolCall(call)) = step.message.as_ref() else {
        return Vec::new();
    };
    let Some(pb::tool_call::Tool::ReadToolCall(read)) = call.tool.as_ref() else {
        return Vec::new();
    };
    let Some(pb::read_tool_result::Result::Success(success)) = read
        .result
        .as_ref()
        .and_then(|result| result.result.as_ref())
    else {
        return Vec::new();
    };
    let Some(pb::read_tool_success::Output::DataBlobId(raw_id)) = success.output.as_ref() else {
        return Vec::new();
    };
    let Ok(child) = BlobId::from_bytes(raw_id) else {
        return Vec::new();
    };
    vec![BlobEdge {
        child,
        field_name: "read_tool_result.success.data_blob_id".into(),
    }]
}

impl CheckpointBuilder {
    pub(super) async fn project_turns(
        &mut self,
        mode: i32,
        presentation: &PendingSteps,
    ) -> Result<Vec<BlobId>> {
        self.ensure_turn(mode).await?;
        let Some(turn) = self.turn.as_mut() else {
            return self
                .base
                .turns
                .iter()
                .map(|id| BlobId::from_bytes(id))
                .collect();
        };
        let changed = !presentation.steps.is_empty();
        for step in &presentation.steps {
            let mut encoded = Vec::new();
            step.encode(&mut encoded)?;
            let id = self.sync.persist(&encoded, &step_blob_edges(step)).await?;
            turn.current.steps.push(id.as_bytes().to_vec());
        }
        if changed || turn.current_id.is_none() {
            let wrapper = pb::ConversationTurnStructure {
                turn: Some(
                    pb::conversation_turn_structure::Turn::AgentConversationTurn(
                        turn.current.clone(),
                    ),
                ),
            };
            let mut encoded = Vec::new();
            wrapper.encode(&mut encoded)?;
            let mut edges = Vec::with_capacity(turn.current.steps.len() + 1);
            edges.push(BlobEdge {
                child: BlobId::from_bytes(&turn.current.user_message)?,
                field_name: "agent_conversation_turn.user_message".into(),
            });
            for (index, raw_id) in turn.current.steps.iter().enumerate() {
                edges.push(BlobEdge {
                    child: BlobId::from_bytes(raw_id)?,
                    field_name: format!("agent_conversation_turn.steps[{index}]"),
                });
            }
            turn.current_id = Some(self.sync.persist(&encoded, &edges).await?);
        }
        let mut ids = turn.preceding.clone();
        ids.push(
            turn.current_id
                .clone()
                .ok_or_else(|| Error::Protocol("Cursor current Turn has no BlobID".into()))?,
        );
        Ok(ids)
    }

    async fn ensure_turn(&mut self, mode: i32) -> Result<()> {
        if self.turns_initialized {
            return Ok(());
        }
        self.turns_initialized = true;
        let base_ids = self
            .base
            .turns
            .iter()
            .map(|id| BlobId::from_bytes(id))
            .collect::<Result<Vec<_>>>()?;
        if let Some(mut user) = self.turn_user.clone() {
            user.mode = mode;
            self.anchor_user_message_state(&mut user).await?;
            let mut encoded = Vec::new();
            user.encode(&mut encoded)?;
            let user_id = self
                .sync
                .persist(&encoded, &user_state_edges(&user))
                .await?;
            self.turn = Some(TurnFrontier {
                preceding: base_ids,
                current_id: None,
                current: pb::AgentConversationTurnStructure {
                    user_message: user_id.as_bytes().to_vec(),
                    steps: Vec::new(),
                    request_id: Some(self.sync.request_id().into()),
                    encrypted_model: None,
                    dynamic_tool_count: None,
                    send_message_step_indices: Vec::new(),
                },
            });
            return Ok(());
        }
        let Some((current_id, preceding)) = base_ids.split_last() else {
            return Ok(());
        };
        let data = self.sync.get(current_id).await?.ok_or_else(|| {
            Error::Protocol(format!(
                "missing current Turn Blob {}",
                current_id.to_base64()
            ))
        })?;
        let wrapper = pb::ConversationTurnStructure::decode(data.as_slice())?;
        let Some(pb::conversation_turn_structure::Turn::AgentConversationTurn(current)) =
            wrapper.turn
        else {
            return Err(Error::Protocol(
                "current Cursor Turn is not an agent conversation turn".into(),
            ));
        };
        self.warn_missing_state_anchor(&current).await;
        self.turn = Some(TurnFrontier {
            preceding: preceding.to_vec(),
            current_id: Some(current_id.clone()),
            current,
        });
        Ok(())
    }

    /// Cursor clients truncate history for an edited message by reading the
    /// pre-turn conversation state recorded on the edited turn's `UserMessage`
    /// (`conversation_state_blob_id`, proto field 10). The official daemon
    /// stamps it for its local loop; BYOK runs never pass through that code,
    /// so anchor each new turn here to the state it started from. Older
    /// clients (e.g. 3.35.x) only have a fallback that matches the user query
    /// against `rootPromptMessagesJson`, whose entries are 32-byte Blob
    /// references rather than JSON, and reject every edit with
    /// `turn N is not in the model prompt`.
    async fn anchor_user_message_state(&self, user: &mut pb::UserMessage) -> Result<()> {
        if !user.conversation_state_blob_id.is_empty() {
            return Ok(());
        }
        let mut encoded = Vec::new();
        self.base.encode(&mut encoded)?;
        let state_id = self
            .sync
            .persist(&encoded, &state_blob_edges(&self.base))
            .await?;
        user.conversation_state_blob_id = state_id.as_bytes().to_vec();
        Ok(())
    }

    /// Diagnoses reused turns (resume / continuation) whose `UserMessage`
    /// predates the state anchor: editing those messages on older Cursor
    /// clients still falls back to the root-message text matcher and fails.
    async fn warn_missing_state_anchor(&self, current: &pb::AgentConversationTurnStructure) {
        let Ok(user_id) = BlobId::from_bytes(&current.user_message) else {
            return;
        };
        let Ok(Some(bytes)) = self.store.get_blob(&user_id).await else {
            return;
        };
        if let Ok(user) = pb::UserMessage::decode(bytes.as_slice()) {
            if user.conversation_state_blob_id.is_empty() {
                tracing::warn!(
                    request_id = self.sync.request_id(),
                    user_message_id = %user.message_id,
                    "Cursor turn UserMessage has no conversation_state_blob_id; editing this message on older Cursor clients will fail"
                );
            }
        }
    }
}

/// Blobs the anchored state references, so cleanup keeps the history the
/// client reads from the anchor. Resumed history Blobs may exist only in the
/// client's `agentKv` store; `Store::put_blob` skips edges to children missing
/// from the local store instead of failing the checkpoint publish.
fn state_blob_edges(state: &pb::ConversationStateStructure) -> Vec<BlobEdge> {
    let mut edges = Vec::new();
    for (index, raw) in state.turns.iter().enumerate() {
        if let Ok(child) = BlobId::from_bytes(raw) {
            edges.push(BlobEdge {
                child,
                field_name: format!("conversation_state.turns[{index}]"),
            });
        }
    }
    for (index, raw) in state.root_prompt_messages_json.iter().enumerate() {
        if let Ok(child) = BlobId::from_bytes(raw) {
            edges.push(BlobEdge {
                child,
                field_name: format!("conversation_state.root_prompt_messages_json[{index}]"),
            });
        }
    }
    edges
}

fn user_state_edges(user: &pb::UserMessage) -> Vec<BlobEdge> {
    BlobId::from_bytes(&user.conversation_state_blob_id)
        .map(|child| {
            vec![BlobEdge {
                child,
                field_name: "conversation_state_blob_id".into(),
            }]
        })
        .unwrap_or_default()
}
