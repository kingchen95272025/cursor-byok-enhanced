//! Maintains stable append-only Cursor root messages.
use crate::{cursor::checkpoint::messages, model::CanonicalMessage, store::BlobId, Error, Result};

use super::CheckpointBuilder;

#[derive(Clone)]
pub(super) struct RootFrontier {
    pub(super) ids: Vec<BlobId>,
    pub(super) generated: Vec<Vec<u8>>,
    pub(super) base_count: usize,
}

impl CheckpointBuilder {
    pub(super) async fn project_roots(
        &mut self,
        messages: &[CanonicalMessage],
    ) -> Result<Vec<BlobId>> {
        let wire_messages = messages::stable_messages(&self.instructions, messages, &self.model)?;
        self.ensure_roots()?;
        let (base_count, previous_ids, generated) = {
            let roots = self.roots.as_ref().ok_or_else(|| {
                Error::Protocol("Cursor root frontier was not initialized".into())
            })?;
            (roots.base_count, roots.ids.clone(), roots.generated.clone())
        };
        if wire_messages.len() < previous_ids.len() {
            return Err(Error::Protocol(format!(
                "Cursor stable history shrank from {} to {} roots",
                previous_ids.len(),
                wire_messages.len()
            )));
        }
        for (index, expected) in generated.iter().enumerate() {
            let wire_index = base_count + index;
            if wire_messages.get(wire_index) != Some(expected) {
                return Err(Error::Protocol(format!(
                    "Cursor stable root changed at index {wire_index}"
                )));
            }
        }
        let mut ids = Vec::with_capacity(wire_messages.len());
        let mut appended = Vec::new();
        for (index, message) in wire_messages.iter().enumerate() {
            match previous_ids.get(index) {
                // Reuse the existing Blob only when the serialized bytes still
                // match its digest. A mismatch is a changed system prompt or a
                // legacy root encoded with a different JSON key order (the
                // Cursor client matches root messages by their `{"role":...`
                // byte prefix); re-persisting upgrades the checkpoint to the
                // current official encoding so editing old turns works.
                Some(existing) if *existing == BlobId::digest(message) => {
                    ids.push(existing.clone());
                }
                Some(_) => {
                    ids.push(self.sync.persist(message, &[]).await?);
                }
                None => {
                    ids.push(self.sync.persist(message, &[]).await?);
                    appended.push(message.clone());
                }
            }
        }
        let roots = self
            .roots
            .as_mut()
            .ok_or_else(|| Error::Protocol("Cursor root frontier was not initialized".into()))?;
        roots.ids = ids.clone();
        roots.generated.extend(appended);
        Ok(ids)
    }

    fn ensure_roots(&mut self) -> Result<()> {
        if self.roots.is_some() {
            return Ok(());
        }
        let ids = self
            .base
            .root_prompt_messages_json
            .iter()
            .map(|id| BlobId::from_bytes(id))
            .collect::<Result<Vec<_>>>()?;
        self.roots = Some(RootFrontier {
            base_count: ids.len(),
            ids,
            generated: Vec::new(),
        });
        Ok(())
    }

    pub(super) async fn replace_roots(
        &mut self,
        messages: &[CanonicalMessage],
    ) -> Result<Vec<BlobId>> {
        let wire_messages = messages::stable_messages(&self.instructions, messages, &self.model)?;
        self.ensure_roots()?;
        let previous_system = self
            .roots
            .as_ref()
            .and_then(|roots| roots.ids.first())
            .cloned();
        let mut ids = Vec::with_capacity(wire_messages.len());
        for (index, message) in wire_messages.iter().enumerate() {
            if index == 0
                && previous_system
                    .as_ref()
                    .is_some_and(|id| *id == BlobId::digest(message))
            {
                ids.push(previous_system.clone().expect("checked system root"));
            } else {
                ids.push(self.sync.persist(message, &[]).await?);
            }
        }
        self.roots = Some(RootFrontier {
            base_count: ids.len(),
            ids: ids.clone(),
            generated: Vec::new(),
        });
        Ok(ids)
    }
}
