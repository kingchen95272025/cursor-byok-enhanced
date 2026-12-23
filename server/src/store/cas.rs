//! Enforces Conversation ownership during concurrent writes.
use base64::{engine::general_purpose::STANDARD, Engine};
use sha2::{Digest, Sha256};
use sqlx::{Row, Sqlite, Transaction};

use crate::{Error, Result};

use super::{now_ms, Store};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct BlobId([u8; 32]);

impl BlobId {
    pub fn digest(data: &[u8]) -> Self {
        Self(Sha256::digest(data).into())
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let value: [u8; 32] = bytes.try_into().map_err(|_| {
            Error::Protocol(format!("BlobID must be 32 bytes, got {}", bytes.len()))
        })?;
        Ok(Self(value))
    }

    pub fn from_base64(value: &str) -> Result<Self> {
        let decoded = STANDARD
            .decode(value)
            .map_err(|error| Error::Protocol(format!("invalid BlobID base64: {error}")))?;
        Self::from_bytes(&decoded)
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
    pub fn to_base64(&self) -> String {
        STANDARD.encode(self.0)
    }
}

#[derive(Clone, Debug)]
pub struct BlobEdge {
    pub child: BlobId,
    pub field_name: String,
}

impl Store {
    pub async fn put_blob(&self, data: &[u8], edges: &[BlobEdge]) -> Result<BlobId> {
        let _write = self.writes.lock().await;
        let blob_id = BlobId::digest(data);
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let (present, missing) = Self::partition_present_edges(&mut tx, edges).await?;
        Self::put_blob_tx(&mut tx, &blob_id, data, &present).await?;
        tx.commit().await?;
        Self::log_skipped_edges(&blob_id, &missing);
        Ok(blob_id)
    }

    /// Splits edges into those whose child Blob is in the local store and
    /// those that are not. A Turn/Root resumed from the client can reference
    /// Blobs that only exist in the client's `agentKv` store; inserting an
    /// edge to a missing child violates the `blob_edges` foreign keys and
    /// would fail the whole checkpoint publish. Edges are local cleanup
    /// bookkeeping, so missing children are skipped instead.
    async fn partition_present_edges(
        tx: &mut Transaction<'_, Sqlite>,
        edges: &[BlobEdge],
    ) -> Result<(Vec<BlobEdge>, Vec<BlobEdge>)> {
        let mut present = Vec::with_capacity(edges.len());
        let mut missing = Vec::new();
        for edge in edges {
            let exists: Option<i64> = sqlx::query_scalar("SELECT 1 FROM blobs WHERE blob_id = ?")
                .bind(edge.child.as_bytes().as_slice())
                .fetch_optional(&mut **tx)
                .await?;
            if exists.is_some() {
                present.push(edge.clone());
            } else {
                missing.push(edge.clone());
            }
        }
        Ok((present, missing))
    }

    fn log_skipped_edges(parent: &BlobId, missing: &[BlobEdge]) {
        if missing.is_empty() {
            return;
        }
        for edge in missing {
            tracing::debug!(
                parent_blob_id = %parent.to_base64(),
                child_blob_id = %edge.child.to_base64(),
                field_name = %edge.field_name,
                "skipping Blob edge: child Blob is not in the local store"
            );
        }
        let fields = missing
            .iter()
            .map(|edge| edge.field_name.as_str())
            .take(4)
            .collect::<Vec<_>>();
        tracing::warn!(
            parent_blob_id = %parent.to_base64(),
            skipped_edges = missing.len(),
            first_child_blob_id = %missing[0].child.to_base64(),
            fields = ?fields,
            "Blob edges reference Blobs missing from the local store; skipped"
        );
    }

    pub(crate) async fn put_blob_tx(
        tx: &mut Transaction<'_, Sqlite>,
        blob_id: &BlobId,
        data: &[u8],
        edges: &[BlobEdge],
    ) -> Result<()> {
        sqlx::query("INSERT OR IGNORE INTO blobs(blob_id, data, created_at_ms) VALUES (?, ?, ?)")
            .bind(blob_id.as_bytes().as_slice())
            .bind(data)
            .bind(now_ms())
            .execute(&mut **tx)
            .await
            .map_err(|error| {
                Error::Store(format!(
                    "insert into blobs(blob_id={}): {error}",
                    blob_id.to_base64()
                ))
            })?;
        for edge in edges {
            sqlx::query(
                "INSERT OR IGNORE INTO blob_edges(parent_blob_id, child_blob_id, field_name) VALUES (?, ?, ?)",
            )
            .bind(blob_id.as_bytes().as_slice())
            .bind(edge.child.as_bytes().as_slice())
            .bind(&edge.field_name)
            .execute(&mut **tx)
            .await
            .map_err(|error| {
                Error::Store(format!(
                    "insert into blob_edges(parent_blob_id={}, child_blob_id={}, field_name={}): {error}",
                    blob_id.to_base64(),
                    edge.child.to_base64(),
                    edge.field_name
                ))
            })?;
        }
        Ok(())
    }

    pub async fn get_blob(&self, blob_id: &BlobId) -> Result<Option<Vec<u8>>> {
        Ok(sqlx::query("SELECT data FROM blobs WHERE blob_id = ?")
            .bind(blob_id.as_bytes().as_slice())
            .fetch_optional(&self.pool)
            .await?
            .map(|row| row.get(0)))
    }

    pub async fn blob_closure(&self, roots: &[BlobId]) -> Result<Vec<BlobId>> {
        let mut seen = std::collections::HashSet::new();
        let mut stack = roots.to_vec();
        while let Some(id) = stack.pop() {
            if !seen.insert(id.clone()) {
                continue;
            }
            let rows = sqlx::query("SELECT child_blob_id FROM blob_edges WHERE parent_blob_id = ?")
                .bind(id.as_bytes().as_slice())
                .fetch_all(&self.pool)
                .await?;
            for row in rows {
                stack.push(BlobId::from_bytes(row.get::<Vec<u8>, _>(0).as_slice())?);
            }
        }
        let mut closure: Vec<_> = seen.into_iter().collect();
        closure.sort_by(|left, right| left.as_bytes().cmp(right.as_bytes()));
        Ok(closure)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn put_blob_skips_edges_to_missing_children() {
        let store = Store::connect_lite().await.unwrap();
        let present = store.put_blob(b"present-child", &[]).await.unwrap();
        let missing = BlobId::digest(b"missing-child");
        let parent = store
            .put_blob(
                b"parent",
                &[
                    BlobEdge {
                        child: missing.clone(),
                        field_name: "conversation_state.turns[0]".into(),
                    },
                    BlobEdge {
                        child: present.clone(),
                        field_name: "conversation_state.root_prompt_messages_json[0]".into(),
                    },
                ],
            )
            .await
            .unwrap();
        assert_eq!(parent, BlobId::digest(b"parent"));
        assert!(store.get_blob(&missing).await.unwrap().is_none());
        let edges: Vec<(Vec<u8>, String)> = sqlx::query_as(
            "SELECT child_blob_id, field_name FROM blob_edges WHERE parent_blob_id = ?",
        )
        .bind(parent.as_bytes().as_slice())
        .fetch_all(store.pool())
        .await
        .unwrap();
        assert_eq!(edges.len(), 1);
        assert_eq!(edges[0].0, present.as_bytes().to_vec());
        assert_eq!(
            edges[0].1,
            "conversation_state.root_prompt_messages_json[0]"
        );
        let closure = store
            .blob_closure(std::slice::from_ref(&parent))
            .await
            .unwrap();
        assert!(closure.contains(&parent));
        assert!(closure.contains(&present));
        assert!(!closure.contains(&missing));
    }

    #[tokio::test]
    async fn put_blob_tx_reports_table_and_reference_for_foreign_key_failure() {
        let store = Store::connect_lite().await.unwrap();
        let blob_id = BlobId::digest(b"parent");
        let missing = BlobId::digest(b"missing-child");
        let mut tx = store.pool().begin_with("BEGIN IMMEDIATE").await.unwrap();
        let error = Store::put_blob_tx(
            &mut tx,
            &blob_id,
            b"parent",
            &[BlobEdge {
                child: missing,
                field_name: "conversation_state.turns[0]".into(),
            }],
        )
        .await
        .unwrap_err();
        let message = error.to_string();
        assert!(message.contains("blob_edges"), "{message}");
        assert!(message.contains("parent_blob_id="), "{message}");
        assert!(message.contains("child_blob_id="), "{message}");
        assert!(
            message.contains("field_name=conversation_state.turns[0]"),
            "{message}"
        );
    }
}
