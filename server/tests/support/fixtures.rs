//! Provides isolated stores and canonical message fixtures for tests.
#![allow(dead_code)]

use cursor_server::{
    model::{CanonicalMessage, Origin, Role},
    store::Store,
};

pub async fn temp_store() -> (tempfile::TempDir, Store) {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", directory.path().join("test.db").display());
    let store = Store::connect(&url).await.unwrap();
    (directory, store)
}

pub fn user(id: &str, text: &str) -> CanonicalMessage {
    CanonicalMessage::text(id, Role::User, Origin::User, text)
}

/// Shared history-integrity check (issue #62 B7): database-level foreign keys,
/// SQLite's own quick check and dangling blob references must all be clean.
pub async fn assert_database_integrity(store: &Store) {
    let violations: Vec<(String, Option<i64>, String, i64)> =
        sqlx::query_as("PRAGMA foreign_key_check")
            .fetch_all(store.pool())
            .await
            .unwrap();
    assert!(
        violations.is_empty(),
        "foreign key violations: {violations:?}"
    );
    let check: String = sqlx::query_scalar("PRAGMA quick_check")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(check, "ok", "quick_check failed: {check}");
    let dangling: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM blob_edges e
         LEFT JOIN blobs p ON p.blob_id = e.parent_blob_id
         LEFT JOIN blobs c ON c.blob_id = e.child_blob_id
         WHERE p.blob_id IS NULL OR c.blob_id IS NULL",
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(dangling, 0, "dangling blob_edges rows: {dangling}");
}
