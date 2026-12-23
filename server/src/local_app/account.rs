//! Integrates local Cursor account state.
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::{Connection, Row, SqliteConnection};

use crate::{Error, Result};

const EMAIL: &str = "cursor@ai.com";
const SIGN_UP_TYPE: &str = "Google";
const SUBJECT: &str = "cursor-local-user";
const MEMBERSHIP_TYPE: &str = "ultra";
const SUBSCRIPTION_STATUS: &str = "active";
/// Workbench reads this cached Statsig bootstrap synchronously during startup
/// (`_initFromCachedBootstrap`), before extensions activate. Seeding it with
/// the local bootstrap keeps gates such as `local_computer_use` available on
/// the very first launch instead of only after a second restart.
const STATSIG_BOOTSTRAP_KEY: &str = "workbench.experiments.statsigBootstrap";
/// Legacy plaintext token slot. Cursor occasionally writes a real account back
/// into `cursorAuth/accessToken` from this value, so switching to the virtual
/// account must overwrite it too (and the backup keeps the real one).
const CURSOR_ACCESS_TOKEN_KEY: &str = "cursor.accessToken";
const AUTH_ACCESS_TOKEN_KEY: &str = "cursorAuth/accessToken";
const AUTH_EMAIL_KEY: &str = "cursorAuth/cachedEmail";
const AUTH_SCOPED_PROFILE_KEY: &str = "cursorAuth/cachedScopedProfile";
const ACCOUNT_BACKUP_FILE: &str = "account-backup.json";

pub async fn inject_if_missing() -> Result<()> {
    inject_if_missing_at(&state_db_path()?).await
}

fn state_db_path() -> Result<PathBuf> {
    let home = dirs::home_dir()
        .ok_or_else(|| Error::Config("cannot resolve user home directory".into()))?;
    match std::env::consts::OS {
        "macos" => {
            Ok(home.join("Library/Application Support/Cursor/User/globalStorage/state.vscdb"))
        }
        "windows" => Ok(std::env::var_os("APPDATA")
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join("AppData/Roaming"))
            .join("Cursor/User/globalStorage/state.vscdb")),
        "linux" => Ok(std::env::var_os("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join(".config"))
            .join("Cursor/User/globalStorage/state.vscdb")),
        platform => Err(Error::Config(format!(
            "Cursor account injection is unsupported on {platform}"
        ))),
    }
}

fn backup_path() -> Result<PathBuf> {
    Ok(crate::config::managed_data_dir()?.join(ACCOUNT_BACKUP_FILE))
}

/// The account fields written for the virtual account. `cursor.accessToken`
/// is included so a leftover real plaintext token cannot restore the real
/// account on the next launch.
fn virtual_account_values(token: &str) -> [(&'static str, &str); 8] {
    [
        (AUTH_ACCESS_TOKEN_KEY, token),
        ("cursorAuth/refreshToken", token),
        (AUTH_EMAIL_KEY, EMAIL),
        ("cursorAuth/cachedSignUpType", SIGN_UP_TYPE),
        ("cursorAuth/stripeMembershipAuthId", SUBJECT),
        ("cursorAuth/stripeMembershipType", MEMBERSHIP_TYPE),
        ("cursorAuth/stripeSubscriptionStatus", SUBSCRIPTION_STATUS),
        (CURSOR_ACCESS_TOKEN_KEY, token),
    ]
}

async fn ensure_item_table(connection: &mut SqliteConnection) -> Result<()> {
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS ItemTable (key TEXT UNIQUE ON CONFLICT REPLACE, value BLOB)",
    )
    .execute(connection)
    .await?;
    Ok(())
}

async fn connect_state_db(path: &Path) -> Result<SqliteConnection> {
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    let options = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true);
    let mut connection = SqliteConnection::connect_with(&options).await?;
    ensure_item_table(&mut connection).await?;
    Ok(connection)
}

async fn read_entry(connection: &mut SqliteConnection, key: &str) -> Result<Option<String>> {
    let row = sqlx::query("SELECT CAST(value AS TEXT) AS value FROM ItemTable WHERE key = ?")
        .bind(key)
        .fetch_optional(&mut *connection)
        .await?;
    Ok(row.and_then(|row| row.try_get::<String, _>("value").ok()))
}

/// Every key that belongs to the account snapshot: the `cursorAuth/` group plus
/// the legacy plaintext token and the cached Statsig bootstrap.
async fn account_keys(connection: &mut SqliteConnection) -> Result<Vec<String>> {
    let rows =
        sqlx::query("SELECT key FROM ItemTable WHERE key LIKE 'cursorAuth/%' OR key IN (?, ?)")
            .bind(CURSOR_ACCESS_TOKEN_KEY)
            .bind(STATSIG_BOOTSTRAP_KEY)
            .fetch_all(&mut *connection)
            .await?;
    Ok(rows
        .into_iter()
        .filter_map(|row| row.try_get::<String, _>("key").ok())
        .collect())
}

async fn write_entry(connection: &mut SqliteConnection, key: &str, value: &str) -> Result<()> {
    sqlx::query("INSERT OR REPLACE INTO ItemTable(key, value) VALUES(?, ?)")
        .bind(key)
        .bind(value)
        .execute(connection)
        .await?;
    Ok(())
}

async fn delete_entry(connection: &mut SqliteConnection, key: &str) -> Result<()> {
    sqlx::query("DELETE FROM ItemTable WHERE key = ?")
        .bind(key)
        .execute(connection)
        .await?;
    Ok(())
}

async fn write_virtual_account(connection: &mut SqliteConnection, token: &str) -> Result<()> {
    let statsig = serde_json::to_string(&crate::cursor::services::analytics::local_config()?)?;
    for (key, value) in virtual_account_values(token) {
        write_entry(connection, key, value).await?;
    }
    write_entry(connection, STATSIG_BOOTSTRAP_KEY, &statsig).await?;
    Ok(())
}

async fn inject_if_missing_at(path: &Path) -> Result<()> {
    let mut connection = connect_state_db(path).await?;

    let token = local_token()?;
    let account = read_entry(&mut connection, AUTH_ACCESS_TOKEN_KEY).await?;
    if account.is_some_and(|value| !value.trim().is_empty() && value != token) {
        return Ok(());
    }

    let mut transaction = connection.begin().await?;
    write_virtual_account(&mut transaction, &token).await?;
    transaction.commit().await?;
    tracing::info!(
        email = EMAIL,
        subject = SUBJECT,
        "injected local Cursor account"
    );
    Ok(())
}

async fn account_mode(connection: &mut SqliteConnection, token: &str) -> Result<&'static str> {
    let access = read_entry(connection, AUTH_ACCESS_TOKEN_KEY).await?;
    let email = read_entry(connection, AUTH_EMAIL_KEY).await?;
    Ok(match access.as_deref().map(str::trim) {
        Some(value) if !value.is_empty() => {
            if value == token || email.as_deref() == Some(EMAIL) {
                "virtual"
            } else {
                "real"
            }
        }
        _ => "signedOut",
    })
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct AccountBackup {
    version: u32,
    #[serde(rename = "savedAt")]
    saved_at: String,
    email: Option<String>,
    entries: BTreeMap<String, String>,
}

async fn read_backup(path: &Path) -> Result<Option<AccountBackup>> {
    let data = match tokio::fs::read_to_string(path).await {
        Ok(data) => data,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let backup: AccountBackup = serde_json::from_str(&data)
        .map_err(|error| Error::Config(format!("parse account backup: {error}")))?;
    Ok(Some(backup))
}

async fn write_backup(path: &Path, backup: &AccountBackup) -> Result<()> {
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    let data = serde_json::to_vec_pretty(backup)?;
    let temp = path.with_extension("json.tmp");
    tokio::fs::write(&temp, data).await?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(&temp, std::fs::Permissions::from_mode(0o600)).await?;
    }
    tokio::fs::rename(&temp, path).await?;
    Ok(())
}

async fn status_at(db: &Path, backup: &Path) -> Result<Value> {
    let token = local_token()?;
    let mut mode = "signedOut";
    let mut email: Option<String> = None;
    let mut legacy_real_token = false;
    if db.exists() {
        let options = sqlx::sqlite::SqliteConnectOptions::new().filename(db);
        let mut connection = SqliteConnection::connect_with(&options).await?;
        let table: Option<String> = sqlx::query_scalar(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'ItemTable'",
        )
        .fetch_optional(&mut connection)
        .await?;
        if table.is_some() {
            mode = account_mode(&mut connection, &token).await?;
            if mode == "virtual" {
                email = Some(EMAIL.to_owned());
            } else if mode == "real" {
                email = read_entry(&mut connection, AUTH_EMAIL_KEY).await?;
            }
            legacy_real_token = read_entry(&mut connection, CURSOR_ACCESS_TOKEN_KEY)
                .await?
                .is_some_and(|value| {
                    let value = value.trim();
                    !value.is_empty() && value != token
                });
        }
    }
    let saved = read_backup(backup).await?;
    Ok(json!({
        "mode": mode,
        "email": email,
        "legacyRealToken": legacy_real_token,
        "hasBackup": saved.is_some(),
        "backupEmail": saved.as_ref().and_then(|backup| backup.email.clone()),
        "backupSavedAt": saved.as_ref().map(|backup| backup.saved_at.clone()),
    }))
}

async fn switch_to_virtual_at(db: &Path, backup: &Path) -> Result<()> {
    let token = local_token()?;
    let mut connection = connect_state_db(db).await?;

    if account_mode(&mut connection, &token).await? != "virtual" {
        let mut entries = BTreeMap::new();
        for key in account_keys(&mut connection).await? {
            if let Some(value) = read_entry(&mut connection, &key).await? {
                entries.insert(key, value);
            }
        }
        let has_real = entries.iter().any(|(key, value)| {
            (key == AUTH_ACCESS_TOKEN_KEY || key == CURSOR_ACCESS_TOKEN_KEY)
                && !value.trim().is_empty()
                && value.trim() != token
        });
        if has_real {
            let saved = AccountBackup {
                version: 1,
                saved_at: chrono::Utc::now().to_rfc3339(),
                email: entries.get(AUTH_EMAIL_KEY).cloned(),
                entries,
            };
            write_backup(backup, &saved).await?;
            tracing::info!(
                email = ?saved.email,
                "backed up real Cursor account before switching to the virtual account"
            );
        }
    }

    let mut transaction = connection.begin().await?;
    write_virtual_account(&mut transaction, &token).await?;
    transaction.commit().await?;
    tracing::info!("switched Cursor account to the local virtual account");
    Ok(())
}

async fn switch_to_real_at(db: &Path, backup: &Path) -> Result<()> {
    let token = local_token()?;
    if let Some(saved) = read_backup(backup).await? {
        let mut connection = connect_state_db(db).await?;
        let existing = account_keys(&mut connection).await?;
        let mut transaction = connection.begin().await?;
        for (key, value) in &saved.entries {
            write_entry(&mut transaction, key, value).await?;
        }
        for key in existing {
            if !saved.entries.contains_key(&key) {
                delete_entry(&mut transaction, &key).await?;
            }
        }
        transaction.commit().await?;
        connection.close().await?;
        match tokio::fs::remove_file(backup).await {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        tracing::info!(email = ?saved.email, "restored real Cursor account from backup");
        return Ok(());
    }

    // No real account was ever backed up: sign out of the virtual account so
    // the client can show its login screen and the user can sign in normally.
    if db.exists() {
        let options = sqlx::sqlite::SqliteConnectOptions::new().filename(db);
        let mut connection = SqliteConnection::connect_with(&options).await?;
        let legacy_is_virtual = read_entry(&mut connection, CURSOR_ACCESS_TOKEN_KEY)
            .await?
            .is_some_and(|value| value.trim() == token);
        let mut transaction = connection.begin().await?;
        for (key, value) in virtual_account_values(&token) {
            if key == CURSOR_ACCESS_TOKEN_KEY && !legacy_is_virtual {
                continue;
            }
            if let Some(current) = read_entry(&mut transaction, key).await? {
                if current.trim() == value {
                    delete_entry(&mut transaction, key).await?;
                }
            }
        }
        delete_entry(&mut transaction, AUTH_SCOPED_PROFILE_KEY).await?;
        delete_entry(&mut transaction, STATSIG_BOOTSTRAP_KEY).await?;
        transaction.commit().await?;
        tracing::info!("signed out of the local virtual Cursor account");
    }
    Ok(())
}

async fn switch_at(db: &Path, backup: &Path, mode: &str) -> Result<Value> {
    match mode {
        "virtual" => switch_to_virtual_at(db, backup).await?,
        "real" => switch_to_real_at(db, backup).await?,
        other => {
            return Err(Error::Config(format!(
                "unknown account mode: {other:?} (expected virtual or real)"
            )))
        }
    }
    status_at(db, backup).await
}

/// Reports whether the client is signed in with the virtual account, a real
/// account, or not at all, plus the state of the real-account backup.
pub async fn status() -> Result<Value> {
    status_at(&state_db_path()?, &backup_path()?).await
}

/// Switches the client account between the local virtual account and the real
/// account saved by the last backup. Cursor must be closed for the change to
/// survive; the caller is expected to tell the user to restart the client.
pub async fn switch(mode: &str) -> Result<Value> {
    switch_at(&state_db_path()?, &backup_path()?, mode).await
}

pub(crate) fn is_local_cursor_authorization(authorization: &str) -> bool {
    authorization
        .strip_prefix("Bearer ")
        .is_some_and(is_local_cursor_token)
}

fn is_local_cursor_token(token: &str) -> bool {
    local_token().is_ok_and(|local| local == token)
}

pub(super) fn local_token() -> Result<String> {
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
    let payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&json!({
        "sub": SUBJECT,
        "email": EMAIL,
        "type": "session",
        "iss": "cursor-client",
        "scope": "openid profile email",
        "exp": 4070908800_u64
    }))?);
    Ok(format!("{header}.{payload}.{SUBJECT}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn read_text(path: &Path, key: &str) -> Option<String> {
        let mut connection = connect_state_db(path).await.unwrap();
        read_entry(&mut connection, key).await.unwrap()
    }

    async fn write_text(path: &Path, key: &str, value: &str) {
        let mut connection = connect_state_db(path).await.unwrap();
        write_entry(&mut connection, key, value).await.unwrap();
    }

    #[tokio::test]
    async fn reinjection_repairs_local_membership_cache() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("state.vscdb");
        inject_if_missing_at(&path).await.unwrap();

        let mut connection = connect_state_db(&path).await.unwrap();
        sqlx::query("UPDATE ItemTable SET value = 'free' WHERE key = ?")
            .bind("cursorAuth/stripeMembershipType")
            .execute(&mut connection)
            .await
            .unwrap();
        sqlx::query("DELETE FROM ItemTable WHERE key = ?")
            .bind("cursorAuth/stripeMembershipAuthId")
            .execute(&mut connection)
            .await
            .unwrap();
        drop(connection);

        inject_if_missing_at(&path).await.unwrap();

        let membership_type = read_text(&path, "cursorAuth/stripeMembershipType")
            .await
            .unwrap();
        let membership_auth_id = read_text(&path, "cursorAuth/stripeMembershipAuthId")
            .await
            .unwrap();
        assert_eq!(membership_type, MEMBERSHIP_TYPE);
        assert_eq!(membership_auth_id, SUBJECT);
    }

    #[tokio::test]
    async fn injection_seeds_the_workbench_statsig_bootstrap_cache() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("state.vscdb");
        inject_if_missing_at(&path).await.unwrap();

        let cached = read_text(&path, STATSIG_BOOTSTRAP_KEY).await.unwrap();
        let config: Value = serde_json::from_str(&cached).unwrap();

        assert_eq!(config["hash_used"], "djb2");
        assert_eq!(config["user"]["userID"], "local_ultra");
        assert_eq!(
            config["feature_gates"]["nal_agent_retries"]["value"],
            Value::Bool(true)
        );
        assert_eq!(
            config["feature_gates"]["agent_host_local_loop"]["value"],
            Value::Bool(false)
        );
        // Published under both the canonical name and the client's hash key.
        assert_eq!(
            config["feature_gates"]["101914982"]["value"],
            Value::Bool(true)
        );
    }

    #[tokio::test]
    async fn real_account_keeps_its_token_and_statsig_cache() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("state.vscdb");
        inject_if_missing_at(&path).await.unwrap();

        let mut connection = connect_state_db(&path).await.unwrap();
        sqlx::query("UPDATE ItemTable SET value = 'official-token' WHERE key = ?")
            .bind(AUTH_ACCESS_TOKEN_KEY)
            .execute(&mut connection)
            .await
            .unwrap();
        sqlx::query("UPDATE ItemTable SET value = 'official-cache' WHERE key = ?")
            .bind(STATSIG_BOOTSTRAP_KEY)
            .execute(&mut connection)
            .await
            .unwrap();
        drop(connection);

        inject_if_missing_at(&path).await.unwrap();

        assert_eq!(
            read_text(&path, AUTH_ACCESS_TOKEN_KEY).await.as_deref(),
            Some("official-token")
        );
        assert_eq!(
            read_text(&path, STATSIG_BOOTSTRAP_KEY).await.as_deref(),
            Some("official-cache")
        );
    }

    #[tokio::test]
    async fn status_reports_signed_out_virtual_and_real_accounts() {
        let directory = tempfile::tempdir().unwrap();
        let db = directory.path().join("state.vscdb");
        let backup = directory.path().join("account-backup.json");

        let signed_out = status_at(&db, &backup).await.unwrap();
        assert_eq!(signed_out["mode"], "signedOut");
        assert_eq!(signed_out["hasBackup"], Value::Bool(false));

        inject_if_missing_at(&db).await.unwrap();
        let virt = status_at(&db, &backup).await.unwrap();
        assert_eq!(virt["mode"], "virtual");
        assert_eq!(virt["email"], EMAIL);
        assert_eq!(virt["legacyRealToken"], Value::Bool(false));

        write_text(&db, AUTH_ACCESS_TOKEN_KEY, "official-access-token").await;
        write_text(&db, AUTH_EMAIL_KEY, "user@example.com").await;
        write_text(&db, CURSOR_ACCESS_TOKEN_KEY, "official-legacy-token").await;
        let real = status_at(&db, &backup).await.unwrap();
        assert_eq!(real["mode"], "real");
        assert_eq!(real["email"], "user@example.com");
        assert_eq!(real["legacyRealToken"], Value::Bool(true));
    }

    #[tokio::test]
    async fn virtual_switch_backs_up_and_restores_the_real_account() {
        let directory = tempfile::tempdir().unwrap();
        let db = directory.path().join("state.vscdb");
        let backup = directory.path().join("account-backup.json");

        write_text(&db, AUTH_ACCESS_TOKEN_KEY, "cursor-safe-storage:v1:real").await;
        write_text(
            &db,
            "cursorAuth/refreshToken",
            "cursor-safe-storage:v1:real",
        )
        .await;
        write_text(&db, AUTH_EMAIL_KEY, "user@example.com").await;
        write_text(&db, "cursorAuth/stripeMembershipType", "pro").await;
        write_text(&db, "cursorAuth/onboardingDate", "2026-11-30T02:12:14.690Z").await;
        write_text(&db, CURSOR_ACCESS_TOKEN_KEY, "legacy-real-jwt").await;
        write_text(&db, STATSIG_BOOTSTRAP_KEY, "real-cache").await;

        let switched = switch_at(&db, &backup, "virtual").await.unwrap();
        assert_eq!(switched["mode"], "virtual");
        assert_eq!(switched["hasBackup"], Value::Bool(true));
        assert_eq!(switched["backupEmail"], "user@example.com");
        let token = local_token().unwrap();
        assert_eq!(
            read_text(&db, AUTH_ACCESS_TOKEN_KEY).await.as_deref(),
            Some(token.as_str())
        );
        assert_eq!(
            read_text(&db, CURSOR_ACCESS_TOKEN_KEY).await.as_deref(),
            Some(token.as_str())
        );
        let cache: Value =
            serde_json::from_str(&read_text(&db, STATSIG_BOOTSTRAP_KEY).await.unwrap()).unwrap();
        assert_eq!(cache["user"]["userID"], "local_ultra");
        // The onboarding date survives; it is not part of the virtual account.
        assert_eq!(
            read_text(&db, "cursorAuth/onboardingDate").await.as_deref(),
            Some("2026-11-30T02:12:14.690Z")
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&backup).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        // Switching again while virtual must not replace the real-account backup.
        switch_at(&db, &backup, "virtual").await.unwrap();
        let saved = read_backup(&backup).await.unwrap().unwrap();
        assert_eq!(saved.email.as_deref(), Some("user@example.com"));
        assert_eq!(
            saved.entries.get(AUTH_ACCESS_TOKEN_KEY).map(String::as_str),
            Some("cursor-safe-storage:v1:real")
        );

        let restored = switch_at(&db, &backup, "real").await.unwrap();
        assert_eq!(restored["mode"], "real");
        assert_eq!(restored["email"], "user@example.com");
        assert_eq!(restored["hasBackup"], Value::Bool(false));
        assert_eq!(
            read_text(&db, AUTH_ACCESS_TOKEN_KEY).await.as_deref(),
            Some("cursor-safe-storage:v1:real")
        );
        assert_eq!(
            read_text(&db, "cursorAuth/stripeMembershipType")
                .await
                .as_deref(),
            Some("pro")
        );
        assert_eq!(
            read_text(&db, CURSOR_ACCESS_TOKEN_KEY).await.as_deref(),
            Some("legacy-real-jwt")
        );
        assert_eq!(
            read_text(&db, STATSIG_BOOTSTRAP_KEY).await.as_deref(),
            Some("real-cache")
        );
        assert!(!backup.exists());
    }

    #[tokio::test]
    async fn virtual_switch_without_a_real_account_signs_out_on_restore() {
        let directory = tempfile::tempdir().unwrap();
        let db = directory.path().join("state.vscdb");
        let backup = directory.path().join("account-backup.json");

        switch_at(&db, &backup, "virtual").await.unwrap();
        assert!(!backup.exists());
        let status = status_at(&db, &backup).await.unwrap();
        assert_eq!(status["mode"], "virtual");
        assert_eq!(status["hasBackup"], Value::Bool(false));

        let restored = switch_at(&db, &backup, "real").await.unwrap();
        assert_eq!(restored["mode"], "signedOut");
        assert_eq!(read_text(&db, AUTH_ACCESS_TOKEN_KEY).await, None);
        assert_eq!(read_text(&db, AUTH_EMAIL_KEY).await, None);
        assert_eq!(read_text(&db, CURSOR_ACCESS_TOKEN_KEY).await, None);
        assert_eq!(read_text(&db, STATSIG_BOOTSTRAP_KEY).await, None);
    }

    #[tokio::test]
    async fn unknown_switch_mode_is_rejected() {
        let directory = tempfile::tempdir().unwrap();
        let db = directory.path().join("state.vscdb");
        let backup = directory.path().join("account-backup.json");
        assert!(switch_at(&db, &backup, "whatever").await.is_err());
    }

    #[test]
    fn recognizes_only_the_injected_cursor_token() {
        let token = local_token().unwrap();
        assert!(is_local_cursor_token(&token));
        assert!(is_local_cursor_authorization(&format!("Bearer {token}")));
        assert!(!is_local_cursor_authorization(&token));
        assert!(!is_local_cursor_authorization(
            "Bearer official-cursor-token"
        ));
        assert!(!is_local_cursor_token("official-cursor-token"));
        assert!(!is_local_cursor_token(""));
    }
}
