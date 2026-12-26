//! Implements Cursor analytics endpoints and event handling.
use std::path::{Path, PathBuf};

use axum::{
    body::{to_bytes, Body, Bytes},
    extract::Extension,
    http::{header, HeaderMap, HeaderValue, Request, Response, StatusCode},
};
use base64::{engine::general_purpose::STANDARD, Engine};
use bytes::{BufMut, BytesMut};
use prost::Message;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use crate::{api::cursor::proxy, Error, Result};

pub const BOOTSTRAP_STATSIG_PATH: &str = "/aiserver.v1.AnalyticsService/BootstrapStatsig";
const AGENT_RETRIES_GATE: &str = "nal_agent_retries";
/// Cursor only dispatches background-task completion wake-ups when this gate
/// is on. Without a Cursor login the upstream Statsig bootstrap is rejected
/// and the client falls back to our local one, so it must opt in explicitly;
/// otherwise a Multitask subagent finishes in the background while the parent
/// turn is never resumed.
const LONG_RUNNING_JOBS_GATE: &str = "long_running_jobs";
/// The local agent host only mirrors session background work (and therefore
/// subagent completions) into the renderer while the agent store harness runs.
/// Its gate defaults to off; without a Cursor login the client uses our local
/// Statsig bootstrap, so it must be enabled here or Multitask completions are
/// never dispatched back to the parent conversation.
const AGENT_STORE_SYNC_GATE: &str = "agent_store_sync_client";
/// Enables the local agent-host topology that owns background subagent
/// sessions. The model loop stays on this backend because
/// `agent_host_local_loop` remains off; only execution/session management
/// moves to the local host, which is what mirrors and dispatches background
/// task completions.
const AGENT_HOST_GATE: &str = "cursor_agent_host";
/// Cursor 3.27 的 `agent_host_local_loop` 会切换到全新的本地循环协议
/// (RunInferenceRunRequest),桥接尚未实现,所以显式关闭,继续走经典 agent 循环。
const LOCAL_LOOP_GATE: &str = "agent_host_local_loop";
/// Grok Build 3.34.23 / 3.35.4 在 HTTP/2 被禁用时会把 `AgentService/Run`
/// 改走 `wss://api2.cursor.sh/agent/v1/run`（`agent.v1.AgentWebSocketProtocol`），
/// 桥接只实现 HTTP 传输，WS 升级会被 hudsucker 原样转发到 Cursor 官方并在
/// 客户端形成重连循环。关闭此 gate 让客户端继续使用 HTTP/1.1 SSE 或 HTTP/2。
const AGENT_WEBSOCKET_GATE: &str = "nal_websocket_client";
/// The bundled `cursor-computer-use` extension registers its MCP tools only
/// when this gate is on. Without a real Cursor login the upstream Statsig
/// bootstrap is rejected and the client falls back to our local one, so the
/// gate never arrives and Computer Use is missing even though the signed
/// sidecar is already installed locally.
const LOCAL_COMPUTER_USE_GATE: &str = "local_computer_use";
/// Dynamic config naming the official sidecar release to download/verify when
/// Computer Use starts: `{ darwin: url, win32: { x64, arm64 } }`.
const COMPUTER_USE_SIDECAR_MANIFEST_CONFIG: &str = "local_computer_use_sidecar_manifest";
/// Written by the Computer Use extension when it installs the signed sidecar.
const COMPUTER_USE_SIDECAR_INSTALL_PATH: &str = ".cursor/computer-use-sidecar/installed.json";
const COMPUTER_USE_MANIFEST_ENV: &str = "CURSOR_BRIDGE_COMPUTER_USE_MANIFEST_URL";
const COMPUTER_USE_MANIFEST_PREFIX: &str = "https://downloads.cursor.com/computer-use-sidecar/";
const LOCAL_RULE: &str = "local_enabled";
/// Account-scoped Statsig gates that choose between the Molten Agents Window
/// and the built-in one. The upstream bootstrap carries the signed-in
/// account's values (under their hashed lookup keys); the local fallback used
/// to omit them, so the client flipped `gateMirror` to false and kicked the
/// window back to the built-in Agents Window (hiding `host-native` sessions)
/// until a later upstream response turned it back on.
const MOLTEN_AGENTS_WINDOW_GATE: &str = "molten_agents_window";
const MOLTEN_AGENTS_WINDOW_OPEN_BETA_GATE: &str = "molten_agents_window_open_beta";
/// Remembers the last upstream values of the Molten gates so a local fallback
/// keeps the signed-in account's Agents Window instead of flipping it off.
const GATE_MEMORY_FILE: &str = "statsig-gate-memory.json";
/// Bytes of an undecodable upstream body logged as hex for diagnosis only.
const RESPONSE_PREVIEW_BYTES: usize = 24;

#[derive(Clone, PartialEq, Message)]
struct BootstrapStatsigResponse {
    #[prost(string, tag = "1")]
    config: String,
    #[prost(uint64, tag = "2")]
    generated_at_ms: u64,
}

/// Molten gate values observed in the last upstream bootstrap. Absent fields
/// mean the upstream never reported that gate, so a local fallback keeps the
/// previous behaviour (no gate injected).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct GateMemory {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    molten_agents_window: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    molten_agents_window_open_beta: Option<bool>,
}

pub async fn bootstrap_statsig(
    Extension(upstream): Extension<proxy::CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    // Buffer the (tiny) request so an invalid upstream response can be retried
    // once; Cursor's upstream Intermittently answers 2xx with a non-protobuf
    // body (edge error page or compressed payload), which used to drop the
    // account's gates until the next bootstrap.
    let (parts, body) = request.into_parts();
    // The Molten Agents Window calls BootstrapStatsig with Connect-JSON
    // (`Content-Type: application/json`) while the built-in window uses
    // protobuf; every response must use the same encoding as its request.
    let wants_json = uses_json_encoding(&parts.headers);
    let body = match to_bytes(body, usize::MAX).await {
        Ok(bytes) => bytes,
        Err(error) => {
            tracing::warn!(
                %error,
                "cannot read Cursor Statsig bootstrap request; using local bootstrap"
            );
            return local_response(wants_json);
        }
    };
    let mut retried = false;
    loop {
        let attempt = Request::from_parts(parts.clone(), Body::from(body.clone()));
        match proxy::forward_buffered(&upstream, attempt).await {
            Ok(response) if response.status.is_success() => match patch_upstream(response) {
                Ok(response) => return Ok(response),
                Err(error) => {
                    if !retried {
                        retried = true;
                        tracing::warn!(
                            %error,
                            "Cursor Statsig bootstrap was invalid; retrying upstream once"
                        );
                        continue;
                    }
                    tracing::warn!(
                        %error,
                        "Cursor Statsig bootstrap was invalid; using local bootstrap"
                    );
                    return local_response(wants_json);
                }
            },
            Ok(response) => {
                tracing::warn!(status = %response.status, "Cursor Statsig bootstrap was rejected; using local bootstrap");
                return local_response(wants_json);
            }
            Err(error) => {
                tracing::warn!(%error, "Cursor Statsig bootstrap was unavailable; using local bootstrap");
                return local_response(wants_json);
            }
        }
    }
}

fn patch_upstream(response: proxy::BufferedResponse) -> Result<Response<Body>> {
    let decoded = decode_upstream_body(&response.headers, response.body.clone())?;
    let (framed, payload) = unary_payload(&decoded.body)?;
    let body = if uses_json_encoding(&response.headers) {
        patch_json_upstream(&response, payload, framed)?
    } else {
        patch_proto_upstream(&response, payload, framed)?
    };
    let mut response = response;
    if decoded.decompressed {
        response.headers.remove(header::CONTENT_ENCODING);
        response.headers.remove("connect-content-encoding");
    }
    Ok(response.with_body(body))
}

/// Whether a Connect request or response uses the JSON encoding, judged by its
/// `Content-Type` media type (`application/json` or `application/connect+json`,
/// ignoring parameters such as `; charset=utf-8`).
fn uses_json_encoding(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(|value| {
            value
                .split(';')
                .next()
                .unwrap_or_default()
                .trim()
                .to_ascii_lowercase()
        })
        .is_some_and(|media_type| {
            matches!(
                media_type.as_str(),
                "application/json" | "application/connect+json"
            )
        })
}

fn patch_proto_upstream(
    response: &proxy::BufferedResponse,
    payload: &[u8],
    framed: bool,
) -> Result<Bytes> {
    let mut message = BootstrapStatsigResponse::decode(payload).map_err(|error| {
        Error::Protocol(format!(
            "protobuf decode error: {error}; {}",
            response_summary(response)
        ))
    })?;
    let mut config = parse_statsig_config(&message.config, response)?;
    patch_statsig_config(&mut config)?;
    message.config = serde_json::to_string(&config)?;
    Ok(encode_unary(&message, framed))
}

/// Patches a Connect-JSON bootstrap reply (`{"config": "<escaped Statsig
/// config>", "generatedAtMs": ...}`). Molten's JSON requests used to be decoded
/// as protobuf, so every refresh failed and the gate memory was never written;
/// parsing and re-encoding the envelope keeps JSON requests patchable and lets
/// them feed the remembered Molten gates.
fn patch_json_upstream(
    response: &proxy::BufferedResponse,
    payload: &[u8],
    framed: bool,
) -> Result<Bytes> {
    let mut envelope: Value = serde_json::from_slice(payload).map_err(|error| {
        Error::Protocol(format!(
            "invalid Connect-JSON Statsig bootstrap: {error}; {}",
            response_summary(response)
        ))
    })?;
    let object = envelope.as_object_mut().ok_or_else(|| {
        Error::Protocol(format!(
            "Connect-JSON Statsig bootstrap must be an object; {}",
            response_summary(response)
        ))
    })?;
    let raw_config = object
        .get("config")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            Error::Protocol(format!(
                "Connect-JSON Statsig bootstrap has no config string; {}",
                response_summary(response)
            ))
        })?
        .to_owned();
    let mut config = parse_statsig_config(&raw_config, response)?;
    patch_statsig_config(&mut config)?;
    object.insert(
        "config".to_owned(),
        Value::String(serde_json::to_string(&config)?),
    );
    let encoded = serde_json::to_vec(&envelope)?;
    Ok(if framed {
        frame_payload(&encoded)
    } else {
        Bytes::from(encoded)
    })
}

fn parse_statsig_config(raw: &str, response: &proxy::BufferedResponse) -> Result<Value> {
    serde_json::from_str::<Value>(raw).map_err(|error| {
        Error::Protocol(format!(
            "invalid Statsig bootstrap JSON: {error}; {}",
            response_summary(response)
        ))
    })
}

/// Applies the bridge's gate overrides to an upstream Statsig config and
/// remembers the account's Molten gates for later local fallbacks.
fn patch_statsig_config(config: &mut Value) -> Result<()> {
    enable_agent_retries(config)?;
    disable_local_loop(config)?;
    enable_long_running_jobs(config)?;
    enable_agent_store_sync(config)?;
    enable_agent_host(config)?;
    disable_agent_websocket(config)?;
    remember_molten_gates(config);
    log_gates("upstream", config);
    Ok(())
}

fn local_response(wants_json: bool) -> Result<Response<Body>> {
    let generated_at_ms = chrono::Utc::now().timestamp_millis() as u64;
    let config = local_config_at(generated_at_ms)?;
    log_gates("local", &config);
    let (content_type, body) = if wants_json {
        // Connect-JSON (proto3 JSON) encodes the `uint64` field as a string.
        let body = serde_json::to_vec(&json!({
            "config": serde_json::to_string(&config)?,
            "generatedAtMs": generated_at_ms.to_string(),
        }))?;
        ("application/json", body)
    } else {
        let message = BootstrapStatsigResponse {
            config: serde_json::to_string(&config)?,
            generated_at_ms,
        };
        ("application/proto", message.encode_to_vec())
    };
    let length = body.len();
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = StatusCode::OK;
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    response.headers_mut().insert(
        header::CONTENT_LENGTH,
        length
            .to_string()
            .parse()
            .expect("body length is a valid header value"),
    );
    Ok(response)
}

/// The local Statsig bootstrap served when Cursor's upstream rejects the
/// injected account token. Also written into the client's bootstrap cache when
/// the local account is injected, so the first launch already sees these gates
/// before extensions activate (workbench loads that cache synchronously).
pub(crate) fn local_config() -> Result<Value> {
    local_config_at(chrono::Utc::now().timestamp_millis() as u64)
}

fn local_config_at(generated_at_ms: u64) -> Result<Value> {
    let mut config = json!({
        "feature_gates": {},
        "dynamic_configs": {},
        "layer_configs": {},
        "user": {
            "userID": "local_ultra",
            "customIDs": { "localUserID": "local_ultra" }
        },
        "has_updates": true,
        // Cursor names this hash "djb2", but its clients compute
        // `hash * 31 + charCode` in decimal. Declaring it keeps lookups
        // pointing at the hashed keys this response emits; "none" made every
        // lookup miss after bootstrap.
        "hash_used": "djb2",
        "sdkParams": {
            "stableID": "local_ultra",
            "disableDiagnosticsLogging": true
        },
        "time": generated_at_ms
    });
    enable_agent_retries(&mut config)?;
    disable_local_loop(&mut config)?;
    enable_long_running_jobs(&mut config)?;
    enable_agent_store_sync(&mut config)?;
    enable_agent_host(&mut config)?;
    disable_agent_websocket(&mut config)?;
    enable_local_computer_use(&mut config)?;
    apply_remembered_molten_gates(&mut config)?;
    Ok(config)
}

fn enable_agent_retries(config: &mut Value) -> Result<()> {
    set_gate(config, AGENT_RETRIES_GATE, true)
}

fn disable_local_loop(config: &mut Value) -> Result<()> {
    set_gate(config, LOCAL_LOOP_GATE, false)
}

fn enable_long_running_jobs(config: &mut Value) -> Result<()> {
    set_gate(config, LONG_RUNNING_JOBS_GATE, true)
}

fn enable_agent_host(config: &mut Value) -> Result<()> {
    set_gate(config, AGENT_HOST_GATE, true)
}

fn enable_agent_store_sync(config: &mut Value) -> Result<()> {
    set_gate(config, AGENT_STORE_SYNC_GATE, true)
}

fn disable_agent_websocket(config: &mut Value) -> Result<()> {
    set_gate(config, AGENT_WEBSOCKET_GATE, false)
}

/// Enables the bundled Computer Use extension only when the official signed
/// sidecar is already installed (or a manifest URL is supplied explicitly).
/// Without a manifest the extension cannot resolve a helper to launch, so the
/// gate stays off and the client keeps its previous behaviour.
fn enable_local_computer_use(config: &mut Value) -> Result<()> {
    let Some(manifest) = computer_use_sidecar_manifest() else {
        return Ok(());
    };
    apply_local_computer_use(config, manifest)
}

fn apply_local_computer_use(config: &mut Value, manifest: Value) -> Result<()> {
    set_gate(config, LOCAL_COMPUTER_USE_GATE, true)?;
    set_dynamic_config(config, COMPUTER_USE_SIDECAR_MANIFEST_CONFIG, manifest)?;
    tracing::info!(
        gate = LOCAL_COMPUTER_USE_GATE,
        "enabling local Computer Use for the injected Cursor account"
    );
    Ok(())
}

/// Builds the `local_computer_use_sidecar_manifest` dynamic config value for
/// the current platform from the locally installed sidecar record.
fn computer_use_sidecar_manifest() -> Option<Value> {
    let url = if let Ok(override_url) = std::env::var(COMPUTER_USE_MANIFEST_ENV) {
        let trimmed = override_url.trim();
        is_computer_use_manifest_url(trimmed).then(|| trimmed.to_owned())
    } else {
        None
    }
    .or_else(installed_computer_use_manifest_url)?;
    desktop_sidecar_manifest(std::env::consts::OS, std::env::consts::ARCH, &url)
}

fn installed_computer_use_manifest_url() -> Option<String> {
    let home = dirs::home_dir()?;
    let data = std::fs::read_to_string(home.join(COMPUTER_USE_SIDECAR_INSTALL_PATH)).ok()?;
    parse_computer_use_manifest_url(&data)
}

/// Reads the manifest URL from the extension's `installed.json` record, which
/// has the shape `{ "schemaVersion": 1, "manifestUrl": "https://..." }`.
fn parse_computer_use_manifest_url(data: &str) -> Option<String> {
    let installed: Value = serde_json::from_str(data).ok()?;
    let url = installed.get("manifestUrl")?.as_str()?.trim();
    is_computer_use_manifest_url(url).then(|| url.to_owned())
}

fn is_computer_use_manifest_url(url: &str) -> bool {
    url.starts_with(COMPUTER_USE_MANIFEST_PREFIX)
}

/// The extension reads one platform branch of the dynamic config: `darwin`
/// on macOS and `win32.{x64,arm64}` on Windows. Linux has no sidecar.
fn desktop_sidecar_manifest(os: &str, arch: &str, url: &str) -> Option<Value> {
    match os {
        "macos" => Some(json!({ "darwin": url })),
        "windows" => {
            let architecture = match arch {
                "x86_64" => "x64",
                "aarch64" => "arm64",
                _ => return None,
            };
            Some(json!({ "win32": { architecture: url } }))
        }
        _ => None,
    }
}

/// Applies a dynamic config under both its canonical name and its Statsig
/// lookup key, mirroring `set_gate` so workbench and Molten both read it.
fn set_dynamic_config(config: &mut Value, name: &str, value: Value) -> Result<()> {
    let hashed = statsig_key(config, name);
    let keys = if hashed == name {
        vec![name.to_owned()]
    } else {
        vec![name.to_owned(), hashed]
    };
    let root = config
        .as_object_mut()
        .ok_or_else(|| Error::Protocol("Statsig bootstrap config must be an object".into()))?;
    let configs = root
        .entry("dynamic_configs")
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| Error::Protocol("Statsig dynamic_configs must be an object".into()))?;
    for key in keys {
        configs.insert(key, enabled_dynamic_config(name, value.clone()));
    }
    Ok(())
}

fn enabled_dynamic_config(name: &str, value: Value) -> Value {
    json!({
        "name": name,
        "value": value,
        "rule_id": LOCAL_RULE,
        "ruleID": LOCAL_RULE,
        "group": LOCAL_RULE,
        "groupName": LOCAL_RULE,
        "is_device_based": false,
        "isDeviceBased": false,
        "id_type": "userID",
        "idType": "userID",
        "is_experiment_active": false,
        "isExperimentActive": false,
        "is_user_in_experiment": false,
        "isUserInExperiment": false,
        "secondary_exposures": [],
        "secondaryExposures": [],
        "undelegated_secondary_exposures": [],
        "undelegatedSecondaryExposures": []
    })
}

/// Applies a gate under both its canonical name and its Statsig lookup key.
/// The workbench checks the canonical name first and falls back to the hashed
/// key, while Molten looks up only the hashed key; an entry missing from the
/// path in use silently evaluates to the upstream value or the default.
/// Publishing both keys keeps every client correct.
fn set_gate(config: &mut Value, name: &str, enabled: bool) -> Result<()> {
    let hashed = statsig_key(config, name);
    let keys = if hashed == name {
        vec![name.to_owned()]
    } else {
        vec![name.to_owned(), hashed]
    };
    let root = config
        .as_object_mut()
        .ok_or_else(|| Error::Protocol("Statsig bootstrap config must be an object".into()))?;
    let gates = root
        .entry("feature_gates")
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| Error::Protocol("Statsig feature_gates must be an object".into()))?;
    for key in keys {
        gates.insert(
            key.clone(),
            if enabled {
                enabled_gate(&key)
            } else {
                disabled_gate(&key)
            },
        );
    }
    Ok(())
}

fn disabled_gate(name: &str) -> Value {
    let mut gate = enabled_gate(name);
    if let Some(object) = gate.as_object_mut() {
        object.insert("value".into(), Value::Bool(false));
    }
    gate
}

fn statsig_key(config: &Value, name: &str) -> String {
    match config.get("hash_used").and_then(Value::as_str) {
        Some("djb2") => djb2(name),
        Some("sha256") => STANDARD.encode(Sha256::digest(name.as_bytes())),
        _ => name.to_owned(),
    }
}

/// Cursor's Statsig client hashes a gate name as `hash * 31 + charCode` over
/// UTF-16 code units, truncated to 32 bits, and looks the gate up by that
/// decimal string. Both the algorithm and the radix must match the client or
/// every lookup misses, which silently leaves the gate at the upstream value.
fn djb2(value: &str) -> String {
    value
        .encode_utf16()
        .fold(0_u32, |hash, character| {
            hash.wrapping_mul(31).wrapping_add(u32::from(character))
        })
        .to_string()
}

fn log_gates(source: &str, config: &Value) {
    let gates: Vec<&str> = config
        .get("feature_gates")
        .and_then(Value::as_object)
        .map(|gates| gates.keys().map(String::as_str).collect())
        .unwrap_or_default();
    let hash_used = config
        .get("hash_used")
        .and_then(Value::as_str)
        .unwrap_or("none");
    tracing::info!(
        source,
        hash_used,
        ?gates,
        "serving Cursor Statsig bootstrap"
    );
}

/// Reads a gate's boolean value from a Statsig bootstrap config, accepting
/// either its canonical name or its hashed lookup key.
fn gate_value(config: &Value, name: &str) -> Option<bool> {
    let gates = config.get("feature_gates")?.as_object()?;
    let hashed = statsig_key(config, name);
    [name.to_owned(), hashed]
        .into_iter()
        .find_map(|key| gates.get(&key))
        .and_then(|gate| gate.get("value"))
        .and_then(Value::as_bool)
}

fn gate_memory_path() -> Option<PathBuf> {
    crate::config::managed_data_dir()
        .ok()
        .map(|directory| directory.join(GATE_MEMORY_FILE))
}

fn load_gate_memory(path: &Path) -> Option<GateMemory> {
    let data = std::fs::read_to_string(path).ok()?;
    serde_json::from_str::<GateMemory>(&data).ok()
}

fn save_gate_memory(path: &Path, memory: &GateMemory) -> Result<()> {
    let encoded = serde_json::to_vec(memory)?;
    let temporary = path.with_extension("json.tmp");
    std::fs::write(&temporary, encoded)?;
    std::fs::rename(&temporary, path)?;
    Ok(())
}

/// Persists the Molten gates reported by a healthy upstream bootstrap so a
/// later local fallback can keep the signed-in account's Agents Window. Writes
/// only when the values changed; failures never break the bootstrap.
fn remember_molten_gates(config: &Value) {
    let updated = GateMemory {
        molten_agents_window: gate_value(config, MOLTEN_AGENTS_WINDOW_GATE),
        molten_agents_window_open_beta: gate_value(config, MOLTEN_AGENTS_WINDOW_OPEN_BETA_GATE),
    };
    let Some(path) = gate_memory_path() else {
        return;
    };
    if load_gate_memory(&path).as_ref() == Some(&updated) {
        return;
    }
    if let Err(error) = save_gate_memory(&path, &updated) {
        tracing::warn!(%error, path = %path.display(), "cannot persist Statsig gate memory");
    }
}

fn apply_gate_memory(config: &mut Value, memory: &GateMemory) -> Result<()> {
    if let Some(enabled) = memory.molten_agents_window {
        set_gate(config, MOLTEN_AGENTS_WINDOW_GATE, enabled)?;
    }
    if let Some(enabled) = memory.molten_agents_window_open_beta {
        set_gate(config, MOLTEN_AGENTS_WINDOW_OPEN_BETA_GATE, enabled)?;
    }
    Ok(())
}

/// Re-applies the remembered upstream Molten gates to a local bootstrap. With
/// no remembered values (virtual account, first launch, upstream never
/// healthy) the gates stay absent, keeping the client's default behaviour.
fn apply_remembered_molten_gates(config: &mut Value) -> Result<()> {
    let Some(path) = gate_memory_path() else {
        return Ok(());
    };
    let Some(memory) = load_gate_memory(&path) else {
        return Ok(());
    };
    apply_gate_memory(config, &memory)
}

/// Compact description of an upstream response for failure logs: status and
/// encoding headers plus a short hex prefix of the body (never the body).
fn response_summary(response: &proxy::BufferedResponse) -> String {
    let header_value = |name: &str| {
        response
            .headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("-")
    };
    let preview: String = response
        .body
        .iter()
        .take(RESPONSE_PREVIEW_BYTES)
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!(
        "status={} content_type={} content_encoding={} connect_content_encoding={} body_len={} body_prefix_hex={}",
        response.status,
        header_value("content-type"),
        header_value("content-encoding"),
        header_value("connect-content-encoding"),
        response.body.len(),
        preview
    )
}

struct DecodedBody {
    body: Bytes,
    decompressed: bool,
}

/// Decodes a compressed upstream bootstrap body. The forward explicitly asks
/// for `identity`, but an edge still occasionally answers with a compressed
/// HTTP body; decoding it here keeps those responses patchable.
fn decode_upstream_body(headers: &HeaderMap, body: Bytes) -> Result<DecodedBody> {
    let encoding = ["content-encoding", "connect-content-encoding"]
        .into_iter()
        .find_map(|name| {
            headers
                .get(name)
                .and_then(|value| value.to_str().ok())
                .map(str::trim)
                .filter(|value| !value.is_empty())
        });
    let Some(encoding) = encoding else {
        return Ok(DecodedBody {
            body,
            decompressed: false,
        });
    };
    let encodings: Vec<&str> = encoding
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty() && !value.eq_ignore_ascii_case("identity"))
        .collect();
    if encodings.is_empty() {
        return Ok(DecodedBody {
            body,
            decompressed: false,
        });
    }
    let mut payload = body;
    for encoding in encodings.iter().rev() {
        payload = decompress_body(encoding, payload)?;
    }
    Ok(DecodedBody {
        body: payload,
        decompressed: true,
    })
}

fn decompress_body(encoding: &str, payload: Bytes) -> Result<Bytes> {
    let normalized = encoding.trim().to_ascii_lowercase();
    let decoded = match normalized.as_str() {
        "gzip" | "x-gzip" => read_all(flate2::read::GzDecoder::new(payload.as_ref()))
            .map_err(|error| Error::Protocol(format!("invalid gzip Statsig response: {error}")))?,
        "deflate" => {
            let mut decoder = flate2::read::ZlibDecoder::new(payload.as_ref());
            match read_all(&mut decoder) {
                Ok(decoded) => decoded,
                Err(zlib_error) => {
                    let mut fallback = flate2::read::DeflateDecoder::new(payload.as_ref());
                    read_all(&mut fallback).map_err(|deflate_error| {
                        Error::Protocol(format!(
                            "invalid deflate Statsig response: zlib={zlib_error}; raw={deflate_error}"
                        ))
                    })?
                }
            }
        }
        "br" => read_all(brotli::Decompressor::new(payload.as_ref(), 4096)).map_err(|error| {
            Error::Protocol(format!("invalid brotli Statsig response: {error}"))
        })?,
        "zstd" => {
            let mut decoder =
                zstd::stream::read::Decoder::new(payload.as_ref()).map_err(|error| {
                    Error::Protocol(format!("cannot open zstd Statsig response: {error}"))
                })?;
            read_all(&mut decoder).map_err(|error| {
                Error::Protocol(format!("invalid zstd Statsig response: {error}"))
            })?
        }
        other => {
            return Err(Error::Protocol(format!(
                "unsupported Statsig response encoding: {other}"
            )))
        }
    };
    Ok(Bytes::from(decoded))
}

fn read_all(mut reader: impl std::io::Read) -> std::io::Result<Vec<u8>> {
    let mut output = Vec::new();
    reader.read_to_end(&mut output)?;
    Ok(output)
}

fn enabled_gate(name: &str) -> Value {
    json!({
        "name": name,
        "value": true,
        "rule_id": LOCAL_RULE,
        "ruleID": LOCAL_RULE,
        "group_name": LOCAL_RULE,
        "groupName": LOCAL_RULE,
        "secondary_exposures": [],
        "secondaryExposures": [],
        "undelegated_secondary_exposures": [],
        "undelegatedSecondaryExposures": [],
        "is_device_based": false,
        "isDeviceBased": false,
        "id_type": "userID",
        "idType": "userID"
    })
}

fn unary_payload(body: &Bytes) -> Result<(bool, &[u8])> {
    if body.len() < 5 {
        return Ok((false, body));
    }
    let flags = body[0];
    let length = u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
    if length != body.len() - 5 {
        return Ok((false, body));
    }
    if flags != 0 {
        return Err(Error::Protocol(format!(
            "cannot patch compressed or terminal Statsig frame: flags={flags}"
        )));
    }
    Ok((true, &body[5..]))
}

fn encode_unary(message: &impl Message, framed: bool) -> Bytes {
    let payload = message.encode_to_vec();
    if !framed {
        return Bytes::from(payload);
    }
    frame_payload(&payload)
}

/// Wraps a payload in a Connect unary envelope (`flags=0` + big-endian length).
fn frame_payload(payload: &[u8]) -> Bytes {
    let mut output = BytesMut::with_capacity(5 + payload.len());
    output.put_u8(0);
    output.put_u32(payload.len() as u32);
    output.extend_from_slice(payload);
    output.freeze()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn djb2_matches_cursor_statsig_keys() {
        // Values computed with the client's own hash: `(hash * 31 + charCode)`
        // over UTF-16 code units, truncated to 32 bits, emitted in decimal.
        assert_eq!(djb2("agent_store_sync_client"), "1563501783");
        assert_eq!(djb2("cursor_agent_host"), "2516219691");
        assert_eq!(djb2("long_running_jobs"), "119294905");
        assert_eq!(djb2("nal_agent_retries"), "101914982");
        assert_eq!(djb2("agent_host_local_loop"), "1967931573");
        assert_eq!(djb2("nal_websocket_client"), "579159465");
        assert_eq!(djb2(MOLTEN_AGENTS_WINDOW_GATE), "754718933");
        assert_eq!(djb2(MOLTEN_AGENTS_WINDOW_OPEN_BETA_GATE), "2020266971");
    }

    #[test]
    fn disables_agent_websocket_gate_under_both_keys() {
        let mut config = json!({"feature_gates": {}, "hash_used": "djb2"});
        disable_agent_websocket(&mut config).unwrap();
        for key in [AGENT_WEBSOCKET_GATE, "579159465"] {
            assert_eq!(config["feature_gates"][key]["value"], Value::Bool(false));
        }
    }

    #[test]
    fn enables_local_computer_use_gate_and_manifest_under_both_keys() {
        let manifest = json!({
            "darwin": "https://downloads.cursor.com/computer-use-sidecar/releases/explicit/3.36.0-pre.30/8cdb9e6110fe09c52410aeab8ece30e0fc880313.json"
        });
        let mut config = json!({
            "feature_gates": {},
            "dynamic_configs": {},
            "hash_used": "djb2"
        });

        apply_local_computer_use(&mut config, manifest.clone()).unwrap();

        for key in [
            LOCAL_COMPUTER_USE_GATE.to_owned(),
            djb2(LOCAL_COMPUTER_USE_GATE),
        ] {
            assert_eq!(config["feature_gates"][key]["value"], Value::Bool(true));
        }
        for key in [
            COMPUTER_USE_SIDECAR_MANIFEST_CONFIG.to_owned(),
            djb2(COMPUTER_USE_SIDECAR_MANIFEST_CONFIG),
        ] {
            assert_eq!(config["dynamic_configs"][key]["value"], manifest);
        }
    }

    #[test]
    fn parses_installed_sidecar_manifest_url() {
        let record = r#"{"schemaVersion":1,"manifestUrl":"https://downloads.cursor.com/computer-use-sidecar/releases/explicit/3.36.0-pre.30/8cdb9e6110fe09c52410aeab8ece30e0fc880313.json","version":"0.0.1030","build":1030,"protocolMajor":1}"#;
        assert_eq!(
            parse_computer_use_manifest_url(record).as_deref(),
            Some("https://downloads.cursor.com/computer-use-sidecar/releases/explicit/3.36.0-pre.30/8cdb9e6110fe09c52410aeab8ece30e0fc880313.json")
        );
        assert_eq!(parse_computer_use_manifest_url("{}"), None);
        assert_eq!(
            parse_computer_use_manifest_url(
                r#"{"manifestUrl":"https://example.com/sidecar.json"}"#
            ),
            None
        );
        assert_eq!(parse_computer_use_manifest_url("not json"), None);
    }

    #[test]
    fn desktop_sidecar_manifest_selects_platform_branch() {
        let url = "https://downloads.cursor.com/computer-use-sidecar/releases/explicit/3.36.0-pre.30/8cdb9e6110fe09c52410aeab8ece30e0fc880313.json";
        assert_eq!(
            desktop_sidecar_manifest("macos", "aarch64", url),
            Some(json!({ "darwin": url }))
        );
        assert_eq!(
            desktop_sidecar_manifest("windows", "x86_64", url),
            Some(json!({ "win32": { "x64": url } }))
        );
        assert_eq!(
            desktop_sidecar_manifest("windows", "aarch64", url),
            Some(json!({ "win32": { "arm64": url } }))
        );
        assert_eq!(desktop_sidecar_manifest("windows", "x86", url), None);
        assert_eq!(desktop_sidecar_manifest("linux", "x86_64", url), None);
    }

    #[test]
    fn gate_value_reads_canonical_and_hashed_entries() {
        let mut gates = Map::new();
        gates.insert(
            "754718933".into(),
            json!({"name": "754718933", "value": true}),
        );
        gates.insert(
            MOLTEN_AGENTS_WINDOW_OPEN_BETA_GATE.into(),
            json!({"name": MOLTEN_AGENTS_WINDOW_OPEN_BETA_GATE, "value": false}),
        );
        let config = json!({"feature_gates": Value::Object(gates), "hash_used": "djb2"});

        assert_eq!(gate_value(&config, MOLTEN_AGENTS_WINDOW_GATE), Some(true));
        assert_eq!(
            gate_value(&config, MOLTEN_AGENTS_WINDOW_OPEN_BETA_GATE),
            Some(false)
        );
        assert_eq!(gate_value(&config, "missing_gate"), None);

        let mut updated = config.clone();
        updated["feature_gates"][djb2(MOLTEN_AGENTS_WINDOW_GATE)] = json!({"value": false});
        assert_eq!(gate_value(&updated, MOLTEN_AGENTS_WINDOW_GATE), Some(false));
    }

    #[test]
    fn gate_memory_round_trips_and_applies_under_both_keys() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join(GATE_MEMORY_FILE);
        let memory = GateMemory {
            molten_agents_window: Some(true),
            molten_agents_window_open_beta: Some(true),
        };
        save_gate_memory(&path, &memory).unwrap();
        assert_eq!(load_gate_memory(&path), Some(memory.clone()));

        let mut config = json!({"feature_gates": {}, "hash_used": "djb2"});
        apply_gate_memory(&mut config, &memory).unwrap();
        for name in [
            MOLTEN_AGENTS_WINDOW_GATE,
            MOLTEN_AGENTS_WINDOW_OPEN_BETA_GATE,
        ] {
            assert_eq!(config["feature_gates"][name]["value"], Value::Bool(true));
            assert_eq!(
                config["feature_gates"][djb2(name)]["value"],
                Value::Bool(true)
            );
        }
    }

    #[test]
    fn gate_memory_skips_missing_values_and_ignores_corrupt_files() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join(GATE_MEMORY_FILE);
        assert_eq!(load_gate_memory(&path), None);
        std::fs::write(&path, "not json").unwrap();
        assert_eq!(load_gate_memory(&path), None);

        let memory = GateMemory {
            molten_agents_window: Some(false),
            molten_agents_window_open_beta: None,
        };
        let mut config = json!({"feature_gates": {}, "hash_used": "djb2"});
        apply_gate_memory(&mut config, &memory).unwrap();
        assert_eq!(
            config["feature_gates"][MOLTEN_AGENTS_WINDOW_GATE]["value"],
            Value::Bool(false)
        );
        assert_eq!(
            config["feature_gates"][djb2(MOLTEN_AGENTS_WINDOW_GATE)]["value"],
            Value::Bool(false)
        );
        assert!(config["feature_gates"]
            .get(MOLTEN_AGENTS_WINDOW_OPEN_BETA_GATE)
            .is_none());
        assert!(config["feature_gates"]
            .get(djb2(MOLTEN_AGENTS_WINDOW_OPEN_BETA_GATE))
            .is_none());
    }

    #[test]
    fn decodes_compressed_upstream_bodies() {
        use std::io::Write as _;

        let protobuf = BootstrapStatsigResponse {
            config: r#"{"feature_gates":{},"hash_used":"djb2"}"#.into(),
            generated_at_ms: 1,
        }
        .encode_to_vec();

        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gzip.write_all(&protobuf).unwrap();
        let gzip = gzip.finish().unwrap();

        let mut deflate =
            flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
        deflate.write_all(&protobuf).unwrap();
        let deflate = deflate.finish().unwrap();

        let mut brotli = brotli::CompressorWriter::new(Vec::new(), 4096, 5, 22);
        brotli.write_all(&protobuf).unwrap();
        let brotli = brotli.into_inner();

        let zstd = zstd::stream::encode_all(protobuf.as_slice(), 0).unwrap();

        let cases: [(&str, &[u8]); 5] = [
            ("gzip", &gzip),
            ("x-gzip", &gzip),
            ("deflate", &deflate),
            ("br", &brotli),
            ("zstd", &zstd),
        ];
        for (encoding, body) in cases {
            let mut headers = HeaderMap::new();
            headers.insert(
                header::CONTENT_ENCODING,
                HeaderValue::from_str(encoding).unwrap(),
            );
            let decoded = decode_upstream_body(&headers, Bytes::copy_from_slice(body)).unwrap();
            assert_eq!(
                decoded.body.as_ref(),
                protobuf.as_slice(),
                "encoding {encoding}"
            );
            assert!(decoded.decompressed, "encoding {encoding}");
        }

        let mut identity = HeaderMap::new();
        identity.insert(
            header::CONTENT_ENCODING,
            HeaderValue::from_static("identity"),
        );
        let decoded = decode_upstream_body(&identity, Bytes::copy_from_slice(&protobuf)).unwrap();
        assert_eq!(decoded.body.as_ref(), protobuf.as_slice());
        assert!(!decoded.decompressed);

        let mut connect = HeaderMap::new();
        connect.insert("connect-content-encoding", HeaderValue::from_static("gzip"));
        let decoded = decode_upstream_body(&connect, Bytes::from(gzip)).unwrap();
        assert_eq!(decoded.body.as_ref(), protobuf.as_slice());

        let mut unknown = HeaderMap::new();
        unknown.insert(
            header::CONTENT_ENCODING,
            HeaderValue::from_static("compress"),
        );
        assert!(decode_upstream_body(&unknown, Bytes::from_static(b"x")).is_err());

        let mut broken = HeaderMap::new();
        broken.insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        assert!(decode_upstream_body(&broken, Bytes::from_static(b"not gzip")).is_err());
    }

    #[test]
    fn response_summary_reports_headers_and_body_prefix() {
        let mut headers = HeaderMap::new();
        headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("text/html"));
        headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        let response = proxy::BufferedResponse {
            status: StatusCode::OK,
            headers,
            body: Bytes::from_static(b"<!DOCTYPE html>"),
        };
        let summary = response_summary(&response);
        assert!(summary.contains("status=200 OK"), "{summary}");
        assert!(summary.contains("content_type=text/html"), "{summary}");
        assert!(summary.contains("content_encoding=gzip"), "{summary}");
        assert!(summary.contains("body_len=15"), "{summary}");
        assert!(
            summary.contains("body_prefix_hex=3c21444f43545950452068746d6c3e"),
            "{summary}"
        );
    }

    /// Serializes tests that point `CURSOR_BYOK_DATA_DIR` at a temporary
    /// directory, since the variable is process-wide while tests run in
    /// parallel.
    static DATA_DIR_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn isolated_data_dir() -> (std::sync::MutexGuard<'static, ()>, tempfile::TempDir) {
        let guard = DATA_DIR_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let directory = tempfile::tempdir().unwrap();
        std::env::set_var("CURSOR_BYOK_DATA_DIR", directory.path());
        (guard, directory)
    }

    fn upstream_config(molten: Option<bool>) -> Value {
        let mut gates = Map::new();
        if let Some(enabled) = molten {
            for name in [
                MOLTEN_AGENTS_WINDOW_GATE,
                MOLTEN_AGENTS_WINDOW_OPEN_BETA_GATE,
            ] {
                gates.insert(djb2(name), json!({"name": djb2(name), "value": enabled}));
            }
        }
        json!({
            "feature_gates": Value::Object(gates),
            "dynamic_configs": {},
            "hash_used": "djb2",
            "user": {"userID": "upstream-account"}
        })
    }

    fn json_response_placeholder() -> proxy::BufferedResponse {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        proxy::BufferedResponse {
            status: StatusCode::OK,
            headers,
            body: Bytes::new(),
        }
    }

    #[test]
    fn recognizes_connect_json_content_types() {
        let mut headers = HeaderMap::new();
        assert!(!uses_json_encoding(&headers));

        for (value, expected) in [
            ("application/json", true),
            ("application/json; charset=utf-8", true),
            ("Application/JSON", true),
            ("application/connect+json", true),
            ("application/proto", false),
            ("application/connect+proto", false),
            ("text/html", false),
        ] {
            headers.insert(header::CONTENT_TYPE, HeaderValue::from_str(value).unwrap());
            assert_eq!(
                uses_json_encoding(&headers),
                expected,
                "content type {value}"
            );
        }
    }

    #[test]
    fn patches_connect_json_bootstrap_and_remembers_molten_gates() {
        let (_guard, directory) = isolated_data_dir();
        let config = upstream_config(Some(true));
        let envelope = json!({
            "config": config.to_string(),
            "generatedAtMs": "1700000000000",
            "unknownField": 7
        });
        let payload = serde_json::to_vec(&envelope).unwrap();

        let patched = patch_json_upstream(&json_response_placeholder(), &payload, false).unwrap();

        let patched: Value = serde_json::from_slice(&patched).unwrap();
        assert_eq!(patched["generatedAtMs"], "1700000000000");
        assert_eq!(patched["unknownField"], 7);
        let config: Value = serde_json::from_str(patched["config"].as_str().unwrap()).unwrap();
        assert_eq!(config["user"]["userID"], "upstream-account");
        assert_eq!(gate_value(&config, "long_running_jobs"), Some(true));
        assert_eq!(gate_value(&config, "agent_host_local_loop"), Some(false));
        assert_eq!(gate_value(&config, MOLTEN_AGENTS_WINDOW_GATE), Some(true));
        assert_eq!(
            load_gate_memory(&directory.path().join(GATE_MEMORY_FILE)),
            Some(GateMemory {
                molten_agents_window: Some(true),
                molten_agents_window_open_beta: Some(true),
            })
        );
    }

    #[test]
    fn patches_framed_connect_json_bootstrap() {
        let (_guard, _directory) = isolated_data_dir();
        let config = upstream_config(Some(true));
        let payload = serde_json::to_vec(&json!({
            "config": config.to_string(),
            "generatedAtMs": "1"
        }))
        .unwrap();
        let framed = frame_payload(&payload);
        let (is_framed, payload) = unary_payload(&framed).unwrap();
        assert!(is_framed);

        let patched = patch_json_upstream(&json_response_placeholder(), payload, true).unwrap();

        let (framed_again, payload) = unary_payload(&patched).unwrap();
        assert!(framed_again);
        let outer: Value = serde_json::from_slice(payload).unwrap();
        let config: Value = serde_json::from_str(outer["config"].as_str().unwrap()).unwrap();
        assert_eq!(gate_value(&config, "long_running_jobs"), Some(true));
        assert_eq!(gate_value(&config, "agent_host_local_loop"), Some(false));
    }

    #[test]
    fn rejects_invalid_connect_json_bootstrap() {
        let response = json_response_placeholder();

        let error = patch_json_upstream(&response, br#"{"generatedAtMs":"1"}"#, false).unwrap_err();
        assert!(
            error.to_string().contains("has no config string"),
            "{error}"
        );
        assert!(
            error.to_string().contains("content_type=application/json"),
            "{error}"
        );

        let error = patch_json_upstream(&response, b"<html>edge error</html>", false).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("invalid Connect-JSON Statsig bootstrap"),
            "{error}"
        );

        let error = patch_json_upstream(&response, br#"{"config":"not json"}"#, false).unwrap_err();
        assert!(
            error.to_string().contains("invalid Statsig bootstrap JSON"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn local_response_matches_request_encoding() {
        let (json, proto) = {
            let (_guard, _directory) = isolated_data_dir();
            (
                local_response(true).unwrap(),
                local_response(false).unwrap(),
            )
        };

        assert_eq!(json.status(), StatusCode::OK);
        assert_eq!(
            json.headers().get(header::CONTENT_TYPE),
            Some(&HeaderValue::from_static("application/json"))
        );
        let body = to_bytes(json.into_body(), usize::MAX).await.unwrap();
        let outer: Value = serde_json::from_slice(&body).unwrap();
        assert!(outer["generatedAtMs"].is_string(), "{outer}");
        let config: Value = serde_json::from_str(outer["config"].as_str().unwrap()).unwrap();
        assert_eq!(gate_value(&config, "long_running_jobs"), Some(true));
        assert_eq!(gate_value(&config, "agent_host_local_loop"), Some(false));
        assert_eq!(config["hash_used"], "djb2");

        assert_eq!(
            proto.headers().get(header::CONTENT_TYPE),
            Some(&HeaderValue::from_static("application/proto"))
        );
        let body = to_bytes(proto.into_body(), usize::MAX).await.unwrap();
        let message = BootstrapStatsigResponse::decode(body.as_ref()).unwrap();
        let config: Value = serde_json::from_str(&message.config).unwrap();
        assert_eq!(gate_value(&config, "long_running_jobs"), Some(true));
        assert_eq!(gate_value(&config, "agent_host_local_loop"), Some(false));
    }
}
