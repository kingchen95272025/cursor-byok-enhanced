//! End-to-end coverage for the Cursor Statsig bootstrap endpoint (#64).
//!
//! A healthy upstream bootstrap carries the signed-in account's Molten gates
//! (`molten_agents_window` / `molten_agents_window_open_beta`, lookups by their
//! hashed keys). When the upstream intermittently answers 2xx with a body that
//! is not protobuf, the bridge used to fall back to a local bootstrap without
//! those gates, which flipped the client's Agents Window back and forth. These
//! cases pin the retry/compression handling and the remembered gate values.
#[path = "support/fake_provider.rs"]
mod fake_provider;
#[path = "support/fixtures.rs"]
mod fixtures;

use std::{
    collections::VecDeque,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex, OnceLock,
    },
};

use axum::{
    body::{to_bytes, Body, Bytes},
    extract::State,
    http::{header, HeaderMap, HeaderValue, Request, StatusCode},
    response::Response,
    routing::post,
    Router,
};
use cursor_server::{
    api::cursor,
    cursor::{
        prompting::{PromptAssets, PromptCompiler},
        transport::TransportRegistry,
    },
    network::NetworkClients,
};
use prost::Message;
use serde_json::{json, Map, Value};
use tower::ServiceExt;

const BOOTSTRAP_PATH: &str = "/aiserver.v1.AnalyticsService/BootstrapStatsig";
const MOLTEN_GATE: &str = "molten_agents_window";
const MOLTEN_GATE_KEY: &str = "754718933";
const MOLTEN_OPEN_BETA_GATE: &str = "molten_agents_window_open_beta";
const MOLTEN_OPEN_BETA_KEY: &str = "2020266971";
const GATE_MEMORY_FILE: &str = "statsig-gate-memory.json";

#[derive(Clone, PartialEq, Message)]
struct BootstrapStatsigResponse {
    #[prost(string, tag = "1")]
    config: String,
    #[prost(uint64, tag = "2")]
    generated_at_ms: u64,
}

#[derive(Clone)]
enum FakeReply {
    /// Protobuf bootstrap whose Molten gates carry `molten` (absent when None).
    /// `encoding` compresses the body and sets `Content-Encoding`.
    Bootstrap {
        molten: Option<bool>,
        encoding: Option<&'static str>,
    },
    /// Connect-JSON bootstrap as Molten's JSON request receives it.
    JsonBootstrap {
        molten: Option<bool>,
        encoding: Option<&'static str>,
    },
    /// HTTP 200 with a non-protobuf edge error page.
    Garbage,
}

/// Encoding of the client's `BootstrapStatsig` request: the built-in window
/// speaks protobuf, the Molten Agents Window speaks Connect-JSON.
#[derive(Clone, Copy)]
enum ConnectFormat {
    Proto,
    Json,
}

impl ConnectFormat {
    fn content_type(self) -> &'static str {
        match self {
            ConnectFormat::Proto => "application/proto",
            ConnectFormat::Json => "application/json",
        }
    }

    fn request_body(self) -> &'static str {
        match self {
            ConnectFormat::Proto => "",
            ConnectFormat::Json => "{}",
        }
    }
}

#[derive(Clone)]
struct FakeUpstream {
    replies: Arc<Mutex<VecDeque<FakeReply>>>,
    calls: Arc<AtomicUsize>,
}

async fn handle(State(state): State<FakeUpstream>) -> Response<Body> {
    state.calls.fetch_add(1, Ordering::SeqCst);
    let reply = state
        .replies
        .lock()
        .unwrap()
        .pop_front()
        .unwrap_or(FakeReply::Garbage);
    match reply {
        FakeReply::Bootstrap { molten, encoding } => {
            let mut body = bootstrap_body(molten);
            if let Some(encoding) = encoding {
                body = compress(encoding, &body);
            }
            let mut response = Response::new(Body::from(body));
            response.headers_mut().insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/proto"),
            );
            if let Some(encoding) = encoding {
                response.headers_mut().insert(
                    header::CONTENT_ENCODING,
                    HeaderValue::from_str(encoding).unwrap(),
                );
            }
            response
        }
        FakeReply::JsonBootstrap { molten, encoding } => {
            let mut body = json_bootstrap_body(molten);
            if let Some(encoding) = encoding {
                body = compress(encoding, &body);
            }
            let mut response = Response::new(Body::from(body));
            response.headers_mut().insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            );
            if let Some(encoding) = encoding {
                response.headers_mut().insert(
                    header::CONTENT_ENCODING,
                    HeaderValue::from_str(encoding).unwrap(),
                );
            }
            response
        }
        FakeReply::Garbage => {
            let mut response = Response::new(Body::from("<!DOCTYPE html><html>edge error</html>"));
            response
                .headers_mut()
                .insert(header::CONTENT_TYPE, HeaderValue::from_static("text/html"));
            response
        }
    }
}

fn upstream_config(molten: Option<bool>) -> Value {
    let mut gates = Map::new();
    if let Some(enabled) = molten {
        gates.insert(
            MOLTEN_GATE_KEY.into(),
            json!({"name": MOLTEN_GATE_KEY, "value": enabled}),
        );
        gates.insert(
            MOLTEN_OPEN_BETA_KEY.into(),
            json!({"name": MOLTEN_OPEN_BETA_KEY, "value": enabled}),
        );
    }
    json!({
        "feature_gates": Value::Object(gates),
        "dynamic_configs": {},
        "hash_used": "djb2",
        "user": {"userID": "upstream-account"}
    })
}

fn bootstrap_body(molten: Option<bool>) -> Vec<u8> {
    BootstrapStatsigResponse {
        config: upstream_config(molten).to_string(),
        generated_at_ms: 1,
    }
    .encode_to_vec()
}

/// Connect-JSON unary reply: `{"config": "<escaped Statsig config>",
/// "generatedAtMs": "<uint64 as proto3 JSON string>"}`.
fn json_bootstrap_body(molten: Option<bool>) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "config": upstream_config(molten).to_string(),
        "generatedAtMs": "1700000000000"
    }))
    .unwrap()
}

fn compress(encoding: &str, payload: &[u8]) -> Vec<u8> {
    use std::io::Write as _;
    match encoding {
        "gzip" => {
            let mut encoder =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            encoder.write_all(payload).unwrap();
            encoder.finish().unwrap()
        }
        other => panic!("unsupported test encoding {other}"),
    }
}

fn isolated_data_dir() -> PathBuf {
    static DIR: OnceLock<tempfile::TempDir> = OnceLock::new();
    DIR.get_or_init(|| {
        let directory = tempfile::tempdir().unwrap();
        std::env::set_var("CURSOR_BYOK_DATA_DIR", directory.path());
        directory
    })
    .path()
    .to_path_buf()
}

fn test_assets() -> PromptCompiler {
    let assets = PromptAssets::load(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    PromptCompiler::new(assets)
}

async fn start_upstream(replies: Vec<FakeReply>) -> (FakeUpstream, String) {
    let state = FakeUpstream {
        replies: Arc::new(Mutex::new(replies.into())),
        calls: Arc::new(AtomicUsize::new(0)),
    };
    let router = Router::new()
        .route(BOOTSTRAP_PATH, post(handle))
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (state, format!("http://{address}"))
}

async fn test_router(upstream: &str) -> (tempfile::TempDir, Router) {
    isolated_data_dir();
    let (directory, store) = fixtures::temp_store().await;
    let provider = fake_provider::FakeProvider::default();
    let clients = NetworkClients::new(store.clone());
    let registry = TransportRegistry::new(store, Arc::new(provider), test_assets());
    let app = cursor::router_with_upstream(registry, clients, Some(upstream.to_owned())).unwrap();
    (directory, app)
}

async fn exchange_format(
    format: ConnectFormat,
    replies: Vec<FakeReply>,
) -> (FakeUpstream, StatusCode, HeaderMap, Bytes) {
    let (upstream, base) = start_upstream(replies).await;
    let (_directory, app) = test_router(&base).await;
    let response = app
        .oneshot(
            Request::post(BOOTSTRAP_PATH)
                .header(header::CONTENT_TYPE, format.content_type())
                .body(Body::from(format.request_body()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (upstream, status, headers, body)
}

async fn exchange(replies: Vec<FakeReply>) -> (FakeUpstream, StatusCode, HeaderMap, Value) {
    let (upstream, status, headers, body) = exchange_format(ConnectFormat::Proto, replies).await;
    let message = BootstrapStatsigResponse::decode(body.as_ref()).expect("bootstrap protobuf");
    let config: Value = serde_json::from_str(&message.config).unwrap();
    (upstream, status, headers, config)
}

/// Parses a Connect-JSON bootstrap reply into `(outer JSON, Statsig config)`.
fn parse_json_reply(body: &Bytes) -> (Value, Value) {
    let outer: Value = serde_json::from_slice(body).expect("Connect-JSON bootstrap body");
    let raw_config = outer["config"]
        .as_str()
        .expect("Connect-JSON config string");
    (outer.clone(), serde_json::from_str(raw_config).unwrap())
}

fn gate_value(config: &Value, key: &str) -> Option<Value> {
    config.get("feature_gates")?.get(key)?.get("value").cloned()
}

/// Upstream bootstraps carry the Molten gates only under their hashed lookup
/// keys; the patch keeps that shape.
fn assert_molten_upstream(config: &Value, expected: bool) {
    for key in [MOLTEN_GATE_KEY, MOLTEN_OPEN_BETA_KEY] {
        assert_eq!(
            gate_value(config, key),
            Some(Value::Bool(expected)),
            "hashed gate {key}"
        );
    }
}

/// The local fallback publishes both the canonical and hashed keys.
fn assert_molten_local(config: &Value, expected: bool) {
    for key in [
        MOLTEN_GATE,
        MOLTEN_GATE_KEY,
        MOLTEN_OPEN_BETA_GATE,
        MOLTEN_OPEN_BETA_KEY,
    ] {
        assert_eq!(
            gate_value(config, key),
            Some(Value::Bool(expected)),
            "gate {key}"
        );
    }
}

fn assert_no_molten(config: &Value) {
    for key in [
        MOLTEN_GATE,
        MOLTEN_GATE_KEY,
        MOLTEN_OPEN_BETA_GATE,
        MOLTEN_OPEN_BETA_KEY,
    ] {
        assert!(
            config["feature_gates"].get(key).is_none(),
            "gate {key} should stay absent"
        );
    }
}

fn memory_file() -> PathBuf {
    isolated_data_dir().join(GATE_MEMORY_FILE)
}

/// Every case shares one temporary data directory and gate-memory file, so
/// they run one at a time.
async fn test_lock() -> tokio::sync::MutexGuard<'static, ()> {
    static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    LOCK.lock().await
}

fn memory_value() -> Value {
    serde_json::from_str(&std::fs::read_to_string(memory_file()).unwrap()).unwrap()
}

#[tokio::test]
async fn statsig_bootstrap_keeps_molten_gates_through_edge_failures() {
    let _guard = test_lock().await;
    let _ = std::fs::remove_file(memory_file());

    // Healthy upstream: the response is patched as before and the Molten gate
    // values land in the gate memory file.
    let (upstream, status, _headers, config) = exchange(vec![FakeReply::Bootstrap {
        molten: Some(true),
        encoding: None,
    }])
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(upstream.calls.load(Ordering::SeqCst), 1);
    assert_molten_upstream(&config, true);
    assert_eq!(
        gate_value(&config, "long_running_jobs"),
        Some(Value::Bool(true))
    );
    assert_eq!(config["user"]["userID"], "upstream-account");
    assert_eq!(
        memory_value(),
        json!({
            "molten_agents_window": true,
            "molten_agents_window_open_beta": true
        })
    );

    // An undecodable upstream reply is retried once; the second reply wins.
    let (upstream, status, _headers, config) = exchange(vec![
        FakeReply::Garbage,
        FakeReply::Bootstrap {
            molten: Some(true),
            encoding: None,
        },
    ])
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(upstream.calls.load(Ordering::SeqCst), 2);
    assert_molten_upstream(&config, true);
    assert_eq!(config["user"]["userID"], "upstream-account");

    // Two undecodable replies fall back to the local bootstrap, which keeps the
    // remembered Molten gates so the window does not flip back.
    let (upstream, status, _headers, config) =
        exchange(vec![FakeReply::Garbage, FakeReply::Garbage]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(upstream.calls.load(Ordering::SeqCst), 2);
    assert_eq!(config["user"]["userID"], "local_ultra");
    assert_molten_local(&config, true);
    assert_eq!(
        gate_value(&config, "long_running_jobs"),
        Some(Value::Bool(true))
    );
    assert_eq!(
        gate_value(&config, "agent_host_local_loop"),
        Some(Value::Bool(false))
    );

    // A gzip-compressed upstream body (despite the identity request) is
    // decoded, patched and returned without the stale encoding header.
    let (upstream, status, headers, config) = exchange(vec![FakeReply::Bootstrap {
        molten: Some(true),
        encoding: Some("gzip"),
    }])
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(upstream.calls.load(Ordering::SeqCst), 1);
    assert_molten_upstream(&config, true);
    assert_eq!(config["user"]["userID"], "upstream-account");
    assert!(headers.get(header::CONTENT_ENCODING).is_none());

    // Without any remembered values a local fallback stays exactly as before
    // (no Molten gates injected for virtual accounts or first launches).
    std::fs::remove_file(memory_file()).unwrap();
    let (_upstream, status, _headers, config) =
        exchange(vec![FakeReply::Garbage, FakeReply::Garbage]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(config["user"]["userID"], "local_ultra");
    assert_no_molten(&config);

    // An upstream that reports the gates off updates the memory, so the next
    // local fallback also keeps them off instead of forcing Molten on.
    let (_upstream, status, _headers, config) = exchange(vec![FakeReply::Bootstrap {
        molten: Some(false),
        encoding: None,
    }])
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_molten_upstream(&config, false);
    assert_eq!(
        memory_value(),
        json!({
            "molten_agents_window": false,
            "molten_agents_window_open_beta": false
        })
    );

    let (_upstream, status, _headers, config) =
        exchange(vec![FakeReply::Garbage, FakeReply::Garbage]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(config["user"]["userID"], "local_ultra");
    assert_molten_local(&config, false);
}

#[tokio::test]
async fn connect_json_bootstrap_is_patched_and_remembers_molten_gates() {
    let _guard = test_lock().await;
    let _ = std::fs::remove_file(memory_file());

    // Molten's Connect-JSON request gets a Connect-JSON reply patched in place,
    // and the reply seeds the gate memory (previously every JSON reply failed
    // protobuf decoding, so the memory was never written).
    let (upstream, status, headers, body) = exchange_format(
        ConnectFormat::Json,
        vec![FakeReply::JsonBootstrap {
            molten: Some(true),
            encoding: None,
        }],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(upstream.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        headers.get(header::CONTENT_TYPE),
        Some(&HeaderValue::from_static("application/json"))
    );
    let (outer, config) = parse_json_reply(&body);
    assert_eq!(outer["generatedAtMs"], "1700000000000");
    assert_molten_upstream(&config, true);
    assert_eq!(
        gate_value(&config, "long_running_jobs"),
        Some(Value::Bool(true))
    );
    assert_eq!(
        gate_value(&config, "agent_host_local_loop"),
        Some(Value::Bool(false))
    );
    assert_eq!(config["user"]["userID"], "upstream-account");
    assert_eq!(
        memory_value(),
        json!({
            "molten_agents_window": true,
            "molten_agents_window_open_beta": true
        })
    );

    // A gzip-compressed JSON reply is decoded, patched and returned without the
    // stale encoding header.
    let (upstream, status, headers, body) = exchange_format(
        ConnectFormat::Json,
        vec![FakeReply::JsonBootstrap {
            molten: Some(true),
            encoding: Some("gzip"),
        }],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(upstream.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        headers.get(header::CONTENT_TYPE),
        Some(&HeaderValue::from_static("application/json"))
    );
    assert!(headers.get(header::CONTENT_ENCODING).is_none());
    let (_outer, config) = parse_json_reply(&body);
    assert_molten_upstream(&config, true);
    assert_eq!(config["user"]["userID"], "upstream-account");

    // An upstream JSON reply turning the gates off updates the memory, so the
    // next JSON local fallback also keeps them off.
    let (_upstream, status, _headers, body) = exchange_format(
        ConnectFormat::Json,
        vec![FakeReply::JsonBootstrap {
            molten: Some(false),
            encoding: None,
        }],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (_outer, config) = parse_json_reply(&body);
    assert_molten_upstream(&config, false);
    assert_eq!(
        memory_value(),
        json!({
            "molten_agents_window": false,
            "molten_agents_window_open_beta": false
        })
    );
}

#[tokio::test]
async fn connect_json_local_fallback_keeps_encoding_and_molten_gates() {
    let _guard = test_lock().await;
    let _ = std::fs::remove_file(memory_file());

    // Healthy JSON reply first: seeds the memory through the JSON path.
    let (_upstream, status, _headers, _body) = exchange_format(
        ConnectFormat::Json,
        vec![FakeReply::JsonBootstrap {
            molten: Some(true),
            encoding: None,
        }],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        memory_value(),
        json!({
            "molten_agents_window": true,
            "molten_agents_window_open_beta": true
        })
    );

    // Two undecodable replies exhaust the retry and fall back to the local
    // bootstrap in Connect-JSON (matching the request encoding), keeping the
    // remembered Molten gates.
    let (upstream, status, headers, body) = exchange_format(
        ConnectFormat::Json,
        vec![FakeReply::Garbage, FakeReply::Garbage],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(upstream.calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        headers.get(header::CONTENT_TYPE),
        Some(&HeaderValue::from_static("application/json"))
    );
    let (outer, config) = parse_json_reply(&body);
    assert!(outer["generatedAtMs"].is_string(), "{outer}");
    assert_eq!(config["user"]["userID"], "local_ultra");
    assert_molten_local(&config, true);
    assert_eq!(
        gate_value(&config, "long_running_jobs"),
        Some(Value::Bool(true))
    );
    assert_eq!(
        gate_value(&config, "agent_host_local_loop"),
        Some(Value::Bool(false))
    );
}

#[tokio::test]
async fn unreachable_upstream_falls_back_in_request_encoding() {
    let _guard = test_lock().await;
    let _ = std::fs::remove_file(memory_file());

    // Seed the gate memory through a healthy JSON reply, then point the bridge
    // at a closed loopback port: a temporary network failure (mileswild's
    // report) must keep the remembered gates and reply in each request's own
    // encoding.
    let (_upstream, status, _headers, _body) = exchange_format(
        ConnectFormat::Json,
        vec![FakeReply::JsonBootstrap {
            molten: Some(true),
            encoding: None,
        }],
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let (_directory, app) = test_router(&format!("http://{address}")).await;

    let response = app
        .clone()
        .oneshot(
            Request::post(BOOTSTRAP_PATH)
                .header(header::CONTENT_TYPE, ConnectFormat::Json.content_type())
                .body(Body::from(ConnectFormat::Json.request_body()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get(header::CONTENT_TYPE),
        Some(&HeaderValue::from_static("application/json"))
    );
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let (_outer, config) = parse_json_reply(&body);
    assert_eq!(config["user"]["userID"], "local_ultra");
    assert_molten_local(&config, true);

    let response = app
        .oneshot(
            Request::post(BOOTSTRAP_PATH)
                .header(header::CONTENT_TYPE, ConnectFormat::Proto.content_type())
                .body(Body::from(ConnectFormat::Proto.request_body()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get(header::CONTENT_TYPE),
        Some(&HeaderValue::from_static("application/proto"))
    );
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let message = BootstrapStatsigResponse::decode(body.as_ref()).expect("bootstrap protobuf");
    let config: Value = serde_json::from_str(&message.config).unwrap();
    assert_eq!(config["user"]["userID"], "local_ultra");
    assert_molten_local(&config, true);
}
