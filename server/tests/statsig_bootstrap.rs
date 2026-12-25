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
    body::{to_bytes, Body},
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
    /// HTTP 200 with a non-protobuf edge error page.
    Garbage,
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
        FakeReply::Garbage => {
            let mut response = Response::new(Body::from("<!DOCTYPE html><html>edge error</html>"));
            response
                .headers_mut()
                .insert(header::CONTENT_TYPE, HeaderValue::from_static("text/html"));
            response
        }
    }
}

fn bootstrap_body(molten: Option<bool>) -> Vec<u8> {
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
    let config = json!({
        "feature_gates": Value::Object(gates),
        "dynamic_configs": {},
        "hash_used": "djb2",
        "user": {"userID": "upstream-account"}
    });
    BootstrapStatsigResponse {
        config: config.to_string(),
        generated_at_ms: 1,
    }
    .encode_to_vec()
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

async fn exchange(replies: Vec<FakeReply>) -> (FakeUpstream, StatusCode, HeaderMap, Value) {
    let (upstream, base) = start_upstream(replies).await;
    let (_directory, app) = test_router(&base).await;
    let response = app
        .oneshot(
            Request::post(BOOTSTRAP_PATH)
                .header(header::CONTENT_TYPE, "application/proto")
                .body(Body::from(Vec::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let message = BootstrapStatsigResponse::decode(body.as_ref()).expect("bootstrap protobuf");
    let config: Value = serde_json::from_str(&message.config).unwrap();
    (upstream, status, headers, config)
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

fn memory_value() -> Value {
    serde_json::from_str(&std::fs::read_to_string(memory_file()).unwrap()).unwrap()
}

#[tokio::test]
async fn statsig_bootstrap_keeps_molten_gates_through_edge_failures() {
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
