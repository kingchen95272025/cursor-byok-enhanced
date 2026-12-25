//! Three-way comparison matrix (issue #62 C1/C5): the same probe group runs
//! through the official direct path, the engine's official passthrough path
//! and the local BYOK path. Uses `router_with_upstream`, the same override the
//! real engine exposes through `CURSOR_BRIDGE_OFFICIAL_UPSTREAM`.
#[path = "support/fixtures.rs"]
mod fixtures;
#[path = "support/mock_provider.rs"]
mod mock_provider;
#[path = "support/nightly.rs"]
mod nightly;

use std::time::{Duration, Instant};

use bytes::BytesMut;
use cursor_server::{
    api::cursor,
    cursor::{
        protocol::connect,
        protocol::proto::{agent::v1 as pb, aiserver::v1 as ai},
    },
    network::NetworkClients,
};
use futures_util::StreamExt;
use prost::Message;
use serde_json::{json, Value};

use self::mock_provider::{MockUpstream, Reply};

fn http1() -> reqwest::Client {
    reqwest::Client::builder()
        .http1_only()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap()
}

fn http_version(response: &reqwest::Response) -> String {
    format!("{:?}", response.version())
}

async fn listen(app: axum::Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{address}")
}

#[derive(Debug)]
struct ByokOutcome {
    text: String,
    terminal: Value,
    http_version: String,
    elapsed: Duration,
}

/// Drives one Run over real HTTP with the Connect protocol (BidiAppend route
/// registration, RunSSE frames, KV blob acknowledgements).
async fn run_byok_http(
    client: &reqwest::Client,
    engine: &str,
    model_hash: &str,
    conversation: &str,
    run_id: &str,
) -> ByokOutcome {
    let started = Instant::now();
    let append = ai::BidiAppendRequest {
        data: String::new(),
        request_id: Some(ai::BidiRequestId {
            request_id: run_id.into(),
        }),
        append_seqno: 0,
        data_binary: nightly::protocol_client_run(
            conversation,
            run_id,
            &format!("{run_id}-user"),
            model_hash,
            "hello",
        )
        .encode_to_vec(),
    };
    let response = client
        .post(format!("{engine}/aiserver.v1.BidiService/BidiAppend"))
        .header("content-type", "application/proto")
        .body(connect::encode_message(&append).unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let response = client
        .post(format!("{engine}/agent.v1.AgentService/RunSSE"))
        .header("content-type", "application/proto")
        .body(
            connect::encode_message(&ai::BidiRequestId {
                request_id: run_id.into(),
            })
            .unwrap(),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let http_version = http_version(&response);
    let mut stream = response.bytes_stream();
    let mut buffer = BytesMut::new();
    let mut seqno = 1i64;
    let mut text = String::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.expect("RunSSE chunk");
        buffer.extend_from_slice(&chunk);
        while let Some((flags, payload)) = connect::take_frame(&mut buffer) {
            if flags & connect::END_STREAM_FLAG != 0 {
                let terminal: Value = serde_json::from_slice(&payload).unwrap_or(Value::Null);
                return ByokOutcome {
                    text,
                    terminal,
                    http_version,
                    elapsed: started.elapsed(),
                };
            }
            let server = pb::AgentServerMessage::decode(payload).unwrap();
            match server.message {
                Some(pb::agent_server_message::Message::KvServerMessage(kv)) => {
                    let ack = ai::BidiAppendRequest {
                        data: String::new(),
                        request_id: Some(ai::BidiRequestId {
                            request_id: run_id.into(),
                        }),
                        append_seqno: seqno,
                        data_binary: nightly::kv_ack(kv.id).encode_to_vec(),
                    };
                    let acknowledged = client
                        .post(format!("{engine}/aiserver.v1.BidiService/BidiAppend"))
                        .header("content-type", "application/proto")
                        .body(connect::encode_message(&ack).unwrap())
                        .send()
                        .await
                        .unwrap();
                    assert_eq!(acknowledged.status(), reqwest::StatusCode::OK);
                    seqno += 1;
                }
                Some(pb::agent_server_message::Message::InteractionUpdate(update)) => {
                    if let Some(pb::interaction_update::Message::TextDelta(delta)) = update.message
                    {
                        text.push_str(&delta.text);
                    }
                }
                _ => {}
            }
        }
    }
    panic!("RunSSE closed without an end-stream frame");
}

fn decode_provider_error_detail(terminal: &Value) -> String {
    use base64::Engine as _;
    let detail = &terminal["error"]["details"][0];
    assert_eq!(detail["type"], "aiserver.v1.ErrorDetails");
    let encoded = detail["value"].as_str().unwrap();
    let decoded = base64::engine::general_purpose::STANDARD_NO_PAD
        .decode(encoded)
        .unwrap();
    ai::ErrorDetails::decode(decoded.as_slice())
        .unwrap()
        .details
        .expect("custom error details")
        .detail
}

#[tokio::test]
async fn three_paths_report_comparable_metrics() {
    // Official upstream stand-in: success (200) then rate limit (429).
    let official = MockUpstream::start().await;
    official.push_reply(Reply::body(200, r#"{"ok":true,"path":"echo"}"#));
    official.push_reply(Reply::body(200, r#"{"ok":true,"path":"echo"}"#));
    official.push_reply(Reply::error(429, "official rate limit"));
    official.push_reply(Reply::error(429, "official rate limit"));

    // Slow official stand-in for the upstream-vs-overhead split.
    let slow_official = MockUpstream::start().await;
    slow_official.push_reply(Reply::stall(Duration::from_millis(80)));

    // BYOK Magpie gateway stand-in: success then 401 rejection.
    let provider_mock = MockUpstream::start().await;
    provider_mock.push_text("byok-three-way-ok");
    provider_mock.push_error(401, "invalid api key");

    let (_directory, store) = fixtures::temp_store().await;
    store
        .replace_bridge_models(&[nightly::responses_model(
            &provider_mock.api_base,
            "nightly/model",
        )])
        .await
        .unwrap();
    let model_hash = store
        .model_by_id("nightly/model")
        .await
        .unwrap()
        .unwrap()
        .model_hash;
    let registry = nightly::http_provider_registry(
        store.clone(),
        Duration::from_secs(30),
        Duration::from_secs(15),
    );
    let clients = NetworkClients::new(store.clone());
    let app =
        cursor::router_with_upstream(registry.clone(), clients, Some(official.base_url.clone()))
            .unwrap();
    let engine = listen(app).await;

    // Engine for the slow path points its official fallback at slow_official.
    let slow_registry = nightly::http_provider_registry(
        store.clone(),
        Duration::from_secs(30),
        Duration::from_secs(15),
    );
    let slow_app = cursor::router_with_upstream(
        slow_registry,
        NetworkClients::new(store.clone()),
        Some(slow_official.base_url.clone()),
    )
    .unwrap();
    let slow_engine = listen(slow_app).await;

    let client = http1();

    // --- Probe group 1: 200 success, same path/query/body through both HTTP paths.
    let direct_ok = client
        .post(format!("{}/probe/echo?tag=alpha", official.base_url))
        .header("x-probe", "1")
        .json(&json!({"probe": 1}))
        .send()
        .await
        .unwrap();
    let direct_ok_status = direct_ok.status().as_u16();
    let direct_ok_version = http_version(&direct_ok);
    let direct_ok_body = direct_ok.text().await.unwrap();

    let pass_ok = client
        .post(format!("{engine}/probe/echo?tag=alpha"))
        .header("x-probe", "1")
        .json(&json!({"probe": 1}))
        .send()
        .await
        .unwrap();
    let pass_ok_status = pass_ok.status().as_u16();
    let pass_ok_version = http_version(&pass_ok);
    let pass_ok_body = pass_ok.text().await.unwrap();
    assert_eq!(direct_ok_status, 200, "direct probe status");
    assert_eq!(pass_ok_status, direct_ok_status);
    assert_eq!(
        pass_ok_body, direct_ok_body,
        "passthrough must relay the body"
    );

    // --- Probe group 2: 429 rate limit is relayed identically.
    let direct_err = client
        .post(format!("{}/probe/error", official.base_url))
        .json(&json!({"probe": "error"}))
        .send()
        .await
        .unwrap();
    let direct_err_status = direct_err.status().as_u16();
    let direct_err_body = direct_err.text().await.unwrap();
    let pass_err = client
        .post(format!("{engine}/probe/error"))
        .json(&json!({"probe": "error"}))
        .send()
        .await
        .unwrap();
    let pass_err_status = pass_err.status().as_u16();
    let pass_err_body = pass_err.text().await.unwrap();
    assert_eq!(direct_err_status, 429);
    assert_eq!(pass_err_status, direct_err_status, "429 must propagate");
    assert_eq!(pass_err_body, direct_err_body, "error body must propagate");

    let recorded = official.requests();
    assert_eq!(
        recorded.len(),
        4,
        "two direct probes and two forwarded probes"
    );
    let forwarded = &recorded[1];
    assert_eq!(forwarded.method, "POST");
    assert_eq!(forwarded.path, "/probe/echo");
    assert_eq!(forwarded.query.as_deref(), Some("tag=alpha"));
    assert_eq!(
        forwarded.headers.get("x-probe").map(String::as_str),
        Some("1")
    );
    assert_eq!(forwarded.body["probe"], json!(1));
    assert_eq!(recorded[3].path, "/probe/error");
    assert_eq!(recorded[3].method, "POST");

    // --- Probe group 3: upstream wait vs passthrough overhead.
    let slow_direct_started = Instant::now();
    let slow_direct = client
        .get(format!("{}/probe/slow", slow_official.base_url))
        .send()
        .await
        .unwrap();
    assert_eq!(slow_direct.status(), 200);
    let slow_direct_body = slow_direct.text().await.unwrap();
    let slow_direct_ms = slow_direct_started.elapsed().as_millis() as i64;

    let slow_pass_started = Instant::now();
    let slow_pass = client
        .get(format!("{slow_engine}/probe/slow"))
        .send()
        .await
        .unwrap();
    assert_eq!(slow_pass.status(), 200);
    let slow_pass_body = slow_pass.text().await.unwrap();
    let slow_pass_ms = slow_pass_started.elapsed().as_millis() as i64;

    assert_eq!(slow_pass_body, slow_direct_body);
    assert!(
        slow_direct_ms >= 70,
        "injected upstream delay: {slow_direct_ms}ms"
    );
    assert!(
        slow_pass_ms >= 70,
        "passthrough waits for the upstream: {slow_pass_ms}ms"
    );
    let overhead_ms = slow_pass_ms - slow_direct_ms;

    // --- BYOK path over real HTTP + Connect frames.
    let byok = run_byok_http(
        &client,
        &engine,
        &model_hash,
        "three-way-conversation",
        "three-way-run",
    )
    .await;
    assert!(byok.terminal.get("error").is_none(), "{:?}", byok.terminal);
    assert_eq!(byok.text, "byok-three-way-ok");

    let provider_requests = provider_mock.requests();
    assert_eq!(provider_requests.len(), 1);
    let tool_names: Vec<String> = provider_requests[0]
        .body
        .get("tools")
        .and_then(Value::as_array)
        .map(|tools| {
            tools
                .iter()
                .filter_map(|tool| tool.get("name").and_then(Value::as_str).map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    for expected in ["Shell", "Read", "Task"] {
        assert!(
            tool_names.iter().any(|name| name == expected),
            "BYOK model request must expose the {expected} tool: {tool_names:?}"
        );
    }

    let calls = store.llm_calls(10).await.unwrap();
    let byok_call = calls
        .iter()
        .find(|call| call.conversation_id == "three-way-conversation")
        .unwrap_or_else(|| {
            panic!(
                "BYOK llm_call row missing; calls: {:?}",
                calls
                    .iter()
                    .map(|call| (
                        call.call_id.as_str(),
                        call.run_id.as_str(),
                        call.conversation_id.as_str(),
                        call.status.as_str()
                    ))
                    .collect::<Vec<_>>()
            )
        });
    assert_eq!(byok_call.status, "completed");
    assert!(
        byok_call.ttfr_ms.is_some(),
        "BYOK first valid response timing"
    );
    assert_eq!(byok_call.http_status, Some(200));

    // --- Error comparison: BYOK 401 fails fast with a classified provider error.
    let byok_error = run_byok_http(
        &client,
        &engine,
        &model_hash,
        "three-way-error-conversation",
        "three-way-error-run",
    )
    .await;
    assert_eq!(byok_error.terminal["error"]["code"], "unavailable");
    let detail = decode_provider_error_detail(&byok_error.terminal);
    assert!(detail.contains("401"), "BYOK 401 detail: {detail}");
    assert_eq!(provider_mock.requests().len(), 2);

    // --- HTTP versions actually reported by each path.
    let runs_probe = client
        .get(format!("{engine}/__byok-api__/runs"))
        .send()
        .await
        .unwrap();
    assert_eq!(runs_probe.status(), 200);
    let engine_http_version = http_version(&runs_probe);

    fixtures::assert_database_integrity(&store).await;
    nightly::write_report(
        "three-way",
        json!({
            "kind": "three-way",
            "scenario": "same probe group across direct / passthrough / byok",
            "paths": {
                "direct": {
                    "status": direct_ok_status,
                    "body": direct_ok_body,
                    "httpVersion": direct_ok_version,
                    "errorStatus": direct_err_status,
                },
                "passthrough": {
                    "status": pass_ok_status,
                    "body": pass_ok_body,
                    "httpVersion": pass_ok_version,
                    "errorStatus": pass_err_status,
                    "forwardedPath": forwarded.path,
                    "forwardedQuery": forwarded.query,
                    "forwardedBody": forwarded.body,
                },
                "byok": {
                    "text": byok.text,
                    "httpVersion": byok.http_version,
                    "elapsedMs": byok.elapsed.as_millis() as u64,
                    "ttfbMs": byok_call.ttfb_ms,
                    "ttfrMs": byok_call.ttfr_ms,
                    "durationMs": byok_call.duration_ms,
                    "tools": tool_names,
                    "toolCount": tool_names.len(),
                    "errorCode": byok_error.terminal["error"]["code"],
                    "errorDetail": detail,
                },
            },
            "timing": {
                "injectedUpstreamMs": 80,
                "directMs": slow_direct_ms,
                "passthroughMs": slow_pass_ms,
                "overheadMs": overhead_ms,
            },
            "httpVersions": {
                "directBackend": direct_ok_version,
                "engineBackend": engine_http_version,
                "byokRun": byok.http_version,
            },
        }),
    );
}
