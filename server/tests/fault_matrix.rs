//! Fault-injection matrix for provider failures (issue #62 C3/C4).
//!
//! The fast cases drive the real `ProviderRouter` against a local SSE mock
//! upstream so request deadlines, the idle watchdog and the `llm_calls` timing
//! columns are exercised over real HTTP without real network access. Cases
//! that need the engine's 5s retry backoff are `#[ignore]` and run in the
//! nightly workflow via `cargo test -p cursor-server -- --ignored`.
#[path = "support/fixtures.rs"]
mod fixtures;
#[path = "support/mock_provider.rs"]
mod mock_provider;
#[path = "support/nightly.rs"]
mod nightly;

use std::time::{Duration, Instant};

use base64::Engine as _;
use cursor_server::{
    cursor::{protocol::proto::aiserver::v1 as ai, TransportCommand, TransportRegistry},
    model::{
        ContentPart, LlmCallSummary, ModelInvocation, ModelRequest, ModelSpec, ProjectedContent,
        ProjectedMessage, PromptSpec, Role,
    },
    provider::{ModelEvent, Provider, ProviderRouter},
    store::Store,
    Error,
};
use futures_util::StreamExt;
use prost::Message;
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use self::mock_provider::{responses_text_steps, usage_only_steps, MockUpstream, Reply, Step};
use self::nightly::{collect_run, write_report, RunOutcome};

async fn setup_store(upstream: &MockUpstream) -> (tempfile::TempDir, Store, String) {
    let (directory, store) = fixtures::temp_store().await;
    store
        .replace_bridge_models(&[nightly::responses_model(
            &upstream.api_base,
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
    (directory, store, model_hash)
}

async fn setup_router(
    upstream: &MockUpstream,
    request_timeout: Duration,
    idle: Duration,
) -> (tempfile::TempDir, Store, String, TransportRegistry) {
    let (directory, store, model_hash) = setup_store(upstream).await;
    let registry = nightly::http_provider_registry(store.clone(), request_timeout, idle);
    (directory, store, model_hash, registry)
}

fn invocation(model_id: &str, call_id: &str) -> ModelInvocation {
    ModelInvocation {
        call_id: call_id.into(),
        run_id: call_id.into(),
        conversation_id: "nightly-conversation".into(),
        provider_call_index: 0,
        request: ModelRequest {
            prompt: PromptSpec {
                instructions: "nightly fault matrix".into(),
                tools: Vec::new(),
            },
            model: ModelSpec::new(model_id),
            history: vec![ProjectedMessage {
                message_id: "nightly-user".into(),
                role: Role::User,
                content: ProjectedContent::Parts(vec![ContentPart::Text {
                    text: "hello".into(),
                }]),
            }],
        },
    }
}

async fn consume(
    provider: &ProviderRouter,
    invocation: ModelInvocation,
) -> (Vec<Result<ModelEvent, Error>>, Duration) {
    let started = Instant::now();
    let events = provider
        .stream(invocation, CancellationToken::new())
        .collect::<Vec<_>>()
        .await;
    (events, started.elapsed())
}

async fn wait_call(store: &Store, call_id: &str) -> LlmCallSummary {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if let Some(call) = store.llm_call(call_id).await.unwrap() {
            if call.status != "running" {
                return call;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "llm_call {call_id} did not settle"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn error_detail(terminal: &Value) -> ai::CustomErrorDetails {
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
}

async fn run_request(
    registry: &TransportRegistry,
    upstream: &MockUpstream,
    request_id: &str,
    model_hash: &str,
) -> (RunOutcome, Duration) {
    let handle = registry.get_or_create(request_id).await.unwrap();
    let mut output = handle.subscribe();
    let mut seqno = 1i64;
    handle
        .command(TransportCommand::Append {
            seqno: 0,
            message: Box::new(nightly::protocol_client_run(
                &format!("{request_id}-conversation"),
                request_id,
                &format!("{request_id}-user"),
                model_hash,
                "hello",
            )),
        })
        .await
        .unwrap();
    let started = Instant::now();
    let outcome = collect_run(&handle, &mut output, &mut seqno, Duration::from_secs(90)).await;
    let elapsed = started.elapsed();
    let _ = upstream;
    (outcome, elapsed)
}

#[tokio::test]
async fn non_retryable_statuses_fail_fast_without_retry() {
    let mut samples = Vec::new();
    for status in [401_u16, 403, 404, 422] {
        let upstream = MockUpstream::start().await;
        upstream.push_error(status, "injected rejection");
        let (_directory, store, model_hash, registry) =
            setup_router(&upstream, Duration::from_secs(30), Duration::from_secs(15)).await;
        let (outcome, elapsed) = run_request(
            &registry,
            &upstream,
            &format!("reject-{status}"),
            &model_hash,
        )
        .await;
        assert!(outcome.is_error(), "{status} must fail");
        assert_eq!(outcome.error_code.as_deref(), Some("unavailable"));
        assert!(outcome.text.is_empty());
        let detail = error_detail(&outcome.terminal);
        assert_eq!(detail.title, "Provider Error");
        assert!(
            detail.detail.contains(&status.to_string()),
            "{status} must be visible: {}",
            detail.detail
        );
        assert_eq!(upstream.hits(), 1, "{status} must not retry: hit count");
        assert!(elapsed < Duration::from_secs(3), "{status} must fail fast");
        let calls = store.llm_calls(10).await.unwrap();
        assert_eq!(calls.len(), 1, "{status} must record one attempt");
        assert_eq!(calls[0].status, "error");
        assert_eq!(calls[0].http_status, Some(status as i64));
        assert!(calls[0].ttfr_ms.is_none());
        fixtures::assert_database_integrity(&store).await;
        samples.push(json!({
            "status": status,
            "hits": upstream.hits(),
            "elapsedMs": elapsed.as_millis() as u64,
            "errorTitle": detail.title,
            "httpStatus": calls[0].http_status,
        }));
    }
    write_report(
        "fault-matrix-non-retryable",
        json!({"kind": "injection", "scenario": "non-retryable statuses", "samples": samples}),
    );
}

#[tokio::test]
#[ignore = "nightly: real 5s retry backoff"]
async fn retryable_statuses_retry_once_and_recover() {
    let mut samples = Vec::new();
    for status in [408_u16, 429, 500, 502, 503] {
        let upstream = MockUpstream::start().await;
        upstream.push_error(status, "injected transient failure");
        upstream.push_text(&format!("recovered-{status}"));
        let (_directory, store, model_hash, registry) =
            setup_router(&upstream, Duration::from_secs(30), Duration::from_secs(15)).await;
        let (outcome, elapsed) = run_request(
            &registry,
            &upstream,
            &format!("retry-{status}"),
            &model_hash,
        )
        .await;
        assert!(
            !outcome.is_error(),
            "{status} must recover: {:?}",
            outcome.terminal
        );
        assert_eq!(outcome.text, format!("recovered-{status}"));
        assert_eq!(upstream.hits(), 2, "{status} must retry exactly once");
        assert!(
            elapsed >= Duration::from_millis(4500),
            "{status} must wait the 5s backoff, elapsed {elapsed:?}"
        );
        let mut calls = store.llm_calls(10).await.unwrap();
        calls.sort_by_key(|call| call.created_at_ms);
        assert_eq!(calls.len(), 2, "{status} must record both attempts");
        assert_eq!(calls[0].status, "error");
        assert_eq!(calls[0].http_status, Some(status as i64));
        assert_eq!(calls[1].status, "completed");
        assert_eq!(calls[1].http_status, Some(200));
        fixtures::assert_database_integrity(&store).await;
        samples.push(json!({
            "status": status,
            "hits": upstream.hits(),
            "elapsedMs": elapsed.as_millis() as u64,
            "attempts": calls.len(),
            "ttfrMs": calls[1].ttfr_ms,
        }));
    }
    write_report(
        "fault-matrix-retryable",
        json!({"kind": "injection", "scenario": "retryable statuses", "samples": samples}),
    );
}

#[tokio::test]
#[ignore = "nightly: real 5s retry backoff"]
async fn persistent_server_error_stops_after_max_retries() {
    let upstream = MockUpstream::start().await;
    upstream.push_error(503, "upstream still unavailable");
    let (_directory, store, model_hash, registry) =
        setup_router(&upstream, Duration::from_secs(30), Duration::from_secs(15)).await;
    let (outcome, elapsed) = run_request(&registry, &upstream, "persistent-503", &model_hash).await;
    assert!(outcome.is_error());
    assert_eq!(outcome.error_code.as_deref(), Some("unavailable"));
    let detail = error_detail(&outcome.terminal);
    assert_eq!(detail.title, "Provider Error");
    assert!(detail.detail.contains("503"), "{}", detail.detail);
    // One initial attempt plus MAX_MODEL_RETRIES (8) retries.
    assert_eq!(upstream.hits(), 9, "one initial attempt plus eight retries");
    assert!(
        elapsed >= Duration::from_secs(35),
        "retries must be spaced by the 5s backoff, elapsed {elapsed:?}"
    );
    let calls = store.llm_calls(20).await.unwrap();
    assert_eq!(calls.len(), 9, "every attempt must be recorded");
    assert!(calls.iter().all(|call| call.status == "error"));
    assert!(calls.iter().all(|call| call.ttfr_ms.is_none()));
    fixtures::assert_database_integrity(&store).await;
    write_report(
        "fault-matrix-retry-limit",
        json!({
            "kind": "injection",
            "scenario": "persistent 503 stops after max retries",
            "samples": [{
                "hits": upstream.hits(),
                "elapsedMs": elapsed.as_millis() as u64,
                "attempts": calls.len(),
                "errorTitle": detail.title,
            }],
        }),
    );
}

#[tokio::test]
#[ignore = "nightly: real 5s retry backoff"]
async fn mid_stream_disconnect_retries_and_keeps_partial_visible() {
    let upstream = MockUpstream::start().await;
    upstream.push_reply(Reply::stream(vec![
        Step::Data(json!({"type": "response.output_text.delta", "delta": "partial "})),
        Step::Sleep(Duration::from_millis(100)),
        Step::Disconnect,
    ]));
    upstream.push_text("recovered");
    let (_directory, store, model_hash, registry) =
        setup_router(&upstream, Duration::from_secs(30), Duration::from_secs(15)).await;
    let (outcome, elapsed) =
        run_request(&registry, &upstream, "mid-stream-disconnect", &model_hash).await;
    assert!(!outcome.is_error(), "{:?}", outcome.terminal);
    assert_eq!(
        outcome.text, "partial recovered",
        "partial output stays visible across the retry"
    );
    assert_eq!(upstream.hits(), 2, "the disconnect must be retried once");
    assert!(elapsed >= Duration::from_millis(4500));
    let mut calls = store.llm_calls(10).await.unwrap();
    calls.sort_by_key(|call| call.created_at_ms);
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].status, "error");
    assert!(
        calls[0].ttfr_ms.is_some(),
        "partial text is a valid response"
    );
    assert_eq!(calls[1].status, "completed");
    let messages = store
        .load_current_messages(&cursor_server::model::ConversationId::new(
            "mid-stream-disconnect-conversation",
        ))
        .await
        .unwrap();
    assert!(
        messages.iter().any(|message| matches!(
            &message.content,
            cursor_server::model::MessageContent::Assistant { text, .. } if text == "recovered"
        )),
        "only the successful attempt is persisted"
    );
    fixtures::assert_database_integrity(&store).await;
    write_report(
        "fault-matrix-disconnect",
        json!({
            "kind": "injection",
            "scenario": "mid-stream disconnect retries once",
            "samples": [{
                "hits": upstream.hits(),
                "elapsedMs": elapsed.as_millis() as u64,
                "partialVisible": outcome.text,
                "firstTtfrMs": calls[0].ttfr_ms,
            }],
        }),
    );
}

#[tokio::test]
async fn no_first_packet_times_out_at_the_request_deadline() {
    let upstream = MockUpstream::start().await;
    upstream.push_reply(Reply::stall(Duration::from_secs(5)));
    let (_directory, store, model_hash) = setup_store(&upstream).await;
    let provider =
        nightly::http_provider(&store, Duration::from_millis(250), Duration::from_secs(10));
    let (events, elapsed) = consume(&provider, invocation(&model_hash, "no-first-packet")).await;
    let error = events
        .iter()
        .find_map(|event| event.as_ref().err())
        .expect("the stalled upstream must fail");
    assert!(
        elapsed >= Duration::from_millis(200) && elapsed < Duration::from_secs(2),
        "the request deadline must bound the wait, elapsed {elapsed:?}"
    );
    let call = wait_call(&store, "no-first-packet").await;
    assert_eq!(call.status, "error");
    assert!(call.ttfr_ms.is_none(), "no valid response was received");
    assert!(call.ttfb_ms.is_none(), "no response headers arrived");
    assert!(call.http_status.is_none());
    write_report(
        "fault-matrix-no-first-packet",
        json!({
            "kind": "injection",
            "scenario": "no first packet times out at the request deadline",
            "samples": [{
                "elapsedMs": elapsed.as_millis() as u64,
                "error": error.to_string(),
                "llmStatus": call.status,
                "ttfrMs": call.ttfr_ms,
                "ttfbMs": call.ttfb_ms,
            }],
        }),
    );
}

#[tokio::test]
async fn heartbeat_only_stream_is_bounded_by_the_idle_timeout() {
    let upstream = MockUpstream::start().await;
    let mut steps = Vec::new();
    for _ in 0..40 {
        steps.push(Step::Sleep(Duration::from_millis(40)));
        steps.push(Step::Comment("keep-alive".into()));
    }
    steps.extend(responses_text_steps("never reached"));
    upstream.push_reply(Reply::stream(steps));
    let (_directory, store, model_hash) = setup_store(&upstream).await;
    let provider =
        nightly::http_provider(&store, Duration::from_secs(5), Duration::from_millis(250));
    let (events, elapsed) = consume(&provider, invocation(&model_hash, "heartbeat-only")).await;
    let error = events
        .iter()
        .find_map(|event| event.as_ref().err())
        .expect("a heartbeat-only stream must time out");
    assert!(
        elapsed >= Duration::from_millis(200) && elapsed < Duration::from_secs(3),
        "the idle watchdog must bound the wait, elapsed {elapsed:?}"
    );
    assert!(
        !events.iter().any(|event| matches!(
            event,
            Ok(ModelEvent::TextDelta(_)
                | ModelEvent::ThinkingDelta(_)
                | ModelEvent::ToolCallStart { .. })
        )),
        "heartbeats must not produce content events"
    );
    let call = wait_call(&store, "heartbeat-only").await;
    assert_eq!(call.status, "error");
    assert!(
        call.ttfb_ms.is_some(),
        "headers arrived, only heartbeats followed"
    );
    assert!(
        call.ttfr_ms.is_none(),
        "heartbeats are not a valid response"
    );
    assert!(call.first_valid_response_at_ms.is_none());
    write_report(
        "fault-matrix-heartbeat-only",
        json!({
            "kind": "injection",
            "scenario": "heartbeat-only stream hits the idle timeout",
            "samples": [{
                "elapsedMs": elapsed.as_millis() as u64,
                "error": error.to_string(),
                "ttfbMs": call.ttfb_ms,
                "ttfrMs": call.ttfr_ms,
                "responseBytes": call.response_bytes,
            }],
        }),
    );
}

#[tokio::test]
async fn heartbeat_does_not_count_toward_first_valid_response() {
    let upstream = MockUpstream::start().await;
    let mut steps = vec![Step::Comment("keep-alive".into())];
    steps.push(Step::Sleep(Duration::from_millis(300)));
    steps.extend(responses_text_steps("hello"));
    upstream.push_reply(Reply::stream(steps));
    let (_directory, store, model_hash) = setup_store(&upstream).await;
    let provider = nightly::http_provider(&store, Duration::from_secs(10), Duration::from_secs(2));
    let (events, elapsed) =
        consume(&provider, invocation(&model_hash, "heartbeat-then-text")).await;
    assert!(
        !events.iter().any(Result::is_err),
        "heartbeat then text must succeed: {events:?}"
    );
    let text: String = events
        .iter()
        .filter_map(|event| match event {
            Ok(ModelEvent::TextDelta(delta)) => Some(delta.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(text, "hello");
    let call = wait_call(&store, "heartbeat-then-text").await;
    assert_eq!(call.status, "completed");
    let ttfb = call.ttfb_ms.expect("response headers timing");
    let ttfr = call.ttfr_ms.expect("first valid response timing");
    let ttft = call.ttft_ms.expect("first text timing");
    assert!(
        ttfb < 250,
        "headers arrived before the heartbeat wait: {ttfb}ms"
    );
    assert!(
        ttfr >= 280,
        "the 300ms heartbeat wait must not be counted as a valid response: ttfr {ttfr}ms"
    );
    assert!(
        ttft >= 280,
        "first text waits for the delayed delta: {ttft}ms"
    );
    assert!(
        ttfr <= elapsed.as_millis() as i64 + 1000,
        "ttfr must stay within the request duration"
    );
    write_report(
        "fault-matrix-heartbeat-ttfr",
        json!({
            "kind": "timing",
            "scenario": "heartbeat excluded from first valid response",
            "samples": [{
                "injectedHeartbeatMs": 300,
                "ttfbMs": call.ttfb_ms,
                "ttfrMs": call.ttfr_ms,
                "ttftMs": call.ttft_ms,
                "durationMs": call.duration_ms,
                "elapsedMs": elapsed.as_millis() as u64,
            }],
        }),
    );
}

#[tokio::test]
async fn usage_and_done_only_produces_no_valid_response() {
    let upstream = MockUpstream::start().await;
    upstream.push_reply(Reply::stream(usage_only_steps()));
    let (_directory, store, model_hash) = setup_store(&upstream).await;
    let provider = nightly::http_provider(&store, Duration::from_secs(10), Duration::from_secs(2));
    let (events, _elapsed) = consume(&provider, invocation(&model_hash, "usage-only")).await;
    assert!(
        !events.iter().any(Result::is_err),
        "a completed stream with usage only is not an error: {events:?}"
    );
    assert!(
        !events.iter().any(|event| matches!(
            event,
            Ok(ModelEvent::TextDelta(_)
                | ModelEvent::ThinkingStart
                | ModelEvent::ToolCallStart { .. })
        )),
        "usage/done alone must not become content"
    );
    assert!(events
        .iter()
        .any(|event| matches!(event, Ok(ModelEvent::Done(_)))));
    let call = wait_call(&store, "usage-only").await;
    assert_eq!(call.status, "completed");
    assert!(
        call.ttfr_ms.is_none(),
        "usage/done are not a valid response, ttfr={:?}",
        call.ttfr_ms
    );
    assert!(call.first_valid_response_at_ms.is_none());
    write_report(
        "fault-matrix-usage-only",
        json!({
            "kind": "injection",
            "scenario": "usage and done only produce no visible response",
            "samples": [{
                "llmStatus": call.status,
                "ttfrMs": call.ttfr_ms,
                "streamEventCount": call.stream_event_count,
            }],
        }),
    );
}
