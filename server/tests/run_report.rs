//! Verifies the per-Run diagnostic aggregate and its HTTP endpoint.
#[path = "support/fake_provider.rs"]
mod fake_provider;
#[path = "support/fixtures.rs"]
mod fixtures;

use std::sync::Arc;

use cursor_server::{
    api::cursor,
    cursor::{
        prompting::{PromptAssets, PromptCompiler},
        TransportRegistry,
    },
    network::NetworkClients,
    store::Store,
};

/// Seeds one failed Run with two provider calls, one settled tool round (with
/// body secrets that must stay out of the report), an invalidation and a Cursor
/// route trace.
async fn seed_run(store: &Store) {
    let pool = store.pool();
    sqlx::query(
        "INSERT INTO conversations(conversation_id, updated_at_ms)
         VALUES ('run-conversation', 1000)",
    )
    .execute(pool)
    .await
    .unwrap();
    let checkpoint: i64 = sqlx::query_scalar(
        "INSERT INTO conversation_checkpoints(
            conversation_id, parent_checkpoint_id, state_digest, created_at_ms
         ) VALUES ('run-conversation', NULL, zeroblob(32), 1000)
         RETURNING checkpoint_id",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE conversations SET current_checkpoint_id = ?
         WHERE conversation_id = 'run-conversation'",
    )
    .bind(checkpoint)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO runs(
            run_id, cursor_request_id, conversation_id, base_checkpoint_id, head_checkpoint_id,
            run_kind, status, provider_call_index, failure_category, failure_summary,
            created_at_ms, updated_at_ms
         ) VALUES ('run-1', 'request-1', 'run-conversation', ?, ?, 'root', 'failed', 1,
                   'provider', 'provider stream ended', 1000, 2200)",
    )
    .bind(checkpoint)
    .bind(checkpoint)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO invalidated_generations(run_id, reason, invalidated_at_ms)
         VALUES ('run-1', 'superseded', 1500)",
    )
    .execute(pool)
    .await
    .unwrap();

    for (call_id, index, status, finish_reason) in [
        ("call-1", 0, "completed", Some("stop")),
        ("call-2", 1, "error", None),
    ] {
        let first_valid = (index == 0).then_some(1120);
        let ttfr = (index == 0).then_some(120);
        let input_tokens = (index == 0).then_some(100);
        let output_tokens = (index == 0).then_some(20);
        let http_status = if index == 0 { 200 } else { 502 };
        let error_kind = (index != 0).then_some("provider");
        let error_message = (index != 0).then_some("upstream returned 502");
        let created_at = 1000 + index * 950;
        sqlx::query(
            "INSERT INTO llm_calls(
                call_id, run_id, conversation_id, provider_call_index, provider_type,
                provider_url, request_type, request_url, model_id, display_name, status,
                finish_reason, created_at_ms, request_started_at_ms, response_headers_at_ms,
                first_valid_response_at_ms, finished_at_ms, ttfb_ms, ttfr_ms, duration_ms,
                input_tokens, output_tokens, message_count, tool_count, detailed,
                http_status, error_kind, error_message
             ) VALUES (?, 'run-1', 'run-conversation', ?, 'magpie',
                       'http://127.0.0.1:3425/v1', 'chat',
                       'http://127.0.0.1:3425/v1/chat/completions', 'group/opus',
                       'Opus · routing', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 3, 1, 0, ?, ?, ?)",
        )
        .bind(call_id)
        .bind(index)
        .bind(status)
        .bind(finish_reason)
        .bind(created_at)
        .bind(created_at)
        .bind(created_at + 80)
        .bind(first_valid)
        .bind(created_at + 900)
        .bind(80)
        .bind(ttfr)
        .bind(900)
        .bind(input_tokens)
        .bind(output_tokens)
        .bind(http_status)
        .bind(error_kind)
        .bind(error_message)
        .execute(pool)
        .await
        .unwrap();
    }

    sqlx::query(
        "INSERT INTO tool_rounds(
            round_id, run_id, base_checkpoint_id, assistant_json, status, version,
            created_at_ms, updated_at_ms
         ) VALUES ('round-1', 'run-1', ?, '{\"text\":\"ASSISTANT-BODY-SECRET\"}',
                   'settled', 2, 1100, 1300)",
    )
    .bind(checkpoint)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO tool_round_calls(
            round_id, call_index, call_id, model_call_id, name, arguments_json,
            status, result_content, result_is_error, completed_at_ms
         ) VALUES ('round-1', 0, 'tool-call-1', 'model-call-1', 'Shell',
                   '{\"command\":\"ARGUMENTS-BODY-SECRET\"}', 'completed',
                   'RESULT-BODY-SECRET', 0, 1250)",
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO tool_round_calls(
            round_id, call_index, call_id, model_call_id, name, arguments_json,
            argument_error, status
         ) VALUES ('round-1', 1, 'tool-call-2', 'model-call-2', 'Read', '{}',
                   'invalid arguments', 'pending')",
    )
    .execute(pool)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO cursor_run_traces(
            request_id, conversation_id, route, model_id, status, request_bytes,
            response_bytes, response_event_count, http_status, received_at_ms,
            first_response_at_ms, finished_at_ms
         ) VALUES ('request-1', 'run-conversation', 'local_byok', 'group/opus', 'completed',
                   2048, 4096, 12, 200, 1000, 1040, 2200)",
    )
    .execute(pool)
    .await
    .unwrap();
}

fn test_router(store: Store) -> axum::Router {
    let assets = PromptAssets::load(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("prompt/cursor")
            .as_path(),
    )
    .unwrap();
    let provider = fake_provider::FakeProvider::default();
    let clients = NetworkClients::new(store.clone());
    let registry = TransportRegistry::new(store, Arc::new(provider), PromptCompiler::new(assets));
    cursor::router(registry, clients).unwrap()
}

#[tokio::test]
async fn run_report_aggregates_calls_rounds_trace_and_omits_bodies() {
    let (_directory, store) = fixtures::temp_store().await;
    seed_run(&store).await;

    let report = store.run_report("run-1").await.unwrap().expect("known run");
    assert_eq!(report.run.run_id, "run-1");
    assert_eq!(report.run.conversation_id, "run-conversation");
    assert_eq!(report.run.cursor_request_id.as_deref(), Some("request-1"));
    assert_eq!(report.run.run_kind, "root");
    assert_eq!(report.run.status, "failed");
    assert_eq!(report.run.provider_call_index, 1);
    assert_eq!(report.run.failure_category.as_deref(), Some("provider"));
    assert_eq!(
        report.run.failure_summary.as_deref(),
        Some("provider stream ended")
    );
    assert_eq!(
        report
            .invalidated
            .as_ref()
            .map(|entry| (entry.reason.as_str(), entry.invalidated_at_ms)),
        Some(("superseded", 1500))
    );

    assert!(!report.llm_calls_truncated);
    assert_eq!(report.llm_calls.len(), 2);
    assert_eq!(report.llm_calls[0].call_id, "call-1");
    assert_eq!(report.llm_calls[0].ttfb_ms, Some(80));
    assert_eq!(report.llm_calls[0].ttfr_ms, Some(120));
    assert_eq!(report.llm_calls[0].status, "completed");
    assert_eq!(report.llm_calls[1].call_id, "call-2");
    assert_eq!(report.llm_calls[1].http_status, Some(502));
    assert_eq!(report.llm_calls[1].error_kind.as_deref(), Some("provider"));

    assert!(!report.tool_rounds_truncated);
    assert_eq!(report.tool_rounds.len(), 1);
    let round = &report.tool_rounds[0];
    assert_eq!(round.round_id, "round-1");
    assert_eq!(round.status, "settled");
    assert_eq!(round.version, 2);
    assert_eq!(round.calls.len(), 2);
    assert_eq!(round.calls[0].name, "Shell");
    assert_eq!(round.calls[0].status, "completed");
    assert!(round.calls[0].has_result);
    assert_eq!(round.calls[0].result_is_error, Some(false));
    assert!(!round.calls[0].has_argument_error);
    assert_eq!(round.calls[0].completed_at_ms, Some(1250));
    assert_eq!(round.calls[1].name, "Read");
    assert!(!round.calls[1].has_result);
    assert_eq!(round.calls[1].result_is_error, None);
    assert!(round.calls[1].has_argument_error);

    let trace = report
        .cursor_trace
        .as_ref()
        .expect("cursor trace for request-1");
    assert_eq!(trace.request_id, "request-1");
    assert_eq!(trace.http_status, Some(200));
    assert_eq!(trace.first_response_at_ms, Some(1040));

    let json = serde_json::to_string(&report).unwrap();
    for secret in [
        "ASSISTANT-BODY-SECRET",
        "ARGUMENTS-BODY-SECRET",
        "RESULT-BODY-SECRET",
    ] {
        assert!(!json.contains(secret), "run report must omit {secret}");
    }

    assert!(
        store.run_report("missing-run").await.unwrap().is_none(),
        "unknown runs return no report"
    );
}

#[tokio::test]
async fn run_report_endpoint_returns_the_aggregate_and_404_for_unknown_runs() {
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    let (_directory, store) = fixtures::temp_store().await;
    seed_run(&store).await;
    let app = test_router(store);

    let response = app
        .clone()
        .oneshot(
            Request::get("/__byok-api__/runs/run-1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["ok"], true);
    assert_eq!(json["report"]["run"]["run_id"], "run-1");
    assert_eq!(json["report"]["llm_calls"][0]["call_id"], "call-1");
    assert_eq!(
        json["report"]["tool_rounds"][0]["calls"][0]["name"],
        "Shell"
    );
    assert_eq!(json["report"]["cursor_trace"]["request_id"], "request-1");

    let missing = app
        .oneshot(
            Request::get("/__byok-api__/runs/missing-run")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    let body = axum::body::to_bytes(missing.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["code"], "not_found");
}

#[tokio::test]
async fn run_report_works_on_the_lite_in_memory_store() {
    let store = Store::connect_lite().await.unwrap();
    seed_run(&store).await;
    let report = store
        .run_report("run-1")
        .await
        .unwrap()
        .expect("lite store report");
    assert_eq!(report.run.run_id, "run-1");
    assert_eq!(report.llm_calls.len(), 2);
    assert_eq!(report.tool_rounds[0].calls[0].name, "Shell");
}
