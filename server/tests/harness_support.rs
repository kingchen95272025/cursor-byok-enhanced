//! Smoke-tests the shared test fixtures added for the issue #62 regression
//! matrix: delayed/paced fake provider streams and the unique-id write counter.
#[path = "support/fake_provider.rs"]
mod fake_provider;
#[path = "support/fixtures.rs"]
mod fixtures;
#[path = "support/write_counter.rs"]
mod write_counter;

use std::time::{Duration, Instant};

use cursor_server::{
    model::{ModelInvocation, ModelRequest, ModelSpec, PromptSpec},
    provider::{ModelEvent, Provider},
};
use futures_util::StreamExt;
use tokio_util::sync::CancellationToken;

use self::{fake_provider::FakeProvider, write_counter::WriteCounter};

fn invocation() -> ModelInvocation {
    ModelInvocation {
        call_id: "call-1".into(),
        run_id: "run-1".into(),
        conversation_id: "conversation-1".into(),
        provider_call_index: 0,
        request: ModelRequest {
            prompt: PromptSpec {
                instructions: String::new(),
                tools: Vec::new(),
            },
            model: ModelSpec::new("test-model"),
            history: Vec::new(),
        },
    }
}

#[tokio::test]
async fn delayed_response_waits_for_the_configured_delay() {
    let provider = FakeProvider::default();
    provider.push_delayed(
        vec![ModelEvent::TextDelta("late".into())],
        Duration::from_millis(40),
    );
    let started = Instant::now();
    let events = provider
        .stream(invocation(), CancellationToken::new())
        .collect::<Vec<_>>()
        .await;
    assert!(started.elapsed() >= Duration::from_millis(35));
    assert!(matches!(&events[0], Ok(ModelEvent::TextDelta(text)) if text == "late"));
}

#[tokio::test]
async fn paced_response_spaces_events_by_the_gap() {
    let provider = FakeProvider::default();
    provider.push_paced(
        vec![
            ModelEvent::TextDelta("a".into()),
            ModelEvent::TextDelta("b".into()),
        ],
        Duration::from_millis(20),
    );
    let started = Instant::now();
    let events = provider
        .stream(invocation(), CancellationToken::new())
        .collect::<Vec<_>>()
        .await;
    assert_eq!(events.len(), 2);
    assert!(started.elapsed() >= Duration::from_millis(35));
}

#[test]
fn write_counter_asserts_each_simulated_write_once() {
    let counter = WriteCounter::default();
    counter.record("tool", "u-001");
    counter.record("tool", "u-002");
    counter.assert_once("tool", "u-001");
    counter.assert_all_once("tool", &["u-001", "u-002"]);
    assert_eq!(counter.count("tool", "u-002"), 1);
    assert_eq!(counter.count("other", "u-001"), 0);

    let duplicate = WriteCounter::default();
    duplicate.record("tool", "u-001");
    duplicate.record("tool", "u-001");
    assert!(std::panic::catch_unwind(|| duplicate.assert_once("tool", "u-001")).is_err());
}

#[tokio::test]
async fn database_integrity_helper_accepts_a_clean_store() {
    let (_directory, store) = fixtures::temp_store().await;
    fixtures::assert_database_integrity(&store).await;
}
