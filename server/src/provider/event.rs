//! Defines normalized provider streaming events.
use crate::model::{ProviderReplayState, Usage};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FinishReason {
    Stop,
    Length,
    ToolUse,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ModelEvent {
    Start {
        model_call_id: String,
    },
    TextStart,
    TextDelta(String),
    TextEnd,
    ThinkingStart,
    ThinkingDelta(String),
    ThinkingEnd,
    ToolCallStart {
        index: usize,
        call_id: String,
        name: String,
    },
    ToolCallArgumentsDelta {
        index: usize,
        delta: String,
    },
    ToolCallEnd {
        index: usize,
    },
    ProviderReplayState(ProviderReplayState),
    Usage(Usage),
    Done(FinishReason),
}

/// Returns whether an event represents the first valid upstream response.
/// Transport markers, replay metadata, usage, completion, and provider heartbeats
/// are intentionally excluded; empty text/reasoning/tool deltas are valid events.
pub fn is_valid_response_event(event: &ModelEvent) -> bool {
    matches!(
        event,
        ModelEvent::TextDelta(_)
            | ModelEvent::ThinkingStart
            | ModelEvent::ThinkingDelta(_)
            | ModelEvent::ThinkingEnd
            | ModelEvent::ToolCallStart { .. }
            | ModelEvent::ToolCallArgumentsDelta { .. }
            | ModelEvent::ToolCallEnd { .. }
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Usage;

    #[test]
    fn transport_markers_usage_and_completion_are_not_valid_responses() {
        for event in [
            ModelEvent::Start {
                model_call_id: "call".into(),
            },
            ModelEvent::TextStart,
            ModelEvent::TextEnd,
            ModelEvent::Usage(Usage::default()),
            ModelEvent::Done(FinishReason::Stop),
        ] {
            assert!(
                !is_valid_response_event(&event),
                "{event:?} must not count as a valid response"
            );
        }
    }

    #[test]
    fn content_events_count_as_valid_responses() {
        for event in [
            ModelEvent::TextDelta(String::new()),
            ModelEvent::ThinkingStart,
            ModelEvent::ThinkingDelta("t".into()),
            ModelEvent::ThinkingEnd,
            ModelEvent::ToolCallStart {
                index: 0,
                call_id: "c".into(),
                name: "Shell".into(),
            },
            ModelEvent::ToolCallArgumentsDelta {
                index: 0,
                delta: "{}".into(),
            },
            ModelEvent::ToolCallEnd { index: 0 },
        ] {
            assert!(
                is_valid_response_event(&event),
                "{event:?} must count as a valid response"
            );
        }
    }
}
