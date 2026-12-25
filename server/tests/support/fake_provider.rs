//! Provides deterministic provider streams for integration tests.
#![allow(dead_code)]

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};

use cursor_server::{
    model::{ModelInvocation, ModelRequest},
    provider::{ModelEvent, Provider, ProviderStream},
    Error,
};
use futures_util::{stream, StreamExt};
use tokio_util::sync::CancellationToken;

enum FakeResponse {
    Events(Vec<Result<ModelEvent, Error>>),
    Delayed {
        delay: Duration,
        events: Vec<Result<ModelEvent, Error>>,
    },
    Paced {
        gap: Duration,
        events: Vec<Result<ModelEvent, Error>>,
    },
    Gated {
        ready: Arc<tokio::sync::Notify>,
        events: Vec<Result<ModelEvent, Error>>,
    },
    Pending,
}

#[derive(Clone, Default)]
pub struct FakeProvider {
    responses: Arc<Mutex<VecDeque<FakeResponse>>>,
    requests: Arc<Mutex<Vec<ModelRequest>>>,
}

impl FakeProvider {
    pub fn push(&self, events: Vec<ModelEvent>) {
        self.push_results(events.into_iter().map(Ok).collect());
    }
    pub fn push_results(&self, events: Vec<Result<ModelEvent, Error>>) {
        self.responses
            .lock()
            .unwrap()
            .push_back(FakeResponse::Events(events));
    }
    pub fn push_error(&self, error: Error) {
        self.responses
            .lock()
            .unwrap()
            .push_back(FakeResponse::Events(vec![Err(error)]));
    }
    pub fn push_pending(&self) {
        self.responses
            .lock()
            .unwrap()
            .push_back(FakeResponse::Pending);
    }
    /// Emits the whole stream after `delay`, simulating an upstream that is slow
    /// to send its first byte (issue #62 P1 baselines and C4 fault injection).
    pub fn push_delayed(&self, events: Vec<ModelEvent>, delay: Duration) {
        self.responses
            .lock()
            .unwrap()
            .push_back(FakeResponse::Delayed {
                delay,
                events: events.into_iter().map(Ok).collect(),
            });
    }
    /// Emits one event every `gap`, simulating a slow or dripping upstream.
    pub fn push_paced(&self, events: Vec<ModelEvent>, gap: Duration) {
        self.responses
            .lock()
            .unwrap()
            .push_back(FakeResponse::Paced {
                gap,
                events: events.into_iter().map(Ok).collect(),
            });
    }
    pub fn push_gated(&self, events: Vec<ModelEvent>) -> Arc<tokio::sync::Notify> {
        let ready = Arc::new(tokio::sync::Notify::new());
        self.responses
            .lock()
            .unwrap()
            .push_back(FakeResponse::Gated {
                ready: ready.clone(),
                events: events.into_iter().map(Ok).collect(),
            });
        ready
    }
    pub fn requests(&self) -> Vec<ModelRequest> {
        self.requests.lock().unwrap().clone()
    }
}

impl Provider for FakeProvider {
    fn stream(
        &self,
        invocation: ModelInvocation,
        _cancellation: CancellationToken,
    ) -> ProviderStream {
        self.requests.lock().unwrap().push(invocation.request);
        let events = self
            .responses
            .lock()
            .unwrap()
            .pop_front()
            .expect("fake response configured");
        match events {
            FakeResponse::Events(events) => Box::pin(stream::iter(events)),
            FakeResponse::Delayed { delay, events } => Box::pin(
                stream::once(async move {
                    tokio::time::sleep(delay).await;
                    events
                })
                .flat_map(stream::iter),
            ),
            FakeResponse::Paced { gap, events } => {
                Box::pin(stream::iter(events).then(move |event| async move {
                    tokio::time::sleep(gap).await;
                    event
                }))
            }
            FakeResponse::Gated { ready, events } => Box::pin(
                stream::once(async move {
                    ready.notified().await;
                    events
                })
                .flat_map(stream::iter),
            ),
            FakeResponse::Pending => Box::pin(stream::pending()),
        }
    }
}
