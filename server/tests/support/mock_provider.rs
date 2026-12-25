//! Local HTTP stand-in for the Magpie/OpenAI Responses upstream used by the
//! nightly fault-injection matrices (issue #62 C3/C4/C1). It records every
//! request and replays a scripted SSE or error reply.
#![allow(dead_code)]

use std::{
    collections::{HashMap, VecDeque},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use axum::{
    body::{Body, Bytes},
    http::{header, StatusCode},
    response::Response,
    Router,
};
use serde_json::{json, Value};

#[derive(Clone, Debug)]
pub enum Step {
    /// Wait before the next chunk is written.
    Sleep(Duration),
    /// SSE comment heartbeat (`: keep-alive`), which carries no model event.
    Comment(String),
    /// Raw preformatted SSE chunk.
    Raw(String),
    /// `data: <json>` event.
    Data(Value),
    /// `data: [DONE]`.
    Done,
    /// Abort the response stream mid-body (chunked transfer never completes).
    Disconnect,
}

#[derive(Clone, Debug)]
pub enum ReplyBody {
    Text(String),
    Stream(Vec<Step>),
    /// Sleeps before any response headers are written (no first packet).
    Stall(Duration),
}

#[derive(Clone, Debug)]
pub struct Reply {
    pub status: StatusCode,
    pub body: ReplyBody,
}

impl Reply {
    pub fn error(status: u16, message: &str) -> Self {
        Self {
            status: StatusCode::from_u16(status).unwrap(),
            body: ReplyBody::Text(
                json!({"error": {"message": message, "type": "mock_error"}}).to_string(),
            ),
        }
    }
    pub fn body(status: u16, body: &str) -> Self {
        Self {
            status: StatusCode::from_u16(status).unwrap(),
            body: ReplyBody::Text(body.to_owned()),
        }
    }
    pub fn stream(steps: Vec<Step>) -> Self {
        Self {
            status: StatusCode::OK,
            body: ReplyBody::Stream(steps),
        }
    }
    pub fn text_reply(text: &str) -> Self {
        Self::stream(responses_text_steps(text))
    }
    pub fn delayed_text(text: &str, delay: Duration) -> Self {
        let mut steps = vec![Step::Sleep(delay)];
        steps.extend(responses_text_steps(text));
        Self::stream(steps)
    }
    pub fn stall(delay: Duration) -> Self {
        Self {
            status: StatusCode::OK,
            body: ReplyBody::Stall(delay),
        }
    }
}

/// Normal OpenAI Responses SSE stream producing `text`.
pub fn responses_text_steps(text: &str) -> Vec<Step> {
    let mut steps = Vec::new();
    if !text.is_empty() {
        steps.push(Step::Data(json!({
            "type": "response.output_text.delta",
            "delta": text,
        })));
    }
    steps.push(Step::Data(json!({
        "type": "response.output_text.done",
        "text": text,
    })));
    steps.push(Step::Data(json!({
        "type": "response.completed",
        "response": {"usage": {"input_tokens": 12, "output_tokens": 4, "total_tokens": 16}},
    })));
    steps.push(Step::Done);
    steps
}

/// Usage + completion without any content event.
pub fn usage_only_steps() -> Vec<Step> {
    vec![
        Step::Data(json!({
            "type": "response.completed",
            "response": {"usage": {"input_tokens": 12, "output_tokens": 0, "total_tokens": 12}},
        })),
        Step::Done,
    ]
}

#[derive(Clone, Debug)]
pub struct RecordedRequest {
    pub method: String,
    pub path: String,
    pub query: Option<String>,
    pub headers: HashMap<String, String>,
    pub body: Value,
}

struct MockState {
    script: Mutex<VecDeque<Reply>>,
    last: Mutex<Option<Reply>>,
    requests: Mutex<Vec<RecordedRequest>>,
    hits: AtomicUsize,
}

#[derive(Clone)]
pub struct MockUpstream {
    pub base_url: String,
    /// Base URL with the conventional `/v1` suffix for model configurations.
    pub api_base: String,
    state: Arc<MockState>,
}

impl MockUpstream {
    pub async fn start() -> Self {
        let state = Arc::new(MockState {
            script: Mutex::new(VecDeque::new()),
            last: Mutex::new(None),
            requests: Mutex::new(Vec::new()),
            hits: AtomicUsize::new(0),
        });
        let app = Router::new().fallback(handle).with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self {
            base_url: format!("http://{address}"),
            api_base: format!("http://{address}/v1"),
            state,
        }
    }

    /// Queues scripted replies in order. Once the queue is empty the last
    /// scripted reply repeats, so single-reply tests also catch unexpected retries.
    pub fn push_reply(&self, reply: Reply) {
        *self.state.last.lock().unwrap() = Some(reply.clone());
        self.state.script.lock().unwrap().push_back(reply);
    }

    pub fn push_text(&self, text: &str) {
        self.push_reply(Reply::text_reply(text));
    }

    pub fn push_error(&self, status: u16, message: &str) {
        self.push_reply(Reply::error(status, message));
    }

    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.state.requests.lock().unwrap().clone()
    }

    pub fn hits(&self) -> usize {
        self.state.hits.load(Ordering::SeqCst)
    }
}

async fn handle(
    axum::extract::State(state): axum::extract::State<Arc<MockState>>,
    request: axum::extract::Request,
) -> Response {
    let (parts, body) = request.into_parts();
    let bytes = axum::body::to_bytes(body, usize::MAX)
        .await
        .unwrap_or_default();
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    let mut headers = HashMap::new();
    for (name, value) in parts.headers.iter() {
        if let Ok(text) = value.to_str() {
            headers.insert(name.as_str().to_ascii_lowercase(), text.to_owned());
        }
    }
    state.requests.lock().unwrap().push(RecordedRequest {
        method: parts.method.to_string(),
        path: parts.uri.path().to_owned(),
        query: parts.uri.query().map(str::to_owned),
        headers,
        body: value,
    });
    state.hits.fetch_add(1, Ordering::SeqCst);
    let reply = {
        let mut script = state.script.lock().unwrap();
        match script.pop_front() {
            Some(reply) => reply,
            None => state
                .last
                .lock()
                .unwrap()
                .clone()
                .unwrap_or_else(|| Reply::error(500, "mock upstream has no scripted reply")),
        }
    };
    match reply.body {
        ReplyBody::Stall(delay) => {
            tokio::time::sleep(delay).await;
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "text/plain")
                .body(Body::from("late"))
                .unwrap()
        }
        ReplyBody::Text(text) => Response::builder()
            .status(reply.status)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(text))
            .unwrap(),
        ReplyBody::Stream(steps) => {
            let stream = async_stream::stream! {
                for step in steps {
                    match step {
                        Step::Sleep(delay) => tokio::time::sleep(delay).await,
                        Step::Comment(comment) => yield Ok::<Bytes, std::io::Error>(Bytes::from(format!(": {comment}\n\n"))),
                        Step::Raw(raw) => yield Ok(Bytes::from(raw)),
                        Step::Data(value) => {
                            let serialized = serde_json::to_string(&value).unwrap();
                            yield Ok(Bytes::from(format!("data: {serialized}\n\n")));
                        }
                        Step::Done => yield Ok(Bytes::from("data: [DONE]\n\n")),
                        Step::Disconnect => {
                            yield Err(std::io::Error::new(std::io::ErrorKind::ConnectionReset, "mock upstream disconnect"));
                            return;
                        }
                    }
                }
            };
            Response::builder()
                .status(reply.status)
                .header(header::CONTENT_TYPE, "text/event-stream")
                .header(header::CACHE_CONTROL, "no-cache")
                .body(Body::from_stream(stream))
                .unwrap()
        }
    }
}
