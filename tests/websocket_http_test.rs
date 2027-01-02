mod common;

use common::{close_code, recv_timeout, text_json};

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::response::Response;
use axum::routing::any;
use bytes::Bytes;
use futures_util::StreamExt;
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use http_body_util::BodyExt;
use oxa_guard::config::Config;
use oxa_guard::metrics::Metrics;
use oxa_guard::proxy::Proxy;
use oxa_guard::route::{RequestMeta, RouteMatcher};
use oxa_guard::websocket::{
    ClientData, CreateProcessor, ResponseRewrite, WsClose, WsConnectionError, WsMessage,
};
use oxa_guard::websocket_http::{
    HttpCreateAction, HttpResponseConverter, http_wrapped_error, prepare_http_action,
    run_http_connection,
};
use serde_json::{Value, json};
use tokio::sync::{Mutex, mpsc, watch};
use tokio::task::JoinHandle;

fn processor_and_config(port: u16, max_body_bytes: usize) -> (CreateProcessor, Config) {
    let config: Config = toml::from_str(&format!(
        r#"
[server]
listen = "127.0.0.1:0"
max_body_bytes = {max_body_bytes}
stream_idle_timeout = "5s"

[upstreams.magpie]
base_url = "http://127.0.0.1:{port}"
supports_websockets = true

[guards.codex_review]
model = "gpt-luna"
reasoning = "low"
restore_response_model = true
on_error = "fail"

[[routes]]
name = "codex-review"
priority = 10
match = {{ model = ["codex-auto-review"] }}
source = "openai_responses"
target = "openai_responses"
action = "guard"
guard = "codex_review"
upstream = "magpie"

[[routes]]
name = "codex-main"
priority = 20
match = {{ path_prefix = "/v1/responses" }}
source = "openai_responses"
target = "openai_responses"
action = "passthrough"
upstream = "magpie"
"#
    ))
    .unwrap();
    let matcher = Arc::new(RouteMatcher::new(config.routes.clone()));
    let headers = HeaderMap::new();
    let meta = RequestMeta {
        method: &Method::GET,
        path: "/v1/responses?trace=abc&x=1",
        headers: &headers,
        body: None,
    };
    let plan = matcher.plan_websocket(&config.upstreams, &meta).unwrap();
    let mut request_headers = HeaderMap::new();
    request_headers.insert("authorization", "Bearer client-token".parse().unwrap());
    request_headers.insert(
        "openai-beta",
        "responses_websockets=2026-02-06, other-beta=1"
            .parse()
            .unwrap(),
    );
    request_headers.insert(
        "x-codex-websocket-max-message-bytes",
        "8388608".parse().unwrap(),
    );
    request_headers.insert("sec-websocket-key", "client-key".parse().unwrap());
    request_headers.insert("sec-websocket-version", "13".parse().unwrap());
    request_headers.insert(
        "sec-websocket-extensions",
        "permessage-deflate".parse().unwrap(),
    );
    request_headers.insert("connection", "Upgrade".parse().unwrap());
    request_headers.insert("upgrade", "websocket".parse().unwrap());
    request_headers.insert("host", "client.invalid".parse().unwrap());
    request_headers.insert("accept", "*/*".parse().unwrap());
    request_headers.insert("x-custom", "keep-me".parse().unwrap());
    let processor = CreateProcessor::new(
        Arc::new(config.clone()),
        matcher,
        plan,
        Method::GET,
        "/v1/responses".to_string(),
        Some("trace=abc&x=1".to_string()),
        request_headers,
    );
    (processor, config)
}

fn processor(max_body_bytes: usize) -> CreateProcessor {
    processor_and_config(3425, max_body_bytes).0
}

fn create_data(processor: &CreateProcessor, value: serde_json::Value) -> ClientData {
    processor
        .process(Bytes::from(serde_json::to_vec(&value).unwrap()))
        .unwrap()
}

fn unwrap_create(data: ClientData) -> Box<oxa_guard::websocket::PreparedCreate> {
    match data {
        ClientData::Create(create) => create,
        ClientData::Interrupt { .. } => panic!("expected response.create"),
    }
}

#[test]
fn warmup_is_local_and_has_no_side_effects() {
    let processor = processor(32 * 1024 * 1024);
    let create = unwrap_create(create_data(
        &processor,
        json!({
            "type": "response.create",
            "model": "codex-auto-review",
            "generate": false,
            "input": []
        }),
    ));
    let action = prepare_http_action(&processor, &create).unwrap();
    let HttpCreateAction::Warmup { created, completed } = action else {
        panic!("expected local warmup action");
    };
    assert_eq!(created["type"], "response.created");
    assert_eq!(created["response"]["model"], "codex-auto-review");
    assert_eq!(completed["type"], "response.completed");
    assert_eq!(completed["response"]["output"], json!([]));
    assert_eq!(completed["response"]["model"], "codex-auto-review");
    assert_eq!(created["response"]["id"], completed["response"]["id"]);
}

#[test]
fn previous_id_returns_standard_error_without_request() {
    let processor = processor(32 * 1024 * 1024);
    let create = unwrap_create(create_data(
        &processor,
        json!({
            "type": "response.create",
            "model": "gpt-6.3-astra",
            "previous_response_id": "resp-prev",
            "input": [{"type": "message", "role": "user", "content": []}]
        }),
    ));
    let action = prepare_http_action(&processor, &create).unwrap();
    let HttpCreateAction::FullRetry { error } = action else {
        panic!("expected full retry action");
    };
    assert_eq!(error["type"], "error");
    assert_eq!(error["status"], 404);
    assert_eq!(error["error"]["code"], "previous_response_not_found");
}

#[tokio::test]
async fn full_create_builds_post_without_envelope_and_preserves_store() {
    let processor = processor(32 * 1024 * 1024);
    let original = json!({
        "type": "response.create",
        "model": "gpt-6.3-astra",
        "stream": true,
        "store": false,
        "input": [{"type": "message", "role": "user", "content": []}],
        "client_metadata": {"session_id": "sess-1"},
        "reasoning": {"effort": "low"},
        "unknown_future": {"keep": 42}
    });
    let create = unwrap_create(create_data(&processor, original.clone()));
    let action = prepare_http_action(&processor, &create).unwrap();
    let HttpCreateAction::Forward { request } = action else {
        panic!("expected forward action");
    };
    assert_eq!(request.method(), http::Method::POST);
    assert_eq!(request.uri().path(), "/v1/responses");
    assert_eq!(request.uri().query(), Some("trace=abc&x=1"));
    assert_eq!(
        request
            .headers()
            .get("authorization")
            .and_then(|value| value.to_str().ok()),
        Some("Bearer client-token")
    );
    assert_eq!(
        request
            .headers()
            .get("x-custom")
            .and_then(|value| value.to_str().ok()),
        Some("keep-me")
    );
    assert_eq!(
        request
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok()),
        Some("application/json")
    );
    assert_eq!(
        request
            .headers()
            .get("accept")
            .and_then(|value| value.to_str().ok()),
        Some("text/event-stream")
    );
    let body = request.into_body().collect().await.unwrap().to_bytes();
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert!(body.get("type").is_none());
    assert!(body.get("previous_response_id").is_none());
    assert!(body.get("generate").is_none());
    assert_eq!(body["store"], original["store"]);
    assert_eq!(body["client_metadata"]["session_id"], "sess-1");
    assert_eq!(body["input"][0]["role"], "user");
    assert_eq!(body["unknown_future"]["keep"], 42);
}

#[tokio::test]
async fn ws_beta_token_removed_others_preserved() {
    let processor = processor(32 * 1024 * 1024);
    let create = unwrap_create(create_data(
        &processor,
        json!({
            "type": "response.create",
            "model": "gpt-6.3-astra",
            "stream": true,
            "input": []
        }),
    ));
    let action = prepare_http_action(&processor, &create).unwrap();
    let HttpCreateAction::Forward { request } = action else {
        panic!("expected forward action");
    };
    assert_eq!(
        request
            .headers()
            .get("openai-beta")
            .and_then(|value| value.to_str().ok()),
        Some("other-beta=1")
    );
    for name in [
        "sec-websocket-key",
        "sec-websocket-version",
        "sec-websocket-extensions",
        "x-codex-websocket-max-message-bytes",
        "connection",
        "upgrade",
        "host",
    ] {
        assert!(
            request.headers().get(name).is_none(),
            "header {name} leaked"
        );
    }
}

#[test]
fn request_body_limit_is_enforced() {
    let processor = processor(64);
    let create = unwrap_create(create_data(
        &processor,
        json!({
            "type": "response.create",
            "model": "gpt-6.3-astra",
            "stream": true,
            "input": [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "x".repeat(256)}]}]
        }),
    ));
    let error = prepare_http_action(&processor, &create).unwrap_err();
    assert_eq!(error.status(), http::StatusCode::PAYLOAD_TOO_LARGE);
}

fn sse_frame(value: &serde_json::Value) -> oxa_sse::Frame {
    oxa_sse::Frame::new("", serde_json::to_vec(value).unwrap())
}

fn default_rewrite() -> ResponseRewrite {
    ResponseRewrite {
        original_model: None,
        restore: false,
    }
}

#[test]
fn sse_data_becomes_ws_text_without_extra_envelope() {
    let mut converter = HttpResponseConverter::new(default_rewrite());
    let created = converter
        .push_frame(sse_frame(&json!({
            "type": "response.created",
            "response": {"id": "resp-1"}
        })))
        .unwrap();
    assert_eq!(created.len(), 1);
    assert_eq!(created[0].value["type"], "response.created");
    assert!(!created[0].terminal);
    assert!(created[0].payload.starts_with(b"{"));
    assert!(!created[0].payload.starts_with(b"data:"));
    assert!(!created[0].payload.windows(6).any(|w| w == b"event:"));

    let completed = converter
        .push_frame(sse_frame(&json!({
            "type": "response.completed",
            "response": {"id": "resp-1"}
        })))
        .unwrap();
    assert_eq!(completed.len(), 1);
    assert!(completed[0].terminal);
    converter.finish().unwrap();
}

#[test]
fn sse_partial_and_coalesced_chunks() {
    let mut converter = HttpResponseConverter::new(default_rewrite());
    let first = b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp-1\"}}\n\n";
    let second = b"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-1\"}}\n\n";
    let split = 18;
    assert!(converter.push_chunk(&first[..split]).unwrap().is_empty());
    let events = converter
        .push_chunk(&[&first[split..], b": keepalive\n\n", second].concat())
        .unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].value["type"], "response.created");
    assert_eq!(events[1].value["type"], "response.completed");
    assert!(events[1].terminal);
    converter.finish().unwrap();
}

#[test]
fn early_done_is_stream_error() {
    let mut converter = HttpResponseConverter::new(default_rewrite());
    let done = oxa_sse::Frame::new("", b"[DONE]".to_vec());
    let error = converter.push_frame(done).unwrap_err();
    assert!(matches!(error, WsConnectionError::Protocol(_)));
    assert!(converter.finish().is_err());

    let mut converter = HttpResponseConverter::new(default_rewrite());
    converter
        .push_frame(sse_frame(&json!({
            "type": "response.completed",
            "response": {"id": "resp-1"}
        })))
        .unwrap();
    let done = oxa_sse::Frame::new("", b"[DONE]".to_vec());
    assert!(converter.push_frame(done).unwrap().is_empty());
    converter.finish().unwrap();
}

#[test]
fn json_response_emits_created_then_completed_without_deltas() {
    let item = json!({
        "type": "message",
        "role": "assistant",
        "content": [{"type": "output_text", "text": "hello"}]
    });
    let response = json!({
        "id": "resp_json",
        "status": "completed",
        "model": "gpt-luna",
        "output": [item.clone()]
    });
    let events = HttpResponseConverter::from_json(
        response,
        ResponseRewrite {
            original_model: Some("codex-auto-review".to_string()),
            restore: true,
        },
    )
    .unwrap();
    let types: Vec<_> = events
        .iter()
        .map(|event| event.value["type"].as_str().unwrap())
        .collect();
    assert_eq!(
        types,
        vec![
            "response.created",
            "response.output_item.done",
            "response.completed"
        ]
    );
    assert!(events.iter().all(|event| {
        !event
            .value
            .get("type")
            .and_then(|value| value.as_str())
            .unwrap_or_default()
            .ends_with(".delta")
    }));
    assert_eq!(events[0].value["response"]["model"], "codex-auto-review");
    assert_eq!(events[1].value["item"], item);
    assert!(events[2].terminal);
    assert_eq!(events[2].value["response"]["model"], "codex-auto-review");

    let minimal = HttpResponseConverter::from_json(
        json!({"id": "resp_empty", "status": "completed", "model": "gpt-test", "output": []}),
        default_rewrite(),
    )
    .unwrap();
    assert_eq!(minimal.len(), 2);
    assert_eq!(minimal[0].value["type"], "response.created");
    assert_eq!(minimal[1].value["type"], "response.completed");
}

#[test]
fn http_error_preserves_status_and_retry_after() {
    let mut headers = HeaderMap::new();
    headers.insert("retry-after", HeaderValue::from_static("5"));
    headers.insert("set-cookie", HeaderValue::from_static("session=secret"));
    headers.insert(
        "authorization",
        HeaderValue::from_static("Bearer secret-token"),
    );
    headers.insert("x-custom", HeaderValue::from_static("nope"));
    let body =
        br#"{"error":{"message":"bad request","type":"invalid_request_error","code":"bad_code"}}"#;
    let error = http_wrapped_error(StatusCode::BAD_REQUEST, &headers, body);
    assert_eq!(error["type"], "error");
    assert_eq!(error["status"], 400);
    assert_eq!(error["error"]["message"], "bad request");
    assert_eq!(error["error"]["type"], "invalid_request_error");
    assert_eq!(error["error"]["code"], "bad_code");
    assert_eq!(error["headers"]["retry-after"], "5");
    assert!(error["headers"].get("set-cookie").is_none());
    assert!(error["headers"].get("authorization").is_none());
    assert!(error["headers"].get("x-custom").is_none());

    let safe = http_wrapped_error(
        StatusCode::BAD_GATEWAY,
        &HttpMap::new(),
        b"<html>secret upstream body</html>",
    );
    assert_eq!(safe["status"], 502);
    assert!(!safe.to_string().contains("secret upstream body"));
}

type HttpMap = HeaderMap;

#[test]
fn metadata_whitelist_excludes_cookie() {
    let mut headers = HeaderMap::new();
    headers.insert("x-codex-turn-state", HeaderValue::from_static("turn-1"));
    headers.insert("x-models-etag", HeaderValue::from_static("\"etag-1\""));
    headers.insert("set-cookie", HeaderValue::from_static("session=secret"));
    headers.insert(
        "authorization",
        HeaderValue::from_static("Bearer secret-token"),
    );
    headers.insert("x-unknown", HeaderValue::from_static("nope"));
    let event = HttpResponseConverter::metadata_event(&headers).unwrap();
    assert_eq!(event["type"], "codex.response.metadata");
    assert_eq!(event["headers"]["x-codex-turn-state"], "turn-1");
    assert_eq!(event["headers"]["x-models-etag"], "\"etag-1\"");
    assert!(event["headers"].get("set-cookie").is_none());
    assert!(event["headers"].get("authorization").is_none());
    assert!(event["headers"].get("x-unknown").is_none());
    assert!(HttpResponseConverter::metadata_event(&HeaderMap::new()).is_none());
}

#[test]
fn response_model_patch_only_whitelist() {
    let rewrite = ResponseRewrite {
        original_model: Some("codex-auto-review".to_string()),
        restore: true,
    };
    let mut converter = HttpResponseConverter::new(rewrite.clone());
    let created = converter
        .push_frame(sse_frame(&json!({
            "type": "response.created",
            "response": {"id": "r1", "model": "gpt-luna"}
        })))
        .unwrap();
    assert_eq!(created[0].value["response"]["model"], "codex-auto-review");
    let in_progress = converter
        .push_frame(sse_frame(&json!({
            "type": "response.in_progress",
            "response": {"id": "r1", "model": "gpt-luna"}
        })))
        .unwrap();
    assert_eq!(
        in_progress[0].value["response"]["model"],
        "codex-auto-review"
    );
    let metadata = json!({
        "type": "response.metadata",
        "response": {"id": "r1", "model": "gpt-luna"}
    });
    let raw = serde_json::to_vec(&metadata).unwrap();
    let metadata_event = converter
        .push_frame(oxa_sse::Frame::new("", raw.clone()))
        .unwrap();
    assert_eq!(metadata_event[0].value["response"]["model"], "gpt-luna");
    assert_eq!(metadata_event[0].payload.as_ref(), raw.as_slice());
    let completed = converter
        .push_frame(sse_frame(&json!({
            "type": "response.completed",
            "response": {"id": "r1", "model": "gpt-luna"}
        })))
        .unwrap();
    assert_eq!(completed[0].value["response"]["model"], "codex-auto-review");
    converter.finish().unwrap();

    for kind in ["response.failed", "response.incomplete"] {
        let mut converter = HttpResponseConverter::new(rewrite.clone());
        let events = converter
            .push_frame(sse_frame(&json!({
                "type": kind,
                "response": {"id": "r1", "model": "gpt-luna"}
            })))
            .unwrap();
        assert_eq!(events[0].value["response"]["model"], "codex-auto-review");
        assert!(events[0].terminal);
    }
}

#[derive(Debug, Clone)]
struct RecordedHttp {
    method: String,
    path: String,
    body: Vec<u8>,
}

type Requests = Arc<Mutex<Vec<RecordedHttp>>>;

async fn spawn_mock(app: Router) -> (u16, JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (port, task)
}

fn sse_block(value: &Value) -> Bytes {
    Bytes::from(format!(
        "data: {}\n\n",
        serde_json::to_string(value).unwrap()
    ))
}

fn sse_payload(events: &[Value]) -> Bytes {
    let mut output = Vec::new();
    for event in events {
        output.extend_from_slice(&sse_block(event));
    }
    output.extend_from_slice(b"data: [DONE]\n\n");
    Bytes::from(output)
}

fn created_event(id: &str) -> Value {
    json!({
        "type": "response.created",
        "response": {"id": id, "model": "gpt-6.3-astra", "status": "in_progress"}
    })
}

fn completed_event(id: &str) -> Value {
    json!({
        "type": "response.completed",
        "response": {"id": id, "model": "gpt-6.3-astra", "status": "completed", "output": []}
    })
}

async fn spawn_sse_fixed(body: Bytes) -> (u16, Requests, JoinHandle<()>) {
    let requests: Requests = Arc::new(Mutex::new(Vec::new()));
    let requests_handler = requests.clone();
    let body_handler = body.clone();
    let app = Router::new().fallback(any(move |req: axum::extract::Request| {
        let requests = requests_handler.clone();
        let body = body_handler.clone();
        async move {
            let (parts, body_in) = req.into_parts();
            let bytes = body_in.collect().await.unwrap().to_bytes();
            requests.lock().await.push(RecordedHttp {
                method: parts.method.to_string(),
                path: parts.uri.to_string(),
                body: bytes.to_vec(),
            });
            Response::builder()
                .status(200)
                .header("content-type", "text/event-stream")
                .body(Body::from(body))
                .unwrap()
        }
    }));
    let (port, task) = spawn_mock(app).await;
    (port, requests, task)
}

async fn spawn_json_fixed(body: Bytes) -> (u16, Requests, JoinHandle<()>) {
    let requests: Requests = Arc::new(Mutex::new(Vec::new()));
    let requests_handler = requests.clone();
    let body_handler = body.clone();
    let app = Router::new().fallback(any(move |req: axum::extract::Request| {
        let requests = requests_handler.clone();
        let body = body_handler.clone();
        async move {
            let (parts, body_in) = req.into_parts();
            let bytes = body_in.collect().await.unwrap().to_bytes();
            requests.lock().await.push(RecordedHttp {
                method: parts.method.to_string(),
                path: parts.uri.to_string(),
                body: bytes.to_vec(),
            });
            Response::builder()
                .status(200)
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap()
        }
    }));
    let (port, task) = spawn_mock(app).await;
    (port, requests, task)
}

struct CancelOnDrop(Arc<AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

async fn spawn_sse_streaming(
    initial: Bytes,
) -> (
    u16,
    Requests,
    Arc<AtomicBool>,
    mpsc::Sender<Bytes>,
    JoinHandle<()>,
) {
    let (tx, rx) = mpsc::channel::<Bytes>(16);
    let rx_slot = Arc::new(Mutex::new(Some(rx)));
    let requests: Requests = Arc::new(Mutex::new(Vec::new()));
    let cancel = Arc::new(AtomicBool::new(false));
    let requests_handler = requests.clone();
    let cancel_handler = cancel.clone();
    let initial_handler = initial.clone();
    let tx_handler = tx.clone();
    let app = Router::new().fallback(any(move |req: axum::extract::Request| {
        let requests = requests_handler.clone();
        let cancel = cancel_handler.clone();
        let rx_slot = rx_slot.clone();
        let tx = tx_handler.clone();
        let initial = initial_handler.clone();
        async move {
            let (parts, body_in) = req.into_parts();
            let bytes = body_in.collect().await.unwrap().to_bytes();
            requests.lock().await.push(RecordedHttp {
                method: parts.method.to_string(),
                path: parts.uri.to_string(),
                body: bytes.to_vec(),
            });
            tx.send(initial).await.unwrap();
            let rx = rx_slot
                .lock()
                .await
                .take()
                .expect("only one streaming request is expected");
            let guard = CancelOnDrop(cancel);
            let stream = futures_util::stream::unfold((rx, guard), |(mut rx, guard)| async move {
                rx.recv()
                    .await
                    .map(|bytes| (Ok::<Bytes, std::io::Error>(bytes), (rx, guard)))
            });
            Response::builder()
                .status(200)
                .header("content-type", "text/event-stream")
                .body(Body::from_stream(stream))
                .unwrap()
        }
    }));
    let (port, task) = spawn_mock(app).await;
    (port, requests, cancel, tx, task)
}

fn spawn_http_connection(
    processor: CreateProcessor,
    config: &Config,
) -> (
    common::ScriptedPeerHandle,
    watch::Sender<bool>,
    JoinHandle<Result<(), WsConnectionError>>,
) {
    let proxy = Arc::new(Proxy::new(config).unwrap());
    let (downstream, handle) = common::scripted_peer(32);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(run_http_connection(
        downstream,
        processor,
        proxy,
        Arc::new(Metrics::new()),
        shutdown_rx,
    ));
    (handle, shutdown_tx, task)
}

async fn wait_cancelled(flag: &AtomicBool) {
    for _ in 0..200 {
        if flag.load(Ordering::SeqCst) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("HTTP response body was not cancelled");
}

fn create_payload() -> Value {
    json!({
        "type": "response.create",
        "model": "gpt-6.3-astra",
        "stream": true,
        "store": false,
        "input": [{"type": "message", "role": "user", "content": []}]
    })
}

#[tokio::test]
async fn http_full_retry_produces_exactly_one_post() {
    let sse = sse_payload(&[created_event("resp_http"), completed_event("resp_http")]);
    let (port, requests, mock_task) = spawn_sse_fixed(sse).await;
    let (processor, config) = processor_and_config(port, 32 * 1024 * 1024);
    let (mut downstream, _shutdown, task) = spawn_http_connection(processor, &config);

    downstream
        .push(common::text_message(json!({
            "type": "response.create",
            "model": "gpt-6.3-astra",
            "previous_response_id": "resp-prev",
            "input": [{"type": "message", "role": "user", "content": []}]
        })))
        .await;
    let error = text_json(&recv_timeout(&mut downstream).await);
    assert_eq!(error["error"]["code"], "previous_response_not_found");
    assert!(requests.lock().await.is_empty());

    downstream
        .push(common::text_message(create_payload()))
        .await;
    assert_eq!(
        text_json(&recv_timeout(&mut downstream).await)["type"],
        "response.created"
    );
    assert_eq!(
        text_json(&recv_timeout(&mut downstream).await)["type"],
        "response.completed"
    );
    let recorded = requests.lock().await;
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].method, "POST");
    assert_eq!(recorded[0].path, "/v1/responses?trace=abc&x=1");
    let body: Value = serde_json::from_slice(&recorded[0].body).unwrap();
    assert!(body.get("type").is_none());
    assert!(body.get("previous_response_id").is_none());
    assert_eq!(body["store"], false);
    drop(recorded);

    downstream
        .push(WsMessage::Close(Some(WsClose {
            code: 1000,
            reason: "done".to_string(),
        })))
        .await;
    assert!(
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap()
            .is_ok()
    );
    mock_task.abort();
}

#[tokio::test]
async fn http_interrupt_cancels_stream_and_emits_interrupted() {
    let (port, requests, cancel, tx, mock_task) =
        spawn_sse_streaming(sse_block(&created_event("resp_interrupt"))).await;
    let (processor, config) = processor_and_config(port, 32 * 1024 * 1024);
    let (mut downstream, _shutdown, task) = spawn_http_connection(processor, &config);

    downstream
        .push(common::text_message(create_payload()))
        .await;
    assert_eq!(
        text_json(&recv_timeout(&mut downstream).await)["type"],
        "response.created"
    );
    downstream
        .push(common::text_message(json!({
            "type": "response.interrupt",
            "response_id": "resp_interrupt",
            "mode": "discard_partial_items"
        })))
        .await;
    let accepted = text_json(&recv_timeout(&mut downstream).await);
    let incomplete = text_json(&recv_timeout(&mut downstream).await);
    assert_eq!(accepted["type"], "response.interrupt.accepted");
    assert_eq!(incomplete["type"], "response.incomplete");
    assert_eq!(
        incomplete["response"]["incomplete_details"]["reason"],
        "interrupted"
    );
    assert_ne!(incomplete["type"], "response.completed");
    assert_eq!(
        [&accepted, &incomplete]
            .iter()
            .filter(|event| matches!(
                event["type"].as_str(),
                Some("response.completed" | "response.incomplete" | "response.failed" | "error")
            ))
            .count(),
        1
    );
    wait_cancelled(&cancel).await;
    let recorded = requests.lock().await;
    assert_eq!(recorded.len(), 1);
    assert!(!recorded[0].path.contains("/cancel"));
    assert_eq!(recorded[0].path, "/v1/responses?trace=abc&x=1");
    drop(recorded);
    drop(tx);

    downstream
        .push(WsMessage::Close(Some(WsClose {
            code: 1000,
            reason: "done".to_string(),
        })))
        .await;
    assert!(
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap()
            .is_ok()
    );
    mock_task.abort();
}

#[tokio::test]
async fn http_interrupt_race_emits_one_terminal() {
    let (port, _requests, _cancel, tx, mock_task) =
        spawn_sse_streaming(sse_block(&created_event("resp_race"))).await;
    let (processor, config) = processor_and_config(port, 32 * 1024 * 1024);
    let (mut downstream, _shutdown, task) = spawn_http_connection(processor, &config);

    downstream
        .push(common::text_message(create_payload()))
        .await;
    assert_eq!(
        text_json(&recv_timeout(&mut downstream).await)["type"],
        "response.created"
    );

    let completed = sse_block(&completed_event("resp_race"));
    let interrupt = common::text_message(json!({
        "type": "response.interrupt",
        "response_id": "resp_race",
        "mode": "discard_partial_items"
    }));
    let (send_result, ()) = tokio::join!(tx.send(completed), downstream.push(interrupt));
    send_result.unwrap();

    let first = text_json(&recv_timeout(&mut downstream).await);
    let second = text_json(&recv_timeout(&mut downstream).await);
    let types = [&first, &second]
        .iter()
        .filter_map(|event| event["type"].as_str())
        .collect::<Vec<_>>();
    let terminal_count = types
        .iter()
        .filter(|kind| {
            matches!(
                **kind,
                "response.completed" | "response.incomplete" | "response.failed" | "error"
            )
        })
        .count();
    assert_eq!(terminal_count, 1, "events: {types:?}");
    assert!(
        !(types.contains(&"response.completed") && types.contains(&"response.incomplete")),
        "two terminals: {types:?}"
    );
    assert!(
        !types.contains(&"response.interrupt.accepted") || types.contains(&"response.incomplete"),
        "accepted without incomplete: {types:?}"
    );
    assert!(
        !types.contains(&"response.interrupt.failed") || types.contains(&"response.completed"),
        "failed without completed: {types:?}"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(100), downstream.next())
            .await
            .is_err()
    );
    drop(tx);
    downstream
        .push(WsMessage::Close(Some(WsClose {
            code: 1000,
            reason: "done".to_string(),
        })))
        .await;
    assert!(
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap()
            .is_ok()
    );
    mock_task.abort();
}

#[tokio::test]
async fn http_idle_interrupt_fails() {
    let (processor, config) = processor_and_config(9, 32 * 1024 * 1024);
    let (mut downstream, _shutdown, task) = spawn_http_connection(processor, &config);
    downstream
        .push(common::text_message(json!({
            "type": "response.interrupt",
            "response_id": "resp-none",
            "mode": "discard_partial_items"
        })))
        .await;
    let failed = text_json(&recv_timeout(&mut downstream).await);
    assert_eq!(failed["type"], "response.interrupt.failed");
    assert_eq!(failed["response_id"], "resp-none");
    assert!(
        tokio::time::timeout(Duration::from_millis(100), downstream.next())
            .await
            .is_err()
    );
    downstream
        .push(WsMessage::Close(Some(WsClose {
            code: 1000,
            reason: "done".to_string(),
        })))
        .await;
    assert!(
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap()
            .is_ok()
    );
}

#[tokio::test]
async fn client_close_cancels_active_http() {
    let (port, requests, cancel, tx, mock_task) =
        spawn_sse_streaming(sse_block(&created_event("resp_close"))).await;
    let (processor, config) = processor_and_config(port, 32 * 1024 * 1024);
    let (mut downstream, _shutdown, task) = spawn_http_connection(processor, &config);

    downstream
        .push(common::text_message(create_payload()))
        .await;
    assert_eq!(
        text_json(&recv_timeout(&mut downstream).await)["type"],
        "response.created"
    );
    downstream
        .push(WsMessage::Close(Some(WsClose {
            code: 1000,
            reason: "client done".to_string(),
        })))
        .await;
    assert!(
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap()
            .is_ok()
    );
    wait_cancelled(&cancel).await;
    assert_eq!(requests.lock().await.len(), 1);
    drop(tx);
    mock_task.abort();
}

#[tokio::test]
async fn http_second_create_is_rejected() {
    let (port, requests, cancel, tx, mock_task) =
        spawn_sse_streaming(sse_block(&created_event("resp_second"))).await;
    let (processor, config) = processor_and_config(port, 32 * 1024 * 1024);
    let (mut downstream, _shutdown, task) = spawn_http_connection(processor, &config);

    downstream
        .push(common::text_message(create_payload()))
        .await;
    assert_eq!(
        text_json(&recv_timeout(&mut downstream).await)["type"],
        "response.created"
    );
    downstream
        .push(common::text_message(create_payload()))
        .await;
    let close = recv_timeout(&mut downstream).await;
    assert_eq!(close_code(&close), Some(1008));
    let result = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(WsConnectionError::Protocol(_))));
    wait_cancelled(&cancel).await;
    assert_eq!(requests.lock().await.len(), 1);
    drop(tx);
    mock_task.abort();
}

#[tokio::test]
async fn http_json_body_over_limit_is_error() {
    let large = json!({
        "id": "resp_big",
        "status": "completed",
        "model": "gpt-6.3-astra",
        "output": [{
            "type": "message",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "x".repeat(1024)}]
        }]
    });
    let (port, requests, mock_task) =
        spawn_json_fixed(Bytes::from(serde_json::to_vec(&large).unwrap())).await;
    let (processor, config) = processor_and_config(port, 256);
    let (mut downstream, _shutdown, task) = spawn_http_connection(processor, &config);
    downstream
        .push(common::text_message(create_payload()))
        .await;
    let error = text_json(&recv_timeout(&mut downstream).await);
    assert_eq!(error["type"], "error");
    assert_eq!(error["status"], 413);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), downstream.next())
            .await
            .is_err()
    );
    assert_eq!(requests.lock().await.len(), 1);
    downstream
        .push(WsMessage::Close(Some(WsClose {
            code: 1000,
            reason: "done".to_string(),
        })))
        .await;
    assert!(
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap()
            .is_ok()
    );
    mock_task.abort();
}

async fn spawn_fixed_response(
    status: u16,
    headers: Vec<(&'static str, &'static str)>,
    body: Bytes,
) -> (u16, Requests, JoinHandle<()>) {
    let requests: Requests = Arc::new(Mutex::new(Vec::new()));
    let requests_handler = requests.clone();
    let body_handler = body.clone();
    let app = Router::new().fallback(any(move |req: axum::extract::Request| {
        let requests = requests_handler.clone();
        let body = body_handler.clone();
        let headers = headers.clone();
        async move {
            let (parts, body_in) = req.into_parts();
            let bytes = body_in.collect().await.unwrap().to_bytes();
            requests.lock().await.push(RecordedHttp {
                method: parts.method.to_string(),
                path: parts.uri.to_string(),
                body: bytes.to_vec(),
            });
            let mut builder = Response::builder().status(status);
            for (name, value) in headers {
                builder = builder.header(name, value);
            }
            builder.body(Body::from(body)).unwrap()
        }
    }));
    let (port, task) = spawn_mock(app).await;
    (port, requests, task)
}

async fn close_http_connection(
    downstream: &common::ScriptedPeerHandle,
    task: JoinHandle<Result<(), WsConnectionError>>,
) {
    downstream
        .push(WsMessage::Close(Some(WsClose {
            code: 1000,
            reason: "done".to_string(),
        })))
        .await;
    assert!(
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap()
            .is_ok()
    );
}

#[test]
fn converter_error_paths_and_json_validation() {
    let mut converter = HttpResponseConverter::new(default_rewrite());
    assert!(
        converter
            .push_frame(oxa_sse::Frame::new("", Vec::new()))
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        converter.push_frame(oxa_sse::Frame::new("", vec![0xff])),
        Err(WsConnectionError::Protocol(_))
    ));
    assert!(matches!(
        converter.push_frame(oxa_sse::Frame::new("", b"not json".to_vec())),
        Err(WsConnectionError::Protocol(_))
    ));
    converter
        .push_frame(sse_frame(&json!({
            "type": "response.completed",
            "response": {"id": "r1"}
        })))
        .unwrap();
    assert!(matches!(
        converter.push_frame(sse_frame(&json!({"type": "response.created"}))),
        Err(WsConnectionError::Protocol(_))
    ));

    assert!(HttpResponseConverter::from_json(json!([]), default_rewrite()).is_err());
    assert!(
        HttpResponseConverter::from_json(json!({"status": "completed"}), default_rewrite())
            .is_err()
    );
    assert!(
        HttpResponseConverter::from_json(json!({"id": "r1", "output": [1]}), default_rewrite())
            .is_err()
    );

    let string_error = http_wrapped_error(
        StatusCode::BAD_REQUEST,
        &HeaderMap::new(),
        br#"{"error":"bad"}"#,
    );
    assert_eq!(string_error["error"]["message"], "bad");
    let direct_error = http_wrapped_error(
        StatusCode::BAD_REQUEST,
        &HeaderMap::new(),
        br#"{"message":"direct"}"#,
    );
    assert_eq!(direct_error["error"]["message"], "direct");
    let generic = http_wrapped_error(
        StatusCode::BAD_GATEWAY,
        &HeaderMap::new(),
        br#"{"ok":true}"#,
    );
    assert_eq!(generic["error"]["message"], "upstream HTTP error");
    assert!(generic.get("headers").is_none());
}

#[tokio::test]
async fn prepare_http_strips_generate_and_empty_previous() {
    let processor = processor(32 * 1024 * 1024);
    let create = unwrap_create(create_data(
        &processor,
        json!({
            "type": "response.create",
            "model": "gpt-6.3-astra",
            "generate": true,
            "input": []
        }),
    ));
    let HttpCreateAction::Forward { request } = prepare_http_action(&processor, &create).unwrap()
    else {
        panic!("expected forward for generate=true");
    };
    let bytes = request.into_body().collect().await.unwrap().to_bytes();
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert!(value.get("generate").is_none());
    assert!(value.get("type").is_none());

    let create = unwrap_create(create_data(
        &processor,
        json!({
            "type": "response.create",
            "model": "gpt-6.3-astra",
            "previous_response_id": "",
            "input": []
        }),
    ));
    let HttpCreateAction::Forward { request } = prepare_http_action(&processor, &create).unwrap()
    else {
        panic!("expected forward for empty previous_response_id");
    };
    let bytes = request.into_body().collect().await.unwrap().to_bytes();
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert!(value.get("previous_response_id").is_none());
    assert!(value.get("type").is_none());
}

#[tokio::test]
async fn http_non_success_preserves_status_and_retry_after() {
    let body = Bytes::from(
        serde_json::to_vec(&json!({
            "error": {"message": "rate limited", "type": "rate_limit_error", "code": "rate_limit"}
        }))
        .unwrap(),
    );
    let (port, _requests, mock_task) = spawn_fixed_response(
        429,
        vec![("content-type", "application/json"), ("retry-after", "3")],
        body,
    )
    .await;
    let (processor, config) = processor_and_config(port, 32 * 1024 * 1024);
    let (mut downstream, _shutdown, task) = spawn_http_connection(processor, &config);
    downstream
        .push(common::text_message(create_payload()))
        .await;
    let error = text_json(&recv_timeout(&mut downstream).await);
    assert_eq!(error["type"], "error");
    assert_eq!(error["status"], 429);
    assert_eq!(error["error"]["message"], "rate limited");
    assert_eq!(error["headers"]["retry-after"], "3");
    close_http_connection(&downstream, task).await;
    mock_task.abort();
}

#[tokio::test]
async fn http_json_success_converts_output_items() {
    let body = Bytes::from(
        serde_json::to_vec(&json!({
            "id": "resp_json",
            "status": "completed",
            "model": "gpt-6.3-astra",
            "output": [{"type": "message", "role": "assistant", "content": []}]
        }))
        .unwrap(),
    );
    let (port, _requests, mock_task) = spawn_fixed_response(
        200,
        vec![
            ("content-type", "application/json"),
            ("x-codex-turn-state", "turn-json"),
        ],
        body,
    )
    .await;
    let (processor, config) = processor_and_config(port, 32 * 1024 * 1024);
    let (mut downstream, _shutdown, task) = spawn_http_connection(processor, &config);
    downstream
        .push(common::text_message(create_payload()))
        .await;
    let metadata = text_json(&recv_timeout(&mut downstream).await);
    assert_eq!(metadata["type"], "codex.response.metadata");
    let created = text_json(&recv_timeout(&mut downstream).await);
    assert_eq!(created["type"], "response.created");
    let item = text_json(&recv_timeout(&mut downstream).await);
    assert_eq!(item["type"], "response.output_item.done");
    let completed = text_json(&recv_timeout(&mut downstream).await);
    assert_eq!(completed["type"], "response.completed");
    close_http_connection(&downstream, task).await;
    mock_task.abort();
}

#[tokio::test]
async fn http_invalid_json_and_content_type_return_errors() {
    let cases = [
        (
            200_u16,
            "application/json",
            b"not-json".as_slice(),
            "upstream_response_invalid",
        ),
        (
            200,
            "application/json",
            b"{\"output\":[]}".as_slice(),
            "upstream_response_invalid",
        ),
        (
            200,
            "text/plain",
            b"hello".as_slice(),
            "upstream_response_invalid",
        ),
    ];
    for (status, content_type, body, expected_code) in cases {
        let (port, _requests, mock_task) = spawn_fixed_response(
            status,
            vec![("content-type", content_type)],
            Bytes::copy_from_slice(body),
        )
        .await;
        let (processor, config) = processor_and_config(port, 32 * 1024 * 1024);
        let (mut downstream, _shutdown, task) = spawn_http_connection(processor, &config);
        downstream
            .push(common::text_message(create_payload()))
            .await;
        let error = text_json(&recv_timeout(&mut downstream).await);
        assert_eq!(error["type"], "error");
        assert_eq!(error["status"], 502);
        assert_eq!(error["error"]["code"], expected_code);
        close_http_connection(&downstream, task).await;
        mock_task.abort();
    }
}

#[tokio::test]
async fn http_forward_connection_failure_returns_error() {
    let (processor, config) = processor_and_config(9, 32 * 1024 * 1024);
    let (mut downstream, _shutdown, task) = spawn_http_connection(processor, &config);
    downstream
        .push(common::text_message(create_payload()))
        .await;
    let error = text_json(&recv_timeout(&mut downstream).await);
    assert_eq!(error["type"], "error");
    assert_eq!(error["status"], 502);
    assert_eq!(error["error"]["code"], "upstream_error");
    close_http_connection(&downstream, task).await;
}

#[tokio::test]
async fn http_initial_shutdown_and_idle_control_frames() {
    let (processor, config) = processor_and_config(9, 32 * 1024 * 1024);
    let proxy = Arc::new(Proxy::new(&config).unwrap());
    let (downstream, mut down_handle) = common::scripted_peer(16);
    let (_shutdown_tx, shutdown_rx) = watch::channel(true);
    let task = tokio::spawn(run_http_connection(
        downstream,
        processor,
        proxy.clone(),
        Arc::new(Metrics::new()),
        shutdown_rx,
    ));
    assert_eq!(
        close_code(&recv_timeout(&mut down_handle).await),
        Some(1001)
    );
    assert!(
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap()
            .is_ok()
    );

    let (processor, config) = processor_and_config(9, 32 * 1024 * 1024);
    let (mut downstream, _shutdown, task) = spawn_http_connection(processor, &config);
    downstream
        .push(WsMessage::Binary(Bytes::from_static(b"x")))
        .await;
    assert_eq!(close_code(&recv_timeout(&mut downstream).await), Some(1003));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap(),
        Err(WsConnectionError::Protocol(_))
    ));

    let (processor, config) = processor_and_config(9, 32 * 1024 * 1024);
    let (mut downstream, _shutdown, task) = spawn_http_connection(processor, &config);
    downstream
        .push(WsMessage::Ping(Bytes::from_static(b"p")))
        .await;
    assert!(matches!(
        recv_timeout(&mut downstream).await,
        WsMessage::Pong(_)
    ));
    downstream
        .push(WsMessage::Pong(Bytes::from_static(b"p")))
        .await;
    close_http_connection(&downstream, task).await;
}

#[tokio::test]
async fn http_sse_error_and_interrupt_without_template_paths() {
    let (port, _requests, mock_task) = spawn_fixed_response(
        200,
        vec![("content-type", "text/event-stream")],
        Bytes::from_static(b"data: not-json\n\n"),
    )
    .await;
    let (processor, config) = processor_and_config(port, 32 * 1024 * 1024);
    let (mut downstream, _shutdown, task) = spawn_http_connection(processor, &config);
    downstream
        .push(common::text_message(create_payload()))
        .await;
    let error = text_json(&recv_timeout(&mut downstream).await);
    assert_eq!(error["type"], "error");
    assert_eq!(error["error"]["code"], "stream_error");
    close_http_connection(&downstream, task).await;
    mock_task.abort();

    let created_only = sse_block(&created_event("resp_no_terminal"));
    let (port, _requests, mock_task) = spawn_fixed_response(
        200,
        vec![("content-type", "text/event-stream")],
        created_only,
    )
    .await;
    let (processor, config) = processor_and_config(port, 32 * 1024 * 1024);
    let (mut downstream, _shutdown, task) = spawn_http_connection(processor, &config);
    downstream
        .push(common::text_message(create_payload()))
        .await;
    assert_eq!(
        text_json(&recv_timeout(&mut downstream).await)["type"],
        "response.created"
    );
    let error = text_json(&recv_timeout(&mut downstream).await);
    assert_eq!(error["error"]["code"], "stream_error");
    close_http_connection(&downstream, task).await;
    mock_task.abort();

    let (port, _requests, _cancel, tx, mock_task) = spawn_sse_streaming(sse_block(&json!({
        "type": "response.in_progress",
        "response": {"id": "resp_progress"}
    })))
    .await;
    let (processor, config) = processor_and_config(port, 32 * 1024 * 1024);
    let (mut downstream, _shutdown, task) = spawn_http_connection(processor, &config);
    downstream
        .push(common::text_message(create_payload()))
        .await;
    assert_eq!(
        text_json(&recv_timeout(&mut downstream).await)["type"],
        "response.in_progress"
    );
    downstream
        .push(common::text_message(json!({
            "type": "response.interrupt",
            "response_id": "resp_progress",
            "mode": "discard_partial_items"
        })))
        .await;
    let failed = text_json(&recv_timeout(&mut downstream).await);
    assert_eq!(failed["type"], "response.interrupt.failed");
    close_http_connection(&downstream, task).await;
    drop(tx);
    mock_task.abort();
}

#[tokio::test]
async fn http_sse_streaming_control_frames() {
    let (port, _requests, _cancel, tx, mock_task) =
        spawn_sse_streaming(sse_block(&created_event("resp_ctrl"))).await;
    let (processor, config) = processor_and_config(port, 32 * 1024 * 1024);
    let (mut downstream, _shutdown, task) = spawn_http_connection(processor, &config);
    downstream
        .push(common::text_message(create_payload()))
        .await;
    assert_eq!(
        text_json(&recv_timeout(&mut downstream).await)["type"],
        "response.created"
    );
    downstream
        .push(WsMessage::Ping(Bytes::from_static(b"p")))
        .await;
    assert!(matches!(
        recv_timeout(&mut downstream).await,
        WsMessage::Pong(_)
    ));
    downstream
        .push(WsMessage::Pong(Bytes::from_static(b"p")))
        .await;
    downstream
        .push(WsMessage::Binary(Bytes::from_static(b"x")))
        .await;
    assert_eq!(close_code(&recv_timeout(&mut downstream).await), Some(1003));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap(),
        Err(WsConnectionError::Protocol(_))
    ));
    drop(tx);
    mock_task.abort();
}

#[tokio::test]
async fn http_content_type_case_insensitive_and_interrupt_mismatch() {
    // Case-insensitive JSON content-type
    let json_body = serde_json::to_vec(&json!({
        "id": "resp_ct", "model": "gpt-luna", "output": [{"type": "message", "role": "assistant", "content": []}]
    })).unwrap();
    let app = Router::new().fallback(any(move || {
        let json_body = json_body.clone();
        async move {
            Response::builder()
                .status(200)
                .header("content-type", "Application/JSON; charset=utf-8")
                .body(Body::from(json_body))
                .unwrap()
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let (processor, config) = processor_and_config(port, 32 * 1024 * 1024);
    let (downstream, mut handle) = common::scripted_peer(32);
    let metrics = Arc::new(oxa_guard::metrics::Metrics::new());
    let proxy = Arc::new(Proxy::new(&config).unwrap());
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(run_http_connection(
        downstream,
        processor,
        proxy,
        metrics,
        shutdown_rx,
    ));
    handle.push(text_message_create()).await;
    let first = text_json(&common::recv_timeout(&mut handle).await);
    assert_eq!(
        first["type"], "response.created",
        "case-insensitive JSON content-type failed: {first}"
    );
    close_common_http(&mut handle, task).await;

    // Interrupt with mismatched response_id does not emit accepted/incomplete
    let (port, _req, _cancel, tx, _mock) =
        spawn_sse_streaming(sse_block(&created_event("resp_real"))).await;
    let (processor, config) = processor_and_config(port, 32 * 1024 * 1024);
    let (downstream, mut handle) = common::scripted_peer(32);
    let metrics = Arc::new(oxa_guard::metrics::Metrics::new());
    let proxy = Arc::new(Proxy::new(&config).unwrap());
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(run_http_connection(
        downstream,
        processor,
        proxy,
        metrics,
        shutdown_rx,
    ));
    handle.push(text_message_create()).await;
    assert_eq!(
        text_json(&common::recv_timeout(&mut handle).await)["type"],
        "response.created"
    );
    handle.push(common::text_message(json!({
        "type": "response.interrupt", "response_id": "resp_other", "mode": "discard_partial_items"
    }))).await;
    let failed = text_json(&common::recv_timeout(&mut handle).await);
    assert_eq!(
        failed["type"], "response.interrupt.failed",
        "expected failed, got {failed}"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(100), handle.next())
            .await
            .is_err(),
        "must not emit accepted or incomplete after failed"
    );
    drop(tx);
    close_common_http(&mut handle, task).await;
}

fn text_message_create() -> WsMessage {
    common::text_message(json!({
        "type": "response.create", "model": "gpt-6.3-astra", "input": "hi", "stream": true
    }))
}

async fn close_common_http(
    handle: &mut common::ScriptedPeerHandle,
    task: tokio::task::JoinHandle<Result<(), WsConnectionError>>,
) {
    handle
        .push(WsMessage::Close(Some(WsClose {
            code: 1000,
            reason: String::new(),
        })))
        .await;
    let joined = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("http connection task did not finish after client Close")
        .expect("http connection task join failed");
    assert!(joined.is_ok(), "expected clean close, got {joined:?}");
}
#[tokio::test]
async fn http_forward_error_records_duration_metric() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_port = listener.local_addr().unwrap().port();
    drop(listener);

    let (processor, config) = processor_and_config(dead_port, 32 * 1024 * 1024);
    let metrics = Arc::new(oxa_guard::metrics::Metrics::new());
    let before = metrics.encode();
    let before_count = histogram_count(&before);
    let proxy = Arc::new(Proxy::new(&config).unwrap());
    let (downstream, mut handle) = common::scripted_peer(16);
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(run_http_connection(
        downstream,
        processor,
        proxy,
        metrics.clone(),
        shutdown_rx,
    ));
    handle.push(text_message_create()).await;
    let err = text_json(&common::recv_timeout(&mut handle).await);
    assert_eq!(err["type"], "error");
    close_common_http(&mut handle, task).await;
    let after = metrics.encode();
    let after_count = histogram_count(&after);
    assert!(
        after_count > before_count,
        "expected request duration histogram incremented on forward failure\nbefore={before_count} after={after_count}"
    );
}

fn histogram_count(metrics_text: &str) -> u64 {
    for line in metrics_text.lines() {
        if line.starts_with("oxa_guard_websocket_request_duration_seconds_count")
            && let Some(v) = line.rsplit(' ').next()
            && let Ok(n) = v.parse::<u64>()
        {
            return n;
        }
    }
    0
}

#[tokio::test]
async fn http_sse_tail_drained_and_connection_reused() {
    let client_ports = Arc::new(tokio::sync::Mutex::new(Vec::<u16>::new()));
    let client_ports_h = client_ports.clone();
    let app = Router::new().fallback(any(
        move |axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<
            std::net::SocketAddr,
        >,
              _req: axum::extract::Request| {
            let ports = client_ports_h.clone();
            async move {
                ports.lock().await.push(peer.port());
                let head = format!(
                    "data: {}\n\ndata: {}\n\n",
                    created_event("resp_keepalive"),
                    completed_event("resp_keepalive")
                );
                let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(4);
                tokio::spawn(async move {
                    tx.send(Ok(Bytes::from(head))).await.unwrap();
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    let _ = tx.send(Ok(Bytes::from_static(b"data: [DONE]\n\n"))).await;
                });
                let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
                Response::builder()
                    .status(200)
                    .header("content-type", "text/event-stream")
                    .body(Body::from_stream(stream))
                    .unwrap()
            }
        },
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .await
        .unwrap()
    });

    let (processor, config) = processor_and_config(port, 32 * 1024 * 1024);
    let (downstream, mut handle) = common::scripted_peer(32);
    let metrics = Arc::new(oxa_guard::metrics::Metrics::new());
    let proxy = Arc::new(Proxy::new(&config).unwrap());
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(run_http_connection(
        downstream,
        processor,
        proxy,
        metrics,
        shutdown_rx,
    ));

    for round in 0..2 {
        handle.push(text_message_create()).await;
        // Expect created and completed (no extra stream_error after completed)
        assert_eq!(
            text_json(&common::recv_timeout(&mut handle).await)["type"],
            "response.created"
        );
        assert_eq!(
            text_json(&common::recv_timeout(&mut handle).await)["type"],
            "response.completed"
        );
        let extra = tokio::time::timeout(Duration::from_millis(100), handle.next()).await;
        assert!(
            extra.is_err(),
            "round {round}: unexpected extra message after completed"
        );
    }
    close_common_http(&mut handle, task).await;
    let ports = client_ports.lock().await;
    assert_eq!(ports.len(), 2);
    assert_eq!(
        ports[0], ports[1],
        "expected keep-alive TCP connection reuse, got ports {ports:?}"
    );
}

async fn spawn_custom_upstream_router(app: Router) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (port, task)
}

fn spawn_tracked_http(
    port: u16,
    max_body_bytes: usize,
    metrics: &Arc<oxa_guard::metrics::Metrics>,
) -> (
    common::ScriptedPeerHandle,
    watch::Sender<bool>,
    tokio::task::JoinHandle<Result<(), WsConnectionError>>,
) {
    let (processor, config) = processor_and_config(port, max_body_bytes);
    let (downstream, handle) = common::scripted_peer(32);
    let proxy = Arc::new(Proxy::new(&config).unwrap());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(run_http_connection(
        downstream,
        processor,
        proxy,
        metrics.clone(),
        shutdown_rx,
    ));
    (handle, shutdown_tx, task)
}

fn sse_response(events: Vec<Value>) -> axum::response::Response {
    axum::response::Response::builder()
        .status(200)
        .header("content-type", "text/event-stream")
        .body(Body::from(sse_payload(&events)))
        .unwrap()
}

#[tokio::test]
async fn http_stale_or_unknown_interrupt_does_not_cancel_active_stream() {
    let (port, _requests, cancel, tx, mock_task) =
        spawn_sse_streaming(sse_block(&created_event("resp_live"))).await;
    let metrics = Arc::new(oxa_guard::metrics::Metrics::new());
    let (mut handle, _shutdown, task) = spawn_tracked_http(port, 32 * 1024 * 1024, &metrics);

    handle.push(common::text_message(create_payload())).await;
    assert_eq!(
        text_json(&recv_timeout(&mut handle).await)["type"],
        "response.created"
    );

    handle
        .push(common::text_message(json!({
            "type": "response.interrupt", "response_id": "resp_OLD_OTHER", "mode": "discard_partial_items"
        })))
        .await;
    let failed = text_json(&recv_timeout(&mut handle).await);
    assert_eq!(failed["type"], "response.interrupt.failed");
    assert!(
        !cancel.load(Ordering::SeqCst),
        "stale interrupt must NOT cancel active upstream HTTP"
    );

    tx.send(sse_block(&completed_event("resp_live")))
        .await
        .unwrap();
    let completed = text_json(&recv_timeout(&mut handle).await);
    assert_eq!(
        completed["type"], "response.completed",
        "active stream must reach completed, got {completed}"
    );

    close_common_http(&mut handle, task).await;
    drop(tx);
    mock_task.abort();

    // Interrupt while upstream response headers are still pending -> failed, request still completes.
    let pending_headers = Arc::new(tokio::sync::Notify::new());
    let notify_h = pending_headers.clone();
    let post_count = Arc::new(AtomicUsize::new(0));
    let posts_h = post_count.clone();
    let app = Router::new().fallback(any(move || {
        let notify = notify_h.clone();
        let posts = posts_h.clone();
        async move {
            posts.fetch_add(1, Ordering::SeqCst);
            notify.notified().await;
            sse_response(vec![
                created_event("resp_after_hdr"),
                completed_event("resp_after_hdr"),
            ])
        }
    }));
    let (port, mock_task) = spawn_custom_upstream_router(app).await;
    let metrics = Arc::new(oxa_guard::metrics::Metrics::new());
    let (mut handle, _shutdown, task) = spawn_tracked_http(port, 32 * 1024 * 1024, &metrics);
    handle.push(common::text_message(create_payload())).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    handle
        .push(common::text_message(json!({
            "type": "response.interrupt", "response_id": "resp_whatever", "mode": "discard_partial_items"
        })))
        .await;
    assert_eq!(
        text_json(&recv_timeout(&mut handle).await)["type"],
        "response.interrupt.failed"
    );
    assert_eq!(post_count.load(Ordering::SeqCst), 1);
    pending_headers.notify_waiters();
    assert_eq!(
        text_json(&recv_timeout(&mut handle).await)["type"],
        "response.created"
    );
    assert_eq!(
        text_json(&recv_timeout(&mut handle).await)["type"],
        "response.completed"
    );
    close_common_http(&mut handle, task).await;
    mock_task.abort();
}

#[tokio::test]
async fn http_pending_headers_rejects_second_create_with_1008_and_cancels_on_close() {
    let post_count = Arc::new(AtomicUsize::new(0));
    let posts_h = post_count.clone();
    let app = Router::new().fallback(any(move || {
        let posts = posts_h.clone();
        async move {
            posts.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(1500)).await;
            sse_response(vec![created_event("slow"), completed_event("slow")])
        }
    }));
    let (port, mock_task) = spawn_custom_upstream_router(app).await;
    let metrics = Arc::new(oxa_guard::metrics::Metrics::new());
    let (mut handle, _shutdown, task) = spawn_tracked_http(port, 32 * 1024 * 1024, &metrics);
    handle.push(common::text_message(create_payload())).await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    handle.push(common::text_message(create_payload())).await;
    let msg = recv_timeout(&mut handle).await;
    assert_eq!(
        close_code(&msg),
        Some(1008),
        "expected Close 1008 for create during pending headers, got {msg:?}"
    );
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("task must finish")
        .unwrap()
        .unwrap_err();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        post_count.load(Ordering::SeqCst),
        1,
        "second create must not reach upstream as another POST"
    );
    mock_task.abort();

    let app2 = Router::new().fallback(any(|| async {
        tokio::time::sleep(Duration::from_millis(800)).await;
        sse_response(vec![created_event("late"), completed_event("late")])
    }));
    let (port2, mock_task2) = spawn_custom_upstream_router(app2).await;
    let metrics2 = Arc::new(oxa_guard::metrics::Metrics::new());
    let (mut handle2, _shutdown2, task2) = spawn_tracked_http(port2, 32 * 1024 * 1024, &metrics2);
    handle2.push(common::text_message(create_payload())).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    handle2
        .push(WsMessage::Close(Some(WsClose {
            code: 1000,
            reason: String::new(),
        })))
        .await;
    let joined = tokio::time::timeout(Duration::from_secs(2), task2)
        .await
        .expect("task must finish promptly after client Close during pending headers")
        .unwrap();
    assert!(joined.is_ok(), "client close is clean: {joined:?}");
    let late = tokio::time::timeout(Duration::from_millis(200), handle2.next()).await;
    assert!(
        !matches!(late, Ok(Some(_))),
        "no late message after Close, got {late:?}"
    );
    mock_task2.abort();
}

#[tokio::test]
async fn http_json_status_failed_incomplete_are_not_converted_to_completed() {
    for (status, expected_type) in [
        ("completed", "response.completed"),
        ("failed", "response.failed"),
        ("incomplete", "response.incomplete"),
    ] {
        let body = serde_json::to_vec(&json!({
            "id": format!("resp_{status}"), "model": "gpt", "status": status,
            "output": [],
            "error": if status == "failed" { json!({"message":"boom","type":"server_error"}) } else { Value::Null },
            "incomplete_details": if status == "incomplete" { json!({"reason":"max_output_tokens"}) } else { Value::Null }
        }))
        .unwrap();
        let app = Router::new().fallback(any(move || {
            let body = body.clone();
            async move {
                axum::response::Response::builder()
                    .status(200)
                    .header("content-type", "application/json")
                    .body(Body::from(body))
                    .unwrap()
            }
        }));
        let (port, mock_task) = spawn_custom_upstream_router(app).await;
        let metrics = Arc::new(oxa_guard::metrics::Metrics::new());
        let (mut handle, _shutdown, task) = spawn_tracked_http(port, 32 * 1024 * 1024, &metrics);
        handle.push(common::text_message(create_payload())).await;
        let mut types = Vec::new();
        loop {
            let event = text_json(&recv_timeout(&mut handle).await);
            let ty = event["type"].as_str().unwrap().to_string();
            let terminal = matches!(
                ty.as_str(),
                "response.completed" | "response.failed" | "response.incomplete" | "error"
            );
            if ty == "response.failed" {
                assert_eq!(event["response"]["status"], "failed");
            }
            types.push(ty.clone());
            if terminal {
                assert_eq!(
                    ty, expected_type,
                    "status={status} produced wrong terminal event: {types:?}"
                );
                break;
            }
        }
        assert!(!types.contains(&"response.completed".to_string()) || status == "completed");
        close_common_http(&mut handle, task).await;
        mock_task.abort();
    }
}

#[tokio::test]
async fn http_sse_enforces_frame_and_message_size_limits() {
    let big_delta =
        sse_block(&json!({"type":"response.output_text.delta","delta":"y".repeat(1800)}));
    let mut payload = sse_block(&created_event("big")).to_vec();
    payload.extend_from_slice(&big_delta);
    let app = Router::new().fallback(any(move || {
        let payload = payload.clone();
        async move {
            axum::response::Response::builder()
                .status(200)
                .header("content-type", "text/event-stream")
                .body(Body::from(payload))
                .unwrap()
        }
    }));
    let (port, mock_task) = spawn_custom_upstream_router(app).await;
    let metrics = Arc::new(oxa_guard::metrics::Metrics::new());
    let (mut handle, _s, task) = spawn_tracked_http(port, 1024, &metrics);
    handle.push(common::text_message(create_payload())).await;
    let mut got_close = None;
    for _ in 0..4 {
        let msg = recv_timeout(&mut handle).await;
        if let Some(code) = close_code(&msg) {
            got_close = Some(code);
            break;
        }
    }
    assert_eq!(
        got_close,
        Some(1009),
        "expected Close 1009 for oversized SSE frame"
    );
    let _ = task.await;
    mock_task.abort();

    let mut partial = b"data: ".to_vec();
    partial.extend_from_slice(&vec![b'x'; 1600]);
    let app2 = Router::new().fallback(any(move || {
        let partial = partial.clone();
        async move {
            axum::response::Response::builder()
                .status(200)
                .header("content-type", "text/event-stream")
                .body(Body::from(partial))
                .unwrap()
        }
    }));
    let (port2, mock_task2) = spawn_custom_upstream_router(app2).await;
    let metrics2 = Arc::new(oxa_guard::metrics::Metrics::new());
    let (mut handle2, _s2, task2) = spawn_tracked_http(port2, 1024, &metrics2);
    handle2.push(common::text_message(create_payload())).await;
    let mut got_close2 = None;
    for _ in 0..4 {
        let msg = recv_timeout(&mut handle2).await;
        if let Some(code) = close_code(&msg) {
            got_close2 = Some(code);
            break;
        }
    }
    assert_eq!(
        got_close2,
        Some(1009),
        "expected Close 1009 for oversized unterminated SSE frame"
    );
    let _ = task2.await;
    mock_task2.abort();
}

#[tokio::test]
async fn http_sse_eof_flushes_unterminated_final_frame() {
    let tail = format!("data: {}", completed_event("resp_tail"));
    let mut body = sse_block(&created_event("resp_tail")).to_vec();
    body.extend_from_slice(tail.as_bytes());
    let app = Router::new().fallback(any(move || {
        let body = body.clone();
        async move {
            axum::response::Response::builder()
                .status(200)
                .header("content-type", "text/event-stream")
                .body(Body::from(body))
                .unwrap()
        }
    }));
    let (port, mock_task) = spawn_custom_upstream_router(app).await;
    let metrics = Arc::new(oxa_guard::metrics::Metrics::new());
    let (mut handle, _s, task) = spawn_tracked_http(port, 32 * 1024 * 1024, &metrics);
    handle.push(common::text_message(create_payload())).await;
    assert_eq!(
        text_json(&recv_timeout(&mut handle).await)["type"],
        "response.created"
    );
    let last = text_json(&recv_timeout(&mut handle).await);
    assert_eq!(
        last["type"], "response.completed",
        "unterminated final SSE block must be flushed on EOF: {last}"
    );
    close_common_http(&mut handle, task).await;
    mock_task.abort();
}

#[tokio::test]
async fn http_drain_phase_new_create_switches_without_waiting_for_tail() {
    let posts = Arc::new(AtomicUsize::new(0));
    let posts_h = posts.clone();
    let app = Router::new().fallback(any(move || {
        let posts = posts_h.clone();
        async move {
            let n = posts.fetch_add(1, Ordering::SeqCst);
            let head = [
                sse_block(&created_event(&format!("turn_{n}"))),
                sse_block(&completed_event(&format!("turn_{n}"))),
            ]
            .concat();
            let stream = if n == 0 {
                // First turn leaves its tail hanging for 3s.
                futures_util::stream::once(async move {
                    Ok::<bytes::Bytes, std::io::Error>(bytes::Bytes::from(head))
                })
                .chain(futures_util::stream::pending())
                .boxed()
            } else {
                futures_util::stream::once(async move {
                    Ok::<bytes::Bytes, std::io::Error>(bytes::Bytes::from(head))
                })
                .boxed()
            };
            Response::builder()
                .status(200)
                .header("content-type", "text/event-stream")
                .body(Body::from_stream(stream))
                .unwrap()
        }
    }));
    let (port, mock_task) = spawn_custom_upstream_router(app).await;
    let metrics = Arc::new(oxa_guard::metrics::Metrics::new());
    let (mut handle, _s, task) = spawn_tracked_http(port, 32 * 1024 * 1024, &metrics);

    handle.push(text_message_create()).await;
    assert_eq!(
        text_json(&common::recv_timeout(&mut handle).await)["type"],
        "response.created"
    );
    assert_eq!(
        text_json(&common::recv_timeout(&mut handle).await)["type"],
        "response.completed"
    );

    let start = std::time::Instant::now();
    handle.push(text_message_create()).await;
    assert_eq!(
        text_json(&common::recv_timeout(&mut handle).await)["type"],
        "response.created"
    );
    assert_eq!(
        text_json(&common::recv_timeout(&mut handle).await)["type"],
        "response.completed"
    );
    assert!(
        start.elapsed() < Duration::from_millis(600),
        "second create waited on old tail drain: {:?}",
        start.elapsed()
    );

    close_common_http(&mut handle, task).await;
    mock_task.abort();
}

#[tokio::test]
async fn http_sse_tail_drain_does_not_block_ping_or_duration() {
    let head = [
        sse_block(&created_event("drain")),
        sse_block(&completed_event("drain")),
    ]
    .concat();
    let app = Router::new().fallback(any(move || {
        let head = head.clone();
        async move {
            let stream = futures_util::stream::once(async move {
                Ok::<bytes::Bytes, std::io::Error>(bytes::Bytes::from(head))
            })
            .chain(futures_util::stream::pending());
            axum::response::Response::builder()
                .status(200)
                .header("content-type", "text/event-stream")
                .body(Body::from_stream(stream))
                .unwrap()
        }
    }));
    let (port, mock_task) = spawn_custom_upstream_router(app).await;
    let metrics = Arc::new(oxa_guard::metrics::Metrics::new());
    let (mut handle, _s, task) = spawn_tracked_http(port, 32 * 1024 * 1024, &metrics);
    handle.push(common::text_message(create_payload())).await;
    assert_eq!(
        text_json(&recv_timeout(&mut handle).await)["type"],
        "response.created"
    );
    assert_eq!(
        text_json(&recv_timeout(&mut handle).await)["type"],
        "response.completed"
    );
    handle
        .push(WsMessage::Ping(bytes::Bytes::from_static(b"ping")))
        .await;
    let t = std::time::Instant::now();
    let pong = recv_timeout(&mut handle).await;
    let elapsed = t.elapsed();
    assert!(
        matches!(pong, WsMessage::Pong(_)),
        "expected Pong, got {pong:?}"
    );
    assert!(
        elapsed < Duration::from_millis(300),
        "Ping was blocked by tail drain: {elapsed:?}"
    );
    let text = metrics.encode();
    assert!(
        text.contains("oxa_guard_websocket_request_duration_seconds_count"),
        "{text}"
    );
    close_common_http(&mut handle, task).await;
    mock_task.abort();
}

#[tokio::test]
async fn http_invalid_generate_and_previous_types_are_rejected_400() {
    for extra in [
        json!({"generate": "false"}),
        json!({"previous_response_id": 42}),
    ] {
        let processor = processor(32 * 1024 * 1024);
        let mut payload = json!({"type": "response.create", "model": "gpt", "input": []});
        for (k, v) in extra.as_object().unwrap() {
            payload[k] = v.clone();
        }
        let data = create_data(&processor, payload);
        let create = unwrap_create(data);
        let err = prepare_http_action(&processor, &create).unwrap_err();
        assert_eq!(
            err.status(),
            StatusCode::BAD_REQUEST,
            "invalid field type must be 400"
        );
    }
}
