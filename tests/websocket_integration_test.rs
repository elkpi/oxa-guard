mod common;

use common::recv_timeout;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::Request;
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use bytes::Bytes;
use futures_util::SinkExt;
use futures_util::StreamExt;
use http::{HeaderMap, Method, StatusCode};
use oxa_guard::config::Config;
use oxa_guard::metrics::Metrics;
use oxa_guard::route::{RequestMeta, RouteMatcher};
use oxa_guard::server::{ConnectionTracker, build_router_with_tracker};
use oxa_guard::websocket::{CreateProcessor, WsMessage};
use oxa_guard::websocket_native::run_native_connection;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, mpsc, watch};
use tokio::task::JoinHandle;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

fn server_config(upstream_port: u16, supports_websockets: bool, max_body_bytes: usize) -> Config {
    toml::from_str(&format!(
        r#"
[server]
listen = "127.0.0.1:0"
max_body_bytes = {max_body_bytes}
stream_idle_timeout = "5s"

[upstreams.magpie]
base_url = "http://127.0.0.1:{upstream_port}"
supports_websockets = {supports_websockets}

[[routes]]
name = "codex-main"
match = {{ path_prefix = "/v1/responses" }}
source = "openai_responses"
target = "openai_responses"
action = "passthrough"
upstream = "magpie"
"#
    ))
    .unwrap()
}

async fn spawn_app(config: Config, tracker: ConnectionTracker) -> (SocketAddr, JoinHandle<()>) {
    let app = build_router_with_tracker(config, tracker);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });
    (addr, task)
}

async fn spawn_axum(app: Router) -> (u16, JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (port, task)
}

fn sse_bytes(events: &[Value]) -> Bytes {
    let mut output = String::new();
    for event in events {
        output.push_str("data: ");
        output.push_str(&serde_json::to_string(event).unwrap());
        output.push_str("\n\n");
    }
    output.push_str("data: [DONE]\n\n");
    Bytes::from(output)
}

fn create_json() -> String {
    serde_json::to_string(&json!({
        "type": "response.create",
        "model": "gpt-6.3-astra",
        "stream": true,
        "input": [{"type": "message", "role": "user", "content": []}]
    }))
    .unwrap()
}

#[tokio::test]
async fn native_upgrade_exposes_upstream_101_metadata() {
    let (upstream_addr, _rx, upstream_task) = common::spawn_handshake_server(
        101,
        vec![
            ("openai-model", "gpt-test"),
            ("x-codex-turn-state", "state-1"),
            ("x-codex-websocket-max-message-bytes", "8388608"),
        ],
    )
    .await;
    let config = server_config(upstream_addr.port(), true, 4 * 1024 * 1024);
    let tracker = ConnectionTracker::new();
    let (addr, server_task) = spawn_app(config, tracker.clone()).await;

    let (ws, response) = connect_async(format!("ws://{addr}/v1/responses"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
    assert_eq!(
        response
            .headers()
            .get("openai-model")
            .and_then(|value| value.to_str().ok()),
        Some("gpt-test")
    );
    assert_eq!(
        response
            .headers()
            .get("x-codex-turn-state")
            .and_then(|value| value.to_str().ok()),
        Some("state-1")
    );
    assert_eq!(
        response
            .headers()
            .get("x-codex-websocket-max-message-bytes")
            .and_then(|value| value.to_str().ok()),
        Some("4194304")
    );
    drop(ws);
    tracker.close_all();
    let _ = tokio::time::timeout(Duration::from_secs(2), tracker.wait_empty()).await;
    tracker.abort_all();
    upstream_task.abort();
    server_task.abort();
}

#[tokio::test]
async fn unsupported_upstream_uses_http_without_client_reconnect() {
    let posts = Arc::new(AtomicUsize::new(0));
    let posts_handler = posts.clone();
    let app = Router::new().fallback(any(move |req: Request| {
        let posts = posts_handler.clone();
        async move {
            if req.headers().contains_key("upgrade") {
                return (StatusCode::UPGRADE_REQUIRED, "upgrade required").into_response();
            }
            posts.fetch_add(1, Ordering::SeqCst);
            let body = sse_bytes(&[
                json!({"type": "response.created", "response": {"id": "resp_http"}}),
                json!({
                    "type": "response.completed",
                    "response": {"id": "resp_http", "status": "completed", "output": []}
                }),
            ]);
            Response::builder()
                .status(200)
                .header("content-type", "text/event-stream")
                .body(Body::from(body))
                .unwrap()
        }
    }));
    let (upstream_port, upstream_task) = spawn_axum(app).await;
    let config = server_config(upstream_port, true, 4 * 1024 * 1024);
    let tracker = ConnectionTracker::new();
    let (addr, server_task) = spawn_app(config, tracker.clone()).await;

    let (mut ws, response) = connect_async(format!("ws://{addr}/v1/responses"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
    assert!(response.headers().get("openai-model").is_none());
    assert_eq!(
        response
            .headers()
            .get("x-codex-websocket-max-message-bytes")
            .and_then(|value| value.to_str().ok()),
        Some("4194304")
    );
    ws.send(Message::Text(create_json().into())).await.unwrap();
    let first = ws.next().await.unwrap().unwrap();
    let Message::Text(first) = first else {
        panic!("expected text");
    };
    let first: Value = serde_json::from_str(&first).unwrap();
    assert_eq!(first["type"], "response.created");
    let second = ws.next().await.unwrap().unwrap();
    let Message::Text(second) = second else {
        panic!("expected text");
    };
    let second: Value = serde_json::from_str(&second).unwrap();
    assert_eq!(second["type"], "response.completed");
    assert_eq!(posts.load(Ordering::SeqCst), 1);

    let _ = ws.close(None).await;
    tracker.close_all();
    let _ = tokio::time::timeout(Duration::from_secs(2), tracker.wait_empty()).await;
    tracker.abort_all();
    upstream_task.abort();
    server_task.abort();
}

#[tokio::test]
async fn ambiguous_plan_returns_426_before_upgrade() {
    let config: Config = toml::from_str(
        r#"
[server]
listen = "127.0.0.1:0"

[upstreams.magpie]
base_url = "http://127.0.0.1:9"
supports_websockets = true

[upstreams.other]
base_url = "http://127.0.0.1:10"
supports_websockets = true

[[routes]]
name = "review"
priority = 10
match = { model = ["codex-auto-review"] }
action = "passthrough"
upstream = "magpie"

[[routes]]
name = "main"
priority = 20
match = { path_prefix = "/v1/responses" }
action = "passthrough"
upstream = "other"
"#,
    )
    .unwrap();
    let tracker = ConnectionTracker::new();
    let (addr, server_task) = spawn_app(config, tracker.clone()).await;
    let error = connect_async(format!("ws://{addr}/v1/responses"))
        .await
        .unwrap_err();
    match error {
        tokio_tungstenite::tungstenite::Error::Http(response) => {
            assert_eq!(response.status(), StatusCode::UPGRADE_REQUIRED);
        }
        other => panic!("expected HTTP 426, got {other:?}"),
    }
    server_task.abort();
}

async fn raw_ws_connect(addr: SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let request = format!(
        "GET /v1/responses HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut head = Vec::new();
    let mut byte = [0_u8; 1];
    while !head.windows(4).any(|window| window == b"\r\n\r\n") {
        stream.read_exact(&mut byte).await.unwrap();
        head.push(byte[0]);
    }
    let head = String::from_utf8(head).unwrap();
    assert!(head.starts_with("HTTP/1.1 101"), "{head}");
    stream
}

async fn send_masked_frame(stream: &mut TcpStream, opcode: u8, fin: bool, payload: &[u8]) {
    let mask = [1_u8, 2, 3, 4];
    let first = (if fin { 0x80 } else { 0 }) | opcode;
    let mut frame = Vec::new();
    frame.push(first);
    let length = payload.len();
    if length < 126 {
        frame.push(0x80 | length as u8);
    } else if length < 65_536 {
        frame.push(0x80 | 126);
        frame.extend_from_slice(&(length as u16).to_be_bytes());
    } else {
        frame.push(0x80 | 127);
        frame.extend_from_slice(&(length as u64).to_be_bytes());
    }
    frame.extend_from_slice(&mask);
    for (index, byte) in payload.iter().enumerate() {
        frame.push(byte ^ mask[index % 4]);
    }
    stream.write_all(&frame).await.unwrap();
    stream.flush().await.unwrap();
}

async fn read_server_frame(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut header = [0_u8; 2];
    stream.read_exact(&mut header).await.unwrap();
    let opcode = header[0] & 0x0F;
    let mut length = (header[1] & 0x7F) as usize;
    if length == 126 {
        let mut ext = [0_u8; 2];
        stream.read_exact(&mut ext).await.unwrap();
        length = u16::from_be_bytes(ext) as usize;
    } else if length == 127 {
        let mut ext = [0_u8; 8];
        stream.read_exact(&mut ext).await.unwrap();
        length = u64::from_be_bytes(ext) as usize;
    }
    let mut payload = vec![0_u8; length];
    stream.read_exact(&mut payload).await.unwrap();
    (opcode, payload)
}

#[tokio::test]
async fn fragmented_message_over_limit_closes_1009() {
    let config = server_config(9, false, 256);
    let tracker = ConnectionTracker::new();
    let (addr, server_task) = spawn_app(config, tracker.clone()).await;
    let mut stream = raw_ws_connect(addr).await;
    let payload = vec![b'a'; 200];
    send_masked_frame(&mut stream, 1, false, &payload).await;
    send_masked_frame(&mut stream, 0, true, &payload).await;
    let deadline = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let (opcode, payload) = read_server_frame(&mut stream).await;
            if opcode == 8 {
                return payload;
            }
        }
    })
    .await
    .expect("timed out waiting for close");
    assert!(deadline.len() >= 2);
    assert_eq!(u16::from_be_bytes([deadline[0], deadline[1]]), 1009);
    tracker.close_all();
    let _ = tokio::time::timeout(Duration::from_secs(2), tracker.wait_empty()).await;
    server_task.abort();
}

fn native_processor(port: u16) -> CreateProcessor {
    let config = server_config(port, true, 32 * 1024 * 1024);
    let matcher = Arc::new(RouteMatcher::new(config.routes.clone()));
    let headers = HeaderMap::new();
    let meta = RequestMeta {
        method: &Method::GET,
        path: "/v1/responses",
        headers: &headers,
        body: None,
    };
    let plan = matcher.plan_websocket(&config.upstreams, &meta).unwrap();
    CreateProcessor::new(
        Arc::new(config),
        matcher,
        plan,
        Method::GET,
        "/v1/responses".to_string(),
        None,
        headers,
    )
}

#[tokio::test]
async fn slow_client_does_not_read_ahead() {
    let (downstream, mut downstream_handle, gate) = common::scripted_peer_gated(32, 0);
    let (upstream, mut upstream_handle) = common::scripted_peer(32);
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(run_native_connection(
        downstream,
        upstream,
        native_processor(9),
        Arc::new(Metrics::new()),
        shutdown_rx,
    ));
    downstream_handle
        .push(common::text_message(json!({
            "type": "response.create",
            "model": "gpt-6.3-astra",
            "input": []
        })))
        .await;
    let request_message = recv_timeout(&mut upstream_handle).await;
    let request_value: Value = match request_message {
        WsMessage::Text(bytes) => serde_json::from_slice(&bytes).unwrap(),
        other => panic!("expected text, got {other:?}"),
    };
    assert_eq!(request_value["type"], "response.create");
    for index in 0..10 {
        upstream_handle
            .push(common::text_message(json!({
                "type": "response.output_text.delta",
                "delta": format!("chunk-{index}")
            })))
            .await;
    }
    tokio::time::timeout(Duration::from_secs(2), async {
        while downstream_handle.send_attempts() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(upstream_handle.recv_count(), 1);
    gate.add_permits(10);
    for index in 0..10 {
        let message = recv_timeout(&mut downstream_handle).await;
        let value: Value = match message {
            WsMessage::Text(bytes) => serde_json::from_slice(&bytes).unwrap(),
            other => panic!("expected text, got {other:?}"),
        };
        assert_eq!(value["delta"], format!("chunk-{index}"));
    }
    task.abort();
}

struct CancelOnDrop(Arc<AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

async fn spawn_streaming_upstream() -> (
    u16,
    Arc<AtomicUsize>,
    Arc<AtomicBool>,
    mpsc::Sender<Bytes>,
    JoinHandle<()>,
) {
    let (tx, rx) = mpsc::channel::<Bytes>(16);
    let rx_slot = Arc::new(Mutex::new(Some(rx)));
    let posts = Arc::new(AtomicUsize::new(0));
    let cancel = Arc::new(AtomicBool::new(false));
    let posts_handler = posts.clone();
    let cancel_handler = cancel.clone();
    let tx_handler = tx.clone();
    let initial = Bytes::from(
        "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_shutdown\"}}\n\n",
    );
    let app = Router::new().fallback(any(move |req: Request| {
        let posts = posts_handler.clone();
        let cancel = cancel_handler.clone();
        let rx_slot = rx_slot.clone();
        let tx = tx_handler.clone();
        let initial = initial.clone();
        async move {
            if req.headers().contains_key("upgrade") {
                return (StatusCode::UPGRADE_REQUIRED, "upgrade required").into_response();
            }
            posts.fetch_add(1, Ordering::SeqCst);
            tx.send(initial).await.unwrap();
            let rx = rx_slot.lock().await.take().unwrap();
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
    let (port, task) = spawn_axum(app).await;
    (port, posts, cancel, tx, task)
}

#[tokio::test]
async fn shutdown_cancels_upgraded_connection_and_http_request() {
    let (upstream_port, posts, cancelled, tx, upstream_task) = spawn_streaming_upstream().await;
    let config = server_config(upstream_port, false, 32 * 1024 * 1024);
    let tracker = ConnectionTracker::new();
    let (addr, server_task) = spawn_app(config, tracker.clone()).await;

    let (mut ws, response) = connect_async(format!("ws://{addr}/v1/responses"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
    ws.send(Message::Text(create_json().into())).await.unwrap();
    let first = ws.next().await.unwrap().unwrap();
    let Message::Text(first) = first else {
        panic!("expected text");
    };
    let first: Value = serde_json::from_str(&first).unwrap();
    assert_eq!(first["type"], "response.created");

    tracker.close_all();
    let close = tokio::time::timeout(Duration::from_secs(2), ws.next())
        .await
        .expect("timed out waiting for close")
        .unwrap()
        .unwrap();
    let Message::Close(Some(frame)) = close else {
        panic!("expected close frame, got {close:?}");
    };
    assert_eq!(u16::from(frame.code), 1001);
    tokio::time::timeout(Duration::from_secs(2), tracker.wait_empty())
        .await
        .expect("tracker did not empty");
    for _ in 0..200 {
        if cancelled.load(Ordering::SeqCst) {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(cancelled.load(Ordering::SeqCst));
    assert_eq!(posts.load(Ordering::SeqCst), 1);
    drop(tx);
    tracker.abort_all();
    upstream_task.abort();
    server_task.abort();
}

#[tokio::test]
async fn ordinary_http_responses_is_unchanged() {
    let app = Router::new().fallback(any(|req: Request| async move {
        assert_eq!(req.method(), Method::POST);
        assert_eq!(req.uri().path(), "/v1/responses");
        Response::builder()
            .status(200)
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::to_vec(&json!({
                    "id": "resp_http",
                    "status": "completed",
                    "model": "gpt-test",
                    "output": []
                }))
                .unwrap(),
            ))
            .unwrap()
    }));
    let (upstream_port, upstream_task) = spawn_axum(app).await;
    let config = server_config(upstream_port, true, 32 * 1024 * 1024);
    let tracker = ConnectionTracker::new();
    let (addr, server_task) = spawn_app(config, tracker.clone()).await;
    let response = reqwest::Client::new()
        .post(format!("http://{addr}/v1/responses"))
        .header("content-type", "application/json")
        .body(serde_json::to_vec(&json!({"model": "gpt-test", "input": []})).unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let body: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    assert_eq!(body["id"], "resp_http");
    upstream_task.abort();
    server_task.abort();
}

#[tokio::test]
async fn native_client_oversized_message_sends_1009_to_both_sides() {
    use futures_util::StreamExt as _;
    // Mock upstream that completes WS handshake and records the Close code it receives
    let upstream_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_port = upstream_listener.local_addr().unwrap().port();
    let upstream_close = Arc::new(AtomicUsize::new(0));
    let close_h = upstream_close.clone();
    let upstream_task = tokio::spawn(async move {
        let (stream, _) = upstream_listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        while let Some(msg) = ws.next().await {
            if let Ok(tokio_tungstenite::tungstenite::Message::Close(Some(cf))) = msg {
                close_h.store(usize::from(u16::from(cf.code)), Ordering::SeqCst);
                break;
            }
        }
    });

    // Gateway upstream route points to mock WS upstream with supports_websockets=true, small max_body_bytes
    let config: Config = toml::from_str(&format!(
        r#"
[server]
listen = "127.0.0.1:0"
max_body_bytes = 128
[upstreams.magpie]
base_url = "http://127.0.0.1:{upstream_port}"
supports_websockets = true
[[routes]]
name = "codex-main"
match = {{ path_prefix = "/v1/responses" }}
source = "openai_responses"
target = "openai_responses"
upstream = "magpie"
"#
    ))
    .unwrap();
    let tracker = ConnectionTracker::new();
    let (addr, server_task) = spawn_app(config, tracker.clone()).await;

    let (mut client_ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/v1/responses"))
        .await
        .unwrap();
    // Send a message larger than gateway max_body_bytes (128)
    client_ws
        .send(tokio_tungstenite::tungstenite::Message::Text(
            "x".repeat(400).into(),
        ))
        .await
        .unwrap();

    let mut client_close = 0_usize;
    let read_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < read_deadline {
        match tokio::time::timeout(Duration::from_millis(300), client_ws.next()).await {
            Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Close(Some(cf))))) => {
                client_close = usize::from(u16::from(cf.code));
                break;
            }
            Ok(Some(Ok(_))) => continue,
            _ => break,
        }
    }
    // Give upstream close propagation a moment
    for _ in 0..30 {
        if upstream_close.load(Ordering::SeqCst) != 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let up_code = upstream_close.load(Ordering::SeqCst);
    assert_eq!(client_close, 1009, "client should receive 1009");
    assert_eq!(
        up_code, 1009,
        "upstream should receive 1009 (got {up_code})"
    );

    tracker.close_all();
    let _ = tokio::time::timeout(Duration::from_secs(2), tracker.wait_empty()).await;
    server_task.abort();
    upstream_task.abort();
}
