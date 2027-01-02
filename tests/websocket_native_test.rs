mod common;

use common::{close_code, recv_timeout, text_json};

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use oxa_guard::config::{Config, LogRotation, LoggingConfig};
use oxa_guard::logging;
use oxa_guard::metrics::Metrics;
use oxa_guard::route::{RequestMeta, RouteMatcher, WsHandshakePlan};
use oxa_guard::websocket::{CreateProcessor, WsClose, WsConnectionError, WsMessage, WsPeer};
use oxa_guard::websocket_native::{NativeConnect, connect_native, run_native_connection};
use serde_json::json;
use tokio::sync::watch;

fn config_and_plan(
    port: u16,
    upstream_extra: &str,
    path_with_query: &str,
) -> (Config, WsHandshakePlan) {
    let config: Config = toml::from_str(&format!(
        r#"
[server]
listen = "127.0.0.1:0"
upstream_connect_timeout = "2s"

[upstreams.magpie]
base_url = "http://127.0.0.1:{port}/base"
supports_websockets = true
{upstream_extra}

[[routes]]
name = "codex-main"
match = {{ path_prefix = "/v1/responses" }}
source = "openai_responses"
target = "openai_responses"
action = "passthrough"
upstream = "magpie"
rewrite_path = "/v1/responses"
"#
    ))
    .unwrap();
    let matcher = RouteMatcher::new(config.routes.clone());
    let headers = HeaderMap::new();
    let meta = RequestMeta {
        method: &Method::GET,
        path: path_with_query,
        headers: &headers,
        body: None,
    };
    let plan = matcher.plan_websocket(&config.upstreams, &meta).unwrap();
    (config, plan)
}

#[tokio::test]
async fn native_handshake_forwards_metadata_and_query() {
    let (addr, rx, task) = common::spawn_handshake_server(
        101,
        vec![
            ("openai-model", "gpt-test"),
            ("x-codex-turn-state", "turn-state-1"),
            ("x-models-etag", "etag-1"),
            ("x-reasoning-included", "true"),
            ("x-codex-websocket-max-message-bytes", "8388608"),
        ],
    )
    .await;
    let (config, plan) = config_and_plan(addr.port(), "", "/v1/responses?trace=abc&x=1");
    let mut client_headers = HeaderMap::new();
    client_headers.insert("authorization", "Bearer client-token".parse().unwrap());
    client_headers.insert("x-client-tag", "keep-me".parse().unwrap());
    client_headers.insert("host", "client.invalid".parse().unwrap());
    client_headers.insert("connection", "keep-alive".parse().unwrap());
    client_headers.insert("upgrade", "websocket".parse().unwrap());
    client_headers.insert("sec-websocket-key", "client-key".parse().unwrap());
    client_headers.insert("sec-websocket-version", "13".parse().unwrap());
    client_headers.insert(
        "sec-websocket-extensions",
        "permessage-deflate".parse().unwrap(),
    );

    let result = connect_native(&config.server, &plan, &client_headers)
        .await
        .unwrap();
    let NativeConnect::Upgraded(upstream) = result else {
        panic!("expected upgraded native connection");
    };
    assert_eq!(
        upstream
            .response_headers()
            .get("openai-model")
            .and_then(|value| value.to_str().ok()),
        Some("gpt-test")
    );
    assert_eq!(
        upstream
            .response_headers()
            .get("x-codex-turn-state")
            .and_then(|value| value.to_str().ok()),
        Some("turn-state-1")
    );
    assert_eq!(
        upstream
            .response_headers()
            .get("x-codex-websocket-max-message-bytes")
            .and_then(|value| value.to_str().ok()),
        Some("8388608")
    );

    let request = rx.await.unwrap();
    assert_eq!(request.method, "GET");
    assert_eq!(request.target, "/v1/responses?trace=abc&x=1");
    assert_eq!(request.header("x-client-tag"), Some("keep-me"));
    assert_eq!(request.header("authorization"), Some("Bearer client-token"));
    assert_eq!(request.header("upgrade"), Some("websocket"));
    assert_ne!(request.header("sec-websocket-key"), Some("client-key"));
    assert!(request.header("sec-websocket-extensions").is_none());
    drop(upstream);
    task.abort();
}

fn temp_log_path() -> (PathBuf, PathBuf) {
    let dir = std::env::temp_dir().join(format!("oxa-guard-ws-native-test-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("oxa-guard.log");
    (dir, path)
}

#[tokio::test]
async fn native_handshake_applies_auth_override_without_logging() {
    let (dir, log_path) = temp_log_path();
    let logging_config = LoggingConfig {
        level: "trace".to_string(),
        format: "text".to_string(),
        file: Some(log_path.clone()),
        rotation: LogRotation::Daily,
        max_file_size: None,
        max_log_files: 2,
        log_request_bodies: false,
        log_response_bodies: false,
        session_id_prefix: None,
    };
    let log_guard = logging::init(&logging_config).unwrap();
    let (addr, rx, task) = common::spawn_handshake_server(101, vec![]).await;
    let (config, plan) = config_and_plan(
        addr.port(),
        "api_key = \"gw-secret-api-key\"\n[upstreams.magpie.headers]\nx-upstream-org = \"org-42\"",
        "/v1/responses",
    );
    let mut client_headers = HeaderMap::new();
    client_headers.insert(
        "authorization",
        HeaderValue::from_static("Bearer client-secret-token"),
    );
    client_headers.insert("x-api-key", HeaderValue::from_static("client-secret-ak"));
    client_headers.insert("x-client-tag", HeaderValue::from_static("keep-me"));

    let result = connect_native(&config.server, &plan, &client_headers)
        .await
        .unwrap();
    let NativeConnect::Upgraded(upstream) = result else {
        panic!("expected upgraded native connection");
    };
    let request = rx.await.unwrap();
    assert_eq!(
        request.header("authorization"),
        Some("Bearer gw-secret-api-key")
    );
    assert_eq!(request.header("x-api-key"), Some("gw-secret-api-key"));
    assert_eq!(request.header("x-client-tag"), Some("keep-me"));
    assert_eq!(request.header("x-upstream-org"), Some("org-42"));
    drop(upstream);
    task.abort();

    tracing::info!("native auth override logging sentinel");
    log_guard.flush().unwrap();
    let text = fs::read_to_string(&log_path).unwrap_or_default();
    assert!(text.contains("native auth override logging sentinel"));
    for secret in [
        "gw-secret-api-key",
        "client-secret-token",
        "client-secret-ak",
    ] {
        assert!(!text.contains(secret), "log leaked secret {secret}");
    }
    drop(log_guard);
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn only_explicit_unsupported_statuses_fall_back() {
    for status in [426_u16, 404, 405, 501] {
        let (addr, _rx, task) = common::spawn_handshake_server(status, vec![]).await;
        let (config, plan) = config_and_plan(addr.port(), "", "/v1/responses");
        let headers = HeaderMap::new();
        let result = connect_native(&config.server, &plan, &headers)
            .await
            .unwrap();
        match result {
            NativeConnect::Fallback(value) => {
                assert_eq!(value, StatusCode::from_u16(status).unwrap());
            }
            _ => panic!("expected fallback for status {status}"),
        }
        task.abort();
    }
}

#[tokio::test]
async fn auth_and_network_errors_do_not_fall_back() {
    for status in [401_u16, 403, 429, 500] {
        let (addr, _rx, task) = common::spawn_handshake_server(status, vec![]).await;
        let (config, plan) = config_and_plan(addr.port(), "", "/v1/responses");
        let headers = HeaderMap::new();
        let result = connect_native(&config.server, &plan, &headers)
            .await
            .unwrap();
        match result {
            NativeConnect::Reject(response) => {
                assert_eq!(response.status(), StatusCode::from_u16(status).unwrap());
            }
            _ => panic!("expected reject for status {status}"),
        }
        task.abort();
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let (config, plan) = config_and_plan(port, "", "/v1/responses");
    let headers = HeaderMap::new();
    let result = connect_native(&config.server, &plan, &headers).await;
    assert!(
        matches!(result, Err(WsConnectionError::Transport(_))),
        "unexpected result: {result:?}"
    );
}

#[tokio::test]
async fn message_limit_is_minimum_of_upstream_and_gateway() {
    let (addr, _rx, task) = common::spawn_handshake_server(
        101,
        vec![("x-codex-websocket-max-message-bytes", "1048576")],
    )
    .await;
    let (config, plan) = config_and_plan(addr.port(), "", "/v1/responses");
    let headers = HeaderMap::new();
    let result = connect_native(&config.server, &plan, &headers)
        .await
        .unwrap();
    let NativeConnect::Upgraded(upstream) = result else {
        panic!("expected upgraded native connection");
    };
    assert_eq!(upstream.max_message_bytes(8 * 1024 * 1024), 1048576);
    drop(upstream);
    task.abort();

    let (addr, _rx, task) = common::spawn_handshake_server(
        101,
        vec![("x-codex-websocket-max-message-bytes", "8388608")],
    )
    .await;
    let (config, plan) = config_and_plan(addr.port(), "", "/v1/responses");
    let headers = HeaderMap::new();
    let result = connect_native(&config.server, &plan, &headers)
        .await
        .unwrap();
    let NativeConnect::Upgraded(upstream) = result else {
        panic!("expected upgraded native connection");
    };
    assert_eq!(upstream.max_message_bytes(4 * 1024 * 1024), 4 * 1024 * 1024);
    drop(upstream);
    task.abort();
}

fn processor_fixture() -> CreateProcessor {
    let config: Config = toml::from_str(
        r#"
[server]
listen = "127.0.0.1:0"
stream_idle_timeout = "5s"

[upstreams.magpie]
base_url = "http://127.0.0.1:3425"
supports_websockets = true

[guards.codex_review]
model = "gpt-luna"
reasoning = "low"
restore_response_model = true
on_error = "fail"

[[routes]]
name = "codex-review"
priority = 10
match = { model = ["codex-auto-review"] }
source = "openai_responses"
target = "openai_responses"
action = "guard"
guard = "codex_review"
upstream = "magpie"

[[routes]]
name = "codex-main"
priority = 20
match = { path_prefix = "/v1/responses" }
source = "openai_responses"
target = "openai_responses"
action = "passthrough"
upstream = "magpie"
"#,
    )
    .unwrap();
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

fn spawn_native_state() -> (
    common::ScriptedPeerHandle,
    common::ScriptedPeerHandle,
    watch::Sender<bool>,
    tokio::task::JoinHandle<Result<(), WsConnectionError>>,
) {
    let (downstream, downstream_handle) = common::scripted_peer(32);
    let (upstream, upstream_handle) = common::scripted_peer(32);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(run_native_connection(
        downstream,
        upstream,
        processor_fixture(),
        Arc::new(Metrics::new()),
        shutdown_rx,
    ));
    (downstream_handle, upstream_handle, shutdown_tx, task)
}

async fn close_and_join(
    downstream: &common::ScriptedPeerHandle,
    upstream: &mut common::ScriptedPeerHandle,
    task: tokio::task::JoinHandle<Result<(), WsConnectionError>>,
) -> Result<(), WsConnectionError> {
    downstream
        .push(WsMessage::Close(Some(WsClose {
            code: 1000,
            reason: "done".to_string(),
        })))
        .await;
    let close = recv_timeout(upstream).await;
    assert_eq!(close_code(&close), Some(1000));
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("connection task did not exit")
        .expect("connection task panicked")
}

#[tokio::test]
async fn native_preserves_warmup_and_continuation_on_one_upstream() {
    let (mut downstream, mut upstream, _shutdown, task) = spawn_native_state();
    downstream
        .push(common::text_message(json!({
            "type": "response.create",
            "model": "gpt-6.3-astra",
            "generate": false,
            "input": [],
            "stream": true
        })))
        .await;
    let warmup = text_json(&recv_timeout(&mut upstream).await);
    assert_eq!(warmup["type"], "response.create");
    assert_eq!(warmup["generate"], false);
    assert_eq!(warmup["model"], "gpt-6.3-astra");

    upstream
        .push(common::text_message(json!({
            "type": "response.created",
            "response": {"id": "resp_warmup"}
        })))
        .await;
    upstream
        .push(common::text_message(json!({
            "type": "response.completed",
            "response": {"id": "resp_warmup"}
        })))
        .await;
    assert_eq!(
        text_json(&recv_timeout(&mut downstream).await)["type"],
        "response.created"
    );
    assert_eq!(
        text_json(&recv_timeout(&mut downstream).await)["type"],
        "response.completed"
    );

    downstream
        .push(common::text_message(json!({
            "type": "response.create",
            "model": "gpt-6.3-astra",
            "previous_response_id": "resp_warmup",
            "input": [{"type": "message", "role": "user", "content": []}]
        })))
        .await;
    let continuation = text_json(&recv_timeout(&mut upstream).await);
    assert_eq!(continuation["previous_response_id"], "resp_warmup");
    assert_eq!(continuation["input"][0]["type"], "message");
    assert_eq!(continuation["model"], "gpt-6.3-astra");

    upstream
        .push(common::text_message(json!({
            "type": "response.created",
            "response": {"id": "resp_cont"}
        })))
        .await;
    upstream
        .push(common::text_message(json!({
            "type": "response.completed",
            "response": {"id": "resp_cont"}
        })))
        .await;
    assert_eq!(
        text_json(&recv_timeout(&mut downstream).await)["type"],
        "response.created"
    );
    assert_eq!(
        text_json(&recv_timeout(&mut downstream).await)["type"],
        "response.completed"
    );

    let result = close_and_join(&downstream, &mut upstream, task).await;
    assert!(result.is_ok());
    assert!(upstream.from_peer.try_recv().is_err());
}

#[tokio::test]
async fn native_reviewer_rewrite_does_not_leak_to_next_request() {
    let (mut downstream, mut upstream, _shutdown, task) = spawn_native_state();
    downstream
        .push(common::text_message(json!({
            "type": "response.create",
            "model": "codex-auto-review",
            "generate": false,
            "input": []
        })))
        .await;
    let reviewer_request = text_json(&recv_timeout(&mut upstream).await);
    assert_eq!(reviewer_request["model"], "gpt-luna");
    assert_eq!(reviewer_request["reasoning"]["effort"], "low");

    upstream
        .push(common::text_message(json!({
            "type": "response.created",
            "response": {"id": "resp_review", "model": "gpt-luna"}
        })))
        .await;
    upstream
        .push(common::text_message(json!({
            "type": "response.completed",
            "response": {"id": "resp_review", "model": "gpt-luna"}
        })))
        .await;
    assert_eq!(
        text_json(&recv_timeout(&mut downstream).await)["response"]["model"],
        "codex-auto-review"
    );
    assert_eq!(
        text_json(&recv_timeout(&mut downstream).await)["response"]["model"],
        "codex-auto-review"
    );

    downstream
        .push(common::text_message(json!({
            "type": "response.create",
            "model": "gpt-6.3-astra",
            "input": []
        })))
        .await;
    let main_request = text_json(&recv_timeout(&mut upstream).await);
    assert_eq!(main_request["model"], "gpt-6.3-astra");

    upstream
        .push(common::text_message(json!({
            "type": "response.created",
            "response": {"id": "resp_main", "model": "gpt-6.3-astra"}
        })))
        .await;
    assert_eq!(
        text_json(&recv_timeout(&mut downstream).await)["response"]["model"],
        "gpt-6.3-astra"
    );
    upstream
        .push(common::text_message(json!({
            "type": "response.completed",
            "response": {"id": "resp_main", "model": "gpt-6.3-astra"}
        })))
        .await;
    assert_eq!(
        text_json(&recv_timeout(&mut downstream).await)["response"]["model"],
        "gpt-6.3-astra"
    );

    let result = close_and_join(&downstream, &mut upstream, task).await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn native_forwards_interrupt_without_route() {
    let (mut downstream, mut upstream, _shutdown, task) = spawn_native_state();
    downstream
        .push(common::text_message(json!({
            "type": "response.create",
            "model": "gpt-6.3-astra",
            "input": []
        })))
        .await;
    let _ = recv_timeout(&mut upstream).await;

    downstream
        .push(common::text_message(json!({
            "type": "response.interrupt",
            "response_id": "resp-1",
            "mode": "discard_partial_items"
        })))
        .await;
    let interrupt = text_json(&recv_timeout(&mut upstream).await);
    assert_eq!(interrupt["type"], "response.interrupt");
    assert_eq!(interrupt["response_id"], "resp-1");
    assert_eq!(interrupt["mode"], "discard_partial_items");

    upstream
        .push(common::text_message(json!({
            "type": "response.interrupt.accepted",
            "response_id": "resp-1"
        })))
        .await;
    upstream
        .push(common::text_message(json!({
            "type": "response.incomplete",
            "response": {
                "id": "resp-1",
                "status": "incomplete",
                "incomplete_details": {"reason": "interrupted"}
            }
        })))
        .await;
    assert_eq!(
        text_json(&recv_timeout(&mut downstream).await)["type"],
        "response.interrupt.accepted"
    );
    assert_eq!(
        text_json(&recv_timeout(&mut downstream).await)["type"],
        "response.incomplete"
    );

    let result = close_and_join(&downstream, &mut upstream, task).await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn native_rejects_pipelined_create() {
    let (mut downstream, mut upstream, _shutdown, task) = spawn_native_state();
    downstream
        .push(common::text_message(json!({
            "type": "response.create",
            "model": "gpt-6.3-astra",
            "input": []
        })))
        .await;
    let _ = recv_timeout(&mut upstream).await;

    downstream
        .push(common::text_message(json!({
            "type": "response.create",
            "model": "gpt-6.3-astra",
            "input": [{"type": "message"}]
        })))
        .await;
    let downstream_close = recv_timeout(&mut downstream).await;
    assert_eq!(close_code(&downstream_close), Some(1008));
    let upstream_close = recv_timeout(&mut upstream).await;
    assert_eq!(close_code(&upstream_close), Some(1008));
    let result = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("task did not exit")
        .expect("task panicked");
    assert!(matches!(result, Err(WsConnectionError::Protocol(_))));
}

#[tokio::test]
async fn native_close_never_replays_or_falls_back() {
    let (mut downstream, mut upstream, _shutdown, task) = spawn_native_state();
    downstream
        .push(common::text_message(json!({
            "type": "response.create",
            "model": "gpt-6.3-astra",
            "input": []
        })))
        .await;
    let _ = recv_timeout(&mut upstream).await;

    upstream
        .push(WsMessage::Close(Some(WsClose {
            code: 1000,
            reason: "bye".to_string(),
        })))
        .await;
    let close = recv_timeout(&mut downstream).await;
    assert_eq!(close_code(&close), Some(1000));
    let result = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("task did not exit")
        .expect("task panicked");
    assert!(result.is_ok());
    assert!(upstream.from_peer.try_recv().is_err());
}

#[tokio::test]
async fn fragmented_text_is_reassembled() {
    let fragments = vec![
        b"{\"type\":\"response.created\",".to_vec(),
        b"\"response\":{\"id\":\"resp-frag\"}}".to_vec(),
    ];
    let (addr, server_task) = common::spawn_fragmented_ws_server(fragments).await;
    let (config, plan) = config_and_plan(addr.port(), "", "/v1/responses");
    let result = connect_native(&config.server, &plan, &HeaderMap::new())
        .await
        .unwrap();
    let NativeConnect::Upgraded(mut upstream) = result else {
        panic!("expected upgraded native connection");
    };
    let message = tokio::time::timeout(Duration::from_secs(2), WsPeer::recv(&mut *upstream))
        .await
        .expect("timed out waiting for fragmented message")
        .expect("recv failed")
        .expect("connection closed");
    let value = text_json(&message);
    assert_eq!(value["type"], "response.created");
    assert_eq!(value["response"]["id"], "resp-frag");
    drop(upstream);
    server_task.abort();
}

fn processor_with(max_body_bytes: usize, idle_timeout: &str) -> CreateProcessor {
    let config: Config = toml::from_str(&format!(
        r#"
[server]
listen = "127.0.0.1:0"
max_body_bytes = {max_body_bytes}
stream_idle_timeout = "{idle_timeout}"

[upstreams.magpie]
base_url = "http://127.0.0.1:3425"
supports_websockets = true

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

fn spawn_with(
    processor: CreateProcessor,
    initial_shutdown: bool,
) -> (
    common::ScriptedPeerHandle,
    common::ScriptedPeerHandle,
    tokio::task::JoinHandle<Result<(), WsConnectionError>>,
) {
    let (downstream, down_handle) = common::scripted_peer(32);
    let (upstream, up_handle) = common::scripted_peer(32);
    let (_shutdown_tx, shutdown_rx) = watch::channel(initial_shutdown);
    let task = tokio::spawn(run_native_connection(
        downstream,
        upstream,
        processor,
        Arc::new(Metrics::new()),
        shutdown_rx,
    ));
    // Keep the sender alive by leaking it for the duration of the test process.
    std::mem::forget(_shutdown_tx);
    (down_handle, up_handle, task)
}

#[tokio::test]
async fn native_initial_shutdown_closes_both() {
    let (mut downstream, mut upstream, task) = spawn_with(processor_fixture(), true);
    assert_eq!(close_code(&recv_timeout(&mut downstream).await), Some(1001));
    assert_eq!(close_code(&recv_timeout(&mut upstream).await), Some(1001));
    let result = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert!(result.is_ok());
}

#[tokio::test]
async fn native_idle_timeout_closes_stream() {
    let (mut downstream, mut upstream, task) = spawn_with(processor_with(4096, "20ms"), false);
    downstream
        .push(common::text_message(json!({
            "type": "response.create",
            "model": "gpt-6.3-astra",
            "input": []
        })))
        .await;
    let _ = recv_timeout(&mut upstream).await;
    let result = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(WsConnectionError::Protocol(_))));
    assert_eq!(close_code(&recv_timeout(&mut downstream).await), Some(1001));
}

#[tokio::test]
async fn native_handles_client_eof_and_transport_errors() {
    let (downstream, mut upstream, task) = spawn_with(processor_fixture(), false);
    drop(downstream);
    let close = recv_timeout(&mut upstream).await;
    assert!(matches!(close, WsMessage::Close(None)));
    let result = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert!(result.is_ok());

    let (downstream, mut upstream, task) = spawn_with(processor_fixture(), false);
    downstream
        .to_peer
        .send(Err(WsConnectionError::Transport("broken".to_string())))
        .await
        .unwrap();
    let close = recv_timeout(&mut upstream).await;
    assert_eq!(close_code(&close), Some(1011));
    let result = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(WsConnectionError::Transport(_))));
}

#[tokio::test]
async fn native_control_frames_binary_and_invalid_json() {
    let (mut downstream, mut upstream, task) = spawn_with(processor_fixture(), false);
    downstream
        .push(WsMessage::Binary(Bytes::from_static(b"x")))
        .await;
    assert_eq!(close_code(&recv_timeout(&mut downstream).await), Some(1003));
    assert_eq!(close_code(&recv_timeout(&mut upstream).await), Some(1003));
    let result = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(WsConnectionError::Protocol(_))));

    let (mut downstream, mut upstream, task) = spawn_with(processor_fixture(), false);
    downstream
        .push(WsMessage::Ping(Bytes::from_static(b"p")))
        .await;
    assert!(matches!(
        recv_timeout(&mut upstream).await,
        WsMessage::Ping(_)
    ));
    upstream
        .push(WsMessage::Pong(Bytes::from_static(b"q")))
        .await;
    assert!(matches!(
        recv_timeout(&mut downstream).await,
        WsMessage::Pong(_)
    ));
    task.abort();

    let (mut downstream, upstream, task) = spawn_with(processor_fixture(), false);
    upstream
        .push(WsMessage::Binary(Bytes::from_static(b"u")))
        .await;
    assert_eq!(close_code(&recv_timeout(&mut downstream).await), Some(1003));
    let result = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(WsConnectionError::Protocol(_))));

    let (mut downstream, upstream, task) = spawn_with(processor_fixture(), false);
    upstream
        .push(WsMessage::Text(Bytes::from_static(b"not-json")))
        .await;
    assert_eq!(close_code(&recv_timeout(&mut downstream).await), Some(1002));
    let result = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(WsConnectionError::Protocol(_))));

    let (mut downstream, upstream, task) = spawn_with(processor_fixture(), false);
    upstream
        .push(common::text_message(json!({
            "type": "response.in_progress",
            "response": {"id": "resp-idle"}
        })))
        .await;
    assert_eq!(
        text_json(&recv_timeout(&mut downstream).await)["type"],
        "response.in_progress"
    );
    task.abort();
}

#[tokio::test]
async fn native_message_limit_errors() {
    let (mut downstream, mut upstream, task) = spawn_with(processor_with(128, "5s"), false);
    downstream
        .push(WsMessage::Text(Bytes::from("x".repeat(200))))
        .await;
    assert_eq!(close_code(&recv_timeout(&mut downstream).await), Some(1009));
    assert_eq!(close_code(&recv_timeout(&mut upstream).await), Some(1009));
    let result = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(WsConnectionError::Protocol(_))));

    let (mut downstream, mut upstream, task) = spawn_with(processor_with(128, "5s"), false);
    downstream
        .push(common::text_message(json!({
            "type": "response.create",
            "model": "x",
            "input": []
        })))
        .await;
    let _ = recv_timeout(&mut upstream).await;
    upstream
        .push(WsMessage::Text(Bytes::from("y".repeat(200))))
        .await;
    assert_eq!(close_code(&recv_timeout(&mut downstream).await), Some(1009));
    let result = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(WsConnectionError::Protocol(_))));
}

#[tokio::test]
async fn native_upstream_eof_closes_downstream() {
    let (mut downstream, upstream, task) = spawn_with(processor_fixture(), false);
    drop(upstream);
    assert_eq!(close_code(&recv_timeout(&mut downstream).await), Some(1011));
    let result = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(result, Err(WsConnectionError::Transport(_))),
        "unexpected: {result:?}"
    );
}

#[tokio::test]
async fn native_message_too_large_errors_close_1009() {
    // Downstream oversized
    let (mut downstream, mut upstream, task) = spawn_with(processor_fixture(), false);
    downstream
        .to_peer
        .send(Err(WsConnectionError::MessageTooLarge))
        .await
        .unwrap();
    assert_eq!(close_code(&recv_timeout(&mut downstream).await), Some(1009));
    assert_eq!(close_code(&recv_timeout(&mut upstream).await), Some(1009));
    let result = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(WsConnectionError::MessageTooLarge)));

    // Upstream oversized
    let (mut downstream, mut upstream, task) = spawn_with(processor_fixture(), false);
    upstream
        .to_peer
        .send(Err(WsConnectionError::MessageTooLarge))
        .await
        .unwrap();
    assert_eq!(close_code(&recv_timeout(&mut downstream).await), Some(1009));
    let _ = close_code(&recv_timeout(&mut upstream).await);
    let result = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(WsConnectionError::MessageTooLarge)));
}

#[tokio::test]
async fn native_tungstenite_capacity_maps_to_message_too_large() {
    use futures_util::SinkExt;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server_task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            "x".repeat(500).into(),
        ))
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
    });
    let (config, plan) = config_and_plan(port, "", "/v1/responses");
    let mut server_config = config.server.clone();
    server_config.max_body_bytes = 64;
    let result = connect_native(&server_config, &plan, &HeaderMap::new())
        .await
        .unwrap();
    let NativeConnect::Upgraded(mut upstream) = result else {
        panic!("expected native upgrade");
    };
    let recv = upstream.recv().await;
    assert!(
        matches!(recv, Err(WsConnectionError::MessageTooLarge)),
        "expected MessageTooLarge, got {recv:?}"
    );
    server_task.await.unwrap();
}
