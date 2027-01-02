mod common;

use common::{recv_timeout, text_json};

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use futures_util::SinkExt;
use http::{HeaderMap, Method};
use oxa_guard::config::{Config, LogRotation, LoggingConfig};
use oxa_guard::logging;
use oxa_guard::metrics::Metrics;
use oxa_guard::route::{RequestMeta, RouteMatcher};
use oxa_guard::server::{ConnectionTracker, build_router, build_router_with_tracker};
use oxa_guard::websocket::CreateProcessor;
use oxa_guard::websocket_native::run_native_connection;
use serde_json::json;
use tokio::sync::watch;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

fn processor() -> CreateProcessor {
    let config: Config = toml::from_str(
        r#"
[server]
listen = "127.0.0.1:0"
stream_idle_timeout = "5s"

[upstreams.magpie]
base_url = "http://127.0.0.1:9"
supports_websockets = true

[[routes]]
name = "codex-main"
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

#[test]
fn websocket_metrics_have_bounded_labels() {
    let metrics = Metrics::new();
    metrics.record_websocket_connection("native_ws", "ok");
    metrics.record_websocket_fallback("unsupported_status");
    metrics.record_websocket_full_retry();
    metrics.record_websocket_warmup_emulated();
    metrics.record_websocket_interrupt_transport_cancelled();
    metrics.record_websocket_error("protocol");
    metrics.observe_websocket_request("http_sse", "codex-main", "codex_review", 0.25);
    let active = metrics.websocket_active_connection_guard("http_sse");
    let text = metrics.encode();
    for name in [
        "oxa_guard_websocket_connections_total",
        "oxa_guard_websocket_active_connections",
        "oxa_guard_websocket_fallback_total",
        "oxa_guard_websocket_full_retry_total",
        "oxa_guard_websocket_warmup_emulated_total",
        "oxa_guard_websocket_interrupt_transport_cancelled_total",
        "oxa_guard_websocket_errors_total",
        "oxa_guard_websocket_request_duration_seconds",
    ] {
        assert!(text.contains(name), "missing metric {name} in:\n{text}");
    }
    let lower = text.to_ascii_lowercase();
    for forbidden in ["gpt-", "session", "thread", "resp_", "prompt", "token"] {
        assert!(
            !lower.contains(forbidden),
            "metrics contain unbounded label {forbidden}:\n{text}"
        );
    }
    metrics.record_websocket_connection("evil-transport", "evil-outcome");
    metrics.record_websocket_error("evil-reason");
    metrics.observe_websocket_request("evil-transport", "codex-main", "codex_review", 0.1);
    let text = metrics.encode();
    for evil in ["evil-transport", "evil-outcome", "evil-reason"] {
        assert!(!text.contains(evil), "unbounded label value leaked: {evil}");
    }
    drop(active);
}

#[test]
fn connection_gauge_returns_zero_on_close() {
    let metrics = Metrics::new();
    let guard = metrics.websocket_active_connection_guard("native_ws");
    let text = metrics.encode();
    assert!(
        text.contains("oxa_guard_websocket_active_connections{transport=\"native_ws\"} 1"),
        "{text}"
    );
    drop(guard);
    let text = metrics.encode();
    assert!(
        text.contains("oxa_guard_websocket_active_connections{transport=\"native_ws\"} 0"),
        "{text}"
    );
}

#[tokio::test]
async fn logical_request_duration_ends_on_terminal() {
    let (downstream, mut downstream_handle) = common::scripted_peer(32);
    let (upstream, mut upstream_handle) = common::scripted_peer(32);
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let metrics = Arc::new(Metrics::new());
    let task = tokio::spawn(run_native_connection(
        downstream,
        upstream,
        processor(),
        metrics.clone(),
        shutdown_rx,
    ));
    downstream_handle
        .push(common::text_message(json!({
            "type": "response.create",
            "model": "gpt-6.3-astra",
            "input": []
        })))
        .await;
    let _ = recv_timeout(&mut upstream_handle).await;
    upstream_handle
        .push(common::text_message(json!({
            "type": "response.created",
            "response": {"id": "resp-obs"}
        })))
        .await;
    assert_eq!(
        text_json(&recv_timeout(&mut downstream_handle).await)["type"],
        "response.created"
    );
    let before_terminal = metrics.encode();
    assert!(
        !before_terminal.contains("oxa_guard_websocket_request_duration_seconds_count"),
        "{before_terminal}"
    );
    upstream_handle
        .push(common::text_message(json!({
            "type": "response.completed",
            "response": {"id": "resp-obs"}
        })))
        .await;
    assert_eq!(
        text_json(&recv_timeout(&mut downstream_handle).await)["type"],
        "response.completed"
    );
    let text = metrics.encode();
    let count_line = text
        .lines()
        .find(|line| line.starts_with("oxa_guard_websocket_request_duration_seconds_count{"))
        .expect("duration histogram count line");
    assert!(count_line.ends_with(" 1"), "{count_line}");
    assert!(count_line.contains("route=\"codex-main\""), "{count_line}");
    assert!(
        count_line.contains("transport=\"native_ws\""),
        "{count_line}"
    );
    assert!(count_line.contains("guard=\"none\""), "{count_line}");
    task.abort();
}

fn temp_log_path() -> (PathBuf, PathBuf) {
    let dir = std::env::temp_dir().join(format!(
        "oxa-guard-ws-observability-test-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("oxa-guard.log");
    (dir, path)
}

#[tokio::test]
async fn logs_do_not_contain_secrets_or_payloads() {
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
    let (upstream_addr, _rx, upstream_task) = common::spawn_handshake_server(101, vec![]).await;
    let config: Config = toml::from_str(&format!(
        r#"
[server]
listen = "127.0.0.1:0"
stream_idle_timeout = "5s"

[upstreams.magpie]
base_url = "http://127.0.0.1:{}"
supports_websockets = true

[[routes]]
name = "log-only-route"
match = {{ path_prefix = "/v1/responses" }}
source = "openai_responses"
target = "openai_responses"
action = "passthrough"
upstream = "magpie"
"#,
        upstream_addr.port()
    ))
    .unwrap();
    let tracker = ConnectionTracker::new();
    let app = build_router_with_tracker(config, tracker.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .await;
    });

    let mut request = format!("ws://{addr}/v1/responses?trace=secret-query")
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("authorization", "Bearer secret-token".parse().unwrap());
    request
        .headers_mut()
        .insert("session-id", "sess-visible".parse().unwrap());
    let (mut ws, _) = connect_async(request).await.unwrap();
    ws.send(Message::Text(
        json!({
            "type": "response.create",
            "model": "gpt-6.3-astra",
            "previous_response_id": "resp-secret-prev",
            "input": [{
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "SECRET_PROMPT"}]
            }]
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            log_guard.flush().unwrap();
            let current = fs::read_to_string(&log_path).unwrap_or_default();
            if current.contains("log-only-route") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("websocket request log was not written");
    let _ = ws.close(None).await;
    tracker.close_all();
    let _ = tokio::time::timeout(Duration::from_secs(2), tracker.wait_empty()).await;
    log_guard.flush().unwrap();
    let text = fs::read_to_string(&log_path).unwrap_or_default();
    assert!(
        text.contains("websocket"),
        "missing websocket logs:\n{text}"
    );
    assert!(text.contains("sess-visible"), "missing session id:\n{text}");
    assert!(
        text.contains("log-only-route"),
        "missing route log:\n{text}"
    );
    assert!(
        text.contains("websocket request started"),
        "missing request log:\n{text}"
    );
    for secret in [
        "secret-token",
        "SECRET_PROMPT",
        "resp-secret-prev",
        "secret-query",
        "gpt-6.3-astra",
    ] {
        assert!(!text.contains(secret), "log leaked {secret}:\n{text}");
    }
    tracker.abort_all();
    drop(ws);
    upstream_task.abort();
    server_task.abort();
    drop(log_guard);
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn http_metrics_semantics_are_unchanged() {
    let metrics = Metrics::new();
    metrics.requests_total.inc();
    metrics.errors_total.inc();
    let text = metrics.encode();
    assert!(text.contains("oxa_guard_requests_total 1"), "{text}");
    assert!(text.contains("oxa_guard_errors_total 1"), "{text}");
}

#[tokio::test]
async fn handshake_rejections_record_handshake_error_metric() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let config: Config = toml::from_str(
        r#"
[server]
listen = "127.0.0.1:0"

[upstreams.magpie]
base_url = "http://127.0.0.1:9"

[[routes]]
name = "codex-main"
match = { path_prefix = "/v1/responses" }
source = "openai_responses"
target = "openai_responses"
action = "passthrough"
upstream = "magpie"
"#,
    )
    .unwrap();
    let app = build_router(config);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    // 1) Missing Sec-WebSocket-Key -> WebSocketUpgrade extractor rejection
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(
            b"GET /v1/responses HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n",
        )
        .await
        .unwrap();
    let mut buf = [0_u8; 1024];
    let _ = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buf)).await;
    drop(stream);

    // Give handler a moment to finish recording
    tokio::time::sleep(Duration::from_millis(50)).await;

    let text = reqwest::Client::new()
        .get(format!("http://{addr}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    server_task.abort();

    let handshake_line = text.lines().find(|line| {
        line.starts_with("oxa_guard_websocket_errors_total{") && line.contains("handshake")
    });
    assert!(
        handshake_line.is_some_and(|line| line.trim_end().ends_with(" 1") || !line.trim_end().ends_with(" 0")),
        "expected non-zero handshake error counter, got {handshake_line:?} in\n{text}"
    );
}
