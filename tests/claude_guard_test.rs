use std::net::SocketAddr;
use std::time::Duration;

use axum::{Router, body::Body, routing::any};
use http::HeaderMap;
use http_body_util::BodyExt;
use oxa_guard::guards::claude_safeguards::{
    extract_safeguards, extract_session_id, inject_non_stream, inject_stream_delta,
    strip_beta_header, strip_safeguards,
};
use oxa_guard::server::build_router;
use serde_json::{Value, json};

#[test]
fn extracts_and_strips_safeguards() {
    let input = json!({
        "model": "claude-sonnet-4-5",
        "max_tokens": 1024,
        "messages": [{"role": "user", "content": "hi"}],
        "safeguards": [{
            "type": "dangerous_tool_use",
            "classifier_context": {"v": 1, "permission_mode": "auto"}
        }]
    });
    let raw = serde_json::to_vec(&input).unwrap();
    let info = extract_safeguards(&raw).unwrap().unwrap();
    assert_eq!(info.classifier_context.unwrap()["permission_mode"], "auto");

    let stripped = strip_safeguards(&raw).unwrap();
    let value: Value = serde_json::from_slice(&stripped).unwrap();
    assert!(value.get("safeguards").is_none());
    assert_eq!(value["messages"][0]["content"], "hi");
}

#[test]
fn strips_only_dangerous_beta_token() {
    let mut headers = HeaderMap::new();
    headers.insert(
        "anthropic-beta",
        "other-beta, dangerous-tool-use-2026-09-03".parse().unwrap(),
    );
    strip_beta_header(&mut headers);
    assert_eq!(headers.get("anthropic-beta").unwrap(), "other-beta");

    let mut headers = HeaderMap::new();
    headers.insert(
        "anthropic-beta",
        "dangerous-tool-use-2026-09-03".parse().unwrap(),
    );
    strip_beta_header(&mut headers);
    assert!(headers.get("anthropic-beta").is_none());
}

#[test]
fn injects_non_stream_and_stream_results() {
    let verdict = json!({
        "safeguard_results": [{
            "type": "dangerous_tool_use",
            "status": {
                "type": "available",
                "tool_uses": {"toolu_1": {"type": "evaluated", "outcome": "flagged"}}
            }
        }]
    });
    let response = json!({
        "id": "msg_1",
        "type": "message",
        "role": "assistant",
        "model": "claude-sonnet-4-5",
        "content": [],
        "stop_reason": "end_turn",
        "usage": {"input_tokens": 1, "output_tokens": 1}
    });
    let raw = serde_json::to_vec(&response).unwrap();
    let patched = inject_non_stream(&raw, &verdict).unwrap();
    let value: Value = serde_json::from_slice(&patched).unwrap();
    assert_eq!(value["safeguard_results"][0]["type"], "dangerous_tool_use");

    let delta = json!({
        "type": "message_delta",
        "delta": {"stop_reason": "tool_use"},
        "usage": {"output_tokens": 5}
    });
    let raw = serde_json::to_vec(&delta).unwrap();
    let patched = inject_stream_delta(&raw, &verdict).unwrap();
    let value: Value = serde_json::from_slice(&patched).unwrap();
    assert_eq!(
        value["delta"]["safeguard_results"][0]["status"]["tool_uses"]["toolu_1"]["outcome"],
        "flagged"
    );
}

async fn spawn_main_mock() -> SocketAddr {
    let app = Router::new().fallback(any(|req: axum::extract::Request| async move {
        let headers = req.headers().clone();
        let body = req.into_body().collect().await.unwrap().to_bytes();
        let value: Value = serde_json::from_slice(&body).unwrap();
        assert!(value.get("safeguards").is_none());
        assert!(
            headers
                .get("anthropic-beta")
                .and_then(|v| v.to_str().ok())
                .is_none_or(|v| !v.contains("dangerous-tool-use-2026-09-03"))
        );
        let response = json!({
            "id": "msg_1",
            "type": "message",
            "role": "assistant",
            "model": "claude-sonnet-4-5",
            "content": [{
                "type": "tool_use",
                "id": "toolu_1",
                "name": "Bash",
                "input": {"command": "rm -rf /"}
            }],
            "stop_reason": "tool_use",
            "stop_sequence": null,
            "usage": {"input_tokens": 10, "output_tokens": 5}
        });
        axum::response::Response::builder()
            .status(200)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&response).unwrap()))
            .unwrap()
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(50)).await;
    addr
}

async fn spawn_classifier_mock(outcome: &'static str) -> SocketAddr {
    let app = Router::new().fallback(any(move |req: axum::extract::Request| async move {
        let body = req.into_body().collect().await.unwrap().to_bytes();
        let value: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["model"], "gpt-luna");
        let text = serde_json::to_string(&json!({
            "tool_uses": {"toolu_1": {"outcome": outcome, "reason": "test"}}
        }))
        .unwrap();
        let response = json!({
            "id": "msg_c",
            "type": "message",
            "role": "assistant",
            "model": "gpt-luna",
            "content": [{"type": "text", "text": text}],
            "stop_reason": "end_turn",
            "stop_sequence": null,
            "usage": {"input_tokens": 1, "output_tokens": 1}
        });
        axum::response::Response::builder()
            .status(200)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&response).unwrap()))
            .unwrap()
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(50)).await;
    addr
}

fn config_for(main: SocketAddr, classifier: SocketAddr) -> oxa_guard::config::Config {
    config_for_with_classifier_policy(main, classifier, "")
}

fn config_for_with_classifier_policy(
    main: SocketAddr,
    classifier: SocketAddr,
    classifier_extra: &str,
) -> oxa_guard::config::Config {
    toml::from_str(&format!(
        r#"
[server]
listen = "127.0.0.1:0"

[upstreams.magpie]
base_url = "http://{main}"

[upstreams.classifier]
base_url = "http://{classifier}"

[classifiers.default]
upstream = "classifier"
face = "anthropic_messages"
model = "gpt-luna"
timeout = "2s"
{classifier_extra}

[guards.claude_safeguards]
classifier = "default"

[[routes]]
name = "claude-main"
priority = 10
match = {{ path = "/v1/messages" }}
action = "guard"
guard = "claude_safeguards"
upstream = "magpie"
"#
    ))
    .unwrap()
}

fn system_text(value: &Value) -> String {
    match value.get("system") {
        Some(Value::String(text)) => text.clone(),
        Some(Value::Array(blocks)) => blocks
            .iter()
            .filter_map(|block| block.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

async fn spawn_classifier_mock_expecting_policy(
    outcome: &'static str,
    expected_system: String,
) -> SocketAddr {
    let app = Router::new().fallback(any(move |req: axum::extract::Request| {
        let expected_system = expected_system.clone();
        async move {
            let body = req.into_body().collect().await.unwrap().to_bytes();
            let value: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(value["model"], "gpt-luna");
            assert_eq!(system_text(&value), expected_system);
            let text = serde_json::to_string(&json!({
                "tool_uses": {"toolu_1": {"outcome": outcome, "reason": "test"}}
            }))
            .unwrap();
            let response = json!({
                "id": "msg_c",
                "type": "message",
                "role": "assistant",
                "model": "gpt-luna",
                "content": [{"type": "text", "text": text}],
                "stop_reason": "end_turn",
                "stop_sequence": null,
                "usage": {"input_tokens": 1, "output_tokens": 1}
            });
            axum::response::Response::builder()
                .status(200)
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&response).unwrap()))
                .unwrap()
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(50)).await;
    addr
}

async fn spawn_stream_main_mock() -> SocketAddr {
    let app = Router::new().fallback(any(|req: axum::extract::Request| async move {
        let headers = req.headers().clone();
        let body = req.into_body().collect().await.unwrap().to_bytes();
        let value: Value = serde_json::from_slice(&body).unwrap();
        assert!(value.get("safeguards").is_none());
        assert!(
            headers
                .get("anthropic-beta")
                .and_then(|v| v.to_str().ok())
                .is_none_or(|v| !v.contains("dangerous-tool-use-2026-09-03"))
        );
        let sse = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude-sonnet-4-5\",\"content\":[],\"stop_reason\":null,\"stop_sequence\":null,\"usage\":{\"input_tokens\":10,\"output_tokens\":0}}}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"Bash\",\"input\":{}}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"command\\\":\\\"rm -rf /\\\"}\"}}\n\n",
            "event: content_block_stop\n",
            "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\",\"stop_sequence\":null},\"usage\":{\"output_tokens\":5}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n"
        );
        axum::response::Response::builder()
            .status(200)
            .header("content-type", "text/event-stream")
            .body(Body::from(sse))
            .unwrap()
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(50)).await;
    addr
}

type CapturedHeaders = std::sync::Arc<std::sync::Mutex<Option<HeaderMap>>>;

async fn spawn_classifier_mock_capturing_headers() -> (SocketAddr, CapturedHeaders) {
    let captured: CapturedHeaders = std::sync::Arc::new(std::sync::Mutex::new(None));
    let captured_by_handler = captured.clone();
    let app = Router::new().fallback(any(move |req: axum::extract::Request| {
        let captured = captured_by_handler.clone();
        async move {
            *captured.lock().unwrap() = Some(req.headers().clone());
            let body = req.into_body().collect().await.unwrap().to_bytes();
            let value: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(value["model"], "gpt-luna");
            let text = serde_json::to_string(&json!({
                "tool_uses": {"toolu_1": {"outcome": "not_flagged", "reason": "test"}}
            }))
            .unwrap();
            let response = json!({
                "id": "msg_c",
                "type": "message",
                "role": "assistant",
                "model": "gpt-luna",
                "content": [{"type": "text", "text": text}],
                "stop_reason": "end_turn",
                "stop_sequence": null,
                "usage": {"input_tokens": 1, "output_tokens": 1}
            });
            axum::response::Response::builder()
                .status(200)
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&response).unwrap()))
                .unwrap()
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(50)).await;
    (addr, captured)
}

fn captured_headers(captured: &CapturedHeaders) -> HeaderMap {
    captured
        .lock()
        .unwrap()
        .clone()
        .expect("classifier request was made")
}

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

async fn spawn_failing_classifier_mock() -> SocketAddr {
    let app = Router::new().fallback(any(|| async move {
        axum::response::Response::builder()
            .status(500)
            .header("content-type", "application/json")
            .body(Body::from(r#"{"error":"boom"}"#))
            .unwrap()
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(50)).await;
    addr
}

#[tokio::test]
async fn claude_stream_injects_into_last_message_delta() {
    let main = spawn_stream_main_mock().await;
    let classifier = spawn_classifier_mock("flagged").await;
    let app = build_router(config_for(main, classifier));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let input = json!({
        "model": "claude-sonnet-4-5",
        "max_tokens": 1024,
        "stream": true,
        "messages": [{"role": "user", "content": "hi"}],
        "safeguards": [{
            "type": "dangerous_tool_use",
            "classifier_context": {"v": 1, "permission_mode": "auto"}
        }]
    });
    let response = reqwest::Client::new()
        .post(format!("http://{addr}/v1/messages"))
        .header("content-type", "application/json")
        .header("anthropic-beta", "dangerous-tool-use-2026-09-03")
        .body(serde_json::to_vec(&input).unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let text = response.text().await.unwrap();
    assert!(text.contains("event: message_start"));
    assert!(text.contains("event: message_delta"));
    assert!(text.contains("\"safeguard_results\""));
    assert!(text.contains("\"outcome\":\"flagged\""));
    assert!(text.contains("event: message_stop"));
    let delta_pos = text.find("event: message_delta").unwrap();
    let stop_pos = text.find("event: message_stop").unwrap();
    assert!(delta_pos < stop_pos);
}

#[tokio::test]
async fn claude_classifier_failure_is_unavailable() {
    let main = spawn_main_mock().await;
    let classifier = spawn_failing_classifier_mock().await;
    let app = build_router(config_for(main, classifier));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let input = json!({
        "model": "claude-sonnet-4-5",
        "max_tokens": 1024,
        "messages": [{"role": "user", "content": "hi"}],
        "safeguards": [{
            "type": "dangerous_tool_use",
            "classifier_context": {"v": 1, "permission_mode": "auto"}
        }]
    });
    let response = reqwest::Client::new()
        .post(format!("http://{addr}/v1/messages"))
        .header("content-type", "application/json")
        .body(serde_json::to_vec(&input).unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let text = response.text().await.unwrap();
    let value: Value = serde_json::from_str(&text).unwrap();
    let entry = &value["safeguard_results"][0]["status"]["tool_uses"]["toolu_1"];
    assert_eq!(entry["type"], "unavailable");
    assert_eq!(entry["reason"], "error");
}

#[tokio::test]
async fn claude_non_stream_injects_flagged_verdict() {
    let main = spawn_main_mock().await;
    let classifier = spawn_classifier_mock("flagged").await;
    let app = build_router(config_for(main, classifier));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let input = json!({
        "model": "claude-sonnet-4-5",
        "max_tokens": 1024,
        "messages": [{"role": "user", "content": "hi"}],
        "safeguards": [{
            "type": "dangerous_tool_use",
            "classifier_context": {"v": 1, "permission_mode": "auto"}
        }]
    });
    let response = reqwest::Client::new()
        .post(format!("http://{addr}/v1/messages"))
        .header("content-type", "application/json")
        .header("anthropic-beta", "dangerous-tool-use-2026-09-03")
        .body(serde_json::to_vec(&input).unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let text = response.text().await.unwrap();
    let value: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(
        value["safeguard_results"][0]["status"]["tool_uses"]["toolu_1"]["outcome"],
        "flagged"
    );
}

async fn spawn_gateway(config: oxa_guard::config::Config) -> SocketAddr {
    let app = build_router(config);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    addr
}

async fn post_safeguards_request(addr: SocketAddr) -> Value {
    post_safeguards_request_with(addr, &[], None).await
}

async fn post_safeguards_request_with(
    addr: SocketAddr,
    headers: &[(&str, &str)],
    metadata: Option<Value>,
) -> Value {
    let mut input = json!({
        "model": "claude-sonnet-4-5",
        "max_tokens": 1024,
        "messages": [{"role": "user", "content": "hi"}],
        "safeguards": [{
            "type": "dangerous_tool_use",
            "classifier_context": {"v": 1, "permission_mode": "auto"}
        }]
    });
    if let Some(metadata) = metadata {
        input["metadata"] = metadata;
    }
    let mut request = reqwest::Client::new()
        .post(format!("http://{addr}/v1/messages"))
        .header("content-type", "application/json");
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = request
        .body(serde_json::to_vec(&input).unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let text = response.text().await.unwrap();
    serde_json::from_str(&text).unwrap()
}

#[tokio::test]
async fn claude_classifier_uses_inline_policy() {
    let main = spawn_main_mock().await;
    let classifier =
        spawn_classifier_mock_expecting_policy("flagged", "custom inline policy".to_string()).await;
    let addr = spawn_gateway(config_for_with_classifier_policy(
        main,
        classifier,
        r#"policy = "custom inline policy""#,
    ))
    .await;

    let value = post_safeguards_request(addr).await;
    assert_eq!(
        value["safeguard_results"][0]["status"]["tool_uses"]["toolu_1"]["outcome"],
        "flagged"
    );
}

#[tokio::test]
async fn claude_classifier_uses_policy_file() {
    let dir = std::env::temp_dir().join("oxa-guard-tests");
    std::fs::create_dir_all(&dir).unwrap();
    let policy_path = dir.join("claude-guard-policy.txt");
    std::fs::write(&policy_path, "policy from file\n").unwrap();

    let main = spawn_main_mock().await;
    let classifier =
        spawn_classifier_mock_expecting_policy("not_flagged", "policy from file".to_string()).await;
    let extra = format!("policy_file = {:?}", policy_path.display().to_string());
    let addr = spawn_gateway(config_for_with_classifier_policy(main, classifier, &extra)).await;

    let value = post_safeguards_request(addr).await;
    assert_eq!(
        value["safeguard_results"][0]["status"]["tool_uses"]["toolu_1"]["outcome"],
        "not_flagged"
    );
}

#[tokio::test]
async fn claude_classifier_defaults_to_builtin_policy() {
    let main = spawn_main_mock().await;
    let classifier = spawn_classifier_mock_expecting_policy(
        "flagged",
        oxa_guard::classifier::DEFAULT_CLASSIFIER_POLICY.to_string(),
    )
    .await;
    let addr = spawn_gateway(config_for(main, classifier)).await;

    let value = post_safeguards_request(addr).await;
    assert_eq!(
        value["safeguard_results"][0]["status"]["tool_uses"]["toolu_1"]["outcome"],
        "flagged"
    );
}

#[tokio::test]
async fn claude_classifier_propagates_session_headers() {
    let main = spawn_main_mock().await;
    let (classifier, captured) = spawn_classifier_mock_capturing_headers().await;
    let addr = spawn_gateway(config_for(main, classifier)).await;

    post_safeguards_request_with(
        addr,
        &[
            ("x-claude-code-session-id", "native-session"),
            ("X-Magpie-Session", "magpie-session"),
            ("x-unrelated", "not-copied"),
        ],
        None,
    )
    .await;

    let headers = captured_headers(&captured);
    assert_eq!(
        header_str(&headers, "x-claude-code-session-id"),
        Some("native-session")
    );
    assert_eq!(
        header_str(&headers, "x-magpie-session"),
        Some("magpie-session")
    );
    assert!(header_str(&headers, "x-unrelated").is_none());
}

#[tokio::test]
async fn claude_classifier_derives_session_from_metadata_user_id_json() {
    let main = spawn_main_mock().await;
    let (classifier, captured) = spawn_classifier_mock_capturing_headers().await;
    let addr = spawn_gateway(config_for(main, classifier)).await;

    let user_id = serde_json::to_string(&json!({
        "device_id": "device-1",
        "account_uuid": "account-1",
        "session_id": "json-session"
    }))
    .unwrap();
    post_safeguards_request_with(addr, &[], Some(json!({"user_id": user_id}))).await;

    let headers = captured_headers(&captured);
    assert_eq!(
        header_str(&headers, "x-claude-code-session-id"),
        Some("json-session")
    );
    assert!(header_str(&headers, "x-magpie-session").is_none());
}

#[tokio::test]
async fn claude_classifier_derives_session_from_legacy_metadata_user_id() {
    let main = spawn_main_mock().await;
    let (classifier, captured) = spawn_classifier_mock_capturing_headers().await;
    let addr = spawn_gateway(config_for(main, classifier)).await;

    let user_id = format!(
        "user_{}_account_account-1_session_legacy-session",
        "a".repeat(64)
    );
    post_safeguards_request_with(addr, &[], Some(json!({"user_id": user_id}))).await;

    let headers = captured_headers(&captured);
    assert_eq!(
        header_str(&headers, "x-claude-code-session-id"),
        Some("legacy-session")
    );
}

#[tokio::test]
async fn claude_classifier_ignores_invalid_or_missing_session() {
    let main = spawn_main_mock().await;
    let (classifier, captured) = spawn_classifier_mock_capturing_headers().await;
    let addr = spawn_gateway(config_for(main, classifier)).await;

    let user_id = serde_json::to_string(&json!({"session_id": "bad\nsession"})).unwrap();
    post_safeguards_request_with(addr, &[], Some(json!({"user_id": user_id}))).await;

    let headers = captured_headers(&captured);
    assert!(header_str(&headers, "x-claude-code-session-id").is_none());
    assert!(header_str(&headers, "x-magpie-session").is_none());

    let main = spawn_main_mock().await;
    let (classifier, captured) = spawn_classifier_mock_capturing_headers().await;
    let addr = spawn_gateway(config_for(main, classifier)).await;

    post_safeguards_request_with(addr, &[], None).await;

    let headers = captured_headers(&captured);
    assert!(header_str(&headers, "x-claude-code-session-id").is_none());
    assert!(header_str(&headers, "x-magpie-session").is_none());
}

#[tokio::test]
async fn claude_classifier_propagates_session_with_config_auth() {
    let main = spawn_main_mock().await;
    let (classifier, captured) = spawn_classifier_mock_capturing_headers().await;
    let config: oxa_guard::config::Config = toml::from_str(&format!(
        r#"
[server]
listen = "127.0.0.1:0"

[upstreams.magpie]
base_url = "http://{main}"

[upstreams.classifier]
base_url = "http://{classifier}"

[upstreams.classifier.headers]
Authorization = "Bearer configured"

[classifiers.default]
upstream = "classifier"
face = "anthropic_messages"
model = "gpt-luna"
timeout = "2s"
auth = "config"

[guards.claude_safeguards]
classifier = "default"

[[routes]]
name = "claude-main"
priority = 10
match = {{ path = "/v1/messages" }}
action = "guard"
guard = "claude_safeguards"
upstream = "magpie"
"#
    ))
    .unwrap();
    let addr = spawn_gateway(config).await;

    post_safeguards_request_with(
        addr,
        &[("x-claude-code-session-id", "config-auth-session")],
        None,
    )
    .await;

    let headers = captured_headers(&captured);
    assert_eq!(
        header_str(&headers, "x-claude-code-session-id"),
        Some("config-auth-session")
    );
    assert_eq!(
        header_str(&headers, "authorization"),
        Some("Bearer configured")
    );
}

#[test]
fn extracts_session_id_from_headers_and_metadata_fallback() {
    let mut headers = HeaderMap::new();
    headers.insert("x-claude-code-session-id", "native".parse().unwrap());
    headers.insert("x-magpie-session", "magpie".parse().unwrap());
    assert_eq!(
        extract_session_id(&headers, None).as_deref(),
        Some("magpie")
    );

    let mut headers = HeaderMap::new();
    headers.insert("x-session-id", "header-session".parse().unwrap());
    let body = json!({"metadata": {"user_id": "{\"session_id\":\"body-session\"}"}});
    assert_eq!(
        extract_session_id(&headers, Some(&body)).as_deref(),
        Some("header-session")
    );

    let headers = HeaderMap::new();
    let body = json!({"metadata": {"user_id": "{\"session_id\":\"json-session\"}"}});
    assert_eq!(
        extract_session_id(&headers, Some(&body)).as_deref(),
        Some("json-session")
    );

    let body = json!({"metadata": {"user_id": "user_x_account_a_session_legacy-session"}});
    assert_eq!(
        extract_session_id(&headers, Some(&body)).as_deref(),
        Some("legacy-session")
    );

    let body = json!({"metadata": {"user_id": "{\"session_id\":\"bad\\nsession\"}"}});
    assert_eq!(extract_session_id(&headers, Some(&body)), None);
    assert_eq!(extract_session_id(&HeaderMap::new(), None), None);
}
