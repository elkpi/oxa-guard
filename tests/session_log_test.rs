use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use axum::{Router, body::Body, routing::any};
use oxa_guard::config::Config;
use oxa_guard::logging;
use oxa_guard::server::build_router;
use serde_json::json;

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "oxa-guard-session-log-tests-{name}-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

async fn spawn_mock() -> std::net::SocketAddr {
    let app = Router::new().fallback(any(|_req: axum::extract::Request| async move {
        axum::response::Response::builder()
            .status(200)
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::to_vec(&json!({"ok": true})).unwrap(),
            ))
            .unwrap()
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(50)).await;
    addr
}

fn config_text(mock: std::net::SocketAddr, log_path: &Path) -> String {
    format!(
        r#"
[server]
listen = "127.0.0.1:0"

[logging]
level = "info"
format = "text"
file = {log_path:?}
rotation = "daily"
max_log_files = 7

[upstreams.mock]
base_url = "http://{mock}"

[upstreams.dead]
base_url = "http://127.0.0.1:1"

[[routes]]
name = "chat"
priority = 10
match = {{ path_prefix = "/v1/chat/completions" }}
action = "passthrough"
upstream = "mock"

[[routes]]
name = "messages"
priority = 20
match = {{ path = "/v1/messages" }}
action = "passthrough"
upstream = "mock"

[[routes]]
name = "dead"
priority = 30
match = {{ path_prefix = "/dead" }}
action = "passthrough"
upstream = "dead"

[[routes]]
name = "force-body"
priority = 40
match = {{ system_prefix = "__never__" }}
action = "passthrough"
upstream = "mock"
"#
    )
}

#[tokio::test]
async fn request_logs_include_session_id() {
    let dir = temp_dir("session");
    let mock = spawn_mock().await;
    let log_path = dir.join("oxa-guard.log");
    let config: Config = toml::from_str(&config_text(mock, &log_path)).unwrap();
    let guard = logging::init(&config.logging).unwrap();
    let app = build_router(config);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let client = reqwest::Client::new();
    let response = client
        .post(format!("http://{addr}/v1/chat/completions"))
        .header("x-magpie-session", "sess-header")
        .header("content-type", "application/json")
        .body(serde_json::to_string(&json!({"model": "gpt-x", "messages": []})).unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);

    let response = client
        .post(format!("http://{addr}/v1/messages"))
        .header("content-type", "application/json")
        .body(
            serde_json::to_string(&json!({
                "model": "claude-x",
                "messages": [],
                "metadata": {"user_id": "{\"session_id\":\"sess-meta\"}"}
            }))
            .unwrap(),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);

    let response = client
        .post(format!("http://{addr}/dead"))
        .header("x-session-id", "sess-dead")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 502);

    guard.flush().unwrap();
    let current = dir.join("oxa-guard_rCURRENT.log");
    let text = fs::read_to_string(&current).unwrap();
    let lines: Vec<&str> = text.lines().collect();

    let header_log = lines
        .iter()
        .find(|line| line.contains("route=chat") && line.contains("request completed"))
        .unwrap_or_else(|| panic!("missing completion log for chat request: {text}"));
    assert!(
        header_log.contains("session_id=sess-header"),
        "{header_log}"
    );
    assert!(header_log.contains("status=200"), "{header_log}");
    assert!(header_log.contains("method=POST"), "{header_log}");
    assert!(
        header_log.contains("path=/v1/chat/completions"),
        "{header_log}"
    );

    let meta_log = lines
        .iter()
        .find(|line| line.contains("route=messages") && line.contains("request completed"))
        .unwrap_or_else(|| panic!("missing completion log for messages request: {text}"));
    assert!(meta_log.contains("session_id=sess-meta"), "{meta_log}");

    let dead_warn = lines
        .iter()
        .find(|line| {
            line.contains("upstream request failed") && line.contains("session_id=sess-dead")
        })
        .unwrap_or_else(|| panic!("missing warning log with session id: {text}"));
    assert!(dead_warn.contains("route=dead"), "{dead_warn}");

    drop(guard);
    let _ = fs::remove_dir_all(&dir);
}
