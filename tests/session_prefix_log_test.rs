use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use axum::{Router, body::Body, routing::any};
use oxa_guard::config::Config;
use oxa_guard::logging;
use oxa_guard::server::build_router;

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "oxa-guard-session-prefix-tests-{name}-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

async fn spawn_mock() -> std::net::SocketAddr {
    let app = Router::new().fallback(any(|req: axum::extract::Request| async move {
        let session = req
            .headers()
            .get("x-magpie-session")
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .to_string();
        axum::response::Response::builder()
            .status(200)
            .header("content-type", "application/json")
            .header("x-seen-session", session)
            .body(Body::from("{}"))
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
session_id_prefix = "node-a:"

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
name = "dead"
priority = 20
match = {{ path_prefix = "/dead" }}
action = "passthrough"
upstream = "dead"
"#
    )
}

#[tokio::test]
async fn log_session_id_uses_prefix_without_changing_forwarded_session() {
    let dir = temp_dir("prefix");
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
        .header("x-magpie-session", "sess-123")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response
            .headers()
            .get("x-seen-session")
            .and_then(|value| value.to_str().ok()),
        Some("sess-123"),
        "upstream must still receive the original session id"
    );

    let response = client
        .post(format!("http://{addr}/v1/chat/completions"))
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);

    let response = client
        .post(format!("http://{addr}/dead"))
        .header("x-magpie-session", "sess-err")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 502);

    guard.flush().unwrap();
    let text = fs::read_to_string(dir.join("oxa-guard.log")).unwrap();
    let lines: Vec<&str> = text.lines().collect();

    let prefixed = lines
        .iter()
        .find(|line| {
            line.contains("session_id=node-a:sess-123") && line.contains("request completed")
        })
        .unwrap_or_else(|| panic!("missing prefixed completion log: {text}"));
    assert!(prefixed.contains("status=200"), "{prefixed}");

    let no_session = lines
        .iter()
        .filter(|line| line.contains("request completed") && line.contains("status=200"))
        .find(|line| !line.contains("node-a:sess-123"))
        .unwrap_or_else(|| panic!("missing no-session completion log: {text}"));
    assert!(no_session.contains("session_id=- "), "{no_session}");
    assert!(!no_session.contains("node-a:-"), "{no_session}");

    let warn = lines
        .iter()
        .find(|line| {
            line.contains("upstream request failed") && line.contains("session_id=node-a:sess-err")
        })
        .unwrap_or_else(|| panic!("missing warning log with prefixed session id: {text}"));
    assert!(warn.contains("route=dead"), "{warn}");

    drop(guard);
    let _ = fs::remove_dir_all(&dir);
}
