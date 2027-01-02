use std::fs;
use std::path::PathBuf;
use std::time::Duration;

use axum::{Router, body::Body, routing::any};
use oxa_guard::config::Config;
use oxa_guard::logging;
use oxa_guard::server::build_router;
use serde_json::{Value, json};

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "oxa-guard-upstream-auth-tests-{name}-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

async fn spawn_echo() -> std::net::SocketAddr {
    let app = Router::new().fallback(any(|req: axum::extract::Request| async move {
        let header = |name: &str| {
            req.headers()
                .get(name)
                .and_then(|value| value.to_str().ok())
                .map(str::to_string)
        };
        let body = json!({
            "authorization": header("authorization"),
            "x-api-key": header("x-api-key"),
            "api-key": header("api-key"),
            "x-upstream-org": header("x-upstream-org"),
            "x-client-tag": header("x-client-tag"),
        });
        axum::response::Response::builder()
            .status(200)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&body).unwrap()))
            .unwrap()
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(50)).await;
    addr
}

fn config_text(echo: std::net::SocketAddr, log_path: &PathBuf) -> String {
    format!(
        r#"
[server]
listen = "127.0.0.1:0"

[logging]
level = "info"
format = "text"
file = {log_path:?}

[upstreams.passthrough]
base_url = "http://{echo}"

[upstreams.with_key]
base_url = "http://{echo}"
api_key = "gw-api-key-9f8e"

[upstreams.with_header_auth]
base_url = "http://{echo}"
[upstreams.with_header_auth.headers]
Authorization = "Bearer gw-header-token-7d6c"

[upstreams.with_custom_headers]
base_url = "http://{echo}"
[upstreams.with_custom_headers.headers]
x-upstream-org = "org-42"

[[routes]]
name = "r-passthrough"
priority = 10
match = {{ path_prefix = "/passthrough/" }}
action = "passthrough"
upstream = "passthrough"

[[routes]]
name = "r-with-key"
priority = 20
match = {{ path_prefix = "/with-key/" }}
action = "passthrough"
upstream = "with_key"

[[routes]]
name = "r-with-header-auth"
priority = 30
match = {{ path_prefix = "/with-header-auth/" }}
action = "passthrough"
upstream = "with_header_auth"

[[routes]]
name = "r-with-custom-headers"
priority = 40
match = {{ path_prefix = "/with-custom-headers/" }}
action = "passthrough"
upstream = "with_custom_headers"
"#
    )
}

#[tokio::test]
async fn upstream_auth_replaces_client_ak_only_when_configured() {
    let dir = temp_dir("upstream-auth");
    let echo = spawn_echo().await;
    let log_path = dir.join("oxa-guard.log");
    let config: Config = toml::from_str(&config_text(echo, &log_path)).unwrap();
    let guard = logging::init(&config.logging).unwrap();
    let app = build_router(config);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let client = reqwest::Client::new();
    let send = |path: &str| {
        let client = client.clone();
        let path = path.to_string();
        async move {
            let response = client
                .post(format!("http://{addr}{path}"))
                .header("authorization", "Bearer client-token-111")
                .header("x-api-key", "client-ak-222")
                .header("api-key", "client-api-key-333")
                .header("x-client-tag", "keep-me")
                .body("{}")
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 200);
            let bytes = response.bytes().await.unwrap();
            serde_json::from_slice::<Value>(&bytes).unwrap()
        }
    };

    let passthrough: Value = send("/passthrough/v1/messages").await;
    assert_eq!(passthrough["authorization"], "Bearer client-token-111");
    assert_eq!(passthrough["x-api-key"], "client-ak-222");
    assert_eq!(passthrough["api-key"], "client-api-key-333");

    let with_key: Value = send("/with-key/v1/messages").await;
    assert_eq!(with_key["authorization"], "Bearer gw-api-key-9f8e");
    assert_eq!(with_key["x-api-key"], "gw-api-key-9f8e");
    assert_eq!(with_key["api-key"], Value::Null);
    assert_eq!(with_key["x-client-tag"], "keep-me");

    let with_header_auth: Value = send("/with-header-auth/v1/chat/completions").await;
    assert_eq!(
        with_header_auth["authorization"],
        "Bearer gw-header-token-7d6c"
    );
    assert_eq!(with_header_auth["x-api-key"], Value::Null);
    assert_eq!(with_header_auth["api-key"], Value::Null);
    assert_eq!(with_header_auth["x-client-tag"], "keep-me");

    let with_custom: Value = send("/with-custom-headers/v1/chat/completions").await;
    assert_eq!(with_custom["authorization"], "Bearer client-token-111");
    assert_eq!(with_custom["x-api-key"], "client-ak-222");
    assert_eq!(with_custom["x-upstream-org"], "org-42");

    guard.flush().unwrap();
    let text = fs::read_to_string(&log_path).unwrap_or_default();
    for secret in [
        "gw-api-key-9f8e",
        "gw-header-token-7d6c",
        "client-token-111",
        "client-ak-222",
    ] {
        assert!(!text.contains(secret), "log leaked credential: {secret}");
    }

    drop(guard);
    let _ = fs::remove_dir_all(&dir);
}
