use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use axum::{Router, body::Body, routing::any};
use oxa_guard::config::Config;
use oxa_guard::logging;
use oxa_guard::server::build_router;
use serde_json::json;

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "oxa-guard-client-ip-tests-{name}-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

async fn spawn_mock() -> SocketAddr {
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

fn config_text(mock: SocketAddr, log_path: &std::path::Path) -> String {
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
"#
    )
}

fn find_completion<'a>(text: &'a str, marker: &str) -> &'a str {
    text.lines()
        .find(|line| line.contains(marker) && line.contains("request completed"))
        .unwrap_or_else(|| panic!("missing completion log with {marker}: {text}"))
}

async fn post_status(client: &reqwest::Client, url: &str, headers: &[(&str, &str)]) -> u16 {
    let mut req = client
        .post(url)
        .header("content-type", "application/json")
        .body(serde_json::to_string(&json!({"model": "gpt-x", "messages": []})).unwrap());
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    req.send().await.unwrap().status().as_u16()
}

#[tokio::test]
async fn request_logs_include_client_ip() {
    let dir = temp_dir("client-ip");
    let mock = spawn_mock().await;
    let log_path = dir.join("oxa-guard.log");
    let config: Config = toml::from_str(&config_text(mock, &log_path)).unwrap();
    let guard = logging::init(&config.logging).unwrap();

    let app = build_router(config.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .unwrap()
    });

    let bare_app = build_router(config);
    let bare_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bare_addr = bare_listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(bare_listener, bare_app).await.unwrap() });

    let client = reqwest::Client::new();

    assert_eq!(
        post_status(
            &client,
            &format!("http://{addr}/v1/chat/completions"),
            &[("x-magpie-session", "ip-direct")]
        )
        .await,
        200
    );
    assert_eq!(
        post_status(
            &client,
            &format!("http://{addr}/v1/chat/completions"),
            &[
                ("x-magpie-session", "ip-xff"),
                ("x-forwarded-for", "203.0.113.7, 10.0.0.2"),
                ("x-real-ip", "198.51.100.9"),
            ]
        )
        .await,
        200
    );
    assert_eq!(
        post_status(
            &client,
            &format!("http://{addr}/v1/chat/completions"),
            &[
                ("x-magpie-session", "ip-real"),
                ("x-real-ip", "198.51.100.9"),
            ]
        )
        .await,
        200
    );
    assert_eq!(
        post_status(
            &client,
            &format!("http://{addr}/v1/chat/completions"),
            &[
                ("x-magpie-session", "ip-bad-xff"),
                ("x-forwarded-for", "not-an-ip"),
            ]
        )
        .await,
        200
    );
    assert_eq!(
        post_status(
            &client,
            &format!("http://{addr}/v1/chat/completions"),
            &[
                ("x-magpie-session", "ip-v6"),
                ("x-forwarded-for", "2001:db8::1"),
            ]
        )
        .await,
        200
    );
    let dead_status = client
        .post(format!("http://{addr}/dead"))
        .header("x-magpie-session", "ip-warn")
        .header("x-forwarded-for", "203.0.113.99")
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(dead_status, 502);
    assert_eq!(
        post_status(
            &client,
            &format!("http://{bare_addr}/v1/chat/completions"),
            &[]
        )
        .await,
        200
    );

    guard.flush().unwrap();
    let text = fs::read_to_string(dir.join("oxa-guard.log")).unwrap();

    let direct = find_completion(&text, "session_id=ip-direct");
    assert!(direct.contains("client_ip=127.0.0.1 "), "{direct}");
    assert!(direct.contains("route=chat"), "{direct}");
    assert!(direct.contains("status=200"), "{direct}");

    let xff = find_completion(&text, "session_id=ip-xff");
    assert!(xff.contains("client_ip=203.0.113.7"), "{xff}");

    let real = find_completion(&text, "session_id=ip-real");
    assert!(real.contains("client_ip=198.51.100.9"), "{real}");

    let bad_xff = find_completion(&text, "session_id=ip-bad-xff");
    assert!(bad_xff.contains("client_ip=127.0.0.1 "), "{bad_xff}");
    assert!(!bad_xff.contains("not-an-ip"), "{bad_xff}");

    let v6 = find_completion(&text, "session_id=ip-v6");
    assert!(v6.contains("client_ip=2001:db8::1"), "{v6}");

    let warn = text
        .lines()
        .find(|line| {
            line.contains("upstream request failed") && line.contains("session_id=ip-warn")
        })
        .unwrap_or_else(|| panic!("missing warning log: {text}"));
    assert!(warn.contains("client_ip=203.0.113.99"), "{warn}");

    let no_connect_info = find_completion(&text, "session_id=-");
    assert!(no_connect_info.contains("client_ip=-"), "{no_connect_info}");

    drop(guard);
    let _ = fs::remove_dir_all(&dir);
}
