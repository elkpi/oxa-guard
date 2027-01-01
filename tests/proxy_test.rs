use std::net::SocketAddr;
use std::time::Duration;

use axum::{Router, body::Body, routing::any};
use http::Request;
use http_body_util::BodyExt;
use oxa_guard::server::build_router;

async fn spawn_mock() -> SocketAddr {
    let app = Router::new().fallback(any(|req: axum::extract::Request| async move {
        let path = req.uri().path().to_string();
        let query = req.uri().query().unwrap_or("").to_string();
        let header = req
            .headers()
            .get("x-test")
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .to_string();
        let body = req.into_body().collect().await.unwrap().to_bytes();
        axum::response::Response::builder()
            .status(200)
            .header("content-type", "application/json")
            .header("x-echo-path", path)
            .header("x-echo-query", query)
            .header("x-echo-header", header)
            .body(Body::from(body))
            .unwrap()
    }));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(50)).await;
    addr
}

fn config_for(upstream: SocketAddr) -> String {
    format!(
        r#"
[server]
listen = "127.0.0.1:0"

[upstreams.magpie]
base_url = "http://{upstream}"

[[routes]]
name = "catch-all"
priority = 999
match = {{ path_prefix = "/" }}
action = "passthrough"
upstream = "magpie"
"#
    )
}

#[tokio::test]
async fn forwards_method_path_query_headers_and_body() {
    let mock = spawn_mock().await;
    let config: oxa_guard::config::Config = toml::from_str(&config_for(mock)).unwrap();
    let app = build_router(config);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let body = r#"{"model":"gpt-x","unknown":{"keep":true}}"#;
    let request = Request::builder()
        .method("POST")
        .uri("/v1/chat/completions?beta=1")
        .header("x-test", "value")
        .header("content-type", "application/json")
        .body(Body::from(body))
        .unwrap();

    let response = reqwest::Client::new()
        .request(
            request.method().clone(),
            format!("http://{addr}{}", request.uri()),
        )
        .header("x-test", "value")
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), 200);
    assert_eq!(
        response.headers().get("x-echo-path").unwrap(),
        "/v1/chat/completions"
    );
    assert_eq!(response.headers().get("x-echo-query").unwrap(), "beta=1");
    assert_eq!(response.headers().get("x-echo-header").unwrap(), "value");
    assert_eq!(response.text().await.unwrap(), body);
}

#[tokio::test]
async fn rewrites_codex_models_path() {
    let mock = spawn_mock().await;
    let config_text = format!(
        r#"
[server]
listen = "127.0.0.1:0"

[upstreams.magpie]
base_url = "http://{mock}"

[[routes]]
name = "models-codex"
priority = 5
match = {{ path_prefix = "/codex/v1/models" }}
action = "passthrough"
upstream = "magpie"
rewrite_path = "/v1/models"

[[routes]]
name = "fallback"
priority = 999
match = {{ path_prefix = "/" }}
action = "passthrough"
upstream = "magpie"
"#
    );
    let config: oxa_guard::config::Config = toml::from_str(&config_text).unwrap();
    let app = build_router(config);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let response = reqwest::get(format!("http://{addr}/codex/v1/models?limit=5"))
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers().get("x-echo-path").unwrap(), "/v1/models");
    assert_eq!(response.headers().get("x-echo-query").unwrap(), "limit=5");
}
