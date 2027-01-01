use http::StatusCode;
use oxa_guard::server::build_router;

fn config() -> oxa_guard::config::Config {
    toml::from_str(
        r#"
[server]
listen = "127.0.0.1:0"

[upstreams.magpie]
base_url = "http://127.0.0.1:9"

[[routes]]
name = "catch-all"
match = { path_prefix = "/" }
action = "passthrough"
upstream = "magpie"
"#,
    )
    .unwrap()
}

#[tokio::test]
async fn healthz_and_readyz_and_metrics() {
    let app = build_router(config());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    for path in ["/healthz", "/readyz"] {
        let response = reqwest::get(format!("http://{addr}{path}")).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    let response = reqwest::get(format!("http://{addr}/metrics"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let text = response.text().await.unwrap();
    assert!(text.contains("oxa_guard_requests_total"));
}
