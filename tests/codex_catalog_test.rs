use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::response::Response;
use axum::routing::any;
use http::StatusCode;
use serde_json::{Value, json};
use tokio::sync::Mutex;

use oxa_guard::config::Config;
use oxa_guard::proxy::Proxy;
use oxa_guard::server::build_router;

type SeenRequests = Arc<Mutex<Vec<(String, String, Option<String>, Option<String>)>>>;

fn model_entry(slug: &str) -> Value {
    json!({
        "slug": slug,
        "display_name": slug,
        "description": "test model",
        "base_instructions": "You are a test model.",
        "default_reasoning_level": "high",
        "supported_reasoning_levels": [{"effort": "high", "description": "High"}],
        "shell_type": "shell_command",
        "visibility": "list",
        "supported_in_api": true,
        "priority": 10,
        "support_verbosity": true,
        "truncation_policy": {"mode": "tokens", "limit": 10000},
        "experimental_supported_tools": []
    })
}

async fn spawn_upstream(mode: &str) -> (SocketAddr, SeenRequests, tokio::task::JoinHandle<()>) {
    let seen: SeenRequests = Arc::new(Mutex::new(Vec::new()));
    let seen_handler = seen.clone();
    let mode = mode.to_string();
    let app = Router::new().fallback(any(move |req: axum::extract::Request| {
        let seen = seen_handler.clone();
        let mode = mode.clone();
        async move {
            let path_query = req
                .uri()
                .path_and_query()
                .map(|value| value.as_str().to_string())
                .unwrap_or_else(|| req.uri().path().to_string());
            let accept_encoding = req
                .headers()
                .get("accept-encoding")
                .and_then(|value| value.to_str().ok())
                .map(str::to_string);
            let auth = req
                .headers()
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .map(str::to_string);
            seen.lock().await.push((
                req.method().to_string(),
                path_query.clone(),
                accept_encoding,
                auth,
            ));

            if mode == "unauthorized" {
                return Response::builder()
                    .status(401)
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"error":{"message":"unauthorized"}}"#))
                    .unwrap();
            }
            if mode == "openai_format" {
                return Response::builder()
                    .status(200)
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"data":[{"id":"auto/hy4"}]}"#))
                    .unwrap();
            }
            if mode == "models_not_array" {
                return Response::builder()
                    .status(200)
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"models":"nope"}"#))
                    .unwrap();
            }
            if mode == "bad_json" {
                return Response::builder()
                    .status(200)
                    .header("content-type", "application/json")
                    .header("content-encoding", "identity")
                    .body(Body::from("not json"))
                    .unwrap();
            }

            let path = req.uri().path();
            if path.ends_with("/v1/codex/models") || path == "/custom/codex-catalog" {
                let mut models = vec![model_entry("auto/hy4")];
                if mode == "upstream_override" {
                    models[0]["auto_review_model_override"] = json!("other/upstream-reviewer");
                }
                if mode == "large_models" {
                    for i in 0..60 {
                        let mut m = model_entry(&format!("large/model-{i}"));
                        m["base_instructions"] = json!("x".repeat(18 * 1024));
                        m["model_messages"] =
                            json!({"instructions_template": "x".repeat(18 * 1024)});
                        models.push(m);
                    }
                }
                if mode == "already_present" {
                    let mut existing = model_entry("codex-auto-review");
                    existing["display_name"] = json!("Upstream Review");
                    existing["default_reasoning_level"] = json!("medium");
                    models.push(existing);
                }
                let body = json!({"models": models, "object": "list"});
                return Response::builder()
                    .status(200)
                    .header("content-type", "application/json")
                    .header("etag", "\"upstream-etag\"")
                    .body(Body::from(serde_json::to_vec(&body).unwrap()))
                    .unwrap();
            }

            let body = json!({"data": [{"id": "auto/hy4"}], "object": "list"});
            Response::builder()
                .status(200)
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&body).unwrap()))
                .unwrap()
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(30)).await;
    (addr, seen, handle)
}

async fn spawn_gateway(upstream: SocketAddr, extra_config: &str, route_extra: &str) -> SocketAddr {
    let config_text = format!(
        r#"
{extra_config}

[server]
listen = "127.0.0.1:0"

[upstreams.magpie]
base_url = "http://{upstream}"
api_key = "test-catalog-upstream-key"

[[routes]]
name = "models-root"
priority = 9
match = {{ path = "/models" }}
action = "passthrough"
upstream = "magpie"
{route_extra}

[[routes]]
name = "models"
priority = 10
match = {{ path_prefix = "/v1/models" }}
action = "passthrough"
upstream = "magpie"
{route_extra}

[[routes]]
name = "models-codex"
priority = 20
match = {{ path_prefix = "/codex/v1/models" }}
action = "passthrough"
upstream = "magpie"
{route_extra}
"#
    );
    let config: Config = toml::from_str(&config_text).unwrap();
    config.validate().unwrap();
    let app = build_router(config);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(30)).await;
    addr
}

#[tokio::test]
async fn codex_catalog_inject_adds_default_model_and_fetches_codex_upstream() {
    let (up, seen, _task) = spawn_upstream("normal").await;
    let gw = spawn_gateway(up, "", "").await;
    let client = reqwest::Client::new();

    let response = client
        .get(format!("http://{gw}/v1/models?client_version=0.180.0"))
        .header("originator", "codex_exec")
        .header("accept-encoding", "gzip")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(response.headers().get("etag").is_none());
    assert!(response.headers().get("content-encoding").is_none());
    let body: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    let models = body["models"].as_array().expect("models array");
    assert_eq!(models.len(), 2);
    assert_eq!(models[0]["slug"], "auto/hy4");

    let injected = models
        .iter()
        .find(|m| m["slug"] == "codex-auto-review")
        .expect("injected codex-auto-review");
    assert_eq!(injected["visibility"], "hide");
    assert_eq!(injected["supported_in_api"], true);
    assert_eq!(injected["default_reasoning_level"], "low");
    assert_eq!(injected["shell_type"], "shell_command");
    assert!(injected["supported_reasoning_levels"].is_array());
    assert!(injected["truncation_policy"].is_object());
    assert_eq!(
        injected["base_instructions"].as_str(),
        Some("You are a test model.")
    );
    assert_eq!(
        injected["model_messages"]["instructions_template"].as_str(),
        Some("You are a test model.")
    );

    let recorded = seen.lock().await;
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].0, "GET");
    assert_eq!(recorded[0].1, "/v1/codex/models?client_version=0.180.0");
    assert_eq!(
        recorded[0].2, None,
        "accept-encoding must be stripped upstream"
    );
    assert_eq!(
        recorded[0].3.as_deref(),
        Some("Bearer test-catalog-upstream-key")
    );
}

#[tokio::test]
async fn codex_catalog_inject_is_idempotent_when_model_already_present() {
    let (up, _seen, _task) = spawn_upstream("already_present").await;
    let gw = spawn_gateway(up, "", "").await;
    let response = reqwest::Client::new()
        .get(format!("http://{gw}/v1/models?client_version=0.180.0"))
        .header("originator", "codex_cli_rs")
        .send()
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    let models = body["models"].as_array().unwrap();
    let matches: Vec<_> = models
        .iter()
        .filter(|m| m["slug"] == "codex-auto-review")
        .collect();
    assert_eq!(matches.len(), 1);
    assert_eq!(matches[0]["display_name"], "Upstream Review");
    assert_eq!(matches[0]["visibility"], "list");
}

#[tokio::test]
async fn codex_catalog_model_is_configurable() {
    let (up, _seen, _task) = spawn_upstream("normal").await;
    let gw = spawn_gateway(up, "codex_catalog_model = \"my-custom-reviewer\"", "").await;
    let response = reqwest::Client::new()
        .get(format!("http://{gw}/v1/models?client_version=0.180.0"))
        .header("originator", "codex_exec")
        .send()
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    let models = body["models"].as_array().unwrap();
    assert!(models.iter().any(|m| m["slug"] == "my-custom-reviewer"));
    assert!(!models.iter().any(|m| m["slug"] == "codex-auto-review"));
}

#[tokio::test]
async fn non_codex_models_requests_are_pure_passthrough() {
    let (up, seen, _task) = spawn_upstream("normal").await;
    let gw = spawn_gateway(up, "", "").await;
    let client = reqwest::Client::new();

    let response = client
        .get(format!("http://{gw}/v1/models"))
        .send()
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    assert!(body.get("models").is_none());
    assert_eq!(body["data"][0]["id"], "auto/hy4");

    // Non-codex query still passes through untouched even with originator absent
    let response = client
        .get(format!("http://{gw}/v1/models?limit=10"))
        .send()
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    assert!(body.get("models").is_none());

    let recorded = seen.lock().await;
    assert_eq!(recorded.len(), 2);
    assert_eq!(recorded[0].1, "/v1/models");
    assert_eq!(recorded[1].1, "/v1/models?limit=10");
}

#[tokio::test]
async fn codex_catalog_inject_can_be_disabled() {
    let (up, seen, _task) = spawn_upstream("normal").await;
    let gw = spawn_gateway(up, "codex_catalog_inject = false", "").await;
    let response = reqwest::Client::new()
        .get(format!("http://{gw}/v1/models?client_version=0.180.0"))
        .header("originator", "codex_exec")
        .send()
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    assert!(body.get("models").is_none(), "injection disabled: {body}");
    assert_eq!(seen.lock().await[0].1, "/v1/models?client_version=0.180.0");
}

#[tokio::test]
async fn codex_catalog_upstream_errors_and_custom_rewrite_path() {
    // 401 passthrough
    let (up, _seen, _task) = spawn_upstream("unauthorized").await;
    let gw = spawn_gateway(up, "", "").await;
    let response = reqwest::Client::new()
        .get(format!("http://{gw}/v1/models?client_version=0.180.0"))
        .header("originator", "codex_exec")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    // Invalid upstream JSON -> 502, no fake catalog
    let (up, _seen, _task) = spawn_upstream("bad_json").await;
    let gw = spawn_gateway(up, "", "").await;
    let response = reqwest::Client::new()
        .get(format!("http://{gw}/v1/models?client_version=0.180.0"))
        .header("originator", "codex_exec")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);

    // Explicit rewrite_path is honored for the upstream catalog fetch
    let (up, seen, _task) = spawn_upstream("normal").await;
    let gw = spawn_gateway(up, "", "rewrite_path = \"/custom/codex-catalog\"").await;
    let response = reqwest::Client::new()
        .get(format!("http://{gw}/v1/models?client_version=0.180.0"))
        .header("originator", "codex_exec")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        seen.lock().await[0].1,
        "/custom/codex-catalog?client_version=0.180.0"
    );
}

#[tokio::test]
async fn codex_originator_without_client_version_triggers_injection_on_nested_path() {
    let (up, seen, _task) = spawn_upstream("normal").await;
    let gw = spawn_gateway(up, "", "").await;
    let response = reqwest::Client::new()
        .get(format!("http://{gw}/codex/v1/models"))
        .header("originator", "codex_cli_rs")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    assert!(
        body["models"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["slug"] == "codex-auto-review")
    );
    assert_eq!(seen.lock().await[0].1, "/v1/codex/models");
}

#[tokio::test]
async fn injected_model_includes_official_auto_review_policy_by_default() {
    let (up, _seen, _task) = spawn_upstream("normal").await;
    let gw = spawn_gateway(up, "", "").await;
    let response = reqwest::Client::new()
        .get(format!("http://{gw}/v1/models?client_version=0.180.0"))
        .header("originator", "codex_exec")
        .send()
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    let models = body["models"].as_array().unwrap();
    let injected = models
        .iter()
        .find(|m| m["slug"] == "codex-auto-review")
        .expect("injected model");
    let auto_review = &injected["model_messages"]["auto_review"];
    let tpl = auto_review["policy_template"].as_str().unwrap_or("");
    assert!(
        tpl.contains("Post-denial user approval: if the user clearly and explicitly re-approves"),
        "expected official catalog policy_template, got len {}",
        tpl.len()
    );
    assert!(auto_review["policy"].as_str().unwrap_or("").len() > 8000);
    assert!(
        auto_review["node_repl_policy"]
            .as_str()
            .unwrap_or("")
            .contains("Computer and Browser Use")
    );
    assert!(auto_review.get("rejection_instructions").is_none());
}

#[tokio::test]
async fn auto_review_policy_fields_can_be_overridden() {
    let (up, _seen, _task) = spawn_upstream("normal").await;
    let gw = spawn_gateway(
        up,
        "codex_catalog_policy_template = \"custom reviewer template\"\ncodex_catalog_node_repl_policy = \"custom node policy\"",
        "",
    )
    .await;
    let response = reqwest::Client::new()
        .get(format!("http://{gw}/v1/models?client_version=0.180.0"))
        .header("originator", "codex_exec")
        .send()
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    let injected = body["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["slug"] == "codex-auto-review")
        .unwrap()
        .clone();
    assert_eq!(
        injected["model_messages"]["auto_review"]["policy_template"],
        "custom reviewer template"
    );
    assert_eq!(
        injected["model_messages"]["auto_review"]["node_repl_policy"],
        "custom node policy"
    );
    assert!(injected["model_messages"]["auto_review"]["policy"].is_string());
}

#[tokio::test]
async fn missing_or_invalid_models_array_returns_502() {
    for mode in ["openai_format", "models_not_array"] {
        let (up, _seen, _task) = spawn_upstream(mode).await;
        let gw = spawn_gateway(up, "", "").await;
        let response = reqwest::Client::new()
            .get(format!("http://{gw}/v1/models?client_version=0.180.0"))
            .header("originator", "codex_exec")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY, "mode={mode}");
        let text = response.text().await.unwrap();
        assert!(
            !text.contains("\"models\":["),
            "fabricated catalog in mode {mode}: {text}"
        );
    }
}

#[tokio::test]
async fn catalog_path_variants_trigger_injection() {
    let (up, _seen, _task) = spawn_upstream("normal").await;
    let gw = spawn_gateway(up, "", "").await;
    let client = reqwest::Client::new();
    for url in [
        format!("http://{gw}/v1/models/?client_version=0.180.0"),
        format!("http://{gw}/models?client_version=0.180.0"),
    ] {
        let response = client
            .get(&url)
            .header("originator", "codex_exec")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "url={url}");
        let body: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
        assert!(
            body["models"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["slug"] == "codex-auto-review"),
            "expected injection for {url}"
        );
    }
    // Path like /notmodels should NOT be treated as a catalog path
    let response = client
        .get(format!(
            "http://{gw}/v1/models-extra?client_version=0.180.0"
        ))
        .header("originator", "codex_exec")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    assert!(
        body.get("data").is_some(),
        "/v1/models-extra must stay passthrough, got {body}"
    );
}

#[tokio::test]
async fn injection_increments_metric_only_when_added() {
    let (up, _seen, _task) = spawn_upstream("normal").await;
    let gw = spawn_gateway(up, "", "").await;
    let client = reqwest::Client::new();
    let before = injection_metric(&client, gw).await;
    let _ = client
        .get(format!("http://{gw}/v1/models?client_version=0.180.0"))
        .header("originator", "codex_exec")
        .send()
        .await
        .unwrap();
    assert_eq!(injection_metric(&client, gw).await, before + 1);

    // Already-present upstream entry does not increment injection metric
    let (up2, _seen2, _task2) = spawn_upstream("already_present").await;
    let gw2 = spawn_gateway(up2, "", "").await;
    let before2 = injection_metric(&client, gw2).await;
    let _ = client
        .get(format!("http://{gw2}/v1/models?client_version=0.180.0"))
        .header("originator", "codex_exec")
        .send()
        .await
        .unwrap();
    assert_eq!(injection_metric(&client, gw2).await, before2);
}

async fn injection_metric(client: &reqwest::Client, gw: std::net::SocketAddr) -> u64 {
    let text = client
        .get(format!("http://{gw}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("oxa_guard_codex_catalog_injections_total ") {
            return rest.trim().parse::<u64>().unwrap_or(0);
        }
    }
    0
}

async fn spawn_gateway_custom(upstream_base: &str, extra_config: &str) -> SocketAddr {
    let config_text = format!(
        r#"{extra_config}

[server]
listen = "127.0.0.1:0"

[upstreams.magpie]
base_url = "{upstream_base}"
api_key = "test-catalog-upstream-key"

[[routes]]
name = "models"
priority = 10
match = {{ path_prefix = "/v1/models" }}
action = "passthrough"
upstream = "magpie"
"#
    );
    let config: Config = toml::from_str(&config_text).unwrap();
    config.validate().unwrap();
    let app = build_router(config);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(30)).await;
    addr
}

#[tokio::test]
async fn gateway_policy_unifies_override_and_upstream_policy_keeps_it() {
    let (up, _seen, _t) = spawn_upstream("upstream_override").await;
    let gw = spawn_gateway(up, "", "").await;
    let response = reqwest::Client::new()
        .get(format!("http://{gw}/v1/models?client_version=0.180.0"))
        .header("originator", "codex_exec")
        .send()
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    let models = body["models"].as_array().unwrap();
    let parent = models.iter().find(|m| m["slug"] == "auto/hy4").unwrap();
    assert_eq!(parent["auto_review_model_override"], "codex-auto-review");
    assert!(models.iter().any(|m| m["slug"] == "codex-auto-review"));

    let (up2, _seen2, _t2) = spawn_upstream("upstream_override").await;
    let gw2 = spawn_gateway(up2, "codex_catalog_reviewer_policy = \"upstream\"", "").await;
    let response = reqwest::Client::new()
        .get(format!("http://{gw2}/v1/models?client_version=0.180.0"))
        .header("originator", "codex_exec")
        .send()
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    let parent = body["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["slug"] == "auto/hy4")
        .unwrap();
    assert_eq!(
        parent["auto_review_model_override"],
        "other/upstream-reviewer"
    );
}

#[tokio::test]
async fn catalog_query_preserves_base_url_query_when_client_has_none() {
    let (up, seen, _t) = spawn_upstream("normal").await;
    let gw = spawn_gateway_custom(&format!("http://{up}?base_scope=unit"), "").await;
    let client = reqwest::Client::new();

    let _ = client
        .get(format!("http://{gw}/v1/models"))
        .header("originator", "codex_exec")
        .send()
        .await
        .unwrap();
    assert_eq!(seen.lock().await[0].1, "/v1/codex/models?base_scope=unit");

    let _ = client
        .get(format!("http://{gw}/v1/models?client_version=0.180.0"))
        .header("originator", "codex_exec")
        .send()
        .await
        .unwrap();
    assert_eq!(
        seen.lock().await[1].1,
        "/v1/codex/models?client_version=0.180.0"
    );
}

#[tokio::test]
async fn codex_identity_required_for_catalog_injection() {
    let (up, seen, _t) = spawn_upstream("normal").await;
    let gw = spawn_gateway(up, "", "").await;
    let client = reqwest::Client::new();

    let response = client
        .get(format!("http://{gw}/v1/models?client_version=0.180.0"))
        .header("user-agent", "python-urllib/3.12")
        .send()
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    assert!(
        body.get("models").is_none(),
        "must not inject for non-codex UA"
    );

    let response = client
        .get(format!("http://{gw}/v1/models?client_version=0.180.0"))
        .header("user-agent", "codex_exec/0.180.0")
        .send()
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    assert!(
        body.get("models").is_some(),
        "codex UA with client_version must inject"
    );
    assert_eq!(seen.lock().await.len(), 2);
}

#[tokio::test]
async fn pre_0166_client_catalog_is_capped_below_one_mib() {
    let (up, _seen, _t) = spawn_upstream("large_models").await;
    let gw = spawn_gateway(up, "", "").await;
    let client = reqwest::Client::new();

    let response = client
        .get(format!("http://{gw}/v1/models?client_version=0.165.0"))
        .header("originator", "codex_exec")
        .send()
        .await
        .unwrap();
    let left_out: usize = response
        .headers()
        .get("x-magpie-left-out")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    assert!(left_out > 0, "expected left-out header for trimmed catalog");
    let bytes = response.bytes().await.unwrap();
    assert!(
        bytes.len() <= 1024 * 1024,
        "body {} exceeds 1 MiB",
        bytes.len()
    );
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    let models = body["models"].as_array().unwrap();
    assert_eq!(models.len(), 62 - left_out);
    assert!(models.iter().any(|m| m["slug"] == "codex-auto-review"));

    let response = client
        .get(format!("http://{gw}/v1/models?client_version=0.180.0"))
        .header("originator", "codex_exec")
        .send()
        .await
        .unwrap();
    assert!(response.headers().get("x-magpie-left-out").is_none());
    let bytes = response.bytes().await.unwrap();
    assert!(bytes.len() > 1024 * 1024);
}

#[tokio::test]
async fn upstream_error_display_strips_url_query() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_port = listener.local_addr().unwrap().port();
    drop(listener);
    let config: Config = toml::from_str(&format!(
        r#"
[upstreams.magpie]
base_url = "http://127.0.0.1:{dead_port}?token=sentinel_query_marker_xyz"
[[routes]]
name = "models"
match = {{ path_prefix = "/v1/models" }}
upstream = "magpie"
"#
    ))
    .unwrap();
    let proxy = Proxy::new(&config).unwrap();
    let headers = http::HeaderMap::new();
    let err = proxy
        .fetch_codex_catalog(&config.routes[0], &headers, Some("client_version=0.180.0"))
        .await
        .unwrap_err();
    let text = err.to_string();
    assert!(
        !text.contains("sentinel_query_marker_xyz"),
        "error leaked query: {text}"
    );
}
