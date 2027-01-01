use std::net::SocketAddr;
use std::time::Duration;

use axum::{Router, body::Body, routing::any};
use http_body_util::BodyExt;
use oxa_guard::config::{CodexReviewConfig, DshReviewConfig};
use oxa_guard::guards::{codex_review, dsh_review};
use oxa_guard::route::Face;
use oxa_guard::server::build_router;
use serde_json::Value;

#[test]
fn dsh_chat_rewrite_sets_model_and_disables_thinking() {
    let config = DshReviewConfig {
        model: "deepseek-v4-flash".to_string(),
        reasoning: Some("off".to_string()),
        restore_response_model: true,
        on_error: "fail".to_string(),
    };
    let input = br#"{"model":"main-model","messages":[{"role":"system","content":"REVIEW_POLICY\n..."}],"unknown":{"keep":true}}"#;
    let rewrite = dsh_review::rewrite(&config, Face::OpenAiChatCompletions, input).unwrap();
    assert_eq!(rewrite.original_model.as_deref(), Some("main-model"));
    let value: Value = serde_json::from_slice(&rewrite.body).unwrap();
    assert_eq!(value["model"], "deepseek-v4-flash");
    assert_eq!(value["thinking"]["type"], "disabled");
    assert!(value.get("reasoning_effort").is_none());
    assert_eq!(value["unknown"]["keep"], true);
}

#[test]
fn codex_responses_rewrite_sets_reasoning_effort() {
    let config = CodexReviewConfig {
        model: "gpt-luna".to_string(),
        reasoning: Some("low".to_string()),
        restore_response_model: true,
        on_error: "fail".to_string(),
    };
    let input = br#"{"model":"codex-auto-review","reasoning":{"effort":"medium","summary":"auto"},"input":[]}"#;
    let rewrite = codex_review::rewrite(&config, Face::OpenAiResponses, input).unwrap();
    assert_eq!(rewrite.original_model.as_deref(), Some("codex-auto-review"));
    let value: Value = serde_json::from_slice(&rewrite.body).unwrap();
    assert_eq!(value["model"], "gpt-luna");
    assert_eq!(value["reasoning"]["effort"], "low");
    assert_eq!(value["reasoning"]["summary"], "auto");
}

async fn spawn_echo_mock(expected_model: &'static str) -> SocketAddr {
    let app = Router::new().fallback(any(move |req: axum::extract::Request| async move {
        let body = req.into_body().collect().await.unwrap().to_bytes();
        let value: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["model"], expected_model);
        if expected_model == "deepseek-v4-flash" {
            assert_eq!(value["thinking"]["type"], "disabled");
        }
        if expected_model == "gpt-luna" {
            assert_eq!(value["reasoning"]["effort"], "low");
        }
        let response = serde_json::json!({
            "id": "resp_1",
            "object": "response",
            "model": expected_model,
            "output": []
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

fn config_for(mock: SocketAddr, route: &str) -> oxa_guard::config::Config {
    let text = format!(
        r#"
[server]
listen = "127.0.0.1:0"

[upstreams.magpie]
base_url = "http://{mock}"

[guards.dsh_review]
model = "deepseek-v4-flash"
reasoning = "off"

[guards.codex_review]
model = "gpt-luna"
reasoning = "low"

{route}
"#
    );
    toml::from_str(&text).unwrap()
}

#[tokio::test]
async fn dsh_guard_rewrites_request_and_restores_response_model() {
    let mock = spawn_echo_mock("deepseek-v4-flash").await;
    let config = config_for(
        mock,
        r#"
[[routes]]
name = "dsh-review"
priority = 10
match = { system_prefix = "REVIEW_POLICY" }
action = "guard"
guard = "dsh_review"
upstream = "magpie"
"#,
    );
    let app = build_router(config);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let input = serde_json::json!({
        "model": "main-model",
        "messages": [{"role": "system", "content": "REVIEW_POLICY\n..."}, {"role": "user", "content": "hi"}]
    });
    let response = reqwest::Client::new()
        .post(format!("http://{addr}/v1/chat/completions"))
        .header("content-type", "application/json")
        .body(serde_json::to_vec(&input).unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let text = response.text().await.unwrap();
    let value: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(value["model"], "main-model");
}

#[tokio::test]
async fn codex_guard_rewrites_request_and_restores_response_model() {
    let mock = spawn_echo_mock("gpt-luna").await;
    let config = config_for(
        mock,
        r#"
[[routes]]
name = "codex-review"
priority = 10
match = { model = ["codex-auto-review"] }
action = "guard"
guard = "codex_review"
upstream = "magpie"
"#,
    );
    let app = build_router(config);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let input = serde_json::json!({
        "model": "codex-auto-review",
        "reasoning": {"effort": "medium"},
        "input": []
    });
    let response = reqwest::Client::new()
        .post(format!("http://{addr}/v1/responses"))
        .header("content-type", "application/json")
        .body(serde_json::to_vec(&input).unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let text = response.text().await.unwrap();
    let value: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(value["model"], "codex-auto-review");
}
