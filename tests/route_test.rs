use http::{HeaderMap, Method};
use oxa_guard::config::{Config, RouteConfig};
use oxa_guard::route::{Face, RequestMeta, RouteMatcher, infer_face};

fn routes(toml_text: &str) -> Vec<RouteConfig> {
    let config: Config = toml::from_str(toml_text).unwrap();
    config.routes
}

#[test]
fn priority_and_path_prefix_select_first_match() {
    let routes = routes(
        r#"
[[routes]]
name = "models"
priority = 5
match = { path_prefix = "/v1/models" }
action = "passthrough"
upstream = "magpie"

[[routes]]
name = "fallback"
priority = 999
match = { path_prefix = "/" }
action = "passthrough"
upstream = "magpie"
"#,
    );
    let matcher = RouteMatcher::new(routes);
    let headers = HeaderMap::new();
    let meta = RequestMeta {
        method: &Method::GET,
        path: "/v1/models",
        headers: &headers,
        body: None,
    };
    assert_eq!(matcher.match_request(&meta).unwrap().name, "models");
}

#[test]
fn model_match_reads_body() {
    let routes = routes(
        r#"
[[routes]]
name = "codex-review"
priority = 10
match = { model = ["codex-auto-review"] }
action = "passthrough"
upstream = "magpie"

[[routes]]
name = "fallback"
priority = 999
match = { path_prefix = "/" }
action = "passthrough"
upstream = "magpie"
"#,
    );
    let matcher = RouteMatcher::new(routes);
    let headers = HeaderMap::new();
    let body = serde_json::json!({"model": "codex-auto-review"});
    let meta = RequestMeta {
        method: &Method::POST,
        path: "/v1/responses",
        headers: &headers,
        body: Some(&body),
    };
    assert_eq!(matcher.match_request(&meta).unwrap().name, "codex-review");
}

#[test]
fn system_prefix_matches_chat_messages_and_responses() {
    let routes = routes(
        r#"
[[routes]]
name = "dsh-review"
priority = 10
match = { system_prefix = "REVIEW_POLICY" }
action = "passthrough"
upstream = "magpie"

[[routes]]
name = "fallback"
priority = 999
match = { path_prefix = "/" }
action = "passthrough"
upstream = "magpie"
"#,
    );
    let matcher = RouteMatcher::new(routes);
    let headers = HeaderMap::new();

    let chat = serde_json::json!({"messages":[{"role":"system","content":"REVIEW_POLICY\n..."}]});
    let meta = RequestMeta {
        method: &Method::POST,
        path: "/v1/chat/completions",
        headers: &headers,
        body: Some(&chat),
    };
    assert_eq!(matcher.match_request(&meta).unwrap().name, "dsh-review");

    let messages = serde_json::json!({"system":"REVIEW_POLICY\n...", "messages":[]});
    let meta = RequestMeta {
        method: &Method::POST,
        path: "/v1/messages",
        headers: &headers,
        body: Some(&messages),
    };
    assert_eq!(matcher.match_request(&meta).unwrap().name, "dsh-review");

    let responses = serde_json::json!({"instructions":"REVIEW_POLICY\n...", "input":[]});
    let meta = RequestMeta {
        method: &Method::POST,
        path: "/v1/responses",
        headers: &headers,
        body: Some(&responses),
    };
    assert_eq!(matcher.match_request(&meta).unwrap().name, "dsh-review");
}

#[test]
fn header_match_is_case_insensitive_and_supports_prefix() {
    let routes = routes(
        r#"
[[routes]]
name = "codex-models"
priority = 5
match = { path_prefix = "/codex/v1/models", header = { "user-agent" = "codex*" } }
action = "passthrough"
upstream = "magpie"

[[routes]]
name = "fallback"
priority = 999
match = { path_prefix = "/" }
action = "passthrough"
upstream = "magpie"
"#,
    );
    let matcher = RouteMatcher::new(routes);
    let mut headers = HeaderMap::new();
    headers.insert("user-agent", "codex/1.0".parse().unwrap());
    let meta = RequestMeta {
        method: &Method::GET,
        path: "/codex/v1/models",
        headers: &headers,
        body: None,
    };
    assert_eq!(matcher.match_request(&meta).unwrap().name, "codex-models");
}

#[test]
fn infer_face_by_path() {
    assert_eq!(infer_face("/v1/messages"), Some(Face::AnthropicMessages));
    assert_eq!(infer_face("/v1/responses"), Some(Face::OpenAiResponses));
    assert_eq!(
        infer_face("/v1/chat/completions"),
        Some(Face::OpenAiChatCompletions)
    );
    assert_eq!(infer_face("/v1/models"), None);
}
