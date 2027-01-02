use http::{HeaderMap, Method};
use oxa_guard::config::Config;
use oxa_guard::route::{
    ConnectionKey, RequestMeta, RouteMatcher, WsHandshakePlan, WsPlanError,
    websocket_connection_key,
};

fn parse(toml_text: &str) -> Config {
    toml::from_str(toml_text).unwrap()
}

fn plan_for<'a>(
    matcher: &'a RouteMatcher,
    config: &'a Config,
    path: &'a str,
) -> Result<WsHandshakePlan, WsPlanError> {
    let headers = HeaderMap::new();
    let meta = RequestMeta {
        method: &Method::GET,
        path,
        headers: &headers,
        body: None,
    };
    matcher.plan_websocket(&config.upstreams, &meta)
}

#[test]
fn websocket_plan_defers_body_conditions_and_shares_upstream() {
    let config = parse(
        r#"
[upstreams.magpie]
base_url = "http://127.0.0.1:3425"
supports_websockets = true

[guards.codex_review]
model = "gpt-luna"

[[routes]]
name = "codex-review"
priority = 10
match = { model = ["codex-auto-review"] }
source = "openai_responses"
target = "openai_responses"
action = "guard"
guard = "codex_review"
upstream = "magpie"

[[routes]]
name = "codex-main"
priority = 20
match = { path_prefix = "/v1/responses" }
source = "openai_responses"
target = "openai_responses"
upstream = "magpie"
"#,
    );
    let matcher = RouteMatcher::new(config.routes.clone());
    let plan = plan_for(&matcher, &config, "/v1/responses").unwrap();
    assert_eq!(plan.key.upstream, "magpie");
    assert_eq!(plan.key.path, "/v1/responses");
    assert_eq!(plan.key.query, None);
    assert_eq!(plan.upstream.base_url.port(), Some(3425));
}

#[test]
fn websocket_plan_rejects_ambiguous_upstreams() {
    let config = parse(
        r#"
[upstreams.magpie]
base_url = "http://127.0.0.1:3425"
supports_websockets = true

[upstreams.other]
base_url = "http://127.0.0.1:3427"
supports_websockets = true

[[routes]]
name = "codex-review"
priority = 10
match = { model = ["codex-auto-review"] }
action = "passthrough"
upstream = "magpie"

[[routes]]
name = "codex-main"
priority = 20
match = { path_prefix = "/v1/responses" }
action = "passthrough"
upstream = "other"
"#,
    );
    let matcher = RouteMatcher::new(config.routes.clone());
    let result = plan_for(&matcher, &config, "/v1/responses");
    assert!(matches!(result, Err(WsPlanError::Ambiguous)));
}

#[test]
fn websocket_plan_rejects_cross_face_and_unknown_guard() {
    let cross = parse(
        r#"
[upstreams.magpie]
base_url = "http://127.0.0.1:3425"
supports_websockets = true

[[routes]]
name = "cross"
match = { path_prefix = "/v1/responses" }
target = "anthropic_messages"
action = "passthrough"
upstream = "magpie"
"#,
    );
    let matcher = RouteMatcher::new(cross.routes.clone());
    assert!(matches!(
        plan_for(&matcher, &cross, "/v1/responses"),
        Err(WsPlanError::CrossFace)
    ));

    let guard = parse(
        r#"
[upstreams.magpie]
base_url = "http://127.0.0.1:3425"
supports_websockets = true

[[routes]]
name = "claude-guard"
match = { path_prefix = "/v1/responses" }
action = "guard"
guard = "claude_safeguards"
upstream = "magpie"
"#,
    );
    let matcher = RouteMatcher::new(guard.routes.clone());
    assert!(matches!(
        plan_for(&matcher, &guard, "/v1/responses"),
        Err(WsPlanError::UnsupportedGuard)
    ));
}

#[test]
fn websocket_plan_stops_at_unconditional_route() {
    let config = parse(
        r#"
[upstreams.magpie]
base_url = "http://127.0.0.1:3425"
supports_websockets = true

[upstreams.other]
base_url = "http://127.0.0.1:3427"
supports_websockets = true

[[routes]]
name = "catch-all"
priority = 10
match = { path_prefix = "/" }
action = "passthrough"
upstream = "magpie"

[[routes]]
name = "unreachable-review"
priority = 20
match = { model = ["codex-auto-review"] }
action = "passthrough"
upstream = "other"
"#,
    );
    let matcher = RouteMatcher::new(config.routes.clone());
    let plan = plan_for(&matcher, &config, "/v1/responses").unwrap();
    assert_eq!(plan.key.upstream, "magpie");
    assert_eq!(plan.key.path, "/v1/responses");
}

#[test]
fn websocket_plan_rejects_missing_candidate() {
    let config = parse(
        r#"
[upstreams.magpie]
base_url = "http://127.0.0.1:3425"
supports_websockets = true

[[routes]]
name = "models"
match = { path_prefix = "/v1/models" }
action = "passthrough"
upstream = "magpie"
"#,
    );
    let matcher = RouteMatcher::new(config.routes.clone());
    assert!(matches!(
        plan_for(&matcher, &config, "/v1/responses"),
        Err(WsPlanError::NoCandidate)
    ));
}

#[test]
fn connection_key_debug_redacts_query_and_plan_hides_auth() {
    let config = parse(
        r#"
[upstreams.magpie]
base_url = "http://127.0.0.1:3425"
supports_websockets = true
api_key = "secret-api-key"
[upstreams.magpie.headers]
Authorization = "Bearer secret-header-token"

[[routes]]
name = "codex-main"
match = { path_prefix = "/v1/responses" }
rewrite_path = "/v1/responses"
action = "passthrough"
upstream = "magpie"
"#,
    );
    let route = &config.routes[0];
    let key: ConnectionKey =
        websocket_connection_key(route, "/v1/responses", Some("secret-query=1"));
    assert_eq!(key.path, "/v1/responses");
    assert_eq!(key.query.as_deref(), Some("secret-query=1"));
    assert!(!format!("{key:?}").contains("secret-query"));

    let matcher = RouteMatcher::new(config.routes.clone());
    let plan = plan_for(&matcher, &config, "/v1/responses").unwrap();
    let debug = format!("{plan:?}");
    assert!(!debug.contains("secret-api-key"));
    assert!(!debug.contains("secret-header-token"));
}
