use std::sync::Arc;

use bytes::Bytes;
use http::{HeaderMap, Method};
use oxa_guard::config::Config;
use oxa_guard::route::{ConnectionKey, RequestMeta, RouteMatcher, WsHandshakePlan};
use oxa_guard::websocket::{
    ClientData, CreateProcessor, ResponseRewrite, WsConnectionError, is_terminal_event,
    patch_response_event,
};
use serde_json::json;

fn processor(route_extra: &str) -> CreateProcessor {
    let config: Config = toml::from_str(&format!(
        r#"
[upstreams.magpie]
base_url = "http://127.0.0.1:3425"
supports_websockets = true

[guards.codex_review]
model = "gpt-luna"
reasoning = "low"
restore_response_model = true
on_error = "fail"

[guards.dsh_review]
model = "gpt-luna"
reasoning = "off"
restore_response_model = true
on_error = "fail"

[[routes]]
name = "codex-review"
priority = 10
match = {{ model = ["codex-auto-review"] }}
source = "openai_responses"
target = "openai_responses"
action = "guard"
guard = "codex_review"
upstream = "magpie"

[[routes]]
name = "dsh-review"
priority = 20
match = {{ system_prefix = "REVIEW_POLICY" }}
source = "openai_responses"
target = "openai_responses"
action = "guard"
guard = "dsh_review"
upstream = "magpie"

[[routes]]
name = "codex-main"
priority = 30
match = {{ path_prefix = "/v1/responses" }}
source = "openai_responses"
target = "openai_responses"
{route_extra}
action = "passthrough"
upstream = "magpie"
"#,
    ))
    .unwrap();
    let matcher = Arc::new(RouteMatcher::new(config.routes.clone()));
    let headers = HeaderMap::new();
    let meta = RequestMeta {
        method: &Method::GET,
        path: "/v1/responses",
        headers: &headers,
        body: None,
    };
    let plan = matcher.plan_websocket(&config.upstreams, &meta).unwrap();
    CreateProcessor::new(
        Arc::new(config),
        matcher,
        plan,
        Method::GET,
        "/v1/responses".to_string(),
        None,
        headers,
    )
}

#[test]
fn codex_review_create_preserves_ws_envelope() {
    let processor = processor("");
    let raw = Bytes::from(
        serde_json::to_vec(&json!({
            "type": "response.create",
            "model": "codex-auto-review",
            "stream": true,
            "generate": false,
            "previous_response_id": "resp-prev",
            "reasoning": {"effort": "medium", "summary": "auto"},
            "input": [],
            "unknown_future": {"keep": 42}
        }))
        .unwrap(),
    );
    let ClientData::Create(create) = processor.process(raw).unwrap() else {
        panic!("expected response.create");
    };
    assert_eq!(create.route.name, "codex-review");
    assert_eq!(create.value["type"], "response.create");
    assert_eq!(create.value["generate"], false);
    assert_eq!(create.value["previous_response_id"], "resp-prev");
    assert_eq!(create.value["model"], "gpt-luna");
    assert_eq!(create.value["reasoning"]["effort"], "low");
    assert_eq!(create.value["reasoning"]["summary"], "auto");
    assert_eq!(create.value["unknown_future"]["keep"], 42);
    assert_eq!(
        create.response.original_model.as_deref(),
        Some("codex-auto-review")
    );
    assert!(create.response.restore);
    let parsed: serde_json::Value = serde_json::from_slice(&create.raw).unwrap();
    assert_eq!(parsed, create.value);
}

#[test]
fn no_rewrite_preserves_exact_raw_bytes() {
    let processor = processor("");
    let raw = Bytes::from_static(
        br#"{"type":"response.create","model":"gpt-6.3-astra","input":[{"type":"message"}],"store":false}"#,
    );
    let ClientData::Create(create) = processor.process(raw.clone()).unwrap() else {
        panic!("expected response.create");
    };
    assert_eq!(create.route.name, "codex-main");
    assert_eq!(create.raw, raw);
    assert!(create.response.original_model.is_none());
    assert!(!create.response.restore);
}

#[test]
fn response_model_restore_is_scoped_to_request() {
    let rewrite = ResponseRewrite {
        original_model: Some("codex-auto-review".to_string()),
        restore: true,
    };
    let created = br#"{"type":"response.created","response":{"id":"resp-1","model":"gpt-luna"}}"#;
    let patched = patch_response_event(created, &rewrite).unwrap();
    let value: serde_json::Value = serde_json::from_slice(&patched).unwrap();
    assert_eq!(value["response"]["model"], "codex-auto-review");
    assert_eq!(value["response"]["id"], "resp-1");

    let other = ResponseRewrite {
        original_model: Some("other-reviewer".to_string()),
        restore: true,
    };
    let patched: serde_json::Value =
        serde_json::from_slice(&patch_response_event(created, &other).unwrap()).unwrap();
    assert_eq!(patched["response"]["model"], "other-reviewer");

    let no_restore = ResponseRewrite {
        original_model: Some("codex-auto-review".to_string()),
        restore: false,
    };
    assert!(patch_response_event(created, &no_restore).is_none());
}

#[test]
fn unknown_server_event_is_not_rewritten() {
    let rewrite = ResponseRewrite {
        original_model: Some("codex-auto-review".to_string()),
        restore: true,
    };
    let raw = br#"{"type":"response.metadata","response":{"model":"gpt-luna"},"metadata":{}}"#;
    assert!(patch_response_event(raw, &rewrite).is_none());
    let text = br#"{"type":"response.output_text.delta","delta":"codex-auto-review","response":{"model":"gpt-luna"}}"#;
    assert!(patch_response_event(text, &rewrite).is_none());
}

#[test]
fn interrupt_is_not_model_routed() {
    let processor = processor("");
    let raw = Bytes::from_static(
        br#"{"type":"response.interrupt","response_id":"resp-1","mode":"discard_partial_items"}"#,
    );
    let ClientData::Interrupt {
        response_id,
        raw: out,
    } = processor.process(raw.clone()).unwrap()
    else {
        panic!("expected interrupt");
    };
    assert_eq!(response_id, "resp-1");
    assert_eq!(out, raw);
}

#[test]
fn unknown_client_type_is_rejected() {
    let processor = processor("");
    let error = processor
        .process(Bytes::from_static(
            br#"{"type":"bogus","model":"codex-auto-review"}"#,
        ))
        .unwrap_err();
    assert_eq!(error.status(), http::StatusCode::BAD_REQUEST);
    assert_eq!(error.code(), "invalid_request_error");
    let wrapped = error.to_wrapped_error();
    assert_eq!(wrapped["type"], "error");
    assert_eq!(wrapped["status"], 400);
    assert!(!error.to_string().contains("bogus"));
}

#[test]
fn terminal_event_set_is_exact() {
    for kind in [
        "error",
        "response.completed",
        "response.failed",
        "response.incomplete",
    ] {
        assert!(is_terminal_event(&json!({"type": kind})), "{kind}");
    }
    for kind in [
        "response.created",
        "response.in_progress",
        "response.output_text.delta",
        "response.interrupt.accepted",
        "response.interrupt.failed",
        "response.metadata",
        "unknown",
    ] {
        assert!(!is_terminal_event(&json!({"type": kind})), "{kind}");
    }
}

fn key(path: &str, query: Option<&str>) -> ConnectionKey {
    ConnectionKey {
        upstream: "magpie".to_string(),
        path: path.to_string(),
        query: query.map(str::to_string),
    }
}

fn processor_from(
    toml_text: &str,
    path: &str,
    query: Option<&str>,
    plan_key: ConnectionKey,
) -> CreateProcessor {
    let config: Config = toml::from_str(toml_text).unwrap();
    let matcher = Arc::new(RouteMatcher::new(config.routes.clone()));
    let upstream = config.upstreams["magpie"].clone();
    let plan = WsHandshakePlan {
        key: plan_key,
        upstream,
    };
    CreateProcessor::new(
        Arc::new(config),
        matcher,
        plan,
        Method::GET,
        path.to_string(),
        query.map(str::to_string),
        HeaderMap::new(),
    )
}

#[test]
fn processor_rejects_invalid_json_non_object_and_interrupt_without_id() {
    let config = r#"
[upstreams.magpie]
base_url = "http://127.0.0.1:3425"
supports_websockets = true
[[routes]]
name = "main"
match = { path_prefix = "/v1/responses" }
action = "passthrough"
upstream = "magpie"
"#;
    let processor = processor_from(config, "/v1/responses", None, key("/v1/responses", None));
    assert_eq!(processor.plan().key.path, "/v1/responses");
    let error = processor
        .process(Bytes::from_static(b"not-json"))
        .unwrap_err();
    assert_eq!(error.status(), http::StatusCode::BAD_REQUEST);
    assert_eq!(error.code(), "invalid_request_error");
    let error = processor.process(Bytes::from_static(b"[]")).unwrap_err();
    assert_eq!(error.status(), http::StatusCode::BAD_REQUEST);
    let error = processor
        .process(Bytes::from_static(br#"{"type":"response.interrupt"}"#))
        .unwrap_err();
    assert_eq!(error.code(), "invalid_request_error");
}

#[test]
fn processor_rejects_no_route_and_route_mismatch() {
    let config = r#"
[upstreams.magpie]
base_url = "http://127.0.0.1:3425"
supports_websockets = true
[[routes]]
name = "main"
match = { path = "/v1/responses" }
action = "passthrough"
upstream = "magpie"
"#;
    let no_route = processor_from(config, "/other", None, key("/other", None));
    let error = no_route
        .process(Bytes::from_static(br#"{"type":"response.create"}"#))
        .unwrap_err();
    assert_eq!(error.code(), "no_route_matched");

    let mismatch = processor_from(
        config,
        "/v1/responses",
        Some("x=1"),
        key("/v1/responses", None),
    );
    let error = mismatch
        .process(Bytes::from_static(br#"{"type":"response.create"}"#))
        .unwrap_err();
    assert_eq!(error.code(), "route_mismatch");
}

#[test]
fn processor_rejects_cross_face_missing_guard_and_unsupported_guard() {
    let cross = r#"
[upstreams.magpie]
base_url = "http://127.0.0.1:3425"
supports_websockets = true
[[routes]]
name = "cross"
match = { path_prefix = "/v1/responses" }
target = "anthropic_messages"
action = "passthrough"
upstream = "magpie"
"#;
    let error = processor_from(cross, "/v1/responses", None, key("/v1/responses", None))
        .process(Bytes::from_static(br#"{"type":"response.create"}"#))
        .unwrap_err();
    assert_eq!(error.code(), "unsupported_face");

    let missing_codex = r#"
[upstreams.magpie]
base_url = "http://127.0.0.1:3425"
supports_websockets = true
[[routes]]
name = "guard"
match = { path_prefix = "/v1/responses" }
action = "guard"
guard = "codex_review"
upstream = "magpie"
"#;
    let error = processor_from(
        missing_codex,
        "/v1/responses",
        None,
        key("/v1/responses", None),
    )
    .process(Bytes::from_static(br#"{"type":"response.create"}"#))
    .unwrap_err();
    assert_eq!(error.code(), "guard_error");

    let missing_dsh = r#"
[upstreams.magpie]
base_url = "http://127.0.0.1:3425"
supports_websockets = true
[[routes]]
name = "guard"
match = { path_prefix = "/v1/responses" }
action = "guard"
guard = "dsh_review"
upstream = "magpie"
"#;
    let error = processor_from(
        missing_dsh,
        "/v1/responses",
        None,
        key("/v1/responses", None),
    )
    .process(Bytes::from_static(br#"{"type":"response.create"}"#))
    .unwrap_err();
    assert_eq!(error.code(), "guard_error");

    let unsupported = r#"
[upstreams.magpie]
base_url = "http://127.0.0.1:3425"
supports_websockets = true
[[routes]]
name = "guard"
match = { path_prefix = "/v1/responses" }
action = "guard"
guard = "claude_safeguards"
upstream = "magpie"
"#;
    let error = processor_from(
        unsupported,
        "/v1/responses",
        None,
        key("/v1/responses", None),
    )
    .process(Bytes::from_static(br#"{"type":"response.create"}"#))
    .unwrap_err();
    assert_eq!(error.code(), "unsupported_guard");
}

#[test]
fn processor_supports_dsh_review_and_route_model_override() {
    let config = r#"
[upstreams.magpie]
base_url = "http://127.0.0.1:3425"
supports_websockets = true

[guards.dsh_review]
model = "gpt-luna"
reasoning = "off"
restore_response_model = true
on_error = "fail"

[[routes]]
name = "dsh-review"
priority = 10
match = { system_prefix = ["REVIEW_POLICY"] }
source = "openai_responses"
target = "openai_responses"
action = "guard"
guard = "dsh_review"
upstream = "magpie"

[[routes]]
name = "codex-main"
priority = 20
match = { path_prefix = "/v1/responses" }
source = "openai_responses"
target = "openai_responses"
action = "passthrough"
model = "override-model"
upstream = "magpie"
"#;
    let processor = processor_from(config, "/v1/responses", None, key("/v1/responses", None));
    let ClientData::Create(dsh) = processor
        .process(Bytes::from(
            serde_json::to_vec(&json!({
                "type": "response.create",
                "model": "gpt-6.3-astra",
                "instructions": "REVIEW_POLICY\nreview this",
                "input": []
            }))
            .unwrap(),
        ))
        .unwrap()
    else {
        panic!("expected create");
    };
    assert_eq!(dsh.route.name, "dsh-review");
    assert_eq!(dsh.value["model"], "gpt-luna");
    assert_eq!(dsh.value["reasoning"]["effort"], "none");
    assert_eq!(
        dsh.response.original_model.as_deref(),
        Some("gpt-6.3-astra")
    );
    assert!(dsh.response.restore);

    let ClientData::Create(main) = processor
        .process(Bytes::from(
            serde_json::to_vec(&json!({
                "type": "response.create",
                "model": "gpt-6.3-astra",
                "input": []
            }))
            .unwrap(),
        ))
        .unwrap()
    else {
        panic!("expected create");
    };
    assert_eq!(main.route.name, "codex-main");
    assert_eq!(main.value["model"], "override-model");
}

#[test]
fn ws_connection_error_display_variants() {
    assert!(
        WsConnectionError::Protocol("bad".to_string())
            .to_string()
            .contains("protocol error")
    );
    assert!(
        WsConnectionError::Transport("down".to_string())
            .to_string()
            .contains("transport error")
    );
    assert!(
        WsConnectionError::MessageTooLarge
            .to_string()
            .contains("too large")
    );
    assert_eq!(
        WsConnectionError::MessageTooLarge.metric_reason(),
        "protocol"
    );
    assert_eq!(
        WsConnectionError::Protocol("x".into()).metric_reason(),
        "protocol"
    );
    assert_eq!(
        WsConnectionError::Transport("x".into()).metric_reason(),
        "transport"
    );
}

#[test]
fn connection_key_normalizes_empty_query() {
    let route = toml::from_str::<Config>(
        r#"
[upstreams.u]
base_url = "http://127.0.0.1:1"
[[routes]]
name = "r"
match = { path_prefix = "/" }
upstream = "u"
"#,
    )
    .unwrap()
    .routes
    .remove(0);
    let none_key = oxa_guard::route::websocket_connection_key(&route, "/v1/responses", None);
    let empty_key = oxa_guard::route::websocket_connection_key(&route, "/v1/responses", Some(""));
    assert_eq!(none_key, empty_key);
}
