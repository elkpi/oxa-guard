//! Codex model catalog injection and upstream catalog fetching helpers.

use std::sync::OnceLock;

use axum::body::Body;
use http::{HeaderMap, HeaderValue, Method, StatusCode, header::CONTENT_TYPE};
use serde_json::{Map, Value, json};

use crate::config::{Config, RouteConfig};
use crate::metrics::Metrics;
use crate::proxy::{Proxy, filter_response_headers, read_limited_body};
use crate::server::error_response;

const OFFICIAL_AUTO_REVIEW_JSON: &str = include_str!("assets/codex-auto-review-messages.json");
const INVALID_CATALOG_MESSAGE: &str = "upstream model catalog invalid";
const LEGACY_CATALOG_LIMIT_BYTES: usize = 1024 * 1024;

fn default_auto_review() -> &'static Value {
    static CACHED: OnceLock<Value> = OnceLock::new();
    CACHED.get_or_init(|| {
        let value: Value = serde_json::from_str(OFFICIAL_AUTO_REVIEW_JSON)
            .expect("bundled codex-auto-review auto_review JSON must be valid");
        value
            .get("auto_review")
            .cloned()
            .expect("bundled auto_review field present")
    })
}

/// Identifies Codex model catalog GET requests handled by this gateway.
pub(crate) fn is_codex_catalog_request(
    method: &Method,
    path: &str,
    uri: &http::Uri,
    headers: &HeaderMap,
) -> bool {
    if method != Method::GET {
        return false;
    }
    let trimmed = path.trim_end_matches('/');
    if !(trimmed == "/models" || trimmed.ends_with("/models")) {
        return false;
    }
    let has_client_version = uri.query().is_some_and(|query| {
        url::form_urlencoded::parse(query.as_bytes()).any(|(key, _)| key == "client_version")
    });
    let has_codex_originator = headers
        .get("originator")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.trim().to_ascii_lowercase().starts_with("codex"));
    let has_codex_ua = headers
        .get("user-agent")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.to_ascii_lowercase().contains("codex"));
    has_codex_originator || (has_client_version && has_codex_ua)
}

fn build_review_entry(
    model: &str,
    shell_type: Option<&Value>,
    instructions_template: &str,
    config: &Config,
) -> Value {
    let mut auto_review: Map<String, Value> = default_auto_review()
        .as_object()
        .cloned()
        .expect("bundled auto_review is an object");
    if let Some(policy_template) = config.codex_catalog_policy_template.as_deref() {
        auto_review.insert("policy_template".to_string(), json!(policy_template));
    }
    if let Some(node_policy) = config.codex_catalog_node_repl_policy.as_deref() {
        auto_review.insert("node_repl_policy".to_string(), json!(node_policy));
    }

    json!({
        "slug": model,
        "display_name": model,
        "description": "Automatic approval review model",
        "base_instructions": instructions_template,
        "model_messages": {
            "instructions_template": instructions_template,
            "auto_review": Value::Object(auto_review),
        },
        "default_reasoning_level": "low",
        "supported_reasoning_levels": [
            {"effort": "low", "description": "Fast responses with lighter reasoning"},
            {"effort": "medium", "description": "Balances speed and reasoning depth for everyday tasks"}
        ],
        "shell_type": shell_type.cloned().unwrap_or_else(|| json!("shell_command")),
        "visibility": "hide",
        "supported_in_api": true,
        "priority": 43,
        "support_verbosity": false,
        "truncation_policy": {"mode": "tokens", "limit": 10000},
        "experimental_supported_tools": []
    })
}

/// Injects/configures the review model in `models` in place (no large Vec cloning).
/// Returns `(catalog, added_entry)` where `added_entry` is true only when a new model entry was appended.
pub(crate) fn inject_codex_review_model(
    mut value: Value,
    config: &Config,
) -> Result<(Value, bool), &'static str> {
    let object = value.as_object_mut().ok_or(INVALID_CATALOG_MESSAGE)?;
    let models = object
        .get_mut("models")
        .and_then(Value::as_array_mut)
        .ok_or(INVALID_CATALOG_MESSAGE)?;

    let model_name = config.codex_catalog_model.as_str();
    let already_present = models
        .iter()
        .any(|entry| entry.get("slug").and_then(Value::as_str) == Some(model_name));

    if !already_present {
        let shell_type = models
            .first()
            .and_then(|entry| entry.get("shell_type"))
            .cloned();
        let instructions_template = models
            .iter()
            .find_map(|entry| {
                let from_messages = entry
                    .get("model_messages")
                    .and_then(|m| m.get("instructions_template"))
                    .and_then(Value::as_str)
                    .filter(|text| !text.is_empty());
                let from_legacy = entry
                    .get("base_instructions")
                    .and_then(Value::as_str)
                    .filter(|text| !text.is_empty());
                from_messages.or(from_legacy)
            })
            .unwrap_or("You are Codex.")
            .to_string();

        models.push(build_review_entry(
            model_name,
            shell_type.as_ref(),
            &instructions_template,
            config,
        ));
    }

    if config.codex_catalog_reviewer_policy == "gateway" {
        for entry in models.iter_mut() {
            let is_review_entry = entry.get("slug").and_then(Value::as_str) == Some(model_name);
            if !is_review_entry && let Some(entry_obj) = entry.as_object_mut() {
                entry_obj.insert("auto_review_model_override".to_string(), json!(model_name));
            }
        }
    }

    Ok((value, !already_present))
}

fn client_version_before_0_166(query: Option<&str>) -> bool {
    let Some(query) = query else {
        return false;
    };
    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        if key == "client_version" {
            let mut parts = value.split('.');
            let major = parts.next().and_then(|p| p.parse::<u32>().ok());
            let minor = parts.next().and_then(|p| p.parse::<u32>().ok());
            return matches!((major, minor), (Some(0), Some(minor)) if minor < 166);
        }
    }
    false
}

fn trim_catalog_to_legacy_limit(value: &mut Value, model_name: &str, limit_bytes: usize) -> usize {
    let mut removed = 0_usize;
    while let Ok(bytes) = serde_json::to_vec(value) {
        if bytes.len() <= limit_bytes {
            break;
        }
        let Some(models) = value.get_mut("models").and_then(Value::as_array_mut) else {
            break;
        };
        let Some(pos) = models
            .iter()
            .rposition(|entry| entry.get("slug").and_then(Value::as_str) != Some(model_name))
        else {
            break;
        };
        models.remove(pos);
        removed += 1;
    }
    removed
}

pub(crate) async fn handle_codex_catalog(
    config: &Config,
    proxy: &Proxy,
    metrics: &Metrics,
    headers: &HeaderMap,
    query: Option<&str>,
    route: &RouteConfig,
) -> axum::response::Response {
    let upstream = match proxy.fetch_codex_catalog(route, headers, query).await {
        Ok(upstream) => upstream,
        Err(error) => {
            metrics.errors_total.inc();
            tracing::warn!(%error, route = %route.name, "upstream codex catalog request failed");
            return error_response(
                StatusCode::BAD_GATEWAY,
                "upstream model catalog request failed",
            );
        }
    };

    let status = upstream.status();
    let response_headers = upstream.headers().clone();
    if !status.is_success() {
        let headers = filter_response_headers(&response_headers);
        let mut response =
            axum::response::Response::new(Body::from_stream(upstream.bytes_stream()));
        *response.status_mut() = status;
        *response.headers_mut() = headers;
        return response;
    }

    let bytes = match read_limited_body(upstream, config.server.max_body_bytes).await {
        Ok(Some(bytes)) => bytes,
        Ok(None) => {
            metrics.errors_total.inc();
            return error_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                "upstream model catalog response too large",
            );
        }
        Err(_) => {
            metrics.errors_total.inc();
            return error_response(
                StatusCode::BAD_GATEWAY,
                "failed to read upstream model catalog",
            );
        }
    };
    let parsed: Value = match serde_json::from_slice::<Value>(&bytes) {
        Ok(value) if value.is_object() => value,
        _ => {
            metrics.errors_total.inc();
            return error_response(
                StatusCode::BAD_GATEWAY,
                "upstream model catalog is not a JSON object",
            );
        }
    };
    let (mut injected, added) = match inject_codex_review_model(parsed, config) {
        Ok(result) => result,
        Err(_) => {
            metrics.errors_total.inc();
            return error_response(StatusCode::BAD_GATEWAY, INVALID_CATALOG_MESSAGE);
        }
    };

    let mut left_out = 0_usize;
    if client_version_before_0_166(query) {
        left_out = trim_catalog_to_legacy_limit(
            &mut injected,
            config.codex_catalog_model.as_str(),
            LEGACY_CATALOG_LIMIT_BYTES,
        );
    }

    let model_count = injected
        .get("models")
        .and_then(Value::as_array)
        .map(|models| models.len())
        .unwrap_or(0);
    let encoded = match serde_json::to_vec(&injected) {
        Ok(bytes) => bytes,
        Err(_) => {
            metrics.errors_total.inc();
            return error_response(
                StatusCode::BAD_GATEWAY,
                "failed to encode model catalog response",
            );
        }
    };

    if added {
        metrics.record_codex_catalog_injection();
        tracing::info!(
            model = %config.codex_catalog_model,
            models = model_count,
            "codex catalog injected reviewer model"
        );
    } else {
        tracing::debug!(
            model = %config.codex_catalog_model,
            models = model_count,
            "codex catalog already contains reviewer model"
        );
    }

    let upstream_left_out = response_headers
        .get("x-magpie-left-out")
        .and_then(|value| value.to_str().ok())
        .and_then(|text| text.trim().parse::<usize>().ok())
        .unwrap_or(0);
    let total_left_out = upstream_left_out.saturating_add(left_out);
    if left_out > 0 {
        tracing::info!(
            model = %config.codex_catalog_model,
            removed = left_out,
            "trimmed model catalog to fit pre-0.166 client catalog size limit"
        );
    }

    let mut filtered = filter_response_headers(&response_headers);
    for name in [
        "content-length",
        "content-encoding",
        "etag",
        "transfer-encoding",
        "x-magpie-left-out",
    ] {
        filtered.remove(name);
    }
    if total_left_out > 0
        && let Ok(value) = HeaderValue::from_str(&total_left_out.to_string())
    {
        filtered.insert("x-magpie-left-out", value);
    }
    filtered.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    let mut response = axum::response::Response::new(Body::from(encoded));
    *response.status_mut() = StatusCode::OK;
    *response.headers_mut() = filtered;
    response
}
