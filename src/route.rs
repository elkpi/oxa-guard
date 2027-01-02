use std::collections::BTreeMap;
use std::fmt;

use http::{HeaderMap, Method};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::config::{MatchConfig, RouteConfig, UpstreamConfig};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
pub enum Face {
    #[serde(rename = "anthropic_messages")]
    AnthropicMessages,
    #[serde(rename = "openai_responses")]
    OpenAiResponses,
    #[serde(rename = "openai_chat_completions")]
    OpenAiChatCompletions,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    #[default]
    Passthrough,
    Guard,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, Default)]
pub enum TargetFace {
    #[default]
    #[serde(rename = "same")]
    Same,
    #[serde(rename = "anthropic_messages")]
    AnthropicMessages,
    #[serde(rename = "openai_responses")]
    OpenAiResponses,
    #[serde(rename = "openai_chat_completions")]
    OpenAiChatCompletions,
}

impl TargetFace {
    pub fn resolve(self, source: Face) -> Face {
        match self {
            TargetFace::Same => source,
            TargetFace::AnthropicMessages => Face::AnthropicMessages,
            TargetFace::OpenAiResponses => Face::OpenAiResponses,
            TargetFace::OpenAiChatCompletions => Face::OpenAiChatCompletions,
        }
    }
}

pub struct RequestMeta<'a> {
    pub method: &'a Method,
    pub path: &'a str,
    pub headers: &'a HeaderMap,
    pub body: Option<&'a Value>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct ConnectionKey {
    pub upstream: String,
    pub path: String,
    pub query: Option<String>,
}

impl fmt::Debug for ConnectionKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConnectionKey")
            .field("upstream", &self.upstream)
            .field("path", &self.path)
            .field("query", &self.query.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

#[derive(Clone)]
pub struct WsHandshakePlan {
    pub key: ConnectionKey,
    pub upstream: UpstreamConfig,
}

impl fmt::Debug for WsHandshakePlan {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WsHandshakePlan")
            .field("key", &self.key)
            .field(
                "upstream_supports_websockets",
                &self.upstream.supports_websockets,
            )
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WsPlanError {
    NoCandidate,
    Ambiguous,
    CrossFace,
    UnsupportedGuard,
}

impl fmt::Display for WsPlanError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::NoCandidate => "no websocket route candidate",
            Self::Ambiguous => "websocket route candidates use different upstreams",
            Self::CrossFace => "websocket route requires a non-Responses face",
            Self::UnsupportedGuard => "websocket route uses an unsupported guard",
        };
        formatter.write_str(message)
    }
}

impl std::error::Error for WsPlanError {}

pub fn websocket_connection_key(
    route: &RouteConfig,
    path: &str,
    query: Option<&str>,
) -> ConnectionKey {
    ConnectionKey {
        upstream: route.upstream.clone(),
        path: route
            .rewrite_path
            .clone()
            .unwrap_or_else(|| path.to_string()),
        query: query.filter(|q| !q.is_empty()).map(str::to_string),
    }
}

pub struct RouteMatcher {
    routes: Vec<RouteConfig>,
}

impl RouteMatcher {
    pub fn new(mut routes: Vec<RouteConfig>) -> Self {
        routes.sort_by_key(|route| route.priority);
        Self { routes }
    }

    pub fn needs_body(&self) -> bool {
        self.routes.iter().any(|route| {
            !route.match_.model.is_empty()
                || !route.match_.system_prefix.is_empty()
                || route.model.is_some()
                || route.target != TargetFace::Same
                || route.action == Action::Guard
        })
    }

    pub fn match_request(&self, meta: &RequestMeta<'_>) -> Option<&RouteConfig> {
        self.routes
            .iter()
            .find(|route| route_matches(&route.match_, meta))
    }

    pub fn plan_websocket(
        &self,
        upstreams: &BTreeMap<String, UpstreamConfig>,
        meta: &RequestMeta<'_>,
    ) -> Result<WsHandshakePlan, WsPlanError> {
        let (match_path, query) = match meta.path.split_once('?') {
            Some((path, query)) => (path, Some(query)),
            None => (meta.path, None),
        };
        let static_meta = RequestMeta {
            method: meta.method,
            path: match_path,
            headers: meta.headers,
            body: None,
        };
        let source_face = infer_face(match_path);
        let mut selected: Option<(ConnectionKey, UpstreamConfig)> = None;

        for route in &self.routes {
            if !static_route_matches(&route.match_, &static_meta) {
                continue;
            }
            let target = route.target.resolve(Face::OpenAiResponses);
            if source_face != Some(Face::OpenAiResponses) || target != Face::OpenAiResponses {
                return Err(WsPlanError::CrossFace);
            }
            if let Some(guard) = route.guard.as_deref()
                && !matches!(guard, "codex_review" | "dsh_review")
            {
                return Err(WsPlanError::UnsupportedGuard);
            }
            let upstream = upstreams
                .get(&route.upstream)
                .cloned()
                .ok_or(WsPlanError::NoCandidate)?;
            let key = websocket_connection_key(route, match_path, query);
            match &selected {
                Some((existing_key, _)) if existing_key != &key => {
                    return Err(WsPlanError::Ambiguous);
                }
                Some(_) => {}
                None => selected = Some((key, upstream)),
            }
            if route.match_.model.is_empty() && route.match_.system_prefix.is_empty() {
                break;
            }
        }

        selected
            .map(|(key, upstream)| WsHandshakePlan { key, upstream })
            .ok_or(WsPlanError::NoCandidate)
    }
}

pub fn infer_face(path: &str) -> Option<Face> {
    match path {
        "/v1/messages" => Some(Face::AnthropicMessages),
        "/v1/responses" => Some(Face::OpenAiResponses),
        "/v1/chat/completions" => Some(Face::OpenAiChatCompletions),
        _ => None,
    }
}

pub fn system_text(face: Face, body: &Value) -> Option<String> {
    match face {
        Face::AnthropicMessages => body.get("system").and_then(content_text),
        Face::OpenAiChatCompletions => {
            body.get("messages")
                .and_then(Value::as_array)
                .and_then(|messages| {
                    messages
                        .iter()
                        .find(|message| {
                            message.get("role").and_then(Value::as_str) == Some("system")
                        })
                        .and_then(|message| message.get("content"))
                        .and_then(content_text)
                })
        }
        Face::OpenAiResponses => body
            .get("instructions")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| {
                body.get("input")
                    .and_then(Value::as_array)
                    .and_then(|items| {
                        items
                            .iter()
                            .find(|item| {
                                matches!(
                                    item.get("role").and_then(Value::as_str),
                                    Some("system" | "developer")
                                )
                            })
                            .and_then(|item| item.get("content"))
                            .and_then(content_text)
                    })
            }),
    }
}

fn content_text(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.clone()),
        Value::Array(blocks) => {
            let mut parts = Vec::new();
            for block in blocks {
                if block.get("type").and_then(Value::as_str) == Some("text")
                    && let Some(text) = block.get("text").and_then(Value::as_str)
                {
                    parts.push(text.to_string());
                }
            }
            if parts.is_empty() {
                None
            } else {
                Some(parts.join("\n"))
            }
        }
        _ => None,
    }
}

fn route_matches(match_: &MatchConfig, meta: &RequestMeta<'_>) -> bool {
    if !static_route_matches(match_, meta) {
        return false;
    }
    if !match_.model.is_empty() {
        let Some(body) = meta.body else {
            return false;
        };
        let Some(model) = body.get("model").and_then(Value::as_str) else {
            return false;
        };
        if !match_.model.iter().any(|candidate| candidate == model) {
            return false;
        }
    }
    if !match_.system_prefix.is_empty() {
        let Some(body) = meta.body else {
            return false;
        };
        let Some(face) = infer_face(meta.path) else {
            return false;
        };
        let Some(system) = system_text(face, body) else {
            return false;
        };
        let system = system.trim_start();
        if !match_
            .system_prefix
            .iter()
            .any(|prefix| system.starts_with(prefix.as_str()))
        {
            return false;
        }
    }
    true
}

fn static_route_matches(match_: &MatchConfig, meta: &RequestMeta<'_>) -> bool {
    if let Some(path) = &match_.path
        && meta.path != path
    {
        return false;
    }
    if let Some(prefix) = &match_.path_prefix
        && !meta.path.starts_with(prefix)
    {
        return false;
    }
    if let Some(protocol) = match_.protocol
        && infer_face(meta.path) != Some(protocol)
    {
        return false;
    }
    for (name, pattern) in &match_.header {
        let Some(value) = meta.headers.get(name).and_then(|value| value.to_str().ok()) else {
            return false;
        };
        let matched = if let Some(prefix) = pattern.strip_suffix('*') {
            value.starts_with(prefix)
        } else {
            value == pattern
        };
        if !matched {
            return false;
        }
    }
    true
}
