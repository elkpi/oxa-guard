use std::collections::BTreeMap;

use http::{HeaderMap, HeaderValue};
use oxa_ir::{Block, Delta, Event, Response as IrResponse};
use serde_json::Value;
use thiserror::Error;

use crate::classifier::ToolUseInfo;
use crate::wire::WireError;

const DANGEROUS_TOOL_USE_BETA: &str = "dangerous-tool-use-2026-09-03";
const MAGPIE_SESSION_HEADER: &str = "x-magpie-session";
const CLAUDE_SESSION_HEADER: &str = "x-claude-code-session-id";
const SESSION_HEADERS: &[&str] = &[
    "x-opencode-session",
    "x-session-affinity",
    "x-session-id",
    "session_id",
    "session-id",
    "x-claude-code-session-id",
    "x-conversation-id",
    "x-deepseek-harness-session-id",
    "agent-session-id",
    "x-mavis-session-id",
    "x-grok-session-id",
    "x-magpie-claude-session",
];

fn session_header_names() -> impl Iterator<Item = &'static str> {
    std::iter::once(MAGPIE_SESSION_HEADER).chain(SESSION_HEADERS.iter().copied())
}

/// Copies the source request's session headers onto the classifier request,
/// falling back to Claude Code's `metadata.user_id` session when no session
/// header is present.
pub fn propagate_session(headers: &mut HeaderMap, incoming: &HeaderMap, request_body: &Value) {
    for name in session_header_names() {
        if headers.contains_key(name) {
            continue;
        }
        let Some(value) = incoming.get(name) else {
            continue;
        };
        let Some(session) = value.to_str().ok().and_then(valid_session_id) else {
            continue;
        };
        if let Ok(value) = HeaderValue::from_str(&session) {
            headers.insert(name, value);
        }
    }
    if session_header_names().any(|name| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
            .is_some_and(|value| !value.is_empty())
    }) {
        return;
    }
    let Some(session) = session_from_metadata(request_body) else {
        return;
    };
    if let Ok(value) = HeaderValue::from_str(&session) {
        headers.insert(CLAUDE_SESSION_HEADER, value);
    }
}

/// Returns the request's canonical session id, preferring the same session
/// headers as [`propagate_session`] and falling back to Claude Code's
/// `metadata.user_id` session.
pub fn extract_session_id(headers: &HeaderMap, request_body: Option<&Value>) -> Option<String> {
    for name in session_header_names() {
        if let Some(session) = headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .and_then(valid_session_id)
        {
            return Some(session);
        }
    }
    request_body.and_then(session_from_metadata)
}

fn session_from_metadata(body: &Value) -> Option<String> {
    let user_id = body.pointer("/metadata/user_id")?.as_str()?;
    let session = metadata_user_id_session(user_id)?;
    valid_session_id(&session)
}

fn metadata_user_id_session(user_id: &str) -> Option<String> {
    let user_id = user_id.trim();
    if user_id.starts_with('{') {
        let value: Value = serde_json::from_str(user_id).ok()?;
        return value
            .get("session_id")
            .and_then(Value::as_str)
            .map(str::to_owned);
    }
    if !user_id.starts_with("user_") {
        return None;
    }
    let index = user_id.rfind("_session_")?;
    if !user_id[..index].contains("_account_") {
        return None;
    }
    Some(user_id[index + "_session_".len()..].to_owned())
}

fn valid_session_id(value: &str) -> Option<String> {
    let value = value.trim();
    if value.is_empty()
        || value.len() > 128
        || value.bytes().any(|byte| byte.is_ascii_control())
        || HeaderValue::from_str(value).is_err()
    {
        return None;
    }
    Some(value.to_string())
}

#[derive(Debug, Clone, Default)]
pub struct SafeguardsInfo {
    pub classifier_context: Option<Value>,
}

#[derive(Debug, Error)]
pub enum ClaudeGuardError {
    #[error("safeguards JSON error: {0}")]
    Wire(#[from] WireError),
    #[error("safeguards JSON error: {0}")]
    Json(#[from] serde_json::Error),
}

pub fn extract_safeguards(raw: &[u8]) -> Result<Option<SafeguardsInfo>, ClaudeGuardError> {
    let value: Value = serde_json::from_slice(raw)?;
    let Some(safeguards) = value.get("safeguards").and_then(Value::as_array) else {
        return Ok(None);
    };
    let Some(item) = safeguards
        .iter()
        .find(|item| item.get("type").and_then(Value::as_str) == Some("dangerous_tool_use"))
    else {
        return Ok(None);
    };
    Ok(Some(SafeguardsInfo {
        classifier_context: item.get("classifier_context").cloned(),
    }))
}

pub fn strip_safeguards(raw: &[u8]) -> Result<Vec<u8>, ClaudeGuardError> {
    let mut value: Value = serde_json::from_slice(raw)?;
    let Some(object) = value.as_object_mut() else {
        return Ok(raw.to_vec());
    };
    if object.remove("safeguards").is_none() {
        return Ok(raw.to_vec());
    }
    Ok(serde_json::to_vec(&value)?)
}

pub fn strip_beta_header(headers: &mut HeaderMap) {
    let values: Vec<String> = headers
        .get_all("anthropic-beta")
        .iter()
        .filter_map(|value| value.to_str().ok())
        .map(str::to_owned)
        .collect();
    if values.is_empty() {
        return;
    }
    let kept: Vec<String> = values
        .iter()
        .flat_map(|value| value.split(','))
        .map(str::trim)
        .filter(|token| !token.is_empty() && *token != DANGEROUS_TOOL_USE_BETA)
        .map(str::to_owned)
        .collect();
    headers.remove("anthropic-beta");
    if !kept.is_empty()
        && let Ok(value) = HeaderValue::from_str(&kept.join(","))
    {
        headers.insert("anthropic-beta", value);
    }
}

pub fn collect_tool_uses_from_response(response: &IrResponse) -> Vec<ToolUseInfo> {
    response
        .content
        .iter()
        .filter_map(|block| match block {
            Block::ToolUse {
                id, name, input, ..
            } => Some(ToolUseInfo {
                id: id.clone(),
                name: name.clone(),
                input: input.clone(),
            }),
            _ => None,
        })
        .collect()
}

#[derive(Default)]
pub struct ToolUseCollector {
    entries: BTreeMap<i64, ToolUseInfo>,
}

impl ToolUseCollector {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn feed(&mut self, event: &Event) {
        match event {
            Event::ContentBlockStart {
                index,
                block: Block::ToolUse {
                    id, name, input, ..
                },
            } => {
                self.entries.insert(
                    *index,
                    ToolUseInfo {
                        id: id.clone(),
                        name: name.clone(),
                        input: input.clone(),
                    },
                );
            }
            Event::ContentBlockDelta {
                index,
                delta: Delta::InputJsonDelta { partial_json },
            } => {
                if let Some(entry) = self.entries.get_mut(index) {
                    if entry.input == "{}" || entry.input.is_empty() {
                        entry.input.clear();
                    }
                    entry.input.push_str(partial_json);
                }
            }
            _ => {}
        }
    }

    pub fn finish(self) -> Vec<ToolUseInfo> {
        self.entries.into_values().collect()
    }
}

pub fn inject_non_stream(raw: &[u8], verdict: &Value) -> Result<Vec<u8>, ClaudeGuardError> {
    let mut value: Value = serde_json::from_slice(raw)?;
    let Some(object) = value.as_object_mut() else {
        return Err(WireError::NotObject.into());
    };
    if let Some(results) = verdict.get("safeguard_results") {
        object.insert("safeguard_results".to_string(), results.clone());
    }
    Ok(serde_json::to_vec(&value)?)
}

pub fn inject_stream_delta(raw: &[u8], verdict: &Value) -> Result<Vec<u8>, ClaudeGuardError> {
    let mut value: Value = serde_json::from_slice(raw)?;
    let Some(object) = value.as_object_mut() else {
        return Err(WireError::NotObject.into());
    };
    let delta = object
        .entry("delta".to_string())
        .or_insert_with(|| Value::Object(Default::default()));
    if !delta.is_object() {
        *delta = Value::Object(Default::default());
    }
    if let Some(results) = verdict.get("safeguard_results") {
        delta["safeguard_results"] = results.clone();
    }
    Ok(serde_json::to_vec(&value)?)
}

pub fn has_safeguard_results(raw: &[u8]) -> bool {
    serde_json::from_slice::<Value>(raw)
        .ok()
        .and_then(|value| value.get("safeguard_results").cloned())
        .is_some()
}

pub fn delta_has_safeguard_results(raw: &[u8]) -> bool {
    serde_json::from_slice::<Value>(raw)
        .ok()
        .and_then(|value| value.pointer("/delta/safeguard_results").cloned())
        .is_some()
}
