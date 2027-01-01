use std::collections::BTreeMap;

use http::{HeaderMap, HeaderValue};
use oxa_ir::{Block, Delta, Event, Response as IrResponse};
use serde_json::Value;
use thiserror::Error;

use crate::classifier::ToolUseInfo;
use crate::wire::WireError;

const DANGEROUS_TOOL_USE_BETA: &str = "dangerous-tool-use-2026-09-03";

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
