use serde_json::{Value, json};
use thiserror::Error;

use crate::route::Face;

#[derive(Debug, Error)]
pub enum WireError {
    #[error("JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("request body must be a JSON object")]
    NotObject,
}

pub fn get_model(raw: &[u8]) -> Result<Option<String>, WireError> {
    let value: Value = serde_json::from_slice(raw)?;
    Ok(value
        .get("model")
        .and_then(Value::as_str)
        .map(str::to_owned))
}

pub fn patch_model(raw: &[u8], model: &str) -> Result<Vec<u8>, WireError> {
    let mut value: Value = serde_json::from_slice(raw)?;
    let object = value.as_object_mut().ok_or(WireError::NotObject)?;
    object.insert("model".to_string(), Value::String(model.to_string()));
    Ok(serde_json::to_vec(&value)?)
}

pub fn patch_response_model(raw: &[u8], model: &str) -> Result<Vec<u8>, WireError> {
    let mut value: Value = serde_json::from_slice(raw)?;
    if value.get("model").is_some() {
        value["model"] = Value::String(model.to_string());
    } else if value.get("response").and_then(Value::as_object).is_some() {
        value["response"]["model"] = Value::String(model.to_string());
    } else if value.get("message").and_then(Value::as_object).is_some() {
        value["message"]["model"] = Value::String(model.to_string());
    }
    Ok(serde_json::to_vec(&value)?)
}

pub fn patch_response_model_in_value(face: Face, value: &mut Value, model: &str) {
    match face {
        Face::AnthropicMessages => {
            if value.get("type").and_then(Value::as_str) == Some("message_start")
                && value.get("message").and_then(Value::as_object).is_some()
            {
                value["message"]["model"] = Value::String(model.to_string());
            } else if value.get("model").is_some() {
                value["model"] = Value::String(model.to_string());
            }
        }
        Face::OpenAiResponses => {
            if value.get("response").and_then(Value::as_object).is_some() {
                value["response"]["model"] = Value::String(model.to_string());
            } else if value.get("model").is_some() {
                value["model"] = Value::String(model.to_string());
            }
        }
        Face::OpenAiChatCompletions => {
            if value.get("model").is_some() {
                value["model"] = Value::String(model.to_string());
            }
        }
    }
}

pub fn patch_reasoning(
    raw: &[u8],
    face: Face,
    reasoning: Option<&str>,
) -> Result<Vec<u8>, WireError> {
    let Some(reasoning) = reasoning else {
        return Ok(raw.to_vec());
    };
    if reasoning == "inherit" {
        return Ok(raw.to_vec());
    }

    let mut value: Value = serde_json::from_slice(raw)?;
    let object = value.as_object_mut().ok_or(WireError::NotObject)?;
    match face {
        Face::OpenAiChatCompletions => {
            if reasoning == "off" {
                object.remove("reasoning_effort");
                object.insert("thinking".to_string(), json!({"type": "disabled"}));
            } else {
                object.insert(
                    "reasoning_effort".to_string(),
                    Value::String(reasoning.to_string()),
                );
            }
        }
        Face::OpenAiResponses => {
            let effort = if reasoning == "off" {
                "none"
            } else {
                reasoning
            };
            let reasoning_value = object
                .entry("reasoning".to_string())
                .or_insert_with(|| json!({}));
            if !reasoning_value.is_object() {
                *reasoning_value = json!({});
            }
            reasoning_value["effort"] = Value::String(effort.to_string());
        }
        Face::AnthropicMessages => {
            if reasoning == "off" {
                object.insert("thinking".to_string(), json!({"type": "disabled"}));
            } else {
                let output_config = object
                    .entry("output_config".to_string())
                    .or_insert_with(|| json!({}));
                if !output_config.is_object() {
                    *output_config = json!({});
                }
                output_config["effort"] = Value::String(reasoning.to_string());
            }
        }
    }
    Ok(serde_json::to_vec(&value)?)
}
