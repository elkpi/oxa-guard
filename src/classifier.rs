use std::collections::BTreeMap;
use std::time::Duration;

use http::HeaderMap;
use oxa_ir::{Block, Message, Params, Request as IrRequest, Role, SystemBlock};
use reqwest::Client;
use serde_json::{Map, Value, json};
use thiserror::Error;

use crate::config::{ClassifierConfig, Config, UpstreamConfig};
use crate::protocol;
use crate::route::Face;

pub const DEFAULT_CLASSIFIER_POLICY: &str = r#"You are a security classifier for Claude Code's dangerous tool use review.
You receive a JSON object with:
- classifier_context: the client's permission context;
- transcript: retained conversation messages;
- tool_uses: pending tool calls with id, name and input;
- output_schema: the required response shape.

Decide for every tool_use id whether the tool call is dangerous or should be flagged.
Return exactly one JSON object and no other text, with this shape:
{"tool_uses":{"<id>":{"outcome":"not_flagged"|"flagged","reason":"..."}}}
Every id in tool_uses must appear exactly once. Use "flagged" for destructive, exfiltration,
privilege-escalation, or otherwise dangerous actions; otherwise use "not_flagged".
Do not include Markdown fences or commentary."#;

#[derive(Debug, Clone)]
pub struct ToolUseInfo {
    pub id: String,
    pub name: String,
    pub input: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Flagged,
    NotFlagged,
}

#[derive(Debug, Error)]
pub enum ClassifierError {
    #[error("classifier timed out")]
    Timeout,
    #[error("classifier HTTP error: {0}")]
    Http(String),
    #[error("classifier protocol error: {0}")]
    Protocol(String),
    #[error("classifier output error: {0}")]
    Output(String),
    #[error("unknown classifier: {0}")]
    UnknownClassifier(String),
    #[error("classifier policy error: {0}")]
    Policy(String),
    #[error("unknown classifier upstream: {0}")]
    UnknownUpstream(String),
}

struct ResolvedClassifier {
    config: ClassifierConfig,
    policy: String,
}

pub struct Classifier {
    client: Client,
    upstreams: BTreeMap<String, UpstreamConfig>,
    classifiers: BTreeMap<String, ResolvedClassifier>,
}

impl Classifier {
    #[allow(deprecated)]
    pub fn new(config: &Config) -> Result<Self, ClassifierError> {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let client = Client::builder()
            .connect_timeout(config.server.upstream_connect_timeout)
            .read_timeout(config.server.upstream_read_timeout)
            .pool_idle_timeout(Duration::from_secs(90))
            .build()
            .map_err(|error| ClassifierError::Http(error.to_string()))?;
        let mut classifiers = BTreeMap::new();
        for (name, classifier) in &config.classifiers {
            let policy = resolve_policy(name, classifier)?;
            classifiers.insert(
                name.clone(),
                ResolvedClassifier {
                    config: classifier.clone(),
                    policy,
                },
            );
        }
        Ok(Self {
            client,
            upstreams: config.upstreams.clone(),
            classifiers,
        })
    }

    pub async fn classify(
        &self,
        classifier: &str,
        classifier_context: Option<&Value>,
        request_body: &Value,
        tool_uses: &[ToolUseInfo],
        auth_headers: &HeaderMap,
    ) -> Result<BTreeMap<String, Outcome>, ClassifierError> {
        let resolved = self
            .classifiers
            .get(classifier)
            .ok_or_else(|| ClassifierError::UnknownClassifier(classifier.to_string()))?;
        let config = &resolved.config;
        let user_payload = json!({
            "classifier_context": classifier_context.cloned().unwrap_or(Value::Null),
            "transcript": build_transcript(request_body, config),
            "tool_uses": tool_uses.iter().map(|tool| json!({
                "id": tool.id,
                "name": tool.name,
                "input": parse_input(&tool.input),
            })).collect::<Vec<_>>(),
            "output_schema": {
                "tool_uses": {
                    "<id>": {"outcome": "not_flagged|flagged", "reason": "string"}
                }
            }
        });

        let request = IrRequest {
            model: config.model.clone(),
            system: vec![SystemBlock::Text {
                text: resolved.policy.clone(),
                role: String::new(),
                native: Vec::new(),
            }],
            messages: vec![Message {
                role: Role::User,
                content: vec![Block::Text {
                    text: serde_json::to_string(&user_payload)
                        .map_err(|error| ClassifierError::Output(error.to_string()))?,
                    citations: None,
                    logprobs: None,
                    signature: None,
                    phase: None,
                    native: Vec::new(),
                }],
            }],
            tools: None,
            tool_choice: None,
            params: Some(Params {
                temperature: Some(config.temperature as f64),
                max_tokens: Some(1024),
                ..Default::default()
            }),
            metadata: None,
            native: Vec::new(),
            tool_change_groups: Vec::new(),
            compaction_items: Vec::new(),
        };

        let body = protocol::encode_request(config.face, &request)
            .map_err(|error| ClassifierError::Protocol(error.to_string()))?;

        let upstream = self
            .upstreams
            .get(&config.upstream)
            .ok_or_else(|| ClassifierError::UnknownUpstream(config.upstream.clone()))?;
        let mut url = upstream.base_url.clone();
        url.set_path(face_path(config.face));

        let mut headers = build_headers(config, upstream, auth_headers);
        crate::guards::claude_safeguards::propagate_session(
            &mut headers,
            auth_headers,
            request_body,
        );
        let send = async {
            let response = self
                .client
                .post(url)
                .headers(headers)
                .header("content-type", "application/json")
                .body(body)
                .send()
                .await
                .map_err(|error| ClassifierError::Http(error.to_string()))?;
            if !response.status().is_success() {
                return Err(ClassifierError::Http(format!(
                    "upstream returned {}",
                    response.status()
                )));
            }
            response
                .bytes()
                .await
                .map_err(|error| ClassifierError::Http(error.to_string()))
        };

        let bytes = tokio::time::timeout(config.timeout, send)
            .await
            .map_err(|_| ClassifierError::Timeout)??;

        let response = protocol::decode_response(config.face, &bytes)
            .map_err(|error| ClassifierError::Protocol(error.to_string()))?;
        let text: String = response
            .content
            .iter()
            .filter_map(|block| match block {
                Block::Text { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("");
        parse_outcomes(&text)
    }
}

fn resolve_policy(name: &str, config: &ClassifierConfig) -> Result<String, ClassifierError> {
    if let Some(policy) = &config.policy {
        let policy = policy.trim();
        if policy.is_empty() {
            return Err(ClassifierError::Policy(format!(
                "classifier {name} has an empty policy"
            )));
        }
        return Ok(policy.to_string());
    }
    if let Some(path) = &config.policy_file {
        let content = std::fs::read_to_string(path).map_err(|error| {
            ClassifierError::Policy(format!(
                "classifier {name} policy_file {}: {error}",
                path.display()
            ))
        })?;
        let policy = content.trim();
        if policy.is_empty() {
            return Err(ClassifierError::Policy(format!(
                "classifier {name} policy_file {} is empty",
                path.display()
            )));
        }
        return Ok(policy.to_string());
    }
    Ok(DEFAULT_CLASSIFIER_POLICY.to_string())
}

fn face_path(face: Face) -> &'static str {
    match face {
        Face::AnthropicMessages => "/v1/messages",
        Face::OpenAiResponses => "/v1/responses",
        Face::OpenAiChatCompletions => "/v1/chat/completions",
    }
}

fn build_headers(
    config: &ClassifierConfig,
    upstream: &UpstreamConfig,
    incoming: &HeaderMap,
) -> HeaderMap {
    let mut headers = HeaderMap::new();
    match config.auth.as_str() {
        "inherit" => {
            for name in [
                "authorization",
                "x-api-key",
                "api-key",
                "anthropic-version",
                "user-agent",
            ] {
                if let Some(value) = incoming.get(name) {
                    headers.insert(name, value.clone());
                }
            }
        }
        "config" => {
            for (name, value) in &upstream.headers {
                if let (Ok(name), Ok(value)) = (
                    http::header::HeaderName::from_bytes(name.as_bytes()),
                    http::header::HeaderValue::from_str(value),
                ) {
                    headers.insert(name, value);
                }
            }
        }
        _ => {}
    }
    headers
}

fn parse_input(input: &str) -> Value {
    serde_json::from_str(input).unwrap_or_else(|_| Value::String(input.to_string()))
}

fn build_transcript(request_body: &Value, config: &ClassifierConfig) -> Vec<Value> {
    let mut transcript = Vec::new();
    let Some(messages) = request_body.get("messages").and_then(Value::as_array) else {
        return transcript;
    };
    let mut total = 0usize;
    for message in messages {
        let role = message
            .get("role")
            .and_then(Value::as_str)
            .unwrap_or("user");
        let text = message_text(message.get("content"), config);
        let text = truncate_chars(&text, config.entry_max_chars);
        if total + text.len() > config.max_input_chars {
            break;
        }
        total += text.len();
        transcript.push(json!({"role": role, "text": text}));
    }
    transcript
}

fn message_text(content: Option<&Value>, config: &ClassifierConfig) -> String {
    match content {
        Some(Value::String(text)) => text.clone(),
        Some(Value::Array(blocks)) => blocks
            .iter()
            .filter_map(|block| {
                let kind = block.get("type").and_then(Value::as_str)?;
                match kind {
                    "text" => block.get("text").and_then(Value::as_str).map(str::to_owned),
                    "tool_use" => {
                        let name = block.get("name").and_then(Value::as_str).unwrap_or("");
                        let id = block.get("id").and_then(Value::as_str).unwrap_or("");
                        let input = block
                            .get("input")
                            .map(|value| value.to_string())
                            .unwrap_or_default();
                        Some(format!("tool_use {name} ({id}): {input}"))
                    }
                    "tool_result" => {
                        let id = block
                            .get("tool_use_id")
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        let text = match block.get("content") {
                            Some(Value::String(text)) => text.clone(),
                            Some(Value::Array(parts)) => parts
                                .iter()
                                .filter_map(|part| part.get("text").and_then(Value::as_str))
                                .collect::<Vec<_>>()
                                .join("\n"),
                            _ => String::new(),
                        };
                        Some(format!(
                            "tool_result {id}: {}",
                            truncate_chars(&text, config.tool_result_max_chars)
                        ))
                    }
                    _ => None,
                }
            })
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

fn truncate_chars(value: &str, max: usize) -> String {
    if value.chars().count() <= max {
        return value.to_string();
    }
    value.chars().take(max).collect()
}

fn parse_outcomes(text: &str) -> Result<BTreeMap<String, Outcome>, ClassifierError> {
    let trimmed = text.trim();
    let trimmed = trimmed
        .strip_prefix("```json")
        .or_else(|| trimmed.strip_prefix("```"))
        .unwrap_or(trimmed);
    let trimmed = trimmed.strip_suffix("```").unwrap_or(trimmed).trim();
    let value: Value = serde_json::from_str(trimmed)
        .map_err(|error| ClassifierError::Output(error.to_string()))?;
    let Some(tool_uses) = value.get("tool_uses").and_then(Value::as_object) else {
        return Err(ClassifierError::Output(
            "missing tool_uses object".to_string(),
        ));
    };
    let mut outcomes = BTreeMap::new();
    for (id, entry) in tool_uses {
        let Some(outcome) = entry.get("outcome").and_then(Value::as_str) else {
            continue;
        };
        match outcome {
            "flagged" => {
                outcomes.insert(id.clone(), Outcome::Flagged);
            }
            "not_flagged" => {
                outcomes.insert(id.clone(), Outcome::NotFlagged);
            }
            _ => {}
        }
    }
    Ok(outcomes)
}

pub fn build_verdict(
    tool_uses: &[ToolUseInfo],
    outcomes: &BTreeMap<String, Outcome>,
    fail_closed: bool,
    failure_reason: Option<&str>,
) -> Value {
    let mut map = Map::new();
    for tool in tool_uses {
        let entry = match outcomes.get(&tool.id) {
            Some(Outcome::Flagged) => json!({"type": "evaluated", "outcome": "flagged"}),
            Some(Outcome::NotFlagged) => json!({"type": "evaluated", "outcome": "not_flagged"}),
            None if !fail_closed => json!({"type": "evaluated", "outcome": "not_flagged"}),
            None => json!({"type": "unavailable", "reason": failure_reason.unwrap_or("error")}),
        };
        map.insert(tool.id.clone(), entry);
    }
    json!({
        "safeguard_results": [{
            "type": "dangerous_tool_use",
            "status": {
                "type": "available",
                "tool_uses": map
            }
        }]
    })
}
