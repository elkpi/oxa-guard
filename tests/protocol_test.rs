use oxa_guard::config::{Config, RouteConfig};
use oxa_guard::pipeline::{RoutePlan, transform_request, transform_response};
use oxa_guard::protocol::{decode_request, decode_response, encode_request, encode_response};
use oxa_guard::route::Face;
use oxa_guard::wire;
use serde_json::Value;

fn route() -> RouteConfig {
    let config: Config = toml::from_str(
        r#"
[upstreams.magpie]
base_url = "http://127.0.0.1:3425"

[[routes]]
name = "convert"
match = { path = "/v1/messages" }
action = "passthrough"
upstream = "magpie"
target = "openai_chat_completions"
model = "gpt-x"
"#,
    )
    .unwrap();
    config.routes.into_iter().next().unwrap()
}

#[test]
fn anthropic_request_decodes_and_encodes_as_chat_request() {
    let input = br#"{"model":"claude-sonnet-4-5","max_tokens":1024,"messages":[{"role":"user","content":"Hello"}]}"#;
    let ir = decode_request(Face::AnthropicMessages, input).unwrap();
    assert_eq!(ir.model, "claude-sonnet-4-5");

    let encoded = encode_request(Face::OpenAiChatCompletions, &ir).unwrap();
    let value: Value = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(value["model"], "claude-sonnet-4-5");
    assert_eq!(value["messages"][0]["content"], "Hello");
}

#[test]
fn chat_response_decodes_and_encodes_as_anthropic_response() {
    let input = serde_json::json!({
        "id": "chatcmpl-abc123",
        "object": "chat.completion",
        "created": 1720000000,
        "model": "gpt-4o-mini-2024-07-18",
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": "Hello there."},
            "finish_reason": "stop"
        }],
        "usage": {"prompt_tokens": 9, "completion_tokens": 3, "total_tokens": 12}
    });
    let raw = serde_json::to_vec(&input).unwrap();
    let ir = decode_response(Face::OpenAiChatCompletions, &raw).unwrap();
    let encoded = encode_response(Face::AnthropicMessages, &ir).unwrap();
    let value: Value = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(value["type"], "message");
    assert_eq!(value["content"][0]["text"], "Hello there.");
}

#[test]
fn pipeline_transforms_request_and_response_and_overrides_model() {
    let route = route();
    let plan = RoutePlan::new(&route, Face::AnthropicMessages);

    let input = br#"{"model":"claude-sonnet-4-5","max_tokens":1024,"messages":[{"role":"user","content":"Hello"}]}"#;
    let request = transform_request(&plan, input).unwrap();
    let value: Value = serde_json::from_slice(&request).unwrap();
    assert_eq!(value["model"], "gpt-x");
    assert_eq!(value["messages"][0]["content"], "Hello");

    let chat_response = serde_json::json!({
        "id": "chatcmpl-abc123",
        "object": "chat.completion",
        "created": 1720000000,
        "model": "gpt-x",
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": "Hello there."},
            "finish_reason": "stop"
        }],
        "usage": {"prompt_tokens": 9, "completion_tokens": 3, "total_tokens": 12}
    });
    let raw = serde_json::to_vec(&chat_response).unwrap();
    let response = transform_response(&plan, &raw).unwrap();
    let value: Value = serde_json::from_slice(&response).unwrap();
    assert_eq!(value["type"], "message");
    assert_eq!(value["content"][0]["text"], "Hello there.");
}

#[test]
fn wire_patch_preserves_unknown_fields_and_number_text() {
    let input = br#"{"model":"a","x":1.2300,"unknown":{"keep":true}}"#;
    let output = wire::patch_model(input, "b").unwrap();
    let text = String::from_utf8(output).unwrap();
    assert!(text.contains("\"model\":\"b\""));
    assert!(text.contains("\"unknown\":{\"keep\":true}"));
    assert!(text.contains("1.2300"));
}
