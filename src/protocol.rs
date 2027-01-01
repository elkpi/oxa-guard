use std::fmt::Display;

use oxa_ir::{Event, Request as IrRequest, Response as IrResponse};
use oxa_sse::Frame;
use thiserror::Error;

use crate::route::Face;

#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("invalid UTF-8: {0}")]
    Utf8(#[from] std::str::Utf8Error),
    #[error("{face} protocol: {message}")]
    Protocol { face: &'static str, message: String },
    #[error("JSON: {0}")]
    Json(#[from] serde_json::Error),
}

fn protocol_error(face: Face, error: impl Display) -> ProtocolError {
    ProtocolError::Protocol {
        face: face_name(face),
        message: error.to_string(),
    }
}

pub fn face_name(face: Face) -> &'static str {
    match face {
        Face::AnthropicMessages => "anthropic_messages",
        Face::OpenAiResponses => "openai_responses",
        Face::OpenAiChatCompletions => "openai_chat_completions",
    }
}

pub fn decode_request(face: Face, raw: &[u8]) -> Result<IrRequest, ProtocolError> {
    let raw = std::str::from_utf8(raw)?;
    match face {
        Face::AnthropicMessages => oxa_anthropic::decode_request_json(raw, &Default::default())
            .map(|(request, _losses)| request)
            .map_err(|error| protocol_error(face, error)),
        Face::OpenAiResponses => oxa_responses::decode_request_json(raw, &Default::default())
            .map(|(request, _losses)| request)
            .map_err(|error| protocol_error(face, error)),
        Face::OpenAiChatCompletions => {
            oxa_chatcompletions::decode_request_json(raw, &Default::default())
                .map(|(request, _losses)| request)
                .map_err(|error| protocol_error(face, error))
        }
    }
}

pub fn encode_request(face: Face, request: &IrRequest) -> Result<Vec<u8>, ProtocolError> {
    match face {
        Face::AnthropicMessages => {
            let (json, _losses) = oxa_anthropic::encode_request_json(request, &Default::default())
                .map_err(|error| protocol_error(face, error))?;
            Ok(json.into_bytes())
        }
        Face::OpenAiResponses => {
            let (wire, _losses) = oxa_responses::encode_request(request, &Default::default())
                .map_err(|error| protocol_error(face, error))?;
            Ok(serde_json::to_vec(&wire)?)
        }
        Face::OpenAiChatCompletions => {
            let (wire, _losses) = oxa_chatcompletions::encode_request(request, &Default::default())
                .map_err(|error| protocol_error(face, error))?;
            Ok(serde_json::to_vec(&wire)?)
        }
    }
}

pub fn decode_response(face: Face, raw: &[u8]) -> Result<IrResponse, ProtocolError> {
    let raw = std::str::from_utf8(raw)?;
    match face {
        Face::AnthropicMessages => oxa_anthropic::decode_response_json(raw, &Default::default())
            .map(|(response, _losses)| response)
            .map_err(|error| protocol_error(face, error)),
        Face::OpenAiResponses => oxa_responses::decode_response_json(raw, &Default::default())
            .map(|(response, _losses)| response)
            .map_err(|error| protocol_error(face, error)),
        Face::OpenAiChatCompletions => {
            oxa_chatcompletions::decode_response_json(raw, &Default::default())
                .map(|(response, _losses)| response)
                .map_err(|error| protocol_error(face, error))
        }
    }
}

pub fn encode_response(face: Face, response: &IrResponse) -> Result<Vec<u8>, ProtocolError> {
    match face {
        Face::AnthropicMessages => {
            let (wire, _losses) = oxa_anthropic::encode_response(response, &Default::default())
                .map_err(|error| protocol_error(face, error))?;
            Ok(serde_json::to_vec(&wire)?)
        }
        Face::OpenAiResponses => {
            let (wire, _losses) = oxa_responses::encode_response(response, &Default::default())
                .map_err(|error| protocol_error(face, error))?;
            Ok(serde_json::to_vec(&wire)?)
        }
        Face::OpenAiChatCompletions => {
            let (wire, _losses) =
                oxa_chatcompletions::encode_response(response, &Default::default())
                    .map_err(|error| protocol_error(face, error))?;
            Ok(serde_json::to_vec(&wire)?)
        }
    }
}

pub enum StreamDecoder {
    Anthropic(oxa_anthropic::StreamDecoder),
    Responses(oxa_responses::StreamDecoder),
    Chat(oxa_chatcompletions::StreamDecoder),
}

impl StreamDecoder {
    pub fn new(face: Face) -> Self {
        match face {
            Face::AnthropicMessages => {
                Self::Anthropic(oxa_anthropic::StreamDecoder::new(&Default::default()))
            }
            Face::OpenAiResponses => {
                Self::Responses(oxa_responses::StreamDecoder::new(&Default::default()))
            }
            Face::OpenAiChatCompletions => {
                Self::Chat(oxa_chatcompletions::StreamDecoder::new(&Default::default()))
            }
        }
    }

    pub fn feed_json(&mut self, raw: &str) -> Result<Vec<Event>, ProtocolError> {
        match self {
            Self::Anthropic(decoder) => decoder
                .feed_json(raw)
                .map_err(|error| protocol_error(Face::AnthropicMessages, error)),
            Self::Responses(decoder) => decoder
                .feed_json(raw)
                .map_err(|error| protocol_error(Face::OpenAiResponses, error)),
            Self::Chat(decoder) => decoder
                .feed_json(raw)
                .map_err(|error| protocol_error(Face::OpenAiChatCompletions, error)),
        }
    }

    pub fn flush(&mut self) -> Result<Vec<Event>, ProtocolError> {
        match self {
            Self::Anthropic(decoder) => decoder
                .flush()
                .map_err(|error| protocol_error(Face::AnthropicMessages, error)),
            Self::Responses(decoder) => decoder
                .flush()
                .map_err(|error| protocol_error(Face::OpenAiResponses, error)),
            Self::Chat(decoder) => decoder
                .flush()
                .map_err(|error| protocol_error(Face::OpenAiChatCompletions, error)),
        }
    }
}

pub enum StreamEncoder {
    Anthropic(oxa_anthropic::StreamEncoder),
    Responses(Box<oxa_responses::StreamEncoder>),
    Chat(oxa_chatcompletions::StreamEncoder),
}

impl StreamEncoder {
    pub fn new(face: Face) -> Self {
        match face {
            Face::AnthropicMessages => {
                Self::Anthropic(oxa_anthropic::StreamEncoder::new(&Default::default()))
            }
            Face::OpenAiResponses => Self::Responses(Box::new(oxa_responses::StreamEncoder::new(
                &Default::default(),
            ))),
            Face::OpenAiChatCompletions => {
                Self::Chat(oxa_chatcompletions::StreamEncoder::new(&Default::default()))
            }
        }
    }

    pub fn apply(&mut self, event: &Event) -> Result<Vec<Frame>, ProtocolError> {
        match self {
            Self::Anthropic(encoder) => {
                let (events, _losses) = encoder
                    .apply(event)
                    .map_err(|error| protocol_error(Face::AnthropicMessages, error))?;
                events
                    .into_iter()
                    .map(|event| {
                        let name = event.kind.clone();
                        Ok(Frame::new(name, serde_json::to_vec(&event)?))
                    })
                    .collect()
            }
            Self::Responses(encoder) => {
                let (events, _losses) = encoder
                    .apply(event)
                    .map_err(|error| protocol_error(Face::OpenAiResponses, error))?;
                events
                    .into_iter()
                    .map(|event| {
                        let name = event.kind.clone();
                        Ok(Frame::new(name, serde_json::to_vec(&event)?))
                    })
                    .collect()
            }
            Self::Chat(encoder) => {
                let (chunks, _losses) = encoder
                    .apply(event)
                    .map_err(|error| protocol_error(Face::OpenAiChatCompletions, error))?;
                chunks
                    .into_iter()
                    .map(|chunk| Ok(Frame::new("", serde_json::to_vec(&chunk)?)))
                    .collect()
            }
        }
    }
}
