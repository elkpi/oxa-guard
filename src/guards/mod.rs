pub mod claude_safeguards;
pub mod codex_review;
pub mod dsh_review;

use thiserror::Error;

use crate::route::Face;
use crate::wire::{self, WireError};

#[derive(Debug, Error)]
pub enum GuardError {
    #[error("guard JSON rewrite failed: {0}")]
    Wire(#[from] WireError),
    #[error("missing guard configuration: {0}")]
    MissingConfig(String),
}

pub struct RequestRewrite {
    pub body: Vec<u8>,
    pub original_model: Option<String>,
    pub restore_response_model: bool,
}

pub fn rewrite_model_and_reasoning(
    model: &str,
    reasoning: Option<&str>,
    restore_response_model: bool,
    face: Face,
    raw: &[u8],
) -> Result<RequestRewrite, GuardError> {
    let original_model = wire::get_model(raw)?;
    let body = wire::patch_model(raw, model)?;
    let body = wire::patch_reasoning(&body, face, reasoning)?;
    Ok(RequestRewrite {
        body,
        original_model,
        restore_response_model,
    })
}
