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

#[derive(Debug)]
pub enum ReviewGuardError {
    MissingConfig(&'static str),
    Rewrite { on_error: String, error: GuardError },
}

impl ReviewGuardError {
    pub fn is_passthrough(&self) -> bool {
        matches!(
            self,
            Self::Rewrite { on_error, .. } if on_error == "passthrough"
        )
    }

    /// Stable error code used in Responses WS wrapped errors.
    pub fn code(&self) -> &'static str {
        match self {
            Self::MissingConfig(_) => "guard_error",
            Self::Rewrite { .. } => "guard_failed",
        }
    }
}

impl std::fmt::Display for ReviewGuardError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MissingConfig(message) => f.write_str(message),
            Self::Rewrite { error, .. } => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for ReviewGuardError {}

/// Shared request-side rewrite for the review guards (`codex_review` / `dsh_review`).
/// Returns `Ok(None)` for non-review guard names so callers handle other guards themselves.
pub fn rewrite_review_request(
    guards: &crate::config::GuardsConfig,
    guard: &str,
    face: Face,
    raw: &[u8],
) -> Result<Option<RequestRewrite>, ReviewGuardError> {
    match guard {
        "codex_review" => {
            let config = guards
                .codex_review
                .as_ref()
                .ok_or(ReviewGuardError::MissingConfig(
                    "missing codex_review config",
                ))?;
            codex_review::rewrite(config, face, raw)
                .map(Some)
                .map_err(|error| ReviewGuardError::Rewrite {
                    on_error: config.on_error.clone(),
                    error,
                })
        }
        "dsh_review" => {
            let config = guards
                .dsh_review
                .as_ref()
                .ok_or(ReviewGuardError::MissingConfig("missing dsh_review config"))?;
            dsh_review::rewrite(config, face, raw)
                .map(Some)
                .map_err(|error| ReviewGuardError::Rewrite {
                    on_error: config.on_error.clone(),
                    error,
                })
        }
        _ => Ok(None),
    }
}
