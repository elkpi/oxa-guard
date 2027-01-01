use crate::config::CodexReviewConfig;
use crate::guards::{GuardError, RequestRewrite, rewrite_model_and_reasoning};
use crate::route::Face;

pub fn rewrite(
    config: &CodexReviewConfig,
    face: Face,
    raw: &[u8],
) -> Result<RequestRewrite, GuardError> {
    rewrite_model_and_reasoning(
        &config.model,
        config.reasoning.as_deref(),
        config.restore_response_model,
        face,
        raw,
    )
}
