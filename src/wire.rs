use serde_json::Value;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum WireError {
    #[error("JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("request body must be a JSON object")]
    NotObject,
}

pub fn patch_model(raw: &[u8], model: &str) -> Result<Vec<u8>, WireError> {
    let mut value: Value = serde_json::from_slice(raw)?;
    let object = value.as_object_mut().ok_or(WireError::NotObject)?;
    object.insert("model".to_string(), Value::String(model.to_string()));
    Ok(serde_json::to_vec(&value)?)
}
