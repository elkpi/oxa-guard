use thiserror::Error;

use crate::config::RouteConfig;
use crate::protocol::{self, ProtocolError};
use crate::route::{Face, TargetFace};
use crate::wire::{self, WireError};

#[derive(Debug, Error)]
pub enum PipelineError {
    #[error("protocol conversion failed: {0}")]
    Protocol(#[from] ProtocolError),
    #[error("JSON patch failed: {0}")]
    Wire(#[from] WireError),
}

pub struct RoutePlan<'a> {
    pub route: &'a RouteConfig,
    pub source: Face,
    pub target: Face,
}

impl<'a> RoutePlan<'a> {
    pub fn new(route: &'a RouteConfig, source: Face) -> Self {
        let target = route.target.resolve(source);
        Self {
            route,
            source,
            target,
        }
    }

    pub fn needs_request_transform(&self) -> bool {
        self.source != self.target || self.route.model.is_some()
    }
}

pub fn transform_request(plan: &RoutePlan<'_>, raw: &[u8]) -> Result<Vec<u8>, PipelineError> {
    if plan.source == plan.target {
        if let Some(model) = &plan.route.model {
            return Ok(wire::patch_model(raw, model)?);
        }
        return Ok(raw.to_vec());
    }

    let mut request = protocol::decode_request(plan.source, raw)?;
    if let Some(model) = &plan.route.model {
        request.model = model.clone();
    }
    Ok(protocol::encode_request(plan.target, &request)?)
}

pub fn transform_response(plan: &RoutePlan<'_>, raw: &[u8]) -> Result<Vec<u8>, PipelineError> {
    if plan.source == plan.target {
        return Ok(raw.to_vec());
    }
    let response = protocol::decode_response(plan.target, raw)?;
    Ok(protocol::encode_response(plan.source, &response)?)
}

pub fn is_same_face(target: TargetFace, source: Face) -> bool {
    target.resolve(source) == source
}
