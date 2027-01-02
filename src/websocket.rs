use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use http::{HeaderMap, Method, StatusCode};
use serde_json::Value;

use crate::config::{Config, RouteConfig};
use crate::guards;
use crate::metrics::Metrics;
use crate::pipeline::{self, RoutePlan};
use crate::route::{
    Action, Face, RequestMeta, RouteMatcher, WsHandshakePlan, websocket_connection_key,
};

const RESPONSE_MODEL_EVENTS: [&str; 5] = [
    "response.created",
    "response.in_progress",
    "response.completed",
    "response.failed",
    "response.incomplete",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResponseRewrite {
    pub original_model: Option<String>,
    pub restore: bool,
}

#[derive(Debug, Clone)]
pub struct PreparedCreate {
    pub route: RouteConfig,
    pub value: Value,
    pub raw: Bytes,
    pub response: ResponseRewrite,
}

#[derive(Debug, Clone)]
pub enum ClientData {
    Create(Box<PreparedCreate>),
    Interrupt { response_id: String, raw: Bytes },
}

pub struct CreateProcessor {
    config: Arc<Config>,
    matcher: Arc<RouteMatcher>,
    plan: WsHandshakePlan,
    method: Method,
    path: String,
    query: Option<String>,
    headers: HeaderMap,
}

impl CreateProcessor {
    pub fn new(
        config: Arc<Config>,
        matcher: Arc<RouteMatcher>,
        plan: WsHandshakePlan,
        method: Method,
        path: String,
        query: Option<String>,
        headers: HeaderMap,
    ) -> Self {
        Self {
            config,
            matcher,
            plan,
            method,
            path,
            query,
            headers,
        }
    }

    pub fn plan(&self) -> &WsHandshakePlan {
        &self.plan
    }

    pub fn path(&self) -> &str {
        &self.path
    }

    pub fn query(&self) -> Option<&str> {
        self.query.as_deref()
    }

    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    pub(crate) fn config(&self) -> &Config {
        &self.config
    }

    pub fn process(&self, raw: Bytes) -> Result<ClientData, WsRequestError> {
        let original_value: Value = serde_json::from_slice(&raw).map_err(|_| {
            WsRequestError::new(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "request message is not valid JSON",
            )
        })?;
        let Some(object) = original_value.as_object() else {
            return Err(WsRequestError::new(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "request message must be a JSON object",
            ));
        };
        let message_type = object.get("type").and_then(Value::as_str);
        if message_type == Some("response.interrupt") {
            let Some(response_id) = object.get("response_id").and_then(Value::as_str) else {
                return Err(WsRequestError::new(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    "response.interrupt requires response_id",
                ));
            };
            return Ok(ClientData::Interrupt {
                response_id: response_id.to_string(),
                raw,
            });
        }
        if message_type != Some("response.create") {
            return Err(WsRequestError::new(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "unsupported websocket message type",
            ));
        }

        let meta = RequestMeta {
            method: &self.method,
            path: &self.path,
            headers: &self.headers,
            body: Some(&original_value),
        };
        let Some(route) = self.matcher.match_request(&meta).cloned() else {
            return Err(WsRequestError::new(
                StatusCode::NOT_FOUND,
                "no_route_matched",
                "no route matched websocket request",
            ));
        };
        let actual_key = websocket_connection_key(&route, &self.path, self.query.as_deref());
        if actual_key != self.plan.key {
            return Err(WsRequestError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "route_mismatch",
                "matched route differs from websocket handshake upstream",
            ));
        }
        let target = route.target.resolve(Face::OpenAiResponses);
        if target != Face::OpenAiResponses {
            return Err(WsRequestError::new(
                StatusCode::BAD_GATEWAY,
                "unsupported_face",
                "websocket route requires a non-Responses face",
            ));
        }

        let mut response = ResponseRewrite {
            original_model: None,
            restore: false,
        };
        let mut outbound = raw;
        let mut rewritten = false;
        if route.action == Action::Guard {
            let Some(guard_name) = route.guard.as_deref() else {
                return Err(WsRequestError::new(
                    StatusCode::BAD_GATEWAY,
                    "guard_error",
                    "guard route missing guard name",
                ));
            };
            match guards::rewrite_review_request(
                &self.config.guards,
                guard_name,
                Face::OpenAiResponses,
                &outbound,
            ) {
                Ok(Some(rewrite)) => {
                    let original_model = rewrite.original_model;
                    response = ResponseRewrite {
                        restore: rewrite.restore_response_model && original_model.is_some(),
                        original_model,
                    };
                    outbound = Bytes::from(rewrite.body);
                    rewritten = true;
                }
                Ok(None) => {
                    return Err(WsRequestError::new(
                        StatusCode::BAD_GATEWAY,
                        "unsupported_guard",
                        "websocket route uses an unsupported guard",
                    ));
                }
                Err(error) if error.is_passthrough() => {
                    tracing::warn!(%error, route = %route.name, guard = guard_name, "review rewrite failed; passing through");
                }
                Err(error) => {
                    return Err(WsRequestError::new(
                        StatusCode::BAD_GATEWAY,
                        error.code(),
                        error.to_string(),
                    ));
                }
            }
        }

        let plan = RoutePlan::new(&route, Face::OpenAiResponses);
        if plan.needs_request_transform() {
            let transformed = pipeline::transform_request(&plan, &outbound).map_err(|error| {
                WsRequestError::new(
                    StatusCode::BAD_GATEWAY,
                    "transform_failed",
                    error.to_string(),
                )
            })?;
            outbound = Bytes::from(transformed);
            rewritten = true;
        }
        let value: Value = if rewritten {
            serde_json::from_slice(&outbound).map_err(|_| {
                WsRequestError::new(
                    StatusCode::BAD_GATEWAY,
                    "transform_failed",
                    "rewritten request message is not valid JSON",
                )
            })?
        } else {
            original_value
        };
        Ok(ClientData::Create(Box::new(PreparedCreate {
            route,
            value,
            raw: outbound,
            response,
        })))
    }
}

#[derive(Debug, Clone)]
pub struct WsRequestError {
    status: StatusCode,
    code: String,
    message: String,
}

impl WsRequestError {
    pub fn new(status: StatusCode, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            status,
            code: code.into(),
            message: message.into(),
        }
    }

    pub fn status(&self) -> StatusCode {
        self.status
    }

    pub fn code(&self) -> &str {
        &self.code
    }

    pub fn to_wrapped_error(&self) -> Value {
        serde_json::json!({
            "type": "error",
            "status": self.status.as_u16(),
            "error": {
                "code": self.code,
                "message": self.message,
            }
        })
    }
}

impl fmt::Display for WsRequestError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.status, self.message)
    }
}

impl std::error::Error for WsRequestError {}

pub fn patch_response_event(raw: &[u8], rewrite: &ResponseRewrite) -> Option<Bytes> {
    if !rewrite.restore {
        return None;
    }
    let model = rewrite.original_model.as_deref()?;
    let mut value: Value = serde_json::from_slice(raw).ok()?;
    let event_type = value.get("type").and_then(Value::as_str)?;
    if !RESPONSE_MODEL_EVENTS.contains(&event_type) {
        return None;
    }
    let response = value.get_mut("response")?.as_object_mut()?;
    response.insert("model".to_string(), Value::String(model.to_string()));
    serde_json::to_vec(&value).ok().map(Bytes::from)
}

pub fn is_terminal_event(value: &Value) -> bool {
    matches!(
        value.get("type").and_then(Value::as_str),
        Some("error" | "response.completed" | "response.failed" | "response.incomplete")
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WsConnectionError {
    Protocol(String),
    Transport(String),
    MessageTooLarge,
}

impl WsConnectionError {
    pub fn metric_reason(&self) -> &'static str {
        match self {
            Self::Protocol(_) | Self::MessageTooLarge => "protocol",
            Self::Transport(_) => "transport",
        }
    }
}

impl fmt::Display for WsConnectionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Protocol(message) => write!(formatter, "websocket protocol error: {message}"),
            Self::Transport(message) => write!(formatter, "websocket transport error: {message}"),
            Self::MessageTooLarge => formatter.write_str("websocket message too large"),
        }
    }
}

impl std::error::Error for WsConnectionError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WsClose {
    pub code: u16,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WsMessage {
    Text(Bytes),
    Binary(Bytes),
    Ping(Bytes),
    Pong(Bytes),
    Close(Option<WsClose>),
}

pub trait WsPeer: Send {
    fn recv(
        &mut self,
    ) -> impl std::future::Future<Output = Result<Option<WsMessage>, WsConnectionError>> + Send;

    fn send(
        &mut self,
        message: WsMessage,
    ) -> impl std::future::Future<Output = Result<(), WsConnectionError>> + Send;
}

pub struct AxumPeer {
    socket: axum::extract::ws::WebSocket,
}

impl AxumPeer {
    pub fn new(socket: axum::extract::ws::WebSocket) -> Self {
        Self { socket }
    }
}

impl WsPeer for AxumPeer {
    async fn recv(&mut self) -> Result<Option<WsMessage>, WsConnectionError> {
        match self.socket.recv().await {
            None => Ok(None),
            Some(Ok(message)) => Ok(Some(axum_message_to_ws(message))),
            Some(Err(error)) => {
                if is_axum_normal_reset(&error) {
                    return Ok(None);
                }
                if is_axum_message_too_large(&error) {
                    let _ = self
                        .socket
                        .send(axum::extract::ws::Message::Close(Some(
                            axum::extract::ws::CloseFrame {
                                code: 1009,
                                reason: "message too large".into(),
                            },
                        )))
                        .await;
                    return Err(WsConnectionError::MessageTooLarge);
                }
                Err(WsConnectionError::Transport(error.to_string()))
            }
        }
    }

    async fn send(&mut self, message: WsMessage) -> Result<(), WsConnectionError> {
        let message = match message {
            WsMessage::Text(bytes) => {
                let text = String::from_utf8(bytes.to_vec()).map_err(|_| {
                    WsConnectionError::Protocol("invalid UTF-8 websocket text".to_string())
                })?;
                axum::extract::ws::Message::Text(text.into())
            }
            WsMessage::Binary(bytes) => axum::extract::ws::Message::Binary(bytes),
            WsMessage::Ping(bytes) => axum::extract::ws::Message::Ping(bytes),
            WsMessage::Pong(bytes) => axum::extract::ws::Message::Pong(bytes),
            WsMessage::Close(close) => axum::extract::ws::Message::Close(close.map(|close| {
                axum::extract::ws::CloseFrame {
                    code: close.code,
                    reason: close.reason.into(),
                }
            })),
        };
        self.socket
            .send(message)
            .await
            .map_err(|error| WsConnectionError::Transport(error.to_string()))
    }
}

fn axum_message_to_ws(message: axum::extract::ws::Message) -> WsMessage {
    match message {
        axum::extract::ws::Message::Text(text) => {
            WsMessage::Text(Bytes::copy_from_slice(text.as_str().as_bytes()))
        }
        axum::extract::ws::Message::Binary(bytes) => WsMessage::Binary(bytes),
        axum::extract::ws::Message::Ping(bytes) => WsMessage::Ping(bytes),
        axum::extract::ws::Message::Pong(bytes) => WsMessage::Pong(bytes),
        axum::extract::ws::Message::Close(Some(frame)) => WsMessage::Close(Some(WsClose {
            code: frame.code,
            reason: frame.reason.as_str().to_string(),
        })),
        axum::extract::ws::Message::Close(None) => WsMessage::Close(None),
    }
}

fn axum_source_ws_error(error: &axum::Error) -> Option<&tokio_tungstenite::tungstenite::Error> {
    use std::error::Error as _;

    error
        .source()
        .and_then(|source| source.downcast_ref::<tokio_tungstenite::tungstenite::Error>())
}

fn is_axum_message_too_large(error: &axum::Error) -> bool {
    axum_source_ws_error(error)
        .is_some_and(|error| matches!(error, tokio_tungstenite::tungstenite::Error::Capacity(_)))
}

fn is_axum_normal_reset(error: &axum::Error) -> bool {
    axum_source_ws_error(error).is_some_and(|error| {
        matches!(
            error,
            tokio_tungstenite::tungstenite::Error::Protocol(
                tokio_tungstenite::tungstenite::error::ProtocolError::ResetWithoutClosingHandshake
            )
        )
    })
}

pub(crate) fn logical_outcome_for_terminal(value: &Value) -> &'static str {
    match value.get("type").and_then(Value::as_str) {
        Some("response.completed") => "completed",
        Some("response.incomplete")
            if value
                .get("response")
                .and_then(|r| r.get("incomplete_details"))
                .and_then(|d| d.get("reason"))
                .and_then(Value::as_str)
                == Some("interrupted") =>
        {
            "completed"
        }
        _ => "failed",
    }
}

pub struct LogicalRequestGuard {
    metrics: Arc<Metrics>,
    transport: &'static str,
    route: RouteConfig,
    span: tracing::Span,
    started: std::time::Instant,
    finished: bool,
}

impl LogicalRequestGuard {
    pub fn new(metrics: &Arc<Metrics>, transport: &'static str, route: &RouteConfig) -> Self {
        let guard_label = route.guard.as_deref().unwrap_or("none");
        let span = tracing::info_span!(
            "websocket_request",
            transport = transport,
            route = %route.name,
            guard = guard_label
        );
        tracing::info!(parent: &span, "websocket request started");
        Self {
            metrics: Arc::clone(metrics),
            transport,
            route: route.clone(),
            span,
            started: std::time::Instant::now(),
            finished: false,
        }
    }

    pub fn finish(self) {
        self.finish_with("completed");
    }

    pub fn finish_with(mut self, outcome: &str) {
        let outcome = match outcome {
            "completed" | "failed" | "ended" => outcome,
            _ => "ended",
        };
        self.emit(outcome);
        self.finished = true;
    }

    fn emit(&self, outcome: &str) {
        let duration = self.started.elapsed();
        let guard_label = self.route.guard.as_deref().unwrap_or("none");
        self.metrics.observe_websocket_request(
            self.transport,
            &self.route.name,
            guard_label,
            duration.as_secs_f64(),
        );
        tracing::info!(
            parent: &self.span,
            duration_ms = duration.as_millis() as u64,
            outcome = outcome,
            "websocket request completed"
        );
    }
}

impl Drop for LogicalRequestGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.emit("ended");
        }
    }
}

pub(crate) fn record_websocket_connection_finished(
    metrics: &Metrics,
    transport: &str,
    result: &Result<(), WsConnectionError>,
) {
    match result {
        Ok(()) => metrics.record_websocket_connection(transport, "ok"),
        Err(error) => {
            metrics.record_websocket_connection(transport, "error");
            metrics.record_websocket_error(error.metric_reason());
        }
    }
}
