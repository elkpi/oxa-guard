use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use axum::body::Body;
use axum::extract::Request;
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use http::header::{ACCEPT, CONTENT_TYPE};
use http::{HeaderMap, HeaderValue, Method, StatusCode, Uri};
use serde_json::{Value, json};
use tokio::sync::watch;
use tokio::time::{Instant, sleep_until};

use crate::metrics::Metrics;
use crate::proxy::{Proxy, filter_request_headers};
use crate::sse::SseParser;
use crate::websocket::{
    ClientData, CreateProcessor, PreparedCreate, ResponseRewrite, WsClose, WsConnectionError,
    WsMessage, WsPeer, WsRequestError, finish_websocket_request, is_terminal_event,
    patch_response_event, websocket_request_span,
};

const WS_ONLY_HEADERS: [&str; 5] = [
    "sec-websocket-key",
    "sec-websocket-version",
    "sec-websocket-extensions",
    "sec-websocket-protocol",
    "x-codex-websocket-max-message-bytes",
];

static WARMUP_SEQUENCE: AtomicU64 = AtomicU64::new(1);

#[derive(Debug)]
pub enum HttpCreateAction {
    Warmup { created: Value, completed: Value },
    FullRetry { error: Value },
    Forward { request: Request },
}

pub fn previous_response_not_found() -> Value {
    json!({
        "type": "error",
        "status": 404,
        "error": {
            "code": "previous_response_not_found",
            "message": "Previous response state is unavailable over HTTP; retry with full input."
        }
    })
}

const METADATA_HEADER_WHITELIST: [&str; 5] = [
    "x-codex-turn-state",
    "x-models-etag",
    "x-reasoning-included",
    "x-codex-safety-buffering-enabled",
    "x-codex-safety-buffering-faster-model",
];

#[derive(Debug, Clone)]
pub struct ConvertedEvent {
    pub value: Value,
    pub payload: Bytes,
    pub terminal: bool,
}

pub struct HttpResponseConverter {
    parser: SseParser,
    rewrite: ResponseRewrite,
    created: Option<Value>,
    saw_terminal: bool,
}

impl HttpResponseConverter {
    pub fn new(response: ResponseRewrite) -> Self {
        Self {
            parser: SseParser::new(),
            rewrite: response,
            created: None,
            saw_terminal: false,
        }
    }

    pub fn metadata_event(headers: &HeaderMap) -> Option<Value> {
        let mut mapped = serde_json::Map::new();
        for name in METADATA_HEADER_WHITELIST {
            if let Some(value) = headers.get(name).and_then(|value| value.to_str().ok()) {
                mapped.insert(name.to_string(), Value::String(value.to_string()));
            }
        }
        (!mapped.is_empty()).then(|| {
            json!({
                "type": "codex.response.metadata",
                "headers": Value::Object(mapped)
            })
        })
    }

    pub fn push_chunk(&mut self, chunk: &[u8]) -> Result<Vec<ConvertedEvent>, WsConnectionError> {
        let frames = self.parser.push(chunk);
        let mut events = Vec::new();
        for frame in frames {
            events.extend(self.push_frame(frame)?);
        }
        Ok(events)
    }

    pub fn push_frame(
        &mut self,
        frame: oxa_sse::Frame,
    ) -> Result<Vec<ConvertedEvent>, WsConnectionError> {
        if frame.data.is_empty() {
            return Ok(Vec::new());
        }
        let data = std::str::from_utf8(&frame.data)
            .map_err(|_| WsConnectionError::Protocol("invalid UTF-8 SSE data".to_string()))?;
        if data.trim() == "[DONE]" {
            if !self.saw_terminal {
                return Err(WsConnectionError::Protocol(
                    "SSE [DONE] before terminal event".to_string(),
                ));
            }
            return Ok(Vec::new());
        }
        if self.saw_terminal {
            return Err(WsConnectionError::Protocol(
                "SSE event after terminal event".to_string(),
            ));
        }
        let value: Value = serde_json::from_slice(&frame.data)
            .map_err(|_| WsConnectionError::Protocol("invalid SSE JSON data".to_string()))?;
        let is_created = value.get("type").and_then(Value::as_str) == Some("response.created");
        let (value, payload) =
            if let Some(patched) = patch_response_event(&frame.data, &self.rewrite) {
                let value: Value = serde_json::from_slice(&patched).map_err(|_| {
                    WsConnectionError::Protocol("patched SSE JSON is invalid".to_string())
                })?;
                (value, patched)
            } else {
                (value, Bytes::copy_from_slice(&frame.data))
            };
        let terminal = is_terminal_event(&value);
        if is_created && self.created.is_none() {
            self.created = Some(value.clone());
        }
        if terminal {
            self.saw_terminal = true;
        }
        Ok(vec![ConvertedEvent {
            value,
            payload,
            terminal,
        }])
    }

    pub fn finish(mut self) -> Result<(), WsConnectionError> {
        if let Some(frame) = self.parser.finish() {
            self.push_frame(frame)?;
        }
        if self.saw_terminal {
            Ok(())
        } else {
            Err(WsConnectionError::Protocol(
                "SSE stream ended before terminal event".to_string(),
            ))
        }
    }

    pub fn created_template(&self) -> Option<&Value> {
        self.created.as_ref()
    }

    pub fn from_json(
        response: Value,
        rewrite: ResponseRewrite,
    ) -> Result<Vec<ConvertedEvent>, WsConnectionError> {
        let Some(object) = response.as_object() else {
            return Err(WsConnectionError::Protocol(
                "JSON response must be an object".to_string(),
            ));
        };
        if object.get("id").and_then(Value::as_str).is_none() {
            return Err(WsConnectionError::Protocol(
                "JSON response is missing id".to_string(),
            ));
        }
        let mut events = vec![json_converted_event(
            json!({"type": "response.created", "response": response.clone()}),
            &rewrite,
            false,
        )?];
        if let Some(items) = object.get("output").and_then(Value::as_array) {
            for item in items {
                if !item.is_object() {
                    return Err(WsConnectionError::Protocol(
                        "JSON response output item must be an object".to_string(),
                    ));
                }
                events.push(json_converted_event(
                    json!({"type": "response.output_item.done", "item": item.clone()}),
                    &rewrite,
                    false,
                )?);
            }
        }
        events.push(json_converted_event(
            json!({"type": "response.completed", "response": response}),
            &rewrite,
            true,
        )?);
        Ok(events)
    }
}

fn json_converted_event(
    value: Value,
    rewrite: &ResponseRewrite,
    terminal: bool,
) -> Result<ConvertedEvent, WsConnectionError> {
    let raw = serde_json::to_vec(&value)
        .map_err(|_| WsConnectionError::Protocol("failed to encode converted event".to_string()))?;
    if let Some(patched) = patch_response_event(&raw, rewrite) {
        let value: Value = serde_json::from_slice(&patched)
            .map_err(|_| WsConnectionError::Protocol("patched SSE JSON is invalid".to_string()))?;
        Ok(ConvertedEvent {
            value,
            payload: patched,
            terminal,
        })
    } else {
        Ok(ConvertedEvent {
            value,
            payload: Bytes::from(raw),
            terminal,
        })
    }
}

pub fn http_wrapped_error(status: StatusCode, headers: &HeaderMap, body: &[u8]) -> Value {
    let error = match serde_json::from_slice::<Value>(body) {
        Ok(Value::Object(mut object)) => match object.remove("error") {
            Some(Value::Object(error)) => Value::Object(error),
            Some(Value::String(message)) => json!({"message": message}),
            _ if object.get("message").is_some() => Value::Object(object),
            _ => json!({"message": "upstream HTTP error"}),
        },
        _ => json!({"message": "upstream HTTP error"}),
    };
    let mut event = json!({
        "type": "error",
        "status": status.as_u16(),
        "error": error
    });
    if let Some(retry_after) = headers
        .get("retry-after")
        .and_then(|value| value.to_str().ok())
    {
        event["headers"] = json!({"retry-after": retry_after});
    }
    event
}

pub fn prepare_http_action(
    processor: &CreateProcessor,
    create: &PreparedCreate,
) -> Result<HttpCreateAction, WsRequestError> {
    if create.value.get("generate").and_then(Value::as_bool) == Some(false) {
        let id = format!(
            "resp_local_warmup_{}",
            WARMUP_SEQUENCE.fetch_add(1, Ordering::Relaxed)
        );
        let model = create
            .response
            .original_model
            .as_deref()
            .or_else(|| create.value.get("model").and_then(Value::as_str))
            .unwrap_or_default();
        let created = json!({
            "type": "response.created",
            "response": {"id": id, "model": model}
        });
        let completed = json!({
            "type": "response.completed",
            "response": {
                "id": id,
                "model": model,
                "status": "completed",
                "output": []
            }
        });
        return Ok(HttpCreateAction::Warmup { created, completed });
    }

    if create
        .value
        .get("previous_response_id")
        .and_then(Value::as_str)
        .is_some_and(|value| !value.is_empty())
    {
        return Ok(HttpCreateAction::FullRetry {
            error: previous_response_not_found(),
        });
    }

    let Some(object) = create.value.as_object() else {
        return Err(WsRequestError::new(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "request message must be a JSON object",
        ));
    };
    if object.contains_key("generate") {
        return Err(WsRequestError::new(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "generate is not supported for HTTP fallback",
        ));
    }
    if object.contains_key("previous_response_id") {
        return Err(WsRequestError::new(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "previous_response_id is not supported for HTTP fallback",
        ));
    }
    let mut body_object = object.clone();
    body_object.remove("type");
    let body = serde_json::to_vec(&Value::Object(body_object)).map_err(|_| {
        WsRequestError::new(
            StatusCode::BAD_GATEWAY,
            "invalid_request_error",
            "failed to encode HTTP fallback request",
        )
    })?;
    if body.len() > processor.config().server.max_body_bytes {
        return Err(WsRequestError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "request_body_too_large",
            "request body too large",
        ));
    }

    let path_and_query = match processor.query() {
        Some(query) if !query.is_empty() => format!("{}?{query}", processor.path()),
        _ => processor.path().to_string(),
    };
    let uri: Uri = path_and_query.parse().map_err(|_| {
        WsRequestError::new(
            StatusCode::BAD_GATEWAY,
            "invalid_request_error",
            "invalid HTTP fallback request URI",
        )
    })?;
    let mut headers = filter_request_headers(processor.headers());
    for name in WS_ONLY_HEADERS {
        headers.remove(name);
    }
    strip_openai_beta_ws_tokens(&mut headers);
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    if create.value.get("stream").and_then(Value::as_bool) == Some(true) {
        headers.insert(ACCEPT, HeaderValue::from_static("text/event-stream"));
    }
    let mut request = Request::builder()
        .method(Method::POST)
        .uri(uri)
        .body(Body::from(body))
        .map_err(|_| {
            WsRequestError::new(
                StatusCode::BAD_GATEWAY,
                "invalid_request_error",
                "failed to build HTTP fallback request",
            )
        })?;
    *request.headers_mut() = headers;
    Ok(HttpCreateAction::Forward { request })
}

fn strip_openai_beta_ws_tokens(headers: &mut HeaderMap) {
    let mut tokens = Vec::new();
    for value in headers.get_all("openai-beta").iter() {
        let Ok(value) = value.to_str() else {
            continue;
        };
        for token in value.split(',') {
            let token = token.trim();
            if token.is_empty()
                || token
                    .to_ascii_lowercase()
                    .starts_with("responses_websockets")
            {
                continue;
            }
            tokens.push(token.to_string());
        }
    }
    headers.remove("openai-beta");
    if !tokens.is_empty()
        && let Ok(value) = HeaderValue::from_str(&tokens.join(", "))
    {
        headers.insert("openai-beta", value);
    }
}

enum HttpOutcome {
    Idle,
    Interrupted {
        created: Value,
        response_id: String,
        rewrite: ResponseRewrite,
    },
    InterruptFailed {
        response_id: String,
    },
    Closed,
    Shutdown,
}

pub async fn run_http_connection<D: WsPeer>(
    downstream: D,
    processor: CreateProcessor,
    proxy: Arc<Proxy>,
    metrics: Arc<Metrics>,
    shutdown: watch::Receiver<bool>,
) -> Result<(), WsConnectionError> {
    let active_guard = metrics.websocket_active_connection_guard("http_sse");
    let result =
        run_http_connection_inner(downstream, processor, proxy, Arc::clone(&metrics), shutdown)
            .await;
    match &result {
        Ok(()) => metrics.record_websocket_connection("http_sse", "ok"),
        Err(error) => {
            metrics.record_websocket_connection("http_sse", "error");
            let reason = match error {
                WsConnectionError::Protocol(_) => "protocol",
                WsConnectionError::Transport(_) => "transport",
                WsConnectionError::Shutdown => "shutdown",
            };
            metrics.record_websocket_error(reason);
        }
    }
    drop(active_guard);
    result
}

async fn run_http_connection_inner<D: WsPeer>(
    mut downstream: D,
    processor: CreateProcessor,
    proxy: Arc<Proxy>,
    metrics: Arc<Metrics>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), WsConnectionError> {
    let max_body_bytes = processor.config().server.max_body_bytes;
    if *shutdown.borrow() {
        let _ = send_close(&mut downstream, 1001, "shutdown").await;
        return Ok(());
    }
    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    let _ = send_close(&mut downstream, 1001, "shutdown").await;
                    return Ok(());
                }
            }
            client_message = downstream.recv() => {
                let message = match client_message {
                    Ok(Some(message)) => message,
                    Ok(None) => return Ok(()),
                    Err(error) => {
                        metrics.errors_total.inc();
                        return Err(error);
                    }
                };
                match message {
                    WsMessage::Text(raw) => {
                        if raw.len() > max_body_bytes {
                            metrics.errors_total.inc();
                            let _ = send_close(&mut downstream, 1009, "message too big").await;
                            return Err(WsConnectionError::Protocol(
                                "websocket message too large".to_string(),
                            ));
                        }
                        let data = match processor.process(raw) {
                            Ok(data) => data,
                            Err(error) => {
                                metrics.errors_total.inc();
                                send_json_value(&mut downstream, &error.to_wrapped_error()).await?;
                                continue;
                            }
                        };
                        match data {
                            ClientData::Interrupt { response_id, .. } => {
                                send_json_value(&mut downstream, &interrupt_failed(&response_id))
                                    .await?;
                            }
                            ClientData::Create(create) => {
                                metrics.requests_total.inc();
                                let request_route = create.route.clone();
                                let request_span =
                                    websocket_request_span("http_sse", &request_route);
                                let request_started = std::time::Instant::now();
                                let action = match prepare_http_action(&processor, &create) {
                                    Ok(action) => action,
                                    Err(error) => {
                                        metrics.errors_total.inc();
                                        send_json_value(
                                            &mut downstream,
                                            &error.to_wrapped_error(),
                                        )
                                        .await?;
                                        continue;
                                    }
                                };
                                match action {
                                    HttpCreateAction::Warmup { created, completed } => {
                                        metrics.record_websocket_warmup_emulated();
                                        send_json_value(&mut downstream, &created).await?;
                                        send_json_value(&mut downstream, &completed).await?;
                                        finish_websocket_request(
                                            &metrics,
                                            "http_sse",
                                            &request_route,
                                            &request_span,
                                            request_started,
                                        );
                                    }
                                    HttpCreateAction::FullRetry { error } => {
                                        metrics.record_websocket_full_retry();
                                        send_json_value(&mut downstream, &error).await?;
                                        finish_websocket_request(
                                            &metrics,
                                            "http_sse",
                                            &request_route,
                                            &request_span,
                                            request_started,
                                        );
                                    }
                                    HttpCreateAction::Forward { request } => {
                                        let route = create.route.clone();
                                        let rewrite = create.response.clone();
                                        let upstream = match proxy.forward_upstream(request, &route).await {
                                            Ok(upstream) => upstream,
                                            Err(_) => {
                                                metrics.errors_total.inc();
                                                send_ws_error(
                                                    &mut downstream,
                                                    StatusCode::BAD_GATEWAY,
                                                    "upstream_error",
                                                    "upstream request failed",
                                                )
                                                .await?;
                                                continue;
                                            }
                                        };
                                        let mut stream_shutdown = shutdown.clone();
                                        let outcome = drive_http_response(
                                            &mut downstream,
                                            upstream,
                                            rewrite,
                                            max_body_bytes,
                                            &processor,
                                            &metrics,
                                            &mut stream_shutdown,
                                        )
                                        .await?;
                                        finish_websocket_request(
                                            &metrics,
                                            "http_sse",
                                            &request_route,
                                            &request_span,
                                            request_started,
                                        );
                                        match outcome {
                                            HttpOutcome::Idle => continue,
                                            HttpOutcome::Closed | HttpOutcome::Shutdown => {
                                                return Ok(());
                                            }
                                            HttpOutcome::Interrupted {
                                                created,
                                                response_id,
                                                rewrite,
                                            } => {
                                                metrics.record_websocket_interrupt_transport_cancelled();
                                                match interrupted_events(
                                                    &created,
                                                    &response_id,
                                                    &rewrite,
                                                ) {
                                                Ok([accepted, incomplete]) => {
                                                    send_json_value(&mut downstream, &accepted)
                                                        .await?;
                                                    send_json_value(&mut downstream, &incomplete)
                                                        .await?;
                                                }
                                                Err(error) => {
                                                    metrics.errors_total.inc();
                                                    tracing::warn!(%error, "failed to build interrupted events");
                                                    send_json_value(
                                                        &mut downstream,
                                                        &interrupt_failed(&response_id),
                                                    )
                                                    .await?;
                                                }
                                            }
                                            }
                                            HttpOutcome::InterruptFailed { response_id } => {
                                                send_json_value(
                                                    &mut downstream,
                                                    &interrupt_failed(&response_id),
                                                )
                                                .await?;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                    WsMessage::Binary(_) => {
                        metrics.errors_total.inc();
                        let _ = send_close(&mut downstream, 1003, "binary unsupported").await;
                        return Err(WsConnectionError::Protocol(
                            "binary websocket message unsupported".to_string(),
                        ));
                    }
                    WsMessage::Ping(payload) => {
                        downstream.send(WsMessage::Pong(payload)).await?;
                    }
                    WsMessage::Pong(_) => {}
                    WsMessage::Close(_) => return Ok(()),
                }
            }
        }
    }
}

async fn drive_http_response<D: WsPeer>(
    downstream: &mut D,
    upstream: reqwest::Response,
    rewrite: ResponseRewrite,
    max_body_bytes: usize,
    processor: &CreateProcessor,
    metrics: &Metrics,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<HttpOutcome, WsConnectionError> {
    let status = upstream.status();
    let headers = upstream.headers().clone();
    if !status.is_success() {
        metrics.errors_total.inc();
        let body = match read_limited_body(upstream, max_body_bytes).await {
            Ok(Some(body)) => body,
            _ => Bytes::new(),
        };
        let event = http_wrapped_error(status, &headers, &body);
        send_json_value(downstream, &event).await?;
        return Ok(HttpOutcome::Idle);
    }
    let content_type = headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string();
    let metadata = HttpResponseConverter::metadata_event(&headers);
    if content_type.starts_with("text/event-stream") {
        let converter = HttpResponseConverter::new(rewrite.clone());
        if let Some(metadata) = metadata {
            send_json_value(downstream, &metadata).await?;
        }
        return drive_sse_stream(
            downstream,
            upstream,
            converter,
            rewrite,
            max_body_bytes,
            processor,
            metrics,
            shutdown,
        )
        .await;
    }
    if content_type.starts_with("application/json") {
        let body = match read_limited_body(upstream, max_body_bytes).await {
            Ok(Some(body)) => body,
            Ok(None) => {
                metrics.errors_total.inc();
                send_ws_error(
                    downstream,
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "response_too_large",
                    "upstream response body too large",
                )
                .await?;
                return Ok(HttpOutcome::Idle);
            }
            Err(_) => {
                metrics.errors_total.inc();
                send_ws_error(
                    downstream,
                    StatusCode::BAD_GATEWAY,
                    "upstream_error",
                    "upstream response body read failed",
                )
                .await?;
                return Ok(HttpOutcome::Idle);
            }
        };
        let value: Value = match serde_json::from_slice(&body) {
            Ok(value) => value,
            Err(_) => {
                metrics.errors_total.inc();
                send_ws_error(
                    downstream,
                    StatusCode::BAD_GATEWAY,
                    "upstream_response_invalid",
                    "upstream response is not valid JSON",
                )
                .await?;
                return Ok(HttpOutcome::Idle);
            }
        };
        let events = match HttpResponseConverter::from_json(value, rewrite) {
            Ok(events) => events,
            Err(_) => {
                metrics.errors_total.inc();
                send_ws_error(
                    downstream,
                    StatusCode::BAD_GATEWAY,
                    "upstream_response_invalid",
                    "upstream JSON response is invalid",
                )
                .await?;
                return Ok(HttpOutcome::Idle);
            }
        };
        if let Some(metadata) = metadata {
            send_json_value(downstream, &metadata).await?;
        }
        for event in events {
            downstream.send(WsMessage::Text(event.payload)).await?;
        }
        return Ok(HttpOutcome::Idle);
    }
    metrics.errors_total.inc();
    send_ws_error(
        downstream,
        StatusCode::BAD_GATEWAY,
        "upstream_response_invalid",
        "unsupported upstream response content-type",
    )
    .await?;
    Ok(HttpOutcome::Idle)
}

#[allow(clippy::too_many_arguments)]
async fn drive_sse_stream<D: WsPeer>(
    downstream: &mut D,
    upstream: reqwest::Response,
    mut converter: HttpResponseConverter,
    rewrite: ResponseRewrite,
    max_body_bytes: usize,
    processor: &CreateProcessor,
    metrics: &Metrics,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<HttpOutcome, WsConnectionError> {
    let idle_timeout = processor.config().server.stream_idle_timeout;
    let mut stream = upstream.bytes_stream();
    let mut deadline = Instant::now() + idle_timeout;
    loop {
        let timeout = sleep_until(deadline);
        tokio::pin!(timeout);
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    let _ = send_close(downstream, 1001, "shutdown").await;
                    return Ok(HttpOutcome::Shutdown);
                }
            }
            _ = &mut timeout => {
                metrics.errors_total.inc();
                let _ = send_close(downstream, 1001, "idle timeout").await;
                return Err(WsConnectionError::Protocol(
                    "HTTP SSE stream idle timeout".to_string(),
                ));
            }
            client_message = downstream.recv() => {
                let message = match client_message {
                    Ok(Some(message)) => message,
                    Ok(None) => return Ok(HttpOutcome::Closed),
                    Err(error) => {
                        metrics.errors_total.inc();
                        return Err(error);
                    }
                };
                match message {
                    WsMessage::Text(raw) => {
                        if raw.len() > max_body_bytes {
                            metrics.errors_total.inc();
                            let _ = send_close(downstream, 1009, "message too big").await;
                            return Err(WsConnectionError::Protocol(
                                "websocket message too large".to_string(),
                            ));
                        }
                        match processor.process(raw) {
                            Err(error) => {
                                metrics.errors_total.inc();
                                send_json_value(downstream, &error.to_wrapped_error()).await?;
                            }
                            Ok(ClientData::Interrupt { response_id, .. }) => {
                                if let Some(created) = converter.created_template().cloned()
                                    && created
                                        .get("response")
                                        .and_then(|response| response.get("id"))
                                        .and_then(Value::as_str)
                                        .is_some()
                                {
                                    return Ok(HttpOutcome::Interrupted {
                                        created,
                                        response_id,
                                        rewrite: rewrite.clone(),
                                    });
                                }
                                return Ok(HttpOutcome::InterruptFailed { response_id });
                            }
                            Ok(ClientData::Create(_)) => {
                                metrics.errors_total.inc();
                                let _ = send_close(downstream, 1008, "pipelined create").await;
                                return Err(WsConnectionError::Protocol(
                                    "concurrent response.create on one HTTP stream".to_string(),
                                ));
                            }
                        }
                    }
                    WsMessage::Binary(_) => {
                        metrics.errors_total.inc();
                        let _ = send_close(downstream, 1003, "binary unsupported").await;
                        return Err(WsConnectionError::Protocol(
                            "binary websocket message unsupported".to_string(),
                        ));
                    }
                    WsMessage::Ping(payload) => {
                        downstream.send(WsMessage::Pong(payload)).await?;
                    }
                    WsMessage::Pong(_) => {}
                    WsMessage::Close(_) => return Ok(HttpOutcome::Closed),
                }
            }
            chunk = stream.next() => {
                match chunk {
                    Some(Ok(chunk)) => {
                        deadline = Instant::now() + idle_timeout;
                        match converter.push_chunk(&chunk) {
                            Ok(events) => {
                                let mut terminal = false;
                                for event in events {
                                    if event.terminal {
                                        terminal = true;
                                    }
                                    downstream.send(WsMessage::Text(event.payload)).await?;
                                }
                                if terminal {
                                    return Ok(HttpOutcome::Idle);
                                }
                            }
                            Err(_) => {
                                metrics.errors_total.inc();
                                send_ws_error(
                                    downstream,
                                    StatusCode::BAD_GATEWAY,
                                    "stream_error",
                                    "upstream SSE stream error",
                                )
                                .await?;
                                return Ok(HttpOutcome::Idle);
                            }
                        }
                    }
                    Some(Err(_)) => {
                        metrics.errors_total.inc();
                        send_ws_error(
                            downstream,
                            StatusCode::BAD_GATEWAY,
                            "stream_error",
                            "upstream SSE stream error",
                        )
                        .await?;
                        return Ok(HttpOutcome::Idle);
                    }
                    None => {
                        metrics.errors_total.inc();
                        let _ = converter.finish();
                        send_ws_error(
                            downstream,
                            StatusCode::BAD_GATEWAY,
                            "stream_error",
                            "upstream SSE ended before terminal event",
                        )
                        .await?;
                        return Ok(HttpOutcome::Idle);
                    }
                }
            }
        }
    }
}

async fn read_limited_body(
    response: reqwest::Response,
    limit: usize,
) -> Result<Option<Bytes>, reqwest::Error> {
    let mut stream = response.bytes_stream();
    let mut buffer = BytesMut::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if buffer.len().saturating_add(chunk.len()) > limit {
            return Ok(None);
        }
        buffer.extend_from_slice(&chunk);
    }
    Ok(Some(buffer.freeze()))
}

pub(crate) fn interrupted_events(
    created: &Value,
    response_id: &str,
    rewrite: &ResponseRewrite,
) -> Result<[Value; 2], WsRequestError> {
    let Some(mut response) = created
        .get("response")
        .filter(|response| response.is_object())
        .cloned()
    else {
        return Err(WsRequestError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "invalid_created_template",
            "response.created template has no response object",
        ));
    };
    let Some(object) = response.as_object_mut() else {
        return Err(WsRequestError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "invalid_created_template",
            "response.created template has no response object",
        ));
    };
    object.insert("id".to_string(), Value::String(response_id.to_string()));
    object.insert(
        "status".to_string(),
        Value::String("incomplete".to_string()),
    );
    object.insert(
        "incomplete_details".to_string(),
        json!({"reason": "interrupted"}),
    );
    let accepted = json!({
        "type": "response.interrupt.accepted",
        "response_id": response_id
    });
    let mut incomplete = json!({
        "type": "response.incomplete",
        "response": response
    });
    let raw = serde_json::to_vec(&incomplete).map_err(|_| {
        WsRequestError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "invalid_created_template",
            "failed to encode interrupted response",
        )
    })?;
    if let Some(patched) = patch_response_event(&raw, rewrite) {
        incomplete = serde_json::from_slice(&patched).map_err(|_| {
            WsRequestError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "invalid_created_template",
                "failed to decode interrupted response",
            )
        })?;
    }
    Ok([accepted, incomplete])
}

fn interrupt_failed(response_id: &str) -> Value {
    json!({
        "type": "response.interrupt.failed",
        "response_id": response_id
    })
}

async fn send_close<D: WsPeer>(
    downstream: &mut D,
    code: u16,
    reason: &str,
) -> Result<(), WsConnectionError> {
    downstream
        .send(WsMessage::Close(Some(WsClose {
            code,
            reason: reason.to_string(),
        })))
        .await
}

async fn send_json_value<D: WsPeer>(
    downstream: &mut D,
    value: &Value,
) -> Result<(), WsConnectionError> {
    let bytes = serde_json::to_vec(value)
        .map_err(|_| WsConnectionError::Protocol("failed to encode event".to_string()))?;
    downstream.send(WsMessage::Text(Bytes::from(bytes))).await
}

async fn send_ws_error<D: WsPeer>(
    downstream: &mut D,
    status: StatusCode,
    code: &str,
    message: &str,
) -> Result<(), WsConnectionError> {
    let error = WsRequestError::new(status, code, message);
    send_json_value(downstream, &error.to_wrapped_error()).await
}
